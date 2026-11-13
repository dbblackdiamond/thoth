//! Field Projection: one field's values for the Puts of one seq range, columnar.
//!
//! Layout: `FileHeader(PDSF) | meta | crc32c u32 | columns`, the CRC over the meta. The meta
//! is `field_id u16 | reserved u16 | last_seq u64 | first_put_seq u64 | row_count u32 |
//! value_count u32 | data_len u32 | present_len u32 | granule u32 | present | granule_crcs`,
//! the columns `row_kinds | row_ends | value_types | value_ends | data`:
//! - `present`: Roaring bitmap (portable format) of `put_seq - first_put_seq` for every Put in
//!   which the field occurs. A Put not in it does not have the field.
//! - `granule_crcs`: a crc32c u32 of every `granule` bytes of the columns, the last granule
//!   possibly short. A reader loads the meta alone and reads a row's granules in place.
//! - `row_kinds` (u8 per row, in put_seq order): 1 single value, 2 multivalued (a CBOR array),
//!   3 invalid (the reader must consult the canonical payload).
//! - `row_ends` (u32 per row): cumulative value count, so row `r` owns values
//!   `row_ends[r-1]..row_ends[r]`.
//! - `value_types` (u8 per value): 0 null, 1 int (i64), 2 float (f64), 3 bool (u8 0/1), 4 text
//!   (UTF-8), 5 bytes, 6 f32 array (CBOR tag 85, little-endian), 7 any other CBOR value, raw.
//! - `value_ends` (u32 per value): cumulative byte end of each value in `data`.
use crate::codec::Reader;
use crate::positioned::{rank, Granules, ReadAt, RowError};
use crate::rowset::check_derived_header;
use crate::{FileHeader, FileKind, FormatError};
use ciborium::Value;
use roaring::RoaringBitmap;

/// CBOR tag of an RFC 8746 little-endian f32 array.
pub const TAG_F32_LE_ARRAY: u64 = 85;
/// The meta's fixed fields, `field_id` to `granule`.
const META_FIXED: usize = 40;
/// Bytes per granule of a new [`FieldProjection`] unless its writer sets another.
const DEFAULT_GRANULE: u32 = 4096;
/// Decoding a nested value from an untrusted file.
const CBOR_DEPTH: usize = 64;

mod kind {
    pub const SINGLE: u8 = 1;
    pub const MULTI: u8 = 2;
    pub const INVALID: u8 = 3;
}

mod ty {
    pub const NULL: u8 = 0;
    pub const INT: u8 = 1;
    pub const FLOAT: u8 = 2;
    pub const BOOL: u8 = 3;
    pub const TEXT: u8 = 4;
    pub const BYTES: u8 = 5;
    pub const F32_ARRAY: u8 = 6;
    pub const CBOR: u8 = 7;
}

/// One projected value, borrowed from the Projection.
#[derive(Debug, Clone, Copy, PartialEq)]
pub enum ProjectedValue<'a> {
    Null,
    Int(i64),
    Float(f64),
    Bool(bool),
    Text(&'a str),
    Bytes(&'a [u8]),
    /// Little-endian f32s (CBOR tag 85).
    F32Array(&'a [u8]),
    /// Any other CBOR value (maps, other tags, nested arrays, integers beyond i64), encoded.
    Cbor(&'a [u8]),
}

/// A field's content in one Put.
#[derive(Debug, Clone, PartialEq)]
pub enum Projected<'a> {
    Single(ProjectedValue<'a>),
    /// The field held a CBOR array: one value per element.
    Multi(Vec<ProjectedValue<'a>>),
    /// The Projection could not represent the field (a duplicated key, or a payload too large to
    /// project): read the payload.
    Invalid,
}

impl ProjectedValue<'_> {
    pub fn to_cbor(&self) -> Result<Value, FormatError> {
        Ok(match *self {
            ProjectedValue::Null => Value::Null,
            ProjectedValue::Int(i) => Value::Integer(i.into()),
            ProjectedValue::Float(f) => Value::Float(f),
            ProjectedValue::Bool(b) => Value::Bool(b),
            ProjectedValue::Text(t) => Value::Text(t.to_owned()),
            ProjectedValue::Bytes(b) => Value::Bytes(b.to_vec()),
            ProjectedValue::F32Array(b) => {
                Value::Tag(TAG_F32_LE_ARRAY, Box::new(Value::Bytes(b.to_vec())))
            }
            ProjectedValue::Cbor(b) => {
                ciborium::de::from_reader_with_recursion_limit(b, CBOR_DEPTH)
                    .map_err(|e| FormatError::InvalidPayload(e.to_string()))?
            }
        })
    }
}

impl Projected<'_> {
    /// The CBOR value the payload held, `None` when invalid.
    pub fn to_cbor(&self) -> Result<Option<Value>, FormatError> {
        Ok(match self {
            Projected::Single(v) => Some(v.to_cbor()?),
            Projected::Multi(vs) => Some(Value::Array(
                vs.iter().map(|v| v.to_cbor()).collect::<Result<_, _>>()?,
            )),
            Projected::Invalid => None,
        })
    }
}

/// A field Projection being built (push rows in put_seq order) or decoded.
#[derive(Debug, Clone, PartialEq)]
pub struct FieldProjection {
    /// `first_seq` is the first Seq of the projected range.
    pub header: FileHeader,
    /// Last Seq of the projected range; set before encoding.
    pub last_seq: u64,
    pub field_id: u16,
    /// Row offsets are relative to it.
    pub first_put_seq: u64,
    /// Bytes per checksummed granule of the columns; set before encoding.
    pub granule: u32,
    present: RoaringBitmap,
    row_kinds: Vec<u8>,
    row_ends: Vec<u32>,
    value_types: Vec<u8>,
    value_ends: Vec<u32>,
    data: Vec<u8>,
}

impl FieldProjection {
    pub fn new(header: FileHeader, field_id: u16, first_put_seq: u64) -> Self {
        Self {
            last_seq: header.first_seq,
            header,
            field_id,
            first_put_seq,
            granule: DEFAULT_GRANULE,
            present: RoaringBitmap::new(),
            row_kinds: Vec::new(),
            row_ends: Vec::new(),
            value_types: Vec::new(),
            value_ends: Vec::new(),
            data: Vec::new(),
        }
    }

    pub fn rows(&self) -> u32 {
        self.row_kinds.len() as u32
    }

    /// Heap bytes held by the columns, for budget accounting.
    pub fn heap_bytes(&self) -> usize {
        self.present.serialized_size()
            + self.row_kinds.capacity()
            + 4 * self.row_ends.capacity()
            + self.value_types.capacity()
            + 4 * self.value_ends.capacity()
            + self.data.capacity()
    }

    fn next_offset(&self, put_seq: u64) -> Result<u32, FormatError> {
        let offset = put_seq
            .checked_sub(self.first_put_seq)
            .and_then(|o| u32::try_from(o).ok())
            .ok_or(FormatError::Malformed(
                "projected put_seq outside the projection's u32 offset range",
            ))?;
        if self.present.max().is_some_and(|m| m >= offset) {
            return Err(FormatError::Malformed(
                "projection rows not strictly increasing in put_seq",
            ));
        }
        Ok(offset)
    }

    /// Adds the field's value in the Put at `put_seq`. A top-level array is multivalued.
    pub fn push(&mut self, put_seq: u64, value: &Value) -> Result<(), FormatError> {
        let offset = self.next_offset(put_seq)?;
        let (data_len, types_len) = (self.data.len(), self.value_types.len());
        let kind = match value {
            Value::Array(items) => {
                for item in items {
                    self.push_value(item);
                }
                kind::MULTI
            }
            v => {
                self.push_value(v);
                kind::SINGLE
            }
        };
        if u32::try_from(self.data.len()).is_err() || u32::try_from(self.value_types.len()).is_err()
        {
            self.data.truncate(data_len);
            self.value_types.truncate(types_len);
            self.value_ends.truncate(types_len);
            return Err(FormatError::Malformed("projection beyond 4 GiB of values"));
        }
        self.finish_row(offset, kind);
        Ok(())
    }

    /// Marks the field in the Put at `put_seq` as not representable here.
    pub fn push_invalid(&mut self, put_seq: u64) -> Result<(), FormatError> {
        let offset = self.next_offset(put_seq)?;
        self.finish_row(offset, kind::INVALID);
        Ok(())
    }

    fn finish_row(&mut self, offset: u32, kind: u8) {
        self.present.insert(offset);
        self.row_kinds.push(kind);
        self.row_ends.push(self.value_types.len() as u32);
    }

    fn push_value(&mut self, v: &Value) {
        let t = match v {
            Value::Null => ty::NULL,
            Value::Integer(i) => match i64::try_from(i128::from(*i)) {
                Ok(i) => {
                    self.data.extend_from_slice(&i.to_le_bytes());
                    ty::INT
                }
                Err(_) => self.push_cbor(v),
            },
            Value::Float(f) => {
                self.data.extend_from_slice(&f.to_le_bytes());
                ty::FLOAT
            }
            Value::Bool(b) => {
                self.data.push(*b as u8);
                ty::BOOL
            }
            Value::Text(t) => {
                self.data.extend_from_slice(t.as_bytes());
                ty::TEXT
            }
            Value::Bytes(b) => {
                self.data.extend_from_slice(b);
                ty::BYTES
            }
            Value::Tag(TAG_F32_LE_ARRAY, inner) => match &**inner {
                Value::Bytes(b) if b.len().is_multiple_of(4) => {
                    self.data.extend_from_slice(b);
                    ty::F32_ARRAY
                }
                _ => self.push_cbor(v),
            },
            _ => self.push_cbor(v),
        };
        self.value_types.push(t);
        self.value_ends.push(self.data.len() as u32);
    }

    fn push_cbor(&mut self, v: &Value) -> u8 {
        ciborium::into_writer(v, &mut self.data).expect("writing CBOR to a Vec cannot fail");
        ty::CBOR
    }

    pub fn encode(&self) -> Result<Vec<u8>, FormatError> {
        check_derived_header(&self.header)?;
        // The decoder's checks: never write what it would refuse (F9).
        if self.granule == 0 {
            return Err(FormatError::Malformed("zero-byte projection granule"));
        }
        self.check()?;
        let mut present = Vec::with_capacity(self.present.serialized_size());
        self.present
            .serialize_into(&mut present)
            .expect("writing to a Vec cannot fail");
        let (rows, values) = (self.row_kinds.len(), self.value_types.len());
        let columns = 5 * (rows + values) + self.data.len();
        let granules = columns.div_ceil(self.granule as usize);
        let at = FileHeader::LEN + META_FIXED + present.len() + 4 * granules + 4;
        let mut out = Vec::with_capacity(at + columns);
        out.extend_from_slice(&self.header.encode(FileKind::FieldProjection));
        out.extend_from_slice(&self.field_id.to_le_bytes());
        out.extend_from_slice(&[0, 0]);
        out.extend_from_slice(&self.last_seq.to_le_bytes());
        out.extend_from_slice(&self.first_put_seq.to_le_bytes());
        for n in [rows, values, self.data.len(), present.len()] {
            out.extend_from_slice(&(n as u32).to_le_bytes());
        }
        out.extend_from_slice(&self.granule.to_le_bytes());
        out.extend_from_slice(&present);
        // The granule CRCs and the meta CRC, filled once the columns are written.
        let table = out.len();
        out.resize(at, 0);
        out.extend_from_slice(&self.row_kinds);
        self.row_ends
            .iter()
            .for_each(|e| out.extend_from_slice(&e.to_le_bytes()));
        out.extend_from_slice(&self.value_types);
        self.value_ends
            .iter()
            .for_each(|e| out.extend_from_slice(&e.to_le_bytes()));
        out.extend_from_slice(&self.data);
        let (meta, columns) = out.split_at_mut(at);
        for (g, crc) in columns
            .chunks(self.granule as usize)
            .zip(meta[table..].chunks_exact_mut(4))
        {
            crc.copy_from_slice(&crc32c::crc32c(g).to_le_bytes());
        }
        let crc = crc32c::crc32c(&meta[FileHeader::LEN..at - 4]);
        meta[at - 4..].copy_from_slice(&crc.to_le_bytes());
        Ok(out)
    }

    pub fn decode(buf: &[u8]) -> Result<Self, FormatError> {
        let mut read = |at: u64, out: &mut [u8]| {
            let src = usize::try_from(at)
                .ok()
                .and_then(|at| buf.get(at..at.checked_add(out.len())?))
                .ok_or(FormatError::Truncated {
                    needed: out.len(),
                    available: 0,
                })?;
            out.copy_from_slice(src);
            Ok(())
        };
        let m = Meta::read(buf.len() as u64, &mut read).map_err(|e| match e {
            RowError::Read(e) | RowError::Format(e) => e,
        })?;
        let columns = &buf[m.columns_at as usize..];
        m.columns.check_all(columns)?;
        Self::decode_columns(m, columns).map_err(behind_crc)
    }

    fn decode_columns(m: Meta, columns: &[u8]) -> Result<Self, FormatError> {
        let mut r = Reader::new(columns);
        let row_kinds = r.bytes(m.rows)?.to_vec();
        let row_ends = read_u32s(&mut r, m.rows)?;
        let value_types = r.bytes(m.values)?.to_vec();
        let value_ends = read_u32s(&mut r, m.values)?;
        let data = r.bytes(m.data_len)?.to_vec();
        r.finish()?;
        let p = Self {
            header: m.header,
            last_seq: m.last_seq,
            field_id: m.field_id,
            first_put_seq: m.first_put_seq,
            granule: m.granule,
            present: m.present,
            row_kinds,
            row_ends,
            value_types,
            value_ends,
            data,
        };
        p.check()?;
        Ok(p)
    }

    /// Structural checks behind the CRC, so `get` never panics on a forged file.
    fn check(&self) -> Result<(), FormatError> {
        let bad = |m| Err(FormatError::Malformed(m));
        if self.present.len() != self.row_kinds.len() as u64 {
            return bad("projection row count disagrees with its presence bitmap");
        }
        if !rows_in_range(
            &self.header,
            self.first_put_seq,
            self.last_seq,
            self.present.max(),
        ) {
            return bad("projection rows outside its seq range");
        }
        if !ascending_to(&self.row_ends, self.value_types.len())
            || !ascending_to(&self.value_ends, self.data.len())
        {
            return bad("projection offsets not ascending to their column's end");
        }
        let mut start = 0;
        for (&k, &end) in self.row_kinds.iter().zip(&self.row_ends) {
            if !kind_fits(k, end as usize - start) {
                return bad("projection row kind disagrees with its values");
            }
            start = end as usize;
        }
        for i in 0..self.value_types.len() {
            self.value(i)?;
        }
        Ok(())
    }

    fn value(&self, i: usize) -> Result<ProjectedValue<'_>, FormatError> {
        let start = i.checked_sub(1).map_or(0, |j| self.value_ends[j] as usize);
        decode_value(
            self.value_types[i],
            &self.data[start..self.value_ends[i] as usize],
        )
    }

    fn row(&self, r: usize) -> Projected<'_> {
        let start = r.checked_sub(1).map_or(0, |j| self.row_ends[j] as usize);
        let mut values = (start..self.row_ends[r] as usize)
            // Checked by decode; a built projection only holds values it wrote.
            .map(|i| self.value(i).expect("projected values are checked"));
        match self.row_kinds[r] {
            kind::SINGLE => Projected::Single(values.next().expect("one value")),
            kind::MULTI => Projected::Multi(values.collect()),
            _ => Projected::Invalid,
        }
    }

    /// The field in the Put at `put_seq`, `None` if that Put lacks it (or is not a Put).
    pub fn get(&self, put_seq: u64) -> Option<Projected<'_>> {
        let offset = u32::try_from(put_seq.checked_sub(self.first_put_seq)?).ok()?;
        self.present
            .contains(offset)
            .then(|| self.row(self.present.rank(offset) as usize - 1))
    }

    /// The put_seqs holding a row, read in place from a file of `file_len` bytes: the meta
    /// only, checked against its CRC, never the columns.
    pub fn put_seqs<E>(
        file_len: u64,
        mut read: impl FnMut(u64, &mut [u8]) -> Result<(), E>,
    ) -> Result<impl Iterator<Item = u64>, RowError<E>> {
        let m = Meta::read(file_len, &mut read)?;
        let first_put_seq = m.first_put_seq;
        Ok(m.present
            .into_iter()
            .map(move |o| first_put_seq + u64::from(o)))
    }

    /// Every row as `(put_seq, value)`, in put_seq order.
    pub fn iter(&self) -> impl Iterator<Item = (u64, Projected<'_>)> + '_ {
        self.present
            .iter()
            .enumerate()
            .map(|(r, o)| (self.first_put_seq + u64::from(o), self.row(r)))
    }
}

/// A Projection's meta, checked against its CRC and the file's length.
struct Meta {
    header: FileHeader,
    last_seq: u64,
    field_id: u16,
    first_put_seq: u64,
    granule: u32,
    rows: usize,
    values: usize,
    data_len: usize,
    present: RoaringBitmap,
    /// File offset of the columns.
    columns_at: u64,
    columns: Granules,
}

impl Meta {
    /// Reads the file header and the meta of a file of `file_len` bytes, never the columns.
    fn read<E>(file_len: u64, read: &mut impl ReadAt<E>) -> Result<Self, RowError<E>> {
        const HEAD: usize = FileHeader::LEN + META_FIXED;
        let short = |needed: u64| FormatError::Truncated {
            needed: usize::try_from(needed).unwrap_or(usize::MAX),
            available: usize::try_from(file_len).unwrap_or(usize::MAX),
        };
        if file_len < HEAD as u64 + 4 {
            return Err(short(HEAD as u64 + 4).into());
        }
        let mut head = [0u8; HEAD];
        read(0, &mut head).map_err(RowError::Read)?;
        let header = FileHeader::decode(&head, FileKind::FieldProjection)?;
        check_derived_header(&header)?;
        let mut r = Reader::new(&head[FileHeader::LEN..]);
        let (field_id, reserved) = (r.u16()?, r.u16()?);
        let (last_seq, first_put_seq) = (r.u64()?, r.u64()?);
        let (rows, values, data_len) = (r.u32()?, r.u32()?, r.u32()?);
        let (present_len, granule) = (r.u32()?, r.u32()?);
        // Unverified until the CRC: only sizes the meta, bounded by the file, before reading it.
        let columns_len = 5 * (u64::from(rows) + u64::from(values)) + u64::from(data_len);
        let crcs = match granule {
            0 => 0,
            g => columns_len.div_ceil(g.into()),
        };
        let columns_at = HEAD as u64 + u64::from(present_len) + 4 * crcs + 4;
        if file_len < columns_at {
            return Err(short(columns_at).into());
        }
        let mut rest = vec![0u8; (columns_at - HEAD as u64) as usize];
        read(HEAD as u64, &mut rest).map_err(RowError::Read)?;
        let (rest, stored) = rest.split_at(rest.len() - 4);
        check_crc_parts(&head[FileHeader::LEN..], rest, stored)?;
        let bad = |m| Err(RowError::Format(FormatError::Malformed(m)));
        if reserved != 0 {
            return bad("reserved projection bits set");
        }
        if granule == 0 {
            return bad("zero-byte projection granule");
        }
        // The columns are not under the meta's CRC: a short file is a torn one.
        let end = columns_at + columns_len;
        if file_len < end {
            return Err(short(end).into());
        }
        if file_len > end {
            return bad("trailing bytes after the projection's columns");
        }
        let (present, crcs) = rest.split_at(present_len as usize);
        let present = read_bitmap(&mut Reader::new(present), present.len())?;
        if present.len() != u64::from(rows) {
            return bad("projection row count disagrees with its presence bitmap");
        }
        if !rows_in_range(&header, first_put_seq, last_seq, present.max()) {
            return bad("projection rows outside its seq range");
        }
        let crcs = crcs
            .as_chunks::<4>()
            .0
            .iter()
            .map(|c| u32::from_le_bytes(*c))
            .collect();
        Ok(Self {
            header,
            last_seq,
            field_id,
            first_put_seq,
            granule,
            rows: rows as usize,
            values: values as usize,
            data_len: data_len as usize,
            present,
            columns_at,
            columns: Granules::new(columns_at, granule as usize, columns_len as usize, crcs),
        })
    }
}

/// Checks `a | b` against the little-endian CRC `stored`.
fn check_crc_parts(a: &[u8], b: &[u8], stored: &[u8]) -> Result<(), FormatError> {
    let stored = u32::from_le_bytes(stored.try_into().expect("four CRC bytes"));
    let computed = crc32c::crc32c_append(crc32c::crc32c(a), b);
    if computed == stored {
        Ok(())
    } else {
        Err(FormatError::BadCrc { stored, computed })
    }
}

/// What a positioned reader keeps of a field Projection: its meta's fixed fields, the row
/// offsets and the columns' granule CRCs, read without the columns. Rows are read in place
/// ([`FieldIndex::row`]).
pub struct FieldIndex {
    pub header: FileHeader,
    pub last_seq: u64,
    pub field_id: u16,
    pub first_put_seq: u64,
    file_len: u64,
    /// Row offsets (`put_seq - first_put_seq`), ascending: row `r` is `present[r]`.
    present: Vec<u32>,
    values: usize,
    data_len: usize,
    /// Offsets of the columns in the columns.
    row_ends_at: usize,
    types_at: usize,
    value_ends_at: usize,
    data_at: usize,
    granules: Granules,
}

impl FieldIndex {
    /// Reads the index of a file of `file_len` bytes through `read` (file offset, buffer): the
    /// header and the meta, refused as [`FieldProjection::decode`] refuses them.
    pub fn read<E>(
        file_len: u64,
        mut read: impl FnMut(u64, &mut [u8]) -> Result<(), E>,
    ) -> Result<Self, RowError<E>> {
        let m = Meta::read(file_len, &mut read)?;
        let (rows, values) = (m.rows, m.values);
        Ok(Self {
            header: m.header,
            last_seq: m.last_seq,
            field_id: m.field_id,
            first_put_seq: m.first_put_seq,
            file_len,
            present: m.present.iter().collect(),
            values,
            data_len: m.data_len,
            row_ends_at: rows,
            types_at: 5 * rows,
            value_ends_at: 5 * rows + values,
            data_at: 5 * (rows + values),
            granules: m.columns,
        })
    }

    /// Length of the file read: a file of another length at its path is another file.
    pub fn file_len(&self) -> u64 {
        self.file_len
    }

    /// Byte capacity of each heap buffer the index holds, for budget accounting.
    pub fn heap_buffers(&self) -> [usize; 2] {
        [4 * self.present.capacity(), self.granules.heap_bytes()]
    }

    /// The field in the Put at `put_seq`, read in place through `read` (file offset, buffer),
    /// `None` if that Put lacks it. Reads only the granules holding the row's column entries
    /// and values, refuses any that fails its CRC, and checks the row as the whole-file
    /// decoder checks it.
    pub fn row<E>(
        &self,
        put_seq: u64,
        mut read: impl FnMut(u64, &mut [u8]) -> Result<(), E>,
    ) -> Result<Option<FieldRow>, RowError<E>> {
        let Some((_, Ok(r))) = rank(&self.present, self.first_put_seq, put_seq) else {
            return Ok(None);
        };
        let g = &self.granules;
        let kind = g.read(r, r + 1, &mut read)?[0];
        let ends = g.read_u32s(
            self.row_ends_at + 4 * r.saturating_sub(1),
            r.min(1) + 1,
            &mut read,
        )?;
        let (a, b) = match ends[..] {
            [end] => (0, end as usize),
            [start, end] => (start as usize, end as usize),
            _ => unreachable!("one or two row ends were read"),
        };
        if a > b || b > self.values {
            return Err(FormatError::Malformed(
                "projection offsets not ascending to their column's end",
            )
            .into());
        }
        if !kind_fits(kind, b - a) {
            return Err(
                FormatError::Malformed("projection row kind disagrees with its values").into(),
            );
        }
        let types = g.read(self.types_at + a, self.types_at + b, &mut read)?;
        let value_ends = g.read_u32s(
            self.value_ends_at + 4 * a.saturating_sub(1),
            b - a + a.min(1),
            &mut read,
        )?;
        let (start, ends) = match a {
            0 => (0, &value_ends[..]),
            _ => (value_ends[0], &value_ends[1..]),
        };
        let end = ends.last().copied().unwrap_or(start);
        if ends.first().is_some_and(|&e| e < start)
            || ends.windows(2).any(|w| w[0] > w[1])
            || end as usize > self.data_len
        {
            return Err(FormatError::Malformed(
                "projection offsets not ascending to their column's end",
            )
            .into());
        }
        let rel: Vec<u32> = ends.iter().map(|&e| e - start).collect();
        let data = g.read(
            self.data_at + start as usize,
            self.data_at + end as usize,
            &mut read,
        )?;
        let row = FieldRow {
            kind,
            types,
            ends: rel,
            data,
        };
        for i in 0..row.types.len() {
            row.value(i)?;
        }
        Ok(Some(row))
    }
}

/// One row of a field Projection read in place.
#[derive(Debug, Clone, PartialEq)]
pub struct FieldRow {
    kind: u8,
    types: Vec<u8>,
    /// Each value's end in `data`.
    ends: Vec<u32>,
    data: Vec<u8>,
}

impl FieldRow {
    fn value(&self, i: usize) -> Result<ProjectedValue<'_>, FormatError> {
        let start = i.checked_sub(1).map_or(0, |j| self.ends[j] as usize);
        decode_value(self.types[i], &self.data[start..self.ends[i] as usize])
    }

    pub fn get(&self) -> Projected<'_> {
        // Checked when the row was read.
        let mut values = (0..self.types.len()).map(|i| self.value(i).expect("checked"));
        match self.kind {
            kind::SINGLE => Projected::Single(values.next().expect("one value")),
            kind::MULTI => Projected::Multi(values.collect()),
            _ => Projected::Invalid,
        }
    }

    /// The CBOR value the payload held, `None` when invalid.
    pub fn to_cbor(&self) -> Result<Option<Value>, FormatError> {
        self.get().to_cbor()
    }

    /// Heap bytes the row holds.
    pub fn heap_bytes(&self) -> usize {
        self.types.capacity() + 4 * self.ends.capacity() + self.data.capacity()
    }
}

/// Whether a row of `kind` may hold `n` values.
fn kind_fits(k: u8, n: usize) -> bool {
    match k {
        kind::SINGLE => n == 1,
        kind::MULTI => true,
        kind::INVALID => n == 0,
        _ => false,
    }
}

/// One value of type `t` from its bytes `b`, checked as decode checks it.
fn decode_value(t: u8, b: &[u8]) -> Result<ProjectedValue<'_>, FormatError> {
    let fixed = |n: usize| {
        if b.len() == n {
            Ok(b)
        } else {
            Err(FormatError::Malformed("projected value of the wrong width"))
        }
    };
    Ok(match t {
        ty::NULL => {
            fixed(0)?;
            ProjectedValue::Null
        }
        ty::INT => ProjectedValue::Int(i64::from_le_bytes(fixed(8)?.try_into().unwrap())),
        ty::FLOAT => ProjectedValue::Float(f64::from_le_bytes(fixed(8)?.try_into().unwrap())),
        ty::BOOL => match fixed(1)?[0] {
            0 => ProjectedValue::Bool(false),
            1 => ProjectedValue::Bool(true),
            _ => return Err(FormatError::Malformed("projected bool not 0 or 1")),
        },
        ty::TEXT => ProjectedValue::Text(
            std::str::from_utf8(b)
                .map_err(|_| FormatError::Malformed("projected text not UTF-8"))?,
        ),
        ty::BYTES => ProjectedValue::Bytes(b),
        ty::F32_ARRAY if b.len().is_multiple_of(4) => ProjectedValue::F32Array(b),
        ty::CBOR => {
            let mut rest = b;
            ciborium::de::from_reader_with_recursion_limit::<Value, _>(&mut rest, CBOR_DEPTH)
                .map_err(|_| FormatError::Malformed("projected CBOR value does not decode"))?;
            if !rest.is_empty() {
                return Err(FormatError::Malformed(
                    "projected CBOR value is not one item",
                ));
            }
            ProjectedValue::Cbor(b)
        }
        _ => return Err(FormatError::Malformed("unknown projected value type")),
    })
}

/// `first_seq <= first_put_seq`, `first_seq <= last_seq`, and the largest row offset lands at
/// or before `last_seq` without overflowing.
pub(crate) fn rows_in_range(
    header: &FileHeader,
    first_put_seq: u64,
    last_seq: u64,
    max_offset: Option<u32>,
) -> bool {
    first_put_seq >= header.first_seq
        && last_seq >= header.first_seq
        && max_offset.is_none_or(|m| {
            first_put_seq
                .checked_add(m.into())
                .is_some_and(|s| s <= last_seq)
        })
}

/// Once the CRC passed, missing or extra bytes are a writer bug, never a torn write (F5).
pub(crate) fn behind_crc(e: FormatError) -> FormatError {
    match e {
        FormatError::Truncated { .. } => FormatError::Malformed("body shorter than its fields"),
        FormatError::TrailingBytes(_) => FormatError::Malformed("trailing bytes in body"),
        other => other,
    }
}

pub(crate) fn read_bitmap(r: &mut Reader<'_>, len: usize) -> Result<RoaringBitmap, FormatError> {
    let bytes = r.bytes(len)?;
    let bitmap = RoaringBitmap::deserialize_from(bytes)
        .map_err(|_| FormatError::Malformed("presence bitmap does not decode"))?;
    // The reader ignores parts of the portable layout (the offset header), so require the
    // exact bytes the encoder writes: one file per bitmap.
    let mut canonical = Vec::with_capacity(len);
    bitmap
        .serialize_into(&mut canonical)
        .expect("writing to a Vec cannot fail");
    if canonical != bytes {
        return Err(FormatError::Malformed(
            "presence bitmap is not in canonical form",
        ));
    }
    Ok(bitmap)
}

fn read_u32s(r: &mut Reader<'_>, n: usize) -> Result<Vec<u32>, FormatError> {
    // Bound by bytes present before allocating for an untrusted count.
    let b = r.bytes(n.saturating_mul(4))?;
    Ok(b.as_chunks::<4>()
        .0
        .iter()
        .map(|c| u32::from_le_bytes(*c))
        .collect())
}

fn ascending_to(ends: &[u32], total: usize) -> bool {
    ends.windows(2).all(|w| w[0] <= w[1]) && ends.last().map_or(0, |&e| e as usize) == total
}

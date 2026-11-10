//! Field Projection: one field's values for the Puts of one seq range, columnar.
//!
//! Layout: `FileHeader(PDSF) | body | crc32c u32`, the CRC over the body. The body is
//! `field_id u16 | reserved u16 | last_seq u64 | first_put_seq u64 | row_count u32 |
//! value_count u32 | data_len u32 | present_len u32 | present | row_kinds | row_ends |
//! value_types | value_ends | data`:
//! - `present`: Roaring bitmap (portable format) of `put_seq - first_put_seq` for every Put in
//!   which the field occurs. A Put not in it does not have the field.
//! - `row_kinds` (u8 per row, in put_seq order): 1 single value, 2 multivalued (a CBOR array),
//!   3 invalid (the reader must consult the canonical payload).
//! - `row_ends` (u32 per row): cumulative value count, so row `r` owns values
//!   `row_ends[r-1]..row_ends[r]`.
//! - `value_types` (u8 per value): 0 null, 1 int (i64), 2 float (f64), 3 bool (u8 0/1), 4 text
//!   (UTF-8), 5 bytes, 6 f32 array (CBOR tag 85, little-endian), 7 any other CBOR value, raw.
//! - `value_ends` (u32 per value): cumulative byte end of each value in `data`.
use crate::codec::{check_crc, Reader};
use crate::positioned::{rank, Granules, RowError};
use crate::rowset::check_derived_header;
use crate::{FileHeader, FileKind, FormatError};
use ciborium::Value;
use roaring::RoaringBitmap;

/// CBOR tag of an RFC 8746 little-endian f32 array.
pub const TAG_F32_LE_ARRAY: u64 = 85;
const BODY_FIXED: usize = 36;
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
    /// The Projection could not represent the field (e.g. a duplicated key): read the payload.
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
        self.check()?;
        let mut present = Vec::with_capacity(self.present.serialized_size());
        self.present
            .serialize_into(&mut present)
            .expect("writing to a Vec cannot fail");
        let mut out = self.header.encode(FileKind::FieldProjection).to_vec();
        let body = out.len();
        out.extend_from_slice(&self.field_id.to_le_bytes());
        out.extend_from_slice(&[0, 0]);
        out.extend_from_slice(&self.last_seq.to_le_bytes());
        out.extend_from_slice(&self.first_put_seq.to_le_bytes());
        for n in [
            self.row_kinds.len(),
            self.value_types.len(),
            self.data.len(),
            present.len(),
        ] {
            out.extend_from_slice(&(n as u32).to_le_bytes());
        }
        out.extend_from_slice(&present);
        out.extend_from_slice(&self.row_kinds);
        self.row_ends
            .iter()
            .for_each(|e| out.extend_from_slice(&e.to_le_bytes()));
        out.extend_from_slice(&self.value_types);
        self.value_ends
            .iter()
            .for_each(|e| out.extend_from_slice(&e.to_le_bytes()));
        out.extend_from_slice(&self.data);
        let crc = crc32c::crc32c(&out[body..]);
        out.extend_from_slice(&crc.to_le_bytes());
        Ok(out)
    }

    pub fn decode(buf: &[u8]) -> Result<Self, FormatError> {
        let header = FileHeader::decode(buf, FileKind::FieldProjection)?;
        check_derived_header(&header)?;
        Self::decode_body(header, body_under_crc(buf)?).map_err(behind_crc)
    }

    fn decode_body(header: FileHeader, body: &[u8]) -> Result<Self, FormatError> {
        let mut r = Reader::new(body);
        let field_id = r.u16()?;
        if r.u16()? != 0 {
            return Err(FormatError::Malformed("reserved projection bits set"));
        }
        let last_seq = r.u64()?;
        let first_put_seq = r.u64()?;
        let rows = r.u32()? as usize;
        let values = r.u32()? as usize;
        let data_len = r.u32()? as usize;
        let present_len = r.u32()? as usize;
        let present = read_bitmap(&mut r, present_len)?;
        let row_kinds = r.bytes(rows)?.to_vec();
        let row_ends = read_u32s(&mut r, rows)?;
        let value_types = r.bytes(values)?.to_vec();
        let value_ends = read_u32s(&mut r, values)?;
        let data = r.bytes(data_len)?.to_vec();
        r.finish()?;
        let p = Self {
            header,
            last_seq,
            field_id,
            first_put_seq,
            present,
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

    /// The put_seqs holding a row, read in place from a file of `file_len` bytes: the header,
    /// the fixed body and the presence bitmap only. The body's CRC covers the whole body, so
    /// these bytes are unverified: for counting rows, never for serving them.
    pub fn put_seqs<E>(
        file_len: u64,
        mut read: impl FnMut(u64, &mut [u8]) -> Result<(), E>,
    ) -> Result<impl Iterator<Item = u64>, RowError<E>> {
        let mut head = [0u8; FileHeader::LEN + BODY_FIXED];
        if file_len < head.len() as u64 {
            return Err(FormatError::Truncated {
                needed: head.len(),
                available: file_len as usize,
            }
            .into());
        }
        read(0, &mut head).map_err(RowError::Read)?;
        check_derived_header(&FileHeader::decode(&head, FileKind::FieldProjection)?)?;
        let mut r = Reader::new(&head[FileHeader::LEN + 12..]);
        let first_put_seq = r.u64()?;
        let present_len = u64::from(Reader::new(&head[head.len() - 4..]).u32()?);
        if head.len() as u64 + present_len > file_len {
            return Err(FormatError::Malformed("presence bitmap past the file's end").into());
        }
        let mut present = vec![0u8; present_len as usize];
        read(head.len() as u64, &mut present).map_err(RowError::Read)?;
        let present = read_bitmap(&mut Reader::new(&present), present.len())?;
        Ok(present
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

/// What a positioned reader keeps of a verified field Projection: its fixed fields, the row
/// offsets and the body's granule CRCs. Rows are read in place ([`FieldIndex::row`]).
pub struct FieldIndex {
    pub header: FileHeader,
    pub last_seq: u64,
    pub field_id: u16,
    pub first_put_seq: u64,
    file_len: u64,
    /// Row offsets (`put_seq - first_put_seq`), ascending: row `r` is `present[r]`.
    present: Vec<u32>,
    /// Body offsets of the columns.
    kinds_at: usize,
    row_ends_at: usize,
    types_at: usize,
    value_ends_at: usize,
    data_at: usize,
    granules: Granules,
}

impl FieldIndex {
    /// Verifies the whole file exactly as [`FieldProjection::decode`] does, then keeps the
    /// index, with a CRC per `granule` bytes of the body.
    pub fn verify(buf: &[u8], granule: usize) -> Result<Self, FormatError> {
        let p = FieldProjection::decode(buf)?;
        let granules = Granules::new(&buf[FileHeader::LEN..buf.len() - 4], granule)?;
        let (rows, values) = (p.row_kinds.len(), p.value_types.len());
        let kinds_at = BODY_FIXED + p.present.serialized_size();
        let row_ends_at = kinds_at + rows;
        let types_at = row_ends_at + 4 * rows;
        let value_ends_at = types_at + values;
        Ok(Self {
            header: p.header,
            last_seq: p.last_seq,
            field_id: p.field_id,
            first_put_seq: p.first_put_seq,
            file_len: buf.len() as u64,
            present: p.present.iter().collect(),
            kinds_at,
            row_ends_at,
            types_at,
            value_ends_at,
            data_at: value_ends_at + 4 * values,
            granules,
        })
    }

    /// Length of the verified file: a file of another length at its path is another file.
    pub fn file_len(&self) -> u64 {
        self.file_len
    }

    /// Byte capacity of each heap buffer the index holds, for budget accounting.
    pub fn heap_buffers(&self) -> [usize; 2] {
        [4 * self.present.capacity(), self.granules.heap_bytes()]
    }

    /// The field in the Put at `put_seq`, read in place through `read` (file offset, buffer),
    /// `None` if that Put lacks it. Reads only the granules holding the row's column entries
    /// and values, and refuses any whose bytes differ from the verified file.
    pub fn row<E>(
        &self,
        put_seq: u64,
        mut read: impl FnMut(u64, &mut [u8]) -> Result<(), E>,
    ) -> Result<Option<FieldRow>, RowError<E>> {
        let Some((_, Ok(r))) = rank(&self.present, self.first_put_seq, put_seq) else {
            return Ok(None);
        };
        let g = &self.granules;
        let kind = g.read(self.kinds_at + r, self.kinds_at + r + 1, &mut read)?[0];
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
        if a > b || !kind_fits(kind, b - a) {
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
        // The granules match the verified file, so this holds; checked so a bug cannot panic.
        if ends.first().is_some_and(|&e| e < start) || ends.windows(2).any(|w| w[0] > w[1]) {
            return Err(FormatError::Malformed("projection offsets not ascending").into());
        }
        let end = ends.last().copied().unwrap_or(start);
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

/// The bytes between the file header and the trailing CRC, once the CRC checks out.
pub(crate) fn body_under_crc(buf: &[u8]) -> Result<&[u8], FormatError> {
    let needed = FileHeader::LEN + BODY_FIXED + 4;
    if buf.len() < needed {
        return Err(FormatError::Truncated {
            needed,
            available: buf.len(),
        });
    }
    let body = &buf[FileHeader::LEN..buf.len() - 4];
    check_crc(
        body,
        u32::from_le_bytes(buf[buf.len() - 4..].try_into().unwrap()),
    )?;
    Ok(body)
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

//! Raw-vector Projection: one vector field's f32 rows for the Puts of one seq range.
//!
//! Layout: `FileHeader(PDSV) | body | crc32c u32`, the CRC over the body. The body is
//! `field_id u16 | layout u8 | reserved u8 | dims u32 | last_seq u64 | first_put_seq u64 |
//! span u32 | present_len u32 | invalid_len u32 | present | invalid | rows`:
//! - `present` and `invalid`: disjoint Roaring bitmaps of `put_seq - first_put_seq`. Invalid
//!   rows had other dimensions than `dims`, or the field twice in one Put: the reader must use
//!   the canonical record. `span` is one past the largest offset in either.
//! - layout 1 (dense): `span` rows of `dims` little-endian f32, the row of `put_seq` at
//!   `put_seq - first_put_seq`; rows not present are zero.
//! - layout 2 (sparse): one row per present offset, in order, found by rank.
use crate::codec::Reader;
use crate::limits::MAX_VECTOR_DIMS;
use crate::positioned::{rank, Granules, RowError};
use crate::projection::{behind_crc, body_under_crc, read_bitmap, rows_in_range};
use crate::rowset::check_derived_header;
use crate::{FileHeader, FileKind, FormatError};
use roaring::RoaringBitmap;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum VectorLayout {
    Dense,
    Sparse,
}

impl VectorLayout {
    const fn id(self) -> u8 {
        match self {
            VectorLayout::Dense => 1,
            VectorLayout::Sparse => 2,
        }
    }
}

/// A Put's vector: its little-endian f32 bytes, or invalid (read the canonical record).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum VectorRow<'a> {
    Present(&'a [u8]),
    Invalid,
}

#[derive(Debug, Clone, PartialEq)]
pub struct VectorProjection {
    pub header: FileHeader,
    pub last_seq: u64,
    pub field_id: u16,
    pub first_put_seq: u64,
    /// `None` until the first valid row sets it.
    dims: Option<u32>,
    present: RoaringBitmap,
    invalid: RoaringBitmap,
    layout: VectorLayout,
    /// Packed present rows (sparse), or `span` rows (dense, decoded only).
    rows: Vec<u8>,
}

impl VectorProjection {
    pub fn new(header: FileHeader, field_id: u16, first_put_seq: u64) -> Self {
        Self {
            last_seq: header.first_seq,
            header,
            field_id,
            first_put_seq,
            dims: None,
            present: RoaringBitmap::new(),
            invalid: RoaringBitmap::new(),
            layout: VectorLayout::Sparse,
            rows: Vec::new(),
        }
    }

    pub fn dims(&self) -> u32 {
        self.dims.unwrap_or(0)
    }

    pub fn layout(&self) -> VectorLayout {
        self.layout
    }

    pub fn heap_bytes(&self) -> usize {
        self.present.serialized_size() + self.invalid.serialized_size() + self.rows.capacity()
    }

    fn span(&self) -> u32 {
        self.present
            .max()
            .max(self.invalid.max())
            .map_or(0, |m| m.saturating_add(1))
    }

    /// Present rows over the span of put_seq offsets: what a dense layout would fill.
    pub fn fill_ratio(&self) -> f64 {
        match self.span() {
            0 => 0.0,
            span => self.present.len() as f64 / f64::from(span),
        }
    }

    /// Adds the Put at `put_seq`'s vector. Rows go in put_seq order; the same put_seq again
    /// (the field twice in one Put) makes that row invalid.
    pub fn push(&mut self, put_seq: u64, values: &[f32]) -> Result<(), FormatError> {
        assert_eq!(
            self.layout,
            VectorLayout::Sparse,
            "decoded dense projections are read-only"
        );
        // u32::MAX is reserved so that `span`, one past the largest offset, fits a u32.
        let offset = put_seq
            .checked_sub(self.first_put_seq)
            .and_then(|o| u32::try_from(o).ok())
            .filter(|&o| o < u32::MAX)
            .ok_or(FormatError::Malformed(
                "vector put_seq outside the projection's u32 offset range",
            ))?;
        if values.len() > MAX_VECTOR_DIMS {
            return Err(FormatError::VectorTooLarge { dims: values.len() });
        }
        let span = self.span();
        if span > 0 && offset == span - 1 {
            if self.present.remove(offset) {
                self.rows
                    .truncate(self.rows.len() - 4 * self.dims() as usize);
                self.invalid.insert(offset);
            }
            return Ok(());
        }
        if offset < span {
            return Err(FormatError::Malformed("vector rows not in put_seq order"));
        }
        let dims = u32::try_from(values.len())
            .map_err(|_| FormatError::VectorTooLarge { dims: values.len() })?;
        if *self.dims.get_or_insert(dims) != dims {
            self.invalid.insert(offset);
            return Ok(());
        }
        self.present.insert(offset);
        values
            .iter()
            .for_each(|f| self.rows.extend_from_slice(&f.to_le_bytes()));
        Ok(())
    }

    /// Encodes a built projection in `layout`, or a decoded one in its own layout.
    pub fn encode(&self, layout: VectorLayout) -> Result<Vec<u8>, FormatError> {
        check_derived_header(&self.header)?;
        // The decoder's checks: never write what it would refuse (F9).
        self.check()?;
        let span = self.span();
        if self.layout == VectorLayout::Dense && layout != VectorLayout::Dense {
            return Err(FormatError::Malformed(
                "a decoded dense projection re-encodes dense",
            ));
        }
        let bitmap = |b: &RoaringBitmap| {
            let mut out = Vec::with_capacity(b.serialized_size());
            b.serialize_into(&mut out)
                .expect("writing to a Vec cannot fail");
            out
        };
        let (present, invalid) = (bitmap(&self.present), bitmap(&self.invalid));
        let mut out = self.header.encode(FileKind::VectorProjection).to_vec();
        let body = out.len();
        out.extend_from_slice(&self.field_id.to_le_bytes());
        out.push(layout.id());
        out.push(0);
        out.extend_from_slice(&self.dims().to_le_bytes());
        out.extend_from_slice(&self.last_seq.to_le_bytes());
        out.extend_from_slice(&self.first_put_seq.to_le_bytes());
        for n in [span as usize, present.len(), invalid.len()] {
            out.extend_from_slice(&(n as u32).to_le_bytes());
        }
        out.extend_from_slice(&present);
        out.extend_from_slice(&invalid);
        if layout == VectorLayout::Dense && self.layout == VectorLayout::Sparse {
            let row = 4 * self.dims() as usize;
            let mut packed = self.rows.chunks_exact(row.max(1));
            for offset in 0..span {
                match self.present.contains(offset) {
                    true if row > 0 => out.extend_from_slice(packed.next().unwrap()),
                    _ => out.resize(out.len() + row, 0),
                }
            }
        } else {
            out.extend_from_slice(&self.rows);
        }
        let crc = crc32c::crc32c(&out[body..]);
        out.extend_from_slice(&crc.to_le_bytes());
        Ok(out)
    }

    pub fn decode(buf: &[u8]) -> Result<Self, FormatError> {
        let header = FileHeader::decode(buf, FileKind::VectorProjection)?;
        check_derived_header(&header)?;
        Self::decode_body(header, body_under_crc(buf)?).map_err(behind_crc)
    }

    fn decode_body(header: FileHeader, body: &[u8]) -> Result<Self, FormatError> {
        let bad = |m| Err(FormatError::Malformed(m));
        let mut r = Reader::new(body);
        let field_id = r.u16()?;
        let layout = match r.u8()? {
            1 => VectorLayout::Dense,
            2 => VectorLayout::Sparse,
            _ => return bad("unknown vector layout"),
        };
        if r.u8()? != 0 {
            return bad("reserved vector projection bits set");
        }
        let dims = r.u32()?;
        if dims as usize > MAX_VECTOR_DIMS {
            return bad("vector dims over the limit");
        }
        let last_seq = r.u64()?;
        let first_put_seq = r.u64()?;
        let span = r.u32()?;
        let (present_len, invalid_len) = (r.u32()? as usize, r.u32()? as usize);
        let present = read_bitmap(&mut r, present_len)?;
        let invalid = read_bitmap(&mut r, invalid_len)?;
        let row_count = match layout {
            VectorLayout::Dense => u64::from(span),
            VectorLayout::Sparse => present.len(),
        };
        let rows_len = row_count
            .checked_mul(4 * u64::from(dims))
            .and_then(|n| usize::try_from(n).ok())
            .ok_or(FormatError::Malformed(
                "vector rows beyond addressable size",
            ))?;
        let rows = r.bytes(rows_len)?.to_vec();
        r.finish()?;
        let v = Self {
            header,
            last_seq,
            field_id,
            first_put_seq,
            dims: (!present.is_empty() || dims != 0).then_some(dims),
            present,
            invalid,
            layout,
            rows,
        };
        if v.span() != span {
            return bad("vector bitmaps disagree with the span");
        }
        v.check()?;
        Ok(v)
    }

    /// Structural checks shared by encode and decode, so `get` never panics on a forged file.
    fn check(&self) -> Result<(), FormatError> {
        let bad = |m| Err(FormatError::Malformed(m));
        let max = self.present.max().max(self.invalid.max());
        if max == Some(u32::MAX) {
            return bad("vector offset u32::MAX is reserved");
        }
        if !self.present.is_disjoint(&self.invalid) {
            return bad("vector bitmaps overlap");
        }
        if !rows_in_range(&self.header, self.first_put_seq, self.last_seq, max) {
            return bad("vector rows outside its seq range");
        }
        if self.layout == VectorLayout::Dense {
            let row = 4 * self.dims() as usize;
            let absent_nonzero = (0..self.span())
                .filter(|o| !self.present.contains(*o))
                .any(|o| {
                    self.rows[o as usize * row..(o as usize + 1) * row]
                        .iter()
                        .any(|&b| b != 0)
                });
            if absent_nonzero {
                return bad("dense vector row of an absent Put is not zero");
            }
        }
        Ok(())
    }

    /// Every present row in put_seq order, as `(put_seq, little-endian f32 bytes)`.
    pub fn rows(&self) -> impl Iterator<Item = (u64, &[u8])> + '_ {
        let row = 4 * self.dims() as usize;
        self.present.iter().enumerate().map(move |(rank, offset)| {
            let index = match self.layout {
                VectorLayout::Dense => offset as usize,
                VectorLayout::Sparse => rank,
            };
            // `check` keeps every offset's put_seq inside the file's range.
            (
                self.first_put_seq + u64::from(offset),
                &self.rows[index * row..(index + 1) * row],
            )
        })
    }

    /// The put_seqs of invalid rows, in order: read their vectors from the canonical record.
    pub fn invalid_rows(&self) -> impl Iterator<Item = u64> + '_ {
        self.invalid
            .iter()
            .map(|o| self.first_put_seq + u64::from(o))
    }

    /// The vector of the Put at `put_seq`, `None` if it has none (or is not a Put).
    pub fn get(&self, put_seq: u64) -> Option<VectorRow<'_>> {
        let offset = u32::try_from(put_seq.checked_sub(self.first_put_seq)?).ok()?;
        if self.invalid.contains(offset) {
            return Some(VectorRow::Invalid);
        }
        if !self.present.contains(offset) {
            return None;
        }
        let row = 4 * self.dims() as usize;
        let index = match self.layout {
            VectorLayout::Dense => offset as usize,
            VectorLayout::Sparse => self.present.rank(offset) as usize - 1,
        };
        Some(VectorRow::Present(
            &self.rows[index * row..(index + 1) * row],
        ))
    }
}

/// Fixed fields of a vector Projection's body, before its bitmaps.
const BODY_FIXED: usize = 36;

/// A vector row read in place: its little-endian f32 bytes, or invalid.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum VectorRowBuf {
    Present(Vec<u8>),
    Invalid,
}

/// What a positioned reader keeps of a verified vector Projection: its fixed fields, the row
/// offsets and the body's granule CRCs. Rows are read in place ([`VectorIndex::row`]).
pub struct VectorIndex {
    pub header: FileHeader,
    pub last_seq: u64,
    pub field_id: u16,
    pub first_put_seq: u64,
    file_len: u64,
    dims: u32,
    layout: VectorLayout,
    /// Ascending offsets of present and invalid rows.
    present: Vec<u32>,
    invalid: Vec<u32>,
    /// Body offset of the rows.
    rows_at: usize,
    granules: Granules,
}

impl VectorIndex {
    /// Verifies the whole file exactly as [`VectorProjection::decode`] does, then keeps the
    /// index, with a CRC per `granule` bytes of the body.
    pub fn verify(buf: &[u8], granule: usize) -> Result<Self, FormatError> {
        let v = VectorProjection::decode(buf)?;
        let granules = Granules::new(&buf[FileHeader::LEN..buf.len() - 4], granule)?;
        Ok(Self {
            header: v.header,
            last_seq: v.last_seq,
            field_id: v.field_id,
            first_put_seq: v.first_put_seq,
            file_len: buf.len() as u64,
            dims: v.dims(),
            layout: v.layout,
            rows_at: BODY_FIXED + v.present.serialized_size() + v.invalid.serialized_size(),
            present: v.present.iter().collect(),
            invalid: v.invalid.iter().collect(),
            granules,
        })
    }

    pub fn dims(&self) -> u32 {
        self.dims
    }

    /// Length of the verified file: a file of another length at its path is another file.
    pub fn file_len(&self) -> u64 {
        self.file_len
    }

    /// Byte capacity of each heap buffer the index holds, for budget accounting.
    pub fn heap_buffers(&self) -> [usize; 3] {
        [
            4 * self.present.capacity(),
            4 * self.invalid.capacity(),
            self.granules.heap_bytes(),
        ]
    }

    /// The vector of the Put at `put_seq`, read in place through `read` (file offset, buffer),
    /// `None` if it has none. Reads only the granules holding the row, and refuses any whose
    /// bytes differ from the verified file.
    pub fn row<E>(
        &self,
        put_seq: u64,
        mut read: impl FnMut(u64, &mut [u8]) -> Result<(), E>,
    ) -> Result<Option<VectorRowBuf>, RowError<E>> {
        let Some((offset, found)) = rank(&self.present, self.first_put_seq, put_seq) else {
            return Ok(None);
        };
        if self.invalid.binary_search(&offset).is_ok() {
            return Ok(Some(VectorRowBuf::Invalid));
        }
        let Ok(r) = found else {
            return Ok(None);
        };
        let row = 4 * self.dims as usize;
        let index = match self.layout {
            VectorLayout::Dense => offset as usize,
            VectorLayout::Sparse => r,
        };
        let start = self.rows_at + index * row;
        let bytes = self.granules.read(start, start + row, &mut read)?;
        Ok(Some(VectorRowBuf::Present(bytes)))
    }
}

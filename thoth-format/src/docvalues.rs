//! Sorted numeric docvalues: one field's numbers over one Segment as `(value, ordinal)` entries
//! sorted by value, for range filters. Layout (`PDSN`): `FileHeader | blocks | directory |
//! IndexFooter` (see [`crate::index`]).
//!
//! Integers and floats are separate runs, integers first, each sorted by an order-preserving
//! `u64` key: an integer's two's complement with the sign bit flipped, a float's IEEE bits with
//! the sign bit flipped when positive and every bit flipped when negative. NaN and `-0.0` are
//! never stored (the builder skips NaN and writes `-0.0` as `0.0`). A block is up to
//! `block_size` entries `(key u64 | ordinal u32)` of one run, strictly increasing; every block
//! but a run's last is full. The directory, resident while the file is open, is `block_count
//! u32 | (kind u8 | count u32 | first_key u64 | last_key u64 | crc32c u32)*`, kind 1 for
//! integers and 2 for floats; blocks follow each other from the header's end.
use crate::codec::{check_crc, Reader};
use crate::index::IndexFooter;
use crate::projection::behind_crc;
use crate::rowset::check_derived_header;
use crate::{FileHeader, FileKind, FormatError};
use serde::{Deserialize, Serialize};
use std::cmp::Ordering;

fn bad<T>(m: &'static str) -> Result<T, FormatError> {
    Err(FormatError::Malformed(m))
}

const INT: u8 = 1;
const FLOAT: u8 = 2;
const ENTRY_LEN: usize = 12;
const BLOCK_REF_LEN: usize = 25;

/// A number a filter compares: integers and floats compare exactly with each other.
#[derive(Debug, Clone, Copy, PartialEq, Serialize, Deserialize)]
pub enum Number {
    Int(i64),
    Float(f64),
}

impl Number {
    fn kind(self) -> u8 {
        match self {
            Number::Int(_) => INT,
            Number::Float(_) => FLOAT,
        }
    }

    /// The order-preserving key within its kind.
    fn key(self) -> u64 {
        match self {
            Number::Int(i) => (i as u64) ^ (1 << 63),
            Number::Float(f) => {
                let bits = f.to_bits();
                if bits >> 63 == 1 {
                    !bits
                } else {
                    bits | (1 << 63)
                }
            }
        }
    }

    fn from_key(kind: u8, key: u64) -> Result<Self, FormatError> {
        match kind {
            INT => Ok(Number::Int((key ^ (1 << 63)) as i64)),
            FLOAT => {
                let bits = if key >> 63 == 1 {
                    key & !(1 << 63)
                } else {
                    !key
                };
                let f = f64::from_bits(bits);
                if f.is_nan() || bits == (-0.0f64).to_bits() {
                    return bad("numeric index holds NaN or -0.0");
                }
                Ok(Number::Float(f))
            }
            _ => bad("unknown numeric kind"),
        }
    }

    /// The order a [`NumericIndexWriter`] takes entries in: kind (integers first), then an
    /// order-preserving key.
    pub fn sort_key(self) -> (u8, u64) {
        (self.kind(), self.key())
    }

    /// The number of a [`Self::sort_key`]; NaN and `-0.0` are refused.
    pub fn from_sort_key(kind: u8, key: u64) -> Result<Self, FormatError> {
        Self::from_key(kind, key)
    }

    /// Exact numeric order, `None` when either is NaN.
    pub fn cmp_exact(self, other: Number) -> Option<Ordering> {
        match (self, other) {
            (Number::Int(a), Number::Int(b)) => Some(a.cmp(&b)),
            (Number::Float(a), Number::Float(b)) => a.partial_cmp(&b),
            (Number::Int(a), Number::Float(b)) => cmp_int_float(a, b),
            (Number::Float(a), Number::Int(b)) => cmp_int_float(b, a).map(Ordering::reverse),
        }
    }
}

fn cmp_int_float(i: i64, f: f64) -> Option<Ordering> {
    const TWO_63: f64 = 9_223_372_036_854_775_808.0;
    if f.is_nan() {
        return None;
    }
    if f >= TWO_63 {
        return Some(Ordering::Less);
    }
    if f < -TWO_63 {
        return Some(Ordering::Greater);
    }
    let t = f.trunc();
    // |t| < 2^63, so the cast is exact.
    Some(i.cmp(&(t as i64)).then_with(|| {
        if f > t {
            Ordering::Less
        } else if f < t {
            Ordering::Greater
        } else {
            Ordering::Equal
        }
    }))
}

/// One block as the directory lists it.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct NumericBlockRef {
    pub count: u32,
    pub first: Number,
    pub last: Number,
    pub offset: u64,
    pub crc: u32,
}

impl NumericBlockRef {
    pub fn byte_len(&self) -> u64 {
        u64::from(self.count) * ENTRY_LEN as u64
    }
}

/// The resident block directory of a numeric index.
#[derive(Debug, Clone, PartialEq, Default)]
pub struct NumericDirectory {
    /// Integer blocks, then float blocks, each run in value order.
    pub blocks: Vec<NumericBlockRef>,
}

impl NumericDirectory {
    pub fn decode(dir: &[u8], footer: &IndexFooter) -> Result<Self, FormatError> {
        if dir.len() != footer.dir_len as usize {
            return bad("numeric directory length disagrees with the footer");
        }
        check_crc(dir, footer.dir_crc)?;
        Self::decode_checked(dir, footer).map_err(behind_crc)
    }

    fn decode_checked(dir: &[u8], footer: &IndexFooter) -> Result<Self, FormatError> {
        let mut r = Reader::new(dir);
        let n = r.u32()? as usize;
        let mut blocks: Vec<NumericBlockRef> =
            Vec::with_capacity(n.min(r.remaining() / BLOCK_REF_LEN));
        let (mut offset, mut entries) = (FileHeader::LEN as u64, 0u64);
        let mut prev: Option<(u8, u64, u32)> = None;
        for _ in 0..n {
            let kind = r.u8()?;
            let count = r.u32()?;
            let (first_key, last_key) = (r.u64()?, r.u64()?);
            let crc = r.u32()?;
            let b = NumericBlockRef {
                count,
                first: Number::from_key(kind, first_key)?,
                last: Number::from_key(kind, last_key)?,
                offset,
                crc,
            };
            let ordered = match prev {
                None => true,
                // A run's blocks are full but for its last, and keys never go back.
                Some((k, last, c)) if k == kind => c == footer.block_size && last <= first_key,
                Some((k, _, _)) => k < kind,
            };
            if !ordered || count == 0 || count > footer.block_size || first_key > last_key {
                return bad("numeric blocks out of order or size");
            }
            offset += b.byte_len();
            entries += u64::from(count);
            prev = Some((kind, last_key, count));
            blocks.push(b);
        }
        r.finish()?;
        if offset != footer.dir_offset || entries != footer.entry_count {
            return bad("numeric blocks disagree with the footer");
        }
        Ok(Self { blocks })
    }

    pub fn heap_bytes(&self) -> usize {
        self.blocks.capacity() * std::mem::size_of::<NumericBlockRef>()
    }
}

/// Decodes one block's `(value, ordinal)` entries.
pub fn decode_numeric_block(
    bytes: &[u8],
    block: &NumericBlockRef,
    rowset_len: u64,
) -> Result<Vec<(Number, u32)>, FormatError> {
    if bytes.len() as u64 != block.byte_len() {
        return bad("numeric block length disagrees with the directory");
    }
    check_crc(bytes, block.crc)?;
    let kind = block.first.kind();
    let mut out = Vec::with_capacity(block.count as usize);
    let mut prev: Option<(u64, u32)> = None;
    for e in bytes.as_chunks::<ENTRY_LEN>().0 {
        let key = u64::from_le_bytes(e[..8].try_into().unwrap());
        let ordinal = u32::from_le_bytes(e[8..].try_into().unwrap());
        if prev.is_some_and(|p| p >= (key, ordinal)) || u64::from(ordinal) >= rowset_len {
            return bad("numeric entries out of order or beyond the Rowset");
        }
        out.push((Number::from_key(kind, key)?, ordinal));
        prev = Some((key, ordinal));
    }
    let (first, last) = (out.first().map(|e| e.0.key()), prev.map(|p| p.0));
    if first != Some(block.first.key()) || last != Some(block.last.key()) {
        return bad("numeric block disagrees with the directory");
    }
    Ok(out)
}

/// Streams a numeric index: the header, then blocks as entries arrive in strictly increasing
/// `(kind, key, ordinal)` order (integers before floats), then [`NumericIndexWriter::finish`]'s
/// directory and footer. It holds one block and the directory; each block, the directory and
/// the footer are decoded before they are handed out (F9).
pub struct NumericIndexWriter {
    header: FileHeader,
    footer: IndexFooter,
    block: Vec<u8>,
    block_entries: u32,
    first: Option<Number>,
    last: Option<(u8, u64, u32)>,
    dir: Vec<u8>,
    blocks: u32,
    /// Offset of the next block.
    end: u64,
}

impl NumericIndexWriter {
    /// `footer` gives the field, block size, Rowset and `doc_count`; the writer fills the rest.
    pub fn new(header: FileHeader, footer: IndexFooter) -> Result<Self, FormatError> {
        check_derived_header(&header)?;
        if footer.block_size == 0 || footer.block_size > crate::limits::MAX_INDEX_BLOCK_ENTRIES {
            return bad("numeric block size out of range");
        }
        Ok(Self {
            header,
            footer,
            block: Vec::new(),
            block_entries: 0,
            first: None,
            last: None,
            dir: Vec::new(),
            blocks: 0,
            end: FileHeader::LEN as u64,
        })
    }

    pub fn header_bytes(&self) -> [u8; FileHeader::LEN] {
        self.header.encode(FileKind::NumericIndex)
    }

    /// Replaces the footer's `doc_count`, for a merge that learns it as it reads.
    pub fn set_doc_count(&mut self, doc_count: u64) {
        self.footer.doc_count = doc_count;
    }

    /// Adds the next entry; a filled block is appended to `out`. A refused entry changes
    /// nothing.
    pub fn push(&mut self, n: Number, ordinal: u32, out: &mut Vec<u8>) -> Result<(), FormatError> {
        if matches!(n, Number::Float(f) if f.is_nan() || f.to_bits() == (-0.0f64).to_bits())
            || u64::from(ordinal) >= self.footer.rowset_len
        {
            return bad("numeric entry NaN, -0.0 or beyond the Rowset");
        }
        let at = (n.kind(), n.key(), ordinal);
        if self.last.is_some_and(|l| l >= at) {
            return bad("numeric entries not strictly increasing");
        }
        if self.last.is_some_and(|l| l.0 != at.0) {
            self.close_block(out)?;
        }
        self.block.extend_from_slice(&n.key().to_le_bytes());
        self.block.extend_from_slice(&ordinal.to_le_bytes());
        self.first.get_or_insert(n);
        self.block_entries += 1;
        self.last = Some(at);
        self.footer.entry_count += 1;
        if self.block_entries == self.footer.block_size {
            self.close_block(out)?;
        }
        Ok(())
    }

    fn close_block(&mut self, out: &mut Vec<u8>) -> Result<(), FormatError> {
        let (Some(first), Some((kind, key, _))) = (self.first.take(), self.last) else {
            return Ok(());
        };
        let b = NumericBlockRef {
            count: self.block_entries,
            first,
            last: Number::from_key(kind, key)?,
            offset: self.end,
            crc: crc32c::crc32c(&self.block),
        };
        decode_numeric_block(&self.block, &b, self.footer.rowset_len)?;
        self.dir.push(kind);
        self.dir.extend_from_slice(&b.count.to_le_bytes());
        self.dir.extend_from_slice(&first.key().to_le_bytes());
        self.dir.extend_from_slice(&key.to_le_bytes());
        self.dir.extend_from_slice(&b.crc.to_le_bytes());
        out.extend_from_slice(&self.block);
        self.end += self.block.len() as u64;
        self.block.clear();
        self.block_entries = 0;
        self.blocks += 1;
        Ok(())
    }

    /// Bytes held: the open block and the directory.
    pub fn heap_bytes(&self) -> usize {
        self.block.capacity() + self.dir.capacity()
    }

    /// Closes the last block into `out`; returns the directory and footer, which end the file.
    pub fn finish(mut self, out: &mut Vec<u8>) -> Result<Vec<u8>, FormatError> {
        self.close_block(out)?;
        let mut d = self.blocks.to_le_bytes().to_vec();
        d.extend_from_slice(&self.dir);
        let f = &mut self.footer;
        f.pages_offset = self.end;
        f.dir_offset = self.end;
        f.dir_len =
            u32::try_from(d.len()).map_err(|_| FormatError::Malformed("directory beyond 4 GiB"))?;
        f.dir_crc = crc32c::crc32c(&d);
        let footer = f.encode();
        let file_len = self.end + u64::from(f.dir_len) + IndexFooter::LEN as u64;
        let checked = IndexFooter::decode(&footer, file_len, FileKind::NumericIndex)?;
        NumericDirectory::decode(&d, &checked)?;
        d.extend_from_slice(&footer);
        Ok(d)
    }
}

/// Encodes a numeric index of `entries` (any order, duplicates merged) in one buffer.
pub fn encode_numeric_index(
    header: FileHeader,
    footer: IndexFooter,
    mut entries: Vec<(Number, u32)>,
) -> Result<Vec<u8>, FormatError> {
    entries.sort_unstable_by_key(|(n, o)| (n.kind(), n.key(), *o));
    entries.dedup_by_key(|(n, o)| (n.kind(), n.key(), *o));
    let mut w = NumericIndexWriter::new(header, footer)?;
    let mut out = w.header_bytes().to_vec();
    for (n, o) in entries {
        w.push(n, o, &mut out)?;
    }
    let tail = w.finish(&mut out)?;
    out.extend_from_slice(&tail);
    crate::index::verify_index_file(&out, FileKind::NumericIndex)?;
    Ok(out)
}

//! BM25 postings of one term: `blocks | skip table`, read block by block for block-max WAND.
//! The skip table follows the blocks so a writer streams each block as it fills.
//!
//! The skip table has one entry per block of `block_size` postings (the last block holds the
//! rest): `last_ordinal u32 | max_tf u32 | min_len u32 | len u32 | crc32c u32`. `max_tf` and
//! `min_len` are the block's largest term frequency and smallest field length, so
//! `bm25(max_tf, min_len)` bounds every score in the block for any `k1`, `b` and average length.
//! The term's lexicon entry holds the skip table's CRC; each entry holds its block's.
//!
//! A block is `(ordinal | tf | len)` per posting as LEB128 `u32`s: the first ordinal absolute,
//! the rest as gaps of at least 1. `len` is the document's field length in terms. Positions are
//! not stored (the footer's reserved flag).
use crate::codec::{check_crc, put_varint, Reader};
use crate::index::{PayloadInfo, TermEntry, TermPayload};
use crate::limits::MAX_INDEX_BLOCK_ENTRIES;
use crate::projection::behind_crc;
use crate::FormatError;

fn bad<T>(m: &'static str) -> Result<T, FormatError> {
    Err(FormatError::Malformed(m))
}

/// One document of a term's postings.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Posting {
    pub ordinal: u32,
    /// Occurrences of the term in the field, at least 1.
    pub tf: u32,
    /// The field's length in terms, at least `tf`.
    pub len: u32,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SkipEntry {
    pub last_ordinal: u32,
    pub max_tf: u32,
    pub min_len: u32,
    pub len: u32,
    pub crc: u32,
}

pub const SKIP_ENTRY_LEN: usize = 20;
/// A posting takes 3 to 15 bytes.
const POSTING_MIN: usize = 3;
const POSTING_MAX: usize = 15;

/// Blocks of a term with `count` postings.
pub fn block_count(count: u32, block_size: u32) -> usize {
    count.div_ceil(block_size.max(1)) as usize
}

/// Postings in block `i` of a term with `count` postings.
pub fn block_postings(count: u32, block_size: u32, i: usize) -> usize {
    let before = i as u64 * u64::from(block_size);
    (u64::from(count).saturating_sub(before)).min(block_size.into()) as usize
}

/// Bytes of a term's skip table.
pub fn skip_table_len(count: u32, block_size: u32) -> usize {
    block_count(count, block_size) * SKIP_ENTRY_LEN
}

/// Bytes of `entry`'s skip table, refused when they exceed its payload: a forged count must
/// not size a read.
pub fn skip_table_bytes(entry: &TermEntry, block_size: u32) -> Result<usize, FormatError> {
    let n = skip_table_len(entry.count, block_size);
    if block_size == 0 || n > entry.len as usize {
        return bad("skip table longer than its postings");
    }
    Ok(n)
}

/// Streams one term's postings: each block as it fills, then the skip table. Every block and
/// the table are decoded before they are written (F9); a refused posting changes nothing.
pub struct PostingsWriter {
    block_size: u32,
    rowset_len: u64,
    block: Vec<u8>,
    docs: usize,
    max_tf: u32,
    min_len: u32,
    /// Last ordinal of the term, and of the blocks before the open one.
    prev: Option<u32>,
    prev_block: Option<u32>,
    skips: Vec<SkipEntry>,
    len: u64,
    count: u32,
}

impl PostingsWriter {
    pub fn new(block_size: u32, rowset_len: u64) -> Result<Self, FormatError> {
        if !(1..=MAX_INDEX_BLOCK_ENTRIES).contains(&block_size) {
            return bad("postings block size out of range");
        }
        Ok(Self {
            block_size,
            rowset_len,
            block: Vec::new(),
            docs: 0,
            max_tf: 0,
            min_len: u32::MAX,
            prev: None,
            prev_block: None,
            skips: Vec::new(),
            len: 0,
            count: 0,
        })
    }

    /// Adds the next posting; a filled block is appended to `out`.
    pub fn push(&mut self, p: Posting, out: &mut Vec<u8>) -> Result<(), FormatError> {
        if self.prev.is_some_and(|q| q >= p.ordinal)
            || u64::from(p.ordinal) >= self.rowset_len
            || p.tf == 0
            || p.len < p.tf
            || self.count == u32::MAX
        {
            return bad(
                "postings not strictly increasing, beyond the Rowset, or tf outside 1..=len",
            );
        }
        match self.prev.filter(|_| self.docs > 0) {
            None => put_varint(&mut self.block, p.ordinal),
            Some(q) => put_varint(&mut self.block, p.ordinal - q),
        }
        put_varint(&mut self.block, p.tf);
        put_varint(&mut self.block, p.len);
        self.docs += 1;
        self.count += 1;
        self.max_tf = self.max_tf.max(p.tf);
        self.min_len = self.min_len.min(p.len);
        self.prev = Some(p.ordinal);
        if self.docs == self.block_size as usize {
            self.close_block(out)?;
        }
        Ok(())
    }

    fn close_block(&mut self, out: &mut Vec<u8>) -> Result<(), FormatError> {
        let skip = SkipEntry {
            last_ordinal: self.prev.expect("a block holds a posting"),
            max_tf: self.max_tf,
            min_len: self.min_len,
            len: self.block.len() as u32,
            crc: crc32c::crc32c(&self.block),
        };
        decode_postings_block(&self.block, &skip, self.docs, self.prev_block)?;
        out.extend_from_slice(&self.block);
        self.len += self.block.len() as u64;
        self.block.clear();
        self.skips.push(skip);
        (self.docs, self.max_tf, self.min_len) = (0, 0, u32::MAX);
        self.prev_block = self.prev;
        Ok(())
    }

    /// Bytes held: the open block and the skip entries so far.
    pub fn heap_bytes(&self) -> usize {
        self.block.capacity() + self.skips.capacity() * std::mem::size_of::<SkipEntry>()
    }

    /// Closes the last block and appends the skip table to `out`; what the lexicon records.
    pub fn finish(mut self, out: &mut Vec<u8>) -> Result<PayloadInfo, FormatError> {
        if self.docs > 0 {
            self.close_block(out)?;
        }
        if self.count == 0 {
            return bad("a term without postings");
        }
        let mut table = Vec::with_capacity(self.skips.len() * SKIP_ENTRY_LEN);
        for s in &self.skips {
            for v in [s.last_ordinal, s.max_tf, s.min_len, s.len, s.crc] {
                table.extend_from_slice(&v.to_le_bytes());
            }
        }
        let len = u32::try_from(self.len + table.len() as u64)
            .map_err(|_| FormatError::Malformed("postings beyond 4 GiB"))?;
        let info = PayloadInfo {
            len,
            count: self.count,
            crc: crc32c::crc32c(&table),
        };
        let entry = TermEntry {
            offset: 0,
            len,
            count: info.count,
            crc: info.crc,
        };
        decode_skip_table(&table, &entry, self.block_size, self.rowset_len)?;
        out.extend_from_slice(&table);
        Ok(info)
    }
}

/// A term's whole postings in one buffer, through [`PostingsWriter`].
pub fn encode_postings(
    postings: &[Posting],
    block_size: u32,
    rowset_len: u64,
) -> Result<TermPayload, FormatError> {
    let mut w = PostingsWriter::new(block_size, rowset_len)?;
    let mut bytes = Vec::new();
    for p in postings {
        w.push(*p, &mut bytes)?;
    }
    let info = w.finish(&mut bytes)?;
    Ok(TermPayload {
        bytes,
        count: info.count,
        crc: info.crc,
    })
}

/// Decodes a term's skip table, `table` being the last [`skip_table_len`] bytes of its payload.
pub fn decode_skip_table(
    table: &[u8],
    entry: &TermEntry,
    block_size: u32,
    rowset_len: u64,
) -> Result<Vec<SkipEntry>, FormatError> {
    if block_size == 0 || table.len() != skip_table_len(entry.count, block_size) {
        return bad("skip table length disagrees with its term");
    }
    check_crc(table, entry.crc)?;
    let mut r = Reader::new(table);
    let n = block_count(entry.count, block_size);
    let mut out: Vec<SkipEntry> = Vec::with_capacity(n);
    let mut total = table.len() as u64;
    for i in 0..n {
        let s = SkipEntry {
            last_ordinal: r.u32()?,
            max_tf: r.u32()?,
            min_len: r.u32()?,
            len: r.u32()?,
            crc: r.u32()?,
        };
        let docs = block_postings(entry.count, block_size, i);
        let ordered = out.last().is_none_or(|p| p.last_ordinal < s.last_ordinal);
        if !ordered
            || u64::from(s.last_ordinal) >= rowset_len
            || s.max_tf == 0
            || s.min_len == 0
            || !(docs * POSTING_MIN..=docs * POSTING_MAX).contains(&(s.len as usize))
        {
            return bad("skip entry out of range or order");
        }
        total += u64::from(s.len);
        out.push(s);
    }
    if total != u64::from(entry.len) {
        return bad("postings blocks do not fill their term's payload");
    }
    Ok(out)
}

/// Decodes block `i` of a term (`docs` postings) after its predecessor's `prev_last` ordinal.
pub fn decode_postings_block(
    bytes: &[u8],
    skip: &SkipEntry,
    docs: usize,
    prev_last: Option<u32>,
) -> Result<Vec<Posting>, FormatError> {
    if bytes.len() != skip.len as usize {
        return bad("postings block length disagrees with its skip entry");
    }
    check_crc(bytes, skip.crc)?;
    decode_block_checked(bytes, skip, docs, prev_last).map_err(behind_crc)
}

fn decode_block_checked(
    bytes: &[u8],
    skip: &SkipEntry,
    docs: usize,
    prev_last: Option<u32>,
) -> Result<Vec<Posting>, FormatError> {
    let mut r = Reader::new(bytes);
    let mut out = Vec::with_capacity(docs.min(bytes.len() / POSTING_MIN));
    let mut prev = prev_last;
    for i in 0..docs {
        let v = r.varint()?;
        let ordinal = if i == 0 {
            if prev.is_some_and(|p| v <= p) {
                return bad("postings block overlaps its predecessor");
            }
            v
        } else {
            if v == 0 {
                return bad("postings gap of zero");
            }
            prev.expect("set by the first posting")
                .checked_add(v)
                .ok_or(FormatError::Malformed("postings ordinal overflows"))?
        };
        let (tf, len) = (r.varint()?, r.varint()?);
        if tf == 0 || len < tf {
            return bad("posting tf outside 1..=len");
        }
        out.push(Posting { ordinal, tf, len });
        prev = Some(ordinal);
    }
    r.finish()?;
    let max_tf = out.iter().map(|p| p.tf).max();
    let min_len = out.iter().map(|p| p.len).min();
    if prev != Some(skip.last_ordinal)
        || max_tf != Some(skip.max_tf)
        || min_len != Some(skip.min_len)
    {
        return bad("postings block disagrees with its skip entry");
    }
    Ok(out)
}

fn decode_all(
    payload: &[u8],
    entry: &TermEntry,
    block_size: u32,
    rowset_len: u64,
) -> Result<Vec<Posting>, FormatError> {
    if payload.len() != entry.len as usize {
        return bad("postings length disagrees with its term");
    }
    let table_len = skip_table_bytes(entry, block_size)?;
    let table = &payload[payload.len() - table_len..];
    let skips = decode_skip_table(table, entry, block_size, rowset_len)?;
    let mut out = Vec::with_capacity(entry.count as usize);
    let mut at = 0;
    let mut prev = None;
    for (i, s) in skips.iter().enumerate() {
        let end = at + s.len as usize;
        let docs = block_postings(entry.count, block_size, i);
        out.extend(decode_postings_block(&payload[at..end], s, docs, prev)?);
        prev = Some(s.last_ordinal);
        at = end;
    }
    Ok(out)
}

/// Decodes a whole term's postings: what encoders and file verification run.
pub(crate) fn verify_postings(
    payload: &[u8],
    entry: &TermEntry,
    block_size: u32,
    rowset_len: u64,
) -> Result<(), FormatError> {
    decode_all(payload, entry, block_size, rowset_len).map(drop)
}

//! BM25 postings of one term in impact tiers (ADR-0014): `blocks | tail`. A tier is a subset
//! of the term's postings, disjoint from the others, in ordinal order over blocks of its own
//! of `block_size` postings (its last holds the rest). The blocks of every tier follow each
//! other in the order they filled, so a writer streams each block as it fills; the tail
//! follows them:
//!
//! `tiers u8 | (count u32 | points u32 | (tf u32 | len u32) × points) per tier |
//! (tier u8 | last_ordinal u32 | max_tf u32 | min_len u32 | len u32 | crc32c u32) per block in
//! payload order | tail_len u32`
//!
//! A tier's points are its frontier: the `(tf, len)` of its postings that no other of its
//! postings beats on both (a higher `tf` in a field no longer), `tf` and `len` strictly
//! increasing. BM25's tf part grows with `tf` and shrinks with `len` for any `k1`, `b` and
//! average length, so its largest value over the tier is at one of them. A block's skip entry
//! holds its last ordinal, its largest term frequency and smallest field length, so
//! `bm25(max_tf, min_len)` bounds every score in the block; its length and CRC. `tail_len`
//! counts the whole tail. The term's lexicon entry holds the tail's CRC; each skip entry holds
//! its block's.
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

/// A skip entry in the tail, its tier first.
pub const SKIP_ENTRY_LEN: usize = 21;
/// Tiers a term has at most.
pub const MAX_TIERS: usize = 4;
/// A posting takes 3 to 15 bytes.
const POSTING_MIN: usize = 3;
const POSTING_MAX: usize = 15;
/// The shortest tail: one tier of one point and one block.
const TAIL_MIN: usize = 1 + 8 + 8 + SKIP_ENTRY_LEN + 4;
/// Frontier points per tier [`tail_read_len`] reads room for.
const POINTS_GUESS: usize = 4;

/// One tier of a term as its tail describes it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Tier {
    pub count: u32,
    /// `(tf, len)` with both strictly increasing: see the module docs.
    pub frontier: Vec<(u32, u32)>,
    pub skips: Vec<SkipEntry>,
    /// Each block's offset from the payload's start.
    pub starts: Vec<u64>,
}

/// Blocks of a tier with `count` postings.
pub fn block_count(count: u32, block_size: u32) -> usize {
    count.div_ceil(block_size.max(1)) as usize
}

/// Postings in block `i` of a tier with `count` postings.
pub fn block_postings(count: u32, block_size: u32, i: usize) -> usize {
    let before = i as u64 * u64::from(block_size);
    (u64::from(count).saturating_sub(before)).min(block_size.into()) as usize
}

/// Bytes a reader takes from the end of `entry`'s payload: its tail when no tier's frontier
/// has more than a few points. [`tail_len`] on them says how long the tail is.
pub fn tail_read_len(entry: &TermEntry, block_size: u32) -> usize {
    let blocks = block_count(entry.count, block_size) + MAX_TIERS - 1;
    let guess = 1 + MAX_TIERS * (8 + 8 * POINTS_GUESS) + blocks * SKIP_ENTRY_LEN + 4;
    guess.min(entry.len as usize)
}

/// The length of `entry`'s tail from `end`, the last bytes of its payload; refused when it
/// exceeds the payload, so a forged length never sizes a read.
pub fn tail_len(end: &[u8], entry: &TermEntry) -> Result<usize, FormatError> {
    let Some(at) = end.len().checked_sub(4) else {
        return bad("postings shorter than their tail length");
    };
    let n = u32::from_le_bytes(end[at..].try_into().unwrap()) as usize;
    if !(TAIL_MIN..=entry.len as usize).contains(&n) {
        return bad("postings tail longer than its payload");
    }
    Ok(n)
}

/// Adds a posting's `(tf, len)` to a frontier, dropping the points it beats.
fn add_point(f: &mut Vec<(u32, u32)>, tf: u32, len: u32) {
    // The first point with a tf at least `tf` has the shortest field of those.
    let i = f.partition_point(|&(t, _)| t < tf);
    if f.get(i).is_some_and(|&(_, l)| l <= len) {
        return;
    }
    // Lengths increase, so the points before it with fields at least as long are a suffix.
    let j = f[..i].partition_point(|&(_, l)| l < len);
    let end = i + usize::from(f.get(i).is_some_and(|&(t, _)| t == tf));
    f.splice(j..end, [(tf, len)]);
}

/// The open block of one tier and what its tail entry will say.
#[derive(Default)]
struct TierWriter {
    block: Vec<u8>,
    docs: usize,
    max_tf: u32,
    min_len: u32,
    /// The tier's last ordinal, and that of its blocks before the open one.
    prev: Option<u32>,
    prev_block: Option<u32>,
    count: u32,
    frontier: Vec<(u32, u32)>,
}

/// Streams one term's postings: each tier's block as it fills, then the tail. Every block and
/// the tail are decoded before they are written (F9); a refused posting changes nothing.
pub struct PostingsWriter {
    block_size: u32,
    rowset_len: u64,
    tiers: Vec<TierWriter>,
    /// The term's last ordinal.
    prev: Option<u32>,
    /// Each closed block's tier and skip entry, in payload order.
    skips: Vec<(u8, SkipEntry)>,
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
            tiers: (0..MAX_TIERS).map(|_| TierWriter::default()).collect(),
            prev: None,
            skips: Vec::new(),
            len: 0,
            count: 0,
        })
    }

    /// Adds the next posting of the term to `tier` (0 the highest impact); a filled block is
    /// appended to `out`.
    pub fn push(&mut self, p: Posting, tier: usize, out: &mut Vec<u8>) -> Result<(), FormatError> {
        if self.prev.is_some_and(|q| q >= p.ordinal)
            || u64::from(p.ordinal) >= self.rowset_len
            || p.tf == 0
            || p.len < p.tf
            || self.count == u32::MAX
            || tier >= MAX_TIERS
        {
            return bad(
                "postings not strictly increasing, beyond the Rowset, tf outside 1..=len, or \
                 tier out of range",
            );
        }
        let t = &mut self.tiers[tier];
        if t.docs == 0 {
            t.min_len = u32::MAX;
        }
        match t.prev.filter(|_| t.docs > 0) {
            None => put_varint(&mut t.block, p.ordinal),
            Some(q) => put_varint(&mut t.block, p.ordinal - q),
        }
        put_varint(&mut t.block, p.tf);
        put_varint(&mut t.block, p.len);
        t.docs += 1;
        t.count += 1;
        t.max_tf = t.max_tf.max(p.tf);
        t.min_len = t.min_len.min(p.len);
        t.prev = Some(p.ordinal);
        add_point(&mut t.frontier, p.tf, p.len);
        self.count += 1;
        self.prev = Some(p.ordinal);
        if t.docs == self.block_size as usize {
            self.close_block(tier, out)?;
        }
        Ok(())
    }

    fn close_block(&mut self, tier: usize, out: &mut Vec<u8>) -> Result<(), FormatError> {
        let t = &mut self.tiers[tier];
        let skip = SkipEntry {
            last_ordinal: t.prev.expect("a block holds a posting"),
            max_tf: t.max_tf,
            min_len: t.min_len,
            len: t.block.len() as u32,
            crc: crc32c::crc32c(&t.block),
        };
        decode_postings_block(&t.block, &skip, t.docs, t.prev_block)?;
        out.extend_from_slice(&t.block);
        self.len += t.block.len() as u64;
        t.block.clear();
        (t.docs, t.max_tf) = (0, 0);
        t.prev_block = t.prev;
        self.skips.push((tier as u8, skip));
        Ok(())
    }

    /// Bytes held: the open blocks, the frontiers and the skip entries so far.
    pub fn heap_bytes(&self) -> usize {
        let tiers: usize = self
            .tiers
            .iter()
            .map(|t| t.block.capacity() + t.frontier.capacity() * 8)
            .sum();
        tiers + self.skips.capacity() * std::mem::size_of::<(u8, SkipEntry)>()
    }

    /// Closes the open blocks and appends the tail to `out`; what the lexicon records. Tiers
    /// left empty are left out.
    pub fn finish(mut self, out: &mut Vec<u8>) -> Result<PayloadInfo, FormatError> {
        for tier in 0..MAX_TIERS {
            if self.tiers[tier].docs > 0 {
                self.close_block(tier, out)?;
            }
        }
        if self.count == 0 {
            return bad("a term without postings");
        }
        let mut index = [0u8; MAX_TIERS];
        let mut tail = vec![0];
        for (i, t) in self.tiers.iter().enumerate().filter(|(_, t)| t.count > 0) {
            index[i] = tail[0];
            tail[0] += 1;
            tail.extend_from_slice(&t.count.to_le_bytes());
            tail.extend_from_slice(&(t.frontier.len() as u32).to_le_bytes());
            for &(tf, len) in &t.frontier {
                tail.extend_from_slice(&tf.to_le_bytes());
                tail.extend_from_slice(&len.to_le_bytes());
            }
        }
        for &(tier, s) in &self.skips {
            tail.push(index[tier as usize]);
            for v in [s.last_ordinal, s.max_tf, s.min_len, s.len, s.crc] {
                tail.extend_from_slice(&v.to_le_bytes());
            }
        }
        let tail_len = u32::try_from(tail.len() + 4)
            .map_err(|_| FormatError::Malformed("postings tail beyond 4 GiB"))?;
        tail.extend_from_slice(&tail_len.to_le_bytes());
        let len = u32::try_from(self.len + tail.len() as u64)
            .map_err(|_| FormatError::Malformed("postings beyond 4 GiB"))?;
        let info = PayloadInfo {
            len,
            count: self.count,
            crc: crc32c::crc32c(&tail),
        };
        let entry = TermEntry {
            offset: 0,
            len,
            count: info.count,
            crc: info.crc,
        };
        decode_tiers(&tail, &entry, self.block_size, self.rowset_len)?;
        out.extend_from_slice(&tail);
        Ok(info)
    }
}

/// A term's whole postings in one buffer, through [`PostingsWriter`], each in `tier(p)`.
pub fn encode_postings(
    postings: &[Posting],
    tier: impl Fn(&Posting) -> usize,
    block_size: u32,
    rowset_len: u64,
) -> Result<TermPayload, FormatError> {
    let mut w = PostingsWriter::new(block_size, rowset_len)?;
    let mut bytes = Vec::new();
    for p in postings {
        w.push(*p, tier(p), &mut bytes)?;
    }
    let info = w.finish(&mut bytes)?;
    Ok(TermPayload {
        bytes,
        count: info.count,
        crc: info.crc,
    })
}

/// Decodes a term's tiers from `tail`, exactly its payload's last [`tail_len`] bytes.
pub fn decode_tiers(
    tail: &[u8],
    entry: &TermEntry,
    block_size: u32,
    rowset_len: u64,
) -> Result<Vec<Tier>, FormatError> {
    if block_size == 0 || tail_len(tail, entry)? != tail.len() {
        return bad("postings tail length disagrees with its term");
    }
    check_crc(tail, entry.crc)?;
    decode_tiers_checked(tail, entry, block_size, rowset_len).map_err(behind_crc)
}

fn decode_tiers_checked(
    tail: &[u8],
    entry: &TermEntry,
    block_size: u32,
    rowset_len: u64,
) -> Result<Vec<Tier>, FormatError> {
    let mut r = Reader::new(&tail[..tail.len() - 4]);
    let n = r.u8()? as usize;
    if !(1..=MAX_TIERS).contains(&n) {
        return bad("postings tier count out of range");
    }
    let mut tiers: Vec<Tier> = Vec::with_capacity(n);
    let mut total = 0u64;
    for _ in 0..n {
        let count = r.u32()?;
        let points = r.u32()? as usize;
        // Bound by bytes present before allocating for an untrusted count.
        if count == 0 || points == 0 || points > r.remaining() / 8 {
            return bad("postings tier empty or without its frontier");
        }
        let mut frontier: Vec<(u32, u32)> = Vec::with_capacity(points);
        for _ in 0..points {
            let (tf, len) = (r.u32()?, r.u32()?);
            let after = frontier.last().is_none_or(|&(t, l)| t < tf && l < len);
            if tf == 0 || len < tf || !after {
                return bad("postings frontier out of range or order");
            }
            frontier.push((tf, len));
        }
        total += u64::from(count);
        let blocks = block_count(count, block_size).min(r.remaining() / SKIP_ENTRY_LEN);
        tiers.push(Tier {
            count,
            frontier,
            skips: Vec::with_capacity(blocks),
            starts: Vec::with_capacity(blocks),
        });
    }
    let blocks: usize = tiers.iter().map(|t| block_count(t.count, block_size)).sum();
    if total != u64::from(entry.count) || r.remaining() != blocks * SKIP_ENTRY_LEN {
        return bad("postings tiers disagree with their term");
    }
    let mut at = 0u64;
    for _ in 0..blocks {
        let tier = r.u8()? as usize;
        let s = SkipEntry {
            last_ordinal: r.u32()?,
            max_tf: r.u32()?,
            min_len: r.u32()?,
            len: r.u32()?,
            crc: r.u32()?,
        };
        let Some(t) = tiers.get_mut(tier) else {
            return bad("skip entry of no tier");
        };
        let i = t.skips.len();
        let docs = block_postings(t.count, block_size, i);
        let ordered = t
            .skips
            .last()
            .is_none_or(|p| p.last_ordinal < s.last_ordinal);
        let (top, short) = (t.frontier[t.frontier.len() - 1].0, t.frontier[0].1);
        if i == block_count(t.count, block_size)
            || !ordered
            || u64::from(s.last_ordinal) >= rowset_len
            || !(1..=top).contains(&s.max_tf)
            || s.min_len < short
            || !(docs * POSTING_MIN..=docs * POSTING_MAX).contains(&(s.len as usize))
        {
            return bad("skip entry out of range or order");
        }
        t.skips.push(s);
        t.starts.push(at);
        at += u64::from(s.len);
    }
    r.finish()?;
    if at + tail.len() as u64 != u64::from(entry.len) {
        return bad("postings blocks do not fill their term's payload");
    }
    Ok(tiers)
}

/// Decodes block `i` of a tier (`docs` postings) after its predecessor's `prev_last` ordinal.
pub fn decode_postings_block(
    bytes: &[u8],
    skip: &SkipEntry,
    docs: usize,
    prev_last: Option<u32>,
) -> Result<Vec<Posting>, FormatError> {
    let mut out = Vec::new();
    decode_postings_block_into(bytes, skip, docs, prev_last, &mut out)?;
    Ok(out)
}

/// [`decode_postings_block`] into `out`, its previous contents dropped: a reader stepping
/// through blocks keeps one buffer. On an error `out` holds some of the block.
pub fn decode_postings_block_into(
    bytes: &[u8],
    skip: &SkipEntry,
    docs: usize,
    prev_last: Option<u32>,
    out: &mut Vec<Posting>,
) -> Result<(), FormatError> {
    if bytes.len() != skip.len as usize {
        return bad("postings block length disagrees with its skip entry");
    }
    check_crc(bytes, skip.crc)?;
    decode_block_checked(bytes, skip, docs, prev_last, out).map_err(behind_crc)
}

fn decode_block_checked(
    bytes: &[u8],
    skip: &SkipEntry,
    docs: usize,
    prev_last: Option<u32>,
    out: &mut Vec<Posting>,
) -> Result<(), FormatError> {
    let mut r = Reader::new(bytes);
    out.clear();
    out.reserve(docs.min(bytes.len() / POSTING_MIN));
    let mut prev = prev_last;
    let (mut max_tf, mut min_len) = (0, u32::MAX);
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
        (max_tf, min_len) = (max_tf.max(tf), min_len.min(len));
    }
    r.finish()?;
    if out.is_empty()
        || prev != Some(skip.last_ordinal)
        || max_tf != skip.max_tf
        || min_len != skip.min_len
    {
        return bad("postings block disagrees with its skip entry");
    }
    Ok(())
}

/// Decodes a whole term's postings, tier by tier: what encoders and file verification run. Each
/// tier's frontier must be exactly its postings', and no two tiers may share a document.
pub(crate) fn verify_postings(
    payload: &[u8],
    entry: &TermEntry,
    block_size: u32,
    rowset_len: u64,
) -> Result<(), FormatError> {
    if payload.len() != entry.len as usize {
        return bad("postings length disagrees with its term");
    }
    let n = tail_len(payload, entry)?;
    let tiers = decode_tiers(&payload[payload.len() - n..], entry, block_size, rowset_len)?;
    let mut ordinals = Vec::with_capacity(entry.count as usize);
    for t in &tiers {
        let (mut frontier, mut prev) = (Vec::new(), None);
        for (i, (s, &at)) in t.skips.iter().zip(&t.starts).enumerate() {
            let block = &payload[at as usize..][..s.len as usize];
            let docs = block_postings(t.count, block_size, i);
            for p in decode_postings_block(block, s, docs, prev)? {
                add_point(&mut frontier, p.tf, p.len);
                ordinals.push(p.ordinal);
            }
            prev = Some(s.last_ordinal);
        }
        if frontier != t.frontier {
            return bad("postings frontier disagrees with its tier");
        }
    }
    ordinals.sort_unstable();
    if ordinals.windows(2).any(|w| w[0] == w[1]) {
        return bad("postings tiers share a document");
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::add_point;

    #[test]
    fn a_frontier_keeps_exactly_the_points_no_other_beats() {
        let points = [
            (1, 9),
            (2, 9),
            (1, 4),
            (3, 20),
            (2, 6),
            (5, 30),
            (3, 7),
            (1, 4),
        ];
        let mut f = Vec::new();
        for &(tf, len) in &points {
            add_point(&mut f, tf, len);
        }
        let beaten = |&(t, l): &(u32, u32)| {
            points
                .iter()
                .any(|&(u, m)| u >= t && m <= l && (u, m) != (t, l))
        };
        let mut want: Vec<(u32, u32)> = points.iter().copied().filter(|p| !beaten(p)).collect();
        want.sort_unstable();
        want.dedup();
        assert_eq!(f, want);
        assert_eq!(f, [(1, 4), (2, 6), (3, 7), (5, 30)]);
    }
}

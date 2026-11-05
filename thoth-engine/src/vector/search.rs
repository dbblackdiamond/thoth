//! Nearest-neighbour search through one [`SearchView`]: its pin and its PK-directory snapshot.
//! Per Segment: probe the `nprobe` nearest
//! lists when its lists are of the manifest's Codebook, keeping the `k × rerank_factor` best
//! approximate candidates; otherwise compare every raw vector of its Seq range exactly. A
//! candidate is checked for being the current revision in the view when it would enter a heap,
//! so dead revisions never crowd out live ones. Approximate candidates are then reranked
//! against their raw vectors. A raw vector the Projection holds as invalid, or in a chunk of
//! other dimensions, is read from the canonical record.
//!
//! Under a filter (one bitmap of matching ordinals per Segment, from the filter indexes on the
//! same Rowsets), the search never finds the nearest `k` and filters them after: when the
//! filter matches at most `vector.exact_filter_max_docs` DocKeys, their raw vectors are
//! compared exactly, which is complete; otherwise the filter is pushed into list probing, and
//! while fewer than `k` hits come back the probe widens, doubling `nprobe` up to the caller's
//! expansion times `nprobe`. A result still short with lists left unprobed is `incomplete`.
//!
//! shortcut: query memory (lists read, heaps, one decoded raw-vector chunk) is not reserved
//! from `memory.query_bytes` yet (thoth-ng-ds2.32).
use super::{canonical_vector, corrupt, Definition, VectorError, EXACT_SCANS, QUERY_SKIPPED};
use crate::log::SearchView;
use crate::manifest::{Manifest, SegmentInfo};
use roaring::RoaringBitmap;
use std::borrow::Cow;
use std::collections::BinaryHeap;
use std::path::PathBuf;
use std::sync::Arc;
use thoth_format::{
    Codebook, DocKey, FileHeader, FormatError, IvfDirectory, IvfFooter, Metric, VectorRowBuf,
};

/// What [`VectorIndex::search`] found.
#[derive(Debug, Clone, PartialEq)]
pub struct VectorHits {
    /// Nearest first, as `(DocKey, distance)` by the definition's metric (squared L2, negated
    /// inner product, or one minus the cosine); ties by DocKey.
    pub hits: Vec<(DocKey, f32)>,
    /// The last Seq the searched Segments cover: later Puts are not searchable yet.
    pub indexed_through: u64,
    /// Segments without lists of the manifest's Codebook, searched exactly.
    pub exact_segments: u32,
    /// Candidates dropped because they are not the current revision.
    pub excluded: u64,
    /// Fewer than `k` hits, although some lists were not probed: the probe budget ran out.
    pub incomplete: bool,
    /// The filter matched few enough DocKeys that all of them were compared exactly.
    pub filter_exact: bool,
    /// Lists probed per Segment with current lists, after any widening (0 without lists).
    pub probed_lists: u32,
}

#[derive(Debug, Clone, Copy, PartialEq)]
struct Hit(f32, DocKey);

impl Eq for Hit {}

impl Ord for Hit {
    fn cmp(&self, o: &Self) -> std::cmp::Ordering {
        self.0.total_cmp(&o.0).then(self.1.cmp(&o.1))
    }
}

impl PartialOrd for Hit {
    fn partial_cmp(&self, o: &Self) -> Option<std::cmp::Ordering> {
        Some(self.cmp(o))
    }
}

/// The `cap` smallest hits.
#[derive(Clone)]
struct TopK {
    cap: usize,
    heap: BinaryHeap<Hit>,
}

impl TopK {
    fn new(cap: usize) -> Self {
        Self {
            cap,
            heap: BinaryHeap::new(),
        }
    }

    /// Whether a hit at `distance` could enter, before its DocKey is known.
    fn may_admit(&self, distance: f32) -> bool {
        self.heap.len() < self.cap
            || self
                .heap
                .peek()
                .is_some_and(|w| distance.total_cmp(&w.0).is_le())
    }

    fn admits(&self, hit: Hit) -> bool {
        self.heap.len() < self.cap || self.heap.peek().is_some_and(|w| hit < *w)
    }

    /// Keeps the `cap` smallest; a DocKey already held is not taken twice (only a forged file
    /// lists an ordinal in two lists).
    fn push(&mut self, hit: Hit) {
        if self.heap.iter().any(|h| h.1 == hit.1) {
            return;
        }
        self.heap.push(hit);
        if self.heap.len() > self.cap {
            self.heap.pop();
        }
    }
}

pub(super) fn floats(row: &[u8]) -> impl Iterator<Item = f32> + '_ {
    row.chunks_exact(4)
        .map(|c| f32::from_le_bytes(c.try_into().unwrap()))
}

/// Drops candidates that are not the current revision in the view, counting them, before they
/// take a heap slot.
struct Visibility<'a> {
    view: &'a SearchView,
    excluded: u64,
}

impl Visibility<'_> {
    fn offer(&mut self, heap: &mut TopK, hit: Hit) -> Result<(), VectorError> {
        if !heap.admits(hit) {
            return Ok(());
        }
        if self.view.is_current(hit.1)? {
            heap.push(hit);
        } else {
            self.excluded += 1;
        }
        Ok(())
    }
}

/// Raw vectors of the definition's dims, one row at a time through the Engine's Projection
/// cache (INVARIANTS J6); from the canonical record where the chunk cannot hold them.
struct RawVectors<'a> {
    d: &'a Definition,
    view: &'a SearchView,
}

impl RawVectors<'_> {
    /// The raw vector of `key`, `None` if its Put has none of the definition's dims.
    fn get(&self, key: DocKey) -> Result<Option<Vec<f32>>, VectorError> {
        let mode = super::RERANK_MODE.load(std::sync::atomic::Ordering::Relaxed);
        if mode == 1 || mode == 2 {
            return canonical(self.d, self.view, key, QUERY_SKIPPED);
        }
        let (seq, m) = (key.put_seq, self.view.manifest());
        let i = m.projections.partition_point(|c| c.last_seq < seq);
        let Some(c) = m.projections.get(i).filter(|c| c.first_seq <= seq) else {
            return Ok(None);
        };
        // A present row holds the chunk's dims: 4 bytes each.
        let row_len = 4 * self.d.def.dims as usize;
        match self.d.files.vector_row(c, self.d.def.field_id, seq)? {
            None => Ok(None),
            Some(VectorRowBuf::Present(row)) if row.len() == row_len => {
                let round = |x: f32, keep: u32| {
                    let (b, drop) = (x.to_bits(), 23 - keep);
                    let half = (1u32 << (drop - 1)) - 1 + ((b >> drop) & 1);
                    f32::from_bits((b + half) & !((1u32 << drop) - 1))
                };
                let v: Vec<f32> = match mode {
                    3 => floats(&row).map(|x| round(x, 10)).collect(),
                    4 => floats(&row).map(|x| round(x, 7)).collect(),
                    _ => floats(&row).collect(),
                };
                let prepared = self.d.def.metric.prepare(&v).map(Cow::into_owned);
                if prepared.is_none() {
                    metrics::counter!(QUERY_SKIPPED).increment(1);
                }
                Ok(prepared)
            }
            // Invalid, or a chunk of other dims: the canonical record decides.
            Some(_) => canonical(self.d, self.view, key, QUERY_SKIPPED),
        }
    }
}

/// The DocKey of a put_seq of this Shard.
pub(super) fn key(m: &Manifest, put_seq: u64) -> DocKey {
    DocKey {
        origin_shard_id: m.shard_id,
        put_seq,
    }
}

/// `key`'s vector of the definition's dims from its canonical record.
pub(super) fn canonical(
    d: &Definition,
    view: &SearchView,
    key: DocKey,
    skipped: &'static str,
) -> Result<Option<Vec<f32>>, VectorError> {
    let Some(put) = view.read_put(key)? else {
        return Ok(None);
    };
    Ok(canonical_vector(&put.vectors, &d.def, skipped).map(Cow::into_owned))
}

/// The `k` nearest live Revisions to `query` in the Segments of `view`, among the matches of
/// `filter` (one bitmap of ordinals per Segment of the view's manifest, in its order) if
/// given. Hybrid callers pass the same view to every retrieval they fuse.
pub(super) fn search(
    d: &Definition,
    view: &SearchView,
    query: &[f32],
    k: usize,
    filter: Option<(&[RoaringBitmap], u32)>,
) -> Result<VectorHits, VectorError> {
    let (filter, expansion) = match filter {
        Some((f, e)) => (Some(f), e.max(1)),
        None => (None, 1),
    };
    if !view.is_of(&d.store) {
        return Err(VectorError::BadQuery(
            "the view is of another Shard than the index".into(),
        ));
    }
    let _turn = view.turn();
    let metric = d.def.metric;
    let q = (query.len() == d.def.dims as usize)
        .then(|| metric.prepare(query))
        .flatten()
        .ok_or_else(|| {
            VectorError::BadQuery(format!(
                "a query is {} finite values (of non-zero length under cosine), not {}",
                d.def.dims,
                query.len()
            ))
        })?;
    let m = view.manifest();
    if filter.is_some_and(|f| f.len() != m.segments.len()) {
        return Err(VectorError::BadQuery(
            "a filter is one bitmap per Segment of the view".into(),
        ));
    }
    let codebook = m
        .codebook(d.def.definition_id)
        .map(|info| d.codebook_for(info))
        .transpose()?;
    let mut out = VectorHits {
        hits: Vec::new(),
        indexed_through: m.segment_coverage(),
        exact_segments: 0,
        excluded: 0,
        incomplete: false,
        filter_exact: false,
        probed_lists: 0,
    };
    if k == 0 {
        return Ok(out);
    }
    let v = &d.config.vector;
    let mut vis = Visibility { view, excluded: 0 };
    let mut raw = RawVectors { d, view };
    let mut exact = TopK::new(k);
    if let Some(f) = filter {
        let all: Vec<(&SegmentInfo, &RoaringBitmap)> = m.segments.iter().zip(f).collect();
        if let Some(keys) = exact_plan(d, m, &all)? {
            exact_keys(d, &keys, &q, &mut raw, &mut exact, &mut vis)?;
            out.filter_exact = true;
            out.exact_segments = m.segments.len() as u32;
            return Ok(finish(out, exact, vis));
        }
    }
    fn lists_of<'s>(
        d: &Definition,
        codebook: Option<&Arc<Codebook>>,
        s: &'s SegmentInfo,
    ) -> Option<&'s String> {
        let cb = codebook?;
        let suffix = super::lists_suffix(cb.version());
        let i = s
            .indexes
            .iter()
            .find(|i| i.definition_id == d.def.definition_id)?;
        i.files.iter().find(|f| f.ends_with(&suffix))
    }
    let lists_of = |s| lists_of(d, codebook.as_ref(), s);
    for (i, s) in m.segments.iter().enumerate() {
        if lists_of(s).is_some() {
            continue;
        }
        out.exact_segments += 1;
        metrics::counter!(EXACT_SCANS).increment(1);
        match filter {
            Some(f) => exact_over(d, m, s, &f[i], &q, &mut raw, &mut exact, &mut vis)?,
            None => scan(d, view, s, &q, &mut exact, &mut vis)?,
        }
    }
    if let Some(cb) = &codebook {
        let nlist = cb.nlist();
        let mut nprobe = v.nprobe.min(nlist);
        let widest = nprobe.saturating_mul(expansion).min(nlist);
        let order = cb.nearest_lists(&q, widest as usize);
        let mut approx = TopK::new(k.saturating_mul(v.rerank_factor as usize));
        // The filter's matches the probed lists held, per Segment.
        let mut seen = vec![RoaringBitmap::new(); m.segments.len()];
        let mut done = 0;
        loop {
            // Each round probes only the lists it adds.
            let new = &order[done..nprobe as usize];
            for (i, s) in m.segments.iter().enumerate() {
                if let Some(rel) = lists_of(s) {
                    let only = filter.map(|f| (&f[i], &mut seen[i]));
                    probe(d, m, s, rel, cb, new, &q, only, &mut approx, &mut vis)?;
                }
            }
            done = nprobe as usize;
            let have = exact.heap.len() + approx.heap.len();
            if filter.is_none() || have >= k || nprobe >= widest {
                break;
            }
            nprobe = nprobe.saturating_mul(2).min(widest);
        }
        out.probed_lists = done as u32;
        rerank(approx, &mut raw, &q, metric, &mut exact)?;
        if exact.heap.len() < k && (done as u32) < nlist {
            out.incomplete = match filter {
                None => true,
                Some(f) => {
                    // Matches no probed list held (unprobed lists, or no vector to index):
                    // compared exactly when they fit, else the answer may miss them.
                    let unseen: Vec<(&SegmentInfo, RoaringBitmap)> = m
                        .segments
                        .iter()
                        .enumerate()
                        .filter(|(_, s)| lists_of(s).is_some())
                        .map(|(i, s)| (s, &f[i] - &seen[i]))
                        .filter(|(_, b)| !b.is_empty())
                        .collect();
                    let unseen: Vec<(&SegmentInfo, &RoaringBitmap)> =
                        unseen.iter().map(|(s, b)| (*s, b)).collect();
                    match exact_plan(d, m, &unseen)? {
                        Some(keys) => {
                            exact_keys(d, &keys, &q, &mut raw, &mut exact, &mut vis)?;
                            false
                        }
                        None => true,
                    }
                }
            };
        }
    }
    Ok(finish(out, exact, vis))
}

/// The DocKeys of `matches`, in DocKey order, if comparing them all exactly fits the query:
/// at most `vector.exact_filter_max_docs` of them, whose raw-vector chunks decode within
/// `vector.exact_filter_max_decode_bytes`. `None` when it does not fit.
///
/// shortcut: the decode bound is a config cap, not a reservation from `memory.query_bytes`
/// (thoth-ng-ds2.32). Row reads are positioned, and a cache miss reads only the chunk's meta
/// (J6), so the cap is conservative until that reservation replaces it.
fn exact_plan(
    d: &Definition,
    m: &Manifest,
    matches: &[(&SegmentInfo, &RoaringBitmap)],
) -> Result<Option<Vec<DocKey>>, VectorError> {
    let v = &d.config.vector;
    let count: u64 = matches.iter().map(|(_, b)| b.len()).sum();
    if count > u64::from(v.exact_filter_max_docs) {
        return Ok(None);
    }
    let mut keys = Vec::with_capacity(count as usize);
    for (s, bits) in matches {
        if bits.is_empty() {
            continue;
        }
        let (rowset, doc_keys) = d.rowset(m, s.rowset_id)?;
        if bits.max().is_some_and(|o| u64::from(o) >= doc_keys) {
            return Err(VectorError::BadQuery(format!(
                "a filter ordinal beyond Segment {}'s {doc_keys} entries",
                s.segment_id
            )));
        }
        for o in *bits {
            keys.push(rowset.doc_key(o)?);
        }
    }
    let field = d.def.field_id;
    let (mut bytes, mut last) = (0u64, None);
    for key in &keys {
        let i = m.projections.partition_point(|c| c.last_seq < key.put_seq);
        if last == Some(i) {
            continue;
        }
        last = Some(i);
        let Some(c) = m
            .projections
            .get(i)
            .filter(|c| c.vector_fields.contains(&field))
        else {
            continue;
        };
        bytes += d
            .files
            .fs
            .open(&d.files.root.join(c.vector_path(field)))?
            .len();
        if bytes > v.exact_filter_max_decode_bytes {
            return Ok(None);
        }
    }
    Ok(Some(keys))
}

/// `keys`, in DocKey order, compared exactly against their raw vectors.
fn exact_keys(
    d: &Definition,
    keys: &[DocKey],
    q: &[f32],
    raw: &mut RawVectors<'_>,
    exact: &mut TopK,
    vis: &mut Visibility<'_>,
) -> Result<(), VectorError> {
    for &key in keys {
        let Some(v) = raw.get(key)? else {
            continue;
        };
        let dist = d.def.metric.distance(q, &v);
        if exact.may_admit(dist) {
            vis.offer(exact, Hit(dist, key))?;
        }
    }
    Ok(())
}

fn finish(mut out: VectorHits, exact: TopK, vis: Visibility<'_>) -> VectorHits {
    out.hits = exact
        .heap
        .into_sorted_vec()
        .into_iter()
        .map(|Hit(dist, key)| (key, dist))
        .collect();
    out.excluded = vis.excluded;
    out
}

/// Reranks approximate candidates against their raw vectors into `exact`.
fn rerank(
    approx: TopK,
    raw: &mut RawVectors<'_>,
    q: &[f32],
    metric: Metric,
    exact: &mut TopK,
) -> Result<(), VectorError> {
    let mut candidates = approx.heap.into_vec();
    if super::RERANK_MODE.load(std::sync::atomic::Ordering::Relaxed) == 2 {
        candidates.sort_unstable();
        candidates.truncate(exact.cap);
    }
    candidates.sort_unstable_by_key(|h| h.1.put_seq);
    for Hit(_, key) in candidates {
        let Some(row) = raw.get(key)? else {
            return Err(VectorError::Inconsistent(format!(
                "IVF lists name {key:?}, whose raw vector is missing"
            )));
        };
        let hit = Hit(metric.distance(q, &row), key);
        if exact.admits(hit) {
            exact.push(hit);
        }
    }
    Ok(())
}

/// The filter's matches on one Segment, compared exactly against their raw vectors.
#[allow(clippy::too_many_arguments)]
fn exact_over(
    d: &Definition,
    m: &Manifest,
    s: &SegmentInfo,
    matches: &RoaringBitmap,
    q: &[f32],
    raw: &mut RawVectors<'_>,
    exact: &mut TopK,
    vis: &mut Visibility<'_>,
) -> Result<(), VectorError> {
    if matches.is_empty() {
        return Ok(());
    }
    let (rowset, doc_keys) = d.rowset(m, s.rowset_id)?;
    if matches.max().is_some_and(|o| u64::from(o) >= doc_keys) {
        return Err(VectorError::BadQuery(format!(
            "a filter ordinal beyond Segment {}'s {doc_keys} entries",
            s.segment_id
        )));
    }
    for o in matches {
        let key = rowset.doc_key(o)?;
        let Some(v) = raw.get(key)? else {
            continue;
        };
        let dist = d.def.metric.distance(q, &v);
        if exact.may_admit(dist) {
            vis.offer(exact, Hit(dist, key))?;
        }
    }
    Ok(())
}

/// Reads one Segment's lists directory, checked against the Segment and the Codebook.
pub(super) fn open_lists(
    d: &Definition,
    s: &SegmentInfo,
    rel: &str,
    cb: &Codebook,
    doc_keys: u64,
) -> Result<(Box<dyn crate::fs::FsFile>, IvfDirectory, PathBuf), VectorError> {
    let path = d.files.root.join(rel);
    let file = d.files.fs.open(&path)?;
    let len = file.len();
    let short = |needed: u64| {
        corrupt(
            path.clone(),
            FormatError::Truncated {
                needed: needed as usize,
                available: len as usize,
            },
        )
    };
    let min = (FileHeader::LEN + IvfFooter::LEN) as u64;
    if len < min {
        return Err(short(min));
    }
    let mut footer = [0u8; IvfFooter::LEN];
    file.read_at(len - IvfFooter::LEN as u64, &mut footer)?;
    let f = IvfFooter::decode(&footer).map_err(|e| corrupt(path.clone(), e))?;
    let tail_len = (f.directory_len() + IvfFooter::LEN) as u64;
    if len < FileHeader::LEN as u64 + tail_len {
        return Err(short(FileHeader::LEN as u64 + tail_len));
    }
    let mut tail = vec![0u8; tail_len as usize];
    file.read_at(len - tail_len, &mut tail)?;
    let mut head = [0u8; FileHeader::LEN];
    file.read_at(0, &mut head)?;
    let dir = IvfDirectory::decode(&head, &tail, len).map_err(|e| corrupt(path.clone(), e))?;
    let (h, f) = (&dir.header, &dir.footer);
    let mine = FileHeader {
        first_seq: s.first_seq,
        ..d.shard_header
    };
    if *h != mine
        || (f.field_id, f.rowset_id) != (d.def.field_id, s.rowset_id)
        || (f.codebook_version, f.codebook_crc) != (cb.version(), cb.crc())
        || (f.dims, f.nlist) != (cb.dims(), cb.nlist())
        || u64::from(f.entry_count) > doc_keys
    {
        return Err(corrupt(
            path,
            FormatError::Malformed("IVF lists of another Segment or Codebook"),
        ));
    }
    Ok((file, dir, path))
}

#[allow(clippy::too_many_arguments)]
fn probe(
    d: &Definition,
    m: &Manifest,
    s: &SegmentInfo,
    rel: &str,
    cb: &Codebook,
    probes: &[u32],
    query: &[f32],
    mut only: Option<(&RoaringBitmap, &mut RoaringBitmap)>,
    approx: &mut TopK,
    vis: &mut Visibility<'_>,
) -> Result<(), VectorError> {
    let (rowset, doc_keys) = d.rowset(m, s.rowset_id)?;
    let (file, dir, path) = open_lists(d, s, rel, cb, doc_keys)?;
    let mut buf = Vec::new();
    for &l in probes {
        let (offset, len) = dir.list_span(l);
        buf.resize(len, 0);
        file.read_at(offset, &mut buf)?;
        let list = dir
            .decode_list(l, &buf)
            .map_err(|e| corrupt(path.clone(), e))?;
        for (ordinal, code) in list.entries() {
            if let Some((f, seen)) = only.as_mut() {
                if !f.contains(ordinal) {
                    continue;
                }
                seen.insert(ordinal);
            }
            let dist = cb.code_distance(query, code);
            if !approx.may_admit(dist) {
                continue;
            }
            if u64::from(ordinal) >= doc_keys {
                return Err(corrupt(
                    path,
                    FormatError::Malformed("IVF ordinal beyond its Rowset"),
                ));
            }
            vis.offer(approx, Hit(dist, rowset.doc_key(ordinal)?))?;
        }
    }
    Ok(())
}

/// Every raw vector of the Segment's Seq range, compared exactly: rows of the definition's
/// dims, and invalid rows read from the canonical record. Non-finite vectors are skipped and
/// counted. Revisions a merge dropped from the Rowset are dead, so the visibility check drops
/// them like any other.
fn scan(
    d: &Definition,
    view: &SearchView,
    s: &SegmentInfo,
    query: &[f32],
    exact: &mut TopK,
    vis: &mut Visibility<'_>,
) -> Result<(), VectorError> {
    let (m, field) = (view.manifest(), d.def.field_id);
    let chunks = m.projections.iter().filter(|c| {
        c.first_seq >= s.first_seq && c.last_seq <= s.last_seq && c.vector_fields.contains(&field)
    });
    let key = |put_seq| key(m, put_seq);
    let metric = d.def.metric;
    let mut offer = |vis: &mut Visibility<'_>, put_seq, v: &[f32]| {
        let Some(v) = metric.prepare(v) else {
            metrics::counter!(QUERY_SKIPPED).increment(1);
            return Ok(());
        };
        let dist = metric.distance(query, &v);
        if !exact.may_admit(dist) {
            return Ok(());
        }
        vis.offer(exact, Hit(dist, key(put_seq)))
    };
    let mut values = Vec::with_capacity(query.len());
    for c in chunks {
        let Some(p) = d.files.vectors(c, field)? else {
            continue;
        };
        if p.dims() == d.def.dims {
            for (put_seq, row) in p.rows() {
                values.clear();
                values.extend(floats(row));
                offer(vis, put_seq, &values)?;
            }
        } else {
            // The chunk's first vector, and every present row with it, is of other dims.
            metrics::counter!(QUERY_SKIPPED).increment(p.rows().count() as u64);
        }
        // Rows of other dims than the chunk's first vector are invalid there, and may be ours.
        for put_seq in p.invalid_rows() {
            if let Some(v) = canonical(d, view, key(put_seq), QUERY_SKIPPED)? {
                offer(vis, put_seq, &v)?;
            }
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn key(put_seq: u64) -> DocKey {
        DocKey {
            origin_shard_id: 1,
            put_seq,
        }
    }

    #[test]
    fn a_full_heap_admits_an_equal_distance_with_a_smaller_doc_key_and_holds_each_key_once() {
        let mut top = TopK::new(1);
        top.push(Hit(1.0, key(5)));
        assert!(top.may_admit(1.0), "a tie may still win on its DocKey");
        assert!(!top.may_admit(1.5));
        assert!(top.admits(Hit(1.0, key(3))));
        assert!(!top.admits(Hit(1.0, key(7))));
        top.push(Hit(1.0, key(3)));
        assert_eq!(top.heap.peek(), Some(&Hit(1.0, key(3))));
        let mut two = TopK::new(2);
        two.push(Hit(1.0, key(3)));
        two.push(Hit(1.0, key(3)));
        assert_eq!(two.heap.len(), 1);
    }
}

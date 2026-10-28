//! Nearest-neighbour search over one pinned manifest. Per Segment: probe the `nprobe` nearest
//! lists when its lists are of the manifest's Codebook, keeping the `k × rerank_factor` best
//! approximate candidates; otherwise compare every raw vector of its Seq range exactly. A
//! candidate is checked for being the current revision when it would enter a heap, so dead
//! revisions never crowd out live ones. Approximate candidates are then reranked against their
//! raw vectors.
//!
//! shortcut: query memory (lists read, heaps, one decoded raw-vector chunk) is not reserved
//! from `memory.query_bytes` yet (thoth-ng-ds2.32).
use super::{corrupt, Definition, VectorError, VectorIndex};
use crate::log::Shard;
use crate::manifest::{Manifest, Pin, SegmentInfo};
use std::collections::BinaryHeap;
use std::path::PathBuf;
use thoth_format::limits::MAX_VECTOR_DIMS;
use thoth_format::{
    l2_squared, Codebook, DocKey, FileHeader, FormatError, IvfDirectory, IvfFooter,
    VectorProjection, VectorRow,
};

/// What [`VectorIndex::search`] found.
#[derive(Debug, Clone, PartialEq)]
pub struct VectorHits {
    /// Nearest first, as `(DocKey, squared L2 distance)`; ties by DocKey.
    pub hits: Vec<(DocKey, f32)>,
    /// The last Seq the searched Segments cover: later Puts are not searchable yet.
    pub indexed_through: u64,
    /// Segments without lists of the manifest's Codebook, searched exactly.
    pub exact_segments: u32,
    /// Candidates dropped because they are not the current revision.
    pub excluded: u64,
    /// Fewer than `k` hits, although some lists were not probed.
    pub incomplete: bool,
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

    fn push(&mut self, hit: Hit) {
        self.heap.push(hit);
        if self.heap.len() > self.cap {
            self.heap.pop();
        }
    }
}

fn floats(row: &[u8]) -> impl Iterator<Item = f32> + '_ {
    row.chunks_exact(4)
        .map(|c| f32::from_le_bytes(c.try_into().unwrap()))
}

/// Drops candidates that are not the current revision, counting them, before they take a
/// heap slot.
struct Visibility<'a> {
    shard: &'a Shard,
    excluded: u64,
}

impl Visibility<'_> {
    /// shortcut: a candidate is current if the PK directory names it, which reads its Put to
    /// learn the PK. A Put no Pack holds any more was compacted away, so it is dead. A merged
    /// Segment may hold a superseded revision whose successor is not in any Segment yet; the
    /// directory names the successor, so it is dropped too. Visibility generations replace
    /// this (thoth-ng-ds2.8).
    fn offer(&mut self, heap: &mut TopK, hit: Hit) -> Result<(), VectorError> {
        if !heap.admits(hit) {
            return Ok(());
        }
        let shared = self.shard.shared();
        let current = match shared.read_put(hit.1)? {
            Some(rev) => shared.pk.get(&rev.pk)? == Some(hit.1),
            None => false,
        };
        if current {
            heap.push(hit);
        } else {
            self.excluded += 1;
        }
        Ok(())
    }
}

/// The raw vectors of one Projection chunk at a time, for candidates in put_seq order.
struct RawVectors<'a> {
    d: &'a Definition,
    m: &'a Manifest,
    chunk: Option<(usize, Option<VectorProjection>)>,
}

impl RawVectors<'_> {
    /// The raw vector of `key`, `None` if its Put has none of `dims`.
    ///
    /// shortcut: decodes the chunk's whole file; positioned row reads are thoth-ng-ds2.27.
    fn get(&mut self, key: DocKey, dims: usize) -> Result<Option<Vec<f32>>, VectorError> {
        let seq = key.put_seq;
        let i = self.m.projections.partition_point(|c| c.last_seq < seq);
        let Some(c) = self.m.projections.get(i).filter(|c| c.first_seq <= seq) else {
            return Ok(None);
        };
        if self.chunk.as_ref().map(|(j, _)| *j) != Some(i) {
            self.chunk = Some((i, self.d.files.vectors(c, self.d.field_id)?));
        }
        let p = self.chunk.as_ref().and_then(|(_, p)| p.as_ref());
        Ok(match p.and_then(|p| p.get(seq)) {
            Some(VectorRow::Present(row)) if row.len() == 4 * dims => Some(floats(row).collect()),
            _ => None,
        })
    }
}

impl VectorIndex {
    /// The `k` nearest live Revisions to `query` in the Segments of `pin`. Hybrid callers pass
    /// the same pin to every retrieval they fuse.
    pub fn search(
        &self,
        shard: &Shard,
        pin: &Pin,
        query: &[f32],
        k: usize,
    ) -> Result<VectorHits, VectorError> {
        let d = &*self.0;
        if query.is_empty() || query.len() > MAX_VECTOR_DIMS || !query.iter().all(|x| x.is_finite())
        {
            return Err(VectorError::BadQuery(
                "a query is 1..=16384 finite values".into(),
            ));
        }
        let m = pin.manifest();
        let codebook = m
            .codebook(d.definition_id)
            .map(|info| d.codebook_for(info))
            .transpose()?;
        if let Some(cb) = codebook
            .as_ref()
            .filter(|cb| cb.dims() as usize != query.len())
        {
            return Err(VectorError::BadQuery(format!(
                "{} dimensions, the Codebook has {}",
                query.len(),
                cb.dims()
            )));
        }
        let mut out = VectorHits {
            hits: Vec::new(),
            indexed_through: m.segment_coverage(),
            exact_segments: 0,
            excluded: 0,
            incomplete: false,
        };
        if k == 0 {
            return Ok(out);
        }
        let v = &d.config.vector;
        let probes = codebook
            .as_ref()
            .map(|cb| cb.nearest_lists(query, v.nprobe.min(cb.nlist()) as usize));
        let mut approx = TopK::new(k.saturating_mul(v.rerank_factor as usize));
        let mut exact = TopK::new(k);
        let mut vis = Visibility { shard, excluded: 0 };
        let mut raw = RawVectors { d, m, chunk: None };
        for s in &m.segments {
            let lists = codebook.as_ref().and_then(|cb| {
                let suffix = super::lists_suffix(cb.version);
                let i = s
                    .indexes
                    .iter()
                    .find(|i| i.definition_id == d.definition_id)?;
                i.files.iter().find(|f| f.ends_with(&suffix))
            });
            match (lists, &codebook, &probes) {
                (Some(rel), Some(cb), Some(probes)) => {
                    probe(d, m, s, rel, cb, probes, query, &mut approx, &mut vis)?
                }
                _ => {
                    out.exact_segments += 1;
                    scan(d, m, s, query, &mut exact, &mut vis)?;
                }
            }
        }
        let mut candidates = approx.heap.into_vec();
        candidates.sort_unstable_by_key(|h| h.1.put_seq);
        for Hit(_, key) in candidates {
            let Some(row) = raw.get(key, query.len())? else {
                return Err(VectorError::Inconsistent(format!(
                    "IVF lists name {key:?}, whose raw vector is missing"
                )));
            };
            let hit = Hit(l2_squared(query, &row), key);
            if exact.admits(hit) {
                exact.push(hit);
            }
        }
        let mut hits = exact.heap.into_sorted_vec();
        // Only a forged file lists an ordinal twice; the same DocKey has the same distance.
        hits.dedup_by_key(|h| h.1);
        out.hits = hits.into_iter().map(|Hit(dist, key)| (key, dist)).collect();
        out.excluded = vis.excluded;
        out.incomplete = out.hits.len() < k
            && codebook
                .as_ref()
                .zip(probes.as_ref())
                .is_some_and(|(cb, p)| (p.len() as u32) < cb.nlist());
        Ok(out)
    }
}

/// Reads one Segment's lists directory, checked against the Segment and the Codebook.
fn open_lists(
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
        || (f.field_id, f.rowset_id, f.codebook_version) != (d.field_id, s.rowset_id, cb.version)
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

/// Every raw vector of the Segment's Seq range, compared exactly. Revisions a merge dropped
/// from the Rowset are dead, so the visibility check drops them like any other.
fn scan(
    d: &Definition,
    m: &Manifest,
    s: &SegmentInfo,
    query: &[f32],
    exact: &mut TopK,
    vis: &mut Visibility<'_>,
) -> Result<(), VectorError> {
    let chunks = m.projections.iter().filter(|c| {
        c.first_seq >= s.first_seq
            && c.last_seq <= s.last_seq
            && c.vector_fields.contains(&d.field_id)
    });
    let mut values = Vec::with_capacity(query.len());
    for c in chunks {
        let Some(p) = d.files.vectors(c, d.field_id)? else {
            continue;
        };
        if p.dims() as usize != query.len() {
            continue;
        }
        for (put_seq, row) in p.rows() {
            values.clear();
            values.extend(floats(row));
            let dist = l2_squared(query, &values);
            if !exact.may_admit(dist) {
                continue;
            }
            let key = DocKey {
                origin_shard_id: m.shard_id,
                put_seq,
            };
            vis.offer(exact, Hit(dist, key))?;
        }
    }
    Ok(())
}

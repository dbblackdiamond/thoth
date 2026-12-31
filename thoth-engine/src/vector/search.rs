//! Nearest-neighbour search through one [`SearchView`]: its pin and its PK-directory snapshot.
//! Per Segment: probe the lists nearest the query by the Codebook its lists were built
//! against (the installed one, or an older one the manifest keeps until they are rebuilt):
//! `vector.nprobe` of them at `k` <= 10, doubling per decade of `k` above
//! ([`scaled_nprobe`]), or the query's own width when it gives one;
//! keeping the `k × rerank_factor` best approximate candidates by code distance (PQ: a sum of
//! table lookups, the table built once per query and Codebook); a Segment without lists has
//! every raw vector of its Seq range compared exactly. A
//! candidate is checked for being the current revision in the view when it would enter a heap,
//! so dead revisions never crowd out live ones. Approximate candidates are then reranked
//! against their raw vectors, read from the canonical record in its Pack through the block
//! cache, only its frame where the block is not cached, shared with the Engine's rerank
//! readers: there is no raw-vector Projection. Candidates are documents: a multi-entry lists
//! file (one entry per row of a document's vectors) gives each document once, at its best
//! row's distance, before visibility and rerank.
//!
//! Under a filter (one bitmap of matching ordinals per Segment, from the filter indexes on the
//! same Rowsets), the search never finds the nearest `k` and filters them after: when the
//! filter matches at most `vector.exact_filter_max_docs` DocKeys, their raw vectors are
//! compared exactly, which is complete; otherwise the filter is pushed into list probing, and
//! while fewer than `k` hits come back the probe widens, doubling its width up to the caller's
//! expansion times the width. A result still short with lists left unprobed compares the
//! matches no probed list held exactly when they fit the same threshold, those without a
//! vector (absent from the lists file's presence) and dead ones dropped first; only when they
//! do not is it `incomplete` (V7).
//!
//! The working memory a search holds (exact scans' chunks, probed lists read from disk, heaps,
//! rerank) is charged to `memory.query_bytes` while it runs, estimated up front (P6, V4).
use super::{canonical_vector, corrupt, Definition, VectorError, EXACT_SCANS, QUERY_SKIPPED};
use crate::derived::RowsetReader;
use crate::log::cache::{allocated, HeapBytes, HoldKind, Lru, QueryHeld};
use crate::log::SearchView;
use crate::manifest::{Manifest, SegmentInfo};
use roaring::RoaringBitmap;
use std::borrow::Cow;
use std::collections::{BinaryHeap, HashMap};
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, AtomicU32, AtomicUsize, Ordering::Relaxed};
use std::sync::{Arc, Mutex};
use thoth_format::limits::MAX_VECTOR_ROWS;
use thoth_format::{
    Codebook, DocKey, EntryShape, FileHeader, FormatError, IvfDirectory, IvfFooter, IvfList,
    Metric, PreparedQuery, PutRef,
};

/// What [`VectorIndex::search`] found.
#[derive(Debug, Clone, PartialEq)]
pub struct VectorHits {
    /// Nearest first, as `(DocKey, distance)` by the definition's metric (squared L2, negated
    /// inner product, or one minus the cosine); ties by DocKey.
    pub hits: Vec<(DocKey, f32)>,
    /// The last Seq the view shows Puts through ([`crate::search::Freshness::indexed_seq`]):
    /// later ones are not searchable yet.
    pub indexed_through: u64,
    /// Segments without lists of a Codebook the manifest lists, searched exactly.
    pub exact_segments: u32,
    /// Candidates dropped because they are not the current revision.
    pub excluded: u64,
    /// Fewer than `k` hits with lists unprobed, so unseen matches may exist: unfiltered, any
    /// such result; under a filter, only when the matches no probed list held (less those
    /// without a vector and the dead ones found) were more than
    /// `vector.exact_filter_max_docs` to compare exactly (V7).
    pub incomplete: bool,
    /// The filter matched few enough DocKeys that all of them were compared exactly.
    pub filter_exact: bool,
    /// Searched without its rerank: the approximate candidates left to [`rerank_candidates`],
    /// nearest first by code distance, ties by DocKey, `hits` holding only the exact ones (the
    /// Segments compared exactly). Empty when the search reranked them itself.
    pub candidates: Vec<(DocKey, f32)>,
    /// Lists probed per Segment with lists, after any widening (0 without lists); the most of
    /// any Codebook's when Segments' lists are of several.
    pub probed_lists: u32,
}

/// What one search's probe and rerank did, for the search counters (`search::metric_names`).
#[derive(Debug, Clone, Default)]
pub(crate) struct VectorWork {
    /// `(Segment, list)` pairs scanned.
    pub lists_probed: u64,
    /// PQ codes scored: every entry of each probed list, a filter's non-matches included
    /// (scored 32 at a time, then dropped; o1qu.4).
    pub codes_scored: u64,
    pub rerank_candidates: u64,
    /// Pack bytes read for the rerank: frames, or blocks where a frame cannot be read alone.
    pub rerank_bytes: u64,
    /// Probe shares that scored a list, one per thread and round: the searching thread's, and
    /// the rerank readers' that helped.
    pub caller_shares: u64,
    pub reader_shares: u64,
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
    /// Each held DocKey's distance. Found by scanning the heap, a push cost O(cap): at top_k
    /// 1000 (cap 32,000) the probe's merged heap serialised every share behind its lock for
    /// ~300 ms a search (thoth-ng-7wq9).
    held: HashMap<DocKey, f32>,
}

impl TopK {
    fn new(cap: usize) -> Self {
        Self {
            cap,
            heap: BinaryHeap::new(),
            held: HashMap::new(),
        }
    }

    /// About what one holding `n` hits allocates: its heap and its map's buckets, a control
    /// byte each.
    fn bytes(n: usize) -> u64 {
        let buckets = (n + 1).saturating_mul(8).div_ceil(7).next_power_of_two();
        allocated((n + 1).next_power_of_two() * size_of::<Hit>())
            + allocated(buckets * (size_of::<(DocKey, f32)>() + 1))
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

    /// Keeps the `cap` smallest, each DocKey once at its smallest distance: a multi-entry file
    /// lists a document once per row, in several lists (a single-entry one only if forged).
    fn push(&mut self, hit: Hit) {
        if let Some(&held) = self.held.get(&hit.1) {
            if held.total_cmp(&hit.0).is_le() {
                return;
            }
            // shortcut: O(cap), only when a held document's nearer row arrives (multi-entry
            // lists); a keyed heap if token-vector probes at large top_k show it.
            self.heap.retain(|h| h.1 != hit.1);
        }
        self.held.insert(hit.1, hit.0);
        self.heap.push(hit);
        if self.heap.len() > self.cap {
            let worst = self.heap.pop().expect("over cap");
            self.held.remove(&worst.1);
        }
    }
}

/// Drops candidates that are not the current revision in the view, counting them, before they
/// take a heap slot.
struct Visibility<'a> {
    view: &'a SearchView,
    excluded: u64,
    /// The vector an exact comparison widens a Put's f16 values into, reused.
    scratch: Vec<f32>,
}

impl<'a> Visibility<'a> {
    fn new(view: &'a SearchView) -> Self {
        Self {
            view,
            excluded: 0,
            scratch: Vec::new(),
        }
    }

    /// `pk`: the hit's Primary key if its Put was read through the view.
    fn offer(&mut self, heap: &mut TopK, hit: Hit, pk: Option<&[u8]>) -> Result<(), VectorError> {
        if !heap.admits(hit) {
            return Ok(());
        }
        if self.view.is_current_put(hit.1, pk)? {
            heap.push(hit);
        } else {
            self.excluded += 1;
        }
        Ok(())
    }

    /// Compares `key`'s raw vector, its Put read from its Pack, exactly. A Put no pinned Pack
    /// holds any more was compacted away, so it is dead: counted as excluded.
    /// As [`canonical_vector`] picks it, widened into `scratch` rather than a new vector.
    fn compare(
        &mut self,
        d: &Definition,
        key: DocKey,
        put: Option<PutRef<'_>>,
        q: &[f32],
        exact: &mut TopK,
    ) -> Result<(), VectorError> {
        let Some(put) = put else {
            self.excluded += 1;
            return Ok(());
        };
        let mut of_field = put.vectors().filter(|v| v.field_id == d.def.field_id);
        let (Some(v), None) = (of_field.next(), of_field.next()) else {
            return Ok(());
        };
        let (metric, scratch) = (d.def.metric, &mut self.scratch);
        let dist = (v.rows == 1 && v.dims == d.def.dims)
            .then(|| {
                v.widen_into(scratch);
                metric.prepare(scratch).map(|v| metric.distance(q, &v))
            })
            .flatten();
        let Some(dist) = dist else {
            metrics::counter!(QUERY_SKIPPED).increment(1);
            return Ok(());
        };
        if exact.may_admit(dist) {
            self.offer(exact, Hit(dist, key), Some(put.pk))?;
        }
        Ok(())
    }
}

/// One Codebook's probing in a search: its lists nearest the query, how many are due and how
/// many the Segments built against it were probed for.
struct Plan {
    cb: Arc<Codebook>,
    /// The query, ready to score the Codebook's codes.
    query: Arc<PreparedQuery>,
    order: Vec<u32>,
    nprobe: u32,
    widest: u32,
    done: usize,
}

/// The `k` nearest live Revisions to `query` in the Segments of `view`, among the matches of
/// `filter` (one bitmap of ordinals per Segment of the view's manifest, in its order) if
/// given. Hybrid callers pass the same view to every retrieval they fuse. `nprobe` overrides
/// the probe width [`scaled_nprobe`] derives from `vector.nprobe` and `k`; both are bounded by
/// `vector.max_nprobe` (thoth-ng-iji2). Without `rerank`, the approximate candidates come back
/// unreranked ([`VectorHits::candidates`]), for a caller reranking several Shards' best at once.
#[allow(clippy::too_many_arguments)]
pub(super) fn search(
    d: &Arc<Definition>,
    view: &SearchView,
    query: &[f32],
    k: usize,
    nprobe: Option<u32>,
    filter: Option<(&[RoaringBitmap], u32)>,
    rerank: bool,
    work: &mut VectorWork,
) -> Result<VectorHits, VectorError> {
    let _turn = view.turn();
    let shared = Prepared::default();
    let mut probes = [Probe::new(
        d, view, query, k, nprobe, filter, rerank, &shared,
    )?];
    probe(&mut probes, view.readers());
    let [p] = probes;
    let (hits, done) = p.finish()?;
    *work = done;
    Ok(hits)
}

/// What the Probes of one search share per Codebook, built by the first that needs them: the
/// query's nearest lists and its prepared query. Every Shard of a Collection probes the same
/// Codebook (ADR-0015), so each Shard's Probe built the same ones; the nearest lists compare
/// every centroid, 2,048 x 1,024 dims at 10M, once per Shard per search (thoth-ng-my6s).
#[derive(Default)]
pub(crate) struct Prepared(Mutex<Vec<PreparedFor>>);

struct PreparedFor {
    /// The Codebook's version and CRC, which names its content.
    codebook: (u64, u32),
    /// The prepared query, bit for bit.
    q: Vec<u32>,
    order: Vec<u32>,
    query: Arc<PreparedQuery>,
}

impl Prepared {
    /// `cb.nearest_lists(q, n)` and `cb.prepare(q)`, the first computed again only when a Probe
    /// wants more lists than any before it: the nearest lists are ordered by (distance, list),
    /// so fewer of them are a prefix of more. Under the lock, so the Shards' Probes wait for the
    /// first to build them rather than each building the same.
    fn get(&self, cb: &Codebook, q: &[f32], n: usize) -> (Vec<u32>, Arc<PreparedQuery>) {
        let n = n.clamp(1, cb.nlist() as usize);
        let (codebook, bits) = ((cb.version(), cb.crc()), q.iter().map(|x| x.to_bits()));
        let mut all = super::lock(&self.0);
        let at = match (all.iter())
            .position(|s| s.codebook == codebook && s.q.iter().copied().eq(bits.clone()))
        {
            Some(at) => at,
            None => {
                all.push(PreparedFor {
                    codebook,
                    q: bits.collect(),
                    order: Vec::new(),
                    query: Arc::new(cb.prepare(q)),
                });
                all.len() - 1
            }
        };
        let s = &mut all[at];
        if s.order.len() < n {
            s.order = cb.nearest_lists(q, n);
        }
        (s.order[..n].to_vec(), Arc::clone(&s.query))
    }
}

/// One [`search`] past its setup ([`Probe::new`]), its lists left to [`probe`], with other
/// Shards' searches of the same query, before [`Probe::finish`] ends it.
pub(crate) struct Probe<'a> {
    d: &'a Arc<Definition>,
    view: &'a SearchView,
    q: Cow<'a, [f32]>,
    k: usize,
    filter: Option<&'a [RoaringBitmap]>,
    rerank: bool,
    out: VectorHits,
    vis: Visibility<'a>,
    exact: TopK,
    /// `None` without lists to probe: none in the view, or the filter was answered exactly.
    lists: Option<Probing<'a>>,
    /// A probe round's first error, which fails the search.
    failed: Option<VectorError>,
    work: VectorWork,
}

/// The lists one search probes, and what its rounds found.
struct Probing<'a> {
    plans: Vec<Plan>,
    probed: Vec<Option<Probed>>,
    /// The filter's matches the probed lists held, per Segment.
    seen: Vec<RoaringBitmap>,
    approx: Merged<'a>,
    cap: usize,
    /// The most the heap holds: `cap`, or the Segments' Puts if fewer.
    most: usize,
    /// Whether a round is due.
    more: bool,
    _held: QueryHeld<'a>,
}

impl<'a> Probe<'a> {
    /// Checks the query, compares exactly what has no lists (or a filter's few matches), and
    /// opens the lists to probe, its nearest lists and prepared query from `shared` (the same
    /// for every Shard's Probe of one search). Under the caller's turn.
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn new(
        d: &'a Arc<Definition>,
        view: &'a SearchView,
        query: &'a [f32],
        k: usize,
        nprobe: Option<u32>,
        filter: Option<(&'a [RoaringBitmap], u32)>,
        rerank: bool,
        shared: &Prepared,
    ) -> Result<Self, VectorError> {
        let (filter, expansion) = match filter {
            Some((f, e)) => (Some(f), e.max(1)),
            None => (None, 1),
        };
        if !view.is_of(&d.store) {
            return Err(VectorError::BadQuery(
                "the view is of another Shard than the index".into(),
            ));
        }
        let q = prepared(d, query)?;
        let m = view.manifest();
        if filter.is_some_and(|f| f.len() != m.segments.len()) {
            return Err(VectorError::BadQuery(
                "a filter is one bitmap per Segment of the view".into(),
            ));
        }
        let mut p = Self {
            d,
            view,
            q,
            k,
            filter,
            rerank,
            out: VectorHits {
                hits: Vec::new(),
                indexed_through: view.shown_through(),
                exact_segments: 0,
                excluded: 0,
                incomplete: false,
                filter_exact: false,
                probed_lists: 0,
                candidates: Vec::new(),
            },
            vis: Visibility::new(view),
            exact: TopK::new(k),
            lists: None,
            failed: None,
            work: VectorWork::default(),
        };
        if k > 0 {
            p.lists = p.setup(nprobe, expansion, shared)?;
        }
        Ok(p)
    }

    fn setup(
        &mut self,
        nprobe: Option<u32>,
        expansion: u32,
        shared: &Prepared,
    ) -> Result<Option<Probing<'a>>, VectorError> {
        let (d, view, k, filter, rerank) = (self.d, self.view, self.k, self.filter, self.rerank);
        let (m, q) = (view.manifest(), &*self.q);
        let v = &d.config.vector;
        // `vector.max_nprobe` bounds it, scaled or given, and each Codebook at its list count; a
        // filter widens it from there. At least one list.
        let base =
            (nprobe.unwrap_or_else(|| scaled_nprobe(v.nprobe, k))).clamp(1, v.max_nprobe.max(1));
        let (threads, dims) = (view.readers().threads() + 1, d.def.dims as usize);
        // A heap takes each document once: it never outgrows the Segments' Puts.
        let docs: usize = m
            .segments
            .iter()
            .map(|s| (s.last_seq - s.first_seq + 1) as usize)
            .sum();
        if let Some(f) = filter {
            let all: Vec<(&SegmentInfo, &RoaringBitmap)> = m.segments.iter().zip(f).collect();
            if let Some(keys) = exact_plan(d, m, &all)? {
                exact_keys(d, &keys, q, &mut self.exact, &mut self.vis)?;
                self.out.filter_exact = true;
                self.out.exact_segments = m.segments.len() as u32;
                return Ok(None);
            }
        }
        // Each Segment's lists and the Codebook they were built against, which may be older than
        // the installed one until the derived worker rebuilds them: each Codebook in use is probed
        // with its own nearest lists.
        let mut plans: Vec<Plan> = Vec::new();
        let mut lists: Vec<Option<(usize, &String)>> = Vec::with_capacity(m.segments.len());
        for s in &m.segments {
            let entry = s
                .indexes
                .iter()
                .find(|i| i.definition_id == d.def.definition_id);
            let Some((info, i)) = entry.and_then(|i| Some((m.codebook_of(i)?, i))) else {
                lists.push(None);
                continue;
            };
            let p = match plans.iter().position(|p| p.cb.version() == info.version) {
                Some(p) => p,
                None => {
                    let cb = d.codebook_for(info)?;
                    let nprobe = base.min(cb.nlist());
                    let widest = nprobe.saturating_mul(expansion).min(cb.nlist());
                    let (order, query) = shared.get(&cb, q, widest as usize);
                    plans.push(Plan {
                        order,
                        query,
                        cb,
                        nprobe,
                        widest,
                        done: 0,
                    });
                    plans.len() - 1
                }
            };
            let suffix = super::lists_suffix(info.version);
            lists.push(
                i.files
                    .iter()
                    .find(|f| f.ends_with(&suffix))
                    .map(|f| (p, f)),
            );
        }
        // `memory.query_bytes` (P6): each thread's chunk of DocKeys, heap and widened vector.
        let held = lists.contains(&None).then(|| {
            let chunk = allocated(EXACT_CHUNK as usize * size_of::<DocKey>())
                + TopK::bytes(k.min(docs))
                + allocated(dims * 4);
            (d.caches.exclusions).hold(HoldKind::VectorExact, threads as u64 * chunk)
        });
        for (i, s) in m.segments.iter().enumerate() {
            if lists[i].is_some() {
                continue;
            }
            self.out.exact_segments += 1;
            metrics::counter!(EXACT_SCANS).increment(1);
            let (exact, vis) = (&mut self.exact, &mut self.vis);
            match filter {
                Some(f) => exact_over(d, view, s, Some(&f[i]), q, exact, vis)?,
                None => exact_over(d, view, s, None, q, exact, vis)?,
            }
        }
        drop(held);
        if plans.is_empty() {
            return Ok(None);
        }
        let cap = k.saturating_mul(v.rerank_factor as usize);
        // Each Segment's lists are opened once for the query.
        let probed = m
            .segments
            .iter()
            .zip(&lists)
            .map(|(s, l)| {
                l.map(|(plan, rel)| {
                    let (rowset, doc_keys) = d.rowset(m, s.rowset_id)?;
                    Ok(Probed {
                        plan,
                        lists: Lists::open(d, s, rel, &plans[plan].cb, doc_keys)?,
                        rowset,
                        doc_keys,
                    })
                })
                .transpose()
            })
            .collect::<Result<Vec<_>, VectorError>>()?;
        if let Some(f) = filter {
            for ((s, p), bits) in m.segments.iter().zip(&probed).zip(f) {
                if let Some(p) = p {
                    within(s, bits, p.doc_keys)?;
                }
            }
            // The nearest matches of a selective filter are spread over all the lists, so the
            // probe starts wider the fewer of the Segments' entries match (thoth-ng-5qk).
            let (matches, entries) = probed
                .iter()
                .zip(f)
                .filter_map(|(p, bits)| Some((bits.len(), p.as_ref()?.doc_keys)))
                .fold((0, 0), |(m, e), (a, b)| (m + a, e + b));
            let start = filtered_nprobe(base, matches, entries);
            for p in &mut plans {
                p.nprobe = start.min(p.cb.nlist());
                if p.nprobe > p.widest {
                    p.widest = p.nprobe;
                    p.order = shared.get(&p.cb, q, p.widest as usize).0;
                }
            }
        }
        // `memory.query_bytes` (P6), held through the rerank: the merged heap, the pending
        // candidates of each thread's share and the largest list it may read from disk (resident
        // lists are charged to their own pool), or the rerank's candidates, results and each
        // reader's decoded vectors.
        let list = probed
            .iter()
            .flatten()
            .filter_map(|pr| match &pr.lists.source {
                Source::File(_, dir) => plans[pr.plan]
                    .order
                    .iter()
                    .map(|&l| dir.list_span(l).1)
                    .max(),
                Source::Resident(_) => None,
            });
        let n = cap.min(docs);
        let pending = allocated(PENDING_PER_CAP * n * size_of::<(f32, usize, u32)>());
        let probe =
            TopK::bytes(n) + threads as u64 * (allocated(list.max().unwrap_or(0)) + pending);
        let reranked = allocated(n * size_of::<DocKey>())
            + allocated(n * size_of::<Result<Option<Hit>, crate::log::LogError>>())
            + threads as u64 * 2 * allocated(dims * 4);
        let held = if rerank { probe.max(reranked) } else { probe };
        Ok(Some(Probing {
            plans,
            seen: vec![RoaringBitmap::new(); m.segments.len()],
            probed,
            approx: Merged::new(cap),
            cap,
            most: n,
            more: true,
            _held: (d.caches.exclusions).hold(HoldKind::VectorProbe, held),
        }))
    }

    /// The lists the due round adds per Segment, at most.
    fn rounds(&self) -> Option<usize> {
        let p = self.lists.as_ref().filter(|p| p.more)?;
        Some(
            p.plans
                .iter()
                .map(|p| p.nprobe as usize - p.done)
                .max()
                .unwrap_or(0),
        )
    }

    /// The due round's `(Segment index, list)` pairs `r` deep: each Segment's `r`-th list of
    /// those the round adds.
    fn round_pairs(&self, r: usize, mut f: impl FnMut(usize, u32)) {
        let Some(p) = self.lists.as_ref().filter(|p| p.more) else {
            return;
        };
        for (i, pr) in p.probed.iter().enumerate() {
            let Some(pr) = pr else { continue };
            let plan = &p.plans[pr.plan];
            if plan.done + r < plan.nprobe as usize {
                f(i, plan.order[plan.done + r]);
            }
        }
    }

    /// Adds what one share of a round found.
    fn absorb(&mut self, share: Result<Share, VectorError>, on_caller: bool) {
        let p = self.lists.as_mut().expect("dealt from a probing search");
        let share = match share {
            Ok(share) => share,
            Err(e) => {
                self.failed.get_or_insert(e);
                p.more = false;
                return;
            }
        };
        match (share.lists > 0, on_caller) {
            (false, _) => {}
            (true, true) => self.work.caller_shares += 1,
            (true, false) => self.work.reader_shares += 1,
        }
        self.work.codes_scored += share.codes;
        self.vis.excluded += share.excluded;
        for (i, bits) in share.seen {
            p.seen[i] |= bits;
        }
    }

    /// Ends the due round: another is due only under a filter short of `k` hits with room to
    /// widen, doubling the lists probed.
    fn end_round(&mut self) {
        let Some(p) = self.lists.as_mut().filter(|p| p.more) else {
            return;
        };
        for plan in &mut p.plans {
            plan.done = plan.nprobe as usize;
        }
        let have = self.exact.heap.len() + super::lock(&p.approx.heap).heap.len();
        if self.filter.is_none() || have >= self.k || p.plans.iter().all(|p| p.nprobe >= p.widest) {
            p.more = false;
            return;
        }
        for plan in &mut p.plans {
            plan.nprobe = plan.nprobe.saturating_mul(2).min(plan.widest);
        }
    }

    /// The search's hits after its probe rounds: reranked, or with its candidates; and what it
    /// did. Under the caller's turn.
    pub(crate) fn finish(self) -> Result<(VectorHits, VectorWork), VectorError> {
        let Self {
            d,
            view,
            q,
            k,
            filter,
            rerank,
            mut out,
            mut vis,
            mut exact,
            lists,
            failed,
            mut work,
        } = self;
        if let Some(e) = failed {
            return Err(e);
        }
        let Some(Probing {
            plans,
            probed,
            seen,
            approx,
            _held,
            ..
        }) = lists
        else {
            return Ok((finish(out, exact, vis), work));
        };
        let m = view.manifest();
        out.probed_lists = plans.iter().map(|p| p.done as u32).max().unwrap_or(0);
        let approx = approx.heap.into_inner().unwrap_or_else(|p| p.into_inner());
        // Unreranked, a candidate counts as a hit: a rerank drops few (non-finite rows), and
        // the caller's may keep any of them.
        let found = if rerank {
            work.rerank_candidates = approx.heap.len() as u64;
            let read = crate::readers::pack_bytes();
            let keys = approx.heap.into_iter().map(|h| h.1).collect();
            rerank_into(d, view, keys, &q, d.def.metric, &mut exact)?;
            work.rerank_bytes = crate::readers::pack_bytes() - read;
            exact.heap.len()
        } else {
            out.candidates = (approx.heap.into_sorted_vec().into_iter())
                .map(|Hit(dist, key)| (key, dist))
                .collect();
            exact.heap.len() + out.candidates.len()
        };
        if found < k && plans.iter().any(|p| (p.done as u32) < p.cb.nlist()) {
            out.incomplete = match filter {
                None => true,
                Some(f) => {
                    // Matches no probed list held, less those its lists file records without
                    // a vector (thoth-ng-ds2.68): compared exactly when they fit, else the
                    // answer may miss them.
                    let mut unseen: Vec<(&SegmentInfo, RoaringBitmap)> = Vec::new();
                    for (i, s) in m.segments.iter().enumerate() {
                        let Some(p) = &probed[i] else { continue };
                        let mut bits = &f[i] - &seen[i];
                        if !bits.is_empty() {
                            p.lists.keep_present(d, &mut bits)?;
                        }
                        if !bits.is_empty() {
                            unseen.push((s, bits));
                        }
                    }
                    drop_dead(d, &mut vis, &mut unseen)?;
                    let unseen: Vec<(&SegmentInfo, &RoaringBitmap)> =
                        unseen.iter().map(|(s, b)| (*s, b)).collect();
                    match exact_plan(d, m, &unseen)? {
                        Some(keys) => {
                            exact_keys(d, &keys, &q, &mut exact, &mut vis)?;
                            false
                        }
                        None => true,
                    }
                }
            };
        }
        Ok((finish(out, exact, vis), work))
    }
}

/// Probes the lists of `probes`, searches of one query on several Shards (or one), a round at a
/// time for them all. Each round probes only the lists it adds: every search's `(Segment,
/// list)` pairs, nearest first (each Segment's first list of the round, then its second, and so
/// on, across the searches), dealt from one index to a share per thread (this one and the free
/// rerank readers), each share taking the next pair none has taken and scoring it into its
/// search's merged heap with the liveness check at admission. A round ends every search but a
/// filtered one short of `k` that can widen. Dealt per Shard, a Shard of many Segments, or one
/// whose share a busy reader took late, was the tail of the search (thoth-ng-s2ev.4).
pub(crate) fn probe(probes: &mut [Probe<'_>], readers: &crate::readers::Readers) {
    share_bound(probes);
    while let Some(rounds) = probes.iter().filter_map(Probe::rounds).max() {
        let mut pairs = Vec::new();
        for r in 0..rounds {
            for (pi, p) in probes.iter().enumerate() {
                p.round_pairs(r, |i, l| pairs.push((pi, i, l)));
            }
        }
        for &(pi, _, _) in &pairs {
            probes[pi].work.lists_probed += 1;
        }
        let (next, caller) = (AtomicUsize::new(0), std::thread::current().id());
        let shares = vec![(); (readers.threads() + 1).min(pairs.len())];
        let all: &[Probe<'_>] = probes;
        let outs = readers.map(shares, |()| {
            let on_caller = std::thread::current().id() == caller;
            (scan_share(all, next_pairs(&pairs, &next)), on_caller)
        });
        for (scanned, on_caller) in outs {
            for (p, share) in probes.iter_mut().zip(scanned) {
                if let Some(share) = share {
                    p.absorb(share, on_caller);
                }
            }
        }
        probes.iter_mut().for_each(Probe::end_round);
    }
}

/// Has the heaps of `probes` share one bound ([`Shared`]) if they are several, of one query
/// keeping as many candidates: the searches of a query on a Collection's Shards.
fn share_bound(probes: &mut [Probe<'_>]) {
    let mut all: Vec<_> = (probes.iter_mut())
        .filter_map(|p| Some((&*p.q, p.k, p.d, p.lists.as_mut()?)))
        .collect();
    let Some((q, cap)) = all.first().map(|(q, _, _, p)| (*q, p.cap)) else {
        return;
    };
    let bits = |q: &[f32]| q.iter().map(|x| x.to_bits()).collect::<Vec<_>>();
    if all.len() < 2
        || all
            .iter()
            .any(|(r, _, _, p)| bits(r) != bits(q) || p.cap != cap)
    {
        return;
    }
    let (shared, m) = (Shared::new(all.len()), cap.div_ceil(all.len()));
    for (slot, (_, k, d, p)) in all.iter_mut().enumerate() {
        // `memory.query_bytes` (P6), as the heap's own is held: its `m` nearest.
        let held = (d.caches.exclusions).hold(HoldKind::VectorProbe, TopK::bytes(m.min(p.most)));
        p.approx.share(Arc::clone(&shared), slot, *k, m, held);
    }
}

/// The DocKeys of `matches`, in DocKey order, if comparing them all exactly fits the query:
/// at most `vector.exact_filter_max_docs` of them, each one Put read through the block cache.
/// `None` when it does not fit.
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
        within(s, bits, doc_keys)?;
        for o in *bits {
            keys.push(rowset.doc_key(o)?);
        }
    }
    Ok(Some(keys))
}

/// Drops dead matches from `unseen` while they keep it over `vector.exact_filter_max_docs`:
/// the filter indexes list deleted and superseded matches until a merge, and no list holds
/// them, so they would make a result with every live match `incomplete`. Each is counted in
/// `excluded`. At most twice the threshold are checked; past that, or once more than the
/// threshold are live, it stops.
fn drop_dead(
    d: &Definition,
    vis: &mut Visibility<'_>,
    unseen: &mut [(&SegmentInfo, RoaringBitmap)],
) -> Result<(), VectorError> {
    let max = u64::from(d.config.vector.exact_filter_max_docs);
    let mut total: u64 = unseen.iter().map(|(_, b)| b.len()).sum();
    let (mut checks, mut live) = (2 * max, 0);
    for (s, bits) in unseen {
        let (rowset, _) = d.rowset(vis.view.manifest(), s.rowset_id)?;
        let mut dead = RoaringBitmap::new();
        for o in bits.iter() {
            if total <= max || live > max || checks == 0 {
                break;
            }
            checks -= 1;
            if vis.view.is_current(rowset.doc_key(o)?)? {
                live += 1;
            } else {
                dead.insert(o);
                total -= 1;
                vis.excluded += 1;
            }
        }
        *bits -= dead;
    }
    Ok(())
}

/// V7: an ordinal beyond its Rowset is `BadQuery`.
fn within(s: &SegmentInfo, bits: &RoaringBitmap, doc_keys: u64) -> Result<(), VectorError> {
    if bits.max().is_some_and(|o| u64::from(o) >= doc_keys) {
        return Err(VectorError::BadQuery(format!(
            "a filter ordinal beyond Segment {}'s {doc_keys} entries",
            s.segment_id
        )));
    }
    Ok(())
}

/// `keys` compared exactly against their raw vectors: each match's frame alone (its block's
/// where the cache holds it), read on this thread and the Engine's rerank readers, cached
/// nowhere. Through whole blocks, a filter matching one document in ten read every block of
/// the Shard per search through the block cache, ~4 GB a search at 32 Shards (thoth-ng-ds2.74).
fn exact_keys(
    d: &Definition,
    keys: &[DocKey],
    q: &[f32],
    exact: &mut TopK,
    vis: &mut Visibility<'_>,
) -> Result<(), VectorError> {
    let (def, q) = (d.def, q.to_vec());
    // `None`: no pinned Pack holds the Put, so it was compacted away (dead). Skips are counted
    // here, in the caller's metrics scope, not on the readers.
    let read = vis
        .view
        .read_samples(keys.to_vec(), def.field_id, move |key, put| {
            let put = put?;
            let mut row = Vec::new();
            let v = super::canonical_or_skip(&put.vectors, &def, &mut row);
            Some(v.map(|v| v.map(|v| (Hit(def.metric.distance(&q, &v), key), put.pk))))
        });
    for found in read {
        match found? {
            None => vis.excluded += 1,
            Some(Err(super::Skip)) => metrics::counter!(QUERY_SKIPPED).increment(1),
            Some(Ok(None)) => {}
            Some(Ok(Some((hit, pk)))) => vis.offer(exact, hit, Some(&pk))?,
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

/// `query` prepared for `d`'s metric: `dims` finite values, not all zero under cosine.
fn prepared<'q>(d: &Definition, query: &'q [f32]) -> Result<Cow<'q, [f32]>, VectorError> {
    (query.len() == d.def.dims as usize)
        .then(|| d.def.metric.prepare(query))
        .flatten()
        .ok_or_else(|| {
            VectorError::BadQuery(format!(
                "a query is {} finite values (of non-zero length under cosine), not {}",
                d.def.dims,
                query.len()
            ))
        })
}

/// The rerank a [`search`] without `rerank` left out: `candidates`, approximate ones such
/// searches found through this `view` or an earlier one (each checked current there, and not
/// again here), reranked against their raw
/// vectors, the nearest `k` of them, nearest first, ties by DocKey.
pub(super) fn rerank_candidates(
    d: &Arc<Definition>,
    view: &SearchView,
    query: &[f32],
    k: usize,
    candidates: Vec<DocKey>,
    work: &mut VectorWork,
) -> Result<Vec<(DocKey, f32)>, VectorError> {
    if !view.is_of(&d.store) {
        return Err(VectorError::BadQuery(
            "the view is of another Shard than the index".into(),
        ));
    }
    let _turn = view.turn();
    let q = prepared(d, query)?;
    // `memory.query_bytes` (P6), as `search` holds it for its own rerank.
    let (threads, n) = (view.readers().threads() + 1, candidates.len());
    let held = allocated(n * size_of::<DocKey>())
        + allocated(n * size_of::<Result<Option<Hit>, crate::log::LogError>>())
        + threads as u64 * 2 * allocated(d.def.dims as usize * 4);
    let _held = (d.caches.exclusions).hold(HoldKind::VectorProbe, held);
    let mut exact = TopK::new(k);
    work.rerank_candidates = n as u64;
    let read = crate::readers::pack_bytes();
    rerank_into(d, view, candidates, &q, d.def.metric, &mut exact)?;
    work.rerank_bytes = crate::readers::pack_bytes() - read;
    let hits = exact.heap.into_sorted_vec().into_iter();
    Ok(hits.map(|Hit(dist, key)| (key, dist)).collect())
}

/// Reranks approximate candidates against their raw vectors into `exact`, each read as its
/// frame alone where its block is not cached, in put_seq order on this thread and the
/// Engine's rerank readers together (`SearchView::read_rows`, as a rescore reads), so their
/// reads wait on the disk together. A candidate whose Put no pinned Pack holds any more was
/// compacted away, so it is dead: it is dropped. The heap keeps the smallest by (distance,
/// DocKey) whatever the order, so the answer is the same as a serial rerank's; any read's
/// error fails the search.
fn rerank_into(
    d: &Definition,
    view: &SearchView,
    mut candidates: Vec<DocKey>,
    q: &[f32],
    metric: Metric,
    exact: &mut TopK,
) -> Result<(), VectorError> {
    candidates.sort_unstable_by_key(|k| k.put_seq);
    let (def, q) = (d.def, q.to_vec());
    // One f16 row per Put.
    let row_bytes = u64::from(def.dims) * 2;
    let hits = view.read_rows(candidates, def.field_id, row_bytes, move |key, rows| {
        let rows = rows?;
        let mut row = Vec::new();
        let v = canonical_vector(std::slice::from_ref(&rows), &def, QUERY_SKIPPED, &mut row)?;
        Some(Hit(metric.distance(&q, &v), key))
    });
    for hit in hits {
        if let Some(hit) = hit? {
            if exact.admits(hit) {
                exact.push(hit);
            }
        }
    }
    Ok(())
}

/// The filter's matches on one Segment (every Rowset entry without a filter), compared
/// exactly against their raw vectors. Non-finite vectors are skipped and counted. Revisions a
/// merge dropped from the Rowset are dead, so leaving them out changes nothing.
fn exact_over(
    d: &Definition,
    view: &SearchView,
    s: &SegmentInfo,
    matches: Option<&RoaringBitmap>,
    q: &[f32],
    exact: &mut TopK,
    vis: &mut Visibility<'_>,
) -> Result<(), VectorError> {
    if matches.is_some_and(RoaringBitmap::is_empty) {
        return Ok(());
    }
    let (rowset, doc_keys) = d.rowset(view.manifest(), s.rowset_id)?;
    let all;
    let matches = match matches {
        Some(m) => m,
        None => {
            all = RoaringBitmap::from_sorted_iter(0..doc_keys as u32).expect("sorted");
            &all
        }
    };
    within(s, matches, doc_keys)?;
    // Chunks of ordinals over this thread and the readers, as probes are: on one thread a
    // Segment without lists took seconds per search (thoth-ng-swv).
    let chunks: Vec<std::ops::Range<u32>> = (0..doc_keys as u32)
        .step_by(EXACT_CHUNK as usize)
        .map(|lo| lo..lo.saturating_add(EXACT_CHUNK).min(doc_keys as u32))
        .collect();
    // Every hit merged into `best` passed the liveness check, so a chunk's heap starts from it:
    // a candidate that cannot beat k live hits is never checked (thoth-ng-o63: from empty
    // heaps, is_current at admission dominated the scan).
    let best = std::sync::Mutex::new(std::mem::replace(exact, TopK::new(exact.cap)));
    let outs = view.readers().map(chunks, |r| {
        let mut heap = super::lock(&best).clone();
        let mut vis = Visibility::new(view);
        let all = rowset.doc_keys_in(r.clone())?;
        let keys = matches
            .range(r.clone())
            .map(|o| all[(o - r.start) as usize]);
        view.read_puts(keys, |key, put| vis.compare(d, key, put, q, &mut heap))?;
        let mut best = super::lock(&best);
        for hit in heap.heap {
            if best.admits(hit) {
                best.push(hit);
            }
        }
        Ok::<_, VectorError>(vis.excluded)
    });
    for excluded in outs {
        vis.excluded += excluded?;
    }
    *exact = best.into_inner().unwrap_or_else(|p| p.into_inner());
    Ok(())
}

/// Rowset ordinals an exact scan hands a thread at a time.
const EXACT_CHUNK: u32 = 4096;

/// One Segment's whole lists file, verified at load ([`IvfDirectory::decode_file`]) and kept
/// in `memory.ann_resident_bytes` (P6: admitted into free room, never evicted for), so a probe
/// of it reads nothing from disk and checks no CRC again (ADR-0011).
pub struct ResidentLists {
    bytes: Vec<u8>,
    dir: IvfDirectory,
    /// The heap of its key's path, charged here (the entry charge covers the `String` itself).
    key_bytes: u64,
}

impl HeapBytes for ResidentLists {
    fn heap_bytes(&self) -> u64 {
        allocated(self.bytes.capacity())
            + allocated(self.dir.heap_bytes())
            + (self.dir.presence()).map_or(0, |p| allocated(p.serialized_size()))
            + self.key_bytes
    }
}

/// Where a probe reads a Segment's lists from: the resident copy, or the file list by list.
enum Source {
    Resident(Arc<ResidentLists>),
    File(Box<dyn crate::fs::FsFile>, Box<IvfDirectory>),
}

struct Lists {
    source: Source,
    path: PathBuf,
}

impl Lists {
    /// The resident copy if cached; else opened for per-list reads (the SSD path a Shard past
    /// the budget takes for the files it does not hold), and loaded whole in the background
    /// for later searches if it fits the pool's free room ([`load_resident`]).
    fn open(
        d: &Arc<Definition>,
        s: &SegmentInfo,
        rel: &str,
        cb: &Arc<Codebook>,
        doc_keys: u64,
    ) -> Result<Self, VectorError> {
        let key = (d.tag, rel.to_owned());
        let path = d.files.root.join(rel);
        if let Some(r) = d.caches.resident_lists.get(&key) {
            return Ok(Self {
                source: Source::Resident(r),
                path,
            });
        }
        let file = d.files.fs.open(&path)?;
        let dir = read_directory(&*file, &path)?;
        check_lists(d, s, cb, doc_keys, &dir, &path)?;
        load_resident(d, s, cb, doc_keys, key, &path, file.len());
        Ok(Self {
            source: Source::File(file, Box::new(dir)),
            path,
        })
    }

    fn dir(&self) -> &IvfDirectory {
        match &self.source {
            Source::Resident(r) => &r.dir,
            Source::File(_, dir) => dir,
        }
    }

    /// Keeps in `bits` only the ordinals with an entry in these lists: those with a vector. A
    /// file written before presences keeps them all. From disk, the presence is read and
    /// checked, charged to `memory.query_bytes` (P6) while it is.
    fn keep_present(&self, d: &Definition, bits: &mut RoaringBitmap) -> Result<(), VectorError> {
        match &self.source {
            Source::Resident(r) => {
                if let Some(p) = r.dir.presence() {
                    *bits &= p;
                }
            }
            Source::File(file, dir) => {
                if let Some((offset, len)) = dir.presence_span() {
                    // Its bytes and, decoded, about as many again.
                    let _held =
                        (d.caches.exclusions).hold(HoldKind::VectorProbe, 2 * allocated(len));
                    let mut buf = vec![0u8; len];
                    file.read_at(offset, &mut buf)?;
                    *bits &=
                        (dir.decode_presence(&buf)).map_err(|e| corrupt(self.path.clone(), e))?;
                }
            }
        }
        Ok(())
    }

    /// List `l`'s entries: from the resident copy, or read into `buf` and checked.
    fn list<'a>(&'a self, l: u32, buf: &'a mut Vec<u8>) -> Result<IvfList<'a>, VectorError> {
        match &self.source {
            Source::Resident(r) => Ok(r.dir.verified_list(l, &r.bytes)),
            Source::File(file, dir) => {
                let (offset, len) = dir.list_span(l);
                buf.resize(len, 0);
                file.read_at(offset, buf)?;
                dir.decode_list(l, buf)
                    .map_err(|e| corrupt(self.path.clone(), e))
            }
        }
    }
}

/// If one Segment's whole lists file fits `memory.ann_resident_bytes`' free room (P6: admitted
/// into free room, never evicted for) and no other load runs on this Engine, reads and verifies
/// it on a new thread and caches it if it still fits. The pool is charged for it from before
/// the read allocates until the entry takes the charge over or the bytes drop (uncharged, a
/// 1.14 GB load held ~14% of an 8 GiB Engine off the books for ~2 s; thoth-ng-o1qu.8). No
/// search waits for it: read on the search path, a new Segment's file stalled every search
/// missing it for the read (plexsrv 10M, 8 GiB pool: 20-25 ms per ~25 MB, ~100 ms per ~118 MB;
/// thoth-ng-ybri). A hint: if the thread or the file cannot be had, the file stays on per-list
/// reads.
fn load_resident(
    d: &Arc<Definition>,
    s: &SegmentInfo,
    cb: &Arc<Codebook>,
    doc_keys: u64,
    key: (u64, String),
    path: &std::path::Path,
    len: u64,
) {
    /// The Engine's load, ended when the thread ends, or if none starts.
    struct Loading(Arc<Definition>);
    impl Drop for Loading {
        fn drop(&mut self) {
            (self.0.caches.resident_loading).store(false, std::sync::atomic::Ordering::Release);
        }
    }
    let about = resident_charge(cb, &key, len);
    // Held until the entry is in: a Shard closing meanwhile releases it once the load ends.
    let Some(shared) = d.files.shared.upgrade() else {
        return;
    };
    if !d.caches.resident_lists.has_room(about)
        || (d.caches.resident_loading).swap(true, std::sync::atomic::Ordering::AcqRel)
    {
        return;
    }
    let loading = Loading(Arc::clone(d));
    // Opened here, where the search's pin keeps the file.
    let Ok(file) = d.files.fs.open(path) else {
        return;
    };
    let (s, cb, path) = (s.clone(), Arc::clone(cb), path.to_owned());
    let load = move || {
        let (d, _shared) = (&loading.0, shared);
        // `has_room` above only spares a thread: the room is taken here, or the load is skipped.
        if let Some(mut reserved) = d.caches.resident_lists.reserve(about) {
            load_reserved(d, &s, &cb, doc_keys, key, &*file, &path, &mut reserved);
        }
    };
    let _ = std::thread::Builder::new()
        .name("resident-lists".into())
        .spawn(load);
}

/// Loads merged Segment `s`'s lists file whole on the merge's thread before its publish, if it
/// fits the pool's free room beside its inputs' lists (P6), so no search after the publish
/// probes it from a cold file (thoth-ng-o1qu.7: a 1.15 GB file loaded 3-8 s after a tier-3
/// publish, vector 282-332 ms meanwhile); whether it is cached. If not, the first searches
/// after the publish load it as any Segment's ([`load_resident`]) once the GC frees the inputs'
/// room. Not one of [`load_resident`]'s one-at-a-time loads: it starts no thread, and its
/// reservation bounds its memory as theirs do.
pub(super) fn preload(d: &Definition, s: &SegmentInfo, doc_keys: u64) -> bool {
    let m = d.store.current();
    let found = (|| {
        let i = (s.indexes.iter()).find(|i| i.definition_id == d.def.definition_id)?;
        let info = m.as_ref()?.codebook_of(i)?;
        let suffix = super::lists_suffix(info.version);
        let rel = i.files.iter().find(|f| f.ends_with(&suffix))?;
        Some((rel.clone(), d.codebook_for(info).ok()?))
    })();
    let Some((rel, cb)) = found else {
        return false;
    };
    let path = d.files.root.join(&rel);
    let Ok(file) = d.files.fs.open(&path) else {
        return false;
    };
    let key = (d.tag, rel);
    let about = resident_charge(&cb, &key, file.len());
    let Some(mut reserved) = d.caches.resident_lists.reserve(about) else {
        return false;
    };
    load_reserved(d, s, &cb, doc_keys, key, &*file, &path, &mut reserved)
}

/// What a lists file `len` bytes long under `key` is charged resident, about: its bytes, its
/// directory, its key and its entry.
fn resident_charge(cb: &Codebook, key: &(u64, String), len: u64) -> u64 {
    allocated(len as usize)
        + 8 * u64::from(cb.nlist())
        + allocated(key.1.len())
        + Lru::<(u64, String), ResidentLists>::ENTRY_BYTES
}

/// Reads and verifies `file` whole and caches it under `key` in the room `reserved` holds;
/// whether it is cached.
#[allow(clippy::too_many_arguments)]
fn load_reserved(
    d: &Definition,
    s: &SegmentInfo,
    cb: &Codebook,
    doc_keys: u64,
    key: (u64, String),
    file: &dyn crate::fs::FsFile,
    path: &std::path::Path,
    reserved: &mut crate::log::cache::Held<'_, (u64, String), ResidentLists>,
) -> bool {
    let (started, len) = (std::time::Instant::now(), file.len());
    let key_bytes = allocated(key.1.len());
    let loaded = (|| {
        let mut bytes = vec![0u8; len as usize];
        file.read_at(0, &mut bytes)?;
        let dir = IvfDirectory::decode_file(&bytes).map_err(|e| corrupt(path.to_owned(), e))?;
        check_lists(d, s, cb, doc_keys, &dir, path)?;
        Ok::<_, VectorError>(ResidentLists {
            bytes,
            dir,
            key_bytes,
        })
    })();
    match loaded {
        Ok(r) => {
            let cached = (d.caches.resident_lists).put_reserved(reserved, key, Arc::new(r));
            let ms = started.elapsed().as_secs_f64() * 1e3;
            if ms > 20.0 {
                tracing::info!(bytes = len, ms, cached, path = %path.display(), "resident lists loaded");
            }
            cached
        }
        Err(e) => {
            tracing::warn!(path = %path.display(), "resident lists not loaded: {e}");
            false
        }
    }
}

/// Reads one Segment's lists directory, checked against the Segment and the Codebook, for a
/// merge's per-list reads.
pub(super) fn open_lists(
    d: &Definition,
    s: &SegmentInfo,
    rel: &str,
    cb: &Codebook,
    doc_keys: u64,
) -> Result<(Box<dyn crate::fs::FsFile>, IvfDirectory, PathBuf), VectorError> {
    let path = d.files.root.join(rel);
    let file = d.files.fs.open(&path)?;
    let dir = read_directory(&*file, &path)?;
    check_lists(d, s, cb, doc_keys, &dir, &path)?;
    Ok((file, dir, path))
}

/// A lists file's directory from its header and tail.
fn read_directory(
    file: &dyn crate::fs::FsFile,
    path: &std::path::Path,
) -> Result<IvfDirectory, VectorError> {
    let path = path.to_owned();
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
    IvfDirectory::decode(&head, &tail, len).map_err(|e| corrupt(path, e))
}

/// The directory names this Segment's lists of `cb` (V5).
fn check_lists(
    d: &Definition,
    s: &SegmentInfo,
    cb: &Codebook,
    doc_keys: u64,
    dir: &IvfDirectory,
    path: &std::path::Path,
) -> Result<(), VectorError> {
    let (h, f) = (&dir.header, &dir.footer);
    let mine = FileHeader {
        first_seq: s.first_seq,
        ..d.shard_header
    };
    if *h != mine
        || (f.field_id, f.rowset_id) != (d.def.field_id, s.rowset_id)
        || (f.codebook_version, f.codebook_crc) != (cb.version(), cb.crc())
        || (f.dims, f.nlist, u32::from(f.subquantizers))
            != (cb.dims(), cb.nlist(), cb.subquantizers())
        || u64::from(f.entry_count)
            > match f.entry_shape {
                EntryShape::Single => doc_keys,
                EntryShape::Multi => doc_keys.saturating_mul(MAX_VECTOR_ROWS as u64),
            }
    {
        return Err(corrupt(
            path.to_owned(),
            FormatError::Malformed("IVF lists of another Segment or Codebook"),
        ));
    }
    Ok(())
}

/// One Segment in a probe: its lists, Rowset and the Codebook plan its lists were built with.
struct Probed {
    plan: usize,
    lists: Lists,
    rowset: Arc<RowsetReader>,
    doc_keys: u64,
}

/// What one thread's share of a round's probed lists found besides its hits.
struct Share {
    excluded: u64,
    /// Lists it scored.
    lists: u64,
    /// Codes it scored.
    codes: u64,
    /// Under a filter, the matches its lists held, per Segment index.
    seen: Vec<(usize, RoaringBitmap)>,
}

/// The heap of `cap` every share of a probe offers into, and its worst distance once full (as
/// [`order_key`], `u32::MAX` until then), read without the lock (thoth-ng-kgbo). With a heap
/// per share, each paid a DocKey read and a liveness check for each of its own `cap` nearest:
/// shares × `cap` per search, most of them dropped at the merge.
struct Merged<'a> {
    heap: Mutex<TopK>,
    bound: AtomicU32,
    /// Its part in the bound of the search's Shards' heaps, if it shares one ([`Merged::share`]).
    sharing: Option<Sharing<'a>>,
    /// Whether the heap holds `k` live documents.
    joined: AtomicBool,
}

/// One heap's part in [`Shared`]: its slot, `k`, and its `m` nearest live documents.
struct Sharing<'a> {
    all: Arc<Shared>,
    slot: usize,
    k: usize,
    near: Mutex<TopK>,
    _held: QueryHeld<'a>,
}

/// The bound the heaps of one search's Shards share (thoth-ng-w3bg). The caller reranks the
/// best `cap` of all their candidates (the Coordinator's `rerank_once`), so a candidate farther
/// than `cap` live documents of any of them is in nobody's answer. Unshared, each Shard read a
/// DocKey and checked liveness for its own `cap` nearest: 4 Shards ~2,840 per search against
/// one Shard's ~735 on 4M documents.
struct Shared {
    /// The least of two: the worst of any full heap, and the most of [`Self::nth`] once every
    /// heap set its slot (`m` = `cap` / heaps, rounded up, from each: `cap` at least).
    bound: AtomicU32,
    /// Each heap's `m`-th nearest live document, `u32::MAX` until it holds `m`.
    nth: Vec<AtomicU32>,
}

impl Shared {
    fn new(heaps: usize) -> Arc<Self> {
        Arc::new(Self {
            bound: AtomicU32::new(u32::MAX),
            nth: (0..heaps).map(|_| AtomicU32::new(u32::MAX)).collect(),
        })
    }
}

impl<'a> Merged<'a> {
    fn new(cap: usize) -> Self {
        Self {
            heap: Mutex::new(TopK::new(cap)),
            bound: AtomicU32::new(u32::MAX),
            sharing: None,
            joined: AtomicBool::new(false),
        }
    }

    /// Joins `all` in `slot`, keeping its `m` nearest. Its bound applies once this heap holds
    /// `k` live documents, so a Shard it cuts still finds `k`, and whether it is short of them
    /// (`incomplete`, a filtered probe's widening) is what it would be alone.
    /// `held`: the near heap's charge, released with it.
    fn share(&mut self, all: Arc<Shared>, slot: usize, k: usize, m: usize, held: QueryHeld<'a>) {
        let near = Mutex::new(TopK::new(m));
        self.sharing = Some(Sharing {
            all,
            slot,
            k,
            near,
            _held: held,
        });
    }

    /// The bound a candidate is checked against: the heap's own, or the search's if lower.
    fn bound(&self) -> u32 {
        let own = self.bound.load(Relaxed);
        match &self.sharing {
            Some(s) if self.joined.load(Relaxed) => own.min(s.all.bound.load(Relaxed)),
            _ => own,
        }
    }

    /// Whether a candidate at `distance` may still enter. A bound read is one a heap (this one,
    /// or another Shard's of the search) had when it held `cap` live documents at most that
    /// far, so one strictly farther can be neither in the best `cap` of them all nor its
    /// document's nearest row: dropping it changes nothing the caller keeps. Relaxed: a stale
    /// bound is only looser, and nothing else is read through it.
    fn may_admit(&self, distance: f32) -> bool {
        order_key(distance) <= self.bound()
    }

    /// Offers `hit` through `live`, the liveness check, which runs without the lock; `false`
    /// if it was dead.
    fn offer(
        &self,
        hit: Hit,
        live: impl FnOnce() -> Result<bool, VectorError>,
    ) -> Result<bool, VectorError> {
        if !super::lock(&self.heap).admits(hit) {
            return Ok(true);
        }
        if !live()? {
            return Ok(false);
        }
        let mut top = super::lock(&self.heap);
        top.push(hit);
        let (len, worst) = (top.heap.len(), top.heap.peek().expect("just pushed").0);
        if len == top.cap {
            // Under the lock, so stores follow the heap: its worst only ever shrinks.
            self.bound.store(order_key(worst), Relaxed);
        }
        if let Some(s) = &self.sharing {
            if len == top.cap {
                s.all.bound.fetch_min(order_key(worst), Relaxed);
            }
            if len >= s.k {
                self.joined.store(true, Relaxed);
            }
            let mut near = super::lock(&s.near);
            if near.admits(hit) {
                near.push(hit);
                if near.heap.len() == near.cap {
                    let nth = near.heap.peek().expect("a full heap").0;
                    s.all.nth[s.slot].store(order_key(nth), Relaxed);
                    // Stale slots are only higher: each value held its `m` live documents.
                    let most = s.all.nth.iter().map(|n| n.load(Relaxed)).max();
                    s.all.bound.fetch_min(most.unwrap_or(u32::MAX), Relaxed);
                }
            }
        }
        Ok(true)
    }
}

/// `d`'s bits ordered as [`f32::total_cmp`] orders `d`, for an atomic to hold a distance.
fn order_key(d: f32) -> u32 {
    let b = d.to_bits();
    if b >> 31 == 1 {
        !b
    } else {
        b | 1 << 31
    }
}

/// Scores `share`'s `(search, Segment index, list)` pairs, each into its search's merged heap,
/// offering candidates it may admit through the view's liveness check in batches per search,
/// nearest first (a multi-entry file's document once, at its best row of the share's lists).
/// However the shares interleave, a search's heap ends with the `cap` nearest live documents
/// of every share's lists: each one's nearest row is offered (see [`Merged::may_admit`]) and
/// the heap keeps the smallest whatever the order. One outcome per search of `probes`, `None`
/// for those the share took no pair of.
fn scan_share(
    probes: &[Probe<'_>],
    share: impl Iterator<Item = (usize, usize, u32)>,
) -> Vec<Option<Result<Share, VectorError>>> {
    let mut scans: Vec<Option<Scan>> = probes.iter().map(|_| None).collect();
    let (mut buf, mut dists) = (Vec::new(), Vec::new());
    for (pi, i, l) in share {
        let p = &probes[pi];
        let scan = scans[pi].get_or_insert_with(|| Scan::new(p));
        if scan.failed.is_none() {
            if let Err(e) = scan.list(p, i, l, &mut buf, &mut dists) {
                scan.failed = Some(e);
            }
        }
    }
    (scans.into_iter().zip(probes))
        .map(|(scan, p)| scan.map(|s| s.finish(p)))
        .collect()
}

/// One share's scan of one search's lists: what they held, and the candidates not offered yet.
struct Scan {
    out: Share,
    /// A multi-entry file's rows, per Segment index.
    rows: Vec<Vec<(u32, f32)>>,
    pending: Vec<(f32, usize, u32)>,
    failed: Option<VectorError>,
}

impl Scan {
    fn new(p: &Probe<'_>) -> Self {
        let probing = p.lists.as_ref().expect("dealt from a probing search");
        Self {
            out: Share {
                excluded: 0,
                lists: 0,
                codes: 0,
                seen: Vec::new(),
            },
            rows: vec![Vec::new(); probing.probed.len()],
            pending: Vec::new(),
            failed: None,
        }
    }

    /// Scores Segment `i`'s list `l`, offering the pending candidates once they are many.
    fn list(
        &mut self,
        p: &Probe<'_>,
        i: usize,
        l: u32,
        buf: &mut Vec<u8>,
        dists: &mut Vec<f32>,
    ) -> Result<(), VectorError> {
        let Probing {
            plans,
            probed,
            approx,
            cap,
            ..
        } = p.lists.as_ref().expect("dealt from a probing search");
        let out = &mut self.out;
        out.lists += 1;
        let pr = probed[i].as_ref().expect("dealt from a Segment with lists");
        let plan = &plans[pr.plan];
        let only = p.filter.map(|f| &f[i]);
        let multi = pr.lists.dir().footer.entry_shape == EntryShape::Multi;
        let list = pr.lists.list(l, buf)?;
        // Every code at once, 32 to a table pass (o1qu.4); a filter drops entries after.
        dists.clear();
        plan.cb.list_distances(&plan.query, &list, dists);
        out.codes += dists.len() as u64;
        // The bound once per list and batch, not per entry: other shares keep moving it.
        let mut bound = approx.bound();
        for ((ordinal, _row), &dist) in list.keys().zip(dists.iter()) {
            if let Some(f) = only {
                if !f.contains(ordinal) {
                    continue;
                }
                match out.seen.iter_mut().find(|(s, _)| *s == i) {
                    Some((_, bits)) => {
                        bits.insert(ordinal);
                    }
                    None => out.seen.push((i, RoaringBitmap::from_iter([ordinal]))),
                }
            }
            if order_key(dist) > bound {
                continue;
            }
            if u64::from(ordinal) >= pr.doc_keys {
                return Err(corrupt(
                    pr.lists.path.clone(),
                    FormatError::Malformed("IVF ordinal beyond its Rowset"),
                ));
            }
            if multi {
                self.rows[i].push((ordinal, dist));
                continue;
            }
            self.pending.push((dist, i, ordinal));
            if self.pending.len() >= PENDING_PER_CAP * cap {
                let excluded = &mut out.excluded;
                offer_nearest(&mut self.pending, approx, |d, i, o| {
                    resolve(p, excluded, d, i, o)
                })?;
                bound = approx.bound();
            }
        }
        Ok(())
    }

    /// Offers what is pending, a multi-entry file's documents at their best rows first.
    fn finish(mut self, p: &Probe<'_>) -> Result<Share, VectorError> {
        if let Some(e) = self.failed {
            return Err(e);
        }
        let probing = p.lists.as_ref().expect("dealt from a probing search");
        let (approx, cap) = (&probing.approx, probing.cap);
        let excluded = &mut self.out.excluded;
        let mut offer = |d, i, o| resolve(p, excluded, d, i, o);
        let rows = std::mem::take(&mut self.rows);
        for (i, rows) in rows.into_iter().enumerate().filter(|(_, r)| !r.is_empty()) {
            for (ordinal, dist) in best_rows(rows) {
                self.pending.push((dist, i, ordinal));
                if self.pending.len() >= PENDING_PER_CAP * cap {
                    offer_nearest(&mut self.pending, approx, &mut offer)?;
                }
            }
        }
        offer_nearest(&mut self.pending, approx, offer)?;
        Ok(self.out)
    }
}

/// Offers Segment `i`'s `ordinal` at `dist` into `p`'s merged heap: its DocKey from the Rowset,
/// then the liveness check, a dead one counted in `excluded`.
fn resolve(
    p: &Probe<'_>,
    excluded: &mut u64,
    dist: f32,
    i: usize,
    ordinal: u32,
) -> Result<(), VectorError> {
    let probing = p.lists.as_ref().expect("dealt from a probing search");
    let pr = probing.probed[i]
        .as_ref()
        .expect("pending from probed Segments");
    let key = pr.rowset.doc_key(ordinal)?;
    let live =
        (probing.approx).offer(Hit(dist, key), || Ok(p.view.is_current_put(key, None)?))?;
    *excluded += u64::from(!live);
    Ok(())
}

/// A share's pending candidates (`(distance, Segment index, ordinal)`) at most this many times
/// the heap's capacity before they are offered.
const PENDING_PER_CAP: usize = 4;

/// The pairs a share scores: the next of `pairs` none has taken, while any is left. Dealt
/// round-robin by count up front, a share took the same Segments every round whenever their
/// count shared a factor with the shares', Segments differ in size by tiers, and a share a busy
/// reader took late was its alone, so a round waited for the slowest share. Taken one at a time,
/// threads end at most a list apart. More shares than threads balanced too, but each share's
/// last pending batch offered more candidates to the liveness check: 4 per thread cost 15-20%
/// more CPU per vector clause on the 1M soak (thoth-ng-o1qu.2).
fn next_pairs<'a, T: Copy>(pairs: &'a [T], next: &'a AtomicUsize) -> impl Iterator<Item = T> + 'a {
    std::iter::from_fn(|| pairs.get(next.fetch_add(1, Relaxed)).copied())
}

/// Offers `pending` nearest first through `offer` (a Rowset read for the DocKey, then the
/// liveness check) while `merged` may still admit them. Offered in scan order, every candidate
/// that beat the heap's worst so far paid both, most to be evicted later: 17% of search CPU
/// on 4 Shards at 10M (thoth-ng-4vew). The heap keeps the smallest live hits whatever the
/// order, so the result is the same; only `excluded` counts fewer of the dead.
fn offer_nearest(
    pending: &mut Vec<(f32, usize, u32)>,
    merged: &Merged<'_>,
    mut offer: impl FnMut(f32, usize, u32) -> Result<(), VectorError>,
) -> Result<(), VectorError> {
    pending.sort_unstable_by(|a, b| a.0.total_cmp(&b.0));
    for &(dist, i, ordinal) in pending.iter() {
        // Sorted: nothing after the first the heap cannot admit could enter either.
        if !merged.may_admit(dist) {
            break;
        }
        offer(dist, i, ordinal)?;
    }
    pending.clear();
    Ok(())
}

/// The probe width at `k`: `nprobe` (`vector.nprobe`, tuned at top_k 10) up to `k` 10,
/// doubling per decade of `k` above, so 2x at 100 and 4x at 1,000 (thoth-ng-iji2: at 10M on
/// 2,048 lists, neighbour recall@1000 at nprobe 128 / 256 / 512 was 0.946 / 0.972 / 0.987, at a
/// cost that grows less with nprobe the larger `k`, the rerank dominating). Uncapped here: the
/// caller bounds it by `vector.max_nprobe`, each Codebook at its list count.
fn scaled_nprobe(nprobe: u32, k: usize) -> u32 {
    if k <= 10 {
        return nprobe;
    }
    // Rounded, so the exact 2x and 4x at 100 and 1,000 survive floating error.
    let factor = 2f64.powf((k as f64 / 10.0).log10());
    (f64::from(nprobe) * factor).round() as u32
}

/// The selectivity at which a filtered probe is as wide as an unfiltered one: at 20M, recall@10
/// 0.95 took nprobe 64 of 2,048 lists unfiltered and under a 10% filter, 96 under 1% (ADR-0011,
/// thoth-ng-5qk).
const UNWIDENED_SELECTIVITY: f64 = 0.1;

/// Where a filtered probe starts: `nprobe` widened by half for each decade of selectivity
/// (`matches` of `entries`) below [`UNWIDENED_SELECTIVITY`], so 64 at 10%, 96 at 1% and 128 at
/// 0.1%; never narrower than `nprobe`.
fn filtered_nprobe(nprobe: u32, matches: u64, entries: u64) -> u32 {
    if matches == 0 || entries == 0 {
        return nprobe;
    }
    let selectivity = matches as f64 / entries as f64;
    let factor = 1.0 + (UNWIDENED_SELECTIVITY / selectivity).log10() / 2.0;
    (f64::from(nprobe) * factor.max(1.0)) as u32
}

/// One `(ordinal, distance)` per document, its smallest, in ordinal order.
fn best_rows(mut rows: Vec<(u32, f32)>) -> Vec<(u32, f32)> {
    rows.sort_unstable_by(|a, b| a.0.cmp(&b.0).then(a.1.total_cmp(&b.1)));
    rows.dedup_by_key(|r| r.0);
    rows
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

    /// A search's Probes get the nearest lists and prepared query each would have built,
    /// whatever widths they ask for in whatever order, one set per Codebook and query.
    #[test]
    fn shared_lists_and_prepared_query_are_what_each_probe_builds() {
        let (dims, nlist, mut x) = (8usize, 64usize, 7u64);
        let mut next = move || {
            x = x
                .wrapping_mul(6364136223846793005)
                .wrapping_add(1442695040888963407);
            (x >> 40) as f32 / (1u64 << 24) as f32 - 0.5
        };
        let header = FileHeader {
            tenant_id: 1,
            collection_id: 2,
            origin_shard_id: 0,
            pack_id: 0,
            first_seq: 0,
            block_codec: 0,
        };
        let mut cb = |version| {
            let centroids: Vec<f32> = (0..nlist * dims).map(|_| next()).collect();
            let pq = thoth_format::Pq::new(dims, 4, (0..16 * dims).map(|_| next()).collect());
            Codebook::new_pq(header, 9, version, dims as u32, centroids, pq.unwrap())
                .unwrap()
                .with_metric(Metric::InnerProduct)
        };
        let (a, b) = (cb(1), cb(2));
        let (q, r): (Vec<f32>, Vec<f32>) = ((0..dims).map(|x| x as f32).collect(), vec![1.0; dims]);
        let shared = Prepared::default();
        let codes: Vec<[u8; 2]> = (0..=255u8).map(|c| [c, c.rotate_left(3)]).collect();
        for (cb, q, n) in [
            (&a, &q, 8),
            (&a, &q, 3),
            (&b, &q, 5),
            (&a, &q, 40),
            (&a, &r, 2),
            (&a, &q, 0),
            (&a, &q, 99),
        ] {
            let (order, query) = shared.get(cb, q, n);
            assert_eq!(order, cb.nearest_lists(q, n), "{} {n}", cb.version());
            let fresh = cb.prepare(q);
            for c in &codes {
                assert_eq!(
                    cb.prepared_distance(&query, c),
                    cb.prepared_distance(&fresh, c)
                );
            }
        }
        assert_eq!(
            super::super::lock(&shared.0).len(),
            3,
            "a and b of q, a of r"
        );
    }

    #[test]
    fn the_probe_width_doubles_per_decade_of_k_above_10() {
        for k in [0, 1, 10] {
            assert_eq!(scaled_nprobe(128, k), 128, "k {k}");
        }
        assert_eq!(scaled_nprobe(128, 11), 132, "128 x 2^log10(1.1) = 131.7");
        assert_eq!(scaled_nprobe(128, 50), 208, "128 x 2^log10(5) = 207.8");
        assert_eq!(scaled_nprobe(128, 100), 256);
        assert_eq!(scaled_nprobe(128, 1000), 512);
        assert_eq!(scaled_nprobe(128, 10_000), 1024);
        assert_eq!(scaled_nprobe(1, 100), 2);
        assert_eq!(scaled_nprobe(1, 1000), 4);
        // Exact, not floored, at every width a config may hold.
        for n in 1..=4096 {
            assert_eq!(scaled_nprobe(n, 100), 2 * n);
            assert_eq!(scaled_nprobe(n, 1000), 4 * n);
        }
        assert_eq!(scaled_nprobe(u32::MAX, usize::MAX), u32::MAX, "saturates");
        // A Codebook caps it at its lists: 4 x 1,024 is more than 2,048.
        assert_eq!(scaled_nprobe(1024, 1000).min(2048), 2048);
    }

    #[test]
    fn a_filtered_probe_starts_wider_the_more_selective_the_filter() {
        // 4x8's widths at 20M: 64 unfiltered and under 10%, 96 under 1%.
        assert_eq!(filtered_nprobe(64, 2_000_000, 20_000_000), 64);
        assert_eq!(filtered_nprobe(64, 200_000, 20_000_000), 96);
        assert_eq!(filtered_nprobe(64, 20_000, 20_000_000), 128);
        assert_eq!(
            filtered_nprobe(64, 10_000_000, 20_000_000),
            64,
            "never narrower"
        );
        assert_eq!(filtered_nprobe(64, 0, 20_000_000), 64);
        assert_eq!(filtered_nprobe(64, 5, 0), 64);
        assert_eq!(filtered_nprobe(2, 5, 160), 2, "2.5 rounds down");
        assert_eq!(filtered_nprobe(2, 1, 160), 3);
        assert_eq!(filtered_nprobe(1, 1, u64::MAX), 10, "18 decades below: x10");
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

    #[test]
    fn shares_offering_nearest_first_under_one_bound_keep_the_heap_one_scan_order_offer_keeps() {
        // Few distinct distances (ties broken by DocKey), ordinals repeated within and across
        // shares at other distances (a multi-entry document's rows) and dead keys.
        let mut x = 7u64;
        let mut next = |m: u64| {
            x = x
                .wrapping_mul(6364136223846793005)
                .wrapping_add(1442695040888963407);
            (x >> 33) % m
        };
        let stream: Vec<(f32, u32)> = (0..5000)
            .map(|_| (next(400) as f32 / 4.0, next(3000) as u32))
            .collect();
        let live = |o: u32| !o.is_multiple_of(5);
        for cap in [1, 3, 32, 320] {
            let mut scan = TopK::new(cap);
            for &(dist, o) in &stream {
                let hit = Hit(dist, key(u64::from(o)));
                if scan.admits(hit) && live(o) {
                    scan.push(hit);
                }
            }
            let scan = scan.heap.into_sorted_vec();
            for shares in [1, 2, 3, 8] {
                // However the threads interleave.
                for _ in 0..25 {
                    let merged = Merged::new(cap);
                    std::thread::scope(|s| {
                        for share in 0..shares {
                            let (merged, stream) = (&merged, &stream);
                            s.spawn(move || {
                                let mut offer = |dist, _, o: u32| {
                                    merged.offer(Hit(dist, key(u64::from(o))), || Ok(live(o)))?;
                                    Ok(())
                                };
                                let mut pending = Vec::new();
                                let mut bound = merged.bound();
                                for &(dist, o) in stream.iter().skip(share).step_by(shares) {
                                    if order_key(dist) <= bound {
                                        pending.push((dist, 0, o));
                                    }
                                    if pending.len() >= PENDING_PER_CAP * cap {
                                        offer_nearest(&mut pending, merged, &mut offer).unwrap();
                                        bound = merged.bound();
                                    }
                                }
                                offer_nearest(&mut pending, merged, offer).unwrap();
                            });
                        }
                    });
                    let heap = merged.heap.into_inner().unwrap().heap;
                    assert_eq!(heap.into_sorted_vec(), scan, "cap {cap}, {shares} shares");
                }
            }
        }
    }

    /// thoth-ng-w3bg: Shards' heaps under one search-wide bound offer fewer candidates, yet the
    /// best `cap` of all their candidates (what the caller reranks) is the one unshared heaps
    /// give, ties at the bound included, and each heap is short of `k` exactly when its
    /// unshared one is.
    #[test]
    fn shards_under_one_bound_offer_fewer_and_keep_the_best_cap_of_them_all() {
        let mut x = 11u64;
        let mut next = |m: u64| {
            x = x
                .wrapping_mul(6364136223846793005)
                .wrapping_add(1442695040888963407);
            (x >> 33) % m
        };
        // 60 distances, so ties at the bound (broken by DocKey); dead keys; shard 3 holds few,
        // so its heap stays short of `k` at some caps.
        let streams: Vec<Vec<(f32, u32)>> = [3000, 2000, 2500, 6]
            .iter()
            .map(|&n| {
                (0..n)
                    .map(|_| (next(60) as f32 / 4.0, next(2000) as u32))
                    .collect()
            })
            .collect();
        let live = |o: u32| !o.is_multiple_of(5);
        let best = |heaps: &[Vec<Hit>], cap: usize| {
            let mut all = heaps.concat();
            all.sort_unstable();
            all.truncate(cap);
            all
        };
        // Feeds a Shard's stream from `at` until it offers a batch, nearest first, as a share
        // does; whether the stream is done.
        let feed = |shard: usize, at: &mut usize, merged: &Merged<'_>, offers: &AtomicUsize| {
            let mut offer = |dist, _, o: u32| {
                offers.fetch_add(1, Relaxed);
                let key = DocKey {
                    origin_shard_id: shard as u32,
                    put_seq: u64::from(o),
                };
                merged.offer(Hit(dist, key), || Ok(live(o)))?;
                Ok(())
            };
            let (cap, b) = (super::super::lock(&merged.heap).cap, merged.bound());
            let mut pending = Vec::new();
            for &(dist, o) in &streams[shard][*at..] {
                *at += 1;
                if order_key(dist) <= b {
                    pending.push((dist, 0, o));
                }
                if pending.len() >= PENDING_PER_CAP * cap {
                    offer_nearest(&mut pending, merged, &mut offer).unwrap();
                    return false;
                }
            }
            offer_nearest(&mut pending, merged, offer).unwrap();
            true
        };
        // Each Shard's heap and the candidates offered: a thread per Shard, or one thread taking
        // a batch of each in turn, so a bound reaches the others the same way every run.
        let run = |cap: usize, k: usize, shared: bool, threads: bool| {
            let all = Shared::new(streams.len());
            let pool = Lru::new(u64::MAX, metrics::gauge!("test_query_bytes"));
            let offers = AtomicUsize::new(0);
            let merged: Vec<Merged<'_>> = (0..streams.len())
                .map(|shard| {
                    let mut merged = Merged::new(cap);
                    if shared {
                        let m = cap.div_ceil(streams.len());
                        let held = pool.hold(HoldKind::VectorProbe, TopK::bytes(m));
                        merged.share(Arc::clone(&all), shard, k, m, held);
                    }
                    merged
                })
                .collect();
            if threads {
                std::thread::scope(|s| {
                    for (shard, m) in merged.iter().enumerate() {
                        let (feed, offers) = (&feed, &offers);
                        s.spawn(move || {
                            let mut at = 0;
                            while !feed(shard, &mut at, m, offers) {}
                        });
                    }
                });
            } else {
                let mut at = vec![0; streams.len()];
                let mut done = vec![false; streams.len()];
                while done.contains(&false) {
                    for (shard, m) in merged.iter().enumerate() {
                        if !done[shard] {
                            done[shard] = feed(shard, &mut at[shard], m, &offers);
                        }
                    }
                }
            }
            let heaps = (merged.into_iter())
                .map(|m| m.heap.into_inner().unwrap().heap.into_sorted_vec())
                .collect::<Vec<_>>();
            (heaps, offers.into_inner())
        };
        // At cap 320 the 6-document Shard never holds m = 80, so only the full-heap rule cuts.
        for (cap, k) in [(8, 1), (32, 4), (320, 10)] {
            let (alone, alone_offers) = run(cap, k, false, false);
            let (heaps, offers) = run(cap, k, true, false);
            assert_eq!(best(&heaps, cap), best(&alone, cap), "cap {cap}");
            assert!(offers < alone_offers, "cap {cap}: {offers} {alone_offers}");
            // However the threads interleave, the same best `cap`, never more offers.
            for _ in 0..10 {
                let (heaps, offers) = run(cap, k, true, true);
                assert_eq!(best(&heaps, cap), best(&alone, cap), "cap {cap}");
                for (h, a) in heaps.iter().zip(&alone) {
                    assert_eq!(h.len() < k, a.len() < k, "cap {cap}: short of k alike");
                }
                assert!(offers <= alone_offers, "cap {cap}: {offers} {alone_offers}");
            }
        }
    }

    #[test]
    fn shares_take_each_pair_once_nearest_first_and_a_slow_share_leaves_the_rest_to_others() {
        // Nine Segments probed 16 deep, nearest first. Dealt round-robin by count over nine
        // shares, the first Segment's 16 lists all went to one share, however large.
        let pairs: Vec<(usize, u32)> = (0..16u32)
            .flat_map(|r| (0..9).map(move |i| (i, r)))
            .collect();
        let pos = |x| pairs.iter().position(|&p| p == x).unwrap();
        for threads in [1, 2, 9] {
            let next = AtomicUsize::new(0);
            // The first share is slow: a busy reader, or a large Segment's lists.
            let shares: Vec<Vec<(usize, u32)>> = std::thread::scope(|s| {
                let handles: Vec<_> = (0..threads)
                    .map(|t| {
                        let (pairs, next) = (&pairs, &next);
                        s.spawn(move || {
                            let mut took = Vec::new();
                            for pair in next_pairs(pairs, next) {
                                took.push(pair);
                                if t == 0 && threads > 1 {
                                    std::thread::sleep(std::time::Duration::from_millis(50));
                                }
                            }
                            took
                        })
                    })
                    .collect();
                handles.into_iter().map(|h| h.join().unwrap()).collect()
            });
            let mut all = shares.concat();
            all.sort_unstable();
            let mut want = pairs.clone();
            want.sort_unstable();
            assert_eq!(all, want, "{threads} threads: every pair once");
            for share in &shares {
                assert!(
                    share.windows(2).all(|w| pos(w[0]) < pos(w[1])),
                    "nearest first"
                );
            }
            if threads > 1 {
                assert!(
                    shares[0].len() <= 2,
                    "the others took the slow one's: {shares:?}"
                );
            }
        }
    }

    #[test]
    fn order_keys_order_distances_as_total_cmp_does() {
        let d = [
            f32::NEG_INFINITY,
            -f32::NAN,
            -3.5,
            -1e-30,
            -0.0,
            0.0,
            1e-30,
            2.0,
            2.000_001,
            f32::MAX,
            f32::INFINITY,
            f32::NAN,
        ];
        for a in d {
            for b in d {
                assert_eq!(order_key(a).cmp(&order_key(b)), a.total_cmp(&b), "{a} {b}");
            }
        }
    }

    #[test]
    fn a_document_listed_once_per_row_is_one_candidate_at_its_best_row() {
        // Rows of ordinals 4 and 1 as a multi-entry probe meets them, across lists.
        let rows = vec![(4, 0.5), (1, 2.0), (4, 0.25), (1, 3.0), (4, 0.75)];
        assert_eq!(best_rows(rows), vec![(1, 2.0), (4, 0.25)]);
        // A widened probe meets a held document again: the heap keeps its smaller distance.
        let mut top = TopK::new(2);
        top.push(Hit(2.0, key(1)));
        top.push(Hit(0.5, key(4)));
        top.push(Hit(1.0, key(1)));
        top.push(Hit(3.0, key(4)));
        assert_eq!(
            top.heap.into_sorted_vec(),
            vec![Hit(0.5, key(4)), Hit(1.0, key(1))]
        );
    }
}

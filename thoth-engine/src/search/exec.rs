//! Query execution over the Segments of one pinned manifest: filters to per-Segment ordinal
//! bitmaps, then the BM25 clause by MaxScore over the terms' impact tiers (ADR-0014), its
//! Segments and ordinal ranges of the large ones on this thread and the free rerank readers,
//! into one top-k heap.
use super::build::{EQUALITY_FILE, NUMERIC_FILE, TEXT_FILE};
use super::read::{self, corrupt, Expected, IndexFile};
use super::{
    equality_key, ClauseLists, Definition, Filter, FilterValue, Freshness, Hit, IndexKind, Query,
    Rescore, Results, ScoreKind, SearchError, SearchTimings, Searcher, TextBound, TextQuery,
};
use crate::derived::{DerivedError, RowsetReader};
use crate::log::cache::{allocated, HoldKind, QueryHeld};
use crate::log::SearchView;
use crate::manifest::{Manifest, SegmentInfo};
use crate::vector::{VectorHits, VectorWork};
use roaring::RoaringBitmap;
use std::cell::RefCell;
use std::cmp::Ordering;
use std::collections::{BinaryHeap, HashMap};
use std::ops::{Bound, Range};
use std::sync::atomic::{AtomicU64, Ordering::Relaxed};
use std::sync::{Arc, Mutex, PoisonError};
use std::time::{Duration, Instant};
use thoth_format::limits::MAX_VECTOR_ROWS;
use thoth_format::{
    block_count, block_postings, decode_bitmap, decode_numeric_block, decode_postings_block_into,
    decode_tiers, dot, l2_squared, tail_len, tail_read_len, DocKey, FileHeader, FileKind,
    InlineVector, Metric, Number, Posting, SkipEntry, TermEntry, Tier, MAX_TIERS,
};

/// An exhausted cursor's document: above every ordinal (Rowsets hold at most 64 Mi).
const DONE: u32 = u32::MAX;
/// Tier and block bounds are inflated by this factor so float rounding never prunes a document
/// whose exact score reaches the threshold.
const BOUND_SLACK: f64 = 1.0 + 1e-9;
/// The threshold the text clause's shares prune against sits this far (relative) below the
/// heap's worst score, so that no bound's rounding prunes a document tying it: shares offer out
/// of DocKey order, and a tie with a lower DocKey enters.
const TIE_SLACK: f64 = 1e-12;
/// Ordinals a share of the text clause scores at least: Segments larger than the clause's
/// ordinals over the shares are split into ranges of about that many.
const MIN_RANGE: u64 = 4096;
/// Ordinals [`maxscore`] scores the essential lists over at a time, at most (a multiple of 64)
/// and at first after each change of the essential lists, doubling from there.
const WINDOW: u32 = 4096;
const MIN_WINDOW: u32 = 16;
/// Payload bytes a cursor stepping block to block reads at once, at most.
const READ_AHEAD: u64 = 16 << 10;
/// Field lengths whose [`Bm25::norm`] a query computes up front.
const NORMS: u32 = 256;

/// One Segment's matches of a filter.
pub(crate) struct SegmentMatch {
    pub first_seq: u64,
    pub last_seq: u64,
    pub rowset: Arc<RowsetReader>,
    pub ordinals: RoaringBitmap,
}

struct SegmentCtx<'m> {
    info: &'m SegmentInfo,
    rowset: Arc<RowsetReader>,
    len: u64,
}

/// What a query's clauses run over ([`Searcher::begin`]): the pinned Segments, the filter's
/// matches on each, the definitions read, and the matches' `memory.query_bytes` hold.
struct Scope<'a> {
    segments: Vec<SegmentCtx<'a>>,
    filters: Option<Vec<RoaringBitmap>>,
    defs: Defs,
    _matches: Option<QueryHeld<'a>>,
}

/// The definitions one query reads, resolved once in the manifest it pins.
#[derive(Default)]
pub(crate) struct Defs {
    text: Vec<(u16, Arc<Definition>)>,
    filter: Vec<(u16, Arc<Definition>)>,
}

impl Defs {
    fn get(&self, field_id: u16, text: bool) -> &Arc<Definition> {
        let of = if text { &self.text } else { &self.filter };
        &of.iter()
            .find(|(f, _)| *f == field_id)
            .expect("resolved when the query was checked")
            .1
    }

    /// Whether the Segment carries every definition the query reads.
    fn covered(&self, s: &SegmentInfo) -> bool {
        self.text
            .iter()
            .chain(&self.filter)
            .all(|(_, d)| s.indexes.iter().any(|i| i.definition_id == d.id))
    }
}

impl Searcher {
    pub(super) fn run(
        &self,
        view: &SearchView,
        query: &Query,
        prune: bool,
        partial: bool,
        seed: Option<u64>,
    ) -> Result<Results, SearchError> {
        let (started, excluding) = (Instant::now(), crate::readers::exclusion_ns());
        let _turn = view.turn();
        let c = self.clauses(view, query, prune, partial, seed, true, started, None)?;
        let mut hits: Vec<Hit> = match (&c.text, &c.vector) {
            (_, Some(vector)) => {
                // Each clause ranked its own window through the same view; RRF fuses them.
                let mut lists: Vec<Vec<DocKey>> = Vec::with_capacity(2);
                lists.extend(c.text.iter().map(|t| t.iter().map(|h| h.0).collect()));
                lists.push(vector.iter().map(|h| h.0).collect());
                let lists: Vec<&[DocKey]> = lists.iter().map(Vec::as_slice).collect();
                crate::hybrid::rrf(&lists, self.rrf_k, window(query))
                    .into_iter()
                    .map(|(doc_key, score)| Hit {
                        doc_key,
                        score,
                        kind: ScoreKind::Rrf,
                    })
                    .collect()
            }
            (Some(text), None) => text
                .iter()
                .map(|&(doc_key, score)| Hit {
                    doc_key,
                    score,
                    kind: ScoreKind::Bm25,
                })
                .collect(),
            (None, None) => c
                .unscored
                .iter()
                .flatten()
                .map(|&doc_key| Hit {
                    doc_key,
                    score: 0.0,
                    kind: ScoreKind::Unscored,
                })
                .collect(),
        };
        if let Some(r) = &query.rescore {
            hits = self.rescore(view, r, hits)?;
        }
        hits.truncate(query.top_k);
        let mut timings = c.timings;
        finish(&mut timings, started, excluding);
        Ok(Results {
            hits,
            freshness: c.freshness,
            incomplete: c.incomplete,
            timings,
        })
    }

    pub(super) fn run_clauses(
        &self,
        view: &SearchView,
        query: &Query,
        rerank: bool,
        text_bound: Option<&TextBound>,
    ) -> Result<ClauseLists, SearchError> {
        let (started, excluding) = (Instant::now(), crate::readers::exclusion_ns());
        let _turn = view.turn();
        let mut c = self.clauses(view, query, true, false, None, rerank, started, text_bound)?;
        finish(&mut c.timings, started, excluding);
        Ok(c)
    }

    pub(super) fn run_rescore(
        &self,
        view: &SearchView,
        query: &Query,
        candidates: Vec<DocKey>,
    ) -> Result<Vec<Hit>, SearchError> {
        let _turn = view.turn();
        let shared = self.shared.upgrade().ok_or(SearchError::Closed)?;
        self.check(view.manifest(), query, false)?;
        if !view.is_of(&shared.manifests) {
            return Err(SearchError::InvalidQuery(
                "the view is of another Shard".into(),
            ));
        }
        let Some(r) = &query.rescore else {
            return Err(SearchError::InvalidQuery("the query has no rescore".into()));
        };
        // The stage reads only the keys: the clauses' scores are not its input.
        let hits = (candidates.into_iter())
            .map(|doc_key| Hit {
                doc_key,
                score: 0.0,
                kind: ScoreKind::Unscored,
            })
            .collect();
        self.rescore(view, r, hits)
    }

    pub(super) fn run_rerank(
        &self,
        view: &SearchView,
        query: &Query,
        candidates: Vec<DocKey>,
    ) -> Result<Vec<(DocKey, f32)>, SearchError> {
        let _turn = view.turn();
        let shared = self.shared.upgrade().ok_or(SearchError::Closed)?;
        self.check(view.manifest(), query, false)?;
        if !view.is_of(&shared.manifests) {
            return Err(SearchError::InvalidQuery(
                "the view is of another Shard".into(),
            ));
        }
        let Some(v) = &query.vector else {
            return Err(SearchError::InvalidQuery(
                "the query has no vector clause".into(),
            ));
        };
        let mut work = VectorWork::default();
        let (hits, cost) = cost(|| {
            (v.index).rerank_counted(view, &v.vector, window(query), candidates, &mut work)
        });
        let hits = hits?;
        record_rerank(&work, cost);
        Ok(hits)
    }

    /// What every clause reads first, under the caller's turn: the query checked against
    /// `view`, its empty lists with their freshness, and, unless `top_k` is 0, the [`Scope`]
    /// the clauses run over.
    fn begin<'a>(
        &'a self,
        view: &'a SearchView,
        query: &Query,
        partial: bool,
        started: Instant,
    ) -> Result<(ClauseLists, Option<Scope<'a>>), SearchError> {
        let shared = self.shared.upgrade().ok_or(SearchError::Closed)?;
        let timings = SearchTimings {
            turn_wait: started.elapsed(),
            ..SearchTimings::default()
        };
        let m = view.manifest();
        let defs = self.check(m, query, partial)?;
        if !view.is_of(&shared.manifests) {
            return Err(SearchError::InvalidQuery(
                "the view is of another Shard".into(),
            ));
        }
        let freshness = Freshness {
            manifest_id: m.manifest_id,
            indexed_seq: m.segment_coverage(),
            committed_seq: shared.committed_seq(),
            visibility_seq: m.derived_checkpoints.visibility_seq,
        };
        // Clauses -> fused candidates (the window) -> optional rescore -> top_k (ADR-0013).
        let ranked = query.text.is_some() || query.vector.is_some();
        let mut lists = ClauseLists {
            text: query.text.as_ref().map(|_| Vec::new()),
            vector: query.vector.as_ref().map(|_| Vec::new()),
            vector_candidates: Vec::new(),
            unscored: (!ranked).then(Vec::new),
            freshness,
            incomplete: false,
            timings,
        };
        if query.top_k == 0 {
            return Ok((lists, None));
        }
        // Only a partial search reads a definition some Segment lacks: such a Segment matches
        // no filter and no text. Segments stay in place, as the vector clause reads filters by
        // position. BM25 and filters visit every candidate: fewer than the window is all
        // there is, unless Segments were skipped.
        let filtering = Instant::now();
        let segments = self.segments(m)?;
        lists.incomplete = segments.iter().any(|s| !defs.covered(s.info));
        // `memory.query_bytes` (P6): each Segment's matches, kept until the query ends.
        let _matches = query.filter.as_ref().map(|_| {
            let bytes = segments.iter().map(|s| bitmap_bytes(s.len)).sum();
            self.caches.exclusions.hold(HoldKind::FilterMatches, bytes)
        });
        let filters = match &query.filter {
            Some(f) => Some(
                segments
                    .iter()
                    .map(|s| match defs.covered(s.info) {
                        true => self.eval(f, s, &defs),
                        false => Ok(RoaringBitmap::new()),
                    })
                    .collect::<Result<Vec<_>, _>>()?,
            ),
            None => None,
        };
        lists.timings.filter = filtering.elapsed();
        let scope = Scope {
            segments,
            filters,
            defs,
            _matches,
        };
        Ok((lists, Some(scope)))
    }

    /// Each clause's window through `view`, before fusion, under the caller's turn. Without a
    /// ranked clause, `seed` draws a random set of live documents instead of the filter's
    /// first matches. Without `rerank`, the vector clause's approximate candidates are left
    /// unreranked in `vector_candidates`.
    #[allow(clippy::too_many_arguments)]
    fn clauses(
        &self,
        view: &SearchView,
        query: &Query,
        prune: bool,
        partial: bool,
        seed: Option<u64>,
        rerank: bool,
        started: Instant,
        text_bound: Option<&TextBound>,
    ) -> Result<ClauseLists, SearchError> {
        let (mut lists, scope) = self.begin(view, query, partial, started)?;
        let Some(Scope {
            segments,
            filters,
            defs,
            _matches,
        }) = scope
        else {
            return Ok(lists);
        };
        let filters = filters.as_deref();
        let window = window(query);
        let text = |t: &TextQuery| {
            let top = SharedTop::new(window, text_bound);
            let (work, cost) = cost(|| self.text(view, &segments, t, filters, prune, &top, &defs));
            work.map(|w| (top.into_hits(), w, cost))
        };
        let vector = |v: &super::VectorQuery| {
            let mut work = VectorWork::default();
            let expansion = self.config.vector_candidate_expansion;
            let (found, cost) =
                cost(|| nearest(view, v, filters, window, expansion, rerank, &mut work));
            found.map(|f| (f, work, cost))
        };
        let (texts, found) = match (&query.text, &query.vector) {
            (None, None) => {
                lists.unscored = Some(match seed {
                    Some(seed) => random_live(view, &segments, seed, window)?,
                    None => {
                        let mut top = TopK::new(window);
                        filter_only(view, &segments, filters, &mut top)?;
                        top.into_hits().into_iter().map(|h| h.doc_key).collect()
                    }
                });
                return Ok(lists);
            }
            (Some(t), None) => (Some(text(t)), None),
            (None, Some(v)) => (None, Some(vector(v))),
            // The two clauses at once, on this thread and a rerank reader if one is free (else
            // one after the other here), under this search's one turn. The vector clause
            // first, so this thread mostly keeps it and the reader fan-out it starts.
            (Some(t), Some(v)) => {
                let outs = view.readers().map(vec![false, true], |&is_text| {
                    crate::cores::in_turn(|| match is_text {
                        true => (Some(text(t)), None),
                        false => (None, Some(vector(v))),
                    })
                });
                let (mut texts, mut found) = (None, None);
                for (t, v) in outs {
                    (texts, found) = (texts.or(t), found.or(v));
                }
                (texts, Some(found.expect("the vector clause ran")))
            }
        };
        // A failed text clause fails the search first, as when it ran first.
        if let Some(texts) = texts {
            let (hits, work, cost) = texts?;
            record_text(&work, cost);
            lists.timings.text = cost.wall;
            lists.text = Some(hits.into_iter().map(|h| (h.doc_key, h.score)).collect());
        }
        if let Some(found) = found {
            let (found, work, cost) = found?;
            record_vector(&work, cost);
            lists.timings.vector = cost.wall;
            lists.incomplete |= found.incomplete;
            lists.vector = Some(found.hits);
            lists.vector_candidates = found.candidates;
        }
        Ok(lists)
    }

    /// Checks the query and resolves the definitions it reads in `m`.
    fn check(&self, m: &Manifest, query: &Query, partial: bool) -> Result<Defs, SearchError> {
        let mut defs = Defs::default();
        let bad = |m: String| Err(SearchError::InvalidQuery(m));
        if query.top_k > self.config.max_top_k as usize {
            return bad(format!(
                "top_k {} beyond text_index.max_top_k {}",
                query.top_k, self.config.max_top_k
            ));
        }
        if let Some(t) = &query.text {
            if t.fields.is_empty() {
                return bad("a text clause needs at least one field".into());
            }
            for (i, f) in t.fields.iter().enumerate() {
                if !(f.boost.is_finite() && f.boost > 0.0) {
                    return bad(format!("boost {} of field {}", f.boost, f.field_id));
                }
                if t.fields[..i].iter().any(|g| g.field_id == f.field_id) {
                    return bad(format!("field {} twice", f.field_id));
                }
                let d = self.definition(m, f.field_id, true, partial)?;
                defs.text.push((f.field_id, d));
            }
        }
        if let Some(v) = &query.vector {
            let dims = v.index.definition().dims as usize;
            if v.vector.len() != dims || !v.vector.iter().all(|x| x.is_finite()) {
                return bad(format!(
                    "a vector clause is {dims} finite values, not {}",
                    v.vector.len()
                ));
            }
        }
        if let Some(f) = &query.filter {
            let mut leaves = 0;
            self.check_filter(m, f, 1, &mut leaves, partial, &mut defs)?;
        }
        if let Some(Rescore::MaxSim {
            definition,
            query_vectors,
            window,
        }) = &query.rescore
        {
            let IndexKind::MultiVector { dims, metric, .. } = definition.kind else {
                return bad("MaxSim rescores a multi-vector definition".into());
            };
            let id = definition.definition_id();
            if m.schema.index(id).is_none_or(|i| i.retired) {
                return Err(SearchError::NotIndexed {
                    field_id: definition.field_id,
                    kind: "multi-vector",
                });
            }
            // Registered, so dims is within 1..=MAX_VECTOR_DIMS.
            let (dims, n) = (dims as usize, query_vectors.len());
            let rows = n / dims;
            if n % dims != 0
                || !(1..=MAX_VECTOR_ROWS).contains(&rows)
                || !query_vectors.iter().all(|x| x.is_finite())
            {
                return bad(format!(
                    "MaxSim's query vectors are 1..={MAX_VECTOR_ROWS} rows of {dims} finite values, not {n} values"
                ));
            }
            if query_vectors
                .chunks(dims)
                .any(|q| metric.prepare(q).is_none())
            {
                return bad("a cosine MaxSim query row of zero length has no direction".into());
            }
            if !(query.top_k..=self.config.max_top_k as usize).contains(window) {
                return bad(format!(
                    "a rescore window of {window} is below top_k {} or beyond text_index.max_top_k {}",
                    query.top_k, self.config.max_top_k
                ));
            }
        }
        Ok(defs)
    }

    /// Every leaf names a filter definition, and the tree stays within
    /// `text_index.max_filter_depth` and `max_filter_leaves`, so evaluation's recursion and
    /// work are bounded. `depth` is `f`'s; the check stops descending past the limit.
    fn check_filter(
        &self,
        m: &Manifest,
        f: &Filter,
        depth: u32,
        leaves: &mut u32,
        partial: bool,
        defs: &mut Defs,
    ) -> Result<(), SearchError> {
        if depth > self.config.max_filter_depth {
            return Err(SearchError::InvalidQuery(format!(
                "filter deeper than text_index.max_filter_depth {}",
                self.config.max_filter_depth
            )));
        }
        match f {
            Filter::And(fs) | Filter::Or(fs) => fs
                .iter()
                .try_for_each(|f| self.check_filter(m, f, depth + 1, leaves, partial, defs)),
            Filter::Not(f) => self.check_filter(m, f, depth + 1, leaves, partial, defs),
            Filter::Eq { field_id, .. }
            | Filter::In { field_id, .. }
            | Filter::Range { field_id, .. } => {
                *leaves += 1;
                if *leaves > self.config.max_filter_leaves {
                    return Err(SearchError::InvalidQuery(format!(
                        "filter with more leaves than text_index.max_filter_leaves {}",
                        self.config.max_filter_leaves
                    )));
                }
                if defs.filter.iter().all(|(g, _)| g != field_id) {
                    let d = self.definition(m, *field_id, false, partial)?;
                    defs.filter.push((*field_id, d));
                }
                Ok(())
            }
        }
    }

    /// The pinned Segments with their Rowsets, opened once per Searcher. A Rowset is opened
    /// and verified outside the lock, so one search's first open of a new Rowset never stalls
    /// others; of two racing opens the first inserted is kept and the other dropped.
    fn segments<'m>(&self, m: &'m Manifest) -> Result<Vec<SegmentCtx<'m>>, SearchError> {
        let open = || self.rowsets.lock().unwrap_or_else(|p| p.into_inner());
        open().retain(|id, _| m.rowsets.iter().any(|r| r.rowset_id == *id));
        let segments = m
            .segments
            .iter()
            .map(|s| {
                let info = m
                    .rowsets
                    .iter()
                    .find(|r| r.rowset_id == s.rowset_id)
                    .ok_or_else(|| {
                        DerivedError::Inconsistent(format!(
                            "Segment {} without its Rowset",
                            s.segment_id
                        ))
                    })?;
                let cached = open().get(&info.rowset_id).cloned();
                let rowset = match cached {
                    Some(r) => r,
                    None => {
                        let r = Arc::new(self.files.rowset(info)?);
                        Arc::clone(open().entry(info.rowset_id).or_insert(r))
                    }
                };
                Ok(SegmentCtx {
                    info: s,
                    rowset,
                    len: info.doc_keys,
                })
            })
            .collect::<Result<Vec<_>, SearchError>>()?;
        // A filter alone takes the first matches in DocKey order only because Segments come in
        // DocKey order (B4).
        if cfg!(debug_assertions) {
            let mut last = None;
            for c in segments.iter().filter(|c| c.len > 0) {
                let first = c.rowset.doc_key(0)?;
                debug_assert!(
                    last.is_none_or(|l| l < first),
                    "Segments out of DocKey order"
                );
                last = Some(c.rowset.doc_key(c.len as u32 - 1)?);
            }
        }
        Ok(segments)
    }

    /// Each pinned Segment's ordinals matching `f`, with its Seq range and Rowset: what a
    /// Delete job resolves. Every filter definition `f` reads must be Active in `m`.
    pub(crate) fn segment_matches(
        &self,
        m: &Manifest,
        f: &Filter,
    ) -> Result<Vec<SegmentMatch>, SearchError> {
        let (mut leaves, mut defs) = (0, Defs::default());
        self.check_filter(m, f, 1, &mut leaves, false, &mut defs)?;
        self.segments(m)?
            .iter()
            .map(|s| {
                Ok(SegmentMatch {
                    first_seq: s.info.first_seq,
                    last_seq: s.info.last_seq,
                    rowset: Arc::clone(&s.rowset),
                    ordinals: self.eval(f, s, &defs)?,
                })
            })
            .collect()
    }

    /// The Segment's file `name` of `def`, by its path in the Shard.
    fn rel<'m>(seg: &SegmentCtx<'m>, def: &Definition, name: &str) -> Result<&'m str, SearchError> {
        let not_covered = || SearchError::NotCovered {
            definition_id: def.id,
            segment_id: seg.info.segment_id,
        };
        let index = seg
            .info
            .indexes
            .iter()
            .find(|i| i.definition_id == def.id)
            .ok_or_else(not_covered)?;
        let suffix = format!("-{name}");
        let rel = index.files.iter().find(|f| f.ends_with(&suffix));
        rel.map(String::as_str).ok_or_else(not_covered)
    }

    fn index_file(
        &self,
        seg: &SegmentCtx<'_>,
        def: &Definition,
        name: &str,
        kind: FileKind,
    ) -> Result<IndexFile, SearchError> {
        let rel = Self::rel(seg, def, name)?;
        let expected = Expected {
            kind,
            header: FileHeader {
                first_seq: seg.info.first_seq,
                ..self.header
            },
            field_id: def.def.field_id,
            rowset_id: seg.info.rowset_id,
            rowset_len: seg.len,
        };
        IndexFile::open(
            &*self.files.fs,
            &self.files.root,
            rel,
            &expected,
            &self.caches,
            self.tag,
        )
    }

    /// The Segment's ordinals matching `f`. A node combining bitmaps holds two from
    /// `memory.query_bytes` (P6) while it runs: its accumulator and the one it folds in.
    ///
    /// shortcut: materializes a bitmap per node, up to the Rowset's size for `Not`; streaming
    /// iterators would hold none, if filter memory shows up beside the query pool.
    fn eval(
        &self,
        f: &Filter,
        seg: &SegmentCtx<'_>,
        defs: &Defs,
    ) -> Result<RoaringBitmap, SearchError> {
        let pair =
            || (self.caches.exclusions).hold(HoldKind::FilterNode, 2 * bitmap_bytes(seg.len));
        Ok(match f {
            Filter::And(fs) => {
                let _held = pair();
                let mut acc = all(seg.len);
                for f in fs {
                    if acc.is_empty() {
                        break;
                    }
                    acc &= self.eval(f, seg, defs)?;
                }
                acc
            }
            Filter::Or(fs) => {
                let _held = pair();
                let mut acc = RoaringBitmap::new();
                // Numeric leaves are read in one pass per field.
                let mut fields: Vec<(u16, Vec<Interval>)> = Vec::new();
                for f in fs {
                    match intervals(f) {
                        Some((field, iv)) => match fields.iter_mut().find(|g| g.0 == field) {
                            Some(g) => g.1.extend(iv),
                            None => fields.push((field, iv)),
                        },
                        None => acc |= self.eval(f, seg, defs)?,
                    }
                }
                for (field, iv) in fields {
                    acc |= self.ranges(seg, defs.get(field, false), &iv)?;
                }
                acc
            }
            Filter::Not(f) => {
                let _held = pair();
                all(seg.len) - self.eval(f, seg, defs)?
            }
            Filter::Eq { field_id, value } => self.eq(seg, defs.get(*field_id, false), value)?,
            Filter::In { field_id, values } => match intervals(f) {
                Some((_, iv)) => self.ranges(seg, defs.get(*field_id, false), &iv)?,
                None => {
                    let _held = pair();
                    let mut acc = RoaringBitmap::new();
                    for v in values {
                        acc |= self.eq(seg, defs.get(*field_id, false), v)?;
                    }
                    acc
                }
            },
            Filter::Range {
                field_id,
                lower,
                upper,
            } => self.ranges(seg, defs.get(*field_id, false), &[(*lower, *upper)])?,
        })
    }

    fn eq(
        &self,
        seg: &SegmentCtx<'_>,
        def: &Definition,
        v: &FilterValue,
    ) -> Result<RoaringBitmap, SearchError> {
        let n = match *v {
            FilterValue::Int(i) => Number::Int(i),
            FilterValue::Float(f) => Number::Float(f),
            ref other => {
                let key = equality_key(other).expect("text and bools have keys");
                let file = self.index_file(seg, def, EQUALITY_FILE, FileKind::EqualityIndex)?;
                let Some(e) = file.term(&key, &self.caches.lexicons)? else {
                    return Ok(RoaringBitmap::new());
                };
                let bytes = file.read(e.offset, e.len.into())?;
                return decode_bitmap(&bytes, &e, seg.len).map_err(|e| corrupt(file.path(), e));
            }
        };
        self.ranges(seg, def, &[(Bound::Included(n), Bound::Included(n))])
    }

    /// Ordinals with a number in any of `bounds`, through the filter cache (B7).
    fn ranges(
        &self,
        seg: &SegmentCtx<'_>,
        def: &Definition,
        bounds: &[Interval],
    ) -> Result<RoaringBitmap, SearchError> {
        if bounds.is_empty() {
            return Ok(RoaringBitmap::new());
        }
        let key = format!("{} {bounds:?}", Self::rel(seg, def, NUMERIC_FILE)?);
        read::matches(&self.caches.filters, self.tag, key, || {
            self.numbers(seg, def, bounds)
        })
    }

    /// [`Self::ranges`] in one pass over the blocks that can hold a match, found by binary
    /// search of each run of the directory, and how many blocks that read.
    fn numbers(
        &self,
        seg: &SegmentCtx<'_>,
        def: &Definition,
        bounds: &[Interval],
    ) -> Result<(RoaringBitmap, usize), SearchError> {
        let file = self.index_file(seg, def, NUMERIC_FILE, FileKind::NumericIndex)?;
        let blocks = &file.numeric().blocks;
        let ints = blocks.partition_point(|b| matches!(b.first, Number::Int(_)));
        let mut want = Vec::new();
        for &(lower, upper) in bounds {
            for run in [0..ints, ints..blocks.len()] {
                let r = &blocks[run.clone()];
                let from = r.partition_point(|b| !above(lower, b.last));
                let to = r.partition_point(|b| below(upper, b.first));
                want.extend(run.start + from..run.start + to);
            }
        }
        want.sort_unstable();
        want.dedup();
        // Ordinals come in value order: inserted one by one into the bitmap they cost ~45 ns
        // each (thoth-ng-1nh), set in a bit per ordinal of the Rowset ~3 ns, plus its scan.
        let len = (seg.len as usize).div_ceil(8);
        // `memory.query_bytes` (P6): the bit array and the bitmap built from it, about as large.
        let _held =
            (self.caches.exclusions).hold(HoldKind::FilterNumeric, 2 * bitmap_bytes(seg.len));
        let mut bits = vec![0u8; len];
        let mut buf = Vec::new();
        let read = want.len();
        for b in want.into_iter().map(|i| &blocks[i]) {
            file.read_into(b.offset, b.byte_len(), &mut buf)?;
            let entries =
                decode_numeric_block(&buf, b, seg.len).map_err(|e| corrupt(file.path(), e))?;
            let held = bounds
                .iter()
                .filter(|(l, u)| above(*l, b.last) && below(*u, b.first));
            for &(lower, upper) in held {
                let from = entries.partition_point(|e| !above(lower, e.0));
                let to = entries.partition_point(|e| below(upper, e.0));
                for &(_, o) in &entries[from..to.max(from)] {
                    bits[o as usize / 8] |= 1 << (o % 8);
                }
            }
        }
        Ok((RoaringBitmap::from_lsb0_bytes(0, &bits), read))
    }

    /// The BM25 clause: per-field BM25 with boosts, statistics over every pinned Segment.
    #[allow(clippy::too_many_arguments)]
    fn text(
        &self,
        view: &SearchView,
        segments: &[SegmentCtx<'_>],
        q: &TextQuery,
        filters: Option<&[RoaringBitmap]>,
        prune: bool,
        top: &SharedTop,
        defs: &Defs,
    ) -> Result<TextWork, SearchError> {
        let Some(prep) = self.text_prepare(segments, q, defs)? else {
            return Ok(TextWork::default());
        };
        let part = TextPart {
            searcher: self,
            view,
            segments,
            filters,
            prep: &prep,
            top,
        };
        let mut works = score_texts(&[part], prune, view.readers());
        works.pop().expect("one part")
    }

    /// Pass 1 of the text clause: its terms, and every Segment's files and term entries summed
    /// into collection statistics. `None` when the query has no term.
    fn text_prepare(
        &self,
        segments: &[SegmentCtx<'_>],
        q: &TextQuery,
        defs: &Defs,
    ) -> Result<Option<TextPrep>, SearchError> {
        // One clause per distinct (field, term), weighted by the term's count in the query.
        let mut fields = Vec::with_capacity(q.fields.len());
        let mut clauses: Vec<(usize, String, u32)> = Vec::new();
        for (fi, fb) in q.fields.iter().enumerate() {
            let def = defs.get(fb.field_id, true);
            let mut terms = Vec::new();
            def.analyzer
                .as_ref()
                .expect("text definitions have an Analyzer")
                .analyze(&q.text, &mut terms);
            for term in terms {
                match clauses.iter_mut().find(|(f, t, _)| *f == fi && *t == term) {
                    Some(c) => c.2 += 1,
                    None => clauses.push((fi, term, 1)),
                }
            }
            fields.push((def, fb.boost));
        }
        if clauses.is_empty() {
            return Ok(None);
        }
        let (mut docs, mut lens) = (vec![0u64; fields.len()], vec![0u64; fields.len()]);
        let mut df = vec![0u64; clauses.len()];
        let mut opened = Vec::with_capacity(segments.len());
        for seg in segments {
            if !defs.covered(seg.info) {
                opened.push(None);
                continue;
            }
            let files = fields
                .iter()
                .map(|(def, _)| self.index_file(seg, def, TEXT_FILE, FileKind::TextIndex))
                .collect::<Result<Vec<_>, _>>()?;
            for (fi, f) in files.iter().enumerate() {
                docs[fi] += f.footer().doc_count;
                lens[fi] += f.footer().sum_len;
            }
            let entries = clauses
                .iter()
                .map(|(fi, t, _)| files[*fi].term(t.as_bytes(), &self.caches.lexicons))
                .collect::<Result<Vec<_>, _>>()?;
            for (c, e) in entries.iter().enumerate() {
                df[c] += e.map_or(0, |e| u64::from(e.count));
            }
            opened.push(Some((files, entries)));
        }
        let (k1, b) = (self.config.bm25_k1, self.config.bm25_b);
        let bm25: Vec<Bm25> = (0..fields.len())
            .map(|fi| {
                let avgdl = if docs[fi] == 0 {
                    1.0
                } else {
                    lens[fi] as f64 / docs[fi] as f64
                };
                Bm25 { k1, b, avgdl }
            })
            .collect();
        let norms: Vec<Vec<f64>> = bm25.iter().map(Bm25::norms).collect();
        let weights: Vec<f64> = clauses
            .iter()
            .enumerate()
            .map(|(c, (fi, _, qtf))| {
                let n = docs[*fi] as f64;
                let idf = (1.0 + (n - df[c] as f64 + 0.5) / (df[c] as f64 + 0.5)).ln();
                fields[*fi].1 * f64::from(*qtf) * idf
            })
            .collect();
        Ok(Some(TextPrep {
            clauses,
            opened,
            bm25,
            norms,
            weights,
        }))
    }

    /// One Segment's skip tables for a text clause: every tier of each clause's term in
    /// `entries`, its bounds by `scoring` (each clause's weight, each field's BM25), and their
    /// `memory.query_bytes` hold (P6), charged with one term's tail as it decodes.
    fn skip_tables(
        &self,
        seg: &SegmentCtx<'_>,
        files: &[IndexFile],
        entries: &[Option<TermEntry>],
        clauses: &[(usize, String, u32)],
        (weights, bm25): (&[f64], &[Bm25]),
    ) -> Result<(Vec<TierTable>, impl Sized + '_), SearchError> {
        let (mut skips, mut tail) = (0, 0);
        for (c, e) in entries.iter().enumerate() {
            if let Some(e) = e {
                let block_size = files[clauses[c].0].footer().block_size;
                let (held, read) = skip_bytes(e, block_size);
                (skips, tail) = (skips + held, tail.max(read));
            }
        }
        let held = self.caches.exclusions.hold(HoldKind::SkipTables, skips);
        let _tail = self.caches.exclusions.hold(HoldKind::SkipTables, tail);
        let mut tables = Vec::new();
        for (c, e) in entries.iter().enumerate() {
            if let Some(e) = e {
                let fi = clauses[c].0;
                for tier in tiers(&files[fi], e, seg.len)? {
                    tables.push(TierTable::new(c, e.offset, tier, weights[c], bm25[fi]));
                }
            }
        }
        Ok((tables, held))
    }
}

/// A text clause's terms (`(field index, term, count in the query)`), each covered Segment's
/// files and term entries, and its BM25 statistics, from [`Searcher::text_prepare`].
struct TextPrep {
    clauses: Vec<(usize, String, u32)>,
    opened: Vec<Option<Opened>>,
    bm25: Vec<Bm25>,
    norms: Vec<Vec<f64>>,
    weights: Vec<f64>,
}

/// A Segment's text files, one per field, and its term entries, one per clause.
type Opened = (Vec<IndexFile>, Vec<Option<TermEntry>>);

/// One Shard's text clause in [`score_texts`]: its view's Segments and filter matches, its
/// pass 1 and the heap its hits go to.
struct TextPart<'a> {
    searcher: &'a Searcher,
    view: &'a SearchView,
    segments: &'a [SegmentCtx<'a>],
    filters: Option<&'a [RoaringBitmap]>,
    prep: &'a TextPrep,
    top: &'a SharedTop,
}

/// Pass 2 of the text clauses of `parts` (one per Shard): MaxScore over their Segments, the
/// large ones split into ordinal ranges, every part's dealt from one index to this thread and
/// the free rerank readers, largest first, each into its part's `top` and pruning against its
/// threshold. Each part's work, in their order.
fn score_texts(
    parts: &[TextPart<'_>],
    prune: bool,
    readers: &crate::readers::Readers,
) -> Vec<Result<TextWork, SearchError>> {
    let shares = readers.threads() as u64 + 1;
    let total: u64 = (parts.iter())
        .flat_map(|p| p.segments.iter().zip(&p.prep.opened))
        .filter(|(_, o)| o.is_some())
        .map(|(s, _)| s.len)
        .sum();
    let span = total.div_ceil(shares).max(MIN_RANGE);
    let mut items: Vec<(usize, usize, Range<u32>)> = Vec::new();
    for (pi, p) in parts.iter().enumerate() {
        for (si, (seg, opened)) in p.segments.iter().zip(&p.prep.opened).enumerate() {
            if opened.is_some() && seg.len > 0 {
                let step = seg.len.div_ceil(seg.len.div_ceil(span));
                for lo in (0..seg.len).step_by(step as usize) {
                    items.push((pi, si, lo as u32..(lo + step).min(seg.len) as u32));
                }
            }
        }
    }
    items.sort_by_key(|(_, _, r)| std::cmp::Reverse(r.len()));
    // Each Segment's skip tables, decoded by the first of its ranges to need them while
    // the others wait, shared by all, and dropped with the last: the ranges left, and the
    // tables with their `memory.query_bytes` hold (thoth-ng-o1qu.5).
    let mut left: Vec<Vec<usize>> = parts.iter().map(|p| vec![0; p.segments.len()]).collect();
    for (pi, si, _) in &items {
        left[*pi][*si] += 1;
    }
    let shared: Vec<Vec<_>> = (left.into_iter())
        .map(|l| {
            (l.into_iter())
                .map(|n| Mutex::new((n, None::<Arc<_>>)))
                .collect()
        })
        .collect();
    let outs = readers.map(items, |(pi, si, range)| {
        let TextPart {
            searcher,
            view,
            segments,
            filters,
            prep,
            top,
        } = &parts[*pi];
        let (seg, Some((files, entries))) = (&segments[*si], &prep.opened[*si]) else {
            unreachable!("only opened Segments are dealt");
        };
        let lock = || {
            shared[*pi][*si]
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
        };
        let scored = || {
            let tables = {
                let mut slot = lock();
                match &slot.1 {
                    Some(t) => Arc::clone(t),
                    None => {
                        let scoring = (&prep.weights[..], &prep.bm25[..]);
                        let t =
                            searcher.skip_tables(seg, files, entries, &prep.clauses, scoring)?;
                        let t = Arc::new(t);
                        slot.1 = Some(Arc::clone(&t));
                        t
                    }
                }
            };
            let filter = filters.map(|f| &f[*si]);
            let n = prep.clauses.len();
            let range = range.clone();
            let mut cursors: Vec<Cursor<'_>> = (tables.0.iter())
                .map(|t| {
                    let fi = prep.clauses[t.clause].0;
                    Cursor::new(&files[fi], t, prep.bm25[fi], &prep.norms[fi], range.clone())
                })
                .collect();
            // A Segment's blocks count once, in its first range.
            let first = range.start == 0;
            let scored = maxscore(&mut cursors, n, filter, prune, range, top, |o, score| {
                let key = seg.rowset.doc_key(o)?;
                let hit = Hit {
                    doc_key: key,
                    score,
                    kind: ScoreKind::Bm25,
                };
                top.offer(hit, || Ok(view.is_current(key)?))
            })?;
            let mut work = TextWork {
                scored,
                ..TextWork::default()
            };
            for c in &cursors {
                work.blocks += if first { c.skips.len() as u64 } else { 0 };
                work.decoded += c.decoded;
            }
            let mut slot = lock();
            slot.0 -= 1;
            if slot.0 == 0 {
                slot.1 = None;
            }
            Ok::<_, SearchError>(work)
        };
        (*pi, scored())
    });
    let mut works: Vec<Result<TextWork, SearchError>> =
        parts.iter().map(|_| Ok(TextWork::default())).collect();
    for (pi, out) in outs {
        match (&mut works[pi], out) {
            (Ok(work), Ok(w)) => {
                work.blocks += w.blocks;
                work.decoded += w.decoded;
                work.scored += w.scored;
            }
            (Ok(_), Err(e)) => works[pi] = Err(e),
            (Err(_), _) => {}
        }
    }
    works
}

/// What one BM25 clause read and scored.
#[derive(Default)]
struct TextWork {
    blocks: u64,
    decoded: u64,
    scored: u64,
}

/// A clause's wall time and CPU time ([`crate::readers::cpu_ns`]: its thread's and that of the
/// readers that helped it).
#[derive(Clone, Copy)]
struct Cost {
    wall: Duration,
    cpu_ns: u64,
}

fn cost<R>(f: impl FnOnce() -> R) -> (R, Cost) {
    let (wall, cpu) = (Instant::now(), crate::readers::cpu_ns());
    let r = f();
    let cpu_ns = crate::readers::cpu_ns().saturating_sub(cpu);
    let wall = wall.elapsed();
    (r, Cost { wall, cpu_ns })
}

/// Counts one run of `clause` and its cost, on this thread's recorder: the searching thread's,
/// wherever the clause ran.
fn record_clause(clause: &'static str, cost: Cost) {
    use super::metric_names::CLAUSES;
    metrics::counter!(CLAUSES, "clause" => clause).increment(1);
    record_cost(clause, cost);
}

/// Adds `cost` to `clause`'s, counting no run: a part of runs counted already.
fn record_cost(clause: &'static str, cost: Cost) {
    use super::metric_names::{CLAUSE_CPU_MICROS, CLAUSE_WALL_MICROS};
    let wall = cost.wall.as_micros() as u64;
    metrics::counter!(CLAUSE_WALL_MICROS, "clause" => clause).increment(wall);
    metrics::counter!(CLAUSE_CPU_MICROS, "clause" => clause).increment(cost.cpu_ns / 1000);
}

fn record_text(w: &TextWork, cost: Cost) {
    use super::metric_names::{TEXT_BLOCKS, TEXT_BLOCKS_DECODED, TEXT_DOCS_SCORED};
    record_clause("text", cost);
    metrics::counter!(TEXT_BLOCKS).increment(w.blocks);
    metrics::counter!(TEXT_BLOCKS_DECODED).increment(w.decoded);
    metrics::counter!(TEXT_DOCS_SCORED).increment(w.scored);
}

/// A deferred rerank's work and cost, counted to the vector clause it finishes (not as a clause
/// of its own).
fn record_rerank(w: &VectorWork, cost: Cost) {
    use super::metric_names::{VECTOR_RERANK_BYTES, VECTOR_RERANK_CANDIDATES};
    record_cost("vector", cost);
    metrics::counter!(VECTOR_RERANK_CANDIDATES).increment(w.rerank_candidates);
    metrics::counter!(VECTOR_RERANK_BYTES).increment(w.rerank_bytes);
}

fn record_vector(w: &VectorWork, cost: Cost) {
    use super::metric_names::{
        VECTOR_CODES_SCORED, VECTOR_LISTS_PROBED, VECTOR_RERANK_BYTES, VECTOR_RERANK_CANDIDATES,
        VECTOR_SHARES,
    };
    record_clause("vector", cost);
    metrics::counter!(VECTOR_LISTS_PROBED).increment(w.lists_probed);
    metrics::counter!(VECTOR_CODES_SCORED).increment(w.codes_scored);
    metrics::counter!(VECTOR_RERANK_CANDIDATES).increment(w.rerank_candidates);
    metrics::counter!(VECTOR_RERANK_BYTES).increment(w.rerank_bytes);
    metrics::counter!(VECTOR_SHARES, "by" => "caller").increment(w.caller_shares);
    metrics::counter!(VECTOR_SHARES, "by" => "reader").increment(w.reader_shares);
}

/// A Range's bounds; an equality's are an inclusive point.
type Interval = (Bound<Number>, Bound<Number>);

/// The field and intervals of a leaf that matches numbers only: a Range, or an Eq or In of
/// numbers.
fn intervals(f: &Filter) -> Option<(u16, Vec<Interval>)> {
    let point = |v: &FilterValue| {
        let n = match *v {
            FilterValue::Int(i) => Number::Int(i),
            FilterValue::Float(x) => Number::Float(x),
            _ => return None,
        };
        Some((Bound::Included(n), Bound::Included(n)))
    };
    match f {
        Filter::Range {
            field_id,
            lower,
            upper,
        } => Some((*field_id, vec![(*lower, *upper)])),
        Filter::Eq { field_id, value } => Some((*field_id, vec![point(value)?])),
        Filter::In { field_id, values } => {
            Some((*field_id, values.iter().map(point).collect::<Option<_>>()?))
        }
        _ => None,
    }
}

/// A bitmap over a Rowset of `len` ordinals, at most: a bit per ordinal (a container holds
/// 8 KiB per 64 Ki ordinals at most).
fn bitmap_bytes(len: u64) -> u64 {
    allocated((len as usize).div_ceil(8))
}

/// The skip tables a term's [`Cursor`]s hold (each tier's skip entries, block starts and block
/// bounds), and its tail read to decode them. A tier's blocks are at most one more than its
/// share of the term's; each tier allocates its own, rounded alike, so this is about the size.
fn skip_bytes(e: &TermEntry, block_size: u32) -> (u64, u64) {
    let n = block_count(e.count, block_size) + MAX_TIERS - 1;
    let held = allocated(n * size_of::<SkipEntry>()) + 2 * allocated(n * size_of::<u64>());
    (held, allocated(tail_read_len(e, block_size)))
}

fn all(len: u64) -> RoaringBitmap {
    let mut b = RoaringBitmap::new();
    b.insert_range(0..len as u32);
    b
}

fn above(lower: Bound<Number>, v: Number) -> bool {
    match lower {
        Bound::Unbounded => true,
        Bound::Included(x) => matches!(v.cmp_exact(x), Some(Ordering::Greater | Ordering::Equal)),
        Bound::Excluded(x) => v.cmp_exact(x) == Some(Ordering::Greater),
    }
}

fn below(upper: Bound<Number>, v: Number) -> bool {
    match upper {
        Bound::Unbounded => true,
        Bound::Included(x) => matches!(v.cmp_exact(x), Some(Ordering::Less | Ordering::Equal)),
        Bound::Excluded(x) => v.cmp_exact(x) == Some(Ordering::Less),
    }
}

/// The candidates each clause ranks: `top_k`, or the rescore's window.
fn window(query: &Query) -> usize {
    match &query.rescore {
        Some(Rescore::MaxSim { window, .. }) => *window,
        None => query.top_k,
    }
}

/// Fills a search's `total` and exclusion-run time, and counts the latter.
fn finish(timings: &mut SearchTimings, started: Instant, excluding: u64) {
    timings.total = started.elapsed();
    let excluding = crate::readers::exclusion_ns().saturating_sub(excluding);
    timings.exclusion_runs = Duration::from_nanos(excluding);
    metrics::counter!(super::metric_names::EXCLUSION_RUN_MICROS).increment(excluding / 1000);
}

/// [`super::search_clauses_pooled`]: [`Searcher::run_clauses`] without rerank of every part,
/// phase by phase, each phase's work of every part dealt from one pool on this thread and the
/// free rerank readers, under one turn: each view checked and its filter evaluated; each text
/// clause's statistics and each vector clause's setup; then the text clauses' Segment ranges
/// from one index and the vector clauses' lists from another, the two at once; then each vector
/// clause's end. Every part's work is what its own run does, so are its lists.
pub(super) fn run_pooled(
    parts: &[(&Searcher, &SearchView, &Query)],
    text_bound: Option<&TextBound>,
) -> Vec<Result<ClauseLists, SearchError>> {
    let (started, excluding) = (Instant::now(), crate::readers::exclusion_ns());
    let Some(&(_, view, _)) = parts.first() else {
        return Vec::new();
    };
    let readers = view.readers();
    debug_assert!(parts.iter().all(|p| std::ptr::eq(p.1.readers(), readers)));
    let _turn = view.turn();
    let begun = readers.each(parts.to_vec(), |&(s, view, query)| {
        s.begin(view, query, false, started)
    });
    let (mut lists, scopes): (Vec<_>, Vec<_>) = (begun.into_iter())
        .map(|b| match b {
            Ok((l, scope)) => (Ok(l), scope),
            Err(e) => (Err(e), None),
        })
        .unzip();
    #[derive(Clone, Copy)]
    enum Step {
        Vector,
        Text,
        Unscored,
    }
    // Short-lived: one per clause of a Shard, until the pools take them.
    #[allow(clippy::large_enum_variant)]
    enum Set<'a> {
        Vector(Result<crate::vector::Probe<'a>, SearchError>, Cost),
        Text(Result<Option<TextPrep>, SearchError>, Cost),
        Unscored(Result<Vec<DocKey>, SearchError>),
    }
    let mut steps = Vec::new();
    for (at, (_, _, q)) in parts.iter().enumerate() {
        if scopes[at].is_none() {
            continue;
        }
        if q.vector.is_some() {
            steps.push((at, Step::Vector));
        }
        if q.text.is_some() {
            steps.push((at, Step::Text));
        }
        if q.vector.is_none() && q.text.is_none() {
            steps.push((at, Step::Unscored));
        }
    }
    let shared = crate::vector::Prepared::default();
    let set = readers.each(steps, |&(at, step)| {
        let ((s, view, query), scope) = (parts[at], scopes[at].as_ref().expect("begun"));
        let filters = scope.filters.as_deref();
        let set = match step {
            Step::Vector => {
                let v = query.vector.as_ref().expect("a vector clause");
                let filter = filters.map(|f| (f, s.config.vector_candidate_expansion));
                let (probe, cost) = cost(|| {
                    let k = window(query);
                    Ok((v.index).probe(view, &v.vector, k, v.nprobe, filter, false, &shared)?)
                });
                Set::Vector(probe, cost)
            }
            Step::Text => {
                let t = query.text.as_ref().expect("a text clause");
                let (prep, cost) = cost(|| s.text_prepare(&scope.segments, t, &scope.defs));
                Set::Text(prep, cost)
            }
            Step::Unscored => {
                let mut top = TopK::new(window(query));
                let found = filter_only(view, &scope.segments, filters, &mut top);
                Set::Unscored(
                    found.map(|()| top.into_hits().into_iter().map(|h| h.doc_key).collect()),
                )
            }
        };
        (at, set)
    });
    let mut texts: Vec<Option<_>> = parts.iter().map(|_| None).collect();
    let (mut probes, mut probed) = (Vec::new(), Vec::new());
    let mut found: Vec<Option<(Result<VectorHits, _>, _, _)>> =
        parts.iter().map(|_| None).collect();
    for (at, set) in set {
        match set {
            Set::Vector(Ok(p), cost) => {
                probes.push(p);
                probed.push((at, cost));
            }
            Set::Vector(Err(e), cost) => found[at] = Some((Err(e), VectorWork::default(), cost)),
            Set::Text(prep, cost) => texts[at] = Some((prep, cost)),
            Set::Unscored(found) => match (&mut lists[at], found) {
                (Ok(l), Ok(keys)) => l.unscored = Some(keys),
                (l, Err(e)) => *l = Err(e),
                (Err(_), Ok(_)) => {}
            },
        }
    }
    let tops: Vec<Option<SharedTop>> = (texts.iter().zip(parts))
        .map(|(t, (_, _, q))| {
            let prepared = matches!(t, Some((Ok(Some(_)), _)));
            prepared.then(|| SharedTop::new(window(q), text_bound))
        })
        .collect();
    let mut scored = Vec::new();
    let text_parts: Vec<TextPart<'_>> = (texts.iter().enumerate())
        .filter_map(|(at, t)| {
            let Some((Ok(Some(prep)), _)) = t else {
                return None;
            };
            let ((searcher, view, _), scope) = (parts[at], scopes[at].as_ref()?);
            scored.push(at);
            Some(TextPart {
                searcher,
                view,
                segments: &scope.segments,
                filters: scope.filters.as_deref(),
                prep,
                top: tops[at].as_ref()?,
            })
        })
        .collect();
    // The two clauses' pools at once, on this thread and a rerank reader if one is free, as a
    // hybrid search of one Shard runs its clauses; the vector clauses' first.
    let probes = Mutex::new(probes);
    let mut jobs = Vec::new();
    if !probed.is_empty() {
        jobs.push(true);
    }
    if !text_parts.is_empty() {
        jobs.push(false);
    }
    let (mut text_works, mut text_pool, mut probe_pool) = (Vec::new(), None, None);
    let ran = readers.each(jobs, |&vector| match vector {
        true => {
            let mut probes = probes.lock().unwrap_or_else(PoisonError::into_inner);
            (None, cost(|| crate::vector::probe(&mut probes, readers)).1)
        }
        false => {
            let (works, cost) = cost(|| score_texts(&text_parts, true, readers));
            (Some(works), cost)
        }
    });
    for (works, cost) in ran {
        match works {
            Some(works) => (text_works, text_pool) = (works, Some(cost)),
            None => probe_pool = Some(cost),
        }
    }
    let probes = probes.into_inner().unwrap_or_else(PoisonError::into_inner);
    for ((at, setup), p) in probed.into_iter().zip(probes) {
        let (done, end) = cost(|| p.finish());
        let cost = Cost {
            wall: setup.wall + end.wall,
            cpu_ns: setup.cpu_ns + end.cpu_ns,
        };
        found[at] = Some(match done {
            Ok((hits, work)) => (Ok(hits), work, cost),
            Err(e) => (Err(e.into()), VectorWork::default(), cost),
        });
    }
    for (cost, clause) in [(text_pool, "text"), (probe_pool, "vector")] {
        if let Some(cost) = cost {
            record_cost(clause, cost);
        }
    }
    let mut text_works = text_works.into_iter();
    let mut hits: Vec<Option<Result<TextWork, SearchError>>> = parts.iter().map(|_| None).collect();
    for at in scored {
        hits[at] = text_works.next();
    }
    let pool_wall = |c: Option<Cost>| c.map_or(Duration::ZERO, |c| c.wall);
    let mut tops = tops.into_iter();
    for (at, slot) in lists.iter_mut().enumerate() {
        let top = tops.next().flatten();
        let Ok(l) = slot else { continue };
        // A failed text clause fails the Shard first, as when it ran first.
        if let Some((prep, cost)) = texts[at].take() {
            let work = match (prep, hits[at].take()) {
                (Err(e), _) | (_, Some(Err(e))) => {
                    *slot = Err(e);
                    continue;
                }
                (Ok(_), Some(Ok(work))) => work,
                (Ok(_), None) => TextWork::default(),
            };
            record_text(&work, cost);
            l.timings.text = cost.wall + pool_wall(top.as_ref().and(text_pool));
            let top = top.map_or_else(Vec::new, SharedTop::into_hits);
            l.text = Some(top.into_iter().map(|h| (h.doc_key, h.score)).collect());
        }
        if let Some((found, work, cost)) = found[at].take() {
            let found = match found {
                Ok(found) => found,
                Err(e) => {
                    *slot = Err(e);
                    continue;
                }
            };
            record_vector(&work, cost);
            l.timings.vector = cost.wall + pool_wall(probe_pool);
            l.incomplete |= found.incomplete;
            l.vector = Some(found.hits);
            l.vector_candidates = found.candidates;
        }
    }
    let mut timings = SearchTimings::default();
    finish(&mut timings, started, excluding);
    for l in lists.iter_mut().flatten() {
        (l.timings.total, l.timings.exclusion_runs) = (timings.total, timings.exclusion_runs);
    }
    lists
}

/// The vector clause's nearest `k` through `view` among the filter's matches. The filter goes
/// into the vector search, which answers few matches exactly and otherwise probes with the
/// filter applied, widening up to `expansion` times its lists, so a selective filter never
/// empties the list while matches exist.
fn nearest(
    view: &SearchView,
    v: &super::VectorQuery,
    filters: Option<&[RoaringBitmap]>,
    k: usize,
    expansion: u32,
    rerank: bool,
    work: &mut VectorWork,
) -> Result<crate::vector::VectorHits, SearchError> {
    let filter = filters.map(|f| (f, expansion));
    Ok(v.index
        .search_counted(view, &v.vector, k, v.nprobe, filter, rerank, work)?)
}

impl Searcher {
    /// The rescore stage: the fused candidates rescored, best first, ties by DocKey; those
    /// without a score dropped ([`Rescore::MaxSim`]). The candidates are current in `view`
    /// (each clause checked them), so no dead Revision comes back. Each one's rows are read
    /// and scored on this thread and the rerank readers together, each taking the next, so a
    /// window spreads over the readers; skips are counted here, in the caller's metrics scope.
    fn rescore(
        &self,
        view: &SearchView,
        r: &Rescore,
        candidates: Vec<Hit>,
    ) -> Result<Vec<Hit>, SearchError> {
        let Rescore::MaxSim {
            definition,
            query_vectors,
            ..
        } = r;
        let IndexKind::MultiVector {
            dims,
            metric,
            max_vectors,
            ..
        } = definition.kind
        else {
            unreachable!("checked: a multi-vector definition")
        };
        let (dims, max_rows, n) = (dims as usize, max_vectors as usize, candidates.len());
        // `memory.query_bytes` (P6), held through the rescore: the keys and their scores, the
        // prepared query rows, and per thread one candidate's rows (f16), a widened row and
        // the query rows' best similarities. The frames themselves are the read path's, as
        // rerank's are.
        type Scored = Result<Option<(DocKey, Option<f64>)>, crate::log::LogError>;
        let threads = view.readers().threads().min(n.saturating_sub(1)) as u64 + 1;
        let each = allocated(max_rows * dims * 2)
            + allocated(dims * 4)
            + allocated(query_vectors.len() / dims * 4);
        let bytes = allocated(n * size_of::<DocKey>())
            + allocated(n * size_of::<Scored>())
            + allocated(query_vectors.len() * 4)
            + threads * each;
        let _held = self.caches.exclusions.hold(HoldKind::Rescore, bytes);
        let query: Arc<[f32]> = query_vectors
            .chunks(dims)
            .flat_map(|q| {
                metric
                    .prepare(q)
                    .expect("checked: finite, not zero")
                    .into_owned()
            })
            .collect();
        // In put_seq order, as rerank reads, so neighbouring frames share blocks.
        let mut keys: Vec<DocKey> = candidates.iter().map(|h| h.doc_key).collect();
        keys.sort_unstable_by_key(|k| k.put_seq);
        // At most `max_vectors` f16 rows per Put: the window caches its frames only while
        // that bound fits rerank's share of the block cache (thoth-ng-8x1c).
        let row_bytes = (max_rows * dims * 2) as u64;
        let scored: Vec<Scored> =
            view.read_rows(keys, definition.field_id, row_bytes, move |key, v| {
                v.map(|v| (key, maxsim(&query, dims, metric, max_rows, &v)))
            });
        let mut hits = Vec::with_capacity(n);
        for s in scored {
            match s? {
                // No pinned Pack holds the Put (compacted away, so dead), or it has none of
                // the field (or two: an invalid row).
                None => {}
                Some((_, None)) => {
                    metrics::counter!(super::metric_names::RESCORE_SKIPPED).increment(1)
                }
                Some((doc_key, Some(score))) => hits.push(Hit {
                    doc_key,
                    score,
                    kind: ScoreKind::MaxSim,
                }),
            }
        }
        hits.sort_unstable_by(|a, b| b.score.total_cmp(&a.score).then(a.doc_key.cmp(&b.doc_key)));
        Ok(hits)
    }
}

/// MaxSim of the prepared query rows `q` against `v`'s rows ([`Rescore::MaxSim`]), each row
/// widened from its element type into one reused buffer (ADR-0013). `None` for rows the
/// definition would refuse (count, dims, a value that is not finite), or only zero rows under
/// cosine.
fn maxsim(
    q: &[f32],
    dims: usize,
    metric: Metric,
    max_rows: usize,
    v: &InlineVector,
) -> Option<f64> {
    if v.dims() != dims || !(1..=max_rows).contains(&v.rows()) || !v.is_finite() {
        return None;
    }
    let mut best = vec![f32::NEG_INFINITY; q.len() / dims];
    let mut row = Vec::with_capacity(dims);
    for i in 0..v.rows() {
        v.widen_row_into(i, &mut row);
        // Cosine scales each dot by the row's inverse norm: the query rows are normalized.
        let scale = match metric {
            Metric::Cosine => match dot(&row, &row).sqrt() {
                norm if norm > 0.0 => norm.recip(),
                _ => continue,
            },
            Metric::L2 | Metric::InnerProduct => 1.0,
        };
        for (b, q) in best.iter_mut().zip(q.chunks_exact(dims)) {
            let s = match metric {
                Metric::L2 => -l2_squared(q, &row),
                Metric::InnerProduct | Metric::Cosine => dot(q, &row) * scale,
            };
            *b = b.max(s);
        }
    }
    // Still -inf where every row was zero under cosine.
    let score: f64 = best.iter().map(|&b| f64::from(b)).sum();
    score.is_finite().then_some(score)
}

/// Filter matches without a text clause: the first `k` live ones in DocKey order, score 0.
fn filter_only(
    view: &SearchView,
    segments: &[SegmentCtx<'_>],
    filters: Option<&[RoaringBitmap]>,
    top: &mut TopK,
) -> Result<(), SearchError> {
    for (i, seg) in segments.iter().enumerate() {
        let mut every = 0..seg.len as u32;
        let mut matching = filters.map(|f| f[i].iter());
        while !top.full() {
            let next = match &mut matching {
                Some(m) => m.next(),
                None => every.next(),
            };
            let Some(o) = next else { break };
            let key = seg.rowset.doc_key(o)?;
            if view.is_current(key)? {
                top.push(Hit {
                    doc_key: key,
                    score: 0.0,
                    kind: ScoreKind::Unscored,
                });
            }
        }
    }
    Ok(())
}

/// Draws per document asked that [`random_live`] makes before it scans instead.
const RANDOM_DRAWS_PER_HIT: u64 = 16;

/// Up to `k` live documents of `segments` in a random order from `seed`: their rows drawn
/// without replacement (a lazy Fisher-Yates shuffle of all rows), each row equally likely, so
/// each Segment in proportion to its rows and every live document alike. A dead row is drawn
/// and skipped. After `RANDOM_DRAWS_PER_HIT` × `k` draws (a live share under about 1/16), the
/// rows not drawn are scanned in order from a seeded one, as [`filter_only`] scans: so the
/// cost is at most that many random reads, then at worst one pass over the rest, and a Shard
/// of mostly dead rows still returns its live ones, though no longer uniformly. The same seed
/// over the same Segments and view gives the same sequence.
fn random_live(
    view: &SearchView,
    segments: &[SegmentCtx<'_>],
    seed: u64,
    k: usize,
) -> Result<Vec<DocKey>, SearchError> {
    let ends: Vec<u64> = segments
        .iter()
        .scan(0, |end, s| {
            *end += s.len;
            Some(*end)
        })
        .collect();
    let n = ends.last().copied().unwrap_or(0);
    let live = |row: u64| -> Result<Option<DocKey>, SearchError> {
        let i = ends.partition_point(|&end| end <= row);
        let start = if i == 0 { 0 } else { ends[i - 1] };
        let key = segments[i].rowset.doc_key((row - start) as u32)?;
        Ok(view.is_current(key)?.then_some(key))
    };
    let mut out = Vec::with_capacity(k.min(n as usize));
    let mut rng = crate::vector::kmeans::Rng::new(seed);
    // The shuffle's positions whose row moved; a position is never read once drawn.
    let mut moved: HashMap<u64, u64> = HashMap::new();
    let row_at = |moved: &HashMap<u64, u64>, p: u64| moved.get(&p).map_or(p, |r| *r);
    let draws = (k as u64).saturating_mul(RANDOM_DRAWS_PER_HIT).min(n);
    let mut p = 0;
    while p < draws && out.len() < k {
        let j = p + rng.below(n - p);
        let row = row_at(&moved, j);
        moved.insert(j, row_at(&moved, p));
        moved.remove(&p);
        out.extend(live(row)?);
        p += 1;
    }
    if out.len() < k && p < n {
        let from = p + rng.below(n - p);
        for q in (from..n).chain(p..from) {
            if out.len() >= k {
                break;
            }
            out.extend(live(row_at(&moved, q))?);
        }
    }
    Ok(out)
}

/// A heap entry ordered worst first: lower score, then higher DocKey.
struct Worst(Hit);

impl PartialEq for Worst {
    fn eq(&self, other: &Self) -> bool {
        self.cmp(other) == Ordering::Equal
    }
}
impl Eq for Worst {}
impl PartialOrd for Worst {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}
impl Ord for Worst {
    fn cmp(&self, other: &Self) -> Ordering {
        other
            .0
            .score
            .total_cmp(&self.0.score)
            .then(self.0.doc_key.cmp(&other.0.doc_key))
    }
}

/// The best `k` hits: highest score first, then lowest DocKey.
pub(super) struct TopK {
    k: usize,
    heap: BinaryHeap<Worst>,
}

impl TopK {
    fn new(k: usize) -> Self {
        Self {
            k,
            heap: BinaryHeap::with_capacity(k),
        }
    }

    fn full(&self) -> bool {
        self.heap.len() >= self.k
    }

    /// Scores at or below it cannot enter.
    fn threshold(&self) -> f64 {
        match self.heap.peek() {
            Some(w) if self.full() => w.0.score,
            _ => f64::NEG_INFINITY,
        }
    }

    /// Whether `hit` ranks above the worst, in whatever order hits arrive.
    fn admits(&self, hit: &Hit) -> bool {
        match self.heap.peek() {
            Some(w) if self.full() => match hit.score.total_cmp(&w.0.score) {
                Ordering::Equal => hit.doc_key < w.0.doc_key,
                o => o == Ordering::Greater,
            },
            _ => !self.full(),
        }
    }

    fn push(&mut self, hit: Hit) {
        if self.full() {
            self.heap.pop();
        }
        self.heap.push(Worst(hit));
    }

    fn into_hits(self) -> Vec<Hit> {
        self.heap
            .into_sorted_vec()
            .into_iter()
            .map(|w| w.0)
            .collect()
    }
}

/// The text clause's best `k` hits, shared by the shares scoring it, with its threshold read
/// without the lock (as the vector probe's `Merged`). Shares offer out of DocKey order, so a hit
/// tying the worst enters if its DocKey is lower ([`TopK::admits`]). With `shards`, the floor
/// is also the search's other Shards' ([`TextBound`]).
pub(super) struct SharedTop {
    heap: Mutex<TopK>,
    floor: AtomicU64,
    shards: Option<TextBound>,
}

impl SharedTop {
    fn new(k: usize, shards: Option<&TextBound>) -> Self {
        Self {
            heap: Mutex::new(TopK::new(k)),
            floor: AtomicU64::new(f64::NEG_INFINITY.to_bits()),
            shards: shards.cloned(),
        }
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, TopK> {
        self.heap.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Scores at or below it cannot enter: the heap's worst once full, less [`TIE_SLACK`], or
    /// the other Shards' if higher (they cannot enter the merged window). Relaxed: a stale one
    /// is only lower, and nothing else is read through it.
    fn floor(&self) -> f64 {
        let own = f64::from_bits(self.floor.load(Relaxed));
        self.shards.as_ref().map_or(own, |s| own.max(s.get()))
    }

    /// Offers `hit` through `live`, the liveness check, which runs without the lock.
    fn offer(
        &self,
        hit: Hit,
        live: impl FnOnce() -> Result<bool, SearchError>,
    ) -> Result<(), SearchError> {
        if !self.lock().admits(&hit) || !live()? {
            return Ok(());
        }
        let mut top = self.lock();
        if top.admits(&hit) {
            top.push(hit);
            if top.full() {
                // Under the lock, so stores follow the heap: its worst only ever rises.
                let worst = top.threshold();
                let floor = worst - worst.abs() * TIE_SLACK;
                self.floor.store(floor.to_bits(), Relaxed);
                if let Some(s) = &self.shards {
                    s.raise(floor);
                }
            }
        }
        Ok(())
    }

    fn into_hits(self) -> Vec<Hit> {
        self.heap
            .into_inner()
            .unwrap_or_else(PoisonError::into_inner)
            .into_hits()
    }
}

#[derive(Clone, Copy)]
pub(super) struct Bm25 {
    pub(super) k1: f64,
    pub(super) b: f64,
    pub(super) avgdl: f64,
}

impl Bm25 {
    pub(super) fn tf_part(&self, tf: u32, len: u32) -> f64 {
        self.tf_part_at(tf, self.norm(len))
    }

    /// The length's part of the denominator; [`Self::tf_part_at`] with it is [`Self::tf_part`]
    /// to the bit, so a query computes it once per length.
    fn norm(&self, len: u32) -> f64 {
        self.k1 * (1.0 - self.b + self.b * f64::from(len) / self.avgdl)
    }

    fn tf_part_at(&self, tf: u32, norm: f64) -> f64 {
        let tf = f64::from(tf);
        tf * (self.k1 + 1.0) / (tf + norm)
    }

    /// [`Self::norm`] of the lengths below [`NORMS`].
    fn norms(&self) -> Vec<f64> {
        (0..NORMS).map(|len| self.norm(len)).collect()
    }
}

thread_local! {
    /// The buffer [`tiers`] reads tails into, kept for this thread's next: a fresh one over
    /// glibc's mmap threshold (pinned at 1 MiB) is zero-filled, faulted in page by page and
    /// unmapped on every read (thoth-ng-o1qu.5).
    // shortcut: holds the largest tail this thread read (21 B per block of a term), outside
    // `memory.query_bytes`; cap or release it if reader threads' resident memory shows it.
    static TAIL: RefCell<Vec<u8>> = const { RefCell::new(Vec::new()) };
}

/// A term's tiers on one Segment, from the tail of its postings.
fn tiers(file: &IndexFile, entry: &TermEntry, rowset_len: u64) -> Result<Vec<Tier>, SearchError> {
    let block_size = file.footer().block_size;
    let end = entry.offset + u64::from(entry.len);
    // The payload's last `len` bytes into the front of `buf`: grown, never shrunk, so a read
    // is not zero-filled again.
    let read = |len: usize, buf: &mut Vec<u8>| {
        if buf.len() < len {
            buf.resize(len, 0);
        }
        file.read_slice(end - len as u64, &mut buf[..len])
    };
    TAIL.with_borrow_mut(|buf| {
        let mut len = tail_read_len(entry, block_size);
        read(len, buf)?;
        let n = tail_len(&buf[..len], entry).map_err(|e| corrupt(file.path(), e))?;
        if n > len {
            len = n;
            read(len, buf)?;
        }
        decode_tiers(&buf[len - n..len], entry, block_size, rowset_len)
            .map_err(|e| corrupt(file.path(), e))
    })
}

/// One tier of one clause's term on one Segment as its [`Cursor`]s read it: decoded once per
/// clause and shared by the Segment's ranges.
struct TierTable {
    clause: usize,
    /// The term's payload's file offset.
    offset: u64,
    count: u32,
    weight: f64,
    max_score: f64,
    skips: Vec<SkipEntry>,
    /// Each block's offset in the payload.
    starts: Vec<u64>,
    /// Each block's bound: its `bm25(max_tf, min_len)`, at most the tier's.
    maxes: Vec<f64>,
}

impl TierTable {
    fn new(clause: usize, offset: u64, tier: Tier, weight: f64, bm25: Bm25) -> Self {
        // The tier's largest tf part, at a point of its frontier.
        let top = tier
            .frontier
            .iter()
            .map(|&(tf, len)| bm25.tf_part(tf, len))
            .fold(0.0, f64::max);
        let maxes = (tier.skips.iter())
            .map(|s| weight * bm25.tf_part(s.max_tf, s.min_len).min(top) * BOUND_SLACK)
            .collect();
        Self {
            clause,
            offset,
            count: tier.count,
            weight,
            max_score: weight * top * BOUND_SLACK,
            skips: tier.skips,
            starts: tier.starts,
            maxes,
        }
    }
}

/// One tier of one term on one Segment, read block by block; no block is read before the
/// first [`Self::advance`].
struct Cursor<'f> {
    file: &'f IndexFile,
    /// The query clause whose term this is a tier of.
    clause: usize,
    /// The term's payload's file offset.
    offset: u64,
    count: u32,
    block_size: u32,
    skips: &'f [SkipEntry],
    /// Each block's offset in the payload.
    starts: &'f [u64],
    /// The open block, `usize::MAX` before the first.
    block: usize,
    /// Payload bytes from offset `span` read, holding the open block, and the block decoded.
    bytes: Vec<u8>,
    span: u64,
    postings: Vec<Posting>,
    pos: usize,
    /// 0 before the first advance.
    doc: u32,
    weight: f64,
    bm25: Bm25,
    /// Its field's [`Bm25::norms`].
    norms: &'f [f64],
    max_score: f64,
    /// Each block's bound, and the first block whose last ordinal [`Self::block_max`] was not
    /// yet past.
    maxes: &'f [f64],
    shallow: usize,
    /// The end of the ordinals it scores: no read-ahead past the block holding the last.
    until: u32,
    /// Blocks [`Self::load`] decoded.
    decoded: u64,
}

impl<'f> Cursor<'f> {
    /// A cursor over `t` for the ordinals in `range`.
    fn new(
        file: &'f IndexFile,
        t: &'f TierTable,
        bm25: Bm25,
        norms: &'f [f64],
        range: Range<u32>,
    ) -> Self {
        let from = range.start;
        Self {
            file,
            clause: t.clause,
            offset: t.offset,
            count: t.count,
            block_size: file.footer().block_size,
            skips: &t.skips,
            starts: &t.starts,
            block: usize::MAX,
            bytes: Vec::new(),
            span: 0,
            postings: Vec::new(),
            pos: 0,
            doc: 0,
            weight: t.weight,
            bm25,
            norms,
            max_score: t.max_score,
            maxes: &t.maxes,
            // Every `d` it is asked about is at least `from`: the blocks before end before it.
            shallow: t.skips.partition_point(|s| s.last_ordinal < from),
            until: range.end,
            decoded: 0,
        }
    }

    fn load(&mut self, b: usize) -> Result<(), SearchError> {
        let s = self.skips[b];
        let (from, to) = (self.starts[b], self.starts[b] + u64::from(s.len));
        if from < self.span || to > self.span + self.bytes.len() as u64 {
            // Stepping to the next block: read the tier's blocks within READ_AHEAD with it, one
            // read instead of one per block (each is still checked as it is decoded), but none
            // whose ordinals all lie past the range: the next range's cursors read those
            // (thoth-ng-upib: 12% of a 10M search's text index bytes).
            let mut end = to;
            if b == self.block.wrapping_add(1) {
                for j in b + 1..self.skips.len() {
                    let e = self.starts[j] + u64::from(self.skips[j].len);
                    if e - from > READ_AHEAD || self.skips[j - 1].last_ordinal + 1 >= self.until {
                        break;
                    }
                    end = e;
                }
            }
            self.file
                .read_into(self.offset + from, end - from, &mut self.bytes)?;
            self.span = from;
        }
        let bytes = &self.bytes[(from - self.span) as usize..(to - self.span) as usize];
        let prev = b.checked_sub(1).map(|p| self.skips[p].last_ordinal);
        let docs = block_postings(self.count, self.block_size, b);
        decode_postings_block_into(bytes, &s, docs, prev, &mut self.postings)
            .map_err(|e| corrupt(self.file.path(), e))?;
        self.block = b;
        self.pos = 0;
        self.decoded += 1;
        Ok(())
    }

    /// The first block at or after the open one that can hold `d`: the open block or the next
    /// as an essential cursor steps, else a binary search, as a non-essential cursor is asked
    /// about documents far beyond its open block.
    fn block_for(&self, d: u32) -> Option<usize> {
        let from = if self.block == usize::MAX {
            0
        } else {
            self.block
        };
        let rest = &self.skips[from..];
        let b = match rest.iter().take(2).position(|s| s.last_ordinal >= d) {
            Some(i) => from + i,
            None => from + rest.partition_point(|s| s.last_ordinal < d),
        };
        (b < self.skips.len()).then_some(b)
    }

    /// Moves to the first posting at or after `target`.
    fn advance(&mut self, target: u32) -> Result<(), SearchError> {
        if self.doc == DONE || (self.block != usize::MAX && self.doc >= target) {
            return Ok(());
        }
        let Some(b) = self.block_for(target) else {
            self.doc = DONE;
            return Ok(());
        };
        if b != self.block {
            self.load(b)?;
        }
        self.pos += self.postings[self.pos..].partition_point(|p| p.ordinal < target);
        // The block's last ordinal is at least `target`, so a posting is there.
        self.doc = self.postings[self.pos].ordinal;
        Ok(())
    }

    /// Moves to the next posting: [`Self::advance`] to `doc + 1` without searching.
    fn next(&mut self) -> Result<(), SearchError> {
        self.pos += 1;
        if self.pos == self.postings.len() {
            if self.block + 1 == self.skips.len() {
                self.doc = DONE;
                return Ok(());
            }
            self.load(self.block + 1)?;
        }
        self.doc = self.postings[self.pos].ordinal;
        Ok(())
    }

    /// The bound of the block that could hold `d`, nothing read; 0 when none can. `d` never
    /// decreases between calls.
    fn block_max(&mut self, d: u32) -> f64 {
        while self
            .skips
            .get(self.shallow)
            .is_some_and(|s| s.last_ordinal < d)
        {
            self.shallow += 1;
        }
        self.maxes.get(self.shallow).copied().unwrap_or(0.0)
    }

    fn score(&self) -> f64 {
        let p = self.postings[self.pos];
        let norm = match self.norms.get(p.len as usize) {
            Some(&n) => n,
            None => self.bm25.norm(p.len),
        };
        self.weight * self.bm25.tf_part_at(p.tf, norm)
    }
}

/// MaxScore (Turtle and Flood) over one Segment's tier cursors, with block bounds on the probes
/// (ADR-0014). A clause holds a document in at most one tier, so a document only lists in a
/// set hold can score at most the sum, over clauses, of the clause's strongest tier in the
/// set. Cursors sort by bound per posting; the longest prefix whose such sum is at most the
/// threshold is non-essential: no document only it holds can beat the threshold. Candidates
/// are the essential cursors' documents in ordinal order, a window of [`WINDOW`] ordinals at a
/// time: each essential list's postings there are scored term at a time into a per-clause
/// accumulator (Lucene's `MaxScoreBulkScorer`), then each candidate in turn. A non-essential
/// cursor moves to a candidate, last in the order first, only while the candidate's score so
/// far plus what its other clauses can still add beats the threshold, and only when its
/// block's bound allows it too. A hit replaces its clause's bound by its score, a miss by the
/// strongest of the clause's lists not yet probed.
///
/// Only the ordinals in `range` are candidates. `offer` is called for each fully scored
/// document above `top`'s floor with its score summed in clause order (`clauses` of them), so
/// pruned and exhaustive runs agree to the bit. With `prune` off every matching document is
/// scored. Returns the documents scored.
fn maxscore(
    cursors: &mut [Cursor<'_>],
    clauses: usize,
    filter: Option<&RoaringBitmap>,
    prune: bool,
    range: Range<u32>,
    top: &SharedTop,
    mut offer: impl FnMut(u32, f64) -> Result<(), SearchError>,
) -> Result<u64, SearchError> {
    let n = cursors.len();
    let mut order: Vec<usize> = (0..n).collect();
    // Lowest bound per posting first, so the non-essential lists hold the most postings their
    // bounds allow (Lucene's MaxScoreBulkScorer orders by max score per cost the same way).
    let per_posting = |c: &Cursor<'_>| c.max_score / f64::from(c.count);
    order.sort_by(|&a, &b| per_posting(&cursors[a]).total_cmp(&per_posting(&cursors[b])));
    // `cost[j]`: what a document only `order[..=j]` hold can score at most.
    let mut strongest = vec![0.0; clauses];
    let cost: Vec<f64> = order
        .iter()
        .scan(0.0, |sum, &i| {
            let c = &cursors[i];
            *sum += (c.max_score - strongest[c.clause]).max(0.0);
            strongest[c.clause] = c.max_score.max(strongest[c.clause]);
            Some(*sum)
        })
        .collect();
    let mut scores: Vec<Option<f64>> = vec![None; clauses];
    // For the split `split`: each clause's strongest non-essential bound, how many clauses have
    // one, and for each non-essential position its clause's strongest bound before it.
    let (mut top_of, mut with_tiers) = (vec![0.0; clauses], 0);
    let mut rest: Vec<f64> = Vec::with_capacity(n);
    // Per candidate: what each clause can still add.
    let mut can = vec![0.0; clauses];
    // One window's essential scores, `acc[clause * WINDOW + d - start]`, 0 where none (a score is
    // positive); per document a bit per clause modulo 64; the documents with any.
    // shortcut: `acc` is 32 KiB per clause, allocated per Segment; size the window by clauses
    // or reuse it across Segments if huge questions or the allocation show up in profiles.
    let w = WINDOW as usize;
    let mut acc = vec![0.0; clauses * w];
    let mut mask = vec![0u64; w];
    let mut touched = [0u64; WINDOW as usize / 64];
    let (mut split, mut ne, mut last_theta) = (usize::MAX, 0, None);
    let (mut scored, mut size) = (0, WINDOW);
    loop {
        let theta = if prune {
            top.floor()
        } else {
            f64::NEG_INFINITY
        };
        // Non-essential: `order[..ne]`. Bounds are positive, so the costs only grow. A window
        // keeps the split it starts with: a higher threshold later in it only prunes more.
        if last_theta != Some(theta) {
            last_theta = Some(theta);
            ne = cost.partition_point(|&s| s <= theta);
        }
        if ne != split {
            split = ne;
            // The threshold moves: small windows let the split follow it.
            size = MIN_WINDOW;
            top_of.fill(0.0);
            rest.clear();
            for &i in &order[..ne] {
                let c = &cursors[i];
                rest.push(top_of[c.clause]);
                top_of[c.clause] = c.max_score.max(top_of[c.clause]);
            }
            with_tiers = top_of.iter().filter(|&&b| b > 0.0).count();
        }
        // The window starts at the essential lists' first document, at a filter match.
        // shortcut: a filter only moves the start, so a sparse filter over dense essential lists
        // still scans every posting in the window; skip to filter matches inside it if filtered
        // BM25 shows up slow.
        let mut start = DONE;
        for &i in &order[ne..] {
            cursors[i].advance(range.start)?;
            start = start.min(cursors[i].doc);
        }
        if let (Some(f), true) = (filter, start < range.end) {
            start = f.range(start..).next().unwrap_or(DONE);
        }
        if start >= range.end {
            return Ok(scored);
        }
        let end = start.saturating_add(size).min(range.end);
        size = (size * 2).min(WINDOW);
        // Term at a time: the essential lists' postings in the window into `acc`.
        for &i in &order[ne..] {
            let c = &mut cursors[i];
            c.advance(start)?;
            let row = c.clause * w;
            while c.doc < end {
                let off = (c.doc - start) as usize;
                acc[row + off] = c.score();
                mask[off] |= 1 << (c.clause % 64);
                touched[off / 64] |= 1 << (off % 64);
                c.next()?;
            }
        }
        // Then the window's candidates in ordinal order, against the non-essential lists.
        for (word, docs) in touched.iter_mut().enumerate() {
            while *docs != 0 {
                let off = word * 64 + docs.trailing_zeros() as usize;
                *docs &= *docs - 1;
                let d = start + off as u32;
                let floor = top.floor();
                let theta = if prune { floor } else { f64::NEG_INFINITY };
                // The essential lists' scores at d plus what the other clauses' tiers can add.
                scores.fill(None);
                let mut bound = ne.checked_sub(1).map_or(0.0, |j| cost[j]);
                let mut left = with_tiers;
                let mut bits = std::mem::take(&mut mask[off]);
                while bits != 0 {
                    let b = bits.trailing_zeros() as usize;
                    bits &= bits - 1;
                    for c in (b..clauses).step_by(64) {
                        let s = std::mem::take(&mut acc[c * w + off]);
                        if s != 0.0 {
                            scores[c] = Some(s);
                            bound += s - top_of[c];
                            left -= usize::from(top_of[c] > 0.0);
                        }
                    }
                }
                if filter.is_some_and(|f| !f.contains(d)) {
                    continue;
                }
                // While a bound is left in `bound`, its slack covers the sum's rounding.
                let mut beaten = prune && left > 0 && bound <= theta;
                let probes = if beaten { 0 } else { ne };
                if probes > 0 {
                    can.copy_from_slice(&top_of);
                }
                for k in (0..probes).rev() {
                    let i = order[k];
                    let clause = cursors[i].clause;
                    // Its clause has d already: none of its bounds is in `bound`.
                    if scores[clause].is_some() {
                        continue;
                    }
                    if prune && left > 0 && bound <= theta {
                        beaten = true;
                        break;
                    }
                    // The clause's lists after this one in the order missed d. A tier whose
                    // blocks all end before d misses it too, read nothing: deciding it by a
                    // bound of 0 would compare a re-summed score to the threshold with no
                    // slack left.
                    let block = cursors[i].block_max(d);
                    let now = if block == 0.0 {
                        rest[k]
                    } else if prune && bound - can[clause] + block.max(rest[k]) <= theta {
                        beaten = true;
                        break;
                    } else {
                        cursors[i].advance(d)?;
                        if cursors[i].doc == d {
                            let s = cursors[i].score();
                            scores[clause] = Some(s);
                            s
                        } else {
                            rest[k]
                        }
                    };
                    left -= usize::from(scores[clause].is_some() || now == 0.0);
                    bound += now - can[clause];
                    can[clause] = now;
                }
                if !beaten {
                    let score: f64 = scores.iter().flatten().sum();
                    scored += 1;
                    if score > floor {
                        offer(d, score)?;
                    }
                }
            }
        }
    }
}

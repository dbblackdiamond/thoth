//! Query execution over the Segments of one pinned manifest: filters to per-Segment ordinal
//! bitmaps, then the BM25 clause by MaxScore over the terms' impact tiers (ADR-0014), Segment
//! by Segment in DocKey order into one top-k heap.
use super::build::{EQUALITY_FILE, NUMERIC_FILE, TEXT_FILE};
use super::read::{corrupt, Expected, IndexFile};
use super::{
    equality_key, Definition, Filter, FilterValue, Freshness, Hit, Query, Results, SearchError,
    Searcher, TextQuery,
};
use crate::derived::{DerivedError, RowsetReader};
use crate::log::SearchView;
use crate::manifest::{Manifest, SegmentInfo};
use roaring::RoaringBitmap;
use std::cmp::{Ordering, Reverse};
use std::collections::BinaryHeap;
use std::ops::Bound;
use std::sync::Arc;
use thoth_format::{
    block_postings, decode_bitmap, decode_numeric_block, decode_postings_block, decode_tiers,
    tail_len, tail_read_len, DocKey, FileHeader, FileKind, Number, Posting, SkipEntry, TermEntry,
    Tier,
};

/// An exhausted cursor's document: above every ordinal (Rowsets hold at most 64 Mi).
const DONE: u32 = u32::MAX;
/// Tier and block bounds are inflated by this factor so float rounding never prunes a document
/// whose exact score reaches the threshold.
const BOUND_SLACK: f64 = 1.0 + 1e-9;
/// A MaxScore window spans at least this many ordinals per list leading it.
const WINDOW_DOCS_PER_LIST: u32 = 32;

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
    ) -> Result<Results, SearchError> {
        let shared = self.shared.upgrade().ok_or(SearchError::Closed)?;
        let _turn = view.turn();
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
        let mut top = TopK::new(query.top_k);
        // Only a partial search reads a definition some Segment lacks: such a Segment matches
        // no filter and no text. Segments stay in place, as the vector clause reads filters by
        // position.
        let mut skipped = false;
        if query.top_k > 0 {
            let segments = self.segments(m)?;
            skipped = segments.iter().any(|s| !defs.covered(s.info));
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
            match (&query.text, &query.vector) {
                (Some(t), None) => self.text(
                    view,
                    &segments,
                    t,
                    filters.as_deref(),
                    prune,
                    &mut top,
                    &defs,
                )?,
                (None, None) => filter_only(view, &segments, filters.as_deref(), &mut top)?,
                (text, Some(v)) => {
                    // Each clause ranks its own top k through the same view; RRF fuses them.
                    let mut lists = Vec::with_capacity(2);
                    if let Some(t) = text {
                        let mut ranked = TopK::new(query.top_k);
                        self.text(
                            view,
                            &segments,
                            t,
                            filters.as_deref(),
                            prune,
                            &mut ranked,
                            &defs,
                        )?;
                        lists.push(ranked.into_hits().into_iter().map(|h| h.doc_key).collect());
                    }
                    let expansion = self.config.vector_candidate_expansion;
                    let found = nearest(view, v, filters.as_deref(), query.top_k, expansion)?;
                    let incomplete = found.incomplete || skipped;
                    lists.push(found.hits.into_iter().map(|(key, _)| key).collect());
                    let lists: Vec<&[DocKey]> = lists.iter().map(Vec::as_slice).collect();
                    let hits = crate::hybrid::rrf(&lists, self.rrf_k, query.top_k)
                        .into_iter()
                        .map(|(doc_key, score)| Hit { doc_key, score })
                        .collect();
                    return Ok(Results {
                        hits,
                        freshness,
                        incomplete,
                    });
                }
            }
        }
        // BM25 and filters visit every candidate: fewer than k hits is all there is, unless
        // Segments were skipped.
        Ok(Results {
            hits: top.into_hits(),
            freshness,
            incomplete: skipped,
        })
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

    /// The pinned Segments with their Rowsets, opened once per Searcher.
    fn segments<'m>(&self, m: &'m Manifest) -> Result<Vec<SegmentCtx<'m>>, SearchError> {
        let mut open = self.rowsets.lock().unwrap_or_else(|p| p.into_inner());
        open.retain(|id, _| m.rowsets.iter().any(|r| r.rowset_id == *id));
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
                let rowset = match open.get(&info.rowset_id) {
                    Some(r) => Arc::clone(r),
                    None => {
                        let r = Arc::new(self.files.rowset(info)?);
                        open.insert(info.rowset_id, Arc::clone(&r));
                        r
                    }
                };
                Ok(SegmentCtx {
                    info: s,
                    rowset,
                    len: info.doc_keys,
                })
            })
            .collect::<Result<Vec<_>, SearchError>>()?;
        // Ties rank by DocKey only because Segments come in DocKey order (B4).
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

    fn index_file(
        &self,
        seg: &SegmentCtx<'_>,
        def: &Definition,
        name: &str,
        kind: FileKind,
    ) -> Result<IndexFile, SearchError> {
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
        let rel = index
            .files
            .iter()
            .find(|f| f.ends_with(&suffix))
            .ok_or_else(not_covered)?;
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
            &self.caches.lexicons,
            self.tag,
        )
    }

    /// The Segment's ordinals matching `f`.
    ///
    /// shortcut: materializes a bitmap per node, up to the Rowset's size for `Not` (8 MiB at
    /// the largest Rowset); streaming iterators and query-pool reservations are thoth-ng-ds2.36.
    fn eval(
        &self,
        f: &Filter,
        seg: &SegmentCtx<'_>,
        defs: &Defs,
    ) -> Result<RoaringBitmap, SearchError> {
        Ok(match f {
            Filter::And(fs) => {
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
                let mut acc = RoaringBitmap::new();
                for f in fs {
                    acc |= self.eval(f, seg, defs)?;
                }
                acc
            }
            Filter::Not(f) => all(seg.len) - self.eval(f, seg, defs)?,
            Filter::Eq { field_id, value } => self.eq(seg, defs.get(*field_id, false), value)?,
            Filter::In { field_id, values } => {
                let mut acc = RoaringBitmap::new();
                for v in values {
                    acc |= self.eq(seg, defs.get(*field_id, false), v)?;
                }
                acc
            }
            Filter::Range {
                field_id,
                lower,
                upper,
            } => self.range(seg, defs.get(*field_id, false), *lower, *upper)?,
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
        self.range(seg, def, Bound::Included(n), Bound::Included(n))
    }

    /// Ordinals with a number in the bounds, reading only the blocks that can hold one.
    fn range(
        &self,
        seg: &SegmentCtx<'_>,
        def: &Definition,
        lower: Bound<Number>,
        upper: Bound<Number>,
    ) -> Result<RoaringBitmap, SearchError> {
        let file = self.index_file(seg, def, NUMERIC_FILE, FileKind::NumericIndex)?;
        let mut out = RoaringBitmap::new();
        for b in &file.numeric().blocks {
            if !above(lower, b.last) || !below(upper, b.first) {
                continue;
            }
            let bytes = file.read(b.offset, b.byte_len())?;
            let entries =
                decode_numeric_block(&bytes, b, seg.len).map_err(|e| corrupt(file.path(), e))?;
            for (n, o) in entries {
                if above(lower, n) && below(upper, n) {
                    out.insert(o);
                }
            }
        }
        Ok(out)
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
        top: &mut TopK,
        defs: &Defs,
    ) -> Result<(), SearchError> {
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
            return Ok(());
        }
        // Pass 1: every Segment's files and term entries, summed into collection statistics.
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
        let weights: Vec<(f64, Bm25)> = clauses
            .iter()
            .enumerate()
            .map(|(c, (fi, _, qtf))| {
                let n = docs[*fi] as f64;
                let idf = (1.0 + (n - df[c] as f64 + 0.5) / (df[c] as f64 + 0.5)).ln();
                let avgdl = if docs[*fi] == 0 {
                    1.0
                } else {
                    lens[*fi] as f64 / n
                };
                (fields[*fi].1 * f64::from(*qtf) * idf, Bm25 { k1, b, avgdl })
            })
            .collect();
        // Pass 2: MaxScore Segment by Segment, in DocKey order, into one heap.
        let (mut blocks, mut decoded, mut scored) = (0u64, 0u64, 0u64);
        for (si, (seg, opened)) in segments.iter().zip(&opened).enumerate() {
            let Some((files, entries)) = opened else {
                continue;
            };
            let mut cursors = Vec::new();
            for (c, e) in entries.iter().enumerate() {
                if let Some(e) = e {
                    let file = &files[clauses[c].0];
                    for tier in tiers(file, e, seg.len)? {
                        let (weight, bm25) = weights[c];
                        cursors.push(Cursor::new(file, c, e.offset, tier, weight, bm25));
                    }
                }
            }
            let filter = filters.map(|f| &f[si]);
            let n = clauses.len();
            scored += maxscore(&mut cursors, n, filter, prune, top, |o, score, top| {
                let key = seg.rowset.doc_key(o)?;
                if view.is_current(key)? {
                    top.push(Hit {
                        doc_key: key,
                        score,
                    });
                }
                Ok(())
            })?;
            for c in &cursors {
                blocks += c.skips.len() as u64;
                decoded += c.decoded;
            }
        }
        use super::metric_names::{TEXT_BLOCKS, TEXT_BLOCKS_DECODED, TEXT_DOCS_SCORED};
        metrics::counter!(TEXT_BLOCKS).increment(blocks);
        metrics::counter!(TEXT_BLOCKS_DECODED).increment(decoded);
        metrics::counter!(TEXT_DOCS_SCORED).increment(scored);
        Ok(())
    }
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
) -> Result<crate::vector::VectorHits, SearchError> {
    Ok(match filters {
        Some(f) => v.index.search_filtered(view, &v.vector, k, f, expansion)?,
        None => v.index.search(view, &v.vector, k)?,
    })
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
                });
            }
        }
    }
    Ok(())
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

/// The best `k` hits. Documents arrive in DocKey order, so a later one tying the worst score
/// ranks below it and is never wanted.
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

    fn wants(&self, score: f64) -> bool {
        !self.full() || score > self.threshold()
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

#[derive(Clone, Copy)]
pub(super) struct Bm25 {
    pub(super) k1: f64,
    pub(super) b: f64,
    pub(super) avgdl: f64,
}

impl Bm25 {
    pub(super) fn tf_part(&self, tf: u32, len: u32) -> f64 {
        let tf = f64::from(tf);
        tf * (self.k1 + 1.0)
            / (tf + self.k1 * (1.0 - self.b + self.b * f64::from(len) / self.avgdl))
    }
}

/// A term's tiers on one Segment, from the tail of its postings.
fn tiers(file: &IndexFile, entry: &TermEntry, rowset_len: u64) -> Result<Vec<Tier>, SearchError> {
    let block_size = file.footer().block_size;
    let end = entry.offset + u64::from(entry.len);
    let guess = tail_read_len(entry, block_size) as u64;
    let mut tail = file.read(end - guess, guess)?;
    let n = tail_len(&tail, entry).map_err(|e| corrupt(file.path(), e))?;
    if n > tail.len() {
        tail = file.read(end - n as u64, n as u64)?;
    }
    decode_tiers(&tail[tail.len() - n..], entry, block_size, rowset_len)
        .map_err(|e| corrupt(file.path(), e))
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
    skips: Vec<SkipEntry>,
    /// Each block's offset in the payload.
    starts: Vec<u64>,
    /// The open block, `usize::MAX` before the first.
    block: usize,
    postings: Vec<Posting>,
    pos: usize,
    /// 0 before the first advance.
    doc: u32,
    weight: f64,
    bm25: Bm25,
    /// The tier's largest tf part, at a point of its frontier.
    top: f64,
    max_score: f64,
    /// Blocks [`Self::load`] decoded.
    decoded: u64,
}

impl<'f> Cursor<'f> {
    fn new(
        file: &'f IndexFile,
        clause: usize,
        offset: u64,
        tier: Tier,
        weight: f64,
        bm25: Bm25,
    ) -> Self {
        let top = tier
            .frontier
            .iter()
            .map(|&(tf, len)| bm25.tf_part(tf, len))
            .fold(0.0, f64::max);
        Self {
            file,
            clause,
            offset,
            count: tier.count,
            block_size: file.footer().block_size,
            skips: tier.skips,
            starts: tier.starts,
            block: usize::MAX,
            postings: Vec::new(),
            pos: 0,
            doc: 0,
            weight,
            bm25,
            top,
            max_score: weight * top * BOUND_SLACK,
            decoded: 0,
        }
    }

    /// A block's bound: its `bm25(max_tf, min_len)`, at most the tier's.
    fn bound(&self, s: &SkipEntry) -> f64 {
        self.weight * self.bm25.tf_part(s.max_tf, s.min_len).min(self.top) * BOUND_SLACK
    }

    fn load(&mut self, b: usize) -> Result<(), SearchError> {
        let s = self.skips[b];
        let bytes = self.file.read(self.offset + self.starts[b], s.len.into())?;
        let prev = b.checked_sub(1).map(|p| self.skips[p].last_ordinal);
        let docs = block_postings(self.count, self.block_size, b);
        self.postings = decode_postings_block(&bytes, &s, docs, prev)
            .map_err(|e| corrupt(self.file.path(), e))?;
        self.block = b;
        self.pos = 0;
        self.decoded += 1;
        Ok(())
    }

    /// The first block at or after the open one that can hold `d`. A binary search: a
    /// non-essential cursor is asked about documents far beyond its open block.
    fn block_for(&self, d: u32) -> Option<usize> {
        let from = if self.block == usize::MAX {
            0
        } else {
            self.block
        };
        let b = from + self.skips[from..].partition_point(|s| s.last_ordinal < d);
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

    /// The bound of the block that could hold `d`, without reading it.
    fn block_max(&self, d: u32) -> f64 {
        self.block_for(d)
            .map_or(0.0, |b| self.bound(&self.skips[b]))
    }

    /// The highest bound of the blocks that can hold a document in `lo..=hi`, nothing read; 0
    /// when none can.
    fn window_max(&self, lo: u32, hi: u32) -> f64 {
        if self.doc == DONE || (self.block != usize::MAX && self.doc > hi) {
            return 0.0;
        }
        let Some(b) = self.block_for(lo) else {
            return 0.0;
        };
        let mut m = 0.0f64;
        for s in &self.skips[b..] {
            m = m.max(self.bound(s));
            if s.last_ordinal >= hi {
                break;
            }
        }
        m
    }

    /// The last ordinal of the block that holds or follows `lo`; [`DONE`] past the last.
    fn block_end(&self, lo: u32) -> u32 {
        match self.doc {
            DONE => DONE,
            _ => self
                .block_for(lo)
                .map_or(DONE, |b| self.skips[b].last_ordinal),
        }
    }

    fn score(&self) -> f64 {
        let p = self.postings[self.pos];
        self.weight * self.bm25.tf_part(p.tf, p.len)
    }
}

/// Block-max MaxScore (Turtle and Flood; Ding and Suel's block bounds) over one Segment's tier
/// cursors, window by window (ADR-0014). A clause holds a document in at most one tier, so a
/// document only lists in a set hold can score at most the sum, over clauses, of the clause's
/// strongest bound in the set. Each window of ordinals bounds every list by the blocks that
/// can hold its documents there (nothing read; 0 for a list with none there), and sorts the
/// lists by those bounds; the longest prefix whose such sum is at most the threshold is
/// non-essential: no document only it holds can beat the threshold. A window whose lists all
/// are is skipped unread. Candidates are the essential cursors' documents in ordinal order. A
/// non-essential cursor moves to a candidate, highest bound first, only while the candidate's
/// score so far plus what its other clauses can still add beats the threshold, and only when
/// its block's bound allows it too. A clause's lists are probed strongest first; each miss
/// lowers the clause's bound to its next list's.
///
/// `offer` is called for each fully scored document above the heap's threshold with its score
/// summed in clause order (`clauses` of them), so pruned and exhaustive runs agree to the bit.
/// With `prune` off every matching document is scored. Returns the documents scored.
fn maxscore(
    cursors: &mut [Cursor<'_>],
    clauses: usize,
    filter: Option<&RoaringBitmap>,
    prune: bool,
    top: &mut TopK,
    mut offer: impl FnMut(u32, f64, &mut TopK) -> Result<(), SearchError>,
) -> Result<u64, SearchError> {
    let n = cursors.len();
    if n == 0 {
        return Ok(0);
    }
    let mut order: Vec<usize> = (0..n).collect();
    // Each list's bound in the window, and `cost[j]`: what a document only `order[..=j]` hold
    // can score at most there.
    let (mut bounds, mut cost) = (vec![0.0; n], vec![0.0; n]);
    let mut strongest = vec![0.0; clauses];
    let mut scores: Vec<Option<f64>> = vec![None; clauses];
    // For the split `split`: each clause's strongest non-essential bound, how many clauses have
    // one, and each non-essential position's next weaker list of its clause.
    let (mut top_of, mut with_tiers) = (vec![0.0; clauses], 0);
    let mut weaker: Vec<Option<f64>> = Vec::with_capacity(n);
    // The essential cursors by document, so a candidate costs the lists at it, not all of them.
    let mut heap: BinaryHeap<Reverse<(u32, usize)>> = BinaryHeap::with_capacity(n);
    let mut at: Vec<usize> = Vec::with_capacity(n);
    let (mut scored, mut lo, mut ne) = (0, 0u32, 0);
    loop {
        // The window ends with the first block of the previous window's essential lists (the
        // strongest list when there were none), at least `WINDOW_DOCS_PER_LIST` ordinals per
        // such list on: Lucene's MaxScoreBulkScorer rule against windows too short to pay.
        let win = prune && option_env!("WFA_NOWIN").is_none();
        let hi = if win {
            let lead = &order[ne.min(n - 1)..];
            let end = lead.iter().map(|&i| cursors[i].block_end(lo)).min();
            let floor = lo.saturating_add(WINDOW_DOCS_PER_LIST * lead.len() as u32);
            end.unwrap_or(DONE).max(floor)
        } else {
            DONE
        };
        for (b, c) in bounds.iter_mut().zip(cursors.iter()) {
            *b = if win { c.window_max(lo, hi) } else { c.max_score };
        }
        order.sort_by(|&a, &b| bounds[a].total_cmp(&bounds[b]));
        // In ascending order a clause's later list is its strongest so far.
        strongest.fill(0.0);
        let mut sum = 0.0;
        for (j, &i) in order.iter().enumerate() {
            let clause = cursors[i].clause;
            sum += bounds[i] - strongest[clause];
            strongest[clause] = bounds[i];
            cost[j] = sum;
        }
        let mut split = usize::MAX;
        loop {
            let theta = if prune {
                top.threshold()
            } else {
                f64::NEG_INFINITY
            };
            // Non-essential: `order[..ne]`. Bounds are not negative, so the costs only grow.
            ne = cost.partition_point(|&s| s <= theta);
            if ne == n {
                break;
            }
            if ne != split {
                split = ne;
                top_of.fill(0.0);
                weaker.clear();
                for &i in &order[..ne] {
                    let clause = cursors[i].clause;
                    weaker.push((top_of[clause] > 0.0).then_some(top_of[clause]));
                    top_of[clause] = bounds[i];
                }
                with_tiers = top_of.iter().filter(|&&b| b > 0.0).count();
                heap.clear();
                for &i in &order[ne..] {
                    cursors[i].advance(lo)?;
                    if cursors[i].doc != DONE {
                        heap.push(Reverse((cursors[i].doc, i)));
                    }
                }
            }
            let Some(&Reverse((d, _))) = heap.peek() else {
                break;
            };
            if d > hi {
                break;
            }
            if let Some(f) = filter {
                if !f.contains(d) {
                    let next = f.range(d + 1..).next().unwrap_or(DONE);
                    while let Some(&Reverse((doc, i))) = heap.peek() {
                        if doc >= next {
                            break;
                        }
                        heap.pop();
                        cursors[i].advance(next)?;
                        if cursors[i].doc != DONE {
                            heap.push(Reverse((cursors[i].doc, i)));
                        }
                    }
                    continue;
                }
            }
            at.clear();
            while let Some(&Reverse((doc, i))) = heap.peek() {
                if doc != d {
                    break;
                }
                heap.pop();
                at.push(i);
            }
            scores.fill(None);
            // The essential lists' scores at d plus what the other clauses' lists can add.
            let mut bound = ne.checked_sub(1).map_or(0.0, |j| cost[j]);
            let mut left = with_tiers;
            for &i in &at {
                let c = &cursors[i];
                let s = c.score();
                scores[c.clause] = Some(s);
                bound += s - top_of[c.clause];
                left -= usize::from(top_of[c.clause] > 0.0);
            }
            // While a bound is left in `bound`, its slack covers the sum's rounding.
            let mut beaten = prune && left > 0 && bound <= theta;
            let probes = if beaten { 0 } else { ne };
            for k in (0..probes).rev() {
                let i = order[k];
                let clause = cursors[i].clause;
                // Its clause has d already: none of its bounds is in `bound`. A list bound by 0
                // holds nothing in the window.
                let m = bounds[i];
                if scores[clause].is_some() || m == 0.0 {
                    continue;
                }
                // The clause's stronger lists missed d, so this one's bound stands for it.
                let next = weaker[k].unwrap_or(0.0);
                if prune && bound <= theta {
                    beaten = true;
                    break;
                }
                // Every block ends before d: a miss, read nothing. Deciding it by a bound of 0
                // would compare a re-summed score to the threshold with no slack left.
                let block = cursors[i].block_max(d);
                if block == 0.0 {
                    bound += next - m;
                    continue;
                }
                if prune && bound - m + block.max(next) <= theta {
                    beaten = true;
                    break;
                }
                cursors[i].advance(d)?;
                if cursors[i].doc == d {
                    let s = cursors[i].score();
                    scores[clause] = Some(s);
                    bound += s - m;
                } else {
                    bound += next - m;
                }
            }
            if !beaten {
                let score: f64 = scores.iter().flatten().sum();
                scored += 1;
                if top.wants(score) {
                    offer(d, score, top)?;
                }
            }
            for &i in &at {
                cursors[i].advance(d + 1)?;
                if cursors[i].doc != DONE {
                    heap.push(Reverse((cursors[i].doc, i)));
                }
            }
        }
        if hi >= DONE - 1 {
            return Ok(scored);
        }
        lo = hi + 1;
    }
}

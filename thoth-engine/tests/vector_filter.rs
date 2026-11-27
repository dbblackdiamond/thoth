//! Vector search under selective filters, and the inner-product and cosine metrics. A filter
//! matching few DocKeys is answered exactly over them; a wider one probes lists with the
//! filter applied and widens within budget, reporting `incomplete` when the budget runs out.
mod common;
use ciborium::Value;
use common::derived::*;
use common::search::*;
use common::*;
use std::collections::BTreeMap;
use std::sync::Arc;
use thoth_engine::config::{EngineConfig, Pool};
use thoth_engine::derived::{Deriver, IndexBuildPool, SegmentIndexBuilder};
use thoth_engine::log::{SearchView, Shard};
use thoth_engine::search::{
    ClauseLists, FieldBoost, Filter, FilterValue, Query, SearchError, Searcher, TextBound,
    TextQuery, VectorQuery,
};
use thoth_engine::telemetry::Telemetry;
use thoth_engine::vector::{
    VectorDefinition, VectorError, VectorHits, VectorIndex, QUERY_SKIPPED, SKIPPED,
};
use thoth_format::{
    encode_payload, DocKey, InlineVector, IvfDirectory, IvfFooter, Metric, PayloadEncoding, Put,
    RecordBody,
};

const DEF: u64 = 91;
const DIMS: usize = 4;
/// Eight clusters, far apart: a list per cluster once trained with eight lists.
const CENTERS: [[f32; DIMS]; 8] = [
    [0.0, 0.0, 0.0, 9.0],
    [50.0, 0.0, 0.0, 9.0],
    [0.0, 50.0, 0.0, 9.0],
    [0.0, 0.0, 50.0, 9.0],
    [50.0, 50.0, 0.0, 9.0],
    [50.0, 0.0, 50.0, 9.0],
    [0.0, 50.0, 50.0, 9.0],
    [50.0, 50.0, 50.0, 9.0],
];

fn config(nprobe: u32, exact_max: u32, widest: u32) -> EngineConfig {
    let mut c = search_config(64);
    c.vector.ivf_list_count = 8;
    c.vector.max_ivf_lists = 8;
    c.vector.nprobe = nprobe;
    c.vector.training_sample_vectors = 64;
    c.vector.kmeans_iterations = 20;
    c.vector.exact_filter_max_docs = exact_max;
    // Lists probed under a filter widen to `widest` = nprobe × the expansion.
    assert_eq!(widest % nprobe, 0);
    c.text_index.vector_candidate_expansion = widest / nprobe;
    c.validate().unwrap();
    c
}

fn vdef(metric: Metric) -> VectorDefinition {
    VectorDefinition {
        definition_id: DEF,
        field_id: DENSE,
        dims: DIMS as u32,
        metric,
    }
}

/// Document `i`: a vector near `CENTERS[i % 8]`, "fox" text, and tag `tag`.
fn doc(i: u32, v: &[f32], tag: &str) -> RecordBody {
    RecordBody::Put(Put {
        pk: format!("pk-{i}").into_bytes(),
        vectors: vec![InlineVector::f32(DENSE, v.to_vec())],
        payload_encoding: PayloadEncoding::Cbor,
        payload: encode_payload(&[
            (BODY, Value::Text(format!("fox {}", i % 5))),
            (TAG, Value::Text(tag.into())),
        ]),
    })
}

fn near(i: u32) -> Vec<f32> {
    let c = CENTERS[i as usize % 8];
    let j = i as f32 / 100.0;
    vec![c[0] + j, c[1] - j, c[2] + j / 2.0, c[3]]
}

struct Fixture {
    h: Harness,
    shard: Shard,
    searcher: Searcher,
    index: VectorIndex,
    deriver: Deriver,
    /// pk index -> vector, of every Put written.
    vectors: BTreeMap<u32, Vec<f32>>,
}

impl Fixture {
    /// 160 documents; those `rare` names get tag "rare", the rest "common". Trained and
    /// indexed with eight lists, one per cluster.
    fn new(config: EngineConfig, metric: Metric, rare: &[u32]) -> Self {
        Self::build(config, metric, rare, true)
    }

    /// As `new`, without training: no Segment has lists.
    fn untrained(config: EngineConfig, metric: Metric, rare: &[u32]) -> Self {
        Self::build(config, metric, rare, false)
    }

    fn build(config: EngineConfig, metric: Metric, rare: &[u32], train: bool) -> Self {
        let h = harness_with(config);
        let shard = h.open_real();
        let searcher = Searcher::new(&shard, definitions(), &h.config).unwrap();
        let index = VectorIndex::open(&shard, vdef(metric), &h.config).unwrap();
        let mut builders = searcher.builders();
        builders.push(Arc::new(index.clone()) as Arc<dyn SegmentIndexBuilder>);
        let deriver = Deriver::new(
            &shard,
            IndexBuildPool::new(&h.config),
            builders,
            h.config.clone(),
        )
        .unwrap();
        let mut f = Self {
            h,
            shard,
            searcher,
            index,
            deriver,
            vectors: BTreeMap::new(),
        };
        let docs: Vec<(u32, Vec<f32>, &str)> = (0..160)
            .map(|i| {
                (
                    i,
                    near(i),
                    if rare.contains(&i) { "rare" } else { "common" },
                )
            })
            .collect();
        f.write(&docs);
        f.seal_and_derive();
        if !train {
            return f;
        }
        let cb = f
            .index
            .train(&f.shard, &IndexBuildPool::new(&f.h.config))
            .unwrap();
        f.index.install(&f.shard, cb).unwrap();
        derive_all(&mut f.deriver, &f.shard);
        f
    }

    /// An empty vector writes a document without the vector field.
    fn write(&mut self, docs: &[(u32, Vec<f32>, &str)]) {
        let n = self.shard.committed_seq();
        let batch = docs
            .iter()
            .map(|(i, v, t)| {
                let mut d = doc(*i, v, t);
                if v.is_empty() {
                    if let RecordBody::Put(p) = &mut d {
                        p.vectors.clear();
                    }
                }
                d
            })
            .collect();
        append(&self.shard, &format!("op-{n}"), batch).unwrap();
        for (i, v, _) in docs {
            self.vectors.insert(*i, v.clone());
        }
    }

    fn seal_and_derive(&mut self) {
        seal_now(&self.h, &self.shard);
        derive_all(&mut self.deriver, &self.shard);
    }

    fn query(&self, q: &[f32], filter: Option<Filter>, k: usize) -> Query {
        Query {
            vector: Some(VectorQuery {
                index: self.index.clone(),
                vector: q.to_vec(),
                nprobe: None,
            }),
            filter,
            top_k: k,
            ..Default::default()
        }
    }

    fn search(&self, q: &Query) -> thoth_engine::search::Results {
        // LatestExclusions: a delete or supersede counts before the visibility worker runs (VG6).
        self.searcher
            .search(&self.shard.search_view_latest(), q)
            .unwrap()
    }

    /// The live indexed matches of `filter`, nearest `q` first by `metric`, at most `k`.
    fn brute_force(
        &self,
        metric: Metric,
        q: &[f32],
        filter: Option<&Filter>,
        k: usize,
    ) -> Vec<DocKey> {
        let q = metric.prepare(q).unwrap();
        let mut all: Vec<(f32, DocKey)> = filter_reference(&self.shard, filter)
            .into_iter()
            .filter_map(|key| {
                let pk = self.pk_of(key);
                let v = &self.vectors[&pk];
                let v = metric.prepare(v).filter(|_| v.len() == DIMS)?.into_owned();
                Some((metric.distance(&q, &v), key))
            })
            .collect();
        all.sort_by(|a, b| a.0.total_cmp(&b.0).then(a.1.cmp(&b.1)));
        all.into_iter().take(k).map(|(_, key)| key).collect()
    }

    fn pk_of(&self, key: DocKey) -> u32 {
        let r = self
            .shard
            .search_view()
            .manifest()
            .packs
            .iter()
            .any(|p| p.first_seq <= key.put_seq && key.put_seq <= p.last_seq);
        assert!(r, "{key:?} is in a Pack");
        *self
            .vectors
            .keys()
            .find(|i| {
                self.shard
                    .get(format!("pk-{i}").as_bytes())
                    .unwrap()
                    .is_some_and(|rev| rev.doc_key == key)
            })
            .unwrap_or_else(|| panic!("no current pk names {key:?}"))
    }
}

fn tag(t: &str) -> Filter {
    Filter::Eq {
        field_id: TAG,
        value: FilterValue::Text(t.into()),
    }
}

fn keys(r: &thoth_engine::search::Results) -> Vec<DocKey> {
    r.hits.iter().map(|h| h.doc_key).collect()
}

/// The probe is near cluster 0, the rare documents are in clusters 3..8: one list probed, a
/// filter applied after the nearest k would return nothing.
const PROBE: [f32; DIMS] = [0.0, 0.0, 0.0, 9.0];

#[test]
fn a_filter_matching_few_documents_is_searched_exactly_over_them() {
    let rare = [3, 13, 21];
    let f = Fixture::new(config(1, 8, 1), Metric::L2, &rare);
    // Unfiltered, one list probed: only cluster 0's documents.
    let all = f.search(&f.query(&PROBE, None, 5));
    assert_eq!(keys(&all), f.brute_force(Metric::L2, &PROBE, None, 5));
    for (filter, want) in [
        (tag("none"), 0),
        (Filter::And(vec![tag("rare"), tag("common")]), 0),
        (tag("rare"), 3),
    ] {
        let r = f.search(&f.query(&PROBE, Some(filter.clone()), 5));
        assert_eq!(r.hits.len(), want, "{filter:?}");
        assert_eq!(
            keys(&r),
            f.brute_force(Metric::L2, &PROBE, Some(&filter), 5)
        );
        assert!(
            !r.incomplete,
            "an exact answer over every match is complete"
        );
    }
    // One match.
    let one = Fixture::new(config(1, 8, 1), Metric::L2, &[13]);
    let r = one.search(&one.query(&PROBE, Some(tag("rare")), 5));
    assert_eq!(
        keys(&r),
        one.brute_force(Metric::L2, &PROBE, Some(&tag("rare")), 5)
    );
    assert_eq!(r.hits.len(), 1);
}

#[test]
fn a_filter_just_above_the_threshold_probes_with_it_and_widens_until_k_hits() {
    // Five matches in five clusters, one more than the exact threshold.
    let rare = [3, 12, 21, 30, 39];
    let f = Fixture::new(config(1, 4, 8), Metric::L2, &rare);
    let r = f.search(&f.query(&PROBE, Some(tag("rare")), 5));
    assert_eq!(
        keys(&r),
        f.brute_force(Metric::L2, &PROBE, Some(&tag("rare")), 5)
    );
    assert!(!r.incomplete);
    // At the threshold it is exact again.
    let f = Fixture::new(config(1, 5, 1), Metric::L2, &rare);
    let r = f.search(&f.query(&PROBE, Some(tag("rare")), 5));
    assert_eq!(
        keys(&r),
        f.brute_force(Metric::L2, &PROBE, Some(&tag("rare")), 5)
    );
    assert!(!r.incomplete);
}

#[test]
fn an_exhausted_probe_budget_reports_incomplete_never_a_complete_top_k() {
    let rare = [3, 12, 21, 30, 39];
    // Exact threshold below the matches, and no room to widen past one list.
    let f = Fixture::new(config(1, 4, 1), Metric::L2, &rare);
    let r = f.search(&f.query(&PROBE, Some(tag("rare")), 5));
    let want = f.brute_force(Metric::L2, &PROBE, Some(&tag("rare")), 5);
    assert!(r.hits.len() < 5, "{:?}", r.hits);
    assert!(r.incomplete);
    assert!(
        keys(&r).iter().all(|k| want.contains(k)),
        "what it found matches"
    );
    // Room for every list: complete.
    let f = Fixture::new(config(1, 4, 8), Metric::L2, &rare);
    assert!(!f.search(&f.query(&PROBE, Some(tag("rare")), 5)).incomplete);
}

#[test]
fn the_fallback_skips_deleted_superseded_and_unindexed_matches() {
    let rare = [3, 13, 21, 29];
    let mut f = Fixture::new(config(1, 8, 1), Metric::L2, &rare);
    let before = keys(&f.search(&f.query(&PROBE, Some(tag("rare")), 5)));
    assert_eq!(before.len(), 4);
    // Delete one match, supersede another into the unindexed tail, add a new match there.
    append(&f.shard, "kill", vec![delete("pk-3")]).unwrap();
    f.write(&[(13, near(13), "rare"), (500, PROBE.to_vec(), "rare")]);
    let r = f.search(&f.query(&PROBE, Some(tag("rare")), 5));
    assert!(r.freshness.indexed_seq < r.freshness.committed_seq);
    // Only 21 and 29 are live and indexed; the tail is reported by freshness, not incomplete.
    assert_eq!(r.hits.len(), 2, "{:?}", r.hits);
    assert!(!r.incomplete);
    assert_eq!(
        keys(&r),
        f.brute_force(Metric::L2, &PROBE, Some(&tag("rare")), 5)
    );
    // Once indexed, the new revisions are found.
    f.seal_and_derive();
    let r = f.search(&f.query(&PROBE, Some(tag("rare")), 5));
    assert_eq!(r.hits.len(), 4);
    assert_eq!(
        keys(&r),
        f.brute_force(Metric::L2, &PROBE, Some(&tag("rare")), 5)
    );
}

#[test]
fn hybrid_with_a_selective_filter_fuses_the_matching_documents() {
    let rare = [3, 13, 21];
    let f = Fixture::new(config(1, 8, 1), Metric::L2, &rare);
    let filter = tag("rare");
    let text = Query {
        text: Some(TextQuery {
            text: "fox".into(),
            fields: vec![FieldBoost {
                field_id: BODY,
                boost: 1.0,
            }],
        }),
        filter: Some(filter.clone()),
        top_k: 5,
        ..Default::default()
    };
    let view = f.shard.search_view();
    let bm25 = keys(&f.searcher.search(&view, &text).unwrap());
    let nearest = f.brute_force(Metric::L2, &PROBE, Some(&filter), 5);
    assert_eq!(nearest.len(), 3, "the vector list holds every match");
    let hybrid = Query {
        text: text.text.clone(),
        ..f.query(&PROBE, Some(filter), 5)
    };
    let got = f.searcher.search(&view, &hybrid).unwrap();
    let want = thoth_engine::hybrid::rrf(&[&bm25, &nearest], f.h.config.search.rrf_k, 5);
    let got_pairs: Vec<(DocKey, f64)> = got.hits.iter().map(|h| (h.doc_key, h.score)).collect();
    assert_eq!(got_pairs, want);
    assert_eq!(got.hits.len(), 3);
    assert!(!got.incomplete);
}

#[test]
fn a_non_finite_matching_vector_is_skipped_and_counted() {
    let telemetry = Telemetry::new();
    let mut f = Fixture::new(config(1, 8, 1), Metric::L2, &[3, 13]);
    f.write(&[(600, vec![f32::NAN; DIMS], "rare")]);
    telemetry.in_scope(|| f.seal_and_derive());
    let r = telemetry.in_scope(|| f.search(&f.query(&PROBE, Some(tag("rare")), 5)));
    assert_eq!(
        keys(&r),
        f.brute_force(Metric::L2, &PROBE, Some(&tag("rare")), 5)
    );
    assert_eq!(r.hits.len(), 2, "the NaN match is never a hit");
    // The build skipped it once; the query's exact pass meets it again, counted apart.
    let snap = telemetry.snapshot();
    assert!(snap.counter(SKIPPED, &[]).unwrap_or(0) >= 1);
    let before = snap.counter(QUERY_SKIPPED, &[]).unwrap_or(0);
    let builds = snap.counter(SKIPPED, &[]);
    telemetry.in_scope(|| f.search(&f.query(&PROBE, Some(tag("rare")), 5)));
    let snap = telemetry.snapshot();
    assert_eq!(snap.counter(QUERY_SKIPPED, &[]), Some(before + 1));
    assert_eq!(
        snap.counter(SKIPPED, &[]),
        builds,
        "queries never count as builds"
    );
}

#[test]
fn a_filter_of_another_shape_than_the_views_segments_is_refused() {
    let f = Fixture::new(config(1, 8, 1), Metric::L2, &[3]);
    let view = f.shard.search_view();
    let r = f.index.search_filtered(&view, &PROBE, 5, &[], 1);
    assert!(matches!(r, Err(VectorError::BadQuery(_))), "{r:?}");
    let segments = view.manifest().segments.len();
    let mut beyond = vec![roaring::RoaringBitmap::new(); segments];
    beyond[0].insert(u32::MAX - 1);
    let r = f.index.search_filtered(&view, &PROBE, 5, &beyond, 1);
    assert!(matches!(r, Err(VectorError::BadQuery(_))), "{r:?}");
    let hits = f
        .index
        .search_filtered(
            &view,
            &PROBE,
            5,
            &vec![roaring::RoaringBitmap::new(); segments],
            1,
        )
        .unwrap();
    assert!(hits.hits.is_empty() && hits.filter_exact && !hits.incomplete);
}

// ---- Metrics ----

/// Exact search before training, and lists probed in full after it, equal brute force by
/// the metric; so do filtered searches.
#[test]
fn inner_product_and_cosine_rank_by_their_metric_exactly_and_through_lists() {
    for metric in [Metric::InnerProduct, Metric::Cosine, Metric::L2] {
        let f = Fixture::new(config(8, 0, 8), metric, &[3, 13, 21, 29, 37]);
        for q in [
            PROBE.to_vec(),
            vec![10.0, 40.0, 5.0, 9.0],
            vec![-3.0, 1.0, 50.0, 2.0],
        ] {
            let r = f.search(&f.query(&q, None, 6));
            assert_eq!(
                keys(&r),
                f.brute_force(metric, &q, None, 6),
                "{metric:?} {q:?}"
            );
            let r = f.search(&f.query(&q, Some(tag("rare")), 3));
            assert_eq!(
                keys(&r),
                f.brute_force(metric, &q, Some(&tag("rare")), 3),
                "{metric:?} filtered {q:?}"
            );
        }
        let view = f.shard.search_view();
        let hits = f.index.search(&view, &PROBE, 3).unwrap();
        assert_eq!(hits.exact_segments, 0, "{metric:?}: lists were probed");
    }
}

#[test]
fn a_cosine_zero_vector_is_never_indexed_or_queried() {
    let telemetry = Telemetry::new();
    let mut f = Fixture::new(config(8, 0, 8), Metric::Cosine, &[]);
    f.write(&[(700, vec![0.0; DIMS], "common")]);
    telemetry.in_scope(|| f.seal_and_derive());
    assert!(telemetry.snapshot().counter(SKIPPED, &[]).unwrap_or(0) >= 1);
    let r = f.search(&f.query(&PROBE, None, 200));
    assert_eq!(r.hits.len(), 160, "every document but the zero vector");
    let zero = f
        .searcher
        .search(&f.shard.search_view(), &f.query(&[0.0; DIMS], None, 3));
    assert!(
        matches!(zero, Err(SearchError::Vector(VectorError::BadQuery(_)))),
        "{zero:?}"
    );
}

#[test]
fn a_metric_mismatch_between_definition_and_codebook_is_refused() {
    let f = Fixture::new(config(8, 0, 8), Metric::L2, &[]);
    let cb = f.index.codebook().unwrap().unwrap();
    // A handle of the same definition id under another metric cannot read the L2 Codebook.
    let cosine = VectorIndex::open(&f.shard, vdef(Metric::Cosine), &f.h.config);
    assert!(
        matches!(cosine, Err(VectorError::Corrupt { .. })),
        "{:?}",
        cosine.err()
    );
    // A cosine definition refuses an L2 Codebook.
    let other = VectorIndex::open(
        &f.shard,
        VectorDefinition {
            definition_id: DEF + 1,
            ..vdef(Metric::Cosine)
        },
        &f.h.config,
    )
    .unwrap();
    let r = other.install(&f.shard, (*cb).clone());
    assert!(matches!(r, Err(VectorError::Refused(_))), "{r:?}");
}

#[test]
fn a_codebook_with_a_corrupt_metric_byte_is_refused() {
    let f = Fixture::new(config(8, 0, 8), Metric::L2, &[]);
    let info = f.shard.pin().manifest().codebooks[0].clone();
    let path = f.h.root.join(info.path());
    let mut b = std::fs::read(&path).unwrap();
    b[66] = 9;
    let n = b.len();
    let crc = crc32c::crc32c(&b[64..n - 4]);
    b[n - 4..].copy_from_slice(&crc.to_le_bytes());
    std::fs::write(&path, &b).unwrap();
    // Not served from the Engine's cache: read from its file.
    f.shard.release_caches();
    let r = VectorIndex::open(&f.shard, vdef(Metric::L2), &f.h.config);
    assert!(
        matches!(r, Err(VectorError::Corrupt { .. })),
        "{:?}",
        r.err()
    );
}

// ---- Review regressions (notes/38) ----

impl Fixture {
    /// One bitmap of `filter`'s live indexed matches per Segment of `view`.
    fn bitmaps(
        &self,
        view: &thoth_engine::log::SearchView,
        filter: &Filter,
    ) -> Vec<roaring::RoaringBitmap> {
        let m = view.manifest();
        let files = self.shard.derived_files();
        let matches = filter_reference(&self.shard, Some(filter));
        m.segments
            .iter()
            .map(|s| {
                let info = m
                    .rowsets
                    .iter()
                    .find(|r| r.rowset_id == s.rowset_id)
                    .unwrap();
                let rowset = files.rowset(info).unwrap();
                matches
                    .iter()
                    .filter(|k| (s.first_seq..=s.last_seq).contains(&k.put_seq))
                    .map(|k| rowset.ordinal_of(*k).unwrap().unwrap())
                    .collect()
            })
            .collect()
    }

    fn filtered(
        &self,
        index: &VectorIndex,
        filter: &Filter,
        k: usize,
        expansion: u32,
    ) -> VectorHits {
        let view = self.shard.search_view();
        let bits = self.bitmaps(&view, filter);
        index
            .search_filtered(&view, &PROBE, k, &bits, expansion)
            .unwrap()
    }
}

/// thoth-ng-ds2.74: an exact filtered search reads each match's frame alone and caches
/// nothing. Through blocks it cached every match's block, so at 32 Shards a filter matching
/// one document in ten read and cached every block of every Shard on each search.
#[test]
fn an_exact_filtered_search_caches_no_block() {
    let telemetry = Telemetry::new();
    let rare: Vec<u32> = (0..160).step_by(10).collect();
    let f = telemetry.in_scope(|| Fixture::new(config(1, 64, 1), Metric::L2, &rare));
    let expected = f.brute_force(Metric::L2, &PROBE, Some(&tag("rare")), 5);
    let cached = || telemetry.snapshot().pool_bytes(Pool::BlockCache).unwrap();
    let before = cached();
    let hits = f.filtered(&f.index, &tag("rare"), 5, 1);
    assert_eq!(cached(), before, "the exact compares cached what they read");
    assert!(
        hits.filter_exact,
        "16 matches fit the exact threshold of 64"
    );
    assert_eq!(keys_of(&hits), expected);
}

/// Every match is in the probed lists, but fewer than k exist: complete, not incomplete.
/// thoth-ng-5qk: a filter matching 1 of 160 documents (0.6%) starts its probe at 3 lists
/// where nprobe is 2 (`2 × (1 + log10(0.1 / 0.00625) / 2)`, rounded down), although the match
/// sits in the probe's own list and `k` is 1; the exact path is off (threshold 0).
#[test]
fn a_selective_filter_probes_at_least_the_rules_width() {
    let f = Fixture::new(config(2, 0, 8), Metric::L2, &[48]);
    let view = f.shard.search_view_latest();
    let bits = f.bitmaps(&view, &tag("rare"));
    let hits = f.index.search_filtered(&view, &PROBE, 1, &bits, 4).unwrap();
    assert_eq!(
        keys_of(&hits),
        f.brute_force(Metric::L2, &PROBE, Some(&tag("rare")), 1)
    );
    assert_eq!(hits.probed_lists, 3);
    // Every document matching: as wide as an unfiltered probe.
    let all = f.bitmaps(&view, &tag("common"));
    let hits = f.index.search_filtered(&view, &PROBE, 1, &all, 4).unwrap();
    assert_eq!(hits.probed_lists, 2);
}

fn keys_of(hits: &thoth_engine::vector::VectorHits) -> Vec<DocKey> {
    hits.hits.iter().map(|(k, _)| *k).collect()
}

#[test]
fn fewer_matches_than_k_all_in_the_probed_lists_is_complete() {
    // Five matches in cluster 0, beside the probe; four is the exact threshold; 2 of 8 lists.
    let mut f = Fixture::new(config(2, 4, 2), Metric::L2, &[0, 8, 16, 24, 32]);
    let r = f.search(&f.query(&PROBE, Some(tag("rare")), 10));
    assert_eq!(r.hits.len(), 5);
    assert_eq!(
        keys(&r),
        f.brute_force(Metric::L2, &PROBE, Some(&tag("rare")), 10)
    );
    assert!(!r.incomplete, "fewer documents match: that is all there is");
    // A match without the vector field is in no list: it is compared exactly, still complete.
    f.write(&[(900, vec![], "rare")]);
    f.seal_and_derive();
    let r = f.search(&f.query(&PROBE, Some(tag("rare")), 10));
    assert_eq!(r.hits.len(), 5);
    assert!(!r.incomplete);
}

/// Matches outside the probed lists: finished exactly when they fit, else incomplete.
#[test]
fn unseen_matches_are_compared_exactly_when_they_fit_and_make_the_result_incomplete_otherwise() {
    let rare = [0, 8, 16, 24, 32, 3, 12, 21, 30, 39];
    // Ten matches > 4: probing; 2 lists hold the five near the probe; five more are unseen.
    let f = Fixture::new(config(2, 4, 2), Metric::L2, &rare);
    let r = f.search(&f.query(&PROBE, Some(tag("rare")), 10));
    assert_eq!(r.hits.len(), 5, "{:?}", r.hits);
    assert!(
        r.incomplete,
        "five unseen matches do not fit the exact threshold"
    );
    // k 5: the probed lists fill the top k, so the unseen matches cannot change it.
    let r = f.search(&f.query(&PROBE, Some(tag("rare")), 5));
    assert_eq!(
        keys(&r),
        f.brute_force(Metric::L2, &PROBE, Some(&tag("rare")), 5)
    );
    assert!(!r.incomplete, "a full top k is complete");
    // Exact threshold 9: the whole filter does not fit, the five unseen do.
    let f = Fixture::new(config(2, 9, 2), Metric::L2, &rare);
    let hits = f.filtered(&f.index, &tag("rare"), 10, 1);
    assert!(!hits.filter_exact && !hits.incomplete);
    assert_eq!(hits.probed_lists, 2);
    let r = f.search(&f.query(&PROBE, Some(tag("rare")), 10));
    assert_eq!(
        keys(&r),
        f.brute_force(Metric::L2, &PROBE, Some(&tag("rare")), 10)
    );
    assert!(!r.incomplete);
}

/// N14: over the exact threshold, Segments without lists compare only the filter's matches.
#[test]
fn a_filtered_search_over_segments_without_lists_returns_only_matches() {
    let rare = [3, 12, 21, 30, 39];
    let f = Fixture::untrained(config(1, 2, 1), Metric::L2, &rare);
    let hits = f.filtered(&f.index, &tag("rare"), 10, 1);
    assert!(
        !hits.filter_exact,
        "five matches are over the threshold of two"
    );
    assert_eq!(
        hits.exact_segments as usize,
        f.shard.pin().manifest().segments.len()
    );
    let r = f.search(&f.query(&PROBE, Some(tag("rare")), 10));
    assert_eq!(
        keys(&r),
        f.brute_force(Metric::L2, &PROBE, Some(&tag("rare")), 10)
    );
    assert!(!r.incomplete);
}

/// N1: short of k with every list probed is complete.
#[test]
fn a_short_result_with_every_list_probed_is_complete() {
    let mut f = Fixture::new(config(1, 4, 8), Metric::L2, &[3, 12, 21, 30, 39]);
    let hits = f.filtered(&f.index, &tag("rare"), 10, 8);
    assert_eq!((hits.hits.len(), hits.probed_lists), (5, 8));
    assert!(!hits.incomplete && !hits.filter_exact);
    // More matches without a vector than the threshold, in no list: still complete.
    let none: Vec<(u32, Vec<f32>, &str)> = (900..905).map(|i| (i, vec![], "rare")).collect();
    f.write(&none);
    f.seal_and_derive();
    let hits = f.filtered(&f.index, &tag("rare"), 10, 8);
    assert_eq!((hits.hits.len(), hits.probed_lists), (5, 8));
    assert!(!hits.incomplete && !hits.filter_exact, "{hits:?}");
}

/// thoth-ng-ds2.68: matches without a vector are in no list, and the lists file records which
/// ordinals have one, so they are not unseen. Ten text-only matches beside three with a vector
/// (two in the probed list, one in an unprobed one) leave one unseen match, under the
/// threshold of four: it is compared exactly and the result is complete. From the resident
/// lists and from the file alike. Lists written before presences fall back: every match no
/// probed list held is unseen, so the result is incomplete.
#[test]
fn matches_without_a_vector_are_not_unseen_with_lists_unprobed() {
    for (resident, old) in [(true, false), (false, false), (true, true), (false, true)] {
        let mut c = config(1, 4, 1);
        if !resident {
            c.memory.ann_resident_bytes = 1;
        }
        let mut f = Fixture::new(c, Metric::L2, &[0, 8, 3]);
        let mut docs: Vec<(u32, Vec<f32>, &str)> =
            (900..910).map(|i| (i, vec![], "rare")).collect();
        docs.push((910, near(16), "rare"));
        f.write(&docs);
        f.seal_and_derive();
        if old {
            for s in &f.shard.pin().manifest().segments {
                for rel in s.indexes.iter().flat_map(|i| &i.files) {
                    if rel.ends_with(".lists") {
                        without_presence(&f.h.root.join(rel));
                    }
                }
            }
        }
        let hits = f.filtered(&f.index, &tag("rare"), 10, 1);
        let want = f.brute_force(Metric::L2, &PROBE, Some(&tag("rare")), 10);
        assert_eq!(want.len(), 4);
        assert_eq!((hits.probed_lists, hits.filter_exact), (1, false));
        let what = format!("resident {resident}, old {old}: {hits:?}");
        if old {
            assert_eq!(keys_of(&hits), want[..3], "{what}");
            assert!(hits.incomplete, "{what}");
        } else {
            assert_eq!(keys_of(&hits), want, "{what}");
            assert!(!hits.incomplete, "{what}");
        }
    }
}

/// Rewrites a lists file as written before presences: the presence, its length and CRC and
/// the flag gone, the footer CRC recomputed.
fn without_presence(path: &std::path::Path) {
    let b = std::fs::read(path).unwrap();
    let d = IvfDirectory::decode_file(&b).unwrap();
    let (at, len) = d.presence_span().unwrap();
    let (n, footer) = (b.len(), IvfFooter::LEN);
    let mut out = b[..at as usize].to_vec();
    out.extend_from_slice(&b[at as usize + len..n - footer - 8]);
    out.extend_from_slice(&b[n - footer..]);
    let n = out.len();
    out[n - footer + 7] &= !1;
    let crc = crc32c::crc32c(&out[n - footer - d.footer.directory_len() + 8..n - 8]);
    out[n - 8..n - 4].copy_from_slice(&crc.to_le_bytes());
    assert!(IvfDirectory::decode_file(&out)
        .unwrap()
        .presence()
        .is_none());
    std::fs::write(path, out).unwrap();
}

/// Widening probes only the lists it adds: candidates are checked once, not once per round.
#[test]
fn widening_counts_each_excluded_candidate_once() {
    let rare = [3, 12, 21, 30, 39, 48];
    let f = Fixture::new(config(1, 4, 8), Metric::L2, &rare);
    // The filter index still lists matches deleted after the Segments were built.
    let bits = f.bitmaps(&f.shard.search_view(), &tag("rare"));
    // pk-48 is in the probe's own list, which every round used to probe again.
    append(
        &f.shard,
        "kill",
        ["pk-48", "pk-3"].iter().map(|p| delete(p)).collect(),
    )
    .unwrap();
    let hits = f
        .index
        .search_filtered(&f.shard.search_view_latest(), &PROBE, 10, &bits, 8)
        .unwrap();
    assert_eq!(hits.hits.len(), 4);
    assert_eq!(
        hits.excluded, 2,
        "each dead match counted once over every round"
    );
    assert!(hits.probed_lists > 1);
}

/// The exact path reads each match's Put from its Pack, however many Projection chunks they
/// fall in; over `vector.exact_filter_max_docs` it probes with the filter instead, with the
/// same completeness rule.
#[test]
fn matches_across_many_chunks_are_searched_exactly_and_over_the_cap_probe_with_the_filter() {
    let mut c = config(1, 64, 8);
    c.projection.chunk_bytes = 1024;
    c.validate().unwrap();
    // One match every 20 documents: they fall in many chunks.
    let rare: Vec<u32> = (0..160).step_by(20).map(|i| i + 3).collect();
    let f = Fixture::new(c.clone(), Metric::L2, &rare);
    let chunks = f.shard.pin().manifest().projections.len();
    assert!(chunks >= 6, "{chunks} chunks");
    assert!(
        f.filtered(&f.index, &tag("rare"), 10, 8).filter_exact,
        "within the default cap"
    );
    // No match is compared exactly.
    let mut tight = c;
    tight.vector.exact_filter_max_docs = 0;
    let index = VectorIndex::open(&f.shard, vdef(Metric::L2), &tight).unwrap();
    let hits = f.filtered(&index, &tag("rare"), 10, 8);
    assert!(!hits.filter_exact);
    let want = f.brute_force(Metric::L2, &PROBE, Some(&tag("rare")), 10);
    assert_eq!(hits.hits.iter().map(|h| h.0).collect::<Vec<_>>(), want);
    assert!(!hits.incomplete, "every list probed");
    // No room to widen, and the unseen matches do not fit the cap either.
    let short = f.filtered(&index, &tag("rare"), 10, 1);
    assert!(
        short.hits.len() < rare.len() && short.incomplete,
        "{short:?}"
    );
}

/// Dead matches stay in the filter bitmaps until a merge, in no list: they are dropped before
/// the unseen matches meet the exact threshold, so a result holding every live match is
/// complete. Twice the threshold are checked at most (ds2.41).
#[test]
fn dead_unseen_matches_are_dropped_before_the_threshold_within_a_bounded_walk() {
    let rare = [0, 8, 3, 12, 21, 30, 39, 11, 19, 27];
    let dead = [
        "pk-3", "pk-12", "pk-21", "pk-30", "pk-39", "pk-11", "pk-19", "pk-27",
    ];
    // Threshold 4: eight dead unseen, four checked bring them to the threshold.
    for (threshold, incomplete) in [(4, false), (2, true)] {
        let f = Fixture::new(config(1, threshold, 1), Metric::L2, &rare);
        let bits = f.bitmaps(&f.shard.search_view(), &tag("rare"));
        append(&f.shard, "kill", dead.iter().map(|p| delete(p)).collect()).unwrap();
        let hits = f
            .index
            .search_filtered(&f.shard.search_view_latest(), &PROBE, 10, &bits, 1)
            .unwrap();
        let want = f.brute_force(Metric::L2, &PROBE, Some(&tag("rare")), 10);
        assert_eq!(want.len(), 2);
        assert_eq!(keys_of(&hits), want);
        assert_eq!((hits.probed_lists, hits.filter_exact), (1, false));
        // Threshold 2: four checks leave four, over it.
        assert_eq!(
            hits.incomplete, incomplete,
            "threshold {threshold}: {hits:?}"
        );
        if !incomplete {
            assert_eq!(hits.excluded, 8, "each dead match counted once");
        }
    }
}

/// A Codebook installed before any Segment has its lists: every Segment is compared exactly,
/// so a result short of k is complete.
#[test]
fn an_unfiltered_search_of_segments_without_lists_yet_is_complete() {
    let f = Fixture::untrained(config(1, 4, 1), Metric::L2, &[]);
    let cb = f
        .index
        .train(&f.shard, &IndexBuildPool::new(&f.h.config))
        .unwrap();
    f.index.install(&f.shard, cb).unwrap();
    let view = f.shard.search_view();
    let hits = f.index.search(&view, &PROBE, 200).unwrap();
    assert_eq!(hits.exact_segments as usize, view.manifest().segments.len());
    assert_eq!(hits.hits.len(), 160);
    assert!(!hits.incomplete, "{hits:?}");
}

/// V7: an ordinal beyond its Rowset is `BadQuery` on the probe path too, not only when the
/// unseen matches are compared exactly.
#[test]
fn an_ordinal_beyond_its_rowset_is_refused_before_probing() {
    let f = Fixture::new(config(1, 4, 1), Metric::L2, &[0, 8, 16, 24, 32]);
    let view = f.shard.search_view();
    let mut bits = f.bitmaps(&view, &tag("rare"));
    bits[0].insert(u32::MAX - 1);
    // k 3: the probed list holds three matches, so no unseen pass runs.
    let r = f.index.search_filtered(&view, &PROBE, 3, &bits, 1);
    assert!(matches!(r, Err(VectorError::BadQuery(_))), "{r:?}");
}

/// Widening stops at the first width whose lists yield k candidates: two matches sit in the
/// probe's own list, so k 2 probes one list of eight.
#[test]
fn widening_stops_once_the_probed_lists_yield_k_candidates() {
    let f = Fixture::new(config(1, 4, 8), Metric::L2, &[0, 8, 3, 12, 21]);
    let hits = f.filtered(&f.index, &tag("rare"), 2, 8);
    assert_eq!(
        keys_of(&hits),
        f.brute_force(Metric::L2, &PROBE, Some(&tag("rare")), 2)
    );
    assert_eq!(hits.probed_lists, 1);
    assert!(!hits.incomplete);
}

/// The unseen matches are those of Segments with lists: a Segment without lists had its
/// matches compared exactly already, so they never count toward the threshold.
#[test]
fn matches_of_segments_without_lists_are_not_unseen() {
    let mut f = Fixture::new(config(1, 4, 1), Metric::L2, &[0, 8, 3, 12, 21]);
    // A Segment derived without the vector index: no lists, two matches beside the probe.
    f.write(&[(1000, near(16), "rare"), (1001, near(24), "rare")]);
    seal_now(&f.h, &f.shard);
    let pool = IndexBuildPool::new(&f.h.config);
    let mut d = Deriver::new(&f.shard, pool, f.searcher.builders(), f.h.config.clone()).unwrap();
    derive_all(&mut d, &f.shard);
    let hits = f.filtered(&f.index, &tag("rare"), 10, 1);
    assert_eq!(hits.exact_segments, 1);
    // Two in the probed list, two in the Segment without lists, three unseen: they fit.
    assert_eq!(
        keys_of(&hits),
        f.brute_force(Metric::L2, &PROBE, Some(&tag("rare")), 10)
    );
    assert_eq!(hits.hits.len(), 7);
    assert!(!hits.incomplete && !hits.filter_exact, "{hits:?}");
}

/// thoth-ng-o1qu: a hybrid search runs its two clauses at once, the vector clause probing
/// lists over the rerank readers too, yet its hits are RRF over the lists the clauses give
/// alone, filtered or not, whatever the turns and readers: one turn and one reader (where a
/// clause on the reader taking a turn of its own would wait forever) or four, from several
/// threads at once.
#[test]
fn hybrid_clauses_at_once_fuse_the_lists_the_clauses_give_alone() {
    for cores in [1, 4] {
        let mut c = config(2, 4, 2);
        c.cpu.max_searching_cores = cores;
        c.cpu.rerank_readers = cores;
        let f = Fixture::new(c, Metric::L2, &[0, 8, 3, 13, 21]);
        let view = f.shard.search_view();
        for filter in [None, Some(tag("rare"))] {
            let text = Query {
                text: Some(TextQuery {
                    text: "fox 3".into(),
                    fields: vec![FieldBoost {
                        field_id: BODY,
                        boost: 1.0,
                    }],
                }),
                filter: filter.clone(),
                top_k: 6,
                ..Default::default()
            };
            let vector = f.query(&PROBE, filter.clone(), 6);
            let bm25 = keys(&f.searcher.search(&view, &text).unwrap());
            let nearest = keys(&f.searcher.search(&view, &vector).unwrap());
            assert!(!bm25.is_empty() && !nearest.is_empty());
            let want = thoth_engine::hybrid::rrf(&[&bm25, &nearest], f.h.config.search.rrf_k, 6);
            let hybrid = Query {
                text: text.text.clone(),
                ..vector
            };
            std::thread::scope(|s| {
                for _ in 0..4 {
                    s.spawn(|| {
                        for _ in 0..10 {
                            let got = f.searcher.search(&view, &hybrid).unwrap();
                            let got: Vec<(DocKey, f64)> =
                                got.hits.iter().map(|h| (h.doc_key, h.score)).collect();
                            assert_eq!(got, want, "cores {cores}, filter {filter:?}");
                        }
                    });
                }
            });
        }
    }
}

/// thoth-ng-mzk2.4: the clause lists before fusion, fused, are what `search` returns; each list
/// is in its native order (BM25 descending, distance ascending).
#[test]
fn clause_lists_fused_with_rrf_are_the_search_results() {
    let f = Fixture::new(config(2, 4, 2), Metric::L2, &[0, 8, 3, 13, 21]);
    let view = f.shard.search_view();
    let k = f.h.config.search.rrf_k;
    for filter in [None, Some(tag("rare"))] {
        let text = Some(TextQuery {
            text: "fox 3".into(),
            fields: vec![FieldBoost {
                field_id: BODY,
                boost: 1.0,
            }],
        });
        let vector = f.query(&PROBE, filter.clone(), 6);
        let shapes = [
            Query {
                text: text.clone(),
                filter: filter.clone(),
                top_k: 6,
                ..Default::default()
            },
            vector.clone(),
            Query { text, ..vector },
            Query {
                filter: filter.clone(),
                top_k: 6,
                ..Default::default()
            },
        ];
        for q in &shapes {
            let got = f.searcher.search(&view, q).unwrap();
            let c = f.searcher.search_clauses(&view, q, None).unwrap();
            assert_eq!((c.freshness, c.incomplete), (got.freshness, got.incomplete));
            let pairs: Vec<(DocKey, f64)> = got.hits.iter().map(|h| (h.doc_key, h.score)).collect();
            if let Some(t) = &c.text {
                assert!(!t.is_empty());
                assert!(t.windows(2).all(|w| w[0].1 >= w[1].1), "{t:?}");
            }
            if let Some(v) = &c.vector {
                assert!(!v.is_empty());
                assert!(v.windows(2).all(|w| w[0].1 <= w[1].1), "{v:?}");
            }
            let want = match (&c.text, &c.vector) {
                (Some(t), None) => t.clone(),
                (t, Some(v)) => {
                    let mut lists: Vec<Vec<DocKey>> = Vec::new();
                    lists.extend(t.iter().map(|t| t.iter().map(|h| h.0).collect()));
                    lists.push(v.iter().map(|h| h.0).collect());
                    let refs: Vec<&[DocKey]> = lists.iter().map(Vec::as_slice).collect();
                    thoth_engine::hybrid::rrf(&refs, k, 6)
                }
                (None, None) => {
                    let u = c.unscored.clone().unwrap();
                    assert_eq!(
                        u,
                        filter_reference(&f.shard, filter.as_ref())[..6.min(u.len())]
                    );
                    u.into_iter().map(|key| (key, 0.0)).collect()
                }
            };
            assert_eq!(pairs, want, "filter {filter:?}, query {q:?}");
            // thoth-ng-s2ev.2: unreranked, then its candidates reranked, the clause lists are
            // the same.
            let u = f
                .searcher
                .search_clauses_unreranked(&view, q, None)
                .unwrap();
            assert_eq!(
                (&u.text, u.incomplete, u.freshness),
                (&c.text, c.incomplete, c.freshness)
            );
            if c.vector.is_none() {
                assert!(u.vector.is_none() && u.vector_candidates.is_empty());
                continue;
            }
            assert!(c.vector_candidates.is_empty());
            let most = 6 * f.h.config.vector.rerank_factor as usize;
            assert!(!u.vector_candidates.is_empty() && u.vector_candidates.len() <= most);
            let keys = u.vector_candidates.iter().map(|h| h.0).collect();
            let mut v = u.vector.clone().unwrap();
            v.extend(f.searcher.search_rerank(&view, q, keys).unwrap());
            v.sort_by(|a, b| a.1.total_cmp(&b.1).then(a.0.cmp(&b.0)));
            v.truncate(6);
            assert_eq!(Some(v), c.vector, "filter {filter:?}");
        }
    }
}

/// thoth-ng-iji2: the probe width doubles per decade of the clause's window above 10, a hybrid
/// clause's included; a query's own `nprobe` is used as given, capped at the Codebook's lists;
/// `vector.max_nprobe` bounds both.
#[test]
fn the_probe_widens_with_top_k_and_a_query_may_set_its_own() {
    use thoth_engine::search::metric_names::VECTOR_LISTS_PROBED;
    let f = Fixture::new(config(2, 4, 2), Metric::L2, &[]);
    let view = f.shard.search_view();
    let segments = view.manifest().segments.len() as u64;
    let probed = |q: Query| {
        let t = Telemetry::new();
        t.in_scope(|| f.searcher.search(&view, &q).unwrap());
        t.snapshot().counter(VECTOR_LISTS_PROBED, &[]).unwrap_or(0) / segments
    };
    let with = |k: usize, nprobe: Option<u32>| {
        let mut q = f.query(&PROBE, None, k);
        q.vector.as_mut().unwrap().nprobe = nprobe;
        q
    };
    assert_eq!(probed(with(10, None)), 2);
    assert_eq!(probed(with(100, None)), 4, "2x at top_k 100");
    let hybrid = Query {
        text: Some(TextQuery {
            text: "fox".into(),
            fields: vec![FieldBoost {
                field_id: BODY,
                boost: 1.0,
            }],
        }),
        ..with(100, None)
    };
    assert_eq!(probed(hybrid), 4, "a hybrid clause scales by top_k too");
    assert_eq!(probed(with(100, Some(3))), 3, "as given, not scaled");
    assert_eq!(probed(with(5, Some(5))), 5);
    assert_eq!(probed(with(10, Some(50))), 8, "capped at the lists");
    let hits = f.search(&with(10, Some(8)));
    assert_eq!(hits.hits.len(), 10);
    assert!(!hits.incomplete);

    let mut capped = config(2, 4, 2);
    capped.vector.max_nprobe = 3;
    let f = Fixture::new(capped, Metric::L2, &[]);
    let view = f.shard.search_view();
    let segments = view.manifest().segments.len() as u64;
    let probed = |k: usize, nprobe: Option<u32>| {
        let mut q = f.query(&PROBE, None, k);
        q.vector.as_mut().unwrap().nprobe = nprobe;
        let t = Telemetry::new();
        t.in_scope(|| f.searcher.search(&view, &q).unwrap());
        t.snapshot().counter(VECTOR_LISTS_PROBED, &[]).unwrap_or(0) / segments
    };
    assert_eq!(probed(10, None), 2);
    assert_eq!(probed(100, None), 3, "the scaled 4 is capped at max_nprobe");
    assert_eq!(probed(10, Some(6)), 3, "and so is a query's own");
}

/// thoth-ng-o1qu: each clause run counts its wall and CPU time and its work, on the searching
/// thread's recorder even where a hybrid clause ran on a reader; the first rerank reads its
/// candidates' frames from the Packs.
#[test]
fn clause_counters_report_each_clauses_time_and_work() {
    use thoth_engine::search::metric_names::*;
    let f = Fixture::new(config(2, 4, 2), Metric::L2, &[]);
    let view = f.shard.search_view();
    let segments = view.manifest().segments.len() as u64;
    let text = Some(TextQuery {
        text: "fox 3".into(),
        fields: vec![FieldBoost {
            field_id: BODY,
            boost: 1.0,
        }],
    });
    let k = 5;
    let queries = [
        Query {
            text: text.clone(),
            top_k: k,
            ..Default::default()
        },
        f.query(&PROBE, None, k),
        Query {
            text,
            ..f.query(&PROBE, None, k)
        },
    ];
    let t = Telemetry::new();
    t.in_scope(|| {
        for q in &queries {
            f.searcher.search(&view, q).unwrap();
        }
    });
    let snap = t.snapshot();
    let c = |name, labels: &[(&str, &str)]| snap.counter(name, labels).unwrap_or(0);
    let (text, vector) = ([("clause", "text")], [("clause", "vector")]);
    assert_eq!((c(CLAUSES, &text), c(CLAUSES, &vector)), (2, 2));
    for clause in [&text, &vector] {
        let (wall, cpu) = (c(CLAUSE_WALL_MICROS, clause), c(CLAUSE_CPU_MICROS, clause));
        assert!(wall > 0, "{clause:?}");
        if cfg!(any(target_os = "linux", target_os = "macos")) {
            // The readers that helped ran beside the clause's thread: at most all of them.
            let threads = 1 + u64::from(f.h.config.cpu.rerank_readers());
            assert!(
                cpu > 0 && cpu <= threads * wall + 1000,
                "{clause:?}: {cpu} {wall}"
            );
        }
    }
    let (blocks, decoded) = (c(TEXT_BLOCKS, &[]), c(TEXT_BLOCKS_DECODED, &[]));
    assert!(decoded > 0 && decoded <= blocks, "{decoded} {blocks}");
    // nprobe 2 in every Segment, twice; each code scored at most once per clause.
    assert_eq!(c(VECTOR_LISTS_PROBED, &[]), 2 * 2 * segments);
    let codes = c(VECTOR_CODES_SCORED, &[]);
    assert!(codes > 0 && codes <= 2 * 160, "{codes}");
    let candidates = c(VECTOR_RERANK_CANDIDATES, &[]);
    let cap = (k * f.h.config.vector.rerank_factor as usize) as u64;
    assert!(candidates > 0 && candidates <= 2 * cap, "{candidates}");
    // A frame, or a block where the frame cannot be read alone, per candidate at most.
    let bytes = c(VECTOR_RERANK_BYTES, &[]);
    let block = f.h.config.pack.block_target_max_bytes;
    assert!(bytes > 0 && bytes <= candidates * block, "{bytes}");
    let shares = c(VECTOR_SHARES, &[("by", "caller")]) + c(VECTOR_SHARES, &[("by", "reader")]);
    assert!((2..=2 * 2 * segments).contains(&shares), "{shares}");
}

/// Shards of one Engine, as a Collection's: Shard `i` holds `segments[i]` Segments of 20
/// documents (every ninth tagged "rare"), with lists if `trained[i]`, else searched exactly.
struct Shards {
    rigs: Vec<(Deriver, Searcher, VectorIndex, Shard)>,
    /// Where the Shards' file reads are counted.
    telemetry: Telemetry,
    _engine: thoth_engine::log::Engine,
    _dir: tempfile::TempDir,
}

impl Shards {
    fn new(mut config: EngineConfig, segments: &[u32], trained: &[bool]) -> Self {
        use thoth_engine::log::{Engine, ShardIdentity};
        // No background install: each Shard keeps the lists this sets up.
        config.vector.trainer_interval = std::time::Duration::from_secs(3600);
        let dir = tempfile::tempdir().unwrap();
        let engine = Engine::open(&dir.path().join("directories"), config.clone()).unwrap();
        let clock = Arc::new(thoth_engine::clock::ManualClock::new(1_700_000_000_000));
        let mut next = 0u32;
        let mut rigs = Vec::new();
        let telemetry = Telemetry::new();
        for (s, (&n, &train)) in segments.iter().zip(trained).enumerate() {
            let identity = ShardIdentity {
                shard_id: s as u32 + 1,
                ..IDENTITY
            };
            let root = dir.path().join(format!("shard-{s}"));
            let fs = Arc::new(telemetry.in_scope(|| {
                thoth_engine::fs::CountingFs::new(Arc::new(thoth_engine::fs::RealFs))
            }));
            let shard = engine
                .open_shard(fs, &root, identity, clock.clone())
                .unwrap();
            let searcher = Searcher::new(&shard, definitions(), &config).unwrap();
            let index = VectorIndex::open(&shard, vdef(Metric::L2), &config).unwrap();
            let mut builders = searcher.builders();
            builders.push(Arc::new(index.clone()) as Arc<dyn SegmentIndexBuilder>);
            let pool = IndexBuildPool::new(&config);
            let mut deriver = Deriver::new(&shard, pool, builders, config.clone()).unwrap();
            for b in 0..n {
                let docs = (0..20)
                    .map(|_| {
                        next += 1;
                        let tag = if next.is_multiple_of(9) {
                            "rare"
                        } else {
                            "common"
                        };
                        doc(next, &near(next), tag)
                    })
                    .collect();
                append(&shard, &format!("op-{b}"), docs).unwrap();
                let committed = shard.committed_seq();
                clock.advance(config.log.seal_age);
                eventually("the active log seals", || {
                    (shard.packs().last()).is_some_and(|p| p.last_seq == committed)
                });
                derive_all(&mut deriver, &shard);
            }
            if train {
                let cb = index.train(&shard, &IndexBuildPool::new(&config)).unwrap();
                index.install(&shard, cb).unwrap();
                derive_all(&mut deriver, &shard);
            }
            assert_eq!(shard.search_view().manifest().segments.len(), n as usize);
            rigs.push((deriver, searcher, index, shard));
        }
        Self {
            rigs,
            telemetry,
            _engine: engine,
            _dir: dir,
        }
    }

    /// Rowset reads so far: a candidate's DocKey each, once a Rowset is open.
    fn rowset_reads(&self) -> u64 {
        let snap = self.telemetry.snapshot();
        (["search", "other"].iter())
            .map(|g| {
                let labels = [("group", *g), ("kind", "rowset")];
                snap.counter(thoth_engine::fs::READS, &labels).unwrap_or(0)
            })
            .sum()
    }

    /// Each Shard's query of a shape: "fox 3" if `text`, near [`PROBE`] if `vector`.
    fn queries(&self, text: bool, vector: bool, filter: &Option<Filter>, k: usize) -> Vec<Query> {
        let text = text.then(|| TextQuery {
            text: "fox 3".into(),
            fields: vec![FieldBoost {
                field_id: BODY,
                boost: 1.0,
            }],
        });
        (self.rigs.iter())
            .map(|(_, _, index, _)| Query {
                text: text.clone(),
                vector: vector.then(|| VectorQuery {
                    index: index.clone(),
                    vector: PROBE.to_vec(),
                    nprobe: None,
                }),
                filter: filter.clone(),
                top_k: k,
                ..Default::default()
            })
            .collect()
    }

    fn views(&self) -> Vec<SearchView> {
        self.rigs.iter().map(|r| r.3.search_view()).collect()
    }

    /// Each Shard's own `search_clauses_unreranked`, one after the other.
    fn alone(
        &self,
        views: &[SearchView],
        queries: &[Query],
        bound: Option<&TextBound>,
    ) -> Vec<ClauseLists> {
        (self.rigs.iter().zip(views).zip(queries))
            .map(|((r, v), q)| r.1.search_clauses_unreranked(v, q, bound).unwrap())
            .collect()
    }

    fn pooled(
        &self,
        views: &[SearchView],
        queries: &[Query],
        bound: Option<&TextBound>,
    ) -> Vec<ClauseLists> {
        let parts: Vec<_> = (self.rigs.iter().zip(views).zip(queries))
            .map(|((r, v), q)| (&r.1, v, q))
            .collect();
        let lists = thoth_engine::search::search_clauses_pooled(&parts, bound);
        lists.into_iter().map(Result::unwrap).collect()
    }
}

/// The Shards' approximate vector candidates merged by code distance, cut at `cap`: what the
/// Coordinator reranks (`rerank_once`).
fn merged_candidates(lists: &[ClauseLists], cap: usize) -> Vec<(DocKey, f32)> {
    let mut all: Vec<(DocKey, f32)> = (lists.iter())
        .flat_map(|l| l.vector_candidates.iter().copied())
        .collect();
    all.sort_by(|a, b| a.1.total_cmp(&b.1).then(a.0.cmp(&b.0)));
    all.truncate(cap);
    all
}

/// The Shards' text lists merged by score, cut at `k`, as the Coordinator merges them.
fn merged_text(lists: &[ClauseLists], k: usize) -> Vec<(DocKey, f64)> {
    let mut all: Vec<(DocKey, f64)> = (lists.iter())
        .flat_map(|l| l.text.iter().flatten().copied())
        .collect();
    all.sort_by(|a, b| b.1.total_cmp(&a.1).then(a.0.cmp(&b.0)));
    all.truncate(k);
    all
}

/// Every shape over uneven Shards (6, 1, 2 and 4 Segments; two with lists, two searched
/// exactly; a filter widening on some, answered exactly on others), at every width: each Shard's
/// lists from one pooled search are what its own search returns, but for its approximate
/// candidates, cut by the bound the Shards' heaps share, whose best `k × rerank_factor` are those
/// of the Shards' own searches (thoth-ng-w3bg); with the Shards' shared text bound the merged
/// text window is too (thoth-ng-s2ev.4).
#[test]
fn pooled_shards_return_what_each_shards_own_search_returns() {
    let c = config(1, 2, 8);
    let factor = c.vector.rerank_factor as usize;
    let s = Shards::new(c, &[6, 1, 2, 4], &[true, false, false, true]);
    let views = s.views();
    for k in [0, 1, 6, 30] {
        for filter in [None, Some(tag("rare")), Some(tag("common"))] {
            for (text, vector) in [(true, false), (false, true), (true, true), (false, false)] {
                let queries = s.queries(text, vector, &filter, k);
                let alone = s.alone(&views, &queries, None);
                let what = format!("k {k}, filter {filter:?}, text {text}, vector {vector}");
                let found = |l: &ClauseLists| {
                    (l.text.iter().flatten().count())
                        + l.vector.as_ref().map_or(0, Vec::len)
                        + l.vector_candidates.len()
                        + l.unscored.as_ref().map_or(0, Vec::len)
                };
                assert_eq!(alone.iter().map(found).sum::<usize>() > 0, k > 0, "{what}");
                let unbounded = s.pooled(&views, &queries, None);
                let bound = TextBound::new();
                let pooled = s.pooled(&views, &queries, Some(&bound));
                assert_eq!(merged_text(&pooled, k), merged_text(&alone, k), "{what}");
                let text = |l: &[ClauseLists]| l.iter().map(|l| l.text.clone()).collect::<Vec<_>>();
                assert_eq!(text(&unbounded), text(&alone), "{what}");
                for lists in [&unbounded, &pooled] {
                    let cap = k * factor;
                    let candidates = merged_candidates(lists, cap);
                    assert_eq!(candidates, merged_candidates(&alone, cap), "{what}");
                    for (p, a) in lists.iter().zip(&alone) {
                        assert_eq!((&p.vector, &p.unscored), (&a.vector, &a.unscored), "{what}");
                        assert_eq!((p.freshness, p.incomplete), (a.freshness, a.incomplete));
                    }
                }
            }
        }
    }
}

/// thoth-ng-w3bg: four Shards' heaps, each able to fill on its own (every list probed), share
/// one bound in a pooled search: it reads fewer of their DocKeys than their own searches do,
/// and the best `k × rerank_factor` of their candidates, the exact hits, and whether each is
/// `incomplete` are theirs.
#[test]
fn shards_of_one_pooled_search_share_a_bound_and_read_fewer_doc_keys_for_the_same_best() {
    let mut c = config(8, 2, 8);
    // Few shares, so few offer at once before any heap is full.
    c.cpu.rerank_readers = 1;
    let factor = c.vector.rerank_factor as usize;
    let s = Shards::new(c, &[4, 4, 4, 4], &[true; 4]);
    let views = s.views();
    for k in [1, 2] {
        let queries = s.queries(false, true, &None, k);
        s.alone(&views, &queries, None);
        let before = s.rowset_reads();
        let alone = s.alone(&views, &queries, None);
        let alone_reads = s.rowset_reads() - before;
        let pooled = s.pooled(&views, &queries, None);
        let pooled_reads = s.rowset_reads() - before - alone_reads;
        let cap = k * factor;
        assert!(
            alone.iter().all(|a| a.vector_candidates.len() == cap),
            "k {k}: full heaps"
        );
        assert_eq!(
            merged_candidates(&pooled, cap),
            merged_candidates(&alone, cap),
            "k {k}"
        );
        for (p, a) in pooled.iter().zip(&alone) {
            assert_eq!(
                (&p.vector, p.incomplete),
                (&a.vector, a.incomplete),
                "k {k}"
            );
        }
        assert!(
            pooled_reads < alone_reads,
            "k {k}: {pooled_reads} vs {alone_reads}"
        );
    }
}

/// With one searching core and one rerank reader, concurrent pooled searches of uneven Shards
/// (one of eight Segments, others of one) all finish, each Shard's lists what its own search
/// returns: the pooled search takes one turn, and its phases' work nests on the readers
/// without waiting for a turn or a reader another holds.
#[test]
fn concurrent_pooled_searches_of_uneven_shards_finish_on_one_core_and_one_reader() {
    let mut c = config(1, 2, 8);
    c.cpu.max_searching_cores = 1;
    c.cpu.rerank_readers = 1;
    let s = Shards::new(c, &[8, 1, 1], &[true, false, true]);
    let views = s.views();
    let mut shapes = Vec::new();
    for filter in [None, Some(tag("rare"))] {
        for (text, vector) in [(true, true), (false, true), (true, false)] {
            let queries = s.queries(text, vector, &filter, 6);
            let alone = s.alone(&views, &queries, None);
            shapes.push((queries, alone));
        }
    }
    std::thread::scope(|scope| {
        for t in 0..8 {
            let (s, views, shapes) = (&s, &views, &shapes);
            scope.spawn(move || {
                for i in 0..6 {
                    let (queries, alone) = &shapes[(t + i) % shapes.len()];
                    assert_eq!(&s.pooled(views, queries, None), alone);
                }
            });
        }
    });
}

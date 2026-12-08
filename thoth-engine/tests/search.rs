//! BM25 and filter indexes built as Segment index definitions, and `search(Query)`: scores
//! against a brute-force BM25, block-max WAND against exhaustive scoring, filters against a
//! brute-force evaluator, merges, upserts and deletes, freshness, corrupt files and budgets.
mod common;
use ciborium::Value;
use common::derived::*;
use common::search::*;
use common::*;
use proptest::prelude::*;
use std::ops::Bound;
use std::sync::atomic::{AtomicU64, Ordering::Relaxed};
use std::sync::Arc;
use thoth_engine::derived::{IndexBuildPool, Step};
use thoth_engine::log::Shard;
use thoth_engine::search::{
    AnalyzerConfig, FieldBoost, Filter, FilterValue, IndexDefinition, Number, Query, SearchError,
    Searcher, TextQuery,
};
use thoth_engine::telemetry::Telemetry;
use thoth_format::{encode_payload, DocKey, PayloadEncoding, Put, RecordBody};

const WORDS: [&str; 14] = [
    "the", "quick", "brown", "fox", "foxes", "jumps", "jumping", "over", "lazy", "dog", "dogs",
    "run", "running", "zebra",
];

/// A document: title and body text (the body sometimes an array, a number, or twice), a tag
/// (text, bool or an array of them) and a number (int, float or an array).
#[derive(Debug, Clone)]
struct Doc {
    fields: Vec<(u16, Value)>,
}

fn text(max: usize) -> impl Strategy<Value = String> {
    proptest::collection::vec(proptest::sample::select(&WORDS[..]), 0..max)
        .prop_map(|w| w.join(" "))
}

fn tag() -> impl Strategy<Value = Value> {
    let one = prop_oneof![
        proptest::sample::select(&["red", "green", "blue", "Red"][..])
            .prop_map(|s| Value::Text(s.into())),
        any::<bool>().prop_map(Value::Bool),
    ];
    prop_oneof![
        3 => one.clone(),
        1 => proptest::collection::vec(one, 0..3).prop_map(Value::Array),
    ]
}

fn num() -> impl Strategy<Value = Value> {
    let one = prop_oneof![
        (-6i64..6).prop_map(|i| Value::Integer(i.into())),
        prop_oneof![
            Just(-0.0f64),
            Just(2.5),
            Just(-1.5),
            Just(3.0),
            Just(f64::NAN)
        ]
        .prop_map(Value::Float),
        Just(Value::Integer(u64::MAX.into())),
    ];
    prop_oneof![
        3 => one.clone(),
        1 => proptest::collection::vec(one, 0..3).prop_map(Value::Array),
    ]
}

fn doc() -> impl Strategy<Value = Doc> {
    let body = prop_oneof![
        6 => text(12).prop_map(Value::Text),
        2 => proptest::collection::vec(text(5), 0..3)
            .prop_map(|v| Value::Array(v.into_iter().map(Value::Text).collect())),
        1 => Just(Value::Integer(7.into())),
    ];
    (
        proptest::option::weighted(0.8, text(5)),
        proptest::option::weighted(0.9, body),
        proptest::option::weighted(0.8, tag()),
        proptest::option::weighted(0.8, num()),
        proptest::bool::weighted(0.05),
    )
        .prop_map(|(title, body, tag, num, twice)| {
            let mut fields = Vec::new();
            if let Some(t) = title {
                fields.push((TITLE, Value::Text(t)));
            }
            if let Some(b) = body {
                if twice {
                    fields.push((BODY, b.clone()));
                }
                fields.push((BODY, b));
            }
            if let Some(t) = tag {
                fields.push((TAG, t));
            }
            if let Some(n) = num {
                fields.push((NUM, n));
            }
            Doc { fields }
        })
}

#[derive(Debug, Clone)]
enum Mutation {
    Put(u8, Doc),
    Delete(u8),
}

fn mutation() -> impl Strategy<Value = Mutation> {
    prop_oneof![
        9 => (0u8..40, doc()).prop_map(|(pk, d)| Mutation::Put(pk, d)),
        1 => (0u8..40).prop_map(Mutation::Delete),
    ]
}

fn record(m: &Mutation) -> RecordBody {
    match m {
        Mutation::Put(pk, d) => RecordBody::Put(Put {
            pk: format!("pk-{pk}").into_bytes(),
            vectors: vec![],
            payload_encoding: PayloadEncoding::Cbor,
            payload: encode_payload(&d.fields),
        }),
        Mutation::Delete(pk) => delete(&format!("pk-{pk}")),
    }
}

/// Ingests `batches`, sealing every `seal_every` of them, then derives until idle.
fn corpus(h: &Harness, shard: &Shard, s: &Searcher, batches: &[Vec<Mutation>], seal_every: usize) {
    for (i, b) in batches.iter().enumerate() {
        append(shard, &format!("op-{i}"), b.iter().map(record).collect()).unwrap();
        if (i + 1) % seal_every == 0 {
            seal_now(h, shard);
        }
    }
    seal_now(h, shard);
    let mut d = deriver_for(h, shard, s);
    derive_all(&mut d, shard);
}

fn text_query(text: &str, fields: &[(u16, f64)]) -> TextQuery {
    TextQuery {
        text: text.into(),
        fields: fields
            .iter()
            .map(|&(field_id, boost)| FieldBoost { field_id, boost })
            .collect(),
    }
}

fn keys(hits: &[thoth_engine::search::Hit]) -> Vec<DocKey> {
    hits.iter().map(|h| h.doc_key).collect()
}

fn filter() -> impl Strategy<Value = Filter> {
    let value = prop_oneof![
        proptest::sample::select(&["red", "green", "blue", "Red", "none"][..])
            .prop_map(|s| FilterValue::Text(s.into())),
        any::<bool>().prop_map(FilterValue::Bool),
        (-7i64..7).prop_map(FilterValue::Int),
        prop_oneof![Just(2.5f64), Just(-0.0), Just(3.0), Just(f64::NAN)]
            .prop_map(FilterValue::Float),
    ];
    let number = prop_oneof![
        (-7i64..7).prop_map(Number::Int),
        prop_oneof![
            Just(2.5f64),
            Just(-1.5),
            Just(0.0),
            Just(f64::NAN),
            Just(1e300)
        ]
        .prop_map(Number::Float),
    ];
    let bound = prop_oneof![
        Just(Bound::Unbounded),
        number.clone().prop_map(Bound::Included),
        number.prop_map(Bound::Excluded),
    ];
    let field = prop_oneof![Just(TAG), Just(NUM)];
    let leaf = prop_oneof![
        (field.clone(), value.clone()).prop_map(|(field_id, value)| Filter::Eq { field_id, value }),
        (field.clone(), proptest::collection::vec(value, 0..3))
            .prop_map(|(field_id, values)| Filter::In { field_id, values }),
        (field, bound.clone(), bound).prop_map(|(field_id, lower, upper)| Filter::Range {
            field_id,
            lower,
            upper
        }),
    ];
    leaf.prop_recursive(3, 12, 3, |inner| {
        prop_oneof![
            proptest::collection::vec(inner.clone(), 0..3).prop_map(Filter::And),
            proptest::collection::vec(inner.clone(), 0..3).prop_map(Filter::Or),
            inner.prop_map(|f| Filter::Not(Box::new(f))),
        ]
    })
}

proptest! {
    #![proptest_config(ProptestConfig { cases: 8, ..ProptestConfig::default() })]

    /// Over random corpora with upserts, deletes and merges: block-max WAND returns exactly
    /// what exhaustive scoring returns, bit for bit, and both equal brute-force BM25.
    #[test]
    fn wand_top_k_equals_exhaustive_top_k_and_brute_force_bm25(
        batches in proptest::collection::vec(proptest::collection::vec(mutation(), 1..6), 20..50),
        queries in proptest::collection::vec(
            (text(4), 1usize..12, 0.25f64..4.0, proptest::option::weighted(0.3, filter())), 12),
    ) {
        let h = harness_with(search_config(2));
        let shard = h.open_real();
        let s = searcher(&h, &shard);
        corpus(&h, &shard, &s, &batches, 4);
        for (text, k, boost, f) in queries {
            let tq = text_query(&text, &[(TITLE, boost), (BODY, 1.0)]);
            let q = Query { text: Some(tq.clone()), filter: f.clone(), top_k: k, ..Default::default() };
            let wand = s.search(&shard.search_view(), &q).unwrap();
            let exhaustive = s.search_exhaustive(&shard.search_view(), &q).unwrap();
            prop_assert_eq!(&wand, &exhaustive, "{:?}", q);
            let mut want = bm25_reference(&shard, &h.config, &tq);
            if let Some(f) = &f {
                let allowed = filter_reference(&shard, Some(f));
                want.retain(|(k, _)| allowed.contains(k));
            }
            // Ties at the cut are DocKey order in both; compare the whole list where it fits.
            let all = s.search(&shard.search_view(), &Query { top_k: 10_000, ..q.clone() }).unwrap();
            assert_matches_reference(&all.hits, &want, &format!("{q:?}"));
            prop_assert_eq!(keys(&wand.hits), keys(&all.hits[..k.min(all.hits.len())]));
        }
    }

    /// Filters over random documents equal a brute-force evaluator of the same AST.
    #[test]
    fn filters_equal_a_brute_force_evaluator(
        batches in proptest::collection::vec(proptest::collection::vec(mutation(), 1..6), 20..50),
        filters in proptest::collection::vec(filter(), 24),
    ) {
        let h = harness_with(search_config(3));
        let shard = h.open_real();
        let s = searcher(&h, &shard);
        corpus(&h, &shard, &s, &batches, 5);
        for f in filters {
            let got = s.search(&shard.search_view(), &Query { filter: Some(f.clone()), top_k: 10_000, ..Default::default() }).unwrap();
            prop_assert_eq!(keys(&got.hits), filter_reference(&shard, Some(&f)), "{:?}", f);
            prop_assert!(got.hits.iter().all(|h| h.score == 0.0));
        }
    }
}

fn put_doc(pk: &str, fields: &[(u16, Value)]) -> RecordBody {
    RecordBody::Put(Put {
        pk: pk.into(),
        vectors: vec![],
        payload_encoding: PayloadEncoding::Cbor,
        payload: encode_payload(fields),
    })
}

fn body(t: &str) -> Vec<(u16, Value)> {
    vec![(BODY, Value::Text(t.into()))]
}

fn search_body(s: &Searcher, shard: &Shard, text: &str) -> Vec<DocKey> {
    let q = Query {
        text: Some(text_query(text, &[(BODY, 1.0)])),
        top_k: 100,
        ..Default::default()
    };
    keys(&s.search(&shard.search_view(), &q).unwrap().hits)
}

#[test]
fn merges_keep_every_index_equal_to_the_reference() {
    let h = harness_with(search_config(2));
    let shard = h.open_real();
    let s = searcher(&h, &shard);
    for i in 0..48u64 {
        let words = WORDS[(i as usize) % WORDS.len()];
        let fields = vec![
            (TITLE, Value::Text(format!("{words} title"))),
            (
                BODY,
                Value::Text(format!("{} {words}", WORDS[(i as usize * 7) % WORDS.len()])),
            ),
            (TAG, Value::Text(["red", "blue"][i as usize % 2].into())),
            (NUM, Value::Integer((i as i64 % 9).into())),
        ];
        let mut batch = vec![put_doc(&format!("pk-{}", i % 20), &fields)];
        if i % 9 == 4 {
            batch.push(delete(&format!("pk-{}", (i + 3) % 20)));
        }
        append(&shard, &format!("op-{i}"), batch).unwrap();
        if i % 6 == 5 {
            seal_now(&h, &shard);
        }
    }
    seal_now(&h, &shard);
    let mut d = deriver_for(&h, &shard, &s);
    let steps = derive_all(&mut d, &shard);
    assert!(
        steps
            .iter()
            .any(|s| matches!(s, Step::Merged { dropped, .. } if *dropped > 0)),
        "merges drop dead revisions: {steps:?}"
    );
    let pin = shard.pin();
    assert!(pin.manifest().segments.iter().any(|s| s.tier >= 2));
    drop(pin);
    for text in ["fox", "quick dogs", "running zebra title", "the"] {
        let tq = text_query(text, &[(TITLE, 2.0), (BODY, 1.0)]);
        let got = s
            .search(
                &shard.search_view(),
                &Query {
                    text: Some(tq.clone()),
                    top_k: 1000,
                    ..Default::default()
                },
            )
            .unwrap();
        assert_matches_reference(&got.hits, &bm25_reference(&shard, &h.config, &tq), text);
    }
    for f in [
        Filter::Eq {
            field_id: TAG,
            value: FilterValue::Text("red".into()),
        },
        Filter::Range {
            field_id: NUM,
            lower: Bound::Included(Number::Int(2)),
            upper: Bound::Excluded(Number::Float(6.5)),
        },
        Filter::Not(Box::new(Filter::In {
            field_id: NUM,
            values: vec![FilterValue::Int(1), FilterValue::Float(3.0)],
        })),
    ] {
        let got = s
            .search(
                &shard.search_view(),
                &Query {
                    filter: Some(f.clone()),
                    top_k: 1000,
                    ..Default::default()
                },
            )
            .unwrap();
        assert_eq!(keys(&got.hits), filter_reference(&shard, Some(&f)), "{f:?}");
    }
}

#[test]
fn upserts_and_deletes_are_honored_before_and_after_the_indexes_catch_up() {
    let h = harness_with(search_config(2));
    let shard = h.open_real();
    let s = searcher(&h, &shard);
    let mut d = deriver_for(&h, &shard, &s);
    let first = append(
        &shard,
        "a",
        vec![
            put_doc("pk-a", &body("red fox")),
            put_doc("pk-b", &body("old fox")),
        ],
    )
    .unwrap();
    seal_now(&h, &shard);
    derive_all(&mut d, &shard);
    let fox_a = DocKey {
        origin_shard_id: IDENTITY.shard_id,
        put_seq: first.first_seq + 1,
    };
    assert_eq!(search_body(&s, &shard, "fox").len(), 2);
    // Upsert pk-a and delete pk-b: committed but not indexed yet.
    let second = append(
        &shard,
        "b",
        vec![put_doc("pk-a", &body("blue whale")), delete("pk-b")],
    )
    .unwrap();
    let fox_q = Query {
        text: Some(text_query("fox", &[(BODY, 1.0)])),
        top_k: 10,
        ..Default::default()
    };
    // Snapshot: the pinned generation has not consumed the upsert and the delete yet.
    let r = s.search(&shard.search_view(), &fox_q).unwrap();
    assert_eq!(r.hits.len(), 2, "{r:?}");
    assert_eq!(r.freshness.visibility_seq, first.last_seq);
    // LatestExclusions: the PK snapshot already names neither.
    let r = s.search(&shard.search_view_latest(), &fox_q).unwrap();
    assert!(
        r.hits.is_empty(),
        "superseded and deleted Revisions are excluded: {r:?}"
    );
    assert_eq!(r.freshness.indexed_seq, first.last_seq);
    assert_eq!(r.freshness.committed_seq, second.last_seq);
    // The delete excludes pk-b at once; pk-a's upsert waits for the Segments: its new
    // Revision is unindexed, so its old one still shows rather than the key dropping out.
    settle(&shard);
    assert_eq!(
        keys(&s.search(&shard.search_view(), &fox_q).unwrap().hits),
        [fox_a]
    );
    assert!(
        search_body(&s, &shard, "whale").is_empty(),
        "the unindexed tail is not searched"
    );
    seal_now(&h, &shard);
    derive_all(&mut d, &shard);
    let whale = DocKey {
        origin_shard_id: IDENTITY.shard_id,
        put_seq: second.first_seq + 1,
    };
    assert_eq!(search_body(&s, &shard, "whale"), [whale]);
    assert!(search_body(&s, &shard, "fox").is_empty());
    assert_ne!(whale, fox_a);
    let r = s
        .search(
            &shard.search_view(),
            &Query {
                top_k: 10,
                ..Default::default()
            },
        )
        .unwrap();
    assert_eq!(
        keys(&r.hits),
        [whale],
        "a match-all query sees live Revisions only"
    );
    assert_eq!(r.freshness.indexed_seq, second.last_seq);
    assert_eq!(r.freshness.manifest_id, shard.pin().manifest().manifest_id);
}

/// ds2.22: A0 (indexed), A1 (sealed, not indexed) and A2 (active log) are upserts of pk-a,
/// and the PK directory and the visibility worker have both consumed A2. A1's exclusion waits
/// for the Segments to cover A2, so once they cover A1 it is the Revision search shows.
/// Compaction must keep it for the Deriver until then, or the key drops out of search.
#[test]
fn compaction_keeps_a_superseded_put_the_segments_still_show_until_they_cover_its_successor() {
    let h = harness_with(search_config(64));
    let shard = h.open_real();
    let s = searcher(&h, &shard);
    let mut d = deriver_for(&h, &shard, &s);
    append(&shard, "a0", vec![put_doc("pk-a", &body("red fox"))]).unwrap();
    seal_now(&h, &shard);
    derive_all(&mut d, &shard);
    let a1 = append(&shard, "a1", vec![put_doc("pk-a", &body("old fox"))]).unwrap();
    seal_now(&h, &shard);
    let pack = shard.packs().last().unwrap().clone();
    assert!(pack.first_seq <= a1.first_seq && a1.last_seq <= pack.last_seq);
    append(&shard, "a2", vec![put_doc("pk-a", &body("blue whale"))]).unwrap();
    seal_now(&h, &shard);
    shard.flush_pk_directory().unwrap();
    settle(&shard);
    shard.compact_packs(&[pack.pack_id]).unwrap();
    // One step builds the next Pack: the Segments cover A1, not A2.
    d.step().unwrap();
    settle(&shard);
    assert_eq!(shard.pin().manifest().segment_coverage(), pack.last_seq);
    let a1 = DocKey {
        origin_shard_id: IDENTITY.shard_id,
        put_seq: a1.first_seq + 1,
    };
    assert_eq!(
        search_body(&s, &shard, "fox"),
        [a1],
        "A2 is unindexed, so A1 shows rather than the key dropping out"
    );
    seal_now(&h, &shard);
    derive_all(&mut d, &shard);
    assert!(search_body(&s, &shard, "fox").is_empty());
    assert_eq!(search_body(&s, &shard, "whale").len(), 1);
    // Covered now: a compaction drops A1, and search is unchanged.
    shard.flush_pk_directory().unwrap();
    let pack = shard
        .packs()
        .into_iter()
        .find(|p| p.first_seq <= a1.put_seq && a1.put_seq <= p.last_seq)
        .unwrap();
    match shard.compact_packs(&[pack.pack_id]).unwrap() {
        thoth_engine::log::CompactionOutcome::Compacted(r) => assert_eq!(r.dead_puts, 1, "{r:?}"),
        other => panic!("{other:?}"),
    }
    assert!(search_body(&s, &shard, "fox").is_empty());
    assert_eq!(search_body(&s, &shard, "whale").len(), 1);
}

#[test]
fn multi_field_scores_sum_per_field_bm25_with_boosts() {
    let h = harness_with(search_config(64));
    let shard = h.open_real();
    let s = searcher(&h, &shard);
    let docs = [
        vec![
            (TITLE, Value::Text("fox".into())),
            (BODY, Value::Text("lazy dog".into())),
        ],
        vec![
            (TITLE, Value::Text("dog".into())),
            (BODY, Value::Text("quick fox fox".into())),
        ],
        vec![(BODY, Value::Text("fox".into()))],
    ];
    let batch: Vec<RecordBody> = docs
        .iter()
        .enumerate()
        .map(|(i, f)| put_doc(&format!("pk-{i}"), f))
        .collect();
    append(&shard, "a", batch).unwrap();
    seal_now(&h, &shard);
    derive_all(&mut deriver_for(&h, &shard, &s), &shard);
    for boosts in [[1.0, 1.0], [10.0, 1.0], [0.1, 3.0]] {
        let tq = text_query("foxes dog", &[(TITLE, boosts[0]), (BODY, boosts[1])]);
        let got = s
            .search(
                &shard.search_view(),
                &Query {
                    text: Some(tq.clone()),
                    top_k: 10,
                    ..Default::default()
                },
            )
            .unwrap();
        let want = bm25_reference(&shard, &h.config, &tq);
        assert_eq!(want.len(), 3);
        assert_matches_reference(&got.hits, &want, &format!("{boosts:?}"));
    }
    // A boost scales its field's share linearly.
    let one = |b: f64| {
        s.search(
            &shard.search_view(),
            &Query {
                text: Some(text_query("fox", &[(TITLE, b)])),
                top_k: 1,
                ..Default::default()
            },
        )
        .unwrap()
        .hits[0]
            .score
    };
    assert!((one(3.0) - 3.0 * one(1.0)).abs() < 1e-12);
}

#[test]
fn queries_are_validated_and_unready_definitions_are_reported() {
    let h = harness_with(search_config(64));
    let shard = h.open_real();
    let s = searcher(&h, &shard);
    append(&shard, "a", vec![put_doc("pk", &body("fox"))]).unwrap();
    seal_now(&h, &shard);
    derive_all(&mut deriver_for(&h, &shard, &s), &shard);
    let q = |text: Option<TextQuery>, filter: Option<Filter>, top_k| Query {
        text,
        filter,
        top_k,
        vector: None,
        rescore: None,
        active: None,
    };
    for (what, query) in [
        ("top_k", q(None, None, 10_001)),
        ("no fields", q(Some(text_query("fox", &[])), None, 1)),
        (
            "zero boost",
            q(Some(text_query("fox", &[(BODY, 0.0)])), None, 1),
        ),
        (
            "NaN boost",
            q(Some(text_query("fox", &[(BODY, f64::NAN)])), None, 1),
        ),
        (
            "field twice",
            q(
                Some(text_query("fox", &[(BODY, 1.0), (BODY, 2.0)])),
                None,
                1,
            ),
        ),
    ] {
        assert!(
            matches!(
                s.search(&shard.search_view(), &query),
                Err(SearchError::InvalidQuery(_))
            ),
            "{what}"
        );
    }
    assert!(matches!(
        s.search(
            &shard.search_view(),
            &q(Some(text_query("fox", &[(TAG, 1.0)])), None, 1)
        ),
        Err(SearchError::NotIndexed { field_id: TAG, .. })
    ));
    let eq = Filter::Eq {
        field_id: BODY,
        value: FilterValue::Bool(true),
    };
    assert!(matches!(
        s.search(
            &shard.search_view(),
            &q(None, Some(Filter::Not(Box::new(eq))), 1)
        ),
        Err(SearchError::NotIndexed { field_id: BODY, .. })
    ));
    assert!(s
        .search(
            &shard.search_view(),
            &q(Some(text_query("fox", &[(BODY, 1.0)])), None, 0)
        )
        .unwrap()
        .hits
        .is_empty());
    // Only stop words: nothing to score.
    assert!(search_body(&s, &shard, "the and of").is_empty());
    // A definition registered after the Segment was built is not ready until backfilled.
    let mut defs = definitions();
    defs.push(IndexDefinition::text(9, AnalyzerConfig::default()));
    let later = Searcher::new(&shard, defs, &h.config).unwrap();
    assert!(matches!(
        later.search(
            &shard.search_view(),
            &q(Some(text_query("fox", &[(9, 1.0)])), None, 1)
        ),
        Err(SearchError::IndexNotReady { field_id: 9, .. })
    ));
    assert!(Searcher::new(
        &shard,
        vec![IndexDefinition::filter(1), IndexDefinition::filter(1)],
        &h.config
    )
    .is_err());
}

#[test]
fn the_analyzer_configuration_is_part_of_the_definition_identity() {
    let english = IndexDefinition::text(1, AnalyzerConfig::default());
    let unstemmed = IndexDefinition::text(
        1,
        AnalyzerConfig {
            stemmer: None,
            ..Default::default()
        },
    );
    let mut reordered = AnalyzerConfig::default();
    reordered.stop_words = reordered.stop_words.into_iter().rev().collect();
    assert_ne!(english.definition_id(), unstemmed.definition_id());
    assert_ne!(
        english.definition_id(),
        IndexDefinition::text(2, AnalyzerConfig::default()).definition_id()
    );
    assert_ne!(
        english.definition_id(),
        IndexDefinition::filter(1).definition_id()
    );
    let no_stop_words = AnalyzerConfig {
        stop_words: Default::default(),
        ..Default::default()
    };
    let other_stop_words = AnalyzerConfig {
        stop_words: ["the".to_string()].into(),
        ..Default::default()
    };
    let case_kept = AnalyzerConfig {
        lowercase: false,
        ..Default::default()
    };
    for (what, a) in [
        ("no stop words", no_stop_words),
        ("other stop words", other_stop_words),
        ("case kept", case_kept),
    ] {
        assert_ne!(
            english.definition_id(),
            IndexDefinition::text(1, a).definition_id(),
            "{what}"
        );
    }
    assert_eq!(
        english.definition_id(),
        IndexDefinition::text(1, reordered).definition_id()
    );
}

/// The first index file of `kind`'s definition on the first Segment.
fn index_file(
    shard: &Shard,
    h: &Harness,
    definition: &IndexDefinition,
    suffix: &str,
) -> std::path::PathBuf {
    let pin = shard.pin();
    let seg = &pin.manifest().segments[0];
    let id = definition.definition_id();
    let i = seg.indexes.iter().find(|i| i.definition_id == id).unwrap();
    h.root
        .join(i.files.iter().find(|f| f.ends_with(suffix)).unwrap())
}

#[test]
fn corrupt_truncated_and_misplaced_index_files_are_refused_on_read() {
    let h = harness_with(search_config(64));
    let shard = h.open_real();
    let s = searcher(&h, &shard);
    let docs: Vec<RecordBody> = (0..30)
        .map(|i| {
            put_doc(
                &format!("pk-{i}"),
                &[
                    (BODY, Value::Text(format!("fox {}", WORDS[i % WORDS.len()]))),
                    (TAG, Value::Text("red".into())),
                    (NUM, Value::Integer((i as i64).into())),
                ],
            )
        })
        .collect();
    append(&shard, "a", docs).unwrap();
    seal_now(&h, &shard);
    append(&shard, "b", vec![put_doc("pk-x", &body("fox"))]).unwrap();
    seal_now(&h, &shard);
    derive_all(&mut deriver_for(&h, &shard, &s), &shard);
    // Each query reads every piece of its file: every term's page and every postings block
    // (exhaustively), the one bitmap, every numeric block.
    let text_q = Query {
        text: Some(text_query(&WORDS.join(" "), &[(BODY, 1.0)])),
        top_k: 5,
        ..Default::default()
    };
    let eq_q = Query {
        filter: Some(Filter::Eq {
            field_id: TAG,
            value: FilterValue::Text("red".into()),
        }),
        top_k: 5,
        ..Default::default()
    };
    let num_q = Query {
        filter: Some(Filter::Range {
            field_id: NUM,
            lower: Bound::Unbounded,
            upper: Bound::Unbounded,
        }),
        top_k: 5,
        ..Default::default()
    };
    let defs = definitions();
    let cases: [(&IndexDefinition, &str, &Query); 3] = [
        (&defs[1], "-bm25", &text_q),
        (&defs[2], "-eq", &eq_q),
        (&defs[3], "-num", &num_q),
    ];
    let refused = |q: &Query, what: &str| {
        // Cached parts were verified when read: drop them so the damaged file is read again.
        shard.release_caches();
        let e = searcher(&h, &shard)
            .search_exhaustive(&shard.search_view(), q)
            .unwrap_err();
        assert!(matches!(e, SearchError::Corrupt { .. }), "{what}: {e}");
    };
    for (def, suffix, q) in cases {
        let want = searcher(&h, &shard)
            .search_exhaustive(&shard.search_view(), q)
            .unwrap();
        assert!(!want.hits.is_empty());
        let path = index_file(&shard, &h, def, suffix);
        let good = std::fs::read(&path).unwrap();
        for at in 0..good.len() {
            let mut bytes = good.clone();
            bytes[at] ^= 0x40;
            std::fs::write(&path, &bytes).unwrap();
            refused(q, &format!("{suffix} byte {at}"));
        }
        std::fs::write(&path, &good[..good.len() - 7]).unwrap();
        refused(q, &format!("{suffix} truncated"));
        // Another Segment's file of the same definition, whole and valid, in its place.
        let pin = shard.pin();
        let other = &pin.manifest().segments[1];
        let id = def.definition_id();
        let theirs = other
            .indexes
            .iter()
            .find(|i| i.definition_id == id)
            .unwrap();
        std::fs::copy(
            h.root
                .join(theirs.files.iter().find(|f| f.ends_with(suffix)).unwrap()),
            &path,
        )
        .unwrap();
        refused(q, &format!("{suffix} misplaced"));
        // The same Segment's file of another field's definition of the same kind.
        let other_field = match suffix {
            "-bm25" => Some(&defs[0]),
            "-eq" => Some(&defs[3]),
            _ => Some(&defs[2]),
        };
        if let Some(other) = other_field {
            std::fs::copy(index_file(&shard, &h, other, suffix), &path).unwrap();
            refused(q, &format!("{suffix} of another field"));
        }
        std::fs::write(&path, &good).unwrap();
        shard.release_caches();
        assert_eq!(
            searcher(&h, &shard)
                .search_exhaustive(&shard.search_view(), q)
                .unwrap(),
            want
        );
    }
}

#[test]
fn an_exhausted_index_build_pool_backs_off_and_building_resumes_once_it_has_room() {
    let h = harness_with(search_config(64));
    let shard = h.open_real();
    let s = searcher(&h, &shard);
    append(&shard, "a", vec![put_doc("pk", &body("fox"))]).unwrap();
    seal_now(&h, &shard);
    let pool = IndexBuildPool::new(&h.config);
    let held = pool
        .try_reserve(
            h.config.memory.index_build_worker_bytes * h.config.memory.index_build_workers as u64,
        )
        .unwrap();
    let mut d =
        thoth_engine::derived::Deriver::new(&shard, pool, s.builders(), h.config.clone()).unwrap();
    assert_eq!(d.step().unwrap(), Step::BackedOff);
    assert!(search_body(&s, &shard, "fox").is_empty());
    drop(held);
    derive_all(&mut d, &shard);
    assert_eq!(search_body(&s, &shard, "fox").len(), 1);
}

/// Every index file of the Shard's Segments, by name.
fn index_files(h: &Harness, shard: &Shard) -> std::collections::BTreeMap<String, Vec<u8>> {
    let pin = shard.pin();
    pin.manifest()
        .segments
        .iter()
        .flat_map(|s| s.indexes.iter().flat_map(|i| i.files.iter()))
        .map(|f| (f.clone(), std::fs::read(h.root.join(f)).unwrap()))
        .collect()
}

#[test]
fn builds_beyond_their_memory_spill_runs_and_write_the_files_an_unspilled_build_writes() {
    let mut tiny = search_config(2);
    // The worker keeps two chunks and 27 blocks (its own three and six fed batches of four);
    // each of the four definitions gets a quarter of the 16 KiB left, so it spills every few
    // dozen documents.
    tiny.projection.chunk_bytes =
        (tiny.memory.index_build_worker_bytes - 27 * tiny.pack.block_target_max_bytes - 16384) / 2;
    tiny.validate().unwrap();
    let ingest = |h: &Harness, shard: &Shard| {
        for i in 0..60u64 {
            let fields = [
                (TITLE, Value::Text(WORDS[i as usize % WORDS.len()].into())),
                (
                    BODY,
                    Value::Text(format!(
                        "{} w{i} {} fox",
                        WORDS[(i as usize * 7) % WORDS.len()],
                        WORDS[(i as usize * 3) % WORDS.len()]
                    )),
                ),
                (TAG, Value::Text(format!("t{}", i % 9))),
                (NUM, Value::Integer((i as i64 % 17 - 8).into())),
            ];
            let mut batch = vec![put_doc(&format!("pk-{}", i % 23), &fields)];
            if i % 11 == 6 {
                batch.push(delete(&format!("pk-{}", (i + 5) % 23)));
            }
            append(shard, &format!("op-{i}"), batch).unwrap();
            if i % 15 == 14 {
                seal_now(h, shard);
            }
        }
    };
    let mut runs = Vec::new();
    let mut files = Vec::new();
    for config in [search_config(2), tiny] {
        let h = harness_with(config);
        let telemetry = Telemetry::new();
        let shard = h.open_real();
        let s = telemetry.in_scope(|| searcher(&h, &shard));
        ingest(&h, &shard);
        let steps = derive_all(&mut deriver_for(&h, &shard, &s), &shard);
        assert!(steps.iter().any(|s| matches!(s, Step::Merged { .. })));
        let snap = telemetry.snapshot();
        runs.push(
            snap.counter(thoth_engine::search::metric_names::INDEX_SPILL_RUNS, &[])
                .unwrap(),
        );
        let peak = snap
            .gauge(
                thoth_engine::search::metric_names::INDEX_BUILD_PEAK_BYTES,
                &[],
            )
            .unwrap();
        // The largest share a step gives: a merge's, which holds no Projection chunk.
        let share = (h.config.memory.index_build_worker_bytes
            - 27 * h.config.pack.block_target_max_bytes)
            / 4;
        assert!(
            peak > 0.0 && peak <= share as f64,
            "peak {peak} of a {share}-byte share"
        );
        files.push(index_files(&h, &shard));
        for name in std::fs::read_dir(h.root.join("indexes")).unwrap() {
            let name = name.unwrap().file_name().into_string().unwrap();
            assert!(!name.ends_with(".tmp"), "{name} left behind");
        }
        let tq = text_query("fox quick w7 dogs", &[(TITLE, 2.0), (BODY, 1.0)]);
        let f = Filter::And(vec![
            Filter::Not(Box::new(Filter::Eq {
                field_id: TAG,
                value: FilterValue::Text("t3".into()),
            })),
            Filter::Range {
                field_id: NUM,
                lower: Bound::Included(Number::Int(-4)),
                upper: Bound::Unbounded,
            },
        ]);
        let got = s
            .search(
                &shard.search_view(),
                &Query {
                    text: Some(tq.clone()),
                    filter: Some(f.clone()),
                    top_k: 1000,
                    vector: None,
                    rescore: None,
                    active: None,
                },
            )
            .unwrap();
        let mut want = bm25_reference(&shard, &h.config, &tq);
        let allowed = filter_reference(&shard, Some(&f));
        want.retain(|(k, _)| allowed.contains(k));
        assert!(!want.is_empty());
        assert_matches_reference(&got.hits, &want, "spilled");
    }
    assert_eq!(runs[0], 0, "the default memory holds these Segments");
    assert!(runs[1] > 5, "the tiny share spills: {} runs", runs[1]);
    assert_eq!(
        files[0], files[1],
        "spilling changes no byte of any index file"
    );
}

/// The definitions fed on threads of their own write the files inline builds write, whatever
/// the batches the reading thread hands them: one Put each through a rendezvous, one Put each
/// one queued, the default batches, or each Pack's Puts in one (thoth-ng-0q4). With 4 cores the
/// two text definitions each get a thread beside the step's; the vector lists are fed inline.
/// Merges of the definitions' files write the files a rebuild from the Packs writes over the
/// same Rowset, overwritten and deleted keys dropped (thoth-ng-7nx).
#[test]
fn index_files_are_the_same_whatever_the_threads_and_batches_that_feed_the_builds() {
    use thoth_engine::derived::SegmentIndexBuilder;
    use thoth_engine::vector::VectorIndex;
    let mut files = Vec::new();
    for (cores, fed, rebuild_merges) in [
        (1, None, false),
        (4, Some((0, 0)), false),
        (4, Some((0, 1)), false),
        (4, None, false),
        (4, Some((usize::MAX, 2)), false),
        (1, None, true),
        (4, None, true),
    ] {
        let mut c = search_config(2);
        // One Pack a step, so the cores go to the definitions (R5): one share free, the test
        // holds the other.
        c.memory.index_build_workers = 2;
        c.cpu.max_indexing_cores = cores;
        c.vector.ivf_list_count = 4;
        c.vector.max_ivf_lists = 4;
        c.vector.nprobe = 4;
        c.vector.training_sample_vectors = 64;
        c.validate().unwrap();
        let h = harness_with(c);
        let shard = h.open_real();
        let s = searcher(&h, &shard);
        let index = VectorIndex::open(&shard, vector_def(), &h.config).unwrap();
        let mut builders = s.builders();
        builders.push(Arc::new(index.clone()) as Arc<dyn SegmentIndexBuilder>);
        let pool = IndexBuildPool::new(&h.config);
        let _held = (pool.try_reserve(h.config.memory.index_build_worker_bytes)).unwrap();
        let mut d =
            thoth_engine::derived::Deriver::new(&shard, pool, builders, h.config.clone()).unwrap();
        if let Some((bytes, queue)) = fed {
            d.set_fed_batches(bytes, queue);
        }
        d.set_rebuild_merges(rebuild_merges);
        let mut steps = Vec::new();
        // Four Packs of 150 Puts, a few default batches each, over 97 keys, and a delete every
        // seventh batch: merges drop what the visibility generation excludes.
        for i in 0..60u64 {
            let mut batch: Vec<RecordBody> = (0..10)
                .map(|j| {
                    let d = i * 10 + j;
                    let RecordBody::Put(mut p) = put_doc(
                        &format!("pk-{}", d % 97),
                        &[
                            (TITLE, Value::Text(WORDS[d as usize % WORDS.len()].into())),
                            (
                                BODY,
                                Value::Text(format!(
                                    "{} w{d} {}",
                                    WORDS[(d as usize * 7) % WORDS.len()],
                                    WORDS[(d as usize * 3) % WORDS.len()]
                                )),
                            ),
                            (TAG, Value::Text(format!("t{}", d % 9))),
                            (NUM, Value::Integer((d as i64 % 17 - 8).into())),
                        ],
                    ) else {
                        unreachable!()
                    };
                    let v = [(d % 13) as f32, (d % 5) as f32, 1.0, -(d as f32) / 50.0];
                    p.vectors = vec![thoth_format::InlineVector::f32(DENSE, v.to_vec())];
                    RecordBody::Put(p)
                })
                .collect();
            if i % 7 == 3 {
                batch.push(delete(&format!("pk-{}", (i * 5) % 97)));
            }
            append(&shard, &format!("op-{i}"), batch).unwrap();
            if i % 15 == 14 {
                seal_now(&h, &shard);
            }
            // A Codebook trained on the first Segment, so the later builds and merges list.
            if i == 14 {
                settle(&shard);
                steps.extend(derive_all(&mut d, &shard));
                let cb = index
                    .train(&shard, &IndexBuildPool::new(&h.config))
                    .unwrap();
                index.install(&shard, cb).unwrap();
            }
        }
        settle(&shard);
        steps.extend(derive_all(&mut d, &shard));
        assert!(
            steps
                .iter()
                .any(|s| matches!(s, Step::Merged { dropped, .. } if *dropped > 0)),
            "{steps:?}"
        );
        files.push(index_files(&h, &shard));
    }
    assert!(files[0].keys().any(|f| f.ends_with(".lists")));
    for (i, f) in files.iter().enumerate().skip(1) {
        assert!(f == &files[0], "run {i} wrote different index files");
    }
}

#[test]
fn the_lexicon_cache_stays_within_its_pool_and_reports_it() {
    let mut c = search_config(64);
    c.memory.lexicon_cache_bytes = 8 * 1024;
    let h = harness_with(c);
    let telemetry = Telemetry::new();
    // The Engine's lexicon cache reports to the recorder its open saw.
    let shard = telemetry.in_scope(|| h.open_real());
    let s = searcher(&h, &shard);
    let docs: Vec<RecordBody> = (0..200)
        .map(|i| put_doc(&format!("pk-{i}"), &body(&format!("t{i} t{} fox", i * 7))))
        .collect();
    append(&shard, "a", docs).unwrap();
    seal_now(&h, &shard);
    derive_all(&mut deriver_for(&h, &shard, &s), &shard);
    for i in 0..200 {
        // Document i holds t{i} and t{7i}.
        let want = 1 + usize::from(i % 7 == 0 && i != 0);
        assert_eq!(
            search_body(&s, &shard, &format!("t{i}")).len(),
            want,
            "t{i}"
        );
        let bytes = telemetry
            .snapshot()
            .pool_bytes(thoth_engine::config::Pool::LexiconCache)
            .unwrap();
        assert!(bytes > 0 && bytes <= 8 * 1024, "{bytes}");
    }
}

#[test]
fn searches_run_concurrently_with_builds_merges_and_gc() {
    fn send_sync<T: Send + Sync>(_: &T) {}
    let h = harness_with(search_config(2));
    let shard = h.open_real();
    let s = searcher(&h, &shard);
    send_sync(&s);
    let worker =
        thoth_engine::derived::DerivedWorker::start(deriver_for(&h, &shard, &s), &h.config);
    let stop = std::sync::atomic::AtomicBool::new(false);
    let fox = Query {
        text: Some(text_query("fox dog", &[(TITLE, 1.5), (BODY, 1.0)])),
        filter: Some(Filter::Not(Box::new(Filter::Eq {
            field_id: TAG,
            value: FilterValue::Text("blue".into()),
        }))),
        top_k: 5,
        vector: None,
        rescore: None,
        active: None,
    };
    std::thread::scope(|scope| {
        let reader = scope.spawn(|| {
            let mut runs = 0;
            while !stop.load(std::sync::atomic::Ordering::Relaxed) {
                let r = s.search(&shard.search_view(), &fox).unwrap();
                assert!(r.freshness.indexed_seq <= r.freshness.committed_seq);
                if runs % 8 == 0 {
                    shard.gc().unwrap();
                }
                runs += 1;
            }
            runs
        });
        for i in 0..24u64 {
            let fields = [
                (TITLE, Value::Text(WORDS[i as usize % WORDS.len()].into())),
                (
                    BODY,
                    Value::Text(format!("fox {}", WORDS[(i as usize * 5) % WORDS.len()])),
                ),
                (TAG, Value::Text(["red", "blue"][i as usize % 2].into())),
            ];
            append(
                &shard,
                &format!("op-{i}"),
                vec![put_doc(&format!("pk-{}", i % 13), &fields)],
            )
            .unwrap();
            if i % 6 == 5 {
                seal_now(&h, &shard);
            }
        }
        let committed = shard.committed_seq();
        eventually("the indexes catch up and merge", || {
            let pin = shard.pin();
            pin.manifest().segment_coverage() == committed && pin.manifest().segments.len() <= 2
        });
        stop.store(true, std::sync::atomic::Ordering::Relaxed);
        assert!(reader.join().unwrap() > 0);
    });
    drop(worker);
    // No visibility worker ran: the merges dropped nothing, and the search excludes the dead
    // Revisions once the generation catches up.
    settle(&shard);
    let mut want = bm25_reference(&shard, &h.config, fox.text.as_ref().unwrap());
    let allowed = filter_reference(&shard, fox.filter.as_ref());
    want.retain(|(k, _)| allowed.contains(k));
    let all = s
        .search(
            &shard.search_view(),
            &Query {
                top_k: 100,
                ..fox.clone()
            },
        )
        .unwrap();
    assert_matches_reference(&all.hits, &want, "after the catch-up");
}

#[test]
fn search_over_packs_compaction_emptied_of_dead_puts_returns_live_revisions_only() {
    let h = harness_with(search_config(64));
    let shard = h.open_real();
    let s = searcher(&h, &shard);
    let mut d = deriver_for(&h, &shard, &s);
    let mut last = Vec::new();
    for round in 0..3 {
        let batch: Vec<RecordBody> = (0..8)
            .map(|i| put_doc(&format!("pk-{i}"), &body(&format!("fox round{round}"))))
            .collect();
        let ack = append(&shard, &format!("op-{round}"), batch).unwrap();
        last = (1..=8)
            .map(|i| DocKey {
                origin_shard_id: IDENTITY.shard_id,
                put_seq: ack.first_seq + i,
            })
            .collect();
        seal_now(&h, &shard);
    }
    derive_all(&mut d, &shard);
    assert_eq!(search_body(&s, &shard, "fox"), last);
    shard.flush_pk_directory().unwrap();
    let inputs: Vec<u64> = shard.packs().iter().map(|p| p.pack_id).collect();
    let outcome = shard.compact_packs(&inputs).unwrap();
    assert!(
        matches!(&outcome, thoth_engine::log::CompactionOutcome::Compacted(r) if r.dead_puts == 16),
        "{outcome:?}"
    );
    // The tier-0 Segments still index the dead Puts, whose records are gone.
    assert_eq!(search_body(&s, &shard, "fox"), last);
    assert_eq!(search_body(&s, &shard, "round0"), Vec::<DocKey>::new());
    let all = s
        .search(
            &shard.search_view(),
            &Query {
                top_k: 100,
                ..Default::default()
            },
        )
        .unwrap();
    assert_eq!(keys(&all.hits), last);
}

#[test]
fn a_search_on_an_old_view_does_not_see_later_deletes() {
    let h = harness_with(search_config(64));
    let shard = h.open_real();
    let s = searcher(&h, &shard);
    append(
        &shard,
        "a",
        vec![put_doc("pk-a", &body("fox")), put_doc("pk-b", &body("fox"))],
    )
    .unwrap();
    seal_now(&h, &shard);
    derive_all(&mut deriver_for(&h, &shard, &s), &shard);
    let fox = Query {
        text: Some(text_query("fox", &[(BODY, 1.0)])),
        top_k: 10,
        ..Default::default()
    };
    let old = shard.search_view();
    append(&shard, "b", vec![delete("pk-a")]).unwrap();
    assert_eq!(
        s.search(&old, &fox).unwrap().hits.len(),
        2,
        "the old view's snapshot"
    );
    assert_eq!(s.search(&shard.search_view(), &fox).unwrap().hits.len(), 2);
    assert_eq!(
        s.search(&shard.search_view_latest(), &fox)
            .unwrap()
            .hits
            .len(),
        1
    );
    seal_now(&h, &shard);
    derive_all(&mut deriver_for(&h, &shard, &s), &shard);
    assert_eq!(s.search(&shard.search_view(), &fox).unwrap().hits.len(), 1);
    assert_eq!(
        s.search(&old, &fox).unwrap().hits.len(),
        2,
        "still the old view's"
    );
    let filter_only = Query {
        top_k: 10,
        ..Default::default()
    };
    assert_eq!(s.search(&old, &filter_only).unwrap().hits.len(), 2);
}

/// Records the memory each build is given.
struct MemoryProbe(u64, std::sync::Mutex<Vec<u64>>);

impl thoth_engine::derived::SegmentIndexBuilder for MemoryProbe {
    fn definition_id(&self) -> u64 {
        self.0
    }

    fn begin(
        &self,
        segment: &thoth_engine::derived::SegmentBuild,
    ) -> Result<
        Box<dyn thoth_engine::derived::SegmentIndexBuild>,
        thoth_engine::derived::IndexBuildError,
    > {
        self.1.lock().unwrap().push(segment.memory_bytes);
        Ok(Box::new(Nothing))
    }
}

struct Nothing;

impl thoth_engine::derived::SegmentIndexBuild for Nothing {
    fn add(
        &mut self,
        _: u32,
        _: DocKey,
        _: &Put,
    ) -> Result<(), thoth_engine::derived::IndexBuildError> {
        Ok(())
    }

    fn finish(
        self: Box<Self>,
        _: &mut thoth_engine::derived::IndexOutput<'_>,
    ) -> Result<(), thoth_engine::derived::IndexBuildError> {
        Ok(())
    }
}

#[test]
fn each_definition_gets_an_equal_share_of_the_build_memory() {
    let mut given = Vec::new();
    for n in [1u64, 2, 4] {
        let h = harness_with(search_config(64));
        let shard = h.open_real();
        append(&shard, "a", vec![put_doc("pk", &body("fox"))]).unwrap();
        seal_now(&h, &shard);
        let probes: Vec<Arc<MemoryProbe>> = (0..n)
            .map(|i| Arc::new(MemoryProbe(100 + i, Default::default())))
            .collect();
        let builders = probes
            .iter()
            .map(|p| Arc::clone(p) as Arc<dyn thoth_engine::derived::SegmentIndexBuilder>)
            .collect();
        let mut d = thoth_engine::derived::Deriver::new(
            &shard,
            IndexBuildPool::new(&h.config),
            builders,
            h.config.clone(),
        )
        .unwrap();
        derive_all(&mut d, &shard);
        let shares: Vec<u64> = probes.iter().map(|p| p.1.lock().unwrap()[0]).collect();
        assert!(shares.iter().all(|&m| m == shares[0]), "{shares:?}");
        given.push(shares[0]);
    }
    assert!(given[0] > 0);
    assert_eq!(given[1], given[0] / 2);
    assert_eq!(given[2], given[0] / 4);
}

#[test]
fn long_text_tags_match_exactly() {
    let h = harness_with(search_config(64));
    let shard = h.open_real();
    let s = searcher(&h, &shard);
    let a254 = "a".repeat(254);
    let a255 = "a".repeat(255);
    let b300 = "b".repeat(300);
    let c300 = format!("{}c", "b".repeat(299));
    let docs: Vec<_> = [&a254, &a255, &b300, &c300]
        .iter()
        .enumerate()
        .map(|(i, t)| put_doc(&format!("pk-{i}"), &[(TAG, Value::Text((*t).clone()))]))
        .collect();
    append(&shard, "a", docs).unwrap();
    seal_now(&h, &shard);
    derive_all(&mut deriver_for(&h, &shard, &s), &shard);
    for t in [&a254, &a255, &b300, &c300] {
        let f = Filter::Eq {
            field_id: TAG,
            value: FilterValue::Text(t.clone()),
        };
        let got = s
            .search(
                &shard.search_view(),
                &Query {
                    filter: Some(f.clone()),
                    top_k: 10,
                    ..Default::default()
                },
            )
            .unwrap();
        assert_eq!(got.hits.len(), 1, "len {}", t.len());
        assert_eq!(keys(&got.hits), filter_reference(&shard, Some(&f)));
    }
}

#[test]
fn ties_across_segments_keep_the_lowest_doc_key() {
    let h = harness_with(search_config(64));
    let shard = h.open_real();
    let s = searcher(&h, &shard);
    for i in 0..3 {
        append(
            &shard,
            &format!("op-{i}"),
            vec![put_doc(&format!("pk-{i}"), &body("fox"))],
        )
        .unwrap();
        seal_now(&h, &shard);
    }
    derive_all(&mut deriver_for(&h, &shard, &s), &shard);
    assert!(shard.pin().manifest().segments.len() >= 3);
    let q = |k| Query {
        text: Some(text_query("fox", &[(BODY, 1.0)])),
        top_k: k,
        ..Default::default()
    };
    let all = keys(&s.search(&shard.search_view(), &q(10)).unwrap().hits);
    assert_eq!(all.len(), 3);
    assert!(
        all.windows(2).all(|w| w[0] < w[1]),
        "equal scores rank by DocKey"
    );
    for k in 1..=2 {
        let view = shard.search_view();
        assert_eq!(
            keys(&s.search(&view, &q(k)).unwrap().hits),
            all[..k],
            "k={k}"
        );
        assert_eq!(
            keys(&s.search_exhaustive(&view, &q(k)).unwrap().hits),
            all[..k]
        );
    }
}

#[test]
fn filters_beyond_the_depth_and_leaf_limits_are_refused() {
    let h = harness_with(search_config(64));
    let shard = h.open_real();
    let s = searcher(&h, &shard);
    let leaf = || Filter::Eq {
        field_id: TAG,
        value: FilterValue::Bool(true),
    };
    let mut deep = leaf();
    for _ in 0..100_000 {
        deep = Filter::Not(Box::new(deep));
    }
    let q = Query {
        filter: Some(deep),
        top_k: 1,
        ..Default::default()
    };
    assert!(matches!(
        s.search(&shard.search_view(), &q),
        Err(SearchError::InvalidQuery(_))
    ));
    // Dropping a 100k-deep tree recurses as deep: leak it instead.
    std::mem::forget(q);
    let max = h.config.text_index.max_filter_leaves as usize;
    for (n, ok) in [(max, true), (max + 1, false)] {
        let q = Query {
            filter: Some(Filter::Or((0..n).map(|_| leaf()).collect())),
            top_k: 1,
            ..Default::default()
        };
        let r = s.search(&shard.search_view(), &q);
        assert_eq!(r.is_ok(), ok, "{n} leaves: {r:?}");
    }
    let mut at_limit = leaf();
    for _ in 1..h.config.text_index.max_filter_depth {
        at_limit = Filter::Not(Box::new(at_limit));
    }
    let q = Query {
        filter: Some(at_limit),
        top_k: 1,
        ..Default::default()
    };
    assert!(s.search(&shard.search_view(), &q).is_ok());
}

#[test]
fn a_finish_with_more_runs_than_one_pass_can_read_merges_them_in_passes_to_the_same_files() {
    // Blocks, lexicon pages and numeric blocks big enough that a term's skip table and the
    // writers' directories stay small beside a tiny share; a term is in at most 160 documents.
    let config = || {
        let mut c = search_config(64);
        c.text_index.postings_block_docs = 16;
        c.text_index.lexicon_page_bytes = 256;
        c.text_index.numeric_block_entries = 128;
        c
    };
    let mut tiny = config();
    // 16 KiB per definition: runs spill at 8 KiB, and the text build's 320 runs need more read
    // pieces (at least 64 B each) than the share holds, which failed its step: groups of runs
    // merge first. (At 512 B, the share of the test this replaces, a text build fails adding
    // its first documents, one Put's analysis batch beside half the share, before any merge.)
    tiny.projection.chunk_bytes =
        (tiny.memory.index_build_worker_bytes - 27 * tiny.pack.block_target_max_bytes - 65536) / 2;
    tiny.validate().unwrap();
    let mut files = Vec::new();
    let mut passes = Vec::new();
    for (config, share) in [(config(), None), (tiny, Some(16384.0))] {
        let h = harness_with(config);
        let telemetry = Telemetry::new();
        let shard = h.open_real();
        let s = telemetry.in_scope(|| searcher(&h, &shard));
        let docs: Vec<RecordBody> = (0..8000)
            .map(|i| {
                let fields = [
                    (BODY, Value::Text(format!("w{} v{}", i % 50, i % 101))),
                    (TAG, Value::Text(format!("t{}", i % 97))),
                    (NUM, Value::Integer((i as i64 * 7919 % 1000).into())),
                ];
                put_doc(&format!("pk-{i}"), &fields)
            })
            .collect();
        append(&shard, "a", docs).unwrap();
        seal_now(&h, &shard);
        derive_all(&mut deriver_for(&h, &shard, &s), &shard);
        let snap = telemetry.snapshot();
        let peak = snap
            .gauge(
                thoth_engine::search::metric_names::INDEX_BUILD_PEAK_BYTES,
                &[],
            )
            .unwrap();
        if let Some(share) = share {
            assert!(peak <= share, "peak {peak} of a {share}-byte share");
        }
        passes.push(
            snap.counter(thoth_engine::search::metric_names::INDEX_MERGE_PASSES, &[])
                .unwrap(),
        );
        files.push(index_files(&h, &shard));
        for name in std::fs::read_dir(h.root.join("indexes")).unwrap() {
            let name = name.unwrap().file_name().into_string().unwrap();
            assert!(!name.ends_with(".tmp"), "{name} left behind");
        }
        let tq = text_query("w7 v48", &[(BODY, 1.0)]);
        let f = Filter::And(vec![
            Filter::Not(Box::new(Filter::Eq {
                field_id: TAG,
                value: FilterValue::Text("t3".into()),
            })),
            Filter::Range {
                field_id: NUM,
                lower: Bound::Included(Number::Int(100)),
                upper: Bound::Unbounded,
            },
        ]);
        let q = Query {
            text: Some(tq.clone()),
            filter: Some(f.clone()),
            top_k: 1000,
            ..Default::default()
        };
        let got = s.search(&shard.search_view(), &q).unwrap();
        let mut want = bm25_reference(&shard, &h.config, &tq);
        let allowed = filter_reference(&shard, Some(&f));
        want.retain(|(k, _)| allowed.contains(k));
        assert!(!want.is_empty());
        assert_matches_reference(&got.hits, &want, "passes");
    }
    assert_eq!(passes[0], 0, "the default memory merges in one pass");
    assert!(passes[1] > 0, "the tiny share merges in passes");
    assert!(!files[0].is_empty());
    assert_eq!(
        files[0], files[1],
        "passes change no byte of any index file"
    );
}

#[test]
fn hybrid_results_are_rrf_over_the_clauses_lists_from_one_view() {
    use thoth_engine::search::VectorQuery;
    use thoth_engine::vector::{VectorDefinition, VectorIndex};
    use thoth_format::{InlineVector, Metric};
    let h = harness_with(search_config(64));
    let shard = h.open_real();
    let s = searcher(&h, &shard);
    let docs: Vec<RecordBody> = (0..40u32)
        .map(|i| {
            RecordBody::Put(Put {
                pk: format!("pk-{i}").into_bytes(),
                vectors: vec![InlineVector::f32(
                    DENSE,
                    vec![i as f32, (i % 7) as f32, 1.0, -(i as f32) / 3.0],
                )],
                payload_encoding: PayloadEncoding::Cbor,
                payload: encode_payload(&[
                    (
                        BODY,
                        Value::Text(format!("fox {}", WORDS[i as usize % WORDS.len()])),
                    ),
                    (TAG, Value::Text(["red", "blue"][i as usize % 2].into())),
                ]),
            })
        })
        .collect();
    append(&shard, "a", docs).unwrap();
    seal_now(&h, &shard);
    derive_all(&mut deriver_for(&h, &shard, &s), &shard);
    let def = VectorDefinition {
        definition_id: 77,
        field_id: DENSE,
        dims: 4,
        metric: Metric::L2,
    };
    // No Codebook yet: every Segment is searched exactly.
    let index = VectorIndex::open(&shard, def, &h.config).unwrap();
    let probe = vec![12.0, 5.0, 1.0, -4.0];
    let red = Filter::Eq {
        field_id: TAG,
        value: FilterValue::Text("red".into()),
    };
    for filter in [None, Some(red)] {
        let view = shard.search_view();
        let k = 8;
        let text = Query {
            text: Some(text_query("fox dogs quick", &[(BODY, 1.0)])),
            filter: filter.clone(),
            top_k: k,
            ..Default::default()
        };
        let bm25 = keys(&s.search(&view, &text).unwrap().hits);
        let allowed = filter_reference(&shard, filter.as_ref());
        // The vector clause ranks the nearest k among the filter's matches (ds2.34).
        let nearest: Vec<DocKey> = index
            .search(&view, &probe, 40)
            .unwrap()
            .hits
            .into_iter()
            .map(|(key, _)| key)
            .filter(|key| allowed.contains(key))
            .take(k)
            .collect();
        let want = thoth_engine::hybrid::rrf(&[&bm25, &nearest], h.config.search.rrf_k, k);
        let hybrid = Query {
            vector: Some(VectorQuery {
                index: index.clone(),
                vector: probe.clone(),
                nprobe: None,
            }),
            ..text.clone()
        };
        let got = s.search(&view, &hybrid).unwrap();
        let got: Vec<(DocKey, f64)> = got.hits.iter().map(|h| (h.doc_key, h.score)).collect();
        assert_eq!(got, want, "filter {filter:?}");
        assert!(!bm25.is_empty() && !nearest.is_empty());
        // The vector clause alone is RRF over its one list.
        let alone = Query {
            text: None,
            ..hybrid.clone()
        };
        let got = keys(&s.search(&view, &alone).unwrap().hits);
        assert_eq!(got, nearest);
    }
}

fn vector_doc(i: u32, v: [f32; 4], text: &str, tag: &str) -> RecordBody {
    RecordBody::Put(Put {
        pk: format!("pk-{i}").into_bytes(),
        vectors: vec![thoth_format::InlineVector::f32(DENSE, v.to_vec())],
        payload_encoding: PayloadEncoding::Cbor,
        payload: encode_payload(&[
            (BODY, Value::Text(text.into())),
            (TAG, Value::Text(tag.into())),
        ]),
    })
}

fn vector_def() -> thoth_engine::vector::VectorDefinition {
    thoth_engine::vector::VectorDefinition {
        definition_id: 77,
        field_id: DENSE,
        dims: 4,
        metric: thoth_format::Metric::L2,
    }
}

fn vector_query(index: &thoth_engine::vector::VectorIndex, v: Vec<f32>, k: usize) -> Query {
    Query {
        vector: Some(thoth_engine::search::VectorQuery {
            index: index.clone(),
            vector: v,
            nprobe: None,
        }),
        top_k: k,
        ..Default::default()
    }
}

#[test]
fn a_vector_index_of_another_shard_is_refused() {
    use thoth_engine::vector::{VectorError, VectorIndex};
    let build = |h: &Harness, shard: &Shard, base: f32| {
        let s = searcher(h, shard);
        let docs: Vec<_> = (0..20u32)
            .map(|i| vector_doc(i, [base + i as f32, 0.0, 0.0, 0.0], "fox", "red"))
            .collect();
        append(shard, "a", docs).unwrap();
        seal_now(h, shard);
        derive_all(&mut deriver_for(h, shard, &s), shard);
        s
    };
    let ha = harness_with(search_config(64));
    let a = ha.open_real();
    let sa = build(&ha, &a, 0.0);
    // Another Shard with the same identity: only the Shard itself tells them apart.
    let hb = harness_with(search_config(64));
    let b = hb.open_real();
    build(&hb, &b, 1000.0);
    let index_b = VectorIndex::open(&b, vector_def(), &hb.config).unwrap();
    assert!(matches!(
        index_b.search(&a.search_view(), &[0.0; 4], 3),
        Err(VectorError::BadQuery(_))
    ));
    let r = sa.search(&a.search_view(), &vector_query(&index_b, vec![0.0; 4], 5));
    assert!(r.is_err(), "{r:?}");
    let index_a = VectorIndex::open(&a, vector_def(), &ha.config).unwrap();
    assert_eq!(
        index_a
            .search(&a.search_view(), &[0.0; 4], 3)
            .unwrap()
            .hits
            .len(),
        3
    );
    // A view of another Shard is refused by the Searcher too.
    assert!(matches!(
        sa.search(
            &b.search_view(),
            &Query {
                top_k: 1,
                ..Default::default()
            }
        ),
        Err(SearchError::InvalidQuery(_))
    ));
    // A vector clause of the wrong dimensions is refused even when nothing is asked for.
    for k in [0, 5] {
        assert!(matches!(
            sa.search(&a.search_view(), &vector_query(&index_a, vec![1.0; 3], k)),
            Err(SearchError::InvalidQuery(_))
        ));
    }
    assert!(matches!(
        sa.search(
            &a.search_view(),
            &vector_query(&index_a, vec![f32::NAN; 4], 0)
        ),
        Err(SearchError::InvalidQuery(_))
    ));
}

#[test]
fn a_definition_id_is_pinned_for_the_default_english_analyzer() {
    // Any change to what the hash covers, ANALYZER_VERSION included, changes this value.
    assert_eq!(
        IndexDefinition::text(1, AnalyzerConfig::default()).definition_id(),
        GOLDEN_DEFINITION_ID
    );
    // Same number of stop words, one different.
    let mut swapped = AnalyzerConfig::default();
    swapped.stop_words.remove("the");
    swapped.stop_words.insert("zzz".into());
    assert_eq!(
        swapped.stop_words.len(),
        AnalyzerConfig::default().stop_words.len()
    );
    assert_ne!(
        IndexDefinition::text(1, swapped).definition_id(),
        GOLDEN_DEFINITION_ID
    );
}

const GOLDEN_DEFINITION_ID: u64 = 6_211_449_241_953_352_902;

#[test]
fn hybrid_over_several_segments_with_dead_revisions_is_rrf_of_live_lists() {
    use thoth_engine::vector::VectorIndex;
    let h = harness_with(search_config(64));
    let shard = h.open_real();
    let s = searcher(&h, &shard);
    let mut d = deriver_for(&h, &shard, &s);
    for round in 0..3u32 {
        let mut batch: Vec<RecordBody> = (0..12u32)
            .map(|i| {
                let v = [(i + round) as f32, round as f32, 0.0, 1.0];
                vector_doc(
                    i,
                    v,
                    &format!("fox r{round} {}", WORDS[i as usize % 5]),
                    "red",
                )
            })
            .collect();
        batch.push(delete(&format!("pk-{}", round * 4)));
        append(&shard, &format!("op-{round}"), batch).unwrap();
        seal_now(&h, &shard);
        derive_all(&mut d, &shard);
    }
    assert!(shard.pin().manifest().segments.len() >= 3);
    let index = VectorIndex::open(&shard, vector_def(), &h.config).unwrap();
    let view = shard.search_view();
    let k = 10;
    let text = Query {
        text: Some(text_query("fox quick r1", &[(BODY, 1.0)])),
        top_k: k,
        ..Default::default()
    };
    let bm25 = keys(&s.search(&view, &text).unwrap().hits);
    let nearest: Vec<DocKey> = index
        .search(&view, &[3.0, 1.0, 0.0, 1.0], k)
        .unwrap()
        .hits
        .into_iter()
        .map(|(key, _)| key)
        .collect();
    let want = thoth_engine::hybrid::rrf(&[&bm25, &nearest], h.config.search.rrf_k, k);
    let hybrid = Query {
        text: text.text.clone(),
        ..vector_query(&index, vec![3.0, 1.0, 0.0, 1.0], k)
    };
    let got: Vec<(DocKey, f64)> = s
        .search(&view, &hybrid)
        .unwrap()
        .hits
        .iter()
        .map(|h| (h.doc_key, h.score))
        .collect();
    assert_eq!(got, want);
    let live = filter_reference(&shard, None);
    assert!(
        got.iter().all(|(key, _)| live.contains(key)),
        "only live Revisions"
    );
    assert!(!bm25.is_empty() && nearest.len() == k);
}

#[test]
fn text_counters_report_blocks_decoded_of_blocks_held_and_documents_scored() {
    use thoth_engine::search::metric_names::{TEXT_BLOCKS, TEXT_BLOCKS_DECODED, TEXT_DOCS_SCORED};
    let h = harness_with(search_config(64));
    let shard = h.open_real();
    let s = searcher(&h, &shard);
    // 300 documents hold "fox"; every 50th also holds "zebra", thrice.
    let docs = (0..300)
        .map(|i| {
            let t = if i % 50 == 0 {
                "fox zebra zebra zebra"
            } else {
                "fox"
            };
            put_doc(&format!("pk-{i}"), &body(t))
        })
        .collect();
    append(&shard, "a", docs).unwrap();
    seal_now(&h, &shard);
    derive_all(&mut deriver_for(&h, &shard, &s), &shard);
    let q = Query {
        text: Some(text_query("fox zebra", &[(BODY, 1.0)])),
        top_k: 1,
        ..Default::default()
    };
    let run = |exhaustive: bool| {
        let t = Telemetry::new();
        t.in_scope(|| match exhaustive {
            true => s.search_exhaustive(&shard.search_view(), &q),
            false => s.search(&shard.search_view(), &q),
        })
        .unwrap();
        let snap = t.snapshot();
        let c = |name| snap.counter(name, &[]).unwrap();
        (c(TEXT_BLOCKS), c(TEXT_BLOCKS_DECODED), c(TEXT_DOCS_SCORED))
    };
    // Blocks of 3: at least 100 of "fox" and 2 of "zebra", however the Segments split them.
    let (blocks, decoded, scored) = run(true);
    assert!(blocks >= 102, "{blocks}");
    assert_eq!((decoded, scored), (blocks, 300));
    // Pruned, only the blocks around the "zebra" documents can beat the first one's score.
    let (pruned_blocks, decoded, scored) = run(false);
    assert_eq!(pruned_blocks, blocks);
    assert!(decoded * 4 < blocks && scored < 30, "{decoded} {scored}");
}

/// The Shards of one search pruning their text clauses against one [`TextBound`]
/// (thoth-ng-s2ev.3) merge to the windows they merge to apart, text alone and hybrid (the
/// Server's merge: text by score then DocKey, cut at the window, fused by RRF), ties at the
/// window's last score across Shards included; and a Shard searched after one holding the best
/// hits scores fewer documents.
#[test]
fn shards_sharing_a_text_bound_merge_to_the_same_windows() {
    use thoth_engine::fs::RealFs;
    use thoth_engine::log::ShardIdentity;
    use thoth_engine::search::metric_names::TEXT_DOCS_SCORED;
    use thoth_engine::search::{ClauseLists, TextBound};
    use thoth_engine::vector::VectorIndex;
    struct Of {
        _h: Harness,
        shard: Shard,
        s: Searcher,
        index: VectorIndex,
    }
    // Shard `shard_id` of one Collection, holding `text(i)` for i in 0..n.
    let open = |shard_id: u32, n: u32, text: &dyn Fn(u32) -> String| {
        let h = harness_with(search_config(64));
        let identity = ShardIdentity {
            shard_id,
            ..IDENTITY
        };
        let shard = Shard::open(
            Arc::new(RealFs),
            &h.root,
            identity,
            h.config.clone(),
            h.clock.clone(),
        )
        .unwrap();
        let s = searcher(&h, &shard);
        let docs = (0..n)
            .map(|i| vector_doc(i, [i as f32, shard_id as f32, 0.0, 1.0], &text(i), "red"))
            .collect();
        append(&shard, "a", docs).unwrap();
        seal_now(&h, &shard);
        derive_all(&mut deriver_for(&h, &shard, &s), &shard);
        let index = VectorIndex::open(&shard, vector_def(), &h.config).unwrap();
        Of {
            _h: h,
            shard,
            s,
            index,
        }
    };
    // Each Shard's lists in turn, through `bound`, with the text clause's documents scored.
    let search = |shards: &[&Of], q: &dyn Fn(&Of) -> Query, bound: Option<&TextBound>| {
        let t = Telemetry::new();
        let mut scored = Vec::new();
        let lists: Vec<ClauseLists> = (shards.iter())
            .map(|o| {
                let before = t.snapshot().counter(TEXT_DOCS_SCORED, &[]).unwrap_or(0);
                let l = t.in_scope(|| o.s.search_clauses(&o.shard.search_view(), &q(o), bound));
                let after = t.snapshot().counter(TEXT_DOCS_SCORED, &[]).unwrap_or(0);
                scored.push(after - before);
                l.unwrap()
            })
            .collect();
        (lists, scored)
    };
    let merge = |lists: &[ClauseLists], k: usize, rrf_k: u32| {
        let mut text: Vec<(DocKey, f64)> = (lists.iter())
            .flat_map(|l| l.text.iter().flatten().copied())
            .collect();
        text.sort_by(|a, b| b.1.total_cmp(&a.1).then(a.0.cmp(&b.0)));
        text.truncate(k);
        let mut vector: Vec<(DocKey, f32)> = (lists.iter())
            .flat_map(|l| l.vector.iter().flatten().copied())
            .collect();
        vector.sort_by(|a, b| a.1.total_cmp(&b.1).then(a.0.cmp(&b.0)));
        vector.truncate(k);
        let t: Vec<DocKey> = text.iter().map(|h| h.0).collect();
        let v: Vec<DocKey> = vector.iter().map(|h| h.0).collect();
        let fused = (!v.is_empty()).then(|| thoth_engine::hybrid::rrf(&[&t, &v], rrf_k, k));
        (text, fused)
    };
    // 1. The best hits on one Shard: every 10th document of shard 9 holds "zebra" thrice in
    // few words, shard 4's rare "zebra"s sit among many words.
    let best = open(9, 300, &|i| match i % 10 {
        0 => "fox zebra zebra zebra".into(),
        _ => "fox fox dog".into(),
    });
    let rest = open(4, 300, &|i| match i % 50 {
        0 => format!("fox zebra {}", WORDS[..13].join(" ")),
        _ => ["fox", "fox dog", "fox fox", "dog fox the quick"][i as usize % 4].into(),
    });
    let rrf_k = best._h.config.search.rrf_k;
    for k in [1, 5, 40] {
        let text = |_: &Of| Query {
            text: Some(text_query("fox zebra", &[(BODY, 1.0)])),
            top_k: k,
            ..Default::default()
        };
        let hybrid = |o: &Of| Query {
            text: text(o).text,
            ..vector_query(&o.index, vec![150.0, 6.0, 0.0, 1.0], k)
        };
        for q in [&text as &dyn Fn(&Of) -> Query, &hybrid] {
            let (apart, apart_scored) = search(&[&best, &rest], q, None);
            let bound = TextBound::new();
            let (together, together_scored) = search(&[&best, &rest], q, Some(&bound));
            let want = merge(&apart, k, rrf_k);
            assert_eq!(merge(&together, k, rrf_k), want, "k={k}");
            assert_eq!(want.0.len(), k);
            if k < 30 {
                // The window is shard 9's: shard 4 prunes what it would have scored.
                assert!(want.0.iter().all(|h| h.0.origin_shard_id == 9));
                assert_eq!(apart_scored[0], together_scored[0]);
                assert!(
                    together_scored[1] * 4 < apart_scored[1],
                    "{together_scored:?} {apart_scored:?}"
                );
            }
        }
    }
    // 2. Ties across Shards: the same documents on two Shards score the same. Searched
    // second, shard 4's tie the bound shard 9 set and win by DocKey: 10 of each score.
    let same = |i: u32| ["fox", "fox dog", "fox fox"][i as usize % 3].to_string();
    let (high, low) = (open(9, 30, &same), open(4, 30, &same));
    for k in [1, 3, 10] {
        let q = |_: &Of| Query {
            text: Some(text_query("fox", &[(BODY, 1.0)])),
            top_k: k,
            ..Default::default()
        };
        let (apart, _) = search(&[&high, &low], &q, None);
        let bound = TextBound::new();
        let (together, _) = search(&[&high, &low], &q, Some(&bound));
        let want = merge(&apart, k, rrf_k);
        assert_eq!(merge(&together, k, rrf_k), want, "k={k}");
        assert!(want.0.iter().all(|h| h.0.origin_shard_id == 4), "k={k}");
        let last = want.0[k - 1].1;
        assert!(apart[0].text.as_ref().unwrap().iter().any(|h| h.1 == last));
    }
}

/// A term in every document, split into impact tiers (ADR-0014): pruned searches equal
/// exhaustive ones bit for bit and brute-force BM25, alone, with a rarer term and in a long
/// question of tiered terms, top k cut inside a tier and across them, with deletes and upserts
/// of its strongest documents before and after they are indexed, a filter, several Segments
/// and merges; and a top k from the strongest tier decodes a fraction of the term's blocks.
#[test]
fn tiered_postings_keep_pruned_searches_exact() {
    use thoth_engine::search::metric_names::{TEXT_BLOCKS, TEXT_BLOCKS_DECODED};
    for fan_in in [2, 64] {
        let h = harness_with(search_config(fan_in));
        let shard = h.open_real();
        let s = searcher(&h, &shard);
        let doc = |i: usize| {
            let tf = [1, 1, 1, 2, 1, 1, 3, 1, 1, 1, 5][i % 11];
            let mut words = vec!["fox"; tf];
            let filler: Vec<String> = (0..(i * 13) % 17).map(|j| format!("w{j}")).collect();
            words.extend(filler.iter().map(String::as_str));
            if i.is_multiple_of(37) {
                words.push("zebra");
            }
            let tag = Value::Text(["red", "blue"][i % 2].into());
            put_doc(
                &format!("pk-{i}"),
                &[(BODY, Value::Text(words.join(" "))), (TAG, tag)],
            )
        };
        for b in 0..6 {
            append(
                &shard,
                &format!("op-{b}"),
                (b * 100..b * 100 + 100).map(doc).collect(),
            )
            .unwrap();
            seal_now(&h, &shard);
        }
        let mut d = deriver_for(&h, &shard, &s);
        derive_all(&mut d, &shard);
        // Brute force counts what the Segments index; before they catch up only exhaustive search.
        let check = |what: &str, reference: bool| {
            for (text, k, filter) in [
                ("fox", 1, false),
                ("fox", 5, false),
                ("fox", 40, false),
                ("fox", 40, true),
                ("fox zebra", 5, false),
                ("fox zebra", 3, true),
                // Long questions: many tiered clauses, most of them non-essential.
                ("fox w1 w4 w9 w12 w15 zebra", 5, false),
                ("fox w1 w4 w9 w12 w15 zebra", 40, true),
            ] {
                let tq = text_query(text, &[(BODY, 1.0)]);
                let f = filter.then(|| Filter::Eq {
                    field_id: TAG,
                    value: FilterValue::Text("red".into()),
                });
                let q = Query {
                    text: Some(tq.clone()),
                    filter: f.clone(),
                    top_k: k,
                    ..Default::default()
                };
                let view = shard.search_view();
                let pruned = s.search(&view, &q).unwrap();
                assert_eq!(
                    pruned,
                    s.search_exhaustive(&view, &q).unwrap(),
                    "{what} {q:?}"
                );
                if !reference {
                    continue;
                }
                let mut want = bm25_reference(&shard, &h.config, &tq);
                if let Some(f) = &f {
                    let allowed = filter_reference(&shard, Some(f));
                    want.retain(|(k, _)| allowed.contains(k));
                }
                want.truncate(k);
                assert_matches_reference(&pruned.hits, &want, &format!("{what} {q:?}"));
            }
        };
        check("indexed", true);
        // The strongest documents (tf 5) go: some deleted, some made weak, unindexed yet.
        let changed: Vec<RecordBody> = (0..600)
            .filter(|i| i % 11 == 10)
            .map(|i| match i % 2 {
                0 => delete(&format!("pk-{i}")),
                _ => put_doc(&format!("pk-{i}"), &body("fox w1 w2 w3 w4 w5 w6 w7 w8")),
            })
            .collect();
        append(&shard, "op-changed", changed).unwrap();
        check("changed, unindexed", false);
        seal_now(&h, &shard);
        derive_all(&mut d, &shard);
        check("changed, indexed", true);
        let q = Query {
            text: Some(text_query("fox", &[(BODY, 1.0)])),
            top_k: 3,
            ..Default::default()
        };
        let t = Telemetry::new();
        t.in_scope(|| s.search(&shard.search_view(), &q)).unwrap();
        let snap = t.snapshot();
        let (blocks, decoded) = (
            snap.counter(TEXT_BLOCKS, &[]).unwrap(),
            snap.counter(TEXT_BLOCKS_DECODED, &[]).unwrap(),
        );
        assert!(
            blocks >= 200 && decoded * 2 < blocks,
            "fan-in {fan_in}: {decoded} of {blocks}"
        );
    }
}

/// Segments of thousands of ordinals, so MaxScore's term-at-a-time windows (ADR-0014) grow past
/// a thousand and straddle block ends: long questions of tiered terms (one of more than 64
/// clauses), alone and with a filter, top k from 1 to 100, equal exhaustive search bit for bit
/// and brute-force BM25,
/// before and after deletes and upserts, in several Segments and merged.
#[test]
fn windows_keep_long_questions_exact() {
    let mix = |i: usize, j: usize| (i * 2_654_435_761 + j * 40_503) % 1009;
    let doc = |i: usize, salt: usize| {
        let mut words = Vec::new();
        for j in 0..20 {
            // Term j in about 1 in j + 1 documents, up to 3 times.
            if mix(i + salt, j) * (j + 1) < 1009 {
                words.extend(std::iter::repeat_n(format!("t{j}"), 1 + mix(i, j + 7) % 3));
            }
        }
        words.extend((0..mix(i, 99) % 9).map(|f| format!("f{f}")));
        let tag = Value::Text(["red", "blue"][mix(i, 50) % 2].into());
        put_doc(
            &format!("pk-{i}"),
            &[(BODY, Value::Text(words.join(" "))), (TAG, tag)],
        )
    };
    for fan_in in [2, 64] {
        let h = harness_with(search_config(fan_in));
        let shard = h.open_real();
        let s = searcher(&h, &shard);
        for (b, range) in [0..2600, 2600..4000, 4000..5000].into_iter().enumerate() {
            append(
                &shard,
                &format!("op-{b}"),
                range.map(|i| doc(i, 0)).collect(),
            )
            .unwrap();
            seal_now(&h, &shard);
        }
        let mut d = deriver_for(&h, &shard, &s);
        derive_all(&mut d, &shard);
        // More than 64 clauses: t0 and t1 share a bit of the window's per-document mask.
        let wide = format!(
            "t0 {} t1 t2 t3 t4 t5",
            (1..64)
                .map(|x| format!("x{x}"))
                .collect::<Vec<_>>()
                .join(" ")
        );
        let check = |what: &str, reference: bool| {
            for text in [
                "t0 t1 t2 t3 t4 t5 t6 t7 t8 t9 t10 t11 t12 t13 t14 t15 t16",
                "t19 t17 t15 t13 t11 t9 t7 t5 t3 t1 t0",
                "t0 t1 t2 t3",
                &wide,
            ] {
                for (k, filter) in [
                    (1, false),
                    (10, false),
                    (10, true),
                    (100, false),
                    (100, true),
                ] {
                    let tq = text_query(text, &[(BODY, 1.0)]);
                    let f = filter.then(|| Filter::Eq {
                        field_id: TAG,
                        value: FilterValue::Text("red".into()),
                    });
                    let q = Query {
                        text: Some(tq.clone()),
                        filter: f.clone(),
                        top_k: k,
                        ..Default::default()
                    };
                    let view = shard.search_view();
                    let pruned = s.search(&view, &q).unwrap();
                    let exhaustive = s.search_exhaustive(&view, &q).unwrap();
                    assert_eq!(pruned, exhaustive, "{what} fan-in {fan_in} {q:?}");
                    if !reference {
                        continue;
                    }
                    let mut want = bm25_reference(&shard, &h.config, &tq);
                    if let Some(f) = &f {
                        let allowed = filter_reference(&shard, Some(f));
                        want.retain(|(k, _)| allowed.contains(k));
                    }
                    want.truncate(k);
                    assert_matches_reference(&pruned.hits, &want, &format!("{what} {q:?}"));
                }
            }
        };
        check("indexed", true);
        let pin = shard.pin();
        let largest = pin.manifest().rowsets.iter().map(|r| r.doc_keys).max();
        assert!(largest >= Some(2600), "{largest:?}");
        drop(pin);
        // Every 7th document goes, every 5th takes other terms: unindexed, then indexed.
        let changed: Vec<RecordBody> = (0..5000)
            .filter_map(|i| match (i % 7, i % 5) {
                (0, _) => Some(delete(&format!("pk-{i}"))),
                (_, 0) => Some(doc(i, 1)),
                _ => None,
            })
            .collect();
        append(&shard, "op-changed", changed).unwrap();
        check("changed, unindexed", false);
        seal_now(&h, &shard);
        derive_all(&mut d, &shard);
        check("changed, indexed", true);
    }
}

/// The text clause's shares (its Segments, and ordinal ranges of the large ones, scored on the
/// caller and the free rerank readers against one shared threshold) give the hits one thread
/// gives, bit for bit, ties by DocKey: many Segments, two split into ranges, with deletes,
/// filtered and not, with 1, 4 and 16 searching cores, equal to exhaustive search and
/// brute-force BM25, and counting each Segment's blocks once.
#[test]
fn text_shares_over_the_readers_keep_searches_exact() {
    use thoth_engine::search::metric_names::TEXT_BLOCKS;
    let mut h = harness_with(search_config(64));
    // Few lengths and term frequencies: many documents tie.
    let doc = |i: usize| {
        let mut words = vec!["fox"; 1 + i % 3];
        words.extend(std::iter::repeat_n("quick", (i % 7) / 3));
        if i.is_multiple_of(5) {
            words.push("zebra");
        }
        words.extend(std::iter::repeat_n("w", i % 4));
        let tag = Value::Text(["red", "blue"][(i / 3) % 2].into());
        put_doc(
            &format!("pk-{i}"),
            &[(BODY, Value::Text(words.join(" "))), (TAG, tag)],
        )
    };
    {
        let shard = h.open_real();
        let s = searcher(&h, &shard);
        // Segments of 9,000 and 7,000 documents, split into ranges at any core count (each
        // range shares its Segment's skip tables, thoth-ng-o1qu.5), 12 small between them, then
        // a third of the large ones deleted.
        append(&shard, "op-big", (0..9000).map(doc).collect()).unwrap();
        seal_now(&h, &shard);
        for b in 0..12 {
            let from = 9000 + b * 60;
            append(
                &shard,
                &format!("op-{b}"),
                (from..from + 60).map(doc).collect(),
            )
            .unwrap();
            seal_now(&h, &shard);
        }
        append(&shard, "op-big-2", (9720..16720).map(doc).collect()).unwrap();
        seal_now(&h, &shard);
        let gone = (0..9000).chain(9720..16720).filter(|i| i % 3 == 1);
        let gone = gone.map(|i| delete(&format!("pk-{i}"))).collect();
        append(&shard, "op-deletes", gone).unwrap();
        seal_now(&h, &shard);
        derive_all(&mut deriver_for(&h, &shard, &s), &shard);
        assert!(shard.pin().manifest().segments.len() >= 14);
    }
    let mut first: Option<(Vec<Vec<thoth_engine::search::Hit>>, u64)> = None;
    for cores in [1, 4, 16] {
        h.config.cpu.max_searching_cores = cores;
        h.config.cpu.rerank_readers = cores;
        let shard = h.open_real();
        let s = searcher(&h, &shard);
        let view = shard.search_view();
        let mut all = Vec::new();
        for (text, k, filter) in [
            ("fox", 1, false),
            ("fox", 25, false),
            ("fox", 25, true),
            ("fox quick", 10, false),
            ("fox quick zebra w", 50, false),
            ("fox quick zebra w", 50, true),
            ("zebra quick", 200, true),
        ] {
            let tq = text_query(text, &[(BODY, 1.0)]);
            let f = filter.then(|| Filter::Eq {
                field_id: TAG,
                value: FilterValue::Text("red".into()),
            });
            let q = Query {
                text: Some(tq.clone()),
                filter: f.clone(),
                top_k: k,
                ..Default::default()
            };
            let at = format!("{cores} cores {q:?}");
            let pruned = s.search(&view, &q).unwrap();
            assert_eq!(pruned, s.search_exhaustive(&view, &q).unwrap(), "{at}");
            assert!(
                pruned.hits.windows(2).all(|w| w[0].score > w[1].score
                    || (w[0].score == w[1].score && w[0].doc_key < w[1].doc_key)),
                "{at}: ties by DocKey"
            );
            let mut want = bm25_reference(&shard, &h.config, &tq);
            if let Some(f) = &f {
                let allowed = filter_reference(&shard, Some(f));
                want.retain(|(k, _)| allowed.contains(k));
            }
            want.truncate(k);
            assert_matches_reference(&pruned.hits, &want, &at);
            all.push(pruned.hits);
        }
        let t = Telemetry::new();
        let q = Query {
            text: Some(text_query("fox", &[(BODY, 1.0)])),
            top_k: 5,
            ..Default::default()
        };
        t.in_scope(|| s.search(&view, &q)).unwrap();
        let blocks = t.snapshot().counter(TEXT_BLOCKS, &[]).unwrap();
        match &first {
            None => first = Some((all, blocks)),
            Some(f) => assert_eq!(*f, (all, blocks), "{cores} cores vs 1"),
        }
    }
}

/// One Shard of 40 documents with text, a tag and a 4-dim vector, every Segment searched
/// exactly (no Codebook), and its four query shapes: BM25, filter alone, vector alone, and
/// hybrid under a filter.
fn query_shapes() -> (Harness, Shard, Searcher, Vec<Query>) {
    use thoth_engine::vector::VectorIndex;
    let h = harness_with(search_config(64));
    let shard = h.open_real();
    let s = searcher(&h, &shard);
    let docs = (0..40u32)
        .map(|i| {
            let v = [i as f32, (i % 7) as f32, 1.0, -(i as f32) / 3.0];
            let text = format!("fox {}", WORDS[i as usize % WORDS.len()]);
            vector_doc(i, v, &text, ["red", "blue"][i as usize % 2])
        })
        .collect();
    append(&shard, "a", docs).unwrap();
    seal_now(&h, &shard);
    derive_all(&mut deriver_for(&h, &shard, &s), &shard);
    let index = VectorIndex::open(&shard, vector_def(), &h.config).unwrap();
    let text = Query {
        text: Some(text_query("fox dogs quick", &[(BODY, 1.0)])),
        top_k: 6,
        ..Default::default()
    };
    let red = Filter::Eq {
        field_id: TAG,
        value: FilterValue::Text("red".into()),
    };
    let filtered = Query {
        filter: Some(red.clone()),
        top_k: 6,
        ..Default::default()
    };
    let vector = vector_query(&index, vec![12.0, 5.0, 1.0, -4.0], 6);
    let hybrid = Query {
        filter: Some(red),
        ..Query {
            text: text.text.clone(),
            ..vector.clone()
        }
    };
    (h, shard, s, vec![text, filtered, vector, hybrid])
}

#[test]
fn a_query_without_rescore_returns_the_hits_and_scores_it_did_before_the_rescore_stage() {
    use thoth_engine::search::ScoreKind::{Bm25, Rrf, Unscored};
    let (_h, shard, s, queries) = query_shapes();
    // Captured from the search before the rescore stage existed (thoth-ng-nre.4), bit for bit.
    let bm25 = [2.43428015643026, 1.8249527775574288];
    let rrf = |rank: u32| 1.0 / (60.0 + f64::from(rank));
    let before: [(_, Vec<(u64, f64)>); 4] = [
        (
            Bm25,
            vec![
                (3, bm25[0]),
                (17, bm25[0]),
                (31, bm25[0]),
                (11, bm25[1]),
                (12, bm25[1]),
                (25, bm25[1]),
            ],
        ),
        (Unscored, [2, 4, 6, 8, 10, 12].map(|s| (s, 0.0)).to_vec()),
        (
            Rrf,
            vec![
                (14, 0.01639344262295082),
                (15, 0.016129032258064516),
                (13, 0.015873015873015872),
                (12, 0.015625),
                (11, 0.015384615384615385),
                (17, 0.015151515151515152),
            ],
        ),
        (
            Rrf,
            vec![
                (12, 0.03252247488101534),
                (14, 0.01639344262295082),
                (26, 0.016129032258064516),
                (18, 0.015873015873015872),
                (40, 0.015873015873015872),
                (6, 0.015625),
            ],
        ),
    ];
    assert_eq!(rrf(1), 0.01639344262295082, "search.rrf_k is 60");
    let view = shard.search_view();
    for (q, (kind, want)) in queries.iter().zip(before) {
        let r = s.search(&view, q).unwrap();
        let got: Vec<(u64, f64)> = r
            .hits
            .iter()
            .map(|h| (h.doc_key.put_seq, h.score))
            .collect();
        assert_eq!(got, want, "{q:?}");
        assert!(r.hits.iter().all(|h| h.kind == kind), "{q:?}");
        assert!(!r.incomplete);
    }
}

#[test]
fn a_maxsim_rescore_is_checked_against_its_multi_vector_definition() {
    use thoth_engine::search::Rescore;
    use thoth_format::Metric;
    const TOKENS: u16 = 102;
    let (h, shard, s, queries) = query_shapes();
    let tokens = IndexDefinition::multi_vector(TOKENS, 4, Metric::InnerProduct, 8);
    let cosine = IndexDefinition::multi_vector(TOKENS + 1, 4, Metric::Cosine, 8);
    shard.add_index(tokens.clone()).unwrap();
    shard.add_index(cosine.clone()).unwrap();
    let max = h.config.text_index.max_top_k as usize;
    let maxsim = |definition: &IndexDefinition, rows: usize, window: usize| Rescore::MaxSim {
        definition: definition.clone(),
        query_vectors: vec![0.5; rows * 4],
        window,
    };
    let with = |q: &Query, r: Rescore| Query {
        rescore: Some(r),
        ..q.clone()
    };
    let view = shard.search_view();
    let unregistered = IndexDefinition::multi_vector(TOKENS, 4, Metric::L2, 8);
    let of = |definition: &IndexDefinition, query_vectors: Vec<f32>| Rescore::MaxSim {
        definition: definition.clone(),
        query_vectors,
        window: 6,
    };
    let (ragged, nan, zero) = (
        of(&tokens, vec![0.5; 6]),
        of(&tokens, [[0.5; 4], [0.0, f32::NAN, 0.0, 0.0]].concat()),
        of(&cosine, [[0.5; 4], [0.0; 4]].concat()),
    );
    for q in &queries {
        for (what, r) in [
            (
                "a single-vector definition",
                maxsim(&IndexDefinition::vector(DENSE, 4, Metric::L2), 1, 6),
            ),
            ("no rows", maxsim(&tokens, 0, 6)),
            ("past MAX_VECTOR_ROWS", maxsim(&tokens, 513, 6)),
            ("rows of other dims", ragged.clone()),
            ("a NaN", nan.clone()),
            ("a zero row under cosine", zero.clone()),
            ("a window below top_k", maxsim(&tokens, 2, 5)),
            ("a window past max_top_k", maxsim(&tokens, 2, max + 1)),
        ] {
            let got = s.search(&view, &with(q, r));
            assert!(
                matches!(got, Err(SearchError::InvalidQuery(_))),
                "{what}: {got:?}"
            );
        }
        let got = s.search(&view, &with(q, maxsim(&unregistered, 2, 6)));
        assert!(
            matches!(
                got,
                Err(SearchError::NotIndexed {
                    field_id: TOKENS,
                    ..
                })
            ),
            "{got:?}"
        );
        // No document carries the field: every candidate is dropped (thoth-ng-nre.7).
        for r in [maxsim(&tokens, 1, 6), maxsim(&tokens, 512, max)] {
            let got = s.search(&view, &with(q, r)).unwrap();
            assert!(got.hits.is_empty(), "{got:?}");
        }
    }
    // Asked for nothing, it is still checked.
    let none = Query {
        top_k: 0,
        ..queries[0].clone()
    };
    let got = s.search(&view, &with(&none, maxsim(&tokens, 0, 0)));
    assert!(matches!(got, Err(SearchError::InvalidQuery(_))), "{got:?}");
    let got = s.search(&view, &with(&none, maxsim(&tokens, 1, 0)));
    assert!(got.unwrap().hits.is_empty());
}

#[test]
fn read_rows_returns_each_candidates_rows_of_a_field_exactly() {
    use thoth_format::{InlineVector, Metric};
    const TOKENS: u16 = 102;
    let h = harness_with(search_config(64));
    let shard = h.open_real();
    shard
        .add_index(IndexDefinition::multi_vector(
            TOKENS,
            3,
            Metric::InnerProduct,
            4,
        ))
        .unwrap();
    // Values f16 rounds (0.1 is not one), so the rows read back are the rounded ones.
    let rows = |i: u32, n: u32| {
        let values = (0..n * 3)
            .map(|x| (i * 100 + x) as f32 * 0.1 - 7.0)
            .collect();
        InlineVector::f32_rows(TOKENS, n, 3, values)
    };
    let dense = |i: u32| InlineVector::f32(DENSE, vec![i as f32, 0.3, -1.0, 2.0]);
    let put = |pk: &str, vectors| {
        RecordBody::Put(Put {
            pk: pk.into(),
            vectors,
            payload_encoding: PayloadEncoding::Cbor,
            payload: encode_payload(&[]),
        })
    };
    let docs: Vec<(&str, Vec<InlineVector>)> = vec![
        ("one", vec![dense(1), rows(1, 1)]),
        ("four", vec![rows(2, 4), dense(2)]),
        ("dense only", vec![dense(3)]),
        ("three", vec![rows(4, 3)]),
    ];
    let batch = docs.iter().map(|(pk, v)| put(pk, v.clone())).collect();
    append(&shard, "a", batch).unwrap();
    seal_now(&h, &shard);
    let key = |pk: &str| shard.get(pk.as_bytes()).unwrap().unwrap().doc_key;
    let mut keys: Vec<DocKey> = docs.iter().map(|(pk, _)| key(pk)).collect();
    let gone = DocKey {
        put_seq: 1 << 40,
        ..keys[0]
    };
    keys.push(gone);
    let view = shard.search_view();
    for field in [TOKENS, DENSE] {
        let mut got: Vec<(DocKey, Option<InlineVector>)> = view
            .read_rows(keys.clone(), field, 0, |key, rows| (key, rows))
            .into_iter()
            .collect::<Result<_, _>>()
            .unwrap();
        got.sort_by_key(|(k, _)| *k);
        let mut want: Vec<(DocKey, Option<InlineVector>)> = docs
            .iter()
            .map(|(pk, v)| (key(pk), v.iter().find(|v| v.field_id == field).cloned()))
            .chain([(gone, None)])
            .collect();
        want.sort_by_key(|(k, _)| *k);
        assert_eq!(got, want, "field {field}");
    }
    let four = view.read_rows(vec![key("four")], TOKENS, 0, |_, rows| rows);
    let four = four.into_iter().next().unwrap().unwrap().unwrap();
    assert_eq!((four.rows(), four.dims()), (4, 3));
    let (mut got, mut want) = (Vec::new(), Vec::new());
    four.widen_row_into(3, &mut got);
    rows(2, 4).widen_row_into(3, &mut want);
    assert_eq!(got, want);
}
/// The real filesystem, counting the bytes read through the files it opens.
struct CountingFs(Arc<AtomicU64>);
struct CountedFile(Box<dyn FsFile>, Arc<AtomicU64>);

impl Fs for CountingFs {
    fn create(&self, p: &Path) -> FsResult<Box<dyn FsFile>> {
        RealFs.create(p)
    }
    fn open(&self, p: &Path) -> FsResult<Box<dyn FsFile>> {
        Ok(Box::new(CountedFile(RealFs.open(p)?, Arc::clone(&self.0))))
    }
    fn open_append(&self, p: &Path) -> FsResult<Box<dyn FsFile>> {
        RealFs.open_append(p)
    }
    fn rename(&self, a: &Path, b: &Path) -> FsResult<()> {
        RealFs.rename(a, b)
    }
    fn remove(&self, p: &Path) -> FsResult<()> {
        RealFs.remove(p)
    }
    fn list(&self, d: &Path) -> FsResult<Vec<String>> {
        RealFs.list(d)
    }
    fn create_dir_all(&self, p: &Path) -> FsResult<()> {
        RealFs.create_dir_all(p)
    }
    fn sync_dir(&self, d: &Path) -> FsResult<()> {
        RealFs.sync_dir(d)
    }
}

type FsResult<T> = Result<T, thoth_engine::fs::FsError>;
use std::path::Path;
use thoth_engine::fs::{Fs, FsFile, RealFs};

impl FsFile for CountedFile {
    fn len(&self) -> u64 {
        self.0.len()
    }
    fn append(&mut self, buf: &[u8]) -> FsResult<()> {
        self.0.append(buf)
    }
    fn read_at(&self, offset: u64, buf: &mut [u8]) -> FsResult<()> {
        self.1.fetch_add(buf.len() as u64, Relaxed);
        self.0.read_at(offset, buf)
    }
    fn set_len(&mut self, len: u64) -> FsResult<()> {
        self.0.set_len(len)
    }
    fn sync_data(&self) -> FsResult<()> {
        self.0.sync_data()
    }
    fn sync_all(&self) -> FsResult<()> {
        self.0.sync_all()
    }
}

#[test]
fn read_rows_reads_and_checks_a_long_frame_only_as_far_as_its_field() {
    use thoth_format::{InlineVector, LogRecord, Metric, PutHead};
    const TOKENS: u16 = 102;
    let h = harness_with(search_config(64));
    let read_bytes = Arc::new(AtomicU64::new(0));
    let shard = h.open(Arc::new(CountingFs(Arc::clone(&read_bytes))));
    let def = IndexDefinition::multi_vector(TOKENS, 128, Metric::InnerProduct, 64);
    shard.add_index(def).unwrap();
    // 64 rows of 128 f16 dims, 16 KiB: past what a reader of one field reads whole, so it
    // reads the head and that field's values alone (thoth-ng-nre.11).
    let body = |pk: &str, i: u32| {
        let rows = (0..64 * 128).map(|x| ((i * 7 + x) % 50) as f32 * 0.25);
        let vectors = vec![
            InlineVector::f32_rows(TOKENS, 64, 128, rows.collect()),
            InlineVector::f32(DENSE, vec![i as f32, 0.5, -1.0, 2.0]),
        ];
        RecordBody::Put(Put {
            pk: pk.into(),
            vectors,
            payload_encoding: PayloadEncoding::Cbor,
            payload: encode_payload(&[]),
        })
    };
    let pks = ["rows damaged", "dense damaged", "intact"];
    let batch = (0..3).map(|i| body(pks[i], i as u32)).collect();
    append(&shard, "a", batch).unwrap();
    // Read before the seal, from the active log, so no Pack read is cached.
    let keys = pks.map(|pk| shard.get(pk.as_bytes()).unwrap().unwrap().doc_key);
    seal_now(&h, &shard);
    // Flip the last byte of one field's values in each of the first two Puts' frames.
    let pack = (std::fs::read_dir(h.segments()).unwrap())
        .map(|e| e.unwrap().path())
        .find(|p| p.extension().is_some_and(|e| e == "pack"))
        .unwrap();
    let mut bytes = std::fs::read(&pack).unwrap();
    for (i, field) in [(0, TOKENS), (1, DENSE)] {
        let mut frame = Vec::new();
        let record = LogRecord {
            seq: keys[i].put_seq,
            body: body(pks[i], i as u32),
        };
        record.encode(&mut frame).unwrap();
        let at = bytes.windows(frame.len()).position(|w| w == frame).unwrap();
        bytes[at + PutHead::decode(&frame).unwrap().end_of(field) - 1] ^= 1;
    }
    std::fs::write(&pack, bytes).unwrap();
    let view = shard.search_view();
    let rows = |i: usize, field| {
        let read = view.read_rows(vec![keys[i]], field, 0, |_, v| v.map(|v| v.rows()));
        read.into_iter().next().unwrap()
    };
    // The single vector of a ~16.5 KB frame: its first 4 KiB, besides the Pack's directory
    // and frame tables (a few hundred bytes); the rows: up to their end.
    let mut intact = Vec::new();
    let record = LogRecord {
        seq: keys[2].put_seq,
        body: body(pks[2], 2),
    };
    record.encode(&mut intact).unwrap();
    let read = |i, field| {
        let before = read_bytes.load(Relaxed);
        assert!(rows(i, field).unwrap().is_some());
        read_bytes.load(Relaxed) - before
    };
    let dense = read(2, DENSE);
    assert!(intact.len() > 16 << 10 && dense < 5 << 10, "{dense} B read");
    let tokens = read(2, TOKENS) as usize;
    let end = PutHead::decode(&intact).unwrap().end_of(TOKENS);
    assert!((end..intact.len()).contains(&tokens), "{tokens} B read");
    use thoth_engine::log::LogError;
    let corrupt = |r: Result<_, LogError>| matches!(r, Err(LogError::Corrupt { .. }));
    // A field reads where only another field is damaged; its own damage is an error.
    assert_eq!(rows(0, DENSE).unwrap(), Some(1));
    assert!(corrupt(rows(0, TOKENS)));
    assert_eq!(rows(1, TOKENS).unwrap(), Some(64));
    assert!(corrupt(rows(1, DENSE)));
    assert_eq!(
        (rows(2, DENSE).unwrap(), rows(2, TOKENS).unwrap()),
        (Some(1), Some(64))
    );
    // A get reads the whole frame: any damage is an error.
    for (pk, damaged) in pks.iter().zip([true, true, false]) {
        let got = shard.get(pk.as_bytes());
        assert_eq!(got.is_err(), damaged, "{pk}: {got:?}");
    }
}

/// A uniform value in [-1, 1) from an xorshift state.
fn uniform(x: &mut u64) -> f32 {
    *x ^= *x << 13;
    *x ^= *x >> 7;
    *x ^= *x << 17;
    (*x >> 40) as f32 / (1u64 << 23) as f32 - 1.0
}

/// Brute-force MaxSim in f64 of query rows `q` against `doc`'s stored (f16-rounded) rows:
/// per query row the best similarity (dot; cosine; minus squared L2), summed. Rows with no
/// direction are left out under cosine; `None` if none is left.
fn maxsim_reference(
    metric: thoth_format::Metric,
    q: &[f32],
    doc: &thoth_format::InlineVector,
) -> Option<f64> {
    use thoth_format::Metric;
    let rows: Vec<Vec<f64>> = (0..doc.rows())
        .map(|i| {
            let mut r = Vec::new();
            doc.widen_row_into(i, &mut r);
            r.into_iter().map(f64::from).collect()
        })
        .collect();
    let dot = |a: &[f64], b: &[f64]| a.iter().zip(b).map(|(x, y)| x * y).sum::<f64>();
    let mut total = 0.0;
    for q in q.chunks(doc.dims()) {
        let q: Vec<f64> = q.iter().copied().map(f64::from).collect();
        let sims = rows.iter().filter_map(|r| match metric {
            Metric::InnerProduct => Some(dot(&q, r)),
            Metric::Cosine => {
                let norm = dot(r, r).sqrt() * dot(&q, &q).sqrt();
                (norm > 0.0).then(|| dot(&q, r) / norm)
            }
            Metric::L2 => Some(-q.iter().zip(r).map(|(x, y)| (x - y).powi(2)).sum::<f64>()),
        });
        total += sims.reduce(f64::max)?;
    }
    Some(total)
}

/// MaxSim over each window of fused candidates (filter alone and a text clause) equals a
/// brute-force MaxSim of the same candidates' stored rows, for each metric, query row count,
/// window and top_k; candidates without the field are dropped, and documents deleted or
/// superseded after ingest never come back (thoth-ng-nre.7).
#[test]
fn maxsim_rescores_the_window_as_a_brute_force_reference_does() {
    use std::collections::{BTreeMap, HashMap};
    use thoth_engine::search::{Rescore, ScoreKind};
    use thoth_format::{InlineVector, Metric};
    const DIMS: u32 = 8;
    const MAX_ROWS: u32 = 6;
    let fields = [
        (102, Metric::InnerProduct),
        (103, Metric::Cosine),
        (104, Metric::L2),
    ];
    let h = harness_with(search_config(64));
    let shard = h.open_real();
    let s = searcher(&h, &shard);
    let defs: Vec<_> = fields
        .iter()
        .map(|&(f, m)| IndexDefinition::multi_vector(f, DIMS, m, MAX_ROWS))
        .collect();
    for d in &defs {
        shard.add_index(d.clone()).unwrap();
    }
    let mut x = 0x9e37_79b9_7f4a_7c15u64;
    // Every 7th document has no token fields; the others 1..=MAX_ROWS rows of each.
    let doc = |i: u32, x: &mut u64| {
        let rows = 1 + (i + (*x % 3) as u32) % MAX_ROWS;
        let vectors: Vec<InlineVector> = match i % 7 {
            0 => vec![],
            _ => fields
                .iter()
                .map(|&(f, _)| {
                    let values = (0..rows * DIMS).map(|_| uniform(x)).collect();
                    InlineVector::f32_rows(f, rows, DIMS, values)
                })
                .collect(),
        };
        let text = format!(
            "{} {}",
            WORDS[i as usize % WORDS.len()],
            WORDS[(i as usize * 5 + 3) % WORDS.len()]
        );
        (vectors, text)
    };
    let put = |pk: &str, vectors: Vec<InlineVector>, text: &str| {
        RecordBody::Put(Put {
            pk: pk.into(),
            vectors,
            payload_encoding: PayloadEncoding::Cbor,
            payload: encode_payload(&[(BODY, Value::Text(text.into()))]),
        })
    };
    let mut model: BTreeMap<String, Vec<InlineVector>> = BTreeMap::new();
    for seg in 0..2u32 {
        let batch = (seg * 60..seg * 60 + 60)
            .map(|i| {
                let (v, text) = doc(i, &mut x);
                let pk = format!("pk-{i}");
                model.insert(pk.clone(), v.clone());
                put(&pk, v, &text)
            })
            .collect();
        append(&shard, &format!("op-{seg}"), batch).unwrap();
        seal_now(&h, &shard);
    }
    derive_all(&mut deriver_for(&h, &shard, &s), &shard);
    // Deletes and upserts between ingest and search: their old Revisions are dead.
    let key = |pk: &str| shard.get(pk.as_bytes()).unwrap().unwrap().doc_key;
    let mut dead = Vec::new();
    let mut changes = Vec::new();
    for i in (1..120).step_by(9) {
        let pk = format!("pk-{i}");
        dead.push(key(&pk));
        if i % 2 == 0 {
            model.remove(&pk);
            changes.push(delete(&pk));
        } else {
            let (v, text) = doc(i + 1000, &mut x);
            model.insert(pk.clone(), v.clone());
            changes.push(put(&pk, v, &text));
        }
    }
    append(&shard, "changes", changes).unwrap();
    seal_now(&h, &shard);
    derive_all(&mut deriver_for(&h, &shard, &s), &shard);
    let by_key: HashMap<DocKey, &Vec<InlineVector>> =
        model.iter().map(|(pk, v)| (key(pk), v)).collect();
    let view = shard.search_view();
    let bases = [
        Query::default(),
        Query {
            text: Some(text_query("fox dogs quick lazy", &[(BODY, 1.0)])),
            ..Default::default()
        },
    ];
    let mut checked = 0;
    for (d, &(field, metric)) in defs.iter().zip(&fields) {
        for rows in [1usize, 3, 32] {
            let q: Vec<f32> = (0..rows * DIMS as usize).map(|_| uniform(&mut x)).collect();
            for base in &bases {
                for (top_k, window) in [(1, 1), (5, 20), (10, 100), (10, 10_000)] {
                    let candidates = s
                        .search(
                            &view,
                            &Query {
                                top_k: window,
                                ..base.clone()
                            },
                        )
                        .unwrap()
                        .hits;
                    let mut want: Vec<(DocKey, f64)> = candidates
                        .iter()
                        .filter_map(|c| {
                            let v = by_key[&c.doc_key].iter().find(|v| v.field_id == field)?;
                            Some((c.doc_key, maxsim_reference(metric, &q, v)?))
                        })
                        .collect();
                    want.sort_by(|a, b| b.1.total_cmp(&a.1).then(a.0.cmp(&b.0)));
                    want.truncate(top_k);
                    let query = Query {
                        top_k,
                        rescore: Some(Rescore::MaxSim {
                            definition: d.clone(),
                            query_vectors: q.clone(),
                            window,
                        }),
                        ..base.clone()
                    };
                    let got = s.search(&view, &query).unwrap().hits;
                    let what = format!("{metric:?} {rows} rows, top {top_k} of {window}");
                    assert_eq!(
                        got.iter().map(|h| h.doc_key).collect::<Vec<_>>(),
                        want.iter().map(|w| w.0).collect::<Vec<_>>(),
                        "{what}"
                    );
                    for (h, (_, score)) in got.iter().zip(&want) {
                        assert_eq!(h.kind, ScoreKind::MaxSim);
                        let tolerance = 1e-5 * (rows as f64) * score.abs().max(1.0);
                        assert!(
                            (h.score - score).abs() <= tolerance,
                            "{what}: {h:?} {score}"
                        );
                        assert!(!dead.contains(&h.doc_key), "{what}: {h:?} is dead");
                    }
                    checked += got.len();
                }
            }
        }
    }
    assert!(checked > 400, "{checked} hits checked");
}

/// Candidates without the field's rows are dropped: no field (not counted), or rows the
/// definition refuses, ingested before it was registered, or only zero rows under cosine
/// (counted, in the searching thread's scope). A zero row among others matches nothing.
#[test]
fn maxsim_drops_candidates_without_rows_it_can_score_and_counts_the_malformed() {
    use thoth_engine::search::metric_names::RESCORE_SKIPPED;
    use thoth_engine::search::Rescore;
    use thoth_format::{InlineVector, Metric};
    const TOKENS: u16 = 102;
    let h = harness_with(search_config(64));
    let shard = h.open_real();
    let s = searcher(&h, &shard);
    let rows = |n: u32, dims: u32, value: f32| {
        let values = (0..n * dims).map(|i| value * (1 + i % 3) as f32).collect();
        InlineVector::f32_rows(TOKENS, n, dims, values)
    };
    let zero_then = {
        let mut v = vec![0.0; 4];
        v.extend([1.0, 0.5, 0.25, 0.0]);
        InlineVector::f32_rows(TOKENS, 2, 4, v)
    };
    let docs: Vec<(&str, Vec<InlineVector>)> = vec![
        ("ok", vec![rows(2, 4, 0.5)]),
        ("zero then one", vec![zero_then.clone()]),
        ("zeros", vec![rows(2, 4, 0.0)]),
        ("too many", vec![rows(4, 4, 0.5)]),
        ("other dims", vec![rows(2, 3, 0.5)]),
        ("absent", vec![]),
    ];
    let batch = docs
        .iter()
        .map(|(pk, v)| {
            RecordBody::Put(Put {
                pk: (*pk).into(),
                vectors: v.clone(),
                payload_encoding: PayloadEncoding::Cbor,
                payload: encode_payload(&[]),
            })
        })
        .collect();
    append(&shard, "a", batch).unwrap();
    seal_now(&h, &shard);
    derive_all(&mut deriver_for(&h, &shard, &s), &shard);
    let tokens = IndexDefinition::multi_vector(TOKENS, 4, Metric::Cosine, 3);
    shard.add_index(tokens.clone()).unwrap();
    let q = vec![1.0, 0.5, 0.25, 0.0];
    let query = Query {
        top_k: 10,
        rescore: Some(Rescore::MaxSim {
            definition: tokens,
            query_vectors: q.clone(),
            window: 10,
        }),
        ..Default::default()
    };
    let telemetry = Telemetry::new();
    let got = telemetry
        .in_scope(|| s.search(&shard.search_view(), &query))
        .unwrap();
    let key = |pk: &str| shard.get(pk.as_bytes()).unwrap().unwrap().doc_key;
    let reference = |v: &InlineVector| maxsim_reference(Metric::Cosine, &q, v).unwrap();
    let mut want = vec![
        (key("ok"), reference(&rows(2, 4, 0.5))),
        (key("zero then one"), reference(&zero_then)),
    ];
    want.sort_by(|a, b| b.1.total_cmp(&a.1));
    assert_eq!(
        got.hits.iter().map(|h| h.doc_key).collect::<Vec<_>>(),
        want.iter().map(|w| w.0).collect::<Vec<_>>()
    );
    for (h, (_, score)) in got.hits.iter().zip(&want) {
        assert!((h.score - score).abs() < 1e-5, "{h:?} {score}");
    }
    assert!((got.hits[0].score - 1.0).abs() < 1e-5, "the same direction");
    let skipped = telemetry.snapshot().counter(RESCORE_SKIPPED, &[]);
    assert_eq!(skipped, Some(3), "zeros, too many, other dims");
    // The stage alone, over keys a coordinator fused, answers as the whole search does.
    let view = shard.search_view();
    let keys = docs.iter().map(|(pk, _)| key(pk)).collect();
    assert_eq!(s.search_rescore(&view, &query, keys).unwrap(), got.hits);
    let none = Query {
        rescore: None,
        ..query.clone()
    };
    assert!(matches!(
        s.search_rescore(&view, &none, vec![]),
        Err(SearchError::InvalidQuery(_))
    ));
}

/// A rescore holds its candidates, scores and rows from `memory.query_bytes` while it runs
/// and releases them after; a pool with no room charges nothing and answers alike (P6).
#[test]
fn a_maxsim_rescore_holds_its_window_from_the_query_pool() {
    use thoth_engine::search::Rescore;
    use thoth_engine::telemetry::{QUERY_HOLDS, QUERY_KIND_BYTES, QUERY_KIND_PEAK};
    use thoth_format::{InlineVector, Metric};
    const TOKENS: u16 = 102;
    let mut answers = Vec::new();
    for budget in [64 << 20, 64] {
        let mut c = search_config(64);
        c.memory.query_bytes = budget;
        let h = harness_with(c);
        let telemetry = Telemetry::new();
        let shard = telemetry.in_scope(|| h.open_real());
        let s = searcher(&h, &shard);
        let tokens = IndexDefinition::multi_vector(TOKENS, 16, Metric::InnerProduct, 8);
        shard.add_index(tokens.clone()).unwrap();
        let mut x = 7u64;
        let docs = (0..200)
            .map(|i| {
                let values = (0..8 * 16).map(|_| uniform(&mut x)).collect();
                RecordBody::Put(Put {
                    pk: format!("pk-{i}").into(),
                    vectors: vec![InlineVector::f32_rows(TOKENS, 8, 16, values)],
                    payload_encoding: PayloadEncoding::Cbor,
                    payload: encode_payload(&[]),
                })
            })
            .collect();
        append(&shard, "a", docs).unwrap();
        seal_now(&h, &shard);
        derive_all(&mut deriver_for(&h, &shard, &s), &shard);
        let q: Vec<f32> = (0..32 * 16).map(|_| uniform(&mut x)).collect();
        let query = Query {
            top_k: 10,
            rescore: Some(Rescore::MaxSim {
                definition: tokens,
                query_vectors: q.clone(),
                window: 200,
            }),
            ..Default::default()
        };
        let hits = telemetry
            .in_scope(|| s.search(&shard.search_view(), &query))
            .unwrap()
            .hits;
        assert_eq!(hits.len(), 10);
        let snap = telemetry.snapshot();
        let kind = [("kind", "rescore")];
        assert_eq!(snap.gauge(QUERY_KIND_BYTES, &kind), Some(0.0), "released");
        assert_eq!(snap.counter(QUERY_HOLDS, &kind), Some(1));
        let peak = snap.gauge(QUERY_KIND_PEAK, &kind).unwrap() as u64;
        let least = (q.len() * 4 + 200 * size_of::<DocKey>() + 8 * 16 * 2) as u64;
        match budget > 64 {
            true => assert!(peak >= least, "{peak} held, under {least}"),
            false => assert_eq!(peak, 0, "charged past the pool"),
        }
        answers.push(hits);
    }
    assert_eq!(answers[0], answers[1]);
}

/// MaxSim rescore latency (thoth-ng-nre.7): windows of 100 and 1,000 candidates of
/// `BENCH_ROWS` (57) token rows × `BENCH_DIMS` (128) each, `BENCH_QUERY_ROWS` (32) query rows,
/// warm (every frame in the block cache), at 1 rerank reader and at `BENCH_READERS` (0: the
/// Engine's default). `cargo test --release -p thoth-engine --test search -- --ignored
/// --nocapture maxsim_rescore_bench`. Each row is the median of `BENCH_ROUNDS` (21) searches
/// of the filter-alone window, without and with the rescore; their difference is the rescore.
#[test]
#[ignore]
fn maxsim_rescore_bench() {
    use thoth_engine::search::Rescore;
    use thoth_format::{InlineVector, Metric};
    const TOKENS: u16 = 102;
    let env = |k: &str, default: usize| std::env::var(k).map_or(default, |v| v.parse().unwrap());
    let (rows, dims, query_rows, rounds) = (
        env("BENCH_ROWS", 57),
        env("BENCH_DIMS", 128),
        env("BENCH_QUERY_ROWS", 32),
        env("BENCH_ROUNDS", 21),
    );
    for readers in [1, env("BENCH_READERS", 0) as u32] {
        let mut c = small_config();
        c.cpu.rerank_readers = readers;
        c.log.seal_size_bytes = 1 << 30;
        // Warm: the 1,000 window's ~14.6 MB of rows is past the default 1/16 (thoth-ng-8x1c).
        c.vector.rerank_cache_fraction = 1.0;
        c.validate().unwrap();
        let readers = c.cpu.rerank_readers();
        let h = harness_with(c);
        let shard = h.open_real();
        let s = searcher(&h, &shard);
        let mut x = 11u64;
        for batch in 0..5 {
            let docs = (batch * 200..batch * 200 + 200)
                .map(|i| {
                    let values = (0..rows * dims).map(|_| uniform(&mut x)).collect();
                    RecordBody::Put(Put {
                        pk: format!("pk-{i}").into(),
                        vectors: vec![InlineVector::f32_rows(
                            TOKENS,
                            rows as u32,
                            dims as u32,
                            values,
                        )],
                        payload_encoding: PayloadEncoding::Cbor,
                        payload: encode_payload(&[]),
                    })
                })
                .collect();
            append(&shard, &format!("op-{batch}"), docs).unwrap();
        }
        seal_now(&h, &shard);
        derive_all(&mut deriver_for(&h, &shard, &s), &shard);
        let q: Vec<f32> = (0..query_rows * dims).map(|_| uniform(&mut x)).collect();
        for metric in [Metric::InnerProduct, Metric::Cosine] {
            let tokens = IndexDefinition::multi_vector(TOKENS, dims as u32, metric, rows as u32);
            shard.add_index(tokens.clone()).unwrap();
            let view = shard.search_view();
            for window in [100, 1000] {
                let base = Query {
                    top_k: window,
                    ..Default::default()
                };
                let rescored = Query {
                    top_k: 10,
                    rescore: Some(Rescore::MaxSim {
                        definition: tokens.clone(),
                        query_vectors: q.clone(),
                        window,
                    }),
                    ..Default::default()
                };
                let median = |q: &Query| {
                    s.search(&view, q).unwrap();
                    let mut ms: Vec<f64> = (0..rounds)
                        .map(|_| {
                            let t = std::time::Instant::now();
                            assert!(!s.search(&view, q).unwrap().hits.is_empty());
                            t.elapsed().as_secs_f64() * 1e3
                        })
                        .collect();
                    ms.sort_by(f64::total_cmp);
                    ms[ms.len() / 2]
                };
                let (without, with) = (median(&base), median(&rescored));
                println!(
                    "maxsim {metric:?} window {window} ({rows} x {dims}, {query_rows} query rows) \
                     readers {readers}: window {without:.2} ms, with rescore {with:.2} ms, \
                     rescore {:.2} ms",
                    with - without
                );
            }
        }
    }
}

/// Numbers over several Segments of 4-entry blocks: ints and floats (NaN and -0.0 among them),
/// arrays, documents without one, a Segment with none at all, upserts and deletes.
fn numeric_corpus(h: &Harness, shard: &Shard, s: &Searcher) {
    let mut x = 11u64;
    let batches: Vec<Vec<Mutation>> = (0..24)
        .map(|b| {
            (0..8)
                .map(|_| {
                    x = x.wrapping_mul(6_364_136_223_846_793_005).wrapping_add(1);
                    let (r, pk) = (x >> 33, (x >> 20) as u8 % 60);
                    let one = |r: u64| match r % 6 {
                        0 => Value::Float((r % 40) as f64 / 2.0 - 10.0),
                        1 => Value::Float([f64::NAN, -0.0][r as usize / 6 % 2]),
                        _ => Value::Integer(((r % 40) as i64 - 20).into()),
                    };
                    let num = match r % 9 {
                        _ if (3..6).contains(&b) => None,
                        0 => None,
                        1 => Some(Value::Array(vec![one(r / 9), one(r / 81)])),
                        _ => Some(one(r / 9)),
                    };
                    let tag = Value::Text(["red", "blue"][r as usize % 2].into());
                    let mut fields = vec![(TAG, tag)];
                    fields.extend(num.map(|n| (NUM, n)));
                    match r % 10 {
                        0 => Mutation::Delete(pk),
                        _ => Mutation::Put(pk, Doc { fields }),
                    }
                })
                .collect()
        })
        .collect();
    corpus(h, shard, s, &batches, 3);
}

#[test]
fn numeric_leaves_read_in_one_pass_and_cached_equal_a_brute_force_evaluator() {
    use Bound::{Excluded, Included, Unbounded};
    let h = harness_with(search_config(3));
    let shard = h.open_real();
    let s = searcher(&h, &shard);
    numeric_corpus(&h, &shard, &s);
    assert!(shard.search_view().manifest().segments.len() > 1);
    let range = |field_id, lower, upper| Filter::Range {
        field_id,
        lower,
        upper,
    };
    let (int, float) = (Number::Int, Number::Float);
    // Overlapping, adjacent and repeated Ranges, across the integer and float runs.
    let many: Vec<Filter> = (0..100)
        .map(|i| {
            let lo = i % 45 - 22;
            range(NUM, Included(int(lo)), Included(float(lo as f64 + 0.5)))
        })
        .collect();
    let eq = |value| Filter::Eq {
        field_id: NUM,
        value,
    };
    let filters = [
        range(NUM, Included(int(-5)), Excluded(float(7.5))),
        range(NUM, Excluded(float(-3.5)), Unbounded),
        range(NUM, Unbounded, Unbounded),
        range(NUM, Included(float(f64::NAN)), Unbounded),
        range(NUM, Included(int(30)), Unbounded),
        Filter::Or(many.clone()),
        Filter::Or(vec![
            Filter::Or(many[..7].to_vec()),
            eq(FilterValue::Float(-0.0)),
            eq(FilterValue::Int(3)),
            Filter::In {
                field_id: NUM,
                values: vec![FilterValue::Int(-20), FilterValue::Float(2.5)],
            },
            Filter::In {
                field_id: NUM,
                values: vec![FilterValue::Int(1), FilterValue::Text("red".into())],
            },
            Filter::Eq {
                field_id: TAG,
                value: FilterValue::Text("red".into()),
            },
            range(TAG, Unbounded, Unbounded),
        ]),
        Filter::And(vec![
            Filter::Or(many[40..].to_vec()),
            Filter::Not(Box::new(range(NUM, Included(int(0)), Included(int(4))))),
            Filter::Eq {
                field_id: TAG,
                value: FilterValue::Text("blue".into()),
            },
        ]),
        Filter::In {
            field_id: NUM,
            values: vec![],
        },
    ];
    for f in filters {
        let want = filter_reference(&shard, Some(&f));
        let q = Query {
            filter: Some(f.clone()),
            top_k: 10_000,
            ..Default::default()
        };
        // The second search reads the matches the first cached.
        for _ in 0..2 {
            let got = s.search(&shard.search_view(), &q).unwrap();
            assert_eq!(keys(&got.hits), want, "{f:?}");
        }
    }
}

/// Every predicate here reads all of a Segment's numbers, a block each, so each Segment
/// holding more than `CACHE_MIN_BLOCKS` (8) caches its matches.
#[test]
fn cached_matches_are_charged_to_the_filter_pool_and_evicted_within_it() {
    use thoth_engine::config::Pool;
    use thoth_engine::telemetry::CACHE_HITS;
    let budget = 48 * 1024;
    let mut c = search_config(3);
    c.text_index.numeric_block_entries = 1;
    c.memory.filter_cache_bytes = budget;
    let h = harness_with(c);
    let telemetry = Telemetry::new();
    let shard = telemetry.in_scope(|| h.open_real());
    let s = searcher(&h, &shard);
    numeric_corpus(&h, &shard, &s);
    let pool = [("pool", Pool::FilterCache.name())];
    let hits = || telemetry.snapshot().counter(CACHE_HITS, &pool).unwrap_or(0);
    let bytes = || {
        telemetry
            .snapshot()
            .pool_bytes(Pool::FilterCache)
            .unwrap_or(0)
    };
    let lexicon = || telemetry.snapshot().pool_bytes(Pool::LexiconCache).unwrap();
    let search = |lo: i64| {
        let f = Filter::Range {
            field_id: NUM,
            lower: Bound::Included(Number::Int(-100 - lo)),
            upper: Bound::Unbounded,
        };
        let q = Query {
            filter: Some(f.clone()),
            top_k: 10_000,
            ..Default::default()
        };
        let got = keys(&s.search(&shard.search_view(), &q).unwrap().hits);
        assert_eq!(got, filter_reference(&shard, Some(&f)), "{f:?}");
        assert!(bytes() <= budget, "{}", bytes());
    };
    search(0);
    let (before, held, roots) = (hits(), bytes(), lexicon());
    assert!(held > 0, "the matches are cached");
    search(0);
    let repeat = hits() - before;
    assert!(repeat > 0, "a repeated predicate reads the cached matches");
    assert_eq!(bytes(), held);
    search(1);
    assert!(
        bytes() > held,
        "a new predicate's matches are charged beside"
    );
    for lo in 2..200 {
        search(lo);
    }
    assert_eq!(lexicon(), roots, "the matches never touch the lexicon pool");
    let before = hits();
    search(0);
    assert!(hits() - before < repeat, "evicted by the later predicates");
}

/// A predicate reading at most `CACHE_MIN_BLOCKS` (8) blocks of a Segment is recomputed, not
/// cached; one reading more is cached in the filter pool, never the lexicon pool.
#[test]
fn only_matches_that_read_many_blocks_are_cached() {
    use thoth_engine::config::Pool;
    let mut c = search_config(3);
    c.text_index.numeric_block_entries = 1;
    let h = harness_with(c);
    let telemetry = Telemetry::new();
    let shard = telemetry.in_scope(|| h.open_real());
    let s = searcher(&h, &shard);
    numeric_corpus(&h, &shard, &s);
    let filters = || {
        telemetry
            .snapshot()
            .pool_bytes(Pool::FilterCache)
            .unwrap_or(0)
    };
    let lexicon = || telemetry.snapshot().pool_bytes(Pool::LexiconCache).unwrap();
    let search = |f: Filter| {
        let q = Query {
            filter: Some(f.clone()),
            top_k: 10_000,
            ..Default::default()
        };
        let got = keys(&s.search(&shard.search_view(), &q).unwrap().hits);
        let want = filter_reference(&shard, Some(&f));
        assert!(!want.is_empty(), "{f:?}");
        assert_eq!(got, want, "{f:?}");
    };
    let one = Filter::Eq {
        field_id: NUM,
        value: FilterValue::Int(3),
    };
    search(one.clone());
    let roots = lexicon();
    search(one);
    assert_eq!(filters(), 0, "a few blocks' matches are recomputed");
    assert_eq!(lexicon(), roots);
    search(Filter::Range {
        field_id: NUM,
        lower: Bound::Unbounded,
        upper: Bound::Unbounded,
    });
    assert!(filters() > 0, "every block's matches are cached");
    assert_eq!(lexicon(), roots, "in the filter pool only");
}

/// A Shard with `memory.query_bytes` of `budget` whose reads of files ending in `suffix`
/// record the query pool's peak: its harness, Searcher, the pool's bytes now and the peak.
fn query_pool_shard(
    budget: u64,
    suffix: &'static str,
) -> (
    Harness,
    Shard,
    Searcher,
    impl Fn() -> u64 + Clone,
    Arc<AtomicU64>,
) {
    use thoth_engine::config::Pool;
    let mut c = search_config(3);
    c.memory.query_bytes = budget;
    let h = harness_with(c);
    let telemetry = Arc::new(Telemetry::new());
    let pool = {
        let t = telemetry.clone();
        move || t.snapshot().pool_bytes(Pool::Query).unwrap_or(0)
    };
    let peak = Arc::new(AtomicU64::new(0));
    let hook = {
        let (pool, peak) = (pool.clone(), peak.clone());
        move || {
            peak.fetch_max(pool(), Relaxed);
        }
    };
    let shard = telemetry.in_scope(|| h.open(Arc::new(HookedReads(suffix, Arc::new(hook)))));
    let s = searcher(&h, &shard);
    (h, shard, s, pool, peak)
}

/// `rows` documents numbered by NUM, in Segments of a few hundred, indexed.
fn numbered(h: &Harness, shard: &Shard, s: &Searcher, rows: u64) {
    for b in 0..rows / 100 {
        let puts = (b * 100..b * 100 + 100).map(|n| {
            put_doc(
                &format!("pk-{n}"),
                &[(NUM, Value::Integer((n as i64).into()))],
            )
        });
        append(shard, &format!("op-{b}"), puts.collect()).unwrap();
    }
    corpus(h, shard, s, &[], 1);
}

/// The allocation of a bit per ordinal of each pinned Segment's Rowset summed, and the newest's.
fn segment_bits(shard: &Shard) -> (u64, u64) {
    let pin = shard.pin();
    let m = pin.manifest();
    let bits = |s: &thoth_engine::manifest::SegmentInfo| {
        let r = m.rowsets.iter().find(|r| r.rowset_id == s.rowset_id);
        thoth_engine::log::cache::allocated(r.unwrap().doc_keys.div_ceil(8) as usize)
    };
    let newest = m.segments.iter().max_by_key(|s| s.last_seq).unwrap();
    (m.segments.iter().map(bits).sum(), bits(newest))
}

/// A numeric leaf's bit array and the bitmap built from it are charged to `memory.query_bytes`
/// while it reads its blocks and released after; a pool with no room for them charges nothing
/// and the search answers alike, as a value over the budget is served uncached (P6, B7).
#[test]
fn a_numeric_leaf_holds_its_bit_array_from_the_query_pool_while_it_reads() {
    let rows = 1_000u64;
    for budget in [64 << 20, 64] {
        let (h, shard, s, pool, peak) = query_pool_shard(budget, "-num");
        numbered(&h, &shard, &s, rows);
        let f = Filter::Range {
            field_id: NUM,
            lower: Bound::Included(Number::Int(rows as i64 - 20)),
            upper: Bound::Unbounded,
        };
        let q = Query {
            filter: Some(f.clone()),
            top_k: 10_000,
            ..Default::default()
        };
        let want = filter_reference(&shard, Some(&f));
        assert_eq!(want.len(), 20, "a few blocks: never cached");
        let search = || keys(&s.search(&shard.search_view(), &q).unwrap().hits);
        assert_eq!(search(), want, "the first search caches the exclusion sets");
        let before = pool();
        peak.store(0, Relaxed);
        assert_eq!(search(), want);
        assert_eq!(pool(), before, "released once the leaf returns");
        let peak = peak.load(Relaxed);
        // The matches are in the newest Segment, the only one whose blocks are read, beside
        // every Segment's matches the query keeps.
        let (all, bits) = segment_bits(&shard);
        match budget > 64 {
            true => assert!(
                peak >= before + all + 2 * bits,
                "{peak} held over {before}, {all} + 2 x {bits}"
            ),
            false => assert!(peak <= budget, "{peak} charged past the pool"),
        }
    }
}

/// `And`, `Or` and `Not` each hold two bitmaps over the Rowset from `memory.query_bytes` while
/// they evaluate (the accumulator and the one folded in), and the query every Segment's
/// matches until it ends; all released after, and a pool with no room charges nothing and
/// answers alike (P6, B7).
#[test]
fn combined_filters_hold_their_bitmaps_from_the_query_pool_while_they_evaluate() {
    let rows = 1_000u64;
    let at_least = |n: u64| Filter::Range {
        field_id: NUM,
        lower: Bound::Included(Number::Int((rows - n) as i64)),
        upper: Bound::Unbounded,
    };
    // NUM in [rows - 20, rows - 10): the Not's leaf reads while And and Not hold theirs.
    let f = Filter::And(vec![
        Filter::Or(vec![at_least(20)]),
        Filter::Not(Box::new(at_least(10))),
    ]);
    for budget in [64 << 20, 64] {
        let (h, shard, s, pool, peak) = query_pool_shard(budget, "-num");
        numbered(&h, &shard, &s, rows);
        let q = Query {
            filter: Some(f.clone()),
            top_k: 10_000,
            ..Default::default()
        };
        let want = filter_reference(&shard, Some(&f));
        assert_eq!(want.len(), 10);
        let search = || keys(&s.search(&shard.search_view(), &q).unwrap().hits);
        assert_eq!(search(), want, "the first search caches the exclusion sets");
        let before = pool();
        peak.store(0, Relaxed);
        assert_eq!(search(), want);
        assert_eq!(pool(), before, "released once the query returns");
        let peak = peak.load(Relaxed);
        let (all, bits) = segment_bits(&shard);
        match budget > 64 {
            // The query's matches, And's and Not's pairs and the leaf's bit array and bitmap.
            true => assert!(
                peak >= before + all + 6 * bits,
                "{peak} held over {before}, {all} + 6 x {bits}"
            ),
            false => assert!(peak <= budget, "{peak} charged past the pool"),
        }
    }
}

/// A text clause's cursors hold their skip tables (each block's skip entry, start and bound)
/// from `memory.query_bytes` while they read the Segment's postings, released after; a pool
/// with no room charges nothing and answers alike (P6, B4).
#[test]
fn text_cursors_hold_their_skip_tables_from_the_query_pool_while_they_read() {
    let mut answers = Vec::new();
    for budget in [64 << 20, 64] {
        let (h, shard, s, pool, peak) = query_pool_shard(budget, "-bm25");
        // One Segment where "fox" holds 300 postings: 100 blocks of 3 at least.
        let docs = (0..300)
            .map(|i| put_doc(&format!("pk-{i}"), &body(["fox", "fox fox"][i % 2])))
            .collect();
        append(&shard, "a", docs).unwrap();
        corpus(&h, &shard, &s, &[], 1);
        assert_eq!(shard.pin().manifest().segments.len(), 1);
        search_body(&s, &shard, "fox");
        let before = pool();
        peak.store(0, Relaxed);
        answers.push(search_body(&s, &shard, "fox"));
        assert_eq!(pool(), before, "released once the Segment is scored");
        let peak = peak.load(Relaxed);
        let table = 100 * (size_of::<thoth_format::SkipEntry>() + 2 * size_of::<u64>()) as u64;
        match budget > 64 {
            true => assert!(peak >= before + table, "{peak} held over {before}, {table}"),
            false => assert!(peak <= budget, "{peak} charged past the pool"),
        }
    }
    assert_eq!(answers[0].len(), 100);
    assert_eq!(answers[0], answers[1]);
}

/// Each open of an index file, with a token its handle holds until it is closed.
type Opens = Arc<std::sync::Mutex<Vec<(std::path::PathBuf, std::sync::Weak<()>)>>>;

/// A Shard recording every open of an index file.
fn tracked_shard(h: &Harness) -> (Shard, Opens) {
    let opens: Opens = Arc::default();
    let o = opens.clone();
    let fs = HookedOpens(Arc::new(move |p: &std::path::Path| {
        if !p.parent()?.ends_with("indexes") {
            return None;
        }
        let token = Arc::new(());
        o.lock()
            .unwrap()
            .push((p.to_owned(), Arc::downgrade(&token)));
        Some(Arc::new(move || {
            let _ = &token;
        }) as Hook)
    }));
    (h.open(Arc::new(fs)), opens)
}

/// The paths of index files whose handles are still open.
fn held(opens: &Opens) -> Vec<std::path::PathBuf> {
    let o = opens.lock().unwrap();
    o.iter()
        .filter(|(_, t)| t.strong_count() > 0)
        .map(|(p, _)| p.clone())
        .collect()
}

/// `segments` Segments of documents with every field, indexed.
fn fielded_segments(h: &Harness, shard: &Shard, s: &Searcher, from: usize, segments: usize) {
    for seg in from..from + segments {
        let docs = (0..12)
            .map(|i| {
                put_doc(
                    &format!("pk-{seg}-{i}"),
                    &[
                        (TITLE, Value::Text(WORDS[(seg + i) % WORDS.len()].into())),
                        (BODY, Value::Text(format!("fox {}", WORDS[i % WORDS.len()]))),
                        (TAG, Value::Text(["red", "blue"][i % 2].into())),
                        (NUM, Value::Integer((i as i64).into())),
                    ],
                )
            })
            .collect();
        append(shard, &format!("op-{seg}"), docs).unwrap();
        seal_now(h, shard);
    }
    derive_all(&mut deriver_for(h, shard, s), shard);
}

/// A text query over both text fields under a filter reading an equality and a numeric file.
fn every_file_query() -> Query {
    Query {
        text: Some(text_query("fox dog quick", &[(TITLE, 1.0), (BODY, 1.0)])),
        filter: Some(Filter::And(vec![
            Filter::Eq {
                field_id: TAG,
                value: FilterValue::Text("red".into()),
            },
            Filter::Range {
                field_id: NUM,
                lower: Bound::Included(Number::Int(2)),
                upper: Bound::Unbounded,
            },
        ])),
        top_k: 100,
        ..Default::default()
    }
}

fn filtered_reference(h: &Harness, shard: &Shard, q: &Query) -> Vec<(DocKey, f64)> {
    let mut want = bm25_reference(shard, &h.config, q.text.as_ref().unwrap());
    let allowed = filter_reference(shard, q.filter.as_ref());
    want.retain(|(k, _)| allowed.contains(k));
    want
}

/// Repeated queries over the same Segments open each index file once: the handle stays in the
/// Engine's index handle cache (P6, B7).
#[test]
fn repeated_queries_open_each_index_file_once() {
    let h = harness_with(search_config(64));
    let (shard, opens) = tracked_shard(&h);
    let s = searcher(&h, &shard);
    fielded_segments(&h, &shard, &s, 0, 3);
    opens.lock().unwrap().clear();
    let q = every_file_query();
    let want = filtered_reference(&h, &shard, &q);
    assert!(!want.is_empty());
    for _ in 0..5 {
        let hits = s.search(&shard.search_view(), &q).unwrap().hits;
        assert_matches_reference(&hits, &want, "a repeated query");
    }
    let mut paths: Vec<_> = opens.lock().unwrap().iter().map(|o| o.0.clone()).collect();
    let opened = paths.len();
    paths.sort();
    paths.dedup();
    assert_eq!(
        paths.len(),
        3 * 4,
        "two text, one equality, one numeric file per Segment"
    );
    assert_eq!(opened, paths.len(), "each opened once over 5 queries");
}

/// GC closes the cached handles of index files the committed manifest no longer names, so a
/// merged-away Segment's files are never held open once deleted, and queries still answer
/// from the merged Segment (P6, B7).
#[test]
fn gc_closes_the_handles_of_merged_away_index_files() {
    let h = harness_with(search_config(4));
    let (shard, opens) = tracked_shard(&h);
    let s = searcher(&h, &shard);
    fielded_segments(&h, &shard, &s, 0, 2);
    let q = every_file_query();
    s.search(&shard.search_view(), &q).unwrap();
    let old = held(&opens);
    assert_eq!(old.len(), 2 * 4, "the query's handles stay cached");
    fielded_segments(&h, &shard, &s, 2, 2);
    assert_eq!(shard.pin().manifest().segments.len(), 1, "merged");
    shard.gc().unwrap();
    let still = held(&opens);
    assert!(
        still.iter().all(|p| !old.contains(p)),
        "merged-away files still held: {still:?}"
    );
    let want = filtered_reference(&h, &shard, &q);
    assert!(!want.is_empty());
    for _ in 0..2 {
        let hits = s.search(&shard.search_view(), &q).unwrap().hits;
        assert_matches_reference(&hits, &want, "after the merge and GC");
    }
    let pin = shard.pin();
    let live: Vec<&String> = (pin.manifest().segments.iter())
        .flat_map(|s| s.indexes.iter().flat_map(|i| &i.files))
        .collect();
    let still = held(&opens);
    assert_eq!(still.len(), 4, "the merged Segment's files: {still:?}");
    assert!(still.iter().all(|p| live.iter().any(|f| p.ends_with(f))));
}

/// A search over Segments whose Rowsets are open never waits for another search's first open
/// of a new Rowset: the open runs outside the Searcher's lock.
#[test]
fn a_slow_rowset_open_does_not_block_a_search_over_open_segments() {
    use std::sync::mpsc;
    type Gate = Option<(mpsc::Sender<()>, mpsc::Receiver<()>)>;
    let h = harness_with(search_config(64));
    let gate: Arc<std::sync::Mutex<Gate>> = Arc::default();
    let g = gate.clone();
    let fs = HookedOpens(Arc::new(move |p: &std::path::Path| {
        if p.extension().is_some_and(|e| e == "map") {
            // The first armed open signals it began, then waits for the release.
            let armed = g.lock().unwrap().take();
            if let Some((entered, release)) = armed {
                entered.send(()).unwrap();
                release.recv().unwrap();
            }
        }
        None
    }));
    let shard = h.open(Arc::new(fs));
    let s = searcher(&h, &shard);
    fielded_segments(&h, &shard, &s, 0, 2);
    let q = every_file_query();
    let old = shard.search_view();
    let want = keys(&s.search(&old, &q).unwrap().hits);
    fielded_segments(&h, &shard, &s, 2, 1);
    let (entered_tx, entered) = mpsc::channel();
    let (release, release_rx) = mpsc::channel();
    *gate.lock().unwrap() = Some((entered_tx, release_rx));
    std::thread::scope(|scope| {
        let slow = scope.spawn(|| s.search(&shard.search_view(), &q).unwrap());
        entered.recv().unwrap();
        let (done_tx, done) = mpsc::channel();
        let (s, old, q) = (&s, &old, &q);
        let fast = scope.spawn(move || done_tx.send(keys(&s.search(old, q).unwrap().hits)));
        let got = done.recv_timeout(std::time::Duration::from_secs(10));
        release.send(()).unwrap();
        fast.join().unwrap().ok();
        let got = got.expect("the search over open Segments waited for the slow open");
        assert_eq!(got, want);
        assert!(slow.join().unwrap().hits.len() > want.len());
    });
}

/// Segments of 20, 60 and 120 documents (pk-0 ..), indexed; the `Seq`s of each.
fn random_corpus() -> (Harness, Shard, Searcher, Vec<std::ops::RangeInclusive<u64>>) {
    let h = harness_with(search_config(64));
    let shard = h.open_real();
    let s = searcher(&h, &shard);
    let mut d = deriver_for(&h, &shard, &s);
    let (mut next, mut ranges) = (0, Vec::new());
    for size in [20, 60, 120] {
        let batch: Vec<RecordBody> = (next..next + size)
            .map(|i| put_doc(&format!("pk-{i}"), &body("fox")))
            .collect();
        let ack = append(&shard, &format!("op-{next}"), batch).unwrap();
        ranges.push(ack.first_seq + 1..=ack.first_seq + size);
        next += size;
        seal_now(&h, &shard);
        derive_all(&mut d, &shard);
    }
    assert_eq!(shard.search_view().manifest().segments.len(), 3);
    (h, shard, s, ranges)
}

/// A random set's keys, checked live, unscored, without a repeat and as many as asked or live.
fn random_set(s: &Searcher, shard: &Shard, seed: u64, k: usize) -> Vec<DocKey> {
    let r = s
        .search_random(&shard.search_view_latest(), seed, k)
        .unwrap();
    let live = filter_reference(shard, None);
    let got = keys(&r.hits);
    let unscored = thoth_engine::search::ScoreKind::Unscored;
    assert!(r.hits.iter().all(|h| h.score == 0.0 && h.kind == unscored));
    assert!(got.iter().all(|k| live.contains(k)), "{got:?}");
    let distinct: std::collections::BTreeSet<_> = got.iter().collect();
    assert_eq!(distinct.len(), got.len(), "a repeat in {got:?}");
    assert_eq!(got.len(), k.min(live.len()));
    got
}

/// thoth-ng-mzk2.10: the empty search's random set.
#[test]
fn random_sets_are_live_distinct_seeded_and_spread_by_segment_size() {
    let (_h, shard, s, ranges) = random_corpus();
    let a = random_set(&s, &shard, 1, 30);
    let b = random_set(&s, &shard, 2, 30);
    let set = |v: &[DocKey]| v.iter().copied().collect::<std::collections::BTreeSet<_>>();
    assert_ne!(set(&a), set(&b));
    assert_eq!(random_set(&s, &shard, 1, 30), a, "one seed, one sequence");
    assert_eq!(random_set(&s, &shard, 1, 10), a[..10], "a prefix of it");
    let mut all = random_set(&s, &shard, 3, 1000);
    all.sort();
    assert_eq!(all, filter_reference(&shard, None));
    // Each Segment's share of the draws follows its rows: 10%, 30%, 60%.
    let mut per = [0usize; 3];
    for seed in 0..200 {
        for k in random_set(&s, &shard, seed, 10) {
            per[ranges.iter().position(|r| r.contains(&k.put_seq)).unwrap()] += 1;
        }
    }
    for (got, want) in per.iter().zip([0.1, 0.3, 0.6]) {
        let share = *got as f64 / 2000.0;
        assert!((share - want).abs() < 0.05, "{per:?}");
    }
}

/// thoth-ng-yyyx.43: a seed's sequence depends on the live documents only, not on the Segments
/// holding them, so the pages of an empty search slice one ranking across a merge.
#[test]
fn a_seeds_sequence_survives_a_merge_that_drops_dead_rows() {
    let (h, shard, s, _) = random_corpus();
    let kills: Vec<RecordBody> = (0..200)
        .step_by(4)
        .map(|i| delete(&format!("pk-{i}")))
        .collect();
    append(&shard, "kills", kills).unwrap();
    seal_now(&h, &shard);
    derive_all(&mut deriver_for(&h, &shard, &s), &shard);
    let sequence = |k| {
        s.search_random(&shard.search_view(), 7, k)
            .map(|r| keys(&r.hits))
            .unwrap()
    };
    let rows = || -> u64 {
        let view = shard.search_view();
        view.manifest().rowsets.iter().map(|r| r.doc_keys).sum()
    };
    let before = sequence(1000);
    assert_eq!((before.len(), rows()), (150, 200));
    // Three Segments merge into one, without the 50 dead rows.
    let mut c = h.config.clone();
    c.segments.merge_fan_in = 3;
    let builders = s.builders();
    let mut merger =
        thoth_engine::derived::Deriver::new(&shard, IndexBuildPool::new(&c), builders, c).unwrap();
    derive_all(&mut merger, &shard);
    assert_eq!(rows(), 150);
    assert_eq!(sequence(1000), before);
    assert_eq!(sequence(10), before[..10]);
}

#[test]
fn random_sets_over_mostly_dead_rows_return_live_ones_only() {
    let (_h, shard, s, _) = random_corpus();
    // 190 of 200 dead: most of the lowest-ranked keys are dead and skipped.
    let kills: Vec<RecordBody> = (10..200).map(|i| delete(&format!("pk-{i}"))).collect();
    append(&shard, "kills", kills).unwrap();
    assert_eq!(filter_reference(&shard, None).len(), 10);
    for seed in 0..20 {
        for k in [1, 2, 5, 50] {
            random_set(&s, &shard, seed, k);
        }
    }
    // Once the visibility generation excludes them, the plain view agrees.
    settle(&shard);
    let r = s.search_random(&shard.search_view(), 7, 50).unwrap();
    assert_eq!(r.hits.len(), 10);
    // A document past the Segments is not searched, as for any search.
    append(&shard, "tail", vec![put_doc("pk-new", &body("fox"))]).unwrap();
    let r = s.search_random(&shard.search_view_latest(), 7, 50).unwrap();
    assert_eq!(r.hits.len(), 10);
    assert!(r.freshness.indexed_seq < r.freshness.committed_seq);
}

/// Text clause CPU per search over large Segments that the clause splits into several ordinal
/// ranges (thoth-ng-o1qu.5). `cargo test --release -p thoth-engine --test search -- --ignored
/// --nocapture text_clause_cpu_bench`; `BENCH_DOCS` (400,000) documents in two Segments,
/// `BENCH_BLOCK` (128) postings per block, `BENCH_CORES` (12) searching cores, `BENCH_ROUNDS` (7) rounds.
#[test]
#[ignore]
fn text_clause_cpu_bench() {
    use thoth_engine::search::metric_names::{CLAUSES, CLAUSE_CPU_MICROS, CLAUSE_WALL_MICROS};
    let env = |k: &str, default: usize| std::env::var(k).map_or(default, |v| v.parse().unwrap());
    let (n, block, cores) = (
        env("BENCH_DOCS", 400_000),
        env("BENCH_BLOCK", 128),
        env("BENCH_CORES", 12),
    );
    let mut c = small_config();
    c.text_index.postings_block_docs = block as u32;
    c.log.seal_size_bytes = 1 << 30;
    c.compaction.small_pack_max_bytes = 1 << 30;
    c.cpu.max_searching_cores = cores as u32;
    c.cpu.rerank_readers = cores as u32 - 1;
    c.validate().unwrap();
    let h = harness_with(c);
    let shard = h.open_real();
    let s = searcher(&h, &shard);
    // Terms in about 1/1, 1/2, 1/4, 1/16 and 1/64 of the documents, tf 1 to 3, lengths varied.
    let doc = |i: usize| {
        let x = (i as u64).wrapping_mul(0x9e37_79b9_7f4a_7c15) >> 40;
        let mut words = vec!["alpha"; 1 + (x % 3) as usize];
        for (w, every) in [("bravo", 2), ("charlie", 4), ("delta", 16), ("echo", 64)] {
            if (x >> 3).is_multiple_of(every) {
                words.push(w);
            }
        }
        words.extend(std::iter::repeat_n("filler", (x % 11) as usize));
        put_doc(&format!("pk-{i}"), &[(BODY, Value::Text(words.join(" ")))])
    };
    for half in 0..2 {
        let end = (half + 1) * n / 2;
        for from in (half * n / 2..end).step_by(2000) {
            let batch = (from..(from + 2000).min(end)).map(doc).collect();
            append(&shard, &format!("op-{from}"), batch).unwrap();
        }
        seal_now(&h, &shard);
    }
    derive_all(&mut deriver_for(&h, &shard, &s), &shard);
    let view = shard.search_view();
    let segments: Vec<u64> = (view.manifest().segments.iter())
        .map(|s| s.last_seq + 1 - s.first_seq)
        .collect();
    let queries: Vec<Query> = [
        "alpha bravo",
        "alpha charlie delta",
        "bravo charlie",
        "bravo delta echo",
        "alpha bravo charlie delta echo",
        "charlie echo",
        "alpha",
        "delta",
    ]
    .iter()
    .map(|t| Query {
        text: Some(text_query(t, &[(BODY, 1.0)])),
        top_k: 10,
        ..Default::default()
    })
    .collect();
    // The hits, to compare builds bit for bit.
    let hits: Vec<_> = queries
        .iter()
        .map(|q| s.search(&view, q).unwrap().hits)
        .collect();
    let digest = {
        use std::hash::{Hash, Hasher};
        let mut d = std::collections::hash_map::DefaultHasher::new();
        format!("{hits:?}").hash(&mut d);
        d.finish()
    };
    let mut rounds: Vec<(f64, f64)> = (0..env("BENCH_ROUNDS", 7))
        .map(|_| {
            let t = Telemetry::new();
            t.in_scope(|| {
                for _ in 0..4 {
                    for q in &queries {
                        s.search(&view, q).unwrap();
                    }
                }
            });
            let snap = t.snapshot();
            let c = |name| snap.counter(name, &[("clause", "text")]).unwrap() as f64;
            let clauses = c(CLAUSES);
            (
                c(CLAUSE_CPU_MICROS) / clauses / 1000.0,
                c(CLAUSE_WALL_MICROS) / clauses / 1000.0,
            )
        })
        .collect();
    rounds.sort_by(|a, b| a.0.total_cmp(&b.0));
    println!(
        "{n} docs, Segments of {segments:?} seqs, block {block}, {cores} cores: text clause CPU \
         ms min {:.3} median {:.3}, wall ms median {:.3}; hits digest {digest:016x}",
        rounds[0].0,
        rounds[rounds.len() / 2].0,
        rounds[rounds.len() / 2].1
    );
}

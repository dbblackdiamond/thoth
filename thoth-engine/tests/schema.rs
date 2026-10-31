//! Online schema changes (ds2.9): definitions added, replaced and dropped on a Shard that
//! already has Segments, backfilled from Projections, `IndexNotReady` until Active, retired
//! definitions' files removed, field slots, and the vectors ingest refuses.
mod common;
use ciborium::Value;
use common::derived::*;
use common::search::*;
use common::*;
use std::sync::Arc;
use thoth_engine::derived::{
    Deriver, IndexBuildError, SegmentBuild, SegmentIndexBuild, SegmentIndexBuilder, Step,
};
use thoth_engine::log::{AppendError, SearchView, Shard};
use thoth_engine::manifest::SegmentIndex;
use thoth_engine::schema::{IndexState, SchemaChange, SchemaError};
use thoth_engine::search::{
    AnalyzerConfig, FieldBoost, Filter, FilterValue, IndexDefinition, Query, SearchError, Searcher,
    TextQuery,
};
use thoth_engine::visibility::{submit_delete_job, VisibilityStep, VisibilityWorker};
use thoth_format::{
    encode_payload, DocKey, InlineVector, Metric, PayloadEncoding, Put, RecordBody,
};

const COLORS: [&str; 3] = ["red", "green", "blue"];

fn put_doc(pk: &str, fields: &[(u16, Value)], vectors: Vec<InlineVector>) -> RecordBody {
    RecordBody::Put(Put {
        pk: pk.into(),
        vectors,
        payload_encoding: PayloadEncoding::Cbor,
        payload: encode_payload(fields),
    })
}

fn doc(i: usize) -> RecordBody {
    let title = if i.is_multiple_of(2) {
        "foxes jumping"
    } else {
        "lazy dogs"
    };
    put_doc(
        &format!("pk-{i}"),
        &[
            (TITLE, Value::Text(title.into())),
            (BODY, Value::Text(format!("body {i}"))),
            (TAG, Value::Text(COLORS[i % 3].into())),
            (NUM, Value::Integer((i as i64).into())),
        ],
        vec![],
    )
}

/// Sealed Packs `rounds` of 8 documents each, two of them upserts of the round before's.
fn ingest(h: &Harness, shard: &Shard, rounds: std::ops::Range<usize>) {
    for r in rounds {
        let batch = (0..8).map(|i| doc(r * 6 + i)).collect();
        append(shard, &format!("op-{r}"), batch).unwrap();
        seal_now(h, shard);
    }
}

fn steps(d: &mut Deriver) -> Vec<Step> {
    let mut out = Vec::new();
    for _ in 0..1000 {
        match d.step().unwrap() {
            Step::Idle => return out,
            Step::BackedOff => panic!("unexpected backoff"),
            s => out.push(s),
        }
    }
    panic!("the Deriver never goes idle: {:?}", &out[out.len() - 4..]);
}

fn state(shard: &Shard, id: u64) -> IndexState {
    shard.pin().manifest().index_state(id).unwrap()
}

fn title_query(text: &str) -> Query {
    Query {
        text: Some(TextQuery {
            text: text.into(),
            fields: vec![FieldBoost {
                field_id: TITLE,
                boost: 1.0,
            }],
        }),
        top_k: 100,
        ..Default::default()
    }
}

fn keys(r: &thoth_engine::search::Results) -> Vec<DocKey> {
    r.hits.iter().map(|h| h.doc_key).collect()
}

fn index_files_of(h: &Harness, definition_id: u64) -> Vec<String> {
    let prefix = format!("d{definition_id}-");
    std::fs::read_dir(h.root.join("indexes"))
        .unwrap()
        .map(|e| e.unwrap().file_name().into_string().unwrap())
        .filter(|n| n.starts_with(&prefix))
        .collect()
}

#[test]
fn a_definition_added_online_is_backfilled_from_projections_and_serves_once_active() {
    let h = harness_with(search_config(64));
    let fs = Arc::new(ReadCountingFs::default());
    let shard = h.open(fs.clone());
    let s = Searcher::new(
        &shard,
        vec![IndexDefinition::text(BODY, AnalyzerConfig::default())],
        &h.config,
    )
    .unwrap();
    ingest(&h, &shard, 0..3);
    let mut d = deriver_for(&h, &shard, &s);
    derive_all(&mut d, &shard);
    let segments = shard.pin().manifest().segments.len();
    assert!(segments >= 3, "{segments} Segments");

    let title = shard
        .add_index(IndexDefinition::text(TITLE, AnalyzerConfig::default()))
        .unwrap();
    let tag = shard.add_index(IndexDefinition::filter(TAG)).unwrap();
    assert_eq!(state(&shard, title), IndexState::Registered);
    let r = s.search(&shard.search_view(), &title_query("fox"));
    assert!(
        matches!(r, Err(SearchError::IndexNotReady { field_id: TITLE, definition_id }) if definition_id == title),
        "{r:?}"
    );
    let partial = s
        .search_partial(&shard.search_view(), &title_query("fox"))
        .unwrap();
    assert!(partial.hits.is_empty() && partial.incomplete);

    let packs = fs.bytes_read_under(&h.segments());
    let first = match d.step().unwrap() {
        Step::Refreshed {
            segment_id,
            definition_id,
        } => {
            assert_eq!(definition_id, title);
            segment_id
        }
        s => panic!("expected a backfill, got {s:?}"),
    };
    assert_eq!(state(&shard, title), IndexState::Backfilling);
    // A partial search reads the one Segment the definition covers, and says so.
    let partial = s
        .search_partial(&shard.search_view(), &title_query("fox"))
        .unwrap();
    assert!(partial.incomplete);
    let m = shard.pin().manifest().clone();
    let seg = m.segments.iter().find(|x| x.segment_id == first).unwrap();
    assert!(!partial.hits.is_empty());
    assert!(partial
        .hits
        .iter()
        .all(|h| (seg.first_seq..=seg.last_seq).contains(&h.doc_key.put_seq)));
    assert!(matches!(
        s.search(&shard.search_view(), &title_query("fox")),
        Err(SearchError::IndexNotReady { .. })
    ));

    let backfills = steps(&mut d);
    assert_eq!(backfills.len(), 2 * segments - 1, "{backfills:?}");
    assert!(backfills
        .iter()
        .all(|s| matches!(s, Step::Refreshed { .. })));
    assert_eq!(
        fs.bytes_read_under(&h.segments()),
        packs,
        "a backfill reads Projections, never Packs"
    );
    assert_eq!(state(&shard, title), IndexState::Active);
    assert_eq!(state(&shard, tag), IndexState::Active);
    let got = s.search(&shard.search_view(), &title_query("fox")).unwrap();
    assert!(!got.incomplete);
    let want = bm25_reference(&shard, &h.config, &title_query("fox").text.unwrap());
    assert!(!want.is_empty());
    assert_matches_reference(&got.hits, &want, "backfilled BM25");
    let red = Filter::Eq {
        field_id: TAG,
        value: FilterValue::Text("red".into()),
    };
    let got = s
        .search(
            &shard.search_view(),
            &Query {
                filter: Some(red.clone()),
                top_k: 100,
                ..Default::default()
            },
        )
        .unwrap();
    assert_eq!(keys(&got), filter_reference(&shard, Some(&red)));

    // New Segments carry it from the start.
    ingest(&h, &shard, 3..4);
    let built = steps(&mut d);
    assert!(matches!(built[..], [Step::Built { .. }]), "{built:?}");
    assert_eq!(state(&shard, title), IndexState::Active);
}

#[test]
fn a_replacement_serves_only_once_complete_and_the_old_definition_is_dropped() {
    let h = harness_with(search_config(64));
    let shard = h.open_real();
    let s = searcher(&h, &shard);
    let stemmed = IndexDefinition::text(TITLE, AnalyzerConfig::default()).definition_id();
    ingest(&h, &shard, 0..3);
    let mut d = deriver_for(&h, &shard, &s);
    derive_all(&mut d, &shard);
    let fox = |view: &SearchView| {
        keys(
            &s.search(view, &title_query("fox"))
                .expect("the old definition serves"),
        )
    };
    let stemmed_hits = fox(&shard.search_view());
    assert!(!stemmed_hits.is_empty(), "stemming makes foxes match fox");

    let unstemmed = shard
        .add_index(IndexDefinition::text(
            TITLE,
            AnalyzerConfig {
                stemmer: None,
                ..Default::default()
            },
        ))
        .unwrap();
    let old = shard.search_view();
    assert!(matches!(d.step().unwrap(), Step::Refreshed { .. }));
    // Half built: the stemmed definition still answers, completely.
    assert_eq!(state(&shard, stemmed), IndexState::Active);
    assert_eq!(state(&shard, unstemmed), IndexState::Backfilling);
    assert_eq!(fox(&shard.search_view()), stemmed_hits);

    let rest = steps(&mut d);
    assert_eq!(
        rest.last(),
        Some(&Step::Dropped {
            definitions: vec![stemmed]
        }),
        "{rest:?}"
    );
    assert_eq!(state(&shard, stemmed), IndexState::Retired);
    assert_eq!(state(&shard, unstemmed), IndexState::Active);
    assert!(shard
        .pin()
        .manifest()
        .segments
        .iter()
        .all(|s| s.indexes.iter().all(|i| i.definition_id != stemmed)));
    assert!(fox(&shard.search_view()).is_empty(), "unstemmed now");
    assert!(!keys(
        &s.search(&shard.search_view(), &title_query("foxes"))
            .unwrap()
    )
    .is_empty());
    // A view taken before keeps its definition and files.
    assert_eq!(fox(&old), stemmed_hits);
    shard.add_field(99).unwrap();
    shard.gc().unwrap();
    assert!(
        !index_files_of(&h, stemmed).is_empty(),
        "pinned by the old view"
    );
    assert_eq!(fox(&old), stemmed_hits);
    drop(old);
    shard.gc().unwrap();
    assert_eq!(index_files_of(&h, stemmed), Vec::<String>::new());
    // Nothing builds the retired definition again, though the Deriver was handed its builder.
    ingest(&h, &shard, 3..4);
    assert!(matches!(steps(&mut d)[..], [Step::Built { .. }]));
    assert_eq!(index_files_of(&h, stemmed), Vec::<String>::new());
}

#[test]
fn a_dropped_index_and_an_orphaned_field_stop_serving_at_once_and_can_come_back() {
    let h = harness_with(search_config(64));
    let shard = h.open_real();
    let s = searcher(&h, &shard);
    ingest(&h, &shard, 0..2);
    let mut d = deriver_for(&h, &shard, &s);
    derive_all(&mut d, &shard);
    let tag = IndexDefinition::filter(TAG).definition_id();
    let red = Query {
        filter: Some(Filter::Eq {
            field_id: TAG,
            value: FilterValue::Text("red".into()),
        }),
        top_k: 100,
        ..Default::default()
    };
    let before = keys(&s.search(&shard.search_view(), &red).unwrap());
    shard.drop_index(tag).unwrap();
    assert!(matches!(
        s.search(&shard.search_view(), &red),
        Err(SearchError::NotIndexed { field_id: TAG, .. })
    ));
    assert_eq!(
        steps(&mut d),
        vec![Step::Dropped {
            definitions: vec![tag]
        }]
    );
    assert!(matches!(
        shard.drop_index(12345),
        Err(SchemaError::Refused(_))
    ));
    // Registered again: backfilled again, same answers.
    shard.add_index(IndexDefinition::filter(TAG)).unwrap();
    assert_eq!(state(&shard, tag), IndexState::Registered);
    steps(&mut d);
    assert_eq!(state(&shard, tag), IndexState::Active);
    assert_eq!(keys(&s.search(&shard.search_view(), &red).unwrap()), before);

    // Orphaning a field retires its definitions; its id stays its own.
    shard.orphan_field(BODY).unwrap();
    assert!(!shard.schema().fields.contains(&BODY));
    let body = Query {
        text: Some(TextQuery {
            text: "body".into(),
            fields: vec![FieldBoost {
                field_id: BODY,
                boost: 1.0,
            }],
        }),
        top_k: 10,
        ..Default::default()
    };
    assert!(matches!(
        s.search(&shard.search_view(), &body),
        Err(SearchError::NotIndexed { field_id: BODY, .. })
    ));
    let body_id = IndexDefinition::text(BODY, AnalyzerConfig::default()).definition_id();
    assert_eq!(state(&shard, body_id), IndexState::Retired);
    // Making a Searcher with it registers it again.
    let again = searcher(&h, &shard);
    assert!(shard.schema().fields.contains(&BODY));
    steps(&mut d);
    assert_eq!(state(&shard, body_id), IndexState::Active);
    assert_eq!(
        again
            .search(&shard.search_view(), &body)
            .unwrap()
            .hits
            .len(),
        10
    );
}

#[test]
fn a_shard_has_at_most_4096_active_fields_and_an_orphaned_one_frees_its_slot() {
    let h = harness();
    let shard = h.open_real();
    shard
        .change_schema((0..4096u16).map(SchemaChange::AddField).collect())
        .unwrap();
    let id = shard.pin().manifest().manifest_id;
    assert!(matches!(
        shard.add_field(4096),
        Err(SchemaError::Refused(_))
    ));
    assert!(matches!(
        shard.add_index(IndexDefinition::filter(5000)),
        Err(SchemaError::Refused(_))
    ));
    assert_eq!(shard.pin().manifest().manifest_id, id, "nothing published");
    shard.add_field(7).unwrap();
    shard.orphan_field(0).unwrap();
    shard.add_field(4096).unwrap();
    let fields = shard.schema().fields;
    assert_eq!(fields.len(), 4096);
    assert!(fields.contains(&4096) && !fields.contains(&0));
    // A change list applies whole or not at all.
    let r = shard.change_schema(vec![
        SchemaChange::OrphanField(1),
        SchemaChange::AddField(5000),
        SchemaChange::AddField(5001),
    ]);
    assert!(matches!(r, Err(SchemaError::Refused(_))), "{r:?}");
    assert!(shard.schema().fields.contains(&1));
}

#[test]
fn ingest_refuses_vectors_a_registered_vector_definition_would_skip() {
    let h = harness();
    let shard = h.open_real();
    let v = |field_id, values: Vec<f32>| InlineVector { field_id, values };
    let one = |pk: &str, vectors| put_doc(pk, &[], vectors);
    // Unregistered: anything goes, as before.
    append(&shard, "free", vec![one("a", vec![v(DENSE, vec![1.0; 3])])]).unwrap();
    let id = shard
        .add_index(IndexDefinition::vector(DENSE, 4, Metric::L2))
        .unwrap();
    let committed = shard.committed_seq();
    for (what, vectors) in [
        ("other dims", vec![v(DENSE, vec![1.0; 3])]),
        ("NaN", vec![v(DENSE, vec![1.0, f32::NAN, 0.0, 0.0])]),
        (
            "infinite",
            vec![v(DENSE, vec![f32::INFINITY, 0.0, 0.0, 0.0])],
        ),
        (
            "the second of two",
            vec![v(SPARSE, vec![1.0; 2]), v(DENSE, vec![1.0; 5])],
        ),
    ] {
        let r = append(&shard, what, vec![one("ok", vec![]), one("b", vectors)]);
        assert!(
            matches!(
                r,
                Err(AppendError::InvalidVector {
                    field_id: DENSE,
                    ..
                })
            ),
            "{what}: {r:?}"
        );
    }
    assert_eq!(shard.committed_seq(), committed, "nothing was appended");
    append(
        &shard,
        "fine",
        vec![one(
            "c",
            vec![v(DENSE, vec![0.5; 4]), v(SPARSE, vec![1.0; 9])],
        )],
    )
    .unwrap();
    // Another metric of the same dims may join; other dims may not.
    shard
        .add_index(IndexDefinition::vector(DENSE, 4, Metric::Cosine))
        .unwrap();
    assert!(matches!(
        shard.add_index(IndexDefinition::vector(DENSE, 8, Metric::L2)),
        Err(SchemaError::Refused(_))
    ));
    // Dropped, its field accepts other dims again.
    let cosine = IndexDefinition::vector(DENSE, 4, Metric::Cosine).definition_id();
    shard.drop_index(id).unwrap();
    shard.drop_index(cosine).unwrap();
    append(
        &shard,
        "after",
        vec![one("d", vec![v(DENSE, vec![1.0; 3])])],
    )
    .unwrap();
    assert!(matches!(
        Searcher::new(
            &shard,
            vec![IndexDefinition::vector(DENSE, 4, Metric::L2)],
            &h.config
        ),
        Err(SearchError::InvalidDefinitions(_))
    ));
}

#[test]
fn a_registered_vector_definition_is_built_by_the_deriver_and_backfilled() {
    let h = harness_with(derived_config(64));
    let shard = h.open_real();
    for r in 0..2u32 {
        let batch = (0..6u32)
            .map(|i| {
                let x = (r * 6 + i) as f32;
                put_doc(
                    &format!("v-{r}-{i}"),
                    &[],
                    vec![InlineVector {
                        field_id: DENSE,
                        values: vec![x, 1.0, 0.0, 0.0],
                    }],
                )
            })
            .collect();
        append(&shard, &format!("op-{r}"), batch).unwrap();
        seal_now(&h, &shard);
    }
    let mut d = Deriver::new(&shard, shard.index_build_pool(), vec![], h.config.clone()).unwrap();
    steps(&mut d);
    let def = thoth_engine::vector::VectorDefinition::new(DENSE, 4, Metric::L2);
    let id = shard
        .add_index(IndexDefinition::vector(DENSE, 4, Metric::L2))
        .unwrap();
    assert_eq!(id, def.definition_id);
    let index = thoth_engine::vector::VectorIndex::open(&shard, def, &h.config).unwrap();
    // Before a Codebook nothing is stale: the Segments are searched exactly.
    assert!(steps(&mut d).is_empty());
    let mut c = h.config.clone();
    c.vector.ivf_list_count = 2;
    c.vector.training_sample_vectors = 12;
    let cb = thoth_engine::vector::VectorIndex::open(&shard, def, &c)
        .unwrap()
        .train(&shard, &shard.index_build_pool())
        .unwrap();
    index.install(&shard, cb).unwrap();
    let built = steps(&mut d);
    assert_eq!(
        built.len(),
        shard.pin().manifest().segments.len(),
        "{built:?}"
    );
    assert!(built
        .iter()
        .all(|s| matches!(s, Step::Refreshed { definition_id, .. } if *definition_id == id)));
    assert_eq!(state(&shard, id), IndexState::Active);
    let hits = index
        .search(&shard.search_view(), &[3.0, 1.0, 0.0, 0.0], 3)
        .unwrap();
    assert_eq!(hits.hits.len(), 3);
}

/// A Puts-reading definition registered by no schema, stale wherever it has no entry: records
/// each entry it is given and whether its Put holds a payload field.
#[derive(Default)]
struct Late(Arc<std::sync::Mutex<Vec<(u32, DocKey, bool)>>>);

struct LateBuild(Arc<std::sync::Mutex<Vec<(u32, DocKey, bool)>>>);

impl SegmentIndexBuilder for Late {
    fn definition_id(&self) -> u64 {
        424242
    }

    fn begin(&self, _: &SegmentBuild) -> Result<Box<dyn SegmentIndexBuild>, IndexBuildError> {
        Ok(Box::new(LateBuild(Arc::clone(&self.0))))
    }

    fn is_stale(&self, index: Option<&SegmentIndex>) -> bool {
        index.is_none()
    }
}

impl SegmentIndexBuild for LateBuild {
    fn add(&mut self, ordinal: u32, doc_key: DocKey, put: &Put) -> Result<(), IndexBuildError> {
        let held = !thoth_format::decode_payload(&put.payload)
            .unwrap()
            .is_empty();
        self.0.lock().unwrap().push((ordinal, doc_key, held));
        Ok(())
    }

    fn finish(
        self: Box<Self>,
        out: &mut thoth_engine::derived::IndexOutput<'_>,
    ) -> Result<(), IndexBuildError> {
        out.write("keys", b"")?;
        Ok(())
    }
}

#[test]
fn a_rebuild_over_a_rowset_whose_dead_revisions_compaction_dropped_skips_them() {
    let h = harness_with(search_config(64));
    let shard = h.open_real();
    let s = Searcher::new(
        &shard,
        vec![IndexDefinition::text(BODY, AnalyzerConfig::default())],
        &h.config,
    )
    .unwrap();
    let mut d = deriver_for(&h, &shard, &s);
    // Round 2 upserts every other key of round 0: its Segment holds dead and live entries.
    for round in 0..3 {
        let batch = (0..8).map(|i| doc([i, 100 + i, 2 * i][round])).collect();
        append(&shard, &format!("op-{round}"), batch).unwrap();
        seal_now(&h, &shard);
    }
    derive_all(&mut d, &shard);
    flush_for_compaction(&shard, &h.config);
    let inputs: Vec<u64> = shard.packs().iter().map(|p| p.pack_id).collect();
    let outcome = shard.compact_packs(&inputs).unwrap();
    assert!(
        matches!(&outcome, thoth_engine::log::CompactionOutcome::Compacted(r) if r.dead_puts == 4),
        "{outcome:?}"
    );
    let (m, view) = (shard.pin().manifest().clone(), shard.search_view());
    let (mut all, mut live) = (Vec::new(), Vec::new());
    for seg in &m.segments {
        let info = m
            .rowsets
            .iter()
            .find(|r| r.rowset_id == seg.rowset_id)
            .unwrap();
        for (o, k) in shard
            .derived_files()
            .rowset(info)
            .unwrap()
            .doc_keys()
            .unwrap()
            .into_iter()
            .enumerate()
        {
            let current = view.is_current(k).unwrap();
            all.push((o as u32, k, current));
            if current {
                live.push(k);
            }
        }
    }
    drop(view);
    assert_eq!((all.len(), live.len()), (24, 20));
    // From the Packs (a Puts-reading definition), then from Projections (text).
    let late = Late::default();
    let seen = Arc::clone(&late.0);
    let mut d2 = Deriver::new(
        &shard,
        shard.index_build_pool(),
        vec![Arc::new(late)],
        h.config.clone(),
    )
    .unwrap();
    let title = shard
        .add_index(IndexDefinition::text(TITLE, AnalyzerConfig::default()))
        .unwrap();
    let done = steps(&mut d2);
    assert_eq!(done.len(), 6, "{done:?}");
    // Every entry in ordinal order; the dropped dead ones hold nothing.
    assert_eq!(*seen.lock().unwrap(), all);
    assert_eq!(state(&shard, title), IndexState::Active);
    let mut got = keys(
        &s.search(&shard.search_view(), &title_query("dogs"))
            .unwrap(),
    );
    got.sort();
    let puts: std::collections::HashMap<u64, Put> =
        puts_through(&shard, u64::MAX).into_iter().collect();
    let dogs: Vec<DocKey> = live
        .iter()
        .filter(|k| values(&puts[&k.put_seq], TITLE) == [Value::Text("lazy dogs".into())])
        .copied()
        .collect();
    assert_eq!(got, dogs);
}

#[test]
fn the_schema_survives_a_reopen_and_the_backfill_resumes() {
    let h = harness_with(search_config(64));
    let title;
    {
        let shard = h.open_real();
        let s = searcher(&h, &shard);
        ingest(&h, &shard, 0..2);
        derive_all(&mut deriver_for(&h, &shard, &s), &shard);
        title = shard
            .add_index(IndexDefinition::text(
                TITLE,
                AnalyzerConfig {
                    stemmer: None,
                    ..Default::default()
                },
            ))
            .unwrap();
        shard
            .drop_index(IndexDefinition::filter(NUM).definition_id())
            .unwrap();
        let mut d = deriver_for(&h, &shard, &s);
        assert!(matches!(d.step().unwrap(), Step::Dropped { .. }));
        assert!(matches!(d.step().unwrap(), Step::Refreshed { .. }));
    }
    let shard = h.open_real();
    let schema = shard.schema();
    assert!(schema.index(title).is_some_and(|i| !i.retired));
    assert!(schema
        .index(IndexDefinition::filter(NUM).definition_id())
        .is_some_and(|i| i.retired));
    assert_eq!(state(&shard, title), IndexState::Backfilling);
    // A Searcher registers only what it is made with: not the dropped filter.
    let s = Searcher::new(
        &shard,
        vec![IndexDefinition::text(TITLE, AnalyzerConfig::default())],
        &h.config,
    )
    .unwrap();
    let mut d = deriver_for(&h, &shard, &s);
    steps(&mut d);
    assert_eq!(state(&shard, title), IndexState::Active);
    assert_eq!(
        state(
            &shard,
            IndexDefinition::text(TITLE, AnalyzerConfig::default()).definition_id()
        ),
        IndexState::Retired,
        "registered before the unstemmed one, which completed: replaced"
    );
    assert!(keys(&s.search(&shard.search_view(), &title_query("fox")).unwrap()).is_empty());
}

#[test]
fn a_delete_job_on_a_backfilling_filter_resolves_from_the_payloads() {
    let h = harness_with(search_config(64));
    let shard = h.open_real();
    let s = Searcher::new(
        &shard,
        vec![IndexDefinition::text(BODY, AnalyzerConfig::default())],
        &h.config,
    )
    .unwrap();
    ingest(&h, &shard, 0..3);
    derive_all(&mut deriver_for(&h, &shard, &s), &shard);
    // The filter on TAG is registered but covers no Segment yet.
    let with_tag =
        Arc::new(Searcher::new(&shard, vec![IndexDefinition::filter(TAG)], &h.config).unwrap());
    let red = Filter::Eq {
        field_id: TAG,
        value: FilterValue::Text("red".into()),
    };
    let reds = filter_reference(&shard, Some(&red));
    assert!(!reds.is_empty());
    block_on(submit_delete_job(&shard, &h.config, 1, &red)).unwrap();
    let mut w = VisibilityWorker::new(&shard, Some(with_tag), h.config.clone()).unwrap();
    for _ in 0..1000 {
        if w.step(&shard).unwrap() == VisibilityStep::Idle {
            break;
        }
    }
    assert!(shard.pin().manifest().visibility.pending_jobs.is_empty());
    let all = s
        .search(
            &shard.search_view(),
            &Query {
                top_k: 1000,
                ..Default::default()
            },
        )
        .unwrap();
    assert!(!all.hits.is_empty());
    assert!(all.hits.iter().all(|hit| !reds.contains(&hit.doc_key)));
}

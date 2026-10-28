//! The derived worker: eager Projections of every field, one Segment and Rowset per sealed
//! Pack, size-tiered merges that rebuild every Index definition in lockstep, budget backoff,
//! pause and catch-up.
mod common;
use ciborium::Value;
use common::derived::*;
use common::*;
use proptest::prelude::*;
use std::collections::BTreeMap;
use std::sync::Arc;
use thoth_engine::derived::{
    intersect, metric_names, DerivedWorker, Deriver, IndexBuildPool, SegmentIndexBuilder,
    SegmentMatches, Step,
};
use thoth_engine::log::Shard;
use thoth_engine::manifest::rowset_path;
use thoth_engine::telemetry::Telemetry;
use thoth_format::{encode_payload, InlineVector, PayloadEncoding, Put, RecordBody, VectorLayout};

fn deriver(h: &Harness, shard: &Shard, builders: Vec<Arc<dyn SegmentIndexBuilder>>) -> Deriver {
    Deriver::new(shard, shard.index_build_pool(), builders, h.config.clone()).unwrap()
}

fn until_idle(d: &mut Deriver) -> Vec<Step> {
    let mut steps = Vec::new();
    loop {
        match d.step().unwrap() {
            Step::Idle => return steps,
            Step::BackedOff => panic!("unexpected backoff"),
            s => steps.push(s),
        }
    }
}

/// A random document: payload fields 0..6 of every CBOR shape, and two vector fields, one
/// usually present (dense) and one rarely (sparse), sometimes of the wrong dimensions.
fn value() -> impl Strategy<Value = Value> {
    let leaf = prop_oneof![
        Just(Value::Null),
        any::<bool>().prop_map(Value::Bool),
        any::<i64>().prop_map(|i| Value::Integer(i.into())),
        any::<u64>().prop_map(|i| Value::Integer(i.into())),
        any::<f64>().prop_map(Value::Float),
        "[a-z é]{0,12}".prop_map(Value::Text),
        proptest::collection::vec(any::<u8>(), 0..8).prop_map(Value::Bytes),
        proptest::collection::vec(any::<f32>(), 0..4).prop_map(|v| Value::Tag(
            85,
            Box::new(Value::Bytes(
                v.iter().flat_map(|f| f.to_le_bytes()).collect()
            ))
        )),
    ];
    leaf.prop_recursive(2, 12, 4, |inner| {
        prop_oneof![
            proptest::collection::vec(inner.clone(), 0..4).prop_map(Value::Array),
            proptest::collection::vec((0u8..3, inner), 0..3).prop_map(|kv| Value::Map(
                kv.into_iter()
                    .map(|(k, v)| (Value::Integer(k.into()), v))
                    .collect()
            )),
        ]
    })
}

#[derive(Debug, Clone)]
enum Mutation {
    Put {
        pk: u8,
        fields: BTreeMap<u16, Value>,
        dense: Option<Vec<f32>>,
        sparse: Option<Vec<f32>>,
    },
    Delete(u8),
}

fn mutation() -> impl Strategy<Value = Mutation> {
    let dims = |d: usize| {
        prop_oneof![
            19 => proptest::collection::vec(-10f32..10.0, d),
            1 => proptest::collection::vec(-10f32..10.0, d + 1),
        ]
    };
    prop_oneof![
        9 => (
            0u8..24,
            proptest::collection::btree_map(0u16..6, value(), 0..5),
            proptest::option::weighted(0.9, dims(4)),
            proptest::option::weighted(0.15, dims(3)),
        )
            .prop_map(|(pk, fields, dense, sparse)| Mutation::Put { pk, fields, dense, sparse }),
        1 => (0u8..24).prop_map(Mutation::Delete),
    ]
}

fn record(m: &Mutation) -> RecordBody {
    match m {
        Mutation::Put {
            pk,
            fields,
            dense,
            sparse,
        } => {
            let fields: Vec<(u16, Value)> = fields.clone().into_iter().collect();
            let vectors = [(DENSE, dense), (SPARSE, sparse)]
                .into_iter()
                .filter_map(|(field_id, v)| {
                    v.clone().map(|values| InlineVector { field_id, values })
                })
                .collect();
            RecordBody::Put(Put {
                pk: format!("pk-{pk}").into_bytes(),
                vectors,
                payload_encoding: PayloadEncoding::Cbor,
                payload: encode_payload(&fields),
            })
        }
        Mutation::Delete(pk) => delete(&format!("pk-{pk}")),
    }
}

fn ingest(h: &Harness, shard: &Shard, batches: &[Vec<Mutation>]) {
    for (i, b) in batches.iter().enumerate() {
        append(shard, &format!("op-{i}"), b.iter().map(record).collect()).unwrap();
    }
    seal_now(h, shard);
}

proptest! {
    #![proptest_config(ProptestConfig { cases: 8, ..ProptestConfig::default() })]

    #[test]
    fn projection_values_equal_the_canonical_payload_for_every_field_and_every_put(
        batches in proptest::collection::vec(proptest::collection::vec(mutation(), 1..4), 20..60),
    ) {
        let h = harness_with(derived_config(64));
        let shard = h.open_real();
        ingest(&h, &shard, &batches);
        // A tail after the last seal: never projected.
        append(&shard, "tail", vec![put("tail", &encode_payload(&[(0, Value::Null)]))]).unwrap();
        let mut d = deriver(&h, &shard, vec![]);
        let steps = until_idle(&mut d);
        prop_assert_eq!(steps.len(), shard.packs().len(), "one Segment per sealed Pack");
        check_projections(&shard);
        check_rowsets(&shard, false);
    }
}

#[test]
fn vector_projections_are_dense_where_most_puts_have_the_field_and_sparse_elsewhere() {
    let h = harness_with(derived_config(64));
    let shard = h.open_real();
    let batches: Vec<Vec<Mutation>> = (0..40)
        .map(|i| {
            vec![Mutation::Put {
                pk: i as u8,
                fields: BTreeMap::new(),
                dense: Some(vec![i as f32; 4]),
                sparse: (i % 7 == 0).then(|| vec![-(i as f32); 3]),
            }]
        })
        .collect();
    ingest(&h, &shard, &batches);
    let mut d = deriver(&h, &shard, vec![]);
    until_idle(&mut d);
    let pin = shard.pin();
    let files = shard.derived_files();
    let (mut dense, mut sparse) = (0, 0);
    for chunk in &pin.manifest().projections {
        if let Some(v) = files.vectors(chunk, DENSE).unwrap() {
            // One Put per Batch: Seqs go BatchStart, Put, BatchCommit, so 1 in 3 is a Put.
            assert_eq!(v.layout(), VectorLayout::Sparse, "fill 1/3 is below 0.5");
            dense += 1;
        }
        if let Some(v) = files.vectors(chunk, SPARSE).unwrap() {
            assert_eq!(v.layout(), VectorLayout::Sparse);
            sparse += 1;
        }
    }
    assert!(dense > 0 && sparse > 0);
    check_projections(&shard);

    // Many Puts per Batch: nearly every put_seq is a Put, so the dense field is dense.
    let h = harness_with(derived_config(64));
    let shard = h.open_real();
    let batch: Vec<Mutation> = (0..8)
        .map(|i| Mutation::Put {
            pk: i,
            fields: BTreeMap::new(),
            dense: Some(vec![i as f32; 4]),
            sparse: None,
        })
        .collect();
    ingest(&h, &shard, &vec![batch; 12]);
    let mut d = deriver(&h, &shard, vec![]);
    until_idle(&mut d);
    let pin = shard.pin();
    let layouts: Vec<_> = pin
        .manifest()
        .projections
        .iter()
        .filter_map(|c| shard.derived_files().vectors(c, DENSE).unwrap())
        .map(|v| v.layout())
        .collect();
    assert!(layouts.contains(&VectorLayout::Dense), "{layouts:?}");
    check_projections(&shard);
}

#[test]
fn a_duplicated_field_is_invalid_and_an_undecodable_payload_never_commits() {
    let h = harness_with(derived_config(64));
    let shard = h.open_real();
    // A CBOR map with field 0 twice decodes, so it commits; a payload that is not CBOR does not.
    let dup = vec![0xa2, 0x00, 0x01, 0x00, 0x02];
    let raw = |pk: &str, payload: Vec<u8>| {
        RecordBody::Put(Put {
            pk: pk.into(),
            vectors: vec![],
            payload_encoding: PayloadEncoding::Cbor,
            payload,
        })
    };
    assert!(matches!(
        append(&shard, "junk", vec![raw("junk", vec![0xff, 0x00])]),
        Err(thoth_engine::log::AppendError::Refused(_))
    ));
    let ack = append(&shard, "a", vec![raw("dup", dup)]).unwrap();
    seal_now(&h, &shard);
    let mut d = deriver(&h, &shard, vec![]);
    until_idle(&mut d);
    let pin = shard.pin();
    let chunk = &pin.manifest().projections[0];
    let p = shard.derived_files().field(chunk, 0).unwrap().unwrap();
    assert_eq!(
        p.get(ack.first_seq + 1),
        Some(thoth_format::Projected::Invalid)
    );
    check_rowsets(&shard, false);
}

fn upserting_batches(n: usize) -> Vec<Vec<Mutation>> {
    (0..n)
        .map(|i| {
            let mut b = vec![Mutation::Put {
                pk: (i % 10) as u8,
                fields: [
                    (0, Value::Integer((i as i64).into())),
                    (1, Value::Text(format!("{i} ").repeat(40))),
                ]
                .into(),
                dense: Some(vec![i as f32; 4]),
                sparse: None,
            }];
            if i % 9 == 4 {
                b.push(Mutation::Delete(((i + 3) % 10) as u8));
            }
            b
        })
        .collect()
}

#[test]
fn merges_drop_dead_revisions_and_rebuild_every_definition_in_lockstep() {
    let h = harness_with(derived_config(2));
    let telemetry = Telemetry::new();
    let shard = telemetry.in_scope(|| h.open_real());
    ingest(&h, &shard, &upserting_batches(60));
    assert!(shard.packs().len() >= 4, "{} Packs", shard.packs().len());
    let (a, b) = (RecordingBuilder::new(1), RecordingBuilder::new(2));
    let builders: Vec<Arc<dyn SegmentIndexBuilder>> =
        vec![Arc::new(Shared(a.clone())), Arc::new(Shared(b.clone()))];
    let mut d = telemetry.in_scope(|| deriver(&h, &shard, builders));
    let steps = until_idle(&mut d);
    let merges: Vec<_> = steps
        .iter()
        .filter(|s| matches!(s, Step::Merged { .. }))
        .collect();
    assert!(!merges.is_empty(), "{steps:?}");
    assert!(
        steps
            .iter()
            .any(|s| matches!(s, Step::Merged { dropped, .. } if *dropped > 0)),
        "upserts leave dead revisions to drop: {steps:?}"
    );
    let pin = shard.pin();
    let m = pin.manifest();
    assert!(
        m.segments.iter().any(|s| s.tier >= 2),
        "tiers compound: {:?}",
        m.segments
    );
    let fan_in = h.config.segments.merge_fan_in as usize;
    for tier in 0..4 {
        assert!(m.segments.iter().filter(|s| s.tier == tier).count() < fan_in);
    }
    check_rowsets(&shard, true);
    // Every definition was built over exactly each live Segment's Rowset, in ordinal order.
    let files = shard.derived_files();
    for s in &m.segments {
        let keys = files
            .rowset(
                m.rowsets
                    .iter()
                    .find(|r| r.rowset_id == s.rowset_id)
                    .unwrap(),
            )
            .unwrap()
            .doc_keys()
            .unwrap();
        assert_eq!(s.indexes.len(), 2);
        for (builder, index) in [&a, &b].iter().zip(&s.indexes) {
            assert_eq!(index.definition_id, builder.id);
            assert_eq!(index.rowset_id, s.rowset_id, "shared-rowset rule");
            let built = builder.builds.lock().unwrap();
            let built = built.iter().find(|x| x.segment_id == s.segment_id).unwrap();
            assert_eq!(built.rowset_id, s.rowset_id);
            assert_eq!(built.doc_keys, keys);
            let on_disk = std::fs::read(h.root.join(&index.files[0])).unwrap();
            assert_eq!(
                on_disk,
                keys.iter().flat_map(|k| k.encode()).collect::<Vec<u8>>()
            );
        }
    }
    // The merged-away Segments' files go once nothing pins them.
    drop(pin);
    shard.publish(Default::default()).unwrap();
    shard.publish(Default::default()).unwrap();
    shard.gc().unwrap();
    let live: Vec<String> = shard.pin().manifest().derived_files().collect();
    for dir in ["derived/rowsets", "indexes"] {
        for name in std::fs::read_dir(h.root.join(dir)).unwrap() {
            let rel = format!("{dir}/{}", name.unwrap().file_name().into_string().unwrap());
            assert!(live.contains(&rel), "{rel} is garbage left behind");
        }
    }
    let snap = telemetry.snapshot();
    assert_eq!(
        snap.counter(metric_names::ROWSET_JOIN_FALLBACKS, &[]),
        Some(0)
    );
    assert!(snap.counter(metric_names::SEGMENT_MERGES, &[]).unwrap() >= 1);
}

#[test]
fn a_definition_failing_mid_merge_leaves_the_old_segments_serving() {
    let h = harness_with(derived_config(2));
    let shard = h.open_real();
    ingest(&h, &shard, &upserting_batches(30));
    let a = RecordingBuilder::new(1);
    let mut d = deriver(&h, &shard, vec![Arc::new(Shared(a.clone()))]);
    // Build the first two Segments, then fail the merge they trigger.
    assert!(matches!(d.step().unwrap(), Step::Built { .. }));
    assert!(matches!(d.step().unwrap(), Step::Built { .. }));
    let before = shard.pin().manifest().clone();
    a.fail_next.store(true, std::sync::atomic::Ordering::SeqCst);
    assert!(d.step().is_err(), "the merge fails");
    let after = shard.pin().manifest().clone();
    assert_eq!(
        after.segments, before.segments,
        "the old Segments keep serving"
    );
    assert_eq!(
        after.manifest_id, before.manifest_id,
        "nothing was published"
    );
    let leftovers: Vec<_> = ["derived/rowsets", "indexes"]
        .iter()
        .flat_map(|d| std::fs::read_dir(h.root.join(d)).unwrap())
        .map(|e| e.unwrap().file_name().into_string().unwrap())
        .filter(|n| n.ends_with(".tmp"))
        .collect();
    assert!(
        leftovers.is_empty(),
        "a failed build removes its staging: {leftovers:?}"
    );
    until_idle(&mut d);
    check_rowsets(&shard, true);
}

#[test]
fn an_exhausted_index_build_pool_backs_off_and_building_resumes_once_it_has_room() {
    let h = harness_with(derived_config(64));
    let telemetry = Telemetry::new();
    let shard = telemetry.in_scope(|| h.open_real());
    ingest(&h, &shard, &upserting_batches(20));
    let pool = telemetry.in_scope(|| IndexBuildPool::new(&h.config));
    let mut d = telemetry
        .in_scope(|| Deriver::new(&shard, pool.clone(), vec![], h.config.clone()).unwrap());
    let budget = thoth_engine::config::Pool::IndexBuild.budget_bytes(&h.config);
    // Another worker holds all but less than one worker's share.
    let held = pool
        .try_reserve(budget - h.config.memory.index_build_worker_bytes + 1)
        .unwrap();
    assert_eq!(d.step().unwrap(), Step::BackedOff);
    assert_eq!(d.step().unwrap(), Step::BackedOff);
    assert_eq!(shard.pin().manifest().segment_coverage(), 0);
    let snap = telemetry.snapshot();
    assert_eq!(snap.counter(metric_names::BUDGET_BACKOFFS, &[]), Some(2));
    assert_eq!(
        snap.pool_bytes(thoth_engine::config::Pool::IndexBuild),
        Some(budget - h.config.memory.index_build_worker_bytes + 1)
    );
    drop(held);
    assert!(matches!(d.step().unwrap(), Step::Built { .. }));
    until_idle(&mut d);
    assert_eq!(
        shard.pin().manifest().segment_coverage(),
        shard.pin().manifest().canonical_checkpoint()
    );
    assert_eq!(
        telemetry
            .snapshot()
            .pool_bytes(thoth_engine::config::Pool::IndexBuild),
        Some(0)
    );
}

#[test]
fn coverage_lags_while_the_worker_is_paused_and_catches_up_afterwards() {
    let h = harness_with(derived_config(3));
    let shard = h.open_real();
    let worker = DerivedWorker::start(deriver(&h, &shard, vec![]), &h.config);
    ingest(&h, &shard, &upserting_batches(10));
    let covered = || shard.pin().manifest().segment_coverage();
    let sealed = || shard.pin().manifest().canonical_checkpoint();
    eventually("the worker covers the sealed Packs", || {
        covered() == sealed()
    });
    worker.pause();
    let paused_at = covered();
    let mut previous_projection = shard.pin().manifest().projection_coverage(0);
    for i in 0..3 {
        ingest(&h, &shard, &upserting_batches(10 + i));
        std::thread::sleep(h.config.projection.poll_interval * 5);
        assert_eq!(covered(), paused_at, "a paused worker builds nothing");
        let p = shard.pin().manifest().projection_coverage(0);
        assert!(p >= previous_projection, "coverage never regresses");
        previous_projection = p;
    }
    assert!(sealed() > paused_at, "coverage lags");
    worker.resume();
    eventually("the worker catches up", || covered() == sealed());
    assert_eq!(shard.pin().manifest().projection_coverage(0), sealed());
    drop(worker);
    check_projections(&shard);
    check_rowsets(&shard, true);
}

#[test]
fn concurrent_seals_and_derived_publishes_keep_every_read_working() {
    let h = harness_with(derived_config(2));
    let shard = h.open_real();
    let worker = DerivedWorker::start(deriver(&h, &shard, vec![]), &h.config);
    for round in 0..40 {
        let i = round % 10;
        append(
            &shard,
            &format!("op-{round}"),
            vec![put(
                &format!("pk-{i}"),
                format!("v{round} ").repeat(30).as_bytes(),
            )],
        )
        .unwrap();
        let got = shard.get(format!("pk-{i}").as_bytes()).unwrap().unwrap();
        assert_eq!(got.payload, cbor_payload(format!("v{round} ").repeat(30)));
        let view = shard.pin();
        assert!(view.manifest().segment_coverage() <= view.manifest().canonical_checkpoint());
    }
    drop(worker);
}

#[test]
fn ordinal_joins_on_one_rowset_never_take_the_doc_key_fallback_which_is_counted() {
    let h = harness_with(derived_config(2));
    let telemetry = Telemetry::new();
    let shard = telemetry.in_scope(|| h.open_real());
    ingest(&h, &shard, &upserting_batches(24));
    let mut d = telemetry.in_scope(|| deriver(&h, &shard, vec![]));
    // Pin a manifest from before the merge, to join across Rowsets on purpose.
    assert!(matches!(d.step().unwrap(), Step::Built { .. }));
    let before = shard.pin();
    let old_info = before.manifest().rowsets[0].clone();
    until_idle(&mut d);
    let pin = shard.pin();
    let m = pin.manifest();
    let files = shard.derived_files();
    let merged = m.segments.iter().find(|s| s.first_seq == 1).unwrap();
    let all = |rowset_id: u64| {
        let info = m.rowsets.iter().find(|r| r.rowset_id == rowset_id);
        let n = info.map_or(0, |r| r.doc_keys as u32);
        SegmentMatches {
            rowset_id,
            ordinals: (0..n).collect(),
        }
    };
    let even: SegmentMatches = SegmentMatches {
        rowset_id: merged.rowset_id,
        ordinals: all(merged.rowset_id)
            .ordinals
            .iter()
            .filter(|o| o % 2 == 0)
            .collect(),
    };
    let both = telemetry.in_scope(|| intersect(&files, &even, &all(merged.rowset_id)).unwrap());
    assert_eq!(both.ordinals, even.ordinals);
    assert_eq!(
        telemetry
            .snapshot()
            .counter(metric_names::ROWSET_JOIN_FALLBACKS, &[]),
        Some(0)
    );

    // Matches over the pre-merge Rowset, kept on disk by the pin.
    let old_keys = files.rowset(&old_info).unwrap().doc_keys().unwrap();
    let old_all = SegmentMatches {
        rowset_id: old_info.rowset_id,
        ordinals: (0..old_keys.len() as u32).collect(),
    };
    let joined = telemetry.in_scope(|| intersect(&files, &even, &old_all).unwrap());
    let merged_keys = files
        .rowset(
            m.rowsets
                .iter()
                .find(|r| r.rowset_id == merged.rowset_id)
                .unwrap(),
        )
        .unwrap()
        .doc_keys()
        .unwrap();
    let expected: roaring::RoaringBitmap = even
        .ordinals
        .iter()
        .filter(|&o| old_keys.contains(&merged_keys[o as usize]))
        .collect();
    assert_eq!(joined.rowset_id, merged.rowset_id);
    assert_eq!(joined.ordinals, expected);
    assert!(!expected.is_empty());
    assert_eq!(
        telemetry
            .snapshot()
            .counter(metric_names::ROWSET_JOIN_FALLBACKS, &[]),
        Some(1)
    );
}

#[test]
fn a_sealed_range_without_puts_gets_an_empty_rowset_and_a_chunk_without_files() {
    let h = harness_with(derived_config(64));
    let shard = h.open_real();
    append(
        &shard,
        "put",
        vec![put("a", &encode_payload(&[(0, Value::Bool(true))]))],
    )
    .unwrap();
    seal_now(&h, &shard);
    append(&shard, "del", vec![delete("a"), delete("b")]).unwrap();
    seal_now(&h, &shard);
    let mut d = deriver(&h, &shard, vec![Arc::new(Shared(RecordingBuilder::new(1)))]);
    assert_eq!(until_idle(&mut d).len(), 2);
    let pin = shard.pin();
    let m = pin.manifest();
    let (last_chunk, last_segment) = (m.projections.last().unwrap(), m.segments.last().unwrap());
    assert!(last_chunk.fields.is_empty() && last_chunk.vector_fields.is_empty());
    assert_eq!(last_chunk.last_seq, m.canonical_checkpoint());
    let rowset = m
        .rowsets
        .iter()
        .find(|r| r.rowset_id == last_segment.rowset_id)
        .unwrap();
    assert_eq!(rowset.doc_keys, 0);
    assert!(shard.derived_files().rowset(rowset).unwrap().is_empty());
    check_rowsets(&shard, false);
}

#[test]
fn shards_of_one_engine_share_its_index_build_pool() {
    use thoth_engine::config::Pool;
    use thoth_engine::log::{Engine, ShardIdentity};
    let dir = tempfile::tempdir().unwrap();
    let config = derived_config(64);
    let telemetry = Telemetry::new();
    let engine = telemetry
        .in_scope(|| Engine::open(&dir.path().join("directories"), config.clone()))
        .unwrap();
    let clock = Arc::new(thoth_engine::clock::ManualClock::new(1_700_000_000_000));
    let open = |shard_id: u32| {
        let identity = ShardIdentity {
            shard_id,
            ..IDENTITY
        };
        let root = dir.path().join(format!("shard-{shard_id}"));
        engine
            .open_shard(
                Arc::new(thoth_engine::fs::RealFs),
                &root,
                identity,
                clock.clone(),
            )
            .unwrap()
    };
    let (a, b) = (open(1), open(2));
    for (i, shard) in [&a, &b].into_iter().enumerate() {
        for j in 0..40 {
            let pk = format!("pk-{j}");
            append(
                shard,
                &format!("op-{i}-{j}"),
                vec![put(&pk, &[j as u8; 200])],
            )
            .unwrap();
        }
    }
    clock.advance(config.log.seal_age);
    eventually("both Shards seal", || {
        [&a, &b]
            .iter()
            .all(|s| s.packs().last().map(|p| p.last_seq) == Some(s.committed_seq()))
    });
    let budget = Pool::IndexBuild.budget_bytes(&config);
    let worker = config.memory.index_build_worker_bytes;
    // Shard A's builds hold all but less than one worker's share of the Engine's pool.
    let held = a
        .index_build_pool()
        .try_reserve(budget - worker + 1)
        .unwrap();
    let mut d = Deriver::new(&b, b.index_build_pool(), vec![], config.clone()).unwrap();
    assert_eq!(d.step().unwrap(), Step::BackedOff, "Shard B finds no room");
    assert_eq!(
        telemetry.snapshot().pool_bytes(Pool::IndexBuild),
        Some(budget - worker + 1),
        "one engine-wide pool reports what is held"
    );
    drop(held);
    assert!(matches!(d.step().unwrap(), Step::Built { .. }));
}

/// Builds to idle with merges, so Segments of several tiers cover the sealed Seqs.
fn built(h: &Harness) -> (Shard, Arc<RecordingBuilder>) {
    let shard = h.open_real();
    ingest(h, &shard, &upserting_batches(80));
    let b = RecordingBuilder::new(1);
    let mut d = deriver(h, &shard, vec![Arc::new(Shared(b.clone()))]);
    until_idle(&mut d);
    assert!(shard.pin().manifest().segments.len() >= 2);
    (shard, b)
}

#[test]
fn a_missing_derived_file_rolls_back_to_its_segment_and_the_worker_rebuilds_it() {
    for damage in [
        "the last Rowset",
        "an index file",
        "a Projection chunk of the first Segment",
    ] {
        let h = harness_with(derived_config(2));
        let telemetry = Telemetry::new();
        let (shard, builder) = telemetry.in_scope(|| built(&h));
        let before = shard.pin().manifest().clone();
        let (last, first) = (before.segments.last().unwrap(), &before.segments[0]);
        let (gone, rollback_to) = match damage {
            "the last Rowset" => (rowset_path(last.rowset_id), last.first_seq - 1),
            "an index file" => (last.indexes[0].files[0].clone(), last.first_seq - 1),
            _ => {
                let c = before
                    .projections
                    .iter()
                    .find(|c| !c.fields.is_empty())
                    .unwrap();
                assert!(c.last_seq <= first.last_seq);
                (c.field_path(c.fields[0]), 0)
            }
        };
        std::fs::remove_file(h.root.join(&gone)).unwrap();
        let mut d =
            telemetry.in_scope(|| deriver(&h, &shard, vec![Arc::new(Shared(builder.clone()))]));
        let m = shard.pin().manifest().clone();
        assert_eq!(m.segment_coverage(), rollback_to, "{damage}");
        assert_eq!(m.projection_coverage(0), rollback_to, "{damage}");
        let kept: Vec<_> = before
            .segments
            .iter()
            .filter(|s| s.last_seq <= rollback_to)
            .collect();
        assert_eq!(
            m.segments.iter().collect::<Vec<_>>(),
            kept,
            "{damage}: undamaged Segments stay"
        );
        let snap = telemetry.snapshot();
        assert_eq!(
            snap.counter(metric_names::DERIVED_ROLLBACKS, &[]),
            Some(1),
            "{damage}"
        );
        until_idle(&mut d);
        let m = shard.pin().manifest().clone();
        assert_eq!(
            m.segment_coverage(),
            m.canonical_checkpoint(),
            "{damage}: rebuilt"
        );
        check_projections(&shard);
        check_rowsets(&shard, true);
        for s in &m.segments {
            for f in s.indexes.iter().flat_map(|i| &i.files) {
                assert!(h.root.join(f).exists(), "{damage}: {f}");
            }
        }
        // An undamaged start publishes nothing.
        let id = shard.pin().manifest().manifest_id;
        drop(d);
        drop(deriver(&h, &shard, vec![Arc::new(Shared(builder.clone()))]));
        assert_eq!(shard.pin().manifest().manifest_id, id, "{damage}");
    }
}

#[test]
fn a_rollback_that_fails_to_publish_fails_the_deriver_and_the_next_one_repairs() {
    use thoth_engine::fs::{FaultFs, OpKind};
    let h = harness_with(derived_config(2));
    let fault = Arc::new(FaultFs::new(Arc::new(thoth_engine::fs::RealFs)));
    let shard = h.open(fault.clone());
    ingest(&h, &shard, &upserting_batches(40));
    let mut d = deriver(&h, &shard, vec![]);
    until_idle(&mut d);
    drop(d);
    let m = shard.pin().manifest().clone();
    let last = m.segments.last().unwrap();
    std::fs::remove_file(h.root.join(rowset_path(last.rowset_id))).unwrap();
    // The rollback's manifest create fails: nothing is published.
    fault.fail_at(OpKind::Create, fault.op_count(OpKind::Create) + 1);
    assert!(Deriver::new(&shard, shard.index_build_pool(), vec![], h.config.clone()).is_err());
    assert_eq!(shard.pin().manifest().segments, m.segments);
    let mut d = deriver(&h, &shard, vec![]);
    assert_eq!(
        shard.pin().manifest().segment_coverage(),
        last.first_seq - 1
    );
    until_idle(&mut d);
    check_rowsets(&shard, true);
}

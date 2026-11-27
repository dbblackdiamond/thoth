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
use thoth_format::{encode_payload, InlineVector, PayloadEncoding, Put, RecordBody};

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
                    v.clone().map(|values| InlineVector::f32(field_id, values))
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
    // Merges drop what the visibility generation excludes: bring it up to the log, as the
    // background worker would.
    common::search::settle(shard);
}

proptest! {
    #![proptest_config(ProptestConfig { cases: 8, ..ProptestConfig::default() })]

    #[test]
    fn projection_values_equal_the_canonical_payload_for_every_field_and_every_put(
        batches in proptest::collection::vec(proptest::collection::vec(mutation(), 1..4), 20..60),
    ) {
        let mut c = derived_config(64);
        // Any dead row makes a chunk due (CC9).
        c.compaction.dead_fraction_trigger = 0.01;
        let h = harness_with(c);
        let shard = h.open_real();
        ingest(&h, &shard, &batches);
        // A tail after the last seal: never projected.
        append(&shard, "tail", vec![put("tail", &encode_payload(&[(0, Value::Null)]))]).unwrap();
        let mut d = deriver(&h, &shard, vec![]);
        let steps = until_idle(&mut d);
        prop_assert_eq!(steps.len(), shard.packs().len(), "one Segment per sealed Pack");
        check_projections(&shard);
        check_projection_rows(&shard);
        check_rowsets(&shard, false);
        // Upserts' exclusions turn direct once the Segments cover them; then every chunk with
        // a dead row is compacted and small neighbours merged (CC10), and every live value
        // still reads back the payload's.
        common::search::settle(&shard);
        let before: Vec<_> = (shard.pin().manifest().projections.iter())
            .map(|c| (c.first_seq, c.last_seq))
            .collect();
        compact_projections(&shard);
        let after: Vec<_> = (shard.pin().manifest().projections.iter())
            .map(|c| (c.first_seq, c.last_seq))
            .collect();
        prop_assert!(
            after.iter().all(|(f, l)| before.iter().any(|b| b.0 == *f)
                && before.iter().any(|b| b.1 == *l)),
            "the same Seqs, between the old boundaries: {:?} -> {:?}", before, after
        );
        check_projections(&shard);
        check_projection_rows(&shard);
    }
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

/// CC9: a chunk whose dead rows reach `compaction.dead_fraction_trigger` is rewritten over the
/// same Seqs with only its live rows, one with none live keeps no file, `projections[]` stays
/// gapless over sealed Seqs, and GC removes the old files only once no root lists them.
#[test]
fn a_chunk_past_the_dead_fraction_trigger_keeps_only_live_rows_and_a_dead_one_is_dropped() {
    let mut c = derived_config(64);
    c.projection.chunk_bytes = 2048;
    let h = harness_with(c);
    let shard = h.open_real();
    ingest(&h, &shard, &upserting_batches(60));
    until_idle(&mut deriver(&h, &shard, vec![]));
    // Upserts' exclusions turn direct once the Segments cover their killers.
    common::search::settle(&shard);
    assert!(shard.pin().manifest().projections.len() >= 4);
    let done = compact_projections(&shard);
    assert!(
        done.iter().any(|(_, added, ..)| added.fields.is_empty()),
        "an early chunk holds only superseded Revisions: {done:?}"
    );
    assert!(
        done.iter().any(|(_, added, ..)| !added.fields.is_empty()),
        "{done:?}"
    );
    for (removed, added, rows, dead) in &done {
        // One chunk is rewritten for its dead rows; a run of two or more is a merge (CC10).
        if removed.len() == 1 {
            assert!(*dead as f64 >= 0.5 * *rows as f64, "{dead} of {rows}");
        }
        let (first, last) = (&removed[0], removed.last().unwrap());
        assert_eq!(
            (first.first_seq, last.last_seq, first.first_put_seq),
            (added.first_seq, added.last_seq, added.first_put_seq)
        );
        assert!(removed.iter().all(|r| r.generation != added.generation));
    }
    let view = shard.search_view();
    let m = view.manifest();
    let mut next = 1;
    for c in &m.projections {
        assert_eq!(c.first_seq, next, "gapless: {:?}", m.projections);
        next = c.last_seq + 1;
    }
    assert_eq!(next - 1, m.canonical_checkpoint());
    let files = shard.derived_files();
    for (_, added, ..) in &done {
        for &f in &added.fields {
            for (put_seq, _) in files.field(added, f).unwrap().unwrap().iter() {
                let key = thoth_format::DocKey {
                    origin_shard_id: m.shard_id,
                    put_seq,
                };
                assert!(view.is_current(key).unwrap(), "{key:?} is dead");
            }
        }
    }
    drop(view);
    check_projections(&shard);
    check_projection_rows(&shard);
    // The last run's old files stay while its predecessor manifest is a GC root.
    let (removed, ..) = done.last().unwrap();
    let old: Vec<String> = (removed.iter())
        .flat_map(|r| r.fields.iter().map(|&f| r.field_path(f)))
        .collect();
    assert!(old.iter().all(|f| h.root.join(f).exists()), "{old:?}");
    shard.publish(Default::default()).unwrap();
    shard.gc().unwrap();
    assert!(old.iter().all(|f| !h.root.join(f).exists()), "{old:?}");
    assert!(
        compact_projections(&shard).is_empty(),
        "nothing is due again"
    );
}

/// Field 0's payload as each Put reaches a backfill of a definition that reads only it.
struct Field0(Arc<std::sync::Mutex<BTreeMap<u64, Vec<u8>>>>);

impl SegmentIndexBuilder for Field0 {
    fn definition_id(&self) -> u64 {
        5
    }
    fn input(&self) -> thoth_engine::derived::BuildInput {
        thoth_engine::derived::BuildInput::Field(0)
    }
    fn begin(
        &self,
        _: &thoth_engine::derived::SegmentBuild,
    ) -> Result<
        Box<dyn thoth_engine::derived::SegmentIndexBuild>,
        thoth_engine::derived::IndexBuildError,
    > {
        Ok(Box::new(Field0(self.0.clone())))
    }
    fn is_stale(&self, index: Option<&thoth_engine::manifest::SegmentIndex>) -> bool {
        index.is_none()
    }
}

impl thoth_engine::derived::SegmentIndexBuild for Field0 {
    fn add(
        &mut self,
        _: u32,
        key: thoth_format::DocKey,
        put: &Put,
    ) -> Result<(), thoth_engine::derived::IndexBuildError> {
        self.0
            .lock()
            .unwrap()
            .insert(key.put_seq, put.payload.clone());
        Ok(())
    }
    fn finish(
        self: Box<Self>,
        out: &mut thoth_engine::derived::IndexOutput<'_>,
    ) -> Result<(), thoth_engine::derived::IndexBuildError> {
        out.write("field0", &[])?;
        Ok(())
    }
}

/// J2 (thoth-ng-ds2.29): a payload whose decoding and columns would not fit a chunk gets an
/// invalid row for every field, and a backfill reading the field is fed its record whole.
#[test]
fn a_payload_too_large_to_project_has_invalid_rows_and_a_backfill_reads_its_record() {
    let mut c = derived_config(64);
    c.projection.chunk_bytes = 2048;
    let h = harness_with(c);
    let shard = h.open_real();
    let int = |i: i64| Value::Integer(i.into());
    let payloads = [
        encode_payload(&[(0, int(1)), (1, Value::Text("a".into()))]),
        // 200 one-byte items: bounded at 22 KiB decoded and projected, past the 2 KiB chunk.
        encode_payload(&[
            (0, Value::Array(vec![int(0); 200])),
            (1, Value::Text("title".into())),
        ]),
        encode_payload(&[(0, int(3))]),
    ];
    let puts = (payloads.iter().enumerate())
        .map(|(i, p)| {
            RecordBody::Put(Put {
                pk: format!("pk-{i}").into_bytes(),
                vectors: vec![],
                payload_encoding: PayloadEncoding::Cbor,
                payload: p.clone(),
            })
        })
        .collect();
    append(&shard, "op", puts).unwrap();
    seal_now(&h, &shard);
    until_idle(&mut deriver(&h, &shard, vec![]));
    let seqs: Vec<u64> = puts_through(&shard, u64::MAX)
        .iter()
        .map(|(s, _)| *s)
        .collect();
    let (pin, files) = (shard.pin(), shard.derived_files());
    let row = |f: u16, s: u64| {
        let c = (pin.manifest().projections.iter())
            .find(|c| (c.first_seq..=c.last_seq).contains(&s))
            .unwrap();
        format!("{:?}", files.field(c, f).unwrap().unwrap().get(s).unwrap())
    };
    assert_eq!(row(0, seqs[0]), "Single(Int(1))");
    assert_eq!(row(0, seqs[1]), "Invalid");
    assert_eq!(row(1, seqs[1]), "Invalid");
    assert_eq!(row(0, seqs[2]), "Single(Int(3))");
    let fed = Arc::new(std::sync::Mutex::new(BTreeMap::new()));
    let steps = until_idle(&mut deriver(
        &h,
        &shard,
        vec![Arc::new(Field0(fed.clone()))],
    ));
    assert!(steps.iter().all(|s| matches!(s, Step::Refreshed { .. })));
    let fed = fed.lock().unwrap();
    assert_eq!(fed[&seqs[0]], encode_payload(&[(0, int(1))]));
    assert_eq!(fed[&seqs[1]], payloads[1], "the record, whole");
    assert_eq!(fed[&seqs[2]], payloads[2]);
}

/// Every row of every chunk, by `(field, put_seq)`.
fn projection_rows(shard: &Shard) -> BTreeMap<(u16, u64), String> {
    let pin = shard.pin();
    let files = shard.derived_files();
    let mut rows = BTreeMap::new();
    for c in &pin.manifest().projections {
        for &f in &c.fields {
            for (s, row) in files.field(c, f).unwrap().unwrap().iter() {
                assert!(rows.insert((f, s), format!("{row:?}")).is_none());
            }
        }
    }
    rows
}

/// CC10: seq-adjacent chunks of one Segment whose files of each field fit
/// `projection.chunk_bytes` together merge into one chunk over the same Seqs, holding the same
/// rows; no chunk spans two Segments, and GC removes the inputs once no root lists them.
#[test]
fn small_seq_adjacent_chunks_of_a_segment_merge_into_one_with_the_same_rows() {
    let mut c = derived_config(2);
    c.projection.chunk_bytes = 2048;
    let h = harness_with(c);
    let shard = h.open_real();
    // Distinct keys: no row is dead, so every compaction is a merge.
    let batches: Vec<Vec<Mutation>> = (0..60u8)
        .map(|i| {
            vec![Mutation::Put {
                pk: i,
                fields: [
                    (0, Value::Integer(i.into())),
                    (1, Value::Text(format!("{i} ").repeat(20))),
                ]
                .into(),
                dense: None,
                sparse: None,
            }]
        })
        .collect();
    ingest(&h, &shard, &batches);
    until_idle(&mut deriver(&h, &shard, vec![]));
    let before_rows = projection_rows(&shard);
    let before = shard.pin().manifest().projections.clone();
    let done = compact_projections(&shard);
    assert!(done.iter().any(|(r, ..)| r.len() >= 2), "{done:?}");
    for (removed, added, rows, dead) in &done {
        assert_eq!(*dead, 0);
        let (first, last) = (&removed[0], removed.last().unwrap());
        assert_eq!(
            (first.first_seq, last.last_seq, first.first_put_seq),
            (added.first_seq, added.last_seq, added.first_put_seq)
        );
        assert!(removed
            .windows(2)
            .all(|w| w[0].last_seq + 1 == w[1].first_seq));
        let files = removed.iter().map(|r| r.fields.len() as u64).sum::<u64>();
        assert!(*rows >= files, "{rows} rows over {files} files");
        for &f in &added.fields {
            let len = std::fs::metadata(h.root.join(added.field_path(f)))
                .unwrap()
                .len();
            assert!(len <= 2048, "field {f}: {len} bytes");
        }
    }
    let pin = shard.pin();
    let m = pin.manifest();
    assert!(m.projections.len() < before.len());
    for c in &m.projections {
        assert!(
            (m.segments.iter()).any(|s| s.first_seq <= c.first_seq && c.last_seq <= s.last_seq),
            "chunk {}..={} spans Segments",
            c.first_seq,
            c.last_seq
        );
    }
    assert_eq!(projection_rows(&shard), before_rows, "the same rows");
    check_projections(&shard);
    check_projection_rows(&shard);
    // The inputs' files go once no root lists them.
    let old: Vec<String> = (before.iter())
        .filter(|c| !m.projections.contains(c))
        .flat_map(|c| c.fields.iter().map(|&f| c.field_path(f)))
        .collect();
    drop(pin);
    shard.publish(Default::default()).unwrap();
    shard.publish(Default::default()).unwrap();
    shard.gc().unwrap();
    assert!(old.iter().all(|f| !h.root.join(f).exists()), "{old:?}");
    assert!(
        compact_projections(&shard).is_empty(),
        "nothing is due again"
    );
}

#[test]
fn small_chunks_stay_apart_when_chunk_merging_is_off() {
    let mut c = derived_config(2);
    c.projection.chunk_bytes = 2048;
    c.compaction.merge_projection_chunks = false;
    let h = harness_with(c);
    let shard = h.open_real();
    let batches: Vec<Vec<Mutation>> = (0..60u8)
        .map(|i| {
            vec![Mutation::Put {
                pk: i,
                fields: [(1, Value::Text(format!("{i} ").repeat(20)))].into(),
                dense: None,
                sparse: None,
            }]
        })
        .collect();
    ingest(&h, &shard, &batches);
    until_idle(&mut deriver(&h, &shard, vec![]));
    let before = shard.pin().manifest().projections.clone();
    assert!(before.len() >= 2, "{} chunks", before.len());
    assert!(compact_projections(&shard).is_empty());
    assert_eq!(shard.pin().manifest().projections, before);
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
    let pool = shard.index_build_pool();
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

/// A build that finds no room for an oversized record (F11) beside its share within
/// `projection.backoff_interval` fails its step, which gives its share back; the next step
/// reserves its share and a maximal record's bytes in one request, backing off until both fit,
/// then builds on them without waiting while it holds anything (R5, thoth-ng-ds2.70).
#[test]
fn a_build_that_finds_no_room_for_an_oversized_record_retries_with_it_reserved() {
    use thoth_engine::config::{Pool, HELD_RECORD_BYTES};
    use thoth_engine::derived::DerivedError;
    let h = harness_with(derived_config(64));
    let telemetry = Telemetry::new();
    let shard = telemetry.in_scope(|| h.open_real());
    append(&shard, "big", vec![put("big", &vec![7u8; 1 << 20])]).unwrap();
    seal_now(&h, &shard);
    let pool = shard.index_build_pool();
    let mut d = deriver(&h, &shard, vec![]);
    let budget = Pool::IndexBuild.budget_bytes(&h.config);
    let share = h.config.memory.index_build_worker_bytes;
    let gauge = || telemetry.snapshot().pool_bytes(Pool::IndexBuild);
    // Another holder leaves one share free, and nothing beside it.
    let held = pool.try_reserve(budget - share).unwrap();
    match d.step() {
        Err(DerivedError::NoRoomForRecord { bytes }) => assert!(bytes > 1 << 20, "{bytes}"),
        other => panic!("{other:?}"),
    }
    assert_eq!(
        gauge(),
        Some(budget - share),
        "the step gave its share back"
    );
    assert_eq!(
        d.step().unwrap(),
        Step::BackedOff,
        "a share alone is not taken"
    );
    drop(held);
    let other = pool
        .try_reserve(budget - share - HELD_RECORD_BYTES)
        .unwrap();
    assert!(matches!(d.step().unwrap(), Step::Built { .. }));
    assert_eq!(gauge(), Some(budget - share - HELD_RECORD_BYTES));
    drop(other);
    until_idle(&mut d);
    assert_eq!(gauge(), Some(0));
    check_rowsets(&shard, true);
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
        let payload = encode_payload(&[(0, Value::Text(format!("v{round} ").repeat(30)))]);
        append(
            &shard,
            &format!("op-{round}"),
            vec![put(&format!("pk-{i}"), &payload)],
        )
        .unwrap();
        let got = shard.get(format!("pk-{i}").as_bytes()).unwrap().unwrap();
        assert_eq!(got.payload, cbor_payload(&payload));
        let view = shard.pin();
        assert!(view.manifest().segment_coverage() <= view.manifest().canonical_checkpoint());
    }
    drop(worker);
    seal_now(&h, &shard);
    let mut d = deriver(&h, &shard, vec![]);
    until_idle(&mut d);
    check_projections(&shard);
    check_rowsets_hold_every_current_revision(&shard);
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
    assert!(last_chunk.fields.is_empty());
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
mod review {
    //! Tests from the ds2.5 review: findings 8-10 and 12, and paths whose mutations survived.
    use super::*;
    use thoth_engine::derived::DerivedError;
    use thoth_engine::manifest::{rowset_path, ManifestDelta, ProjectionChunk};

    fn one_put_per_batch(n: usize, with_field_1_until: usize) -> Vec<Vec<Mutation>> {
        (0..n)
            .map(|i| {
                let mut fields: BTreeMap<u16, Value> =
                    [(0, Value::Text(format!("{i} ").repeat(40)))].into();
                if i < with_field_1_until {
                    fields.insert(1, Value::Integer((i as i64).into()));
                }
                vec![Mutation::Put {
                    pk: (i % 50) as u8,
                    fields,
                    dense: None,
                    sparse: None,
                }]
            })
            .collect()
    }

    #[test]
    fn a_leftover_staging_file_does_not_block_the_next_build() {
        let h = harness_with(derived_config(64));
        let shard = h.open_real();
        ingest(&h, &shard, &upserting_batches(10));
        let mut d = deriver(&h, &shard, vec![]);
        // A failed build whose cleanup did not run left the next Rowset's staging behind.
        std::fs::write(h.root.join(format!("{}.tmp", rowset_path(1))), b"stale").unwrap();
        assert!(matches!(d.step().unwrap(), Step::Built { .. }));
        check_rowsets(&shard, false);
    }

    #[test]
    fn a_deriver_outliving_its_shard_publishes_nothing() {
        let h = harness_with(derived_config(64));
        let shard = h.open_real();
        ingest(&h, &shard, &upserting_batches(10));
        let (blocking, entered, release) = BlockingBuilder::new();
        let mut d = deriver(&h, &shard, vec![blocking]);
        let step = std::thread::spawn(move || d.step());
        entered.recv().unwrap();
        drop(shard);
        release.send(()).unwrap();
        let result = join_within(step, "the step ends");
        assert!(matches!(result, Err(DerivedError::Closed)), "{result:?}");
        // The stale step held the Shard's directories until it returned; now it reopens.
        let reopened = h.open_real();
        assert_eq!(
            reopened.pin().manifest().segment_coverage(),
            0,
            "nothing published"
        );
    }

    #[test]
    fn builders_get_the_worker_share_less_the_workers_own_buffers() {
        let h = harness_with(derived_config(2));
        let shard = h.open_real();
        ingest(&h, &shard, &upserting_batches(40));
        let b = RecordingBuilder::new(1);
        let mut d = deriver(&h, &shard, vec![Arc::new(Shared(b.clone()))]);
        until_idle(&mut d);
        let c = &h.config;
        // The Rowset write buffer, a block's compressed and raw copies and six batches of four
        // blocks fed to definitions on threads of their own, plus the Projection chunk and its
        // encoding while building from a Pack.
        let own = 27 * c.pack.block_target_max_bytes;
        let worker = c.memory.index_build_worker_bytes;
        let builds = b.builds.lock().unwrap();
        assert!(builds.iter().any(|x| x.tier > 0));
        for x in builds.iter() {
            let expected = match x.tier {
                0 => worker - 2 * c.projection.chunk_bytes - own,
                _ => worker - own,
            };
            assert_eq!(x.memory_bytes, expected, "tier {}", x.tier);
        }
    }

    /// Stale wherever it has no entry: rebuilt (backfilled) on every Segment built before it.
    struct Late(Shared);

    impl SegmentIndexBuilder for Late {
        fn definition_id(&self) -> u64 {
            self.0.definition_id()
        }

        fn begin(
            &self,
            segment: &thoth_engine::derived::SegmentBuild,
        ) -> Result<
            Box<dyn thoth_engine::derived::SegmentIndexBuild>,
            thoth_engine::derived::IndexBuildError,
        > {
            self.0.begin(segment)
        }

        fn is_stale(&self, index: Option<&thoth_engine::manifest::SegmentIndex>) -> bool {
            index.is_none()
        }
    }

    #[test]
    fn a_rebuild_gets_the_whole_build_share_however_many_definitions_are_live() {
        let h = harness_with(derived_config(64));
        let shard = h.open_real();
        ingest(&h, &shard, &upserting_batches(10));
        let others: Vec<Arc<dyn SegmentIndexBuilder>> = (1..=3)
            .map(|id| Arc::new(Shared(RecordingBuilder::new(id))) as _)
            .collect();
        until_idle(&mut deriver(&h, &shard, others.clone()));
        let late = RecordingBuilder::new(9);
        let mut all = others;
        all.push(Arc::new(Late(Shared(late.clone()))));
        let steps = until_idle(&mut deriver(&h, &shard, all));
        assert!(steps.iter().all(|s| matches!(s, Step::Refreshed { .. })));
        let builds = late.builds.lock().unwrap();
        assert!(!builds.is_empty());
        // From the Packs, as a merge, but not split four ways.
        let whole =
            h.config.memory.index_build_worker_bytes - 27 * h.config.pack.block_target_max_bytes;
        assert!(builds.iter().all(|x| x.memory_bytes == whole), "{builds:?}");
    }

    #[test]
    fn derived_gauges_carry_the_shard_label_and_report_the_published_state() {
        let h = harness_with(derived_config(2));
        let telemetry = Telemetry::new();
        let shard = telemetry.in_scope(|| h.open_real());
        ingest(&h, &shard, &upserting_batches(40));
        let mut d = telemetry.in_scope(|| deriver(&h, &shard, vec![]));
        until_idle(&mut d);
        let m = shard.pin().manifest().clone();
        let snap = telemetry.snapshot();
        let label = [("shard", "7.c011.3")];
        assert_eq!(
            snap.gauge(metric_names::PROJECTION_SEQ, &label),
            Some(m.canonical_checkpoint() as f64)
        );
        assert_eq!(snap.gauge(metric_names::PROJECTION_LAG, &label), Some(0.0));
        assert_eq!(
            snap.gauge(metric_names::SEGMENTS, &label),
            Some(m.segments.len() as f64)
        );
        drop(d);
        drop(shard);
        let snap = telemetry.snapshot();
        for name in [
            metric_names::PROJECTION_SEQ,
            metric_names::PROJECTION_LAG,
            metric_names::SEGMENTS,
        ] {
            assert_eq!(
                snap.gauge(name, &label),
                Some(0.0),
                "{name} zeroed when the Shard closes"
            );
        }
    }

    #[test]
    fn small_chunks_split_a_range_without_gaps_or_overlaps() {
        let mut c = derived_config(64);
        c.projection.chunk_bytes = 2048;
        let h = harness_with(c);
        let shard = h.open_real();
        ingest(&h, &shard, &one_put_per_batch(60, 60));
        let mut d = deriver(&h, &shard, vec![]);
        until_idle(&mut d);
        let m = shard.pin().manifest().clone();
        assert!(
            m.projections.len() > m.segments.len(),
            "chunks split ranges"
        );
        let mut next = 1;
        for chunk in &m.projections {
            assert_eq!(chunk.first_seq, next);
            next = chunk.last_seq + 1;
        }
        check_projections(&shard);
    }

    #[test]
    fn a_field_that_stops_appearing_stays_covered() {
        let h = harness_with(derived_config(64));
        let shard = h.open_real();
        ingest(&h, &shard, &one_put_per_batch(80, 10));
        let mut d = deriver(&h, &shard, vec![]);
        until_idle(&mut d);
        let m = shard.pin().manifest().clone();
        assert!(m.segments.len() >= 2);
        assert!(!m.projections.last().unwrap().fields.contains(&1));
        assert_eq!(m.projection_coverage(1), m.canonical_checkpoint());
    }

    #[test]
    fn new_ids_stay_above_rowset_files_already_on_disk() {
        let h = harness_with(derived_config(64));
        let shard = h.open_real();
        ingest(&h, &shard, &upserting_batches(10));
        let stray = h.root.join(rowset_path(50));
        std::fs::create_dir_all(stray.parent().unwrap()).unwrap();
        std::fs::write(&stray, b"left by a crashed build").unwrap();
        let mut d = deriver(&h, &shard, vec![]);
        d.step().unwrap();
        assert_eq!(shard.pin().manifest().segments[0].segment_id, 51);
    }

    #[test]
    fn projections_ahead_of_segments_are_inconsistent() {
        let h = harness_with(derived_config(64));
        let shard = h.open_real();
        ingest(&h, &shard, &upserting_batches(10));
        let last = shard.packs()[0].last_seq;
        shard
            .publish(ManifestDelta {
                add_projections: vec![ProjectionChunk {
                    first_seq: 1,
                    last_seq: last,
                    first_put_seq: 1,
                    fields: vec![],
                    generation: 0,
                }],
                ..Default::default()
            })
            .unwrap();
        let mut d = deriver(&h, &shard, vec![]);
        assert!(matches!(d.step(), Err(DerivedError::Inconsistent(_))));
    }

    #[test]
    fn merges_respect_the_rowset_size_limit_and_tiers() {
        // Two tier-0 Segments whose Rowsets together exceed the limit never merge.
        let mut c = derived_config(2);
        // Measure the tier-0 Rowsets with merges out of reach.
        let h0 = harness_with(derived_config(64));
        let shard = h0.open_real();
        ingest(&h0, &shard, &one_put_per_batch(60, 0));
        let sizes: Vec<u64> = {
            let mut d = deriver(&h0, &shard, vec![]);
            until_idle(&mut d);
            shard
                .pin()
                .manifest()
                .rowsets
                .iter()
                .map(|r| r.doc_keys)
                .collect()
        };
        let biggest_pair = sizes.windows(2).map(|w| w[0] + w[1]).min().unwrap();
        c.segments.max_rowset_doc_keys = biggest_pair - 1;
        let h = harness_with(c);
        let shard = h.open_real();
        ingest(&h, &shard, &one_put_per_batch(60, 0));
        let mut d = deriver(&h, &shard, vec![]);
        let steps = until_idle(&mut d);
        assert!(
            steps.iter().all(|s| matches!(s, Step::Built { .. })),
            "{steps:?}"
        );

        // A tier-1 Segment next to a tier-0 one does not merge at fan-in 2.
        let h = harness_with(derived_config(2));
        let shard = h.open_real();
        for p in 0..3u8 {
            let batch = &one_put_per_batch(1, 0)[0];
            append(
                &shard,
                &format!("t-{p}"),
                batch.iter().map(record).collect(),
            )
            .unwrap();
            seal_now(&h, &shard);
        }
        let packs = shard.packs().len();
        assert_eq!(packs, 3);
        let mut d = deriver(&h, &shard, vec![]);
        until_idle(&mut d);
        let tiers: Vec<u32> = shard
            .pin()
            .manifest()
            .segments
            .iter()
            .map(|s| s.tier)
            .collect();
        assert_eq!(tiers, vec![1, 0]);
    }

    /// Seals Packs `from..from + n` of one one-Put Batch each.
    fn one_pack_each(h: &Harness, shard: &Shard, from: usize, n: usize) {
        let batches = one_put_per_batch(from + n, 0);
        for (p, batch) in batches.iter().enumerate().skip(from) {
            append(shard, &format!("t-{p}"), batch.iter().map(record).collect()).unwrap();
            seal_now(h, shard);
        }
    }

    #[test]
    fn over_max_segments_per_shard_the_smallest_run_merges_across_tiers() {
        // Seven one-Put Packs at fan-in 2 leave tiers [2, 1, 0]: no two adjacent of one tier.
        let mut c = derived_config(2);
        c.segments.max_segments_per_shard = 2;
        let h = harness_with(c);
        let shard = h.open_real();
        one_pack_each(&h, &shard, 0, 7);
        let mut d = deriver(&h, &shard, vec![]);
        until_idle(&mut d);
        let pin = shard.pin();
        let m = pin.manifest();
        // The tier-1 and tier-0 Segments (3 keys) merge, not the tier-2 and tier-1 ones (6),
        // and the output keeps its higher input tier.
        let tiers: Vec<u32> = m.segments.iter().map(|s| s.tier).collect();
        assert_eq!(tiers, vec![2, 1]);
        let keys: Vec<u64> = m.rowsets.iter().map(|r| r.doc_keys).collect();
        assert_eq!(keys, vec![4, 3]);
        check_rowsets(&shard, false);
    }

    #[test]
    fn over_max_segments_per_shard_with_no_run_under_the_rowset_limit_builds_on() {
        // No two Segments fit the Rowset limit: the Shard stays over the cap (logged once) and
        // the next Packs still build.
        let mut c = derived_config(2);
        c.segments.max_segments_per_shard = 2;
        c.segments.max_rowset_doc_keys = 1;
        let h = harness_with(c);
        let shard = h.open_real();
        one_pack_each(&h, &shard, 0, 3);
        let mut d = deriver(&h, &shard, vec![]);
        let steps = until_idle(&mut d);
        assert!(
            steps.iter().all(|s| matches!(s, Step::Built { .. })),
            "{steps:?}"
        );
        one_pack_each(&h, &shard, 3, 2);
        let steps = until_idle(&mut d);
        assert_eq!(steps.len(), 2, "{steps:?}");
        assert_eq!(shard.pin().manifest().segments.len(), 5);
        check_rowsets(&shard, false);
    }

    #[test]
    fn a_quiet_shard_merges_its_tier_0_tail() {
        // Six one-Put Packs at fan-in 4 leave tiers [1, 0, 0]; once the Shard has been quiet for
        // `quiet_merge_after`, the two tier-0 Segments merge into one of tier 1, and the two
        // tier-1 ones, short of the fan-in, stay.
        let c = derived_config(4);
        let after = c.segments.quiet_merge_after;
        let h = harness_with(c);
        let shard = h.open_real();
        one_pack_each(&h, &shard, 0, 6);
        let mut d = deriver(&h, &shard, vec![]);
        until_idle(&mut d);
        let tiers = |shard: &Shard| -> Vec<u32> {
            shard
                .pin()
                .manifest()
                .segments
                .iter()
                .map(|s| s.tier)
                .collect()
        };
        assert_eq!(tiers(&shard), vec![1, 0, 0]);
        h.clock.advance(after - std::time::Duration::from_millis(1));
        assert!(until_idle(&mut d).is_empty(), "not quiet long enough yet");
        h.clock.advance(std::time::Duration::from_millis(1));
        let steps = until_idle(&mut d);
        assert!(matches!(steps[..], [Step::Merged { .. }]), "{steps:?}");
        assert_eq!(tiers(&shard), vec![1, 1]);
        let keys: Vec<u64> = shard
            .pin()
            .manifest()
            .rowsets
            .iter()
            .map(|r| r.doc_keys)
            .collect();
        assert_eq!(keys, vec![4, 2]);
        check_rowsets(&shard, false);
        h.clock.advance(after);
        assert!(until_idle(&mut d).is_empty());
    }

    #[test]
    fn a_pack_over_the_rowset_limit_builds_segments_that_end_at_batch_ends() {
        let mut c = derived_config(64);
        c.segments.max_rowset_doc_keys = 5;
        let h = harness_with(c);
        let shard = h.open_real();
        let doc = |pk: String| put(&pk, &encode_payload(&[(0, Value::Null)]));
        // Six Batches of two Puts (Seqs 4b+1..=4b+4), then one of seven Puts (25..=33).
        for b in 0..6 {
            let puts = (0..2).map(|i| doc(format!("k-{b}-{i}"))).collect();
            append(&shard, &format!("b-{b}"), puts).unwrap();
        }
        append(
            &shard,
            "big",
            (0..7).map(|i| doc(format!("big-{i}"))).collect(),
        )
        .unwrap();
        seal_now(&h, &shard);
        assert_eq!(shard.packs().len(), 1);
        let mut d = deriver(&h, &shard, vec![]);
        until_idle(&mut d);
        let pin = shard.pin();
        let m = pin.manifest();
        // Two Batches (4 Puts) fit, three would not; the seven-Put Batch gets its own.
        let ranges: Vec<(u64, u64)> = (m.segments.iter())
            .map(|s| (s.first_seq, s.last_seq))
            .collect();
        assert_eq!(ranges, vec![(1, 8), (9, 16), (17, 24), (25, 33)]);
        let keys: Vec<u64> = m.rowsets.iter().map(|r| r.doc_keys).collect();
        assert_eq!(keys, vec![4, 4, 4, 7]);
        check_rowsets(&shard, false);
        check_projections(&shard);
    }

    #[test]
    fn a_merge_runs_beside_the_builds_and_pause_waits_for_it() {
        let h = harness_with(derived_config(2));
        let shard = h.open_real();
        // Declared first so it drops last: a failing assert lets the merge go before the worker
        // is joined, instead of hanging.
        let worker: Arc<DerivedWorker>;
        let (blocking, entered, release) = BlockingBuilder::from_tier(1);
        worker = Arc::new(DerivedWorker::start(
            deriver(&h, &shard, vec![blocking]),
            &h.config,
        ));
        ingest(&h, &shard, &upserting_batches(10));
        ingest(&h, &shard, &upserting_batches(11));
        entered.recv().unwrap(); // a merge began, and holds
        ingest(&h, &shard, &upserting_batches(12));
        let sealed = shard.pin().manifest().canonical_checkpoint();
        eventually(
            "the Pack sealed during the merge is built beside it",
            || shard.pin().manifest().segment_coverage() == sealed,
        );
        let w = worker.clone();
        let pause = std::thread::spawn(move || w.pause());
        std::thread::sleep(std::time::Duration::from_millis(100));
        assert!(
            !pause.is_finished(),
            "pause returned while a merge was running"
        );
        release.send(()).unwrap();
        join_within(pause, "pause returns once the merge ends");
        assert!(
            shard.pin().manifest().segments.iter().any(|s| s.tier == 1),
            "the merge published before pause returned"
        );
        drop(release);
    }

    /// Stale on the Segments marked so; a rebuild of one, or a merge, reports what it builds
    /// and waits in `begin` until released.
    struct StaleBlocking {
        stale: std::sync::Mutex<std::collections::HashSet<u64>>,
        entered: std::sync::Mutex<std::sync::mpsc::Sender<thoth_engine::derived::SegmentBuild>>,
        release: std::sync::Mutex<std::sync::mpsc::Receiver<()>>,
        /// Reads a vector field: its entries, never of a listed Codebook, lack lists.
        vector: bool,
    }

    impl SegmentIndexBuilder for StaleBlocking {
        fn definition_id(&self) -> u64 {
            8
        }

        fn input(&self) -> thoth_engine::derived::BuildInput {
            match self.vector {
                true => thoth_engine::derived::BuildInput::Vector(DENSE),
                false => thoth_engine::derived::BuildInput::Puts,
            }
        }

        fn begin(
            &self,
            segment: &thoth_engine::derived::SegmentBuild,
        ) -> Result<
            Box<dyn thoth_engine::derived::SegmentIndexBuild>,
            thoth_engine::derived::IndexBuildError,
        > {
            let refresh = self.stale.lock().unwrap().remove(&segment.segment_id);
            if refresh || segment.tier > 0 {
                let _ = self.entered.lock().unwrap().send(segment.clone());
                let _ = self.release.lock().unwrap().recv();
            }
            let b = RecordingBuilder::new(8);
            if refresh {
                // A rebuild must write new file names.
                *b.file.lock().unwrap() = "rebuilt";
            }
            Shared(b).begin(segment)
        }

        fn is_stale(&self, index: Option<&thoth_engine::manifest::SegmentIndex>) -> bool {
            index.is_some_and(|i| self.stale.lock().unwrap().contains(&i.rowset_id))
        }
    }

    #[test]
    fn a_refresh_runs_beside_the_builds_and_pause_waits_for_it() {
        // A retrain's rebuilds must not stop the builds for their whole length (thoth-ng-oc5).
        let h = harness_with(derived_config(64));
        let shard = h.open_real();
        let worker: Arc<DerivedWorker>;
        let (entered, entered_rx) = std::sync::mpsc::channel();
        let (release, release_rx) = std::sync::mpsc::channel();
        let b = Arc::new(StaleBlocking {
            stale: Default::default(),
            entered: entered.into(),
            release: release_rx.into(),
            vector: false,
        });
        worker = Arc::new(DerivedWorker::start(
            deriver(&h, &shard, vec![b.clone()]),
            &h.config,
        ));
        ingest(&h, &shard, &upserting_batches(10));
        let sealed = shard.pin().manifest().canonical_checkpoint();
        eventually("the Packs are built", || {
            shard.pin().manifest().segment_coverage() == sealed
        });
        let ids: Vec<u64> = (shard.pin().manifest().segments.iter())
            .map(|s| s.segment_id)
            .collect();
        b.stale.lock().unwrap().extend(&ids);
        let wait = std::time::Duration::from_secs(10);
        entered_rx.recv_timeout(wait).unwrap(); // a refresh began, and holds
        ingest(&h, &shard, &upserting_batches(11));
        let sealed = shard.pin().manifest().canonical_checkpoint();
        eventually(
            "the Pack sealed during the refresh is built beside it",
            || shard.pin().manifest().segment_coverage() == sealed,
        );
        let w = worker.clone();
        let pause = std::thread::spawn(move || w.pause());
        std::thread::sleep(std::time::Duration::from_millis(100));
        assert!(
            !pause.is_finished(),
            "pause returned while a refresh was running"
        );
        drop(release); // every rebuild goes on
        join_within(pause, "pause returns once the refresh ends");
        worker.resume();
        eventually("every stale entry is rebuilt", || {
            b.stale.lock().unwrap().is_empty()
        });
        let m = shard.pin().manifest().clone();
        assert!(ids
            .iter()
            .all(|id| m.segments.iter().any(|s| s.segment_id == *id)));
    }

    #[test]
    fn stale_refreshes_run_several_at_once_once_the_builds_are_done() {
        // One at a time, a retrain's rebuilds of big merged Segments ran back to back after
        // ingest (thoth-ng-gz4: 174-240 s each at 10M).
        let mut c = derived_config(64);
        c.memory.index_build_workers = 3;
        c.validate().unwrap();
        let h = harness_with(c);
        let shard = h.open_real();
        // Dropped after `release`, so a failed assertion lets the held refreshes go first.
        let worker: DerivedWorker;
        let (entered, entered_rx) = std::sync::mpsc::channel();
        let (release, release_rx) = std::sync::mpsc::channel::<()>();
        let b = Arc::new(StaleBlocking {
            stale: Default::default(),
            entered: entered.into(),
            release: release_rx.into(),
            vector: false,
        });
        ingest(&h, &shard, &upserting_batches(40));
        until_idle(&mut deriver(&h, &shard, vec![b.clone()]));
        let ids: Vec<u64> = (shard.pin().manifest().segments.iter())
            .map(|s| s.segment_id)
            .collect();
        assert!(ids.len() >= 3, "{} Segments", ids.len());
        b.stale.lock().unwrap().extend(&ids);
        // Ingest running: records committed, not sealed yet. One refresh at a time, as before.
        let more = upserting_batches(41).pop().unwrap();
        append(&shard, "unsealed", more.iter().map(record).collect()).unwrap();
        worker = DerivedWorker::start(deriver(&h, &shard, vec![b.clone()]), &h.config);
        let wait = std::time::Duration::from_secs(10);
        let quiet = std::time::Duration::from_millis(300);
        let first = entered_rx.recv_timeout(wait).expect("a refresh began");
        let second = entered_rx.recv_timeout(quiet);
        assert!(
            second.is_err(),
            "a second ran beside under ingest: {second:?}"
        );
        // Sealed and built: the Shard is quiet.
        seal_now(&h, &shard);
        let second = entered_rx
            .recv_timeout(wait)
            .expect("a second began beside it");
        assert_ne!(first.segment_id, second.segment_id);
        // Two beside at three shares: the builds keep one (R5).
        let third = entered_rx.recv_timeout(quiet);
        assert!(third.is_err(), "a third ran beside: {third:?}");
        drop(release);
        eventually("every stale entry is rebuilt", || {
            b.stale.lock().unwrap().is_empty()
        });
        worker.pause();
    }

    /// A refresh of the first Segment held beside the steps while the next two are built: with
    /// `workers` shares, whether a merge of those two began beside it. The builds keep a share
    /// throughout, and once both end every Segment, and the refresh's entry, is published once.
    fn a_merge_beside_a_held_refresh(workers: u32) -> bool {
        let mut c = derived_config(2);
        c.memory.index_build_workers = workers;
        c.segments.refresh_every_steps = 1; // the refresh goes ahead of the builds
        c.validate().unwrap();
        let h = harness_with(c);
        let shard = h.open_real();
        // Dropped after `release`, so a failed assertion lets the held builds go first.
        let worker: Arc<DerivedWorker>;
        let (entered, entered_rx) = std::sync::mpsc::channel();
        let (release, release_rx) = std::sync::mpsc::channel::<()>();
        let b = Arc::new(StaleBlocking {
            stale: Default::default(),
            entered: entered.into(),
            release: release_rx.into(),
            vector: false,
        });
        ingest(&h, &shard, &upserting_batches(10));
        until_idle(&mut deriver(&h, &shard, vec![b.clone()]));
        let first = shard.pin().manifest().segments[0].clone();
        let entry = |m: &thoth_engine::manifest::Manifest| {
            let s = m.segments.iter().find(|s| s.segment_id == first.segment_id);
            s.map(|s| s.indexes[0].files.clone())
        };
        let before = entry(shard.pin().manifest());
        b.stale.lock().unwrap().insert(first.segment_id);
        ingest(&h, &shard, &upserting_batches(11));
        ingest(&h, &shard, &upserting_batches(12));
        worker = Arc::new(DerivedWorker::start(
            deriver(&h, &shard, vec![b.clone()]),
            &h.config,
        ));
        let wait = std::time::Duration::from_secs(10);
        let refresh = entered_rx.recv_timeout(wait).unwrap();
        assert_eq!(
            refresh.segment_id, first.segment_id,
            "the refresh began first"
        );
        let sealed = shard.pin().manifest().canonical_checkpoint();
        eventually("the Packs are built beside the refresh", || {
            shard.pin().manifest().segment_coverage() == sealed
        });
        let quiet = std::time::Duration::from_millis(300);
        let merge = entered_rx
            .recv_timeout(if workers >= 3 { wait } else { quiet })
            .ok();
        if let Some(merge) = &merge {
            assert_eq!(merge.tier, 1);
            assert!(
                merge.first_seq > first.last_seq,
                "a merge took the Segment a refresh is rebuilding: {merge:?}"
            );
        }
        ingest(&h, &shard, &upserting_batches(13));
        let sealed = shard.pin().manifest().canonical_checkpoint();
        eventually("a Pack sealed meanwhile is built beside them", || {
            shard.pin().manifest().segment_coverage() == sealed
        });
        drop(release);
        eventually("the refresh and a merge both publish", || {
            let m = shard.pin().manifest().clone();
            b.stale.lock().unwrap().is_empty() && m.segments.iter().any(|s| s.tier > 0)
        });
        worker.pause();
        let pin = shard.pin();
        let m = pin.manifest();
        if merge.is_some() {
            let after = entry(m);
            assert!(after.is_some() && after != before, "the refresh published");
        }
        let mut next = 1;
        for s in &m.segments {
            assert_eq!(
                s.first_seq, next,
                "no Segment lost or twice: {:?}",
                m.segments
            );
            next = s.last_seq + 1;
        }
        assert_eq!(next - 1, m.segment_coverage());
        check_rowsets_hold_every_current_revision(&shard);
        merge.is_some()
    }

    #[test]
    fn with_three_shares_a_merge_starts_beside_a_refresh_and_the_builds_keep_one() {
        // A refresh of a big merged Segment held the one slot for minutes and the Segments
        // piled up behind it (thoth-ng-nfn: 152 at the end of a 10M ingest instead of 14).
        assert!(
            a_merge_beside_a_held_refresh(3),
            "no merge beside the refresh"
        );
    }

    #[test]
    fn with_two_shares_a_merge_waits_for_the_refresh_beside_the_steps() {
        assert!(
            !a_merge_beside_a_held_refresh(2),
            "a merge began beside the refresh"
        );
    }

    /// Two Shards of one Engine with 3 shares, each with a refresh and a merge due beside its
    /// steps: at most 2 run beside at once, Engine-wide, so the builds keep a share.
    #[test]
    fn shards_of_one_engine_leave_the_builds_a_share_beside_their_merges_and_refreshes() {
        let mut c = derived_config(2);
        c.memory.index_build_workers = 3;
        c.segments.refresh_every_steps = 1; // a refresh goes ahead of the builds
        c.validate().unwrap();
        let h = harness_with(c);
        let dir = tempfile::tempdir().unwrap();
        let engine =
            thoth_engine::log::Engine::open(&dir.path().join("directories"), h.config.clone())
                .unwrap();
        // Two collections' Shards, so DocKeys carry IDENTITY's shard id as the checks expect.
        let shards: Vec<Shard> = (1..=2)
            .map(|c| {
                let identity = thoth_engine::log::ShardIdentity {
                    collection_id: IDENTITY.collection_id + c,
                    ..IDENTITY
                };
                let root = dir.path().join(format!("shard-{c}"));
                let fs = Arc::new(thoth_engine::fs::RealFs);
                engine
                    .open_shard(fs, &root, identity, h.clock.clone())
                    .unwrap()
            })
            .collect();
        // Dropped after the releases, so a failed assertion lets the held builds go first.
        let mut workers = Vec::new();
        let (entered, entered_rx) = std::sync::mpsc::channel();
        let (mut releases, mut builders) = (Vec::new(), Vec::new());
        for shard in &shards {
            let (release, release_rx) = std::sync::mpsc::channel::<()>();
            releases.push(release);
            let b = Arc::new(StaleBlocking {
                stale: Default::default(),
                entered: entered.clone().into(),
                release: release_rx.into(),
                vector: false,
            });
            ingest(&h, shard, &upserting_batches(10));
            until_idle(&mut deriver(&h, shard, vec![b.clone()]));
            let first = shard.pin().manifest().segments[0].segment_id;
            b.stale.lock().unwrap().insert(first);
            ingest(&h, shard, &upserting_batches(11));
            ingest(&h, shard, &upserting_batches(12));
            builders.push(b);
        }
        for (shard, b) in shards.iter().zip(&builders) {
            workers.push(DerivedWorker::start(
                deriver(&h, shard, vec![b.clone()]),
                &h.config,
            ));
        }
        let wait = std::time::Duration::from_secs(10);
        for _ in 0..2 {
            entered_rx.recv_timeout(wait).expect("two run beside");
        }
        let third = entered_rx.recv_timeout(std::time::Duration::from_millis(500));
        assert!(third.is_err(), "a third ran beside: {third:?}");
        for shard in &shards {
            ingest(&h, shard, &upserting_batches(13));
            let sealed = shard.pin().manifest().canonical_checkpoint();
            eventually("a Pack sealed meanwhile is built", || {
                shard.pin().manifest().segment_coverage() == sealed
            });
        }
        drop(releases);
        for ((shard, worker), b) in shards.iter().zip(&workers).zip(&builders) {
            eventually("every refresh publishes", || {
                b.stale.lock().unwrap().is_empty()
            });
            worker.pause();
            check_rowsets_hold_every_current_revision(shard);
        }
    }

    /// Records each merge it begins and holds those of tier 2 and up until released.
    struct HoldTier2 {
        begun: std::sync::Mutex<Vec<thoth_engine::derived::SegmentBuild>>,
        release: std::sync::Mutex<std::sync::mpsc::Receiver<()>>,
    }

    impl SegmentIndexBuilder for HoldTier2 {
        fn definition_id(&self) -> u64 {
            8
        }

        fn begin(
            &self,
            segment: &thoth_engine::derived::SegmentBuild,
        ) -> Result<
            Box<dyn thoth_engine::derived::SegmentIndexBuild>,
            thoth_engine::derived::IndexBuildError,
        > {
            if segment.tier > 0 {
                self.begun.lock().unwrap().push(segment.clone());
            }
            if segment.tier >= 2 {
                let _ = self.release.lock().unwrap().recv();
            }
            Shared(RecordingBuilder::new(8)).begin(segment)
        }
    }

    /// At fan-in 2 and 3 shares, a tier-2 merge held while more Packs are sealed: the merges
    /// begun while it held (it first), and whether a tier-1 Segment published meanwhile. Once
    /// released, every Segment is published once and holds every current Revision.
    fn merges_beside_a_held_tier_2_merge() -> (Vec<thoth_engine::derived::SegmentBuild>, bool) {
        let mut c = derived_config(2);
        c.memory.index_build_workers = 3;
        c.validate().unwrap();
        let h = harness_with(c);
        let shard = h.open_real();
        // Dropped after `release`, so a failed assertion lets the held merge go first.
        let worker: DerivedWorker;
        let (release, release_rx) = std::sync::mpsc::channel::<()>();
        let b = Arc::new(HoldTier2 {
            begun: Default::default(),
            release: release_rx.into(),
        });
        worker = DerivedWorker::start(deriver(&h, &shard, vec![b.clone()]), &h.config);
        let held = |b: &HoldTier2| b.begun.lock().unwrap().iter().position(|s| s.tier == 2);
        let mut n = 10;
        while held(&b).is_none() {
            assert!(n < 40, "no tier-2 merge began");
            ingest(&h, &shard, &upserting_batches(n));
            n += 1;
            let sealed = shard.pin().manifest().canonical_checkpoint();
            eventually("the Packs are built", || {
                shard.pin().manifest().segment_coverage() == sealed || held(&b).is_some()
            });
            std::thread::sleep(std::time::Duration::from_millis(50));
        }
        let first = held(&b).unwrap();
        let before: Vec<u64> = (shard.pin().manifest().segments.iter())
            .map(|s| s.segment_id)
            .collect();
        let published = || {
            let m = shard.pin().manifest().clone();
            assert!(
                m.segments.iter().all(|s| s.tier < 2),
                "the held merge published"
            );
            (m.segments.iter()).any(|s| s.tier == 1 && !before.contains(&s.segment_id))
        };
        for k in 0..6 {
            ingest(&h, &shard, &upserting_batches(n + k));
        }
        let sealed = shard.pin().manifest().canonical_checkpoint();
        eventually("the Packs sealed meanwhile are built beside it", || {
            shard.pin().manifest().segment_coverage() == sealed
        });
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
        while !published() && std::time::Instant::now() < deadline {
            std::thread::sleep(std::time::Duration::from_millis(5));
        }
        let beside = published();
        let begun = b.begun.lock().unwrap()[first..].to_vec();
        drop(release); // every held merge goes on
        eventually("the held merge publishes", || {
            (shard.pin().manifest().segments.iter()).any(|s| s.tier == 2)
        });
        worker.pause();
        let pin = shard.pin();
        let m = pin.manifest();
        let mut next = 1;
        for s in &m.segments {
            assert_eq!(
                s.first_seq, next,
                "no Segment lost or twice: {:?}",
                m.segments
            );
            next = s.last_seq + 1;
        }
        assert_eq!(next - 1, m.segment_coverage());
        check_rowsets_hold_every_current_revision(&shard);
        (begun, beside)
    }

    #[test]
    fn a_lower_tier_merge_publishes_beside_a_held_higher_tier_one() {
        // One 8-input top-tier merge held the only merge slot for 336 s at 18.3M docs and the
        // Segments grew 18 -> 81 behind it (thoth-ng-ds2.28).
        let (begun, beside) = merges_beside_a_held_tier_2_merge();
        assert!(
            beside,
            "no tier-1 Segment published beside the held merge: {begun:?}"
        );
    }

    #[test]
    fn merges_beside_each_other_take_disjoint_runs_of_lower_tiers() {
        let (begun, _) = merges_beside_a_held_tier_2_merge();
        let held = &begun[0];
        assert!(begun.len() > 1, "no merge began beside the held one");
        for s in &begun[1..] {
            assert_eq!(
                s.tier, 1,
                "a merge of the held one's tier began beside it: {begun:?}"
            );
            assert!(
                s.last_seq < held.first_seq || s.first_seq > held.last_seq,
                "a merge took the held one's inputs: {begun:?}"
            );
        }
        // Each pair begun one after the other spans distinct Seqs.
        for w in begun[1..].windows(2) {
            assert!(w[0].last_seq < w[1].first_seq || w[1].last_seq < w[0].first_seq);
        }
    }

    /// Stale on the Segments marked so until rebuilt; records the tier of each build begun.
    #[derive(Default)]
    struct StaleTiers {
        stale: std::sync::Mutex<std::collections::HashSet<u64>>,
        begun: std::sync::Mutex<Vec<u32>>,
    }

    impl SegmentIndexBuilder for StaleTiers {
        fn definition_id(&self) -> u64 {
            8
        }

        fn begin(
            &self,
            segment: &thoth_engine::derived::SegmentBuild,
        ) -> Result<
            Box<dyn thoth_engine::derived::SegmentIndexBuild>,
            thoth_engine::derived::IndexBuildError,
        > {
            self.stale.lock().unwrap().remove(&segment.segment_id);
            self.begun.lock().unwrap().push(segment.tier);
            Shared(RecordingBuilder::new(8)).begin(segment)
        }

        fn is_stale(&self, index: Option<&thoth_engine::manifest::SegmentIndex>) -> bool {
            index.is_some_and(|i| self.stale.lock().unwrap().contains(&i.rowset_id))
        }
    }

    #[test]
    fn a_merge_over_stale_entries_goes_ahead_of_lagging_builds() {
        // Under lag no merge ran while any entry was stale, so none ran through a retrain's
        // rebuilds (thoth-ng-5r2).
        let mut c = derived_config(2);
        // One share (the test holds the other): the merge holds it, so no build begins beside it.
        c.memory.index_build_workers = 2;
        c.validate().unwrap();
        let h = harness_with(c);
        let shard = h.open_real();
        let share = h.config.memory.index_build_worker_bytes;
        let _held = shard.index_build_pool().try_reserve(share).unwrap();
        let b = Arc::new(StaleTiers::default());
        let mut no_merges = h.config.clone();
        no_merges.segments.merge_fan_in = 64;
        let pool = shard.index_build_pool();
        let mut d = Deriver::new(&shard, pool, vec![b.clone()], no_merges).unwrap();
        ingest(&h, &shard, &upserting_batches(10));
        ingest(&h, &shard, &upserting_batches(11));
        until_idle(&mut d);
        drop(d);
        let segments = shard.pin().manifest().segments.clone();
        assert!(segments.len() >= 2);
        b.stale
            .lock()
            .unwrap()
            .extend(segments.iter().map(|s| s.segment_id));
        ingest(&h, &shard, &upserting_batches(12)); // sealed, not built: the worker lags
        b.begun.lock().unwrap().clear();
        let sealed = shard.pin().manifest().canonical_checkpoint();
        let _worker = DerivedWorker::start(deriver(&h, &shard, vec![b.clone()]), &h.config);
        eventually("the Packs are built", || {
            shard.pin().manifest().segment_coverage() == sealed
        });
        assert_eq!(
            b.begun.lock().unwrap().first(),
            Some(&1),
            "a merge of stale Segments began before the lagging builds"
        );
    }

    #[test]
    fn missing_lists_are_rebuilt_ahead_of_the_builds_under_the_worker() {
        // Searches scan a Segment without lists exactly: its rebuild must not wait out a
        // lagging build step beside it (thoth-ng-swv).
        let h = harness_with(derived_config(64));
        let shard = h.open_real();
        // Dropped last, so a failed assertion releases the rebuild before the join.
        let _worker: DerivedWorker;
        let (entered, entered_rx) = std::sync::mpsc::channel();
        let (release, release_rx) = std::sync::mpsc::channel();
        let b = Arc::new(StaleBlocking {
            stale: Default::default(),
            entered: entered.into(),
            release: release_rx.into(),
            vector: true,
        });
        _worker = DerivedWorker::start(deriver(&h, &shard, vec![b.clone()]), &h.config);
        ingest(&h, &shard, &upserting_batches(10));
        let sealed = shard.pin().manifest().canonical_checkpoint();
        eventually("the Packs are built", || {
            shard.pin().manifest().segment_coverage() == sealed
        });
        let ids: Vec<u64> = (shard.pin().manifest().segments.iter())
            .map(|s| s.segment_id)
            .collect();
        b.stale.lock().unwrap().extend(&ids);
        let wait = std::time::Duration::from_secs(10);
        entered_rx.recv_timeout(wait).unwrap(); // a rebuild began, and holds
        ingest(&h, &shard, &upserting_batches(11));
        let sealed = shard.pin().manifest().canonical_checkpoint();
        std::thread::sleep(std::time::Duration::from_millis(300));
        assert!(
            shard.pin().manifest().segment_coverage() < sealed,
            "a Pack was built beside a rebuild of missing lists"
        );
        drop(release);
        eventually("the Pack is built once the lists are", || {
            shard.pin().manifest().segment_coverage() == sealed
        });
        eventually("every stale entry is rebuilt", || {
            b.stale.lock().unwrap().is_empty()
        });
    }

    #[test]
    fn missing_lists_are_rebuilt_on_every_free_indexing_core_at_once() {
        // One at a time, the Segments built before the first Codebook were scanned exactly
        // for 40-80 s under ingest (thoth-ng-ymv).
        let mut c = derived_config(64);
        c.memory.engine_budget_bytes = 2 << 30;
        c.memory.index_build_workers = 4;
        c.cpu.max_indexing_cores = 2;
        c.validate().unwrap();
        let h = harness_with(c);
        let shard = h.open_real();
        let (entered, entered_rx) = std::sync::mpsc::channel();
        let (release, release_rx) = std::sync::mpsc::channel::<()>();
        let b = Arc::new(StaleBlocking {
            stale: Default::default(),
            entered: entered.into(),
            release: release_rx.into(),
            vector: true,
        });
        let mut d = deriver(&h, &shard, vec![b.clone()]);
        ingest(&h, &shard, &upserting_batches(40));
        until_idle(&mut d);
        let ids: Vec<u64> = (shard.pin().manifest().segments.iter())
            .map(|s| s.segment_id)
            .collect();
        assert!(ids.len() >= 3, "{} Segments", ids.len());
        b.stale.lock().unwrap().extend(&ids);
        std::thread::scope(|scope| {
            let step = scope.spawn(|| d.step());
            let wait = std::time::Duration::from_secs(10);
            let begun = (0..2)
                .take_while(|_| entered_rx.recv_timeout(wait).is_ok())
                .count();
            drop(release);
            step.join().unwrap().unwrap();
            assert_eq!(begun, 2, "one rebuild per indexing core, in one step");
        });
        assert_eq!(b.stale.lock().unwrap().len(), ids.len() - 2);
    }

    #[test]
    fn a_merge_starts_beside_while_builds_lag() {
        // Under sustained ingest the builds never run out: a due merge must not wait for them,
        // or the Segment count grows with N (thoth-ng-f4u).
        let h = harness_with(derived_config(2));
        let shard = h.open_real();
        let worker: Arc<DerivedWorker>;
        let (blocking, entered, release) = BlockingBuilder::new();
        // Two tier-0 Segments built by hand, a merge due, then a sealed Pack no Segment covers.
        ingest(&h, &shard, &upserting_batches(10));
        ingest(&h, &shard, &upserting_batches(11));
        let mut d = deriver(&h, &shard, vec![blocking.clone()]);
        for _ in 0..2 {
            release.send(()).unwrap();
        }
        let sealed = shard.pin().manifest().canonical_checkpoint();
        while shard.pin().manifest().segment_coverage() < sealed {
            d.step().unwrap();
        }
        drop(d);
        assert_eq!(shard.pin().manifest().segments.len(), 2);
        for _ in 0..2 {
            entered.recv().unwrap();
        }
        ingest(&h, &shard, &upserting_batches(12));
        worker = Arc::new(DerivedWorker::start(
            deriver(&h, &shard, vec![blocking]),
            &h.config,
        ));
        // Every build holds in `begin`: the build of the new Pack and the merge both begin only
        // if the merge started beside it rather than after it.
        let wait = std::time::Duration::from_secs(10);
        entered.recv_timeout(wait).unwrap();
        assert!(
            entered.recv_timeout(wait).is_ok(),
            "the merge waited for the lagging build"
        );
        drop(release);
        drop(worker);
    }

    #[test]
    fn pause_waits_for_the_step_in_progress() {
        let h = harness_with(derived_config(64));
        let shard = h.open_real();
        ingest(&h, &shard, &upserting_batches(10));
        let (blocking, entered, release) = BlockingBuilder::new();
        let worker = Arc::new(DerivedWorker::start(
            deriver(&h, &shard, vec![blocking]),
            &h.config,
        ));
        entered.recv().unwrap();
        let w = worker.clone();
        let pause = std::thread::spawn(move || w.pause());
        std::thread::sleep(std::time::Duration::from_millis(100));
        assert!(
            !pause.is_finished(),
            "pause returned while a step was running"
        );
        release.send(()).unwrap();
        join_within(pause, "pause returns once the step ends");
        assert!(
            shard.pin().manifest().segment_coverage() > 0,
            "the step finished"
        );
        drop(release);
    }

    #[test]
    fn a_derived_file_of_another_rowset_or_chunk_is_corrupt() {
        let h = harness_with(derived_config(64));
        let shard = h.open_real();
        ingest(&h, &shard, &one_put_per_batch(80, 80));
        let mut d = deriver(&h, &shard, vec![]);
        until_idle(&mut d);
        let m = shard.pin().manifest().clone();
        assert!(m.rowsets.len() >= 2 && m.projections.len() >= 2);
        let (a, b) = (&m.rowsets[0], &m.rowsets[1]);
        std::fs::copy(h.root.join(a.path()), h.root.join(b.path())).unwrap();
        assert!(matches!(
            shard.derived_files().rowset(b),
            Err(DerivedError::Corrupt { .. })
        ));
        let (c0, c1) = (&m.projections[0], &m.projections[1]);
        std::fs::copy(h.root.join(c0.field_path(0)), h.root.join(c1.field_path(0))).unwrap();
        assert!(matches!(
            shard.derived_files().field(c1, 0),
            Err(DerivedError::Corrupt { .. })
        ));
    }
}

#[test]
fn a_put_committed_before_payload_validation_projects_nothing_and_is_counted() {
    let h = harness_with(derived_config(64));
    let telemetry = Telemetry::new();
    let shard = telemetry.in_scope(|| h.open_real());
    // Stands in for a Put committed before ds2.25, when ingest did not validate payloads.
    let old = RecordBody::Put(Put {
        pk: b"old".to_vec(),
        vectors: vec![InlineVector::f32(DENSE, vec![1.0; 4])],
        payload_encoding: PayloadEncoding::Cbor,
        payload: vec![0xff, 0x00],
    });
    let ack =
        block_on(shard.append_batch_unvalidated(b"old".to_vec(), vec![old, put("new", b"v")]))
            .unwrap();
    seal_now(&h, &shard);
    let mut d = telemetry.in_scope(|| deriver(&h, &shard, vec![]));
    until_idle(&mut d);
    let m = shard.pin().manifest().clone();
    assert_eq!(
        m.segment_coverage(),
        m.canonical_checkpoint(),
        "the build went through"
    );
    let chunk = &m.projections[0];
    let files = shard.derived_files();
    let field = files.field(chunk, 0).unwrap().unwrap();
    assert_eq!(
        field.get(ack.first_seq + 1),
        None,
        "no field of the old Put"
    );
    assert!(field.get(ack.first_seq + 2).is_some());
    assert_eq!(
        telemetry
            .snapshot()
            .counter(metric_names::PROJECTION_INVALID_PAYLOADS, &[]),
        Some(1)
    );
    check_rowsets(&shard, false);
}

#[test]
fn a_standalone_pool_reports_apart_from_the_engines() {
    use thoth_engine::config::Pool;
    let h = harness_with(derived_config(64));
    let telemetry = Telemetry::new();
    let shard = telemetry.in_scope(|| h.open_real());
    let standalone = telemetry.in_scope(|| IndexBuildPool::new(&h.config));
    let _held = standalone.try_reserve(1000).unwrap();
    let snap = telemetry.snapshot();
    assert_eq!(
        snap.pool_bytes(Pool::IndexBuild),
        Some(0),
        "the Engine's pool holds nothing"
    );
    let _engine_held = shard.index_build_pool().try_reserve(2000).unwrap();
    assert_eq!(
        telemetry.snapshot().pool_bytes(Pool::IndexBuild),
        Some(2000)
    );
}

/// A lagging Shard builds several sealed Packs' Segments in one step: a thread per free worker
/// share of the index-build pool and indexing core (`cpu.max_indexing_cores`), each taking the next Pack as
/// it finishes one, four per thread a step, published in Seq order; each Segment is what
/// building it alone gives (ds2.51, ds2.54).
#[test]
fn a_lagging_shard_builds_a_segment_per_free_worker_share_in_one_step() {
    let mut c = derived_config(64);
    c.memory.engine_budget_bytes = 2 << 30;
    c.memory.index_build_workers = 4;
    c.cpu.max_indexing_cores = 2;
    c.validate().unwrap();
    let worker = c.memory.index_build_worker_bytes;
    let h = harness_with(c);
    let shard = h.open_real();
    ingest(&h, &shard, &upserting_batches(200));
    let packs = shard.packs();
    assert!(packs.len() >= 13, "{} Packs", packs.len());
    let a = RecordingBuilder::new(1);
    let mut d = deriver(&h, &shard, vec![Arc::new(Shared(a.clone()))]);
    let built = |from: usize, to: usize| Step::Built {
        first_seq: packs[from].first_seq,
        last_seq: packs[to].last_seq,
    };
    assert_eq!(
        d.step().unwrap(),
        built(0, 7),
        "two threads, four Packs each"
    );
    let peak = a.peak.load(std::sync::atomic::Ordering::SeqCst);
    assert!(peak <= 2, "{peak} builds at once over two threads");
    // Every share but one held elsewhere: one thread.
    let held = shard.index_build_pool().try_reserve(3 * worker).unwrap();
    a.peak.store(0, std::sync::atomic::Ordering::SeqCst);
    assert_eq!(d.step().unwrap(), built(8, 8), "one free share: one Pack");
    assert_eq!(a.peak.load(std::sync::atomic::Ordering::SeqCst), 1);
    drop(held);
    until_idle(&mut d);
    let pin = shard.pin();
    let m = pin.manifest();
    for (s, p) in m.segments.iter().zip(&packs) {
        assert_eq!(
            (s.first_seq, s.last_seq),
            (p.first_seq, p.last_seq),
            "{s:?}"
        );
    }
    check_projections(&shard);
    check_projection_rows(&shard);
    check_rowsets(&shard, true);
    let files = shard.derived_files();
    for s in &m.segments {
        let rowset = m
            .rowsets
            .iter()
            .find(|r| r.rowset_id == s.rowset_id)
            .unwrap();
        let keys = files.rowset(rowset).unwrap().doc_keys().unwrap();
        let builds = a.builds.lock().unwrap();
        let b = builds
            .iter()
            .find(|b| b.segment_id == s.segment_id)
            .unwrap();
        assert_eq!(b.doc_keys, keys, "segment {}", s.segment_id);
    }
}

/// A build failing among parallel ones stops new builds, publishes the Segments before it and
/// drops the rest, staging files included; the next steps build what is left.
#[test]
fn a_failed_parallel_build_publishes_only_the_segments_before_it() {
    let mut c = derived_config(64);
    c.memory.engine_budget_bytes = 2 << 30;
    c.memory.index_build_workers = 4;
    c.cpu.max_indexing_cores = 4;
    c.validate().unwrap();
    let h = harness_with(c);
    let shard = h.open_real();
    ingest(&h, &shard, &upserting_batches(200));
    let packs = shard.packs();
    let a = RecordingBuilder::new(1);
    let mut d = deriver(&h, &shard, vec![Arc::new(Shared(a.clone()))]);
    a.fail_next.store(true, std::sync::atomic::Ordering::SeqCst);
    assert!(d.step().is_err());
    let begun = a.begun.load(std::sync::atomic::Ordering::SeqCst);
    assert!(
        begun < packs.len(),
        "no build begins after the failure: {begun} begun"
    );
    let published = shard.pin().manifest().segments.clone();
    assert!(published.len() < 4, "{published:?}");
    for (s, p) in published.iter().zip(&packs) {
        assert_eq!(
            (s.first_seq, s.last_seq),
            (p.first_seq, p.last_seq),
            "a prefix: {s:?}"
        );
    }
    let staged = |dir: &str| {
        std::fs::read_dir(h.root.join(dir))
            .unwrap_or_else(|e| panic!("{dir}: {e}"))
            .flatten()
            .filter(|e| e.file_name().to_string_lossy().ends_with(".tmp"))
            .count()
    };
    for dir in ["derived/projections", "derived/rowsets", "indexes"] {
        assert_eq!(staged(dir), 0, "{dir}");
    }
    until_idle(&mut d);
    check_projections(&shard);
    check_rowsets(&shard, true);
}

/// With indexing cores free, each definition of a Segment build or merge runs on a thread of
/// its own, fed the Rowset entries the step's thread reads, and sees exactly them, a merge's
/// PK lookups split over threads too; one failing there fails the step, and the next step
/// builds it again.
#[test]
fn each_definition_builds_on_a_thread_of_its_own_while_cores_are_free() {
    let mut c = derived_config(4);
    // One share free (the test holds the other): one Pack a step, the cores go to the
    // definitions.
    c.memory.index_build_workers = 2;
    // A build's own thread or a merge's two lookup threads, and one per definition.
    c.cpu.max_indexing_cores = 5;
    c.validate().unwrap();
    let h = harness_with(c);
    let shard = h.open_real();
    let share = h.config.memory.index_build_worker_bytes;
    let _held = shard.index_build_pool().try_reserve(share).unwrap();
    // 64 keys over 100 Puts, the last 36 rewriting keys 20..56: the merges keep live
    // Revisions from the start of their ranges on.
    let mut batches = upserting_batches(100);
    for (i, b) in batches.iter_mut().enumerate() {
        if let Mutation::Put { pk, .. } = &mut b[0] {
            *pk = if i < 64 { i } else { i - 44 } as u8;
        }
    }
    ingest(&h, &shard, &batches);
    let defs: Vec<_> = (1..=3).map(RecordingBuilder::new).collect();
    let mut d = deriver(
        &h,
        &shard,
        defs.iter()
            .map(|b| Arc::new(Shared(b.clone())) as Arc<dyn SegmentIndexBuilder>)
            .collect(),
    );
    defs[1]
        .fail_next
        .store(true, std::sync::atomic::Ordering::SeqCst);
    match d.step() {
        Err(thoth_engine::derived::DerivedError::IndexBuild { definition_id, .. }) => {
            assert_eq!(definition_id, 2)
        }
        other => panic!("{other:?}"),
    }
    assert!(shard.pin().manifest().segments.is_empty());
    let steps = until_idle(&mut d);
    assert!(
        steps.iter().any(|s| matches!(s, Step::Merged { .. })),
        "{steps:?}"
    );
    let me = std::thread::current().id();
    let mut seen = std::collections::HashSet::new();
    for b in &defs {
        let threads = b.threads.lock().unwrap();
        assert!(!threads.contains(&me), "definition {} built inline", b.id);
        seen.extend(threads.iter().copied());
    }
    assert!(seen.len() >= 3, "{} threads", seen.len());
    let pin = shard.pin();
    let m = pin.manifest();
    let files = shard.derived_files();
    for s in &m.segments {
        let rowset = m
            .rowsets
            .iter()
            .find(|r| r.rowset_id == s.rowset_id)
            .unwrap();
        let keys = files.rowset(rowset).unwrap().doc_keys().unwrap();
        for b in &defs {
            let builds = b.builds.lock().unwrap();
            let built = builds
                .iter()
                .find(|x| x.segment_id == s.segment_id)
                .unwrap();
            assert_eq!(built.doc_keys, keys, "definition {} on {s:?}", b.id);
        }
    }
    check_rowsets(&shard, true);
}

#[test]
fn free_cores_go_to_the_highest_thread_rank_and_a_build_that_wants_none_is_fed_inline() {
    let mut c = derived_config(4);
    // One share free: the test holds the other.
    c.memory.index_build_workers = 2;
    // A Pack's build: the step's own thread, and one core for a definition. A merge, which
    // takes no core of its own here, leaves two.
    c.cpu.max_indexing_cores = 2;
    c.validate().unwrap();
    let h = harness_with(c);
    let shard = h.open_real();
    let share = h.config.memory.index_build_worker_bytes;
    let _held = shard.index_build_pool().try_reserve(share).unwrap();
    ingest(&h, &shard, &upserting_batches(20));
    let defs: Vec<_> = (1..=3).map(RecordingBuilder::new).collect();
    for (b, rank) in defs.iter().zip([0, 1, 2]) {
        b.rank.store(rank, std::sync::atomic::Ordering::SeqCst);
    }
    let mut d = deriver(
        &h,
        &shard,
        defs.iter()
            .map(|b| Arc::new(Shared(b.clone())) as Arc<dyn SegmentIndexBuilder>)
            .collect(),
    );
    until_idle(&mut d);
    let me = std::thread::current().id();
    assert_eq!(
        *defs[0].threads.lock().unwrap(),
        [me].into(),
        "the definition that wants no thread is fed inline"
    );
    assert!(
        defs[1].threads.lock().unwrap().contains(&me),
        "rank 1 comes first in definition order, yet finds no core left by rank 2"
    );
    let threads = defs[2].threads.lock().unwrap();
    assert!(
        !threads.is_empty() && !threads.contains(&me),
        "the highest rank takes the free core"
    );
}

/// A build hints each Pack's blocks to the OS before it reads them, window after window, so its
/// reading thread seldom waits on the disk: only a Pack's header and footer, read as it opens,
/// are read unhinted (thoth-ng-0q4).
#[test]
fn a_build_hints_every_pack_block_to_the_os_before_reading_it() {
    let mut c = small_config();
    c.log.seal_size_bytes = 64 << 20;
    c.validate().unwrap();
    let h = harness_with(c);
    let fs = Arc::new(ReadCountingFs::default());
    let shard = h.open(fs.clone());
    // 20 MiB of incompressible payloads in one Pack: past two read-ahead windows.
    let mut x = 1u64;
    for i in 0..20 {
        let puts = (0..8)
            .map(|j| {
                let bytes = (0..128 * 1024)
                    .map(|_| {
                        x = x
                            .wrapping_mul(6_364_136_223_846_793_005)
                            .wrapping_add(1_442_695_040_888_963_407);
                        (x >> 56) as u8
                    })
                    .collect();
                RecordBody::Put(Put {
                    pk: format!("k{i}-{j}").into_bytes(),
                    vectors: vec![],
                    payload_encoding: PayloadEncoding::Cbor,
                    payload: encode_payload(&[(1, Value::Bytes(bytes))]),
                })
            })
            .collect();
        append(&shard, &format!("op-{i}"), puts).unwrap();
    }
    seal_now(&h, &shard);
    assert_eq!(shard.packs().len(), 1);
    let mut d = deriver(&h, &shard, Vec::new());
    until_idle(&mut d);
    assert!(
        fs.bytes_read_under(&h.root.join("docs/segments")) > 20 << 20,
        "the build read the Pack"
    );
    let opens = fs.opens("pack");
    assert!(opens >= 1);
    assert_eq!(
        fs.unhinted_bytes("pack"),
        opens * (thoth_format::FileHeader::LEN + thoth_format::SealFooter::LEN) as u64
    );
}

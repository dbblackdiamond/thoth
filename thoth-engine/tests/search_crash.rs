//! Power cuts and I/O failures while text and filter indexes are built, merged and published:
//! recovery finds the old or the new Segments with every index file whole, a rerun finishes the
//! work, and search then equals the brute-force references.
mod common;
use ciborium::Value;
use common::derived::*;
use common::search::*;
use common::*;
use std::ops::Bound;
use std::path::Path;
use std::sync::Arc;
use thoth_engine::derived::Step;
use thoth_engine::fs::{FaultFs, Fs, OpKind};
use thoth_engine::log::{SearchView, Shard};
use thoth_engine::search::{FieldBoost, Filter, FilterValue, Number, Query, TextQuery};
use thoth_format::{encode_payload, PayloadEncoding, Put, RecordBody};

fn copy_dir(from: &Path, to: &Path) {
    std::fs::create_dir_all(to).unwrap();
    for e in std::fs::read_dir(from).unwrap() {
        let e = e.unwrap();
        let target = to.join(e.file_name());
        if e.file_type().unwrap().is_dir() {
            copy_dir(&e.path(), &target);
        } else {
            std::fs::copy(e.path(), target).unwrap();
        }
    }
}

/// Upserts and deletes over a small key space: three sealed Packs, so a run builds three
/// Segments and merges them once at fan-in 3, every build spilling runs, and text builds
/// more runs than one pass can read, so they merge groups of them first.
fn template() -> Harness {
    let mut c = search_config(3);
    // A small build share (2 KiB per definition), so builds and the merge spill runs and
    // finishes merge them in passes: cuts land inside spills and passes too.
    c.projection.chunk_bytes =
        (c.memory.index_build_worker_bytes - 27 * c.pack.block_target_max_bytes - 8192) / 2;
    c.validate().unwrap();
    let h = harness_with(c);
    let shard = h.open(unsynced_fs());
    // Registered before any crash is armed: a run's Searcher then publishes nothing.
    searcher(&h, &shard);
    // Five terms of its own per body, so a text build of ten documents spills more runs
    // than one pass reads.
    let words = ["fox", "dog", "lazy fox", "quick dogs", "zebra"];
    for i in 0..30u64 {
        let payload = encode_payload(&[
            (TITLE, Value::Text(words[i as usize % 5].into())),
            (
                BODY,
                Value::Text(format!(
                    "{} {} a{i} b{i} c{i} d{i} e{i}",
                    words[(i as usize * 3) % 5],
                    i % 4
                )),
            ),
            (
                TAG,
                Value::Text(["red", "blue", "green"][i as usize % 3].into()),
            ),
            (NUM, Value::Integer((i as i64 % 7).into())),
        ]);
        let mut batch = vec![RecordBody::Put(Put {
            pk: format!("pk-{}", i % 11).into_bytes(),
            vectors: vec![],
            payload_encoding: PayloadEncoding::Cbor,
            payload,
        })];
        if i % 8 == 5 {
            batch.push(delete(&format!("pk-{}", (i + 4) % 11)));
        }
        append(&shard, &format!("op-{i}"), batch).unwrap();
        if i % 10 == 9 {
            seal_now(&h, &shard);
        }
    }
    // Merges drop what the visibility generation excludes, and searches exclude it.
    settle(&shard);
    assert_eq!(shard.packs().len(), 3);
    h
}

fn fresh(template: &Harness) -> Harness {
    let h = harness_with(template.config.clone());
    copy_dir(&template.root, &h.root);
    h
}

/// Steps until idle or a failure; returns the coverage the last successful step published.
fn derive(h: &Harness, shard: &Shard) -> u64 {
    let s = searcher(h, shard);
    let Ok(mut d) = thoth_engine::derived::Deriver::new(
        shard,
        thoth_engine::derived::IndexBuildPool::new(&h.config),
        s.builders(),
        h.config.clone(),
    ) else {
        return 0;
    };
    let mut published = 0;
    loop {
        match d.step() {
            Ok(Step::Idle) | Err(_) => return published,
            Ok(Step::BackedOff) => panic!("one worker never backs off"),
            Ok(_) => published = shard.pin().manifest().segment_coverage(),
        }
    }
}

fn run(h: &Harness, fs: Arc<dyn Fs>, arm: impl FnOnce()) -> u64 {
    let Ok(shard) = h.try_open(fs) else { return 0 };
    arm();
    derive(h, &shard)
}

fn queries() -> Vec<Query> {
    let text = |t: &str| TextQuery {
        text: t.into(),
        fields: vec![
            FieldBoost {
                field_id: TITLE,
                boost: 2.0,
            },
            FieldBoost {
                field_id: BODY,
                boost: 1.0,
            },
        ],
    };
    vec![
        Query {
            text: Some(text("fox")),
            top_k: 100,
            filter: None,
            vector: None,
            rescore: None,
            active: None,
        },
        Query {
            text: Some(text("quick dog zebra")),
            top_k: 100,
            filter: None,
            vector: None,
            rescore: None,
            active: None,
        },
        Query {
            text: Some(text("dogs")),
            top_k: 100,
            filter: Some(Filter::Eq {
                field_id: TAG,
                value: FilterValue::Text("red".into()),
            }),
            vector: None,
            rescore: None,
            active: None,
        },
        Query {
            text: None,
            top_k: 100,
            filter: Some(Filter::Range {
                field_id: NUM,
                lower: Bound::Excluded(Number::Float(1.5)),
                upper: Bound::Included(Number::Int(5)),
            }),
            vector: None,
            rescore: None,
            active: None,
        },
    ]
}

/// Search over the recovered state equals the references, wherever recovery left coverage.
fn check_search(h: &Harness, shard: &Shard, what: &str) {
    check_search_in(h, shard, || shard.search_view(), what);
}

/// The reference is "indexed and live now", what a LatestExclusions view shows (VG6).
fn check_search_in(h: &Harness, shard: &Shard, view: impl Fn() -> SearchView, what: &str) {
    let s = searcher(h, shard);
    for q in queries() {
        let got = s
            .search(&view(), &q)
            .unwrap_or_else(|e| panic!("{what}: {q:?}: {e}"));
        let allowed = filter_reference(shard, q.filter.as_ref());
        match &q.text {
            Some(t) => {
                let mut want = bm25_reference(shard, &h.config, t);
                want.retain(|(k, _)| allowed.contains(k));
                assert_matches_reference(&got.hits, &want, &format!("{what}: {q:?}"));
            }
            None => {
                let keys: Vec<_> = got.hits.iter().map(|h| h.doc_key).collect();
                assert_eq!(keys, allowed, "{what}: {q:?}");
            }
        }
    }
}

/// One cut in this many also compares search with the references, before and after the
/// rerun; every cut checks coverage, the rerun's Segments and GC.
const SEARCH_CHECK_EVERY: usize = 4;

fn check(
    h: &Harness,
    fs: Arc<dyn Fs>,
    published: u64,
    expected: &[(u64, u64, u32)],
    full: bool,
    what: &str,
) {
    let shard = h
        .try_open(fs)
        .unwrap_or_else(|e| panic!("{what}: reopen: {e}"));
    assert!(
        shard.pin().manifest().segment_coverage() >= published,
        "{what}: coverage regressed"
    );
    if full {
        // No visibility worker runs here, so a Snapshot view excludes only what merges dropped;
        // the Segments a cut left unmerged still hold dead Revisions.
        check_search_in(
            h,
            &shard,
            || shard.search_view_latest(),
            &format!("{what} (recovered)"),
        );
    }
    derive(h, &shard);
    let pin = shard.pin();
    let segments: Vec<_> = pin
        .manifest()
        .segments
        .iter()
        .map(|s| (s.first_seq, s.last_seq, s.tier))
        .collect();
    assert_eq!(
        segments, expected,
        "{what}: the rerun finishes the same work"
    );
    if full {
        check_search(h, &shard, &format!("{what} (rerun)"));
    }
    shard.publish(Default::default()).unwrap();
    shard.publish(Default::default()).unwrap();
    shard.gc().unwrap();
    let live: Vec<String> = pin.manifest().derived_files().collect();
    for name in std::fs::read_dir(h.root.join("indexes")).unwrap() {
        let name = name.unwrap().file_name().into_string().unwrap();
        assert!(
            live.contains(&format!("indexes/{name}")),
            "{what}: indexes/{name} left behind"
        );
    }
}

#[test]
fn a_crash_at_every_index_build_and_publish_step_recovers_and_searches_correctly() {
    let t = template();
    let (expected, points, counts) = {
        let h = fresh(&t);
        let fault = Arc::new(FaultFs::new(unsynced_fs()));
        let mut before = Vec::new();
        let mut start = Vec::new();
        let telemetry = thoth_engine::telemetry::Telemetry::new();
        telemetry.in_scope(|| {
            run(&h, fault.clone(), || {
                before = fault
                    .crash_points_seen()
                    .iter()
                    .map(|p| (p.clone(), fault.crash_point_hits(p)))
                    .collect();
                start = OpKind::ALL
                    .iter()
                    .map(|&k| (k, fault.op_count(k)))
                    .collect();
            })
        });
        let snap = telemetry.snapshot();
        let runs = snap
            .counter(thoth_engine::search::metric_names::INDEX_SPILL_RUNS, &[])
            .unwrap();
        assert!(runs > 3, "builds spill: {runs} runs");
        let passes = snap
            .counter(thoth_engine::search::metric_names::INDEX_MERGE_PASSES, &[])
            .unwrap();
        assert!(passes > 0, "finishes merge in passes");
        let points: Vec<(String, u64, u64)> = fault
            .crash_points_seen()
            .into_iter()
            .map(|p| {
                let base = before.iter().find(|(q, _)| *q == p).map_or(0, |(_, n)| *n);
                let n = fault.crash_point_hits(&p);
                (p, base, n - base)
            })
            .filter(|(_, _, n)| *n > 0)
            .collect();
        let counts: Vec<(OpKind, u64, u64)> = start
            .iter()
            .map(|&(k, base)| (k, base, fault.op_count(k) - base))
            .collect();
        let shard = h.open(unsynced_fs());
        let pin = shard.pin();
        let expected: Vec<_> = pin
            .manifest()
            .segments
            .iter()
            .map(|s| (s.first_seq, s.last_seq, s.tier))
            .collect();
        assert_eq!(expected.len(), 1, "three builds merge once: {expected:?}");
        check_search(&h, &shard, "uninterrupted");
        (expected, points, counts)
    };
    assert!(points.iter().any(|(p, _, _)| p == "segment.indexes_synced"));
    let mut cuts = 0;
    for (point, base, n) in &points {
        for nth in 1..=*n {
            let h = fresh(&t);
            let fault = Arc::new(FaultFs::with_partial_dir_entries(unsynced_fs(), nth));
            let published = run(&h, fault.clone(), || {
                fault.arm_crash_point_at(point, base + nth)
            });
            assert!(fault.crashed(), "{point} #{nth}");
            check(
                &h,
                fault.recover(),
                published,
                &expected,
                cuts % SEARCH_CHECK_EVERY == 0,
                &format!("{point} #{nth}"),
            );
            cuts += 1;
        }
    }
    for (op, base, n) in &counts {
        if ![
            OpKind::Create,
            OpKind::Append,
            OpKind::SyncData,
            OpKind::Rename,
        ]
        .contains(op)
        {
            continue;
        }
        // Appends (spill runs and index pieces) at a spread; the rest at every occurrence.
        let stride = if *op == OpKind::Append { 4 } else { 1 };
        for nth in (1..=*n).step_by(stride) {
            let h = fresh(&t);
            let fault = Arc::new(FaultFs::with_partial_dir_entries(unsynced_fs(), nth));
            let published = run(&h, fault.clone(), || fault.crash_at(*op, base + nth));
            check(
                &h,
                fault.recover(),
                published,
                &expected,
                cuts % SEARCH_CHECK_EVERY == 0,
                &format!("{op:?} #{nth}"),
            );
            cuts += 1;
        }
    }
    eprintln!("{cuts} power cuts checked");
}

#[test]
fn a_failed_sync_of_an_index_file_publishes_nothing_and_a_later_step_succeeds() {
    let t = template();
    let h = fresh(&t);
    let fault = Arc::new(FaultFs::new(unsynced_fs()));
    let shard = h.try_open(fault.clone()).unwrap();
    let s = searcher(&h, &shard);
    let mut d = deriver_for(&h, &shard, &s);
    // The first build syncs its Projection chunks, its Rowset, then the index files: fail one
    // of the latter.
    let syncs = fault.op_count(OpKind::SyncData);
    fault.fail_at(OpKind::SyncData, syncs + 8);
    let manifest = shard.pin().manifest().manifest_id;
    assert!(d.step().is_err());
    assert_eq!(
        shard.pin().manifest().manifest_id,
        manifest,
        "nothing published"
    );
    derive_all(&mut d, &shard);
    check_search(&h, &shard, "after the failed sync");
}

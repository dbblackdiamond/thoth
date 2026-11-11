//! Power cuts at every named crash point and every filesystem operation of Projection builds,
//! Segment publishes and merges, the visibility steps after them and the Projection chunk
//! compactions they make due (CC9), keeping a seeded subset of unsynced namespace operations.
//! Recovery always finds the old or the new derived state, every referenced file whole, and
//! coverage never below what was published before the cut. A rerun then finishes the work.
mod common;
use ciborium::Value;
use common::derived::*;
use common::*;
use std::path::Path;
use std::sync::Arc;
use thoth_engine::derived::{Deriver, IndexBuildPool, SegmentIndexBuilder, Step};
use thoth_engine::fs::{FaultFs, Fs, OpKind};
use thoth_engine::log::CompactionOutcome;
use thoth_engine::visibility::{VisibilityStep, VisibilityWorker};
use thoth_format::{encode_payload, InlineVector, PayloadEncoding, Put, RecordBody};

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

/// Upserts over a small key space with vectors and deletes: four sealed Packs, so the run
/// builds four Segments and merges twice at fan-in 2.
fn template() -> Harness {
    let h = harness_with(derived_config(2));
    let shard = h.open(unsynced_fs());
    for i in 0..64u64 {
        let payload = encode_payload(&[
            (0, Value::Integer(i.into())),
            (1, Value::Text(format!("{i} ").repeat(25))),
        ]);
        let mut batch = vec![RecordBody::Put(Put {
            pk: format!("pk-{}", i % 12).into_bytes(),
            vectors: vec![InlineVector::f32(DENSE, vec![i as f32; 4])],
            payload_encoding: PayloadEncoding::Cbor,
            payload,
        })];
        if i % 7 == 3 {
            batch.push(delete(&format!("pk-{}", (i + 5) % 12)));
        }
        append(&shard, &format!("op-{i}"), batch).unwrap();
    }
    seal_now(&h, &shard);
    // Merges drop what the visibility generation excludes.
    common::search::settle(&shard);
    assert!(shard.packs().len() >= 4, "{} Packs", shard.packs().len());
    h
}

fn fresh(template: &Harness) -> Harness {
    let h = harness_with(template.config.clone());
    copy_dir(&template.root, &h.root);
    h
}

/// Steps a Deriver until idle or a failure, then a visibility worker, whose upsert exclusions
/// the Segments now cover, then compacts Projection chunks until none is due. Returns the
/// coverage of the last manifest a step published, which must survive any later cut.
fn derive(h: &Harness, shard: &thoth_engine::log::Shard) -> u64 {
    let published = build(h, shard);
    let Ok(mut w) = VisibilityWorker::new(shard, None, h.config.clone()) else {
        return published;
    };
    while matches!(w.step(shard), Ok(s) if s != VisibilityStep::Idle) {}
    while matches!(
        shard.compact_projections(),
        Ok(CompactionOutcome::ProjectionCompacted { .. })
    ) {}
    published
}

fn build(h: &Harness, shard: &thoth_engine::log::Shard) -> u64 {
    let builder: Arc<dyn SegmentIndexBuilder> = Arc::new(Shared(RecordingBuilder::new(5)));
    let Ok(mut d) = Deriver::new(
        shard,
        IndexBuildPool::new(&h.config),
        vec![builder],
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

/// Opens the Shard, arms the fault, and derives.
fn run(h: &Harness, fs: Arc<dyn Fs>, arm: impl FnOnce()) -> u64 {
    let Ok(shard) = h.try_open(fs) else { return 0 };
    arm();
    derive(h, &shard)
}

/// Segments `(first_seq, last_seq, tier)` and Projection chunks `(first_seq, last_seq)`.
type Layout = (Vec<(u64, u64, u32)>, Vec<(u64, u64)>);

fn layout(m: &thoth_engine::manifest::Manifest) -> Layout {
    (
        (m.segments.iter())
            .map(|s| (s.first_seq, s.last_seq, s.tier))
            .collect(),
        (m.projections.iter())
            .map(|c| (c.first_seq, c.last_seq))
            .collect(),
    )
}

/// Every file the recovered manifest references is whole, coverage did not regress, and a
/// rerun reaches the same final state as an uninterrupted run.
/// `full` also compares every Projection value and Rowset entry with the log: one cut in
/// [`FULL_CHECK_EVERY`], since the rerun's build is the same code every cut exercises.
fn check(h: &Harness, fs: Arc<dyn Fs>, published: u64, expected: &Layout, full: bool, what: &str) {
    let shard = h
        .try_open(fs)
        .unwrap_or_else(|e| panic!("{what}: reopen: {e}"));
    {
        let pin = shard.pin();
        let m = pin.manifest();
        assert!(
            m.segment_coverage() >= published,
            "{what}: coverage regressed"
        );
        let files = shard.derived_files();
        for c in &m.projections {
            for &f in &c.fields {
                files.field(c, f).unwrap_or_else(|e| panic!("{what}: {e}"));
            }
        }
        for r in &m.rowsets {
            files.rowset(r).unwrap_or_else(|e| panic!("{what}: {e}"));
        }
        for s in &m.segments {
            for i in &s.indexes {
                for f in &i.files {
                    assert!(h.root.join(f).exists(), "{what}: {f} missing");
                }
            }
        }
    }
    // The rerun, on the recovered Shard.
    derive(h, &shard);
    let pin = shard.pin();
    assert_eq!(
        &layout(pin.manifest()),
        expected,
        "{what}: the rerun finishes the same work"
    );
    if full {
        check_projections(&shard);
        check_rowsets(&shard, true);
    }
    // Two empty publishes make the predecessor (a GC root) list the same files as the current.
    shard.publish(Default::default()).unwrap();
    shard.publish(Default::default()).unwrap();
    shard.gc().unwrap();
    let live: Vec<String> = pin.manifest().derived_files().collect();
    for dir in ["derived/rowsets", "derived/projections", "indexes"] {
        for name in std::fs::read_dir(h.root.join(dir)).unwrap() {
            let name = name.unwrap().file_name().into_string().unwrap();
            assert!(
                live.contains(&format!("{dir}/{name}")),
                "{what}: {dir}/{name} left behind"
            );
        }
    }
}

const FULL_CHECK_EVERY: usize = 8;

const DURABLE_KINDS: [OpKind; 6] = [
    OpKind::Create,
    OpKind::Append,
    OpKind::SyncData,
    OpKind::Rename,
    OpKind::SyncDir,
    OpKind::Remove,
];

#[test]
fn a_crash_at_every_derived_step_recovers_old_or_new_state_and_never_regresses_coverage() {
    let t = template();
    // Baseline: what an uninterrupted run reaches, and the steps and ops it takes.
    let (expected, points, counts) = {
        let h = fresh(&t);
        let fault = Arc::new(FaultFs::new(unsynced_fs()));
        let mut before = None;
        let mut start = Vec::new();
        run(&h, fault.clone(), || {
            before = Some(
                fault
                    .crash_points_seen()
                    .iter()
                    .map(|p| (p.clone(), fault.crash_point_hits(p)))
                    .collect::<Vec<_>>(),
            );
            start = OpKind::ALL
                .iter()
                .map(|&k| (k, fault.op_count(k)))
                .collect();
        });
        let before = before.unwrap();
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
        let expected = layout(pin.manifest());
        assert!(
            expected.0.iter().any(|s| s.2 == 2),
            "the run merges twice: {expected:?}"
        );
        // One chunk per Pack is built; merging seq-adjacent ones (CC10) leaves fewer.
        assert!(
            expected.1.len() < shard.packs().len(),
            "chunks merge: {expected:?}"
        );
        (expected, points, counts)
    };
    for p in [
        "projection.chunk_synced",
        "projection.compacted_synced",
        "gc.derived_removed",
        "segment.indexes_synced",
        "derived.renamed",
        "derived.dirs_synced",
        "manifest.synced",
        "current.dir_synced",
    ] {
        assert!(
            points.iter().any(|(q, _, _)| q == p),
            "{p} not reached: {points:?}"
        );
    }
    let mut cuts = 0;
    for seed in 0..2u64 {
        for (point, base, n) in &points {
            for nth in 1..=*n {
                let h = fresh(&t);
                let fault = Arc::new(FaultFs::with_partial_dir_entries(unsynced_fs(), seed));
                let published = run(&h, fault.clone(), || {
                    fault.arm_crash_point_at(point, base + nth)
                });
                assert!(fault.crashed(), "{point} #{nth}");
                check(
                    &h,
                    fault.recover(),
                    published,
                    &expected,
                    cuts % FULL_CHECK_EVERY == 0,
                    &format!("{point} #{nth} seed {seed}"),
                );
                cuts += 1;
            }
        }
    }
    for (op, base, n) in &counts {
        // Durability-relevant ops at every occurrence; reads at a spread of them.
        let picks: Vec<u64> = if DURABLE_KINDS.contains(op) {
            (1..=*n).collect()
        } else {
            [1, n / 2, *n].into_iter().filter(|&k| k >= 1).collect()
        };
        for nth in picks {
            let h = fresh(&t);
            let fault = Arc::new(FaultFs::with_partial_dir_entries(unsynced_fs(), nth));
            let published = run(&h, fault.clone(), || fault.crash_at(*op, base + nth));
            check(
                &h,
                fault.recover(),
                published,
                &expected,
                cuts % FULL_CHECK_EVERY == 0,
                &format!("{op:?} #{nth}"),
            );
            cuts += 1;
        }
    }
    eprintln!("{cuts} power cuts checked");
}

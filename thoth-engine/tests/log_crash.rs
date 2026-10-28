//! Power cuts at every named crash point of the commit path and the seal protocol, and at every
//! durability-relevant filesystem operation: recovery yields exactly the committed prefix, never
//! loses an acknowledged Batch, never duplicates one, and a retry of an in-doubt Batch dedupes.
mod common;
use common::*;
use std::sync::Arc;
use thoth_engine::config::EngineConfig;
use thoth_engine::fs::{FaultFs, Fs, OpKind};
use thoth_engine::log::Ack;
use thoth_format::RecordBody;

const BATCHES: usize = 16;

fn crash_config() -> EngineConfig {
    let mut c = small_config();
    c.pack.block_target_min_bytes = 512;
    c.pack.block_target_max_bytes = 2048;
    c.log.seal_size_bytes = 4096;
    c.compaction.small_pack_max_bytes = 4096;
    c.validate().unwrap();
    c
}

struct Attempt {
    op_id: String,
    mutations: Vec<RecordBody>,
    ack: Option<Ack>,
}

fn batch(i: usize) -> (String, Vec<RecordBody>) {
    let payload = format!("payload {i} ").repeat(40);
    (
        format!("op-{i}"),
        vec![put(&format!("pk-{i}"), payload.as_bytes()), delete("x")],
    )
}

/// Appends Batches in order until one fails (the writer is then failed for good). Enough data
/// for two seals.
fn run(h: &Harness, fs: Arc<dyn Fs>) -> Vec<Attempt> {
    let mut attempts = Vec::new();
    let Ok(shard) = h.try_open(fs) else {
        return attempts;
    };
    for i in 0..BATCHES {
        let (op_id, mutations) = batch(i);
        let ack = append(&shard, &op_id, mutations.clone()).ok();
        let failed = ack.is_none();
        attempts.push(Attempt {
            op_id,
            mutations,
            ack,
        });
        if failed {
            break;
        }
    }
    attempts
}

/// Recovers, checks the committed prefix against the attempts, retries everything, and checks
/// that each Batch ends up committed exactly once.
fn check_recovery(h: &Harness, fs: Arc<dyn Fs>, attempts: &[Attempt], what: &str) {
    let shard = h
        .try_open(fs)
        .unwrap_or_else(|e| panic!("{what}: recovery must open: {e}"));
    let got = committed(&shard);
    let acked = attempts.iter().take_while(|a| a.ack.is_some()).count();
    assert!(got.len() >= acked, "{what}: lost an acknowledged batch");
    assert!(
        got.len() <= attempts.len(),
        "{what}: a batch appeared from nowhere"
    );
    for (b, a) in got.iter().zip(attempts) {
        assert_eq!(b.op_id, a.op_id.as_bytes(), "{what}: batches out of order");
        assert_eq!(b.mutations, a.mutations, "{what}: batch content changed");
        if let Some(ack) = a.ack {
            assert_eq!((ack.first_seq, ack.last_seq), (b.first_seq, b.last_seq));
        }
    }
    // Retry every Batch: committed ones dedupe to their outcome, the rest append.
    for i in 0..BATCHES {
        let (op_id, mutations) = batch(i);
        let ack = append(&shard, &op_id, mutations).unwrap();
        if let Some(b) = got.get(i) {
            assert_eq!(
                (ack.first_seq, ack.last_seq),
                (b.first_seq, b.last_seq),
                "{what}: retry re-appended"
            );
        }
    }
    let all = committed(&shard);
    for (i, b) in all.iter().enumerate() {
        let rev = shard.get(format!("pk-{i}").as_bytes()).unwrap();
        let rev = rev.unwrap_or_else(|| panic!("{what}: pk-{i} unreadable"));
        assert_eq!(rev.doc_key.put_seq, b.first_seq + 1, "{what}: pk-{i}");
        let RecordBody::Put(expected) = &batch(i).1[0] else {
            unreachable!()
        };
        assert_eq!(rev.payload, expected.payload, "{what}: pk-{i}");
    }
    let ops: Vec<_> = all.iter().map(|b| b.op_id.clone()).collect();
    let expected: Vec<_> = (0..BATCHES).map(|i| batch(i).0.into_bytes()).collect();
    assert_eq!(ops, expected, "{what}: each batch committed exactly once");
}

/// Variant `precreated`: the active log exists before the faults start, so the active-log
/// creation crash points are reached inside a seal rather than on first open.
fn fresh(precreated: bool) -> Harness {
    let h = harness_with(crash_config());
    if precreated {
        drop(h.open_real());
    }
    h
}

fn crash_points(precreated: bool) -> Vec<String> {
    let h = fresh(precreated);
    let fault = Arc::new(FaultFs::new(unsynced_fs()));
    let attempts = run(&h, fault.clone());
    assert!(attempts.iter().all(|a| a.ack.is_some()));
    let shard = h.open(fault.clone());
    assert!(
        shard.packs().len() >= 2,
        "the scenario seals at least twice"
    );
    drop(shard);
    fault.crash_points_seen()
}

#[test]
fn a_crash_at_every_named_crash_point_recovers_the_committed_prefix() {
    for precreated in [false, true] {
        let points = crash_points(precreated);
        for expected in [
            "commit.appended",
            "commit.synced",
            "commit.recorded",
            "seal.pack_synced",
            "seal.dir_synced",
            "seal.dir_renamed",
            "seal.pack_renamed",
            "seal.segments_synced",
            "active.next_synced",
            "active.renamed",
            "active.dir_synced",
            "manifest.synced",
            "manifest.dir_synced",
            "current.synced",
            "current.renamed",
            "current.dir_synced",
            "gc.manifest_removed",
            "gc.root_synced",
        ] {
            assert!(
                points.iter().any(|p| p == expected),
                "{expected} not reached: {points:?}"
            );
        }
        for point in &points {
            let h = fresh(precreated);
            let fault = Arc::new(FaultFs::new(unsynced_fs()));
            fault.arm_crash_point(point);
            let attempts = run(&h, fault.clone());
            if !fault.crashed() {
                // Startup GC deletes the manifests the run's seals superseded; it is not fatal.
                drop(h.try_open(fault.clone()));
            }
            assert!(fault.crashed(), "{point} was reached");
            check_recovery(&h, fault.recover(), &attempts, point);
        }
    }
}

#[test]
fn a_crash_at_every_create_rename_sync_and_truncate_recovers_the_committed_prefix() {
    let counts: Vec<(OpKind, u64)> = {
        let h = fresh(false);
        let fault = Arc::new(FaultFs::new(unsynced_fs()));
        run(&h, fault.clone());
        [
            OpKind::Create,
            OpKind::Rename,
            OpKind::Remove,
            OpKind::SyncData,
            OpKind::SyncDir,
            OpKind::SetLen,
        ]
        .into_iter()
        .map(|op| (op, fault.op_count(op)))
        .collect()
    };
    for (op, count) in counts {
        for nth in 1..=count {
            let h = fresh(false);
            let fault = Arc::new(FaultFs::new(unsynced_fs()));
            fault.crash_at(op, nth);
            let attempts = run(&h, fault.clone());
            check_recovery(&h, fault.recover(), &attempts, &format!("{op:?} #{nth}"));
        }
    }
}

#[test]
fn a_crash_that_keeps_random_unsynced_bytes_recovers_the_committed_prefix() {
    for seed in 0..8u64 {
        for point in ["commit.appended", "seal.pack_synced", "seal.dir_renamed"] {
            let h = fresh(false);
            let fault = Arc::new(FaultFs::with_partial_writes(unsynced_fs(), seed));
            fault.arm_crash_point(point);
            let attempts = run(&h, fault.clone());
            check_recovery(
                &h,
                fault.recover(),
                &attempts,
                &format!("{point} seed {seed}"),
            );
        }
    }
}

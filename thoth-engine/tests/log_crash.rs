//! Power cuts at every occurrence of every named crash point of the commit path and the seal
//! protocol, and at every durability-relevant filesystem operation, including those recovery
//! itself performs. Recovery yields exactly the committed prefix: no acknowledged Batch is lost
//! or moved, none is duplicated, and a retry of an in-doubt Batch dedupes.
mod common;
use common::*;
use std::collections::HashMap;
use std::sync::Arc;
use thoth_engine::config::EngineConfig;
use thoth_engine::fs::{FaultFs, Fs, OpKind};
use thoth_engine::log::Ack;
use thoth_format::RecordBody;

const BATCHES: usize = 16;
/// This Batch's Put is over the 256 KiB format block target max (F11): the open scan and the
/// seal check it in pieces instead of buffering it.
const OVERSIZED: usize = 9;

fn crash_config() -> EngineConfig {
    let mut c = small_config();
    c.pack.block_target_min_bytes = 512;
    c.pack.block_target_max_bytes = 2048;
    c.log.seal_size_bytes = 4096;
    c.compaction.small_pack_max_bytes = 4096;
    c.validate().unwrap();
    c
}

fn batch(i: usize) -> (String, Vec<RecordBody>) {
    let repeat = if i == OVERSIZED { 30_000 } else { 40 };
    let payload = format!("payload {i} ").repeat(repeat);
    (
        format!("op-{i}"),
        vec![put(&format!("pk-{i}"), payload.as_bytes()), delete("x")],
    )
}

/// Every acknowledgement seen, by Op id. An acknowledged Batch must keep exactly these Seqs.
type Acks = HashMap<String, Ack>;

/// Opens and appends (or retries) Batches 0.. in order until one fails; the writer is then
/// failed for good. Enough data for at least two seals.
fn run(h: &Harness, fs: Arc<dyn Fs>, acks: &mut Acks) {
    let Ok(shard) = h.try_open(fs) else {
        return;
    };
    for i in 0..BATCHES {
        let (op_id, mutations) = batch(i);
        match append(&shard, &op_id, mutations) {
            Ok(ack) => {
                if let Some(seen) = acks.insert(op_id.clone(), ack) {
                    assert_eq!(seen, ack, "{op_id}: a retry returned other Seqs");
                }
            }
            Err(_) => return,
        }
    }
}

/// After the last power cut: recovery opens, a retry of every Batch dedupes or appends, and the
/// log ends up holding each Batch exactly once, in order, at its acknowledged Seqs.
fn check(h: &Harness, fs: Arc<dyn Fs>, mut acks: Acks, what: &str) {
    let shard = h
        .try_open(fs)
        .unwrap_or_else(|e| panic!("{what}: recovery must open: {e}"));
    drop(shard);
    run(h, unsynced_fs(), &mut acks);
    let shard = h.open(unsynced_fs());
    let all = committed(&shard);
    let ops: Vec<_> = all.iter().map(|b| b.op_id.clone()).collect();
    let expected: Vec<_> = (0..BATCHES).map(|i| batch(i).0.into_bytes()).collect();
    assert_eq!(
        ops, expected,
        "{what}: each batch committed exactly once, in order"
    );
    for (i, b) in all.iter().enumerate() {
        let rev = shard.get(format!("pk-{i}").as_bytes()).unwrap();
        let rev = rev.unwrap_or_else(|| panic!("{what}: pk-{i} unreadable"));
        assert_eq!(rev.doc_key.put_seq, b.first_seq + 1, "{what}: pk-{i}");
        let RecordBody::Put(expected) = &batch(i).1[0] else {
            unreachable!()
        };
        assert_eq!(rev.payload, expected.payload, "{what}: pk-{i}");
    }
    for b in &all {
        let op = String::from_utf8(b.op_id.clone()).unwrap();
        let ack = acks[&op];
        assert_eq!(
            (ack.first_seq, ack.last_seq),
            (b.first_seq, b.last_seq),
            "{what}: {op} moved"
        );
        assert_eq!(
            b.mutations,
            batch(op[3..].parse().unwrap()).1,
            "{what}: {op} changed"
        );
    }
}

fn faulty() -> Arc<FaultFs> {
    Arc::new(FaultFs::new(unsynced_fs()))
}

#[test]
fn a_crash_at_every_occurrence_of_every_named_crash_point_recovers_the_committed_prefix() {
    let hits: Vec<(String, u64)> = {
        let h = harness_with(crash_config());
        let fault = faulty();
        run(&h, fault.clone(), &mut Acks::new());
        let shard = h.open(fault.clone());
        assert!(
            shard.packs().len() >= 2,
            "the scenario seals at least twice"
        );
        assert!(
            shard
                .packs()
                .iter()
                .any(|p| p.bytes > thoth_format::limits::BLOCK_TARGET_MAX_BYTES as u64),
            "a seal streams the oversized record"
        );
        drop(shard);
        fault
            .crash_points_seen()
            .into_iter()
            .map(|p| {
                let n = fault.crash_point_hits(&p);
                (p, n)
            })
            .collect()
    };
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
        let n = hits
            .iter()
            .find(|(p, _)| p == expected)
            .map_or(0, |(_, n)| *n);
        // The active.* points run once on first open and once per seal.
        // Manifest GC runs on open, so the final reopen reaches the gc.* points.
        let min = if expected.starts_with("commit.") {
            BATCHES as u64
        } else if expected.starts_with("gc.") {
            1
        } else {
            2
        };
        assert!(n >= min, "{expected} reached {n} times: {hits:?}");
    }
    for (point, n) in &hits {
        for nth in 1..=*n {
            let h = harness_with(crash_config());
            let fault = faulty();
            fault.arm_crash_point_at(point, nth);
            let mut acks = Acks::new();
            run(&h, fault.clone(), &mut acks);
            if !fault.crashed() {
                // A gc.* point fires in the startup GC of the next open, which is not fatal.
                drop(h.try_open(fault.clone()));
            }
            assert!(fault.crashed(), "{point} #{nth} was reached");
            check(&h, fault.recover(), acks, &format!("{point} #{nth}"));
        }
    }
}

/// A first power cut that leaves recovery work: the output of an interrupted seal to remove, or
/// a torn Batch to cut.
#[derive(Clone, Copy, Debug)]
enum FirstCrash {
    InterruptedSeal,
    TornBatch,
}

fn first_crash(h: &Harness, kind: FirstCrash) -> (Arc<dyn Fs>, Acks) {
    let fault = faulty();
    match kind {
        FirstCrash::InterruptedSeal => fault.arm_crash_point("seal.segments_synced"),
        // Batch 5's mutation frames: 1 header append, 3 appends per Batch.
        FirstCrash::TornBatch => fault.tear_append(1 + 3 * 5 + 2, 7),
    }
    let mut acks = Acks::new();
    run(h, fault.clone(), &mut acks);
    assert!(fault.crashed(), "{kind:?} happened");
    (fault.recover(), acks)
}

#[test]
fn a_crash_at_every_filesystem_operation_including_recovery_recovers_the_committed_prefix() {
    const KINDS: [OpKind; 6] = [
        OpKind::Create,
        OpKind::Rename,
        OpKind::Remove,
        OpKind::SyncData,
        OpKind::SyncDir,
        OpKind::SetLen,
    ];
    for first in [FirstCrash::InterruptedSeal, FirstCrash::TornBatch] {
        // Baseline: count the operations of recovery plus the retries after it.
        let counts: Vec<(OpKind, u64)> = {
            let h = harness_with(crash_config());
            let (fs, mut acks) = first_crash(&h, first);
            let fault = Arc::new(FaultFs::new(fs));
            run(&h, fault.clone(), &mut acks);
            KINDS
                .into_iter()
                .map(|op| (op, fault.op_count(op)))
                .collect()
        };
        let recovery_ops = |op| counts.iter().find(|(k, _)| *k == op).unwrap().1;
        match first {
            FirstCrash::InterruptedSeal => assert!(recovery_ops(OpKind::Remove) >= 2),
            FirstCrash::TornBatch => assert!(recovery_ops(OpKind::SetLen) >= 1),
        }
        for (op, count) in &counts {
            for nth in 1..=*count {
                let what = format!("{first:?}, then {op:?} #{nth}");
                let h = harness_with(crash_config());
                let (fs, mut acks) = first_crash(&h, first);
                let fault = Arc::new(FaultFs::new(fs));
                fault.crash_at(*op, nth);
                run(&h, fault.clone(), &mut acks);
                check(&h, fault.recover(), acks, &what);
            }
        }
    }
}

#[test]
fn a_crash_that_keeps_random_unsynced_bytes_recovers_the_committed_prefix() {
    for seed in 0..8u64 {
        for point in ["commit.appended", "seal.pack_synced", "seal.dir_renamed"] {
            let h = harness_with(crash_config());
            let fault = Arc::new(FaultFs::with_partial_writes(unsynced_fs(), seed));
            fault.arm_crash_point(point);
            let mut acks = Acks::new();
            run(&h, fault.clone(), &mut acks);
            check(&h, fault.recover(), acks, &format!("{point} seed {seed}"));
        }
    }
}

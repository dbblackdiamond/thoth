//! Power cuts at every occurrence of every named crash point a compaction reaches (the output
//! id reservation's seal or rotation, the outputs' staging and renames, the manifest publish, one
//! more publish, and the GC that then deletes the inputs), and at every filesystem operation of
//! each kind it performs, each also with a seeded subset of unsynced namespace operations
//! surviving. Recovery yields the old or the new
//! Pack set, `get` of every key is unchanged, Seq coverage stays gapless, and a PK directory
//! rebuilt from the Packs agrees.
mod common;
use common::*;
use std::collections::BTreeMap;
use std::sync::Arc;
use thoth_engine::config::EngineConfig;
use thoth_engine::fs::{FaultFs, Fs, OpKind};
use thoth_engine::log::{PackInfo, Shard};
use thoth_engine::manifest::ManifestDelta;

fn crash_config() -> EngineConfig {
    let mut c = small_config();
    c.pack.block_target_min_bytes = 512;
    c.pack.block_target_max_bytes = 2048;
    c.log.seal_size_bytes = 4096;
    c.compaction.small_pack_max_bytes = 4096;
    c.validate().unwrap();
    c
}

const KEYS: usize = 8;

type Gets = BTreeMap<String, Option<(Vec<u8>, u64)>>;

fn gets(shard: &Shard) -> Gets {
    (0..KEYS)
        .map(|k| {
            let pk = format!("pk-{k}");
            let rev = shard.get(pk.as_bytes()).unwrap();
            (pk, rev.map(|r| (r.payload, r.doc_key.put_seq)))
        })
        .collect()
}

/// Four rounds of rewrites with deletes, then a flushed PK directory: every Pack is eligible.
/// Two Puts are over the 256 KiB format block target max (F11), so compaction streams one it
/// drops (round 0's pk-2) and one it keeps (round 3's pk-1).
/// With `empty_active`, an age seal first empties the active log, so the id reservation rotates
/// it instead of sealing.
fn setup(h: &Harness, fs: Arc<dyn Fs>, empty_active: bool) -> (Shard, Vec<PackInfo>, Gets) {
    let shard = h.open(fs);
    for r in 0..4 {
        for k in 0..KEYS {
            let oversized = (r, k) == (0, 2) || (r, k) == (3, 1);
            let payload = format!("round {r} key {k} ").repeat(if oversized { 20_000 } else { 20 });
            let pk = format!("pk-{k}");
            append(
                &shard,
                &format!("r{r}-k{k}"),
                vec![put(&pk, payload.as_bytes())],
            )
            .unwrap();
        }
        let deletes = (0..KEYS).step_by(3).map(|k| delete(&format!("pk-{k}")));
        append(&shard, &format!("r{r}-del"), deletes.collect()).unwrap();
    }
    if empty_active {
        append(&shard, "filler", vec![delete("never-written")]).unwrap();
        h.clock.advance(h.config.log.seal_age);
        // Not "a Pack appeared": a size seal still in flight would satisfy that before the age
        // rotation ran, which then lands after the faults are armed. A settle covers the
        // rotation that is due as well as the seal in flight.
        shard.settle_seals().unwrap();
    }
    flush_for_compaction(&shard, &h.config);
    // Seals run in the background: none may still be in flight once the faults are armed.
    shard.settle_seals().unwrap();
    let packs = shard.packs();
    assert!(packs.len() >= 2, "{packs:?}");
    let before = gets(&shard);
    (shard, packs, before)
}

/// Compacts every Pack (the oldest included, so tombstones are dropped too), publishes once
/// more so the inputs' manifest is no longer the predecessor GC keeps, then GCs, which deletes
/// the inputs. Any step may hit the armed fault.
fn compact(shard: &Shard, inputs: &[PackInfo]) {
    let ids: Vec<u64> = inputs.iter().map(|p| p.pack_id).collect();
    // The id reservation's rotation is sealed in the background, inside the window too. It is
    // settled before the last GC: a seal publishing after that GC's listing leaves one manifest
    // fewer to remove, and the armed run then misses a crash point the dry run hit (4pyh).
    if shard.compact_packs(&ids).is_ok()
        && shard.settle_seals().is_ok()
        && shard.publish(ManifestDelta::default()).is_ok()
    {
        let _ = shard.gc();
    }
    let _ = shard.settle_seals();
}

fn check(h: &Harness, fs: Arc<dyn Fs>, inputs: &[PackInfo], before: &Gets, what: &str) {
    let shard = h
        .try_open(fs)
        .unwrap_or_else(|e| panic!("{what}: recovery must open: {e}"));
    assert_eq!(&gets(&shard), before, "{what}: get unchanged");
    let packs = shard.packs();
    let mut next = 1;
    for p in &packs {
        assert_eq!(p.first_seq, next, "{what}: gapless: {packs:?}");
        next = p.last_seq + 1;
    }
    let end = inputs.last().unwrap().last_seq;
    let covering: Vec<u64> = packs
        .iter()
        .filter(|p| p.last_seq <= end)
        .map(|p| p.pack_id)
        .collect();
    let old: Vec<u64> = inputs.iter().map(|p| p.pack_id).collect();
    assert!(
        covering == old || covering.iter().all(|id| !old.contains(id)),
        "{what}: the old or the new Pack set, not a mix: {covering:?} vs {old:?}"
    );
    // The system keeps working: another compaction of the same range runs.
    flush_for_compaction(&shard, &h.config);
    let range: Vec<PackInfo> = packs.into_iter().filter(|p| p.last_seq <= end).collect();
    compact(&shard, &range);
    assert_eq!(
        &gets(&shard),
        before,
        "{what}: get unchanged after a second run"
    );
    drop(shard);
    std::fs::remove_dir_all(h.root.join("derived")).unwrap();
    let shard = h.open(unsynced_fs());
    assert_eq!(
        &gets(&shard),
        before,
        "{what}: a rebuilt PK directory agrees"
    );
}

fn fault_fs(seed: Option<u64>) -> Arc<FaultFs> {
    Arc::new(match seed {
        None => FaultFs::new(unsynced_fs()),
        Some(seed) => FaultFs::with_partial_dir_entries(unsynced_fs(), seed),
    })
}

/// Every crash point's hit count so far.
fn hits_by_point(f: &FaultFs) -> BTreeMap<String, u64> {
    f.crash_points_seen()
        .into_iter()
        .map(|p| {
            let n = f.crash_point_hits(&p);
            (p, n)
        })
        .collect()
}

/// The points hit since `start`, with how often.
fn hits_since(f: &FaultFs, start: &BTreeMap<String, u64>) -> BTreeMap<String, u64> {
    hits_by_point(f)
        .into_iter()
        .map(|(p, n)| {
            let d = n - start.get(&p).copied().unwrap_or(0);
            (p, d)
        })
        .filter(|(_, d)| *d > 0)
        .collect()
}

const SEEDS: [Option<u64>; 3] = [None, Some(1), Some(2)];

/// Runs independent cases on a few threads: each mostly waits on fjall's real syncs.
fn par_for_each<T: Sync>(cases: &[T], run: impl Fn(&T) + Sync) {
    let next = std::sync::atomic::AtomicUsize::new(0);
    std::thread::scope(|s| {
        for _ in 0..8 {
            s.spawn(|| loop {
                let i = next.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                let Some(case) = cases.get(i) else { return };
                run(case);
            });
        }
    });
}

#[test]
fn a_crash_at_every_named_crash_point_of_a_compaction_recovers_the_old_or_the_new_packs() {
    let mut cases: Vec<(bool, String, u64, Option<u64>)> = Vec::new();
    let mut dry: [Vec<(String, u64)>; 2] = Default::default();
    for empty_active in [false, true] {
        // Baseline: which points a compaction, its GC and the setup's variant reach, how often.
        let hits: Vec<(String, u64)> = {
            let h = harness_with(crash_config());
            let fault = fault_fs(None);
            let (shard, inputs, _) = setup(&h, fault.clone(), empty_active);
            let start = hits_by_point(&fault);
            compact(&shard, &inputs);
            hits_since(&fault, &start).into_iter().collect()
        };
        dry[empty_active as usize] = hits.clone();
        let reached = |p: &str| hits.iter().any(|(q, _)| q == p);
        for expected in [
            "active.renamed",
            "compaction.pack_synced",
            "compaction.dir_synced",
            "compaction.dir_renamed",
            "compaction.dirs_synced",
            "compaction.pack_renamed",
            "compaction.segments_synced",
            "manifest.synced",
            "current.renamed",
            "gc.pack_removed",
            "gc.dir_removed",
            "gc.segments_synced",
        ] {
            assert!(reached(expected), "{expected} reached: {hits:?}");
        }
        assert_eq!(
            reached("seal.segments_synced"),
            !empty_active,
            "the reservation seals a non-empty active log and rotates an empty one: {hits:?}"
        );
        for (p, n) in hits {
            for k in 1..=n {
                cases.extend(SEEDS.map(|seed| (empty_active, p.clone(), k, seed)));
            }
        }
    }
    par_for_each(&cases, |(empty_active, point, k, seed)| {
        let what = format!("{point} #{k}, entry seed {seed:?}, empty active log {empty_active}");
        let h = harness_with(crash_config());
        let fault = fault_fs(*seed);
        let (shard, inputs, before) = setup(&h, fault.clone(), *empty_active);
        let start = hits_by_point(&fault);
        fault.arm_crash_point_at(point, fault.crash_point_hits(point) + k);
        compact(&shard, &inputs);
        assert!(
            fault.crashed(),
            "{what} was reached: this run's hits {:?}, the dry run's {:?}",
            hits_since(&fault, &start),
            dry[*empty_active as usize]
        );
        drop(shard);
        check(&h, fault.recover(), &inputs, &before, &what);
    });
}

#[test]
fn a_crash_at_every_filesystem_operation_of_a_compaction_recovers_the_old_or_the_new_packs() {
    const KINDS: [OpKind; 7] = [
        OpKind::Create,
        OpKind::Append,
        OpKind::SyncData,
        OpKind::Rename,
        OpKind::SyncDir,
        OpKind::Remove,
        OpKind::SetLen,
    ];
    let counts: Vec<(OpKind, u64)> = {
        let h = harness_with(crash_config());
        let fault = fault_fs(None);
        let (shard, inputs, _) = setup(&h, fault.clone(), false);
        let start: Vec<u64> = KINDS.iter().map(|&op| fault.op_count(op)).collect();
        compact(&shard, &inputs);
        KINDS
            .iter()
            .zip(start)
            .map(|(&op, s)| (op, fault.op_count(op) - s))
            .collect()
    };
    for op in [
        OpKind::Create,
        OpKind::Rename,
        OpKind::SyncDir,
        OpKind::Remove,
    ] {
        assert!(
            counts.iter().any(|&(k, n)| k == op && n > 0),
            "{op:?}: {counts:?}"
        );
    }
    let mut cases = Vec::new();
    for &(op, n) in &counts {
        // Data ops are not namespace operations: the entry seed changes nothing for them.
        let seeds: &[Option<u64>] = match op {
            OpKind::Append | OpKind::SyncData | OpKind::SetLen => &SEEDS[..1],
            _ => &SEEDS,
        };
        for k in 1..=n {
            cases.extend(seeds.iter().map(|&seed| (op, k, seed)));
        }
    }
    par_for_each(&cases, |&(op, k, seed)| {
        let what = format!("{op:?} #{k}, entry seed {seed:?}");
        let h = harness_with(crash_config());
        let fault = fault_fs(seed);
        let (shard, inputs, before) = setup(&h, fault.clone(), false);
        fault.crash_at(op, fault.op_count(op) + k);
        compact(&shard, &inputs);
        assert!(fault.crashed(), "{what} was reached");
        drop(shard);
        check(&h, fault.recover(), &inputs, &before, &what);
    });
}

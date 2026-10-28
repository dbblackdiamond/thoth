//! Power cuts at every occurrence of every named crash point a compaction reaches (the output
//! id reservation's seal, the outputs' staging and renames, the manifest publish and the GC
//! after it), and at every filesystem operation of each kind it performs, each also with a
//! seeded subset of unsynced namespace operations surviving. Recovery yields the old or the new
//! Pack set, `get` of every key is unchanged, Seq coverage stays gapless, and a PK directory
//! rebuilt from the Packs agrees.
mod common;
use common::*;
use std::collections::BTreeMap;
use std::sync::Arc;
use thoth_engine::config::EngineConfig;
use thoth_engine::fs::{FaultFs, Fs, OpKind};
use thoth_engine::log::{PackInfo, Shard};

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
fn setup(h: &Harness, fs: Arc<dyn Fs>) -> (Shard, Vec<PackInfo>, Gets) {
    let shard = h.open(fs);
    for r in 0..4 {
        for k in 0..KEYS {
            let payload = format!("round {r} key {k} ").repeat(20);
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
    shard.flush_pk_directory().unwrap();
    let packs = shard.packs();
    assert!(packs.len() >= 2, "{packs:?}");
    let before = gets(&shard);
    (shard, packs, before)
}

/// Compacts every Pack (the oldest included, so tombstones are dropped too), then GCs; either
/// may hit the armed fault.
fn compact(shard: &Shard, inputs: &[PackInfo]) {
    let ids: Vec<u64> = inputs.iter().map(|p| p.pack_id).collect();
    if shard.compact_packs(&ids).is_ok() {
        let _ = shard.gc();
    }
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
    shard.flush_pk_directory().unwrap();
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
    // Baseline: which points a compaction and its GC reach, and how often.
    let hits: Vec<(String, u64)> = {
        let h = harness_with(crash_config());
        let fault = fault_fs(None);
        let (shard, inputs, _) = setup(&h, fault.clone());
        let seen = |f: &FaultFs| -> BTreeMap<String, u64> {
            f.crash_points_seen()
                .into_iter()
                .map(|p| {
                    let n = f.crash_point_hits(&p);
                    (p, n)
                })
                .collect()
        };
        let start = seen(&fault);
        compact(&shard, &inputs);
        seen(&fault)
            .into_iter()
            .map(|(p, n)| {
                let d = n - start.get(&p).copied().unwrap_or(0);
                (p, d)
            })
            .filter(|(_, d)| *d > 0)
            .collect()
    };
    for expected in [
        "seal.segments_synced",
        "active.renamed",
        "compaction.pack_synced",
        "compaction.dir_synced",
        "compaction.dir_renamed",
        "compaction.dirs_synced",
        "compaction.pack_renamed",
        "compaction.segments_synced",
        "manifest.synced",
        "current.renamed",
        "gc.segments_synced",
    ] {
        assert!(
            hits.iter().any(|(p, _)| p == expected),
            "{expected} reached: {hits:?}"
        );
    }
    let cases: Vec<(&str, u64, Option<u64>)> = hits
        .iter()
        .flat_map(|(p, n)| (1..=*n).flat_map(move |k| SEEDS.map(|seed| (&p[..], k, seed))))
        .collect();
    par_for_each(&cases, |&(point, k, seed)| {
        let what = format!("{point} #{k}, entry seed {seed:?}");
        let h = harness_with(crash_config());
        let fault = fault_fs(seed);
        let (shard, inputs, before) = setup(&h, fault.clone());
        fault.arm_crash_point_at(point, fault.crash_point_hits(point) + k);
        compact(&shard, &inputs);
        assert!(fault.crashed(), "{what} was reached");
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
        let (shard, inputs, _) = setup(&h, fault.clone());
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
        let (shard, inputs, before) = setup(&h, fault.clone());
        fault.crash_at(op, fault.op_count(op) + k);
        compact(&shard, &inputs);
        assert!(fault.crashed(), "{what} was reached");
        drop(shard);
        check(&h, fault.recover(), &inputs, &before, &what);
    });
}

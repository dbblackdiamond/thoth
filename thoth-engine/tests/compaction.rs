//! Canonical compaction (ADR-0005): seq-adjacent Packs at or below `pk_directory_seq` are
//! rewritten without their Dead revisions, published through the writer, and the inputs are
//! retained until unpinned. `get` of every Primary key is identical before and after, across
//! reopens and power cuts, and the Packs keep covering one gapless Seq range.
mod common;
use common::*;
use std::collections::BTreeMap;
use thoth_engine::config::EngineConfig;
use thoth_engine::log::{CompactionOutcome, PackInfo, Shard};
use thoth_format::{LogRecord, RecordBody};

fn compaction_config() -> EngineConfig {
    let mut c = small_config();
    c.pack.block_target_min_bytes = 512;
    c.pack.block_target_max_bytes = 2048;
    c.log.seal_size_bytes = 4096;
    c.compaction.small_pack_max_bytes = 4096;
    c.validate().unwrap();
    c
}

const KEYS: usize = 12;

fn key(k: usize) -> String {
    format!("pk-{k}")
}

/// Round `r` rewrites every key (round 0 creates them); every third key is then deleted in odd
/// rounds. Enough for several seals per round.
fn write_rounds(shard: &Shard, rounds: usize) {
    for r in 0..rounds {
        for k in 0..KEYS {
            let payload = format!("round {r} key {k} ").repeat(20);
            append(
                shard,
                &format!("r{r}-k{k}"),
                vec![put(&key(k), payload.as_bytes())],
            )
            .unwrap();
        }
        if r % 2 == 1 {
            let deletes = (0..KEYS).step_by(3).map(|k| delete(&key(k))).collect();
            append(shard, &format!("r{r}-del"), deletes).unwrap();
        }
    }
}

/// `get` of every key: (payload, put_seq), or None.
fn gets(shard: &Shard) -> BTreeMap<String, Option<(Vec<u8>, u64)>> {
    (0..KEYS)
        .map(|k| {
            let rev = shard.get(key(k).as_bytes()).unwrap();
            (key(k), rev.map(|r| (r.payload, r.doc_key.put_seq)))
        })
        .collect()
}

/// The Packs and the active log cover one gapless Seq range from Seq 1.
fn assert_gapless(packs: &[PackInfo], committed_seq: u64) {
    let mut next = 1;
    for p in packs {
        assert_eq!(
            p.first_seq, next,
            "Pack {} leaves a gap: {packs:?}",
            p.pack_id
        );
        assert!(p.last_seq >= p.first_seq);
        next = p.last_seq + 1;
    }
    assert!(
        next <= committed_seq + 1,
        "Packs run past the committed Seq"
    );
}

fn replayed(shard: &Shard) -> Vec<LogRecord> {
    let mut records = Vec::new();
    shard.replay(1, |r| records.push(r.clone())).unwrap();
    records
}

#[test]
fn compaction_drops_dead_revisions_and_every_get_is_unchanged() {
    let h = harness_with(compaction_config());
    let shard = h.open_real();
    write_rounds(&shard, 4);
    shard.flush_pk_directory().unwrap();
    let before = gets(&shard);
    let inputs: Vec<u64> = shard.packs().iter().map(|p| p.pack_id).collect();
    assert!(inputs.len() >= 4, "the scenario seals several Packs");
    let puts_before = replayed(&shard)
        .iter()
        .filter(|r| matches!(r.body, RecordBody::Put(_)))
        .count();

    let outcome = shard.compact_packs(&inputs).unwrap();
    let CompactionOutcome::Compacted(report) = outcome else {
        panic!("compaction ran: {outcome:?}")
    };
    assert_eq!(report.inputs, inputs);
    assert!(report.bytes_out < report.bytes_in, "{report:?}");
    let packs = shard.packs();
    assert!(packs.iter().all(|p| !inputs.contains(&p.pack_id)));
    assert_gapless(&packs, shard.committed_seq());
    assert_eq!(gets(&shard), before, "get is identical after compaction");
    let puts_after = replayed(&shard)
        .iter()
        .filter(|r| matches!(r.body, RecordBody::Put(_)))
        .count();
    assert!(
        puts_after < puts_before && puts_after >= before.values().flatten().count(),
        "dead Puts dropped, live ones kept: {puts_before} -> {puts_after}"
    );
    drop(shard);

    let shard = h.open_real();
    assert_eq!(
        shard.packs(),
        packs,
        "the compacted Packs are listed on open"
    );
    assert_eq!(gets(&shard), before, "get is identical after reopen");
}

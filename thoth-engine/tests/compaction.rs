//! Canonical compaction (ADR-0005): seq-adjacent Packs at or below the compaction horizon are
//! rewritten without their Dead revisions, published through the writer, and the inputs are
//! retained until unpinned. `get` of every Primary key is identical before and after, across
//! reopens and power cuts, and the Packs keep covering one gapless Seq range.
mod common;
use common::*;
use std::collections::BTreeMap;
use std::sync::Arc;
use thoth_engine::config::{EngineConfig, Pool};
use thoth_engine::fs::{FsError, FsFile};
use thoth_engine::log::{
    metric_names, CompactionOutcome, CompactionReport, LogError, PackInfo, Shard,
};
use thoth_engine::telemetry::Telemetry;
use thoth_engine::visibility::{VisibilityStep, VisibilityWorker};
use thoth_format::{LogRecord, RecordBody, NO_PUT_SEQ};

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
fn write_rounds(shard: &Shard, rounds: std::ops::Range<usize>) {
    for r in rounds {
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
    // Size seals run in the background: let them publish, so the Packs are stable.
    shard.settle_seals().unwrap();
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

fn compacted(outcome: Result<CompactionOutcome, LogError>) -> CompactionReport {
    match outcome {
        Ok(CompactionOutcome::Compacted(report)) => report,
        other => panic!("expected a compaction, got {other:?}"),
    }
}

/// Seals the active log by age, after a Batch that changes no key, so it is never empty.
fn age_seal(h: &Harness, shard: &Shard) {
    static FILLERS: std::sync::atomic::AtomicUsize = std::sync::atomic::AtomicUsize::new(0);
    let i = FILLERS.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    append(shard, &format!("filler-{i}"), vec![delete("never-written")]).unwrap();
    shard.settle_seals().unwrap();
    let n = shard.packs().len();
    h.clock.advance(h.config.log.seal_age);
    eventually("an age seal", || shard.packs().len() > n);
}

fn ids(packs: &[PackInfo]) -> Vec<u64> {
    packs.iter().map(|p| p.pack_id).collect()
}

/// Records with a DeleteById of `pk`, and Puts of `pk`, in a replay from Seq 1.
fn records_of(shard: &Shard, pk: &str) -> (usize, usize) {
    let records = replayed(shard);
    let deletes = records
        .iter()
        .filter(|r| matches!(&r.body, RecordBody::DeleteById { pk: k } if k == pk.as_bytes()))
        .count();
    let puts = records
        .iter()
        .filter(|r| matches!(&r.body, RecordBody::Put(p) if p.pk == pk.as_bytes()))
        .count();
    (deletes, puts)
}

/// Removes the Operation and PK directories, so the next open rebuilds them from the Packs.
fn lose_directories(h: &Harness) {
    std::fs::remove_dir_all(h.root.join("derived")).unwrap();
}

#[test]
fn compaction_drops_dead_revisions_and_every_get_is_unchanged() {
    let h = harness_with(compaction_config());
    let telemetry = Telemetry::new();
    let shard = telemetry.in_scope(|| h.open_real());
    write_rounds(&shard, 0..4);
    flush_for_compaction(&shard, &h.config);
    let before = gets(&shard);
    let inputs: Vec<u64> = shard.packs().iter().map(|p| p.pack_id).collect();
    assert!(inputs.len() >= 4, "the scenario seals several Packs");
    let puts_before = replayed(&shard)
        .iter()
        .filter(|r| matches!(r.body, RecordBody::Put(_)))
        .count();

    let report = compacted(shard.compact_packs(&inputs));
    assert_eq!(report.inputs, inputs);
    let m = telemetry.snapshot();
    assert_eq!(m.counter(metric_names::COMPACTION_RUNS, &[]), Some(1));
    assert_eq!(
        m.counter(metric_names::COMPACTION_BYTES_IN, &[]),
        Some(report.bytes_in)
    );
    assert_eq!(
        m.counter(metric_names::COMPACTION_BYTES_OUT, &[]),
        Some(report.bytes_out)
    );
    let ratio = report.dead_puts as f64 / report.puts_in as f64;
    assert!(ratio > 0.5, "most Puts were rewritten: {report:?}");
    assert_eq!(
        m.gauge(metric_names::COMPACTION_DEAD_RATIO, &[]),
        Some(ratio)
    );
    assert_eq!(
        m.pool_bytes(Pool::Compaction),
        Some(0),
        "the pool is released"
    );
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

#[test]
fn a_delete_by_id_is_carried_unless_the_oldest_pack_is_in_the_merge_and_a_rebuild_never_resurrects()
{
    let h = harness_with(compaction_config());
    let shard = h.open_real();
    append(&shard, "v", vec![put("victim", b"first revision")]).unwrap();
    age_seal(&h, &shard);
    append(&shard, "o", vec![put("other", b"x")]).unwrap();
    append(&shard, "d", vec![delete("victim")]).unwrap();
    age_seal(&h, &shard);
    flush_for_compaction(&shard, &h.config);
    let packs = shard.packs();
    assert_eq!(packs.len(), 2);

    // Not the oldest Pack: the victim's Put survives in Pack 1, so the tombstone must stay.
    compacted(shard.compact_packs(&[packs[1].pack_id]));
    assert_eq!(records_of(&shard, "victim"), (1, 1), "tombstone carried");
    assert_eq!(shard.get(b"victim").unwrap(), None);
    drop(shard);
    lose_directories(&h);
    let shard = h.open_real();
    assert_eq!(
        shard.get(b"victim").unwrap(),
        None,
        "a rebuilt PK directory does not resurrect the deleted key"
    );
    assert_eq!(
        shard.get(b"other").unwrap().unwrap().payload,
        cbor_payload(b"x")
    );

    // With the oldest Pack in the merge, the Put and its tombstone both go.
    flush_for_compaction(&shard, &h.config);
    let packs = shard.packs();
    compacted(shard.compact_packs(&ids(&packs[..2])));
    assert_eq!(records_of(&shard, "victim"), (0, 0), "both dropped");
    drop(shard);
    lose_directories(&h);
    let shard = h.open_real();
    assert_eq!(shard.get(b"victim").unwrap(), None);
    assert_eq!(
        shard.get(b"other").unwrap().unwrap().payload,
        cbor_payload(b"x")
    );
    assert_gapless(&shard.packs(), shard.committed_seq());
}

/// thoth-ng-6xc9.97: a get's PK directory lookup, then its key deleted or written again and a
/// compaction that drops the Put it found, published before the get reads that Put: the get
/// answers as of a lookup after the publish, never `Inconsistent` for a Put no Pack holds.
#[test]
fn a_get_whose_put_a_compaction_drops_after_its_lookup_answers_the_key_as_it_is_now() {
    let h = harness_with(compaction_config());
    let shard = h.open_real();
    append(&shard, "g", vec![put("deleted", b"first")]).unwrap();
    append(&shard, "m", vec![put("rewritten", b"first")]).unwrap();
    age_seal(&h, &shard);
    let found = |pk: &str| Some(shard.get(pk.as_bytes()).unwrap().unwrap().doc_key);
    let (deleted, rewritten) = (found("deleted"), found("rewritten"));
    append(&shard, "d", vec![delete("deleted")]).unwrap();
    append(&shard, "r", vec![put("rewritten", b"second")]).unwrap();
    age_seal(&h, &shard);
    flush_for_compaction(&shard, &h.config);
    let report = compacted(shard.compact_packs(&[shard.packs()[0].pack_id]));
    assert_eq!(report.dead_puts, 2, "{report:?}");

    assert_eq!(shard.get_found(b"deleted", deleted).unwrap(), None);
    let now = shard.get_found(b"rewritten", rewritten).unwrap().unwrap();
    assert_eq!(now.payload, cbor_payload(b"second"));
    assert_eq!(Some(now.doc_key), found("rewritten"));
}

#[test]
fn inputs_past_pk_directory_seq_or_not_seq_adjacent_are_refused() {
    let h = harness_with(compaction_config());
    let shard = h.open_real();
    write_rounds(&shard, 0..3);
    let packs = shard.packs();
    assert!(
        shard.pk_directory_seq() < packs[0].last_seq,
        "nothing flushed yet"
    );
    let refused = |r: Result<CompactionOutcome, LogError>| {
        assert!(matches!(r, Err(LogError::CompactionRefused(_))), "{r:?}")
    };
    refused(shard.compact_packs(&ids(&packs)));
    assert_eq!(shard.compact().unwrap(), CompactionOutcome::Idle);
    flush_for_compaction(&shard, &h.config);
    refused(shard.compact_packs(&[packs[0].pack_id, packs[2].pack_id]));
    refused(shard.compact_packs(&[packs[1].pack_id, packs[0].pack_id]));
    refused(shard.compact_packs(&[999_999]));
    refused(shard.compact_packs(&[]));
    assert_eq!(shard.packs(), packs, "a refusal changes nothing");
}

#[test]
fn the_dead_fraction_trigger_compacts_mostly_dead_packs_even_after_a_reopen() {
    let mut config = compaction_config();
    config.compaction.small_pack_count_trigger = 1000;
    let h = harness_with(config);
    let shard = h.open_real();
    write_rounds(&shard, 0..1);
    age_seal(&h, &shard);
    let first_round = ids(&shard.packs());
    flush_for_compaction(&shard, &h.config);
    assert_eq!(
        shard.compact().unwrap(),
        CompactionOutcome::Idle,
        "no deaths yet"
    );
    // Every key of the first round rewritten: those Packs are wholly dead.
    for k in 0..KEYS {
        append(&shard, &format!("again-{k}"), vec![put(&key(k), b"new")]).unwrap();
    }
    age_seal(&h, &shard);
    let before = gets(&shard);
    // The counts are persisted with each seal's manifest.
    drop(shard);
    let shard = h.open_real();
    flush_for_compaction(&shard, &h.config);
    let mut compacted_ids = Vec::new();
    while let CompactionOutcome::Compacted(report) = shard.compact().unwrap() {
        assert_eq!(report.inputs.len(), 1, "one Pack per dead-fraction run");
        assert!(report.dead_puts * 2 >= report.puts_in, "{report:?}");
        compacted_ids.extend(report.inputs);
        assert!(compacted_ids.len() < 100, "the trigger converges");
    }
    for id in &first_round {
        assert!(
            compacted_ids.contains(id),
            "Pack {id} of the first round compacted"
        );
    }
    assert_eq!(gets(&shard), before);
}

#[test]
fn the_small_pack_trigger_merges_runs_of_small_packs_capped_at_the_trigger_count() {
    let mut config = compaction_config();
    config.compaction.small_pack_count_trigger = 3;
    let h = harness_with(config);
    let shard = h.open_real();
    for i in 0..6 {
        append(
            &shard,
            &format!("op-{i}"),
            vec![put(&format!("k{i}"), b"v")],
        )
        .unwrap();
        age_seal(&h, &shard);
    }
    flush_for_compaction(&shard, &h.config);
    let packs = shard.packs();
    let before = gets_of(&shard, 6);
    let report = compacted(shard.compact());
    assert_eq!(
        report.inputs,
        ids(&packs[..3]),
        "a run capped at the trigger count"
    );
    assert_eq!(report.dead_puts, 0);
    let report = compacted(shard.compact());
    // The first run's output is small too: it leads the next run.
    assert_eq!(report.inputs.len(), 3, "then the next run: {report:?}");
    assert_eq!(report.inputs[1..], ids(&packs[3..5])[..]);
    assert_eq!(gets_of(&shard, 6), before);
    let after = shard.packs();
    assert!(after.len() < packs.len(), "{after:?}");
    assert_gapless(&after, shard.committed_seq());
}

fn gets_of(shard: &Shard, n: usize) -> Vec<Option<Vec<u8>>> {
    (0..n)
        .map(|i| {
            shard
                .get(format!("k{i}").as_bytes())
                .unwrap()
                .map(|r| r.payload)
        })
        .collect()
}

#[test]
fn a_pinned_reader_keeps_reading_the_inputs_during_and_after_compaction() {
    let h = harness_with(compaction_config());
    let shard = Arc::new(h.open_real());
    write_rounds(&shard, 0..4);
    flush_for_compaction(&shard, &h.config);
    let history = replayed(&shard);
    let before = gets(&shard);
    let inputs = shard.packs();
    let input_files: Vec<_> = inputs
        .iter()
        .map(|p| h.segments().join(format!("doc-{:06}.pack", p.pack_id)))
        .collect();

    // A replay that pins the old manifest, then stalls after its first record.
    let (started_tx, started) = std::sync::mpsc::channel();
    let (resume, resume_rx) = std::sync::mpsc::channel::<()>();
    let replay = {
        let shard = shard.clone();
        std::thread::spawn(move || {
            let mut records = Vec::new();
            shard
                .replay(1, |r| {
                    if records.is_empty() {
                        started_tx.send(()).unwrap();
                        resume_rx.recv().unwrap();
                    }
                    records.push(r.clone());
                })
                .unwrap();
            records
        })
    };
    started.recv().unwrap();
    let stop = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let reader = {
        let (shard, stop, before) = (shard.clone(), stop.clone(), before.clone());
        std::thread::spawn(move || {
            let mut reads = 0;
            while !stop.load(std::sync::atomic::Ordering::Relaxed) || reads == 0 {
                assert_eq!(gets(&shard), before, "a get during compaction");
                reads += 1;
            }
        })
    };
    compacted(shard.compact_packs(&ids(&inputs)));
    shard.gc().unwrap();
    stop.store(true, std::sync::atomic::Ordering::Relaxed);
    join_within(reader, "the concurrent reader");
    for f in &input_files {
        assert!(f.exists(), "{} kept while a replay pins it", f.display());
    }
    resume.send(()).unwrap();
    assert_eq!(
        join_within(replay, "the pinned replay"),
        history,
        "the pinned replay reads the whole old history"
    );
    // GC also keeps the committed manifest's predecessor: one more publish frees the inputs.
    append(&shard, "later", vec![put("later", b"x")]).unwrap();
    age_seal(&h, &shard);
    shard.gc().unwrap();
    for f in &input_files {
        assert!(!f.exists(), "{} deleted once unpinned", f.display());
    }
    assert_eq!(gets(&shard), before);
}

#[test]
fn a_wholly_dead_expired_input_leaves_a_footer_only_pack_that_keeps_seq_coverage() {
    let h = harness_with(compaction_config());
    let shard = h.open_real();
    write_rounds(&shard, 0..1);
    age_seal(&h, &shard);
    let dead = shard.packs();
    write_rounds(&shard, 1..2);
    age_seal(&h, &shard);
    flush_for_compaction(&shard, &h.config);
    let before = gets(&shard);

    // Inside retention the framing stays: the Operation directory rebuild needs the Op ids.
    let report = compacted(shard.compact_packs(&[dead[0].pack_id]));
    let out = &report.outputs[..];
    assert_eq!(out.len(), 1);
    assert_eq!(out[0].min_put_seq, NO_PUT_SEQ);
    assert!(out[0].record_count > 0, "BatchStart and BatchCommit kept");

    h.clock.advance(h.config.log.op_id_retention);
    let report = compacted(shard.compact_packs(&[out[0].pack_id]));
    let empty = &report.outputs[0];
    assert_eq!(report.outputs.len(), 1);
    assert_eq!((empty.record_count, empty.block_count), (0, 0));
    assert_eq!(
        (empty.min_put_seq, empty.max_put_seq),
        (NO_PUT_SEQ, NO_PUT_SEQ)
    );
    assert_eq!(
        (empty.first_seq, empty.last_seq),
        (dead[0].first_seq, dead[0].last_seq)
    );
    assert_gapless(&shard.packs(), shard.committed_seq());
    drop(shard);
    let shard = h.open_real();
    assert_eq!(gets(&shard), before);
    assert_gapless(&shard.packs(), shard.committed_seq());
    drop(shard);
    lose_directories(&h);
    let shard = h.open_real();
    assert_eq!(gets(&shard), before, "a rebuild reads the footer-only Pack");
}

#[test]
fn a_compaction_that_does_not_fit_the_pool_backs_off_then_lets_others_run_without_resealing() {
    use thoth_engine::config::BLOCK_READ_BYTES;
    use thoth_format::limits::MAX_RECORD_BYTES;
    let mut config = small_config();
    config.memory.compaction_bytes = config.compaction_floor_bytes();
    config.validate().unwrap();
    let floor = config.memory.compaction_bytes;
    let (working, piece) = (floor - BLOCK_READ_BYTES, config.pack.block_target_max_bytes);
    let h = harness_with(config);
    let telemetry = Telemetry::new();
    let shard = telemetry.in_scope(|| h.open_real());
    // One maximal record is a block of its own, streamed a piece at a time (F11).
    let big = vec![7u8; MAX_RECORD_BYTES - 64];
    append(&shard, "big", vec![put("big", &big)]).unwrap();
    age_seal(&h, &shard);
    append(&shard, "x", vec![put("x", b"x1"), put("y", b"y1")]).unwrap();
    age_seal(&h, &shard);
    append(
        &shard,
        "again",
        vec![put("big", b"no longer big"), put("x", b"x2")],
    )
    .unwrap();
    age_seal(&h, &shard);
    flush_for_compaction(&shard, &h.config);
    // Dead fractions: the big Pack 1.0, the x/y Pack 0.5, the last one 0.
    let before = shard.packs();
    assert_eq!(before.len(), 3);

    // Another holder leaves room for the builder's buffers but not one more piece: streaming
    // the deadest Pack backs off and publishes nothing. The active log is empty after the age
    // seal, so the id reservation rotates it and adds no Pack.
    let other_bytes = floor - working - piece + 1;
    let other = shard.hold_compaction_pool(other_bytes);
    assert_eq!(shard.compact().unwrap(), CompactionOutcome::BackedOff);
    assert_eq!(shard.packs(), before, "nothing published");
    let m = telemetry.snapshot();
    assert_eq!(m.counter(metric_names::COMPACTION_BACKOFFS, &[]), Some(1));
    assert_eq!(
        m.pool_bytes(Pool::Compaction),
        Some(other_bytes),
        "only the other holder's bytes"
    );
    let staged: Vec<String> = std::fs::read_dir(h.segments())
        .unwrap()
        .map(|e| e.unwrap().file_name().into_string().unwrap())
        .filter(|n| n.ends_with(".tmp"))
        .collect();
    assert!(
        staged.is_empty(),
        "the abandoned outputs are removed: {staged:?}"
    );

    // The next run skips the Pack that backed off and takes the next candidate, whose small
    // blocks fit, on the ids the abandoned run reserved: no second seal although the active
    // log now holds a Batch.
    append(&shard, "pending", vec![put("z", b"z")]).unwrap();
    let report = compacted(shard.compact());
    assert_eq!(report.inputs, vec![before[1].pack_id]);
    assert_eq!(report.dead_puts, 1);
    let after = shard.packs();
    assert_eq!(
        after.len(),
        before.len(),
        "no Pack added by a reservation seal"
    );
    assert_eq!(after[0], before[0]);

    // Alone in the pool at its floor, the maximal record streams through its CRC and is dropped.
    drop(other);
    let report = compacted(shard.compact_packs(&[before[0].pack_id]));
    assert_eq!(report.dead_puts, 1);
    assert!(
        report.bytes_out < 1 << 20,
        "the dead maximal record is gone"
    );
    assert_eq!(telemetry.snapshot().pool_bytes(Pool::Compaction), Some(0));
    for (k, v) in [
        ("big", &b"no longer big"[..]),
        ("x", b"x2"),
        ("y", b"y1"),
        ("z", b"z"),
    ] {
        assert_eq!(
            shard.get(k.as_bytes()).unwrap().unwrap().payload,
            cbor_payload(v),
            "{k}"
        );
    }
}

#[test]
fn the_sampled_dead_fraction_estimates_a_pack_within_tolerance() {
    // One Pack of 200 distinct keys, then every even key rewritten: exactly half its Puts die.
    let fraction_triggers = |trigger: f64| {
        let mut config = compaction_config();
        config.log.seal_size_bytes = 1 << 20;
        config.compaction.small_pack_max_bytes = 1 << 20;
        config.compaction.small_pack_count_trigger = 1000;
        config.compaction.dead_sample_puts = 16;
        config.compaction.dead_fraction_trigger = trigger;
        config.validate().unwrap();
        let h = harness_with(config);
        let shard = h.open_real();
        for k in 0..200 {
            let payload = format!("key {k} ").repeat(10);
            append(
                &shard,
                &format!("a{k}"),
                vec![put(&format!("k{k}"), payload.as_bytes())],
            )
            .unwrap();
        }
        age_seal(&h, &shard);
        let first = shard.packs()[0].clone();
        assert!(
            first.block_count > 16,
            "more blocks than the sample reads: {first:?}"
        );
        for k in (0..200).step_by(2) {
            append(
                &shard,
                &format!("b{k}"),
                vec![put(&format!("k{k}"), b"new")],
            )
            .unwrap();
        }
        age_seal(&h, &shard);
        flush_for_compaction(&shard, &h.config);
        match shard.compact().unwrap() {
            CompactionOutcome::Compacted(r) => {
                assert_eq!(r.inputs, vec![first.pack_id]);
                assert_eq!(
                    (r.puts_in, r.dead_puts),
                    (200, 100),
                    "the run counts exactly"
                );
                true
            }
            CompactionOutcome::Idle => false,
            other => panic!("{other:?}"),
        }
    };
    // Tolerance: an estimate of the true 0.5 lands within 0.15 of it.
    assert!(
        fraction_triggers(0.35),
        "an estimate of 0.5 reaches a 0.35 trigger"
    );
    assert!(
        !fraction_triggers(0.65),
        "an estimate of 0.5 stays under a 0.65 trigger"
    );
}

#[test]
fn the_background_worker_compacts_once_a_trigger_fires() {
    let mut config = compaction_config();
    config.compaction.interval = std::time::Duration::from_millis(5);
    let h = harness_with(config);
    let shard = h.open_real();
    write_rounds(&shard, 0..4);
    let before = gets(&shard);
    let packs = shard.packs();
    // Nothing is eligible until the PK directory's runs are durable.
    std::thread::sleep(std::time::Duration::from_millis(50));
    assert_eq!(shard.packs(), packs);
    flush_for_compaction(&shard, &h.config);
    eventually("a background compaction", || {
        shard.packs().iter().any(|p| !packs.contains(p))
    });
    assert_eq!(gets(&shard), before);
    assert_gapless(&shard.packs(), shard.committed_seq());
}

/// What `write_rounds(0..=last)` leaves: each key's last round's payload, or None for every
/// third key after an odd round.
fn expected_payloads(last: usize) -> BTreeMap<String, Option<Vec<u8>>> {
    (0..KEYS)
        .map(|k| {
            let deleted = last % 2 == 1 && k % 3 == 0;
            let payload = format!("round {last} key {k} ").repeat(20).into_bytes();
            (key(k), (!deleted).then(|| cbor_payload(payload)))
        })
        .collect()
}

fn payloads(shard: &Shard) -> BTreeMap<String, Option<Vec<u8>>> {
    gets(shard)
        .into_iter()
        .map(|(k, v)| (k, v.map(|(payload, _)| payload)))
        .collect()
}

#[test]
fn compaction_publishing_concurrently_with_ingest_and_seals_keeps_every_get_exact() {
    let mut config = compaction_config();
    config.compaction.interval = std::time::Duration::from_millis(1);
    config.compaction.small_pack_count_trigger = 2;
    let h = harness_with(config);
    let telemetry = Telemetry::new();
    let shard = Arc::new(telemetry.in_scope(|| h.open_real()));
    let stop = Arc::new(std::sync::atomic::AtomicBool::new(false));
    // Keeps the compaction horizon close behind, so the background worker always has inputs.
    let flusher = {
        let (shard, stop, config) = (shard.clone(), stop.clone(), h.config.clone());
        std::thread::spawn(move || {
            let mut w = VisibilityWorker::new(&shard, None, config).unwrap();
            while !stop.load(std::sync::atomic::Ordering::Relaxed) {
                shard.flush_pk_directory().unwrap();
                while w.step(&shard).unwrap() != VisibilityStep::Idle {}
                std::thread::sleep(std::time::Duration::from_millis(2));
            }
        })
    };
    let rounds = 8;
    for r in 0..rounds {
        write_rounds(&shard, r..r + 1);
        assert_eq!(payloads(&shard), expected_payloads(r), "round {r}");
        assert_gapless(&shard.packs(), shard.committed_seq());
    }
    eventually("background compactions", || {
        telemetry
            .snapshot()
            .counter(metric_names::COMPACTION_RUNS, &[])
            .is_some_and(|n| n >= 3)
    });
    stop.store(true, std::sync::atomic::Ordering::Relaxed);
    join_within(flusher, "the flusher");
    assert_eq!(payloads(&shard), expected_payloads(rounds - 1));
    drop(shard);
    let shard = h.open_real();
    assert_eq!(payloads(&shard), expected_payloads(rounds - 1));
    assert_gapless(&shard.packs(), shard.committed_seq());
}

#[test]
fn an_output_never_splits_after_the_last_batch_into_an_empty_range() {
    let h = harness_with(compaction_config());
    let shard = h.open_real();
    for k in 0..5 {
        let payload = format!("key {k} ").repeat(30);
        append(
            &shard,
            &format!("op-{k}"),
            vec![put(&key(k), payload.as_bytes())],
        )
        .unwrap();
    }
    // A last Batch big enough that the output crosses its size target exactly at its commit.
    let big: Vec<u8> = (0..9000u32)
        .map(|i| (i.wrapping_mul(2_654_435_761) >> 13) as u8)
        .collect();
    append(&shard, "big", vec![put("big", &big)]).unwrap();
    eventually("a size seal", || !shard.packs().is_empty());
    flush_for_compaction(&shard, &h.config);
    let input = shard.packs()[0].clone();
    let report = compacted(shard.compact_packs(&[input.pack_id]));
    for o in &report.outputs {
        assert!(
            o.first_seq <= o.last_seq,
            "an empty-range output: {report:?}"
        );
    }
    assert_eq!(report.outputs.last().unwrap().last_seq, input.last_seq);
    assert_eq!(
        shard.get(b"big").unwrap().unwrap().payload,
        cbor_payload(&big)
    );
    drop(shard);
    let shard = h.open_real();
    assert_gapless(&shard.packs(), shard.committed_seq());
    assert_eq!(
        shard.get(b"big").unwrap().unwrap().payload,
        cbor_payload(&big)
    );
}

/// Passes everything through, but holds the first call of crash point `point` until released.
struct PauseFs {
    inner: Arc<dyn thoth_engine::fs::Fs>,
    point: &'static str,
    /// Pauses only while armed.
    armed: std::sync::atomic::AtomicBool,
    /// (reached, released)
    state: std::sync::Mutex<(bool, bool)>,
    changed: std::sync::Condvar,
}

impl PauseFs {
    fn wait_reached(&self) {
        let mut s = self.state.lock().unwrap();
        while !s.0 {
            s = self.changed.wait(s).unwrap();
        }
    }

    fn release(&self) {
        self.state.lock().unwrap().1 = true;
        self.changed.notify_all();
    }
}

impl thoth_engine::fs::Fs for PauseFs {
    fn create(&self, p: &std::path::Path) -> Result<Box<dyn FsFile>, FsError> {
        self.inner.create(p)
    }
    fn open(&self, p: &std::path::Path) -> Result<Box<dyn FsFile>, FsError> {
        self.inner.open(p)
    }
    fn open_append(&self, p: &std::path::Path) -> Result<Box<dyn FsFile>, FsError> {
        self.inner.open_append(p)
    }
    fn rename(&self, a: &std::path::Path, b: &std::path::Path) -> Result<(), FsError> {
        self.inner.rename(a, b)
    }
    fn remove(&self, p: &std::path::Path) -> Result<(), FsError> {
        self.inner.remove(p)
    }
    fn list(&self, p: &std::path::Path) -> Result<Vec<String>, FsError> {
        self.inner.list(p)
    }
    fn create_dir_all(&self, p: &std::path::Path) -> Result<(), FsError> {
        self.inner.create_dir_all(p)
    }
    fn sync_dir(&self, p: &std::path::Path) -> Result<(), FsError> {
        self.inner.sync_dir(p)
    }
    fn crash_point(&self, name: &str) -> Result<(), FsError> {
        if name == self.point && self.armed.load(std::sync::atomic::Ordering::SeqCst) {
            let mut s = self.state.lock().unwrap();
            if !s.1 {
                s.0 = true;
                self.changed.notify_all();
                while !s.1 {
                    s = self.changed.wait(s).unwrap();
                }
            }
        }
        Ok(())
    }
}

#[test]
fn gc_between_the_outputs_renames_and_their_publish_leaves_them_alone() {
    let h = harness_with(compaction_config());
    let fs = Arc::new(PauseFs {
        inner: unsynced_fs(),
        point: "compaction.dirs_synced",
        armed: std::sync::atomic::AtomicBool::new(true),
        state: Default::default(),
        changed: Default::default(),
    });
    let shard = Arc::new(h.open(fs.clone()));
    write_rounds(&shard, 0..3);
    flush_for_compaction(&shard, &h.config);
    let before = gets(&shard);
    let inputs = ids(&shard.packs());
    let run = {
        let shard = shard.clone();
        std::thread::spawn(move || shard.compact_packs(&inputs))
    };
    // The outputs' .dirs are in place, their Packs not yet, nothing published: only staging
    // keeps GC off them.
    fs.wait_reached();
    shard.gc().unwrap();
    fs.release();
    compacted(join_within(run, "the compaction"));
    assert_eq!(gets(&shard), before);
    drop(shard);
    let shard = h.open(unsynced_fs());
    assert_eq!(gets(&shard), before);
    assert_gapless(&shard.packs(), shard.committed_seq());
}

/// thoth-ng-yyyx.96: a Server's stop waited 27 s on a Move's destination's Shard, whose close
/// joined its compaction thread in the middle of a run.
#[test]
fn a_shard_closed_while_its_background_compaction_runs_stops_the_run_which_publishes_nothing() {
    let mut config = compaction_config();
    config.compaction.interval = std::time::Duration::from_millis(5);
    config.compaction.small_pack_count_trigger = 4;
    let h = harness_with(config);
    let fs = Arc::new(PauseFs {
        inner: unsynced_fs(),
        point: "compaction.pack_synced",
        armed: std::sync::atomic::AtomicBool::new(true),
        state: Default::default(),
        changed: Default::default(),
    });
    let shard = Arc::new(h.open(fs.clone()));
    // Four small Packs of live Puts that do not compress, about 3.6 KiB each: the background
    // run merging them splits its output at the third, and holds there, a Pack left to read.
    let mut x = 0x9e37_79b9_7f4a_7c15_u64;
    let mut noise = || -> String {
        (0..900)
            .map(|_| {
                x ^= x << 13;
                x ^= x >> 7;
                x ^= x << 17;
                format!("{:02x}", x as u8)
            })
            .collect()
    };
    for i in 0..4 {
        let puts = (0..2).map(|j| put(&key(2 * i + j), noise().as_bytes()));
        append(&shard, &format!("op-{i}"), puts.collect()).unwrap();
        age_seal(&h, &shard);
    }
    flush_for_compaction(&shard, &h.config);
    fs.wait_reached();
    let (before, packs) = (gets(&shard), ids(&shard.packs()));
    let closing = Arc::downgrade(&shard);
    let closed = std::thread::spawn(move || drop(shard));
    eventually("the close begins", || closing.strong_count() == 0);
    // The close stops the run first thing: let the run go on once it has.
    std::thread::sleep(std::time::Duration::from_millis(200));
    fs.release();
    join_within(closed, "the close");
    let shard = h.open(unsynced_fs());
    assert_eq!(ids(&shard.packs()), packs);
    assert_eq!(gets(&shard), before);
    assert_gapless(&shard.packs(), shard.committed_seq());
}

#[test]
fn compacted_inputs_leave_the_read_caches_so_gc_leaves_no_handle_on_their_deleted_files() {
    let h = harness_with(compaction_config());
    let shard = h.open(unsynced_fs());
    write_rounds(&shard, 0..4);
    flush_for_compaction(&shard, &h.config);
    drop(shard);
    let fs = Arc::new(ReadCountingFs::default());
    let telemetry = Telemetry::new();
    let shard = telemetry.in_scope(|| h.open(fs.clone()));
    // Reading every key caches blocks, .dirs and read handles of the Packs that hold them.
    let before = gets(&shard);
    let inputs = shard.packs();
    let path = |p: &PackInfo| h.segments().join(format!("doc-{:06}.pack", p.pack_id));
    assert!(inputs.iter().any(|p| fs.open_handles_at(&path(p)) > 0));
    let pools = || {
        let snap = telemetry.snapshot();
        [Pool::BlockCache, Pool::BlockDirCache].map(|p| snap.pool_bytes(p).unwrap())
    };
    assert!(pools().iter().all(|&b| b > 0));
    compacted(shard.compact_packs(&ids(&inputs)));
    // Every cached entry was an input's: the publish evicted them all.
    assert_eq!(pools(), [0, 0], "inputs' blocks or .dirs stay cached");
    // Publish once more, so the inputs' manifest is no longer the predecessor GC keeps.
    shard
        .publish(thoth_engine::manifest::ManifestDelta::default())
        .unwrap();
    shard.gc().unwrap();
    for p in &inputs {
        assert!(!path(p).exists(), "GC kept Pack {}", p.pack_id);
        assert_eq!(
            fs.open_handles_at(&path(p)),
            0,
            "a cached handle keeps deleted Pack {} open",
            p.pack_id
        );
    }
    assert_eq!(gets(&shard), before);
}

#[test]
fn a_manifest_fallback_adopts_by_seq_continuity_never_a_compaction_output() {
    // Two fallbacks, each from the same history: a reservation published a high active id, the
    // compaction published, then the reservation's rotated log was sealed and published.
    for rotted in [1, 2] {
        let what = format!("{rotted} newest manifests rotted");
        let h = harness_with(compaction_config());
        let fs = Arc::new(PauseFs {
            inner: unsynced_fs(),
            point: "seal.pack_synced",
            armed: std::sync::atomic::AtomicBool::new(false),
            state: Default::default(),
            changed: Default::default(),
        });
        let shard = Arc::new(h.open(fs.clone()));
        write_rounds(&shard, 0..4);
        flush_for_compaction(&shard, &h.config);
        let before = gets(&shard);
        let inputs = shard.packs();
        // A Batch in the active log, so the reservation rotates it rather than only replacing it.
        append(&shard, "tail", vec![delete("never-written")]).unwrap();
        // The rotated log's seal waits until the compaction has published: the seal's manifest
        // comes last, and the compaction's predecessor is the reservation's.
        fs.armed.store(true, std::sync::atomic::Ordering::SeqCst);
        let run = {
            let (shard, inputs) = (shard.clone(), ids(&inputs));
            std::thread::spawn(move || shard.compact_packs(&inputs))
        };
        fs.wait_reached();
        let report = compacted(join_within(run, "the compaction"));
        fs.release();
        shard.settle_seals().unwrap();
        let after = shard.packs();
        let sealed: Vec<PackInfo> = after
            .iter()
            .filter(|p| p.first_seq > inputs.last().unwrap().last_seq)
            .cloned()
            .collect();
        assert_eq!(
            sealed.len(),
            1,
            "{what}: the reservation sealed the active log"
        );
        let reserved_active = shard.pin().manifest().active_pack_id;
        drop(shard);

        // The seal's manifest rots: the fallback is the compaction's, which lists the outputs
        // but not the sealed Pack, whose id is below its reserved active one. With the
        // compaction's rotted too, it is the reservation's, which lists the inputs: the outputs
        // start inside the listed Seqs and are never adopted.
        corrupt_newest_manifests(&h, rotted);
        let shard = h
            .try_open(unsynced_fs())
            .unwrap_or_else(|e| panic!("{what}: open adopts by Seq continuity: {e}"));
        let packs = shard.packs();
        let listed = if rotted == 1 {
            &report.outputs
        } else {
            &inputs
        };
        assert_eq!(&packs[..listed.len()], &listed[..], "{what}");
        assert_eq!(
            &packs[listed.len()..],
            &sealed[..],
            "{what}: the sealed Pack is adopted"
        );
        assert!(
            sealed[0].pack_id < reserved_active,
            "{what}: below the reserved active id"
        );
        assert_gapless(&packs, shard.committed_seq());
        assert_eq!(gets(&shard), before, "{what}");
    }
}

/// Bytes of the newest `MANIFEST-*` flipped, as bit rot would.
fn corrupt_newest_manifests(h: &Harness, n: usize) {
    let mut names: Vec<_> = std::fs::read_dir(&h.root)
        .unwrap()
        .map(|e| e.unwrap().file_name().into_string().unwrap())
        .filter(|n| n.starts_with("MANIFEST-"))
        .collect();
    names.sort();
    for name in &names[names.len() - n..] {
        let path = h.root.join(name);
        let mut bytes = std::fs::read(&path).unwrap();
        let last = bytes.len() - 1;
        bytes[last] ^= 0x40;
        std::fs::write(&path, bytes).unwrap();
    }
}

#[test]
fn a_manifest_fallback_after_a_partly_installed_spare_id_output_still_opens() {
    use thoth_engine::config::BlockCodec;
    use thoth_engine::fs::FaultFs;
    let mut config = compaction_config();
    config.pack.block_codec = BlockCodec::None;
    config.validate().unwrap();
    let keys = |shard: &Shard| -> Vec<Option<Vec<u8>>> {
        (0..10)
            .map(|k| {
                shard
                    .get(format!("k{k}").as_bytes())
                    .unwrap()
                    .map(|r| r.payload)
            })
            .collect()
    };
    for seed in 0..12u64 {
        let what = format!("entry seed {seed}");
        let h = harness_with(config.clone());
        let fault = Arc::new(FaultFs::with_partial_dir_entries(unsynced_fs(), seed));
        let shard = h.open(fault.clone());
        // Rewrites: the early Packs are mostly dead.
        for r in 0..4 {
            for k in 0..10 {
                let payload = format!("r{r} ").repeat(60);
                append(
                    &shard,
                    &format!("r{r}k{k}"),
                    vec![put(&format!("k{k}"), payload.as_bytes())],
                )
                .unwrap();
            }
        }
        shard.settle_seals().unwrap();
        flush_for_compaction(&shard, &h.config);
        // Run 1 leaves spare ids, which are below every Pack sealed after its reservation.
        let first: Vec<u64> = shard.packs().iter().take(4).map(|p| p.pack_id).collect();
        compacted(shard.compact_packs(&first));
        shard.settle_seals().unwrap();
        // A fresh, wholly live Pack sealed after run 1.
        let n = shard.packs().len();
        let mut i = 0;
        while shard.packs().len() == n {
            let payload = format!("v{i} ").repeat(60);
            append(
                &shard,
                &format!("live{i}"),
                vec![put(&format!("live{i}"), payload.as_bytes())],
            )
            .unwrap();
            i += 1;
            shard.settle_seals().unwrap();
        }
        let sealed = shard.packs().last().unwrap().clone();
        flush_for_compaction(&shard, &h.config);
        let before = keys(&shard);
        // Run 2 compacts it into spare ids: a power cut lands between its outputs' renames.
        fault.arm_crash_point("compaction.pack_renamed");
        let _ = shard.compact_packs(&[sealed.pack_id]);
        drop(shard);
        let fs = fault.recover();
        // The manifest that published the sealed Pack rots: open falls back to its predecessor,
        // which does not list it, and finds the sealed Pack and a partial output both starting
        // where its Packs end.
        corrupt_newest_manifests(&h, 1);
        let shard = h
            .try_open(fs)
            .unwrap_or_else(|e| panic!("{what}: recovery must open: {e}"));
        assert_eq!(keys(&shard), before, "{what}");
        assert_gapless(&shard.packs(), shard.committed_seq());
    }
}

//! Canonical compaction (ADR-0005): seq-adjacent Packs at or below `pk_directory_seq` are
//! rewritten without their Dead revisions, published through the writer, and the inputs are
//! retained until unpinned. `get` of every Primary key is identical before and after, across
//! reopens and power cuts, and the Packs keep covering one gapless Seq range.
mod common;
use common::*;
use std::collections::BTreeMap;
use std::sync::Arc;
use thoth_engine::config::{EngineConfig, Pool};
use thoth_engine::log::{
    metric_names, CompactionOutcome, CompactionReport, LogError, PackInfo, Shard,
};
use thoth_engine::telemetry::Telemetry;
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
    shard.flush_pk_directory().unwrap();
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
    shard.flush_pk_directory().unwrap();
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
    assert_eq!(shard.get(b"other").unwrap().unwrap().payload, b"x");

    // With the oldest Pack in the merge, the Put and its tombstone both go.
    shard.flush_pk_directory().unwrap();
    let packs = shard.packs();
    compacted(shard.compact_packs(&ids(&packs[..2])));
    assert_eq!(records_of(&shard, "victim"), (0, 0), "both dropped");
    drop(shard);
    lose_directories(&h);
    let shard = h.open_real();
    assert_eq!(shard.get(b"victim").unwrap(), None);
    assert_eq!(shard.get(b"other").unwrap().unwrap().payload, b"x");
    assert_gapless(&shard.packs(), shard.committed_seq());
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
    shard.flush_pk_directory().unwrap();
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
    shard.flush_pk_directory().unwrap();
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
    shard.flush_pk_directory().unwrap();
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
fn the_small_pack_trigger_merges_a_run_of_small_packs() {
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
    shard.flush_pk_directory().unwrap();
    let packs = shard.packs();
    let before = gets_of(&shard, 6);
    let report = compacted(shard.compact());
    assert_eq!(report.inputs, ids(&packs), "the whole run of small Packs");
    assert_eq!(report.dead_puts, 0);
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
    shard.flush_pk_directory().unwrap();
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
    shard.flush_pk_directory().unwrap();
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
fn a_compaction_that_does_not_fit_the_pool_backs_off_and_publishes_nothing() {
    use thoth_format::limits::{MAX_BLOCK_BYTES, MAX_RECORD_BYTES};
    let mut config = small_config();
    config.memory.compaction_bytes = MAX_BLOCK_BYTES as u64;
    config.validate().unwrap();
    let h = harness_with(config);
    let telemetry = Telemetry::new();
    let shard = telemetry.in_scope(|| h.open_real());
    // One maximal record is a raw block of its own: with two output block buffers beside it,
    // compacting it needs more than the pool's floor.
    let big = vec![7u8; MAX_RECORD_BYTES - 64];
    append(&shard, "big", vec![put("big", &big)]).unwrap();
    append(&shard, "small", vec![put("small", b"s")]).unwrap();
    age_seal(&h, &shard);
    append(&shard, "big-again", vec![put("big", b"no longer big")]).unwrap();
    age_seal(&h, &shard);
    shard.flush_pk_directory().unwrap();
    let before = shard.packs();

    let outcome = shard.compact_packs(&[before[0].pack_id]).unwrap();
    assert_eq!(outcome, CompactionOutcome::BackedOff);
    assert_eq!(shard.packs(), before, "nothing published");
    let m = telemetry.snapshot();
    assert_eq!(m.counter(metric_names::COMPACTION_BACKOFFS, &[]), Some(1));
    assert_eq!(m.pool_bytes(Pool::Compaction), Some(0));
    let staged: Vec<String> = std::fs::read_dir(h.segments())
        .unwrap()
        .map(|e| e.unwrap().file_name().into_string().unwrap())
        .filter(|n| n.ends_with(".tmp"))
        .collect();
    assert!(
        staged.is_empty(),
        "the abandoned outputs are removed: {staged:?}"
    );
    drop(shard);

    let mut config = h.config.clone();
    config.memory.compaction_bytes = 2 * MAX_BLOCK_BYTES as u64;
    config.memory.block_cache_bytes = 128 << 20;
    config.validate().unwrap();
    let mut h = h;
    h.config = config;
    let shard = h.open_real();
    shard.flush_pk_directory().unwrap();
    let report = compacted(shard.compact_packs(&[before[0].pack_id]));
    assert_eq!(report.dead_puts, 1);
    assert!(
        report.bytes_out < 1 << 20,
        "the dead maximal record is gone"
    );
    assert_eq!(
        shard.get(b"big").unwrap().unwrap().payload,
        b"no longer big"
    );
    assert_eq!(shard.get(b"small").unwrap().unwrap().payload, b"s");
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
    shard.flush_pk_directory().unwrap();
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
            (key(k), (!deleted).then_some(payload))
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
    // Keeps pk_directory_seq close behind, so the background worker always has inputs.
    let flusher = {
        let (shard, stop) = (shard.clone(), stop.clone());
        std::thread::spawn(move || {
            while !stop.load(std::sync::atomic::Ordering::Relaxed) {
                shard.flush_pk_directory().unwrap();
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

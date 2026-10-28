//! Op id dedupe through the Operation directory.
mod common;
use common::*;
use std::sync::Arc;
use std::time::Duration;
use thoth_engine::clock::Clock;
use thoth_engine::fs::{FaultFs, RealFs};
use thoth_engine::log::{metric_names, AppendError};
use thoth_engine::telemetry::Telemetry;
use thoth_format::{FileHeader, RecordBody, SealFooter};

#[test]
fn a_retry_with_the_same_content_returns_the_recorded_outcome_without_appending() {
    let h = harness();
    let shard = h.open_real();
    let first = append(&shard, "op-1", vec![put("a", b"1")]).unwrap();
    let retry = append(&shard, "op-1", vec![put("a", b"1")]).unwrap();
    assert_eq!(retry, first);
    assert_eq!(shard.committed_seq(), first.last_seq);
    assert_eq!(committed(&shard).len(), 1);
}

#[test]
fn a_reused_op_id_with_different_content_is_a_conflict() {
    let h = harness();
    let shard = h.open_real();
    append(&shard, "op-1", vec![put("a", b"1")]).unwrap();
    let err = append(&shard, "op-1", vec![put("a", b"2")]).unwrap_err();
    assert!(matches!(err, AppendError::OpIdConflict), "{err}");
    assert_eq!(committed(&shard).len(), 1);
}

#[test]
fn a_duplicate_of_an_in_flight_batch_waits_for_its_outcome() {
    let h = harness();
    let (fs, gate) = GateFs::new(Arc::new(RealFs));
    let shard = Arc::new(h.open(fs));
    for fail in [false, true] {
        let op = format!("op-{fail}");
        gate.close();
        let spawn = |op: String, payload: &'static [u8]| {
            let shard = shard.clone();
            std::thread::spawn(move || append(&shard, &op, vec![put("a", payload)]))
        };
        let first = spawn(op.clone(), b"1");
        gate.wait_for_blocked(1);
        let duplicate = spawn(op.clone(), b"1");
        let conflict = append(&shard, &op, vec![put("a", b"other")]);
        assert!(matches!(conflict, Err(AppendError::OpIdConflict)));
        std::thread::sleep(Duration::from_millis(20));
        assert!(
            !duplicate.is_finished(),
            "the duplicate waits for the first attempt"
        );
        gate.open(fail);
        let (first, duplicate) = (first.join().unwrap(), duplicate.join().unwrap());
        match fail {
            false => assert_eq!(first.unwrap(), duplicate.unwrap()),
            true => {
                assert!(matches!(first, Err(AppendError::Failed(_))));
                assert!(matches!(duplicate, Err(AppendError::Failed(_))));
            }
        }
    }
    drop(shard);
    // The failed attempt is in doubt (its bytes may have landed); neither duplicate appended.
    let shard = h.open_real();
    let ops: Vec<_> = committed(&shard).into_iter().map(|b| b.op_id).collect();
    assert_eq!(ops[0], b"op-false");
    assert!(
        ops.len() <= 2 && ops[1..].iter().all(|op| op == b"op-true"),
        "{ops:?}"
    );
}

#[test]
fn an_op_id_is_forgotten_after_the_retention_window() {
    let h = harness();
    let shard = h.open_real();
    let first = append(&shard, "op-1", vec![put("a", b"1")]).unwrap();
    h.clock
        .advance(h.config.log.op_id_retention - Duration::from_millis(1));
    assert_eq!(append(&shard, "op-1", vec![put("a", b"1")]).unwrap(), first);
    h.clock.advance(Duration::from_millis(1));
    // Outside the window the Op id is new again: different content is accepted...
    let reused = append(&shard, "op-1", vec![put("a", b"2")]).unwrap();
    assert!(reused.first_seq > first.last_seq);
    // ...and from then on dedupes against the new outcome.
    assert_eq!(
        append(&shard, "op-1", vec![put("a", b"2")]).unwrap(),
        reused
    );
}

#[test]
fn the_sweep_deletes_expired_op_ids() {
    let h = harness();
    let telemetry = Telemetry::new();
    let shard = telemetry.in_scope(|| h.open_real());
    let start = h.clock.now_ms();
    append(&shard, "op-1", vec![put("a", b"1")]).unwrap();
    h.clock
        .advance(h.config.log.op_id_retention + h.config.log.op_id_sweep_interval);
    eventually("a sweep", || {
        telemetry.snapshot().counter(metric_names::OPS_SWEPT, &[]) == Some(1)
    });
    // Back inside the window, only a deleted entry can make the Op id new again.
    h.clock.set(start + 1);
    append(&shard, "op-1", vec![put("a", b"2")]).unwrap();
}

#[test]
fn a_lost_operation_directory_is_rebuilt_from_the_log() {
    let mut config = small_config();
    config.log.op_directory_catch_up_batches = 2;
    let h = harness_with(config);
    let shard = h.open_real();
    let first = append(&shard, "op-1", vec![put("a", b"1")]).unwrap();
    let second = append(&shard, "op-2", vec![put("b", b"2")]).unwrap();
    let rest: Vec<_> = (3..=5)
        .map(|i| append(&shard, &format!("op-{i}"), vec![delete("c")]).unwrap())
        .collect();
    drop(shard);
    std::fs::remove_dir_all(h.root.join("derived")).unwrap();

    let shard = h.open_real();
    assert_eq!(append(&shard, "op-1", vec![put("a", b"1")]).unwrap(), first);
    assert_eq!(
        append(&shard, "op-2", vec![put("b", b"2")]).unwrap(),
        second
    );
    assert!(matches!(
        append(&shard, "op-2", vec![put("b", b"x")]),
        Err(AppendError::OpIdConflict)
    ));
    for (i, ack) in (3..=5).zip(rest) {
        let retry = append(&shard, &format!("op-{i}"), vec![delete("c")]).unwrap();
        assert_eq!(
            retry, ack,
            "batches past a full catch-up chunk are recorded too"
        );
    }
    assert_eq!(committed(&shard).len(), 5);
}

#[test]
fn a_lagging_operation_directory_catches_up_from_the_log() {
    let h = harness();
    let derived = h.root.join("derived");
    let snapshot = h.root.with_file_name("derived-snapshot");
    let shard = h.open_real();
    append(&shard, "op-1", vec![put("a", b"1")]).unwrap();
    drop(shard);
    copy_dir(&derived, &snapshot);
    let shard = h.open_real();
    let second = append(&shard, "op-2", vec![put("b", b"2")]).unwrap();
    drop(shard);
    std::fs::remove_dir_all(&derived).unwrap();
    copy_dir(&snapshot, &derived);

    let shard = h.open_real();
    assert_eq!(
        append(&shard, "op-2", vec![put("b", b"2")]).unwrap(),
        second
    );
    assert_eq!(committed(&shard).len(), 2);
}

fn copy_dir(from: &std::path::Path, to: &std::path::Path) {
    std::fs::create_dir_all(to).unwrap();
    for entry in std::fs::read_dir(from).unwrap() {
        let entry = entry.unwrap();
        let target = to.join(entry.file_name());
        if entry.file_type().unwrap().is_dir() {
            copy_dir(&entry.path(), &target);
        } else {
            std::fs::copy(entry.path(), target).unwrap();
        }
    }
}

#[test]
fn the_sweep_deletes_in_bounded_batches_across_ticks() {
    let mut config = small_config();
    config.log.op_id_sweep_batch_entries = 8;
    let h = harness_with(config);
    let telemetry = Telemetry::new();
    let shard = telemetry.in_scope(|| h.open(unsynced_fs()));
    for i in 0..50 {
        append(&shard, &format!("op-{i}"), vec![delete("a")]).unwrap();
    }
    h.clock
        .advance(h.config.log.op_id_retention + h.config.log.op_id_sweep_interval);
    eventually("all 50 expired op ids swept", || {
        telemetry.snapshot().counter(metric_names::OPS_SWEPT, &[]) == Some(50)
    });
    let batches = telemetry
        .snapshot()
        .histogram(metric_names::OPS_SWEEP_BATCH_ENTRIES, &[])
        .unwrap();
    assert!(batches.max <= 8.0, "{batches:?}");
    assert!(batches.count >= 7, "{batches:?}");
}

/// Measures how long admission holds the in-flight lock: one fjall point lookup. Run with
/// `cargo test --release --test log_dedupe -- --ignored --nocapture`.
#[test]
#[ignore]
fn measure_admission_lookup_under_the_inflight_lock() {
    let dir = tempfile::tempdir().unwrap();
    let db = fjall::Database::builder(dir.path()).open().unwrap();
    let ks = db
        .keyspace("ops", fjall::KeyspaceCreateOptions::default)
        .unwrap();
    const N: u32 = 100_000;
    for i in 0..N {
        ks.insert(format!("o-op-{i}"), [0u8; 56]).unwrap();
    }
    let started = std::time::Instant::now();
    for i in 0..N {
        assert!(ks.get(format!("o-op-{}", i * 7919 % N)).unwrap().is_some());
    }
    let hit = started.elapsed() / N;
    let started = std::time::Instant::now();
    for i in 0..N {
        assert!(ks.get(format!("o-miss-{i}")).unwrap().is_none());
    }
    let miss = started.elapsed() / N;

    let h = harness();
    let shard = h.open(unsynced_fs());
    append(&shard, "op", vec![delete("a")]).unwrap();
    let rt = tokio::runtime::Builder::new_current_thread()
        .build()
        .unwrap();
    let started = std::time::Instant::now();
    for _ in 0..10_000 {
        rt.block_on(shard.append_batch(b"op".to_vec(), vec![delete("a")]))
            .unwrap();
    }
    let dedupe = started.elapsed() / 10_000;
    eprintln!("fjall get: hit {hit:?}, miss {miss:?}; dedupe-hit append end to end {dedupe:?}");
}

fn commit_times(shard: &thoth_engine::log::Shard) -> Vec<u64> {
    let mut times = Vec::new();
    shard
        .replay(1, |r| {
            if let RecordBody::BatchCommit(c) = &r.body {
                times.push(c.committed_at_ms);
            }
        })
        .unwrap();
    times
}

fn lose_operation_directory(h: &Harness) {
    std::fs::remove_dir_all(h.root.join("derived")).unwrap();
}

/// Empties the Operation directory's keyspace, applied Seq included, and keeps the PK directory.
/// Losing `derived/` loses both, and the PK directory's rebuild then reads every Pack (P3), so
/// only this shows the Operation directory skipping expired Packs on its own.
fn lose_only_the_operation_entries(h: &Harness) {
    let db = fjall::Database::builder(h.root.join("derived").join("directories"))
        .open()
        .unwrap();
    let ops = db
        .keyspace(
            &IDENTITY.keyspace_name("ops"),
            fjall::KeyspaceCreateOptions::default,
        )
        .unwrap();
    let keys: Vec<_> = ops.iter().map(|kv| kv.into_inner().unwrap().0).collect();
    for k in keys {
        ops.remove(k).unwrap();
    }
    db.persist(fjall::PersistMode::SyncAll).unwrap();
}

/// Seals the active log by age, waiting for the Pack to appear.
fn seal_by_age(h: &Harness, shard: &thoth_engine::log::Shard) {
    let packs = shard.packs().len();
    h.clock.advance(h.config.log.seal_age);
    eventually("an age seal", || shard.packs().len() == packs + 1);
}

#[test]
fn a_rebuilt_operation_directory_keeps_each_batchs_commit_time() {
    let h = harness();
    let shard = h.open_real();
    let committed_at = h.clock.now_ms();
    let first = append(&shard, "op-1", vec![put("a", b"1")]).unwrap();
    assert_eq!(commit_times(&shard), [committed_at]);
    drop(shard);
    lose_operation_directory(&h);

    // Rebuilt at the last millisecond of the window: it must still start at the commit.
    h.clock
        .advance(h.config.log.op_id_retention - Duration::from_millis(1));
    let shard = h.open_real();
    assert_eq!(append(&shard, "op-1", vec![put("a", b"1")]).unwrap(), first);
    h.clock.advance(Duration::from_millis(1));
    let reused = append(&shard, "op-1", vec![put("a", b"2")]).unwrap();
    assert!(
        reused.first_seq > first.last_seq,
        "expired at the original commit time"
    );
}

#[test]
fn a_rebuild_does_not_resurrect_op_ids_past_retention() {
    let h = harness();
    let shard = h.open_real();
    append(&shard, "old", vec![put("a", b"1")]).unwrap();
    h.clock.advance(h.config.log.op_id_retention / 2);
    append(&shard, "recent", vec![put("b", b"1")]).unwrap();
    drop(shard);
    lose_operation_directory(&h);

    h.clock.advance(h.config.log.op_id_retention / 2);
    let shard = h.open_real();
    append(&shard, "old", vec![put("a", b"other")]).expect("expired Op id is new again");
    assert!(matches!(
        append(&shard, "recent", vec![put("b", b"other")]),
        Err(AppendError::OpIdConflict)
    ));
}

#[test]
fn a_rebuild_reads_only_the_packs_inside_the_retention_window() {
    let h = harness();
    let shard = h.open(unsynced_fs());
    let start = h.clock.now_ms();
    let step = h.config.log.seal_age.as_millis() as u64;
    for i in 0..6 {
        append(&shard, &format!("op-{i}"), vec![put("a", b"1")]).unwrap();
        seal_by_age(&h, &shard);
    }
    let packs = shard.packs();
    let maxima: Vec<_> = packs.iter().map(|p| p.max_committed_at_ms).collect();
    assert_eq!(maxima, (0..6).map(|i| start + i * step).collect::<Vec<_>>());
    drop(shard);
    lose_only_the_operation_entries(&h);

    // Packs 1..=4 hold only expired Batches.
    h.clock
        .set(start + 3 * step + h.config.log.op_id_retention.as_millis() as u64);
    let fs = Arc::new(ReadCountingFs::default());
    let shard = h.open(fs.clone());
    let footer_and_header = (FileHeader::LEN + SealFooter::LEN) as u64;
    for p in &packs {
        let read = fs.bytes_read(&h.segments().join(format!("doc-{:06}.pack", p.pack_id)));
        if p.pack_id <= 4 {
            assert!(
                read <= footer_and_header,
                "Pack {} read {read} B",
                p.pack_id
            );
        } else {
            assert!(read >= p.bytes, "Pack {} read only {read} B", p.pack_id);
        }
    }
    for i in 0..4 {
        append(&shard, &format!("op-{i}"), vec![put("a", b"2")]).unwrap();
    }
    for i in 4..6 {
        assert!(matches!(
            append(&shard, &format!("op-{i}"), vec![put("a", b"2")]),
            Err(AppendError::OpIdConflict)
        ));
    }
}

#[test]
fn a_clock_stepping_back_does_not_break_expiry_after_a_rebuild() {
    let h = harness();
    let shard = h.open_real();
    let start = h.clock.now_ms();
    let ahead = Duration::from_secs(60);
    h.clock.advance(ahead);
    append(&shard, "late", vec![put("a", b"1")]).unwrap();
    // The clock steps back: the Pack's last Batch is its oldest.
    h.clock.set(start);
    append(&shard, "early", vec![put("b", b"1")]).unwrap();
    h.clock.set(start + ahead.as_millis() as u64);
    seal_by_age(&h, &shard);
    assert_eq!(commit_times(&shard), [start + 60_000, start]);
    assert_eq!(shard.packs()[0].max_committed_at_ms, start + 60_000);
    drop(shard);
    lose_operation_directory(&h);

    // "early" has expired, "late" has not: the Pack is still read and each Batch keeps its own.
    h.clock
        .set(start + h.config.log.op_id_retention.as_millis() as u64);
    let shard = h.open_real();
    append(&shard, "early", vec![put("b", b"other")]).expect("expired Op id is new again");
    assert!(matches!(
        append(&shard, "late", vec![put("a", b"other")]),
        Err(AppendError::OpIdConflict)
    ));
    h.clock.advance(ahead);
    append(&shard, "late", vec![put("a", b"other")]).expect("expires at its own commit time");
}

/// Every key and value of the Operation directory, read with fjall directly: no Shard API
/// exposes the directory's contents.
fn directory_dump(h: &Harness) -> Vec<(Vec<u8>, Vec<u8>)> {
    let db = fjall::Database::builder(h.root.join("derived").join("directories"))
        .open()
        .unwrap();
    let ops = db
        .keyspace(
            &IDENTITY.keyspace_name("ops"),
            fjall::KeyspaceCreateOptions::default,
        )
        .unwrap();
    ops.iter()
        .map(|kv| {
            let (k, v) = kv.into_inner().unwrap();
            (k.to_vec(), v.to_vec())
        })
        .collect()
}

fn applied_seq(dump: &[(Vec<u8>, Vec<u8>)]) -> u64 {
    let (_, v) = dump.iter().find(|(k, _)| k == b"m").expect("applied Seq");
    u64::from_le_bytes(v[..].try_into().unwrap())
}

#[test]
fn a_crash_mid_catch_up_resumes_to_the_directory_a_clean_rebuild_makes() {
    let mut config = small_config();
    config.log.op_directory_catch_up_batches = 1;
    let h = harness_with(config.clone());
    let shard = h.open(unsynced_fs());
    let start = h.clock.now_ms();
    let step = h.config.log.seal_age.as_millis() as u64;
    for i in 0..5 {
        append(&shard, &format!("op-{i}"), vec![put("a", b"1")]).unwrap();
        seal_by_age(&h, &shard);
    }
    append(&shard, "op-active", vec![put("b", b"1")]).unwrap();
    let committed = shard.committed_seq();
    drop(shard);
    lose_operation_directory(&h);
    let clean = harness_with(config);
    copy_dir(&h.root, &clean.root);

    // Packs 1 and 2 are past retention and skipped; Packs 3..=5 and the active log replay, one
    // Batch per write.
    let now = start + step + h.config.log.op_id_retention.as_millis() as u64;
    h.clock.set(now);
    clean.clock.set(now);
    let fs = Arc::new(FaultFs::new(unsynced_fs()));
    fs.arm_crash_point("ops.catch_up_flushed");
    assert!(
        h.try_open(fs.clone()).is_err(),
        "crashes after the first write"
    );
    let partial = applied_seq(&directory_dump(&h));
    assert!(
        0 < partial && partial < committed,
        "applied {partial} of {committed}"
    );

    drop(h.open(fs.recover()));
    drop(clean.open_real());
    let resumed = directory_dump(&h);
    assert_eq!(resumed, directory_dump(&clean));
    assert_eq!(applied_seq(&resumed), committed);
}

#[test]
fn a_catch_up_over_only_expired_packs_still_reaches_the_committed_seq() {
    let h = harness();
    let shard = h.open(unsynced_fs());
    for i in 0..3 {
        append(&shard, &format!("op-{i}"), vec![delete("a")]).unwrap();
        seal_by_age(&h, &shard);
    }
    let committed = shard.committed_seq();
    drop(shard);
    lose_only_the_operation_entries(&h);

    h.clock.advance(h.config.log.op_id_retention);
    drop(h.open_real());
    assert_eq!(
        directory_dump(&h),
        [(b"m".to_vec(), committed.to_le_bytes().to_vec())],
        "no entries, and every skipped Pack counts as applied"
    );
}

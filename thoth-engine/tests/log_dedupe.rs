//! Op id dedupe through the Operation directory.
mod common;
use common::*;
use std::sync::Arc;
use std::time::Duration;
use thoth_engine::clock::Clock;
use thoth_engine::fs::RealFs;
use thoth_engine::log::{metric_names, AppendError};
use thoth_engine::telemetry::Telemetry;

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

//! Canonical log commit path: Batches, Seqs, acknowledgement, committed-prefix recovery.
mod common;
use common::*;

#[test]
fn an_acknowledged_batch_survives_reopen_with_its_seqs() {
    let h = harness();
    let shard = h.open_real();
    let ack = append(&shard, "op-1", vec![put("a", b"1"), delete("b")]).unwrap();
    // BatchStart, two mutations, BatchCommit: four Seqs from 1.
    assert_eq!((ack.first_seq, ack.last_seq), (1, 4));
    let ack2 = append(&shard, "op-2", vec![put("c", b"3")]).unwrap();
    assert_eq!((ack2.first_seq, ack2.last_seq), (5, 7));
    drop(shard);

    let shard = h.open_real();
    assert_eq!(shard.committed_seq(), 7);
    let batches = committed(&shard);
    assert_eq!(batches.len(), 2);
    assert_eq!(batches[0].op_id, b"op-1");
    assert_eq!(batches[0].mutations, vec![put("a", b"1"), delete("b")]);
    assert_eq!((batches[1].first_seq, batches[1].last_seq), (5, 7));
    let ack3 = append(&shard, "op-3", vec![put("d", b"4")]).unwrap();
    assert_eq!(
        ack3.first_seq, 8,
        "Seq allocation resumes after the committed prefix"
    );
}

use std::io::Write;
use std::sync::Arc;
use thoth_engine::fs::{FaultFs, FsError, OpKind, RealFs};
use thoth_engine::log::{metric_names, AppendError, LogError};
use thoth_engine::telemetry::Telemetry;
use thoth_format::{BatchCommit, BatchStart, FileHeader, FileKind, LogRecord, RecordBody};

fn file_len(path: &std::path::Path) -> u64 {
    std::fs::metadata(path).unwrap().len()
}

fn ops(batches: &[Committed]) -> Vec<String> {
    batches
        .iter()
        .map(|b| String::from_utf8(b.op_id.clone()).unwrap())
        .collect()
}

#[test]
fn a_torn_tail_is_cut_back_to_the_last_complete_batch() {
    let h = harness();
    let fault = Arc::new(FaultFs::new(Arc::new(RealFs)));
    let shard = h.open(fault.clone());
    append(&shard, "op-1", vec![put("a", b"1")]).unwrap();
    let committed_len = file_len(&h.active_log());
    // Batch 2 is BatchStart, mutations, BatchCommit: tear its mutation frames after 5 bytes.
    fault.tear_append(fault.op_count(OpKind::Append) + 2, 5);
    assert!(append(&shard, "op-2", vec![put("b", b"2")]).is_err());
    drop(shard);
    let fs = fault.recover();
    assert!(
        file_len(&h.active_log()) > committed_len,
        "the torn bytes reached the disk"
    );

    let shard = h.open(fs);
    assert_eq!(ops(&committed(&shard)), ["op-1"]);
    assert_eq!(
        file_len(&h.active_log()),
        committed_len,
        "the torn tail was truncated"
    );
    let ack = append(&shard, "op-3", vec![put("c", b"3")]).unwrap();
    assert_eq!(ack.first_seq, 4);
}

#[test]
fn a_zero_filled_tail_is_cut() {
    let h = harness();
    let shard = h.open_real();
    append(&shard, "op-1", vec![put("a", b"1")]).unwrap();
    drop(shard);
    let committed_len = file_len(&h.active_log());
    let mut f = std::fs::OpenOptions::new()
        .append(true)
        .open(h.active_log())
        .unwrap();
    f.write_all(&[0u8; 4096]).unwrap();
    drop(f);

    let shard = h.open_real();
    assert_eq!(ops(&committed(&shard)), ["op-1"]);
    assert_eq!(file_len(&h.active_log()), committed_len);
}

#[test]
fn a_batch_without_its_batch_commit_is_never_visible() {
    let h = harness();
    let fault = Arc::new(FaultFs::new(Arc::new(RealFs)));
    let shard = h.open(fault.clone());
    append(&shard, "op-1", vec![put("a", b"1")]).unwrap();
    // The BatchCommit append writes nothing, but BatchStart and the Put reached the disk whole.
    fault.tear_append(fault.op_count(OpKind::Append) + 3, 0);
    assert!(append(&shard, "op-2", vec![put("b", b"2"), put("c", b"3")]).is_err());
    drop(shard);

    let shard = h.open(fault.recover());
    assert_eq!(ops(&committed(&shard)), ["op-1"]);
    assert_eq!(shard.committed_seq(), 3);
    let ack = append(&shard, "op-2", vec![put("b", b"2"), put("c", b"3")]).unwrap();
    assert_eq!(
        (ack.first_seq, ack.last_seq),
        (4, 7),
        "Seqs of the cut batch are reused"
    );
    drop(shard);
    let shard = h.open_real();
    assert_eq!(ops(&committed(&shard)), ["op-1", "op-2"]);
}

#[test]
fn corruption_followed_by_valid_frames_refuses_to_open_and_leaves_the_log_alone() {
    let h = harness();
    let shard = h.open_real();
    append(&shard, "op-1", vec![put("a", b"PAYLOAD-MARK")]).unwrap();
    append(&shard, "op-2", vec![put("b", b"2")]).unwrap();
    drop(shard);
    let mut bytes = std::fs::read(h.active_log()).unwrap();
    let at = bytes
        .windows(12)
        .position(|w| w == b"PAYLOAD-MARK")
        .unwrap();
    bytes[at] ^= 0x01;
    std::fs::write(h.active_log(), &bytes).unwrap();

    let err = h.try_open(Arc::new(RealFs)).err().expect("open refuses");
    assert!(matches!(err, LogError::Corrupt { .. }), "{err}");
    assert_eq!(
        std::fs::read(h.active_log()).unwrap(),
        bytes,
        "nothing truncated"
    );
}

/// `n` frames 12 bytes apart, each claiming `len` body bytes, built last first so each passes
/// both CRCs. Every body starts with the next frame's length (tag 0 when its low byte is 0) or
/// 0xFF filler, so none decodes.
fn crc_valid_chain(n: usize, len: u32) -> Vec<u8> {
    let mut bytes = vec![0xFF; 12 * n + len as usize];
    for at in (0..n).rev().map(|k| 12 * k) {
        let body = crc32c::crc32c(&bytes[at + 12..at + 12 + len as usize]);
        let l = len.to_le_bytes();
        bytes[at..at + 4].copy_from_slice(&l);
        bytes[at + 4..at + 8].copy_from_slice(&crc32c::crc32c(&l).to_le_bytes());
        bytes[at + 8..at + 12].copy_from_slice(&body.to_le_bytes());
    }
    bytes
}

#[test]
fn a_torn_put_holding_frames_that_pass_both_crcs_refuses_to_open_in_a_few_reads() {
    // ds2.31: a Put's payload holds 200 frames 12 bytes apart, each claiming 300 KiB (over the
    // 256 KiB the open scan buffers), all CRC-valid and undecodable, and the Put is torn right
    // after them. The search read each candidate's body before deciding it failed to decode.
    let (n, len) = (200, 300 << 10);
    let chain = crc_valid_chain(n, len);
    let payload = [&chain[..], b"rest of the payload"].concat();
    let mut frame = Vec::new();
    LogRecord {
        seq: 1,
        body: put("b", &payload),
    }
    .encode(&mut frame)
    .unwrap();
    let keep = frame.windows(chain.len()).position(|w| w == chain).unwrap() + chain.len();
    let h = harness();
    let fault = Arc::new(FaultFs::new(Arc::new(RealFs)));
    let shard = h.open(fault.clone());
    append(&shard, "op-1", vec![put("a", b"1")]).unwrap();
    let committed_len = file_len(&h.active_log());
    // Batch 2's mutation frames are torn right after the chain.
    fault.tear_append(fault.op_count(OpKind::Append) + 2, keep);
    assert!(append(&shard, "op-2", vec![put("b", &payload)]).is_err());
    drop(shard);
    fault.recover();
    let bytes = std::fs::read(h.active_log()).unwrap();
    let at = bytes.len() - chain.len();
    assert_eq!(bytes[at..], chain);

    let fault = Arc::new(FaultFs::new(Arc::new(RealFs)));
    let opened = h.try_open(fault.clone());
    // Fewer reads than crafted frames: about 80, mostly checkpoints laid over one claimed frame
    // (701 when each candidate was decoded).
    let reads = fault.op_count(OpKind::ReadAt);
    assert!(reads < n as u64, "{reads} reads");
    let err = opened.err().expect("open refuses");
    assert!(matches!(err, LogError::Corrupt { .. }), "{err}");
    assert_eq!(
        std::fs::read(h.active_log()).unwrap(),
        bytes,
        "nothing truncated"
    );

    // Torn inside the chain, no frame fits: a genuinely torn tail is still cut.
    std::fs::write(h.active_log(), &bytes[..at + 12 * n]).unwrap();
    let shard = h.open_real();
    assert_eq!(ops(&committed(&shard)), ["op-1"]);
    assert_eq!(file_len(&h.active_log()), committed_len);
}

/// Writes an active log of hand-built, checksum-valid frames.
fn forge_active_log(h: &Harness, records: &[LogRecord]) {
    std::fs::create_dir_all(h.segments()).unwrap();
    let header = FileHeader {
        tenant_id: IDENTITY.tenant_id,
        collection_id: IDENTITY.collection_id,
        origin_shard_id: IDENTITY.shard_id,
        pack_id: 1,
        first_seq: 1,
        block_codec: 0,
    };
    let mut bytes = header.encode(FileKind::Pack).to_vec();
    for r in records {
        r.encode(&mut bytes).unwrap();
    }
    std::fs::write(h.active_log(), bytes).unwrap();
}

fn start(seq: u64, expected_count: u32) -> LogRecord {
    LogRecord {
        seq,
        body: RecordBody::BatchStart(BatchStart {
            op_id: b"op".to_vec(),
            expected_count,
            payload_hash: [0; 32],
        }),
    }
}

fn commit(seq: u64, actual_count: u32, batch_crc32c: u32) -> LogRecord {
    LogRecord {
        seq,
        body: RecordBody::BatchCommit(BatchCommit {
            op_id: b"op".to_vec(),
            actual_count,
            batch_crc32c,
            committed_at_ms: 0,
        }),
    }
}

#[test]
fn valid_frames_that_break_batch_framing_refuse_to_open() {
    let put_at = |seq| LogRecord {
        seq,
        body: put("a", b"1"),
    };
    let cases: Vec<(&str, Vec<LogRecord>)> = vec![
        (
            "wrong batch checksum",
            vec![start(1, 1), put_at(2), commit(3, 1, 0xdead)],
        ),
        ("Seq gap", vec![start(1, 1), put_at(3)]),
        (
            "count mismatch",
            vec![start(1, 2), put_at(2), commit(3, 1, 0)],
        ),
        ("mutation outside a batch", vec![put_at(1)]),
        ("BatchCommit outside a batch", vec![commit(1, 0, 0)]),
        ("nested BatchStart", vec![start(1, 1), start(2, 1)]),
    ];
    for (case, records) in cases {
        let h = harness();
        forge_active_log(&h, &records);
        let err = h.try_open(Arc::new(RealFs)).err();
        assert!(
            matches!(err, Some(LogError::Inconsistent { .. })),
            "{case}: {err:?}"
        );
    }
}

#[test]
fn a_failed_fsync_fails_the_batch_and_poisons_the_writer() {
    let h = harness();
    let fault = Arc::new(FaultFs::new(Arc::new(RealFs)));
    let shard = h.open(fault.clone());
    append(&shard, "op-1", vec![put("a", b"1")]).unwrap();
    fault.fail_at(OpKind::SyncData, fault.op_count(OpKind::SyncData) + 1);
    let err = append(&shard, "op-2", vec![put("b", b"2")]).unwrap_err();
    assert!(matches!(err, AppendError::Failed(_)), "{err}");
    // The fs works again, but the writer stays failed: a retried sync cannot vouch for data.
    let err = append(&shard, "op-3", vec![put("c", b"3")]).unwrap_err();
    assert!(matches!(err, AppendError::Failed(_)), "{err}");
    drop(shard);

    let shard = h.open(fault.recover());
    assert_eq!(ops(&committed(&shard)), ["op-1"]);
    let ack = append(&shard, "op-2", vec![put("b", b"2")]).unwrap();
    assert_eq!(ack.first_seq, 4);
}

fn spawn_append(
    shard: &Arc<thoth_engine::log::Shard>,
    op: String,
) -> std::thread::JoinHandle<Result<thoth_engine::log::Ack, AppendError>> {
    let shard = shard.clone();
    std::thread::spawn(move || append(&shard, &op, vec![put(&op, op.as_bytes())]))
}

#[test]
fn queued_batches_share_one_sync_and_a_sync_failure_reaches_every_waiter() {
    let h = harness();
    let (gate_fs, gate) = GateFs::new(Arc::new(RealFs));
    let telemetry = Telemetry::new();
    let shard = Arc::new(telemetry.in_scope(|| h.open(gate_fs.clone())));

    // Group commit: hold the first sync, queue ten more Batches, release.
    gate.close();
    let first = spawn_append(&shard, "op-0".into());
    gate.wait_for_blocked(1);
    let queued: Vec<_> = (1..=10)
        .map(|i| spawn_append(&shard, format!("op-{i}")))
        .collect();
    eventually("ten batches queued behind the sync", || {
        telemetry
            .snapshot()
            .gauge(metric_names::BACKLOG_BATCHES, &[])
            == Some(11.0)
    });
    gate.open(false);
    let mut acks: Vec<_> = std::iter::once(first)
        .chain(queued)
        .map(|t| t.join().unwrap().unwrap())
        .collect();
    acks.sort_by_key(|a| a.first_seq);
    for (i, ack) in acks.iter().enumerate() {
        assert_eq!(
            ack.first_seq,
            1 + 3 * i as u64,
            "Seqs are allocated without gaps"
        );
    }
    let snap = telemetry.snapshot();
    assert_eq!(snap.counter(metric_names::SYNCS, &[]), Some(2));
    assert_eq!(snap.counter(metric_names::GROUPS, &[]), Some(2));
    let groups = snap.histogram(metric_names::GROUP_BATCHES, &[]).unwrap();
    assert_eq!(groups.count, 2);
    assert!(groups.max >= 10.0, "{groups:?}");
    assert_eq!(
        snap.histogram(metric_names::SYNC_SECONDS, &[])
            .unwrap()
            .count,
        2
    );
    assert!(snap.counter(metric_names::SYNC_MICROS, &[]).is_some());
    assert_eq!(snap.gauge(metric_names::BACKLOG_BATCHES, &[]), Some(0.0));
    assert_eq!(snap.pool_bytes(thoth_engine::config::Pool::Ingest), Some(0));
    assert!(
        snap.gauge(metric_names::ACTIVE_BYTES, &[("shard", &IDENTITY.label())])
            .unwrap()
            > 64.0
    );

    // Sync failure: the held group and the group queued behind it all fail.
    gate.close();
    let first = spawn_append(&shard, "op-11".into());
    gate.wait_for_blocked(1);
    let queued: Vec<_> = (12..15)
        .map(|i| spawn_append(&shard, format!("op-{i}")))
        .collect();
    eventually("three batches queued behind the failing sync", || {
        telemetry
            .snapshot()
            .gauge(metric_names::BACKLOG_BATCHES, &[])
            == Some(4.0)
    });
    gate.open(true);
    for t in std::iter::once(first).chain(queued) {
        assert!(matches!(t.join().unwrap(), Err(AppendError::Failed(_))));
    }
    assert!(matches!(
        append(&shard, "op-15", vec![put("x", b"x")]),
        Err(AppendError::Failed(_))
    ));
}

/// A probe of the writer (clustering design section 9.3) waits behind a group held in its sync,
/// answering once the sync returns; a writer whose sync failed answers it `Failed`.
#[test]
fn a_writer_held_in_a_sync_answers_its_probe_once_the_sync_returns_and_a_failed_one_answers_failed()
{
    let h = harness();
    let (gate_fs, gate) = GateFs::new(Arc::new(RealFs));
    let shard = Arc::new(h.open(gate_fs));
    let probe = |shard: &Arc<thoth_engine::log::Shard>| {
        let shard = shard.clone();
        std::thread::spawn(move || block_on(shard.probe_writer()))
    };
    join_within(probe(&shard), "an idle writer's answer").unwrap();
    for fails in [false, true] {
        gate.close();
        let held = spawn_append(&shard, format!("op-{fails}"));
        gate.wait_for_blocked(1);
        let probed = probe(&shard);
        std::thread::sleep(std::time::Duration::from_millis(50));
        assert!(!probed.is_finished(), "behind the sync held");
        gate.open(fails);
        let answer = join_within(probed, "the answer once the sync returns");
        assert_eq!(held.join().unwrap().is_ok(), !fails);
        match fails {
            false => answer.unwrap(),
            true => assert!(matches!(answer, Err(AppendError::Failed(_))), "{answer:?}"),
        }
    }
    let answer = join_within(probe(&shard), "a failed writer's answer");
    assert!(matches!(answer, Err(AppendError::Failed(_))), "{answer:?}");
}

/// A writer waiting for a message owes no progress; one held in a sync has made none since the
/// step before it, for as long as it is held; its sync returned, it makes progress again
/// (`Shard::since_writer_progress`, clustering design section 9.3, thoth-ng-6xc9.99).
#[test]
fn a_writer_held_in_a_sync_makes_no_progress_until_it_returns_and_an_idle_one_owes_none() {
    use std::time::{Duration, Instant};
    let h = harness();
    let (gate_fs, gate) = GateFs::new(Arc::new(RealFs));
    let shard = Arc::new(h.open(gate_fs));
    let eventually = |what: &str, holds: &dyn Fn(Duration) -> bool| {
        let start = Instant::now();
        while !holds(shard.since_writer_progress()) {
            assert!(start.elapsed() < Duration::from_secs(10), "{what}");
            std::thread::sleep(Duration::from_millis(1));
        }
    };
    eventually("an idle writer owes none", &|since| since.is_zero());
    gate.close();
    let held = spawn_append(&shard, "op-held".to_string());
    gate.wait_for_blocked(1);
    let blocked = Instant::now();
    std::thread::sleep(Duration::from_millis(300));
    let since = shard.since_writer_progress();
    assert!(
        since >= blocked.elapsed() - Duration::from_millis(1),
        "{since:?}"
    );
    gate.open(false);
    held.join().unwrap().unwrap();
    eventually("progress once the sync returns", &|since| {
        since < Duration::from_millis(250)
    });
}

#[test]
fn a_full_backlog_holds_further_batches_until_the_group_commits() {
    let mut config = small_config();
    config.log.group_commit_max_backlog_batches = 2;
    let h = harness_with(config);
    let (gate_fs, gate) = GateFs::new(Arc::new(RealFs));
    let telemetry = Telemetry::new();
    // Opened through an Engine for its `backlog_queued` hook.
    let engine = telemetry.in_scope(|| {
        thoth_engine::log::Engine::open(
            &h.root.join("derived").join("directories"),
            h.config.clone(),
        )
        .unwrap()
    });
    let shard = Arc::new(telemetry.in_scope(|| {
        engine
            .open_shard(gate_fs.clone(), &h.root, IDENTITY, h.clock.clone())
            .unwrap()
    }));
    gate.close();
    let first = spawn_append(&shard, "op-0".into());
    gate.wait_for_blocked(1);
    let rest: Vec<_> = (1..4)
        .map(|i| spawn_append(&shard, format!("op-{i}")))
        .collect();
    let backlog = || {
        telemetry
            .snapshot()
            .gauge(metric_names::BACKLOG_BATCHES, &[])
    };
    // op-0 (in its sync) and one more hold the budget; the other two queue for a unit.
    eventually("admission stops at the backlog budget", || {
        engine.backlog_queued() == 2 && backlog() == Some(2.0)
    });
    assert!(rest.iter().all(|t| !t.is_finished()));
    gate.open(false);
    for t in std::iter::once(first).chain(rest) {
        t.join().unwrap().unwrap();
    }
    assert_eq!(backlog(), Some(0.0));
}

#[test]
fn the_ingest_byte_budget_holds_a_batch_that_does_not_fit() {
    let mut config = small_config();
    config.memory.ingest_bytes = 70 << 20;
    config.validate().unwrap();
    let h = harness_with(config);
    let (gate_fs, gate) = GateFs::new(Arc::new(RealFs));
    let telemetry = Telemetry::new();
    let shard = Arc::new(telemetry.in_scope(|| h.open(gate_fs.clone())));
    let big = |op: &'static str| {
        let shard = shard.clone();
        std::thread::spawn(move || append(&shard, op, vec![put(op, &vec![1u8; 40 << 20])]))
    };
    gate.close();
    let first = big("op-1");
    gate.wait_for_blocked(1);
    let second = big("op-2");
    std::thread::sleep(std::time::Duration::from_millis(50));
    let snap = telemetry.snapshot();
    let held = snap.pool_bytes(thoth_engine::config::Pool::Ingest).unwrap();
    assert!(
        (40 << 20..70 << 20).contains(&held),
        "only the first batch is admitted: {held}"
    );
    assert_eq!(snap.gauge(metric_names::BACKLOG_BATCHES, &[]), Some(1.0));
    assert!(!second.is_finished());
    gate.open(false);
    first.join().unwrap().unwrap();
    second.join().unwrap().unwrap();
    assert_eq!(
        telemetry
            .snapshot()
            .pool_bytes(thoth_engine::config::Pool::Ingest),
        Some(0)
    );
}

#[test]
fn opening_another_shards_files_or_packs_without_an_active_log_is_refused() {
    let h = harness();
    drop(h.open_real());
    let other = thoth_engine::log::ShardIdentity {
        shard_id: IDENTITY.shard_id + 1,
        ..IDENTITY
    };
    let err = thoth_engine::log::Shard::open(
        Arc::new(RealFs),
        &h.root,
        other,
        h.config.clone(),
        h.clock.clone(),
    )
    .err();
    assert!(
        matches!(err, Some(LogError::Inconsistent { .. })),
        "{err:?}"
    );

    std::fs::write(h.segments().join("doc-000001.pack"), b"x").unwrap();
    std::fs::remove_file(h.active_log()).unwrap();
    let err = h.try_open(Arc::new(RealFs)).err();
    assert!(
        matches!(err, Some(LogError::Inconsistent { .. })),
        "{err:?}"
    );
}

#[test]
fn damage_to_an_acknowledged_tail_batch_refuses_to_open_instead_of_cutting_it() {
    let h = harness();
    let shard = h.open_real();
    append(&shard, "op-1", vec![put("a", b"1")]).unwrap();
    append(&shard, "op-2", vec![put("b", b"2")]).unwrap();
    drop(shard);
    // A flipped bit in the last BatchCommit has no valid frame after it: it reads as a torn tail,
    // but the Operation directory knows that Batch was acknowledged.
    let mut bytes = std::fs::read(h.active_log()).unwrap();
    let last = bytes.len() - 1;
    bytes[last] ^= 0x01;
    std::fs::write(h.active_log(), &bytes).unwrap();

    let err = h.try_open(Arc::new(RealFs)).err().expect("open refuses");
    assert!(matches!(err, LogError::Inconsistent { .. }), "{err}");
    assert_eq!(
        std::fs::read(h.active_log()).unwrap(),
        bytes,
        "nothing truncated"
    );
}

#[test]
fn a_writer_panic_fails_every_waiter_instead_of_hanging() {
    let h = harness();
    let (gate_fs, gate) = GateFs::new(Arc::new(RealFs));
    let telemetry = Telemetry::new();
    let shard = Arc::new(telemetry.in_scope(|| h.open(gate_fs.clone())));
    gate.close();
    let first = spawn_append(&shard, "op-0".into());
    gate.wait_for_blocked(1);
    let queued: Vec<_> = (1..3)
        .map(|i| spawn_append(&shard, format!("op-{i}")))
        .collect();
    eventually("two batches queued behind the held sync", || {
        telemetry
            .snapshot()
            .gauge(metric_names::BACKLOG_BATCHES, &[])
            == Some(3.0)
    });
    // A duplicate of the held Batch waits on it. If it is admitted only after the panic, it is
    // failed by the dead writer instead: the outcome is the same.
    let duplicate = spawn_append(&shard, "op-0".into());
    std::thread::sleep(std::time::Duration::from_millis(20));
    gate.open_panicking();
    for t in [first, duplicate].into_iter().chain(queued) {
        let result = join_within(t, "a waiter of the panicked writer");
        assert!(matches!(result, Err(AppendError::Failed(_))), "{result:?}");
    }
    let later = spawn_append(&shard, "op-9".into());
    assert!(matches!(
        join_within(later, "an append after the panic"),
        Err(AppendError::Failed(_))
    ));
    let closing = std::thread::spawn(move || drop(shard));
    join_within(closing, "closing the Shard");
}

fn append_bytes(path: &std::path::Path, bytes: &[u8]) {
    let mut f = std::fs::OpenOptions::new().append(true).open(path).unwrap();
    f.write_all(bytes).unwrap();
}

/// Deterministic noise (xorshift), so a failure replays.
fn garbage(n: usize) -> Vec<u8> {
    let mut x = 0x9E37_79B9_7F4A_7C15u64;
    (0..n)
        .map(|_| {
            x ^= x << 13;
            x ^= x >> 7;
            x ^= x << 17;
            x as u8
        })
        .collect()
}

#[test]
fn a_large_garbage_tail_is_cut_while_open_buffers_one_read_chunk() {
    // 200 MiB scans in about a second in release but a minute in debug.
    let tail = if cfg!(debug_assertions) { 16 } else { 200 } << 20;
    let h = harness();
    let shard = h.open_real();
    append(&shard, "op-1", vec![put("a", b"1")]).unwrap();
    drop(shard);
    let committed_len = file_len(&h.active_log());
    append_bytes(&h.active_log(), &garbage(1 << 20));
    // The rest is sparse: the filesystem holds no data blocks for the zeros.
    let f = std::fs::OpenOptions::new()
        .write(true)
        .open(h.active_log())
        .unwrap();
    f.set_len(committed_len + tail).unwrap();
    drop(f);

    let telemetry = Telemetry::new();
    let shard = telemetry.in_scope(|| h.open_real());
    assert_eq!(ops(&committed(&shard)), ["op-1"]);
    assert_eq!(file_len(&h.active_log()), committed_len);
    let peak = telemetry
        .snapshot()
        .gauge(
            metric_names::RECOVERY_PEAK_BYTES,
            &[("shard", &IDENTITY.label())],
        )
        .expect("open reports its scan buffer");
    let chunk = h.config.pack.block_target_max_bytes;
    assert!(
        peak > 0.0 && peak <= chunk as f64,
        "peak {peak} over a read chunk ({chunk})"
    );
}

/// An active log whose second Batch is cut inside its Put, then `gap`, then a valid Batch.
fn log_with_damage_then_valid_frames(h: &Harness, gap: &[u8]) -> (Vec<u8>, u64) {
    let shard = h.open_real();
    append(&shard, "op-1", vec![put("a", b"1")]).unwrap();
    let damaged_at = file_len(&h.active_log());
    append(&shard, "op-2", vec![put("b", b"PAYLOAD-MARK")]).unwrap();
    let valid_start = file_len(&h.active_log());
    append(&shard, "op-3", vec![put("c", b"3")]).unwrap();
    drop(shard);
    let mut bytes = std::fs::read(h.active_log()).unwrap();
    let later = bytes.split_off(valid_start as usize);
    let at = bytes
        .windows(12)
        .position(|w| w == b"PAYLOAD-MARK")
        .unwrap();
    bytes.truncate(at + 1);
    bytes.extend_from_slice(gap);
    bytes.extend_from_slice(&later);
    std::fs::write(h.active_log(), &bytes).unwrap();
    (bytes, damaged_at)
}

#[test]
fn a_valid_frame_megabytes_after_corruption_refuses_to_open() {
    let h = harness();
    let (bytes, damaged_at) = log_with_damage_then_valid_frames(&h, &vec![0; 3 * 1024 * 1024 + 5]);
    let telemetry = Telemetry::new();
    let refused = telemetry.in_scope(|| h.try_open(Arc::new(RealFs)));
    match refused.err().expect("open refuses") {
        LogError::Corrupt { offset, .. } => assert!(offset > damaged_at, "offset {offset}"),
        err => panic!("{err}"),
    }
    // A refused open still reports how much its scan buffered.
    let peak = telemetry
        .snapshot()
        .gauge(
            metric_names::RECOVERY_PEAK_BYTES,
            &[("shard", &IDENTITY.label())],
        )
        .expect("open reports its scan buffer");
    let chunk = h.config.pack.block_target_max_bytes;
    assert!(
        peak > 0.0 && peak <= chunk as f64,
        "peak {peak} over a read chunk ({chunk})"
    );
    assert_eq!(
        std::fs::read(h.active_log()).unwrap(),
        bytes,
        "nothing truncated"
    );
}

#[test]
fn a_failed_read_while_classifying_the_tail_fails_open_and_modifies_nothing() {
    let h = harness();
    let (bytes, _) = log_with_damage_then_valid_frames(&h, &vec![0; 3 * 1024 * 1024 + 5]);
    let mut failures = 0;
    for nth in 1.. {
        let fault = Arc::new(FaultFs::new(Arc::new(RealFs)));
        fault.fail_at(OpKind::ReadAt, nth);
        match h.try_open(fault) {
            Err(LogError::Fs(FsError::Injected {
                op: OpKind::ReadAt,
                nth: n,
            })) => {
                assert_eq!(n, nth);
                failures += 1;
            }
            Err(LogError::Corrupt { .. }) => break,
            Err(err) => panic!("read {nth}: {err}"),
            Ok(_) => panic!("read {nth}: corruption opened"),
        }
        assert_eq!(std::fs::read(h.active_log()).unwrap(), bytes, "read {nth}");
    }
    // The header, the frames before the damage, then several reads across the 3 MiB gap.
    assert!(failures > 4, "only {failures} reads");
}

#[test]
fn a_failed_read_while_checking_forged_claims_fails_open_and_modifies_nothing() {
    // Every 8 bytes a header passes its length CRC and claims 2 KiB, which fits: checking each
    // body CRC reads prefix-CRC checkpoints and blocks ahead of the scan (ds2.19).
    let len = 2048u32.to_le_bytes();
    let unit = [&len[..], &crc32c::crc32c(&len).to_le_bytes()].concat();
    let h = harness();
    let (bytes, _) = log_with_damage_then_valid_frames(&h, &unit.repeat(1024));
    let mut failures = 0;
    for nth in 1.. {
        let fault = Arc::new(FaultFs::new(Arc::new(RealFs)));
        fault.fail_at(OpKind::ReadAt, nth);
        match h.try_open(fault) {
            Err(LogError::Fs(FsError::Injected {
                op: OpKind::ReadAt,
                nth: n,
            })) => {
                assert_eq!(n, nth);
                failures += 1;
            }
            Err(LogError::Corrupt { .. }) => break,
            Err(err) => panic!("read {nth}: {err}"),
            Ok(_) => panic!("read {nth}: corruption opened"),
        }
        assert_eq!(std::fs::read(h.active_log()).unwrap(), bytes, "read {nth}");
    }
    // Well past the few reads the scan itself needs for 8 KiB: the checkpoint and block reads.
    assert!(failures > 40, "only {failures} reads");
}

#[test]
fn a_bounded_append_gives_up_at_a_full_budget_with_nothing_appended_and_nothing_held() {
    let mut config = small_config();
    config.log.group_commit_max_backlog_batches = 2;
    let h = harness_with(config);
    let (gate_fs, gate) = GateFs::new(Arc::new(RealFs));
    let telemetry = Telemetry::new();
    let shard = Arc::new(telemetry.in_scope(|| h.open(gate_fs.clone())));
    let within = |op: &str, wait_ms: u64| {
        let (batch, wait) = (
            vec![put(op, op.as_bytes())],
            std::time::Duration::from_millis(wait_ms),
        );
        block_on(shard.append_batch_within(op.as_bytes().to_vec(), batch, wait))
    };
    let backlog = || {
        let snap = telemetry.snapshot();
        snap.gauge(metric_names::BACKLOG_BATCHES, &[])
    };
    let ingest_bytes = || {
        let snap = telemetry.snapshot();
        snap.pool_bytes(thoth_engine::config::Pool::Ingest)
    };
    // With nothing in its way it is `append_batch`, whatever the bound.
    let first = within("op-free", 0).unwrap();
    let ack = first.ack;
    assert_eq!((ack.first_seq, ack.last_seq, first.deduped), (1, 3, false));
    let retry = within("op-free", 0).unwrap();
    assert_eq!(
        (retry.ack, retry.deduped),
        (ack, true),
        "a retry appends nothing"
    );

    // Two Batches behind a held sync fill the backlog.
    gate.close();
    let first = spawn_append(&shard, "op-0".into());
    gate.wait_for_blocked(1);
    let second = spawn_append(&shard, "op-1".into());
    eventually("the backlog is full", || backlog() == Some(2.0));
    let held = ingest_bytes();
    for wait_ms in [0, 30] {
        let refused = within("op-2", wait_ms);
        assert!(
            matches!(
                refused,
                Err(AppendError::Backpressure { retry_after: None })
            ),
            "{refused:?}"
        );
    }
    // It held its bytes while it waited for the backlog, and gave them back.
    assert_eq!((backlog(), ingest_bytes()), (Some(2.0), held));
    gate.open(false);
    for t in [first, second] {
        t.join().unwrap().unwrap();
    }
    // Nothing of it was appended and its Op id is not remembered.
    assert_eq!(shard.committed_seq(), 9);
    let ack = within("op-2", 0).unwrap().ack;
    assert_eq!((ack.first_seq, ack.last_seq), (10, 12));
    assert_eq!((backlog(), ingest_bytes()), (Some(0.0), Some(0)));
}

#[test]
fn a_bounded_delete_job_submit_gives_up_at_a_full_budget_with_nothing_appended_or_remembered() {
    use thoth_engine::search::{Filter, FilterValue};
    use thoth_engine::visibility::VisibilityError;
    use thoth_engine::visibility::{delete_job_submitted, submit_delete_job_within};
    let mut config = small_config();
    config.log.group_commit_max_backlog_batches = 2;
    let h = harness_with(config);
    let (gate_fs, gate) = GateFs::new(Arc::new(RealFs));
    let telemetry = Telemetry::new();
    let shard = Arc::new(telemetry.in_scope(|| h.open(gate_fs.clone())));
    let filter = Filter::Eq {
        field_id: 1,
        value: FilterValue::Int(7),
    };
    let submit = |job_id: u64, wait_ms: u64| {
        let wait = std::time::Duration::from_millis(wait_ms);
        block_on(submit_delete_job_within(
            &shard, &h.config, job_id, &filter, wait,
        ))
    };
    let pools = || {
        let snap = telemetry.snapshot();
        (
            snap.gauge(metric_names::BACKLOG_BATCHES, &[]),
            snap.pool_bytes(thoth_engine::config::Pool::Ingest),
        )
    };
    // With nothing in its way it is `submit_delete_job`, whatever the bound.
    let ack = submit(1, 0).unwrap();
    assert_eq!((ack.first_seq, ack.last_seq), (1, 3));
    assert_eq!(submit(1, 0).unwrap(), ack, "a retry is recognised");

    // Two Batches behind a held sync fill the backlog.
    gate.close();
    let first = spawn_append(&shard, "op-0".into());
    gate.wait_for_blocked(1);
    let second = spawn_append(&shard, "op-1".into());
    eventually("the backlog is full", || pools().0 == Some(2.0));
    let held = pools();
    for wait_ms in [0, 30] {
        let refused = submit(2, wait_ms);
        assert!(
            matches!(
                refused,
                Err(VisibilityError::Append(AppendError::Backpressure {
                    retry_after: None
                }))
            ),
            "{refused:?}"
        );
    }
    // It gave back the bytes it held while it waited for the backlog.
    assert_eq!(pools(), held);
    gate.open(false);
    for t in [first, second] {
        t.join().unwrap().unwrap();
    }
    // Nothing of it was appended and its Op id is not remembered.
    assert_eq!(shard.committed_seq(), 9);
    assert!(!delete_job_submitted(&shard, 2).unwrap());
    let ack = submit(2, 0).unwrap();
    assert_eq!((ack.first_seq, ack.last_seq), (10, 12));
    assert!(delete_job_submitted(&shard, 2).unwrap());
    assert_eq!(pools(), (Some(0.0), Some(0)));
}

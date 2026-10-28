//! Several Shards under one Engine share its ingest budgets and its fjall Database (ds2.16).
mod common;
use common::*;
use std::path::PathBuf;
use std::sync::Arc;
use thoth_engine::clock::ManualClock;
use thoth_engine::config::{EngineConfig, Pool};
use thoth_engine::fs::{Fs, RealFs};
use thoth_engine::log::{Engine, Shard, ShardIdentity};
use thoth_engine::telemetry::Telemetry;

/// An engine directory holding the shared fjall Database and one root per Shard.
struct Multi {
    _dir: tempfile::TempDir,
    base: PathBuf,
    clock: Arc<ManualClock>,
    config: EngineConfig,
}

fn multi(config: EngineConfig) -> Multi {
    let dir = tempfile::tempdir().unwrap();
    Multi {
        base: dir.path().to_owned(),
        _dir: dir,
        clock: Arc::new(ManualClock::new(1_700_000_000_000)),
        config,
    }
}

fn identity(shard_id: u32) -> ShardIdentity {
    ShardIdentity {
        shard_id,
        ..IDENTITY
    }
}

impl Multi {
    fn engine(&self) -> Engine {
        Engine::open(&self.base.join("directories"), self.config.clone()).expect("engine opens")
    }

    fn root(&self, shard_id: u32) -> PathBuf {
        self.base.join(format!("shard-{shard_id}"))
    }

    fn shard(&self, engine: &Engine, fs: Arc<dyn Fs>, shard_id: u32) -> Shard {
        engine
            .open_shard(
                fs,
                &self.root(shard_id),
                identity(shard_id),
                self.clock.clone(),
            )
            .expect("shard opens")
    }
}

fn spawn_append(
    shard: &Arc<Shard>,
    op_id: String,
    mutations: Vec<thoth_format::RecordBody>,
) -> std::thread::JoinHandle<Result<thoth_engine::log::Ack, thoth_engine::log::AppendError>> {
    let shard = shard.clone();
    std::thread::spawn(move || append(&shard, &op_id, mutations))
}

#[test]
fn shards_of_one_engine_never_exceed_the_ingest_byte_budget_combined() {
    let mut config = small_config();
    config.memory.ingest_bytes = 70 << 20;
    config.validate().unwrap();
    let m = multi(config);
    let telemetry = Telemetry::new();
    let engine = telemetry.in_scope(|| m.engine());
    let mut gates = Vec::new();
    let mut shards = Vec::new();
    for id in 0..3 {
        let (fs, gate) = GateFs::new(Arc::new(RealFs));
        gates.push(gate);
        shards.push(Arc::new(telemetry.in_scope(|| m.shard(&engine, fs, id))));
    }
    gates.iter().for_each(|g| g.close());
    let threads: Vec<_> = shards
        .iter()
        .enumerate()
        .map(|(i, s)| spawn_append(s, format!("op-{i}"), vec![put("big", &vec![1u8; 40 << 20])]))
        .collect();
    eventually("one batch reaches its sync", || {
        gates.iter().map(|g| g.blocked()).sum::<usize>() >= 1
    });
    std::thread::sleep(std::time::Duration::from_millis(50));
    assert_eq!(
        gates.iter().map(|g| g.blocked()).sum::<usize>(),
        1,
        "40 MiB batches on three Shards: only one fits 70 MiB"
    );
    let held = telemetry.snapshot().pool_bytes(Pool::Ingest).unwrap();
    assert!((40 << 20..70 << 20).contains(&held), "held {held}");
    assert_eq!(threads.iter().filter(|t| t.is_finished()).count(), 0);
    for g in &gates {
        g.open(false);
    }
    for t in threads {
        t.join().unwrap().unwrap();
    }
    assert_eq!(telemetry.snapshot().pool_bytes(Pool::Ingest), Some(0));
}

#[test]
fn the_shared_backlog_serves_shards_first_come_first_served() {
    let mut config = small_config();
    config.log.group_commit_max_backlog_batches = 2;
    let m = multi(config);
    let telemetry = Telemetry::new();
    let engine = telemetry.in_scope(|| m.engine());
    let (fs_a, gate_a) = GateFs::new(Arc::new(RealFs));
    let (fs_b, gate_b) = GateFs::new(Arc::new(RealFs));
    let a = Arc::new(telemetry.in_scope(|| m.shard(&engine, fs_a, 1)));
    let b = Arc::new(telemetry.in_scope(|| m.shard(&engine, fs_b, 2)));
    gate_a.close();
    gate_b.close();
    let one = |s: &Arc<Shard>, op: &str| spawn_append(s, op.into(), vec![put(op, b"x")]);
    let pause = || std::thread::sleep(std::time::Duration::from_millis(30));
    // Shard A holds the whole backlog: a0 in its sync, a1 queued behind it.
    let a0 = one(&a, "a0");
    gate_a.wait_for_blocked(1);
    let a1 = one(&a, "a1");
    pause();
    // Then a2, b0 and a3 wait for a unit, in that order.
    let a2 = one(&a, "a2");
    pause();
    let b0 = one(&b, "b0");
    pause();
    let a3 = one(&a, "a3");
    pause();
    let backlog = || {
        telemetry
            .snapshot()
            .gauge(thoth_engine::log::metric_names::BACKLOG_BATCHES, &[])
    };
    assert_eq!(backlog(), Some(2.0));
    // a0 commits: its unit goes to a2, the first waiter.
    gate_a.allow(1);
    a0.join().unwrap().unwrap();
    // a1 commits: its unit goes to b0, ahead of A's later a3.
    gate_a.allow(1);
    a1.join().unwrap().unwrap();
    gate_b.wait_for_blocked(1);
    pause();
    assert!(!a3.is_finished(), "a3 waits behind b0");
    assert_eq!(backlog(), Some(2.0), "a2 and b0 hold the backlog");
    gate_a.open(false);
    gate_b.open(false);
    for t in [a2, b0, a3] {
        t.join().unwrap().unwrap();
    }
    assert_eq!(backlog(), Some(0.0));
}

#[test]
fn a_shard_identity_opens_once_per_engine() {
    let m = multi(small_config());
    let engine = m.engine();
    let first = m.shard(&engine, Arc::new(RealFs), 1);
    match engine.open_shard(Arc::new(RealFs), &m.root(1), identity(1), m.clock.clone()) {
        Err(thoth_engine::log::LogError::AlreadyOpen(id)) => assert_eq!(id, identity(1)),
        Err(e) => panic!("wrong error: {e}"),
        Ok(_) => panic!("opened a Shard twice"),
    }
    drop(first);
    drop(m.shard(&engine, Arc::new(RealFs), 1));
}

#[test]
fn reopening_an_engine_catches_each_shard_up_on_its_own() {
    let m = multi(small_config());
    let directories = m.base.join("directories");
    let snapshot = m.base.join("directories-snapshot");
    let (mut acks_a, mut acks_b) = (Vec::new(), Vec::new());
    {
        let engine = m.engine();
        let (a, b) = (
            m.shard(&engine, Arc::new(RealFs), 1),
            m.shard(&engine, Arc::new(RealFs), 2),
        );
        acks_a.push(append(&a, "op-1", vec![put("k", b"a1")]).unwrap());
        acks_b.push(append(&b, "op-1", vec![put("k", b"b1")]).unwrap());
    }
    copy_dir(&directories, &snapshot);
    {
        // Only A writes after the snapshot; B writes after it too, but its directory is rebuilt.
        let engine = m.engine();
        let (a, b) = (
            m.shard(&engine, Arc::new(RealFs), 1),
            m.shard(&engine, Arc::new(RealFs), 2),
        );
        acks_a.push(append(&a, "op-2", vec![put("k", b"a2"), put("only-a", b"a")]).unwrap());
        acks_a.push(append(&a, "op-3", vec![delete("only-a")]).unwrap());
        acks_b.push(append(&b, "op-2", vec![put("k", b"b2")]).unwrap());
    }
    std::fs::remove_dir_all(&directories).unwrap();
    copy_dir(&snapshot, &directories);

    let engine = m.engine();
    let (a, b) = (
        m.shard(&engine, Arc::new(RealFs), 1),
        m.shard(&engine, Arc::new(RealFs), 2),
    );
    // Each directory caught up from its own log: retries dedupe to that Shard's own Acks.
    assert_eq!(
        append(&a, "op-2", vec![put("k", b"a2"), put("only-a", b"a")]).unwrap(),
        acks_a[1]
    );
    assert_eq!(
        append(&a, "op-3", vec![delete("only-a")]).unwrap(),
        acks_a[2]
    );
    assert_eq!(
        append(&b, "op-2", vec![put("k", b"b2")]).unwrap(),
        acks_b[1]
    );
    assert_eq!(get(&a, "k").payload, b"a2");
    assert_eq!(get(&b, "k").payload, b"b2");
    assert_eq!(get(&a, "k").doc_key.origin_shard_id, 1);
    assert_eq!(get(&b, "k").doc_key.origin_shard_id, 2);
    assert!(a.get(b"only-a").unwrap().is_none());
    assert!(b.get(b"only-a").unwrap().is_none());
    assert_eq!(committed(&a).len(), 3);
    assert_eq!(committed(&b).len(), 2);
}

#[test]
fn a_crash_in_one_shards_commit_leaves_the_others_committed_prefix_alone() {
    for point in ["commit.appended", "commit.synced", "commit.recorded"] {
        let m = multi(small_config());
        let fault = Arc::new(thoth_engine::fs::FaultFs::new(unsynced_fs()));
        fault.arm_crash_point_at(point, 3);
        let mut acked_a = Vec::new();
        {
            let engine = m.engine();
            let a = m.shard(&engine, fault.clone(), 1);
            let b = m.shard(&engine, unsynced_fs(), 2);
            for i in 0..6 {
                append(&b, &format!("b-{i}"), vec![put(&format!("b-{i}"), b"b")]).unwrap();
                let op = format!("a-{i}");
                if let Ok(ack) = append(&a, &op, vec![put(&op, b"a")]) {
                    acked_a.push(op);
                    assert!(ack.last_seq > 0);
                }
            }
            assert!(fault.crashed(), "{point}");
            assert_eq!(acked_a.len(), 2, "{point}: A fails from its third Batch on");
            // B keeps committing to the shared Database after A's writer failed.
            append(&b, "b-after", vec![put("b-after", b"b")]).unwrap();
        }
        let engine = m.engine();
        let a = m.shard(&engine, fault.recover(), 1);
        let b = m.shard(&engine, unsynced_fs(), 2);
        let ops_a: Vec<_> = committed(&a).into_iter().map(|c| c.op_id).collect();
        assert!(
            ops_a.starts_with(&[b"a-0".to_vec(), b"a-1".to_vec()]) && ops_a.len() <= 3,
            "{point}: A keeps its acknowledged prefix, plus at most the in-doubt Batch"
        );
        assert_eq!(committed(&b).len(), 7, "{point}");
        for i in 0..6 {
            assert_eq!(get(&b, &format!("b-{i}")).payload, b"b", "{point}");
        }
        assert_eq!(get(&a, "a-1").payload, b"a", "{point}");
    }
}

#[test]
fn each_shards_pk_directory_seq_follows_only_its_own_flushes() {
    let mut config = small_config();
    config.memory.memtable_bytes = 64 * 1024;
    config.validate().unwrap();
    let m = multi(config.clone());
    let telemetry = Telemetry::new();
    let engine = telemetry.in_scope(|| m.engine());
    let a = Arc::new(telemetry.in_scope(|| m.shard(&engine, unsynced_fs(), 1)));
    let b = Arc::new(telemetry.in_scope(|| m.shard(&engine, unsynced_fs(), 2)));
    let batch = |tag: &str, i: usize, n: usize, key_len: usize| -> Vec<_> {
        (0..n)
            .map(|j| put(&format!("{tag}-{i}-{j}-{}", "k".repeat(key_len)), &[7u8; 8]))
            .collect()
    };
    let stop = Arc::new(std::sync::atomic::AtomicBool::new(false));
    // A writes on throughout, with its own flushes advancing its own watermark.
    let writer_a = {
        let (a, stop) = (a.clone(), stop.clone());
        std::thread::spawn(move || {
            let mut i = 0;
            while !stop.load(std::sync::atomic::Ordering::Relaxed) {
                append(&a, &format!("a-{i}"), batch("a", i, 20, 64)).unwrap();
                assert!(a.pk_directory_seq() <= a.committed_seq());
                i += 1;
            }
            i
        })
    };
    // B's Batches commit between A's on the shared Database. Its last one leaves B's memtable
    // over half the engine budget, so A's writes soon push the engine over it and B's memtable,
    // the largest, is rotated and flushed.
    for i in 0..20 {
        append(&b, &format!("b-{i}"), batch("b", i, 2, 64)).unwrap();
        assert!(b.pk_directory_seq() <= b.committed_seq());
    }
    append(&b, "b-big", batch("b-big", 0, 200, 200)).unwrap();
    // B's watermark reaches exactly its own committed Seq, whatever A committed meanwhile.
    eventually("B's watermark covers all of B", || {
        b.pk_directory_seq() == b.committed_seq()
    });
    eventually("A's watermark advances with its own flushes", || {
        a.pk_directory_seq() > 0
    });
    stop.store(true, std::sync::atomic::Ordering::Relaxed);
    let written = writer_a.join().unwrap();
    assert!(a.pk_directory_seq() <= a.committed_seq());
    assert_eq!(
        telemetry
            .snapshot()
            .gauge(thoth_engine::log::metric_names::PK_STALL_SECONDS, &[]),
        Some(0.0)
    );
    drop((a, b));
    let a = m.shard(&engine, unsynced_fs(), 1);
    let last = format!("a-{}-0-{}", written - 1, "k".repeat(64));
    assert_eq!(get(&a, &last).payload, [7u8; 8]);
}

#[test]
fn the_memtable_budget_holds_for_all_shards_together() {
    let mut config = small_config();
    config.memory.memtable_bytes = 256 * 1024;
    config.validate().unwrap();
    let m = multi(config.clone());
    let telemetry = Telemetry::new();
    let engine = telemetry.in_scope(|| m.engine());
    let shards: Vec<_> = (1..=3)
        .map(|id| telemetry.in_scope(|| m.shard(&engine, unsynced_fs(), id)))
        .collect();
    // Each Shard alone stays under the budget, so fjall never rotates one by its own limit;
    // together they are well over it.
    for (n, shard) in shards.iter().enumerate() {
        for i in 0..100 {
            let batch = (0..10)
                .map(|j| put(&format!("pk-{n}-{i}-{j}-{}", "k".repeat(64)), &[7u8; 128]))
                .collect();
            append(shard, &format!("op-{i}"), batch).unwrap();
        }
    }
    eventually(
        "frozen memtables flushed and the pool within one memtable budget",
        || {
            let held = telemetry.snapshot().pool_bytes(Pool::Memtable).unwrap();
            held <= config.memory.memtable_bytes
        },
    );
    assert!(telemetry.snapshot().pool_bytes(Pool::Memtable).unwrap() > 0);
}

fn get(shard: &Shard, pk: &str) -> thoth_engine::log::Revision {
    shard.get(pk.as_bytes()).unwrap().expect("pk readable")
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

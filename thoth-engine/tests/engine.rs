//! Several Shards under one Engine share its ingest budgets and its fjall Database (ds2.16), and
//! its block and `.dir` caches (ds2.21), and its lexicon and Codebook caches (ds2.45).
mod common;
use ciborium::Value;
use common::*;
use std::path::PathBuf;
use std::sync::Arc;
use thoth_engine::clock::ManualClock;
use thoth_engine::config::{EngineConfig, Pool};
use thoth_engine::fs::{Fs, RealFs};
use thoth_engine::log::{Engine, LogError, Shard, ShardIdentity};
use thoth_engine::search::{AnalyzerConfig, IndexDefinition, Searcher};
use thoth_engine::telemetry::Telemetry;
use thoth_engine::vector::{VectorDefinition, VectorIndex};
use thoth_engine::visibility::{VisibilityStep, VisibilityWorker};
use thoth_format::{encode_payload, InlineVector, Metric, PayloadEncoding, Put, RecordBody};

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

/// The writer releases a group's ingest bytes and backlog units before it acknowledges, so a
/// client woken by its ack never reads the pool as still held (thoth-ng-gud: it used to drop
/// them after the acks, and a joined appender could read 40 MiB held).
#[test]
fn an_acknowledged_batch_has_already_released_its_ingest_bytes() {
    let m = multi(small_config());
    let telemetry = Telemetry::new();
    let engine = telemetry.in_scope(|| m.engine());
    let shard = Arc::new(telemetry.in_scope(|| m.shard(&engine, Arc::new(RealFs), 0)));
    // The race window is nanoseconds wide, so this is a guard that fails rarely on the old
    // order, not a proof; the 40 MiB test above is the one that caught it.
    for i in 0..100 {
        let threads: Vec<_> = (0..4)
            .map(|j| spawn_append(&shard, format!("op-{i}-{j}"), vec![put("k", &[1u8; 4096])]))
            .collect();
        for t in threads {
            t.join().unwrap().unwrap();
        }
        assert_eq!(
            telemetry.snapshot().pool_bytes(Pool::Ingest),
            Some(0),
            "round {i}"
        );
    }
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
    let backlog = || {
        telemetry
            .snapshot()
            .gauge(thoth_engine::log::metric_names::BACKLOG_BATCHES, &[])
    };
    // Shard A holds the whole backlog: a0 in its sync, a1 queued behind it.
    let a0 = one(&a, "a0");
    gate_a.wait_for_blocked(1);
    let a1 = one(&a, "a1");
    eventually("a1 holds the second unit", || backlog() == Some(2.0));
    // Then a2, b0 and a3 wait for a unit, in that order: each is queued before the next starts.
    let queued = |n| eventually("the append queued", || engine.backlog_queued() == n);
    let a2 = one(&a, "a2");
    queued(1);
    let b0 = one(&b, "b0");
    queued(2);
    let a3 = one(&a, "a3");
    queued(3);
    // a0 commits: its unit goes to a2, the first waiter.
    gate_a.allow(1);
    a0.join().unwrap().unwrap();
    // a1 commits: its unit goes to b0, ahead of A's later a3.
    gate_a.allow(1);
    a1.join().unwrap().unwrap();
    gate_b.wait_for_blocked(1);
    std::thread::sleep(std::time::Duration::from_millis(30));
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
        Err(LogError::AlreadyOpen(id)) => assert_eq!(id, identity(1)),
        Err(e) => panic!("wrong error: {e}"),
        Ok(_) => panic!("opened a Shard twice"),
    }
    drop(first);
    drop(m.shard(&engine, Arc::new(RealFs), 1));
}

/// `identity(shard_id)`'s open error, panicking if it opens.
fn open_error(m: &Multi, engine: &Engine, shard_id: u32) -> LogError {
    let opened = engine.open_shard(
        Arc::new(RealFs),
        &m.root(shard_id),
        identity(shard_id),
        m.clock.clone(),
    );
    opened.err().expect("the Shard opened")
}

#[test]
fn a_closed_shards_keyspaces_are_removed_once_or_twice_and_it_never_opens_again() {
    let m = multi(small_config());
    let engine = m.engine();
    let shard = m.shard(&engine, Arc::new(RealFs), 1);
    append(&shard, "a", vec![put("k", b"v")]).unwrap();
    match engine.remove_shard_keyspaces(identity(1)) {
        Err(LogError::AlreadyOpen(id)) => assert_eq!(id, identity(1)),
        other => panic!("removed an open Shard's keyspaces: {other:?}"),
    }
    drop(shard);
    // The refusal marked nothing: the Shard opens again with its document.
    let shard = m.shard(&engine, Arc::new(RealFs), 1);
    assert!(shard.get(b"k").unwrap().is_some());
    drop(shard);
    engine.remove_shard_keyspaces(identity(1)).unwrap();
    engine.remove_shard_keyspaces(identity(1)).unwrap();
    assert!(matches!(open_error(&m, &engine, 1), LogError::Dropped(id) if id == identity(1)));
    let other = m.shard(&engine, Arc::new(RealFs), 2);
    append(&other, "a", vec![put("k", b"w")]).unwrap();
    drop(other);
    drop(engine);
    let engine = m.engine();
    assert!(matches!(open_error(&m, &engine, 1), LogError::Dropped(_)));
    engine.remove_shard_keyspaces(identity(1)).unwrap();
    drop(m.shard(&engine, Arc::new(RealFs), 2));
    drop(engine);
    let db = fjall::Database::builder(m.base.join("directories"))
        .open()
        .unwrap();
    for directory in ["ops", "pk", "vis"] {
        assert!(!db.keyspace_exists(&identity(1).keyspace_name(directory)));
        assert!(db.keyspace_exists(&identity(2).keyspace_name(directory)));
    }
}

#[test]
fn an_open_racing_a_removal_either_holds_its_keyspaces_or_is_refused() {
    let m = multi(small_config());
    let engine = m.engine();
    for shard_id in 0..100 {
        let both = std::sync::Barrier::new(2);
        let (opened, removed) = std::thread::scope(|scope| {
            let opener = scope.spawn(|| {
                both.wait();
                let shard = (engine.open_shard(
                    unsynced_fs(),
                    &m.root(shard_id),
                    identity(shard_id),
                    m.clock.clone(),
                ))
                .map(|shard| append(&shard, "a", vec![put("k", b"v")]).map(|_| shard));
                // Held open until the removal has returned.
                both.wait();
                shard.map(|appended| appended.is_ok())
            });
            both.wait();
            let removed = engine.remove_shard_keyspaces(identity(shard_id));
            both.wait();
            (opener.join().unwrap(), removed)
        });
        match (opened, removed) {
            (Ok(appended), Err(LogError::AlreadyOpen(_))) => assert!(appended),
            (Err(LogError::Dropped(_)), Ok(())) => {}
            (opened, removed) => panic!("open {opened:?}, removal {removed:?}"),
        }
    }
}

#[test]
fn keyspace_names_are_the_persisted_ones() {
    // The manifest's pk_root and ops_root, and every existing Database, hold these names.
    assert_eq!(IDENTITY.keyspace_name("pk"), "pk.7.c011.3");
    assert_eq!(IDENTITY.keyspace_name("ops"), "ops.7.c011.3");
}

#[test]
fn identities_differing_in_one_field_never_share_directories() {
    let m = multi(small_config());
    let engine = m.engine();
    let ids = [
        IDENTITY,
        ShardIdentity {
            collection_id: IDENTITY.collection_id + 1,
            ..IDENTITY
        },
        ShardIdentity {
            tenant_id: IDENTITY.tenant_id + 1,
            ..IDENTITY
        },
    ];
    let shards: Vec<_> = ids
        .iter()
        .enumerate()
        .map(|(i, &id)| {
            let root = m.base.join(format!("identity-{i}"));
            engine
                .open_shard(unsynced_fs(), &root, id, m.clock.clone())
                .unwrap()
        })
        .collect();
    // One Op id, different content: a shared Operation directory would refuse it as a conflict.
    for (i, shard) in shards.iter().enumerate() {
        append(shard, "op", vec![put("k", format!("{i}").as_bytes())]).unwrap();
    }
    for (i, shard) in shards.iter().enumerate() {
        assert_eq!(get(shard, "k").payload, cbor_payload(format!("{i}")));
    }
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
    assert_eq!(get(&a, "k").payload, cbor_payload(b"a2"));
    assert_eq!(get(&b, "k").payload, cbor_payload(b"b2"));
    assert_eq!(get(&a, "k").doc_key.origin_shard_id, 1);
    assert_eq!(get(&b, "k").doc_key.origin_shard_id, 2);
    assert!(a.get(b"only-a").unwrap().is_none());
    assert!(b.get(b"only-a").unwrap().is_none());
    assert_eq!(committed(&a).len(), 3);
    assert_eq!(committed(&b).len(), 2);
}

#[test]
fn a_failed_writer_in_one_shard_leaves_the_others_committed_prefix_alone() {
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
            assert_eq!(
                get(&b, &format!("b-{i}")).payload,
                cbor_payload(b"b"),
                "{point}"
            );
        }
        assert_eq!(get(&a, "a-1").payload, cbor_payload(b"a"), "{point}");
    }
}

#[test]
fn each_shards_pk_directory_seq_follows_only_its_own_flushes() {
    let mut config = small_config();
    config.memory.memtable_bytes = 64 * 1024;
    // Room for a starved flush worker (thoth-ng-b98): the stall is not what this test checks.
    config.pk_directory.memtable_queue_depth = 64;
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
    // A writes on throughout, with its own flushes advancing its own watermark. Paced: flat
    // out, A fills a memtable every few ms, faster than fjall's one worker flushes them while
    // other tests fsync the same disk, and the write stall asserted 0 below fires by design.
    let pace = m.config.log.maintenance_interval;
    let writer_a = {
        let (a, stop) = (a.clone(), stop.clone());
        std::thread::spawn(move || {
            let mut i = 0;
            while !stop.load(std::sync::atomic::Ordering::Relaxed) {
                append(&a, &format!("a-{i}"), batch("a", i, 20, 64)).unwrap();
                assert!(a.pk_directory_seq() <= a.committed_seq());
                i += 1;
                std::thread::sleep(pace);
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
    // A's flushes advance A's watermark only: B's small memtable is never the largest, so B
    // has no table yet and its watermark stays where open put it.
    eventually("A's watermark advances with its own flushes", || {
        a.pk_directory_seq() > 0
    });
    assert_eq!(b.pk_directory_seq(), 0, "A's flushes moved B's watermark");
    append(&b, "b-big", batch("b-big", 0, 200, 200)).unwrap();
    // B's watermark reaches exactly its own committed Seq, whatever A committed meanwhile.
    eventually("B's watermark covers all of B", || {
        b.pk_directory_seq() == b.committed_seq()
    });
    // B's later Batches sit in its memtable while A's flushes go on: B's watermark stays at
    // the Batch its own last flush covered.
    let flushed = b.pk_directory_seq();
    for i in 0..5 {
        append(&b, &format!("b-tail-{i}"), batch("b-tail", i, 2, 64)).unwrap();
    }
    let a_seq = a.pk_directory_seq();
    eventually("A flushes again", || a.pk_directory_seq() > a_seq);
    std::thread::sleep(m.config.log.maintenance_interval * 10);
    assert_eq!(
        b.pk_directory_seq(),
        flushed,
        "B's unflushed Batches counted durable"
    );
    assert!(flushed < b.committed_seq());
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
    assert_eq!(get(&a, &last).payload, cbor_payload([7u8; 8]));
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
    // While writes run: the active memtables, within one budget, and the frozen and flushed
    // ones fjall keeps until its next rotation, at most the frozen set at the last one (P4).
    let depth = u64::from(config.pk_directory.memtable_queue_depth);
    let held = telemetry.snapshot().pool_bytes(Pool::Memtable).unwrap();
    assert!(held > 0);
    assert!(held <= (2 + depth) * config.memory.memtable_bytes, "{held}");
    // At rest the quiet Shards flush and release them (thoth-ng-ua7t). Before that, what fjall
    // kept depended on flush-vs-rotation timing: 3.02 budgets on glibc (thoth-ng-rte9).
    m.clock.advance(config.log.seal_age);
    eventually("the quiet Shards' memtables flushed and released", || {
        telemetry.snapshot().pool_bytes(Pool::Memtable).unwrap() <= 2 * config.memory.memtable_bytes
    });
}

#[test]
fn a_copy_of_a_running_engine_recovers_every_shards_acknowledged_batches() {
    let m = multi(small_config());
    let copy = m.base.join("copy");
    let engine = m.engine();
    let shards: Vec<_> = (1..=2)
        .map(|id| Arc::new(m.shard(&engine, unsynced_fs(), id)))
        .collect();
    let stop = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let writers: Vec<_> = shards
        .iter()
        .map(|s| {
            let (s, stop) = (s.clone(), stop.clone());
            std::thread::spawn(move || {
                let mut acks = Vec::new();
                while !stop.load(std::sync::atomic::Ordering::Relaxed) {
                    let op = format!("op-{}", acks.len());
                    acks.push(append(&s, &op, vec![put(&op, op.as_bytes())]).unwrap());
                }
                acks
            })
        })
        .collect();
    eventually("both Shards committed some Batches", || {
        shards.iter().all(|s| s.committed_seq() > 30)
    });
    // The shared Database is copied while both writers append: no clean close, and its
    // journal's tail is whatever the OS held at that moment, possibly torn.
    copy_dir(&m.base.join("directories"), &copy.join("directories"));
    std::thread::sleep(std::time::Duration::from_millis(20));
    stop.store(true, std::sync::atomic::Ordering::Relaxed);
    let acks: Vec<_> = writers.into_iter().map(|w| w.join().unwrap()).collect();
    // The logs are copied after the writers stop, so they hold every acknowledged Batch.
    for id in 1..=2 {
        copy_dir(&m.root(id), &copy.join(format!("shard-{id}")));
    }
    drop(shards);
    drop(engine);

    let engine = Engine::open(&copy.join("directories"), m.config.clone()).unwrap();
    for (id, acks) in (1..=2).zip(acks) {
        let root = copy.join(format!("shard-{id}"));
        let shard = engine
            .open_shard(unsynced_fs(), &root, identity(id), m.clock.clone())
            .unwrap();
        assert_eq!(committed(&shard).len(), acks.len(), "Shard {id}");
        for (i, ack) in acks.iter().enumerate() {
            let op = format!("op-{i}");
            assert_eq!(
                append(&shard, &op, vec![put(&op, op.as_bytes())]).unwrap(),
                *ack,
                "Shard {id}: a retry dedupes after catch-up"
            );
            assert_eq!(get(&shard, &op).payload, cbor_payload(op.as_bytes()));
        }
    }
}

#[test]
fn closing_shards_flushes_their_memtables_so_open_close_cycles_stay_within_budget() {
    let mut config = small_config();
    config.memory.memtable_bytes = 128 * 1024;
    config.memory.op_cache_bytes = 256 * 1024;
    config.validate().unwrap();
    let m = multi(config.clone());
    let engine = m.engine();
    let bound = config.memory.memtable_bytes + config.memory.op_cache_bytes / 2;
    for id in 0..10 {
        let shard = m.shard(&engine, unsynced_fs(), id);
        // About a third of the PK memtable budget each: nothing rotates while it is open, and
        // a few closed Shards' worth would already pass the bound if they stayed resident.
        for i in 0..20 {
            let batch = (0..20)
                .map(|j| put(&format!("pk-{i}-{j}-{}", "k".repeat(64)), &[7u8; 8]))
                .collect();
            append(&shard, &format!("op-{i}"), batch).unwrap();
        }
        drop(shard);
    }
    eventually("closed Shards' memtables flushed", || {
        engine.write_buffer_bytes() <= bound
    });
}

/// Makes every directory under `root` read-only (or writable again), so fjall cannot create
/// table files: its flush worker fails and poisons the Database. Returns false when the
/// process may write anyway (root), so the test cannot make fjall fail.
fn set_read_only(root: &std::path::Path, read_only: bool) -> bool {
    use std::os::unix::fs::PermissionsExt;
    fn walk(dir: &std::path::Path, mode: u32) {
        for entry in std::fs::read_dir(dir).unwrap() {
            let entry = entry.unwrap();
            if entry.file_type().unwrap().is_dir() {
                walk(&entry.path(), mode);
            }
        }
        std::fs::set_permissions(dir, std::fs::Permissions::from_mode(mode)).unwrap();
    }
    if read_only {
        walk(root, 0o555);
        std::fs::write(root.join("probe"), b"").is_err()
    } else {
        // Parents first, so the walk can list them.
        std::fs::set_permissions(root, std::fs::Permissions::from_mode(0o755)).unwrap();
        walk(root, 0o755);
        true
    }
}

#[test]
fn a_poisoned_database_fails_every_shards_writer() {
    let mut config = small_config();
    config.memory.memtable_bytes = 64 * 1024;
    config.validate().unwrap();
    let m = multi(config);
    let engine = m.engine();
    let a = m.shard(&engine, unsynced_fs(), 1);
    let b = m.shard(&engine, unsynced_fs(), 2);
    append(&b, "b-0", vec![put("b-0", b"b")]).unwrap();
    let directories = m.base.join("directories");
    if !set_read_only(&directories, true) {
        set_read_only(&directories, false);
        eprintln!("skipped: this process writes to read-only directories");
        return;
    }
    // A's Batches overflow the memtable budget; the flush cannot create its table, and the
    // worker's failure poisons the whole Database.
    let mut failed = false;
    for i in 0..500 {
        let batch = (0..20)
            .map(|j| put(&format!("a-{i}-{j}-{}", "k".repeat(64)), b"a"))
            .collect();
        if append(&a, &format!("a-{i}"), batch).is_err() {
            failed = true;
            break;
        }
        std::thread::sleep(std::time::Duration::from_millis(1));
    }
    let b_result = append(&b, "b-1", vec![put("b-1", b"b")]);
    set_read_only(&directories, false);
    assert!(failed, "A's writer never failed");
    assert!(
        matches!(b_result, Err(thoth_engine::log::AppendError::Failed(_))),
        "B's writer shares the poisoned Database: {b_result:?}"
    );
}

/// Small blocks and seals, so a few Batches make several Packs.
fn sealing_config() -> EngineConfig {
    let mut c = small_config();
    c.pack.block_target_min_bytes = 512;
    c.pack.block_target_max_bytes = 2048;
    c.log.seal_size_bytes = 4096;
    c.compaction.small_pack_max_bytes = 4096;
    c.validate().unwrap();
    c
}

type Model = Vec<(String, Vec<u8>)>;

/// Puts a new pk per Batch, with a payload naming `tag`, until the Shard has `packs` Packs, so
/// reads touch every Pack. Tags of one length lay two Shards' Packs out byte for byte alike, so
/// their blocks share offsets too. Each Batch waits for its seal, so a slow seal never lets the
/// loop overshoot into one more Pack than asked.
fn fill_packs(shard: &Shard, tag: &str, packs: usize) -> Model {
    let mut model = Vec::new();
    let mut i = 0;
    while shard.packs().len() < packs {
        let pk = format!("pk-{i}");
        let payload = format!("{tag} {i} ").repeat(1 + i % 7).into_bytes();
        append(shard, &format!("op-{i}"), vec![put(&pk, &payload)]).unwrap();
        shard.settle_seals().unwrap();
        model.push((pk, payload));
        i += 1;
    }
    model
}

fn read_all(shard: &Shard, model: &Model) {
    for (pk, payload) in model {
        assert_eq!(get(shard, pk).payload, cbor_payload(payload), "{pk}");
    }
}

#[test]
fn shards_with_the_same_pack_ids_read_only_their_own_blocks() {
    let m = multi(sealing_config());
    let engine = m.engine();
    let a = m.shard(&engine, unsynced_fs(), 1);
    let b = m.shard(&engine, unsynced_fs(), 2);
    let model_a = fill_packs(&a, "a", 3);
    let model_b = fill_packs(&b, "b", 3);
    let ids = |s: &Shard| s.packs().iter().map(|p| p.pack_id).collect::<Vec<_>>();
    assert_eq!(ids(&a), ids(&b), "both Shards number their Packs alike");
    // Interleaved: each Shard's reads come after the other's cached the same (pack, offset).
    for _ in 0..2 {
        read_all(&a, &model_a);
        read_all(&b, &model_b);
    }
}

/// Opens Shards `ids` on `fs`, each filled by `fill` beforehand on a fast unsynced filesystem.
fn filled_shards(
    m: &Multi,
    engine: &Engine,
    ids: std::ops::RangeInclusive<u32>,
    fill: impl Fn(&Shard, u32) -> Model,
) -> Vec<Model> {
    ids.map(|id| fill(&m.shard(engine, unsynced_fs(), id), id))
        .collect()
}

#[test]
fn one_block_cache_budget_covers_every_shard_of_the_engine() {
    let config = big_block_config();
    let budget = config.memory.block_cache_bytes;
    let m = multi(config);
    let telemetry = Telemetry::new();
    let engine = telemetry.in_scope(|| m.engine());
    // About 31 MiB of 1 MiB blocks per Shard: one or two Shards fit the budget, three do not.
    let models = filled_shards(&m, &engine, 1..=3, |shard, id| fill_big(shard, id, 30));
    let fs = Arc::new(ReadCountingFs::default());
    let shards: Vec<_> = (1..=3).map(|id| m.shard(&engine, fs.clone(), id)).collect();
    let pack_reads = |id: u32| fs.bytes_read_under(&m.root(id).join("docs/segments"));
    let cached = || telemetry.snapshot().pool_bytes(Pool::BlockCache).unwrap();
    read_all(&shards[0], &models[0]);
    let first = pack_reads(1);
    read_all(&shards[0], &models[0]);
    assert_eq!(
        pack_reads(1),
        first,
        "Shard 1's blocks fit the budget alone"
    );
    for (shard, model) in shards.iter().zip(&models).skip(1) {
        read_all(shard, model);
        assert!(cached() <= budget, "{} cached over {budget}", cached());
    }
    // The other two Shards' reads took the room: Shard 1 reads its Packs again.
    read_all(&shards[0], &models[0]);
    assert!(pack_reads(1) > first, "Shard 1's blocks stayed cached");
    assert!(cached() <= budget, "{} cached over {budget}", cached());
    assert!(cached() > budget / 2);
}

#[test]
fn the_open_pack_cap_holds_for_every_shard_together() {
    let mut config = sealing_config();
    config.pack.max_open_packs = 2;
    let m = multi(config);
    let engine = m.engine();
    let models = filled_shards(&m, &engine, 1..=3, |shard, id| {
        fill_packs(shard, &format!("{id}"), 3)
    });
    let fs = Arc::new(ReadCountingFs::default());
    let shards: Vec<_> = (1..=3).map(|id| m.shard(&engine, fs.clone(), id)).collect();
    for (shard, model) in shards.iter().zip(&models) {
        for (pk, payload) in model {
            assert_eq!(get(shard, pk).payload, cbor_payload(payload), "{pk}");
            assert!(fs.open_handles("pack") <= 2, "{}", fs.open_handles("pack"));
        }
    }
    assert!(fs.open_handles("pack") > 0);
    assert!(fs.opens("pack") > 2, "nine Packs went through two handles");
}

#[test]
fn the_dir_cache_budget_holds_for_every_shard_together() {
    let mut config = sealing_config();
    // About three small .dirs (ENTRY_BYTES plus a few entries each), under a cap that never binds.
    config.memory.block_dir_cache_bytes = 3000;
    config.pack.max_open_packs = 64;
    config.validate().unwrap();
    let m = multi(config.clone());
    let telemetry = Telemetry::new();
    let engine = telemetry.in_scope(|| m.engine());
    let models = filled_shards(&m, &engine, 1..=3, |shard, id| {
        fill_packs(shard, &format!("{id}"), 3)
    });
    let fs = Arc::new(ReadCountingFs::default());
    let shards: Vec<_> = (1..=3).map(|id| m.shard(&engine, fs.clone(), id)).collect();
    let mut first_pass = 0;
    for pass in 0..2 {
        for (shard, model) in shards.iter().zip(&models) {
            read_all(shard, model);
            let dirs = telemetry
                .snapshot()
                .pool_bytes(Pool::BlockDirCache)
                .unwrap();
            assert!(
                0 < dirs && dirs <= config.memory.block_dir_cache_bytes,
                "{dirs}"
            );
        }
        if pass == 0 {
            first_pass = fs.opens("dir");
        }
    }
    assert!(
        fs.opens("dir") > first_pass,
        "nine .dirs fit a budget of about three"
    );
}

#[test]
fn cached_blocks_of_more_packs_than_the_open_pack_cap_are_read_without_opening_files() {
    let mut config = sealing_config();
    config.pack.max_open_packs = 2;
    let m = multi(config);
    let engine = m.engine();
    let models = filled_shards(&m, &engine, 1..=2, |shard, id| {
        fill_packs(shard, &format!("{id}"), 3)
    });
    let fs = Arc::new(ReadCountingFs::default());
    let shards: Vec<_> = (1..=2).map(|id| m.shard(&engine, fs.clone(), id)).collect();
    for (shard, model) in shards.iter().zip(&models) {
        read_all(shard, model);
    }
    let opens = || fs.opens("pack") + fs.opens("dir");
    let before = opens();
    // Six Packs over a cap of two: every block and .dir is cached, so no file opens.
    for (shard, model) in shards.iter().zip(&models) {
        read_all(shard, model);
    }
    assert_eq!(opens(), before, "cache hits reopened files");
}

#[test]
fn a_closed_shards_cache_entries_are_released() {
    let m = multi(sealing_config());
    let telemetry = Telemetry::new();
    let engine = telemetry.in_scope(|| m.engine());
    let (fs_a, fs_b) = (
        Arc::new(ReadCountingFs::default()),
        Arc::new(ReadCountingFs::default()),
    );
    let a = m.shard(&engine, fs_a.clone(), 1);
    let b = m.shard(&engine, fs_b.clone(), 2);
    let model_a = fill_packs(&a, "a", 3);
    let model_b = fill_packs(&b, "b", 3);
    let pools = || {
        let snap = telemetry.snapshot();
        [Pool::BlockCache, Pool::BlockDirCache].map(|p| snap.pool_bytes(p).unwrap())
    };
    read_all(&b, &model_b);
    let b_only = pools();
    read_all(&a, &model_a);
    assert!(pools()[0] > b_only[0] && pools()[1] > b_only[1]);
    assert!(fs_a.open_handles("pack") > 0 && fs_b.open_handles("pack") > 0);
    drop(a);
    // B holds as many entries as A did, so releasing A's halves the peak and the caches'
    // hash tables shrink back to B's size.
    assert_eq!(pools(), b_only, "Shard 1's entries outlive it");
    assert_eq!(
        fs_a.open_handles("pack"),
        0,
        "Shard 1's Pack handles stay open"
    );
    assert!(fs_b.open_handles("pack") > 0);
    drop(b);
    assert_eq!(pools(), [0, 0]);
    assert_eq!(
        fs_b.open_handles("pack"),
        0,
        "Shard 2's Pack handles stay open"
    );
    // A reopened Shard reads its own Packs afresh.
    let a = m.shard(&engine, unsynced_fs(), 1);
    read_all(&a, &model_a);
}

#[test]
fn compacting_one_shard_evicts_only_its_own_packs() {
    let m = multi(sealing_config());
    let telemetry = Telemetry::new();
    let engine = telemetry.in_scope(|| m.engine());
    let fs_b = Arc::new(ReadCountingFs::default());
    let a = m.shard(&engine, unsynced_fs(), 1);
    let b = m.shard(&engine, fs_b.clone(), 2);
    let model_a = fill_packs(&a, "a", 3);
    let model_b = fill_packs(&b, "b", 3);
    let inputs: Vec<u64> = a.packs().iter().map(|p| p.pack_id).collect();
    assert_eq!(
        b.packs().iter().map(|p| p.pack_id).collect::<Vec<_>>(),
        inputs
    );
    let pools = || {
        let snap = telemetry.snapshot();
        [Pool::BlockCache, Pool::BlockDirCache].map(|p| snap.pool_bytes(p).unwrap())
    };
    read_all(&b, &model_b);
    let (b_only, b_handles) = (pools(), fs_b.open_handles("pack"));
    assert!(b_only.iter().all(|&v| v > 0) && b_handles > 0);
    read_all(&a, &model_a);
    flush_for_compaction(&a, &m.config);
    match a.compact_packs(&inputs).unwrap() {
        thoth_engine::log::CompactionOutcome::Compacted(_) => {}
        other => panic!("not compacted: {other:?}"),
    }
    // A's inputs share B's pack ids: only A's entries go. They were as many as B's, so the
    // caches' hash tables shrink back to B's size.
    assert_eq!(
        pools(),
        b_only,
        "compacting Shard 1 evicted Shard 2's entries"
    );
    assert_eq!(fs_b.open_handles("pack"), b_handles);
    read_all(&a, &model_a);
    read_all(&b, &model_b);
}

/// 1 MiB blocks in Packs of about 8 MiB under a block cache of about 64 MiB, which `n` per
/// Shard over three Shards outgrow.
fn big_block_config() -> EngineConfig {
    let mut config = small_config();
    config.memory.block_cache_bytes = thoth_format::limits::MAX_BLOCK_BYTES as u64;
    config.log.seal_size_bytes = 8 << 20;
    config.compaction.small_pack_max_bytes = config.log.seal_size_bytes;
    config.validate().unwrap();
    config
}

/// `n` Puts of 1 MiB, one per Batch, each payload naming its Shard and pk.
fn fill_big(shard: &Shard, id: u32, n: usize) -> Model {
    (0..n)
        .map(|i| {
            let pk = format!("big-{i}");
            let mut payload = format!("{id} {pk} ").into_bytes();
            payload.resize(1 << 20, id as u8);
            append(shard, &pk, vec![put(&pk, &payload)]).unwrap();
            (pk, payload)
        })
        .collect()
}

#[test]
fn concurrent_reads_across_shards_evict_within_the_budgets() {
    let mut config = big_block_config();
    config.pack.max_open_packs = 2;
    config.memory.block_dir_cache_bytes = 3000;
    config.validate().unwrap();
    let m = multi(config.clone());
    let telemetry = Telemetry::new();
    let engine = telemetry.in_scope(|| m.engine());
    let models = Arc::new(filled_shards(&m, &engine, 1..=3, |shard, id| {
        fill_big(shard, id, 25)
    }));
    let fs = Arc::new(ReadCountingFs::default());
    let shards: Arc<Vec<_>> =
        Arc::new((1..=3).map(|id| m.shard(&engine, fs.clone(), id)).collect());
    const READERS: u64 = 4;
    let readers: Vec<_> = (0..READERS)
        .map(|t| {
            let (shards, models, fs) = (shards.clone(), models.clone(), fs.clone());
            std::thread::spawn(move || {
                let mut x = 0x9e37_79b9_7f4a_7c15 ^ (t + 1);
                for _ in 0..60 {
                    x ^= x << 13;
                    x ^= x >> 7;
                    x ^= x << 17;
                    let s = (x % 3) as usize;
                    let (pk, payload) = &models[s][(x >> 8) as usize % models[s].len()];
                    assert!(
                        get(&shards[s], pk).payload == cbor_payload(payload),
                        "Shard {s} {pk}"
                    );
                    // A get holds the handle it loads, evicted or not, until it returns.
                    let open = fs.open_handles("pack");
                    assert!(open <= 2 + READERS, "{open} Pack handles open");
                }
            })
        })
        .collect();
    for r in readers {
        r.join().unwrap();
    }
    let snap = telemetry.snapshot();
    let dirs = snap.pool_bytes(Pool::BlockDirCache).unwrap();
    assert!(
        0 < dirs && dirs <= config.memory.block_dir_cache_bytes,
        "{dirs}"
    );
    let blocks = snap.pool_bytes(Pool::BlockCache).unwrap();
    assert!(
        0 < blocks && blocks <= config.memory.block_cache_bytes,
        "{blocks}"
    );
    let read: u64 = (1..=3)
        .map(|id| fs.bytes_read_under(&m.root(id).join("docs/segments")))
        .sum();
    assert!(
        read > config.memory.block_cache_bytes,
        "{read} B of Pack reads never outgrew the block cache"
    );
    assert!(fs.open_handles("pack") <= 2);
}

#[test]
fn each_shard_reports_its_own_log_gauges_under_its_shard_label() {
    let m = multi(sealing_config());
    let telemetry = Telemetry::new();
    let engine = telemetry.in_scope(|| m.engine());
    let a = telemetry.in_scope(|| m.shard(&engine, unsynced_fs(), 1));
    let b = telemetry.in_scope(|| m.shard(&engine, unsynced_fs(), 2));
    fill_packs(&a, "a", 2);
    append(&b, "op", vec![put("k", b"b")]).unwrap();
    use thoth_engine::log::metric_names::*;
    let gauge = |name: &str, id: u32| {
        let label = identity(id).label();
        telemetry.snapshot().gauge(name, &[("shard", &label)])
    };
    for (shard, id) in [(&a, 1), (&b, 2)] {
        for name in [ACTIVE_BYTES, RECOVERY_PEAK_BYTES, PK_DIRECTORY_LAG] {
            assert!(gauge(name, id).is_some(), "{name} of Shard {id}");
        }
        eventually("the watermark gauge follows the Shard's", || {
            gauge(PK_DIRECTORY_SEQ, id) == Some(shard.pk_directory_seq() as f64)
        });
    }
    // A sealed and B did not: one Shard's report never stands in for another's.
    assert!(gauge(SEAL_PEAK_BYTES, 1).unwrap() > 0.0);
    assert_eq!(gauge(SEAL_PEAK_BYTES, 2), Some(0.0));
}

#[test]
fn a_closed_shards_log_gauges_drop_to_zero() {
    use thoth_engine::log::metric_names::*;
    let m = multi(sealing_config());
    let telemetry = Telemetry::new();
    let engine = telemetry.in_scope(|| m.engine());
    let a = m.shard(&engine, unsynced_fs(), 1);
    append(&a, "tail", vec![put("tail", b"x")]).unwrap();
    drop(a);
    // Reopened, A's scan reads its active log: a non-zero recovery peak.
    let a = telemetry.in_scope(|| m.shard(&engine, unsynced_fs(), 1));
    let b = telemetry.in_scope(|| m.shard(&engine, unsynced_fs(), 2));
    fill_packs(&a, "a", 2);
    fill_packs(&b, "b", 2);
    let names = [
        ACTIVE_BYTES,
        SEAL_PEAK_BYTES,
        RECOVERY_PEAK_BYTES,
        PK_DIRECTORY_SEQ,
        PK_DIRECTORY_LAG,
    ];
    let gauges = |id: u32| {
        let snap = telemetry.snapshot();
        let label = identity(id).label();
        names.map(|n| snap.gauge(n, &[("shard", &label)]).unwrap())
    };
    // All but pk_directory_seq are non-zero: nothing is flushed yet.
    let a_open = gauges(1);
    assert!([0, 1, 2, 4].iter().all(|&i| a_open[i] > 0.0), "{a_open:?}");
    let b_before = gauges(2);
    drop(a);
    assert_eq!(gauges(1), [0.0; 5], "a closed Shard keeps reporting");
    assert_eq!(gauges(2), b_before, "closing A moved B's gauges");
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

/// A Shard of `m`'s Engine with 40 indexed documents, one deleted: text on field 0, a 4-dim
/// vector on `common::derived::DENSE`, sealed, built into Segments, a Codebook trained and
/// installed, and the visibility generation up to date. Each in a Collection of its own, so
/// each has its own Codebook: a Collection's Shards share one (ADR-0015).
fn indexed_shard(m: &Multi, engine: &Engine, id: u32) -> (Shard, Searcher, VectorIndex) {
    use thoth_engine::derived::{Deriver, SegmentIndexBuilder, Step};
    let identity = ShardIdentity {
        collection_id: IDENTITY.collection_id + u128::from(id),
        ..identity(id)
    };
    let shard = (engine)
        .open_shard(Arc::new(RealFs), &m.root(id), identity, m.clock.clone())
        .unwrap();
    let text = IndexDefinition::text(0, AnalyzerConfig::default());
    let searcher = Searcher::new(&shard, vec![text], &m.config).unwrap();
    let def = VectorDefinition::new(common::derived::DENSE, 4, Metric::L2);
    let index = VectorIndex::open(&shard, def, &m.config).unwrap();
    let mut builders = searcher.builders();
    builders.push(Arc::new(index.clone()) as Arc<dyn SegmentIndexBuilder>);
    let pool = shard.index_build_pool();
    let mut deriver = Deriver::new(&shard, pool.clone(), builders, m.config.clone()).unwrap();
    for b in 0..4 {
        let docs = (0..10)
            .map(|i| {
                let n = b * 10 + i;
                RecordBody::Put(Put {
                    pk: format!("doc-{n}").into_bytes(),
                    vectors: vec![InlineVector::f32(
                        common::derived::DENSE,
                        vec![(n % 2) as f32 * 10.0, n as f32 / 40.0, 1.0, 0.0],
                    )],
                    payload_encoding: PayloadEncoding::Cbor,
                    payload: encode_payload(&[(
                        0,
                        Value::Text(format!("shard{id} word{n} common")),
                    )]),
                })
            })
            .collect();
        append(&shard, &format!("b{b}"), docs).unwrap();
    }
    // The first and last documents deleted: their run spans every candidate, so searches
    // cache its exclusion set.
    append(&shard, "d", vec![delete("doc-0"), delete("doc-39")]).unwrap();
    let committed = shard.committed_seq();
    m.clock.advance(m.config.log.seal_age);
    eventually("the active log seals", || {
        shard
            .packs()
            .last()
            .is_some_and(|p| p.last_seq == committed)
    });
    let mut until_idle = || while !matches!(deriver.step().unwrap(), Step::Idle) {};
    until_idle();
    let codebook = index.train(&shard, &pool).unwrap();
    index.install(&shard, codebook).unwrap();
    until_idle();
    let mut w = VisibilityWorker::new(&shard, None, m.config.clone()).unwrap();
    while w.step(&shard).unwrap() != VisibilityStep::Idle {}
    (shard, searcher, index)
}

#[test]
fn every_shards_lexicons_codebooks_and_exclusions_share_the_engines_budgets() {
    use thoth_engine::search::{FieldBoost, Query, TextQuery, VectorQuery};
    use thoth_engine::vector::CODEBOOK_LOADS;
    let mut config = common::derived::derived_config(8);
    config.vector.ivf_list_count = 2;
    config.vector.max_ivf_lists = 2;
    config.vector.nprobe = 2;
    config.vector.training_sample_vectors = 64;
    // Room for a few lexicon entries and for one of the two Codebooks, not both.
    config.memory.lexicon_cache_bytes = 4 * 1024;
    // A 4-dim Codebook is under 1 KB with its 4-bit PQ centroids (4 × 16 f32; 4.2 KB with the
    // 8-bit ones before o1qu.4).
    config.memory.ann_cache_bytes = 1200;
    config.validate().unwrap();
    let m = multi(config.clone());
    let telemetry = Telemetry::new();
    let engine = telemetry.in_scope(|| m.engine());
    let shards: Vec<_> = (1..=2)
        .map(|id| telemetry.in_scope(|| indexed_shard(&m, &engine, id)))
        .collect();
    let pool = |p: Pool| telemetry.snapshot().pool_bytes(p).unwrap();
    let loads = || {
        let snap = telemetry.snapshot();
        snap.counter(CODEBOOK_LOADS, &[]).unwrap_or(0)
    };
    let text = |id: u32| Query {
        text: Some(TextQuery {
            text: format!("shard{id} common"),
            fields: vec![FieldBoost {
                field_id: 0,
                boost: 1.0,
            }],
        }),
        top_k: 3,
        ..Query::default()
    };
    let near = |index: &VectorIndex| Query {
        vector: Some(VectorQuery {
            index: index.clone(),
            vector: vec![10.0, 0.5, 1.0, 0.0],
            nprobe: None,
        }),
        top_k: 3,
        ..Query::default()
    };
    let mut exclusions = 0;
    for round in 0..3 {
        for (id, (shard, searcher, index)) in (1..=2).zip(&shards) {
            telemetry.in_scope(|| {
                for q in [text(id), near(index)] {
                    let hits = searcher.search(&shard.search_view(), &q).unwrap().hits;
                    assert_eq!(hits.len(), 3, "round {round}, Shard {id}: {q:?}");
                }
            });
            assert!(pool(Pool::LexiconCache) <= config.memory.lexicon_cache_bytes);
            assert!(pool(Pool::AnnCache) <= config.memory.ann_cache_bytes);
            assert!(pool(Pool::AnnCache) > 0, "the Shard's Codebook is cached");
            if round == 0 {
                assert!(pool(Pool::Query) > exclusions, "Shard {id}'s sets add up");
                exclusions = pool(Pool::Query);
            }
            assert!(pool(Pool::Query) <= config.memory.query_bytes);
        }
    }
    // One Codebook fits: each Shard's search evicts the other's, which is read again.
    assert!(loads() >= 4, "{} Codebook loads", loads());
    // Both Shards' lexicon entries count in one pool, up to its one budget.
    assert!(pool(Pool::LexiconCache) > config.memory.lexicon_cache_bytes / 2);
}

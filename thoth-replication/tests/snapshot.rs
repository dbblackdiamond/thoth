//! Shard snapshots (INVARIANTS.md RS5, RS6): a Search-only Replica added to a group whose
//! Replication WAL no longer holds its beginning installs one into its empty directory and reads
//! alike with the Data Replicas; a transfer damaged or cut short installs nothing; a snapshot's
//! retention pin keeps its files and goes with it; and the Replication WAL is purged only through
//! the durable Replication checkpoint, which a snapshot build publishes, so it stays bounded.
mod common;
mod harness;

use harness::*;
use openraft::storage::RaftLogStorage;
use std::collections::BTreeSet;
use std::sync::atomic::Ordering;
use std::sync::Arc;
use std::time::Duration;
use thoth_engine::fs::{Fs, RealFs};
use thoth_replication::group::{self, NodeId};
use thoth_replication::snapshot::{Receiver, PIN_HOLDER};

/// Writes `n` Batches through the Primary Replica `p`, under Op ids `{prefix}-{i}`, each
/// acknowledged; their Seq ranges.
async fn write_all(g: &Group, p: NodeId, prefix: &str, n: usize) -> Vec<(String, (u64, u64))> {
    let mut acked = Vec::new();
    for i in 0..n {
        let op = format!("{prefix}-{i}");
        let w = g.write(p, &op, "v").await.unwrap();
        acked.push((op, (w.appended.ack.first_seq, w.appended.ack.last_seq)));
    }
    acked
}

/// Every key the writes `ops` put.
fn keys(ops: &[(String, (u64, u64))]) -> Vec<String> {
    let mut keys: Vec<String> = ops.iter().map(|(op, _)| format!("pk-{op}")).collect();
    keys.push("pk-shared".into());
    keys
}

/// What Replica `id` reads of `keys`.
fn read(g: &Group, id: NodeId, keys: &[String]) -> Vec<Option<(Vec<u8>, u64)>> {
    reads(g.shard(id), keys)
}

/// `setup` with Engines that seal no Pack in a test's run, so a Replica's durable Replication
/// checkpoint moves only as a snapshot is built or installed.
fn unsealed(mut setup: Setup) -> Setup {
    setup.engine.log.seal_age = Duration::from_secs(86_400);
    setup
}

/// The Data Replicas, as the Primary Replica `p` sees them.
fn voters(g: &Group, p: NodeId) -> BTreeSet<NodeId> {
    g.metrics(p)
        .membership_config
        .membership()
        .voter_ids()
        .collect()
}

/// The snapshot pins Replica `id`'s Shard holds.
fn snapshot_pins(g: &Group, id: NodeId) -> Vec<String> {
    let pins = g.shard(id).retention_pins().into_iter().map(|p| p.holder);
    pins.filter(|h| h.starts_with(PIN_HOLDER)).collect()
}

/// A Search-only Replica added once every Replica's Replication WAL is purged past its beginning
/// receives a Shard snapshot, installs it into its empty directory and applies the rest: it holds
/// the Data Replicas' Canonical log record for record and reads alike. The installed copy's
/// durable Replication checkpoint is the snapshot's, its entry, last Seq, Membership and logical
/// time; a write sent again under an Op id from before the snapshot is answered its original
/// Seq range, which the copy's Operation directory holds too. The Data Replicas, and the quorum,
/// stay as they were, and the snapshot's retention pin is gone once it is sent.
#[test]
fn a_search_only_replica_added_behind_the_purge_installs_a_shard_snapshot_and_reads_alike() {
    run(async {
        let mut g = Group::start(unsealed(Setup::paused(1))).await;
        let p = g.wait_primary(None).await;
        let before = write_all(&g, p, "op", 30).await;
        g.wait_all_applied(p).await;
        let last = g.metrics(p).last_log_index.unwrap();
        g.purge(last).await;
        for id in [1, 2, 3] {
            let mut wal = g.members[&id].wal.clone().unwrap();
            let purged = wal.get_log_state().await.unwrap().last_purged_log_id;
            assert_eq!(
                purged.map(|p| p.index),
                Some(last),
                "Replica {id}'s Replication WAL"
            );
        }
        assert_eq!(voters(&g, p), BTreeSet::from([1, 2, 3]));

        g.add_search_only(p, 4).await;
        let after = write_all(&g, p, "after", 10).await;
        g.wait_all_applied(p).await;

        assert_eq!(
            g.net.sent.load(Ordering::SeqCst),
            1,
            "one Shard snapshot sent"
        );
        assert_eq!(records(g.shard(4)), records(g.shard(p)));
        let all: Vec<_> = before.iter().chain(&after).cloned().collect();
        assert_eq!(read(&g, 4, &keys(&all)), read(&g, p, &keys(&all)));
        // The copy's durable Replication checkpoint is the snapshot's whole.
        let captured = g.net.captured.lock().unwrap()[0].clone();
        assert_eq!(g.shard(4).durable_checkpoint(), Some(captured.clone()));
        assert!(captured.membership.is_some() && captured.logical_time_ms > 0);
        let snapshot = g.metrics(4).snapshot.map(|s| s.index);
        assert_eq!(snapshot, captured.entry.map(|e| e.index));
        // An Op id from before the snapshot: its original Seq range, on the copy too.
        let (op, range) = &before[3];
        let again = g.write(p, op, "v").await.unwrap();
        assert!(again.appended.deduped);
        let ack = (again.appended.ack.first_seq, again.appended.ack.last_seq);
        assert_eq!(ack, *range);
        let held = g.shard(4).op_id_record(op.as_bytes()).unwrap().unwrap().0;
        assert_eq!((held.first_seq, held.last_seq), *range);
        // The Data Replicas and the quorum as they were; Replica 4 a Search-only Replica.
        assert_eq!(voters(&g, p), BTreeSet::from([1, 2, 3]));
        let metrics = g.metrics(p);
        let members = metrics
            .membership_config
            .membership()
            .nodes()
            .map(|(id, _)| *id);
        assert_eq!(
            members.collect::<BTreeSet<_>>(),
            BTreeSet::from([1, 2, 3, 4])
        );
        assert_eq!(g.metrics(4).state, openraft::ServerState::Learner);
        assert_eq!(snapshot_pins(&g, p), Vec::<String>::new());
    });
}

/// Starts adding Replica `id`, on a Node of its own, to the group as a Search-only Replica
/// through the Primary Replica `p`, without waiting for it.
async fn start_adding(g: &mut Group, p: NodeId, id: NodeId) {
    g.add_member(id).await;
    let add = g
        .replica(p)
        .raft()
        .add_learner(id, Default::default(), false);
    add.await.unwrap();
}

/// Waits until a transfer is held ([`Transfer::Held`]).
async fn until_held(g: &Group) {
    for _ in 0..1_200 {
        if g.net.holding.load(Ordering::SeqCst) {
            return;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    let refused = g.net.refused.lock().unwrap().clone();
    panic!("no transfer held within 120 s; refused: {refused:?}");
}

/// Whether Replica `id`'s Shard directory holds a committed Shard.
fn holds_a_shard(g: &Group, id: NodeId) -> bool {
    g.members[&id].root().join("shard/CURRENT").exists()
}

/// A group whose every Replica's Replication WAL is purged through its last entry, after 20
/// writes acknowledged; its Primary Replica, and the writes.
async fn purged_group(setup: Setup) -> (Group, NodeId, Vec<(String, (u64, u64))>) {
    let g = Group::start(setup).await;
    let p = g.wait_primary(None).await;
    let acked = write_all(&g, p, "op", 20).await;
    g.wait_all_applied(p).await;
    let last = g.metrics(p).last_log_index.unwrap();
    g.purge(last).await;
    (g, p, acked)
}

/// A transfer with a record damaged, one cut short and one whose first record is damaged are
/// each refused by the Replica receiving it: it holds no Shard, its Shard directory nothing that
/// opens, and it serves nothing, while openraft sends the snapshot again; the fourth, whole,
/// installs.
#[test]
fn a_transfer_damaged_or_cut_short_is_refused_and_nothing_is_served_from_it() {
    run(async {
        let (mut g, p, acked) = purged_group(Setup::paused(2)).await;
        let plan = [
            Transfer::Damaged(1),
            Transfer::CutShort(2),
            Transfer::Damaged(0),
            Transfer::Held(0),
        ];
        g.net.plan_transfers(plan);
        start_adding(&mut g, p, 4).await;
        until_held(&g).await;
        assert_eq!(g.net.sent.load(Ordering::SeqCst), 0);
        assert!(
            g.replica(4).shard().is_none(),
            "a Shard from a refused transfer"
        );
        assert!(!holds_a_shard(&g, 4));
        assert!(g.metrics(4).running_state.is_ok());
        let get = g.replica(4).get(b"pk-shared", Duration::from_secs(1)).await;
        assert!(
            get.is_err(),
            "a Search-only Replica without a Shard answered {get:?}"
        );
        let refused = g.net.refused.lock().unwrap().clone();
        let why = ["fails its checksum", "cut short", "fails its checksum"];
        assert_eq!(refused.len(), 3, "{refused:?}");
        for (refused, why) in refused.iter().zip(why) {
            assert!(refused.contains(why), "{refused}, not {why}");
        }
        g.net.release();
        g.wait_all_applied(p).await;
        assert_eq!(g.net.sent.load(Ordering::SeqCst), 1);
        assert_eq!(records(g.shard(4)), records(g.shard(p)));
        assert_eq!(read(&g, 4, &keys(&acked)), read(&g, p, &keys(&acked)));
    });
}

/// A Shard snapshot's retention pin keeps the files of its Manifest while it is held: the
/// Primary Replica's compaction merges the Packs it names, and the snapshot is still read whole.
/// The pin goes once the snapshot is dropped, sent or not, and the files only it kept with it.
#[test]
fn compaction_keeps_a_shard_snapshot_s_files_until_its_pin_goes_with_it() {
    run(async {
        let g = Group::start(Setup::paused(3)).await;
        let p = g.wait_primary(None).await;
        let packs = |g: &Group| {
            let dir = g.members[&p].root().join("shard/docs/segments");
            let names = std::fs::read_dir(dir)
                .unwrap()
                .map(|e| e.unwrap().file_name());
            let names = names.map(|n| n.to_string_lossy().into_owned());
            names.filter(|n| n.ends_with(".pack")).count()
        };
        for round in 0..2 {
            write_all(&g, p, &format!("r{round}"), 5).await;
            g.wait_all_applied(p).await;
            g.set_skew(p, g.skew(p) + 10_000);
            g.shard(p).settle_seals().unwrap();
        }
        assert_eq!(packs(&g), 2);
        let raft = g.replica(p).raft();
        let snapshot = raft.get_snapshot().await.unwrap().unwrap();
        assert_eq!(snapshot_pins(&g, p).len(), 1);
        compact_all(g.shard(p), &g.setup.engine);
        g.shard(p).gc().unwrap();
        assert_eq!(g.shard(p).packs().len(), 1, "the two Packs merged");
        assert_eq!(packs(&g), 3, "the merged Packs' files kept");
        let dir = tempfile::tempdir().unwrap();
        let staged = dir.path().join("staged");
        let fs: Arc<dyn Fs> = Arc::new(RealFs);
        let mut receiver = Receiver::create(Arc::clone(&fs), &staged).unwrap();
        for record in snapshot.snapshot.records().unwrap() {
            receiver.receive(&record.unwrap()).unwrap();
        }
        receiver.finish().unwrap();
        drop(snapshot);
        assert_eq!(snapshot_pins(&g, p), Vec::<String>::new());
        g.shard(p).publish(Default::default()).unwrap();
        g.shard(p).gc().unwrap();
        assert_eq!(packs(&g), 1, "the files only the pin kept are gone");
        // A transfer given up halfway lets go of its pin too.
        let snapshot = raft.get_snapshot().await.unwrap().unwrap();
        let mut records = snapshot.snapshot.records().unwrap();
        records.next().unwrap().unwrap();
        drop(records);
        drop(snapshot);
        assert_eq!(snapshot_pins(&g, p), Vec::<String>::new());
    });
}

/// The receiving Replica cut off power while a transfer to it is held, then the sending Primary
/// Replica: the sender's pin, durable, is released as it opens again, and the receiver's
/// directory takes the next snapshot, from the next Primary Replica. Then a receiver cut off
/// power inside its install, its Shard directory marked an import that did not finish, takes
/// the next one: nothing opens from the import cut short.
#[test]
fn a_sender_or_receiver_cut_off_power_mid_transfer_leaves_no_pin_and_a_directory_that_takes_the_next(
) {
    run(async {
        let setup = Setup {
            power: true,
            ..Setup::paused(4)
        };
        let (mut g, p, acked) = purged_group(setup).await;
        g.net.plan_transfers([Transfer::Held(2), Transfer::Held(2)]);
        start_adding(&mut g, p, 4).await;
        until_held(&g).await;
        g.power_cut(4, false).await.unwrap();
        g.net.release();
        until_held(&g).await;
        assert_eq!(snapshot_pins(&g, p).len(), 1);
        g.power_cut(p, false).await.unwrap();
        assert_eq!(
            snapshot_pins(&g, p),
            Vec::<String>::new(),
            "the sender's pin"
        );
        g.net.release();
        let next = g.wait_primary(None).await;
        g.wait_all_applied(next).await;
        assert_eq!(records(g.shard(4)), records(g.shard(next)));
        for id in [1, 2, 3] {
            assert_eq!(
                snapshot_pins(&g, id),
                Vec::<String>::new(),
                "Replica {id}'s"
            );
        }
        // A receiver cut off power inside its install.
        g.add_member(5).await;
        let power = Arc::clone(g.members[&5].power.as_ref().unwrap());
        power.arm_crash_point("import.files_synced");
        let add = g
            .replica(next)
            .raft()
            .add_learner(5, Default::default(), false);
        add.await.unwrap();
        while !power.crashed() {
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
        let root = g.members[&5].root().join("shard");
        assert!(thoth_engine::log::importing(&*power.recover(), &root).unwrap());
        g.power_cut(5, false).await.unwrap();
        assert!(
            g.replica(5).shard().is_none(),
            "a Shard from an import cut short"
        );
        g.wait_all_applied(next).await;
        assert_eq!(records(g.shard(5)), records(g.shard(next)));
        assert_eq!(read(&g, 5, &keys(&acked)), read(&g, next, &keys(&acked)));
    });
}

/// A Search-only Replica cut off power right after it installed a Shard snapshot, before its
/// Engine published a manifest of its own, reopens from the snapshot's Replication checkpoint,
/// its cut, with its Replication WAL purged through exactly that entry (RS4, RS6), and serves.
#[test]
fn a_replica_installed_from_a_shard_snapshot_reopens_at_its_cut_with_its_wal_purged_through_it() {
    run(async {
        let setup = Setup {
            power: true,
            ..Setup::paused(6)
        };
        let (mut g, p, acked) = purged_group(unsealed(setup)).await;
        g.add_search_only(p, 4).await;
        let captured = g.net.captured.lock().unwrap()[0].clone();
        let cut = captured.entry.unwrap();
        assert_eq!(g.shard(4).durable_checkpoint(), Some(captured));
        let mut wal = g.members[&4].wal.clone().unwrap();
        let purged = wal.get_log_state().await.unwrap().last_purged_log_id;
        assert_eq!(purged.map(|p| p.index), Some(cut.index));
        g.power_cut(4, false).await.unwrap();
        let reopened = g.shard(4).reopened().unwrap();
        assert_eq!(reopened.cut, Some(cut));
        let after = write_all(&g, p, "after", 5).await;
        g.wait_all_applied(p).await;
        assert_eq!(records(g.shard(4)), records(g.shard(p)));
        let all: Vec<_> = acked.iter().chain(&after).cloned().collect();
        assert_eq!(read(&g, 4, &keys(&all)), read(&g, p, &keys(&all)));
    });
}

/// With a snapshot every 16 entries and the 16 before it kept, and an Engine that never seals
/// in the run, each Replica's Replication WAL holds a bounded number of entries and segments
/// under continuous writes: a snapshot build publishes the live Replication checkpoint, without
/// a Pack, and the purge follows it, never past the durable one (RS5).
#[test]
fn the_replication_wal_stays_bounded_under_continuous_writes_however_rarely_the_engine_seals() {
    run(async {
        const EVERY: u64 = 16;
        let mut setup = Setup::paused(5);
        let mut config = (*group::config()).clone();
        config.snapshot_policy = openraft::SnapshotPolicy::LogsSinceLast(EVERY);
        config.max_in_snapshot_log_to_keep = EVERY;
        setup.config = Arc::new(config.validate().unwrap());
        setup.engine.log.seal_age = Duration::from_secs(86_400);
        setup.segment_bytes = 4 << 10;
        let g = Group::start(setup).await;
        let p = g.wait_primary(None).await;
        let (mut most_entries, mut most_segments) = (0, 0);
        for i in 0..400 {
            g.write(p, &format!("op-{i}"), "v").await.unwrap();
            if i % 10 != 9 {
                continue;
            }
            for id in [1, 2, 3] {
                let mut wal = g.members[&id].wal.clone().unwrap();
                let state = wal.get_log_state().await.unwrap();
                let purged = state.last_purged_log_id.map(|l| l.index);
                let last = state.last_log_id.map_or(0, |l| l.index);
                let durable = g.shard(id).durable_checkpoint().and_then(|c| c.entry);
                assert!(
                    purged <= durable.map(|e| e.index),
                    "Replica {id}'s Replication WAL purged through {purged:?}, past its durable \
                     Replication checkpoint's entry {durable:?}"
                );
                most_entries = most_entries.max(last - purged.unwrap_or(0));
                let wal_dir = g.members[&id].root().join("wal");
                most_segments = most_segments.max(std::fs::read_dir(wal_dir).unwrap().count());
            }
        }
        g.wait_all_applied(p).await;
        for id in [1, 2, 3] {
            assert!(g.shard(id).packs().is_empty(), "Replica {id} sealed");
        }
        assert!(
            most_entries <= 4 * EVERY,
            "a Replication WAL held {most_entries} entries"
        );
        assert!(
            most_segments <= 8,
            "a Replication WAL held {most_segments} segments"
        );
    });
}

/// The bytes of the files under `dir`.
fn bytes_under(dir: &std::path::Path) -> u64 {
    let entries = std::fs::read_dir(dir).unwrap().map(|e| e.unwrap());
    let each = entries.map(|e| match e.file_type().unwrap().is_dir() {
        true => bytes_under(&e.path()),
        false => e.metadata().unwrap().len(),
    });
    each.sum()
}

/// p50, p99 and max of `times`, in ms, and their count.
fn quantiles(times: &mut [Duration]) -> String {
    times.sort();
    let at = |q: f64| times[((times.len() - 1) as f64 * q) as usize].as_secs_f64() * 1e3;
    let (p50, p99, max) = (at(0.5), at(0.99), at(1.0));
    let n = times.len();
    format!("p50 {p50:.1} ms, p99 {p99:.1} ms, max {max:.1} ms over {n} writes")
}

/// A Put of `len` bytes no codec shrinks.
fn incompressible(pk: &str, len: usize, seed: u64) -> thoth_format::RecordBody {
    let mut x = seed | 1;
    let bytes = (0..len).map(|_| {
        x ^= x << 13;
        x ^= x >> 7;
        x ^= x << 17;
        x as u8
    });
    thoth_format::RecordBody::Put(thoth_format::Put {
        pk: pk.as_bytes().to_vec(),
        vectors: vec![],
        payload_encoding: thoth_format::PayloadEncoding::Cbor,
        payload: thoth_format::encode_payload(&[(0, ciborium::Value::Bytes(bytes.collect()))]),
    })
}

/// A Shard of at least 1 GB, every Replica's Replication WAL purged, sends a Search-only Replica
/// a Shard snapshot while one client writes on, one write at a time: the capture, the transfer
/// (read on the sender, checked and staged on the receiver) and the installation timed apart,
/// with their bytes, and the writes' acknowledgement latency before and during, on disks that
/// sync: `cargo test --release -p thoth-replication --test snapshot -- --ignored --nocapture
/// measure`.
#[test]
#[ignore = "a measure, not a check"]
fn measure_a_shard_snapshot_of_a_gigabyte() {
    const BATCH: usize = 1 << 20;
    const BATCHES: usize = 1_100;
    run_threaded(async {
        let setup = Setup {
            durable: true,
            ..Setup::threaded(7)
        };
        let mut g = Group::start(setup).await;
        let p = g.wait_primary(None).await;
        let primary = Arc::clone(g.members[&p].replica.as_ref().unwrap());
        let started = std::time::Instant::now();
        let fill: Vec<_> = (0..16)
            .map(|t| {
                let primary = Arc::clone(&primary);
                tokio::spawn(async move {
                    for i in (t..BATCHES).step_by(16) {
                        let put = incompressible(&format!("pk-big-{i}"), BATCH, i as u64);
                        primary
                            .write(format!("big-{i}").into(), vec![put])
                            .await
                            .unwrap();
                    }
                })
            })
            .collect();
        for task in fill {
            task.await.unwrap();
        }
        g.wait_all_applied(p).await;
        let shard_dir = g.members[&p].root().join("shard");
        let held = bytes_under(&shard_dir);
        println!(
            "filled: {BATCHES} Batches of {} KiB in {:.1} s; the Primary Replica's Shard holds \
             {:.0} MB",
            BATCH >> 10,
            started.elapsed().as_secs_f64(),
            held as f64 / 1e6
        );
        assert!(held >= 1_000_000_000, "a Shard of {held} bytes");
        let last = g.metrics(p).last_log_index.unwrap();
        g.purge(last).await;

        // One client writes on, one write at a time, its latencies kept by phase.
        let phase = Arc::new(std::sync::atomic::AtomicU8::new(0));
        let writer = {
            let (primary, phase) = (Arc::clone(&primary), Arc::clone(&phase));
            tokio::spawn(async move {
                let mut times: [Vec<Duration>; 2] = Default::default();
                for i in 0.. {
                    let now = phase.load(Ordering::SeqCst);
                    if now > 1 {
                        return times;
                    }
                    let sent = std::time::Instant::now();
                    let op = format!("during-{i}");
                    primary
                        .write(op.clone().into(), mutations(&op, "v"))
                        .await
                        .unwrap();
                    times[now as usize].push(sent.elapsed());
                }
                unreachable!()
            })
        };
        tokio::time::sleep(Duration::from_secs(3)).await;
        phase.store(1, Ordering::SeqCst);
        let capturing = std::time::Instant::now();
        let snapshot = g.replica(p).raft().get_snapshot().await.unwrap().unwrap();
        let capture = capturing.elapsed();
        drop(snapshot);
        let adding = std::time::Instant::now();
        g.add_search_only(p, 4).await;
        let added = adding.elapsed();
        phase.store(2, Ordering::SeqCst);
        let [mut before, mut during] = writer.await.unwrap();
        let timed = g.net.timed.lock().unwrap().clone();
        let t = timed.last().expect("a Shard snapshot sent");
        let installed = bytes_under(&g.members[&4].root().join("shard"));
        let mb = |b: u64| b as f64 / 1e6;
        let rate = |b: u64, d: Duration| b as f64 / 1e6 / d.as_secs_f64();
        println!(
            "capture: {:.1} ms (a manifest published, the export pinned)",
            capture.as_secs_f64() * 1e3
        );
        println!(
            "transfer: {:.0} MB of records in {:.2} s, {:.0} MB/s (read on the sender, checked \
             and staged on the receiver)",
            mb(t.bytes),
            t.transfer.as_secs_f64(),
            rate(t.bytes, t.transfer)
        );
        println!(
            "installation: {:.2} s, {:.0} MB/s; the copy's Shard holds {:.0} MB",
            t.install.as_secs_f64(),
            rate(installed, t.install),
            mb(installed)
        );
        println!(
            "added, from add_learner to every entry committed applied: {:.2} s; {} transfers",
            added.as_secs_f64(),
            timed.len()
        );
        println!("writes before: {}", quantiles(&mut before));
        println!(
            "writes during capture, transfer and installation: {}",
            quantiles(&mut during)
        );
        let all: Vec<_> = (0..BATCHES).map(|i| format!("pk-big-{i}")).collect();
        let sample: Vec<_> = all.iter().step_by(97).cloned().collect();
        assert_eq!(read(&g, 4, &sample), read(&g, p, &sample));
    });
}

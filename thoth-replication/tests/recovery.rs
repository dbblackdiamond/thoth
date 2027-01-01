//! A Replica reopens from its Replication checkpoint, its Canonical log and its Replication WAL
//! after a power cut, on the Primary Replica or a Data Replica, at any step of a write's
//! Replication WAL sync, Canonical sync, directory publication or Replication checkpoint
//! publication: every acknowledged write once, at its original Seqs, the three copies alike under
//! one Membership; and a copy whose evidence disagrees does not serve (INVARIANTS.md RS4).
mod common;
mod harness;

use harness::*;
use openraft::storage::RaftLogStorage;
use openraft::{EmptyNode, RaftLogReader};
use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;
use std::time::Duration;
use thoth_engine::fs::OpKind;
use thoth_engine::manifest::ManifestDelta;
use thoth_format::{LogRecord, RecordBody};
use thoth_replication::group::{NodeId, Types};
use thoth_replication::{LogStore, SEGMENT_BYTES};

fn batch_of(records: &[LogRecord], op: &str) -> Vec<(u64, u64)> {
    let mut out = Vec::new();
    let mut start = None;
    for r in records {
        match &r.body {
            RecordBody::BatchStart(s) if s.op_id == op.as_bytes() => start = Some(r.seq),
            RecordBody::BatchStart(_) => start = None,
            RecordBody::BatchCommit(_) => out.extend(start.take().map(|s| (s, r.seq))),
            _ => {}
        }
    }
    out
}

fn others(group: &Group, of: NodeId) -> Vec<NodeId> {
    group.ids().into_iter().filter(|&id| id != of).collect()
}

fn publish(group: &Group, id: NodeId) {
    group.shard(id).publish(ManifestDelta::default()).unwrap();
}

/// Writes `op` through `primary`; its entry's index.
async fn write(group: &Group, primary: NodeId, op: &str) -> u64 {
    let written = group.write(primary, op, "v").await.unwrap();
    written.entry.unwrap().index
}

/// Every acknowledged write once, at its Seqs, on every Replica; the three copies alike, read
/// alike, and under one Membership.
async fn check(group: &Group, acked: &BTreeMap<String, (u64, u64)>) {
    let primary = group.wait_primary(None).await;
    // An entry of the new Primary term commits what came before it.
    group.write(primary, "last", "x").await.unwrap();
    group.wait_all_applied(primary).await;
    let log = records(&group.shard(primary));
    for (op, seqs) in acked {
        assert_eq!(batch_of(&log, op), [*seqs], "{op}: once, at its Seqs");
    }
    let keys: Vec<String> = (acked.keys().map(|op| format!("pk-{op}"))).collect();
    let membership = group.metrics(primary).membership_config;
    for id in group.ids() {
        assert_eq!(records(&group.shard(id)), log, "Replica {id}'s log");
        assert_eq!(
            reads(&group.shard(id), &keys),
            reads(&group.shard(primary), &keys)
        );
        let wait = group.replica(id).raft().wait(Some(Duration::from_secs(10)));
        let same = wait.metrics(|m| m.membership_config == membership, "Membership");
        assert!(same.await.is_ok(), "Replica {id}'s Membership");
    }
}

/// Where a power cut falls: the `nth` operation of a kind on the victim's disk, or the `nth`
/// call of a named step of a publication protocol.
#[derive(Debug, Clone)]
enum Cut {
    Op(OpKind, u64),
    Point(String, u64),
}

const CUT_AT: [OpKind; 4] = [
    OpKind::SyncData,
    OpKind::SyncAll,
    OpKind::SyncDir,
    OpKind::Rename,
];

/// Six writes, Replica `victim` publishing its Replication checkpoint after the third and its
/// segments then made so small that each record after seals one early, as its Node's budget does
/// ([`Replica::set_segment_bytes`](thoth_replication::group::Replica::set_segment_bytes)), cut off
/// power at `cut` if given, and restarted then, each write retried until acknowledged, as a
/// client does; then the checks. The victim's disk's operations and step calls the run made.
async fn run_cut(
    seed: u64,
    primary_victim: bool,
    cut: Option<Cut>,
) -> (Vec<(OpKind, u64)>, BTreeMap<String, u64>) {
    // The Engine's writer seals by age and collects garbage by its clock read off the runtime,
    // in real time ([`TokioClock`]): neither falls due within a run, so a dry run and a cut run
    // make the same operations up to the cut whatever the machine's load.
    let mut engine = engine_config();
    engine.log.seal_age = Duration::from_secs(86_400);
    engine.manifest.gc_interval = Duration::from_secs(86_400);
    let setup = Setup {
        power: true,
        engine,
        ..Setup::paused(seed)
    };
    let mut group = Group::start(setup).await;
    let primary = group.wait_primary(None).await;
    let victim = match primary_victim {
        true => primary,
        false => others(&group, primary)[0],
    };
    let disk = |group: &Group| Arc::clone(group.members[&victim].power.as_ref().unwrap());
    let fault = disk(&group);
    let ops: HashMap<_, _> = CUT_AT.iter().map(|&k| (k, fault.op_count(k))).collect();
    let points = ["commit.appended", "commit.synced", "commit.recorded"]
        .into_iter()
        .chain(["manifest.synced", "manifest.dir_synced", "current.synced"])
        .chain(["current.renamed", "current.dir_synced"])
        // Between openraft's being handed an entry blank and its loading to apply it.
        .chain(["apply.loading"]);
    let points: BTreeMap<_, _> = points
        .map(|p| (p.to_owned(), fault.crash_point_hits(p)))
        .collect();
    match &cut {
        Some(Cut::Op(k, n)) => fault.crash_at(*k, ops[k] + n),
        Some(Cut::Point(p, n)) => fault.arm_crash_point_at(p, points[p] + n),
        None => {}
    }
    let mut acked = BTreeMap::new();
    let mut cuts = 0;
    for i in 0..6 {
        if i == 3 && !disk(&group).crashed() {
            let _ = group.shard(victim).publish(ManifestDelta::default());
            group.replica(victim).set_segment_bytes(1);
        }
        let op = format!("w{i}");
        for attempt in 0.. {
            assert!(attempt < 20, "{op} never acknowledged");
            if disk(&group).crashed() {
                cuts += 1;
                let served = group.power_cut(victim, false).await;
                assert!(served.is_ok(), "the victim does not serve: {served:?}");
            }
            let primary = group.wait_primary(None).await;
            let write = group.write(primary, &op, "v");
            match tokio::time::timeout(Duration::from_secs(10), write).await {
                Ok(Ok(w)) => {
                    acked.insert(
                        op.clone(),
                        (w.appended.ack.first_seq, w.appended.ack.last_seq),
                    );
                    break;
                }
                _ => tokio::time::sleep(Duration::from_secs(1)).await,
            }
        }
    }
    // The last write applied everywhere, with the victim's power on or not.
    tokio::time::sleep(Duration::from_secs(5)).await;
    let fault = disk(&group);
    let ops = (CUT_AT.iter())
        .map(|&k| (k, fault.op_count(k).saturating_sub(ops[&k])))
        .collect();
    let points = (points.into_iter())
        .map(|(p, n)| (p.clone(), fault.crash_point_hits(&p).saturating_sub(n)))
        .collect();
    if disk(&group).crashed() {
        cuts += 1;
        let served = group.power_cut(victim, false).await;
        assert!(served.is_ok(), "the victim does not serve: {served:?}");
    }
    let segments = std::fs::read_dir(group.members[&victim].wal_dir()).unwrap();
    assert!(
        cut.is_some() || segments.count() >= 4,
        "no segment sealed early"
    );
    assert!(
        cut.is_none() || cuts == 1,
        "{cut:?} cut the power {cuts} times"
    );
    check(&group, &acked).await;
    (ops, points)
}

/// The sweep on one victim: a dry run counts its disk's operations and steps, then a run cuts
/// the power at each in turn.
fn sweep(seed: u64, primary_victim: bool) {
    let (ops, points) = run(run_cut(seed, primary_victim, None));
    let mut cuts: Vec<Cut> = Vec::new();
    for (k, n) in ops {
        cuts.extend((1..=n).map(|n| Cut::Op(k, n)));
    }
    for (p, n) in points {
        cuts.extend((1..=n).map(|n| Cut::Point(p.clone(), n)));
    }
    assert!(cuts.len() > 20, "{cuts:?}");
    let loading = |c: &&Cut| matches!(c, Cut::Point(p, _) if p == "apply.loading");
    assert!(cuts.iter().filter(loading).count() >= 6, "{cuts:?}");
    println!("{} power cuts: {cuts:?}", cuts.len());
    for cut in cuts {
        let label = format!(
            "{cut:?} on the {} Replica",
            if primary_victim { "Primary" } else { "Data" }
        );
        let ran = std::panic::catch_unwind(|| run(run_cut(seed, primary_victim, Some(cut))));
        assert!(ran.is_ok(), "a power cut at {label} broke recovery");
    }
}

/// A power cut at each step of the Replication WAL sync, the Canonical sync, the directories'
/// publication and the Replication checkpoint's publication on the Primary Replica: every
/// acknowledged write once, at its original Seqs; none applied twice; no new Seq for a recovered
/// Batch; the three copies alike under one Membership.
#[test]
fn a_power_cut_at_any_step_on_the_primary_replica_keeps_every_acknowledged_write_once() {
    sweep(21, true);
}

/// The same on a Data Replica that is not the Primary Replica.
#[test]
fn a_power_cut_at_any_step_on_a_data_replica_keeps_every_acknowledged_write_once() {
    sweep(22, false);
}

/// A Data Replica's Replication WAL holds a Membership change and a Batch after it, unsynced, both
/// committed on the two others: its Engine applies neither, as apply waits for the Replication
/// WAL's durable position, so the power cut loses both from the Replication WAL and the Engine
/// alike, and it reopens, serves and catches up (spec/recovery, apply after flush).
#[test]
fn a_data_replica_cut_off_power_with_a_membership_change_before_a_batch_unsynced_reopens_and_serves(
) {
    run_threaded(async {
        let setup = Setup {
            power: true,
            ..Setup::threaded(23)
        };
        let mut group = Group::start(setup).await;
        let primary = group.wait_primary(None).await;
        group.write(primary, "before", "1").await.unwrap();
        group.wait_all_applied(primary).await;
        let slow = others(&group, primary)[0];
        let applied = group.shard(slow).applied();
        // Cut off while both commit on the two others, briefly, so it reaches no election; then
        // both reach it in one message, with the commit past them.
        group.net.isolate(slow, group.ids());
        let raft = group.replica(primary).raft().clone();
        raft.add_learner(9, EmptyNode {}, false).await.unwrap();
        group.write(primary, "after", "x").await.unwrap();
        let index = group.metrics(primary).last_log_index.unwrap();
        let stalled = hold(&group.members[&slow].wal_fs.syncs);
        group.net.heal();
        let wait = group
            .replica(slow)
            .raft()
            .wait(Some(Duration::from_secs(30)));
        let commit_known =
            |m: &openraft::RaftMetrics<_>| m.local_committed.is_some_and(|c| c.index >= index);
        wait.metrics(commit_known, "committed").await.unwrap();
        tokio::time::sleep(Duration::from_millis(500)).await;
        assert_eq!(group.shard(slow).applied(), applied);
        // The power goes while the syncs are held: they end, and make nothing durable.
        let disk = Arc::clone(group.members[&slow].power.as_ref().unwrap());
        let cut = tokio::task::spawn_blocking(move || drop(disk.recover()));
        tokio::time::sleep(Duration::from_millis(200)).await;
        drop(stalled);
        cut.await.unwrap();
        let served = group.power_cut(slow, false).await;
        assert!(served.is_ok(), "{served:?}");
        let primary = group.wait_primary(None).await;
        group.wait_all_applied(primary).await;
        assert_eq!(records(&group.shard(slow)), records(&group.shard(primary)));
        let membership = group.metrics(primary).membership_config;
        let wait = group
            .replica(slow)
            .raft()
            .wait(Some(Duration::from_secs(10)));
        let same = wait.metrics(|m| m.membership_config == membership, "Membership");
        assert!(same.await.is_ok());
    });
}

/// The segment of the Replication WAL in `dir` that holds entry `index`, and where its record ends.
fn holding(dir: &std::path::Path, index: u64) -> (std::path::PathBuf, usize) {
    let files = std::fs::read_dir(dir).unwrap().map(|f| f.unwrap().path());
    let mut segments: Vec<_> = files
        .filter(|p| p.extension().is_some_and(|e| e == "segment"))
        .collect();
    segments.sort();
    // The last that holds it: one before may hold an entry it replaced.
    for segment in segments.into_iter().rev() {
        let bytes = std::fs::read(&segment).unwrap();
        let mut at = 0;
        while at < bytes.len() {
            let len = u32::from_le_bytes(bytes[at..at + 4].try_into().unwrap());
            let end = at + 8 + len as usize;
            // An ENTRY, its body an entry (`wal`'s docs).
            if bytes[at + 9] == 3 {
                let entry: openraft::type_config::alias::EntryOf<Types> =
                    ciborium::from_reader(&bytes[at + 10..end]).unwrap();
                if entry.log_id.index == index {
                    return (segment, end);
                }
            }
            at = end;
        }
    }
    panic!("no segment holds entry {index}");
}

/// A Replica whose Replication WAL opens from its indexes is not read but for the entries openraft
/// asks for as its Raft starts: the first held, and those around each change of leader. One of them
/// damaged, the Replica does not open and its state is lost, as where the open itself finds the
/// damage, so its Node rebuilds it (RS7, thoth-ng-5eyq.26.4). Fails with openraft's error passed on
/// as it is, its storage failed: nothing would rebuild the Replica.
#[test]
fn an_entry_openraft_reads_as_it_starts_damaged_in_an_indexed_segment_is_a_state_lost() {
    for change in [false, true] {
        run(async {
            let mut setup = Setup::paused(91);
            setup.segment_bytes = 1;
            let mut group = Group::start(setup).await;
            let first = group.wait_primary(None).await;
            let data = others(&group, first);
            let (second, victim) = (data[0], data[1]);
            for i in 0..6 {
                write(&group, first, &format!("a{i}")).await;
            }
            group.wait_all_applied(first).await;
            group.transfer(first, second).await;
            for i in 0..6 {
                write(&group, second, &format!("b{i}")).await;
            }
            group.wait_all_applied(second).await;
            // Its checkpoint covers them, and the apply after it has their indexes written.
            publish(&group, victim);
            write(&group, second, "last").await;
            group.wait_all_applied(second).await;
            let index = {
                let mut wal = group.members[&victim].wal.clone().unwrap();
                let held = wal.try_get_log_entries(..).await.unwrap();
                let term = |i: usize| held[i].log_id.leader_id.term;
                let at = match change {
                    false => 0,
                    true => (1..held.len()).rfind(|&i| term(i - 1) < term(i)).unwrap(),
                };
                held[at].log_id.index
            };
            group.stop_member(victim).await;
            let (segment, end) = holding(&group.members[&victim].wal_dir(), index);
            let of = segment.with_extension("index");
            assert!(of.exists(), "entry {index} in a segment without an index");
            let mut bytes = std::fs::read(&segment).unwrap();
            bytes[end - 1] ^= 1;
            std::fs::write(&segment, bytes).unwrap();
            let why = group.try_start_member(victim).await.unwrap_err();
            assert!(why.contains("holds no entry"), "entry {index}: {why}");
            assert!(group.members[&victim].lost, "entry {index}: {why}");
            assert!(!of.exists(), "entry {index}: its index stays");
        });
    }
}

/// A Replica stopped while the index of a segment is written, held as on a slow disk, is not let go
/// of until it is: what removes its files next finds no file made after it (RS7,
/// thoth-ng-5eyq.26.4). Fails with the writer holding the Shard alone, which an install replaces.
#[test]
fn a_replica_stopped_is_let_go_of_once_an_index_being_written_is() {
    run_threaded(async {
        let mut setup = Setup::threaded(92);
        setup.segment_bytes = 1;
        let mut group = Group::start(setup).await;
        let primary = group.wait_primary(None).await;
        let data = others(&group, primary)[0];
        let wal_fs = Arc::clone(&group.members[&data].wal_fs);
        let held = hold(&wal_fs.indexes);
        for i in 0..4 {
            write(&group, primary, &format!("w{i}")).await;
        }
        group.wait_all_applied(primary).await;
        publish(&group, data);
        write(&group, primary, "last").await;
        group.wait_all_applied(primary).await;
        let until = async |what: &str, is: &dyn Fn() -> bool| {
            for _ in 0..1_000 {
                if is() {
                    return;
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
            panic!("{what}");
        };
        until("an index written", &|| wal_fs.indexes.count() > 0).await;
        let replica = Arc::clone(group.members[&data].replica.as_ref().unwrap());
        replica.shutdown().await;
        tokio::time::sleep(Duration::from_millis(500)).await;
        assert!(!replica.let_go(), "let go of with an index being written");
        drop(held);
        until("let go of", &|| replica.let_go()).await;
        drop(replica);
        group.stop_member(data).await;
    });
}

/// openraft's purge of the Replication WAL reaches no further than the durable Replication
/// checkpoint, which a reopen starts from; the rest waits for a newer one. Cut off power once
/// purged, the Replica reopens at that checkpoint, which covers the purge, and catches up (RS5).
#[test]
fn the_replication_wal_is_purged_no_further_than_the_durable_checkpoint() {
    run(async {
        let setup = Setup {
            power: true,
            ..Setup::paused(24)
        };
        let mut group = Group::start(setup).await;
        let primary = group.wait_primary(None).await;
        let data = others(&group, primary)[0];
        for i in 0..3 {
            write(&group, primary, &format!("w{i}")).await;
        }
        group.wait_all_applied(primary).await;
        publish(&group, data);
        let durable = group
            .shard(data)
            .durable_checkpoint()
            .unwrap()
            .entry
            .unwrap();
        let mut last = 0;
        for i in 3..6 {
            last = write(&group, primary, &format!("w{i}")).await;
        }
        group.wait_all_applied(primary).await;
        let purged = |group: &Group| {
            let mut wal = group.members[&data].wal.clone().unwrap();
            async move {
                let state = wal.get_log_state().await.unwrap();
                state.last_purged_log_id.map(|l| l.index)
            }
        };
        let purge = |group: &Group, index: u64| {
            let mut wal = group.members[&data].wal.clone().unwrap();
            async move {
                let entry = wal.try_get_log_entries(index..=index).await.unwrap();
                wal.purge(entry[0].log_id).await.unwrap();
            }
        };
        purge(&group, last).await;
        assert_eq!(purged(&group).await, Some(durable.index));
        // A newer Replication checkpoint lets the purge go on, at the next apply.
        publish(&group, data);
        write(&group, primary, "w6").await;
        group.wait_all_applied(primary).await;
        assert_eq!(purged(&group).await, Some(last));
        group.power_cut(data, false).await.unwrap();
        let reopened = group.shard(data).reopened().unwrap();
        assert!(reopened.cut.map(|c| c.index) >= Some(last), "{reopened:?}");
        assert_eq!(purged(&group).await, Some(last));
        write(&group, primary, "w7").await;
        group.wait_all_applied(primary).await;
        assert_eq!(records(&group.shard(data)), records(&group.shard(primary)));
    });
}

/// A Replica cut off power with Batches of 128 KiB past its durable Replication checkpoint reads
/// them back from its Replication WAL one at a time as it reopens, for the Membership and the
/// times they bring: it holds one Batch's frames in memory at most, however many lie past its
/// cut (RS5).
#[test]
fn a_reopen_reads_the_entries_past_its_cut_one_at_a_time() {
    run(async {
        let mut setup = Setup {
            power: true,
            ..Setup::paused(29)
        };
        setup.engine.log.seal_age = Duration::from_secs(86_400);
        let mut group = Group::start(setup).await;
        let primary = group.wait_primary(None).await;
        let data = others(&group, primary)[0];
        write(&group, primary, "w0").await;
        group.wait_all_applied(primary).await;
        publish(&group, data);
        let value = "x".repeat(64 << 10);
        for i in 1..9 {
            group
                .write(primary, &format!("w{i}"), &value)
                .await
                .unwrap();
        }
        group.wait_all_applied(primary).await;
        let longest = Arc::clone(&group.members[&data].wal_fs.longest_read);
        longest.store(0, std::sync::atomic::Ordering::SeqCst);
        group.power_cut(data, false).await.unwrap();
        let reopened = group.shard(data).reopened().unwrap();
        let (cut, position) = (reopened.cut.unwrap(), reopened.position.unwrap());
        assert!(position.index >= cut.index + 8, "{reopened:?}");
        let longest = longest.load(std::sync::atomic::Ordering::SeqCst);
        assert!(
            (128 << 10..256 << 10).contains(&longest),
            "the longest read of the Replication WAL was {longest} bytes"
        );
        group.write(primary, "after", "v").await.unwrap();
        group.wait_all_applied(primary).await;
        assert_eq!(records(&group.shard(data)), records(&group.shard(primary)));
    });
}

/// A Replica whose Replication WAL lost entries its Engine applied after its durable Replication
/// checkpoint does not serve, and names the first one missing: openraft would purge the gap at
/// startup and go on. The two others go on.
#[test]
fn a_replica_whose_replication_wal_lost_its_tail_does_not_serve_and_names_the_entry() {
    run(async {
        let mut group = Group::start(Setup::paused(25)).await;
        let primary = group.wait_primary(None).await;
        let data = others(&group, primary)[0];
        let mut last = 0;
        for i in 0..4 {
            last = group
                .write(primary, &format!("w{i}"), "v")
                .await
                .unwrap()
                .entry
                .unwrap()
                .index;
        }
        group.wait_all_applied(primary).await;
        group.stop_member(data).await;
        // The last record, the last write's entry, torn.
        let dir = group.members[&data].wal_dir();
        let mut segments: Vec<_> = std::fs::read_dir(&dir)
            .unwrap()
            .map(|e| e.unwrap().path())
            .collect();
        segments.sort();
        let segment = segments.last().unwrap();
        let len = std::fs::metadata(segment).unwrap().len();
        let file = std::fs::OpenOptions::new()
            .write(true)
            .open(segment)
            .unwrap();
        file.set_len(len - 1).unwrap();
        let refused = group.try_start_member(data).await;
        let why = refused.unwrap_err();
        assert!(why.contains(&format!("lacks entry {last}")), "{why}");
        assert!(why.contains("does not serve"), "{why}");
        group.write(primary, "after", "v").await.unwrap();
    });
}

/// A Replica whose Replication WAL is purged past its durable Replication checkpoint, with no Batch
/// after the Replication checkpoint, so that it reopens at the Replication checkpoint's own entry,
/// does not serve and names the purge: the Replication WAL must hold every entry after the cut even
/// then (spec/recovery). The state is forged, as the purge's bound never lets it come about; a
/// Shard snapshot will.
#[test]
fn a_replica_whose_replication_wal_is_purged_past_its_cut_does_not_serve_even_reopened_at_it() {
    run(async {
        let mut group = Group::start(Setup::paused(28)).await;
        let primary = group.wait_primary(None).await;
        let data = others(&group, primary)[0];
        write(&group, primary, "w").await;
        group.wait_all_applied(primary).await;
        publish(&group, data);
        let cut = group
            .shard(data)
            .durable_checkpoint()
            .unwrap()
            .entry
            .unwrap();
        // An entry without a Batch after the cut.
        let raft = group.replica(primary).raft().clone();
        raft.add_learner(9, EmptyNode {}, false).await.unwrap();
        group.wait_all_applied(primary).await;
        let last = group.metrics(data).last_applied.unwrap();
        assert!(last.index > cut.index);
        group.stop_member(data).await;
        let member = &group.members[&data];
        let fs: Arc<dyn thoth_engine::fs::Fs> = member.wal_fs.clone();
        let dir = member.wal_dir();
        let mut wal: LogStore<Types> =
            LogStore::open(fs, &dir, &group.setup.syncer, SEGMENT_BYTES).unwrap();
        wal.purge(last).await.unwrap();
        drop(wal);
        let why = group.try_start_member(data).await.unwrap_err();
        assert!(
            why.contains(&format!("purged through entry {}", last.index)),
            "{why}"
        );
        assert!(why.contains("does not serve"), "{why}");
        group.write(primary, "after", "v").await.unwrap();
    });
}

/// A Membership change, a blank entry and a duplicate after the last Batch, then a power cut:
/// published, the reopen reports the entry of the duplicate and that Membership from the
/// Replication checkpoint; not, it reports the last Batch, and openraft applies the rest again;
/// either way every copy reports the applied entry through them and one Membership.
#[test]
fn entries_without_a_batch_after_the_last_then_a_power_cut_report_that_membership_and_entry() {
    run(async {
        let setup = Setup {
            power: true,
            ..Setup::paused(26)
        };
        let mut group = Group::start(setup).await;
        let primary = group.wait_primary(None).await;
        let w = group.write(primary, "w", "v").await.unwrap();
        let raft = group.replica(primary).raft().clone();
        raft.add_learner(9, EmptyNode {}, false).await.unwrap();
        let next = others(&group, primary)[0];
        group.transfer(primary, next).await;
        let dup = group.propose(next, "w", mutations("w", "v")).await.unwrap();
        assert!(dup.appended.deduped);
        group.wait_all_applied(next).await;
        let last = group.metrics(next).last_log_index.unwrap();
        assert!(
            last > w.entry.unwrap().index + 2,
            "a change, a blank entry, a duplicate"
        );
        let membership = group.metrics(next).membership_config;
        let [published, not] = [
            primary,
            others(&group, next)
                .into_iter()
                .find(|&id| id != primary)
                .unwrap(),
        ];
        publish(&group, published);
        for id in [published, not] {
            let served = group.power_cut(id, false).await;
            assert!(served.is_ok(), "{served:?}");
            let reopened = group.shard(id).reopened().unwrap();
            match id == published {
                true => assert_eq!(reopened.position.unwrap().index, last),
                false => assert_eq!(reopened.position, w.entry),
            }
            let wait = group.replica(id).raft().wait(Some(Duration::from_secs(10)));
            let through = wait.applied_index_at_least(Some(last), "applied through them");
            assert!(through.await.is_ok());
            let same = wait.metrics(|m| m.membership_config == membership, "Membership");
            assert!(same.await.is_ok());
        }
        let acked = BTreeMap::from([(
            "w".to_owned(),
            (w.appended.ack.first_seq, w.appended.ack.last_seq),
        )]);
        check(&group, &acked).await;
    });
}

/// Syncs per write on each Replica's disks, which the Replication checkpoint does not change:
/// one write at a time, one Canonical group commit and one Replication WAL sync per write on
/// each Replica; writes sent together, fewer, shared by the writes a sync covers.
#[test]
fn syncs_per_write_are_one_canonical_commit_and_one_replication_wal_sync_at_most() {
    run(async {
        let group = Group::start(Setup::paused(27)).await;
        let primary = group.wait_primary(None).await;
        group.write(primary, "first", "v").await.unwrap();
        group.wait_all_applied(primary).await;
        let count = |group: &Group| -> Vec<(u64, u64)> {
            (group.members.values())
                .map(|m| (m.engine_fs.syncs.count(), m.wal_fs.syncs.count()))
                .collect()
        };
        let per_write = |before: Vec<(u64, u64)>, after: Vec<(u64, u64)>, n: u64| {
            let diff = before.into_iter().zip(after);
            diff.map(|((e0, w0), (e1, w1))| (e1 - e0, w1 - w0))
                .inspect(|&(e, w)| {
                    let (e, w) = (e as f64 / n as f64, w as f64 / n as f64);
                    println!("syncs per write: Engine {e:.2}, Replication WAL {w:.2}");
                })
                .collect::<Vec<_>>()
        };
        let before = count(&group);
        let n = 50;
        for i in 0..n {
            group.write(primary, &format!("w{i}"), "v").await.unwrap();
        }
        group.wait_all_applied(primary).await;
        for (engine, wal) in per_write(before, count(&group), n) {
            assert_eq!(engine, n, "one Canonical group commit per write");
            assert_eq!(wal, n, "one Replication WAL sync per write");
        }
        // Ten waves of 20 writes sent together.
        let before = count(&group);
        for wave in 0..10 {
            let ops: Vec<String> = (0..20).map(|k| format!("b{wave}-{k}")).collect();
            let writes = ops.iter().map(|op| group.write(primary, op, "v"));
            for w in futures_util::future::join_all(writes).await {
                w.unwrap();
            }
        }
        group.wait_all_applied(primary).await;
        for (engine, wal) in per_write(before, count(&group), 200) {
            assert!(
                engine <= 200 && wal < 200,
                "{engine} and {wal} syncs for 200 writes"
            );
        }
    });
}

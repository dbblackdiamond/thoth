//! Shard snapshots (INVARIANTS.md RS5, RS6, RS7): a Search-only Replica added to a group whose
//! Replication WAL no longer holds its beginning installs one into its empty directory and reads
//! alike with the Data Replicas; a Data Replica behind the purge installs one over its state as a
//! new Replica generation, through a power cut at any step or a full disk; a transfer damaged or
//! cut short installs nothing; a snapshot's retention pin keeps its files and goes with it; and
//! the Replication WAL is purged only through the durable Replication checkpoint, which a
//! snapshot build publishes, so it stays bounded.
mod common;
mod harness;

use harness::*;
use openraft::storage::RaftLogStorage;
use std::collections::BTreeSet;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use thoth_engine::log::Shard;
use thoth_replication::group::{self, NodeId};
use thoth_replication::snapshot::PIN_HOLDER;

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
    reads(&g.shard(id), keys)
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
        assert_eq!(records(&g.shard(4)), records(&g.shard(p)));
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

/// Whether Replica `id`'s Shard directory holds a committed Shard, in any Replica generation.
fn holds_a_shard(g: &Group, id: NodeId) -> bool {
    let shard = g.members[&id].root().join("shard");
    let generations = std::fs::read_dir(&shard)
        .unwrap()
        .map(|e| e.unwrap().path());
    let mut dirs = generations.filter(|p| p.is_dir()).chain([shard]);
    dirs.any(|dir| dir.join("CURRENT").exists())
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
        assert_eq!(records(&g.shard(4)), records(&g.shard(p)));
        assert_eq!(read(&g, 4, &keys(&acked)), read(&g, p, &keys(&acked)));
    });
}

/// `config` with a snapshot every `every` entries and the `keep` before it kept.
fn purging(every: u64, keep: u64) -> Arc<openraft::Config> {
    let mut config = (*group::config()).clone();
    config.snapshot_policy = openraft::SnapshotPolicy::LogsSinceLast(every);
    config.max_in_snapshot_log_to_keep = keep;
    Arc::new(config.validate().unwrap())
}

/// A transfer held while 2,100 writes commit, under a retention of 1,000 entries, which would
/// purge past its snapshot's entry: the sender's snapshot builds wait for it, so its Replication
/// WAL still holds every entry after the snapshot once it installs, and the Search-only Replica
/// catches up from it, sent one Shard snapshot alone, never behind the purge (RS5).
#[test]
fn a_transfer_held_while_2100_writes_commit_installs_once_and_its_replica_catches_up_from_the_log()
{
    run(async {
        let mut setup = Setup::paused(9);
        setup.config = purging(1_000, 1_000);
        let (mut g, p, acked) = purged_group(setup).await;
        g.net.plan_transfers([Transfer::Held(1)]);
        start_adding(&mut g, p, 4).await;
        until_held(&g).await;
        let during = write_all(&g, p, "held", 2_100).await;
        let held = g.metrics(p).purged.map(|l| l.index);
        g.net.release();
        g.wait_all_applied(p).await;
        let sent = g.net.captured.lock().unwrap()[0].entry.map(|e| e.index);
        assert!(held <= sent, "purged through {held:?}, sending {sent:?}");
        assert_eq!(g.net.tries.load(Ordering::SeqCst), 1, "one transfer");
        assert_eq!(g.net.sent.load(Ordering::SeqCst), 1);
        assert_eq!(records(&g.shard(4)), records(&g.shard(p)));
        let all: Vec<_> = acked.iter().chain(&during).cloned().collect();
        assert_eq!(read(&g, 4, &keys(&all)), read(&g, p, &keys(&all)));
        // Once the transfer ended, the builds and the purge go on past its entry.
        write_all(&g, p, "after", 1_000).await;
        g.wait_all_applied(p).await;
        let purged = g.metrics(p).purged.map(|l| l.index);
        assert!(purged > sent, "purged through {purged:?} still");
    });
}

/// `n` writes of some 1 MiB each through `p`.
async fn write_large(g: &Group, p: NodeId, prefix: &str, n: usize) {
    let value = "x".repeat(512 << 10);
    for i in 0..n {
        let op = format!("{prefix}-{i}");
        g.write(p, &op, &value).await.unwrap();
    }
}

/// Cuts Replica `id`'s Replication WAL towards `level` bytes as its Node does, and gives the entry
/// it was cut through, once it purged it.
async fn cut(g: &Group, id: NodeId, level: u64) -> Option<u64> {
    let through = g.replica(id).log_cut(level, u64::MAX)?;
    purge_through(g, id, through).await;
    Some(through)
}

/// [`Replica::cut_log`](group::Replica::cut_log), and its purge done.
async fn purge_through(g: &Group, id: NodeId, through: u64) {
    g.replica(id).cut_log(through).await;
    let wait = g.replica(id).raft().wait(Some(Duration::from_secs(10)));
    let purged = |m: &openraft::RaftMetrics<_>| m.purged.is_some_and(|p| p.index >= through);
    wait.metrics(purged, "cut").await.unwrap();
}

/// A Replica's Replication WAL of a few large entries, far fewer than it keeps or than make a
/// snapshot, cut by bytes, on the Primary Replica and on a Data Replica (RS5, thoth-ng-5eyq.26.4):
/// to the level, and no further than 8 MiB; behind a snapshot built for it, so never past its
/// durable Replication checkpoint, from which it reopens (RS4); once only, until more is written.
#[test]
fn a_replication_wal_of_few_large_entries_is_cut_to_a_level_of_bytes_and_keeps_8_mib() {
    const MIB: u64 = 1 << 20;
    run(async {
        let mut setup = Setup::paused(71);
        setup.segment_bytes = 2 * MIB;
        let mut g = Group::start(setup).await;
        let p = g.wait_primary(None).await;
        write_large(&g, p, "large", 24).await;
        g.wait_all_applied(p).await;
        let d = g.ids().into_iter().find(|&id| id != p).unwrap();
        for id in [p, d] {
            let held = g.replica(id).log_bytes();
            assert!(held > 24 * MIB && g.metrics(id).snapshot.is_none());
            let cut_to = |level| g.replica(id).log_cut(level, u64::MAX);
            assert_eq!(cut_to(held), None, "within the level");
            for (level, least) in [(16 * MIB, 13 * MIB), (0, 8 * MIB)] {
                let through = cut(&g, id, level).await.expect("over the level");
                let left = g.replica(id).log_bytes();
                let most = level.max(least + 3 * MIB);
                assert!((least..=most).contains(&left), "{left} left for {level}");
                let durable = g.shard(id).durable_checkpoint().unwrap().entry;
                assert!(durable.unwrap().index >= through);
                assert_eq!(cut_to(level), None, "cut twice");
            }
        }
        g.stop_member(d).await;
        g.start_member(d).await;
        write_large(&g, p, "after", 2).await;
        g.wait_all_applied(p).await;
        assert_eq!(records(&g.shard(d)), records(&g.shard(p)));
    });
}

/// A Replica's Replication WAL of many small entries, which take little disk and 130 bytes of
/// memory each, is cut by entries (RS5, thoth-ng-5eyq.26.4): to the level, through an entry inside
/// a segment, and no further than the last 1,000; the log reads on from there, and once reopened.
#[test]
fn a_replication_wal_of_many_small_entries_is_cut_to_a_level_of_entries_and_keeps_1000() {
    run(async {
        let mut g = Group::start(Setup::paused(73)).await;
        let p = g.wait_primary(None).await;
        write_all(&g, p, "small", 3_000).await;
        g.wait_all_applied(p).await;
        let d = g.ids().into_iter().find(|&id| id != p).unwrap();
        for id in [p, d] {
            assert!(g.replica(id).log_entries() > 3_000);
            assert_eq!(g.replica(id).log_cut(u64::MAX, 4_000), None);
            for (level, left) in [(2_000, 2_000), (0, 1_000)] {
                let through = g.replica(id).log_cut(u64::MAX, level).unwrap();
                purge_through(&g, id, through).await;
                assert_eq!(g.replica(id).log_entries(), left);
                assert_eq!(g.replica(id).log_cut(u64::MAX, level), None);
            }
        }
        g.stop_member(d).await;
        g.start_member(d).await;
        write_all(&g, p, "after", 2).await;
        g.wait_all_applied(p).await;
        assert!((1_000..1_010).contains(&g.replica(d).log_entries()));
        assert_eq!(records(&g.shard(d)), records(&g.shard(p)));
    });
}

/// While a Shard snapshot is in transfer, a cut by bytes purges nothing past it, though far over
/// its level: the Replica that installs it catches up from the Replication WAL, sent no other; and
/// the next cut goes past it (RS5, thoth-ng-5eyq.26.4). Fails where the cut asks no transfer.
#[test]
fn a_cut_by_bytes_goes_no_further_than_a_shard_snapshot_in_transfer() {
    const MIB: u64 = 1 << 20;
    run(async {
        let mut setup = Setup::paused(72);
        setup.segment_bytes = 2 * MIB;
        let (mut g, p, _) = purged_group(setup).await;
        g.net.plan_transfers([Transfer::Held(1)]);
        start_adding(&mut g, p, 4).await;
        until_held(&g).await;
        write_large(&g, p, "held", 24).await;
        cut(&g, p, 0).await;
        let purged = g.metrics(p).purged.map(|l| l.index);
        let held = g.replica(p).log_bytes();
        g.net.release();
        g.wait_all_applied(p).await;
        let sent = g.net.captured.lock().unwrap()[0].entry.map(|e| e.index);
        assert!(purged <= sent, "purged through {purged:?}, sent {sent:?}");
        assert!(held > 24 * MIB, "{held} bytes held");
        assert_eq!(g.net.sent.load(Ordering::SeqCst), 1, "one transfer");
        assert_eq!(records(&g.shard(4)), records(&g.shard(p)));
        let through = cut(&g, p, 0).await;
        assert!(through > sent, "{through:?}, sent {sent:?}");
        assert!(g.replica(p).log_bytes() < 11 * MIB);
    });
}

/// A Shard snapshot in transfer is given up once its Replica's Replication WAL could be cut to its
/// share without it, and not before: its sender is told, and the cut purges past it, where the log
/// would grow for as long as the transfer lasts. The next is of a later entry, and its Replica
/// catches up after it from the log (RS5, thoth-ng-5eyq.26.4). Fails with it kept: over 24 MiB held.
#[test]
fn a_shard_snapshot_in_transfer_is_given_up_once_it_keeps_its_log_over_its_share() {
    const MIB: u64 = 1 << 20;
    run(async {
        let mut setup = Setup::paused(74);
        setup.segment_bytes = 2 * MIB;
        let (mut g, p, _) = purged_group(setup).await;
        g.net.plan_transfers([Transfer::Held(1)]);
        start_adding(&mut g, p, 4).await;
        until_held(&g).await;
        write_large(&g, p, "held", 12).await;
        // Within a share of 16 MiB, whatever it held before the snapshot; and the last 8 MiB are
        // no share's.
        g.replica(p).give_up_transfers(16 * MIB, u64::MAX);
        tokio::time::sleep(Duration::from_secs(1)).await;
        assert!(g.net.refused.lock().unwrap().is_empty(), "given up early");
        write_large(&g, p, "more", 12).await;
        g.replica(p).give_up_transfers(16 * MIB, u64::MAX);
        cut(&g, p, 16 * MIB).await.expect("nothing holds it");
        let left = g.replica(p).log_bytes();
        assert!(left <= 16 * MIB, "{left} bytes held");
        g.wait_all_applied(p).await;
        let refused = g.net.refused.lock().unwrap().clone();
        assert!(refused.len() == 1 && refused[0].contains("given up"));
        assert_eq!(g.net.sent.load(Ordering::SeqCst), 1, "the next, whole");
        let sent = g.net.captured.lock().unwrap().last().unwrap().entry;
        let purged = g.metrics(p).purged.map(|l| l.index);
        assert!(purged <= sent.map(|e| e.index), "{purged:?}, {sent:?}");
        assert_eq!(records(&g.shard(4)), records(&g.shard(p)));
    });
}

/// What its Node slows writes by, while a Shard snapshot is in transfer: to which Replica it goes, of
/// which entry, its files' bytes, and what the log holds since, each write counted; and none once
/// the Primary Replica's role is gone, its transfer with it (thoth-ng-5eyq.26.4).
#[test]
fn a_transfer_under_way_is_told_with_what_the_log_holds_since_until_the_role_goes() {
    run(async {
        let (mut g, p, _) = purged_group(Setup::paused(75)).await;
        // A Pack sealed, for the Shard to have files.
        g.maintain(p, Duration::from_secs(60));
        g.net.plan_transfers([Transfer::Held(1)]);
        let before = g.replica(p).written().0;
        assert!(g.replica(p).sending().is_empty());
        start_adding(&mut g, p, 4).await;
        until_held(&g).await;
        write_large(&g, p, "held", 4).await;
        let [sent] = g.replica(p).sending()[..] else {
            panic!("one transfer");
        };
        // Its head alone was answered, which is none of its files.
        assert!(sent.to == 4 && sent.sent > 0 && sent.files > 0, "{sent:?}");
        let (written, since) = (
            g.replica(p).written().0,
            g.replica(p).kept_since(sent.entry),
        );
        for large in [since.bytes, written.bytes - before.bytes] {
            assert!(large > (4 << 20) as f64, "{large}");
        }
        assert!((4.0..8.0).contains(&since.entries), "{since:?}");
        assert!(written.entries - before.entries >= since.entries);
        let to = g.ids().into_iter().find(|&id| id != p && id != 4).unwrap();
        g.transfer(p, to).await;
        tokio::time::sleep(Duration::from_secs(2)).await;
        assert!(g.replica(p).sending().is_empty(), "its transfer goes on");
        g.net.release();
    });
}

/// The Data Replicas of a fresh group of `setup`: the Primary Replica `p`, `d`, stopped after
/// 10 writes while `n` more commit, and `q`, to which the Primary Replica's role then passes, and
/// `d` started again: `q` purged its Replication WAL as a Data Replica, by the retention alone.
async fn handed_over_while_down(setup: Setup, n: usize) -> (Group, [NodeId; 3]) {
    let mut g = Group::start(setup).await;
    let p = g.wait_primary(None).await;
    write_all(&g, p, "op", 10).await;
    g.wait_all_applied(p).await;
    let others: Vec<NodeId> = (g.ids().into_iter()).filter(|&id| id != p).collect();
    let (d, q) = (others[0], others[1]);
    g.stop_member(d).await;
    write_all(&g, p, "past", n).await;
    g.transfer(p, q).await;
    g.start_member(d).await;
    (g, [p, d, q])
}

/// The keys of [`handed_over_while_down`]'s writes, `n` past the first 10.
fn handed_over_keys(n: usize) -> Vec<String> {
    let op = (0..10).map(|i| format!("pk-op-{i}"));
    op.chain((0..n).map(|i| format!("pk-past-{i}"))).collect()
}

/// Waits until Replica `id` serves Replica generation `generation`.
async fn until_serving(g: &Group, id: NodeId, generation: u64) {
    for _ in 0..1_200 {
        if g.generations(id).2 == Some(generation) {
            return;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    let refused = g.net.refused.lock().unwrap().clone();
    panic!(
        "Replica {id} serves {:?} after 120 s; refused: {refused:?}",
        g.generations(id)
    );
}

/// A Data Replica stopped while its group commits past the retention of the Replication WAL,
/// then sent a Shard snapshot by a Primary Replica that purged as a Data Replica, installs it
/// over its state as a new Replica generation (RS7): its selection record names generation 1,
/// it serves from it, and holds the others' Canonical log and reads alike. A reader that took
/// generation 0 before the install reads it whole after, none of the snapshot mixed in; once
/// that reader lets go, generation 0 is gone, its files and its keyspaces, and its Replication
/// WAL, under its Shard directory, is kept. It reopens on generation 1, and writes go on.
#[test]
fn a_data_replica_behind_the_purge_installs_a_shard_snapshot_over_its_state_as_a_new_generation() {
    run(async {
        let mut setup = Setup::paused(10);
        setup.config = purging(16, 16);
        setup.engine.log.seal_age = Duration::from_secs(86_400);
        let n = 100;
        let mut g = Group::start(setup).await;
        let p = g.wait_primary(None).await;
        write_all(&g, p, "op", 10).await;
        g.wait_all_applied(p).await;
        let others: Vec<NodeId> = (g.ids().into_iter()).filter(|&id| id != p).collect();
        let (d, q) = (others[0], others[1]);
        g.stop_member(d).await;
        write_all(&g, p, "past", n).await;
        g.transfer(p, q).await;
        g.net.plan_transfers([Transfer::Held(0)]);
        g.start_member(d).await;
        until_held(&g).await;
        assert!(g.metrics(q).purged.is_some_and(|l| l.index > 20));
        assert_eq!(g.generations(d), (Some(0), BTreeSet::from([0]), Some(0)));
        let keys = handed_over_keys(n);
        // A reader of generation 0, as a search holds its Shard: the first 10 writes alone.
        let reader = g.shard(d);
        let before = reads(&reader, &keys);
        assert!(before[..10].iter().all(Option::is_some));
        assert!(before[10..].iter().all(Option::is_none));
        g.net.release();
        until_serving(&g, d, 1).await;
        let root = g.members[&d].root().to_owned();
        assert_eq!(g.generations(d), (Some(1), BTreeSet::from([0, 1]), Some(1)));
        assert_eq!(
            reads(&reader, &keys),
            before,
            "generation 0 read after the install"
        );
        assert!(root.join("shard/CURRENT").exists() && root.join("shard/gen-1/CURRENT").exists());
        drop(reader);
        assert_eq!(g.generations(d), (Some(1), BTreeSet::from([1]), Some(1)));
        assert!(!root.join("shard/CURRENT").exists(), "generation 0's files");
        let segments = std::fs::read_dir(g.members[&d].wal_dir()).unwrap().count();
        assert!(segments > 0, "its Replication WAL kept");
        assert_eq!(g.net.sent.load(Ordering::SeqCst), 1);
        let on = write_all(&g, q, "on", 5).await;
        g.wait_all_applied(q).await;
        assert_eq!(records(&g.shard(d)), records(&g.shard(q)));
        let all: Vec<String> = keys.iter().cloned().chain(self::keys(&on)).collect();
        assert_eq!(read(&g, d, &all), read(&g, q, &all));
        let [disk_before, peak, after] = g.net.timed.lock().unwrap()[0].disk;
        println!(
            "an install over a Data Replica's state: its Node held {disk_before} bytes before, \
             {peak} at most, {after} once the install was answered (generation 0 held by a \
             reader), {} once let go",
            files_under(&root)
        );
        // Reopened, it follows its selection record.
        g.stop_member(d).await;
        g.start_member(d).await;
        assert_eq!(g.generations(d), (Some(1), BTreeSet::from([1]), Some(1)));
        write_all(&g, q, "reopened", 5).await;
        g.wait_all_applied(q).await;
        assert_eq!(records(&g.shard(d)), records(&g.shard(q)));
    });
}

/// A group of `setup`, a snapshot every 16 entries and the 16 before it kept, whose Data Replica
/// `d` is stopped after 10 writes while 100 more commit, the Primary Replica's role then passing
/// to `q`, which purged meanwhile as a Data Replica; `d` is left stopped, behind the purge. The
/// group, `d`, `q` and every write acknowledged.
async fn behind_the_purge(mut setup: Setup) -> (Group, NodeId, NodeId, Vec<(String, (u64, u64))>) {
    setup.config = purging(16, 16);
    setup.engine.log.seal_age = Duration::from_secs(86_400);
    let mut g = Group::start(setup).await;
    let p = g.wait_primary(None).await;
    let mut acked = write_all(&g, p, "op", 10).await;
    g.wait_all_applied(p).await;
    let others: Vec<NodeId> = (g.ids().into_iter()).filter(|&id| id != p).collect();
    let (d, q) = (others[0], others[1]);
    g.stop_member(d).await;
    acked.extend(write_all(&g, p, "past", 100).await);
    g.transfer(p, q).await;
    assert!(g.metrics(q).purged.is_some_and(|l| l.index > 20));
    (g, d, q, acked)
}

/// A Data Replica that installed a Shard snapshot over its state serves Replica generation 1,
/// and as the Primary Replica sends a Shard snapshot from it, read from that generation's own
/// directory: a Search-only Replica added behind its purge installs it and reads alike.
#[test]
fn a_replica_serving_a_later_generation_sends_a_shard_snapshot_from_it() {
    run(async {
        let (mut g, d, q, acked) = behind_the_purge(Setup::paused(14)).await;
        g.start_member(d).await;
        until_serving(&g, d, 1).await;
        g.transfer(q, d).await;
        let more = write_all(&g, d, "more", 20).await;
        g.wait_all_applied(d).await;
        // Its active log sealed into a Pack, a file of generation 1's that the snapshot names.
        g.maintain(d, Duration::from_secs(2 * 86_400));
        assert!(!g.shard(d).search_view().manifest().packs.is_empty());
        let last = g.metrics(d).last_log_index.unwrap();
        g.purge(last).await;
        g.add_search_only(d, 4).await;
        g.wait_all_applied(d).await;
        assert_eq!(g.generations(4), (Some(1), BTreeSet::from([1]), Some(1)));
        assert_eq!(records(&g.shard(4)), records(&g.shard(d)));
        let all: Vec<_> = acked.iter().chain(&more).cloned().collect();
        assert_eq!(read(&g, 4, &keys(&all)), read(&g, d, &keys(&all)));
    });
}

/// A Data Replica behind the purge, cut off power at each step of an install over its state
/// ([`INSTALL_STEPS`]), reopens on exactly one Replica generation, the one its selection record
/// names, which it serves (RS7): generation 0 before the record is durable, which is then sent a
/// Shard snapshot again, generation 1 after. Either way it ends on generation 1 alone, holding
/// every acknowledged write, record for record with the Primary Replica, reading alike.
#[test]
fn a_data_replica_cut_off_power_at_each_step_of_an_install_over_its_state_reopens_on_one_generation(
) {
    for (i, step) in INSTALL_STEPS.into_iter().enumerate() {
        run(async {
            let setup = Setup {
                power: true,
                ..Setup::paused(30 + i as u64)
            };
            let (mut g, d, q, acked) = behind_the_purge(setup).await;
            let held = if step == "transfer" { 2 } else { 0 };
            g.net.plan_transfers([Transfer::Held(held)]);
            g.start_member(d).await;
            until_held(&g).await;
            let power = Arc::clone(g.members[&d].power.as_ref().unwrap());
            let root = g.members[&d].root().to_owned();
            if step != "transfer" {
                power.arm_crash_point(step);
                g.net.release();
                while !power.crashed() {
                    tokio::time::sleep(Duration::from_millis(100)).await;
                }
            }
            let at_the_cut = files_under(&root);
            g.power_cut(d, false).await.unwrap();
            // A transfer held goes on to a Replica started since, and is refused.
            g.net.release();
            let (selected, held, serving) = g.generations(d);
            println!("cut at {step}: {at_the_cut} bytes of files, reopened on {serving:?}");
            assert!(selected.is_some(), "{step}");
            assert_eq!(held, BTreeSet::from_iter(selected), "{step}");
            assert_eq!(serving, selected, "{step}");
            // Selected: its Applied position the snapshot's entry, past its Replication WAL's last
            // where the cut came before the purge, which openraft takes.
            let durable = ["selection.dir_synced", "install.published"].contains(&step)
                || step == "generation.keyspaces_removed";
            if durable {
                assert_eq!(selected, Some(1), "{step}");
            }
            until_serving(&g, d, 1).await;
            g.wait_all_applied(q).await;
            let (selected, held, serving) = g.generations(d);
            assert_eq!(
                (selected, held, serving),
                (Some(1), BTreeSet::from([1]), Some(1))
            );
            assert_eq!(records(&g.shard(d)), records(&g.shard(q)), "{step}");
            assert_eq!(
                read(&g, d, &keys(&acked)),
                read(&g, q, &keys(&acked)),
                "{step}"
            );
        });
    }
}

/// A Data Replica cut off power inside an install's import, then again inside its reopen's
/// removal of the generation imported (`Placement::clean`), its keyspaces gone and its files
/// left: it reopens on generation 0 alone, and installs the Shard snapshot sent again (RS7).
#[test]
fn a_data_replica_cut_off_power_again_inside_its_reopen_s_removal_of_an_import_reopens_on_one_generation(
) {
    run(async {
        let setup = Setup {
            power: true,
            ..Setup::paused(45)
        };
        let (mut g, d, q, acked) = behind_the_purge(setup).await;
        g.net.plan_transfers([Transfer::Held(0)]);
        g.start_member(d).await;
        until_held(&g).await;
        let power = Arc::clone(g.members[&d].power.as_ref().unwrap());
        power.arm_crash_point("import.files_synced");
        g.net.release();
        while !power.crashed() {
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
        g.arm_at_reopen(d, "generation.keyspaces_removed");
        let reopened = g.power_cut(d, false).await;
        assert!(
            reopened.is_err(),
            "its reopen's removal of the import not cut"
        );
        g.net.release();
        g.power_cut(d, false).await.unwrap();
        assert_eq!(g.generations(d), (Some(0), BTreeSet::from([0]), Some(0)));
        until_serving(&g, d, 1).await;
        g.wait_all_applied(q).await;
        assert_eq!(g.generations(d), (Some(1), BTreeSet::from([1]), Some(1)));
        assert_eq!(records(&g.shard(d)), records(&g.shard(q)));
        assert_eq!(read(&g, d, &keys(&acked)), read(&g, q, &keys(&acked)));
    });
}

/// A Replica cut off power at each step of its durable selection record's first write, at its
/// first start, before its Raft starts: it voted for nothing yet, so it reopens as one that never
/// ran here, its Replication WAL holding the segment made before the record, writes the record
/// again, and its group forms and commits through it, on generation 0 (RS7).
#[test]
fn a_replica_cut_off_power_at_its_selection_record_s_first_write_starts_again_as_one_that_never_ran(
) {
    for (i, step) in FIRST_SELECTION_STEPS.into_iter().enumerate() {
        run(async {
            let setup = Setup {
                power: true,
                ..Setup::paused(50 + i as u64)
            };
            let net = Net::new(setup.seed);
            let mut g = Group::open(setup, net, 0, None);
            let power = Arc::clone(g.members[&1].power.as_ref().unwrap());
            power.arm_crash_point(step);
            assert!(g.try_start_member(1).await.is_err(), "{step} not reached");
            g.power_cut(1, false).await.unwrap();
            for id in [2, 3] {
                g.start_member(id).await;
            }
            g.initialize().await;
            let p = g.wait_primary(None).await;
            let acked = write_all(&g, p, "first", 10).await;
            g.wait_all_applied(1).await;
            assert_eq!(
                read(&g, 1, &keys(&acked)),
                read(&g, p, &keys(&acked)),
                "{step}"
            );
            assert_eq!(g.generations(1), (Some(0), BTreeSet::from([0]), Some(0)));
        });
    }
}

/// Data Replica `d`, started behind the purge, its transfers refused at the transport for `why`:
/// two of them, while it serves the generation its selection record names, 0, alone, its Raft
/// running; once `cleared` lifts the cause, the Shard snapshot sent again installs, and `d` ends
/// on that generation alone, record for record with `q`, reading every write in `acked` alike.
async fn refused_until_cleared(
    g: &mut Group,
    (d, q): (NodeId, NodeId),
    acked: &[(String, (u64, u64))],
    why: &str,
    cleared: impl FnOnce(&Group),
) {
    g.start_member(d).await;
    for _ in 0..600 {
        if g.net.refused.lock().unwrap().len() >= 2 {
            break;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    let refused = g.net.refused.lock().unwrap().clone();
    assert!(refused.len() >= 2, "{refused:?}");
    assert!(refused.iter().all(|r| r.contains(why)), "{refused:?}");
    assert_eq!(g.generations(d), (Some(0), BTreeSet::from([0]), Some(0)));
    assert!(g.metrics(d).running_state.is_ok(), "its Raft stopped");
    cleared(g);
    for _ in 0..1_200 {
        if g.generations(d).2 > Some(0) {
            break;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    let (selected, held, serving) = g.generations(d);
    assert!(serving > Some(0), "{:?}", g.net.refused.lock().unwrap());
    assert_eq!((selected, held), (serving, BTreeSet::from_iter(serving)));
    g.wait_all_applied(q).await;
    assert_eq!(records(&g.shard(d)), records(&g.shard(q)));
    assert_eq!(read(g, d, &keys(acked)), read(g, q, &keys(acked)));
}

/// A Data Replica behind the purge whose disk has no room for its import's files: each transfer is
/// refused at the transport, again and again, while the Replica serves the generation its
/// selection record names, 0, alone, its Raft running; once room returns, the Shard snapshot sent
/// again installs.
#[test]
fn a_data_replica_out_of_space_to_import_a_shard_snapshot_keeps_its_generation_and_installs_once_room_returns(
) {
    let import: Full = |p| {
        let p = p.to_string_lossy();
        p.contains("/gen-") && p.contains("/docs/")
    };
    run(async {
        let (mut g, d, q, acked) = behind_the_purge(Setup::paused(13)).await;
        *g.members[&d].engine_fs.full.lock().unwrap() = Some(import);
        let cleared = |g: &Group| *g.members[&d].engine_fs.full.lock().unwrap() = None;
        refused_until_cleared(&mut g, (d, q), &acked, "os error 28", cleared).await;
    });
}

/// A Data Replica behind the purge whose disk has too little free for a transfer to be imported,
/// beside a margin: each transfer is refused at the transport at its first record, before it
/// writes there, so a near-full disk defers the install rather than fill, the Replica serving
/// generation 0 alone, its Raft running; once there is room, it installs.
#[test]
fn a_data_replica_short_of_room_to_import_a_shard_snapshot_refuses_it_before_writing_and_installs_once_there_is_room(
) {
    let import: Full = |p| p.ends_with("shard");
    run(async {
        let (mut g, d, q, acked) = behind_the_purge(Setup::paused(16)).await;
        *g.members[&d].engine_fs.available.lock().unwrap() = Some((import, 1 << 20));
        let room = |g: &Group| {
            assert_eq!(g.net.records.load(Ordering::SeqCst), 0, "a record taken");
            *g.members[&d].engine_fs.available.lock().unwrap() = None;
        };
        let why = "refused until there is room";
        refused_until_cleared(&mut g, (d, q), &acked, why, room).await;
    });
}

/// A Data Replica installing a Shard snapshot over its state holds, at the most, the snapshot's
/// bytes once beside the generation it serves: each record is imported as it comes, none of the
/// transfer kept apart (RS7).
#[test]
fn an_install_holds_the_shard_once_beside_the_generation_served() {
    run(async {
        let mut setup = Setup::paused(19);
        setup.config = purging(16, 16);
        let mut g = Group::start(setup).await;
        let p = g.wait_primary(None).await;
        let others: Vec<NodeId> = (g.ids().into_iter()).filter(|&id| id != p).collect();
        let (d, q) = (others[0], others[1]);
        write_all(&g, p, "op", 5).await;
        g.wait_all_applied(p).await;
        g.stop_member(d).await;
        for i in 0..40 {
            let put = incompressible(&format!("pk-big-{i}"), 256 << 10, i);
            let written = g
                .replica(p)
                .write(format!("big-{i}").into(), vec![put], INGEST_WAIT);
            written.await.unwrap();
        }
        g.transfer(p, q).await;
        g.maintain(q, Duration::from_secs(2 * 86_400));
        g.start_member(d).await;
        until_serving(&g, d, 1).await;
        let timed = g.net.timed.lock().unwrap()[0];
        let [before, peak, _] = timed.disk;
        assert!(timed.bytes > 10 << 20, "{timed:?}");
        assert!(peak - before < timed.bytes + timed.bytes / 4, "{timed:?}");
    });
}

/// A transfer given up, in the middle of a directory's entries then in the middle of a file,
/// leaves nothing of its import on the receiver: neither its Replica generation's directory nor,
/// in its Engine's database, a file of the generation's keyspaces, those of a bulk load given up
/// included; the Replica serves generation 0, and the next transfer installs (RS6, RS7).
#[test]
fn a_transfer_given_up_leaves_nothing_of_its_import_on_disk_or_in_the_engine_s_database() {
    run(async {
        let (mut g, d, q, _) = behind_the_purge(Setup::paused(20)).await;
        g.maintain(q, Duration::from_secs(2 * 86_400));
        g.net.set(q, d, Link::Cut);
        g.start_member(d).await;
        let snapshot = g.replica(q).raft().get_snapshot().await.unwrap().unwrap();
        let sent = snapshot.snapshot.records().unwrap();
        let sent: Vec<_> = sent.map(|r| r.unwrap()).collect();
        let keyspaces = g.members[&d].root().join("directories/keyspaces");
        let held = || -> BTreeSet<_> {
            let held = std::fs::read_dir(&keyspaces).unwrap();
            held.map(|e| e.unwrap().path()).collect()
        };
        let (before, root) = (held(), g.members[&d].root().join("shard"));
        for (generation, kind) in [(1, 2), (2, 4)] {
            let through = sent.iter().position(|r| parts(r).0 == kind).unwrap();
            let mut receiver = g.replica(d).receive_snapshot();
            for r in &sent[..=through] {
                receiver.receive(r).unwrap();
            }
            let imported = root.join(format!("gen-{generation}"));
            assert!(imported.join("IMPORTING").exists());
            let during = held();
            let loaded = during.difference(&before);
            let tables = loaded.map(|k| std::fs::read_dir(k.join("tables")).unwrap().count());
            let tables: Vec<_> = tables.collect();
            assert_eq!(tables.len(), 3, "the import's keyspaces");
            assert!(tables.iter().any(|n| *n > 0), "no table begun");
            drop(receiver);
            assert!(!imported.exists(), "its directory");
            assert_eq!(held(), before, "a keyspace's files left");
            assert_eq!(g.generations(d), (Some(0), BTreeSet::from([0]), Some(0)));
        }
        g.net.heal();
        until_serving(&g, d, 3).await;
        g.wait_all_applied(q).await;
        assert_eq!(records(&g.shard(d)), records(&g.shard(q)));
    });
}

/// A Data Replica behind the purge whose Node cannot make its handles over the generation a
/// Shard snapshot imported refuses the transfer at the transport, before the generation is
/// selected: generation 0 alone, selected and served, its Raft running; once its Node can, the
/// install selects the generation, and only then puts the handles in place, which cannot fail.
#[test]
fn a_data_replica_whose_node_cannot_make_its_handles_over_an_import_refuses_the_transfer_before_selecting_it(
) {
    run(async {
        let refusing = Arc::new(AtomicBool::new(true));
        let record: Arc<Mutex<Option<std::path::PathBuf>>> = Arc::default();
        // Each handle made and put in place: its generation, and the one the record names then.
        let made: Arc<Mutex<Vec<(u64, u64)>>> = Arc::default();
        let put: Arc<Mutex<Vec<(u64, u64)>>> = Arc::default();
        let selected = {
            let record = Arc::clone(&record);
            move || {
                let record = record.lock().unwrap().clone().expect("the record's path");
                let bytes = std::fs::read(record).unwrap();
                u64::from_le_bytes(bytes[..8].try_into().unwrap())
            }
        };
        let published: group::Published = {
            let (refusing, made, put) =
                (Arc::clone(&refusing), Arc::clone(&made), Arc::clone(&put));
            Arc::new(
                move |shard: &Arc<Shard>| -> std::io::Result<group::Publish> {
                    if refusing.load(Ordering::SeqCst) {
                        return Err(std::io::Error::other("no handles in this test"));
                    }
                    let generation = shard.generation();
                    made.lock().unwrap().push((generation, selected()));
                    let (put, selected) = (Arc::clone(&put), selected.clone());
                    Ok(Box::new(move || {
                        put.lock().unwrap().push((generation, selected()))
                    }))
                },
            )
        };
        let setup = Setup {
            published: Some(published),
            ..Setup::paused(17)
        };
        let (mut g, d, q, acked) = behind_the_purge(setup).await;
        *record.lock().unwrap() = Some(g.members[&d].root().join("replicas").join("shard"));
        let cleared = |_: &Group| refusing.store(false, Ordering::SeqCst);
        let why = "no handles in this test";
        refused_until_cleared(&mut g, (d, q), &acked, why, cleared).await;
        let generation = g.generations(d).2.unwrap();
        assert_eq!(*made.lock().unwrap(), [(generation, 0)]);
        assert_eq!(*put.lock().unwrap(), [(generation, generation)]);
    });
}

/// A Data Replica stopped while 2,100 entries commit, past the 1,000 a retention of 1,000
/// entries keeps once a snapshot is built near entry 2,000, catches up from the Replication WAL of
/// a Primary Replica that purged it as a Data Replica meanwhile, which keeps 100,000 entries
/// before each snapshot (`group::config`): it is sent no Shard snapshot (RS5).
#[test]
fn a_data_replica_down_for_2100_entries_catches_up_from_the_replication_wal() {
    run(async {
        let setup = unsealed(Setup::paused(11));
        let (g, [_, d, q]) = handed_over_while_down(setup, 2_100).await;
        let snapshot = g.metrics(q).snapshot;
        assert!(snapshot.is_some_and(|s| s.index >= 1_900), "{snapshot:?}");
        g.wait_all_applied(q).await;
        assert_eq!(
            g.net.tries.load(Ordering::SeqCst),
            0,
            "a Shard snapshot sent"
        );
        assert_eq!(g.generations(d), (Some(0), BTreeSet::from([0]), Some(0)));
        assert_eq!(records(&g.shard(d)), records(&g.shard(q)));
    });
}

/// A record as a transfer sends it: `len | CRC32C | kind | payload` (`snapshot::record`).
fn record(kind: u8, payload: &[u8]) -> Vec<u8> {
    let len = 1 + payload.len() as u32;
    let body = [&[kind], payload].concat();
    let crc = crc32c::crc32c_append(crc32c::crc32c(&len.to_le_bytes()), &body);
    [&len.to_le_bytes()[..], &crc.to_le_bytes(), &body].concat()
}

/// The kind and payload of a record.
fn parts(r: &[u8]) -> (u8, &[u8]) {
    (r[8], &r[9..])
}

/// Feeds `records` to Replica `id`, which gives them up then; why it refused one. END, taken, says
/// the transfer came whole: what is left is the import's end (`Receiver::finish`). Either way the
/// Replica holds the one generation it did.
fn refused(g: &Group, id: NodeId, records: &[Vec<u8>]) -> Option<String> {
    let mut receiver = g.replica(id).receive_snapshot();
    let refused = records.iter().find_map(|r| receiver.receive(r).err());
    drop(receiver);
    assert_eq!(g.generations(id), (Some(0), BTreeSet::from([0]), Some(0)));
    refused.map(|e| e.to_string())
}

/// A transfer whose records are each whole and checksummed but whose head or files are not the
/// Manifest's is refused as it comes, before anything installs: a head whose last Seq is not
/// its Replication checkpoint's; a Pack's log or its block directory of another length than the
/// Manifest records, or of other bytes; a file the Manifest does not name; and a file it names
/// never sent (RS6).
#[test]
fn a_transfer_whose_head_or_files_are_not_its_manifest_s_is_refused_as_it_comes() {
    run(async {
        let g = Group::start(Setup::paused(12)).await;
        let p = g.wait_primary(None).await;
        write_all(&g, p, "op", 5).await;
        g.wait_all_applied(p).await;
        g.set_skew(p, g.skew(p) + 10_000);
        g.shard(p).settle_seals().unwrap();
        assert!(!g.shard(p).packs().is_empty(), "a Pack sealed");
        let raft = g.replica(p).raft();
        let snapshot = raft.get_snapshot().await.unwrap().unwrap();
        let whole: Vec<Vec<u8>> = (snapshot.snapshot.records().unwrap())
            .map(|r| r.unwrap())
            .collect();
        let d = g.ids().into_iter().find(|id| *id != p).unwrap();
        let refused = |records: &[Vec<u8>]| refused(&g, d, records);
        assert_eq!(refused(&whole), None);
        let (file, end) = (3, 6);
        let at = |what: &str| {
            let is = |r: &Vec<u8>| parts(r).0 == file && parts(r).1[8..].ends_with(what.as_bytes());
            whole.iter().position(is).unwrap()
        };

        // A head whose last Seq is one past its Replication checkpoint's.
        let mut head: ciborium::Value = ciborium::from_reader(parts(&whole[0]).1).unwrap();
        for (k, v) in head.as_map_mut().unwrap() {
            if k.as_text() == Some("through") {
                let through = u64::try_from(v.as_integer().unwrap()).unwrap();
                *v = ciborium::Value::Integer((through + 1).into());
            }
        }
        let mut bytes = Vec::new();
        ciborium::into_writer(&head, &mut bytes).unwrap();
        let forged = [vec![record(1, &bytes)], whole[1..].to_vec()].concat();
        let why = refused(&forged).expect("refused");
        assert!(
            why.contains("whose Manifest holds the Replication checkpoint"),
            "{why}"
        );

        // A Pack's log, then its block directory, a byte short, its FILE record and its last DATA
        // record saying so; then each at its length, a byte changed.
        let last_of = |f: usize| (f + 1..).find(|&i| parts(&whole[i + 1]).0 != 4).unwrap();
        for f in [at(".pack"), at(".dir")] {
            let mut forged = whole.clone();
            let len = u64::from_le_bytes(parts(&whole[f]).1[..8].try_into().unwrap());
            let path = &parts(&whole[f]).1[8..];
            forged[f] = record(file, &[&(len - 1).to_le_bytes()[..], path].concat());
            let last = last_of(f);
            let mut data = parts(&whole[last]).1.to_vec();
            forged[last] = record(4, &data[..data.len() - 1]);
            let why = refused(&forged).expect("refused");
            assert!(why.contains("bytes, where the Manifest records"), "{why}");
            let mut forged = whole.clone();
            *data.last_mut().unwrap() ^= 1;
            forged[last] = record(4, &data);
            let why = refused(&forged).expect("refused");
            assert!(why.contains(str::from_utf8(path).unwrap()), "{why}");
            assert!(why.contains("its bytes sum to CRC32C"), "{why}");
        }
        let pack = at(".pack");
        let len = u64::from_le_bytes(parts(&whole[pack]).1[..8].try_into().unwrap());
        let path = &parts(&whole[pack]).1[8..];

        // A file the Manifest does not name.
        let mut forged = whole.clone();
        let renamed = String::from_utf8(path.to_vec())
            .unwrap()
            .replace(".pack", ".pick");
        let payload = [&len.to_le_bytes()[..], renamed.as_bytes()].concat();
        forged[pack] = record(file, &payload);
        let why = refused(&forged).expect("refused");
        assert!(why.contains("the Manifest does not name"), "{why}");

        // A file the Manifest names never sent, END counting the records sent.
        let dir = at(".dir");
        let next = (dir + 1..).find(|&i| parts(&whole[i]).0 != 4).unwrap();
        let mut forged = [&whole[..dir], &whole[next..]].concat();
        let n = forged.len() as u64 - 1;
        *forged.last_mut().unwrap() = record(end, &n.to_le_bytes());
        let why = refused(&forged).expect("refused");
        assert!(why.contains("never came"), "{why}");
    });
}

/// A file changed on the sender's disk since it was written fails each transfer there, as it is
/// read, named with its Shard, again and again, nothing installed; once the file is as it was
/// written, the Shard snapshot sent again installs (RS6). Checked on the receiver alone, the
/// sender, whose disk damaged it, would not know which.
#[test]
fn a_file_changed_on_the_sender_s_disk_is_named_there_and_installs_once_put_right() {
    run(async {
        let (mut g, d, q, acked) = behind_the_purge(Setup::paused(18)).await;
        g.maintain(q, Duration::from_secs(2 * 86_400));
        let dir = g.members[&q].root().join("shard/docs/segments");
        let names = std::fs::read_dir(&dir).unwrap().map(|e| e.unwrap().path());
        let is_dir = |p: &std::path::PathBuf| p.extension().is_some_and(|e| e == "dir");
        let file = names
            .filter(is_dir)
            .max()
            .expect("a Pack's block directory");
        let written = std::fs::read(&file).unwrap();
        let mut changed = written.clone();
        changed[70] ^= 1;
        std::fs::write(&file, &changed).unwrap();
        let name = file.file_name().unwrap().to_str().unwrap().to_owned();
        let shard = g.shard(q).pin().manifest().shard_id;
        let why = format!("{shard}, read on its sender: docs/segments/{name}: its bytes sum to");
        let put_right = |_: &Group| std::fs::write(&file, &written).unwrap();
        refused_until_cleared(&mut g, (d, q), &acked, &why, put_right).await;
    });
}

/// A Shard snapshot dropped on the runtime returns at once: the release of its retention pin,
/// which publishes a manifest and syncs it, runs on a blocking thread, so a disk slow to sync
/// holds no thread of the runtime; the pin goes once the sync passes.
#[test]
fn a_shard_snapshot_dropped_on_the_runtime_releases_its_pin_off_it() {
    within(Duration::from_secs(120), || {
        run_threaded(async {
            let g = Group::start(Setup::threaded(13)).await;
            let p = g.wait_primary(None).await;
            write_all(&g, p, "op", 5).await;
            g.wait_all_applied(p).await;
            let snapshot = g.replica(p).raft().get_snapshot().await.unwrap().unwrap();
            assert_eq!(snapshot_pins(&g, p).len(), 1);
            let held = hold(&g.members[&p].engine_fs.syncs);
            let dropping = std::time::Instant::now();
            drop(snapshot);
            let took = dropping.elapsed();
            assert_eq!(snapshot_pins(&g, p).len(), 1, "released with its sync held");
            drop(held);
            for _ in 0..500 {
                if snapshot_pins(&g, p).is_empty() {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
            assert_eq!(snapshot_pins(&g, p), Vec::<String>::new());
            assert!(took < Duration::from_millis(500), "the drop took {took:?}");
        })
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
        compact_all(&g.shard(p), &g.setup.engine);
        g.shard(p).gc().unwrap();
        assert_eq!(g.shard(p).packs().len(), 1, "the two Packs merged");
        assert_eq!(packs(&g), 3, "the merged Packs' files kept");
        let other = g.ids().into_iter().find(|id| *id != p).unwrap();
        let mut receiver = g.replica(other).receive_snapshot();
        // Taken whole, END last.
        for record in snapshot.snapshot.records().unwrap() {
            receiver.receive(&record.unwrap()).unwrap();
        }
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
        assert_eq!(records(&g.shard(4)), records(&g.shard(next)));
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
        let root = g.members[&5].root().join("shard/gen-1");
        assert!(thoth_engine::log::importing(&*power.recover(), &root).unwrap());
        g.power_cut(5, false).await.unwrap();
        assert!(
            g.replica(5).shard().is_none(),
            "a Shard from an import cut short"
        );
        g.wait_all_applied(next).await;
        assert_eq!(records(&g.shard(5)), records(&g.shard(next)));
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
        assert_eq!(records(&g.shard(4)), records(&g.shard(p)));
        let all: Vec<_> = acked.iter().chain(&after).cloned().collect();
        assert_eq!(read(&g, 4, &keys(&all)), read(&g, p, &keys(&all)));
    });
}

/// With a snapshot every 16 entries and the 16 before it kept, and an Engine that never seals
/// in the run, each Replica's Replication WAL holds a bounded number of entries and segments
/// under continuous writes: a snapshot build publishes the live Replication checkpoint, without
/// a Pack, and the purge follows it, never past the durable one (RS5), even asked for through
/// the last entry, as openraft asks before it installs a Shard snapshot.
#[test]
fn the_replication_wal_stays_bounded_under_continuous_writes_however_rarely_the_engine_seals() {
    run(async {
        const EVERY: u64 = 16;
        let mut setup = Setup::paused(5);
        setup.config = purging(EVERY, EVERY);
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
                let wal_dir = g.members[&id].wal_dir();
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
        // A purge asked for through the last entry, past the durable Replication checkpoint,
        // reaches no further than it (`LogStore::hold_purge_to`).
        let mut wal = g.members[&1].wal.clone().unwrap();
        let (mut last, mut durable) = (None, None);
        for i in 0..3 {
            g.write(p, &format!("op-last-{i}"), "v").await.unwrap();
            g.wait_all_applied(p).await;
            last = wal.get_log_state().await.unwrap().last_log_id;
            durable = g.shard(1).durable_checkpoint().and_then(|c| c.entry);
            if durable.map(|e| e.index) < last.map(|l| l.index) {
                break;
            }
        }
        assert!(
            durable.map(|e| e.index) < last.map(|l| l.index),
            "{durable:?}"
        );
        wal.purge(last.unwrap()).await.unwrap();
        let purged = wal.get_log_state().await.unwrap().last_purged_log_id;
        assert_eq!(purged.map(|p| p.index), durable.map(|e| e.index));
    });
}

/// A Data Replica and a Search-only Replica stopped, cut off or their answers lost, while their
/// group commits 6,000 entries under a tenth of the production cadence and retention, hold back
/// no purge of their Primary Replica's Replication WAL (RS5) but until the messages under way to
/// them fail: it holds 4,000 entries at most, some 3 s of these writes past the retention, and
/// the retention alone at the end, while each lacks more than those 4,000. Back, each installs a
/// Shard snapshot and holds the Primary Replica's Canonical log.
#[test]
fn a_replica_gone_holds_back_no_purge_of_its_primary_replica() {
    const EVERY: u64 = 100;
    const KEEP: u64 = 1_000;
    const MOST: u64 = 4_000;
    for gone in [None, Some(Link::Cut), Some(Link::Deaf)] {
        run(async {
            let mut setup = unsealed(Setup::paused(35));
            setup.config = purging(EVERY, KEEP);
            let mut g = Group::start(setup).await;
            let p = g.wait_primary(None).await;
            write_all(&g, p, "before", 10).await;
            g.add_search_only(p, 4).await;
            g.wait_all_applied(p).await;
            let away = [if p == 1 { 2 } else { 1 }, 4];
            for id in away {
                match gone {
                    None => g.stop_member(id).await,
                    Some(link) => {
                        for other in g.ids() {
                            g.net.set(id, other, link);
                            g.net.set(other, id, link);
                        }
                    }
                }
            }
            let mut wal = g.members[&p].wal.clone().unwrap();
            let (mut held, mut most, mut last) = (0, 0, 0);
            for i in 0..6_000 {
                g.write(p, &format!("op-{i}"), "v").await.unwrap();
                let state = wal.get_log_state().await.unwrap();
                last = state.last_log_id.map_or(0, |l| l.index);
                held = last - state.last_purged_log_id.map_or(0, |l| l.index);
                most = most.max(held);
            }
            let replication = g.metrics(p).replication.unwrap();
            for id in away {
                let matched = replication[&id].map_or(0, |l| l.index);
                assert!(
                    last - matched > MOST,
                    "{gone:?}: Replica {id} holds entry {matched} of {last}: not behind enough"
                );
            }
            assert!(most <= MOST, "{gone:?}: {most} entries held");
            assert!(held <= KEEP + 2 * EVERY, "{gone:?}: {held} held at the end");
            g.net.heal();
            if gone.is_none() {
                for id in away {
                    g.start_member(id).await;
                }
            }
            g.wait_all_applied(p).await;
            for id in away {
                assert!(g.generations(id).2 >= Some(1), "{gone:?}: Replica {id}");
                assert_eq!(records(&g.shard(id)), records(&g.shard(p)));
            }
        });
    }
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

/// A Data Replica holding a Shard of 100 MB, stopped while 100 small writes commit and its group
/// purges past it, installs a Shard snapshot over its state: the bytes of the files its Node holds
/// (`files_under`: its Shard's directories, every Replica generation's, and its Replication WAL,
/// not its Engine's database) before the transfer, at a power cut inside
/// the import once its files are synced, at their most during the install that follows, once it
/// is answered, and once the generation switched from is gone: `cargo test --release -p
/// thoth-replication --test snapshot -- --ignored --nocapture measure`.
#[test]
#[ignore = "a measure, not a check"]
fn measure_the_disk_an_install_over_a_data_replica_s_state_holds() {
    const BATCH: usize = 1 << 20;
    run(async {
        let mut setup = Setup {
            power: true,
            ..Setup::paused(41)
        };
        setup.config = purging(16, 16);
        setup.engine.log.seal_age = Duration::from_secs(86_400);
        let mut g = Group::start(setup).await;
        let p = g.wait_primary(None).await;
        let write = |g: &Group, from: usize, to: usize| {
            let primary = Arc::clone(g.members[&p].replica.as_ref().unwrap());
            async move {
                for i in from..to {
                    let put = incompressible(&format!("pk-big-{i}"), BATCH, i as u64);
                    let op = format!("big-{i}").into();
                    primary.write(op, vec![put], INGEST_WAIT).await.unwrap();
                }
            }
        };
        write(&g, 0, 100).await;
        g.wait_all_applied(p).await;
        let others: Vec<NodeId> = (g.ids().into_iter()).filter(|&id| id != p).collect();
        let (d, q) = (others[0], others[1]);
        g.stop_member(d).await;
        write_all(&g, p, "past", 100).await;
        g.transfer(p, q).await;
        assert!(g.metrics(q).purged.is_some_and(|l| l.index > 110));
        let root = g.members[&d].root().to_owned();
        let before = files_under(&root);
        g.net.plan_transfers([Transfer::Held(0)]);
        g.start_member(d).await;
        until_held(&g).await;
        let power = Arc::clone(g.members[&d].power.as_ref().unwrap());
        power.arm_crash_point("import.files_synced");
        g.net.release();
        while !power.crashed() {
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
        let at_the_cut = files_under(&root);
        g.power_cut(d, false).await.unwrap();
        let reopened = files_under(&root);
        until_serving(&g, d, 1).await;
        g.wait_all_applied(q).await;
        let [_, peak, answered] = g.net.timed.lock().unwrap()[0].disk;
        let mb = |b: u64| b as f64 / 1e6;
        println!(
            "an install over a Data Replica's state, its Node's files: {:.0} MB before (generation \
             0, 100 MB written, and its Replication WAL); {:.0} MB at a power cut inside the \
             import, its files synced (generation 0, generation 1 imported); \
             {:.0} MB reopened (generation 0 alone); {:.0} MB at most during the install that \
             followed; {:.0} MB once answered; {:.0} MB settled (generation 1 alone)",
            mb(before),
            mb(at_the_cut),
            mb(reopened),
            mb(peak),
            mb(answered),
            mb(files_under(&root))
        );
    });
}

/// A Shard of at least 1 GB, every Replica's Replication WAL purged, sends a Search-only Replica
/// a Shard snapshot while one client writes on, one write at a time: the capture, the transfer
/// (read on the sender, checked and imported on the receiver) and the installation timed apart,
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
                            .write(format!("big-{i}").into(), vec![put], INGEST_WAIT)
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
                        .write(op.clone().into(), mutations(&op, "v"), INGEST_WAIT)
                        .await
                        .unwrap();
                    times[now as usize].push(sent.elapsed());
                }
                unreachable!()
            })
        };
        tokio::time::sleep(Duration::from_secs(3)).await;
        phase.store(1, Ordering::SeqCst);
        let adding = std::time::Instant::now();
        g.add_search_only(p, 4).await;
        let added = adding.elapsed();
        phase.store(2, Ordering::SeqCst);
        let [mut before, mut during] = writer.await.unwrap();
        let timed = g.net.timed.lock().unwrap().clone();
        let tries = g.net.tries.load(Ordering::SeqCst);
        assert_eq!((tries, timed.len()), (1, 1), "one transfer, sent whole");
        let t = timed[0];
        let installed = bytes_under(&g.members[&4].root().join("shard"));
        let mb = |b: u64| b as f64 / 1e6;
        let rate = |b: u64, d: Duration| b as f64 / 1e6 / d.as_secs_f64();
        println!(
            "capture: {:.1} ms (the transfer's: the export pinned by a manifest published)",
            t.capture.as_secs_f64() * 1e3
        );
        println!(
            "transfer: {:.0} MB of records in {:.2} s, {:.0} MB/s (read on the sender, checked \
             and imported on the receiver)",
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
            "added, from add_learner to every entry committed applied: {:.2} s",
            added.as_secs_f64()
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

/// A Data Replica serving Replica generation 1, installed after an install cut off inside its
/// import, that loses its directories, then its Operation directory twice: each loss empties
/// generation 1's Operation directory, the one its selection record names, and it reopens on
/// generation 1 alone, reading as its group does. Aborts in fjall's recovery with the harness
/// creating generation 0's Operation keyspace in a Database of its own, which the reopen removes.
#[test]
fn a_data_replica_on_a_later_generation_losing_its_operation_directory_loses_that_generation_s() {
    run(async {
        let setup = Setup {
            power: true,
            ..Setup::paused(77)
        };
        let (mut g, d, q, acked) = behind_the_purge(setup).await;
        g.net.plan_transfers([Transfer::Held(0)]);
        g.start_member(d).await;
        until_held(&g).await;
        let power = Arc::clone(g.members[&d].power.as_ref().unwrap());
        power.arm_crash_point("import.files_synced");
        g.net.release();
        while !power.crashed() {
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
        g.power_cut(d, false).await.unwrap();
        g.net.release();
        until_serving(&g, d, 1).await;
        g.power_cut_losing(d, Lost::Directories).await.unwrap();
        for _ in 0..2 {
            g.power_cut_losing(d, Lost::OperationEntries).await.unwrap();
            assert_eq!(g.generations(d), (Some(1), BTreeSet::from([1]), Some(1)));
        }
        g.wait_all_applied(q).await;
        assert_eq!(read(&g, d, &keys(&acked)), read(&g, q, &keys(&acked)));
    });
}

//! Op id expiry by replicated time across a Shard's Replication group (thoth-ng-5eyq.7): every
//! Replica judges an Op id expired by the logical time of the entries it applies and the
//! retention periods they carry, never by its Node's clock, in its lookups, its sweep, its
//! compaction and its Operation directory's rebuild (INVARIANTS.md RS1, RS4). Each test runs on
//! one thread in paused time, a function of its seed, but the one named threaded.
mod common;
mod harness;

use harness::*;
use std::time::Duration;
use thoth_format::{EntryId, LogRecord, RecordBody};
use thoth_replication::group::{NodeId, Written};

const MINUTE_MS: u64 = 60_000;
const HOUR_MS: u64 = 60 * MINUTE_MS;
const DAY_MS: u64 = 24 * HOUR_MS;
const RETENTION_MS: u64 = RETENTION.as_millis() as u64;
/// Enough to seal the active log by age, and make the sweep due.
const MAINTENANCE: Duration = Duration::from_secs(10);

/// Three Replicas on disks that lose power, whose writers sweep at every maintenance their clock
/// moves for (the clock moves only when a test moves it).
fn setup(seed: u64) -> Setup {
    let mut setup = Setup {
        power: true,
        ..Setup::paused(seed)
    };
    setup.engine.log.op_id_sweep_interval = Duration::from_millis(1);
    setup
}

fn others(group: &Group, of: NodeId) -> [NodeId; 2] {
    let ids: Vec<_> = group.ids().into_iter().filter(|&id| id != of).collect();
    [ids[0], ids[1]]
}

/// The commit time of the Batch written at `entry`.
fn commit_time(records: &[LogRecord], entry: EntryId) -> u64 {
    let commit = records.iter().find_map(|r| match &r.body {
        RecordBody::BatchCommit(c) if c.entry == Some(entry) => Some(c.committed_at_ms),
        _ => None,
    });
    commit.expect("a Batch written at the entry")
}

/// Each Replica's new Batches past entry `after`, which every Replica must hold alike.
fn batches_past(group: &Group, after: u64) -> Vec<Vec<(u64, String, u64, u64)>> {
    let each = group.ids().into_iter().map(|id| {
        let held = batches_of(&records(&group.shard(id)));
        held.into_iter().filter(|b| b.0 > after).collect()
    });
    each.collect()
}

/// Checks that every Replica reads the keys of `ops` alike.
fn reads_alike(group: &Group, ops: &[&str]) {
    let mut keys: Vec<String> = ops.iter().map(|op| format!("pk-{op}")).collect();
    keys.push("pk-shared".into());
    let each = group
        .ids()
        .into_iter()
        .map(|id| reads(&group.shard(id), &keys));
    alike(&each.collect::<Vec<_>>())
}

/// Every Replica's Engine maintained by its own clock moved on; then the fast Data Replica's
/// Operation directory lost alone at a power cut, rebuilt from the Packs whose Op ids are not
/// expired, and the other's directories lost, rebuilt from every Pack. Returns once every Replica
/// caught up again.
async fn maintain_and_rebuild(group: &mut Group, primary: NodeId, fast: NodeId) {
    for id in group.ids() {
        group.maintain(id, MAINTENANCE);
    }
    for id in others(group, primary) {
        let lost = match id == fast {
            true => Lost::OperationEntries,
            false => Lost::Directories,
        };
        group.power_cut_losing(id, lost).await.unwrap();
    }
    group.wait_all_applied(primary).await;
}

/// What a write under `op` holds: [`mutations`], or for a `dead-` Op id a Put of the one key
/// they all write, so each such Batch but the last is wholly dead and compaction drops it once
/// its Op id expires.
fn holding(op: &str) -> Vec<RecordBody> {
    match op.starts_with("dead-") {
        true => vec![put("pk-dead", op)],
        false => mutations(op, "v"),
    }
}

async fn send(group: &Group, through: NodeId, op: &str) -> Written {
    let written = group
        .replica(through)
        .write(op.into(), holding(op), INGEST_WAIT)
        .await;
    written.unwrap_or_else(|e| panic!("{op}: {e}"))
}

/// [`send`] for an Op id sent before, as an entry of the log: every Replica's apply decides it.
async fn send_again(group: &Group, through: NodeId, op: &str) -> Written {
    let written = group.propose(through, op, holding(op)).await;
    written.unwrap_or_else(|e| panic!("{op}: {e}"))
}

fn alike<T: PartialEq + std::fmt::Debug>(each: &[T]) {
    for (i, other) in each.iter().enumerate().skip(1) {
        assert_eq!(
            &each[0], other,
            "the first Replica and the {i}th hold other things"
        );
    }
}

/// Clocks apart past the retention period both ways: one Data Replica's ten days ahead of the
/// Primary Replica's, the other's five hours behind. Idle, no entry since its writes, each
/// Replica's Engine seals, sweeps and compacts by its own clock, the fast one's past every Op
/// id's retention, and each Data Replica's Operation directory is lost and rebuilt: none removes
/// an Op id nor a Batch, so the Shard still deduplicates, a re-send answered its Batch on every
/// Replica. Once the next entry brings a logical time past their retention, every Replica
/// removes them alike, the slow one too, and writes a re-send anew at the same Seqs (RS1, RS4).
#[test]
fn clocks_apart_past_retention_both_ways_keep_and_expire_op_ids_alike_through_sweeps_and_rebuilds()
{
    run(async {
        let mut group = Group::start(setup(21)).await;
        let p = group.wait_primary(None).await;
        let [fast, _slow] = others(&group, p);
        group.set_skew(p, 5 * HOUR_MS as i64);
        group.set_skew(fast, (5 * HOUR_MS + 10 * DAY_MS) as i64);
        let ops = ["op-0", "op-1", "dead-0", "dead-1"];
        let mut acks = Vec::new();
        for op in ops {
            acks.push(send(&group, p, op).await);
        }
        group.wait_all_applied(p).await;
        maintain_and_rebuild(&mut group, p, fast).await;
        for (op, ack) in ops.iter().zip(&acks) {
            let again = send_again(&group, p, op).await;
            assert!(again.appended.deduped, "{op} written anew");
            assert_eq!(again.appended.ack, ack.appended.ack, "{op}");
        }
        group.wait_all_applied(p).await;
        let held = batches_past(&group, 0);
        assert_eq!(held[0].len(), ops.len(), "{held:?}");
        alike(&held);

        // Two hours on by the Primary Replica's clock, the next entry expires them.
        group.set_skew(p, group.skew(p) + 2 * HOUR_MS as i64);
        let next = send(&group, p, "op-next").await;
        group.wait_all_applied(p).await;
        maintain_and_rebuild(&mut group, p, fast).await;
        for (op, ack) in ops.iter().zip(&acks) {
            let again = send(&group, p, op).await;
            assert!(
                !again.appended.deduped,
                "{op} deduplicated past its retention"
            );
            assert!(
                again.appended.ack.first_seq > ack.appended.ack.last_seq,
                "{op}"
            );
        }
        group.wait_all_applied(p).await;
        let held = batches_past(&group, next.entry.unwrap().index);
        assert_eq!(held[0].len(), ops.len(), "{held:?}");
        alike(&held);
        reads_alike(&group, &["op-0", "op-1", "dead"]);
    });
}

/// A write acknowledged by the Primary Replica, its client's answer lost, sent again through the
/// next Primary Replica after an election, whose clock reads `past_commit_ms` after the first
/// Batch's commit time. Both attempts reach the log; every Replica decides the second alike,
/// the old Primary Replica's log, healed, equal to the others' record for record (RS1).
async fn retry_around_an_election(seed: u64, past_commit_ms: u64) -> (Written, Written) {
    let group = Group::start(setup(seed)).await;
    let old = group.wait_primary(None).await;
    let first = group.write(old, "around", "v").await.unwrap();
    group.wait_all_applied(old).await;
    group.net.isolate(old, group.ids());
    let new = group.wait_primary(Some(old)).await;
    let committed_at = commit_time(&records(&group.shard(new)), first.entry.unwrap());
    group.set_now(new, committed_at + past_commit_ms);
    let again = send_again(&group, new, "around").await;
    group.net.heal();
    group.wait_all_applied(new).await;
    let logs: Vec<_> = (group.ids().into_iter())
        .map(|id| records(&group.shard(id)))
        .collect();
    alike(&logs);
    (first, again)
}

/// Inside retention by a millisecond at the next Primary Replica's clock: both clients get the
/// first Batch's Seq range.
#[test]
fn a_retry_through_the_next_primary_replica_inside_retention_is_answered_the_first_batch() {
    run(async {
        let (first, again) = retry_around_an_election(31, RETENTION_MS - 1).await;
        assert!(again.appended.deduped, "{again:?}");
        assert_eq!(again.appended.ack, first.appended.ack);
    });
}

/// At expiry by the next Primary Replica's clock: every Replica writes the same second Batch.
#[test]
fn a_retry_through_the_next_primary_replica_at_expiry_writes_the_same_second_batch_everywhere() {
    run(async {
        let (first, again) = retry_around_an_election(32, RETENTION_MS).await;
        assert!(!again.appended.deduped, "{again:?}");
        assert!(again.appended.ack.first_seq > first.appended.ack.last_seq);
    });
}

/// The review of thoth-ng-5eyq.5's case across a group. Two Replicas propose under an hour, one
/// under three. An entry 72 minutes after op-1 expires it under an hour; the three-hour Replica
/// then sweeps it away, and one of the others loses power with its durable Replication checkpoint
/// before that entry, so its reopen learns the entry's time and retention from its Replication
/// WAL (no `BatchCommit` records a retention). The three-hour Replica, Primary Replica, sends op-1
/// again 90 minutes after it, live under three hours alone: expired for an earlier entry, it is
/// expired for this one, and every Replica writes it anew, alike (RS1, RS4). Judged under each
/// entry's own retention alone, with drops under the longest one seen so far, the Replicas that
/// kept op-1 would answer it a duplicate and the one that swept it write it.
#[test]
fn a_longer_retention_after_a_shorter_one_expired_an_op_id_finds_it_expired_on_every_replica() {
    run(async {
        let mut group = Group::open(setup(41), Net::new(41), 0, None);
        let long = 3;
        group.members.get_mut(&long).unwrap().retention = 3 * RETENTION;
        group.start_replicas().await;
        group.initialize().await;
        let mut p = group.wait_primary(None).await;
        if p == long {
            group.transfer(long, 1).await;
            p = 1;
        }
        let cut = [1, 2].into_iter().find(|&id| id != p).unwrap();
        let first = group.write(p, "op-1", "v").await.unwrap();
        group.wait_all_applied(p).await;
        let t0 = commit_time(&records(&group.shard(p)), first.entry.unwrap());
        for id in group.ids() {
            group.shard(id).publish(Default::default()).unwrap();
        }
        group.set_now(p, t0 + 72 * MINUTE_MS);
        let expiring = group.write(p, "op-2", "v").await.unwrap();
        group.wait_all_applied(p).await;
        group.maintain(long, MAINTENANCE);
        group.power_cut(cut, false).await.unwrap();
        let reopened = group.shard(cut).reopened().unwrap();
        assert_eq!(
            (reopened.cut, reopened.position),
            (first.entry, expiring.entry),
            "reopened past its Replication checkpoint"
        );
        group.wait_all_applied(p).await;
        group.transfer(p, long).await;
        group.set_now(long, t0 + 90 * MINUTE_MS);
        let again = group.write(long, "op-1", "v").await.unwrap();
        assert!(!again.appended.deduped, "{again:?}");
        group.wait_all_applied(long).await;
        let held = batches_past(&group, expiring.entry.unwrap().index);
        assert_eq!(held[0].len(), 1, "{held:?}");
        alike(&held);
        reads_alike(&group, &["op-1", "op-2"]);
    });
}

/// A Search-only Replica brought up from a Shard snapshot, its clock ten days ahead of the
/// Primary Replica's, expires Op ids as the Replica that exported it did: from the snapshot's
/// Replication checkpoint, the time Op ids are expired through included, then by the entries it
/// applies, never by its clock, through its sweeps and its Operation directory's rebuild. op-old,
/// expired under an hour by op-live's entry before the snapshot, is sent again under three hours
/// through a Primary Replica whose own retention alone keeps it live: every Replica writes it
/// anew alike, the copy too, which holds op-old in its Operation directory but knows the time Op
/// ids are expired through from the snapshot alone. op-live, live, is answered its Batch
/// (RS1, RS4, RS6).
#[test]
fn a_replica_installed_from_a_shard_snapshot_expires_op_ids_as_its_exporter_did() {
    run(async {
        let mut group = Group::open(setup(51), Net::new(51), 0, None);
        let long = 3;
        group.members.get_mut(&long).unwrap().retention = 3 * RETENTION;
        group.start_replicas().await;
        group.initialize().await;
        let mut p = group.wait_primary(None).await;
        if p == long {
            group.transfer(long, 1).await;
            p = 1;
        }
        let old = send(&group, p, "op-old").await;
        group.wait_all_applied(p).await;
        let t0 = commit_time(&records(&group.shard(p)), old.entry.unwrap());
        group.set_now(p, t0 + 72 * MINUTE_MS);
        let live = send(&group, p, "op-live").await;
        group.wait_all_applied(p).await;
        let last = group.metrics(p).last_log_index.unwrap();
        group.purge(last).await;
        group.add_member(4).await;
        group.set_skew(4, (10 * DAY_MS) as i64);
        let added = group
            .replica(p)
            .raft()
            .add_learner(4, Default::default(), true);
        let added = added.await.unwrap();
        group.wait_applied(4, added.log_id.index).await;
        let captured = group.net.captured.lock().unwrap()[0].clone();
        assert!(
            captured.op_ids_expired_through_ms >= Some(t0),
            "{captured:?}"
        );
        let installed = group.shard(4).durable_checkpoint().unwrap();
        let through = installed.op_ids_expired_through_ms;
        assert_eq!(through, captured.op_ids_expired_through_ms);
        group.maintain(4, MAINTENANCE);
        group
            .power_cut_losing(4, Lost::OperationEntries)
            .await
            .unwrap();
        group.maintain(4, MAINTENANCE);
        let held = group.shard(4).op_id_record(b"op-live").unwrap();
        assert!(held.is_some(), "op-live expired by the clock of Replica 4");
        // op-old's entry is the first after the snapshot that carries a Batch.
        group.transfer(p, long).await;
        group.set_now(long, t0 + 90 * MINUTE_MS);
        let anew = send(&group, long, "op-old").await;
        assert!(!anew.appended.deduped, "{anew:?}");
        let again = send_again(&group, long, "op-live").await;
        assert!(again.appended.deduped, "{again:?}");
        assert_eq!(again.appended.ack, live.appended.ack);
        group.wait_all_applied(long).await;
        let held = batches_past(&group, 0);
        assert_eq!(held[0].len(), 3, "{held:?}");
        alike(&held);
        reads_alike(&group, &["op-old", "op-live"]);
    });
}

/// Threaded: a write with a vector commits, and the Primary Replica hands its role over to one
/// whose Engine has not applied it, its syncs held, and which has a vector definition registered
/// that refuses the vector. The write sent again through it is not refused as invalid: it waits
/// until its Engine has applied every entry committed, finds the Op id live and is answered the
/// first Batch's Ack (SC7, RS1).
#[test]
fn a_retry_through_a_new_primary_replica_behind_on_a_batch_before_a_vector_registration_gets_its_ack(
) {
    use std::sync::Arc;
    use thoth_engine::log::Appended;
    use thoth_engine::search::IndexDefinition;
    use thoth_format::{InlineVector, Metric};
    const DENSE: u16 = 100;
    let vectored = || {
        let mut m = put("pk-v", "v");
        if let RecordBody::Put(p) = &mut m {
            p.vectors = vec![InlineVector::f32(DENSE, vec![1.0; 3])];
        }
        vec![m]
    };
    run_threaded(async move {
        let group = Arc::new(Group::start(Setup::threaded(35)).await);
        let a = group.wait_primary(None).await;
        let b = others(&group, a)[0];
        // Four dimensions where the write has three.
        let definition = IndexDefinition::vector(DENSE, 4, Metric::L2);
        group.shard(b).add_index(definition).unwrap();
        let held = hold(&group.members[&b].engine_fs.syncs);
        let first = group
            .replica(a)
            .write("op-v".into(), vectored(), INGEST_WAIT)
            .await;
        let first = first.unwrap();
        group.transfer(a, b).await;
        let again = {
            let group = Arc::clone(&group);
            tokio::spawn(async move {
                group
                    .replica(b)
                    .write("op-v".into(), vectored(), INGEST_WAIT)
                    .await
            })
        };
        tokio::time::sleep(Duration::from_millis(500)).await;
        assert!(
            !again.is_finished(),
            "answered before its Engine applied the first Batch: {:?}",
            again.await
        );
        drop(held);
        let again = again.await.unwrap().unwrap();
        let ack = first.appended.ack;
        assert_eq!(again.appended, Appended { ack, deduped: true });
    });
}

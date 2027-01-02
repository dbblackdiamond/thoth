//! What holds a write to a Shard with a Replication group back (thoth-ng-5eyq.129, INVARIANTS.md
//! L10, L12 and RS2): its Primary Replica's Ingest throttle, the group's budget and its Node's
//! ingest bytes, for as long as the write may wait, then a refusal that says that nothing was
//! proposed. On one thread in paused time, each test a function of its seed, but where it says so.
mod common;
mod harness;

use harness::*;
use std::sync::atomic::{AtomicU32, Ordering};
use std::sync::Arc;
use std::time::Duration;
use thoth_engine::log::{Ack, Engine, Shard};
use thoth_format::RecordBody;
use thoth_replication::group::{Budget, NodeId, WriteError, Writes, Written, QUORUM_LOST_AFTER};

/// More than any Engine's ingest bytes: the whole of them.
const ALL: u64 = u64::MAX;

/// Every other Replica of `group`.
fn others(group: &Group, than: NodeId) -> Vec<NodeId> {
    group.ids().into_iter().filter(|&id| id != than).collect()
}

/// The entries of Replica `id`'s Replication WAL.
fn logged(group: &Group, id: NodeId) -> u64 {
    group.metrics(id).last_log_index.unwrap()
}

/// How many Batches under Op id `op` each Replica's Canonical log holds.
fn batches(group: &Group, op: &str) -> Vec<usize> {
    let of = |r: &thoth_format::LogRecord| match &r.body {
        RecordBody::BatchStart(s) => s.op_id == op.as_bytes(),
        _ => false,
    };
    let ids = group.ids().into_iter();
    ids.map(|id| records(&group.shard(id)).iter().filter(|r| of(r)).count())
        .collect()
}

fn held_back<T: std::fmt::Debug>(answer: &Result<T, WriteError>) -> bool {
    matches!(answer, Err(WriteError::Backpressure { .. }))
}

/// Writes `op` through `id` for up to `wait`, on a task of its own.
fn spawn(
    group: &Arc<Group>,
    id: NodeId,
    op: &str,
    wait: Duration,
) -> tokio::task::JoinHandle<Result<Written, WriteError>> {
    let (group, op) = (Arc::clone(group), op.to_owned());
    tokio::spawn(async move {
        let holds = mutations(&op, "v");
        group.replica(id).write(op.into(), holds, wait).await
    })
}

/// A write refused past its wait left nothing in any Replica's log, and one answered is there
/// once, whenever what it waits for comes: from 2 ms before the wait's end to 2 ms after, the same
/// instant among them, for the throttle and for the Node's ingest bytes. Fails with a bound that
/// runs past the proposal: refused, and committed.
#[test]
fn a_write_refused_past_its_wait_was_not_proposed_however_near_its_end_room_comes() {
    run(async {
        let group = Arc::new(Group::start(Setup::paused(81)).await);
        let p = group.wait_primary(None).await;
        let shard = group.shard(p);
        let mut answers = Vec::new();
        for throttle in [true, false] {
            for ms in 998..=1_002 {
                let op = format!("op-{throttle}-{ms}");
                shard.shut_throttle(throttle);
                let all = match throttle {
                    true => None,
                    false => Some(shard.ingest_share(ALL).await),
                };
                let before = logged(&group, p);
                let write = spawn(&group, p, &op, INGEST_WAIT);
                tokio::time::sleep(Duration::from_millis(ms)).await;
                shard.shut_throttle(false);
                drop(all);
                let answer = write.await.unwrap();
                let proposed = logged(&group, p) - before;
                assert_eq!(proposed, u64::from(answer.is_ok()), "{op}: {answer:?}");
                assert!(answer.is_ok() || held_back(&answer), "{op}: {answer:?}");
                answers.push((ms, op, answer.is_ok()));
            }
        }
        let now = group
            .replica(p)
            .write(b"now".to_vec(), mutations("now", "v"), Duration::ZERO);
        now.await.expect("room at once is no wait");
        group.wait_all_applied(p).await;
        for (ms, op, answered) in &answers {
            let each = vec![usize::from(*answered); 3];
            assert_eq!(batches(&group, op), each, "{op}");
            assert!(*answered || *ms >= 1_000, "{op}: room came in time");
            assert!(!*answered || *ms <= 1_000, "{op}: room came late");
        }
    });
}

/// A group without a majority fills its own budget, as large as its Node's ingest bytes, and holds
/// none of them once its entries are in its Replication WAL, so another group of the Node writes
/// on, its largest Batch at once. Fails with the bytes held until each entry is answered: the
/// other's writes are all refused.
#[test]
fn a_group_without_a_majority_its_budget_full_holds_back_no_other_of_its_node() {
    run(async {
        let dir = tempfile::tempdir().unwrap();
        let mut config = engine_config();
        config.memory.ingest_bytes = 1 << 20;
        let engine = |n| Engine::open(&dir.path().join(format!("{n}")), config.clone());
        let engines: Vec<Engine> = (1..=3).map(|n| engine(n).unwrap()).collect();
        let net = Net::new(82);
        let mut groups = Vec::new();
        for g in 0..2 {
            let setup = Setup {
                budget: Budget::of(&config),
                ..Setup::paused(82)
            };
            let mut group = Group::open(setup, Arc::clone(&net), g, Some(&engines));
            group.start_replicas().await;
            group.initialize().await;
            group.wait_primary(None).await;
            groups.push(group);
        }
        let (other, mut alone) = (groups.pop().unwrap(), groups.pop().unwrap());
        let p = alone.wait_primary(None).await;
        let led = other.wait_primary(None).await;
        if led != p {
            other.transfer(led, p).await;
        }
        for id in others(&alone, p) {
            alone.stop_member(id).await;
        }
        let alone = Arc::new(alone);
        // Each some 140 KiB, its key's value and the shared key's.
        let value = "x".repeat(70 << 10);
        let fill = |op: String| {
            let (group, value) = (Arc::clone(&alone), value.clone());
            tokio::spawn(async move { group.write(p, &op, &value).await })
        };
        let writes: Vec<_> = (0..12).map(|i| fill(format!("alone-{i}"))).collect();
        tokio::time::sleep(Duration::from_millis(1_500)).await;
        let refused = writes.iter().filter(|w| w.is_finished()).count();
        assert!(
            (1..12).contains(&refused),
            "{refused} of 12 refused, its budget full"
        );
        let whole = tokio::time::timeout(Duration::ZERO, other.shard(p).ingest_share(ALL)).await;
        assert!(whole.is_ok(), "the Node's ingest bytes are held");
        drop(whole);
        let largest = "y".repeat(450 << 10);
        for (op, value) in [("small", "v"), ("large", &largest)] {
            let holds = mutations(op, value);
            let written = other
                .replica(p)
                .write(op.into(), holds, Duration::ZERO)
                .await;
            assert!(written.is_ok(), "{op}: {written:?}");
        }
        for write in writes {
            match write.is_finished() {
                true => assert!(held_back(&write.await.unwrap())),
                // Nothing here steps its Primary Replica down.
                false => write.abort(),
            }
        }
    });
}

/// Every ingest byte of a Node held, as by writes proposed and not appended yet, its Replicas
/// apply what their groups commit all the same, under the Engine's spare (L10). Fails where an
/// apply waits for a share alone: nothing is applied.
#[test]
fn a_replica_applies_while_others_hold_every_ingest_byte_of_its_node() {
    // Its one thread is held, were an apply to wait.
    within(Duration::from_secs(60), || {
        run(async {
            let group = Group::start(Setup::paused(83)).await;
            let p = group.wait_primary(None).await;
            let slow = others(&group, p)[0];
            let all = group.shard(slow).ingest_share(ALL).await;
            for i in 0..20 {
                group.write(p, &format!("w{i}"), "v").await.unwrap();
            }
            group.wait_applied(slow, logged(&group, p)).await;
            drop(all);
        })
    });
}

fn ack(written: &Result<Written, WriteError>) -> Ack {
    written.as_ref().unwrap().appended.ack
}

/// A write sent again is answered from the one before, with the throttle shut, and proposes
/// nothing: one its Primary Replica applied, at once; one proposed and not committed yet, whose
/// first caller left, once it is. One of other content under its Op id, and a new one, are held
/// back. Fails with the throttle waited for first: every one is refused.
#[test]
fn a_write_sent_again_is_answered_from_the_one_before_with_the_throttle_shut() {
    run(async {
        let group = Arc::new(Group::start(Setup::paused(84)).await);
        let p = group.wait_primary(None).await;
        let applied = group.write(p, "applied", "v").await;
        group.shard(p).shut_throttle(true);
        let before = logged(&group, p);
        let holds = mutations("applied", "v");
        let at_once = (group.replica(p)).write(b"applied".to_vec(), holds, Duration::ZERO);
        assert_eq!(ack(&at_once.await), ack(&applied));
        let again = group.write(p, "applied", "v").await;
        assert_eq!(ack(&again), ack(&applied));
        let again = again.unwrap();
        assert!(again.appended.deduped && again.entry.is_none(), "{again:?}");
        for (op, value) in [("applied", "other"), ("new", "v")] {
            let held = group.write(p, op, value).await;
            assert!(held_back(&held), "{op}={value}: {held:?}");
        }
        assert_eq!(logged(&group, p), before, "nothing proposed");
        // Cut off from the others, it commits nothing.
        group.shard(p).shut_throttle(false);
        group.net.isolate(p, group.ids());
        let first = spawn(&group, p, "pending", INGEST_WAIT);
        let given_up = spawn(&group, p, "given-up", INGEST_WAIT);
        tokio::time::sleep(Duration::from_millis(100)).await;
        given_up.abort();
        group.shard(p).shut_throttle(true);
        let again = ["pending", "pending", "given-up"];
        let again = again.map(|op| spawn(&group, p, op, INGEST_WAIT));
        tokio::time::sleep(Duration::from_millis(1_500)).await;
        assert!(!first.is_finished() && again.iter().all(|w| !w.is_finished()));
        group.net.heal();
        let first = first.await.unwrap();
        for (i, again) in again.into_iter().enumerate() {
            let again = again.await.unwrap();
            assert!(
                again.as_ref().is_ok_and(|w| w.appended.deduped),
                "{again:?}"
            );
            assert_eq!(i == 2, ack(&again) != ack(&first));
        }
        group.wait_all_applied(p).await;
        for op in ["applied", "pending", "given-up"] {
            assert_eq!(batches(&group, op), [1; 3], "{op}");
        }
    });
}

/// A write sent again while its Primary Replica, cut off, has the first one proposed is answered as
/// that one is once the role changed: its outcome unknown, never that it was not proposed, as the
/// first may have been committed. Fails with it taken for a new one then.
#[test]
fn a_write_sent_again_to_a_primary_replica_deposed_with_the_first_pending_is_unknown_as_it_is() {
    run(async {
        let group = Arc::new(Group::start(Setup::paused(88)).await);
        let old = group.wait_primary(None).await;
        group.net.isolate(old, group.ids());
        let first = spawn(&group, old, "op", INGEST_WAIT);
        tokio::time::sleep(Duration::from_millis(100)).await;
        let again = spawn(&group, old, "op", INGEST_WAIT);
        group.wait_primary(Some(old)).await;
        group.net.heal();
        for answer in [first.await.unwrap(), again.await.unwrap()] {
            let unknown = matches!(answer, Err(WriteError::Unknown { .. }));
            assert!(unknown, "{answer:?}");
        }
    });
}

/// A Primary Replica cut off from its group refuses a write it would hold back as no Primary
/// Replica, for its router to send on, as openraft refuses one it does not: once it stepped down,
/// in the term it still leads by its metrics, and before, once its lease ran out, in a wait begun
/// within it too; its throttle shut, and its group's budget full. One sent again there is answered
/// at once that its outcome is unknown, pending or applied, as it speaks for its group no more.
/// Fails without its lease looked at, a 429 each time; and with a step-down told only to those that
/// wait then, no answer to one sent again.
#[test]
fn a_primary_replica_cut_off_refuses_the_writes_it_would_hold_back_as_no_primary_replica() {
    for full in [false, true] {
        run(async {
            let mut setup = Setup::paused(89);
            if full {
                setup.budget.entries = 2;
            }
            let group = Arc::new(Group::start(setup).await);
            let old = group.wait_primary(None).await;
            group.write(old, "applied", "v").await.unwrap();
            group.wait_all_applied(old).await;
            tokio::spawn(group.replica(old).step_down(QUORUM_LOST_AFTER));
            group.net.isolate(old, group.ids());
            let pending = ["p0", "p1"].map(|op| spawn(&group, old, op, INGEST_WAIT));
            tokio::time::sleep(Duration::from_millis(100)).await;
            group.shard(old).shut_throttle(!full);
            let not_primary = |op: &'static str, at_once: bool| {
                let group = Arc::clone(&group);
                async move {
                    let since = tokio::time::Instant::now();
                    let refused = spawn(&group, old, op, INGEST_WAIT).await.unwrap();
                    let none = matches!(refused, Err(WriteError::NotPrimaryReplica { .. }));
                    assert!(none, "{op}, {full}: {refused:?}");
                    let waited = since.elapsed();
                    assert_eq!(waited.is_zero(), at_once, "{op}: {waited:?}");
                }
            };
            // Its lease, 4 s, runs out within this one's wait.
            tokio::time::sleep(Duration::from_millis(3_400)).await;
            not_primary("lapses", false).await;
            not_primary("lapsed", true).await;
            for p in pending {
                let answer = p.await.unwrap();
                assert!(
                    matches!(answer, Err(WriteError::Unknown { .. })),
                    "{answer:?}"
                );
            }
            assert_eq!(
                group.metrics(old).current_leader,
                Some(old),
                "it still says"
            );
            not_primary("stepped-down", true).await;
            for op in ["p0", "applied"] {
                let again = spawn(&group, old, op, INGEST_WAIT);
                let again = tokio::time::timeout(Duration::from_secs(3), again).await;
                let again = again.expect("no answer").unwrap();
                assert!(
                    matches!(again, Err(WriteError::Unknown { .. })),
                    "{op}: {again:?}"
                );
            }
        });
    }
}

/// A write whose wait and whose Primary Replica's lease end within 10 ms of each other, nothing of
/// the Replica's metrics changing between the two, is refused as no Primary Replica's, not held
/// back: its group may have elected another. Fails where the lease is looked at only as they change.
#[test]
fn a_write_whose_wait_ends_just_past_its_primary_replica_s_lease_is_not_told_it_is_held_back() {
    run(async {
        let group = Arc::new(Group::start(Setup::paused(92)).await);
        let p = group.wait_primary(None).await;
        group.write(p, "before", "v").await.unwrap();
        group.wait_all_applied(p).await;
        group.net.isolate(p, group.ids());
        group.shard(p).shut_throttle(true);
        let lease = Duration::from_millis(group.replica(p).raft().config().election_timeout_max);
        let (close, wait) = (Duration::from_millis(5), Duration::from_millis(10));
        // The last answers of a majority, one on its way at the cut among them.
        tokio::time::sleep(lease / 2).await;
        let acked = group.metrics(p).last_quorum_acked.expect("it led");
        tokio::time::sleep(lease - openraft::Instant::elapsed(&*acked) - close).await;
        let refused = spawn(&group, p, "op", wait).await.unwrap();
        let none = matches!(refused, Err(WriteError::NotPrimaryReplica { .. }));
        assert!(none, "{refused:?}");
    });
}

/// Two writes alike whose Op id names other content already are both told so: the second, which
/// waited for the first, is proposed once that one was answered without being applied. Fails with
/// it taken for dropped: its outcome unknown, which its router sends on to the other Replicas.
#[test]
fn a_write_sent_twice_under_an_op_id_of_other_content_is_refused_as_a_conflict_twice() {
    run(async {
        let group = Arc::new(Group::start(Setup::paused(90)).await);
        let p = group.wait_primary(None).await;
        group.write(p, "op", "other").await.unwrap();
        let twice = [(); 2].map(|()| spawn(&group, p, "op", INGEST_WAIT));
        for write in twice {
            let answer = write.await.unwrap();
            let conflict = matches!(answer, Err(WriteError::OpIdConflict { .. }));
            assert!(conflict, "{answer:?}");
        }
    });
}

/// Threaded: a write commits, and the role goes to a Replica whose Engine has not applied it, its
/// syncs held and its throttle shut. Sent again through that one, it waits no longer than until it
/// is applied there, and is answered then, its wait for the throttle not over. Fails with the
/// throttle alone waited for: refused.
#[test]
fn a_write_sent_again_through_a_primary_replica_with_it_still_to_apply_is_answered_once_applied() {
    run_threaded(async {
        let group = Arc::new(Group::start(Setup::threaded(85)).await);
        let a = group.wait_primary(None).await;
        let b = others(&group, a)[0];
        group.write(a, "before", "v").await.unwrap();
        group.wait_all_applied(a).await;
        let held = hold(&group.members[&b].engine_fs.syncs);
        let first = group.write(a, "op", "v").await;
        group.transfer(a, b).await;
        group.shard(b).shut_throttle(true);
        let wait = Duration::from_secs(20);
        let again = spawn(&group, b, "op", wait);
        tokio::time::sleep(Duration::from_millis(500)).await;
        assert!(!again.is_finished(), "{:?}", again.await);
        drop(held);
        let again = tokio::time::timeout(wait / 2, again).await;
        let again = again.expect("answered once applied").unwrap();
        assert_eq!(ack(&again), ack(&first));
        assert!(again.unwrap().entry.is_none());
    });
}

/// A write that waits, for the throttle or for its turn at the rate writes are held to, is refused at
/// once as its Primary Replica hands the role over, for its router to send on, and as it stops; one
/// whose caller leaves gives its place back to the next. Fails with the wait for the throttle alone
/// watched: each waits it out.
#[test]
fn a_waiting_write_ends_as_its_primary_replica_changes_or_stops_or_its_caller_leaves() {
    run(async {
        let group = Arc::new(Group::start(Setup::paused(86)).await);
        let p = group.wait_primary(None).await;
        let long = Duration::from_secs(20);
        // Its caller leaves.
        let all = group.shard(p).ingest_share(ALL).await;
        let (left, next) = (
            spawn(&group, p, "left", long),
            spawn(&group, p, "next", long),
        );
        tokio::time::sleep(Duration::from_millis(100)).await;
        left.abort();
        drop(all);
        next.await.unwrap().unwrap();
        let whole = tokio::time::timeout(Duration::ZERO, group.shard(p).ingest_share(ALL)).await;
        assert!(whole.is_ok(), "the write that left holds ingest bytes");
        drop(whole);
        // The role goes.
        group.replica(p).slow_writes(Some(SLOWLY));
        group.write(p, "first", "v").await.unwrap();
        let before = logged(&group, p);
        group.shard(p).shut_throttle(true);
        let waits = ["turn", "waits"].map(|op| spawn(&group, p, op, long));
        tokio::time::sleep(Duration::from_millis(100)).await;
        let to = others(&group, p)[0];
        group.transfer(p, to).await;
        for waits in waits {
            let ended = tokio::time::timeout(Duration::from_secs(2), waits).await;
            let refused = ended.expect("its wait outlasts the role").unwrap();
            let none = matches!(refused, Err(WriteError::NotPrimaryReplica { .. }));
            assert!(none, "{refused:?}");
        }
        // It stops.
        group.shard(to).shut_throttle(true);
        let waits = spawn(&group, to, "waits", long);
        tokio::time::sleep(Duration::from_millis(100)).await;
        group.replica(to).shutdown().await;
        let ended = tokio::time::timeout(Duration::from_secs(2), waits).await;
        let refused = ended.expect("its wait outlasts its Replica").unwrap();
        let none = matches!(refused, Err(WriteError::NotPrimaryReplica { .. }));
        assert!(none, "{refused:?}");
        // The next Primary Replica's blank entry alone.
        assert_eq!(logged(&group, to), before + 1, "nothing proposed");
    });
}

/// A rate writes are held to, far under what one takes: 200 ms each at some 4 entries a second.
const SLOWLY: Writes = Writes {
    bytes: f64::MAX,
    entries: 5.0,
};

/// Writes held to a rate go one after another, each once those before it took their part of it, in
/// the order they asked, a Delete job's Batch among them; by their bytes and by their number,
/// whichever takes longer. One whose wait is over before its turn is refused, nothing proposed,
/// with how long until the next may go, and takes no part; one that the throttle then holds back
/// gives its part back. Once they are held no more they all go at once. Fails with a part kept by a
/// write refused.
#[test]
fn writes_held_to_a_rate_go_in_order_each_in_its_turn_and_at_once_when_it_is_lifted() {
    run(async {
        let group = Arc::new(Group::start(Setup::paused(91)).await);
        let p = group.wait_primary(None).await;
        let long = Duration::from_secs(60);
        let replica = group.replica(p);
        replica.slow_writes(Some(SLOWLY));
        let since = tokio::time::Instant::now();
        let mut writes = Vec::new();
        for i in 0..10 {
            writes.push(match i {
                5 => {
                    let group = Arc::clone(&group);
                    let records = vec![RecordBody::DeleteById { pk: b"k".to_vec() }];
                    tokio::spawn(async move {
                        group.replica(p).write_engine("job", records, None).await
                    })
                }
                _ => spawn(&group, p, &format!("op-{i}"), long),
            });
            // Each asked before the next.
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
        // Nine before it: refused after its second, the sixth then a second from its turn or less.
        let late = spawn(&group, p, "late", INGEST_WAIT).await.unwrap();
        let Err(WriteError::Backpressure { retry_after }) = late else {
            panic!("{late:?}");
        };
        let after = retry_after.expect("when to come back");
        assert!(after <= Duration::from_millis(200), "{after:?}");
        let mut seqs = Vec::new();
        for write in writes {
            seqs.push(write.await.unwrap().unwrap().appended.ack.first_seq);
        }
        let took = since.elapsed();
        assert!(seqs.is_sorted(), "{seqs:?}");
        let turns = Duration::from_millis(1_800)..Duration::from_millis(2_100);
        assert!(turns.contains(&took), "ten took {took:?}");
        assert!(replica.written().1, "they waited");
        assert!(!replica.written().1, "told once");
        // By its bytes: a Batch of some 200 KB at 100 KB a second, and the next one's wait.
        replica.slow_writes(Some(Writes {
            bytes: 100e3,
            entries: f64::MAX,
        }));
        let since = tokio::time::Instant::now();
        let large = "x".repeat(100 << 10);
        group.write(p, "large", &large).await.unwrap();
        spawn(&group, p, "next", long).await.unwrap().unwrap();
        let took = since.elapsed().as_secs_f64();
        assert!((1.9..2.6).contains(&took), "{took} s");
        // The throttle holds this one back for its second, its turn taken, which is 20 s long.
        replica.slow_writes(None);
        replica.slow_writes(Some(Writes {
            bytes: f64::MAX,
            entries: 0.05,
        }));
        group.shard(p).shut_throttle(true);
        let shut = spawn(&group, p, "shut", INGEST_WAIT).await.unwrap();
        assert!(held_back(&shut));
        group.shard(p).shut_throttle(false);
        let since = tokio::time::Instant::now();
        spawn(&group, p, "opened", long).await.unwrap().unwrap();
        assert!(since.elapsed() < Duration::from_millis(100), "a turn kept");
        replica.slow_writes(None);
        replica.slow_writes(Some(SLOWLY));
        // Lifted.
        let waiting: Vec<_> = (0..20)
            .map(|i| spawn(&group, p, &format!("lifted-{i}"), long))
            .collect();
        tokio::time::sleep(Duration::from_millis(300)).await;
        let since = tokio::time::Instant::now();
        replica.slow_writes(None);
        for write in waiting {
            write.await.unwrap().unwrap();
        }
        assert!(since.elapsed() < Duration::from_millis(100));
        // And what they owed then is forgotten, where they are held again.
        replica.slow_writes(Some(SLOWLY));
        group.write(p, "owes", "v").await.unwrap();
        replica.slow_writes(None);
        replica.slow_writes(Some(SLOWLY));
        let since = tokio::time::Instant::now();
        group.write(p, "anew", "v").await.unwrap();
        assert!(since.elapsed() < Duration::from_millis(100), "owed still");
    });
}

/// Small writes of many clients held to a rate get it, however short the turn of each is next to
/// what a timer oversleeps, a millisecond at the least here too; and a Shard idle for a while bursts
/// by no more than that is worth. Fails with what is late at each turn lost: some 1,000 a second at
/// the most, whatever the rate.
#[test]
fn small_writes_of_many_clients_get_the_rate_they_are_held_to() {
    run(async {
        let group = Arc::new(Group::start(Setup::paused(93)).await);
        let p = group.wait_primary(None).await;
        for rate in [500, 5_000] {
            group.replica(p).slow_writes(None);
            group.replica(p).slow_writes(Some(Writes {
                bytes: f64::MAX,
                entries: f64::from(rate),
            }));
            // A second of them, then, idle for five, a tenth of one.
            for writes in [rate, rate / 10] {
                let next = Arc::new(AtomicU32::new(0));
                let since = tokio::time::Instant::now();
                let clients = (0..256).map(|_| {
                    let (group, next) = (Arc::clone(&group), Arc::clone(&next));
                    tokio::spawn(async move {
                        loop {
                            let i = next.fetch_add(1, Ordering::SeqCst);
                            if i >= writes {
                                return;
                            }
                            let op = format!("{rate}-{writes}-{i}");
                            let (holds, long) = (mutations(&op, "v"), Duration::from_secs(60));
                            let write = group.replica(p).write(op.into(), holds, long);
                            write.await.unwrap();
                        }
                    })
                });
                for client in clients.collect::<Vec<_>>() {
                    client.await.unwrap();
                }
                let (took, due) = (
                    since.elapsed().as_secs_f64(),
                    f64::from(writes) / f64::from(rate),
                );
                assert!(
                    (due - 0.02..due + 0.1).contains(&took),
                    "{writes} at {rate}/s: {took} s"
                );
                tokio::time::sleep(Duration::from_secs(5)).await;
            }
        }
    });
}

/// Held by their bytes, small writes add as many to the Replication WAL as they are held to: each is
/// charged its record, of which its frames are less than half. Fails charged those alone, at some
/// 22,000 bytes a second.
#[test]
fn small_writes_held_by_their_bytes_add_that_many_to_the_log() {
    run(async {
        let group = Group::start(Setup::paused(94)).await;
        let p = group.wait_primary(None).await;
        group.replica(p).slow_writes(Some(Writes {
            bytes: 10e3,
            entries: f64::MAX,
        }));
        let (before, since) = (group.replica(p).written().0, tokio::time::Instant::now());
        for i in 0..200 {
            group.write(p, &format!("op-{i}"), "v").await.unwrap();
        }
        let added = group.replica(p).written().0.bytes - before.bytes;
        let a_second = added / since.elapsed().as_secs_f64();
        assert!((9e3..11e3).contains(&a_second), "{a_second} bytes");
    });
}

/// A write that waits for its turn says so at each look ([`Replica::written`]), not at the first
/// alone. Fails where it says so as it begins to wait.
#[test]
fn a_write_that_waits_says_so_at_each_look() {
    run(async {
        let group = Arc::new(Group::start(Setup::paused(95)).await);
        let p = group.wait_primary(None).await;
        group.replica(p).slow_writes(Some(Writes {
            bytes: f64::MAX,
            entries: 0.1,
        }));
        group.write(p, "first", "v").await.unwrap();
        assert!(!group.replica(p).written().1, "it went at once");
        let waits = spawn(&group, p, "waits", Duration::from_secs(60));
        for second in 1..10 {
            tokio::time::sleep(Duration::from_secs(1)).await;
            assert!(group.replica(p).written().1, "{second} s");
        }
        waits.await.unwrap().unwrap();
        assert!(group.replica(p).written().1, "until it went");
        assert!(!group.replica(p).written().1, "no more");
    });
}

/// A write that waits goes as soon as what it waits for is worked off at the rate there is, or is
/// given back: at once as the rate is raised a thousandfold, where a Batch of some 2 MiB at 64 KiB a
/// second had it wait 32 s; and as the one before it, its turn 20 s long, is refused by the throttle
/// after a second. Fails where it sleeps until a time worked out as it began to wait.
#[test]
fn a_waiting_write_goes_once_the_rate_is_raised_or_the_turn_before_it_given_back() {
    run(async {
        let group = Arc::new(Group::start(Setup::paused(96)).await);
        let p = group.wait_primary(None).await;
        let (replica, long) = (group.replica(p), Duration::from_secs(60));
        let by_bytes = |bytes| Writes {
            bytes,
            entries: f64::MAX,
        };
        replica.slow_writes(Some(by_bytes(65_536.0)));
        let large = "x".repeat(1 << 20);
        group.write(p, "large", &large).await.unwrap();
        let since = tokio::time::Instant::now();
        let waits = spawn(&group, p, "raised", long);
        tokio::time::sleep(Duration::from_secs(1)).await;
        replica.slow_writes(Some(by_bytes(65_536e3)));
        waits.await.unwrap().unwrap();
        let took = since.elapsed();
        assert!(took < Duration::from_millis(1_100), "raised: {took:?}");

        replica.slow_writes(None);
        replica.slow_writes(Some(Writes {
            bytes: f64::MAX,
            entries: 0.05,
        }));
        group.shard(p).shut_throttle(true);
        let since = tokio::time::Instant::now();
        let refused = spawn(&group, p, "refused", INGEST_WAIT);
        tokio::time::sleep(Duration::from_millis(50)).await;
        let waits = spawn(&group, p, "next", long);
        assert!(held_back(&refused.await.unwrap()));
        group.shard(p).shut_throttle(false);
        waits.await.unwrap().unwrap();
        let took = since.elapsed();
        assert!(took < Duration::from_millis(1_200), "given back: {took:?}");
    });
}

/// The Engine's own Batch, a Delete job's, is never held back by the throttle, whose lag waits on
/// it (L12); by the budgets it is, for as long as it may wait, or until they have room. Fails with
/// the throttle waited for: it never commits.
#[test]
fn a_delete_job_s_batch_passes_a_shut_throttle_and_waits_for_the_budgets_in_its_turn() {
    run(async {
        let group = Arc::new(Group::start(Setup::paused(87)).await);
        let p = group.wait_primary(None).await;
        let shard: Arc<Shard> = group.shard(p);
        let job = |name: &'static str, wait| {
            let group = Arc::clone(&group);
            tokio::spawn(async move {
                let records = vec![RecordBody::DeleteById { pk: b"k".to_vec() }];
                group.replica(p).write_engine(name, records, wait).await
            })
        };
        shard.shut_throttle(true);
        job("job-1", Some(Duration::ZERO)).await.unwrap().unwrap();
        let all = shard.ingest_share(ALL).await;
        let refused = job("job-2", Some(INGEST_WAIT)).await.unwrap();
        assert!(held_back(&refused), "{refused:?}");
        let waits = job("job-2", None);
        tokio::time::sleep(Duration::from_secs(60)).await;
        assert!(!waits.is_finished());
        drop(all);
        waits.await.unwrap().unwrap();
    });
}

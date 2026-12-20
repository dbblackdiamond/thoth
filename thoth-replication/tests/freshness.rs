//! A Primary Replica's answer to a probe for a Confirmation (thoth-ng-5eyq.11, INVARIANTS.md
//! RS8, `spec/freshness`): a Read barrier of the probe's own, from a round started after it
//! arrived, answered once its Primary term's no-op committed in its own log, with a read position
//! at or past its commit when the probe arrived. Three Replicas in one process, on one thread in
//! paused time.
mod common;
mod harness;

use harness::*;
use openraft::async_runtime::WatchReceiver;
use std::sync::Arc;
use std::time::Duration;
use thoth_format::EntryId;
use thoth_replication::group::{entry_id, GetError, NodeId, Replica};
use tokio::time::Instant;

/// A probe's deadline.
const WITHIN: Duration = Duration::from_secs(2);

fn others(group: &Group, of: NodeId) -> Vec<NodeId> {
    group.ids().into_iter().filter(|&id| id != of).collect()
}

fn running(group: &Group, id: NodeId) -> Arc<Replica> {
    Arc::clone(group.members[&id].replica.as_ref().unwrap())
}

/// The Primary Replica's commit, in its own log.
fn committed(group: &Group, id: NodeId) -> EntryId {
    let metrics = group.replica(id).raft().metrics().borrow_watched().clone();
    entry_id(metrics.local_committed.as_ref().unwrap())
}

/// A probe reads at or past every entry the Primary Replica committed before it arrived, a
/// write's included; a Replica that is not the Primary Replica refuses it, naming the Primary
/// Replica.
#[test]
fn a_probe_reads_at_or_past_the_primary_replica_s_commit_when_it_arrived() {
    run(async {
        let group = Group::start(Setup::paused(51)).await;
        let a = group.wait_primary(None).await;
        for n in 0..3 {
            let written = group.write(a, &format!("k{n}"), "v").await.unwrap();
            let before = committed(&group, a);
            assert!(before >= written.entry);
            let position = group.replica(a).confirm(WITHIN).await.unwrap();
            assert!(position >= before, "{position:?} short of {before:?}");
        }
        let b = others(&group, a)[0];
        let refused = group.replica(b).confirm(WITHIN).await;
        assert!(
            matches!(refused, Err(GetError::NotPrimaryReplica { leader: Some(l) }) if l == a),
            "{refused:?}"
        );
    });
}

/// A probe that arrives while a round is in flight is not answered by that round, whose
/// acknowledgements may predate it, but by one sent after it arrived (`spec/freshness`,
/// `probe_shares_round`): with every round's answers held 1.5 s, a probe sent 0.5 s into
/// another's round is answered no sooner than 1.5 s after it was sent.
#[test]
fn a_probe_arriving_while_a_round_is_in_flight_waits_for_the_next_round() {
    run(async {
        let group = Group::start(Setup::paused(52)).await;
        let a = group.wait_primary(None).await;
        group.write(a, "k", "1").await.unwrap();
        group.wait_all_applied(a).await;
        // No round but the probes' own from here.
        group.replica(a).raft().runtime_config().heartbeat(false);
        tokio::time::sleep(Duration::from_millis(100)).await;
        const HELD: Duration = Duration::from_millis(1_500);
        for o in others(&group, a) {
            group.net.set(a, o, Link::Slow(HELD));
        }
        let delivered = group.net.empty_appends();
        let probe = || {
            let replica = running(&group, a);
            tokio::spawn(async move {
                let sent = Instant::now();
                let answered = replica.confirm(Duration::from_secs(120)).await;
                (answered, sent, Instant::now())
            })
        };
        let first = probe();
        while group.net.empty_appends() < delivered + 2 {
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
        tokio::time::sleep(Duration::from_millis(500)).await;
        let second = probe();
        for (answered, sent, at) in [first.await.unwrap(), second.await.unwrap()] {
            assert!(answered.is_ok(), "{answered:?}");
            let waited = at - sent;
            assert!(waited >= HELD, "answered {waited:?} after it was sent");
        }
    });
}

/// A Primary Replica newly elected whose rounds succeed while its no-op reaches no other Data
/// Replica answers no probe: a Confirmation's position commits before it is given out
/// (`spec/freshness`, `probe_before_noop`). Once its entries go through, it answers at or past
/// the no-op.
#[test]
fn a_primary_replica_answers_a_probe_only_once_its_no_op_committed() {
    run(async {
        let group = Group::start(Setup::paused(53)).await;
        let a = group.wait_primary(None).await;
        group.write(a, "k", "1").await.unwrap();
        group.wait_all_applied(a).await;
        let b = others(&group, a)[0];
        for o in others(&group, b) {
            group.net.set(b, o, Link::NoEntries);
        }
        group.transfer(a, b).await;
        let term = group
            .replica(b)
            .raft()
            .metrics()
            .borrow_watched()
            .current_term;
        // A round of its own does succeed: heartbeats reach the other Data Replicas.
        let rounds = group.net.empty_appends();
        let refused = group.replica(b).confirm(WITHIN).await;
        assert!(group.net.empty_appends() > rounds, "no round was sent");
        assert!(
            matches!(refused, Err(GetError::NoReadBarrier)),
            "{refused:?}"
        );
        assert!(
            committed(&group, b).primary_term < term,
            "the no-op committed"
        );
        group.net.heal();
        let position = group.replica(b).confirm(WITHIN).await.unwrap();
        assert_eq!(position.primary_term, term);
        assert!(committed(&group, b) >= position);
    });
}

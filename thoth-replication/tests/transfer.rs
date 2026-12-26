//! A planned hand-over of the Primary Replica ([`Replica::hand_over`]) to a Data Replica that was
//! restarted or power-cut (thoth-ng-5eyq.30): it completes within one election timeout, by the
//! hand-over alone, never by an election the old Primary Replica wins; and the hand-over that
//! comes first in a change taking the Primary Replica out of the Data Replicas
//! (thoth-ng-5eyq.29). Each test runs on one thread in paused time, a function of its seed.
//!
//! [`Replica::hand_over`]: thoth_replication::group::Replica::hand_over
mod common;
mod harness;

use harness::*;
use openraft::ServerState;
use std::collections::BTreeSet;
use std::time::Duration;
use thoth_replication::group::{HandOverError, MembershipError, NodeId, WriteError};

/// The longest election timeout of a Shard's group (`group::config`).
const ELECTION_TIMEOUT: Duration = Duration::from_secs(4);

fn other(group: &Group, not: NodeId) -> NodeId {
    group.ids().into_iter().find(|&id| id != not).unwrap()
}

/// Hands the Primary Replica's role from `from` to `to` and checks that `to` takes it within one
/// election timeout, in the next Primary term: the hand-over's, not an election's after it.
async fn hands_over_in_time(group: &Group, from: NodeId, to: NodeId) {
    let term = group.metrics(from).current_term;
    let started = tokio::time::Instant::now();
    let handed = group.replica(from).hand_over(to, ELECTION_TIMEOUT).await;
    assert_eq!(handed, Ok(()), "Replica {from}: {:?}", group.metrics(from));
    assert!(
        started.elapsed() < ELECTION_TIMEOUT,
        "{:?}",
        started.elapsed()
    );
    assert_eq!(group.metrics(to).state, ServerState::Leader);
    assert_eq!(group.metrics(to).current_term, term + 1, "one term on");
    assert_eq!(group.wait_primary(Some(from)).await, to);
}

/// Restarted, caught up on writes made since, then handed the role.
#[test]
fn a_hand_over_to_a_data_replica_restarted_then_caught_up_completes_within_an_election_timeout() {
    run(async {
        let mut group = Group::start(Setup::paused(51)).await;
        let p = group.wait_primary(None).await;
        let d = other(&group, p);
        group.write(p, "a", "1").await.unwrap();
        group.wait_all_applied(p).await;
        group.stop_member(d).await;
        group.start_member(d).await;
        group.write(p, "b", "1").await.unwrap();
        group.wait_all_applied(p).await;
        hands_over_in_time(&group, p, d).await;
        group.write(d, "c", "1").await.unwrap();
    });
}

/// Restarted holding every entry, no write since: only heartbeats reach it before the hand-over.
#[test]
fn a_hand_over_to_a_data_replica_restarted_holding_every_entry_completes_within_an_election_timeout(
) {
    run(async {
        let mut group = Group::start(Setup::paused(52)).await;
        let p = group.wait_primary(None).await;
        let d = other(&group, p);
        group.write(p, "a", "1").await.unwrap();
        group.wait_all_applied(p).await;
        group.stop_member(d).await;
        group.start_member(d).await;
        group.wait_all_applied(p).await;
        // A few heartbeats.
        tokio::time::sleep(Duration::from_secs(3)).await;
        hands_over_in_time(&group, p, d).await;
        group.write(d, "c", "1").await.unwrap();
    });
}

/// Restarted, then handed the role at once, before any message from the Primary Replica.
#[test]
fn a_hand_over_to_a_data_replica_right_after_its_restart_completes_within_an_election_timeout() {
    run(async {
        let mut group = Group::start(Setup::paused(54)).await;
        let p = group.wait_primary(None).await;
        let d = other(&group, p);
        group.write(p, "a", "1").await.unwrap();
        group.wait_all_applied(p).await;
        group.stop_member(d).await;
        group.start_member(d).await;
        hands_over_in_time(&group, p, d).await;
        group.write(d, "c", "1").await.unwrap();
    });
}

/// Power cut, back on, then handed the role at once.
#[test]
fn a_hand_over_to_a_data_replica_right_after_a_power_cut_completes_within_an_election_timeout() {
    run(async {
        let setup = Setup {
            power: true,
            ..Setup::paused(53)
        };
        let mut group = Group::start(setup).await;
        let p = group.wait_primary(None).await;
        let d = other(&group, p);
        group.write(p, "a", "1").await.unwrap();
        group.wait_all_applied(p).await;
        group.power_cut(d, false).await.unwrap();
        group.wait_all_applied(p).await;
        hands_over_in_time(&group, p, d).await;
        group.write(d, "c", "1").await.unwrap();
    });
}

/// A Data Replica that is down is not handed the role: the hand-over says so in time, and this
/// Replica goes on as the Primary Replica.
#[test]
fn a_hand_over_to_a_data_replica_that_is_down_is_refused_in_time_and_the_primary_replica_goes_on() {
    run(async {
        let mut group = Group::start(Setup::paused(55)).await;
        let p = group.wait_primary(None).await;
        let d = other(&group, p);
        group.write(p, "a", "1").await.unwrap();
        group.wait_all_applied(p).await;
        group.stop_member(d).await;
        let started = tokio::time::Instant::now();
        let within = Duration::from_secs(2);
        let handed = group.replica(p).hand_over(d, within).await;
        assert_eq!(handed, Err(HandOverError::Unheard));
        assert!(started.elapsed() <= within + Duration::from_millis(100));
        group.write(p, "b", "1").await.unwrap();
        // Only the Primary Replica hands the role over.
        let o = (group.ids().into_iter())
            .find(|&id| id != p && id != d)
            .unwrap();
        let handed = group.replica(o).hand_over(p, within).await;
        assert_eq!(handed, Err(HandOverError::NotPrimaryReplica));
    });
}

/// A change of the Data Replicas that takes the Primary Replica out, keeping it as a Search-only
/// Replica (thoth-ng-5eyq.29): proposed through it, it first hands the role to a Data Replica that
/// stays, in the next Primary term, without an election, and proposes nothing if that one does not
/// take it; proposed through the new Primary Replica, it commits, and the Replica taken out
/// follows it and answers no write.
#[test]
fn a_change_that_takes_the_primary_replica_out_of_the_data_replicas_hands_the_role_over_first() {
    run(async {
        let group = Group::start(Setup::paused(58)).await;
        let old = group.wait_primary(None).await;
        group.write(old, "a", "1").await.unwrap();
        group.wait_all_applied(old).await;
        let stay: BTreeSet<NodeId> = group.ids().into_iter().filter(|&id| id != old).collect();
        let (term, replica) = (group.metrics(old).current_term, group.replica(old));
        let membership = || *group.metrics(old).membership_config.log_id();
        let before = membership();
        let within = Duration::from_secs(2);
        group.net.isolate(old, group.ids());
        let changed = replica
            .change_data_replicas(stay.clone(), true, within)
            .await;
        assert_eq!(
            changed,
            Err(MembershipError::HandOver(HandOverError::Unheard))
        );
        assert_eq!(membership(), before, "nothing proposed");
        group.net.heal();
        let changed = replica
            .change_data_replicas(stay.clone(), true, ELECTION_TIMEOUT)
            .await;
        let Err(MembershipError::HandedOver { to: new }) = changed else {
            panic!("{changed:?}");
        };
        assert!(stay.contains(&new), "{new}");
        assert_eq!(group.metrics(new).current_term, term + 1, "one term on");
        assert_eq!(membership(), before, "nothing proposed");
        let changed = group
            .replica(new)
            .change_data_replicas(stay.clone(), true, ELECTION_TIMEOUT);
        assert_eq!(changed.await, Ok(()));
        let m = group.metrics(old).committed_membership_config;
        assert_eq!(m.membership().voter_ids().collect::<BTreeSet<_>>(), stay);
        assert!(m.membership().non_write_voter_ids().any(|id| id == old));
        assert_eq!(group.wait_primary(Some(old)).await, new);
        assert_eq!(group.metrics(new).current_term, term + 1, "no election");
        let refused = group.write(old, "b", "1").await;
        assert!(
            matches!(refused, Err(WriteError::NotPrimaryReplica { .. })),
            "{refused:?}"
        );
        group.write(new, "c", "1").await.unwrap();
        group.wait_all_applied(new).await;
    });
}

/// The Data Replica that stays furthest along is cut off: a change that takes the Primary Replica
/// out tries it first, then hands the role to the other one that stays, all within its bound
/// (thoth-ng-5eyq.29).
#[test]
fn a_change_that_takes_the_primary_replica_out_hands_the_role_to_another_data_replica_if_the_furthest_along_is_cut_off(
) {
    run(async {
        let group = Group::start(Setup::paused(59)).await;
        let old = group.wait_primary(None).await;
        group.write(old, "a", "1").await.unwrap();
        group.wait_all_applied(old).await;
        let stay: BTreeSet<NodeId> = group.ids().into_iter().filter(|&id| id != old).collect();
        let (ahead, behind) = (*stay.first().unwrap(), *stay.last().unwrap());
        // `behind` hears heartbeats and takes no entry: `ahead` alone holds the writes.
        group.net.set(old, behind, Link::NoEntries);
        for op in ["b", "c", "d"] {
            group.write(old, op, "1").await.unwrap();
        }
        let matched = group.metrics(old).replication.unwrap();
        assert!(matched[&ahead] > matched[&behind], "{matched:?}");
        group.net.set(old, behind, Link::Up);
        group.net.isolate(ahead, group.ids());
        let (term, started) = (group.metrics(old).current_term, tokio::time::Instant::now());
        let within = 2 * ELECTION_TIMEOUT;
        let changed = group.replica(old).change_data_replicas(stay, true, within);
        assert_eq!(
            changed.await,
            Err(MembershipError::HandedOver { to: behind })
        );
        assert!(started.elapsed() <= within, "{:?}", started.elapsed());
        assert_eq!(group.metrics(behind).current_leader, Some(behind));
        assert_eq!(group.metrics(behind).current_term, term + 1, "one term on");
        group.net.heal();
        group.write(behind, "e", "1").await.unwrap();
    });
}

/// A hand-over returns within its bound though its Raft takes no call: openraft's API channel
/// full, the Raft's core stuck (held here on a thread of the runtime, as on a disk that hangs),
/// where each trigger waits for room. A planned stop waits for nothing longer. On a group's
/// threads: a core held on the one thread of a paused test would hold the test too.
#[test]
fn a_hand_over_returns_within_its_bound_though_its_raft_takes_no_call() {
    run_threaded(async {
        let mut setup = Setup::threaded(57);
        let config = (*setup.config).clone();
        setup.config = std::sync::Arc::new(openraft::Config {
            api_channel_size: Some(2),
            ..config
        });
        let group = Group::start(setup).await;
        let p = group.wait_primary(None).await;
        let d = other(&group, p);
        group.write(p, "a", "1").await.unwrap();
        group.wait_all_applied(p).await;
        let raft = group.replica(p).raft();
        let (release, held) = std::sync::mpsc::channel::<()>();
        raft.external_request(move |_| {
            let _ = held.recv();
        })
        .await
        .unwrap();
        let full = Duration::from_millis(100);
        while tokio::time::timeout(full, raft.trigger().heartbeat())
            .await
            .is_ok()
        {}
        let started = std::time::Instant::now();
        let within = Duration::from_secs(1);
        let handing = group.replica(p).hand_over(d, within);
        let handed = tokio::time::timeout(within * 10, handing).await;
        release.send(()).unwrap();
        assert_eq!(handed, Ok(Err(HandOverError::Unheard)));
        assert!(started.elapsed() < within * 2, "{:?}", started.elapsed());
        // Its core goes on once it is let go.
        let p = group.wait_primary(None).await;
        group.write(p, "b", "1").await.unwrap();
    });
}

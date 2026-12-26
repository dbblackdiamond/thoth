//! A Primary Replica that loses a majority of its Data Replicas steps down, as the Catalog's Leader
//! does (INVARIANTS.md RG3, thoth-ng-5eyq.6): it answers the writes it proposed and stops leading,
//! where openraft 0.10 alone would lead on, its pending writes waiting until it hears of a later
//! Primary term; and one that a Membership change took out of the Data Replicas
//! (thoth-ng-5eyq.29). One thread in paused time, as the other group tests.
mod common;
mod harness;

use harness::*;
use std::collections::BTreeSet;
use std::time::Duration;
use thoth_replication::group::{GetError, NodeId, WriteError, QUORUM_LOST_AFTER};

#[test]
fn a_primary_replica_losing_both_other_data_replicas_steps_down_and_answers_its_pending_writes() {
    run(async {
        let group = Group::start(Setup::paused(5)).await;
        for id in group.ids() {
            tokio::spawn(group.replica(id).step_down(QUORUM_LOST_AFTER));
        }
        let old = group.wait_primary(None).await;
        group.write(old, "before", "1").await.unwrap();
        group.wait_all_applied(old).await;
        group.net.isolate(old, group.ids());
        let (start, beat) = (tokio::time::Instant::now(), Duration::from_secs(1));
        let pending = group.write(old, "pending", "x");
        let pending = tokio::time::timeout(QUORUM_LOST_AFTER + 2 * beat, pending).await;
        assert!(
            matches!(pending, Ok(Err(WriteError::Unknown { .. }))),
            "{pending:?}"
        );
        let waited = start.elapsed();
        assert!(waited >= QUORUM_LOST_AFTER, "answered after {waited:?}");
        // It leads no more: it refuses a write and a get at once, though cut off it hears of
        // no later Primary term.
        let refused = group.write(old, "after", "x").await;
        let refused_now = start.elapsed() - waited < beat;
        assert!(
            matches!(refused, Err(WriteError::NotPrimaryReplica { .. })) && refused_now,
            "{refused:?}"
        );
        let get = group.replica(old).get(b"pk-before", beat).await;
        assert!(
            matches!(get, Err(GetError::NotPrimaryReplica { .. })),
            "{get:?}"
        );
        // The other two elected one of theirs meanwhile; healed, the old one follows it, and
        // the write it never committed is nowhere.
        let new = group.wait_primary(Some(old)).await;
        group.net.heal();
        group.write(new, "healed", "y").await.unwrap();
        group.wait_all_applied(new).await;
        assert_eq!(records(&group.shard(old)), records(&group.shard(new)));
        let pk = b"pk-pending";
        assert!(group.shard(new).get(pk).unwrap().is_none());
    });
}

/// A Membership change that takes the Primary Replica out of the Data Replicas and keeps it as a
/// Search-only Replica, made through openraft itself, as a Primary Replica that stays could leave
/// it to one that does not (thoth-ng-5eyq.29): once it commits, that Replica answers no write, get
/// or probe, before its step-down hands the role over too, and a Data Replica that stays becomes
/// the Primary Replica, where openraft (0.10.2) alone lets a Search-only Replica lead on.
#[test]
fn a_primary_replica_taken_out_of_the_data_replicas_answers_no_write_or_get_and_one_that_stays_leads(
) {
    run(async {
        let group = Group::start(Setup::paused(6)).await;
        let old = group.wait_primary(None).await;
        for id in group.ids().into_iter().filter(|&id| id != old) {
            tokio::spawn(group.replica(id).step_down(QUORUM_LOST_AFTER));
        }
        group.write(old, "before", "1").await.unwrap();
        let stay: BTreeSet<NodeId> = group.ids().into_iter().filter(|&id| id != old).collect();
        let raft = group.replica(old).raft();
        raft.change_membership(stay.clone(), true).await.unwrap();
        let membership = group.metrics(old).committed_membership_config;
        let membership = membership.membership();
        assert_eq!(membership.voter_ids().collect::<BTreeSet<_>>(), stay);
        assert!(membership.non_write_voter_ids().any(|id| id == old));
        // Its step-down not started yet: what it answers between the commit and the hand-over.
        let beat = Duration::from_secs(1);
        let write = group.write(old, "after", "x").await;
        assert!(
            matches!(write, Err(WriteError::NotPrimaryReplica { .. })),
            "{write:?}"
        );
        let get = group.replica(old).get(b"pk-before", beat).await;
        assert!(
            matches!(get, Err(GetError::NotPrimaryReplica { .. })),
            "{get:?}"
        );
        let probe = group.replica(old).confirm(beat).await;
        assert!(
            matches!(probe, Err(GetError::NotPrimaryReplica { .. })),
            "{probe:?}"
        );
        let started = tokio::time::Instant::now();
        tokio::spawn(group.replica(old).step_down(QUORUM_LOST_AFTER));
        let new = group.wait_primary(Some(old)).await;
        assert!(stay.contains(&new), "{new}");
        assert_ne!(group.metrics(old).state, openraft::ServerState::Leader);
        // Handed over, not elected once an election timeout (3 to 4 s) passed without a word.
        let took = started.elapsed();
        assert!(took < Duration::from_secs(3), "{took:?}");
        group.write(new, "after", "y").await.unwrap();
        group.wait_all_applied(new).await;
        assert_eq!(records(&group.shard(old)), records(&group.shard(new)));
    });
}

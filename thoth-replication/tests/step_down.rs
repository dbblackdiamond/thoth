//! A Primary Replica that loses a majority of its Data Replicas steps down, as the Catalog's Leader
//! does (INVARIANTS.md RG3, thoth-ng-5eyq.6): it answers the writes it proposed and stops leading,
//! where openraft 0.10 alone would lead on, its pending writes waiting until it hears of a later
//! Primary term; and one that a Membership change took out of the Data Replicas
//! (thoth-ng-5eyq.29). One thread in paused time, as the other group tests.
mod common;
mod harness;

use harness::*;
use openraft::{EntryPayload, RaftLogReader};
use std::cell::Cell;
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

/// Changes of the Data Replicas that keep the Primary Replica (thoth-ng-5eyq.29): another Data
/// Replica replaced by a Search-only Replica, through openraft's joint step, then added back as a
/// Data Replica, with writes and exact gets through the Primary Replica throughout and none
/// refused, and every Replica's step-down running: neither leaves its post a Primary Replica that
/// stays a Data Replica.
#[test]
fn changes_of_the_data_replicas_that_keep_the_primary_replica_refuse_none_of_its_writes_or_gets() {
    run(async {
        let mut group = Group::start(Setup::paused(7)).await;
        let p = group.wait_primary(None).await;
        group.write(p, "before", "1").await.unwrap();
        group.add_search_only(p, 4).await;
        for id in group.ids() {
            tokio::spawn(group.replica(id).step_down(QUORUM_LOST_AFTER));
        }
        let (term, from) = (
            group.metrics(p).current_term,
            group.metrics(p).last_log_index,
        );
        let out = (group.ids().into_iter()).find(|&id| id != p && id != 4);
        let out = out.unwrap();
        let replaced: BTreeSet<NodeId> = group.ids().into_iter().filter(|&id| id != out).collect();
        let within = Duration::from_secs(10);
        for voters in [replaced, group.ids()] {
            let done = Cell::new(false);
            let change = async {
                let changed = group
                    .replica(p)
                    .change_data_replicas(voters.clone(), true, within);
                let changed = changed.await;
                done.set(true);
                changed
            };
            let load = async {
                let mut n = 0;
                while !done.get() {
                    let op = format!("load-{}-{n}", voters.len());
                    group.write(p, &op, "x").await.unwrap();
                    let pk = format!("pk-{op}");
                    let got = group.replica(p).get(pk.as_bytes(), within).await.unwrap();
                    assert!(got.is_some(), "{op}");
                    n += 1;
                }
                n
            };
            let (changed, n) = tokio::join!(change, load);
            assert_eq!(changed, Ok(()));
            assert!(n > 0);
            let m = group.metrics(p).committed_membership_config;
            assert_eq!(m.membership().voter_ids().collect::<BTreeSet<_>>(), voters);
        }
        // The replacement went through a joint Membership, both sets of Data Replicas at once.
        let mut wal = group.members[&p].wal.clone().unwrap();
        let entries = wal.try_get_log_entries(from.unwrap()..).await.unwrap();
        let joint = entries.iter().filter(|e| match &e.payload {
            EntryPayload::Membership(m) => m.get_joint_config().len() > 1,
            _ => false,
        });
        assert!(joint.count() > 0);
        assert_eq!(group.metrics(p).current_term, term, "no election");
        assert_eq!(group.wait_primary(None).await, p);
        group.write(p, "after", "1").await.unwrap();
        group.wait_all_applied(p).await;
    });
}

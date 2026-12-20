//! A Primary Replica that loses a majority of its Data Replicas steps down, as the Catalog's Leader
//! does (INVARIANTS.md RG3, thoth-ng-5eyq.6): it answers the writes it proposed and stops leading,
//! where openraft 0.10 alone would lead on, its pending writes waiting until it hears of a later
//! Primary term. One thread in paused time, as the other group tests.
mod common;
mod harness;

use harness::*;
use std::time::Duration;
use thoth_replication::group::{GetError, WriteError, QUORUM_LOST_AFTER};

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

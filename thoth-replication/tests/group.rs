//! A Shard's Replication group of three Data Replicas in one process (thoth-ng-5eyq.3): a write
//! commits on a majority, reaches each Engine only once committed, and is acknowledged once the
//! Primary Replica's Engine applied it (INVARIANTS.md RS1, RS2). Each test runs on one thread in
//! paused time with a group's own configuration (heartbeat 1 s, election timeout 3 to 4 s), so it
//! is a function of its seed, except those that need a group's threads.
mod common;
mod harness;

use harness::*;
use openraft::EmptyNode;
use std::collections::{BTreeMap, BTreeSet};
use std::sync::atomic::Ordering;
use std::sync::Arc;
use std::time::Duration;
use thoth_engine::log::Engine;
use thoth_engine::vector::kmeans::Rng;
use thoth_format::RecordBody;
use thoth_replication::group::{self, Budget, NodeId, Proposal, WriteError};

/// The `BatchCommit` entry ids of a Canonical log, in Seq order.
fn entries(records: &[thoth_format::LogRecord]) -> Vec<(u64, u64)> {
    records
        .iter()
        .filter_map(|r| match &r.body {
            RecordBody::BatchCommit(c) => c.entry.map(|e| (e.primary_term, e.index)),
            _ => None,
        })
        .collect()
}

#[test]
fn an_acknowledged_write_is_on_every_replica_at_the_same_seqs() {
    run(async {
        let group = Group::start(Setup::paused(1)).await;
        let primary = group.wait_primary(None).await;
        // Fifteen Batches, five retries of them, and one Op id with other content.
        let mut acks = Vec::new();
        for i in 0..20 {
            let (op, value) = (format!("op-{}", i % 15), format!("v{}", i % 15));
            let written = match i < 15 {
                true => group.write(primary, &op, &value).await,
                false => group.propose(primary, &op, mutations(&op, &value)).await,
            };
            acks.push((op, written.unwrap()));
        }
        for (i, (op, retried)) in acks[15..].iter().enumerate() {
            assert!(retried.appended.deduped, "{op}");
            assert_eq!(retried.appended.ack, acks[i].1.appended.ack, "{op}");
        }
        let conflict = group.write(primary, "op-3", "other").await;
        assert!(
            matches!(conflict, Err(WriteError::OpIdConflict { .. })),
            "{conflict:?}"
        );
        group.wait_all_applied(primary).await;
        let logs: Vec<_> = (1..=3).map(|id| records(&group.shard(id))).collect();
        assert!(!logs[0].is_empty());
        assert_eq!(logs[0], logs[1]);
        assert_eq!(logs[0], logs[2]);
        let ids = entries(&logs[0]);
        assert!(
            ids.windows(2).all(|w| w[0] < w[1]),
            "applied in order: {ids:?}"
        );
        let mut keys: Vec<String> = (0..15).map(|i| format!("pk-op-{i}")).collect();
        keys.push("pk-shared".to_owned());
        let reads: Vec<_> = (1..=3).map(|id| reads(&group.shard(id), &keys)).collect();
        assert_eq!(reads[0], reads[1]);
        assert_eq!(reads[0], reads[2]);
        let starts = logs[0]
            .iter()
            .filter(|r| matches!(r.body, RecordBody::BatchStart(_)));
        assert_eq!(starts.count(), 15);
        for (op, written) in acks {
            let ack = written.appended.ack;
            let at = logs[0].iter().find(|r| r.seq == ack.first_seq).unwrap();
            assert!(
                matches!(at.body, RecordBody::BatchStart(_)),
                "{op}: {ack:?}"
            );
        }
    });
}

/// The Seq range of the Batch written under `op` in `records`.
fn batch_of(records: &[thoth_format::LogRecord], op: &str) -> Option<(u64, u64)> {
    let start = records.iter().position(|r| match &r.body {
        RecordBody::BatchStart(s) => s.op_id == op.as_bytes(),
        _ => false,
    })?;
    let commit = (records[start..].iter())
        .find(|r| matches!(r.body, RecordBody::BatchCommit(_)))
        .unwrap();
    Some((records[start].seq, commit.seq))
}

fn others(group: &Group, of: u128) -> Vec<u128> {
    group.ids().into_iter().filter(|&id| id != of).collect()
}

#[test]
fn with_one_data_replica_cut_off_writes_go_on_and_it_catches_up_from_the_wal_when_rejoined() {
    run(async {
        let group = Group::start(Setup::paused(2)).await;
        let primary = group.wait_primary(None).await;
        let cut = others(&group, primary)[0];
        group.write(primary, "before", "1").await.unwrap();
        group.wait_all_applied(primary).await;
        group.net.isolate(cut, group.ids());
        for i in 0..10 {
            let written = group.write(primary, &format!("w{i}"), "x").await;
            assert!(written.is_ok(), "{written:?}");
        }
        let behind = records(&group.shard(cut));
        assert!(batch_of(&behind, "w0").is_none());
        group.net.heal();
        let primary = group.wait_primary(None).await;
        group.wait_all_applied(primary).await;
        assert_eq!(records(&group.shard(cut)), records(&group.shard(primary)));
        // From the Replication WAL: no Shard snapshot exists to catch up from.
        assert_eq!(group.metrics(primary).snapshot, None);
    });
}

/// A Data Replica cut off past its election timeout campaigns only by Pre-Vote, which the others
/// refuse while they hear from the Primary Replica: healed, it rejoins under the same Primary
/// Replica and Primary term instead of deposing it (thoth-ng-5eyq.32).
#[test]
fn a_data_replica_cut_off_past_its_election_timeout_rejoins_without_deposing_the_primary_replica() {
    run(async {
        let group = Group::start(Setup::paused(3)).await;
        let primary = group.wait_primary(None).await;
        let term = group.metrics(primary).current_term;
        let cut = others(&group, primary)[0];
        group.net.isolate(cut, group.ids());
        for i in 0..10 {
            tokio::time::sleep(Duration::from_secs(1)).await;
            group.write(primary, &format!("w{i}"), "x").await.unwrap();
        }
        group.net.heal();
        tokio::time::sleep(Duration::from_secs(10)).await;
        assert_eq!(group.primaries(), vec![(primary, term)]);
        group.write(primary, "after", "x").await.unwrap();
        group.wait_all_applied(primary).await;
        assert_eq!(group.metrics(cut).current_term, term);
        assert_eq!(records(&group.shard(cut)), records(&group.shard(primary)));
    });
}

/// A Replica catching up takes hundreds of entries in one `apply`: on one thread, where every
/// wait blocks, it must never wait on tokio's cooperative budget, which only a yield refills.
#[test]
fn a_replica_catching_up_on_three_hundred_entries_in_one_apply_applies_them_all() {
    within(Duration::from_secs(120), || {
        run(async {
            // One AppendEntries carries the whole catch-up.
            let config = openraft::Config {
                max_payload_entries: 1_000,
                ..(*group::config()).clone()
            };
            let setup = Setup {
                config: Arc::new(config.validate().unwrap()),
                ..Setup::paused(10)
            };
            let group = Group::start(setup).await;
            let primary = group.wait_primary(None).await;
            let cut = others(&group, primary)[0];
            group.net.isolate(cut, group.ids());
            for i in 0..300 {
                group.write(primary, &format!("w{i}"), "x").await.unwrap();
            }
            group.net.heal();
            group.wait_all_applied(primary).await;
            assert_eq!(records(&group.shard(cut)), records(&group.shard(primary)));
        })
    });
}

#[test]
fn an_old_primary_replica_cut_off_acknowledges_none_of_its_pending_writes_and_its_engine_never_sees_them(
) {
    run(async {
        let group = Group::start(Setup::paused(3)).await;
        let old = group.wait_primary(None).await;
        group.write(old, "before", "1").await.unwrap();
        group.wait_all_applied(old).await;
        let committed = group.metrics(old).local_committed.unwrap().index;
        group.net.isolate(old, group.ids());
        let lost = |i: usize| group.write(old, ["lost-0", "lost-1", "lost-2"][i], "x");
        let elsewhere = async {
            let new = group.wait_primary(Some(old)).await;
            for i in 0..3 {
                group.write(new, &format!("new-{i}"), "y").await.unwrap();
            }
            // Only the old Primary Replica's WAL holds its three writes, none committed.
            let m = group.metrics(old);
            assert_eq!(m.last_log_index, Some(committed + 3));
            assert_eq!(m.local_committed.map(|c| c.index), Some(committed));
            assert!(batch_of(&records(&group.shard(old)), "lost-0").is_none());
            group.net.heal();
            new
        };
        let (lost_0, lost_1, lost_2, new) = tokio::join!(lost(0), lost(1), lost(2), elsewhere);
        for lost in [lost_0, lost_1, lost_2] {
            assert!(
                matches!(lost, Err(WriteError::Unknown { .. })),
                "a write the group never committed is acknowledged: {lost:?}"
            );
        }
        assert_ne!(new, old);
        group.wait_all_applied(new).await;
        let log = records(&group.shard(old));
        assert_eq!(log, records(&group.shard(new)));
        for i in 0..3 {
            assert!(batch_of(&log, &format!("lost-{i}")).is_none());
            let pk = format!("pk-lost-{i}");
            assert!(group.shard(old).get(pk.as_bytes()).unwrap().is_none());
        }
        // Had the old Primary Replica's Operation directory kept a lost Op id, it alone would
        // decide this write with other content an OpIdConflict, and write no Batch.
        group.write(new, "lost-0", "other").await.unwrap();
        group.wait_all_applied(new).await;
        assert_eq!(records(&group.shard(old)), records(&group.shard(new)));
    });
}

/// thoth-ng-5eyq.62: openraft grants a Primary Replica just elected no lease until a majority
/// answers it once, and refuses its writes until then naming no Primary Replica, as it does one
/// cut off, which moved the routing Node's route off it. Written through the moment it sees
/// itself Primary Replica, its answers coming back 300 ms late, it serves the write, as it
/// serves a get, which waits for its Read barrier. Its answers 2 s late, the write is refused
/// naming none after a heartbeat; one whose majority stopped answering refuses so at once.
#[test]
fn a_primary_replica_just_elected_serves_a_write_before_a_majority_answered_it_one_cut_off_names_none(
) {
    run(async {
        let group = &Group::start(Setup::paused(6)).await;
        let a = group.wait_primary(None).await;
        group.write(a, "before", "1").await.unwrap();
        group.wait_all_applied(a).await;
        let beat = Duration::from_millis(group.setup.config.heartbeat_interval);
        // Handed from `from` to `to`, whose messages' answers come back `late`, until `to` sees
        // itself Primary Replica, none of the others having answered it in its term.
        let elect = |from: u128, to: u128, late| async move {
            for o in others(group, to) {
                group.net.set(to, o, Link::Slow(late));
            }
            let trigger = group.replica(from).raft().trigger();
            trigger.transfer_leader(to).await.unwrap();
            let wait = group.replica(to).raft().wait(Some(Duration::from_secs(30)));
            let elected = wait.metrics(|m| m.current_leader == Some(to), "elected");
            let m = elected.await.unwrap();
            assert!(m.last_quorum_acked.is_none(), "{m:?}");
        };
        let b = others(group, a)[0];
        elect(a, b, Duration::from_millis(300)).await;
        let write = group.write(b, "first", "x");
        let get = group.replica(b).get(b"pk-before", 2 * beat);
        let (write, get) = tokio::join!(write, get);
        assert!(matches!(get, Ok(Some(_))), "{get:?}");
        assert!(write.is_ok(), "{write:?}");
        group.net.heal();
        group.wait_all_applied(b).await;
        // No majority answers it within a heartbeat of its election: refused naming none then.
        let c = others(group, b).into_iter().find(|&o| o != a).unwrap();
        elect(b, c, Duration::from_secs(2)).await;
        let sent = tokio::time::Instant::now();
        let write = group.write(c, "unanswered", "x").await;
        let waited = sent.elapsed();
        assert!(
            matches!(write, Err(WriteError::NotPrimaryReplica { leader: None })),
            "{write:?}"
        );
        assert!(waited >= beat, "refused after {waited:?}");
        group.net.heal();
        let wait = group.replica(c).raft().wait(Some(Duration::from_secs(30)));
        let answered = wait.metrics(|m| m.last_quorum_acked.is_some(), "answered");
        answered.await.unwrap();
        group.write(c, "answered", "x").await.unwrap();
        // Its majority answering no more, past its lease: refused naming none, at once.
        for o in others(group, c) {
            group.net.set(c, o, Link::Deaf);
        }
        tokio::time::sleep(Duration::from_secs(6)).await;
        let sent = tokio::time::Instant::now();
        let write = group.write(c, "lapsed", "x").await;
        assert!(
            matches!(write, Err(WriteError::NotPrimaryReplica { leader: None })),
            "{write:?}"
        );
        assert!(sent.elapsed() < beat, "refused after {:?}", sent.elapsed());
    });
}

#[test]
fn a_write_whose_answer_was_lost_returns_its_original_seq_range_through_the_new_primary_replica() {
    run(async {
        let group = Group::start(Setup::paused(4)).await;
        let old = group.wait_primary(None).await;
        group.write(old, "before", "1").await.unwrap();
        group.wait_all_applied(old).await;
        // The old Primary Replica's messages arrive, the answers to them never do.
        for other in others(&group, old) {
            group.net.set(old, other, Link::Deaf);
        }
        let index = group.metrics(old).last_log_index.unwrap() + 1;
        let unanswered = group.write(old, "lost-answer", "v");
        let elsewhere = async {
            for other in others(&group, old) {
                let wait = group.replica(other).raft().wait(None);
                wait.log_index_at_least(Some(index), "held").await.unwrap();
            }
            group.net.isolate(old, group.ids());
            group.wait_primary(Some(old)).await
        };
        let new = tokio::select! {
            answer = unanswered => panic!("answered while its answers are lost: {answer:?}"),
            new = elsewhere => new,
        };
        let retried = group.write(new, "lost-answer", "v").await.unwrap();
        group.wait_applied(new, index).await;
        let original = batch_of(&records(&group.shard(new)), "lost-answer").unwrap();
        assert!(retried.appended.deduped);
        let ack = retried.appended.ack;
        assert_eq!((ack.first_seq, ack.last_seq), original);
        group.net.heal();
        group.wait_all_applied(new).await;
        assert_eq!(records(&group.shard(old)), records(&group.shard(new)));
    });
}

#[test]
fn an_entry_that_fails_to_apply_stops_the_later_ones_on_every_replica_and_is_reported() {
    run(async {
        let group = Group::start(Setup::paused(5)).await;
        let primary = group.wait_primary(None).await;
        group.write(primary, "good", "1").await.unwrap();
        group.wait_all_applied(primary).await;
        let bad_index = group.metrics(primary).last_log_index.unwrap() + 3;
        // Two writes, frames no Replica decodes, and a write right behind them, proposed at once:
        // the first two may still be in flight in the Engine when the third is refused.
        let bad = Proposal {
            op_id: b"bad".to_vec(),
            frames: vec![0xff; 32],
            proposed_at_ms: EPOCH_MS,
            op_id_retention_ms: RETENTION.as_millis() as u64,
            held: Default::default(),
        };
        let raft = group.replica(primary).raft();
        let (a, b, bad, later) = tokio::join!(
            group.write(primary, "a", "1"),
            group.write(primary, "b", "1"),
            raft.client_write(bad),
            group.write(primary, "later", "2")
        );
        assert!(a.is_ok() && b.is_ok(), "{a:?} {b:?}");
        assert!(bad.is_err(), "{bad:?}");
        assert!(later.is_err(), "{later:?}");
        let log = records(&group.shard(primary));
        for id in 1..=3 {
            let wait = group.replica(id).raft().wait(Some(Duration::from_secs(60)));
            let stopped = wait.metrics(|m| m.running_state.is_err(), "stopped").await;
            let why = stopped.unwrap().running_state.unwrap_err().to_string();
            assert!(why.contains("failed to apply"), "{why}");
            // Its Engine refused the entry itself: kept, for the Server to tell from a disk.
            let refused = group.replica(id).halted().unwrap_or_default();
            assert!(refused.contains(&format!(".{bad_index}: ")), "{refused}");
            // Applied through the entry before the failed one, and not one past it.
            let at = group.shard(id).applied().unwrap().entry.unwrap();
            assert_eq!(at.index, bad_index - 1);
            assert_eq!(records(&group.shard(id)), log);
            assert_eq!(group.replica(id).applying(), (0, 0));
        }
        assert!(batch_of(&log, "b").is_some() && batch_of(&log, "later").is_none());
    });
}

/// Pins why a Replica halted by a refusal stops no Node (RS2): a write through
/// [`group::Replica::write`] that an Engine of its release would refuse at apply, for the entry
/// alone, is refused before it is proposed, so within one release no committed entry is. The
/// group proposes nothing for any of them and goes on serving.
#[test]
fn each_refusal_an_engine_decides_from_an_entry_alone_is_refused_before_a_write_is_proposed() {
    use thoth_engine::log::{AppendError, RESERVED_OP_ID_PREFIX};
    use thoth_format::limits::{MAX_BATCH_BYTES, MAX_BATCH_RECORDS, MAX_OP_ID_BYTES};
    use thoth_format::{BatchStart, FormatError, Put};
    run(async {
        let group = Group::start(Setup::paused(56)).await;
        let primary = group.wait_primary(None).await;
        group.write(primary, "before", "1").await.unwrap();
        let sized = |pk: &str, bytes: usize| {
            RecordBody::Put(Put {
                pk: pk.into(),
                payload: vec![0; bytes],
                ..match put(pk, "") {
                    RecordBody::Put(p) => p,
                    _ => unreachable!(),
                }
            })
        };
        let half = sized("half", MAX_BATCH_BYTES / 2 + 1);
        let reserved = [RESERVED_OP_ID_PREFIX, b"forged"].concat();
        let start = RecordBody::BatchStart(BatchStart {
            op_id: b"start".to_vec(),
            expected_count: 1,
            payload_hash: [0; 32],
        });
        let cases: Vec<(&str, Vec<u8>, Vec<RecordBody>)> = vec![
            ("empty Op id", vec![], vec![put("a", "1")]),
            ("reserved Op id", reserved.clone(), vec![put("a", "1")]),
            (
                "Op id over its limit",
                vec![b'o'; MAX_OP_ID_BYTES + 1],
                vec![put("a", "1")],
            ),
            (
                "records over their limit",
                b"many".to_vec(),
                vec![put("a", "1"); MAX_BATCH_RECORDS + 1],
            ),
            (
                "record over its limit",
                b"big".to_vec(),
                vec![sized("big", MAX_BATCH_BYTES + 1)],
            ),
            (
                "Batch bytes over their limit",
                b"bytes".to_vec(),
                vec![half.clone(), half],
            ),
            (
                "payload not a map",
                b"payload".to_vec(),
                vec![sized("p", 3)],
            ),
            ("framing", b"framing".to_vec(), vec![start]),
            (
                "an engine record",
                b"marker".to_vec(),
                vec![RecordBody::PrimaryTermMarker { primary_term: 9 }],
            ),
        ];
        let last = group.metrics(primary).last_log_index;
        for (what, op_id, mutations) in cases {
            let written = group
                .replica(primary)
                .write(op_id, mutations, INGEST_WAIT)
                .await;
            let refused = match written {
                Err(WriteError::Refused(e)) => e,
                other => panic!("{what}: {other:?}"),
            };
            let expected = match what {
                "empty Op id" => matches!(refused, AppendError::EmptyOpId),
                "reserved Op id" => matches!(refused, AppendError::ReservedOpId),
                "Op id over its limit" => {
                    matches!(
                        refused,
                        AppendError::Refused(FormatError::OpIdTooLarge { .. })
                    )
                }
                "records over their limit" => {
                    matches!(
                        refused,
                        AppendError::Refused(FormatError::BatchTooLarge { .. })
                    )
                }
                "record over its limit" => {
                    matches!(
                        refused,
                        AppendError::Refused(FormatError::RecordTooLarge { .. })
                    )
                }
                "Batch bytes over their limit" => {
                    matches!(refused, AppendError::BatchBytesTooLarge { .. })
                }
                "payload not a map" => matches!(refused, AppendError::Refused(_)),
                "framing" => matches!(refused, AppendError::NotAMutation),
                _ => matches!(refused, AppendError::EngineRecord),
            };
            assert!(expected, "{what}: {refused:?}");
            assert_eq!(
                group.metrics(primary).last_log_index,
                last,
                "{what}: proposed"
            );
        }
        group.write(primary, "after", "1").await.unwrap();
        for id in group.ids() {
            assert!(group.replica(id).halted().is_none());
        }
    });
}

/// Entries in flight in the Engine when one of them fails there, not at its hand-over: the
/// Engine's writer fails a sync with several handed over. The Replica stops, every entry handed
/// over is answered and leaves the count, and none is applied.
#[test]
fn an_entry_failing_in_the_engine_with_others_in_flight_stops_the_replica_none_left_counted() {
    run_threaded(async {
        let group = Group::start(Setup::threaded(13)).await;
        let primary = group.wait_primary(None).await;
        group.write(primary, "before", "1").await.unwrap();
        group.wait_all_applied(primary).await;
        let slow = others(&group, primary)[0];
        let applied = group.shard(slow).applied();
        group.net.isolate(slow, group.ids());
        for i in 0..10 {
            group.write(primary, &format!("w{i}"), "x").await.unwrap();
        }
        let syncs = &group.members[&slow].engine_fs.syncs;
        let stalled = hold(syncs);
        group.net.heal();
        let replica = group.replica(slow);
        for _ in 0..3_000 {
            if replica.applying().0 >= 5 {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        assert!(replica.applying().0 >= 5, "{:?}", replica.applying());
        syncs.fail(true);
        drop(stalled);
        let wait = replica.raft().wait(Some(Duration::from_secs(30)));
        let stopped = wait.metrics(|m| m.running_state.is_err(), "stopped").await;
        let why = stopped.unwrap().running_state.unwrap_err().to_string();
        assert!(why.contains("failed to apply"), "{why}");
        assert_eq!(replica.applying(), (0, 0));
        assert_eq!(group.shard(slow).applied(), applied);
        syncs.fail(false);
        // The two others go on.
        group.write(primary, "after", "x").await.unwrap();
    });
}

#[test]
fn a_replica_restarted_after_duplicates_past_its_last_batch_matches_one_that_never_restarted() {
    run(async {
        // Replica 2 proposes 45 minutes ahead of the others, inside the hour of retention.
        let setup = Setup {
            skews_ms: vec![0, 45 * 60_000, 0],
            ..Setup::paused(6)
        };
        let mut group = Group::start(setup).await;
        let primary = group.wait_primary(None).await;
        if primary != 1 {
            group.transfer(primary, 1).await;
        }
        group.write(1, "x", "1").await.unwrap();
        // Entries past the last Batch: a blank one at each election, a duplicate and a conflict,
        // which bring Replica 2's time.
        group.transfer(1, 2).await;
        assert!(group.write(2, "x", "1").await.unwrap().appended.deduped);
        let conflict = group.write(2, "x", "other").await;
        assert!(matches!(conflict, Err(WriteError::OpIdConflict { .. })));
        group.wait_all_applied(2).await;
        let last = group.metrics(3).last_applied.unwrap();
        group.stop_member(3).await;
        group.start_member(3).await;
        // Reopened at its last Batch, not past the entries without one.
        let reopened = group.shard(3).applied().unwrap();
        let at = reopened.entry.unwrap();
        let log = records(&group.shard(3));
        assert!(at.index < last.index, "{at:?} {last:?}");
        assert_eq!(entries(&log).last(), Some(&(at.primary_term, at.index)));
        assert_eq!(reopened.seq, batch_of(&log, "x").unwrap().1);
        // Proposed below the time Replica 2 brought: committed at that time, on every Replica.
        group.transfer(2, 1).await;
        group.write(1, "y", "1").await.unwrap();
        assert!(group.write(1, "x", "1").await.unwrap().appended.deduped);
        group.wait_all_applied(1).await;
        let restarted = records(&group.shard(3));
        assert_eq!(restarted, records(&group.shard(1)));
        assert_eq!(restarted, records(&group.shard(2)));
        let commit_of_y = restarted.iter().rev().find_map(|r| match &r.body {
            RecordBody::BatchCommit(c) => Some(c.committed_at_ms),
            _ => None,
        });
        assert!(commit_of_y.unwrap() >= EPOCH_MS + 45 * 60_000);
    });
}

/// The Engine's ingest bytes of [`behind_a_stalled_engine`]: less than a maximal Batch, which a
/// configuration must hold, and far more than any entry here.
const INGEST: u64 = 2 << 20;

fn ingesting(seed: u64) -> Setup {
    let mut setup = Setup::threaded(seed);
    setup.engine.memory.ingest_bytes = INGEST;
    setup
}

/// Cuts a Data Replica of `group` off while `n` entries of some 16 KiB commit, holds its Engine on
/// its disk, and reaches it again: its Replication WAL holds them all, it has heard that they are
/// committed, and, the first message's applied, openraft has it apply the others at once, of which
/// it has loaded what it may while its Engine answers none. The Replica, the last entry, and what
/// holds its Engine.
async fn behind_a_stalled_engine(group: &Group, n: usize) -> (NodeId, u64, Held<'_>) {
    let primary = group.wait_primary(None).await;
    group.write(primary, "before", "1").await.unwrap();
    group.wait_all_applied(primary).await;
    let slow = others(group, primary)[0];
    group.net.isolate(slow, group.ids());
    let value = "x".repeat(8 << 10);
    for i in 0..n {
        let written = group.write(primary, &format!("w{i}"), &value).await;
        written.unwrap();
    }
    let last = group.metrics(primary).last_log_index.unwrap();
    let wal = &group.members[&slow].wal_fs;
    let stalled = hold(&group.members[&slow].engine_fs.syncs);
    wal.longest_read.store(0, Ordering::SeqCst);
    wal.read.store(0, Ordering::SeqCst);
    group.net.heal();
    let raft = group.replica(slow).raft();
    let heard = |m: &openraft::RaftMetrics<_>| m.local_committed.is_some_and(|c| c.index >= last);
    let wait = raft.wait(Some(Duration::from_secs(60)));
    wait.metrics(heard, "committed").await.unwrap();
    // A message carries 64 entries at most. One sync at a time passes until it applies more, then
    // none, until it loads no more.
    let (mut read, mut before) = (0, 1);
    while read != before {
        before = read;
        tokio::time::sleep(Duration::from_millis(500)).await;
        read = wal.read.load(Ordering::SeqCst);
        if group.replica(slow).applying().0 <= 64 {
            group.members[&slow].engine_fs.syncs.let_one_pass();
            before = read + 1;
        }
    }
    (slow, last, stalled)
}

/// thoth-ng-5eyq.26.4: a Data Replica that catches up on 2,000 entries, 32 MiB, holds no more of
/// them in memory than its Engine's ingest bytes, which every byte read from its Replication WAL
/// counts against until the Engine answers it, and the one run of 1 MiB that loads past them under
/// the Engine's spare (L10): measured with the Engine answering none, so nothing read is let go of.
/// Fails with openraft handed whole entries: it reads 1,024 at once.
#[test]
fn a_replica_catching_up_holds_no_more_than_its_engine_s_ingest_bytes() {
    run_threaded(async {
        let group = Group::start(ingesting(31)).await;
        let (slow, last, stalled) = behind_a_stalled_engine(&group, 2_000).await;
        let wal = &group.members[&slow].wal_fs;
        // All it read but the entries its Engine answered, which hold 16 KiB each, and some more.
        let applied = group.shard(slow).applied().unwrap().entry.unwrap().index;
        let answered = applied - (last - 2_000);
        let held = wal.read.load(Ordering::SeqCst) - answered * (16 << 10);
        let (entries, handed) = group.replica(slow).applying();
        println!("{held} bytes held at most, {entries} entries of {handed} handed over");
        let most = INGEST + (1 << 20) + answered * 512;
        assert!(held <= most, "{held} bytes held");
        assert!(handed > INGEST / 2, "{handed} bytes: not what it may");
        drop(stalled);
        group.wait_applied(slow, last).await;
        let longest = wal.longest_read.load(Ordering::SeqCst);
        assert!(longest <= 1 << 20, "{longest} bytes read at once");
        let primary = group.wait_primary(None).await;
        assert_eq!(records(&group.shard(slow)), records(&group.shard(primary)));
    });
}

/// An entry damaged on disk once openraft holds its log id and before the Replica loads it stops
/// the Replica there, as one read damaged at any time does: an error of its storage, which names
/// the entry, and nothing at or after it applied; the others go on (RS2, RS4). Fails with openraft
/// handed whole entries, read before the damage, which goes unseen until the next reopen.
#[test]
fn an_entry_damaged_before_it_is_loaded_to_be_applied_stops_the_replica_there() {
    use std::os::unix::fs::FileExt;
    run_threaded(async {
        let group = Group::start(ingesting(32)).await;
        let (slow, last, stalled) = behind_a_stalled_engine(&group, 400).await;
        let segments = std::fs::read_dir(group.members[&slow].wal_dir()).unwrap();
        let segment = segments.map(|f| f.unwrap().path()).max().unwrap();
        let bytes = std::fs::read(&segment).unwrap();
        let at = bytes.windows(4).position(|w| w == b"w390").expect("held");
        let file = std::fs::OpenOptions::new().write(true).open(&segment);
        file.unwrap().write_at(b"W", at as u64).unwrap();
        drop(stalled);
        let replica = group.replica(slow);
        let wait = replica.raft().wait(Some(Duration::from_secs(60)));
        let stopped = wait.metrics(|m| m.running_state.is_err(), "stopped").await;
        let why = stopped.unwrap().running_state.unwrap_err().to_string();
        assert!(why.contains("holds no entry"), "{why}");
        assert_eq!(replica.halted(), None, "its storage's failure");
        assert_eq!(replica.applying(), (0, 0));
        let log = records(&group.shard(slow));
        assert!(batch_of(&log, "w300").is_some(), "stopped too early");
        assert!(batch_of(&log, "w390").is_none(), "applied, of {last}");
        let primary = group.wait_primary(None).await;
        group.write(primary, "after", "x").await.unwrap();
    });
}

/// Two Replicas of one Node, of two groups, each have several loads of 1 MiB to apply, under ingest
/// bytes that hold one: neither holds a share while it waits for its next, but of entries its
/// Engine answers meanwhile, so each gets its turn. Hangs where a Replica keeps the share of the
/// entries it loaded last while it waits, or waits without answering those it handed over.
#[test]
fn replicas_of_one_node_catch_up_under_ingest_bytes_that_hold_one_load() {
    within(Duration::from_secs(120), || {
        run_threaded(async {
            let dir = tempfile::tempdir().unwrap();
            let mut config = engine_config();
            config.memory.ingest_bytes = 3 << 19;
            let engine = |n| Engine::open(&dir.path().join(format!("{n}")), config.clone());
            let engines: Vec<Engine> = (1..=3).map(|n| engine(n).unwrap()).collect();
            let (net, mut groups) = (Net::new(33), Vec::new());
            for g in 0..2 {
                let setup = Setup::threaded(33);
                let mut group = Group::open(setup, Arc::clone(&net), g, Some(&engines));
                group.start_replicas().await;
                group.initialize().await;
                let primary = group.wait_primary(None).await;
                group.write(primary, "before", "1").await.unwrap();
                groups.push((group, primary));
            }
            let leads = |id: &NodeId| groups.iter().any(|(_, p)| p == id);
            let slow = (1..=3).find(|id| !leads(id)).unwrap();
            net.isolate(slow, [1, 2, 3]);
            // Some 32 KiB each.
            let value = "x".repeat(16 << 10);
            for (group, primary) in &groups {
                for i in 0..100 {
                    let written = group.write(*primary, &format!("w{i}"), &value).await;
                    written.unwrap();
                }
            }
            // Held until all is heard committed: past the first message's, each group's entries are
            // then applied in one go.
            let stalled = (groups.iter()).map(|(g, _)| hold(&g.members[&slow].engine_fs.syncs));
            let stalled: Vec<_> = stalled.collect();
            net.heal();
            for (group, primary) in &groups {
                let last = group.metrics(*primary).last_log_index;
                let heard =
                    |m: &openraft::RaftMetrics<_>| m.local_committed.map(|c| c.index) >= last;
                let wait = group
                    .replica(slow)
                    .raft()
                    .wait(Some(Duration::from_secs(60)));
                wait.metrics(heard, "committed").await.unwrap();
            }
            drop(stalled);
            for (group, primary) in &groups {
                let last = group.metrics(*primary).last_log_index.unwrap();
                group.wait_applied(slow, last).await;
                let log = records(&group.shard(*primary));
                assert_eq!(records(&group.shard(slow)), log);
            }
        })
    });
}

/// What the budget bounds: the writes proposed and not yet answered on the Primary Replica, and
/// the entries each Replica's state machine has handed its Engine. Not the log ids openraft
/// gathers for an apply, nor where each entry of the Replication WAL lies, both held in memory
/// (RS2).
#[test]
fn past_the_ingest_budget_a_write_is_refused_and_a_stalled_engine_holds_no_more_than_it() {
    run_threaded(async {
        let budget = Budget {
            entries: 4,
            bytes: 1 << 20,
        };
        let setup = Setup {
            budget,
            ..Setup::threaded(7)
        };
        let group = Arc::new(Group::start(setup).await);
        let primary = group.wait_primary(None).await;
        group.write(primary, "before", "1").await.unwrap();
        // The Primary Replica's Engine stalls: four writes take the whole budget, and wait.
        let stalled = hold(&group.members[&primary].engine_fs.syncs);
        let proposed = group.metrics(primary).last_log_index.unwrap() + 4;
        let held: Vec<_> = (0..4)
            .map(|i| {
                let group = Arc::clone(&group);
                tokio::spawn(async move { group.write(primary, &format!("held-{i}"), "x").await })
            })
            .collect();
        let wait = group
            .replica(primary)
            .raft()
            .wait(Some(Duration::from_secs(30)));
        wait.log_index_at_least(Some(proposed), "proposed")
            .await
            .unwrap();
        for i in 0..3 {
            let op = format!("refused-{i}");
            let refused =
                tokio::time::timeout(Duration::from_secs(5), group.write(primary, &op, "x"));
            let refused = refused.await;
            assert!(
                matches!(refused, Ok(Err(WriteError::Backpressure { .. }))),
                "{refused:?}"
            );
        }
        let (entries, bytes) = group.replica(primary).applying();
        assert!(entries <= 4 && bytes <= budget.bytes, "{entries} {bytes}");
        drop(stalled);
        for held in held {
            held.await.unwrap().unwrap();
        }
        // A Data Replica catches up on forty entries with its Engine stalled: it hands its Engine
        // its budget, and the rest wait in its Replication WAL.
        let slow = others(&group, primary)[0];
        group.net.isolate(slow, group.ids());
        for i in 0..40 {
            group.write(primary, &format!("w{i}"), "x").await.unwrap();
        }
        let index = group.metrics(primary).last_log_index.unwrap();
        let stalled = hold(&group.members[&slow].engine_fs.syncs);
        group.net.heal();
        let wait = group
            .replica(slow)
            .raft()
            .wait(Some(Duration::from_secs(30)));
        let commit_known =
            |m: &openraft::RaftMetrics<_>| m.local_committed.is_some_and(|c| c.index >= index);
        wait.metrics(commit_known, "committed").await.unwrap();
        // Never past its budget, which one apply takes whole: openraft may hand over a first range
        // of fewer entries, as it hears of the commits, and the next only once the Engine answered
        // that one, so one sync at a time passes until then.
        let since = std::time::Instant::now();
        loop {
            tokio::time::sleep(Duration::from_millis(500)).await;
            let (entries, bytes) = group.replica(slow).applying();
            assert!(entries <= 4 && bytes <= budget.bytes, "{entries} {bytes}");
            if entries == 4 {
                break;
            }
            assert!(since.elapsed() < Duration::from_secs(30), "{entries}");
            group.members[&slow].engine_fs.syncs.let_one_pass();
        }
        assert!(batch_of(&records(&group.shard(slow)), "w39").is_none());
        drop(stalled);
        group.wait_all_applied(primary).await;
        assert_eq!(records(&group.shard(slow)), records(&group.shard(primary)));
    });
}

#[test]
fn a_write_given_up_by_its_caller_holds_its_budget_until_its_entry_is_answered() {
    run(async {
        let setup = Setup {
            budget: Budget {
                entries: 4,
                bytes: 1 << 20,
            },
            ..Setup::paused(11)
        };
        let group = Group::start(setup).await;
        let primary = group.wait_primary(None).await;
        group.write(primary, "before", "1").await.unwrap();
        // Cut off, the Primary Replica commits nothing: four callers give up on their writes.
        group.net.isolate(primary, group.ids());
        for i in 0..4 {
            let op = format!("given-up-{i}");
            let write = group.write(primary, &op, "x");
            assert!(tokio::time::timeout(Duration::from_millis(100), write)
                .await
                .is_err());
        }
        let past = group.write(primary, "past", "x");
        let past = tokio::time::timeout(2 * INGEST_WAIT, past).await;
        assert!(
            matches!(past, Ok(Err(WriteError::Backpressure { .. }))),
            "{past:?}"
        );
        // Back before an election: the entries commit, are answered, and free the budget.
        group.net.heal();
        group.wait_all_applied(primary).await;
        group.write(primary, "after", "x").await.unwrap();
        assert!(batch_of(&records(&group.shard(primary)), "given-up-3").is_some());
    });
}

#[test]
fn a_batch_past_the_budget_in_bytes_is_refused_for_good_not_retryably() {
    run(async {
        let setup = Setup {
            budget: Budget {
                entries: 4,
                bytes: 256,
            },
            ..Setup::paused(12)
        };
        let group = Group::start(setup).await;
        let primary = group.wait_primary(None).await;
        let big = group.write(primary, "big", &"x".repeat(300)).await;
        assert!(
            matches!(big, Err(WriteError::TooLarge { budget: 256, .. })),
            "{big:?}"
        );
        group.write(primary, "small", "x").await.unwrap();
    });
}

/// A Replica restarted reports the Membership its Replication checkpoint holds, replaced by the
/// last change the Replication WAL holds up to its Shard's last Batch, however far back, and
/// openraft takes any later change from the Replication WAL (RS4).
#[test]
fn a_replica_restarted_keeps_its_membership_from_far_back_and_a_change_past_its_last_batch() {
    run(async {
        let mut group = Group::start(Setup::paused(14)).await;
        let primary = group.wait_primary(None).await;
        let membership = |group: &Group, id| group.metrics(id).membership_config;
        // The restarted Replica's Membership, once it has published its metrics, is the group's.
        let same = |group: &Group, id, primary| {
            let wait = group.replica(id).raft().wait(Some(Duration::from_secs(10)));
            let theirs = membership(group, primary);
            async move {
                let mine = wait
                    .metrics(|m| m.membership_config == theirs, "Membership")
                    .await;
                assert!(mine.is_ok(), "{mine:?}");
            }
        };
        // Its Membership more than a window of 64 entries before its last Batch.
        for i in 0..70 {
            group.write(primary, &format!("w{i}"), "x").await.unwrap();
        }
        group.wait_all_applied(primary).await;
        let restarted = others(&group, primary)[0];
        group.stop_member(restarted).await;
        group.start_member(restarted).await;
        same(&group, restarted, primary).await;
        // A change past its last Batch: a learner that never answers.
        let raft = group.replica(primary).raft();
        raft.add_learner(9, EmptyNode {}, false).await.unwrap();
        group.wait_all_applied(primary).await;
        let last_batch = *entries(&records(&group.shard(restarted))).last().unwrap();
        let change = membership(&group, primary).log_id().unwrap();
        assert!(change.index > last_batch.1);
        // Its Engine took the change: its Replication checkpoint holds it.
        let checkpoint = group.shard(restarted).replication_checkpoint().unwrap();
        assert_eq!(checkpoint.membership.unwrap().entry.index, change.index);
        group.stop_member(restarted).await;
        group.start_member(restarted).await;
        same(&group, restarted, primary).await;
        group.write(primary, "after", "x").await.unwrap();
        group.wait_all_applied(primary).await;
        let log = records(&group.shard(primary));
        assert_eq!(records(&group.shard(restarted)), log);
    });
}

/// Two entries committed together, the Primary Replica's Replication WAL durable through the
/// first only: the first write is answered once its Engine applied it, not once the second
/// entry is durable.
#[test]
fn a_write_is_answered_once_applied_not_behind_the_sync_of_an_entry_after_it() {
    run_threaded(async {
        let group = Arc::new(Group::start(Setup::threaded(15)).await);
        let primary = group.wait_primary(None).await;
        group.write(primary, "before", "1").await.unwrap();
        group.wait_all_applied(primary).await;
        let syncs = &group.members[&primary].wal_fs.syncs;
        let stalled = hold(syncs);
        group.net.isolate(primary, group.ids());
        let index = group.metrics(primary).last_log_index.unwrap();
        let write = |op: &'static str| {
            let group = Arc::clone(&group);
            tokio::spawn(async move { group.write(primary, op, "x").await })
        };
        let wait = group
            .replica(primary)
            .raft()
            .wait(Some(Duration::from_secs(10)));
        let first = write("first");
        wait.log_index_at_least(Some(index + 1), "first")
            .await
            .unwrap();
        tokio::time::sleep(Duration::from_millis(50)).await;
        let second = write("second");
        wait.log_index_at_least(Some(index + 2), "second")
            .await
            .unwrap();
        // The sync taken with the first entry alone passes; the second's is held.
        syncs.let_one_pass();
        group.net.heal();
        let first = tokio::time::timeout(Duration::from_secs(5), first).await;
        assert!(matches!(first, Ok(Ok(Ok(_)))), "{first:?}");
        drop(stalled);
        second.await.unwrap().unwrap();
    });
}

#[test]
fn a_replica_applies_an_entry_only_once_its_own_replication_wal_holds_it_durably() {
    run_threaded(async {
        let group = Group::start(Setup::threaded(8)).await;
        let primary = group.wait_primary(None).await;
        group.write(primary, "before", "1").await.unwrap();
        group.wait_all_applied(primary).await;
        let slow = others(&group, primary)[0];
        let applied = group.shard(slow).applied();
        // Its Replication WAL's syncs stall: the entry commits on the two others.
        let stalled = hold(&group.members[&slow].wal_fs.syncs);
        group.write(primary, "w", "x").await.unwrap();
        let index = group.metrics(primary).last_log_index.unwrap();
        // It holds the entry, not durably, and knows it committed: openraft would apply it.
        let wait = group
            .replica(slow)
            .raft()
            .wait(Some(Duration::from_secs(30)));
        let commit_known =
            |m: &openraft::RaftMetrics<_>| m.local_committed.is_some_and(|c| c.index >= index);
        wait.metrics(commit_known, "committed").await.unwrap();
        tokio::time::sleep(Duration::from_millis(500)).await;
        assert_eq!(group.shard(slow).applied(), applied);
        drop(stalled);
        group.wait_applied(slow, index).await;
        assert_eq!(records(&group.shard(slow)), records(&group.shard(primary)));
    });
}

/// A run of `seed`: writes through whichever Replica is the Primary Replica while Replicas are
/// cut off and healed and messages are delayed and lost, all drawn from the seed. Its trace:
/// every change of a Replica's Primary term, Primary Replica and Applied entry, with its virtual
/// time, and every write's outcome.
async fn chaos(seed: u64) -> Vec<String> {
    let group = Group::start(Setup::paused(seed)).await;
    group.net.faults(20, Duration::from_millis(40));
    let (mut rng, start) = (Rng::new(seed), tokio::time::Instant::now());
    let (mut trace, mut seen) = (Vec::new(), BTreeMap::new());
    for step in 0..400 {
        tokio::time::sleep(Duration::from_millis(250)).await;
        let at = start.elapsed().as_millis();
        match rng.below(30) {
            0 => group.net.isolate(rng.below(3) as u128 + 1, group.ids()),
            1 | 2 => group.net.heal(),
            3..=12 => {
                if let Some(&(primary, _)) = group.primaries().last() {
                    let op = format!("op-{}", rng.below(40));
                    let write = group.write(primary, &op, "v");
                    let written = tokio::time::timeout(Duration::from_secs(5), write).await;
                    let outcome = match written {
                        Ok(Ok(w)) => format!("{:?}", w.appended),
                        Ok(Err(e)) => format!("{e}"),
                        Err(_) => "timed out".to_owned(),
                    };
                    trace.push(format!("{at} write {op} through {primary}: {outcome}"));
                }
            }
            _ => {}
        }
        for id in group.ids() {
            let m = group.metrics(id);
            let now = (m.current_term, m.current_leader, m.last_applied);
            if seen.insert(id, now) != Some(now) {
                trace.push(format!("{at} step {step} Replica {id}: {now:?}"));
            }
        }
    }
    trace
}

#[test]
fn the_harness_runs_a_seed_twice_to_the_same_elections_and_commits() {
    let first = run(chaos(23));
    let again = run(chaos(23));
    assert_eq!(first, again);
    let leaders: BTreeSet<_> = (first.iter())
        .filter_map(|line| line.split("Some(").nth(1))
        .filter_map(|rest| rest.split(')').next())
        .collect();
    let commits = first.iter().filter(|l| l.contains("Appended")).count();
    assert!(leaders.len() > 1 && commits > 20, "{leaders:?} {commits}");
}

/// p50, p99 and max of `times`, in ms.
fn quantiles(times: &mut [Duration]) -> String {
    times.sort();
    let at = |q: f64| times[((times.len() - 1) as f64 * q) as usize].as_secs_f64() * 1e3;
    format!(
        "p50 {:.2} ms, p99 {:.2} ms, max {:.2} ms",
        at(0.5),
        at(0.99),
        at(1.0)
    )
}

/// The time a write spends in the Replication WAL's commit and in its Canonical commit, apart,
/// on a disk that syncs: `cargo test --release -p thoth-replication --test group -- --ignored
/// --nocapture measure`.
#[test]
#[ignore = "a measure, not a check"]
fn measure_wal_commit_and_canonical_commit() {
    run_threaded(async {
        let setup = Setup {
            durable: true,
            ..Setup::threaded(9)
        };
        let group = Arc::new(Group::start(setup).await);
        let primary = group.wait_primary(None).await;
        for in_flight in [1, 64] {
            let total = if in_flight == 1 { 200 } else { 3_200 };
            let started = std::time::Instant::now();
            let tasks: Vec<_> = (0..in_flight)
                .map(|t| {
                    let group = Arc::clone(&group);
                    tokio::spawn(async move {
                        let mut times = Vec::new();
                        for i in 0..total / in_flight {
                            let op = format!("m{in_flight}-{t}-{i}");
                            let w = group.write(primary, &op, "v").await.unwrap();
                            times.push((w.wal_commit, w.canonical_commit));
                        }
                        times
                    })
                })
                .collect();
            let (mut wal, mut canonical) = (Vec::new(), Vec::new());
            for task in tasks {
                for (w, c) in task.await.unwrap() {
                    wal.push(w);
                    canonical.push(c);
                }
            }
            let rate = total as f64 / started.elapsed().as_secs_f64();
            println!("{in_flight} in flight, {total} writes, {rate:.0} writes/s");
            println!("  WAL commit:       {}", quantiles(&mut wal));
            println!("  Canonical commit: {}", quantiles(&mut canonical));
        }
    });
}

//! A Replication group that lost a majority of its Data Replicas for good starts anew under the
//! next Shard incarnation, from one Replica alone, or from nothing (INVARIANTS.md RS12;
//! replication design section 9, "Lossy recovery under a new Shard incarnation"): every write
//! the Replica holds is kept, those never committed too, whatever step a power cut falls at and
//! whatever its Node's Catalog says as it opens again; and it never leads alone under the Shard
//! incarnation of before.
mod common;
mod harness;

use harness::*;
use openraft::storage::RaftLogStorage;
use openraft::{EmptyNode, RaftLogReader};
use std::collections::BTreeSet;
use std::sync::Arc;
use std::time::Duration;
use thoth_format::EntryId;
use thoth_replication::group::{
    entry_id, held, incarnation_of, term_within, HeldState, NodeId, Start, Types,
};
use thoth_replication::snapshot::Placement;
use thoth_replication::{LogStore, SEGMENT_BYTES};

/// The Catalog of before the change, and the one that names its survivor or its first Replica.
const BEFORE: (u64, Start) = (0, Start::Member);
const SURVIVOR: (u64, Start) = (1, Start::Survivor);
const EMPTY: (u64, Start) = (1, Start::Empty);

/// The steps of a start anew, each a power cut's: before anything is written, once the vote is
/// durable, and once the Membership entry is.
const STEPS: [Option<&str>; 3] = [None, Some("anew.voted"), Some("anew.appended")];

/// The Batches the Canonical log of Replica `id` holds: each Op id, once, and its Seqs.
fn batches(g: &Group, id: NodeId) -> Vec<(String, u64, u64)> {
    let all = batches_of(&records(&g.shard(id)));
    all.into_iter().map(|(_, op, a, b)| (op, a, b)).collect()
}

/// What Replica `id`, stopped, holds, as its files say; and its Replication WAL's last entry.
async fn held_on_disk(g: &Group, id: NodeId) -> (HeldState, Option<EntryId>) {
    let (member, fs) = (&g.members[&id], Arc::new(thoth_engine::fs::RealFs));
    let clock = Arc::new(thoth_engine::clock::SystemClock);
    let placement = Placement {
        fs: fs.clone(),
        ..member.placement(identity(0), clock)
    };
    let checkpoint = placement.checkpoint().unwrap();
    let wal = LogStore::<Types>::open(fs, &member.wal_dir(), &g.setup.syncer, SEGMENT_BYTES);
    let mut wal = wal.unwrap();
    let logged = wal.get_log_state().await.unwrap().last_log_id;
    let held = held(&mut wal, checkpoint.as_ref()).await.unwrap();
    (held, logged.as_ref().map(entry_id))
}

/// Whether Replica `id` leads within `within`; and it never does under Shard incarnation 0.
async fn leads(g: &Group, id: NodeId, within: Duration) -> bool {
    let until = tokio::time::Instant::now() + within;
    while tokio::time::Instant::now() < until {
        if let Some(&(led, term)) = g.primaries().first() {
            assert_eq!(led, id);
            assert_eq!(incarnation_of(term), 1, "leads at term {term}");
            assert_eq!(g.replica(id).shard_incarnation(), 1);
            let runs_as = g.members[&id].runs_as.unwrap_or(id);
            assert_eq!(g.metrics(id).id, runs_as);
            return true;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    false
}

/// A group whose Primary Replica acknowledged four writes, then proposed two more and a change of
/// its Data Replicas through a joint Membership, which reached `survivor`'s Replication WAL and
/// never committed: its answers lost, the third Replica cut off. Then every Replica but
/// `survivor` is gone for good. The writes acknowledged, with their Seqs.
async fn majority_lost(
    setup: Setup,
    search_only: bool,
) -> (Group, NodeId, Vec<(String, u64, u64)>) {
    let mut g = Group::start(setup).await;
    let p = g.wait_primary(None).await;
    let others: Vec<NodeId> = g.ids().into_iter().filter(|id| *id != p).collect();
    let mut acked = Vec::new();
    for i in 0..4 {
        let op = format!("w{i}");
        let ack = g.write(p, &op, "v").await.unwrap().appended.ack;
        acked.push((op, ack.first_seq, ack.last_seq));
    }
    let raft = g.replica(p).raft().clone();
    for gone in [8, 9] {
        raft.add_learner(gone, EmptyNode {}, false).await.unwrap();
    }
    let s = match search_only {
        true => {
            g.add_search_only(p, 4).await;
            4
        }
        false => others[0],
    };
    g.wait_all_applied(p).await;
    for other in g.ids().into_iter().filter(|id| ![p, s].contains(id)) {
        g.net.set(p, other, Link::Cut);
        g.net.set(other, p, Link::Cut);
    }
    g.net.set(p, s, Link::Deaf);
    let committed = g.metrics(p).last_applied.unwrap().index;
    let mut pending = Vec::new();
    for op in ["tail0", "tail1"] {
        let replica = Arc::clone(g.members[&p].replica.as_ref().unwrap());
        pending.push(tokio::spawn(async move {
            let written = replica
                .write(op.into(), mutations(op, "v"), INGEST_WAIT)
                .await;
            assert!(written.is_err(), "{op} acknowledged: {written:?}");
        }));
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    let change = tokio::spawn(async move {
        let changed = raft.change_membership(BTreeSet::from([others[0], 8, 9]), false);
        assert!(changed.await.is_err());
    });
    let held = |m: &openraft::RaftMetrics<Types>| {
        m.last_log_index == Some(committed + 3)
            && m.membership_config.membership().get_joint_config().len() == 2
    };
    let wait = g.replica(s).raft().wait(Some(Duration::from_secs(60)));
    wait.metrics(held, "the tail held").await.unwrap();
    assert_eq!(g.metrics(s).last_applied.unwrap().index, committed);
    for id in g.ids().into_iter().filter(|id| *id != s) {
        g.stop_member(id).await;
    }
    change.await.unwrap();
    for write in pending {
        write.await.unwrap();
    }
    (g, s, acked)
}

/// Replica `s`, its group started anew from it alone: its Primary Replica under Shard
/// incarnation 1, its Membership itself alone, holding every write of `acked` at its Seqs and
/// the two never committed after them, each once and answered so when sent again; and it takes
/// new writes and gets.
async fn check_anew(g: &Group, s: NodeId, acked: &[(String, u64, u64)]) {
    assert!(leads(g, s, Duration::from_secs(30)).await, "it never leads");
    let id = g.members[&s].runs_as.unwrap_or(s);
    for op in ["tail0", "tail1"] {
        let again = g.write(s, op, "v").await.unwrap();
        assert!(again.appended.deduped, "{op} was not kept");
    }
    let mut expected: Vec<String> = acked.iter().map(|(op, ..)| op.clone()).collect();
    expected.extend(["tail0".to_owned(), "tail1".to_owned()]);
    let held = batches(g, s);
    assert_eq!(held[..acked.len()], acked[..]);
    let ops: Vec<String> = held.iter().map(|(op, ..)| op.clone()).collect();
    assert_eq!(ops[..expected.len()], expected[..]);
    let new = format!("new{}", held.len());
    let written = g.write(s, &new, "v").await.unwrap();
    assert!(!written.appended.deduped);
    let key = format!("pk-{new}");
    let got = g.replica(s).get(key.as_bytes(), Duration::from_secs(5));
    assert!(got.await.unwrap().is_some());
    let m = g.metrics(s);
    for membership in [&m.membership_config, &m.committed_membership_config] {
        let configs = membership.membership().get_joint_config();
        assert_eq!(configs[..], [BTreeSet::from([id])], "{membership}");
    }
    g.shard(s).publish(Default::default()).unwrap();
    let durable = g.shard(s).durable_checkpoint().unwrap();
    assert_eq!(durable.shard_incarnation, 1);
}

/// openraft takes the vote and the Membership entry a start anew writes: the survivor, a Data
/// Replica or a Search-only Replica reopened under its Node's id, elects itself, commits its
/// whole Replication WAL, a joint Membership never committed among it, and leads alone.
#[test]
fn a_survivor_starts_its_group_anew_alone_and_keeps_its_whole_replication_wal() {
    for search_only in [false, true] {
        run(async {
            let (mut g, s, acked) = majority_lost(Setup::paused(61), search_only).await;
            assert!(
                !leads(&g, s, Duration::from_secs(60)).await,
                "with no majority"
            );
            // What it holds, running or stopped: the entries never committed too, and both
            // halves of its joint Membership.
            let running = g.replica(s).held().await.unwrap();
            let m = g.metrics(s);
            assert_eq!(running.last.map(|e| e.index), m.last_log_index);
            assert_eq!(running.shard_incarnation, 0);
            assert_eq!(running.data_replicas.len(), 2);
            assert!(running.data_replicas[1].is_superset(&BTreeSet::from([8, 9])));
            g.stop_member(s).await;
            assert_eq!(held_on_disk(&g, s).await, (running.clone(), running.last));
            let member = g.members.get_mut(&s).unwrap();
            member.incarnation = SURVIVOR;
            member.runs_as = search_only.then_some(40);
            g.start_member(s).await;
            check_anew(&g, s, &acked).await;
            // Restarted, on a Catalog of before too, it goes on.
            for incarnation in [SURVIVOR, BEFORE] {
                let term = g.metrics(s).current_term;
                g.stop_member(s).await;
                g.members.get_mut(&s).unwrap().incarnation = incarnation;
                g.start_member(s).await;
                check_anew(&g, s, &acked).await;
                assert!(g.metrics(s).current_term > term);
                assert!(term_within(g.metrics(s).current_term) < 100);
            }
        });
    }
}

/// The survivor cut off power at each step of its start anew, then opened on the Catalog that
/// names it or on one of before the change (its Node restarted behind the Catalog): cut before
/// its vote, it is a Replica of the group of before, which leads nothing; after it, it finishes
/// on its own evidence and leads under the new Shard incarnation, never alone under the one of
/// before. A Search-only Replica, which a Catalog of before still gives its Replica incarnation,
/// leads nothing until the Catalog gives it its Node's id. Then on the Catalog that names it,
/// every write kept.
#[test]
fn a_survivor_cut_off_power_at_each_step_of_its_start_anew_never_leads_under_the_incarnation_of_before(
) {
    for search_only in [false, true] {
        for step in STEPS {
            for older in [false, true] {
                run(async {
                    let label = format!("cut at {step:?}, older {older}, {search_only}");
                    println!("{label}");
                    let setup = Setup {
                        power: true,
                        ..Setup::paused(62)
                    };
                    let (mut g, s, acked) = majority_lost(setup, search_only).await;
                    let named = (SURVIVOR, search_only.then_some(40));
                    let before = (BEFORE, None);
                    if let Some(step) = step {
                        g.stop_member(s).await;
                        let member = g.members.get_mut(&s).unwrap();
                        (member.incarnation, member.runs_as) = named;
                        member.power.as_ref().unwrap().arm_crash_point(step);
                        let cut = g.try_start_member(s).await;
                        assert!(cut.is_err(), "{label}: not cut");
                    }
                    let member = g.members.get_mut(&s).unwrap();
                    (member.incarnation, member.runs_as) = if older { before } else { named };
                    g.power_cut(s, false).await.unwrap();
                    let entered = step.is_some() || !older;
                    assert_eq!(
                        g.replica(s).shard_incarnation(),
                        u64::from(entered),
                        "{label}"
                    );
                    // On its own evidence, but for an id its Catalog does not give it yet.
                    let alone = entered && !(older && search_only);
                    let led = leads(&g, s, Duration::from_secs(30)).await;
                    assert_eq!(led, alone, "{label}");
                    if alone {
                        check_anew(&g, s, &acked).await;
                    }
                    let member = g.members.get_mut(&s).unwrap();
                    (member.incarnation, member.runs_as) = named;
                    g.power_cut(s, false).await.unwrap();
                    check_anew(&g, s, &acked).await;
                });
            }
        }
    }
}

/// A group no Replica survives starts anew from an empty one, cut off power at each step and
/// opened on the same Catalog or an older one: it leads alone from its log's first entry, and
/// takes back Data Replicas that join it empty, which hold the Shard incarnation from then on,
/// whatever Catalog they open on.
#[test]
fn a_group_starts_anew_from_nothing_and_takes_empty_replicas() {
    for step in STEPS {
        for older in [false, true] {
            run(async {
                let setup = Setup {
                    power: true,
                    ..Setup::paused(63)
                };
                let net = Net::new(63);
                let mut g = Group::open(setup, net, 0, None);
                if let Some(step) = step {
                    let member = g.members.get_mut(&1).unwrap();
                    member.incarnation = EMPTY;
                    member.power.as_ref().unwrap().arm_crash_point(step);
                    assert!(g.try_start_member(1).await.is_err());
                    g.members.get_mut(&1).unwrap().incarnation = if older { BEFORE } else { EMPTY };
                    g.power_cut(1, false).await.unwrap();
                } else {
                    g.members.get_mut(&1).unwrap().incarnation = EMPTY;
                    g.start_member(1).await;
                }
                assert!(
                    leads(&g, 1, Duration::from_secs(30)).await,
                    "{step:?} {older}"
                );
                assert_eq!(
                    g.write(1, "a", "v").await.unwrap().appended.ack.first_seq,
                    1
                );
                g.members.get_mut(&2).unwrap().incarnation = (1, Start::Member);
                g.start_member(2).await;
                assert_eq!(g.replica(2).shard_incarnation(), 1);
                let raft = g.replica(1).raft().clone();
                raft.add_learner(2, EmptyNode {}, true).await.unwrap();
                let both = BTreeSet::from([1, 2]);
                let within = Duration::from_secs(10);
                let changed = g.replica(1).change_data_replicas(both, false, within);
                changed.await.unwrap();
                g.write(1, "b", "v").await.unwrap();
                g.wait_all_applied(1).await;
                assert_eq!(records(&g.shard(2)), records(&g.shard(1)));
                // Its vote says the Shard incarnation it holds, before any manifest does.
                g.members.get_mut(&2).unwrap().incarnation = BEFORE;
                g.power_cut(2, false).await.unwrap();
                assert_eq!(g.replica(2).shard_incarnation(), 1);
                g.wait_primary(None).await;
                g.shard(2).publish(Default::default()).unwrap();
                let durable = g.shard(2).durable_checkpoint().unwrap();
                assert_eq!(durable.shard_incarnation, 1);
            });
        }
    }
}

/// A survivor whose Shard snapshot's install was cut between its selection and its purge, its
/// Applied position past its Replication WAL's last entry, starts anew at the entry after, cut
/// again at each step or not.
#[test]
fn a_survivor_whose_install_was_cut_before_its_purge_starts_its_group_anew() {
    for step in STEPS {
        run(async {
            let mut setup = Setup {
                power: true,
                ..Setup::paused(64)
            };
            setup.config = Arc::new(openraft::Config {
                snapshot_policy: openraft::SnapshotPolicy::LogsSinceLast(10),
                max_in_snapshot_log_to_keep: 5,
                ..(*setup.config).clone()
            });
            let mut g = Group::start(setup).await;
            let p = g.wait_primary(None).await;
            g.wait_all_applied(p).await;
            let others: Vec<NodeId> = g.ids().into_iter().filter(|id| *id != p).collect();
            let (s, q) = (others[0], others[1]);
            g.stop_member(s).await;
            let mut acked = Vec::new();
            for i in 0..60 {
                let op = format!("w{i}");
                let ack = g.write(p, &op, "v").await.unwrap().appended.ack;
                acked.push((op, ack.first_seq, ack.last_seq));
            }
            // To one that never replicated to it, so sends it what its own purge left.
            g.transfer(p, q).await;
            let power = Arc::clone(g.members[&s].power.as_ref().unwrap());
            power.arm_crash_point("selection.dir_synced");
            g.start_member(s).await;
            while !power.crashed() {
                tokio::time::sleep(Duration::from_millis(100)).await;
            }
            for id in [p, q] {
                g.stop_member(id).await;
            }
            power.recover();
            // The snapshot's entry, past all its Replication WAL holds, and its Membership.
            let (state, logged) = held_on_disk(&g, s).await;
            assert!(state.last > logged, "{state:?}, logged {logged:?}");
            let three: BTreeSet<_> = g.ids().into_iter().collect();
            assert_eq!(state.data_replicas, [three]);
            g.members.get_mut(&s).unwrap().incarnation = SURVIVOR;
            if let Some(step) = step {
                g.arm_at_reopen(s, step);
                assert!(g.power_cut(s, false).await.is_err(), "{step}");
            }
            g.power_cut(s, false).await.unwrap();
            assert!(leads(&g, s, Duration::from_secs(30)).await, "{step:?}");
            let held = batches(&g, s);
            assert!(held.len() > 40, "installed {} Batches", held.len());
            assert_eq!(held[..], acked[..held.len()], "{step:?}");
            g.write(s, "after", "v").await.unwrap();
        });
    }
}

/// What does not start anew writes nothing: a survivor whose state establishes no Applied
/// position (its Replication WAL purged past its Replication checkpoint), and one that holds no
/// entry, are told lost, never started empty; a Replica to start from nothing that holds entries
/// is refused; and one of an earlier Shard incarnation, not named its survivor, is told lost,
/// never a Replica of the group started anew. Each opens again as it was.
#[test]
fn a_replica_not_to_start_its_group_anew_is_refused_and_writes_nothing() {
    run(async {
        // No Pack is sealed meanwhile, on the machine's clock: a seal would publish the last entry's
        // checkpoint before its purge below, which then takes nothing a reopen needs.
        let mut setup = Setup::paused(65);
        setup.engine.log.seal_age = Duration::from_secs(86_400);
        let mut g = Group::start(setup).await;
        let p = g.wait_primary(None).await;
        g.write(p, "w", "v").await.unwrap();
        g.wait_all_applied(p).await;
        let s = g.ids().into_iter().find(|id| *id != p).unwrap();
        for (incarnation, why) in [
            ((1, Start::Member), "started anew under 1"),
            (EMPTY, "from nothing"),
        ] {
            g.stop_member(s).await;
            g.members.get_mut(&s).unwrap().incarnation = incarnation;
            let refused = g.try_start_member(s).await.unwrap_err();
            assert!(refused.contains(why), "{refused}");
            g.members.get_mut(&s).unwrap().incarnation = BEFORE;
            g.start_member(s).await;
            assert_eq!(g.replica(s).shard_incarnation(), 0);
            g.write(p, why, "v").await.unwrap();
            g.wait_all_applied(p).await;
        }
        // An entry without a Batch past the checkpoint, purged: RS4 refuses it.
        g.shard(s).publish(Default::default()).unwrap();
        let raft = g.replica(p).raft().clone();
        raft.add_learner(9, EmptyNode {}, false).await.unwrap();
        g.wait_all_applied(p).await;
        let last = g.metrics(s).last_applied.unwrap();
        g.stop_member(s).await;
        let open = |g: &Group| -> LogStore<Types> {
            let member = &g.members[&s];
            let fs: Arc<dyn thoth_engine::fs::Fs> = member.wal_fs.clone();
            LogStore::open(fs, &member.wal_dir(), &g.setup.syncer, SEGMENT_BYTES).unwrap()
        };
        open(&g).purge(last).await.unwrap();
        let vote = open(&g).read_vote().await.unwrap();
        g.members.get_mut(&s).unwrap().incarnation = SURVIVOR;
        let refused = g.try_start_member(s).await.unwrap_err();
        assert!(refused.contains("purged through entry"), "{refused}");
        assert_eq!(open(&g).read_vote().await.unwrap(), vote);
        // One that holds no entry.
        let mut g = Group::open(Setup::paused(66), Net::new(66), 0, None);
        g.members.get_mut(&1).unwrap().incarnation = SURVIVOR;
        let refused = g.try_start_member(1).await.unwrap_err();
        assert!(refused.contains("holds no entry"), "{refused}");
    });
}

/// An entry a Replica's Replication WAL took is told held only once a sync covered it: a power cut
/// before would drop it, and a recovery that kept this Replica for it would keep less than another
/// held.
#[test]
fn a_replica_tells_an_entry_held_only_once_it_is_durable() {
    run_threaded(async {
        let g = Group::start(Setup::threaded(67)).await;
        let p = g.wait_primary(None).await;
        g.write(p, "w0", "v").await.unwrap();
        g.wait_all_applied(p).await;
        let s = g.ids().into_iter().find(|id| *id != p).unwrap();
        let stalled = hold(&g.members[&s].wal_fs.syncs);
        g.write(p, "w1", "v").await.unwrap();
        let last = g.metrics(p).last_log_index.unwrap();
        while g.metrics(s).last_log_index != Some(last) {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        let replica = g.replica(s);
        let mut told = std::pin::pin!(replica.held());
        let early = tokio::time::timeout(Duration::from_millis(500), told.as_mut());
        assert!(early.await.is_err(), "told while its sync is held");
        drop(stalled);
        let held = told.await.unwrap();
        assert_eq!(held.last.map(|e| e.index), Some(last));
    });
}

//! Exact gets on a Shard with a Replication group (thoth-ng-5eyq.4, INVARIANTS.md RS3): the
//! Primary Replica answers a get under a Read barrier of its own, confirmed by a majority of the
//! Data Replicas in a round started after the get arrived, once its Engine published the state
//! through it. Three Replicas in one process, on one thread in paused time unless named threaded.
mod common;
mod harness;

use futures_util::future::join_all;
use harness::*;
use openraft::ServerState;
use std::sync::Arc;
use std::time::Duration;
use thoth_format::RecordBody;
use thoth_replication::group::{GetError, NodeId, Replica, WriteError};
use tokio::time::Instant;

/// A get's deadline.
const WITHIN: Duration = Duration::from_secs(2);

fn others(group: &Group, of: NodeId) -> Vec<NodeId> {
    group.ids().into_iter().filter(|&id| id != of).collect()
}

fn running(group: &Group, id: NodeId) -> Arc<Replica> {
    Arc::clone(group.members[&id].replica.as_ref().unwrap())
}

/// The payload a write of `value` gives a key.
fn value(value: &str) -> Option<Vec<u8>> {
    match put("", value) {
        RecordBody::Put(p) => Some(p.payload),
        _ => unreachable!(),
    }
}

/// What `pk` reads through `through`: its Put's payload.
async fn get(group: &Group, through: NodeId, pk: &str) -> Result<Option<Vec<u8>>, GetError> {
    let read = group.replica(through).get(pk.as_bytes(), WITHIN).await?;
    Ok(read.map(|r| r.payload))
}

/// A client's get: sent to `first`, then wherever a refusal points, until one answers.
async fn get_from_primary(group: &Group, first: NodeId, pk: &str) -> Option<Vec<u8>> {
    let mut through = first;
    for _ in 0..1_000 {
        match get(group, through, pk).await {
            Ok(read) => return read,
            Err(GetError::NotPrimaryReplica { leader: Some(l) }) => through = l,
            Err(_) => tokio::time::sleep(Duration::from_millis(10)).await,
        }
    }
    panic!("no Primary Replica answered a get of {pk}")
}

#[test]
fn a_get_sent_right_after_a_write_s_acknowledgement_reads_it_on_the_same_and_a_new_primary_replica()
{
    run(async {
        let group = Group::start(Setup::paused(31)).await;
        let a = group.wait_primary(None).await;
        for i in 0..20 {
            let op = format!("w{i}");
            group.write(a, &op, "x").await.unwrap();
            let read = get(&group, a, "pk-shared").await.unwrap();
            assert_eq!(read, value(&format!("{op}=x")), "{op}");
        }
        // A Data Replica that is not the Primary Replica refuses, naming it.
        let b = others(&group, a)[0];
        let refused = get(&group, b, "pk-shared").await;
        assert!(
            matches!(refused, Err(GetError::NotPrimaryReplica { leader: Some(l) }) if l == a),
            "{refused:?}"
        );
        // A planned hand-over, the get sent as the write is acknowledged.
        group.write(a, "handed", "x").await.unwrap();
        group
            .replica(a)
            .raft()
            .trigger()
            .transfer_leader(b)
            .await
            .unwrap();
        let read = get_from_primary(&group, a, "pk-shared").await;
        assert_eq!(read, value("handed=x"));
        assert_eq!(group.wait_primary(Some(a)).await, b);
        // An election: the Primary Replica cut off once it acknowledged.
        group.write(b, "elected", "x").await.unwrap();
        group.net.isolate(b, group.ids());
        let c = group.wait_primary(Some(b)).await;
        assert_eq!(
            get(&group, c, "pk-shared").await.unwrap(),
            value("elected=x")
        );
        group.write(c, "after", "x").await.unwrap();
        assert_eq!(get(&group, c, "pk-shared").await.unwrap(), value("after=x"));
    });
}

/// Gets sent every 250 ms to a Primary Replica cut off from both Data Replicas at 3 s, each
/// judged by when it was sent: every one sent after the cut is refused retryably within its
/// deadline, through the election of another Primary Replica, past openraft's `leader_lease`,
/// and whatever its clock reads, while its metrics name it `ServerState::Leader` still.
#[test]
fn a_primary_replica_cut_off_answers_no_get_sent_after_the_cut_each_refused_within_its_deadline() {
    run(async {
        let group = Group::start(Setup::paused(32)).await;
        let old = group.wait_primary(None).await;
        group.write(old, "k", "1").await.unwrap();
        group.set_skew(old, 3_600_000);
        let replica = running(&group, old);
        let start = Instant::now();
        let cut_at = start + Duration::from_secs(3);
        let (mut gets, mut cut) = (Vec::new(), false);
        for i in 0..64 {
            tokio::time::sleep_until(start + Duration::from_millis(250 * i)).await;
            if !cut && Instant::now() >= cut_at {
                group.net.isolate(old, group.ids());
                cut = true;
            }
            let replica = Arc::clone(&replica);
            gets.push(tokio::spawn(async move {
                let sent = Instant::now();
                let read = replica.get(b"pk-k", WITHIN).await;
                (sent, read, sent.elapsed())
            }));
        }
        // Meanwhile the two others elect a Primary Replica, which acknowledges and reads a write.
        let new = group.wait_primary(Some(old)).await;
        group.write(new, "k2", "2").await.unwrap();
        assert_eq!(get(&group, new, "pk-k2").await.unwrap(), value("2"));
        let (mut before, mut after) = (0, 0);
        for get in gets {
            let (sent, read, took) = get.await.unwrap();
            let at = sent - start;
            assert!(
                took <= WITHIN,
                "a get sent {at:?} into the run took {took:?}"
            );
            if sent < cut_at {
                assert_eq!(read.unwrap().map(|r| r.payload), value("1"));
                before += 1;
            } else {
                assert!(
                    matches!(read, Err(GetError::NoReadBarrier)),
                    "a get sent {at:?} into the run, after the cut, answered {read:?}"
                );
                after += 1;
            }
        }
        assert_eq!((before, after), (12, 52));
        // Past openraft's `leader_lease`, cut off for 13 s: it sees itself Primary Replica still.
        assert_eq!(group.metrics(old).state, ServerState::Leader);
        group.net.heal();
        assert_eq!(get_from_primary(&group, old, "pk-k2").await, value("2"));
    });
}

/// A Primary Replica past openraft's `leader_lease`, its messages delivered and the answers lost
/// so no other is elected: it refuses writes, and a get only until a majority answers a round
/// started after the get arrived.
#[test]
fn a_primary_replica_refusing_writes_answers_a_get_once_a_majority_confirms_it_after_the_get_arrived(
) {
    run(async {
        let group = Group::start(Setup::paused(33)).await;
        let a = group.wait_primary(None).await;
        group.write(a, "k", "1").await.unwrap();
        for o in others(&group, a) {
            group.net.set(a, o, Link::Deaf);
        }
        tokio::time::sleep(Duration::from_secs(6)).await;
        let write = group.write(a, "refused", "x").await;
        assert!(
            matches!(write, Err(WriteError::NotPrimaryReplica { leader: None })),
            "{write:?}"
        );
        assert_eq!(group.metrics(a).state, ServerState::Leader);
        let refused = get(&group, a, "pk-k").await;
        assert!(
            matches!(refused, Err(GetError::NoReadBarrier)),
            "{refused:?}"
        );
        let get = group.replica(a).get(b"pk-k", Duration::from_secs(5));
        let heal = async {
            tokio::time::sleep(Duration::from_secs(1)).await;
            group.net.heal();
        };
        let (read, ()) = tokio::join!(get, heal);
        assert_eq!(read.unwrap().map(|r| r.payload), value("1"));
        assert_eq!(group.wait_primary(None).await, a);
    });
}

/// Threaded: the Engine's syncs held, a committed write is handed to it and not published. A get
/// sent then waits for it, on the Primary Replica, and on a new Primary Replica after a hand-over
/// of a write the old one acknowledged; one whose deadline passes first is refused `Behind` at
/// its deadline, and sent again under a new one, waits and reads.
#[test]
fn with_its_engine_held_a_get_waits_then_reads_the_write_on_the_primary_replica_and_after_a_hand_over(
) {
    run_threaded(async {
        let group = Arc::new(Group::start(Setup::threaded(34)).await);
        let a = group.wait_primary(None).await;
        group.write(a, "before", "x").await.unwrap();
        group.wait_all_applied(a).await;
        let held = hold(&group.members[&a].engine_fs.syncs);
        let write = {
            let group = Arc::clone(&group);
            tokio::spawn(async move { group.write(a, "held", "x").await })
        };
        while group.replica(a).applying().0 == 0 {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        let short = Duration::from_millis(300);
        let sent = Instant::now();
        let behind = group.replica(a).get(b"pk-held", short);
        let behind = tokio::time::timeout(Duration::from_secs(5), behind).await;
        let took = sent.elapsed();
        assert!(
            matches!(behind, Ok(Err(GetError::Behind))),
            "a get past its deadline with its Engine held answered {:?} after {took:?}",
            behind.map(|r| r.map(|r| r.map(|r| r.payload)))
        );
        // A timer's wake-up in real time, under a loaded machine's scheduling.
        assert!(
            took < short + Duration::from_millis(200),
            "refused after {took:?}"
        );
        let waits = |id: NodeId, pk: &'static [u8]| {
            let replica = running(&group, id);
            tokio::spawn(async move { replica.get(pk, Duration::from_secs(30)).await })
        };
        let get = waits(a, b"pk-held");
        tokio::time::sleep(Duration::from_millis(500)).await;
        assert!(!get.is_finished(), "answered before its Engine published");
        drop(held);
        let read = get.await.unwrap().unwrap();
        assert_eq!(read.map(|r| r.payload), value("x"));
        write.await.unwrap().unwrap();
        // The next Primary Replica's Engine held, the write acknowledged by the one before.
        let b = others(&group, a)[0];
        let held = hold(&group.members[&b].engine_fs.syncs);
        group.write(a, "handed", "x").await.unwrap();
        group.transfer(a, b).await;
        let get = waits(b, b"pk-handed");
        tokio::time::sleep(Duration::from_millis(500)).await;
        assert!(!get.is_finished(), "answered before its Engine published");
        drop(held);
        let read = get.await.unwrap().unwrap();
        assert_eq!(read.map(|r| r.payload), value("x"));
    });
}

/// Threaded, two runtime workers: gets wait on their Engine's file reads off the runtime's
/// threads, as the server's gets do, so a task spawned meanwhile runs.
#[test]
fn a_get_reads_its_engine_off_the_runtime_s_threads() {
    run_threaded(async {
        let group = Group::start(Setup::threaded(39)).await;
        let a = group.wait_primary(None).await;
        group.write(a, "k", "1").await.unwrap();
        group.wait_all_applied(a).await;
        let reads = Arc::clone(&group.members[&a].engine_fs.reads);
        reads.hold(true);
        let gets: Vec<_> = (0..8)
            .map(|_| {
                let replica = running(&group, a);
                tokio::spawn(async move { replica.get(b"pk-k", Duration::from_secs(30)).await })
            })
            .collect();
        // Blocks this thread, not a worker: with both workers blocked, no timer would fire.
        std::thread::sleep(Duration::from_millis(500));
        let waiting = gets.iter().filter(|g| !g.is_finished()).count();
        let ran = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let probe = Arc::clone(&ran);
        tokio::spawn(async move { probe.store(true, std::sync::atomic::Ordering::SeqCst) });
        std::thread::sleep(Duration::from_millis(500));
        let ran = ran.load(std::sync::atomic::Ordering::SeqCst);
        reads.hold(false);
        for get in gets {
            assert_eq!(get.await.unwrap().unwrap().map(|r| r.payload), value("1"));
        }
        assert_eq!(waiting, 8, "gets that did not wait on their held reads");
        assert!(
            ran,
            "a task spawned while gets read found no runtime thread free"
        );
    });
}

/// A round whose answers come back late, after another Primary Replica was elected and
/// acknowledged a write, answers the get it was taken for and never one sent after that write.
#[test]
fn a_round_taken_before_a_get_began_is_never_its_read_barrier_a_write_acknowledged_between_is_read()
{
    run(async {
        let group = Group::start(Setup::paused(35)).await;
        let a = group.wait_primary(None).await;
        group.write(a, "k", "1").await.unwrap();
        group.wait_all_applied(a).await;
        assert_eq!(get(&group, a, "pk-shared").await.unwrap(), value("k=1"));
        // No round but the get's own from here: openraft sends one heartbeat at a time to each
        // Data Replica, so one sent before the get arrived and held would hold the get's back.
        group.replica(a).raft().runtime_config().heartbeat(false);
        tokio::time::sleep(Duration::from_millis(100)).await;
        // The next round reaches both Data Replicas, and their answers come back 30 s late.
        for o in others(&group, a) {
            group.net.set(a, o, Link::Slow(Duration::from_secs(30)));
        }
        let delivered = group.net.empty_appends();
        let first = {
            let replica = running(&group, a);
            tokio::spawn(async move { replica.get(b"pk-shared", Duration::from_secs(60)).await })
        };
        // The get's own round, delivered to both.
        while group.net.empty_appends() < delivered + 2 {
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
        group.net.isolate(a, group.ids());
        let b = group.wait_primary(Some(a)).await;
        group.write(b, "w", "x").await.unwrap();
        // Sent after the write's acknowledgement, while the late answers are on their way.
        let later = {
            let replica = running(&group, a);
            tokio::spawn(async move { replica.get(b"pk-shared", Duration::from_secs(60)).await })
        };
        let first = first.await.unwrap().map(|r| r.map(|r| r.payload));
        let later = later.await.unwrap().map(|r| r.map(|r| r.payload));
        assert_eq!(
            first.unwrap(),
            value("k=1"),
            "the get the round was taken for"
        );
        assert!(
            matches!(later, Err(GetError::NoReadBarrier)),
            "a get sent after a write another Primary Replica acknowledged: {later:?}"
        );
        assert_eq!(get(&group, b, "pk-shared").await.unwrap(), value("w=x"));
    });
}

/// Gets sent together share quorum rounds; gets sent one after another take one each.
#[test]
fn n_gets_sent_together_take_fewer_than_n_quorum_rounds_and_n_one_after_another_n() {
    run(async {
        let group = Group::start(Setup::paused(36)).await;
        let a = group.wait_primary(None).await;
        group.write(a, "k", "1").await.unwrap();
        group.wait_all_applied(a).await;
        // Rounds the gets caused only, no periodic heartbeat among them.
        group.replica(a).raft().runtime_config().heartbeat(false);
        tokio::time::sleep(Duration::from_millis(100)).await;
        const N: u64 = 50;
        // Each round is an AppendEntries without entries to each of the two Data Replicas.
        let rounds = |since: u64| (group.net.empty_appends() - since) / 2;
        let before = group.net.empty_appends();
        let together = (0..N).map(|_| group.replica(a).get(b"pk-k", WITHIN));
        for read in join_all(together).await {
            assert_eq!(read.unwrap().map(|r| r.payload), value("1"));
        }
        let together = rounds(before);
        let before = group.net.empty_appends();
        for _ in 0..N {
            assert_eq!(get(&group, a, "pk-k").await.unwrap(), value("1"));
        }
        let apart = rounds(before);
        assert!(
            together <= 2 && apart == N,
            "{together} rounds for {N} gets together, {apart} for {N} one after another"
        );
    });
}

/// p50 and p99 of `times`, in µs.
fn quantiles(times: &mut [Duration]) -> String {
    times.sort();
    let at = |q: f64| times[((times.len() - 1) as f64 * q) as usize].as_secs_f64() * 1e6;
    format!("p50 {:.0} µs, p99 {:.0} µs", at(0.5), at(0.99))
}

/// Runs `total` gets of the keys `pk-d0` to `pk-d{docs - 1}`, `in_flight` at a time, each
/// through `get`, and prints their latency and rate.
async fn measure<F, Fut>(what: &str, docs: u64, in_flight: u64, total: u64, get: F)
where
    F: Fn(Vec<u8>) -> Fut + Clone + Send + 'static,
    Fut: std::future::Future<Output = bool> + Send,
{
    let started = std::time::Instant::now();
    let tasks: Vec<_> = (0..in_flight)
        .map(|t| {
            let get = get.clone();
            tokio::spawn(async move {
                let mut times = Vec::new();
                for i in 0..total / in_flight {
                    let pk = format!("pk-d{}", (t * 7_919 + i * 104_729) % docs).into_bytes();
                    let at = std::time::Instant::now();
                    assert!(get(pk).await);
                    times.push(at.elapsed());
                }
                times
            })
        })
        .collect();
    let mut times = Vec::new();
    for task in tasks {
        times.extend(task.await.unwrap());
    }
    let rate = total as f64 / started.elapsed().as_secs_f64();
    println!(
        "{what}, {in_flight} in flight, {total} gets: {}, {rate:.0} gets/s",
        quantiles(&mut times)
    );
}

/// Get latency and rate in steady state on a Shard of three Data Replicas, its Read barrier's
/// round over the in-memory network without a timer per message, beside a Shard of one copy
/// (`Shard::get` on a blocking thread, as the server's gets on `main`), both with the harness's
/// Engine config, on disks that sync and holding the same 1,000 documents: `cargo test
/// --release -p thoth-replication --test get -- --ignored --nocapture measure`. No network
/// latency, so the replicated figures are a floor for the barrier's cost; the three Engines and
/// their Raft tasks share the runtime's two workers, which the Shard of one copy has alone.
#[test]
#[ignore = "a measure, not a check"]
fn measure_get_latency_and_rate_beside_a_shard_of_one_copy() {
    const DOCS: u64 = 1_000;
    run_threaded(async {
        let setup = Setup {
            durable: true,
            ..Setup::threaded(37)
        };
        let group = Arc::new(Group::start(setup).await);
        group.net.deliver_at_once();
        let primary = group.wait_primary(None).await;
        let replica = running(&group, primary);
        let writes = (0..DOCS).map(|i| {
            let op = format!("d{i}");
            replica.write(op.clone().into_bytes(), mutations(&op, "v"), INGEST_WAIT)
        });
        for w in join_all(writes).await {
            w.unwrap();
        }
        group.wait_all_applied(primary).await;
        let dir = tempfile::tempdir().unwrap();
        let engine = thoth_engine::log::Engine::open(&dir.path().join("dirs"), engine_config());
        let one = engine.unwrap().open_shard(
            DiskFs::new(true),
            &dir.path().join("shard"),
            identity(99),
            Arc::new(thoth_engine::clock::SystemClock),
        );
        let one = Arc::new(one.unwrap());
        let writes = (0..DOCS).map(|i| {
            let op = format!("d{i}");
            one.append_batch(op.clone().into_bytes(), mutations(&op, "v"))
        });
        for w in join_all(writes).await {
            w.unwrap();
        }
        // Steady state: every Shard's log sealed into Packs through its last Seq (by age,
        // `log.seal_age`), so a get reads a Pack, not the active log.
        let held: Vec<_> = group.ids().into_iter().map(|id| group.shard(id)).collect();
        let shards: Vec<&thoth_engine::log::Shard> =
            held.iter().map(|s| &**s).chain([&*one]).collect();
        let sealed = |s: &thoth_engine::log::Shard| {
            s.packs()
                .last()
                .is_some_and(|p| p.last_seq >= s.committed_seq())
        };
        while !shards.iter().all(|s| sealed(s)) {
            for s in &shards {
                s.settle_seals().unwrap();
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
        for (in_flight, total) in [(1, 5_000), (64, 64_000)] {
            let replica = running(&group, primary);
            let replicated = move |pk: Vec<u8>| {
                let replica = Arc::clone(&replica);
                async move { replica.get(&pk, WITHIN).await.unwrap().is_some() }
            };
            measure("replicated", DOCS, in_flight, total, replicated).await;
            let one = Arc::clone(&one);
            let local = move |pk: Vec<u8>| {
                let one = Arc::clone(&one);
                let read = tokio::task::spawn_blocking(move || one.get(&pk));
                async move { read.await.unwrap().unwrap().is_some() }
            };
            measure("one copy", DOCS, in_flight, total, local).await;
        }
    });
}

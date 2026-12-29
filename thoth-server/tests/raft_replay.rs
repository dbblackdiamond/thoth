//! The Catalog's Raft group in one process (ADR-0016, thoth-ng-yyyx.2): three Nodes over
//! `FaultFs`, the in-memory transport and tokio's paused clock, with power cuts, partitions,
//! lost and delayed messages all drawn from one seed. A run is a function of its seed: the same
//! seed gives the same applied entries and the same Leaders, at the same virtual instants. Each
//! write creates a Collection, so the entries applied are the Collections in the Catalog.
mod common;

use openraft::async_runtime::WatchReceiver;
use openraft::storage::{IOFlushed, RaftLogStorage, StorageHelper};
use openraft::testing::log::{StoreBuilder, Suite};
use openraft::type_config::alias::{EntryOf, LogIdOf, VoteOf};
use openraft::type_config::TypeConfigExt;
use openraft::{Config, EntryPayload, ServerState, SnapshotPolicy, StorageError};
use std::collections::{BTreeMap, BTreeSet};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tempfile::TempDir;
use thoth_engine::fs::{FaultFs, Fs, OpKind};
use thoth_engine::vector::kmeans::Rng;
use thoth_server::catalog::{shard_ranges, Change, Collection, CollectionState, NodeAddr};
use thoth_server::raft::{
    ask_unseat, handler, Applied, LogStore, Network, NodeId, Raft, Runtime, Seated, StateMachine,
    Types, Unseat, DOWN_AFTER,
};
use thoth_server::transport::{Faults, InMemoryNetwork};
use tokio::time::Instant;
use uuid::Uuid;

const NODES: [NodeId; 3] = [1, 2, 3];
/// The driver acts once a step of virtual time; Raft's timers and messages run in between.
const STEP: Duration = Duration::from_millis(100);
const STEPS: u64 = 300;
/// The operations of a save, at one of which a power cut lands.
const CUT_AT: [OpKind; 6] = [
    OpKind::Remove,
    OpKind::Create,
    OpKind::Append,
    OpKind::SyncData,
    OpKind::Rename,
    OpKind::SyncDir,
];

fn config() -> Arc<Config> {
    let config = Config {
        heartbeat_interval: 50,
        election_timeout_min: 150,
        election_timeout_max: 300,
        // Snapshots and purges often, so a Node that was away catches up from a snapshot.
        snapshot_policy: SnapshotPolicy::LogsSinceLast(4),
        max_in_snapshot_log_to_keep: 2,
        purge_batch_size: 1,
        ..Default::default()
    };
    Arc::new(config.validate().unwrap())
}

fn lock<T>(m: &Mutex<T>) -> std::sync::MutexGuard<'_, T> {
    m.lock().unwrap()
}

/// The write of `value`: a Collection of that id and name.
fn create(value: u64) -> Change {
    let collection = Collection {
        tenant_id: 1,
        name: format!("c{value}"),
        id: Uuid::from_u128(value.into()),
        state: CollectionState::Active,
        shards: shard_ranges(1),
        fields: Default::default(),
        dropped_fields: Default::default(),
        field_ids: None,
        active: Vec::new(),
        reported: Default::default(),
        codebooks: Default::default(),
        version: 0,
        data_replicas: 1,
        search_replicas: None,
        activation_replicas: None,
    };
    Change::Create {
        collection,
        max_collections: u32::MAX,
    }
}

/// The values written that a Node applied, in the order it applied them.
fn entries(applied: &Applied) -> Vec<u64> {
    let ids = applied.catalog.collections.iter().map(|c| c.id.as_u128());
    ids.map(|id| id as u64).collect()
}

/// A Node: its disk, and while it is up, its Raft over a `FaultFs` on that disk.
struct Node {
    id: NodeId,
    disk: Arc<dyn Fs>,
    dir: PathBuf,
    up: Option<Up>,
    starts: u64,
    restart_at: u64,
}

struct Up {
    fault: Arc<FaultFs>,
    raft: Raft,
    applied: Arc<Mutex<Applied>>,
}

impl Node {
    async fn start(&mut self, network: &Arc<InMemoryNetwork>, seed: u64) {
        self.starts += 1;
        let seed = seed ^ ((self.id as u64) << 48) ^ (self.starts << 32);
        let fault = Arc::new(FaultFs::with_partial_dir_entries(
            Arc::clone(&self.disk),
            seed,
        ));
        let fs: Arc<dyn Fs> = fault.clone();
        let log = LogStore::open(Arc::clone(&fs), &self.dir).unwrap();
        let state_machine = StateMachine::open(fs, &self.dir).unwrap();
        let applied = Arc::clone(&state_machine.applied);
        let name = self.id.to_string();
        let network_side = Network(network.transport(&name));
        let raft = Raft::new(self.id, config(), network_side, log.clone(), state_machine)
            .await
            .unwrap();
        let reconciled = tokio::sync::watch::channel(0).1;
        let handler = handler(
            raft.clone(),
            network.transport(&name),
            log,
            Arc::clone(&applied),
            Arc::default(),
            reconciled,
            Arc::new(|_| {}),
        );
        network.serve(&name, handler);
        self.up = Some(Up {
            fault,
            raft,
            applied,
        });
    }

    /// After a power cut: the Raft stops and the disk keeps what was durable.
    async fn stop(&mut self) {
        let up = self.up.take().unwrap();
        up.raft.shutdown().await.unwrap();
        up.fault.recover();
    }
}

/// What one run did, in order, at virtual instants: each change a Node shows (its state, term,
/// Leader and last applied entry), each power cut, restart, partition and acknowledged write.
#[derive(Debug, PartialEq)]
struct Run {
    history: Vec<String>,
    /// (term, Leader) in the order they were first seen.
    leaders: Vec<(u64, NodeId)>,
    /// The entries every Node applied, once they agree at the end.
    applied: Vec<u64>,
}

/// Runs `future` on one thread in paused time, openraft's draws taken from `seed`.
fn paused<T>(seed: u64, future: impl std::future::Future<Output = T>) -> T {
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_time()
        .start_paused(true)
        .build()
        .unwrap();
    rt.block_on(Runtime::scope(seed, future))
}

fn run(seed: u64) -> Run {
    paused(seed, simulate(seed))
}

async fn simulate(seed: u64) -> Run {
    let tmp = TempDir::new().unwrap();
    let faults = Faults {
        drop: 0.05,
        max_delay: Duration::from_millis(20),
    };
    let network = InMemoryNetwork::new(seed, faults);
    let mut rng = Rng::new(seed ^ 0x5eed);
    let mut nodes: Vec<Node> = NODES
        .iter()
        .map(|&id| Node {
            id,
            disk: common::unsynced_fs(),
            dir: tmp.path().join(format!("n{id}")),
            up: None,
            starts: 0,
            restart_at: 0,
        })
        .collect();
    for node in &mut nodes {
        node.start(&network, seed).await;
    }
    let addr = |id: NodeId| NodeAddr {
        api: None,
        api_address: None,
        cluster: Some(id.to_string()),
        release: None,
    };
    let members = BTreeMap::from(NODES.map(|id| (id, addr(id))));
    nodes[0]
        .up
        .as_ref()
        .unwrap()
        .raft
        .initialize(members)
        .await
        .unwrap();

    let start = Instant::now();
    let history = Arc::new(Mutex::new(Vec::new()));
    let acked = Arc::new(Mutex::new(Vec::new()));
    let log = |what: String| lock(&history).push(format!("{:?} {what}", start.elapsed()));
    let mut seen = BTreeMap::new();
    let mut leaders: Vec<(u64, NodeId)> = Vec::new();
    // The longest applied sequence seen: every Node's must be a prefix of it, or extend it.
    let mut longest: Vec<u64> = Vec::new();
    let mut partitions: BTreeSet<(NodeId, NodeId)> = BTreeSet::new();
    let mut next_value = 1;
    let mut step = 0;
    let mut converged = false;
    while !converged {
        tokio::time::sleep(STEP).await;
        step += 1;
        let ending = step > STEPS;
        assert!(
            step < STEPS + 300,
            "seed {seed}: no agreement 30 s after healing"
        );

        // Cut Nodes stop; down Nodes restart once their time comes.
        for node in &mut nodes {
            if node.up.as_ref().is_some_and(|up| up.fault.crashed()) {
                node.stop().await;
                node.restart_at = step + 1 + if ending { 0 } else { rng.below(20) };
                log(format!("n{} cut", node.id));
            } else if node.up.is_none() && step >= node.restart_at {
                node.start(&network, seed).await;
                log(format!("n{} restarts", node.id));
            }
        }

        // What each Node shows, and the Raft invariants across them.
        for node in &nodes {
            let Some(up) = &node.up else { continue };
            let m = up.raft.metrics().borrow_watched().clone();
            let applied = lock(&up.applied).clone();
            let shows = (m.state, m.current_term, m.current_leader, applied.last);
            if seen.insert(node.id, shows) != Some(shows) {
                log(format!("n{} {shows:?}", node.id));
            }
            if m.state == ServerState::Leader {
                let term = m.current_term;
                let other = leaders.iter().find(|(t, l)| *t == term && *l != node.id);
                assert!(other.is_none(), "seed {seed}: two Leaders in term {term}");
                if !leaders.contains(&(term, node.id)) {
                    leaders.push((term, node.id));
                }
            }
            let applied = entries(&applied);
            let n = applied.len().min(longest.len());
            assert_eq!(
                applied[..n],
                longest[..n],
                "seed {seed}: n{} applied another entry at the same place",
                node.id
            );
            if applied.len() > longest.len() {
                longest = applied;
            }
        }

        if ending {
            // Heal everything and wait for all three to apply the same entries.
            partitions.clear();
            network.heal();
            let ups: Vec<Applied> = (nodes.iter().filter_map(|n| n.up.as_ref()))
                .map(|up| lock(&up.applied).clone())
                .collect();
            converged = ups.len() == NODES.len() && ups.iter().all(|a| *a == ups[0]);
            continue;
        }

        // The seed's next act.
        match rng.below(10) {
            0 => {
                let node = &nodes[rng.below(3) as usize];
                if let Some(up) = &node.up {
                    let op = CUT_AT[rng.below(CUT_AT.len() as u64) as usize];
                    up.fault
                        .crash_at(op, up.fault.op_count(op) + 1 + rng.below(3));
                }
            }
            1 => {
                let (a, b) = (NODES[rng.below(3) as usize], NODES[rng.below(3) as usize]);
                if a < b && partitions.insert((a, b)) {
                    network.partition(&a.to_string(), &b.to_string());
                    log(format!("partition n{a} n{b}"));
                }
            }
            2 if !partitions.is_empty() => {
                partitions.clear();
                network.heal();
                log("heal".to_owned());
            }
            _ => {
                let node = &nodes[rng.below(3) as usize];
                if let Some(up) = &node.up {
                    let (raft, id, value) = (up.raft.clone(), node.id, next_value);
                    next_value += 1;
                    let (history, acked) = (Arc::clone(&history), Arc::clone(&acked));
                    Types::spawn(async move {
                        if raft.client_write(create(value)).await.is_ok() {
                            let at = start.elapsed();
                            lock(&history).push(format!("{at:?} n{id} acknowledges {value}"));
                            lock(&acked).push(value);
                        }
                    });
                }
            }
        }
    }

    let applied = entries(&lock(&nodes[0].up.as_ref().unwrap().applied));
    for value in lock(&acked).iter() {
        assert!(
            applied.contains(value),
            "seed {seed}: acknowledged {value} is lost"
        );
    }
    let unique: BTreeSet<_> = applied.iter().collect();
    assert_eq!(
        unique.len(),
        applied.len(),
        "seed {seed}: an entry applied twice"
    );
    for node in &nodes {
        node.up.as_ref().unwrap().raft.shutdown().await.unwrap();
    }
    let history = std::mem::take(&mut *lock(&history));
    Run {
        history,
        leaders,
        applied,
    }
}

#[test]
fn a_seeded_run_with_power_cuts_and_partitions_replays_from_its_seed() {
    let mut runs = Vec::new();
    for seed in [1, 2, 3] {
        let run = self::run(seed);
        let cuts = run.history.iter().filter(|e| e.ends_with("cut")).count();
        let partitions = run
            .history
            .iter()
            .filter(|e| e.contains("partition"))
            .count();
        let what = format!(
            "seed {seed}: {cuts} cuts, {partitions} partitions, Leaders {:?}, {} applied",
            run.leaders,
            run.applied.len()
        );
        // The faults happened and the group still made progress through them.
        assert!(
            cuts >= 2 && partitions >= 2 && run.leaders.len() >= 3,
            "{what}"
        );
        assert!(run.applied.len() >= 20, "{what}");
        let again = self::run(seed);
        let pairs = run.history.iter().zip(&again.history).enumerate();
        if let Some((i, (a, b))) = pairs.into_iter().find(|(_, (a, b))| a != b) {
            panic!("seed {seed} does not replay: event {i} was {a}, then {b}");
        }
        assert_eq!(again, run, "seed {seed} does not replay");
        runs.push(run);
    }
    assert_ne!(runs[0].history, runs[1].history);
}

/// What a run of [`seat`] did: each change a Node showed, at its virtual instant; the voter
/// stopped, the Node cut off, if any, and the Node that took the stopped voter's seat.
#[derive(Debug, PartialEq)]
struct Seating {
    history: Vec<String>,
    stopped: NodeId,
    cut_off: Option<NodeId>,
    successor: NodeId,
}

/// Notes each change an up Node shows (its state, term, Leader, last applied entry and voters),
/// at the virtual instant `at`.
fn note(
    nodes: &[Node],
    shows: &mut BTreeMap<NodeId, String>,
    history: &mut Vec<String>,
    at: Duration,
) {
    for node in nodes {
        let Some(up) = &node.up else { continue };
        let m = up.raft.metrics().borrow_watched().clone();
        let voters: Vec<NodeId> = m.membership_config.membership().voter_ids().collect();
        let (state, term, leader) = (m.state, m.current_term, m.current_leader);
        let last = lock(&up.applied).last;
        let now = format!("{state:?} {term} {leader:?} {last:?} {voters:?}");
        if shows.insert(node.id, now.clone()).as_ref() != Some(&now) {
            history.push(format!("{at:?} n{} {now}", node.id));
        }
    }
}

/// A Node that shows itself the Leader, and its Raft.
fn leader(nodes: &[Node]) -> Option<(NodeId, Raft)> {
    let up = nodes
        .iter()
        .filter_map(|n| Some((n.id, &n.up.as_ref()?.raft)));
    let mut leaders = up.filter(|(_, r)| r.metrics().borrow_watched().state == ServerState::Leader);
    leaders.next().map(|(id, raft)| (id, raft.clone()))
}

/// Five Nodes, 1 to 3 voting and 4 and 5 not, over a network that loses and delays messages as
/// `seed` draws. A voter that does not lead stops, the seed may cut a non-voter off, and once the
/// Leader counts them down a Node the seed picks asks it to take the stopped voter's vote: the
/// call of `POST /cluster/nodes/{id}/unseat`, which names no successor.
async fn seat(seed: u64) -> Seating {
    let tmp = TempDir::new().unwrap();
    let faults = Faults {
        drop: 0.05,
        max_delay: Duration::from_millis(20),
    };
    let network = InMemoryNetwork::new(seed, faults);
    let mut rng = Rng::new(seed ^ 0x5ea7);
    let mut nodes: Vec<Node> = (1..=5)
        .map(|id| Node {
            id,
            disk: common::unsynced_fs(),
            dir: tmp.path().join(format!("n{id}")),
            up: None,
            starts: 0,
            restart_at: 0,
        })
        .collect();
    for node in &mut nodes {
        node.start(&network, seed).await;
    }
    let addr = |id: NodeId| NodeAddr {
        api: None,
        api_address: None,
        cluster: Some(id.to_string()),
        release: None,
    };
    let voters = BTreeMap::from([1, 2, 3].map(|id| (id, addr(id))));
    let first = &nodes[0].up.as_ref().unwrap().raft;
    first.initialize(voters).await.unwrap();
    let (mut shows, mut history) = (BTreeMap::new(), Vec::new());
    let start = Instant::now();
    let mut steps = 0;
    let mut step = |nodes: &[Node], history: &mut Vec<String>| {
        steps += 1;
        assert!(steps < 600, "seed {seed}: stuck at {:?}", start.elapsed());
        note(nodes, &mut shows, history, start.elapsed());
    };

    // 4 and 5 join as non-voters, once there is a Leader to add them.
    for id in [4, 5] {
        loop {
            tokio::time::sleep(STEP).await;
            step(&nodes, &mut history);
            let Some((_, raft)) = leader(&nodes) else {
                continue;
            };
            if raft.add_learner(id, addr(id), true).await.is_ok() {
                break;
            }
        }
    }
    // The seed stops a voter that does not lead, and may cut 4 or 5 off.
    let (leading, _) = leader(&nodes).expect("the Leader that added 5");
    let others: Vec<NodeId> = [1, 2, 3].into_iter().filter(|id| *id != leading).collect();
    let stopped = others[rng.below(2) as usize];
    nodes[stopped as usize - 1].stop().await;
    let cut_off = [None, Some(4), Some(5)][rng.below(3) as usize];
    if let Some(cut) = cut_off {
        for other in (1..=5).filter(|id| *id != cut) {
            network.partition(&cut.to_string(), &other.to_string());
        }
    }
    history.push(format!(
        "{:?} n{stopped} stops, {cut_off:?} cut off",
        start.elapsed()
    ));
    // Long enough for the Leader to count them down.
    let mut waited = Duration::ZERO;
    while waited <= DOWN_AFTER + STEP * 5 {
        tokio::time::sleep(STEP).await;
        waited += STEP;
        step(&nodes, &mut history);
    }

    // A Node the seed picks, among those up and not cut off, asks the Leader to take the stopped
    // voter's vote, again until answered: an answer lost after the change is `To(None)`.
    let askers: Vec<&Node> = (nodes.iter())
        .filter(|n| n.up.is_some() && Some(n.id) != cut_off)
        .collect();
    let asker = askers[rng.below(askers.len() as u64) as usize];
    let (raft, transport) = (
        &asker.up.as_ref().unwrap().raft,
        network.transport(&asker.id.to_string()),
    );
    loop {
        let unseat = Unseat {
            node: stopped,
            successor: None,
        };
        let answer = ask_unseat(raft, &*transport, unseat).await;
        history.push(format!(
            "{:?} n{} is answered {answer:?}",
            start.elapsed(),
            asker.id
        ));
        match answer {
            Seated::To(_) => break,
            Seated::Refused(why) => panic!("seed {seed}: refused: {why}"),
            Seated::Retry(_) => {
                tokio::time::sleep(STEP).await;
                step(&nodes, &mut history);
            }
        }
    }
    // Every Node up and not cut off applies the change: the stopped voter stays a Node, and one
    // Node takes its seat.
    let seated = loop {
        tokio::time::sleep(STEP).await;
        step(&nodes, &mut history);
        let catalogs: Vec<_> = (nodes.iter())
            .filter(|n| Some(n.id) != cut_off)
            .filter_map(|n| Some(lock(&n.up.as_ref()?.applied).catalog.clone()))
            .collect();
        let voters = |c: &thoth_server::catalog::Catalog| -> Vec<NodeId> {
            (c.nodes.iter().filter(|(_, n)| n.voter))
                .map(|(id, _)| id.as_u128())
                .collect()
        };
        let done = voters(&catalogs[0]).len() == 3 && !voters(&catalogs[0]).contains(&stopped);
        if done && catalogs.iter().all(|c| *c == catalogs[0]) {
            assert_eq!(catalogs[0].nodes.len(), 5, "seed {seed}");
            break voters(&catalogs[0]);
        }
    };
    let successor = *seated
        .iter()
        .find(|id| **id > 3)
        .expect("a non-voter seated");
    for node in &nodes {
        if let Some(up) = &node.up {
            up.raft.shutdown().await.unwrap();
        }
    }
    Seating {
        history,
        stopped,
        cut_off,
        successor,
    }
}

#[test]
fn the_node_seated_in_place_of_a_stopped_voter_is_the_same_on_every_run_of_a_seed() {
    let mut chosen = BTreeSet::new();
    // Seeds that cut off no Node, 5, and 4.
    for seed in [1, 2, 10] {
        let run = paused(seed, seat(seed));
        // Both 4 and 5 hold the whole log: the lowest id that is up takes the seat.
        let rule = if run.cut_off == Some(4) { 5 } else { 4 };
        assert_eq!(run.successor, rule, "seed {seed}: {run:#?}");
        let again = paused(seed, seat(seed));
        let pairs = run.history.iter().zip(&again.history).enumerate();
        if let Some((i, (a, b))) = pairs.into_iter().find(|(_, (a, b))| a != b) {
            panic!("seed {seed} does not replay: event {i} was {a}, then {b}");
        }
        assert_eq!(again, run, "seed {seed} does not replay");
        chosen.insert(run.successor);
    }
    assert_eq!(
        chosen,
        BTreeSet::from([4, 5]),
        "the seeds cut 4 off in no run, or in all"
    );
}

/// A fresh log store and state machine over the real disk, for openraft's storage suite.
struct Stores;

impl StoreBuilder<Types, LogStore, StateMachine, TempDir> for Stores {
    async fn build(&self) -> Result<(TempDir, LogStore, StateMachine), StorageError<Types>> {
        let dir = TempDir::new().unwrap();
        let fs = common::unsynced_fs();
        let log = LogStore::open(Arc::clone(&fs), dir.path()).unwrap();
        let state_machine = StateMachine::open(fs, dir.path()).unwrap();
        Ok((dir, log, state_machine))
    }
}

#[test]
fn the_log_store_and_state_machine_pass_openraft_s_storage_suite() {
    // The suite sleeps between some steps: in paused time, not real time.
    paused(0, async { Suite::test_all(Stores).await.unwrap() });
}

/// thoth-ng-5eyq.101: the power cut at each operation of a follower's log over six changes, the
/// writes of its committed position among them, which nothing syncs. Of what was not synced, the
/// files made and renamed, or the bytes written, are lost in part, as each seed draws. openraft's
/// own start then applies a Catalog the cluster committed: never the entry a former Leader
/// appended that no majority took, nor a change not told committed yet; and it lacks none of those
/// that the log's last durable write said were.
#[test]
fn a_power_cut_at_any_step_of_the_committed_position_starts_on_a_catalog_the_cluster_committed() {
    const CHANGES: u64 = 6;
    let id = |term: u64, index: u64| {
        LogIdOf::<Types>::new(VoteOf::<Types>::new_committed(term, 1).leader_id, index)
    };
    let entry = |log_id, value| EntryOf::<Types> {
        log_id,
        payload: EntryPayload::Normal(create(value)),
    };
    // How many changes were told committed, and how many of them the log's last write carried so.
    let follow = |fs: Arc<dyn Fs>, dir: &Path| -> (u64, u64) {
        let (mut told, mut carried) = (0, 0);
        let Ok(mut log) = LogStore::open(fs, dir) else {
            return (0, 0);
        };
        // Until the cut.
        let _ = paused(0, async {
            for i in 0..CHANGES {
                let term = if i < 3 { 1 } else { 2 };
                if i == 3 {
                    // The former Leader's, taken back by the next.
                    let alone = [entry(id(1, 3), 99)];
                    log.append(alone, IOFlushed::noop()).await?;
                    // For a cut of the next line's write.
                    carried = told;
                    log.truncate_after(Some(id(1, 2))).await?;
                }
                let next = [entry(id(term, i), i)];
                log.append(next, IOFlushed::noop()).await?;
                (carried, told) = (told, i + 1);
                log.save_committed(Some(id(term, i))).await?;
            }
            std::io::Result::Ok(())
        });
        (told, carried)
    };
    // Whether the start lacks a change told committed.
    let behind = |fs: Arc<dyn Fs>, dir: &Path, (told, carried): (u64, u64), what: &str| {
        let log = LogStore::open(Arc::clone(&fs), dir);
        let mut log = log.unwrap_or_else(|e| panic!("{what}: {e}"));
        let mut state = StateMachine::open(fs, dir).unwrap();
        paused(0, async {
            let mut start = StorageHelper::new(&mut log, &mut state).with_id(2);
            let started = start.get_initial_state().await;
            started.unwrap_or_else(|e| panic!("{what}: {e}"));
        });
        let applied = entries(&lock(&state.applied));
        let held = applied.len() as u64;
        assert_eq!(applied, (0..held).collect::<Vec<_>>(), "{what}");
        assert!(
            carried <= held && held <= told,
            "{what}: {held} applied, {told} told committed, {carried} carried by the log"
        );
        held < told
    };
    let counts = {
        let dir = TempDir::new().unwrap();
        let fault = Arc::new(FaultFs::new(common::unsynced_fs()));
        assert_eq!(follow(fault.clone(), dir.path()).0, CHANGES);
        OpKind::ALL.map(|op| (op, fault.op_count(op)))
    };
    let cuts = |written: bool, seed: u64| -> Vec<bool> {
        let cuts = counts
            .iter()
            .flat_map(|(op, n)| (1..=*n).map(|nth| (*op, nth)));
        let cut = |(op, nth)| {
            let (dir, disk) = (TempDir::new().unwrap(), common::unsynced_fs());
            let fault = Arc::new(match written {
                true => FaultFs::with_partial_writes(disk, seed),
                false => FaultFs::with_partial_dir_entries(disk, seed),
            });
            fault.crash_at(op, nth);
            let told = follow(fault.clone(), dir.path());
            let what = format!("{op:?} #{nth}, seed {seed}, bytes {written}");
            behind(fault.recover(), dir.path(), told, &what)
        };
        cuts.map(cut).collect()
    };
    let behind: Vec<bool> = std::thread::scope(|s| {
        let runs = [true, false]
            .into_iter()
            .flat_map(|w| (0..4).map(move |seed| (w, seed)));
        let runs: Vec<_> = runs
            .map(|(w, seed)| s.spawn(move || cuts(w, seed)))
            .collect();
        runs.into_iter().flat_map(|r| r.join().unwrap()).collect()
    });
    assert!(behind.contains(&true) && behind.contains(&false));
}

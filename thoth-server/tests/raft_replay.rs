//! The Catalog's Raft group in one process (ADR-0016, thoth-ng-yyyx.2): three Nodes over
//! `FaultFs`, the in-memory transport and tokio's paused clock, with power cuts, partitions,
//! lost and delayed messages all drawn from one seed. A run is a function of its seed: the same
//! seed gives the same applied entries and the same Leaders, at the same virtual instants. Each
//! write creates a Collection, so the entries applied are the Collections in the Catalog.
mod common;

use openraft::async_runtime::WatchReceiver;
use openraft::testing::log::{StoreBuilder, Suite};
use openraft::type_config::TypeConfigExt;
use openraft::{Config, ServerState, SnapshotPolicy, StorageError};
use std::collections::{BTreeMap, BTreeSet};
use std::path::PathBuf;
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tempfile::TempDir;
use thoth_engine::fs::{FaultFs, Fs, OpKind};
use thoth_engine::vector::kmeans::Rng;
use thoth_server::catalog::{shard_ranges, Change, Collection, CollectionState, NodeAddr};
use thoth_server::raft::{
    handler, Applied, LogStore, Network, NodeId, Raft, Runtime, StateMachine, Types,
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
        version: 0,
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
        let raft = Raft::new(self.id, config(), network_side, log, state_machine)
            .await
            .unwrap();
        network.serve(&name, handler(raft.clone(), network.transport(&name)));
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
        cluster: Some(id.to_string()),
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

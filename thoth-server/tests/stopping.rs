//! A Node that stops replaces its Primary Replicas before its Shards close (clustering design
//! section 9.3, thoth-ng-6xc9.56): stopped as SIGTERM stops it, or for a failed Shard, it names
//! another member of each one's In-sync set by the change the Leader makes for a Node down,
//! cause `node_stopping`, so the Shard's writes are taken again within a planned stop's budget
//! rather than once the Node has exited and the Leader has counted it silent past
//! `server.primary_replica_timeout`. Nodes in one process, on one in-memory network, each over
//! its own data directory, driven through their HTTP API, as in `replicas.rs`.
mod common;

use axum::http::{HeaderMap, StatusCode};
use axum::Router;
use common::*;
use serde_json::{json, Value};
use std::collections::{BTreeMap, BTreeSet};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, OnceLock};
use std::thread::JoinHandle;
use std::time::{Duration, Instant};
use thoth_engine::fs::{FaultFs, Fs, RealFs};
use thoth_engine::manifest::ReplicaRole;
use thoth_engine::telemetry::Telemetry;
use thoth_server::admin;
use thoth_server::catalog::{Catalog, Collection, ShardRange};
use thoth_server::config::Config;
use thoth_server::coordinator::{Coordinator, Stop, PRIMARY_REPLICA_CHANGES};
use thoth_server::host::ShardHost;
use thoth_server::transport::{Faults, InMemoryNetwork};
use uuid::Uuid;

/// A Node: its Coordinator and its two ports.
struct Node {
    coordinator: Arc<Coordinator>,
    api: Router,
    admin: Router,
}

impl Node {
    fn id(&self) -> Uuid {
        self.coordinator.node_id()
    }
}

/// A Node over `dir`, its files through `fs`, on `network`, holding the tests' cluster key,
/// Packs sealed within a tenth of a second, its configuration then `tune`d.
fn node(
    fs: Arc<dyn Fs>,
    dir: &Path,
    network: &Arc<InMemoryNetwork>,
    tune: fn(&mut Config),
) -> Node {
    let mut config = config(dir);
    config.server.cluster_key_file = dir.join("cluster.key");
    std::fs::write(&config.server.cluster_key_file, "cluster-key-for-tests").unwrap();
    config.engine.log.seal_age = Duration::from_millis(100);
    config.engine.log.maintenance_interval = Duration::from_millis(50);
    tune(&mut config);
    config.validate().unwrap();
    let coordinator = Coordinator::open_on(fs, &config, Arc::clone(network)).unwrap();
    let started = admin::Started::new(OnceLock::new());
    let _ = started.set(Arc::clone(&coordinator));
    Node {
        api: thoth_server::http::router(Arc::clone(&coordinator)),
        admin: admin::router(started, Telemetry::new()),
        coordinator,
    }
}

/// A cluster: its network, its Nodes' directories, and its Nodes, each over its own, its files
/// through a [`FaultFs`] of its own.
struct Cluster {
    network: Arc<InMemoryNetwork>,
    dirs: Vec<tempfile::TempDir>,
    faults: Vec<Arc<FaultFs>>,
    nodes: Vec<Node>,
    tune: fn(&mut Config),
    /// Last, so let go once the directories are gone.
    _alone: MutexGuard<'static, ()>,
}

/// Held by each [`Cluster`] while it lives, so this file's tests run one at a time: each times
/// a stop's pauses, which the syncs of another's Nodes would stretch (thoth-ng-6xc9.124).
static ALONE: Mutex<()> = Mutex::new(());

impl Cluster {
    /// `n` Nodes, `tune`d, the first the Leader and the others joined to it; once each holds
    /// the same Catalog.
    fn of(n: usize, tune: fn(&mut Config)) -> Self {
        let alone = ALONE.lock().unwrap_or_else(|p| p.into_inner());
        global_telemetry();
        let network = InMemoryNetwork::new(0, Faults::default());
        let dirs: Vec<_> = (0..n).map(|_| tempfile::tempdir().unwrap()).collect();
        let faults: Vec<_> = (0..n)
            .map(|_| Arc::new(FaultFs::new(Arc::new(RealFs))))
            .collect();
        let nodes: Vec<Node> = (dirs.iter().zip(&faults))
            .map(|(d, fs)| node(fs.clone(), d.path(), &network, tune))
            .collect();
        let catalog = nodes[0].coordinator.catalog();
        let address = catalog.nodes[&nodes[0].id()].addr.cluster.clone().unwrap();
        runtime().block_on(async {
            for node in &nodes[1..] {
                let body = json!({ "address": address }).to_string();
                let joined = call(&node.admin, "POST", "/cluster/join", &body).await;
                assert_eq!(joined.0, StatusCode::OK, "{}", joined.1);
            }
        });
        let cluster = Self {
            network,
            dirs,
            faults,
            nodes,
            tune,
            _alone: alone,
        };
        cluster.same();
        cluster
    }

    /// Waits until every Node reads the same Catalog, and returns it.
    fn same(&self) -> Arc<Catalog> {
        let start = Instant::now();
        loop {
            let read: Vec<Arc<Catalog>> = (self.nodes.iter())
                .map(|n| n.coordinator.catalog())
                .collect();
            if read.iter().all(|c| *c == read[0]) {
                return Arc::clone(&read[0]);
            }
            assert!(start.elapsed() < Duration::from_secs(60), "{read:#?}");
            std::thread::sleep(Duration::from_millis(10));
        }
    }

    /// Ends the Node at `at` as its process ends once stopped: its Shards closed, then its
    /// Coordinator dropped.
    fn exit(&mut self, at: usize) {
        let node = self.nodes.remove(at);
        drop((node.api, node.admin));
        node.coordinator.close();
        let dropped = stopped(node.coordinator, Duration::from_secs(60));
        assert!(dropped, "still held");
    }

    /// Starts again the Node ended at `at`, over the `at`th directory.
    fn start(&mut self, at: usize) {
        let fs = self.faults[at].clone();
        let up = node(fs, self.dirs[at].path(), &self.network, self.tune);
        self.nodes.insert(at, up);
    }
}

impl Drop for Cluster {
    /// Stops every Node before `dirs` goes, at a test's end or a failure's unwind.
    fn drop(&mut self) {
        stop_all(self.nodes.drain(..).map(|n| n.coordinator));
    }
}

/// [`articles`] named `name`, on `shards` Shards of `replicas` Replicas each.
fn declared(name: &str, shards: u32, replicas: u32) -> String {
    let mut decl = articles(shards);
    decl["name"] = json!(name);
    decl["replicas"] = json!(replicas);
    decl.to_string()
}

/// Sends the create `body` to `node` until it answers 201, as a client does after a 503 of a
/// placed Node that has not opened its Replicas yet.
fn created(node: &Node, body: &str) {
    let start = Instant::now();
    loop {
        let (status, answer) = runtime().block_on(call(&node.api, "POST", COLLECTIONS, body));
        if status == StatusCode::CREATED {
            return;
        }
        assert_eq!(answer["error"]["code"], "cluster_unavailable", "{answer}");
        assert!(start.elapsed() < Duration::from_secs(120), "{answer}");
    }
}

/// Waits until `holds` holds, for at most 60 s, `what` saying what it waits for.
fn eventually(what: &str, mut holds: impl FnMut() -> bool) {
    let start = Instant::now();
    while !holds() {
        assert!(start.elapsed() < Duration::from_secs(60), "{what}");
        std::thread::sleep(Duration::from_millis(20));
    }
}

/// Waits until every Replica of every Shard of `articles` is in its Shard's In-sync set, as
/// every Node reads it; returns the Collection.
fn all_in_sync(cluster: &Cluster) -> Collection {
    let start = Instant::now();
    loop {
        let catalog = cluster.same();
        let c = catalog.collection(1, "articles").unwrap();
        if c.shards.iter().all(|s| s.in_sync == s.placement) {
            return c.clone();
        }
        assert!(start.elapsed() < Duration::from_secs(60), "{c:#?}");
        std::thread::sleep(Duration::from_millis(20));
    }
}

/// The places of the Shards of `c` whose Primary Replica the Node of id `id` holds.
fn led_by(c: &Collection, id: Uuid) -> Vec<usize> {
    let led = c.shards.iter().enumerate();
    let led = led.filter(|(_, s)| s.primary_replica == Some(id));
    led.map(|(at, _)| at).collect()
}

/// The first `i` from `from` on whose `doc-{i}` is on Shard `at` of `c`.
fn doc_on(c: &Collection, at: usize, from: u64) -> u64 {
    (from..)
        .find(|i| c.shard_of(format!("doc-{i}").as_bytes()) == at)
        .unwrap()
}

/// Puts `doc-{i}` of `articles` through `api` under Op id `w{i}`: its status, headers, answer.
fn put(api: &Router, i: u64) -> (StatusCode, HeaderMap, Value) {
    let (path, body, op) = (document(&format!("doc-{i}")), article(i), format!("w{i}"));
    let (headers, body) = ([("Op-Id", op.as_str())], body.to_string());
    runtime().block_on(send(api, "PUT", &path, &headers, &body))
}

/// A get of `doc-{i}` of `articles` through `api`: its status and answer.
fn get(api: &Router, i: u64) -> (StatusCode, Value) {
    runtime().block_on(call(api, "GET", &document(&format!("doc-{i}")), ""))
}

/// How many changes of Primary Replica of `c` were made for `cause`.
fn primary_replica_changes(c: &Collection, cause: &str) -> u64 {
    let id = c.id.to_string();
    let labels = [("collection", id.as_str()), ("cause", cause)];
    let counted = global_telemetry().snapshot();
    counted
        .counter(PRIMARY_REPLICA_CHANGES, &labels)
        .unwrap_or(0)
}

/// A client writing to Shard `at` of `c` through `api`, one document at a time, each sent again
/// under its Op id until acknowledged, as a client retries a 503, the only refusal it may see.
/// It runs until it is told to stop, then answers the refusals' codes and how many.
struct Writer {
    /// Each `i` whose `doc-{i}` is acknowledged, and when.
    acked: Arc<Mutex<Vec<(u64, Instant)>>>,
    done: Arc<AtomicBool>,
    writing: JoinHandle<BTreeMap<String, usize>>,
}

impl Writer {
    fn start(api: Router, c: &Collection, at: usize) -> Self {
        let acked: Arc<Mutex<Vec<(u64, Instant)>>> = Arc::default();
        let (c, done) = (c.clone(), Arc::new(AtomicBool::new(false)));
        let (seen, stop) = (Arc::clone(&acked), Arc::clone(&done));
        let writing = std::thread::spawn(move || {
            let mut refused = BTreeMap::new();
            let mut i = doc_on(&c, at, 0);
            while !stop.load(Ordering::SeqCst) {
                let (status, _, answer) = put(&api, i);
                if status == StatusCode::OK {
                    seen.lock().unwrap().push((i, Instant::now()));
                    i = doc_on(&c, at, i + 1);
                    continue;
                }
                assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE, "doc-{i}: {answer}");
                let code = answer["error"]["code"].as_str().unwrap_or_default();
                *refused.entry(code.to_owned()).or_insert(0) += 1;
                std::thread::sleep(Duration::from_millis(20));
            }
            refused
        });
        Self {
            acked,
            done,
            writing,
        }
    }

    /// How many writes were acknowledged after `since`.
    fn acked_after(&self, since: Instant) -> usize {
        let acked = self.acked.lock().unwrap();
        acked.iter().filter(|(_, at)| *at > since).count()
    }

    /// Stops the client: each `i` acknowledged, the longest wait from `since` on between two
    /// writes acknowledged one after the other, the first measured from `since`, and the
    /// refusals.
    fn end(self, since: Instant) -> (Vec<u64>, Duration, BTreeMap<String, usize>) {
        self.done.store(true, Ordering::SeqCst);
        let refused = self.writing.join().unwrap();
        let acked = self.acked.lock().unwrap();
        let (mut last, mut longest) = (since, Duration::ZERO);
        for at in acked.iter().map(|(_, at)| *at).filter(|at| *at > since) {
            longest = longest.max(at - last);
            last = at;
        }
        (acked.iter().map(|(i, _)| *i).collect(), longest, refused)
    }
}

/// Waits until `writer` has `n` writes acknowledged after `since`, for at most 60 s.
fn taken_again(writer: &Writer, since: Instant, n: usize) {
    eventually("writes taken again", || writer.acked_after(since) >= n);
}

/// The Replica `node` holds open of Shard `s` of `c`.
fn replica(node: &Node, c: &Collection, s: &ShardRange) -> Arc<ShardHost> {
    let found = node.coordinator.replicas(c.id).into_iter();
    let mut found = found.filter(|r| r.identity.shard_id == s.shard_id);
    found
        .next()
        .unwrap_or_else(|| panic!("Node {} holds no Shard {}", node.id(), s.shard_id))
}

/// The directory of the Replica of Shard `s` of `c` on the Node at `at` of `cluster`.
fn shard_dir(cluster: &Cluster, at: usize, c: &Collection, s: &ShardRange) -> PathBuf {
    let collections = cluster.dirs[at].path().join("collections");
    (collections.join(c.id.to_string())).join(format!("shard-{}", s.shard_id))
}

fn no_change(_: &mut Config) {}

/// A planned stop's pause budget (design section 9.3): the writes to each Shard the Node
/// stopping held a Replica of pause less than this from the stop on. Only the owner raises it.
const PLANNED_STOP: Duration = Duration::from_secs(2);

/// What a loaded machine (other suites running beside this one) may add to one pause. Each pause
/// is held to [`PLANNED_STOP`] plus this, the shortest of a stop's to the budget itself, which a
/// change that lengthens every pause cannot pass, though load stretches only some.
const LOADED: Duration = Duration::from_secs(2);

/// Holds the `pauses` of the writes to the Shards of one stop to a planned stop's budget, as a
/// loaded machine allows ([`LOADED`]).
fn within_budget(pauses: [Duration; 2]) {
    for pause in pauses {
        assert!(pause < PLANNED_STOP + LOADED, "{pauses:?}");
    }
    let shortest = pauses.into_iter().min().unwrap();
    assert!(shortest < PLANNED_STOP, "{pauses:?}");
}

/// A Node stopped as SIGTERM stops it, on the default settings, names the other in-sync Replica
/// of the Shard of 2 Replicas it leads the Primary Replica before its Shards close, by one
/// change counted `node_stopping`; a client writing to that Shard throughout through the other
/// Node, and another to the Shard whose Secondary Replica it holds, have their writes taken
/// again within a planned stop's budget ([`within_budget`]), though the Node has not exited (no
/// `node_down` could come), and lose none they saw acknowledged: the one named takes the role
/// as the Node stopping gives it up (`thoth-ng-6xc9.91`), its writer and its publishes waiting on
/// no other Shard's (`thoth-ng-6xc9.124`). Its Shard of a Collection of one Replica gets no
/// change. Exited and started again, the Node follows the new Primary Replica as a Secondary
/// Replica and holds every acknowledged write.
#[test]
fn a_node_stopping_replaces_its_primary_replicas_and_their_shards_take_writes_again_within_a_planned_stop_s_budget(
) {
    let mut cluster = Cluster::of(2, no_change);
    created(&cluster.nodes[0], &declared("articles", 2, 2));
    created(&cluster.nodes[0], &declared("notes", 2, 1));
    let c = all_in_sync(&cluster);
    let (old, new) = (cluster.nodes[1].id(), cluster.nodes[0].id());
    let at = led_by(&c, old)[0];
    let s = c.shards[at].clone();
    let catalog = cluster.same();
    let notes = catalog.collection(1, "notes").unwrap().clone();
    assert!(!led_by(&notes, old).is_empty(), "{notes:#?}");
    let api = cluster.nodes[0].api.clone();
    let writer = Writer::start(api.clone(), &c, at);
    // The Shard the other Node leads, whose Secondary Replica the Node stopping holds.
    let held = Writer::start(api, &c, led_by(&c, new)[0]);
    let started = Instant::now();
    taken_again(&writer, started, 3);
    taken_again(&held, started, 3);
    let stopping = Instant::now();
    cluster.nodes[1].coordinator.stop(Stop::Terminated);
    let changed_in = stopping.elapsed();
    // Named as the stop returns, by the Node stopping: the Leader counts no Node down. Read
    // there, where the commit is applied once the stop returns: the stop waits on the other
    // Node no longer once it heard the word (thoth-ng-6xc9.124), which may apply it later.
    let catalog = cluster.nodes[1].coordinator.catalog();
    let replaced = &catalog.collection(1, "articles").unwrap().shards[at];
    assert_eq!(replaced.primary_replica, Some(new));
    assert_eq!(replaced.primary_term, s.primary_term + 1);
    assert_eq!(replaced.in_sync, BTreeSet::from([new]));
    assert_eq!(replaced.placement, s.placement);
    assert_eq!(catalog.collection(1, "notes").unwrap().shards, notes.shards);
    assert_eq!(primary_replica_changes(&c, "node_stopping"), 1);
    for cause in [
        "node_down",
        "node_stopping",
        "writer_stalled",
        "shard_failed",
    ] {
        assert_eq!(primary_replica_changes(&notes, cause), 0, "{cause}");
    }
    // The client's writes are taken again by the new Primary Replica, the Node still up.
    taken_again(&writer, stopping + changed_in, 3);
    taken_again(&held, stopping + changed_in, 3);
    let (acked, longest, refused) = writer.end(stopping);
    let (held_acked, held_longest, held_refused) = held.end(stopping);
    println!(
        "replaced in {changed_in:?}; writes to the Shard it led taken again at most {longest:?} after the stop, refusals {refused:?}; to the Shard whose Secondary Replica it held, {held_longest:?}, refusals {held_refused:?}"
    );
    within_budget([longest, held_longest]);
    let primary = replica(&cluster.nodes[0], &c, &s);
    assert_eq!(primary.shard.replica().role, ReplicaRole::PrimaryReplica);
    assert_eq!(primary_replica_changes(&c, "node_down"), 0);
    // No write acknowledged is lost.
    for i in acked.iter().chain(&held_acked) {
        let (status, got) = get(&cluster.nodes[0].api, *i);
        assert_eq!(status, StatusCode::OK, "doc-{i}: {got}");
    }
    // Exited and back, the Node follows the new Primary Replica and holds every write.
    drop(primary);
    cluster.exit(1);
    cluster.start(1);
    let c = all_in_sync(&cluster);
    let s = &c.shards[at];
    assert_eq!(s.primary_replica, Some(new));
    assert_eq!(s.primary_term, replaced.primary_term);
    let (back, primary) = (
        replica(&cluster.nodes[1], &c, s),
        replica(&cluster.nodes[0], &c, s),
    );
    eventually("the Secondary Replica holds the log", || {
        back.shard.durable_seq() == primary.shard.durable_seq()
    });
    for i in &acked {
        let pk = format!("doc-{i}");
        let got = primary.shard.get(pk.as_bytes()).unwrap();
        assert!(got.is_some(), "{pk}");
        eventually(&pk, || back.shard.get(pk.as_bytes()).unwrap() == got);
    }
    let catalog = cluster.same();
    assert_eq!(catalog.collection(1, "notes").unwrap().shards, notes.shards);
}

/// A Node stopping for a failed Shard (`Stop::ShardFailed`) replaces its other Primary Replicas
/// as it stops, each counted `node_stopping`, while the failed Shard's own is replaced as
/// before, counted `shard_failed`; none `node_down`, and the other Shard takes writes again.
#[test]
fn a_node_stopping_for_a_failed_shard_replaces_its_other_primary_replicas_and_the_failed_one_stays_shard_failed(
) {
    fn timeouts(config: &mut Config) {
        config.server.primary_replica_timeout = Duration::from_secs(3);
        config.server.replica_lease = Duration::from_secs(2);
    }
    let cluster = Cluster::of(2, timeouts);
    created(&cluster.nodes[0], &declared("articles", 4, 2));
    let c = all_in_sync(&cluster);
    let (old, new) = (cluster.nodes[1].id(), cluster.nodes[0].id());
    let led = led_by(&c, old);
    let (failed, other) = (led[0], led[1]);
    cluster.faults[1].fail_under(&shard_dir(&cluster, 1, &c, &c.shards[failed]));
    let (status, _, answer) = put(&cluster.nodes[0].api, doc_on(&c, failed, 0));
    assert_ne!(status, StatusCode::OK, "{answer}");
    let replaced = |at: usize| {
        let catalog = cluster.nodes[0].coordinator.catalog();
        catalog.collection(1, "articles").unwrap().shards[at].clone()
    };
    eventually("both Shards' Primary Replicas replaced", || {
        (led.iter()).all(|at| replaced(*at).primary_term > c.shards[*at].primary_term)
    });
    let stopping = cluster.nodes[1].coordinator.stopping();
    assert_eq!(stopping, Some(Stop::ShardFailed));
    for at in [failed, other] {
        let s = replaced(at);
        assert_eq!(s.primary_replica, Some(new), "{s:?}");
        assert_eq!(s.primary_term, c.shards[at].primary_term + 1, "{s:?}");
        assert_eq!(s.in_sync, BTreeSet::from([new]), "{s:?}");
    }
    eventually("each change counted", || {
        primary_replica_changes(&c, "shard_failed") == 1
            && primary_replica_changes(&c, "node_stopping") == 1
    });
    assert_eq!(primary_replica_changes(&c, "node_down"), 0);
    let j = doc_on(&c, other, 0);
    eventually("writes taken again", || {
        put(&cluster.nodes[0].api, j).0 == StatusCode::OK
    });
}

/// The Leader stopping replaces its Primary Replica as any Node does: its change commits
/// while it runs, as does its Secondary Replica's removal from its In-sync set
/// (`thoth-ng-6xc9.90`), then it exits at once and the two others elect a Leader. Writes to the
/// Shard it led and to the Shard whose Secondary Replica it held are taken again within a
/// planned stop's budget ([`within_budget`]), no acknowledged write lost.
#[test]
fn the_leader_stopping_replaces_its_primary_replica_before_it_exits() {
    let mut cluster = Cluster::of(3, no_change);
    eventually("three voters", || {
        (cluster.same().nodes.values()).filter(|n| n.voter).count() == 3
    });
    created(&cluster.nodes[0], &declared("articles", 3, 2));
    let c = all_in_sync(&cluster);
    let leader = cluster.nodes[0].id();
    let at = led_by(&c, leader)[0];
    let follows = |s: &ShardRange| s.secondary_replicas().any(|n| n == leader);
    let followed = c
        .shards
        .iter()
        .position(follows)
        .expect("a Secondary Replica there");
    let api = cluster.nodes[1].api.clone();
    let (led, held) = (
        Writer::start(api.clone(), &c, at),
        Writer::start(api.clone(), &c, followed),
    );
    let started = Instant::now();
    taken_again(&led, started, 3);
    taken_again(&held, started, 3);
    let stopping = Instant::now();
    cluster.nodes[0].coordinator.stop(Stop::Terminated);
    let changed_in = stopping.elapsed();
    assert_eq!(primary_replica_changes(&c, "node_stopping"), 1);
    cluster.exit(0);
    let exited = stopping.elapsed();
    let catalog = cluster.same();
    let s = &catalog.collection(1, "articles").unwrap().shards[at];
    assert_ne!(s.primary_replica, Some(leader));
    assert_eq!(s.primary_term, c.shards[at].primary_term + 1);
    let now = Instant::now();
    taken_again(&led, now, 3);
    taken_again(&held, now, 3);
    let (acked, longest, refused) = led.end(stopping);
    let (held_acked, held_longest, held_refused) = held.end(stopping);
    println!(
        "the Leader replaced it in {changed_in:?} and exited {exited:?} after its stop; writes to the Shard it led taken again at most {longest:?} after the stop, refusals {refused:?}; to the Shard whose Secondary Replica it held, {held_longest:?}, refusals {held_refused:?}"
    );
    within_budget([longest, held_longest]);
    assert_eq!(primary_replica_changes(&c, "node_down"), 0);
    for i in acked.iter().chain(&held_acked) {
        let (status, got) = get(&api, *i);
        assert_eq!(status, StatusCode::OK, "doc-{i}: {got}");
    }
}

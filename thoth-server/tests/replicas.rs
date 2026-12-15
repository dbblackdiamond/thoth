//! Secondary Replicas and the In-sync set (clustering design section 9, thoth-ng-6xc9.2 and
//! thoth-ng-6xc9.3): Nodes in one process, on one in-memory network, each over its own data
//! directory, driven through their HTTP API. A Collection created with `replicas` above 1 has
//! that many Replicas of each Shard, each on a Node of its own; each Node opens those placed on
//! it, the Secondary Replicas as such, and each Secondary Replica follows its Primary Replica's
//! Canonical log. Caught up, it enters its Shard's In-sync set, and a write is acknowledged
//! once every Replica of the set holds it (CL2).
mod common;

use axum::http::StatusCode;
use axum::Router;
use common::*;
use serde_json::{json, Value};
use std::collections::{BTreeSet, HashMap};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, OnceLock};
use std::time::{Duration, Instant};
use thoth_engine::config::{EngineConfig, Pool};
use thoth_engine::fs::{FaultFs, Fs, RealFs};
use thoth_engine::manifest::{ReplicaRole, ReplicaState};
use thoth_engine::telemetry::Telemetry;
use thoth_format::RecordBody;
use thoth_server::admin;
use thoth_server::catalog::{
    replica_holder, Catalog, Collection, MoveStep, ShardRange, RELEASE, SHARDS_BELOW_MIN_IN_SYNC,
};
use thoth_server::config::{Config, RaiseClusterLevel};
use thoth_server::coordinator::{
    ApiError, Coordinator, Stop, IN_SYNC_CHANGES, PRIMARY_REPLICA_CHANGES,
    REPLICA_INDEXING_LAG_SECONDS, REPLICA_LAG_SECONDS, REPLICA_LAG_SEQS,
};
use thoth_server::host::ShardHost;
use thoth_server::shard_service::{ShardClient, ShardRequest, ShardResponse};
use thoth_server::transport::{Faults, Handler, InMemoryNetwork};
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

    /// Its cluster address, as its Catalog records it.
    fn address(&self) -> String {
        let catalog = self.coordinator.catalog();
        let addr = &catalog.nodes[&self.id()].addr;
        addr.cluster.clone().unwrap()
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
    let coordinator = Coordinator::open_on(fs, &config, Arc::clone(network));
    let coordinator = coordinator.unwrap();
    let started = admin::Started::new(OnceLock::new());
    let _ = started.set(Arc::clone(&coordinator));
    Node {
        api: thoth_server::http::router(Arc::clone(&coordinator)),
        admin: admin::router(started, Telemetry::new()),
        coordinator,
    }
}

/// A cluster: its network, its Nodes' directories, and its Nodes, each over its own, its files
/// through a [`FaultFs`] of its own, so that its power can be cut. Dropped, it stops its Nodes
/// before their directories go.
struct Cluster {
    network: Arc<InMemoryNetwork>,
    dirs: Vec<tempfile::TempDir>,
    faults: Vec<Arc<FaultFs>>,
    nodes: Vec<Node>,
    tune: fn(&mut Config),
}

impl Cluster {
    /// `n` Nodes, `tune`d, the first the Leader and the others joined to it; once each holds
    /// the same Catalog.
    fn of(n: usize, tune: fn(&mut Config)) -> Self {
        global_telemetry();
        let network = InMemoryNetwork::new(0, Faults::default());
        let dirs: Vec<_> = (0..n).map(|_| tempfile::tempdir().unwrap()).collect();
        let faults: Vec<_> = (0..n)
            .map(|_| Arc::new(FaultFs::new(Arc::new(RealFs))))
            .collect();
        let nodes: Vec<Node> = (dirs.iter().zip(&faults))
            .map(|(d, fs)| node(fs.clone(), d.path(), &network, tune))
            .collect();
        let address = nodes[0].address();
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

    /// The Node of id `id`, and where it is in `nodes`.
    fn at(&self, id: Uuid) -> usize {
        self.nodes.iter().position(|n| n.id() == id).unwrap()
    }

    /// Stops the Node at `at`, and returns once its Coordinator is dropped.
    fn stop(&mut self, at: usize) {
        let node = self.nodes.remove(at);
        drop((node.api, node.admin));
        let dropped = stopped(node.coordinator, Duration::from_secs(60));
        assert!(dropped, "still held");
    }

    /// Starts again the Node stopped at `at`, over the `at`th directory: [`Self::stop`] and
    /// this keep each Node at its directory's place.
    fn start(&mut self, at: usize) {
        let fs = self.faults[at].clone();
        let up = node(fs, self.dirs[at].path(), &self.network, self.tune);
        self.nodes.insert(at, up);
    }

    /// Cuts the power of the Node at `at`, then starts it again over what its files held
    /// durably.
    fn cut(&mut self, at: usize) {
        let durable = self.faults[at].recover();
        self.faults[at] = Arc::new(FaultFs::new(durable));
        self.stop(at);
        self.start(at);
    }
}

impl Drop for Cluster {
    /// Stops every Node before `dirs` goes, at a test's end or a failure's unwind.
    fn drop(&mut self) {
        stop_all(self.nodes.drain(..).map(|n| n.coordinator));
    }
}

/// [`articles`] on `shards` Shards of `replicas` Replicas each.
fn replicated(shards: u32, replicas: u32) -> String {
    let mut decl = articles(shards);
    decl["replicas"] = json!(replicas);
    decl.to_string()
}

/// Sends the create `body` to `node` until it answers 201, as a client does after a 503 of a
/// placed Node that has not opened its Replicas yet; returns the Collection.
fn created(node: &Node, body: &str) -> Value {
    let start = Instant::now();
    loop {
        let (status, answer) = runtime().block_on(call(&node.api, "POST", COLLECTIONS, body));
        if status == StatusCode::CREATED {
            return answer;
        }
        assert_eq!(answer["error"]["code"], "cluster_unavailable", "{answer}");
        assert!(start.elapsed() < Duration::from_secs(120), "{answer}");
    }
}

/// Writes documents `doc-{i}` for each `i` of `ids` through `node`, one batch: the answer.
fn post(node: &Node, ids: std::ops::Range<u64>) -> (StatusCode, Value) {
    let documents: Vec<Value> = ids.map(batch_article).collect();
    let body = json!({ "documents": documents }).to_string();
    let path = format!("{COLLECTIONS}/articles/documents");
    runtime().block_on(call(&node.api, "POST", &path, &body))
}

/// Puts `doc-{i}` through `api`, one at a time: the answer.
fn put(api: &Router, i: u64) -> (StatusCode, Value) {
    let (path, body) = (document(&format!("doc-{i}")), article(i).to_string());
    runtime().block_on(call(api, "PUT", &path, &body))
}

/// [`post`], acknowledged: the answer. Under an Op id of its own, sent again under it while
/// answered 504, as a client does: on a loaded machine a write waiting on a Secondary Replica
/// may outlast the request deadline (thoth-ng-6xc9.98).
fn write(node: &Node, ids: std::ops::Range<u64>) -> Value {
    static WRITES: AtomicU64 = AtomicU64::new(0);
    let op = format!("write-{}", WRITES.fetch_add(1, Ordering::SeqCst));
    let documents: Vec<Value> = ids.map(batch_article).collect();
    let body = json!({ "documents": documents }).to_string();
    let (path, headers) = (
        format!("{COLLECTIONS}/articles/documents"),
        [("Op-Id", &*op)],
    );
    let start = Instant::now();
    loop {
        let sent = send(&node.api, "POST", &path, &headers, &body);
        let (status, _, answer) = runtime().block_on(sent);
        let late = status == StatusCode::GATEWAY_TIMEOUT;
        if !late || start.elapsed() > Duration::from_secs(60) {
            assert_eq!(status, StatusCode::OK, "{answer}");
            return answer;
        }
    }
}

/// The Placement listing of `node`'s admin port, read without a key.
fn placement(node: &Node) -> Value {
    let listed = call_as(&node.admin, None, "GET", "/cluster/placement", &[], "");
    let (status, listed) = runtime().block_on(listed);
    assert_eq!(status, StatusCode::OK, "{listed}");
    listed
}

/// The Replica `node` holds open of Shard `s` of `c`.
fn replica(node: &Node, c: &Collection, s: &ShardRange) -> Arc<ShardHost> {
    let replicas = node.coordinator.replicas(c.id);
    let found = replicas
        .into_iter()
        .find(|r| r.identity.shard_id == s.shard_id);
    found.unwrap_or_else(|| panic!("Node {} holds no Shard {}", node.id(), s.shard_id))
}

/// The Replica of Shard `s` of `c` on the Node of id `id` in `cluster`, once open.
fn replica_on(cluster: &Cluster, id: Uuid, c: &Collection, s: &ShardRange) -> Arc<ShardHost> {
    let node = &cluster.nodes[cluster.at(id)];
    eventually(&format!("{id} opens Shard {}", s.shard_id), || {
        (node.coordinator.replicas(c.id).iter()).any(|r| r.identity.shard_id == s.shard_id)
    });
    replica(node, c, s)
}

/// Waits until `holds` holds, for at most 60 s, `what` saying what it waits for.
fn eventually(what: &str, holds: impl FnMut() -> bool) {
    eventually_within(Duration::from_secs(60), what, holds);
}

/// [`eventually`], for at most `bound`.
fn eventually_within(bound: Duration, what: &str, mut holds: impl FnMut() -> bool) {
    let start = Instant::now();
    while !holds() {
        assert!(start.elapsed() < bound, "{what}");
        std::thread::sleep(Duration::from_millis(20));
    }
}

/// Waits until each Secondary Replica of each Shard of `c` holds its Primary Replica's whole
/// log, committed, the same documents of `ids` as it, and checks that each is a Secondary
/// Replica under the Catalog's Primary term, committing from outside.
fn caught_up(cluster: &Cluster, c: &Collection, ids: std::ops::Range<u64>) {
    for s in &c.shards {
        let primary = replica_on(cluster, s.primary_replica.unwrap(), c, s);
        let secondary = ReplicaState {
            role: ReplicaRole::SecondaryReplica,
            primary_term: s.primary_term,
            outside_commit: true,
        };
        for node in s.secondary_replicas() {
            let held = replica_on(cluster, node, c, s);
            assert_eq!(held.shard.replica(), secondary, "Shard {}", s.shard_id);
            let what = format!(
                "Shard {}'s Secondary Replica on {node} catches up",
                s.shard_id
            );
            eventually(&what, || {
                let end = primary.shard.durable_seq();
                primary.shard.committed_seq() == end && held.shard.committed_seq() == end
            });
            for i in ids.clone() {
                let pk = format!("doc-{i}");
                if c.shard_of(pk.as_bytes()) != (s.shard_id - 1) as usize {
                    continue;
                }
                let got = primary.shard.get(pk.as_bytes()).unwrap();
                assert!(got.is_some(), "{pk}");
                // The committed Seq moves before the PK directory records the group (L6).
                eventually(&format!("{pk} on the Secondary Replica"), || {
                    held.shard.get(pk.as_bytes()).unwrap() == got
                });
            }
        }
    }
}

/// Waits until every Replica of every Shard of `articles` is in its Shard's In-sync set, as
/// every Node reads it, for at most 120 s; returns the Collection. Not 60: each admission is
/// refused once another Shard's change lands first, so a loaded machine admitted the eight
/// Secondary Replicas of a Collection just created over 37 s, past 60 at a higher load
/// (thoth-ng-6xc9.113).
fn all_in_sync(cluster: &Cluster) -> Collection {
    let start = Instant::now();
    loop {
        let catalog = cluster.same();
        let c = catalog.collection(1, "articles").unwrap();
        if c.shards.iter().all(|s| s.in_sync == s.placement) {
            if start.elapsed() > Duration::from_secs(30) {
                println!("every Replica in sync after {:?}", start.elapsed());
            }
            return c.clone();
        }
        assert!(start.elapsed() < Duration::from_secs(120), "{c:#?}");
        std::thread::sleep(Duration::from_millis(20));
    }
}

/// The holders of the retention pins `replica` holds.
fn pinned(replica: &ShardHost) -> BTreeSet<String> {
    let pins = replica.shard.retention_pins();
    pins.into_iter().map(|p| p.holder).collect()
}

fn no_change(_: &mut Config) {}

/// What a call between Nodes is: its shard op, or what else it is (`FileRead`).
fn call_name(request: &[u8]) -> Option<String> {
    use ciborium::Value;
    let Ok(Value::Map(call)) = ciborium::from_reader::<Value, _>(request) else {
        return None;
    };
    match call.first()? {
        (Value::Text(call), Value::Map(op)) if call == "ShardOp" => {
            op.first()?.0.as_text().map(str::to_owned)
        }
        (Value::Text(call), _) => Some(call.clone()),
        _ => None,
    }
}

/// How the Nodes take the Secondary Replicas' asks of their Primary Replicas, and file reads,
/// from [`asks`] on until they restart: each ask held `delay_ms` first, then answered nothing
/// while `gated`; each file read answered nothing while `files_gated`.
#[derive(Default)]
struct Asks {
    delay_ms: AtomicU64,
    gated: AtomicBool,
    files_gated: AtomicBool,
}

fn asks(cluster: &Cluster) -> Arc<Asks> {
    let asks = Arc::new(Asks::default());
    for node in &cluster.nodes {
        let asks = Arc::clone(&asks);
        cluster
            .network
            .wrap(&node.address(), move |inner| -> Handler {
                Arc::new(move |request: Vec<u8>| {
                    let name = call_name(&request);
                    if name.as_deref() == Some("FileRead")
                        && asks.files_gated.load(Ordering::SeqCst)
                    {
                        return Box::pin(async { Vec::new() });
                    }
                    if name.as_deref() != Some("ShipReplica") {
                        return inner(request);
                    }
                    let (asks, inner) = (Arc::clone(&asks), Arc::clone(&inner));
                    Box::pin(async move {
                        let delay = asks.delay_ms.load(Ordering::SeqCst);
                        tokio::time::sleep(Duration::from_millis(delay)).await;
                        match asks.gated.load(Ordering::SeqCst) {
                            true => Vec::new(),
                            false => inner(request).await,
                        }
                    })
                })
            });
    }
    asks
}

/// The Collection `articles` as every Node reads it, and its first Shard's Primary Replica and
/// a Secondary Replica.
fn first_shard(cluster: &Cluster) -> (Collection, Uuid, Uuid) {
    let c = cluster.same().collection(1, "articles").unwrap().clone();
    let s = &c.shards[0];
    let (primary, secondary) = (s.primary_replica.unwrap(), s.secondary_replicas().next());
    (c.clone(), primary, secondary.unwrap())
}

/// A request deadline of 2 seconds.
fn short_deadline(config: &mut Config) {
    config.server.request_deadline = Duration::from_secs(2);
}

/// How long a Secondary Replica may hold back its Primary Replica's commit, in the tests of its
/// removal from the In-sync set (`server.replica_lag_timeout`).
const LAG_TIMEOUT: Duration = Duration::from_secs(1);

/// [`LAG_TIMEOUT`], and a request deadline far past it.
fn lag_timeout(config: &mut Config) {
    config.server.replica_lag_timeout = LAG_TIMEOUT;
    config.server.request_deadline = Duration::from_secs(20);
}

/// Cuts the Node of id `id` off from every other Node of `cluster`, either way, until the
/// network heals.
fn cut_off(cluster: &Cluster, id: Uuid) {
    let cut = cluster.nodes[cluster.at(id)].address();
    for node in cluster.nodes.iter().filter(|n| n.id() != id) {
        cluster.network.partition(&cut, &node.address());
    }
}

/// The lease the tests of gets at a Primary Replica run under (`server.replica_lease`): a
/// heartbeat every half second.
const LEASE: Duration = Duration::from_secs(2);

fn lease(config: &mut Config) {
    config.server.replica_lease = LEASE;
}

/// The heartbeats each Node takes, by its place in the cluster, and the Secondary Replicas'
/// asks, counted from [`beats`] on until the Nodes restart; each heartbeat answered nothing
/// while `lost`.
#[derive(Default)]
struct Beats {
    taken: Vec<AtomicU64>,
    asks: AtomicU64,
    lost: AtomicBool,
}

fn beats(cluster: &Cluster) -> Arc<Beats> {
    let taken = cluster.nodes.iter().map(|_| AtomicU64::new(0)).collect();
    let beats = Arc::new(Beats {
        taken,
        ..Beats::default()
    });
    for (at, node) in cluster.nodes.iter().enumerate() {
        let beats = Arc::clone(&beats);
        cluster
            .network
            .wrap(&node.address(), move |inner| -> Handler {
                Arc::new(move |request: Vec<u8>| {
                    match call_name(&request).as_deref() {
                        Some("Heartbeat") => {
                            beats.taken[at].fetch_add(1, Ordering::SeqCst);
                            if beats.lost.load(Ordering::SeqCst) {
                                return Box::pin(async { Vec::new() });
                            }
                        }
                        Some("ShipReplica") => {
                            beats.asks.fetch_add(1, Ordering::SeqCst);
                        }
                        _ => {}
                    }
                    inner(request)
                })
            });
    }
    beats
}

/// A get of `pk` through `api`: its status, its headers and its answer.
fn get(api: &Router, pk: &str) -> (StatusCode, axum::http::HeaderMap, Value) {
    runtime().block_on(send(api, "GET", &document(pk), &[], ""))
}

/// The In-sync set of the first Shard of `articles` as `node` reads it.
fn in_sync(node: &Node) -> BTreeSet<Uuid> {
    let catalog = node.coordinator.catalog();
    catalog.collection(1, "articles").unwrap().shards[0]
        .in_sync
        .clone()
}

/// A search through `node` for every document: its status, at once.
fn search_every(node: &Node) -> (StatusCode, Value) {
    let every = json!({ "filter": { "range": { "field": "year", "gte": 0 } }, "top_k": 100 });
    let path = format!("{COLLECTIONS}/articles/search");
    runtime().block_on(call(&node.api, "POST", &path, &every.to_string()))
}

/// The value of the series `name` of the Secondary Replica on Node `node` of Shard `at` of `c`.
fn lag(name: &str, c: &Collection, at: usize, node: Uuid) -> f64 {
    let (id, shard, node) = (c.id.to_string(), c.identity(at).label(), node.to_string());
    let labels = [
        ("collection", id.as_str()),
        ("shard", &shard),
        ("node", &node),
    ];
    global_telemetry().snapshot().gauge(name, &labels).unwrap()
}

/// How many changes of the In-sync sets of `c` of `change` and `cause` were made.
fn in_sync_changes(c: &Collection, change: &str, cause: &str) -> u64 {
    let id = c.id.to_string();
    let labels = [
        ("collection", id.as_str()),
        ("change", change),
        ("cause", cause),
    ];
    let counted = global_telemetry()
        .snapshot()
        .counter(IN_SYNC_CHANGES, &labels);
    counted.unwrap_or(0)
}

#[test]
fn each_secondary_replica_opens_as_one_follows_its_primary_replica_s_log_and_enters_the_in_sync_set(
) {
    let cluster = Cluster::of(3, no_change);
    // Read once the Leader has raised the cluster level the joins made due: on a loaded machine
    // that change came between this read and the create (thoth-ng-6xc9.113).
    eventually("the cluster level raised", || {
        cluster.same().level_due(RELEASE).is_none()
    });
    let before = cluster.same();
    // Through a Node that is not the Leader: one change, each Shard on every Node.
    let collection = created(&cluster.nodes[2], &replicated(2, 3));
    assert_eq!(collection["replicas"], 3, "{collection}");
    assert_eq!(collection["version"], before.version + 1, "{collection}");
    let catalog = cluster.same();
    let c = catalog.collection(1, "articles").unwrap().clone();
    let all: BTreeSet<Uuid> = catalog.nodes.keys().copied().collect();
    let mut primaries = BTreeSet::new();
    for s in &c.shards {
        let primary = s.primary_replica.unwrap();
        let others: BTreeSet<Uuid> = s.secondary_replicas().collect();
        assert_eq!(s.placement, all, "Shard {}", s.shard_id);
        assert_eq!(others.len(), 2);
        assert!(!others.contains(&primary));
        assert!(s.in_sync.contains(&primary));
        primaries.insert(primary);
        // Its Primary Replica is one, and holds a retention pin for each Secondary Replica, taken
        // on a thread its reconcile starts (thoth-ng-6xc9.152).
        let held = replica(&cluster.nodes[cluster.at(primary)], &c, s);
        assert_eq!(held.shard.replica().role, ReplicaRole::PrimaryReplica);
        let holders: BTreeSet<String> = others.iter().map(|n| replica_holder(*n)).collect();
        eventually("a pin for each Secondary Replica", || {
            pinned(&held) == holders
        });
    }
    // The Primary Replicas are spread: each on the Node holding the fewest.
    assert_eq!(primaries.len(), 2);

    // Writes through any Node; each Secondary Replica comes to hold what its Primary Replica
    // does, appended as shipped, under the Catalog's Primary term, and is in sync.
    write(&cluster.nodes[0], 0..40);
    write(&cluster.nodes[1], 40..80);
    caught_up(&cluster, &c, 0..80);
    let c = all_in_sync(&cluster);

    // Listed alike on every Node: each Shard's Primary Replica, its Secondary Replicas, none
    // catching up, and its In-sync set, every Replica.
    let listing = placement(&cluster.nodes[0]);
    for node in &cluster.nodes[1..] {
        assert_eq!(placement(node), listing);
    }
    let articles = &listing["collections"][0];
    assert_eq!(articles["replicas"], 3, "{articles}");
    assert_eq!(articles["min_in_sync"], 1, "{articles}");
    for (listed, s) in articles["shards"].as_array().unwrap().iter().zip(&c.shards) {
        let primary = s.primary_replica.unwrap();
        let others: Vec<Uuid> = s.secondary_replicas().collect();
        assert_eq!(listed["primary_replica"], json!(primary), "{listed}");
        assert_eq!(listed["secondary_replicas"], json!(others), "{listed}");
        assert_eq!(listed["catching_up"], json!([]), "{listed}");
        assert_eq!(listed["in_sync"], json!(all), "{listed}");
    }

    // Each Secondary Replica's pin follows what it holds (CL9): it rises past Seq 0 once a
    // Pack ends at or below that, and never past it.
    for s in &c.shards {
        let primary = replica(
            &cluster.nodes[cluster.at(s.primary_replica.unwrap())],
            &c,
            s,
        );
        for node in s.secondary_replicas() {
            let held = replica(&cluster.nodes[cluster.at(node)], &c, s);
            let holder = replica_holder(node);
            let pin = || {
                let pins = primary.shard.retention_pins();
                pins.into_iter().find(|p| p.holder == holder).unwrap().seq
            };
            eventually(&format!("{holder}'s pin rises"), || pin() > 0);
            assert!(pin() <= held.shard.durable_seq());
        }
    }
}

/// A Secondary Replica out of its Primary Replica's reach catches nothing up and stays out of
/// the In-sync set, the writes acknowledged by the Primary Replica alone; reached again, it
/// catches up and enters the set, and the Primary Replica commits from outside from then on.
#[test]
fn a_secondary_replica_enters_the_in_sync_set_once_caught_up_and_the_primary_replica_then_commits_from_outside(
) {
    let cluster = Cluster::of(2, no_change);
    let asks = asks(&cluster);
    asks.gated.store(true, Ordering::SeqCst);
    created(&cluster.nodes[0], &replicated(1, 2));
    let (c, primary, secondary) = first_shard(&cluster);
    let s = &c.shards[0];
    write(&cluster.nodes[0], 0..20);
    let p = replica_on(&cluster, primary, &c, s);
    let held = replica_on(&cluster, secondary, &c, s);
    std::thread::sleep(Duration::from_millis(300));
    assert!(held.shard.durable_seq() < p.shard.durable_seq());
    assert!(!p.shard.replica().outside_commit);
    let listed = &placement(&cluster.nodes[1])["collections"][0]["shards"][0];
    assert_eq!(listed["catching_up"], json!([secondary]), "{listed}");
    assert_eq!(listed["in_sync"], json!([primary]), "{listed}");

    asks.gated.store(false, Ordering::SeqCst);
    let c = all_in_sync(&cluster);
    caught_up(&cluster, &c, 0..20);
    assert!(p.shard.replica().outside_commit);
    write(&cluster.nodes[1], 20..30);
    caught_up(&cluster, &c, 0..30);
}

/// How a Primary Replica's Node takes each Secondary Replica's asks, by the asking Node, from
/// [`asks_by_node`] on: as many as `passes` holds for it, one less each, `u64::MAX` for every
/// one, the others answered nothing; the answers to those of `blind`'s Node dropped once taken.
#[derive(Default)]
struct AsksByNode {
    passes: Mutex<HashMap<Uuid, u64>>,
    blind: Mutex<Option<Uuid>>,
    /// By Node, the highest Seq an ask taken named as held, and the asks taken answered.
    taken: Mutex<HashMap<Uuid, (u64, u64)>>,
}

impl AsksByNode {
    fn pass(&self, node: Uuid, passes: u64) {
        self.passes.lock().unwrap().insert(node, passes);
    }

    fn taken(&self, node: Uuid) -> (u64, u64) {
        let taken = self.taken.lock().unwrap();
        taken.get(&node).copied().unwrap_or_default()
    }
}

fn asks_by_node(cluster: &Cluster) -> Arc<AsksByNode> {
    let asks = Arc::new(AsksByNode::default());
    for node in &cluster.nodes {
        let asks = Arc::clone(&asks);
        cluster
            .network
            .wrap(&node.address(), move |inner| -> Handler {
                let asks = Arc::clone(&asks);
                Arc::new(move |request: Vec<u8>| {
                    let Some(ShardRequest::ShipReplica { node, held, .. }) = shard_op(&request)
                    else {
                        return inner(request);
                    };
                    match asks.passes.lock().unwrap().get_mut(&node) {
                        Some(n) if *n == u64::MAX => {}
                        Some(n) if *n > 0 => *n -= 1,
                        _ => return Box::pin(async { Vec::new() }),
                    }
                    {
                        let mut taken = asks.taken.lock().unwrap();
                        let named = &mut taken.entry(node).or_default().0;
                        *named = (*named).max(held);
                    }
                    let (asks, answer) = (Arc::clone(&asks), inner(request));
                    Box::pin(async move {
                        let answer = answer.await;
                        asks.taken.lock().unwrap().entry(node).or_default().1 += 1;
                        match *asks.blind.lock().unwrap() == Some(node) {
                            true => Vec::new(),
                            false => answer,
                        }
                    })
                })
            });
    }
    asks
}

/// CL2 (thoth-ng-6xc9.173), `replicas` 3: the Primary Replica lets a commit through a write
/// once its in-sync Replica holds it, the commit on its way to the writer, which is held under
/// the next write; meanwhile the third Replica, outside the set and keeping up but for that
/// write, asks once, its answer lost. The write is acknowledged once the writer goes on, and
/// never while the set lists the third Replica without it: that one is admitted only holding
/// every commit let through before it was counted, as it is once it asks again. It fails with
/// the admission checking the committed Seq alone, the third Replica listed in sync as the
/// write it lacks is acknowledged, the simulation's seed 3 on a loaded machine.
#[test]
fn a_secondary_replica_enters_the_in_sync_set_only_holding_every_commit_let_through_before_it_was_counted(
) {
    // No removal for lag, no change of Primary Replica and no 504 while a disk is held.
    fn timeouts(config: &mut Config) {
        config.server.replica_lag_timeout = Duration::from_secs(30);
        config.server.primary_replica_timeout = Duration::from_secs(60);
        config.server.request_deadline = Duration::from_secs(60);
    }
    let cluster = Cluster::of(3, timeouts);
    // Every ask answered nothing from the start: no Secondary Replica in the set.
    let asks = asks_by_node(&cluster);
    created(&cluster.nodes[0], &replicated(1, 3));
    let (c, p, _) = first_shard(&cluster);
    let s = c.shards[0].clone();
    let mut secondaries = s.secondary_replicas();
    let (late, kept) = (secondaries.next().unwrap(), secondaries.next().unwrap());
    let (pa, api) = (cluster.at(p), cluster.nodes[cluster.at(p)].api.clone());
    let primary = replica_on(&cluster, p, &c, &s);
    let behind = replica_on(&cluster, late, &c, &s);
    asks.pass(kept, u64::MAX);
    eventually("one Secondary Replica enters the In-sync set", || {
        in_sync(&cluster.nodes[pa]).contains(&kept)
    });
    write(&cluster.nodes[pa], 0..10);
    let w0 = primary.shard.durable_seq();
    assert_eq!(primary.shard.committed_seq(), w0);

    // One ask of the other, answered with the whole log: it keeps up from its next ask on.
    asks.pass(late, 1);
    eventually("the other holds the log", || {
        behind.shard.durable_seq() == w0
    });
    assert!(!in_sync(&cluster.nodes[pa]).contains(&late));

    // A write durable on the Primary Replica alone, then its writer held under the next.
    asks.pass(kept, 0);
    let (first, second) = (100, 101);
    let lacked = {
        let api = api.clone();
        std::thread::spawn(move || put(&api, first).0)
    };
    eventually("the write is durable on the Primary Replica", || {
        primary.shard.durable_seq() > w0
    });
    let w1 = primary.shard.durable_seq();
    assert_eq!(primary.shard.committed_seq(), w0);
    let released = Released(Arc::clone(&cluster.faults[pa]));
    cluster.faults[pa].hold(&shard_dir(&cluster, pa, &c, &s));
    let next = std::thread::spawn(move || put(&api, second).0);
    // Long enough that no step free of the disk, done before the next write, passes for it.
    eventually("the writer is held", || {
        primary.shard.since_writer_progress() > Duration::from_secs(1)
    });

    // The in-sync Replica asks naming the write: its commit goes to the writer, and waits.
    asks.pass(kept, u64::MAX);
    eventually("the in-sync Replica names the write held", || {
        asks.taken(kept).0 >= w1
    });
    std::thread::sleep(Duration::from_secs(2));
    if lacked.is_finished() {
        let (status, committed) = (lacked.join().unwrap(), primary.shard.committed_seq());
        panic!("the write answered {status}, the writer held, committed through {committed}");
    }
    assert_eq!(primary.shard.committed_seq(), w0);

    // The other asks once, keeping up but for the write; its answer, which ships it, lost.
    *asks.blind.lock().unwrap() = Some(late);
    let answered = asks.taken(late).1;
    asks.pass(late, 1);
    eventually("the other's ask answered", || asks.taken(late).1 > answered);
    let listed = in_sync(&cluster.nodes[pa]).contains(&late);
    println!("listed in sync as it asked holding Seq {w0} of {w1}: {listed}");

    // The writer goes on: the commit lands, and the write is acknowledged.
    drop(released);
    assert_eq!(lacked.join().unwrap(), StatusCode::OK);
    let listed = in_sync(&cluster.nodes[pa]).contains(&late);
    let held = behind.shard.durable_seq();
    assert!(
        !listed || held >= w1,
        "a write through Seq {w1} acknowledged while the In-sync set lists a Replica holding through {held}"
    );

    // Its asks taken again, it catches up and enters the set holding every write.
    *asks.blind.lock().unwrap() = None;
    asks.pass(late, u64::MAX);
    assert_eq!(next.join().unwrap(), StatusCode::OK);
    eventually("the other enters the In-sync set", || {
        in_sync(&cluster.nodes[pa]).contains(&late)
    });
    for i in (0..10).chain([first, second]) {
        let pk = format!("doc-{i}");
        let got = primary.shard.get(pk.as_bytes()).unwrap();
        assert!(got.is_some(), "{pk}");
        eventually(&format!("{pk} on the Replica admitted"), || {
            behind.shard.get(pk.as_bytes()).unwrap() == got
        });
    }
}

/// An idle Secondary Replica learns the committed Seq without a next write: after the last
/// write, a search through its Node, which reads its own Replica, in sync, finds it within a
/// bound.
#[test]
fn an_idle_in_sync_secondary_replica_learns_the_last_commit_and_a_search_on_it_finds_the_last_write(
) {
    let cluster = Cluster::of(2, no_change);
    created(&cluster.nodes[0], &replicated(1, 2));
    let c = all_in_sync(&cluster);
    let s = &c.shards[0];
    let (primary, secondary) = (s.primary_replica.unwrap(), s.secondary_replicas().next());
    let at = cluster.at(secondary.unwrap());
    let last = write(&cluster.nodes[cluster.at(primary)], 0..5)["shards"][0]["last_seq"]
        .as_u64()
        .unwrap();
    let acknowledged = Instant::now();
    let held = replica(&cluster.nodes[at], &c, s);
    while held.shard.committed_seq() < last {
        assert!(
            acknowledged.elapsed() < Duration::from_secs(5),
            "never committed there"
        );
        std::thread::sleep(Duration::from_millis(5));
    }
    let every = json!({ "filter": { "range": { "field": "year", "gte": 0 } }, "top_k": 100 });
    let every = every.to_string();
    let path = format!("{COLLECTIONS}/articles/search");
    loop {
        let (status, found) =
            runtime().block_on(call(&cluster.nodes[at].api, "POST", &path, &every));
        assert_eq!(status, StatusCode::OK, "{found}");
        if found["hits"].as_array().unwrap().len() == 5 {
            break;
        }
        assert!(acknowledged.elapsed() < Duration::from_secs(10), "{found}");
        std::thread::sleep(Duration::from_millis(20));
    }
}

/// A Shard whose In-sync set is smaller than its Collection's `min_in_sync` refuses writes
/// through any Node, retryably, appending nothing, and is counted; once enough Replicas are in
/// sync, it takes them.
#[test]
fn a_shard_below_min_in_sync_refuses_writes_retryably_and_is_counted() {
    let cluster = Cluster::of(2, no_change);
    let asks = asks(&cluster);
    asks.gated.store(true, Ordering::SeqCst);
    let mut decl: Value = serde_json::from_str(&replicated(1, 2)).unwrap();
    decl["min_in_sync"] = json!(3);
    let (status, refused) = runtime().block_on(call(
        &cluster.nodes[0].api,
        "POST",
        COLLECTIONS,
        &decl.to_string(),
    ));
    assert_eq!(status, StatusCode::BAD_REQUEST, "{refused}");
    decl["min_in_sync"] = json!(2);
    let collection = created(&cluster.nodes[1], &decl.to_string());
    assert_eq!(collection["min_in_sync"], 2, "{collection}");
    let id = collection["id"].as_str().unwrap().to_owned();
    let below = || {
        let snapshot = global_telemetry().snapshot();
        snapshot.gauge(SHARDS_BELOW_MIN_IN_SYNC, &[("collection", id.as_str())])
    };
    eventually("the Shard counted below min_in_sync", || {
        below() == Some(1.0)
    });
    let (c, primary, _) = first_shard(&cluster);
    let p = replica_on(&cluster, primary, &c, &c.shards[0]);
    let seq = p.shard.durable_seq();
    for node in &cluster.nodes {
        let (path, body) = (document("doc-1"), article(1).to_string());
        let (status, headers, refused) =
            runtime().block_on(send(&node.api, "PUT", &path, &[], &body));
        assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE, "{refused}");
        assert_eq!(refused["error"]["code"], "in_sync_below_min", "{refused}");
        assert_eq!(headers["retry-after"], "1");
    }
    assert_eq!(p.shard.durable_seq(), seq);

    asks.gated.store(false, Ordering::SeqCst);
    all_in_sync(&cluster);
    eventually("no Shard counted", || below() == Some(0.0));
    write(&cluster.nodes[0], 0..10);
}

/// An in-sync Secondary Replica that does not answer holds the acknowledgement of a write until
/// the request deadline, no longer; once back, it catches up, and the write commits. A Primary
/// Replica restarted keeps the pin its Secondary Replica holds, and releases any other.
#[test]
fn a_write_waits_on_an_in_sync_secondary_replica_that_does_not_answer_until_the_request_deadline() {
    let mut cluster = Cluster::of(2, short_deadline);
    created(&cluster.nodes[0], &replicated(1, 2));
    let c = all_in_sync(&cluster);
    let s = c.shards[0].clone();
    let (primary, secondary) = (
        s.primary_replica.unwrap(),
        s.secondary_replicas().next().unwrap(),
    );
    write(&cluster.nodes[0], 0..10);
    caught_up(&cluster, &c, 0..10);
    // The Secondary Replica asks for nothing more: the write's outcome is unknown at the
    // request deadline.
    let asks = asks(&cluster);
    asks.gated.store(true, Ordering::SeqCst);
    let at = cluster.at(secondary);
    let started = Instant::now();
    let (status, answer) = post(&cluster.nodes[cluster.at(primary)], 10..20);
    let took = started.elapsed();
    assert_eq!(status, StatusCode::GATEWAY_TIMEOUT, "{answer}");
    assert_eq!(answer["error"]["code"], "deadline", "{answer}");
    assert!(
        took >= Duration::from_secs(2) && took < Duration::from_secs(4),
        "{took:?}"
    );
    // Answered again, it catches up, and the write commits.
    asks.gated.store(false, Ordering::SeqCst);
    caught_up(&cluster, &c, 0..20);
    // Restarted, it reopens its Secondary Replica as one, catches up, and the write commits.
    cluster.stop(at);
    cluster.start(at);
    caught_up(&cluster, &c, 0..20);
    // And it is in the In-sync set again, its Primary Replica committing from outside: a loaded
    // machine's restart outlasted the lag timeout, and the Primary Replica restarted before the
    // Replica was admitted again committed alone, as it should (thoth-ng-6xc9.113).
    let p = cluster.at(primary);
    all_in_sync(&cluster);
    eventually("the Primary Replica commits from outside", || {
        let replica = replica(&cluster.nodes[p], &c, &s);
        replica.shard.replica().outside_commit
    });
    // The Primary Replica's Node restarted, a pin no Secondary Replica names, as one the
    // Catalog no longer lists, is released; the listed one is held still.
    let stray = replica_holder(Uuid::now_v7());
    replica(&cluster.nodes[p], &c, &s)
        .shard
        .take_retention_pin(&stray)
        .unwrap();
    cluster.stop(p);
    cluster.start(p);
    let held = replica_on(&cluster, primary, &c, &s);
    assert_eq!(held.shard.replica().role, ReplicaRole::PrimaryReplica);
    let listed = first(&cluster);
    assert!(held.shard.replica().outside_commit, "{listed:#?}");
    assert_eq!(pinned(&held), BTreeSet::from([replica_holder(secondary)]));
    write(&cluster.nodes[p], 20..30);
    caught_up(&cluster, &c, 0..30);
}

/// Waiting on the In-sync set never stops the writer: writers to one Shard, together, each
/// acknowledged only once its Secondary Replica holds the write, wait about one round trip to
/// it beyond their local time, not one each. A round trip is one ask of the Secondary Replica,
/// held `WAIT` on its way: a write waits for one to ship it, unless one waits at the Primary
/// Replica already, and for one telling it held. Of the asks that come while it is durable on
/// its Primary Replica and not committed, each write waits on one or two, against up to ten one
/// after the other. Counted for each write, not timed nor counted in all: a loaded machine
/// slows the writes' local part and spreads them out, not the round trips each waits on
/// (thoth-ng-6xc9.51).
#[test]
fn concurrent_writers_to_one_shard_wait_about_one_round_trip_to_its_secondary_replica_not_one_each()
{
    const WAIT: Duration = Duration::from_millis(500);
    const WRITERS: u64 = 10;
    let cluster = Cluster::of(2, no_change);
    created(&cluster.nodes[0], &replicated(1, 2));
    let c = all_in_sync(&cluster);
    let p = cluster.at(c.shards[0].primary_replica.unwrap());
    let asks = asks(&cluster);
    // `WRITERS` writes at once from `first` on: how long until each is acknowledged, and their
    // seqs.
    let together = |first: u64| {
        let started = Instant::now();
        let writers: Vec<_> = (first..first + WRITERS)
            .map(|i| {
                let api = cluster.nodes[p].api.clone();
                std::thread::spawn(move || put(&api, i))
            })
            .collect();
        let seqs: Vec<u64> = (writers.into_iter())
            .map(|writer| {
                let (status, answer) = writer.join().unwrap();
                assert_eq!(status, StatusCode::OK, "{answer}");
                answer["seq"].as_u64().unwrap()
            })
            .collect();
        (started.elapsed(), seqs)
    };
    let (local, _) = together(100);
    asks.delay_ms
        .store(WAIT.as_millis() as u64, Ordering::SeqCst);
    write(&cluster.nodes[p], 200..201);
    // What the Primary Replica held durable and committed as each ask came.
    let came = Arc::new(Mutex::new(Vec::new()));
    let (seen, primary) = (
        Arc::clone(&came),
        replica(&cluster.nodes[p], &c, &c.shards[0]),
    );
    cluster
        .network
        .wrap(&cluster.nodes[p].address(), move |inner| -> Handler {
            Arc::new(move |request: Vec<u8>| {
                if call_name(&request).as_deref() == Some("ShipReplica") {
                    let shard = &primary.shard;
                    let held = (shard.durable_seq(), shard.committed_seq());
                    seen.lock().unwrap().push(held);
                }
                inner(request)
            })
        });
    let (took, seqs) = together(0);
    assert!(
        took >= WAIT,
        "acknowledged before the Secondary Replica held them: {took:?}"
    );
    let came = came.lock().unwrap();
    let waited_on = |seq: u64| {
        let pending = came
            .iter()
            .filter(|(durable, committed)| *durable >= seq && *committed < seq);
        pending.count()
    };
    let most = seqs.into_iter().map(waited_on).max().unwrap();
    println!(
        "{most} round trips at most for a write, {} asks in {took:?}, {local:?} with no wait",
        came.len()
    );
    // One of room.
    assert!(
        most <= 3,
        "a write waited on {most} round trips, {WRITERS} one each"
    );
}

/// A write acknowledged is durable on every in-sync Replica: a power cut of either Node right
/// after the acknowledgement loses it on neither.
#[test]
fn an_acknowledged_write_survives_a_power_cut_of_either_node_on_every_in_sync_replica() {
    let mut cluster = Cluster::of(2, no_change);
    created(&cluster.nodes[0], &replicated(1, 2));
    let c = all_in_sync(&cluster);
    let s = c.shards[0].clone();
    let (primary, secondary) = (
        s.primary_replica.unwrap(),
        s.secondary_replicas().next().unwrap(),
    );
    // Every ask of the Secondary Replica takes a while: one not waited for would lag.
    let asks = asks(&cluster);
    asks.delay_ms.store(100, Ordering::SeqCst);
    let last = write(&cluster.nodes[cluster.at(primary)], 0..10)["shards"][0]["last_seq"]
        .as_u64()
        .unwrap();
    // No more reaches the Secondary Replica, whose power is cut at once.
    asks.gated.store(true, Ordering::SeqCst);
    cluster.cut(cluster.at(secondary));
    let held = replica_on(&cluster, secondary, &c, &s);
    assert!(
        held.shard.durable_seq() >= last,
        "{} < {last}",
        held.shard.durable_seq()
    );
    drop(held);
    asks.gated.store(false, Ordering::SeqCst);
    caught_up(&cluster, &c, 0..10);
    // Then the Primary Replica's: what it acknowledged reads there again.
    let at = cluster.at(primary);
    cluster.cut(at);
    let p = replica_on(&cluster, primary, &c, &s);
    assert!(p.shard.committed_seq() >= last);
    for i in 0..10 {
        let pk = format!("doc-{i}");
        assert!(p.shard.get(pk.as_bytes()).unwrap().is_some(), "{pk}");
    }
    drop(p);
    write(&cluster.nodes[at], 10..20);
    caught_up(&cluster, &c, 0..20);
}

/// An alter's definition is active for the Collection only once every in-sync Replica holds it
/// `Active`: a Secondary Replica that cannot build it yet holds it back.
#[test]
fn an_alter_s_definition_activates_only_once_every_in_sync_replica_holds_it() {
    let cluster = Cluster::of(2, no_change);
    created(&cluster.nodes[0], &replicated(1, 2));
    let c = all_in_sync(&cluster);
    let s = &c.shards[0];
    let (primary, secondary) = (s.primary_replica.unwrap(), s.secondary_replicas().next());
    let secondary = secondary.unwrap();
    write(&cluster.nodes[0], 0..20);
    caught_up(&cluster, &c, 0..20);
    // The Secondary Replica holds Segments, so a new definition is built over them, which its
    // Engine's index-build pool, held by the test, does not let it do.
    let held = replica_on(&cluster, secondary, &c, s);
    eventually("the Secondary Replica's Segments cover its log", || {
        let coverage = held.shard.pin().manifest().segment_coverage();
        coverage > 0 && coverage == held.shard.committed_seq()
    });
    let pool = held.shard.index_build_pool();
    let all = Pool::IndexBuild.budget_bytes(&EngineConfig::default());
    let mut builds = None;
    eventually("the test holds the index-build pool", || {
        builds = pool.try_reserve(all);
        builds.is_some()
    });
    let active = |cluster: &Cluster| {
        cluster
            .same()
            .collection(1, "articles")
            .unwrap()
            .active
            .len()
    };
    let before = active(&cluster);
    let alter = json!({ "put_fields": { "summary": { "text": {} } } }).to_string();
    let path = format!("{COLLECTIONS}/articles");
    let (status, altered) = runtime().block_on(call(&cluster.nodes[1].api, "PATCH", &path, &alter));
    assert_eq!(status, StatusCode::OK, "{altered}");
    // The Primary Replica reports it: not active while the Secondary Replica has not.
    eventually("the Primary Replica reports the definition", || {
        let catalog = cluster.same();
        let c = catalog.collection(1, "articles").unwrap();
        c.reported.get(&primary).is_some_and(|r| !r.is_empty())
    });
    std::thread::sleep(Duration::from_millis(500));
    assert_eq!(active(&cluster), before);
    drop(builds);
    eventually("the definition is active", || {
        active(&cluster) == before + 1
    });
}

/// A Secondary Replica that cannot serve what its Collection names, here the Codebook version it
/// has not installed, is not admitted to the In-sync set, its log caught up; once it installs
/// it, it is.
#[test]
fn a_secondary_replica_without_the_named_codebook_is_not_admitted_until_it_installs_it() {
    fn coded(config: &mut Config) {
        let v = &mut config.engine.vector;
        (v.ivf_list_count, v.max_ivf_lists, v.nprobe, v.max_nprobe) = (4, 4, 4, 4);
        v.training_sample_vectors = 16;
        v.trainer_interval = Duration::from_millis(200);
    }
    let cluster = Cluster::of(2, coded);
    let asks = asks(&cluster);
    asks.gated.store(true, Ordering::SeqCst);
    asks.files_gated.store(true, Ordering::SeqCst);
    created(&cluster.nodes[0], &replicated(1, 2));
    write(&cluster.nodes[0], 0..40);
    eventually("the Catalog names a Codebook", || {
        let catalog = cluster.same();
        !catalog
            .collection(1, "articles")
            .unwrap()
            .codebooks
            .is_empty()
    });
    asks.gated.store(false, Ordering::SeqCst);
    let (c, primary, secondary) = first_shard(&cluster);
    let p = replica_on(&cluster, primary, &c, &c.shards[0]);
    let held = replica_on(&cluster, secondary, &c, &c.shards[0]);
    // Committed there through it once an answer came to an ask telling the Primary Replica so:
    // the Primary Replica heard, and decided its admission, before it answered.
    eventually(
        "the Secondary Replica holds the whole log, committed",
        || held.shard.committed_seq() == p.shard.durable_seq(),
    );
    std::thread::sleep(Duration::from_millis(200));
    let (c, ..) = first_shard(&cluster);
    assert_eq!(c.shards[0].in_sync, BTreeSet::from([primary]));
    asks.files_gated.store(false, Ordering::SeqCst);
    all_in_sync(&cluster);
}

/// A Delete job runs on its Shard's Primary Replica alone, and its records reach every in-sync
/// Replica: the Secondary Replica holds the same log, the documents deleted.
#[test]
fn a_delete_job_runs_once_per_shard_and_its_records_reach_every_in_sync_replica() {
    fn at_once(config: &mut Config) {
        config.engine.visibility.index_wait = Duration::ZERO;
    }
    let cluster = Cluster::of(2, at_once);
    created(&cluster.nodes[0], &replicated(1, 2));
    let c = all_in_sync(&cluster);
    let s = &c.shards[0];
    write(&cluster.nodes[0], 0..20);
    let path = format!("{COLLECTIONS}/articles/delete-jobs");
    let older = json!({ "filter": { "range": { "field": "year", "lt": 2010 } } }).to_string();
    let submitted = send(
        &cluster.nodes[1].api,
        "POST",
        &path,
        &[("Op-Id", "job")],
        &older,
    );
    let (status, _, job) = runtime().block_on(submitted);
    assert_eq!(status, StatusCode::ACCEPTED, "{job}");
    let job = format!("{path}/{}", job["job_id"].as_str().unwrap());
    eventually("the job completes", || {
        let (_, state) = runtime().block_on(call(&cluster.nodes[0].api, "GET", &job, ""));
        state["state"] == "completed"
    });
    let p = replica_on(&cluster, s.primary_replica.unwrap(), &c, s);
    let held = replica_on(&cluster, s.secondary_replicas().next().unwrap(), &c, s);
    eventually(
        "the Secondary Replica holds the job's records, committed",
        || {
            let end = p.shard.durable_seq();
            held.shard.durable_seq() == end && held.shard.committed_seq() == end
        },
    );
    for i in 0..20 {
        let pk = format!("doc-{i}");
        assert_eq!(
            p.shard.get(pk.as_bytes()).unwrap().is_none(),
            i < 10,
            "{pk}"
        );
        // The committed Seq moves before the PK directory records the group (L6).
        eventually(&format!("{pk} on the Secondary Replica"), || {
            held.shard.get(pk.as_bytes()).unwrap().is_none() == (i < 10)
        });
    }
}

/// A Server that stops fails at once, retryably, the writes waiting on their In-sync set, rather
/// than at the request deadline. It first names the other Replica the Primary Replica, for up to
/// 5 s (`thoth-ng-6xc9.56`), so a write through the shard transport reads that change and answers
/// `failover`, or, routed again to the Replica named, which takes writes at once as the Node
/// stopping gave its lease up (`thoth-ng-6xc9.91`), is acknowledged there.
#[test]
fn a_stop_fails_writes_waiting_on_their_in_sync_set_at_once() {
    let cluster = Cluster::of(2, no_change);
    created(&cluster.nodes[0], &replicated(1, 2));
    let c = all_in_sync(&cluster);
    let s = &c.shards[0];
    let at = cluster.at(s.primary_replica.unwrap());
    let p = replica(&cluster.nodes[at], &c, s);
    let asks = asks(&cluster);
    asks.gated.store(true, Ordering::SeqCst);
    let api = cluster.nodes[at].api.clone();
    let writer = std::thread::spawn(move || put(&api, 1));
    eventually("the write waits for its commit", || {
        p.shard.durable_seq() > p.shard.committed_seq()
    });
    let stopped = Instant::now();
    cluster.nodes[at].coordinator.stop(Stop::Terminated);
    eventually("the write answered", || writer.is_finished());
    assert!(
        stopped.elapsed() < Duration::from_secs(10),
        "{:?}",
        stopped.elapsed()
    );
    let (status, answer) = writer.join().unwrap();
    if status == StatusCode::OK {
        let other = &cluster.nodes[1 - at].api;
        assert_eq!(
            get(other, "doc-1").0,
            StatusCode::OK,
            "acknowledged: {answer}"
        );
        return;
    }
    assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE, "{answer}");
    let code = &answer["error"]["code"];
    assert!(
        code == "shard_unavailable" || code == "failover",
        "{answer}"
    );
}

#[test]
fn a_create_asking_more_than_one_replica_below_cluster_level_0_0_4_is_refused_and_proposes_nothing()
{
    fn manual(config: &mut Config) {
        config.server.raise_cluster_level = RaiseClusterLevel::Manual;
    }
    let cluster = Cluster::of(2, manual);
    let before = cluster.same();
    assert_eq!(before.level, None);
    // Each message a Node takes that carries a create: a change forwarded to the Leader, or
    // the Leader's append of it.
    let creates = Arc::new(AtomicUsize::new(0));
    for node in &cluster.nodes {
        let creates = Arc::clone(&creates);
        cluster.network.wrap(&node.address(), |handler| -> Handler {
            Arc::new(move |request: Vec<u8>| {
                if request.windows(6).any(|bytes| bytes == b"Create") {
                    creates.fetch_add(1, Ordering::SeqCst);
                }
                handler(request)
            })
        });
    }
    // Through either Node: 409 `level_refused`, telling the operator to raise the level, and
    // nothing proposed.
    let message = "the cluster level is not set: every Node runs release 0.0.4 or a later one: raise it with POST /cluster/level to use `replicas` above 1";
    for node in &cluster.nodes {
        let body = replicated(1, 2);
        let (status, body) = runtime().block_on(call(&node.api, "POST", COLLECTIONS, &body));
        assert_eq!(status, StatusCode::CONFLICT, "{body}");
        assert_eq!(body["error"]["code"], "level_refused", "{body}");
        assert_eq!(body["error"]["message"], message, "{body}");
    }
    std::thread::sleep(Duration::from_millis(200));
    assert_eq!(creates.load(Ordering::SeqCst), 0);
    assert_eq!(cluster.same(), before);
    // Once the operator raises it, the same create is taken.
    let raise = call(&cluster.nodes[1].admin, "POST", "/cluster/level", "");
    let (status, raised) = runtime().block_on(raise);
    assert_eq!(status, StatusCode::OK, "{raised}");
    let collection = created(&cluster.nodes[1], &replicated(1, 2));
    assert_eq!(collection["replicas"], 2, "{collection}");
    assert!(creates.load(Ordering::SeqCst) > 0);
}

#[test]
fn a_create_asking_more_replicas_than_nodes_not_draining_is_refused_changing_nothing() {
    let cluster = Cluster::of(2, no_change);
    let before = cluster.same();
    let refuses = |body: &str, (status, code): (StatusCode, &str)| {
        let create = call(&cluster.nodes[1].api, "POST", COLLECTIONS, body);
        let (answered, refusal) = runtime().block_on(create);
        assert_eq!(
            (answered, &refusal["error"]["code"]),
            (status, &json!(code))
        );
        assert_eq!(cluster.same(), before);
        refusal
    };
    let refusal = refuses(
        &replicated(1, 3),
        (StatusCode::SERVICE_UNAVAILABLE, "cluster_unavailable"),
    );
    let message = refusal["error"]["message"].as_str().unwrap();
    assert!(message.contains("the cluster has 2"), "{message}");
    refuses(
        &replicated(1, 0),
        (StatusCode::BAD_REQUEST, "invalid_request"),
    );
    // One Node draining leaves one that is not: two Replicas are refused too.
    let drain = format!("/cluster/nodes/{}/drain", cluster.nodes[1].id());
    let body = json!({ "draining": true }).to_string();
    let drained = again_while_unheld(|| {
        runtime().block_on(call(&cluster.nodes[0].admin, "POST", &drain, &body))
    });
    assert_eq!(drained.0, StatusCode::OK, "{}", drained.1);
    let before = cluster.same();
    let body = replicated(1, 2);
    let create = call(&cluster.nodes[0].api, "POST", COLLECTIONS, &body);
    let (status, refusal) = runtime().block_on(create);
    assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE, "{refusal}");
    assert_eq!(cluster.same(), before);
}

/// A Secondary Replica told a Primary term past its Primary Replica's appends nothing that one
/// ships, nor commits what it tells: the writes wait on it, in sync, until the deadline.
#[test]
fn a_shipment_under_a_primary_term_below_the_secondary_replica_s_appends_nothing() {
    let cluster = Cluster::of(2, short_deadline);
    let created = created(&cluster.nodes[0], &replicated(1, 2));
    assert_eq!(created["replicas"], 2);
    let c = all_in_sync(&cluster);
    let s = &c.shards[0];
    let node = s.secondary_replicas().next().unwrap();
    write(&cluster.nodes[0], 0..10);
    caught_up(&cluster, &c, 0..10);
    let held = replica(&cluster.nodes[cluster.at(node)], &c, s);
    let raised = ReplicaState {
        role: ReplicaRole::SecondaryReplica,
        primary_term: s.primary_term + 1,
        outside_commit: true,
    };
    runtime().block_on(held.shard.set_replica(raised)).unwrap();
    let (seq, committed) = (held.shard.durable_seq(), held.shard.committed_seq());
    let primary = replica(
        &cluster.nodes[cluster.at(s.primary_replica.unwrap())],
        &c,
        s,
    );
    // On a loaded machine a write may reach its disk only after its deadline, or not at all,
    // dropped before: sent again until the Primary Replica holds one.
    eventually("the Primary Replica holds a write", || {
        let (status, answer) = post(&cluster.nodes[0], 10..20);
        assert_eq!(status, StatusCode::GATEWAY_TIMEOUT, "{answer}");
        primary.shard.durable_seq() > seq
    });
    // Asked again at least once a second.
    std::thread::sleep(Duration::from_millis(2500));
    assert_eq!(held.shard.durable_seq(), seq);
    assert_eq!(held.shard.committed_seq(), committed);
}

/// A Secondary Replica cut off from its Primary Replica holds the Shard's writes for about
/// `server.replica_lag_timeout`, until the Catalog removes it from the In-sync set; the writes
/// then go on without it, searches through the Primary Replica's Node answer throughout, and
/// its lag and the change are reported. Reached again, it catches up and enters the set again
/// by itself.
#[test]
fn a_secondary_replica_cut_off_leaves_the_in_sync_set_after_the_lag_timeout_and_rejoins_once_reached(
) {
    let cluster = Cluster::of(3, lag_timeout);
    created(&cluster.nodes[0], &replicated(1, 2));
    let c = all_in_sync(&cluster);
    let s = &c.shards[0];
    let (primary, secondary) = (s.primary_replica.unwrap(), s.secondary_replicas().next());
    let (p, secondary) = (cluster.at(primary), secondary.unwrap());
    write(&cluster.nodes[p], 0..10);
    caught_up(&cluster, &c, 0..10);
    // In the set, each removal counted followed by an admission: on a loaded machine its lag
    // may pass the 1 s timeout before the cut too, and it rejoin (thoth-ng-6xc9.113).
    let left = || in_sync_changes(&c, "left", "lag_timeout");
    eventually("its admission counted", || {
        let joined = in_sync_changes(&c, "joined", "caught_up");
        joined == left() + 1 && in_sync(&cluster.nodes[p]) == s.placement
    });
    let lagged = left();
    cut_off(&cluster, secondary);
    let (api, started) = (cluster.nodes[p].api.clone(), Instant::now());
    let writer = std::thread::spawn(move || put(&api, 10));
    let held = replica(&cluster.nodes[p], &c, s);
    eventually("the write waits on the In-sync set", || {
        held.shard.durable_seq() > held.shard.committed_seq()
    });
    let (status, found) = search_every(&cluster.nodes[p]);
    assert_eq!(status, StatusCode::OK, "{found}");
    assert!(!writer.is_finished(), "{:?}", started.elapsed());
    let (status, answer) = writer.join().unwrap();
    let took = started.elapsed();
    assert_eq!(status, StatusCode::OK, "{answer}");
    assert!(took >= LAG_TIMEOUT, "{took:?}");
    // A Leader lost with the Node may have to be elected first.
    assert!(took < LAG_TIMEOUT + Duration::from_secs(10), "{took:?}");
    // Acknowledged once the Catalog removed it, the change counted.
    assert_eq!(in_sync(&cluster.nodes[p]), BTreeSet::from([primary]));
    assert_eq!(left(), lagged + 1);
    // The next writes wait on it no more, and searches go on.
    let started = Instant::now();
    write(&cluster.nodes[p], 11..20);
    assert!(started.elapsed() < Duration::from_secs(5), "{started:?}");
    eventually("a search finds every write", || {
        let (status, found) = search_every(&cluster.nodes[p]);
        assert_eq!(status, StatusCode::OK, "{found}");
        found["hits"].as_array().unwrap().len() == 20
    });
    // Its lag, as its Primary Replica's Node reports it: the Batches it lacks, and how long.
    assert!(lag(REPLICA_LAG_SEQS, &c, 0, secondary) >= 2.0);
    let lacking = lag(REPLICA_LAG_SECONDS, &c, 0, secondary);
    assert!(lacking >= LAG_TIMEOUT.as_secs_f64(), "{lacking}");
    // Reached again, it catches up and enters the set again, by itself.
    cluster.network.heal();
    let c = all_in_sync(&cluster);
    caught_up(&cluster, &c, 0..20);
    // At least: on a loaded machine its lag may pass the 1 s timeout again after it rejoins,
    // and it rejoins once more (thoth-ng-6xc9.98).
    eventually("its admission counted again", || {
        in_sync_changes(&c, "joined", "caught_up") >= lagged + 2
    });
    eventually("it lags no more", || {
        lag(REPLICA_LAG_SEQS, &c, 0, secondary) == 0.0
            && lag(REPLICA_LAG_SECONDS, &c, 0, secondary) == 0.0
    });
}

/// A Secondary Replica whose Node stops stays in the In-sync set while no write waits on it;
/// once one has waited on it past the timeout it leaves the set, and once its Node restarts it
/// catches up and enters the set again without an operator's call. So it does when its Primary
/// Replica's Node restarted meanwhile, forgetting what it was told.
#[test]
fn a_secondary_replica_whose_node_stops_leaves_the_in_sync_set_and_once_back_enters_it_again_by_itself(
) {
    fn timeouts(config: &mut Config) {
        lag_timeout(config);
        // A lease far past the wait below: only a write removes the silent Replica here. 30 s,
        // not 10, a test-only setting: a loaded machine's late heartbeats and slow stop of the
        // Node let a 10 s lease run out during the wait (thoth-ng-6xc9.113).
        config.server.replica_lease = Duration::from_secs(30);
    }
    let mut cluster = Cluster::of(3, timeouts);
    created(&cluster.nodes[0], &replicated(1, 2));
    let c = all_in_sync(&cluster);
    let s = c.shards[0].clone();
    let (primary, secondary) = (s.primary_replica.unwrap(), s.secondary_replicas().next());
    let secondary = secondary.unwrap();
    write(&cluster.nodes[cluster.at(primary)], 0..10);
    caught_up(&cluster, &c, 0..10);
    let kept = replica_on(&cluster, secondary, &c, &s).shard.durable_seq();
    let at = cluster.at(secondary);
    cluster.stop(at);
    // Idle, the Shard waits on nothing while the lease it granted holds: its set stays.
    std::thread::sleep(LAG_TIMEOUT * 3);
    let p = cluster.at(primary);
    assert_eq!(in_sync(&cluster.nodes[p]), s.placement);
    // A write waits on it for the timeout, then the Catalog removes it.
    let started = Instant::now();
    write(&cluster.nodes[p], 10..20);
    assert!(started.elapsed() >= LAG_TIMEOUT, "{started:?}");
    assert_eq!(in_sync(&cluster.nodes[p]), BTreeSet::from([primary]));
    // Restarted, it learns its removal and keeps its Replica, still placed, and what it holds
    // (CL8); it catches up and enters the set again.
    cluster.start(at);
    eventually("the restarted Node learns the removal", || {
        let catalog = cluster.nodes[at].coordinator.catalog();
        catalog.collection(1, "articles").unwrap().shards[0].in_sync != s.placement
    });
    let copy = replica_on(&cluster, secondary, &c, &s);
    assert!(copy.shard.durable_seq() >= kept);
    drop(copy);
    let c = all_in_sync(&cluster);
    caught_up(&cluster, &c, 0..20);
    // Cut off, it leaves the set again, and the Primary Replica's Node restarts.
    cut_off(&cluster, secondary);
    let p = cluster.at(primary);
    write(&cluster.nodes[p], 20..30);
    assert_eq!(in_sync(&cluster.nodes[p]), BTreeSet::from([primary]));
    cluster.stop(p);
    cluster.start(p);
    // Written once its reconcile made it the Primary Replica again: on a loaded machine that
    // outlasted the 1 s ingest wait, the write refused 503 (thoth-ng-6xc9.113).
    let back = replica_on(&cluster, primary, &c, &s);
    eventually("the restarted Replica is the Primary Replica again", || {
        back.shard.replica().role == ReplicaRole::PrimaryReplica
    });
    drop(back);
    write(&cluster.nodes[p], 30..40);
    // Reached again, it catches up and enters the set again.
    cluster.network.heal();
    let c = all_in_sync(&cluster);
    caught_up(&cluster, &c, 0..40);
}

/// No write is acknowledged without an in-sync Replica before the Catalog change that removes
/// it is committed (CL3): a Primary Replica cut off from its Secondary Replica and from the
/// voters can commit no removal, so its writes wait, past the lag timeout many times over,
/// until it is reached again; then they commit.
#[test]
fn no_write_is_acknowledged_without_an_in_sync_replica_until_the_catalog_removes_it() {
    fn timeouts(config: &mut Config) {
        lag_timeout(config);
        short_deadline(config);
    }
    let cluster = Cluster::of(3, timeouts);
    created(&cluster.nodes[0], &replicated(1, 2));
    let c = all_in_sync(&cluster);
    let s = &c.shards[0];
    let p = cluster.at(s.primary_replica.unwrap());
    write(&cluster.nodes[p], 0..10);
    caught_up(&cluster, &c, 0..10);
    cut_off(&cluster, s.primary_replica.unwrap());
    let held = replica(&cluster.nodes[p], &c, s);
    let committed = held.shard.committed_seq();
    for i in 10..13 {
        let (status, answer) = put(&cluster.nodes[p].api, i);
        assert_eq!(status, StatusCode::GATEWAY_TIMEOUT, "{answer}");
    }
    // Three deadlines, six lag timeouts: nothing committed, the set as it was.
    assert_eq!(held.shard.committed_seq(), committed);
    assert!(held.shard.durable_seq() > committed);
    assert_eq!(in_sync(&cluster.nodes[p]), s.placement);
    // Reached again: they commit, with it or once the Catalog removed it.
    cluster.network.heal();
    for i in 10..13 {
        let path = document(&format!("doc-{i}"));
        eventually(&format!("doc-{i} committed"), || {
            let got = runtime().block_on(call(&cluster.nodes[p].api, "GET", &path, ""));
            got.0 == StatusCode::OK
        });
    }
    all_in_sync(&cluster);
}

/// A removal that takes the In-sync set below `min_in_sync` is made all the same: writes are
/// refused from then on, retryably, one already waiting is not acknowledged on fewer Replicas
/// than the Collection asks, and gets and searches answer. Back, the Replica enters the set
/// again, and the write held commits.
#[test]
fn a_removal_below_min_in_sync_is_made_writes_are_then_refused_and_gets_and_searches_go_on() {
    // The default request deadline: a loaded machine took 16 s to remove the Replica cut off,
    // and the write held ran out a deadline of 15 s before (thoth-ng-6xc9.98).
    fn timeouts(config: &mut Config) {
        lag_timeout(config);
        config.server.request_deadline = Duration::from_secs(30);
    }
    let cluster = Cluster::of(3, timeouts);
    let mut decl: Value = serde_json::from_str(&replicated(1, 2)).unwrap();
    decl["min_in_sync"] = json!(2);
    let id = created(&cluster.nodes[0], &decl.to_string())["id"]
        .as_str()
        .unwrap()
        .to_owned();
    let c = all_in_sync(&cluster);
    let s = &c.shards[0];
    let (primary, secondary) = (s.primary_replica.unwrap(), s.secondary_replicas().next());
    let p = cluster.at(primary);
    write(&cluster.nodes[p], 0..10);
    caught_up(&cluster, &c, 0..10);
    cut_off(&cluster, secondary.unwrap());
    let (api, started) = (cluster.nodes[p].api.clone(), Instant::now());
    let writer = std::thread::spawn(move || put(&api, 10));
    eventually("the Catalog removes it, below min_in_sync", || {
        in_sync(&cluster.nodes[p]) == BTreeSet::from([primary])
    });
    // The write taken before is not acknowledged on the Primary Replica alone.
    std::thread::sleep(LAG_TIMEOUT);
    assert!(!writer.is_finished(), "{:?}", started.elapsed());
    let (path, body) = (document("doc-11"), article(11).to_string());
    let (status, headers, refused) =
        runtime().block_on(send(&cluster.nodes[p].api, "PUT", &path, &[], &body));
    assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE, "{refused}");
    assert_eq!(refused["error"]["code"], "in_sync_below_min", "{refused}");
    assert_eq!(headers["retry-after"], "1");
    let got = runtime().block_on(call(&cluster.nodes[p].api, "GET", &document("doc-0"), ""));
    assert_eq!(got.0, StatusCode::OK, "{}", got.1);
    let (status, found) = search_every(&cluster.nodes[p]);
    assert_eq!(status, StatusCode::OK, "{found}");
    eventually("the Shard counted below min_in_sync", || {
        let snapshot = global_telemetry().snapshot();
        snapshot.gauge(SHARDS_BELOW_MIN_IN_SYNC, &[("collection", id.as_str())]) == Some(1.0)
    });
    let (status, answer) = writer.join().unwrap();
    assert_eq!(status, StatusCode::GATEWAY_TIMEOUT, "{answer}");
    // Back, it enters the set again, and the write held commits.
    cluster.network.heal();
    all_in_sync(&cluster);
    eventually("doc-10 committed", || {
        let got = runtime().block_on(call(&cluster.nodes[p].api, "GET", &document("doc-10"), ""));
        got.0 == StatusCode::OK
    });
    write(&cluster.nodes[p], 11..20);
}

/// A Secondary Replica whose Node stops while its Primary Replica admits it to the In-sync set,
/// before the change that admits it is proposed, holds the writes no longer than the lag
/// timeout: it is admitted no longer, and the Primary Replica acknowledges alone again
/// (`thoth-ng-6xc9.34`). Back, it is admitted. An admission proposed whose outcome is not known
/// may be committed, so its lapse waits for its removal (`thoth-ng-6xc9.125`,
/// `tests/in_sync_unknown.rs`): here, the Leader the one voter, it would wait for the Leader.
#[test]
fn a_secondary_replica_stopped_while_being_admitted_holds_the_writes_no_longer_than_the_lag_timeout(
) {
    // The variant's name as CBOR writes it: a text of 9 bytes.
    const HEARTBEAT: &[u8] = b"\x69Heartbeat";
    let mut cluster = Cluster::of(2, lag_timeout);
    // The Leader's Node grants the other no lease until it restarts, so that Node never
    // proposes its Secondary Replica's admission (CL12).
    let withheld = Arc::new(AtomicBool::new(true));
    let gate = Arc::clone(&withheld);
    cluster
        .network
        .wrap(&cluster.nodes[1].address(), move |handler| -> Handler {
            Arc::new(move |request: Vec<u8>| {
                let heartbeat = request.windows(HEARTBEAT.len()).any(|w| w == HEARTBEAT);
                if heartbeat && gate.load(Ordering::SeqCst) {
                    return Box::pin(async { Vec::new() });
                }
                handler(request)
            })
        });
    created(&cluster.nodes[0], &replicated(2, 2));
    let c = cluster.same().collection(1, "articles").unwrap().clone();
    let (leader, other) = (cluster.nodes[0].id(), cluster.nodes[1].id());
    let at = (c.shards.iter()).position(|s| s.primary_replica == Some(other));
    let at = at.expect("a Shard whose Primary Replica is not on the Leader");
    let s = &c.shards[at];
    assert_eq!(s.secondary_replicas().collect::<Vec<_>>(), [leader]);
    // Its Primary Replica commits from outside while it admits it, which is not committed.
    let held = replica_on(&cluster, other, &c, s);
    eventually("the Secondary Replica being admitted", || {
        held.shard.replica().outside_commit
    });
    let catalog = cluster.nodes[1].coordinator.catalog();
    let listed = &catalog.collection(1, "articles").unwrap().shards[at];
    assert_eq!(listed.in_sync, BTreeSet::from([other]));
    // Its Node stops: a write to the Shard waits on it no longer than the lag timeout.
    let stopping = Instant::now();
    cluster.stop(0);
    let to = (s.shard_id - 1) as usize;
    let i = (100..).find(|i| c.shard_of(format!("doc-{i}").as_bytes()) == to);
    let started = Instant::now();
    // The Primary Replica's Node, the one left.
    let (status, answer) = put(&cluster.nodes[0].api, i.unwrap());
    let took = started.elapsed();
    assert_eq!(status, StatusCode::OK, "{answer}");
    // The lag timeout runs from the Replica's last answer, before its Node stopped, not from
    // the write: a loaded machine took most of it to stop the Node (thoth-ng-6xc9.98).
    assert!(stopping.elapsed() >= LAG_TIMEOUT, "{took:?}");
    assert!(took < LAG_TIMEOUT + Duration::from_secs(5), "{took:?}");
    eventually("the Primary Replica commits alone again", || {
        !held.shard.replica().outside_commit
    });
    drop(held);
    // Back, it is admitted.
    withheld.store(false, Ordering::SeqCst);
    cluster.start(0);
    all_in_sync(&cluster);
}

/// CL12: a Primary Replica cut off from its In-sync set answers gets while the lease its
/// Secondary Replica granted holds, then refuses them, 503 `no_lease`, retryable, the set as it
/// was: it reaches no voter. Reached again, it answers them once a heartbeat renews the lease.
#[test]
fn a_primary_replica_cut_off_from_its_in_sync_set_stops_answering_gets_once_its_lease_runs_out() {
    // No failover, a test-only setting: at the default 10 s, a loaded machine replaced the
    // Primary Replica before the cut, so the Node cut off held a Secondary Replica, and its gets
    // were refused for the Primary Replica it no longer reached (thoth-ng-6xc9.113).
    fn timeouts(config: &mut Config) {
        lease(config);
        no_failover(config);
    }
    let cluster = Cluster::of(3, timeouts);
    created(&cluster.nodes[0], &replicated(1, 2));
    let c = all_in_sync(&cluster);
    let primary = c.shards[0].primary_replica.unwrap();
    let api = cluster.nodes[cluster.at(primary)].api.clone();
    write(&cluster.nodes[cluster.at(primary)], 0..10);
    caught_up(&cluster, &c, 0..10);
    // A loaded machine may delay a heartbeat past the lease: answered once one renews it
    // (thoth-ng-6xc9.98). And its Secondary Replica in the set as the Primary Replica's Node
    // reads it: one a loaded machine took out for lag needs no lease, and the Node cut off
    // applies no change (thoth-ng-6xc9.113).
    eventually("a get answered under its lease", || {
        let both = in_sync(&cluster.nodes[cluster.at(primary)]) == c.shards[0].placement;
        both && get(&api, "doc-0").0 == StatusCode::OK
    });
    let drift = cluster.nodes[0].coordinator.settings().replica_lease_drift;
    // Cut as a heartbeat reaches the Primary Replica's Node, renewing its lease, so that it
    // holds a while past the cut: a loaded machine's heartbeats came late, and the lease ran out
    // 76 ms past the cut (thoth-ng-6xc9.113).
    let (beats, at) = (beats(&cluster), cluster.at(primary));
    let taken = beats.taken[at].load(Ordering::SeqCst);
    eventually("a heartbeat renews the lease", || {
        beats.taken[at].load(Ordering::SeqCst) > taken
    });
    cut_off(&cluster, primary);
    let cut = Instant::now();
    // The safety property, on when each get was sent, not when its answer came back, which a
    // loaded machine delays: none sent once the lease and the drift bound have run out is
    // answered (thoth-ng-6xc9.113). Gets go on until one sent past that is answered.
    let mut refused = None;
    loop {
        let sent = cut.elapsed();
        let (status, headers, got) = get(&api, "doc-0");
        let back = cut.elapsed();
        if status == StatusCode::OK {
            assert!(
                sent < LEASE + drift,
                "a get sent {sent:?} after the cut answered: {got}"
            );
        } else {
            assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE, "{got}");
            assert_eq!(got["error"]["code"], "no_lease", "{got}");
            assert_eq!(headers["retry-after"], "1");
            refused.get_or_insert((sent, back));
        }
        if sent >= LEASE + drift {
            break;
        }
        assert!(cut.elapsed() < Duration::from_secs(60), "never refused");
        std::thread::sleep(Duration::from_millis(10));
    }
    let (sent, back) = refused.expect("a get refused");
    println!("the first get refused was sent {sent:?} after the cut, answered {back:?} after it");
    // Not at once: the lease renewed by the last heartbeat holds a while. Refused once it runs
    // out: the last get, sent past the lease and the drift, was refused, or the loop failed.
    // When the first refused one was sent is no bound: it follows the answer to the get before,
    // which a loaded machine delayed 4 s (thoth-ng-6xc9.113).
    assert!(back >= LEASE / 4, "{back:?}");
    assert_eq!(
        in_sync(&cluster.nodes[cluster.at(primary)]),
        c.shards[0].placement
    );
    cluster.network.heal();
    eventually("gets answered again", || {
        get(&api, "doc-0").0 == StatusCode::OK
    });
    all_in_sync(&cluster);
}

/// CL12: the Leader grants no lease, so gets go on while the voters have no majority: with one
/// voter, stopped, a Shard whose Replicas are on the two other Nodes answers gets lease after
/// lease.
#[test]
fn gets_go_on_while_the_voters_have_no_majority() {
    let mut cluster = Cluster::of(3, lease);
    let voters = cluster.nodes[0].coordinator.set_voter_count(1);
    runtime().block_on(voters).unwrap();
    // Three Shards of two Replicas on three Nodes: one of them is not on the voter.
    created(&cluster.nodes[0], &replicated(3, 2));
    let c = all_in_sync(&cluster);
    let catalog = cluster.same();
    let voter = *(catalog.nodes.iter()).find(|(_, n)| n.voter).unwrap().0;
    let at = c.shards.iter().position(|s| !s.placement.contains(&voter));
    let s = &c.shards[at.expect("a Shard off the voter")];
    let i = (0..).find(|i| c.shard_of(format!("doc-{i}").as_bytes()) == (s.shard_id - 1) as usize);
    let pk = format!("doc-{}", i.unwrap());
    write(&cluster.nodes[0], i.unwrap()..i.unwrap() + 1);
    caught_up(&cluster, &c, i.unwrap()..i.unwrap() + 1);
    cluster.stop(cluster.at(voter));
    for node in &cluster.nodes {
        assert!(!node.coordinator.catalog().nodes[&node.id()].voter);
    }
    let api = cluster.nodes[cluster.at(s.primary_replica.unwrap())]
        .api
        .clone();
    let started = Instant::now();
    while started.elapsed() < LEASE * 4 {
        let (status, _, got) = get(&api, &pk);
        assert_eq!(status, StatusCode::OK, "{got}");
        std::thread::sleep(Duration::from_millis(50));
    }
}

/// CL12: an idle Shard keeps its lease without a write: each Node sends one heartbeat each
/// quarter lease to each Node holding Primary Replicas of its Secondary Replicas, whatever
/// their number, and it renews every Shard's lease. Heartbeats lost, the Primary Replicas
/// refuse gets once the leases run out, then have the silent Replicas removed from their
/// In-sync sets after `server.replica_lag_timeout` and answer gets alone; heard again, the
/// Replicas are admitted, holding their leases.
#[test]
fn an_idle_shard_keeps_its_lease_by_one_heartbeat_per_pair_of_nodes_not_one_per_shard() {
    const SHARDS: u32 = 8;
    // No failover: a loaded machine's Node silent 10 s had its Primary Replicas replaced during
    // the window, which left the other Node none to take heartbeats for (thoth-ng-6xc9.113).
    fn shards(config: &mut Config) {
        lease(config);
        no_failover(config);
        config.server.max_shards_per_collection = SHARDS;
        config.server.replica_lag_timeout = Duration::from_secs(2);
    }
    let cluster = Cluster::of(2, shards);
    created(&cluster.nodes[0], &replicated(SHARDS, 2));
    let c = all_in_sync(&cluster);
    // A document on each Shard.
    let ids: Vec<u64> = (0..SHARDS as usize)
        .map(|at| (0..).find(|i| c.shard_of(format!("doc-{i}").as_bytes()) == at))
        .map(Option::unwrap)
        .collect();
    let last = *ids.iter().max().unwrap();
    write(&cluster.nodes[0], 0..last + 1);
    caught_up(&cluster, &c, 0..last + 1);
    let every_get = |expected: StatusCode| {
        (ids.iter()).all(|i| get(&cluster.nodes[0].api, &format!("doc-{i}")).0 == expected)
    };
    let beats = beats(&cluster);
    let window = LEASE * 3;
    std::thread::sleep(window);
    let taken: Vec<u64> = (beats.taken.iter())
        .map(|n| n.load(Ordering::SeqCst))
        .collect();
    let asks = beats.asks.load(Ordering::SeqCst);
    let per_second = |n: u64| n as f64 / window.as_secs_f64();
    println!(
        "idle, {SHARDS} Shards of 2 Replicas on 2 Nodes, over {window:?}: heartbeats taken by each Node {taken:?} ({:.1}/s per pair of Nodes), Secondary Replicas' asks {asks} ({:.1}/s)",
        per_second(taken[0]),
        per_second(asks)
    );
    let most = (window.as_millis() / (LEASE / 4).as_millis()) as u64 + 2;
    for n in &taken {
        assert!((1..=most).contains(n), "{taken:?}, at most {most}");
    }
    assert!(
        every_get(StatusCode::OK),
        "each lease renewed without a write"
    );
    // Lost: the gets are refused, then the silent Replicas removed, and the gets answered.
    // Counted from a moment each is in sync, none taken out since: a loaded machine may have
    // taken one out for its lag past the 2 s timeout before, and admitted it again, or just
    // before the count (thoth-ng-6xc9.113). One out from then on stays out: none is heard.
    let lagged = loop {
        let lagged = in_sync_changes(&c, "left", "lag_timeout");
        all_in_sync(&cluster);
        if in_sync_changes(&c, "left", "lag_timeout") == lagged {
            break lagged;
        }
    };
    beats.lost.store(true, Ordering::SeqCst);
    eventually("a get refused for want of a lease", || {
        let (status, _, got) = get(&cluster.nodes[0].api, &format!("doc-{}", ids[0]));
        let refused = status == StatusCode::SERVICE_UNAVAILABLE;
        assert!(
            status == StatusCode::OK || got["error"]["code"] == "no_lease",
            "{got}"
        );
        refused
    });
    eventually("every silent Replica removed", || {
        let catalog = cluster.same();
        let c = catalog.collection(1, "articles").unwrap();
        c.shards.iter().all(|s| s.in_sync.len() == 1)
    });
    let left = in_sync_changes(&c, "left", "lag_timeout") - lagged;
    assert_eq!(left, SHARDS as u64);
    assert!(every_get(StatusCode::OK), "no lease needed alone");
    // Heard again: admitted, holding their leases.
    beats.lost.store(false, Ordering::SeqCst);
    all_in_sync(&cluster);
    assert!(every_get(StatusCode::OK));
}

#[test]
fn a_dropped_collection_s_secondary_replicas_are_removed_on_every_node() {
    let mut cluster = Cluster::of(3, no_change);
    let id: Uuid = created(&cluster.nodes[1], &replicated(2, 2))["id"]
        .as_str()
        .unwrap()
        .parse()
        .unwrap();
    let c = cluster.same().collection(1, "articles").unwrap().clone();
    write(&cluster.nodes[0], 0..20);
    caught_up(&cluster, &c, 0..20);
    let path = format!("{COLLECTIONS}/articles");
    // Sent again while no Leader commits it, as during an election on a loaded machine; one
    // that committed unknown to its caller leaves nothing to drop again.
    let mut unknown = false;
    eventually("the drop is taken", || {
        let (status, answer) = runtime().block_on(call(&cluster.nodes[2].api, "DELETE", &path, ""));
        match status {
            StatusCode::SERVICE_UNAVAILABLE => {
                assert_eq!(answer["error"]["code"], "cluster_unavailable", "{answer}");
                unknown = true;
                false
            }
            StatusCode::NOT_FOUND if unknown => true,
            _ => {
                assert_eq!(status, StatusCode::ACCEPTED, "{answer}");
                true
            }
        }
    });
    eventually("the Collection leaves every Catalog", || {
        (cluster.nodes.iter()).all(|n| n.coordinator.catalog().collections.is_empty())
    });
    while !cluster.nodes.is_empty() {
        cluster.stop(0);
    }
    for dir in &cluster.dirs {
        nothing_left(dir.path(), id, 2, "after the drop");
    }
}

// Changes of Primary Replica (clustering design section 9.3, thoth-ng-6xc9.7).

/// How long a Shard's writes may stall on the loss of its Primary Replica's Node, with the
/// default settings (`server.primary_replica_timeout`).
const FAILOVER_TARGET: Duration = Duration::from_secs(15);

/// A `server.primary_replica_timeout` of 3 s, the least, and [`lease`].
fn failover(config: &mut Config) {
    config.server.primary_replica_timeout = Duration::from_secs(3);
    lease(config);
}

/// How many changes of Primary Replica of `c` the Leader made, for `cause`.
fn primary_replica_changes(c: &Collection, cause: &str) -> u64 {
    let id = c.id.to_string();
    let labels = [("collection", id.as_str()), ("cause", cause)];
    let counted = global_telemetry().snapshot();
    counted
        .counter(PRIMARY_REPLICA_CHANGES, &labels)
        .unwrap_or(0)
}

/// The Collection `articles` as every Node reads it, and the place of a Shard whose Primary
/// Replica the Node at `at` holds.
fn led_by(cluster: &Cluster, at: usize) -> (Collection, usize) {
    let c = cluster.same().collection(1, "articles").unwrap().clone();
    let id = cluster.nodes[at].id();
    let led = c.shards.iter().position(|s| s.primary_replica == Some(id));
    (c, led.expect("a Shard led there"))
}

/// The first `i` from `from` on whose `doc-{i}` is on Shard `at` of `c`.
fn doc_on(c: &Collection, at: usize, from: u64) -> u64 {
    (from..)
        .find(|i| c.shard_of(format!("doc-{i}").as_bytes()) == at)
        .unwrap()
}

/// Puts `doc-{i}` through `api` under Op id `op_id`: its status, headers and answer.
fn put_as(api: &Router, i: u64, op_id: &str) -> (StatusCode, axum::http::HeaderMap, Value) {
    let (path, body) = (document(&format!("doc-{i}")), article(i).to_string());
    runtime().block_on(send(api, "PUT", &path, &[("Op-Id", op_id)], &body))
}

/// The Secondary Replicas' asks the Node at `at` of `cluster` takes from now on until it
/// restarts: as many as the first counter holds, one less each, then none, each answered
/// nothing and counted by the second.
fn passed_asks(cluster: &Cluster, at: usize) -> (Arc<AtomicU64>, Arc<AtomicU64>) {
    let counts = (Arc::new(AtomicU64::new(0)), Arc::new(AtomicU64::new(0)));
    let (passed, dropped) = (Arc::clone(&counts.0), Arc::clone(&counts.1));
    let address = cluster.nodes[at].address();
    cluster.network.wrap(&address, move |inner| -> Handler {
        let (passed, dropped) = (Arc::clone(&passed), Arc::clone(&dropped));
        Arc::new(move |request: Vec<u8>| {
            let ask = call_name(&request).as_deref() == Some("ShipReplica");
            let one = |n: u64| n.checked_sub(1);
            if ask
                && passed
                    .try_update(Ordering::SeqCst, Ordering::SeqCst, one)
                    .is_err()
            {
                dropped.fetch_add(1, Ordering::SeqCst);
                return Box::pin(async { Vec::new() });
            }
            inner(request)
        })
    });
    counts
}

/// CL1, CL4: a Primary Replica whose Node stops is replaced, with the default settings and no
/// operator call, by the other in-sync Replica within [`FAILOVER_TARGET`], under the next
/// Primary term, by one change the Leader counts with its cause; meanwhile a write or a get is
/// held for the ingest wait, then refused, 503 with `Retry-After`. No acknowledged write is
/// lost, and a write retried with its Op id is applied once: the one whose first attempt sits
/// uncommitted in the new Primary Replica's log, never acknowledged, included. Its promotion
/// takes that Batch in, though its Primary term marker under the outside commit would wait
/// forever for its commit before (thoth-ng-6xc9.28). Restarted, the old Primary Replica's Node
/// rejoins as a Secondary Replica under the new Primary term and enters the In-sync set.
#[test]
fn a_primary_replica_whose_node_stops_is_replaced_by_an_in_sync_replica_and_no_acknowledged_write_is_lost(
) {
    // A write held for its commit holds its Primary Replica's Node from stopping: its client
    // gives up first, and its Secondary Replica is not removed from the In-sync set meanwhile.
    // 5 s: a write or a get held for the 1 s ingest wait, then refused, outlasted 2 s on a
    // loaded machine, a 504 (thoth-ng-6xc9.69).
    fn timeouts(config: &mut Config) {
        config.server.request_deadline = Duration::from_secs(5);
        config.server.replica_lag_timeout = Duration::from_secs(60);
    }
    let mut cluster = Cluster::of(2, timeouts);
    created(&cluster.nodes[0], &replicated(2, 2));
    let c = all_in_sync(&cluster);
    write(&cluster.nodes[0], 0..20);
    caught_up(&cluster, &c, 0..20);
    // The Shard led on the Node that is not the Leader, the one voter.
    let (c, at) = led_by(&cluster, 1);
    let s = c.shards[at].clone();
    let (old, new) = (cluster.nodes[1].id(), cluster.nodes[0].id());
    let (p, held) = (
        replica_on(&cluster, old, &c, &s),
        replica_on(&cluster, new, &c, &s),
    );
    // A write the Secondary Replica comes to hold without its Primary Replica hearing it does:
    // its asks are taken no more, a held one answered first, then one is, and none after.
    let (passed, dropped) = passed_asks(&cluster, 1);
    eventually("an ask dropped", || dropped.load(Ordering::SeqCst) > 0);
    let i = doc_on(&c, at, 100);
    let api = cluster.nodes[0].api.clone();
    let first = std::thread::spawn(move || put_as(&api, i, "retried"));
    eventually("the write durable, not committed", || {
        p.shard.durable_seq() > p.shard.committed_seq()
    });
    let end = p.shard.durable_seq();
    passed.store(1, Ordering::SeqCst);
    eventually("the Secondary Replica holds it", || {
        held.shard.durable_seq() == end
    });
    assert!(held.shard.committed_seq() < end);
    let (status, _, late) = first.join().unwrap();
    assert_eq!(status, StatusCode::GATEWAY_TIMEOUT, "{late}");
    drop(p);
    // Each Primary Replica on the stopped Node is replaced, by one change counted: a loaded
    // machine may have moved the other Shard's there before (thoth-ng-6xc9.69).
    let catalog = cluster.nodes[0].coordinator.catalog();
    let shards = &catalog.collection(1, "articles").unwrap().shards;
    let lost = shards
        .iter()
        .filter(|s| s.primary_replica == Some(old))
        .count() as u64;
    let counted = primary_replica_changes(&c, "node_down");
    let stopped = Instant::now();
    cluster.stop(1);
    // Held while this Node's Catalog names the Primary Replica lost: a loaded machine's stop
    // outlasted the timeout, its Replica replaced by then, and the get was refused at once by
    // the one named, which had not yet committed its Primary term marker (thoth-ng-6xc9.113).
    let catalog = cluster.nodes[0].coordinator.catalog();
    let unreplaced =
        catalog.collection(1, "articles").unwrap().shards[at].primary_term == s.primary_term;
    let (k, asked) = (doc_on(&c, at, 0), Instant::now());
    let (status, headers, got) = get(&cluster.nodes[0].api, &format!("doc-{k}"));
    assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE, "{got}");
    assert_eq!(headers["retry-after"], "1");
    let waited = asked.elapsed();
    assert!(
        !unreplaced || waited >= Duration::from_secs(1),
        "held for the ingest wait: {waited:?}, {got}"
    );
    // Writes are taken again within the target, each refused retryably until then. 5 s more:
    // 11 to 13 s alone, a loaded machine's Leader had named no Replica 15 s after the stop
    // (thoth-ng-6xc9.69); a second timeout waited is still past it.
    let j = doc_on(&c, at, i + 1);
    loop {
        let (status, headers, answer) = put_as(&cluster.nodes[0].api, j, "after");
        if status == StatusCode::OK {
            break;
        }
        assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE, "{answer}");
        assert_eq!(headers["retry-after"], "1");
        let took = stopped.elapsed();
        assert!(
            took < FAILOVER_TARGET + Duration::from_secs(5),
            "{took:?}: {answer}"
        );
    }
    let took = stopped.elapsed();
    println!("writes taken again {took:?} after the Primary Replica's Node stopped");
    let catalog = cluster.nodes[0].coordinator.catalog();
    let replaced = &catalog.collection(1, "articles").unwrap().shards[at];
    assert_eq!(replaced.primary_replica, Some(new));
    assert_eq!(replaced.primary_term, s.primary_term + 1);
    assert_eq!(replaced.in_sync, BTreeSet::from([new]));
    assert_eq!(replaced.placement, s.placement);
    eventually(
        "each Primary Replica on the stopped Node replaced once",
        || primary_replica_changes(&c, "node_down") == counted + lost,
    );
    let promoted = ReplicaState {
        role: ReplicaRole::PrimaryReplica,
        primary_term: s.primary_term + 1,
        outside_commit: false,
    };
    assert_eq!(held.shard.replica(), promoted);
    // The write never acknowledged, retried, is the Batch the new Primary Replica held.
    let durable = held.shard.durable_seq();
    let (status, _, retried) = put_as(&cluster.nodes[0].api, i, "retried");
    assert_eq!(status, StatusCode::OK, "{retried}");
    assert!(retried["seq"].as_u64().unwrap() < end, "{retried}");
    assert_eq!(held.shard.durable_seq(), durable, "applied once");
    // The other Shard's gets wait for its Secondary Replica on the stopped Node to leave its
    // In-sync set.
    let on_shard = (0..20)
        .chain([i, j])
        .filter(|k| c.shard_of(format!("doc-{k}").as_bytes()) == at);
    for k in on_shard {
        let (status, _, got) = get(&cluster.nodes[0].api, &format!("doc-{k}"));
        assert_eq!(status, StatusCode::OK, "doc-{k}: {got}");
    }
    // Back, the old Primary Replica's Node holds a Secondary Replica under the new Primary
    // term, which catches up and enters the In-sync set.
    drop(held);
    cluster.start(1);
    let c = all_in_sync(&cluster);
    let s = &c.shards[at];
    assert_eq!(s.primary_replica, Some(new));
    assert_eq!(s.primary_term, promoted.primary_term);
    caught_up(&cluster, &c, 0..20);
    let back = replica_on(&cluster, old, &c, s);
    let primary = replica_on(&cluster, new, &c, s);
    assert_eq!(back.shard.durable_seq(), primary.shard.durable_seq());
    for pk in [format!("doc-{i}"), format!("doc-{j}")] {
        let got = primary.shard.get(pk.as_bytes()).unwrap();
        assert!(got.is_some(), "{pk}");
        eventually(&pk, || back.shard.get(pk.as_bytes()).unwrap() == got);
    }
}

/// With `replicas` 3, the Replica left follows the new Primary Replica under its Primary term
/// and stays in the In-sync set: the new Primary Replica commits from outside, its Primary term
/// marker once that Replica holds it, which a promotion waiting for that commit before the
/// Replica follows would never see (thoth-ng-6xc9.28); then writes are acknowledged on both,
/// and gets answered under the lease it grants.
#[test]
fn with_three_replicas_the_third_follows_the_new_primary_replica_and_stays_in_the_in_sync_set() {
    // The stopped Node's Replicas of the other Shards, silent, would leave their sets for lag
    // some seconds after the stop, which a loaded machine reaches: none leaves, so a removal
    // counted is the third Replica's (thoth-ng-6xc9.69). One that did not follow would hold
    // every write until it left, past the minute a write is waited for. The default
    // `primary_replica_timeout`: at the least, 3 s, a loaded machine changes Primary Replicas
    // the test does not.
    // A request deadline of 5 s, so the write below is sent again under its Op id many times
    // within the minute, not twice at the default 30 s (thoth-ng-6xc9.98).
    fn timeouts(config: &mut Config) {
        failover(config);
        config.server.replica_lag_timeout = Duration::from_secs(60);
        config.server.primary_replica_timeout = Duration::from_secs(10);
        config.server.request_deadline = Duration::from_secs(5);
    }
    let mut cluster = Cluster::of(3, timeouts);
    created(&cluster.nodes[0], &replicated(3, 3));
    let c = all_in_sync(&cluster);
    write(&cluster.nodes[0], 0..30);
    caught_up(&cluster, &c, 0..30);
    let (lost, c, at) = led_elsewhere(&cluster);
    let s = c.shards[at].clone();
    cluster.stop(lost);
    eventually("another Primary Replica named", || {
        let catalog = cluster.same();
        catalog.collection(1, "articles").unwrap().shards[at].primary_term > s.primary_term
    });
    let catalog = cluster.same();
    let replaced = &catalog.collection(1, "articles").unwrap().shards[at];
    let new = replaced.primary_replica.unwrap();
    let follower = (replaced.in_sync.iter()).find(|n| **n != new).copied();
    let follower = follower.expect("the third Replica in the set");
    assert_eq!(replaced.primary_term, s.primary_term + 1);
    assert_eq!(replaced.in_sync.len(), 2);
    let i = doc_on(&c, at, 100);
    eventually("a write acknowledged", || {
        put_as(&cluster.nodes[0].api, i, "after").0 == StatusCode::OK
    });
    let primary = replica_on(&cluster, new, &c, &s);
    let third = replica_on(&cluster, follower, &c, &s);
    let following = ReplicaState {
        role: ReplicaRole::SecondaryReplica,
        primary_term: s.primary_term + 1,
        outside_commit: true,
    };
    assert_eq!(third.shard.replica(), following);
    assert!(primary.shard.replica().outside_commit);
    // Acknowledged once it held it: committed there too, by the next ask.
    let end = primary.shard.committed_seq();
    assert!(third.shard.durable_seq() >= end);
    eventually("committed on the third Replica", || {
        third.shard.committed_seq() >= end
    });
    eventually("a get answered under its lease", || {
        get(&cluster.nodes[1].api, &format!("doc-{i}")).0 == StatusCode::OK
    });
    let catalog = cluster.same();
    let s = &catalog.collection(1, "articles").unwrap().shards[at];
    assert_eq!(s.in_sync, BTreeSet::from([new, follower]));
    assert_eq!(in_sync_changes(&c, "left", "lag_timeout"), 0);
}

/// CL4, CL5, CL12: a Primary Replica cut off from every other Node is replaced; cut off, it
/// answers no get once its lease has run out and acknowledges no write. Reached again, it is a
/// Secondary Replica under the new Primary term: it cuts back the Batches it alone held, the
/// writes it took, never acknowledged, and holds the new Primary Replica's log Seq for Seq.
#[test]
fn a_deposed_primary_replica_cut_off_answers_no_get_acknowledges_no_write_and_follows_once_reached()
{
    fn timeouts(config: &mut Config) {
        failover(config);
        short_deadline(config);
    }
    let cluster = Cluster::of(3, timeouts);
    created(&cluster.nodes[0], &replicated(1, 2));
    let c = all_in_sync(&cluster);
    let s = c.shards[0].clone();
    let old = s.primary_replica.unwrap();
    let p = cluster.at(old);
    write(&cluster.nodes[p], 0..10);
    caught_up(&cluster, &c, 0..10);
    cut_off(&cluster, old);
    let (status, answer) = put(&cluster.nodes[p].api, 10);
    assert_eq!(status, StatusCode::GATEWAY_TIMEOUT, "{answer}");
    let other = (cluster.nodes.iter()).find(|n| n.id() != old).unwrap();
    eventually("another Primary Replica named", || {
        let catalog = other.coordinator.catalog();
        catalog.collection(1, "articles").unwrap().shards[0].primary_term > s.primary_term
    });
    let (status, _, refused) = get(&cluster.nodes[p].api, "doc-0");
    assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE, "{refused}");
    assert_eq!(refused["error"]["code"], "no_lease", "{refused}");
    let (status, answer) = put(&cluster.nodes[p].api, 11);
    assert_eq!(status, StatusCode::GATEWAY_TIMEOUT, "{answer}");
    let deposed = replica(&cluster.nodes[p], &c, &s);
    assert!(deposed.shard.durable_seq() > deposed.shard.committed_seq());
    drop(deposed);
    cluster.network.heal();
    let c = all_in_sync(&cluster);
    let s = &c.shards[0];
    let new = s.primary_replica.unwrap();
    assert_ne!(new, old);
    caught_up(&cluster, &c, 0..10);
    let deposed = replica_on(&cluster, old, &c, s);
    let primary = replica_on(&cluster, new, &c, s);
    assert_eq!(deposed.shard.durable_seq(), primary.shard.durable_seq());
    for pk in [&b"doc-10"[..], b"doc-11"] {
        assert!(primary.shard.get(pk).unwrap().is_none());
        assert!(deposed.shard.get(pk).unwrap().is_none(), "cut back");
    }
    write(&cluster.nodes[p], 10..12);
    caught_up(&cluster, &c, 0..12);
}

/// The calls named `name` that the Node at `at` of `cluster` takes from now on, until it
/// restarts, are answered nothing.
fn unanswered(cluster: &Cluster, at: usize, name: &'static str) {
    cluster
        .network
        .wrap(&cluster.nodes[at].address(), move |inner| -> Handler {
            Arc::new(move |request: Vec<u8>| {
                if call_name(&request).as_deref() == Some(name) {
                    return Box::pin(async { Vec::new() });
                }
                inner(request)
            })
        });
}

/// The shard op `request` carries, if it carries one.
fn shard_op(request: &[u8]) -> Option<ShardRequest> {
    use ciborium::Value;
    let Ok(Value::Map(call)) = ciborium::from_reader::<Value, _>(request) else {
        return None;
    };
    match call.into_iter().next()? {
        (Value::Text(call), op) if call == "ShardOp" => op.deserialized().ok(),
        _ => None,
    }
}

/// What a Secondary Replica's ask named and what its log held as its Primary Replica took it.
#[derive(Debug, Clone)]
struct Seen {
    /// The Seq the ask named as held.
    named: u64,
    /// Its log held the deposed Primary Replica's Batch at that Batch's Seq.
    holds_it: bool,
    /// How far its Segments, its visibility generation and its PK directory had gone, and
    /// whether a get found the Batch's document, or how it failed.
    derived: (u64, u64, u64, Result<bool, String>),
}

/// CL2, CL5, CL6 (thoth-ng-6xc9.8), `replicas` 3: the third Replica holds a Batch of the
/// deposed Primary Replica's, never acknowledged, that the new one lacks. Following the new one
/// it asks naming only its committed Seq, which the two logs hold alike, so the new one never
/// commits through that Batch; the answer shows where they part, and it cuts the Batch back
/// there before it names anything past it. Nothing derived held the Batch. The deposed one,
/// back, cuts that Batch and one no other Replica received. All three then hold the new one's
/// log Seq for Seq, and the writes cut, retried with their Op ids, are applied once.
#[test]
fn a_replica_holding_a_deposed_primary_replica_s_batch_cuts_it_back_and_the_new_one_never_commits_through_it(
) {
    fn timeouts(config: &mut Config) {
        failover(config);
        short_deadline(config);
        // The deposed Primary Replica removes no Replica it does not hear from the In-sync set.
        config.server.replica_lag_timeout = Duration::from_secs(60);
        // The default: at the least, 3 s, a loaded machine's slow disk or silent Node changed a
        // Primary Replica before the test made one (thoth-ng-6xc9.69).
        config.server.primary_replica_timeout = Duration::from_secs(10);
    }
    let mut cluster = Cluster::of(3, timeouts);
    created(&cluster.nodes[0], &replicated(3, 3));
    let c = all_in_sync(&cluster);
    write(&cluster.nodes[0], 0..30);
    caught_up(&cluster, &c, 0..30);
    let (c, at) = led_by(&cluster, 2);
    let s = c.shards[at].clone();
    let [third, new, old] = [0, 1, 2].map(|n| cluster.nodes[n].id());
    // The Leader hears no Indexing lag from Node 0's Replica, so it names Node 1's.
    unanswered(&cluster, 0, "IndexingLag");
    let deposed = replica_on(&cluster, old, &c, &s);
    let held = replica_on(&cluster, third, &c, &s);
    let before = deposed.shard.durable_seq();
    // "b" reaches the third Replica and not the next Primary Replica; "c" no other Replica.
    let address = |n: usize| cluster.nodes[n].address();
    cluster.network.partition(&address(1), &address(2));
    // On a loaded machine a write may reach its disk only after its deadline, or not at all,
    // dropped before: sent again under its Op id until the deposed one holds it.
    let unacknowledged = |through: usize, k: u64, op: &str, past: u64| {
        let (mut sent, what) = (0, format!("the deposed Primary Replica holds \"{op}\""));
        eventually(&what, || {
            let (status, _, answer) = put_as(&cluster.nodes[through].api, k, op);
            assert_eq!(status, StatusCode::GATEWAY_TIMEOUT, "{answer}");
            sent += 1;
            deposed.shard.durable_seq() > past
        });
        println!("\"{op}\" sent {sent} times");
    };
    let i = doc_on(&c, at, 100);
    unacknowledged(0, i, "b", before);
    let b_last = deposed.shard.durable_seq();
    eventually("the third Replica holds \"b\"", || {
        held.shard.durable_seq() == b_last
    });
    assert_eq!(held.shard.committed_seq(), before);
    cluster.network.partition(&address(0), &address(2));
    let j = doc_on(&c, at, i + 1);
    unacknowledged(2, j, "c", b_last);
    let b = deposed.shard.ship_log(before + 1, 1).unwrap()[0].clone();
    drop(deposed);

    let seen = Arc::new(Mutex::new(Vec::new()));
    let (looked, identity, pk) = (Arc::clone(&seen), c.identity(at), format!("doc-{i}"));
    let third_replica = Arc::clone(&held);
    cluster.network.wrap(&address(1), move |inner| -> Handler {
        Arc::new(move |request: Vec<u8>| {
            if let Some(ShardRequest::ShipReplica {
                shard, node, held, ..
            }) = shard_op(&request)
            {
                if shard == identity && node == third {
                    let r = &third_replica.shard;
                    let at_b = r.ship_log(b.seq, 1).ok().and_then(|l| l.into_iter().next());
                    // A get failing here fails the test: no file of an open Shard goes while
                    // a get reads it (M5), and `Cluster` stops its Nodes before their
                    // directories go (thoth-ng-6xc9.97, thoth-ng-6xc9.101).
                    let (pin, got) = (r.pin(), r.get(pk.as_bytes()));
                    let got = got.map(|g| g.is_some()).map_err(|e| e.to_string());
                    let m = pin.manifest();
                    let derived = m.derived_checkpoints.visibility_seq;
                    looked.lock().unwrap().push(Seen {
                        named: held,
                        holds_it: at_b.as_ref() == Some(&b),
                        derived: (m.segment_coverage(), derived, r.pk_directory_seq(), got),
                    });
                }
            }
            inner(request)
        })
    });
    cluster.stop(2);
    eventually("the next Primary Replica named", || {
        let catalog = cluster.same();
        catalog.collection(1, "articles").unwrap().shards[at].primary_term > s.primary_term
    });
    let catalog = cluster.same();
    let replaced = &catalog.collection(1, "articles").unwrap().shards[at];
    assert_eq!(replaced.primary_replica, Some(new));
    assert_eq!(replaced.in_sync, BTreeSet::from([new, third]));
    cluster.network.heal();
    let primary = replica_on(&cluster, new, &c, &s);
    eventually(
        "the third Replica holds the new one's log, committed",
        || {
            let end = primary.shard.durable_seq();
            end >= b_last
                && held.shard.committed_seq() == end
                && primary.shard.committed_seq() == end
        },
    );
    let seen = seen.lock().unwrap().clone();
    assert!(
        seen.iter().any(|s| s.holds_it),
        "it asked holding it: {seen:?}"
    );
    for s in &seen {
        assert!(!s.holds_it || s.named <= before, "{s:?}");
        let (segments, visibility, pk, got) = s.derived.clone();
        let consumed = segments.max(visibility).max(pk);
        let got = got.unwrap_or_else(|e| panic!("the get failed: {e}: {s:?}"));
        assert!(!s.holds_it || (consumed <= before && !got), "{s:?}");
    }

    cluster.start(2);
    let c = all_in_sync(&cluster);
    let back = replica_on(&cluster, old, &c, &s);
    let log = |r: &ShardHost| r.shard.ship_log(before + 1, u64::MAX).unwrap();
    eventually("each holds the new one's log, Seq for Seq", || {
        let end = primary.shard.durable_seq();
        [&held, &back]
            .iter()
            .all(|r| r.shard.committed_seq() == end)
    });
    assert_eq!(log(&held), log(&primary));
    assert_eq!(log(&back), log(&primary));
    // Each sent again past the deadline a loaded machine may take its commit beyond.
    let acknowledged = |k: u64, op: &str| {
        let mut answer = Value::Null;
        eventually(&format!("\"{op}\" acknowledged"), || {
            let (status, _, got) = put_as(&cluster.nodes[0].api, k, op);
            if status != StatusCode::OK {
                assert_eq!(status, StatusCode::GATEWAY_TIMEOUT, "{got}");
            }
            answer = got;
            status == StatusCode::OK
        });
        answer
    };
    for (k, op) in [(i, "b"), (j, "c")] {
        let (first, again) = (acknowledged(k, op), acknowledged(k, op));
        assert_eq!(first["seq"], again["seq"], "applied once");
        caught_up(&cluster, &c, k..k + 1);
    }
    let ops: Vec<_> = (log(&primary).into_iter())
        .filter_map(|r| match r.body {
            RecordBody::BatchStart(start) => Some(start.op_id),
            _ => None,
        })
        .filter(|op| op == b"b" || op == b"c")
        .collect();
    assert_eq!(ops, [b"b".to_vec(), b"c".to_vec()]);
}

/// CL4, CL6 (thoth-ng-6xc9.8): a Replica following a new Primary Replica keeps what it holds past
/// its committed Seq until an answer of that one shows where their logs part. So a write
/// acknowledged before the change, which it holds without having learnt of the commit, outlives
/// the loss of the new Primary Replica before the Replica reached it: named the Primary Replica
/// next, it holds the write. Cut back to its committed Seq as it followed, as before, it lost it.
#[test]
fn a_write_acknowledged_before_a_change_of_primary_replica_outlives_the_next_one_lost_before_it_was_reached(
) {
    fn timeouts(config: &mut Config) {
        failover(config);
        config.server.replica_lag_timeout = Duration::from_secs(60);
    }
    let mut cluster = Cluster::of(3, timeouts);
    // The Leader alone votes, so the Catalog changes with the two others stopped: Node 0 but
    // where a loaded machine's election had moved the lead before (thoth-ng-6xc9.113).
    let leader = one_voter(&cluster);
    created(&cluster.nodes[0], &replicated(3, 3));
    all_in_sync(&cluster);
    // A Shard led by a Node that does not lead, whichever: a loaded machine may have moved
    // Node 2's Primary Replicas before (thoth-ng-6xc9.98). The other such Node is `next`.
    let (lost, c, at) = led_elsewhere(&cluster);
    let next = 3 - lost - leader;
    let s = c.shards[at].clone();
    let [follower, first, old] = [leader, next, lost].map(|n| cluster.nodes[n].id());
    // The Replica on `next` named first, as the Leader hears no Indexing lag from its own,
    // and no Secondary Replica reaches a Primary Replica on either.
    unanswered(&cluster, leader, "IndexingLag");
    unanswered(&cluster, leader, "ShipReplica");
    unanswered(&cluster, next, "ShipReplica");
    // The Secondary Replicas hold the next write without learning of its commit: the lost
    // Node's answers that tell one past now are lost.
    let primary = replica_on(&cluster, old, &c, &s);
    let told = primary.shard.committed_seq();
    cluster
        .network
        .wrap(&cluster.nodes[lost].address(), move |inner| -> Handler {
            Arc::new(move |request: Vec<u8>| {
                let answer = inner(request);
                Box::pin(async move {
                    let answer = answer.await;
                    let read = ciborium::from_reader::<Result<ShardResponse, ApiError>, _>;
                    match read(&answer[..]) {
                        Ok(Ok(ShardResponse::ShipReplica { end, .. })) if end > told => Vec::new(),
                        _ => answer,
                    }
                })
            })
        });
    let i = doc_on(&c, at, 0);
    write(&cluster.nodes[0], i..i + 1);
    let end = primary.shard.committed_seq();
    let held = replica_on(&cluster, follower, &c, &s);
    assert!(held.shard.durable_seq() >= end && held.shard.committed_seq() < end);
    drop(primary);
    cluster.stop(lost);
    eventually("the Replica on `next` named", || {
        let catalog = cluster.same();
        catalog.collection(1, "articles").unwrap().shards[at].primary_replica == Some(first)
    });
    let following = ReplicaState {
        role: ReplicaRole::SecondaryReplica,
        primary_term: s.primary_term + 1,
        outside_commit: true,
    };
    eventually("Node 0's follows it", || held.shard.replica() == following);
    assert!(
        held.shard.durable_seq() >= end,
        "the acknowledged write kept"
    );
    cluster.stop(cluster.at(first));
    let leader = &cluster.nodes[0];
    eventually("Node 0's Replica named", || {
        let catalog = leader.coordinator.catalog();
        catalog.collection(1, "articles").unwrap().shards[at].primary_replica == Some(follower)
    });
    let pk = format!("doc-{i}");
    eventually("the write read", || {
        get(&leader.api, &pk).0 != StatusCode::SERVICE_UNAVAILABLE
    });
    let (status, _, got) = get(&leader.api, &pk);
    assert_eq!(status, StatusCode::OK, "{got}");
}

/// CL12, end to end: a Secondary Replica the Leader names the Primary Replica answers no get and
/// takes no write until the lease it last granted has run out, `server.replica_lease` and
/// `server.replica_lease_drift` past it, though the change naming it came well before. Each get
/// refused meanwhile, before the change and after it, is 503 `failover` (thoth-ng-6xc9.84).
#[test]
fn a_secondary_replica_named_the_primary_replica_takes_the_role_only_once_the_lease_it_granted_ran_out(
) {
    // 16 s, not 8: a loaded machine named the Replica 9.2 s after the cut, its lease out by
    // then (thoth-ng-6xc9.54), and 10.4 s, under 2 s before it ran out (thoth-ng-6xc9.113). A
    // test-only setting: the test checks the role waits for the lease, however long.
    const LONG_LEASE: Duration = Duration::from_secs(16);
    fn timeouts(config: &mut Config) {
        failover(config);
        config.server.replica_lease = LONG_LEASE;
    }
    let cluster = Cluster::of(3, timeouts);
    // The Node cut off never leads: a loaded machine's election had made it the Leader, and
    // the Replica named 8.6 to 12.8 s after the cut, against 3.1 to 4.1 s (thoth-ng-6xc9.113).
    one_voter(&cluster);
    created(&cluster.nodes[0], &replicated(3, 2));
    all_in_sync(&cluster);
    // Not Node 1's Shard alone: a loaded machine may have moved it before the cut.
    let (_, c, at) = led_elsewhere(&cluster);
    let s = c.shards[at].clone();
    let (old, named) = (s.primary_replica.unwrap(), s.secondary_replicas().next());
    let named = named.unwrap();
    let i = doc_on(&c, at, 0);
    write(&cluster.nodes[0], i..i + 1);
    caught_up(&cluster, &c, i..i + 1);
    let n = cluster.at(named);
    let held = replica(&cluster.nodes[n], &c, &s);
    // The Primary Replica cut off, which answers gets while the lease it holds of `named` does.
    let deposed = replica(&cluster.nodes[cluster.at(old)], &c, &s);
    let drift = cluster.nodes[n].coordinator.settings().replica_lease_drift;
    cut_off(&cluster, old);
    let cut = Instant::now();
    let mut named_at = None;
    let pk = format!("doc-{i}");
    let promoted_at = loop {
        if named_at.is_none() {
            let catalog = cluster.nodes[n].coordinator.catalog();
            let s = &catalog.collection(1, "articles").unwrap().shards[at];
            named_at = (s.primary_replica == Some(named)).then(|| cut.elapsed());
        }
        // Read before the get: the role may be taken between its refusal and a read after.
        let role = held.shard.replica().role;
        let (status, headers, got) = get(&cluster.nodes[n].api, &pk);
        if status == StatusCode::OK {
            break cut.elapsed();
        }
        assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE, "{got}");
        assert_eq!(got["error"]["code"], "failover", "{got}");
        assert_eq!(headers["retry-after"], "1");
        assert_ne!(role, ReplicaRole::PrimaryReplica, "{got}");
        assert!(cut.elapsed() < Duration::from_secs(60), "never answered");
        std::thread::sleep(Duration::from_millis(20));
    };
    let named_at = named_at.expect("named before it answers");
    // When that lease ran out, on the clock both Nodes read here, from the last heartbeat
    // before the cut, however late a loaded machine sent it (thoth-ng-6xc9.54).
    let silent = deposed.shard.silent_for(named.as_u128());
    let ran_out = (Instant::now() - silent).duration_since(cut);
    println!("named the Primary Replica {named_at:?} after the cut, the lease it granted out {ran_out:?}, answers gets {promoted_at:?}");
    assert!(
        promoted_at >= ran_out + drift,
        "{promoted_at:?}, the lease it granted out {ran_out:?}"
    );
    assert!(
        named_at + Duration::from_secs(2) < promoted_at,
        "{named_at:?}"
    );
    // A write to this Shard: `doc-{i + 1}` may be on another, which a loaded machine had failed
    // over too, its Replica named then waiting out its lease (thoth-ng-6xc9.113).
    let j = doc_on(&c, at, i + 1);
    write(&cluster.nodes[n], j..j + 1);
}

/// A Delete job under way when its Shard's Primary Replica's Node stops completes once: its
/// command reached the Secondary Replica with the log, which runs no job, and once named the
/// Primary Replica it resolves the job; the submit retried with its Op id names the same job,
/// deleting nothing more.
#[test]
fn a_delete_job_under_way_completes_once_across_a_change_of_primary_replica() {
    // The default `primary_replica_timeout`: at the least, 3 s, a loaded machine changed a
    // Primary Replica before the test made one, and the submit was refused (thoth-ng-6xc9.69).
    fn timeouts(config: &mut Config) {
        failover(config);
        config.server.primary_replica_timeout = Duration::from_secs(10);
    }
    // No visibility worker runs the job before the change of Primary Replica.
    fn stopped_workers(config: &mut Config) {
        timeouts(config);
        config.engine.visibility.interval = Duration::ZERO;
    }
    let mut cluster = Cluster::of(2, stopped_workers);
    created(&cluster.nodes[0], &replicated(2, 2));
    all_in_sync(&cluster);
    write(&cluster.nodes[0], 0..40);
    let path = format!("{COLLECTIONS}/articles/delete-jobs");
    let older = json!({ "filter": { "range": { "field": "year", "lt": 2010 } } }).to_string();
    let submit = |node: &Node| {
        let submitted = send(&node.api, "POST", &path, &[("Op-Id", "job")], &older);
        runtime().block_on(submitted)
    };
    let (status, _, job) = submit(&cluster.nodes[0]);
    assert_eq!(status, StatusCode::ACCEPTED, "{job}");
    let job = format!("{path}/{}", job["job_id"].as_str().unwrap());
    let state = |node: &Node| runtime().block_on(call(&node.api, "GET", &job, "")).1;
    assert_eq!(state(&cluster.nodes[0])["state"], "pending");
    cluster.stop(1);
    // The Node left runs its workers again.
    cluster.tune = timeouts;
    cluster.stop(0);
    cluster.start(0);
    let node = &cluster.nodes[0];
    eventually("the job completes", || state(node)["state"] == "completed");
    let done = state(node);
    assert_eq!(done["resolved"], 10, "{done}");
    let (status, _, again) = submit(node);
    assert_eq!(status, StatusCode::ACCEPTED, "{again}");
    assert_eq!(format!("{path}/{}", again["job_id"].as_str().unwrap()), job);
    assert_eq!(state(node), done);
    for i in 0..40 {
        // A get on the Shard led here waits for the stopped Node to leave its In-sync set.
        let pk = format!("doc-{i}");
        eventually(&pk, || {
            get(&node.api, &pk).0 != StatusCode::SERVICE_UNAVAILABLE
        });
        let (status, _, got) = get(&node.api, &pk);
        let gone = status == StatusCode::NOT_FOUND;
        assert!(gone == (i < 10), "{pk}: {got}");
        assert!(gone || status == StatusCode::OK, "{pk}: {got}");
    }
}

/// The directory of the Replica of Shard `s` of `c` on the Node at `at` of `cluster`.
fn shard_dir(cluster: &Cluster, at: usize, c: &Collection, s: &ShardRange) -> PathBuf {
    let collections = cluster.dirs[at].path().join("collections");
    (collections.join(c.id.to_string())).join(format!("shard-{}", s.shard_id))
}

/// The Shard of `c` at `at` as the Node at `node` of `cluster` reads it, once its Primary
/// term is past `primary_term`.
fn named_past(cluster: &Cluster, node: usize, at: usize, primary_term: u64) -> ShardRange {
    let read = || cluster.nodes[node].coordinator.catalog();
    let shard = || read().collection(1, "articles").unwrap().shards[at].clone();
    eventually("another Primary Replica named", || {
        shard().primary_term > primary_term
    });
    shard()
}

/// Ends [`FaultFs::hold`] as it goes, so that a test failing while a disk is held ends too:
/// its cluster's drop would wait on the writer held.
struct Released(Arc<FaultFs>);

impl Drop for Released {
    fn drop(&mut self) {
        self.0.release();
    }
}

/// CL4 (thoth-ng-6xc9.49): a Primary Replica whose writer stalls on a Node that is up, its disk
/// hung under a write, is replaced `server.primary_replica_timeout` after its last step by the
/// in-sync Replica, under the next Primary term, by one change its own Node makes and counts
/// with its cause; that Node stays in the cluster and routes writes to the new one. No
/// acknowledged write is lost. Its disk back, the stuck Replica follows the new Primary Replica as a Secondary
/// Replica, cuts back the write it took, never acknowledged, and enters the In-sync set again;
/// no change of Primary Replica follows.
#[test]
fn a_primary_replica_whose_writer_stalls_on_a_node_that_is_up_is_replaced_and_follows_once_it_answers(
) {
    // The default timeout: at 5 s, when a probe waited half of it, a loaded machine's writer,
    // slow but not stuck, outlasted the probe's 2.5 s and was replaced before the stall, while
    // the look and the change outlasted the 2.5 s left after it. A request deadline of 5 s, as
    // one of 2 s ran out on writes routed to the new Primary Replica (thoth-ng-6xc9.98).
    fn timeouts(config: &mut Config) {
        failover(config);
        config.server.primary_replica_timeout = Duration::from_secs(10);
        config.server.request_deadline = Duration::from_secs(5);
    }
    let cluster = Cluster::of(2, timeouts);
    created(&cluster.nodes[0], &replicated(2, 2));
    let c = all_in_sync(&cluster);
    write(&cluster.nodes[0], 0..20);
    caught_up(&cluster, &c, 0..20);
    let (c, at) = led_by(&cluster, 1);
    let s = c.shards[at].clone();
    let (old, new) = (cluster.nodes[1].id(), cluster.nodes[0].id());
    let timeout = cluster.nodes[1]
        .coordinator
        .settings()
        .primary_replica_timeout;
    let _released = Released(Arc::clone(&cluster.faults[1]));
    cluster.faults[1].hold(&shard_dir(&cluster, 1, &c, &s));
    let (i, api, stalled) = (
        doc_on(&c, at, 100),
        cluster.nodes[1].api.clone(),
        Instant::now(),
    );
    let first = std::thread::spawn(move || put_as(&api, i, "held"));
    let replaced = named_past(&cluster, 1, at, s.primary_term);
    let named_in = stalled.elapsed();
    println!("another Primary Replica named {named_in:?} after the writer stalled");
    // The timeout past the writer's last step and a look's period (1 s), but for a loaded
    // machine's slack: its look and change took 5.1 s past the stall's detection
    // (thoth-ng-6xc9.98, thoth-ng-6xc9.99).
    let (slack, seen) = (Duration::from_secs(5), timeout + Duration::from_secs(1));
    assert!(named_in < seen + slack, "{named_in:?}");
    assert_eq!(replaced.primary_replica, Some(new));
    assert_eq!(replaced.primary_term, s.primary_term + 1);
    assert_eq!(replaced.in_sync, BTreeSet::from([new]));
    assert_eq!(replaced.placement, s.placement);
    eventually("the change counted", || {
        primary_replica_changes(&c, "writer_stalled") == 1
    });
    assert_eq!(primary_replica_changes(&c, "node_down"), 0);
    assert!(cluster.same().nodes.contains_key(&old));
    // Writes are taken again, through the stuck Replica's Node too, each refused retryably
    // until then.
    let j = doc_on(&c, at, i + 1);
    loop {
        let (status, headers, answer) = put_as(&cluster.nodes[1].api, j, "after");
        if status == StatusCode::OK {
            break;
        }
        assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE, "{answer}");
        assert_eq!(headers["retry-after"], "1");
        assert!(stalled.elapsed() < seen + 2 * slack, "{answer}");
    }
    println!(
        "writes taken again {:?} after the writer stalled",
        stalled.elapsed()
    );
    let (status, _, late) = first.join().unwrap();
    assert_eq!(status, StatusCode::GATEWAY_TIMEOUT, "{late}");
    let on_shard = (0..20).filter(|k| c.shard_of(format!("doc-{k}").as_bytes()) == at);
    for k in on_shard {
        let (status, _, got) = get(&cluster.nodes[0].api, &format!("doc-{k}"));
        assert_eq!(status, StatusCode::OK, "doc-{k}: {got}");
    }
    // Its disk back, the stuck Replica follows the new Primary Replica and enters the set.
    cluster.faults[1].release();
    let c = all_in_sync(&cluster);
    let s = &c.shards[at];
    assert_eq!(s.primary_replica, Some(new));
    assert_eq!(s.primary_term, replaced.primary_term);
    // Sent again with its Op id while its outcome is unknown, as a client does: on a loaded
    // machine it outlasted the 5 s request deadline, waiting on the Replica just admitted
    // (thoth-ng-6xc9.113).
    let since = Instant::now();
    let (status, retried) = loop {
        let (status, _, answer) = put_as(&cluster.nodes[0].api, i, "held");
        if status != StatusCode::GATEWAY_TIMEOUT || since.elapsed() > Duration::from_secs(60) {
            break (status, answer);
        }
    };
    assert_eq!(status, StatusCode::OK, "{retried}");
    caught_up(&cluster, &c, 0..20);
    let back = replica_on(&cluster, old, &c, s);
    let primary = replica_on(&cluster, new, &c, s);
    assert_eq!(back.shard.durable_seq(), primary.shard.durable_seq());
    for pk in [format!("doc-{i}"), format!("doc-{j}")] {
        let got = primary.shard.get(pk.as_bytes()).unwrap();
        assert!(got.is_some(), "{pk}");
        eventually(&pk, || back.shard.get(pk.as_bytes()).unwrap() == got);
    }
    assert_eq!(primary_replica_changes(&c, "writer_stalled"), 1);
}

/// CL4 (thoth-ng-6xc9.49): a Primary Replica whose Shard fails on a Node that is up, its disk
/// failing under a write, is replaced by the in-sync Replica under the next Primary term, by
/// one change its own Node makes as it stops for the failed Shard, counted with its cause,
/// within `server.primary_replica_timeout` and before that Node is counted down. No
/// acknowledged write is lost. Restarted with its disk back, the Node holds a Secondary Replica
/// under the new Primary term, which enters the In-sync set.
#[test]
fn a_primary_replica_whose_shard_fails_on_a_node_that_is_up_is_replaced_and_follows_once_restarted()
{
    // The default timeout, not the least: its Node's change took 3.15 s on a loaded machine, and
    // the Leader counts that Node down no sooner (thoth-ng-6xc9.69).
    fn timeouts(config: &mut Config) {
        failover(config);
        config.server.primary_replica_timeout = Duration::from_secs(10);
    }
    let mut cluster = Cluster::of(2, timeouts);
    created(&cluster.nodes[0], &replicated(2, 2));
    let c = all_in_sync(&cluster);
    write(&cluster.nodes[0], 0..20);
    caught_up(&cluster, &c, 0..20);
    let (c, at) = led_by(&cluster, 1);
    let s = c.shards[at].clone();
    let (old, new) = (cluster.nodes[1].id(), cluster.nodes[0].id());
    let timeout = cluster.nodes[1]
        .coordinator
        .settings()
        .primary_replica_timeout;
    cluster.faults[1].fail_under(&shard_dir(&cluster, 1, &c, &s));
    let (i, failed) = (doc_on(&c, at, 100), Instant::now());
    let (status, _, answer) = put_as(&cluster.nodes[0].api, i, "failed");
    assert_ne!(status, StatusCode::OK, "{answer}");
    let replaced = named_past(&cluster, 0, at, s.primary_term);
    let named_in = failed.elapsed();
    println!("another Primary Replica named {named_in:?} after the Shard failed");
    assert!(named_in < timeout, "{named_in:?}");
    assert_eq!(
        cluster.nodes[1].coordinator.stopping(),
        Some(Stop::ShardFailed)
    );
    assert_eq!(replaced.primary_replica, Some(new));
    assert_eq!(replaced.primary_term, s.primary_term + 1);
    assert_eq!(replaced.in_sync, BTreeSet::from([new]));
    eventually("the change counted", || {
        primary_replica_changes(&c, "shard_failed") == 1
    });
    assert_eq!(primary_replica_changes(&c, "node_down"), 0);
    let j = doc_on(&c, at, i + 1);
    eventually("writes taken again", || {
        put_as(&cluster.nodes[0].api, j, "after").0 == StatusCode::OK
    });
    let on_shard = (0..20).filter(|k| c.shard_of(format!("doc-{k}").as_bytes()) == at);
    for k in on_shard {
        let (status, _, got) = get(&cluster.nodes[0].api, &format!("doc-{k}"));
        assert_eq!(status, StatusCode::OK, "doc-{k}: {got}");
    }
    // Restarted with its disk back, as its supervisor restarts a Node stopped so.
    cluster.stop(1);
    cluster.faults[1] = Arc::new(FaultFs::new(Arc::new(RealFs)));
    cluster.start(1);
    let c = all_in_sync(&cluster);
    let s = &c.shards[at];
    assert_eq!(s.primary_replica, Some(new));
    caught_up(&cluster, &c, 0..20);
    let back = replica_on(&cluster, old, &c, s);
    let primary = replica_on(&cluster, new, &c, s);
    assert_eq!(back.shard.durable_seq(), primary.shard.durable_seq());
    let pk = format!("doc-{j}");
    let got = primary.shard.get(pk.as_bytes()).unwrap();
    assert!(got.is_some(), "{pk}");
    eventually(&pk, || back.shard.get(pk.as_bytes()).unwrap() == got);
}

/// CL4 (thoth-ng-6xc9.49): a Primary Replica whose write waits on an in-sync Replica that does
/// not answer past `server.primary_replica_timeout`, then whose writes are refused for
/// `in_sync_below_min` as long again, keeps its place, though another member of its In-sync set
/// could take it: neither is its fault, and its writer answers.
#[test]
fn a_primary_replica_whose_writes_wait_on_its_in_sync_set_or_are_refused_below_min_in_sync_keeps_its_place(
) {
    // A timeout of 5 s, not the least, 3 s: a probe waits half of it, which a loaded machine's
    // writer, slow but answering, outlasted (thoth-ng-6xc9.98).
    fn timeouts(config: &mut Config) {
        failover(config);
        config.server.primary_replica_timeout = Duration::from_secs(5);
        config.server.replica_lag_timeout = Duration::from_secs(5);
        config.server.request_deadline = Duration::from_secs(16);
    }
    let cluster = Cluster::of(3, timeouts);
    let mut decl: Value = serde_json::from_str(&replicated(1, 3)).unwrap();
    decl["min_in_sync"] = json!(3);
    created(&cluster.nodes[0], &decl.to_string());
    let c = all_in_sync(&cluster);
    let s = c.shards[0].clone();
    let primary = s.primary_replica.unwrap();
    let p = cluster.at(primary);
    write(&cluster.nodes[p], 0..10);
    caught_up(&cluster, &c, 0..10);
    let leader = cluster.nodes[0].id();
    let silent = s.secondary_replicas().find(|n| *n != leader).unwrap();
    cut_off(&cluster, silent);
    let (api, started) = (&cluster.nodes[p].api, Instant::now());
    let (status, answer) = put(api, 10);
    assert_eq!(status, StatusCode::GATEWAY_TIMEOUT, "{answer}");
    // The removal is a Catalog change, which a loaded machine's Leader made past a deadline
    // (thoth-ng-6xc9.98): until then a write waits on the silent member still.
    let (mut status, mut refused) = put(api, 11);
    while status == StatusCode::GATEWAY_TIMEOUT && started.elapsed() < Duration::from_secs(120) {
        (status, refused) = put(api, 11);
    }
    assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE, "{refused}");
    assert_eq!(refused["error"]["code"], "in_sync_below_min", "{refused}");
    let timeout = cluster.nodes[p]
        .coordinator
        .settings()
        .primary_replica_timeout;
    assert!(started.elapsed() > 3 * timeout, "{:?}", started.elapsed());
    let now = cluster.nodes[p].coordinator.catalog();
    let led = &now.collection(1, "articles").unwrap().shards[0];
    assert_eq!(led.primary_replica, Some(primary));
    assert_eq!(led.in_sync.len(), 2);
    for cause in ["writer_stalled", "shard_failed", "node_down"] {
        assert_eq!(primary_replica_changes(&c, cause), 0, "{cause}");
    }
}

/// CL5 (thoth-ng-6xc9.52): an ask under another Primary term than its Primary Replica's, as from
/// a Secondary Replica following that Replica under a term it held before, is refused, naming
/// the Catalog version, and the Seq it names as held counts for nothing: the write it would let
/// commit is not acknowledged. The Secondary Replica's own ask, under the Primary term, is.
#[test]
fn an_ask_under_another_primary_term_is_refused_and_the_seq_it_names_commits_nothing() {
    fn timeouts(config: &mut Config) {
        config.server.replica_lag_timeout = Duration::from_secs(60);
    }
    let cluster = Cluster::of(2, timeouts);
    created(&cluster.nodes[0], &replicated(1, 2));
    let c = all_in_sync(&cluster);
    let s = c.shards[0].clone();
    let (primary, secondary) = (s.primary_replica.unwrap(), s.secondary_replicas().next());
    let (p, secondary) = (cluster.at(primary), secondary.unwrap());
    write(&cluster.nodes[p], 0..10);
    caught_up(&cluster, &c, 0..10);
    cut_off(&cluster, secondary);
    let api = cluster.nodes[p].api.clone();
    let held = std::thread::spawn(move || put(&api, 10));
    let replica = replica(&cluster.nodes[p], &c, &s);
    eventually("the write durable, not committed", || {
        replica.shard.durable_seq() > replica.shard.committed_seq()
    });
    let (end, term) = (
        replica.shard.durable_seq(),
        replica.shard.replica().primary_term,
    );
    let key = Some(blake3::hash(b"cluster-key-for-tests"));
    let transport = cluster.network.keyed(key).transport("test");
    let client = ShardClient::new(transport, &cluster.nodes[p].address());
    let ask = (end + 1, end, replica.shard.committed_seq());
    let asked = client.ship_replica(c.identity(0), secondary, ask, (Some(c.version), term + 1));
    let refused = runtime().block_on(asked);
    assert!(
        matches!(refused, Err(ApiError::Misrouted(_))),
        "{refused:?}"
    );
    std::thread::sleep(Duration::from_millis(100));
    assert!(replica.shard.committed_seq() < end, "counted for nothing");
    assert!(!held.is_finished());
    cluster.network.heal();
    let (status, answer) = held.join().unwrap();
    assert_eq!(status, StatusCode::OK, "{answer}");
}

// Searches on Secondary Replicas (clustering design section 9.4, thoth-ng-6xc9.4).

/// The shard ops each Node of `cluster` is sent from now on, by name, until it restarts.
fn ops(cluster: &Cluster) -> Vec<Arc<Mutex<Vec<String>>>> {
    let ops = |node: &Node| {
        let seen = Arc::new(Mutex::new(Vec::new()));
        let log = Arc::clone(&seen);
        cluster
            .network
            .wrap(&node.address(), move |inner| -> Handler {
                Arc::new(move |request: Vec<u8>| {
                    log.lock().unwrap().extend(call_name(&request));
                    inner(request)
                })
            });
        seen
    };
    cluster.nodes.iter().map(ops).collect()
}

/// How many clauses rounds of searches, `Search` and `SearchRandom` ops, `seen` holds; it holds
/// none from then on.
fn taken(seen: &Mutex<Vec<String>>) -> usize {
    let mut seen = seen.lock().unwrap();
    let searches = (seen.iter()).filter(|op| ["Search", "SearchRandom"].contains(&op.as_str()));
    let searches = searches.count();
    seen.clear();
    searches
}

/// `request`, a search of `articles` through `node`: its status and answer.
fn search(node: &Node, request: &Value) -> (StatusCode, Value) {
    let path = format!("{COLLECTIONS}/articles/search");
    runtime().block_on(call(&node.api, "POST", &path, &request.to_string()))
}

/// Waits until every Replica of `c` finds each document of `ids` its Shard holds, searched
/// through its own Node, which reads its own in-sync Replicas.
fn indexed(cluster: &Cluster, c: &Collection, ids: std::ops::Range<u64>) {
    for node in &cluster.nodes {
        // Each Replica itself first: its Node's search may be answered by another Replica.
        for r in node.coordinator.replicas(c.id) {
            eventually(&format!("{} indexes its Replica", node.id()), || {
                let (end, pin) = (r.shard.committed_seq(), r.shard.pin());
                let m = pin.manifest();
                m.segment_coverage() >= end && m.derived_checkpoints.visibility_seq >= end
            });
        }
        let held: BTreeSet<u64> = (node.coordinator.replicas(c.id).iter())
            .map(|r| r.identity.shard_id as u64)
            .collect();
        let of = |i: &u64| c.shard_of(format!("doc-{i}").as_bytes()) as u64 + 1;
        let want = ids.clone().filter(|i| held.contains(&of(i))).count();
        eventually(&format!("{} indexes its Replicas", node.id()), || {
            let (status, found) = search_every(node);
            let hits = found["hits"].as_array().into_iter().flatten();
            let ours = hits.filter(|h| held.contains(&h["shard"].as_u64().unwrap()));
            status == StatusCode::OK && ours.count() == want
        });
    }
}

/// The Collection `articles` of one Shard of two Replicas over the three Nodes of `cluster`, 20
/// documents written, held and indexed by both; where its Primary Replica, its Secondary
/// Replica and the Node holding neither are in `nodes`.
fn one_shard_of_two_replicas(cluster: &Cluster) -> (Collection, usize, usize, usize) {
    created(&cluster.nodes[0], &replicated(1, 2));
    let c = all_in_sync(cluster);
    write(&cluster.nodes[0], 0..20);
    caught_up(cluster, &c, 0..20);
    indexed(cluster, &c, 0..20);
    let s = &c.shards[0];
    let primary = cluster.at(s.primary_replica.unwrap());
    let secondary = cluster.at(s.secondary_replicas().next().unwrap());
    let neither = (0..3)
        .find(|at| ![primary, secondary].contains(at))
        .unwrap();
    (c, primary, secondary, neither)
}

/// The search of every document through `node` answers them all.
fn finds_all(node: &Node, n: usize, what: &str) {
    let (status, found) = search_every(node);
    assert_eq!(status, StatusCode::OK, "{what}: {found}");
    assert_eq!(
        found["hits"].as_array().unwrap().len(),
        n,
        "{what}: {found}"
    );
}

/// A search reads each Shard from any in-sync Replica (clustering design section 9.4): through a
/// Node holding an in-sync Secondary Replica, that one, not the Primary Replica; through a Node
/// holding none, each in-sync Replica in turn at random, where the lowest Node id of the
/// In-sync set took them all.
#[test]
fn a_search_reads_its_node_s_in_sync_secondary_replica_and_a_node_holding_none_spreads_them() {
    let cluster = Cluster::of(3, no_change);
    let (_, primary, secondary, neither) = one_shard_of_two_replicas(&cluster);
    let seen = ops(&cluster);
    for _ in 0..10 {
        finds_all(
            &cluster.nodes[secondary],
            20,
            "through the Secondary Replica's Node",
        );
    }
    let asked: Vec<usize> = seen.iter().map(|s| taken(s)).collect();
    assert_eq!(asked, [0, 0, 0], "a Search sent to another Node");
    for _ in 0..40 {
        finds_all(
            &cluster.nodes[neither],
            20,
            "through the Node holding neither",
        );
    }
    let (on_primary, on_secondary) = (taken(&seen[primary]), taken(&seen[secondary]));
    assert_eq!((on_primary + on_secondary, taken(&seen[neither])), (40, 0));
    assert!(
        on_primary > 0 && on_secondary > 0,
        "{on_primary} and {on_secondary}"
    );
}

/// A search whose Replica's Node is not reached, refuses it, as one whose Catalog no longer
/// lists it in the In-sync set does, or has stopped is answered by the Shard's other in-sync
/// Replica, at once, not 503, while the Catalog lists it in sync still: through a Node holding
/// neither, whose searches go to each Replica in turn.
#[test]
fn a_search_whose_replica_is_not_reached_or_refuses_it_is_answered_by_another_in_sync_replica() {
    let mut cluster = Cluster::of(3, no_change);
    let (c, primary, secondary, neither) = one_shard_of_two_replicas(&cluster);
    let ids: Vec<Uuid> = cluster.nodes.iter().map(Node::id).collect();
    // Answers each `Search` with a refusal while `refusing`, counting them.
    let (refusing, refused) = (
        Arc::new(AtomicBool::new(false)),
        Arc::new(AtomicUsize::new(0)),
    );
    let version = cluster.nodes[secondary].coordinator.catalog().version;
    let mut refusal = Vec::new();
    let misrouted = Err::<(), _>(ApiError::Misrouted(version));
    ciborium::into_writer(&misrouted, &mut refusal).unwrap();
    let (on, count) = (Arc::clone(&refusing), Arc::clone(&refused));
    cluster.network.wrap(
        &cluster.nodes[secondary].address(),
        move |inner| -> Handler {
            Arc::new(move |request: Vec<u8>| {
                if !on.load(Ordering::SeqCst) || call_name(&request).as_deref() != Some("Search") {
                    return inner(request);
                }
                count.fetch_add(1, Ordering::SeqCst);
                let refusal = refusal.clone();
                Box::pin(async move { refusal })
            })
        },
    );
    let seen = ops(&cluster);
    let deadline = Config::default().server.request_deadline;
    let searches = |cluster: &Cluster, what: &str| {
        for _ in 0..20 {
            let started = Instant::now();
            finds_all(&cluster.nodes[cluster.at(ids[neither])], 20, what);
            assert!(
                started.elapsed() < deadline,
                "{what}: {:?}",
                started.elapsed()
            );
        }
        let on_primary = taken(&seen[primary]);
        assert_eq!(on_primary, 20, "{what}");
    };
    // Not reached: the Node holding neither cannot reach the Secondary Replica's.
    let (neither_at, secondary_at) = (
        cluster.nodes[neither].address(),
        cluster.nodes[secondary].address(),
    );
    cluster.network.partition(&neither_at, &secondary_at);
    searches(&cluster, "not reached");
    assert_eq!(taken(&seen[secondary]), 0);
    cluster.network.heal();
    // Refused.
    refusing.store(true, Ordering::SeqCst);
    searches(&cluster, "refused");
    assert!(refused.load(Ordering::SeqCst) > 0, "never refused");
    refusing.store(false, Ordering::SeqCst);
    // Stopped: its handler, left on the network, answers it unavailable.
    taken(&seen[secondary]);
    cluster.stop(secondary);
    searches(&cluster, "stopped");
    assert!(
        taken(&seen[secondary]) > 0,
        "never sent to the stopped Node"
    );
    // None of it a Catalog change.
    let catalog = cluster.nodes[cluster.at(ids[neither])]
        .coordinator
        .catalog();
    let s = &catalog.collection(1, "articles").unwrap().shards[0];
    assert_eq!(s.in_sync, c.shards[0].in_sync);
}

/// A search of every document through `node`: its status, headers and answer.
fn search_every_with_headers(node: &Node) -> (StatusCode, axum::http::HeaderMap, Value) {
    let every = json!({ "filter": { "range": { "field": "year", "gte": 0 } }, "top_k": 100 });
    let path = format!("{COLLECTIONS}/articles/search");
    runtime().block_on(send(&node.api, "POST", &path, &[], &every.to_string()))
}

/// thoth-ng-6xc9.60: a Secondary Replica that no longer hears from its Primary Replica serves
/// searches while its Node's Catalog, current, lists it in sync: a member of the In-sync set of
/// the latest Catalog holds every acknowledged write (CL2, CL3). On an idle Shard, which removes
/// no one, it serves them past `server.replica_lag_timeout`, the set unchanged. Cut off from its
/// Primary Replica and from the Leader both, it may never hear of its removal from the set
/// (thoth-ng-6xc9.5), so it stops on its own: the timeout past an ask it sent before the cut,
/// at most a third of it past the last it heard of the Leader; so before its
/// Primary Replica, under a writer, has it removed and acknowledges a write without it, one past
/// what it holds (CL2). Its
/// Node's searches are answered by it until then and refused after, 503 with `Retry-After`,
/// naming the Shard and why each of its Replicas does not serve them (thoth-ng-6xc9.61). Reached
/// again, it serves them again. Its Node may lead: then a quorum's answers keep its Catalog
/// current, not a Leader's heartbeats.
#[test]
fn a_secondary_replica_out_of_touch_serves_searches_while_its_catalog_is_current_and_cut_off_from_the_leader_too_stops_before_its_removal(
) {
    let cluster = Cluster::of(3, no_change);
    let timeout = Config::default().server.replica_lag_timeout;
    let (c, primary, secondary, neither) = one_shard_of_two_replicas(&cluster);
    let ids: Vec<Uuid> = cluster.nodes.iter().map(Node::id).collect();
    let (placement, asks, seen) = (c.shards[0].placement.clone(), asks(&cluster), ops(&cluster));
    // Out of touch past the timeout, its Node hearing the Leader: it serves its Node's
    // searches, and another's.
    asks.gated.store(true, Ordering::SeqCst);
    let gated = Instant::now();
    let mut through_neither = 0;
    while gated.elapsed() < timeout + Duration::from_secs(1) {
        finds_all(
            &cluster.nodes[secondary],
            20,
            "out of touch, its Catalog current",
        );
        finds_all(
            &cluster.nodes[neither],
            20,
            "through the Node holding neither",
        );
        through_neither += 1;
        std::thread::sleep(Duration::from_millis(50));
    }
    for node in &cluster.nodes {
        assert_eq!(in_sync(node), placement, "no Catalog change");
    }
    let (on_primary, on_secondary) = (taken(&seen[primary]), taken(&seen[secondary]));
    assert_eq!(on_primary + on_secondary, through_neither);
    assert!(on_secondary > 0, "the Node holding neither never read it");
    // In touch again, under a writer through the Primary Replica's Node, each write's
    // acknowledgement timed.
    asks.gated.store(false, Ordering::SeqCst);
    let (writing, acked) = (
        Arc::new(AtomicBool::new(true)),
        Arc::new(Mutex::new(Vec::new())),
    );
    let writer = {
        let api = cluster.nodes[primary].api.clone();
        let (writing, acked) = (Arc::clone(&writing), Arc::clone(&acked));
        std::thread::spawn(move || {
            for i in 100.. {
                if !writing.load(Ordering::SeqCst) {
                    return;
                }
                // Sent again under its Op id while refused retryably, as a client does: on a
                // loaded machine a Node may take another to be lost for a moment.
                let answer = loop {
                    let (status, _, answer) = put_as(&api, i, &format!("w{i}"));
                    if status == StatusCode::OK {
                        break answer;
                    }
                    assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE, "{answer}");
                };
                let seq = answer["seq"].as_u64().unwrap();
                acked.lock().unwrap().push((Instant::now(), seq));
                std::thread::sleep(Duration::from_millis(50));
            }
        })
    };
    eventually("writes acknowledged", || acked.lock().unwrap().len() >= 10);
    let replica = replica_on(&cluster, ids[secondary], &c, &c.shards[0]);
    // In its set and holding every write acknowledged: on a loaded machine its first ask past
    // the gate came after the first write had waited the timeout on it, and it left the set
    // (thoth-ng-6xc9.47).
    all_in_sync(&cluster);
    let so_far = acked.lock().unwrap().last().unwrap().1;
    eventually("it holds every write acknowledged", || {
        replica.shard.durable_seq() >= so_far
    });
    // Cut off from both: a write waits on it until its removal, past the timeout; meanwhile it
    // serves its Node's searches for a while, then none.
    cut_off(&cluster, ids[secondary]);
    let cut = Instant::now();
    let mut searched = Vec::new();
    let without = loop {
        let started = Instant::now();
        let (status, headers, answer) = search_every_with_headers(&cluster.nodes[secondary]);
        searched.push((started, status, headers, answer));
        // A write acknowledged past what it held once acknowledged was so without it.
        let acked = acked.lock().unwrap();
        let holds = replica.shard.durable_seq();
        let past = acked.iter().filter(|(_, seq)| *seq > holds);
        let without = past.map(|(at, _)| *at).min();
        drop(acked);
        if let Some(without) = without.filter(|at| at.elapsed() > Duration::from_secs(2)) {
            break without;
        }
        assert!(
            cut.elapsed() < Duration::from_secs(60),
            "no write acknowledged without it"
        );
        std::thread::sleep(Duration::from_millis(20));
    };
    // One more, begun past that write: on a loaded machine the search before may have been
    // answered last only once it was 2 s old (thoth-ng-6xc9.98).
    let started = Instant::now();
    let (status, headers, answer) = search_every_with_headers(&cluster.nodes[secondary]);
    searched.push((started, status, headers, answer));
    writing.store(false, Ordering::SeqCst);
    writer.join().unwrap();
    drop(replica);
    // Every search it answered started before the timeout past the cut, and before the first
    // write acknowledged without it; then none was answered.
    let served = searched.iter().filter(|s| s.1 == StatusCode::OK);
    let last = (served.clone().map(|s| s.0).max()).expect("none answered after the cut");
    for (_, _, _, answer) in served {
        assert!(answer["hits"].as_array().unwrap().len() >= 20, "{answer}");
    }
    let (last, without) = (last - cut, without - cut);
    println!("its Node's searches answered until {last:?} past the cut, a write acknowledged without it {without:?} past it");
    assert!(
        last < without,
        "answered {last:?} past the cut, {without:?}"
    );
    assert!(last < timeout, "answered {last:?} past the cut");
    let refused: Vec<_> = searched.iter().filter(|s| s.0 > cut + last).collect();
    assert!(!refused.is_empty());
    for (_, status, headers, answer) in refused {
        assert_eq!(*status, StatusCode::SERVICE_UNAVAILABLE, "{answer}");
        assert_eq!(answer["error"]["code"], "shard_unavailable", "{answer}");
        assert_eq!(headers["retry-after"], "1");
        let message = answer["error"]["message"].as_str().unwrap();
        for named in [
            "Shard 1 of `articles`".to_owned(),
            format!("the Primary Replica on Node {}: not reached", ids[primary]),
            format!("a Secondary Replica on Node {}, this one: out of touch with its Primary Replica, its Node's Catalog not known current", ids[secondary]),
        ] {
            assert!(message.contains(&named), "{message}");
        }
    }
    // It never heard of its removal; reached again, it serves its Node's searches again.
    assert_eq!(in_sync(&cluster.nodes[secondary]), placement);
    let alone = BTreeSet::from([ids[primary]]);
    eventually("removed", || in_sync(&cluster.nodes[primary]) == alone);
    cluster.network.heal();
    all_in_sync(&cluster);
    taken(&seen[primary]);
    eventually("it serves its Node's searches again", || {
        let (status, _) = search_every(&cluster.nodes[secondary]);
        status == StatusCode::OK && taken(&seen[primary]) == 0
    });
}

/// thoth-ng-6xc9.60, clustering design section 2 (while a Shard has no Primary Replica, searches
/// go on, on any in-sync Replica): from the loss of a Primary Replica's Node, stopped or cut off,
/// through its change, searches through each other Node are answered whole, none refused, on the
/// default settings. Its Secondary Replica is out of touch with it from about
/// `server.replica_lag_timeout` after the loss to the change, at `primary_replica_timeout`:
/// its Node's Catalog, current, stands for that contact.
#[test]
fn searches_go_on_on_the_secondary_replica_from_the_loss_of_its_primary_replica_s_node_through_its_change(
) {
    let mut cluster = Cluster::of(3, no_change);
    // The Node lost never leads: a loaded machine's election had made it the Leader, and the
    // others' Catalogs were not current through the election that followed (thoth-ng-6xc9.113).
    let leader = one_voter(&cluster);
    created(&cluster.nodes[0], &replicated(3, 2));
    let c = all_in_sync(&cluster);
    write(&cluster.nodes[0], 0..30);
    caught_up(&cluster, &c, 0..30);
    indexed(&cluster, &c, 0..30);
    let ids: Vec<Uuid> = cluster.nodes.iter().map(Node::id).collect();
    let timeout = Config::default().server.replica_lag_timeout;
    // A Node that does not lead, holding a Primary Replica: stopped, then, back, cut off.
    for stopped in [true, false] {
        let c = cluster.same().collection(1, "articles").unwrap().clone();
        let holds = |at: &usize| c.shards.iter().any(|s| s.primary_replica == Some(ids[*at]));
        let lost = (0..3)
            .filter(|at| *at != leader)
            .find(holds)
            .expect("a Primary Replica on a Node that does not lead");
        let (c, at) = led_by(&cluster, lost);
        let s = c.shards[at].clone();
        let others: Vec<Uuid> = ids.iter().copied().filter(|id| *id != ids[lost]).collect();
        let since = Instant::now();
        match stopped {
            true => cluster.stop(lost),
            false => cut_off(&cluster, ids[lost]),
        }
        let changed = |cluster: &Cluster| {
            others.iter().all(|id| {
                let catalog = cluster.nodes[cluster.at(*id)].coordinator.catalog();
                let now = &catalog.collection(1, "articles").unwrap().shards[at];
                now.primary_term > s.primary_term
            })
        };
        let mut searches = 0;
        let mut search = |cluster: &Cluster| {
            for id in &others {
                let what = format!("{:?} after the loss, through {id}", since.elapsed());
                finds_all(&cluster.nodes[cluster.at(*id)], 30, &what);
                searches += 1;
            }
            std::thread::sleep(Duration::from_millis(20));
        };
        while !changed(&cluster) {
            search(&cluster);
            assert!(
                since.elapsed() < Duration::from_secs(60),
                "no change of Primary Replica"
            );
        }
        let took = since.elapsed();
        let changed = Instant::now();
        while changed.elapsed() < Duration::from_secs(2) {
            search(&cluster);
        }
        let on = match s.secondary_replicas().next() == Some(ids[leader]) {
            true => "the Leader's Node",
            false => "a follower's",
        };
        let how = if stopped { "stopped" } else { "cut off" };
        println!("{searches} searches answered, the Primary Replica's Node {how}, its Secondary Replica on {on}, the change {took:?} after");
        assert!(
            took > timeout + Duration::from_secs(1),
            "{took:?}: no window to cover"
        );
        match stopped {
            true => cluster.start(lost),
            false => cluster.network.heal(),
        }
        all_in_sync(&cluster);
    }
}

/// The Nodes `ids` holds that `token` names, by the position of the Shard each answered for
/// (`Token`, `route::replica_name`): none for a token that names none.
fn named(token: &Value, ids: &[Uuid]) -> Vec<Option<Uuid>> {
    let token = token.as_str().unwrap();
    let names = (56..token.len()).step_by(8);
    let name = |at: usize| u32::from_str_radix(&token[at..at + 8], 16).unwrap();
    let node = |name: u32| ids.iter().copied().find(|id| id.as_u128() as u32 == name);
    names.map(|at| node(name(at))).collect()
}

/// Pages of a search through each Node in turn, of a Collection of two Replicas of each Shard,
/// hold every hit once on unchanged data. Each page's token is read by whichever Node takes the
/// next, which reads each Shard from the Replica the token names, its own as well: so every
/// page ranks on the Replicas of the first (clustering design section 9.4, ADR-0018).
#[test]
fn pages_through_each_node_hold_every_hit_once_and_read_the_replicas_their_token_names() {
    let cluster = Cluster::of(3, no_change);
    created(&cluster.nodes[0], &replicated(3, 2));
    let c = all_in_sync(&cluster);
    write(&cluster.nodes[1], 0..60);
    caught_up(&cluster, &c, 0..60);
    indexed(&cluster, &c, 0..60);
    let ids: Vec<Uuid> = cluster.nodes.iter().map(Node::id).collect();
    let seen = ops(&cluster);
    let axis = [1.0, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0];
    for query in [
        json!({ "text": { "query": "search" } }),
        json!({ "filter": { "range": { "field": "year", "gte": 0 } } }),
        json!({ "vector": { "field": "embedding", "values": axis } }),
        json!({}),
    ] {
        let mut request = query.clone();
        (request["top_k"], request["page_size"]) = (json!(60), json!(7));
        let mut pks = BTreeSet::new();
        for page in 0.. {
            let through = page % 3;
            let names = request.get("pagination_token").map(|t| named(t, &ids));
            for s in &seen {
                taken(s);
            }
            let (status, found) = search(&cluster.nodes[through], &request);
            assert_eq!(status, StatusCode::OK, "{query} page {page}: {found}");
            for hit in found["hits"].as_array().unwrap() {
                let pk = hit["pk"].as_str().unwrap().to_owned();
                assert!(pks.insert(pk), "{query} page {page}: twice");
            }
            if let Some(names) = names {
                assert_eq!(names.len(), 3, "{query}");
                let want: BTreeSet<usize> = (names.iter())
                    .map(|n| cluster.at(n.expect("each Shard's Replica named")))
                    .filter(|at| *at != through)
                    .collect();
                let asked: BTreeSet<usize> = (0..3).filter(|at| taken(&seen[*at]) > 0).collect();
                assert_eq!(asked, want, "{query} page {page}");
            }
            match found.get("pagination_token") {
                Some(token) => request["pagination_token"] = token.clone(),
                None => break,
            }
        }
        assert_eq!(pks.len(), 60, "{query}");
    }
}

/// A page whose token names a Replica that has left the In-sync set since is read from another
/// in-sync Replica: a Node whose Catalog says so sends it nowhere else.
#[test]
fn a_page_whose_replica_left_the_in_sync_set_reads_another_in_sync_replica() {
    let cluster = Cluster::of(3, lag_timeout);
    let (_, primary, secondary, neither) = one_shard_of_two_replicas(&cluster);
    let every = json!({ "filter": { "range": { "field": "year", "gte": 0 } }, "top_k": 20, "page_size": 5 });
    let ids: Vec<Uuid> = cluster.nodes.iter().map(Node::id).collect();
    // A first page read on the Secondary Replica: a loaded machine's, its last ask caught up sent
    // over the 1 s lag timeout ago, its Node's Catalog not current within a third of it, had its
    // Node read the Primary Replica (thoth-ng-6xc9.113).
    let mut token = Value::Null;
    eventually("a first page read on the Secondary Replica", || {
        let (status, first) = search(&cluster.nodes[secondary], &every);
        assert_eq!(status, StatusCode::OK, "{first}");
        token = first["pagination_token"].clone();
        named(&token, &ids) == [Some(ids[secondary])]
    });
    // Its asks unanswered, it lags past the timeout on a write and leaves the set.
    let asks = asks(&cluster);
    asks.gated.store(true, Ordering::SeqCst);
    write(&cluster.nodes[primary], 20..21);
    let p = ids[primary];
    eventually("the Node holding neither applies the removal", || {
        in_sync(&cluster.nodes[neither]) == BTreeSet::from([p])
    });
    let seen = ops(&cluster);
    let mut next = every.clone();
    next["pagination_token"] = token;
    let (status, page) = search(&cluster.nodes[neither], &next);
    assert_eq!(status, StatusCode::OK, "{page}");
    assert_eq!(page["hits"].as_array().unwrap().len(), 5, "{page}");
    assert_eq!(named(&page["pagination_token"], &ids), [Some(p)]);
    assert_eq!((taken(&seen[primary]), taken(&seen[secondary])), (1, 0));
}

/// A search allowing partial results leaves a Shard out only when none of its in-sync Replicas
/// answers: one of them not reached, it reads the other; neither, it leaves the Shard out.
#[test]
fn a_partial_search_leaves_a_shard_out_only_when_none_of_its_in_sync_replicas_answers() {
    fn long_lag(config: &mut Config) {
        // So that no Replica cut off falls out of touch while the test searches.
        config.server.replica_lag_timeout = Duration::from_secs(60);
    }
    let cluster = Cluster::of(3, long_lag);
    created(&cluster.nodes[0], &replicated(2, 2));
    let c = all_in_sync(&cluster);
    write(&cluster.nodes[0], 0..40);
    caught_up(&cluster, &c, 0..40);
    indexed(&cluster, &c, 0..40);
    // A Shard the Node `x` holds no Replica of, read on the two others; `x` holds the other.
    let ids: Vec<Uuid> = cluster.nodes.iter().map(Node::id).collect();
    let (s, x) = (c.shards.iter())
        .find_map(|s| {
            (0..3)
                .find(|at| !s.placement.contains(&ids[*at]))
                .map(|x| (s, x))
        })
        .unwrap();
    let held = (c.shards.iter()).filter(|s| s.placement.contains(&ids[x]));
    assert_eq!(held.count(), 1, "{c:?}");
    let others: Vec<usize> = (0..3).filter(|at| *at != x).collect();
    let partial = json!({ "filter": { "range": { "field": "year", "gte": 0 } }, "top_k": 100,
        "allow_partial": true });
    let address = |at: usize| cluster.nodes[at].address();
    // Each of the two not reached in turn.
    for cut in &others {
        cluster.network.partition(&address(x), &address(*cut));
        for _ in 0..20 {
            let (status, found) = search(&cluster.nodes[x], &partial);
            assert_eq!(status, StatusCode::OK, "{found}");
            assert_eq!(found["partial"], false, "{found}");
            let whole = json!({ "shards_answered": 2, "shards_total": 2 });
            assert_eq!(found["coverage"], whole, "{found}");
            assert_eq!(found["hits"].as_array().unwrap().len(), 40, "{found}");
        }
        cluster.network.heal();
    }
    cluster.network.partition(&address(x), &address(others[0]));
    cluster.network.partition(&address(x), &address(others[1]));
    let (status, found) = search(&cluster.nodes[x], &partial);
    assert_eq!(status, StatusCode::OK, "{found}");
    assert_eq!(found["partial"], true, "{found}");
    assert_eq!(
        found["coverage"],
        json!({ "shards_answered": 1, "shards_total": 2 })
    );
    let left_out = found["hits"].as_array().unwrap().iter();
    assert!(left_out
        .map(|h| &h["shard"])
        .all(|shard| *shard != s.shard_id));
}

// A Replica lost after the clauses round (clustering design section 9.4, thoth-ng-6xc9.42).

/// No Replica cut off falls out of touch while the test searches, and a Codebook of four lists
/// is trained once the Shards hold 16 vectors, so a vector search of several Shards reranks.
fn coded(config: &mut Config) {
    config.server.replica_lag_timeout = Duration::from_secs(60);
    let v = &mut config.engine.vector;
    (v.ivf_list_count, v.max_ivf_lists, v.nprobe) = (4, 4, 4);
    v.training_sample_vectors = 16;
}

/// The search rounds `seen` holds, in order; it holds none from then on.
fn rounds(seen: &Mutex<Vec<String>>) -> Vec<String> {
    let rounds = ["Search", "SearchRandom", "Rerank", "Rescore", "Fetch"];
    let seen = std::mem::take(&mut *seen.lock().unwrap());
    (seen.into_iter())
        .filter(|op| rounds.contains(&op.as_str()))
        .collect()
}

/// A search through a Node holding no Replica of a Shard, whose Replica's Node is cut off from
/// every other Node as the round `op` reaches it, after it answered the clauses round: the
/// search reads the Shard again on its other in-sync Replica, from the clauses round, and
/// answers every Shard within nine tenths of the request deadline, its page ranked as one read
/// there from the start, as its token, naming that Replica, reads it; with `allow_partial`
/// too. Both Replicas lost so, the Shard is left out of a partial search, and a search without
/// the flag answers 503.
fn a_shard_whose_replica_is_lost_at(op: &'static str, request: Value) {
    let cluster = Cluster::of(3, coded);
    let mut decl: Value = serde_json::from_str(&replicated(2, 2)).unwrap();
    decl["fields"]["tokens"] =
        json!({ "multi_vector": { "dims": 2, "metric": "inner_product", "max_vectors": 2 } });
    created(&cluster.nodes[0], &decl.to_string());
    let c = all_in_sync(&cluster);
    let documents: Vec<Value> = (0..40)
        .map(|i| {
            let mut document = batch_article(i);
            document["vectors"]["tokens"] = json!([[1.0, i as f64 / 8.0], [(i % 3) as f64, 1.0]]);
            document
        })
        .collect();
    let path = format!("{COLLECTIONS}/articles/documents");
    let body = json!({ "documents": documents }).to_string();
    let (status, written) = runtime().block_on(call(&cluster.nodes[0].api, "POST", &path, &body));
    assert_eq!(status, StatusCode::OK, "{written}");
    caught_up(&cluster, &c, 0..40);
    indexed(&cluster, &c, 0..40);
    eventually("every Replica's Segments coded", || {
        let catalog = cluster.same();
        let c = catalog.collection(1, "articles").unwrap();
        let Some(version) = c.codebooks.values().next().map(|named| named.version) else {
            return false;
        };
        let mut replicas = (cluster.nodes.iter()).flat_map(|n| n.coordinator.replicas(c.id));
        replicas.all(|r| {
            let view = r.shard.search_view();
            let m = view.manifest();
            (m.segments.iter()).all(|segment| {
                let coded = |i| m.codebook_of(i).is_some_and(|cb| cb.version == version);
                segment.indexes.iter().any(coded)
            })
        })
    });
    // The Shard `at` the Node `x` holds no Replica of, read on the two others; `x` holds the
    // other Shard, read there.
    let ids: Vec<Uuid> = cluster.nodes.iter().map(Node::id).collect();
    let (at, x) = (0..2)
        .find_map(|at| {
            let x = (0..3).find(|x| !c.shards[at].placement.contains(&ids[*x]));
            x.map(|x| (at, x))
        })
        .unwrap();
    let held = (c.shards.iter()).filter(|s| s.placement.contains(&ids[x]));
    assert_eq!(held.count(), 1, "{c:?}");
    let shard = json!(c.shards[at].shard_id);
    // Each Node holding the Shard cuts itself off as `op` reaches it while `lose` counts more
    // to lose, its answer lost.
    let (lose, cut) = (
        Arc::new(AtomicUsize::new(0)),
        Arc::new(Mutex::new(Vec::new())),
    );
    for holder in (0..3).filter(|n| *n != x) {
        let (lose, cut, network) = (lose.clone(), cut.clone(), cluster.network.clone());
        let address = cluster.nodes[holder].address();
        let others: Vec<String> = (cluster.nodes.iter())
            .map(Node::address)
            .filter(|a| *a != address)
            .collect();
        cluster
            .network
            .wrap(&address.clone(), move |inner| -> Handler {
                Arc::new(move |request: Vec<u8>| {
                    let take = |n: usize| n.checked_sub(1);
                    let lost = call_name(&request).as_deref() == Some(op)
                        && (lose.try_update(Ordering::SeqCst, Ordering::SeqCst, take)).is_ok();
                    if !lost {
                        return inner(request);
                    }
                    for other in &others {
                        network.partition(&address, other);
                    }
                    cut.lock().unwrap().push(holder);
                    Box::pin(async { Vec::new() })
                })
            });
    }
    let seen = ops(&cluster);
    let nine_tenths = Config::default().server.request_deadline * 9 / 10;
    let through = |request: &Value| {
        let started = Instant::now();
        let answer = search(&cluster.nodes[x], request);
        cluster.network.heal();
        assert!(started.elapsed() < nine_tenths, "{:?}", started.elapsed());
        answer
    };
    let of_shard = |found: &Value| {
        let hits = found["hits"].as_array().unwrap().iter();
        hits.filter(|h| h["shard"] == shard).count()
    };
    let mut partial = request.clone();
    partial["allow_partial"] = json!(true);
    for request in [&request, &partial] {
        // Both Replicas in the In-sync set: on a loaded machine the Replica lost was the only
        // one the Catalog listed, the other taken out for lag, and the search answered 503
        // (thoth-ng-6xc9.113).
        all_in_sync(&cluster);
        seen.iter().for_each(|s| drop(rounds(s)));
        lose.store(1, Ordering::SeqCst);
        let (status, found) = through(request);
        assert_eq!(status, StatusCode::OK, "{request}: {found}");
        let hits = found["hits"].as_array().unwrap();
        assert_eq!(hits.len(), 30, "{request}: {found}");
        assert!(of_shard(&found) > 0, "{request}: {found}");
        if request["allow_partial"] == true {
            assert_eq!(found["partial"], false, "{found}");
            let whole = json!({ "shards_answered": 2, "shards_total": 2 });
            assert_eq!(found["coverage"], whole, "{found}");
        }
        // Every round of the Shard read again on the other Replica, from its clauses round.
        let lost = std::mem::take(&mut *cut.lock().unwrap());
        let &[lost] = &lost[..] else {
            panic!("{lost:?}")
        };
        let other = (0..3).find(|n| ![x, lost].contains(n)).unwrap();
        assert_eq!(rounds(&seen[lost]), ["Search", op], "{request}");
        assert_eq!(rounds(&seen[other])[..2], ["Search", op], "{request}");
        let token = found["pagination_token"].as_str().unwrap();
        assert_eq!(named(&json!(token), &ids)[at], Some(ids[other]), "{token}");
        // Ranked as the page that read it there from the start: the same request at position
        // 0 of the token, which reads the Replicas it names.
        let mut from_start = request.clone();
        from_start["pagination_token"] = json!(format!("{}00000000{}", &token[..16], &token[24..]));
        let (status, first) = through(&from_start);
        assert_eq!(status, StatusCode::OK, "{first}");
        assert_eq!(first["hits"], found["hits"], "{request}");
        let (on_lost, on_other) = (taken(&seen[lost]), rounds(&seen[other]));
        let catalog = cluster.nodes[x].coordinator.catalog();
        let now = &catalog.collection(1, "articles").unwrap().shards[at];
        assert_eq!(
            on_lost, 0,
            "{request}: the other read {on_other:?}; the Shard {now:?}"
        );
        assert_eq!(first["pagination_token"], found["pagination_token"]);
    }
    // Neither Replica answers the round: the Shard left out, or 503.
    lose.store(2, Ordering::SeqCst);
    let (status, found) = through(&partial);
    assert_eq!(status, StatusCode::OK, "{found}");
    assert_eq!(found["partial"], true, "{found}");
    let coverage = json!({ "shards_answered": 1, "shards_total": 2 });
    assert_eq!(found["coverage"], coverage, "{found}");
    assert_eq!(of_shard(&found), 0, "{found}");
    lose.store(2, Ordering::SeqCst);
    let (status, failed) = through(&request);
    assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE, "{failed}");
    assert_eq!(failed["error"]["code"], "shard_unavailable", "{failed}");
    assert_eq!(cut.lock().unwrap().len(), 4);
}

/// [`a_shard_whose_replica_is_lost_at`] the rerank of a vector search of two Shards.
#[test]
fn a_shard_whose_replica_is_lost_at_the_rerank_is_read_again_on_another_in_sync_replica() {
    let near =
        json!({ "field": "embedding", "values": [0.5, -1.0, 0.25, 2.0, 0.0, 1.5, -0.125, 7.0] });
    a_shard_whose_replica_is_lost_at(
        "Rerank",
        json!({ "vector": near, "top_k": 40, "page_size": 30 }),
    );
}

/// [`a_shard_whose_replica_is_lost_at`] the rescore of a text search's window by MaxSim.
#[test]
fn a_shard_whose_replica_is_lost_at_the_rescore_is_read_again_on_another_in_sync_replica() {
    let rescore = json!({ "field": "tokens", "query_vectors": [[1.0, 0.5]], "window": 40 });
    a_shard_whose_replica_is_lost_at(
        "Rescore",
        json!({ "text": { "query": "search" }, "rescore": rescore, "top_k": 40, "page_size": 30 }),
    );
}

/// [`a_shard_whose_replica_is_lost_at`] the fetch of a text search's page.
#[test]
fn a_shard_whose_replica_is_lost_at_the_fetch_is_read_again_on_another_in_sync_replica() {
    a_shard_whose_replica_is_lost_at(
        "Fetch",
        json!({ "text": { "query": "search" }, "top_k": 40, "page_size": 30 }),
    );
}

// Searches within a Replica's freshness target (clustering design section 9.4, thoth-ng-6xc9.18).

/// The `search.freshness_target` of the tests of a Secondary Replica's Indexing lag...
const TARGET: Duration = Duration::from_secs(3);
/// ...and its `search.freshness_resume`.
const RESUME: Duration = Duration::from_secs(1);

fn freshness(config: &mut Config) {
    let search = &mut config.engine.search;
    (search.freshness_target, search.freshness_resume) = (TARGET, RESUME);
}

/// The Indexing lag series of the Replica of Shard `at` of `c` on `node` as `role`, as a scrape
/// of `node` sets it.
fn indexing_lag(node: &Node, c: &Collection, at: usize, role: &str) -> f64 {
    let scraped = call_as(&node.admin, None, "GET", "/metrics", &[], "");
    assert_eq!(runtime().block_on(scraped).0, StatusCode::OK);
    let (id, shard) = (c.id.to_string(), c.identity(at).label());
    let labels = [
        ("collection", id.as_str()),
        ("shard", &shard),
        ("role", role),
    ];
    let snapshot = global_telemetry().snapshot();
    snapshot
        .gauge(REPLICA_INDEXING_LAG_SECONDS, &labels)
        .unwrap()
}

/// A Secondary Replica whose Node builds its Segments too slowly serves no search once its
/// Indexing lag passes `search.freshness_target`, while every Catalog lists it in sync still:
/// its own Node's searches go to the Primary Replica from then on, and so do those a Node
/// holding neither sends it, which it refuses. Back below `search.freshness_resume`, it serves
/// them again. Its Indexing lag is reported by its role, as the Primary Replica's is.
#[test]
fn a_secondary_replica_past_its_freshness_target_serves_no_search_until_back_under_its_resume() {
    let cluster = Cluster::of(3, freshness);
    let (c, primary, secondary, neither) = one_shard_of_two_replicas(&cluster);
    let held = replica(&cluster.nodes[secondary], &c, &c.shards[0]);
    let seen = ops(&cluster);
    // Its first build may have outlasted the target on a loaded machine.
    eventually("it reads its own Replica", || {
        finds_all(&cluster.nodes[secondary], 20, "within its target");
        taken(&seen[primary]) == 0
    });
    held.hold_builds(true);
    let written = Instant::now();
    write(&cluster.nodes[primary], 20..30);
    eventually("the Primary Replica indexes the writes", || {
        let (status, found) = search_every(&cluster.nodes[primary]);
        status == StatusCode::OK && found["hits"].as_array().unwrap().len() == 30
    });
    taken(&seen[primary]);
    loop {
        let (status, found) = search_every(&cluster.nodes[secondary]);
        assert_eq!(status, StatusCode::OK, "{found}");
        let hits = found["hits"].as_array().unwrap().len();
        if taken(&seen[primary]) > 0 {
            assert_eq!(hits, 30, "read on the Primary Replica: {found}");
            break;
        }
        assert_eq!(
            hits, 20,
            "read on its own Replica, which indexed none since"
        );
        let took = written.elapsed();
        assert!(took < TARGET + Duration::from_secs(5), "{took:?}");
        std::thread::sleep(Duration::from_millis(20));
    }
    // Its lag runs from its own commit of the writes, after they were sent.
    let took = written.elapsed();
    assert!(took >= TARGET, "{took:?}");
    let lag = indexing_lag(&cluster.nodes[secondary], &c, 0, "secondary");
    assert!(lag > TARGET.as_secs_f64(), "{lag}");
    // The Primary Replica's own, its builds not held, is back under the target once they end,
    // which a loaded machine may take past it (thoth-ng-6xc9.53).
    eventually(
        "the Primary Replica's Indexing lag under its target",
        || indexing_lag(&cluster.nodes[primary], &c, 0, "primary") < TARGET.as_secs_f64(),
    );
    taken(&seen[secondary]);
    for _ in 0..10 {
        finds_all(&cluster.nodes[secondary], 30, "past its target");
    }
    for _ in 0..20 {
        finds_all(
            &cluster.nodes[neither],
            30,
            "through the Node holding neither",
        );
    }
    assert_eq!(
        taken(&seen[primary]),
        30,
        "every search read the Primary Replica"
    );
    assert!(
        taken(&seen[secondary]) > 0,
        "never sent to the Secondary Replica"
    );
    for node in &cluster.nodes {
        assert_eq!(in_sync(node), c.shards[0].placement, "no Catalog change");
    }
    held.hold_builds(false);
    eventually("it serves its Node's searches again", || {
        finds_all(&cluster.nodes[secondary], 30, "back under its resume");
        taken(&seen[primary]) == 0
    });
    let lag = indexing_lag(&cluster.nodes[secondary], &c, 0, "secondary");
    assert!(lag < RESUME.as_secs_f64(), "{lag}");
}

/// With no Replica of a Shard within `search.freshness_target` answering its searches, as while
/// its Primary Replica is lost, the in-sync Replica with the least Indexing lag answers them,
/// whichever Node takes them, rather than the Shard being left out: three Replicas over four
/// Nodes, the Primary Replica refusing every clauses round and both Secondary Replicas past
/// their target, one further behind; the less lagging lost at the fetch, the other. Once the
/// Primary Replica answers again, it reads it.
#[test]
fn with_no_replica_within_its_freshness_target_answering_the_least_lagging_one_answers() {
    let cluster = Cluster::of(4, freshness);
    created(&cluster.nodes[0], &replicated(1, 3));
    let c = all_in_sync(&cluster);
    write(&cluster.nodes[0], 0..20);
    caught_up(&cluster, &c, 0..20);
    indexed(&cluster, &c, 0..20);
    let s = &c.shards[0];
    let primary = cluster.at(s.primary_replica.unwrap());
    let behind: Vec<usize> = s.secondary_replicas().map(|n| cluster.at(n)).collect();
    let (less, more) = (behind[0], behind[1]);
    let neither = (0..4)
        .find(|at| !s.placement.contains(&cluster.nodes[*at].id()))
        .unwrap();
    let host = |at: usize| replica(&cluster.nodes[at], &c, s);
    // `more` indexes none of the next writes, `less` 20..25 and none after.
    host(more).hold_builds(true);
    write(&cluster.nodes[primary], 20..25);
    // Its own Node's search may read another Replica: asked of the Replica itself.
    let end = host(primary).shard.committed_seq();
    eventually("`less` indexes 20..25", || {
        let pin = host(less).shard.pin();
        let m = pin.manifest();
        m.segment_coverage() >= end && m.derived_checkpoints.visibility_seq >= end
    });
    host(less).hold_builds(true);
    // So that `more` is the further behind by a second at least.
    std::thread::sleep(Duration::from_secs(1));
    write(&cluster.nodes[primary], 25..30);
    eventually("both Secondary Replicas pass their target", || {
        host(less).shard.indexing_lag().1 && host(more).shard.indexing_lag().1
    });
    // A loaded machine's Primary Replica may not have indexed 25..30 by the time it is read
    // (thoth-ng-6xc9.98).
    let end = host(primary).shard.committed_seq();
    eventually("the Primary Replica indexes 25..30", || {
        let pin = host(primary).shard.pin();
        let m = pin.manifest();
        m.segment_coverage() >= end && m.derived_checkpoints.visibility_seq >= end
    });
    // The Primary Replica refuses every clauses round while `lost`.
    let lost = Arc::new(AtomicBool::new(true));
    let mut refusal = Vec::new();
    ciborium::into_writer(&Err::<(), _>(ApiError::ShardUnavailable), &mut refusal).unwrap();
    let on = Arc::clone(&lost);
    cluster
        .network
        .wrap(&cluster.nodes[primary].address(), move |inner| -> Handler {
            Arc::new(move |request: Vec<u8>| {
                if !on.load(Ordering::SeqCst) || call_name(&request).as_deref() != Some("Search") {
                    return inner(request);
                }
                let refusal = refusal.clone();
                Box::pin(async move { refusal })
            })
        });
    for through in [neither, less, more] {
        for _ in 0..5 {
            finds_all(&cluster.nodes[through], 25, "read on the least lagging");
        }
    }
    let partial = json!({ "filter": { "range": { "field": "year", "gte": 0 } }, "top_k": 100,
        "allow_partial": true });
    let (status, found) = search(&cluster.nodes[neither], &partial);
    assert_eq!(status, StatusCode::OK, "{found}");
    assert_eq!(found["partial"], false, "{found}");
    assert_eq!(found["hits"].as_array().unwrap().len(), 25, "{found}");
    // `less` refusing its next fetch unavailable, the search reads the Shard again on `more`,
    // not on `less` once more (thoth-ng-6xc9.42).
    let fetches = Arc::new(AtomicUsize::new(1));
    let unanswered = Arc::clone(&fetches);
    cluster
        .network
        .wrap(&cluster.nodes[less].address(), move |inner| -> Handler {
            Arc::new(move |request: Vec<u8>| {
                let take = |n: usize| n.checked_sub(1);
                let refused = call_name(&request).as_deref() == Some("Fetch")
                    && (unanswered.try_update(Ordering::SeqCst, Ordering::SeqCst, take)).is_ok();
                if !refused {
                    return inner(request);
                }
                let mut refusal = Vec::new();
                let unavailable = Err::<(), _>(ApiError::ShardUnavailable);
                ciborium::into_writer(&unavailable, &mut refusal).unwrap();
                Box::pin(async move { refusal })
            })
        });
    finds_all(&cluster.nodes[neither], 20, "`less` lost at the fetch");
    assert_eq!(fetches.load(Ordering::SeqCst), 0);
    lost.store(false, Ordering::SeqCst);
    for _ in 0..10 {
        finds_all(&cluster.nodes[neither], 30, "read on the Primary Replica");
    }
}

/// Write latency with one Replica and with two, one write at a time through the Primary
/// Replica's Node: `cargo test -p thoth-server --test replicas -- --ignored --nocapture`.
#[test]
#[ignore = "a measurement, not a check"]
fn write_latency_with_one_and_two_replicas() {
    for replicas in [1, 2] {
        let cluster = Cluster::of(2, no_change);
        created(&cluster.nodes[0], &replicated(1, replicas));
        let c = all_in_sync(&cluster);
        let api = &cluster.nodes[cluster.at(c.shards[0].primary_replica.unwrap())].api;
        let mut took: Vec<Duration> = (0..120)
            .map(|i| {
                let started = Instant::now();
                assert_eq!(put(api, i).0, StatusCode::OK);
                started.elapsed()
            })
            .skip(20)
            .collect();
        took.sort();
        let at = |q: f64| took[((took.len() - 1) as f64 * q) as usize];
        let mean = took.iter().sum::<Duration>() / took.len() as u32;
        eprintln!(
            "replicas {replicas}: mean {mean:?}, p50 {:?}, p90 {:?}, p99 {:?}",
            at(0.5),
            at(0.9),
            at(0.99)
        );
    }
}

// Adding a Replica to a Shard that holds documents (clustering design section 9.1,
// thoth-ng-6xc9.19).

/// Asks `node` to add a Replica of the first Shard of `c` on Node `on`: the answer.
fn add(node: &Node, c: &Collection, on: Uuid) -> (StatusCode, Value) {
    let shard = c.shards[0].shard_id;
    let path = format!("/cluster/collections/{}/shards/{shard}/replicas", c.id);
    let body = json!({ "node": on }).to_string();
    again_while_unheld(|| runtime().block_on(call(&node.admin, "POST", &path, &body)))
}

/// Cancels Move `move_id` through `node` (`DELETE /cluster/moves/{id}`), which answers once
/// its source holds the abort, or, on a loaded machine, 503 once nine tenths of the request
/// deadline pass first, the Move abandoned all the same (thoth-ng-6xc9.98). Sent again while
/// the Leader changes under it; one committed unknown to it leaves no Move to cancel again.
fn cancel(node: &Node, move_id: u64, what: &str) {
    let listed = cancel_unless_ended(node, move_id, what);
    assert!(listed, "{what}: the Catalog lists no Move {move_id}");
}

/// [`cancel`], save that the Move may have ended before the cancel: whether the Catalog still
/// listed it.
fn cancel_unless_ended(node: &Node, move_id: u64, what: &str) -> bool {
    let path = format!("/cluster/moves/{move_id}");
    let (start, mut unknown) = (Instant::now(), false);
    loop {
        let (status, answer) = runtime().block_on(call(&node.admin, "DELETE", &path, ""));
        let message = answer["error"]["message"].as_str().unwrap_or_default();
        if message.ends_with(&format!("lists no Move {move_id}")) {
            return false;
        }
        let late = status == StatusCode::SERVICE_UNAVAILABLE
            && message.contains(&format!("Move {move_id} is abandoned"));
        let electing = message == "no Leader is known" || message.contains("on leader change");
        if electing && start.elapsed() < Duration::from_secs(60) {
            unknown |= message.contains("on leader change");
            std::thread::sleep(Duration::from_millis(50));
            continue;
        }
        let gone = unknown && status == StatusCode::NOT_FOUND;
        assert!(status == StatusCode::OK || late || gone, "{what}: {answer}");
        return true;
    }
}

/// `call`'s answer, the call made again while it answers that the Move it started is not held
/// by its source yet, as its message asks: on a loaded machine the source's reconcile may
/// outlast nine tenths of the request deadline (thoth-ng-6xc9.98). Made again too while no
/// Leader is known, as during an election a loaded machine sets off: nothing was proposed; and
/// while its change was discarded by one, or not committed in time, its outcome unknown
/// (thoth-ng-6xc9.113).
fn again_while_unheld(mut call: impl FnMut() -> (StatusCode, Value)) -> (StatusCode, Value) {
    let start = Instant::now();
    loop {
        let (status, answer) = call();
        let message = answer["error"]["message"].as_str().unwrap_or_default();
        // An add listed already is returned, a Move answered by its caller ([`move_to`]):
        // asking again after an unknown outcome is safe.
        let again = message.contains("the same call, made again, returns once it does")
            || message == "no Leader is known"
            || message.contains("has to forward request to: None, None")
            || outcome_unknown(message);
        if !again || start.elapsed() > Duration::from_secs(120) {
            return (status, answer);
        }
        std::thread::sleep(Duration::from_millis(50));
    }
}

/// Whether a Catalog change refused with `message` may have been made all the same: discarded
/// by a change of Leader, or not committed in time.
fn outcome_unknown(message: &str) -> bool {
    message.contains("discarded on leader change")
        || message.contains("no Leader committed the change in time")
}

/// The Node of `cluster` holding no Replica of `s`.
fn outside(cluster: &Cluster, s: &ShardRange) -> Uuid {
    let mut ids = cluster.nodes.iter().map(Node::id);
    ids.find(|n| !s.placement.contains(n)).unwrap()
}

/// How long a Move or an add may take, at most. 300 s, not 120: on a loaded machine a Move's
/// copy took 54 to 75 s for 13 to 52 files of 2 to 12 KB, two at a time, each synced with its
/// directory (3 to 11 s a file, the syncs queued behind the other test processes'), and its
/// catch-up began 107 to 164 s past its start (thoth-ng-6xc9.113).
const MOVE_WAIT: Duration = Duration::from_secs(300);

/// Waits until every Node reads the first Shard of `articles` with `node` in its In-sync set
/// and no Move listed; returns the Collection.
fn added(cluster: &Cluster, node: Uuid) -> Collection {
    let start = Instant::now();
    loop {
        let catalog = cluster.same();
        let c = catalog.collection(1, "articles").unwrap();
        let s = &c.shards[0];
        if s.in_sync.contains(&node) && s.moving.is_none() {
            if start.elapsed() > Duration::from_secs(60) {
                println!("added after {:?}", start.elapsed());
            }
            return c.clone();
        }
        assert!(start.elapsed() < MOVE_WAIT, "{s:#?}");
        std::thread::sleep(Duration::from_millis(20));
    }
}

/// A write a [`Client`] had acknowledged: a put of `doc-{i}` or its delete, its Op id and its
/// answer.
#[derive(Clone, Debug)]
struct Done {
    delete: bool,
    i: u64,
    op_id: String,
    answer: Value,
}

/// A put of `doc-{i}`, or its delete, through `api` under Op id `op_id`: its status and answer.
fn send_write(api: &Router, (delete, i): (bool, u64), op_id: &str) -> (StatusCode, Value) {
    let (method, body) = match delete {
        true => ("DELETE", String::new()),
        false => ("PUT", article(i).to_string()),
    };
    let path = document(&format!("doc-{i}"));
    let headers = [("Op-Id", op_id)];
    let (status, _, answer) = runtime().block_on(send(api, method, &path, &headers, &body));
    (status, answer)
}

/// A client writing to `articles` through one Node's API while it runs, one write after the
/// other, each under an Op id of its own and sent again with it until acknowledged: puts of
/// `doc-{i}` from `from` on, every third write the delete of the document put before. It stops
/// between two writes, so no write it sent is left unacknowledged.
struct Client {
    running: Arc<AtomicBool>,
    done: Arc<Mutex<Vec<Done>>>,
    /// The refusals of the write it sends now, and the last one's status and answer.
    refused: Arc<Mutex<(usize, String)>>,
    thread: std::thread::JoinHandle<()>,
}

impl Client {
    fn start(api: &Router, from: u64) -> Self {
        let running = Arc::new(AtomicBool::new(true));
        let done: Arc<Mutex<Vec<Done>>> = Arc::default();
        let refused: Arc<Mutex<(usize, String)>> = Arc::default();
        let (api, go, log) = (api.clone(), Arc::clone(&running), Arc::clone(&done));
        let why = Arc::clone(&refused);
        let thread = std::thread::spawn(move || {
            for n in 0.. {
                if !go.load(Ordering::SeqCst) {
                    return;
                }
                let (delete, i) = match n % 3 {
                    2 => (true, from + n - 1),
                    _ => (false, from + n),
                };
                let op_id = format!("client-{from}-{n}");
                let answer = loop {
                    let (status, answer) = send_write(&api, (delete, i), &op_id);
                    if status == StatusCode::OK {
                        break answer;
                    }
                    let mut why = why.lock().unwrap();
                    *why = (why.0 + 1, format!("{status}: {answer}"));
                    drop(why);
                    std::thread::sleep(Duration::from_millis(50));
                };
                *why.lock().unwrap() = (0, String::new());
                let done = Done {
                    delete,
                    i,
                    op_id,
                    answer,
                };
                log.lock().unwrap().push(done);
                std::thread::sleep(Duration::from_millis(10));
            }
        });
        Self {
            running,
            done,
            refused,
            thread,
        }
    }

    /// Waits until it has acknowledged `n` writes more than it had, for up to two minutes: on a
    /// loaded machine a Replica slowed leaves its set for lag and enters it again, each write
    /// waiting on it meanwhile, and ten writes ran past a minute in a Move's test
    /// (thoth-ng-6xc9.98). Ran out, it names the refusals of the write it sends.
    fn wrote(&self, n: usize) {
        let (from, start) = (self.done.lock().unwrap().len(), Instant::now());
        while self.done.lock().unwrap().len() < from + n {
            let (times, last) = self.refused.lock().unwrap().clone();
            assert!(
                start.elapsed() < Duration::from_secs(120),
                "the client writes: its write refused {times} times, last {last}"
            );
            std::thread::sleep(Duration::from_millis(20));
        }
    }

    /// Stops it: the writes it had acknowledged.
    fn stop(self) -> Vec<Done> {
        self.running.store(false, Ordering::SeqCst);
        self.thread.join().unwrap();
        let done = self.done.lock().unwrap().clone();
        done
    }
}

/// Checks that `replica` holds the log of `primary`, committed, and as it does each document
/// `done` wrote: each put there unless deleted after.
fn holds_done(primary: &ShardHost, replica: &ShardHost, done: &[Done]) {
    eventually(
        "the added Replica holds the Primary Replica's log, committed",
        || {
            let end = primary.shard.durable_seq();
            primary.shard.committed_seq() == end && replica.shard.committed_seq() == end
        },
    );
    let deleted: BTreeSet<u64> = (done.iter().filter(|d| d.delete)).map(|d| d.i).collect();
    for d in done.iter().filter(|d| !d.delete) {
        let pk = format!("doc-{}", d.i);
        let got = primary.shard.get(pk.as_bytes()).unwrap();
        assert_eq!(got.is_some(), !deleted.contains(&d.i), "{pk}");
        // The committed Seq moves before the PK directory records the group (L6).
        eventually(&pk, || replica.shard.get(pk.as_bytes()).unwrap() == got);
    }
}

/// Packs sealed at the default `log.seal_age`, not every tenth of a second, for a Move's tests:
/// a Move copies its Shard file by file, and a loaded machine took 70 s over the 90 Packs a
/// client writing for a minute had sealed, past the minutes the tests wait (thoth-ng-6xc9.113).
fn sealed_at_default(config: &mut Config) {
    config.engine.log.seal_age = EngineConfig::default().log.seal_age;
}

/// CL2, CL6: a Replica added to a Shard holding documents, Packed and in its log, under a
/// client writing and deleting, is copied, catches up and enters the In-sync set, which ends
/// its Move, holding every acknowledged write; once it is the Shard's last Replica up, named the
/// Primary Replica, each acknowledged write sent again with its Op id is answered as at first,
/// and each document reads as written or deleted.
#[test]
fn a_replica_added_under_a_client_writing_enters_the_in_sync_set_holding_every_acknowledged_write_its_op_ids_and_deletes(
) {
    // No failover: a loaded machine's writer, slow under the client, outlasted half the
    // default timeout and its Replica was replaced, ending the add (thoth-ng-6xc9.98). The
    // other two Nodes stop as for SIGTERM below, naming another Primary Replica themselves.
    // The default `server.replica_lag_timeout`, as in the raised test: under a loaded machine
    // 1 s lapsed the admission of the Replica catching up under the client again and again
    // (thoth-ng-6xc9.113).
    fn timeouts(config: &mut Config) {
        lease(config);
        no_failover(config);
        sealed_at_default(config);
    }
    let mut cluster = Cluster::of(3, timeouts);
    // Node 0 alone votes, so the Catalog changes once the other two stop; it holds no Replica
    // until one is added there.
    let body = json!({ "voter_count": 1 }).to_string();
    let set = call(
        &cluster.nodes[0].admin,
        "PUT",
        "/cluster/voter-count",
        &body,
    );
    let (status, answer) = runtime().block_on(set);
    assert_eq!(status, StatusCode::OK, "{answer}");
    eventually("Node 0 alone votes", || {
        let catalog = cluster.same();
        let voters = catalog.nodes.iter().filter(|(_, n)| n.voter);
        voters.map(|(id, _)| *id).collect::<Vec<_>>() == [cluster.nodes[0].id()]
    });
    let drain = format!("/cluster/nodes/{}/drain", cluster.nodes[0].id());
    for draining in [true, false] {
        if !draining {
            created(&cluster.nodes[0], &replicated(1, 2));
        }
        let body = json!({ "draining": draining }).to_string();
        let drained = runtime().block_on(call(&cluster.nodes[0].admin, "POST", &drain, &body));
        assert_eq!(drained.0, StatusCode::OK, "{}", drained.1);
    }
    let c = all_in_sync(&cluster);
    let s = c.shards[0].clone();
    let d = cluster.nodes[0].id();
    assert!(!s.placement.contains(&d));
    // Documents Packed, then more in the log, some deleted.
    let p = replica_on(&cluster, s.primary_replica.unwrap(), &c, &s);
    let before = Client::start(&cluster.nodes[0].api, 0);
    before.wrote(30);
    let mut done = before.stop();
    eventually("the Shard seals its log into Packs", || {
        !p.shard.packs().is_empty()
    });
    let client = Client::start(&cluster.nodes[0].api, 1000);
    client.wrote(5);
    let (status, answer) = add(&cluster.nodes[1], &c, d);
    assert_eq!(status, StatusCode::OK, "{answer}");
    let listed = &answer["collections"][0]["shards"][0];
    let placed = listed["placement"].as_array().unwrap();
    assert!(placed.contains(&json!(d)), "{listed}");
    let c = added(&cluster, d);
    assert_eq!(c.shards[0].placement.len(), 3);
    assert_eq!(c.shards[0].primary_term, s.primary_term);
    client.wrote(5);
    done.extend(client.stop());
    let held = replica_on(&cluster, d, &c, &s);
    holds_done(&p, &held, &done);
    // Its Primary Replica holds a pin for each Secondary Replica, and none for the Move.
    let holders: BTreeSet<String> = c.shards[0]
        .secondary_replicas()
        .map(replica_holder)
        .collect();
    eventually("the Move's pin is released", || pinned(&p) == holders);
    drop((p, held));

    // The other two Nodes stop: the added Replica is named the Primary Replica.
    for at in [2, 1] {
        cluster.nodes[at].coordinator.stop(Stop::Terminated);
        cluster.stop(at);
    }
    eventually("the added Replica is the Primary Replica", || {
        let catalog = cluster.nodes[0].coordinator.catalog();
        catalog.collection(1, "articles").unwrap().shards[0].primary_replica == Some(d)
    });
    let api = &cluster.nodes[0].api;
    for w in &done {
        let again = loop {
            let (status, again) = send_write(api, (w.delete, w.i), &w.op_id);
            if status != StatusCode::SERVICE_UNAVAILABLE {
                break (status, again);
            }
            std::thread::sleep(Duration::from_millis(50));
        };
        assert_eq!(again, (StatusCode::OK, w.answer.clone()), "{w:?}");
    }
    let deleted: BTreeSet<u64> = (done.iter().filter(|d| d.delete)).map(|d| d.i).collect();
    for w in done.iter().filter(|d| !d.delete) {
        // Gets wait for the stopped Secondary Replica to leave the In-sync set (CL12).
        let (status, got) = loop {
            let (status, _, got) = get(api, &format!("doc-{}", w.i));
            if status != StatusCode::SERVICE_UNAVAILABLE {
                break (status, got);
            }
            std::thread::sleep(Duration::from_millis(50));
        };
        match deleted.contains(&w.i) {
            true => assert_eq!(status, StatusCode::NOT_FOUND, "{w:?}: {got}"),
            false => assert_eq!(status, StatusCode::OK, "{w:?}: {got}"),
        }
    }
}

/// `server.raise_cluster_level: manual`.
fn manual_level(config: &mut Config) {
    config.server.raise_cluster_level = RaiseClusterLevel::Manual;
}

#[test]
fn an_added_replica_is_refused_changing_nothing_on_a_node_out_of_the_cluster_draining_or_placed_of_one_replica_or_below_level_0_0_4(
) {
    let cluster = Cluster::of(3, no_change);
    created(&cluster.nodes[0], &replicated(1, 2));
    let mut one = articles(1);
    one["name"] = json!("notes");
    created(&cluster.nodes[0], &one.to_string());
    let c = all_in_sync(&cluster);
    let notes = cluster.same().collection(1, "notes").unwrap().clone();
    let s = &c.shards[0];
    let (d, secondary) = (outside(&cluster, s), s.secondary_replicas().next().unwrap());
    let refuses = |c: &Collection, on: Uuid, (status, code, why): (StatusCode, &str, &str)| {
        let before = cluster.same();
        let (answered, refusal) = add(&cluster.nodes[1], c, on);
        assert_eq!(answered, status, "{refusal}");
        assert_eq!(refusal["error"]["code"], code, "{refusal}");
        let message = refusal["error"]["message"].as_str().unwrap();
        assert!(message.contains(why), "{message}");
        assert_eq!(cluster.same(), before);
    };
    let conflict = |why| (StatusCode::CONFLICT, "move_refused", why);
    let lost = Uuid::from_u128(9);
    refuses(&c, lost, (StatusCode::NOT_FOUND, "not_found", "no Node"));
    refuses(&c, secondary, conflict("holds a Replica"));
    refuses(&notes, d, conflict("`replicas` 1"));
    let drain = format!("/cluster/nodes/{d}/drain");
    let body = json!({ "draining": true }).to_string();
    let drained = again_while_unheld(|| {
        runtime().block_on(call(&cluster.nodes[0].admin, "POST", &drain, &body))
    });
    assert_eq!(drained.0, StatusCode::OK, "{}", drained.1);
    refuses(&c, d, conflict("draining"));

    // Below 0.0.4: 409 `level_refused`, nothing proposed.
    let cluster = Cluster::of(2, manual_level);
    created(&cluster.nodes[0], &articles(1).to_string());
    let before = cluster.same();
    let c = before.collection(1, "articles").unwrap();
    let on = outside(&cluster, &c.shards[0]);
    let (status, refusal) = add(&cluster.nodes[1], c, on);
    assert_eq!(status, StatusCode::CONFLICT, "{refusal}");
    assert_eq!(refusal["error"]["code"], "level_refused", "{refusal}");
    assert_eq!(cluster.same(), before);
}

/// How long an added Replica may make no progress before the Leader abandons it, in the tests
/// of its abandonment (`server.move_stall_timeout`): its copy, under a loaded machine, may go
/// 2 s without progress.
const STALL: Duration = Duration::from_secs(5);

/// [`STALL`], [`no_failover`], and a request deadline of 2 seconds.
fn stall(config: &mut Config) {
    config.server.move_stall_timeout = STALL;
    no_failover(config);
    short_deadline(config);
}

/// A `server.primary_replica_timeout` of 60 s: a Node restarted, or a writer slowed by a loaded
/// machine, keeps its Primary Replica, which stays the add's source (a change of it during the
/// copy is not covered).
fn no_failover(config: &mut Config) {
    config.server.primary_replica_timeout = Duration::from_secs(60);
}

/// What a Node drops of the calls one other Node makes to it, from [`dropped`] on: its
/// heartbeats while `heartbeats`, its Secondary Replicas' asks while `asks`.
#[derive(Default)]
struct Dropped {
    heartbeats: AtomicBool,
    asks: AtomicBool,
}

/// The calls the Node of id `from` makes to the Node of id `to`, dropped as the answer says.
fn dropped(cluster: &Cluster, to: Uuid, from: Uuid) -> Arc<Dropped> {
    let dropped = Arc::new(Dropped::default());
    let gates = Arc::clone(&dropped);
    let address = cluster.nodes[cluster.at(to)].address();
    cluster.network.wrap(&address, move |inner| -> Handler {
        let gates = Arc::clone(&gates);
        Arc::new(move |request: Vec<u8>| {
            let gate = match shard_op(&request) {
                Some(ShardRequest::Heartbeat { node, .. }) if node == from => &gates.heartbeats,
                Some(ShardRequest::ShipReplica { node, .. }) if node == from => &gates.asks,
                _ => return inner(request),
            };
            match gate.load(Ordering::SeqCst) {
                true => Box::pin(async { Vec::new() }),
                false => inner(request),
            }
        })
    });
    dropped
}

/// The first Shard of `articles` as every Node reads it.
fn first(cluster: &Cluster) -> ShardRange {
    cluster.same().collection(1, "articles").unwrap().shards[0].clone()
}

/// Waits until the first Shard of `articles` lists no Move, as every Node reads it, and checks
/// that it is `s` again, and that nothing of the Replica added on Node `d` is left: its copy
/// there, and the Move's pin on `p`, the Primary Replica; then that a write is acknowledged.
fn nothing_added(cluster: &Cluster, (s, d, p): (&ShardRange, Uuid, &ShardHost), what: &str) {
    eventually(what, || first(cluster).moving.is_none());
    let now = first(cluster);
    assert_eq!(
        (&now.placement, &now.in_sync, now.primary_term),
        (&s.placement, &s.in_sync, s.primary_term),
        "{what}"
    );
    let holders: BTreeSet<String> = s.secondary_replicas().map(replica_holder).collect();
    eventually(what, || pinned(p) == holders);
    let (at, id) = (cluster.at(d), Uuid::from_u128(p.identity.collection_id));
    let files = cluster.dirs[at]
        .path()
        .join("collections")
        .join(id.to_string());
    eventually(what, || {
        cluster.nodes[at].coordinator.replicas(id).is_empty() && !files.exists()
    });
    write(&cluster.nodes[0], 50..60);
}

/// An added Replica catching up is listed, the Placement saying why it waits, and kept past
/// the stall timeout while it follows its Primary Replica, each answer its progress; once its
/// asks go unanswered, the Leader abandons it; added again, an operator cancels it. Either way
/// nothing of it is left, the Shard as before, and the writes, which waited on it as it was
/// being admitted to the In-sync set, wait on it no more.
#[test]
fn an_added_replica_catching_up_is_listed_kept_while_it_follows_then_abandoned_without_progress_or_by_an_operator_leaving_nothing(
) {
    let mut cluster = Cluster::of(3, stall);
    created(&cluster.nodes[0], &replicated(1, 2));
    let c = all_in_sync(&cluster);
    write(&cluster.nodes[0], 0..20);
    caught_up(&cluster, &c, 0..20);
    let s = c.shards[0].clone();
    let (primary, d) = (s.primary_replica.unwrap(), outside(&cluster, &s));
    let p = replica_on(&cluster, primary, &c, &s);
    let gates = dropped(&cluster, primary, d);
    // Granting its Primary Replica no lease, it is not admitted to the In-sync set.
    gates.heartbeats.store(true, Ordering::SeqCst);
    // Added until its copy is recorded: on a loaded machine the copy may go STALL without
    // progress, and the Leader abandons it first (thoth-ng-6xc9.98).
    let added_to_catch_up = |cluster: &Cluster| loop {
        let (status, answer) = add(&cluster.nodes[0], &c, d);
        assert_eq!(status, StatusCode::OK, "{answer}");
        let mut m = first(cluster).moving;
        eventually("the copy is recorded or abandoned", || {
            m = first(cluster).moving;
            m.as_ref().is_none_or(|m| m.step == MoveStep::CatchUp)
        });
        if m.is_some() {
            return answer;
        }
    };
    let answer = added_to_catch_up(&cluster);
    let listed = &answer["collections"][0]["shards"][0]["moving"];
    assert_eq!(listed["adds"], true, "{listed}");
    assert_eq!(listed["source"], json!(primary), "{listed}");
    assert_eq!(listed["destination"], json!(d), "{listed}");
    let move_id = listed["id"].as_u64().unwrap();
    let held = replica_on(&cluster, d, &c, &s);
    assert_eq!(held.shard.replica().role, ReplicaRole::SecondaryReplica);
    write(&cluster.nodes[0], 20..30);
    std::thread::sleep(STALL * 3);
    write(&cluster.nodes[0], 30..40);
    eventually("it follows", || {
        let now = first(&cluster);
        let listed = now.moving.as_ref().is_some_and(|m| m.id == move_id);
        assert!(listed, "the add is abandoned while it follows: {now:?}");
        held.shard.durable_seq() == p.shard.durable_seq()
    });
    let m = first(&cluster).moving.unwrap();
    assert_eq!((m.id, m.step), (move_id, MoveStep::CatchUp));
    let shard = &placement(&cluster.nodes[1])["collections"][0]["shards"][0];
    let why = shard["moving"]["waiting"].as_str().unwrap();
    assert!(
        why.starts_with("it catches up as a Secondary Replica"),
        "{shard}"
    );
    assert_eq!(shard["catching_up"], json!([d]), "{shard}");
    let secondaries = shard["secondary_replicas"].as_array().unwrap();
    assert!(secondaries.contains(&json!(d)), "{shard}");
    let mut holders: BTreeSet<String> = s.secondary_replicas().map(replica_holder).collect();
    holders.extend([replica_holder(d), format!("move-{move_id}")]);
    assert_eq!(pinned(&p), holders);
    drop(held);

    // Its asks unanswered, it makes no progress: abandoned.
    gates.asks.store(true, Ordering::SeqCst);
    nothing_added(&cluster, (&s, d, &p), "abandoned for no progress");

    // Added again, and cancelled at its catch-up. Added again while the Move ended before the
    // cancel came: on a loaded machine the Leader had abandoned it first (thoth-ng-6xc9.113).
    // Closing the asks gate would not hold it: without progress it is abandoned after STALL.
    gates.asks.store(false, Ordering::SeqCst);
    for attempt in 1.. {
        let answer = added_to_catch_up(&cluster);
        let move_id = answer["collections"][0]["shards"][0]["moving"]["id"].as_u64();
        if cancel_unless_ended(&cluster.nodes[2], move_id.unwrap(), "cancelled") {
            break;
        }
        assert!(attempt < 5, "each add ended before its cancel");
        nothing_added(&cluster, (&s, d, &p), "ended before its cancel");
    }
    nothing_added(&cluster, (&s, d, &p), "cancelled");
    drop(p);
    let at = cluster.at(d);
    while !cluster.nodes.is_empty() {
        cluster.stop(0);
    }
    nothing_left(cluster.dirs[at].path(), c.id, 1, "after the add");
}

/// A Replica added to the first Shard of `articles` on Node D, the Node holding its Primary
/// Replica (`source`) or D cut at the `nth` `point` from the add's call on; then that Node
/// restarts on what the cut left. A client writes to the Shard through the third Node all
/// along. Whatever the step, the add ends with D in the In-sync set holding every write
/// acknowledged, the Move's pin released: made again when the cut left it uncommitted, as an
/// operator does, and every other step resumed from the Catalog's record of it.
fn add_cut_then_restart(source: bool, (point, nth): (&str, u64)) {
    let what = format!(
        "{} cut at {point} #{nth}",
        ["D", "the source"][source as usize]
    );
    let mut cluster = Cluster::of(3, no_failover);
    created(&cluster.nodes[0], &replicated(1, 2));
    let c = all_in_sync(&cluster);
    write(&cluster.nodes[0], 0..20);
    caught_up(&cluster, &c, 0..20);
    let s = c.shards[0].clone();
    let (primary, d) = (s.primary_replica.unwrap(), outside(&cluster, &s));
    let via = cluster.at(s.secondary_replicas().next().unwrap());
    let at = cluster.at([d, primary][source as usize]);
    let client = Client::start(&cluster.nodes[via].api, 1000);
    client.wrote(3);
    let fault = Arc::clone(&cluster.faults[at]);
    fault.arm_crash_point_at(point, fault.crash_point_hits(point) + nth);
    // Not answered when the cut leaves the add uncommitted, or its source not holding it.
    let _ = add(&cluster.nodes[via], &c, d);
    eventually(&what, || fault.crashed());
    cluster.cut(at);
    if !first(&cluster).placement.contains(&d) {
        let (status, answer) = add(&cluster.nodes[via], &c, d);
        assert_eq!(status, StatusCode::OK, "{what}: {answer}");
    }
    let c = added(&cluster, d);
    client.wrote(3);
    let done = client.stop();
    let s = &c.shards[0];
    let p = replica_on(&cluster, s.primary_replica.unwrap(), &c, s);
    let held = replica_on(&cluster, d, &c, s);
    holds_done(&p, &held, &done);
    let holders: BTreeSet<String> = s.secondary_replicas().map(replica_holder).collect();
    eventually(&what, || pinned(&p) == holders);
}

#[test]
fn an_added_replica_cut_at_each_step_on_its_source_is_resumed_once_the_source_restarts() {
    // The add's Raft log write; its pin taken, the call unanswered; the copy's record; the
    // admission to the In-sync set.
    for (point, nth) in [
        ("catalog.synced", 1),
        ("move.pinned", 1),
        ("catalog.synced", 2),
        ("catalog.synced", 3),
    ] {
        add_cut_then_restart(true, (point, nth));
    }
}

#[test]
fn an_added_replica_cut_at_each_step_on_its_destination_is_resumed_once_it_restarts() {
    // The add's Raft log write; the copy's last step; the copy recorded, its Replica not open;
    // the first part of the log it commits, synced and not recorded; the admission's Raft log
    // write.
    for (point, nth) in [
        ("catalog.synced", 1),
        ("import.unmarked", 1),
        ("move.committed", 1),
        ("commit.synced", 1),
        ("catalog.synced", 3),
    ] {
        add_cut_then_restart(false, (point, nth));
    }
}

/// CL4: an added Replica at its catch-up is a Secondary Replica like any other: its Primary
/// Replica lost and replaced, it follows the new one, which admits it to the In-sync set.
#[test]
fn an_added_replica_catching_up_follows_a_new_primary_replica_into_the_in_sync_set() {
    // The default `server.primary_replica_timeout`: under a loaded machine the least, 3 s,
    // replaces a Primary Replica whose writer is merely slow.
    let mut cluster = Cluster::of(3, lease);
    created(&cluster.nodes[0], &replicated(1, 2));
    let c = all_in_sync(&cluster);
    write(&cluster.nodes[0], 0..20);
    caught_up(&cluster, &c, 0..20);
    let s = c.shards[0].clone();
    let (primary, d) = (s.primary_replica.unwrap(), outside(&cluster, &s));
    let other = s.secondary_replicas().next().unwrap();
    let gates = dropped(&cluster, primary, d);
    gates.heartbeats.store(true, Ordering::SeqCst);
    let (status, answer) = add(&cluster.nodes[cluster.at(other)], &c, d);
    assert_eq!(status, StatusCode::OK, "{answer}");
    eventually("the copy is recorded", || {
        first(&cluster)
            .moving
            .is_some_and(|m| m.step == MoveStep::CatchUp)
    });
    let at = cluster.at(primary);
    cluster.stop(at);
    eventually("replaced", || {
        first(&cluster).primary_replica == Some(other)
    });
    let c = added(&cluster, d);
    write(&cluster.nodes[cluster.at(other)], 20..30);
    let s = &c.shards[0];
    let (p, held) = (
        replica_on(&cluster, other, &c, s),
        replica_on(&cluster, d, &c, s),
    );
    // Acknowledged on every member of the In-sync set (CL2).
    assert!(held.shard.durable_seq() >= p.shard.committed_seq());
}

// Altering `replicas` and `min_in_sync`, and removing a Replica (clustering design section 9.1,
// thoth-ng-6xc9.9).

/// Asks `node` to alter `articles` with `body`: the answer.
fn alter(node: &Node, body: Value) -> (StatusCode, Value) {
    let path = format!("{COLLECTIONS}/articles");
    runtime().block_on(call(&node.api, "PATCH", &path, &body.to_string()))
}

/// Asks `node` to remove the Replica on Node `on` of Shard `shard` of the Collection `id`: the
/// answer. Sent again while no Leader answers, as under a loaded machine an election may run,
/// and after a 504, its outcome unknown: a loaded machine's removal outlasted the request
/// deadline, and a Replica removed is answered as removed (thoth-ng-6xc9.113).
fn remove(node: &Node, (id, shard): (Uuid, u32), on: Uuid) -> (StatusCode, Value) {
    let path = format!("/cluster/collections/{id}/shards/{shard}/replicas/{on}");
    let start = Instant::now();
    loop {
        let (status, answer) = runtime().block_on(call(&node.admin, "DELETE", &path, ""));
        let leaderless = answer["error"]["code"] == "cluster_unavailable";
        let late = status == StatusCode::GATEWAY_TIMEOUT;
        if !(leaderless || late) || start.elapsed() > Duration::from_secs(60) {
            return (status, answer);
        }
        std::thread::sleep(Duration::from_millis(100));
    }
}

/// Waits until every Node reads each Shard of `articles` with `n` Replicas, all in sync, and no
/// Move listed; returns the Collection.
fn holding(cluster: &Cluster, n: usize) -> Collection {
    let start = Instant::now();
    loop {
        let catalog = cluster.same();
        let c = catalog.collection(1, "articles").unwrap();
        let held = |s: &ShardRange| s.placement.len() == n && s.in_sync == s.placement;
        if c.shards.iter().all(|s| held(s) && s.moving.is_none()) {
            return c.clone();
        }
        assert!(start.elapsed() < Duration::from_secs(120), "{c:#?}");
        std::thread::sleep(Duration::from_millis(20));
    }
}

/// Waits until the Node at `at` holds nothing of Shard `s` of `c`: no Replica open, no files.
fn gone_from(cluster: &Cluster, at: usize, c: &Collection, s: &ShardRange) {
    let dir = shard_dir(cluster, at, c, s);
    eventually(&format!("{} is removed", dir.display()), || {
        let open = cluster.nodes[at].coordinator.replicas(c.id);
        !open.iter().any(|r| r.identity.shard_id == s.shard_id) && !dir.exists()
    });
}

/// CL2, CL4, CL12: a Collection of one Replica, holding documents Packed and in its log, raised
/// to two Replicas under a client writing and deleting. The alter answers at once; the Leader
/// then adds the Replica, which enters the In-sync set holding every acknowledged write, the
/// Primary Replica and its Primary term unchanged. From then on the Primary Replica commits
/// from outside, and answers gets only under the added Replica's lease.
#[test]
fn a_collection_of_one_replica_raised_to_two_under_a_client_writing_ends_with_two_in_sync_replicas_holding_every_acknowledged_write(
) {
    // The default `server.replica_lag_timeout`: under a loaded machine 1 s lapses the admission
    // of a Replica catching up under a client writing again and again. No failover: a loaded
    // machine's writer, slow under the client, may outlast half the default timeout.
    fn timeouts(config: &mut Config) {
        lease(config);
        no_failover(config);
        sealed_at_default(config);
    }
    let cluster = Cluster::of(2, timeouts);
    created(&cluster.nodes[0], &articles(1).to_string());
    let c = cluster.same().collection(1, "articles").unwrap().clone();
    let s = c.shards[0].clone();
    let (primary, d) = (s.primary_replica.unwrap(), outside(&cluster, &s));
    let p = replica_on(&cluster, primary, &c, &s);
    let before = Client::start(&cluster.nodes[0].api, 0);
    before.wrote(30);
    let mut done = before.stop();
    eventually("the Shard seals its log into Packs", || {
        !p.shard.packs().is_empty()
    });
    let client = Client::start(&cluster.nodes[0].api, 1000);
    client.wrote(5);
    let (status, answer) = alter(&cluster.nodes[1], json!({ "replicas": 2 }));
    assert_eq!(status, StatusCode::OK, "{answer}");
    assert_eq!(answer["replicas"], 2, "{answer}");
    let c = added(&cluster, d);
    assert_eq!((c.replicas, c.min_in_sync), (2, 1));
    let s = &c.shards[0];
    assert_eq!(s.placement, BTreeSet::from([primary, d]));
    assert_eq!((s.primary_replica, s.primary_term), (Some(primary), 0));
    client.wrote(5);
    done.extend(client.stop());
    let held = replica_on(&cluster, d, &c, s);
    holds_done(&p, &held, &done);
    // Under a loaded machine the lag look may take the added Replica out of the set and admit it
    // again meanwhile, the Primary Replica out of the outside commit between the two (CL3, CL13):
    // whenever its Node lists the Replica in sync, it commits from outside (thoth-ng-6xc9.119).
    let node = &cluster.nodes[cluster.at(primary)];
    eventually("the Primary Replica commits from outside", || {
        let listed = in_sync(node).contains(&d);
        let outside = p.shard.replica().outside_commit;
        assert!(outside || !listed, "out of the outside commit, {d} in sync");
        outside
    });
    eventually("the add's pin is released", || {
        pinned(&p) == BTreeSet::from([replica_holder(d)])
    });

    // Gets wait on the added Replica's lease: none, none answered; renewed, answered again.
    let api = &cluster.nodes[cluster.at(primary)].api;
    assert_eq!(get(api, "doc-0").0, StatusCode::OK);
    let gates = dropped(&cluster, primary, d);
    gates.heartbeats.store(true, Ordering::SeqCst);
    eventually("gets wait for a lease", || {
        get(api, "doc-0").2["error"]["code"] == "no_lease"
    });
    gates.heartbeats.store(false, Ordering::SeqCst);
    eventually("gets are answered again", || {
        get(api, "doc-0").0 == StatusCode::OK
    });
}

/// Lowering `replicas` from 3 to 2 takes one Secondary Replica out of each Shard: never its
/// Primary Replica, whose Primary term stays. Each Node taken out removes its Replica, and the
/// Primary Replica its pin; writes go on, acknowledged by the two Replicas left.
#[test]
fn lowering_replicas_from_three_to_two_removes_one_secondary_replica_of_each_shard_and_changes_no_primary_replica(
) {
    // No failover, a test-only setting: a loaded machine's Primary Replica was replaced at the
    // default 10 s, which the lowering does not do (thoth-ng-6xc9.113).
    let cluster = Cluster::of(3, no_failover);
    created(&cluster.nodes[0], &replicated(2, 3));
    let c = all_in_sync(&cluster);
    write(&cluster.nodes[0], 0..20);
    caught_up(&cluster, &c, 0..20);
    let (status, answer) = alter(&cluster.nodes[1], json!({ "replicas": 2 }));
    assert_eq!(status, StatusCode::OK, "{answer}");
    assert_eq!(answer["replicas"], 2, "{answer}");
    let lowered = holding(&cluster, 2);
    assert_eq!(lowered.replicas, 2);
    for (s, was) in lowered.shards.iter().zip(&c.shards) {
        assert_eq!(
            (s.primary_replica, s.primary_term),
            (was.primary_replica, was.primary_term)
        );
        assert!(s.placement.is_subset(&was.placement));
        let gone = *was.placement.difference(&s.placement).next().unwrap();
        gone_from(&cluster, cluster.at(gone), &c, s);
        let p = replica_on(&cluster, s.primary_replica.unwrap(), &c, s);
        let holders: BTreeSet<String> = s.secondary_replicas().map(replica_holder).collect();
        eventually("the pin of the Replica taken out is released", || {
            pinned(&p) == holders
        });
    }
    write(&cluster.nodes[2], 20..40);
    caught_up(&cluster, &lowered, 0..40);
}

/// The remove call takes a Secondary Replica out of its Shard under a client writing, losing no
/// acknowledged write. Refusals change nothing: the Primary Replica, an In-sync set left below
/// `min_in_sync`, a Shard left fewer Replicas than `replicas`, and what the Catalog does not
/// list. A Replica taken out while its Node is cut off from the others stays there, as its
/// Catalog lists it (CL8), and goes once that Node reads the change, leaving nothing.
#[test]
fn a_secondary_replica_removed_under_a_client_writing_loses_no_acknowledged_write_and_leaves_its_node_once_its_catalog_no_longer_lists_it(
) {
    // A `server.replica_lag_timeout` of 20 s, a test-only setting: under a loaded machine 1 s,
    // and then the default 5 s, took Y out of the In-sync set too, and a Replica outside it is
    // removed whatever `min_in_sync`, so Y's removal checked refused was made (thoth-ng-6xc9.113);
    // X, cut off, leaves it 20 s on. No failover: a loaded machine's writer, slow under the
    // client, outlasted half the default timeout, and the Primary Replica removed was another
    // (thoth-ng-6xc9.98).
    fn timeouts(config: &mut Config) {
        lease(config);
        no_failover(config);
        config.server.replica_lag_timeout = Duration::from_secs(20);
    }
    let mut cluster = Cluster::of(3, timeouts);
    // The Leader, the one voter, is never cut off, and called: a loaded machine's elections
    // with X cut off had no Leader commit a removal for a minute (thoth-ng-6xc9.113).
    let l = one_voter(&cluster);
    let mut decl = articles(1);
    (decl["replicas"], decl["min_in_sync"]) = (json!(2), json!(2));
    created(&cluster.nodes[l], &decl.to_string());
    let c = all_in_sync(&cluster);
    let s = c.shards[0].clone();
    let (primary, d) = (s.primary_replica.unwrap(), outside(&cluster, &s));
    let (status, answer) = add(&cluster.nodes[l], &c, d);
    assert_eq!(status, StatusCode::OK, "{answer}");
    let c = added(&cluster, d);
    let leader = cluster.nodes[l].id();
    // A Secondary Replica on a Node other than the Leader, cut off later, and the other.
    let mut secondaries: Vec<Uuid> = c.shards[0].secondary_replicas().collect();
    secondaries.sort_by_key(|n| *n == leader);
    let (x, y) = (secondaries[0], secondaries[1]);
    let client = Client::start(&cluster.nodes[l].api, 0);
    client.wrote(5);

    let id = c.id;
    // As the Leader reads it: X's Catalog stops following while X is cut off. Only
    // the placement: under a loaded machine the In-sync set may change meanwhile, by lag.
    let placed = || -> Vec<BTreeSet<Uuid>> {
        let catalog = cluster.nodes[l].coordinator.catalog();
        let c = catalog.collection(1, "articles").unwrap();
        c.shards.iter().map(|s| s.placement.clone()).collect()
    };
    let refuses = |(on, shard): (Uuid, u32), (status, code, why): (StatusCode, &str, &str)| {
        let before = placed();
        let (answered, refusal) = remove(&cluster.nodes[l], (id, shard), on);
        assert_eq!(answered, status, "{refusal}");
        assert_eq!(refusal["error"]["code"], code, "{refusal}");
        let message = refusal["error"]["message"].as_str().unwrap();
        assert!(message.contains(why), "{message}");
        assert_eq!(placed(), before);
    };
    let conflict = |why| (StatusCode::CONFLICT, "remove_refused", why);
    let missing = |why| (StatusCode::NOT_FOUND, "not_found", why);
    refuses((primary, 1), conflict("change the Primary Replica first"));
    refuses((Uuid::from_u128(9), 1), missing("no Node"));
    refuses((x, 2), missing("no Shard 2"));
    let (status, refusal) = remove(&cluster.nodes[l], (Uuid::from_u128(9), 1), x);
    assert_eq!(status, StatusCode::NOT_FOUND, "{refusal}");

    // X cut off leaves the In-sync set: Y, in it, is then needed by `min_in_sync`. In it once
    // more if a loaded machine took it out for lag meanwhile, as one out is removed whatever
    // `min_in_sync` (thoth-ng-6xc9.113).
    cut_off(&cluster, x);
    eventually("X leaves the In-sync set, Y in it", || {
        let set = in_sync(&cluster.nodes[l]);
        !set.contains(&x) && set.contains(&y)
    });
    refuses((y, 1), conflict("`min_in_sync`, 2"));
    let (status, answer) = remove(&cluster.nodes[l], (id, 1), x);
    assert_eq!(status, StatusCode::OK, "{answer}");
    let placed = answer["collections"][0]["shards"][0]["placement"].clone();
    assert_eq!(placed, json!(BTreeSet::from([primary, y])), "{answer}");
    // Again: answered as removed.
    let (status, answer) = remove(&cluster.nodes[l], (id, 1), x);
    assert_eq!(status, StatusCode::OK, "{answer}");
    // Two Replicas, `replicas`: Y stays, `min_in_sync` lowered or not. Taken out of the
    // In-sync set for lag meanwhile, as the comment above has it, it is refused for `replicas`
    // alone (thoth-ng-6xc9.113).
    let (status, refusal) = remove(&cluster.nodes[l], (id, 1), y);
    assert_eq!(status, StatusCode::CONFLICT, "{refusal}");
    assert_eq!(refusal["error"]["code"], "remove_refused", "{refusal}");
    let message = refusal["error"]["message"].as_str().unwrap();
    let why = ["`min_in_sync`, 2", "fewer Replicas than `replicas`"];
    assert!(why.iter().any(|w| message.contains(w)), "{message}");
    let catalog = cluster.nodes[l].coordinator.catalog();
    let now = &catalog.collection(1, "articles").unwrap().shards[0];
    assert_eq!(now.placement, BTreeSet::from([primary, y]));
    let (status, answer) = alter(&cluster.nodes[l], json!({ "min_in_sync": 1 }));
    assert_eq!(status, StatusCode::OK, "{answer}");
    refuses((y, 1), conflict("fewer Replicas than `replicas`"));
    client.wrote(5);

    // X's Catalog lists its Replica: it keeps it, and removes it once it reads the change.
    let at = cluster.at(x);
    let dir = shard_dir(&cluster, at, &c, &s);
    std::thread::sleep(Duration::from_secs(1));
    let read = cluster.nodes[at].coordinator.catalog();
    assert!(read.collection(1, "articles").unwrap().shards[0]
        .placement
        .contains(&x));
    assert!(dir.exists());
    assert_eq!(cluster.nodes[at].coordinator.replicas(id).len(), 1);
    cluster.network.heal();
    gone_from(&cluster, at, &c, &s);
    client.wrote(5);
    let done = client.stop();
    let c = cluster.same().collection(1, "articles").unwrap().clone();
    let s = &c.shards[0];
    assert_eq!(s.placement, BTreeSet::from([primary, y]));
    // The Primary Replica then, whichever: under a loaded machine a Node may stall past
    // `server.primary_replica_timeout`, which the removal has no part in.
    let now = s.primary_replica.unwrap();
    let other = if now == primary { y } else { primary };
    let (p, held) = (
        replica_on(&cluster, now, &c, s),
        replica_on(&cluster, other, &c, s),
    );
    holds_done(&p, &held, &done);
    eventually("X's pin is released", || {
        pinned(&p) == BTreeSet::from([replica_holder(other)])
    });
    drop((p, held));
    cluster.stop(at);
    nothing_left(cluster.dirs[at].path(), id, 1, "after the removal");
}

/// An alter of `replicas` or `min_in_sync` is refused changing nothing, its fields' part
/// included: `replicas` 0 or a `min_in_sync` outside 1 to `replicas` (400), `replicas` raised
/// past the Nodes that are not draining (503), and either changed below cluster level 0.0.4
/// (409). The same values again change nothing.
#[test]
fn an_alter_of_replicas_is_refused_changing_nothing_above_the_nodes_not_draining_for_min_in_sync_above_replicas_and_below_level_0_0_4(
) {
    let cluster = Cluster::of(2, no_change);
    created(&cluster.nodes[0], &articles(1).to_string());
    let refuses = |cluster: &Cluster, body: Value, (status, code): (StatusCode, &str)| {
        let before = cluster.same();
        let (answered, refusal) = alter(&cluster.nodes[1], body.clone());
        assert_eq!(answered, status, "{body}: {refusal}");
        assert_eq!(refusal["error"]["code"], code, "{body}: {refusal}");
        assert_eq!(cluster.same(), before, "{body}");
    };
    let invalid = (StatusCode::BAD_REQUEST, "invalid_request");
    let unavailable = (StatusCode::SERVICE_UNAVAILABLE, "cluster_unavailable");
    refuses(&cluster, json!({ "min_in_sync": 2 }), invalid);
    refuses(
        &cluster,
        json!({ "replicas": 2, "min_in_sync": 3 }),
        invalid,
    );
    refuses(&cluster, json!({ "replicas": 0 }), invalid);
    refuses(&cluster, json!({ "replicas": 3 }), unavailable);
    let put = json!({ "put_fields": { "extra": {} }, "replicas": 3 });
    refuses(&cluster, put, unavailable);
    let unchanged = cluster.same();
    let (status, answer) = alter(
        &cluster.nodes[1],
        json!({ "replicas": 1, "min_in_sync": 1 }),
    );
    assert_eq!(status, StatusCode::OK, "{answer}");
    assert_eq!(cluster.same(), unchanged);
    let drain = format!("/cluster/nodes/{}/drain", cluster.nodes[1].id());
    let body = json!({ "draining": true }).to_string();
    let drained = again_while_unheld(|| {
        runtime().block_on(call(&cluster.nodes[0].admin, "POST", &drain, &body))
    });
    assert_eq!(drained.0, StatusCode::OK, "{}", drained.1);
    refuses(&cluster, json!({ "replicas": 2 }), unavailable);

    // Below 0.0.4: 409 `level_refused`, nothing proposed.
    let cluster = Cluster::of(2, manual_level);
    created(&cluster.nodes[0], &articles(1).to_string());
    let level = (StatusCode::CONFLICT, "level_refused");
    refuses(&cluster, json!({ "replicas": 2 }), level);
}

// Moves of a Shard with Secondary Replicas (clustering design section 8, thoth-ng-6xc9.21).

/// [`no_failover`], [`lease`] and [`sealed_at_default`], with a request deadline of 20 s: a
/// write a hand-over holds waits for it.
fn moving(config: &mut Config) {
    no_failover(config);
    lease(config);
    sealed_at_default(config);
    config.server.request_deadline = Duration::from_secs(20);
}

/// Asks `node` to move the Replica on Node `source` of Shard `shard` of `c`, its Primary
/// Replica's when none, to Node `to` (`POST /cluster/moves`): the answer. Made again after an
/// outcome unknown, it finds the Move made, refused as moving already to `to`: answered as the
/// first call would have been, the Placement (thoth-ng-6xc9.113).
fn move_to(
    node: &Node,
    (c, shard): (&Collection, u32),
    source: Option<Uuid>,
    to: Uuid,
) -> (StatusCode, Value) {
    let mut body = json!({ "collection": c.id, "shard": shard, "destination": to });
    if let Some(source) = source {
        body["source"] = json!(source);
    }
    let (path, body) = ("/cluster/moves", body.to_string());
    let (mut unknown, made) = (false, format!("to Node {to}"));
    again_while_unheld(|| {
        let (status, answer) = runtime().block_on(call(&node.admin, "POST", path, &body));
        let message = answer["error"]["message"].as_str().unwrap_or_default();
        if unknown && message.contains("is moving already") && message.ends_with(&made) {
            return (StatusCode::OK, placement(node));
        }
        unknown |= outcome_unknown(message);
        (status, answer)
    })
}

/// Waits until every Node of `cluster` reads Shard `shard` of `articles` listing no Move, and
/// the Node of id `left` holds nothing of it, no Replica open and no file; returns the Shard.
fn moved(cluster: &Cluster, shard: u32, left: Uuid) -> ShardRange {
    let read = || {
        let catalog = cluster.same();
        let c = catalog.collection(1, "articles").unwrap().clone();
        let s = (c.shards.iter().find(|s| s.shard_id == shard))
            .unwrap()
            .clone();
        (c, s)
    };
    let start = Instant::now();
    while read().1.moving.is_some() {
        assert!(start.elapsed() < MOVE_WAIT, "{:#?}", read().1);
        std::thread::sleep(Duration::from_millis(20));
    }
    if start.elapsed() > Duration::from_secs(60) {
        println!("Shard {shard} moved after {:?}", start.elapsed());
    }
    let (c, s) = read();
    let at = cluster.at(left);
    let dir = shard_dir(cluster, at, &c, &s);
    eventually(&format!("{left} holds nothing of Shard {shard}"), || {
        let open = cluster.nodes[at].coordinator.replicas(c.id);
        !open.iter().any(|r| r.identity.shard_id == shard) && !dir.exists()
    });
    s
}

/// Gets, through a Node's API, all along until stopped, the documents a [`Client`] writing from
/// `from` on wrote once their last write is acknowledged: one put and never written again,
/// `doc-{from + 3k}`, is found; one whose delete was acknowledged is not. A get refused
/// retryably is sent again. Its count of gets answered, on stop.
struct Getter {
    running: Arc<AtomicBool>,
    thread: std::thread::JoinHandle<u64>,
}

impl Getter {
    fn start(api: &Router, client: &Client, from: u64) -> Self {
        let running = Arc::new(AtomicBool::new(true));
        let (api, go, done) = (api.clone(), Arc::clone(&running), Arc::clone(&client.done));
        let thread = std::thread::spawn(move || {
            let mut answered = 0;
            while go.load(Ordering::SeqCst) {
                let settled: Vec<(u64, bool)> = (done.lock().unwrap().iter())
                    .filter_map(|d| match (d.delete, (d.i - from) % 3) {
                        (true, _) => Some((d.i, false)),
                        (false, 0) => Some((d.i, true)),
                        _ => None,
                    })
                    .collect();
                // The latest first, which a Replica just named is likeliest to lack.
                for (i, found) in settled.into_iter().rev().take(4) {
                    let (status, _, got) = get(&api, &format!("doc-{i}"));
                    match status {
                        StatusCode::OK => assert!(found, "doc-{i}, deleted, read: {got}"),
                        StatusCode::NOT_FOUND => assert!(!found, "doc-{i} not found: {got}"),
                        StatusCode::SERVICE_UNAVAILABLE => continue,
                        s => panic!("doc-{i}: {s} {got}"),
                    }
                    answered += 1;
                }
                std::thread::sleep(Duration::from_millis(10));
            }
            answered
        });
        Self { running, thread }
    }

    fn stop(self) -> u64 {
        self.running.store(false, Ordering::SeqCst);
        self.thread.join().unwrap()
    }
}

/// A Secondary Replica moved under a client writing, by an add that replaces it, enters the
/// In-sync set on its new Node holding every acknowledged write, and its old Node leaves the
/// Placement and the In-sync set by the same change, then holds nothing of it; the Primary
/// Replica, its Primary term and the other Secondary Replica are kept, the Move's pin and the old
/// Replica's released, and gets read every acknowledged write all along.
#[test]
fn a_secondary_replica_moved_under_a_client_writing_enters_the_in_sync_set_on_its_new_node_and_leaves_its_old_one_the_primary_replica_kept(
) {
    let cluster = Cluster::of(4, moving);
    created(&cluster.nodes[0], &replicated(1, 3));
    let c = all_in_sync(&cluster);
    let lagged = in_sync_changes(&c, "left", "lag_timeout");
    let s = c.shards[0].clone();
    let (primary, to) = (s.primary_replica.unwrap(), outside(&cluster, &s));
    let mut secondaries = s.secondary_replicas();
    let (old, kept) = (secondaries.next().unwrap(), secondaries.next().unwrap());
    let api = &cluster.nodes[cluster.at(kept)].api;
    let client = Client::start(api, 1000);
    let getter = Getter::start(api, &client, 1000);
    client.wrote(10);
    let via = &cluster.nodes[cluster.at(old)];
    let (status, answer) = move_to(via, (&c, s.shard_id), Some(old), to);
    assert_eq!(status, StatusCode::OK, "{answer}");
    let listed = &answer["collections"][0]["shards"][0]["moving"];
    let named = [&listed["adds"], &listed["replaces"], &listed["source"]];
    assert_eq!(
        named,
        [&json!(true), &json!(old), &json!(primary)],
        "{listed}"
    );
    let now = moved(&cluster, s.shard_id, old);
    let three = BTreeSet::from([primary, kept, to]);
    in_sync_all(&cluster, (&c, &now), (&three, lagged));
    let led = (now.primary_replica, now.primary_term);
    assert_eq!(led, (Some(primary), s.primary_term));
    client.wrote(10);
    let done = client.stop();
    assert!(getter.stop() > 0);
    let p = replica_on(&cluster, primary, &c, &now);
    for n in [kept, to] {
        holds_done(&p, &replica_on(&cluster, n, &c, &now), &done);
    }
    let holders = BTreeSet::from([kept, to].map(replica_holder));
    eventually("the Move's pin and the old one's released", || {
        pinned(&p) == holders
    });
}

/// `s`, of `c`, is placed on `placed`, each in its In-sync set; but for a member slowed by a
/// loaded machine, which leaves the set for lag, counted past `lagged` (CL3), and enters it again.
/// `lagged` is read once the set was whole, before the client writes: a member that left for lag
/// under its first writes was counted before a later read (thoth-ng-6xc9.113). It catches up
/// under the client's writes: on a loaded machine that outlasted a minute (thoth-ng-6xc9.113).
fn in_sync_all(
    cluster: &Cluster,
    (c, s): (&Collection, &ShardRange),
    (placed, lagged): (&BTreeSet<Uuid>, u64),
) {
    assert_eq!(&s.placement, placed);
    if &s.in_sync != placed {
        let left = in_sync_changes(c, "left", "lag_timeout");
        assert!(left > lagged, "none left for lag: {s:#?}");
        let start = Instant::now();
        eventually_within(MOVE_WAIT, "every Replica in sync again", || {
            first(cluster).in_sync == *placed
        });
        println!("every Replica in sync again after {:?}", start.elapsed());
    }
}

/// The Primary Replica of a Shard of `replicas` Replicas moved under a client writing: the
/// destination is named the Primary Replica under the next Primary term, taking the source's
/// place in the In-sync set, every other member kept and following it; the source holds nothing
/// of it then. Every acknowledged write is held on every Replica, and gets read each all along.
fn primary_replica_moved_under_a_client_writing(replicas: u32) {
    let cluster = Cluster::of(replicas as usize + 1, moving);
    created(&cluster.nodes[0], &replicated(1, replicas));
    let c = all_in_sync(&cluster);
    let lagged = in_sync_changes(&c, "left", "lag_timeout");
    let s = c.shards[0].clone();
    let (primary, to) = (s.primary_replica.unwrap(), outside(&cluster, &s));
    let others: Vec<Uuid> = s.secondary_replicas().collect();
    let api = &cluster.nodes[cluster.at(others[0])].api;
    let client = Client::start(api, 1000);
    let getter = Getter::start(api, &client, 1000);
    client.wrote(10);
    let (status, answer) = move_to(&cluster.nodes[0], (&c, s.shard_id), None, to);
    assert_eq!(status, StatusCode::OK, "{answer}");
    let now = moved(&cluster, s.shard_id, primary);
    let placed: BTreeSet<Uuid> = others.iter().copied().chain([to]).collect();
    in_sync_all(&cluster, (&c, &now), (&placed, lagged));
    let led = (now.primary_replica, now.primary_term);
    assert_eq!(led, (Some(to), s.primary_term + 1));
    client.wrote(10);
    let done = client.stop();
    assert!(getter.stop() > 0);
    let p = replica_on(&cluster, to, &c, &now);
    for n in &others {
        holds_done(&p, &replica_on(&cluster, *n, &c, &now), &done);
    }
    let holders: BTreeSet<String> = others.iter().map(|n| replica_holder(*n)).collect();
    eventually("a pin for each Secondary Replica", || pinned(&p) == holders);
}

#[test]
fn a_primary_replica_moved_under_a_client_writing_hands_over_to_its_destination_its_secondary_replica_kept_in_sync(
) {
    primary_replica_moved_under_a_client_writing(2);
}

#[test]
fn a_primary_replica_of_three_moved_under_a_client_writing_hands_over_to_its_destination_both_secondary_replicas_kept_in_sync(
) {
    primary_replica_moved_under_a_client_writing(3);
}

/// The calls a copy makes of its source at its bootstrap ([`gate`]).
const COPY: [&str; 3] = ["ExportShard", "ExportPart", "FileRead"];

/// The calls of the names `names` that the Node of id `to` is sent, answered nothing while the
/// flag returned holds.
fn gate(cluster: &Cluster, to: Uuid, names: &'static [&'static str]) -> Arc<AtomicBool> {
    let gated = Arc::new(AtomicBool::new(false));
    let flag = Arc::clone(&gated);
    let address = cluster.nodes[cluster.at(to)].address();
    cluster.network.wrap(&address, move |inner| -> Handler {
        let flag = Arc::clone(&flag);
        Arc::new(move |request: Vec<u8>| {
            let named = call_name(&request).is_some_and(|n| names.contains(&n.as_str()));
            if named && flag.load(Ordering::SeqCst) {
                return Box::pin(async { Vec::new() });
            }
            inner(request)
        })
    });
    gated
}

/// A Move of a Shard of three Replicas, of its Primary Replica or of a Secondary Replica,
/// cancelled at its bootstrap or at its catch-up while the Shard takes writes, leaves the Shard's
/// Placement, In-sync set and Primary Replica as they were, under the Primary term an abort of a
/// Move of the Primary Replica at its catch-up raises past the hand-over's, and nothing of it on
/// its destination.
#[test]
fn a_move_of_a_shard_with_secondary_replicas_cancelled_at_each_step_leaves_its_in_sync_set_as_it_was_but_for_the_destination(
) {
    fn timeouts(config: &mut Config) {
        moving(config);
        // A loaded machine kept a Secondary Replica from renewing its lease past the default
        // 5 s, which took it out of the In-sync set checked here (thoth-ng-6xc9.98).
        config.server.replica_lag_timeout = Duration::from_secs(30);
    }
    let cluster = Cluster::of(4, timeouts);
    created(&cluster.nodes[0], &replicated(1, 3));
    let c = all_in_sync(&cluster);
    write(&cluster.nodes[0], 0..20);
    caught_up(&cluster, &c, 0..20);
    let s = c.shards[0].clone();
    let (primary, to) = (s.primary_replica.unwrap(), outside(&cluster, &s));
    let secondary = s.secondary_replicas().next().unwrap();
    // A copy waits at its bootstrap for the source's export and files, a Shard whose writes are
    // all in its log needing none of its files; a Move of the Primary Replica at its catch-up for
    // its hand-over; an add for its lease, not admitted to the In-sync set.
    let files = gate(&cluster, primary, &COPY);
    gate(&cluster, primary, &["HandOver"]).store(true, Ordering::SeqCst);
    dropped(&cluster, primary, to)
        .heartbeats
        .store(true, Ordering::SeqCst);
    let mut n = 20;
    for source in [None, Some(secondary)] {
        for step in [MoveStep::Bootstrap, MoveStep::CatchUp] {
            let what = format!("the Move of {source:?}'s Replica cancelled at {step:?}");
            let before = first(&cluster);
            files.store(step == MoveStep::Bootstrap, Ordering::SeqCst);
            let (status, answer) = move_to(&cluster.nodes[1], (&c, s.shard_id), source, to);
            assert_eq!(status, StatusCode::OK, "{what}: {answer}");
            // A copy's whole time, as a Move's ([`MOVE_WAIT`]): a loaded machine's copy reached
            // the catch-up past 60 s (thoth-ng-6xc9.113).
            eventually_within(MOVE_WAIT, &what, || {
                first(&cluster).moving.is_some_and(|m| m.step == step)
            });
            write(&cluster.nodes[0], n..n + 5);
            // A copy at its catch-up commits what its source committed, which the In-sync set
            // holds, and no more (CL6).
            if source.is_none() && step == MoveStep::CatchUp {
                let p = replica_on(&cluster, primary, &c, &s);
                let copy = replica_on(&cluster, to, &c, &s);
                let state = copy.shard.replica();
                assert_eq!(state.role, ReplicaRole::SecondaryReplica, "{what}");
                assert!(state.outside_commit, "{what}");
                let committed = p.shard.committed_seq();
                let copied = format!("{what}: the copy commits what its source did");
                eventually(&copied, || copy.shard.committed_seq() >= committed);
                assert!(
                    copy.shard.committed_seq() <= p.shard.committed_seq(),
                    "{what}"
                );
            }
            let move_id = first(&cluster).moving.unwrap().id;
            cancel(&cluster.nodes[2], move_id, &what);
            let after = moved(&cluster, s.shard_id, to);
            let raised = 2 * u64::from(source.is_none() && step == MoveStep::CatchUp);
            let expected = ShardRange {
                primary_term: before.primary_term + raised,
                ..before
            };
            assert_eq!(after, expected, "{what}");
            write(&cluster.nodes[0], n + 5..n + 10);
            n += 10;
        }
    }
    files.store(false, Ordering::SeqCst);
    let c = all_in_sync(&cluster);
    caught_up(&cluster, &c, 0..n);
}

/// Each acknowledged write of `done` reads through `api` as written or deleted, once the Shard
/// holding it answers gets.
fn reads_done(api: &Router, done: &[Done]) {
    let deleted: BTreeSet<u64> = (done.iter().filter(|d| d.delete)).map(|d| d.i).collect();
    for d in done.iter().filter(|d| !d.delete) {
        let pk = format!("doc-{}", d.i);
        let mut status = StatusCode::SERVICE_UNAVAILABLE;
        eventually(&pk, || {
            status = get(api, &pk).0;
            status != StatusCode::SERVICE_UNAVAILABLE
        });
        let expected = match deleted.contains(&d.i) {
            true => StatusCode::NOT_FOUND,
            false => StatusCode::OK,
        };
        assert_eq!(status, expected, "{pk}");
    }
}

/// Clustering design section 13.2: a draining Node holding Primary and Secondary Replicas is
/// emptied by a Move of each, naming it the source, under a client writing; once no Placement
/// names it, it is removed from the cluster, and every Shard's Replicas are in sync, holding
/// every acknowledged write.
#[test]
fn a_draining_node_holding_primary_and_secondary_replicas_is_emptied_by_moves_and_then_removed() {
    let mut cluster = Cluster::of(4, moving);
    created(&cluster.nodes[0], &replicated(4, 3));
    let c = all_in_sync(&cluster);
    // Not the Leader, which cannot be removed.
    let holds = |id: Uuid, primary: bool| {
        (c.shards.iter())
            .any(|s| s.placement.contains(&id) && (s.primary_replica == Some(id)) == primary)
    };
    let drained = (cluster.nodes[1..].iter().map(Node::id))
        .find(|id| holds(*id, true) && holds(*id, false))
        .expect("a Node holding a Primary Replica and a Secondary Replica");
    let drain = format!("/cluster/nodes/{drained}/drain");
    let body = json!({ "draining": true }).to_string();
    let drained_ = again_while_unheld(|| {
        runtime().block_on(call(&cluster.nodes[0].admin, "POST", &drain, &body))
    });
    assert_eq!(drained_.0, StatusCode::OK, "{}", drained_.1);
    let client = Client::start(&cluster.nodes[0].api, 1000);
    client.wrote(10);
    for s in c.shards.iter().filter(|s| s.placement.contains(&drained)) {
        let to = outside(&cluster, s);
        let (status, answer) = move_to(&cluster.nodes[0], (&c, s.shard_id), Some(drained), to);
        assert_eq!(status, StatusCode::OK, "{answer}");
        client.wrote(3);
        let now = moved(&cluster, s.shard_id, drained);
        assert!(!now.placement.contains(&drained) && now.placement.contains(&to));
    }
    let path = format!("/cluster/nodes/{drained}");
    let admin = cluster.nodes[0].admin.clone();
    let remove = || runtime().block_on(call(&admin, "DELETE", &path, ""));
    let mut removed = remove();
    let at = cluster.at(drained);
    let leads = |(status, answer): &(StatusCode, Value)| {
        let message = answer["error"]["message"].as_str().unwrap_or_default();
        *status == StatusCode::CONFLICT && message.contains("leads")
    };
    // An election on a loaded machine may have made it the Leader: as the refusal says, it is
    // stopped, and removed once another Node leads (thoth-ng-6xc9.98).
    let stopped = leads(&removed);
    if stopped {
        cluster.stop(at);
        let start = Instant::now();
        removed = remove();
        while removed.0 != StatusCode::OK && start.elapsed() < Duration::from_secs(60) {
            std::thread::sleep(Duration::from_millis(100));
            removed = remove();
        }
    }
    assert_eq!(removed.0, StatusCode::OK, "{}", removed.1);
    client.wrote(10);
    let done = client.stop();
    if !stopped {
        cluster.stop(at);
    }
    eventually("the Node is removed", || {
        !cluster.same().nodes.contains_key(&drained)
    });
    all_in_sync(&cluster);
    reads_done(&cluster.nodes[0].api, &done);
}

/// thoth-ng-6xc9.64: an add whose source, the Primary Replica, is replaced during its copy ends
/// with the change of Primary Replica, not at the stall timeout, as its copy may end where the
/// new Primary Replica's log is not whole; made again, it copies from the new one and enters the
/// In-sync set.
#[test]
fn an_add_whose_primary_replica_is_replaced_during_its_copy_ends_at_once_and_is_made_again_from_the_new_one(
) {
    // The default `server.move_stall_timeout`, 10 minutes, and `server.primary_replica_timeout`.
    let mut cluster = Cluster::of(3, lease);
    created(&cluster.nodes[0], &replicated(1, 2));
    let c = all_in_sync(&cluster);
    write(&cluster.nodes[0], 0..20);
    caught_up(&cluster, &c, 0..20);
    let s = c.shards[0].clone();
    let (primary, other) = (
        s.primary_replica.unwrap(),
        s.secondary_replicas().next().unwrap(),
    );
    let d = outside(&cluster, &s);
    gate(&cluster, primary, &COPY).store(true, Ordering::SeqCst);
    let via = &cluster.nodes[cluster.at(other)];
    let (status, answer) = add(via, &c, d);
    assert_eq!(status, StatusCode::OK, "{answer}");
    assert_eq!(first(&cluster).moving.unwrap().step, MoveStep::Bootstrap);
    let at = cluster.at(primary);
    cluster.stop(at);
    eventually("replaced, the add ended", || {
        let s = first(&cluster);
        s.primary_replica == Some(other) && s.moving.is_none()
    });
    let now = first(&cluster);
    assert!(!now.placement.contains(&d), "{now:#?}");
    let via = &cluster.nodes[cluster.at(other)];
    let (status, answer) = add(via, &c, d);
    assert_eq!(status, StatusCode::OK, "{answer}");
    let c = added(&cluster, d);
    write(via, 20..30);
    let (p, held) = (
        replica_on(&cluster, other, &c, &c.shards[0]),
        replica_on(&cluster, d, &c, &c.shards[0]),
    );
    assert!(held.shard.durable_seq() >= p.shard.committed_seq());
}

/// CL12 (thoth-ng-6xc9.21): a Secondary Replica named the Primary Replica answers no get until
/// it commits its Primary term marker. `replicas` 3: the In-sync set acknowledged a write whose
/// commit neither Secondary Replica heard of before the Primary Replica's Node stopped; the one
/// named holds it uncommitted, its PK directory without it. While the other's asks go
/// unanswered its marker does not commit, and a get of that write is refused retryably, though
/// the other grants it its lease; once they are answered, the get finds it.
#[test]
fn a_replica_named_the_primary_replica_answers_no_get_until_it_commits_its_primary_term_marker() {
    // The default `primary_replica_timeout`: at 3 s a loaded machine left one Replica alone in
    // the set right after the change, as a second change would, its probe of 1.5 s outlasted
    // by a writer slow but answering (thoth-ng-6xc9.98).
    fn timeouts(config: &mut Config) {
        failover(config);
        config.server.replica_lag_timeout = Duration::from_secs(60);
        config.server.primary_replica_timeout = Duration::from_secs(10);
    }
    let mut cluster = Cluster::of(3, timeouts);
    created(&cluster.nodes[0], &replicated(1, 3));
    let c = all_in_sync(&cluster);
    write(&cluster.nodes[0], 0..10);
    caught_up(&cluster, &c, 0..10);
    let s = c.shards[0].clone();
    let primary = s.primary_replica.unwrap();
    let before = replica_on(&cluster, primary, &c, &s).shard.durable_seq();
    // The answers to asks of the Primary Replica past `before` are lost, the asks taken; while
    // `held_back`, asks of any other Node are answered nothing.
    let held_back = Arc::new(AtomicBool::new(false));
    for node in &cluster.nodes {
        let (to_primary, held_back) = (node.id() == primary, Arc::clone(&held_back));
        cluster
            .network
            .wrap(&node.address(), move |inner| -> Handler {
                let held_back = Arc::clone(&held_back);
                Arc::new(move |request: Vec<u8>| {
                    let Some(ShardRequest::ShipReplica { from, .. }) = shard_op(&request) else {
                        return inner(request);
                    };
                    if to_primary && from > before + 1 {
                        let taken = inner(request);
                        return Box::pin(async move {
                            drop(taken.await);
                            Vec::new()
                        });
                    }
                    match !to_primary && held_back.load(Ordering::SeqCst) {
                        true => Box::pin(async { Vec::new() }),
                        false => inner(request),
                    }
                })
            });
    }
    let i = doc_on(&c, 0, 100);
    let via = &cluster.nodes[cluster.at(s.secondary_replicas().next().unwrap())];
    let (status, _, answer) = put_as(&via.api, i, "w");
    assert_eq!(status, StatusCode::OK, "{answer}");
    for n in s.secondary_replicas() {
        let held = replica_on(&cluster, n, &c, &s);
        assert!(held.shard.durable_seq() > before);
        assert!(held.shard.committed_seq() <= before);
    }
    held_back.store(true, Ordering::SeqCst);
    let at = cluster.at(primary);
    cluster.stop(at);
    eventually("another Primary Replica named", || {
        first(&cluster).primary_replica != Some(primary)
    });
    let named = first(&cluster).primary_replica.unwrap();
    let other = (first(&cluster).in_sync.into_iter()).find(|n| *n != named);
    let other = other.expect("the other Secondary Replica in sync");
    let (node, host) = (
        &cluster.nodes[cluster.at(named)],
        replica_on(&cluster, named, &c, &s),
    );
    let pk = format!("doc-{i}");
    // Until it holds its lease and the role, and past.
    let start = Instant::now();
    let mut leased_since = None;
    while leased_since.is_none_or(|t: Instant| t.elapsed() < LEASE) {
        let (status, _, got) = get(&node.api, &pk);
        assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE, "{pk}: {got}");
        let leads = host.shard.replica().role == ReplicaRole::PrimaryReplica;
        if leads && host.shard.leased_by([other.as_u128()]) {
            leased_since.get_or_insert_with(Instant::now);
        }
        assert!(start.elapsed() < Duration::from_secs(60), "no lease");
        std::thread::sleep(Duration::from_millis(50));
    }
    held_back.store(false, Ordering::SeqCst);
    let mut got = (StatusCode::SERVICE_UNAVAILABLE, Value::Null);
    eventually(&pk, || {
        let (status, _, answer) = get(&node.api, &pk);
        got = (status, answer);
        status != StatusCode::SERVICE_UNAVAILABLE
    });
    assert_eq!(got.0, StatusCode::OK, "{pk}: {}", got.1);
}

// Telling a client that a failover is under way (thoth-ng-6xc9.84).

/// Whether Shard `shard` of a search's answer `found` was read during a failover, as its
/// `freshness` flags it; none when the Shard did not answer.
fn failover_flag(found: &Value, shard: u32) -> Option<bool> {
    let each = found["freshness"].as_array()?;
    let freshness = each.iter().find(|f| f["shard"] == shard)?;
    Some(freshness.get("failover").is_some_and(|f| *f == true))
}

/// The voter count set to 1: the Node seated, the Leader, leads the Catalog from then on, so no
/// election a loaded machine sets off moves the Leader onto a Node a test stops or cuts off.
/// Such a Leader lost has the others elect another, which counts each Node's silence afresh,
/// naming a Primary Replica seconds late, and their Catalogs are not current meanwhile
/// (thoth-ng-6xc9.113). That Node's place.
fn one_voter(cluster: &Cluster) -> usize {
    // Set again while no Leader is known: a loaded machine's election under way.
    eventually("the voter count set to 1", || {
        match runtime().block_on(cluster.nodes[0].coordinator.set_voter_count(1)) {
            Ok(()) => true,
            Err(ApiError::ClusterUnavailable(_)) => false,
            Err(e) => panic!("{e}"),
        }
    });
    let mut voter = None;
    eventually("one Node alone votes", || {
        voter = sole_voter(cluster);
        voter.is_some()
    });
    voter.unwrap()
}

/// The place of the one Node of `cluster` that votes, if one alone does.
fn sole_voter(cluster: &Cluster) -> Option<usize> {
    let catalog = cluster.same();
    let mut voters = catalog.nodes.iter().filter(|(_, n)| n.voter);
    match (voters.next(), voters.next()) {
        (Some((id, _)), None) => Some(cluster.at(*id)),
        _ => None,
    }
}

/// A Node of `cluster`, by its place, that does not lead, holding a Shard's Primary Replica of
/// `articles`; that Collection as `cluster` reads it, and the Shard's place. The Leader is the
/// one voter if one alone votes ([`one_voter`]), else Node 0, which the cluster started on.
fn led_elsewhere(cluster: &Cluster) -> (usize, Collection, usize) {
    let leader = sole_voter(cluster).unwrap_or(0);
    let c = cluster.same().collection(1, "articles").unwrap().clone();
    let leads = |at: &usize| {
        let id = cluster.nodes[*at].id();
        *at != leader && c.shards.iter().any(|s| s.primary_replica == Some(id))
    };
    let lost = (0..cluster.nodes.len())
        .find(leads)
        .expect("a Primary Replica on a Node that does not lead");
    let (c, at) = led_by(cluster, lost);
    (lost, c, at)
}

/// One write or get of a client during a failover: when it was sent, past the cut; through
/// which Node, by its place; whether that Node's Catalog named the new Primary Replica as it was
/// sent, and whether that Replica had taken the role once it was answered; its status, code and
/// `Retry-After`.
#[derive(Debug)]
struct Attempt {
    sent: Duration,
    through: usize,
    named: bool,
    taken: bool,
    status: StatusCode,
    code: Value,
    retry_after: Option<String>,
}

/// A Collection of two Replicas, its Primary Replica's Node cut off, a client writing and one
/// getting through each other Node in turn: each write and get refused, before the change of
/// Primary Replica and while the Replica named waits out its lease, through its Node and the
/// other, is 503 `failover` with `Retry-After: 1`, never another code; both are answered once it
/// has taken the role. Searches through either Node answer 200 throughout, the Shard flagged
/// `failover` while read on the Secondary Replica out of touch or waiting out its lease, and not
/// once it has taken over.
#[test]
fn writes_and_gets_through_another_node_are_refused_failover_until_the_new_primary_replica_takes_over_and_searches_flag_it(
) {
    // A lease wait of seconds past the change, made 3 s after the cut or later under load, the
    // Replica named flagging the searches it serves meanwhile. 20 s, not 10, a test-only
    // setting: a loaded machine made the change 10 s after the cut, the lease out by then, so
    // no client met the wait (thoth-ng-6xc9.113).
    fn timeouts(config: &mut Config) {
        failover(config);
        config.server.replica_lease = Duration::from_secs(20);
    }
    let cluster = Cluster::of(3, timeouts);
    created(&cluster.nodes[0], &replicated(3, 2));
    let c = all_in_sync(&cluster);
    write(&cluster.nodes[0], 0..30);
    caught_up(&cluster, &c, 0..30);
    // A Secondary Replica that left its set for lag under those writes on a loaded machine is
    // back in: cut off alone in its set, the Primary Replica has no one to fail over to.
    all_in_sync(&cluster);
    let (lost, c, at) = led_elsewhere(&cluster);
    let s = c.shards[at].clone();
    let named = s.secondary_replicas().next().unwrap();
    let taking = replica_on(&cluster, named, &c, &s);
    let others: Vec<usize> = (0..3).filter(|n| *n != lost).collect();
    // During the failover a loaded machine may leave the Secondary Replica's Catalog not current
    // for a moment, so no Replica serves (`thoth-ng-6xc9.47`): that refusal names the failover.
    // So may another Shard's Primary Replica, its Secondary Replica on the Node cut off and
    // its lease from it out (thoth-ng-6xc9.98).
    let unserved = std::cell::Cell::new(0);
    let search = |n: usize, during: bool| {
        let (status, found) = search_every(&cluster.nodes[n]);
        if during && status == StatusCode::SERVICE_UNAVAILABLE {
            let message = found["error"]["message"].as_str().unwrap_or_default();
            let leaseless = "holding no lease from every other member of its In-sync set, its Node's Catalog not known current";
            let why = message.contains("failover: ") || message.contains(leaseless);
            assert!(why, "{found}");
            unserved.set(unserved.get() + 1);
            return false;
        }
        assert_eq!(status, StatusCode::OK, "{found}");
        failover_flag(&found, s.shard_id).expect("the Shard answered")
    };
    let flagged = |n: usize| search(n, false);
    // A loaded machine may have a Node take another to be lost for a moment before the cut
    // (thoth-ng-6xc9.98).
    eventually("no failover yet", || others.iter().all(|n| !flagged(*n)));
    let (i, j) = (doc_on(&c, at, 0), doc_on(&c, at, 100));
    let met = Arc::new(Mutex::new(Vec::<(&str, Attempt)>::new()));
    let done = Arc::new(AtomicBool::new(false));
    let client = |kind: &'static str, cut: Instant| {
        let nodes: Vec<(usize, Router, Arc<Coordinator>)> = (others.iter())
            .map(|n| {
                let node = &cluster.nodes[*n];
                (*n, node.api.clone(), Arc::clone(&node.coordinator))
            })
            .collect();
        let (met, done, taking) = (Arc::clone(&met), Arc::clone(&done), Arc::clone(&taking));
        std::thread::spawn(move || {
            for k in 0.. {
                if done.load(Ordering::SeqCst) {
                    return;
                }
                let (through, api, coordinator) = &nodes[k % nodes.len()];
                let catalog = coordinator.catalog();
                let s = &catalog.collection(1, "articles").unwrap().shards[at];
                let (named, sent) = (s.primary_replica == Some(named), cut.elapsed());
                let (status, headers, answer) = match kind {
                    "write" => put_as(api, j, &format!("write-{k}")),
                    _ => get(api, &format!("doc-{i}")),
                };
                let attempt = Attempt {
                    sent,
                    through: *through,
                    named,
                    taken: taking.shard.replica().role == ReplicaRole::PrimaryReplica,
                    status,
                    code: answer["error"]["code"].clone(),
                    retry_after: (headers.get("retry-after"))
                        .map(|v| v.to_str().unwrap().to_owned()),
                };
                met.lock().unwrap().push((kind, attempt));
                std::thread::sleep(Duration::from_millis(20));
            }
        })
    };
    cut_off(&cluster, cluster.nodes[lost].id());
    let cut = Instant::now();
    let clients = [client("write", cut), client("get", cut)];
    // Until each client is answered through each Node once the new Primary Replica took over.
    let mut flags = 0;
    loop {
        for n in &others {
            if search(*n, true) && taking.shard.replica().role != ReplicaRole::PrimaryReplica {
                flags += 1;
            }
        }
        let answered = |kind: &str, n: usize| {
            (met.lock().unwrap().iter())
                .any(|(k, a)| *k == kind && a.through == n && a.taken && a.status == StatusCode::OK)
        };
        let kinds = ["write", "get"];
        if (kinds.iter()).all(|kind| others.iter().all(|n| answered(kind, *n))) {
            break;
        }
        assert!(
            cut.elapsed() < Duration::from_secs(60),
            "{:#?}",
            met.lock().unwrap()
        );
        std::thread::sleep(Duration::from_millis(20));
    }
    done.store(true, Ordering::SeqCst);
    for client in clients {
        client.join().unwrap();
    }
    let met = met.lock().unwrap();
    let refused: Vec<_> = (met.iter())
        .filter(|(_, a)| a.status != StatusCode::OK)
        .collect();
    for (kind, a) in &refused {
        assert_eq!(a.status, StatusCode::SERVICE_UNAVAILABLE, "{kind}: {a:?}");
        assert_eq!(a.code, "failover", "{kind}: {a:?}");
        assert_eq!(a.retry_after.as_deref(), Some("1"), "{kind}: {a:?}");
    }
    for kind in ["write", "get"] {
        assert!(refused.iter().any(|(k, _)| *k == kind), "no {kind} refused");
    }
    // The other Node's calls cross to the Replica named, which answers `failover` itself.
    let other = (others.iter().copied()).find(|n| cluster.nodes[*n].id() != named);
    let waited = |(_, a): &&(&str, Attempt)| a.named && !a.taken && Some(a.through) == other;
    let named_at = (met.iter().filter(|(_, a)| a.named))
        .map(|(_, a)| a.sent)
        .min();
    assert!(
        refused.iter().any(waited),
        "none refused through the other Node while the Replica named, first seen {named_at:?} after the cut, waited out its lease: {refused:#?}"
    );
    println!(
        "{} writes and gets refused `failover`, {flags} searches flagged, {} unserved, the Replica named {named_at:?} after the cut, until {:?}",
        refused.len(),
        unserved.get(),
        cut.elapsed()
    );
    assert!(flags > 0, "no search flagged during the failover");
    for n in &others {
        assert!(
            !flagged(*n),
            "flagged once the new Primary Replica took over"
        );
    }
    cluster.network.heal();
    all_in_sync(&cluster);
}

/// A Collection of one Replica has no failover: a write or a get to a Shard whose Node stopped
/// is refused as before, 503 `shard_unavailable`, through each other Node, the Leader among
/// them counting that Node down meanwhile; never `failover` (thoth-ng-6xc9.84).
#[test]
fn a_shard_of_one_replica_whose_node_stops_is_unavailable_not_failing_over() {
    let mut cluster = Cluster::of(3, failover);
    created(&cluster.nodes[0], &articles(3).to_string());
    let (lost, c, at) = led_elsewhere(&cluster);
    let i = doc_on(&c, at, 0);
    write(&cluster.nodes[0], i..i + 1);
    cluster.stop(lost);
    // Past `raft::DOWN_AFTER`, 3 s, when the Leader counts it down.
    let stopped = Instant::now();
    while stopped.elapsed() < Duration::from_secs(5) {
        for node in &cluster.nodes {
            let (status, _, answer) = put_as(&node.api, i, "lost");
            assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE, "{answer}");
            assert_eq!(answer["error"]["code"], "shard_unavailable", "{answer}");
            let (status, _, answer) = get(&node.api, &format!("doc-{i}"));
            assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE, "{answer}");
            assert_eq!(answer["error"]["code"], "shard_unavailable", "{answer}");
        }
        std::thread::sleep(Duration::from_millis(100));
    }
}

/// A Shard of two Replicas whose `min_in_sync` is 2, its Primary Replica's Node cut off: through
/// the Node holding neither Replica, a write is refused `failover` before the change of Primary
/// Replica, then `in_sync_below_min` from it on, the Replica named waiting out its lease or not:
/// the Shard is below `min_in_sync`, which no failover ends (thoth-ng-6xc9.84).
#[test]
fn a_shard_left_below_min_in_sync_by_its_change_of_primary_replica_refuses_writes_in_sync_below_min(
) {
    // A lease of 30 s, not 8, a test-only setting: a loaded machine made the change late enough
    // that the lease had run out by then, and the Node holding neither Replica read it only once
    // the Replica named had taken the role (thoth-ng-6xc9.98); 12 s fell short of a change 19 s
    // after the cut (thoth-ng-6xc9.113).
    fn timeouts(config: &mut Config) {
        failover(config);
        config.server.replica_lease = Duration::from_secs(30);
    }
    let cluster = Cluster::of(3, timeouts);
    let mut decl: Value = serde_json::from_str(&replicated(3, 2)).unwrap();
    decl["min_in_sync"] = json!(2);
    created(&cluster.nodes[0], &decl.to_string());
    let c = all_in_sync(&cluster);
    write(&cluster.nodes[0], 0..30);
    caught_up(&cluster, &c, 0..30);
    // A loaded machine's spurious change of Primary Replica (`writer_stalled`) leaves the Replica
    // it replaced out of the In-sync set, and no failover names it; one under way may have the
    // Secondary Replica take the role before the cut: the Shard cut off is one with both
    // Replicas in it, its Secondary Replica one still (thoth-ng-6xc9.98).
    let (lost, c, at, named, taking) = loop {
        all_in_sync(&cluster);
        let (lost, c, at) = led_elsewhere(&cluster);
        let s = &c.shards[at];
        let named = s.secondary_replicas().next().unwrap();
        let taking = replica_on(&cluster, named, &c, s);
        let secondary = taking.shard.replica().role == ReplicaRole::SecondaryReplica;
        if s.in_sync == s.placement && secondary {
            break (lost, c, at, named, taking);
        }
    };
    let s = c.shards[at].clone();
    let through = (0..3).find(|n| !s.placement.contains(&cluster.nodes[*n].id()));
    let node = &cluster.nodes[through.expect("a Node holding neither Replica")];
    let j = doc_on(&c, at, 100);
    cut_off(&cluster, cluster.nodes[lost].id());
    let cut = Instant::now();
    let (mut before, mut waiting) = (0, 0);
    let taken = || taking.shard.replica().role == ReplicaRole::PrimaryReplica;
    let named_by = |node: &Node| {
        let catalog = node.coordinator.catalog();
        catalog.collection(1, "articles").unwrap().shards[at].primary_replica == Some(named)
    };
    let named_node = &cluster.nodes[cluster.at(named)];
    // When the Node written through, then the Replica named's, first read the change.
    let (mut changed_at, mut applied_at) = (None, None);
    while !taken() {
        let (changed, applied) = (named_by(node), named_by(named_node));
        changed_at = changed_at.or(changed.then(|| cut.elapsed()));
        applied_at = applied_at.or(applied.then(|| cut.elapsed()));
        let (status, headers, answer) = put_as(&node.api, j, "below");
        assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE, "{answer}");
        assert_eq!(headers["retry-after"], "1");
        let code = answer["error"]["code"].as_str().unwrap();
        // The Replica named's Node may apply the change later than this one, by more than the
        // ingest wait on a loaded machine: a write routed to it meanwhile is held as a stale
        // route, then refused `shard_unavailable` (thoth-ng-6xc9.98).
        let behind = !applied && code == "shard_unavailable";
        match changed && applied {
            true => {
                assert_eq!(code, "in_sync_below_min", "{answer}");
                waiting += usize::from(!taken());
            }
            false => {
                assert!(
                    code == "failover" || code == "in_sync_below_min" || behind,
                    "{answer}"
                );
                before += usize::from(code == "failover");
            }
        }
        // 120 s, not 60: a loaded machine's Replica named took the role up to 50 s after the
        // cut (thoth-ng-6xc9.98).
        assert!(
            cut.elapsed() < Duration::from_secs(120),
            "never taken over: the change read through {changed_at:?}, applied {applied_at:?}"
        );
        std::thread::sleep(Duration::from_millis(20));
    }
    println!(
        "the change read through {changed_at:?}, applied {applied_at:?}, the role taken {:?} after the cut",
        cut.elapsed()
    );
    assert!(before > 0, "no write refused `failover` before the change");
    assert!(
        waiting > 0,
        "no write refused while the Replica named waited out its lease"
    );
    let (status, _, answer) = put_as(&node.api, j, "below");
    assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE, "{answer}");
    assert_eq!(answer["error"]["code"], "in_sync_below_min", "{answer}");
    cluster.network.heal();
    all_in_sync(&cluster);
    eventually("a write taken once the set is whole again", || {
        put_as(&node.api, j, "whole").0 == StatusCode::OK
    });
}

/// Found by the simulation (`thoth-ng-6xc9.154`, seed 17 of a run of 20, `replicas` 3 and
/// `min_in_sync` 2): a search missed, unflagged, a write acknowledged 37.7 s before. A Shard of
/// two Replicas whose `min_in_sync` is 2; a write its Primary Replica acknowledged that the
/// Secondary Replica holds but has not heard committed, the answer to its next ask lost, as when
/// the Primary Replica's Node goes in that round trip; then that Node cut off. The Replica
/// named takes the role alone in its In-sync set, below `min_in_sync`, so neither its Primary
/// term marker nor the write commits, and its searches miss the write for as long as the Shard
/// stays below `min_in_sync`. The `failover` flag tells a client which Shards' parts may miss
/// such writes (clustering design section 2, 2026-12-11), and a Primary Replica that has not
/// committed its Primary term marker sets it (`failing_over`, `thoth-ng-6xc9.161`). Each search
/// through the other Nodes, the Replica named's own and one holding no Replica of the Shard, from
/// a Catalog window past the role taken, flags the Shard or reads it committed through the
/// write, and each Node answers one. The Node cut off back, its Replica in the set again, the
/// marker commits: answered unflagged, committed through the write. It fails without the flag,
/// unflagged and committed short of the write.
#[test]
fn a_primary_replica_named_below_min_in_sync_flags_its_searches_missing_a_write_its_predecessor_acknowledged(
) {
    let cluster = Cluster::of(3, failover);
    let mut decl: Value = serde_json::from_str(&replicated(3, 2)).unwrap();
    decl["min_in_sync"] = json!(2);
    created(&cluster.nodes[0], &decl.to_string());
    let c = all_in_sync(&cluster);
    write(&cluster.nodes[0], 0..30);
    caught_up(&cluster, &c, 0..30);
    let (lost, c, at, taking) = loop {
        all_in_sync(&cluster);
        let (lost, c, at) = led_elsewhere(&cluster);
        let s = &c.shards[at];
        let named = s.secondary_replicas().next().unwrap();
        let taking = replica_on(&cluster, named, &c, s);
        let secondary = taking.shard.replica().role == ReplicaRole::SecondaryReplica;
        if s.in_sync == s.placement && secondary {
            break (lost, c, at, taking);
        }
    };
    let s = c.shards[at].clone();
    let primary = replica_on(&cluster, cluster.nodes[lost].id(), &c, &s);
    eventually("the Shard at rest", || {
        let end = primary.shard.durable_seq();
        let (held, committed) = (taking.shard.durable_seq(), taking.shard.committed_seq());
        primary.shard.committed_seq() == end && held == end && committed == end
    });
    // Once the Secondary Replica holds more than it holds now, the answers to its asks are lost:
    // the one shipping the write reaches it, the one telling it the write committed does not.
    let rest = Arc::new(AtomicU64::new(u64::MAX));
    let (r, held) = (Arc::clone(&rest), Arc::clone(&taking));
    let address = cluster.nodes[lost].address();
    cluster.network.wrap(&address, move |inner| -> Handler {
        Arc::new(move |request: Vec<u8>| {
            let ask = call_name(&request).as_deref() == Some("ShipReplica");
            let answer = inner(request);
            let (r, held) = (Arc::clone(&r), Arc::clone(&held));
            Box::pin(async move {
                let answer = answer.await;
                let past = held.shard.durable_seq() > r.load(Ordering::SeqCst);
                if ask && past {
                    return Vec::new();
                }
                answer
            })
        })
    });
    rest.store(taking.shard.durable_seq(), Ordering::SeqCst);
    let i = doc_on(&c, at, 100);
    let (status, _, acked) = put_as(&cluster.nodes[lost].api, i, "last");
    assert_eq!(status, StatusCode::OK, "{acked}");
    let seq = acked["seq"].as_u64().unwrap();
    assert!(
        taking.shard.durable_seq() >= seq,
        "acknowledged, so held (CL2)"
    );
    assert!(
        taking.shard.committed_seq() < seq,
        "the Secondary Replica heard it committed"
    );
    cut_off(&cluster, cluster.nodes[lost].id());
    let taken = || taking.shard.replica().role == ReplicaRole::PrimaryReplica;
    eventually_within(Duration::from_secs(120), "the role taken", taken);
    std::thread::sleep(Duration::from_secs(2));
    // Whether a search through `n` flags the Shard and reads it committed through the write;
    // none unanswered, as another Shard failing over too may leave it on a loaded machine.
    let read = |n: usize| {
        let (status, found) = search_every(&cluster.nodes[n]);
        if status != StatusCode::OK {
            return None;
        }
        let freshness = found["freshness"].as_array().unwrap();
        let part = freshness.iter().find(|f| f["shard"] == s.shard_id);
        let committed = part.and_then(|f| f["committed_seq"].as_u64());
        let flagged = failover_flag(&found, s.shard_id);
        assert!(
            flagged != Some(false) || committed >= Some(seq),
            "through Node {n}, Shard {} read unflagged, committed through {committed:?}, without doc-{i} acknowledged at Seq {seq}: {found}",
            s.shard_id
        );
        Some((flagged == Some(true), committed >= Some(seq)))
    };
    let others: Vec<usize> = (0..3).filter(|n| *n != lost).collect();
    for n in &others {
        eventually("a search answered", || read(*n).is_some());
    }
    assert!(taking.shard.committed_seq() < seq, "below `min_in_sync`");
    cluster.network.heal();
    all_in_sync(&cluster);
    for n in &others {
        let fresh = || read(*n) == Some((false, true));
        eventually("answered unflagged, committed through the write", fresh);
    }
}

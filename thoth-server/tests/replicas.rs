//! Secondary Replicas (clustering design section 9, thoth-ng-6xc9.2): Nodes in one process, on
//! one in-memory network, each over its own data directory, driven through their HTTP API. A
//! Collection created with `replicas` above 1 has that many Replicas of each Shard, each on a
//! Node of its own; each Node opens those placed on it, the Secondary Replicas as such, and each
//! Secondary Replica follows its Primary Replica's Canonical log, listed as catching up. Nothing
//! waits on one.
mod common;

use axum::http::StatusCode;
use axum::Router;
use common::*;
use serde_json::{json, Value};
use std::collections::BTreeSet;
use std::path::Path;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, OnceLock};
use std::time::{Duration, Instant};
use thoth_engine::fs::RealFs;
use thoth_engine::manifest::{ReplicaRole, ReplicaState};
use thoth_engine::telemetry::Telemetry;
use thoth_server::admin;
use thoth_server::catalog::{replica_holder, Catalog, Collection, ShardRange};
use thoth_server::config::{Config, RaiseClusterLevel};
use thoth_server::coordinator::Coordinator;
use thoth_server::host::ShardHost;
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

/// A Node over `dir` on `network`, holding the tests' cluster key, Packs sealed within a tenth
/// of a second, its configuration then `tune`d.
fn node(dir: &Path, network: &Arc<InMemoryNetwork>, tune: fn(&mut Config)) -> Node {
    let mut config = config(dir);
    config.server.cluster_key_file = dir.join("cluster.key");
    std::fs::write(&config.server.cluster_key_file, "cluster-key-for-tests").unwrap();
    config.engine.log.seal_age = Duration::from_millis(100);
    config.engine.log.maintenance_interval = Duration::from_millis(50);
    tune(&mut config);
    config.validate().unwrap();
    let coordinator = Coordinator::open_on(Arc::new(RealFs), &config, Arc::clone(network));
    let coordinator = coordinator.unwrap();
    let started = admin::Started::new(OnceLock::new());
    let _ = started.set(Arc::clone(&coordinator));
    Node {
        api: thoth_server::http::router(Arc::clone(&coordinator)),
        admin: admin::router(started, Telemetry::new()),
        coordinator,
    }
}

/// A cluster: its network, its Nodes' directories, and its Nodes, each over its own.
struct Cluster {
    network: Arc<InMemoryNetwork>,
    dirs: Vec<tempfile::TempDir>,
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
        let nodes: Vec<Node> = dirs
            .iter()
            .map(|d| node(d.path(), &network, tune))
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
        let Node {
            mut coordinator,
            api,
            admin,
        } = self.nodes.remove(at);
        drop((api, admin));
        let start = Instant::now();
        loop {
            match Arc::try_unwrap(coordinator) {
                Ok(stopped) => return drop(stopped),
                Err(held) => coordinator = held,
            }
            assert!(start.elapsed() < Duration::from_secs(60), "still held");
            std::thread::sleep(Duration::from_millis(10));
        }
    }

    /// Starts again the Node stopped at `at`, over the `at`th directory: [`Self::stop`] and
    /// this keep each Node at its directory's place.
    fn start(&mut self, at: usize) {
        let up = node(self.dirs[at].path(), &self.network, self.tune);
        self.nodes.insert(at, up);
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

/// Writes documents `doc-{i}` for each `i` of `ids` through `node`, one batch, acknowledged.
fn write(node: &Node, ids: std::ops::Range<u64>) {
    let documents: Vec<Value> = ids.map(batch_article).collect();
    let body = json!({ "documents": documents }).to_string();
    let path = format!("{COLLECTIONS}/articles/documents");
    let (status, answer) = runtime().block_on(call(&node.api, "POST", &path, &body));
    assert_eq!(status, StatusCode::OK, "{answer}");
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

/// Waits until `holds` holds, for at most 60 s, `what` saying what it waits for.
fn eventually(what: &str, mut holds: impl FnMut() -> bool) {
    let start = Instant::now();
    while !holds() {
        assert!(start.elapsed() < Duration::from_secs(60), "{what}");
        std::thread::sleep(Duration::from_millis(20));
    }
}

/// Waits until each Secondary Replica of each Shard of `c` holds its Primary Replica's whole
/// log, the same documents of `ids` as it, and checks that each is a Secondary Replica under
/// the Catalog's Primary term.
fn caught_up(cluster: &Cluster, c: &Collection, ids: std::ops::Range<u64>) {
    for s in &c.shards {
        let primary = replica(&cluster.nodes[cluster.at(s.primary_replica.unwrap())], c, s);
        let secondary = ReplicaState {
            role: ReplicaRole::SecondaryReplica,
            primary_term: s.primary_term,
            ..Default::default()
        };
        for node in s.secondary_replicas() {
            let held = replica(&cluster.nodes[cluster.at(node)], c, s);
            assert_eq!(held.shard.replica(), secondary, "Shard {}", s.shard_id);
            let what = format!(
                "Shard {}'s Secondary Replica on {node} catches up",
                s.shard_id
            );
            eventually(&what, || {
                held.shard.durable_seq() == primary.shard.committed_seq()
            });
            for i in ids.clone() {
                let pk = format!("doc-{i}");
                if c.shard_of(pk.as_bytes()) != (s.shard_id - 1) as usize {
                    continue;
                }
                let got = primary.shard.get(pk.as_bytes()).unwrap();
                assert!(got.is_some(), "{pk}");
                // The durable Seq moves before the PK directory records the group (L6).
                eventually(&format!("{pk} on the Secondary Replica"), || {
                    held.shard.get(pk.as_bytes()).unwrap() == got
                });
            }
        }
    }
}

/// The holders of the retention pins `replica` holds.
fn pinned(replica: &ShardHost) -> BTreeSet<String> {
    let pins = replica.shard.retention_pins();
    pins.into_iter().map(|p| p.holder).collect()
}

fn no_change(_: &mut Config) {}

#[test]
fn each_secondary_replica_opens_as_one_and_follows_its_primary_replica_s_log_listed_catching_up() {
    let cluster = Cluster::of(3, no_change);
    let before = cluster.same();
    // Through a Node that is not the Leader: one change, each Shard on every Node.
    let collection = created(&cluster.nodes[2], &replicated(2, 3));
    assert_eq!(collection["replicas"], 3, "{collection}");
    let catalog = cluster.same();
    assert_eq!(catalog.version, before.version + 1);
    let c = catalog.collection(1, "articles").unwrap().clone();
    let all: BTreeSet<Uuid> = catalog.nodes.keys().copied().collect();
    let mut primaries = BTreeSet::new();
    for s in &c.shards {
        let primary = s.primary_replica.unwrap();
        let others: BTreeSet<Uuid> = s.secondary_replicas().collect();
        assert_eq!(s.placement, all, "Shard {}", s.shard_id);
        assert_eq!(others.len(), 2);
        assert!(!others.contains(&primary));
        // The In-sync set is the Primary Replica alone, for now.
        assert_eq!(s.in_sync, BTreeSet::from([primary]));
        primaries.insert(primary);
        // Its Primary Replica is one, and holds a retention pin for each Secondary Replica.
        let held = replica(&cluster.nodes[cluster.at(primary)], &c, s);
        assert_eq!(held.shard.replica().role, ReplicaRole::PrimaryReplica);
        let holders: BTreeSet<String> = others.iter().map(|n| replica_holder(*n)).collect();
        assert_eq!(pinned(&held), holders);
    }
    // The Primary Replicas are spread: each on the Node holding the fewest.
    assert_eq!(primaries.len(), 2);

    // Writes through any Node; each Secondary Replica comes to hold what its Primary Replica
    // does, appended as shipped, under the Catalog's Primary term.
    write(&cluster.nodes[0], 0..40);
    write(&cluster.nodes[1], 40..80);
    caught_up(&cluster, &c, 0..80);

    // Listed alike on every Node: each Shard's Primary Replica, its Secondary Replicas, catching
    // up, and its In-sync set, the Primary Replica alone.
    let listing = placement(&cluster.nodes[0]);
    for node in &cluster.nodes[1..] {
        assert_eq!(placement(node), listing);
    }
    let articles = &listing["collections"][0];
    assert_eq!(articles["replicas"], 3, "{articles}");
    for (listed, s) in articles["shards"].as_array().unwrap().iter().zip(&c.shards) {
        let primary = s.primary_replica.unwrap();
        let others: Vec<Uuid> = s.secondary_replicas().collect();
        assert_eq!(listed["primary_replica"], json!(primary), "{listed}");
        assert_eq!(listed["secondary_replicas"], json!(others), "{listed}");
        assert_eq!(listed["catching_up"], json!(others), "{listed}");
        assert_eq!(listed["in_sync"], json!([primary]), "{listed}");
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
    let drained = runtime().block_on(call(&cluster.nodes[0].admin, "POST", &drain, &body));
    assert_eq!(drained.0, StatusCode::OK, "{}", drained.1);
    let before = cluster.same();
    let body = replicated(1, 2);
    let create = call(&cluster.nodes[0].api, "POST", COLLECTIONS, &body);
    let (status, refusal) = runtime().block_on(create);
    assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE, "{refusal}");
    assert_eq!(cluster.same(), before);
}

#[test]
fn a_shipment_under_a_primary_term_below_the_secondary_replica_s_appends_nothing() {
    let cluster = Cluster::of(2, no_change);
    let created = created(&cluster.nodes[0], &replicated(1, 2));
    let c = cluster.same().collection(1, "articles").unwrap().clone();
    assert_eq!(created["replicas"], 2);
    let s = &c.shards[0];
    let node = s.secondary_replicas().next().unwrap();
    write(&cluster.nodes[0], 0..10);
    caught_up(&cluster, &c, 0..10);
    // The Secondary Replica is told a Primary term past its Primary Replica's: what that one
    // ships is refused, appending nothing.
    let held = replica(&cluster.nodes[cluster.at(node)], &c, s);
    let raised = ReplicaState {
        role: ReplicaRole::SecondaryReplica,
        primary_term: s.primary_term + 1,
        ..Default::default()
    };
    runtime().block_on(held.shard.set_replica(raised)).unwrap();
    let seq = held.shard.durable_seq();
    write(&cluster.nodes[0], 10..20);
    let primary = replica(
        &cluster.nodes[cluster.at(s.primary_replica.unwrap())],
        &c,
        s,
    );
    assert!(primary.shard.committed_seq() > seq);
    // Asked again at least once a second.
    std::thread::sleep(Duration::from_millis(2500));
    assert_eq!(held.shard.durable_seq(), seq);
}

#[test]
fn writes_wait_on_no_secondary_replica_and_one_restarted_reopens_and_catches_up() {
    let mut cluster = Cluster::of(2, no_change);
    created(&cluster.nodes[0], &replicated(1, 2));
    let c = cluster.same().collection(1, "articles").unwrap().clone();
    let s = c.shards[0].clone();
    let (primary, secondary) = (
        s.primary_replica.unwrap(),
        s.secondary_replicas().next().unwrap(),
    );
    write(&cluster.nodes[0], 0..10);
    caught_up(&cluster, &c, 0..10);
    // The Secondary Replica's Node out of reach, then stopped: writes are acknowledged as with
    // one Replica, and a later one too.
    let at = cluster.at(secondary);
    cluster.network.stop(&cluster.nodes[at].address());
    let p = cluster.at(primary);
    let started = Instant::now();
    write(&cluster.nodes[p], 10..20);
    assert!(
        started.elapsed() < Duration::from_secs(5),
        "{:?}",
        started.elapsed()
    );
    cluster.stop(at);
    write(&cluster.nodes[0], 20..30);
    // Restarted, it reopens its Secondary Replica as one, and it catches up.
    cluster.start(at);
    caught_up(&cluster, &c, 0..30);
    // The Primary Replica's Node restarted, a pin no Secondary Replica names, as one the
    // Catalog no longer lists, is released; the listed one is held still.
    let p = cluster.at(primary);
    let stray = replica_holder(Uuid::now_v7());
    replica(&cluster.nodes[p], &c, &s)
        .shard
        .take_retention_pin(&stray)
        .unwrap();
    cluster.stop(p);
    cluster.start(p);
    let held = replica(&cluster.nodes[p], &c, &s);
    assert_eq!(held.shard.replica().role, ReplicaRole::PrimaryReplica);
    assert_eq!(pinned(&held), BTreeSet::from([replica_holder(secondary)]));
    write(&cluster.nodes[p], 30..40);
    caught_up(&cluster, &c, 0..40);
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
    let dropping = runtime().block_on(call(&cluster.nodes[2].api, "DELETE", &path, ""));
    assert_eq!(dropping.0, StatusCode::ACCEPTED, "{}", dropping.1);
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

#[test]
fn a_move_of_a_shard_with_secondary_replicas_is_refused_changing_nothing() {
    let cluster = Cluster::of(3, no_change);
    created(&cluster.nodes[0], &replicated(1, 2));
    let before = cluster.same();
    let c = before.collection(1, "articles").unwrap();
    let s = &c.shards[0];
    let destination = (before.nodes.keys())
        .find(|n| !s.placement.contains(n))
        .unwrap();
    let body = json!({ "collection": c.id, "shard": s.shard_id, "destination": destination });
    let body = body.to_string();
    let start = call(&cluster.nodes[1].admin, "POST", "/cluster/moves", &body);
    let (status, refusal) = runtime().block_on(start);
    assert_eq!(status, StatusCode::CONFLICT, "{refusal}");
    assert_eq!(refusal["error"]["code"], "move_refused", "{refusal}");
    let message = refusal["error"]["message"].as_str().unwrap();
    assert!(message.contains("Secondary Replicas"), "{message}");
    assert_eq!(cluster.same(), before);
}

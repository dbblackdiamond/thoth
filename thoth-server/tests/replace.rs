//! Replacing the Replicas of a Node lost for good, then removing the Node (clustering design
//! section 13.4, thoth-ng-6xc9.11): Nodes in one process, on one in-memory network, each over
//! its own data directory, driven through their HTTP API.
mod common;

use axum::http::StatusCode;
use axum::Router;
use common::*;
use serde_json::{json, Value};
use std::path::Path;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, OnceLock};
use std::time::{Duration, Instant};
use thoth_engine::fs::RealFs;
use thoth_engine::telemetry::Telemetry;
use thoth_server::admin;
use thoth_server::catalog::{Catalog, Collection, ShardRange};
use thoth_server::config::{Config, RaiseClusterLevel};
use thoth_server::coordinator::Coordinator;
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

    /// Its cluster address, as its Catalog records it.
    fn address(&self) -> String {
        let catalog = self.coordinator.catalog();
        catalog.nodes[&self.id()].addr.cluster.clone().unwrap()
    }
}

/// A Node over `dir` on `network`, holding the tests' cluster key, Packs sealed within a tenth
/// of a second, a Primary Replica replaced 3 s after its Node goes silent, and a request
/// deadline of 20 s, so an add's start is held by its source within the call; then `tune`d.
fn node(dir: &Path, network: &Arc<InMemoryNetwork>, tune: fn(&mut Config)) -> Node {
    let mut config = config(dir);
    config.server.cluster_key_file = dir.join("cluster.key");
    std::fs::write(&config.server.cluster_key_file, "cluster-key-for-tests").unwrap();
    config.engine.log.seal_age = Duration::from_millis(100);
    config.engine.log.maintenance_interval = Duration::from_millis(50);
    config.server.primary_replica_timeout = Duration::from_secs(3);
    config.server.request_deadline = Duration::from_secs(20);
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

/// A cluster: its Nodes' directories and its Nodes. Dropped, it stops its Nodes before their
/// directories go.
struct Cluster {
    _dirs: Vec<tempfile::TempDir>,
    nodes: Vec<Node>,
}

impl Cluster {
    /// `n` Nodes, `tune`d, the first the Leader and the others joined to it; once each holds
    /// the same Catalog.
    fn of(n: usize, tune: fn(&mut Config)) -> Self {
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
        let cluster = Self { _dirs: dirs, nodes };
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

    /// `articles` as every Node reads it.
    fn articles(&self) -> Collection {
        self.same().collection(1, "articles").unwrap().clone()
    }

    /// Stops the Node of id `id` for good, and returns once its Coordinator is dropped.
    fn stop(&mut self, id: Uuid) {
        let at = self.nodes.iter().position(|n| n.id() == id).unwrap();
        let node = self.nodes.remove(at);
        drop((node.api, node.admin));
        assert!(stopped(node.coordinator, Duration::from_secs(60)), "held");
    }
}

impl Drop for Cluster {
    /// Stops every Node before its directory goes, at a test's end or a failure's unwind.
    fn drop(&mut self) {
        stop_all(self.nodes.drain(..).map(|n| n.coordinator));
    }
}

/// Waits until `holds` holds, for at most `bound`, `what` saying what it waits for: how long
/// it took.
fn until(bound: Duration, what: &str, mut holds: impl FnMut() -> bool) -> Duration {
    let start = Instant::now();
    while !holds() {
        assert!(start.elapsed() < bound, "{what}: not within {bound:?}");
        std::thread::sleep(Duration::from_millis(20));
    }
    start.elapsed()
}

/// [`until`], printing how long it took.
fn waited(bound: Duration, what: &str, holds: impl FnMut() -> bool) {
    println!("{what}: {:?}", until(bound, what, holds));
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

/// Writes documents `doc-{i}` for each `i` of `ids` through `node`, one batch, acknowledged:
/// under an Op id of its own, sent again under it while answered 504, as a client does.
fn write(node: &Node, ids: std::ops::Range<u64>) {
    static WRITES: AtomicU64 = AtomicU64::new(0);
    let op = format!("write-{}", WRITES.fetch_add(1, Ordering::SeqCst));
    let documents: Vec<Value> = ids.map(batch_article).collect();
    let body = json!({ "documents": documents }).to_string();
    let path = format!("{COLLECTIONS}/articles/documents");
    let start = Instant::now();
    loop {
        let headers = [("Op-Id", &*op)];
        let sent = send(&node.api, "POST", &path, &headers, &body);
        let (status, _, answer) = runtime().block_on(sent);
        if status != StatusCode::GATEWAY_TIMEOUT || start.elapsed() > Duration::from_secs(60) {
            assert_eq!(status, StatusCode::OK, "{answer}");
            return;
        }
    }
}

/// An admin call through `admin`, made again while it answers that its change's outcome is
/// unknown or not held yet, or that no Leader is known, as an operator would: each call here
/// can be repeated.
fn admin_call(admin: &Router, method: &str, path: &str, body: &str) -> (StatusCode, Value) {
    let start = Instant::now();
    loop {
        let (status, answer) = runtime().block_on(call(admin, method, path, body));
        let message = answer["error"]["message"].as_str().unwrap_or_default();
        let again = message.contains("the same call, made again, returns once it does")
            || message == "no Leader is known"
            || message.contains("has to forward request to: None, None")
            || message.contains("discarded on leader change")
            || message.contains("no Leader committed the change in time")
            || message.contains("no Leader answers");
        if !again || start.elapsed() > Duration::from_secs(120) {
            return (status, answer);
        }
        std::thread::sleep(Duration::from_millis(50));
    }
}

/// The error code and message of a refusal.
fn refused(answer: &Value) -> (&str, &str) {
    let error = &answer["error"];
    let message = error["message"].as_str().unwrap_or_default();
    (error["code"].as_str().unwrap_or_default(), message)
}

/// Waits until each document `doc-{i}` of `ids` reads through `api`, and every Replica of its
/// Shard holds it, as every Node reads `c`.
fn held_everywhere(cluster: &Cluster, c: &Collection, api: &Router, ids: std::ops::Range<u64>) {
    let minute = Duration::from_secs(60);
    for i in ids {
        let pk = format!("doc-{i}");
        // A get at a Primary Replica waits for the leases of its In-sync set (CL12).
        until(minute, &format!("{pk} read"), || {
            let read = runtime().block_on(send(api, "GET", &document(&pk), &[], ""));
            read.0 == StatusCode::OK
        });
        let s = &c.shards[c.shard_of(pk.as_bytes())];
        for node in &s.placement {
            let at = cluster.nodes.iter().position(|n| n.id() == *node).unwrap();
            let hosts = cluster.nodes[at].coordinator.replicas(c.id);
            let host = hosts.iter().find(|h| h.identity.shard_id == s.shard_id);
            let host = host.unwrap_or_else(|| panic!("{node} holds Shard {}", s.shard_id));
            // The committed Seq moves before the PK directory records the group (L6).
            let what = format!("{pk} on {node}'s Replica of Shard {}", s.shard_id);
            until(minute, &what, || {
                host.shard.get(pk.as_bytes()).unwrap().is_some()
            });
        }
    }
}

/// Clustering design section 13.4, the bead's acceptance: a Node holding a Primary Replica and
/// a Secondary Replica of a Collection of `replicas` 2 is stopped for good. Each of its Primary
/// Replicas is replaced and each of its Replicas leaves its In-sync set, but stays placed,
/// counted toward `replicas`, so the Leader adds none back. While it holds them, its removal is
/// refused, naming the replace call. Each of its Replicas replaced by that call, no Node named,
/// every Shard is back at `replicas`, all in sync, the lost Node in no Placement; it is then
/// removed, its seat as a voter going to the Node that did not vote, and every acknowledged
/// write, before the loss and after it, reads, held by every Replica of its Shard. Before the
/// loss, the call is refused without a management key, for the Replica of the In-sync set on
/// the Node up, which a Move moves, and for its Primary Replica, changing nothing.
#[test]
fn a_lost_node_s_replicas_replaced_elsewhere_bring_each_shard_back_to_replicas_in_sync_and_the_node_is_then_removed(
) {
    let mut cluster = Cluster::of(4, |_| {});
    created(&cluster.nodes[0], &{
        let mut decl = articles(4);
        decl["replicas"] = json!(2);
        decl.to_string()
    });
    let in_sync = |c: &Collection| c.shards.iter().all(|s| s.in_sync == s.placement);
    waited(Duration::from_secs(120), "every Replica in sync", || {
        in_sync(&cluster.articles())
    });
    write(&cluster.nodes[0], 0..40);
    let c = cluster.articles();
    // A voter that does not lead: Node 0, which the cluster started on, leads, and Nodes 1 and
    // 2 vote. The Placement rule gives each of the four Nodes one Primary Replica and one
    // Secondary Replica.
    let primary_of = |id: Uuid| c.shards.iter().find(|s| s.primary_replica == Some(id));
    let secondary_of =
        |id: Uuid| (c.shards.iter()).find(|s| s.secondary_replicas().any(|n| n == id));
    let lost = cluster.nodes[1].id();
    let led = primary_of(lost)
        .expect("a Primary Replica on Node 1")
        .shard_id;
    let followed = secondary_of(lost)
        .expect("a Secondary Replica on Node 1")
        .shard_id;
    let admin = cluster.nodes[0].admin.clone();
    let path = |shard: u32| {
        format!(
            "/cluster/collections/{}/shards/{shard}/replicas/{lost}/replace",
            c.id
        )
    };

    // Refused while its Node lives, changing nothing.
    let placed = |c: &Collection| {
        let shards = c.shards.iter();
        let placed = shards.map(|s| (s.placement.clone(), s.primary_replica, s.moving.clone()));
        placed.collect::<Vec<_>>()
    };
    let before = placed(&c);
    for (key, status) in [
        (None, StatusCode::UNAUTHORIZED),
        (Some(DOCUMENT_KEY), StatusCode::FORBIDDEN),
    ] {
        let replace = path(followed);
        let called = call_as(&admin, key, "POST", &replace, &[], "");
        let (got, answer) = runtime().block_on(called);
        assert_eq!(got, status, "{answer}");
    }
    let (status, answer) = admin_call(&admin, "POST", &path(followed), "");
    let (code, message) = refused(&answer);
    assert_eq!(
        (status, code),
        (StatusCode::CONFLICT, "move_refused"),
        "{answer}"
    );
    assert!(message.contains("In-sync set") && message.contains("POST /cluster/moves"));
    let (status, answer) = admin_call(&admin, "POST", &path(led), "");
    let (code, message) = refused(&answer);
    assert_eq!(
        (status, code),
        (StatusCode::CONFLICT, "move_refused"),
        "{answer}"
    );
    assert!(message.contains("Primary Replica"), "{answer}");
    assert_eq!(placed(&cluster.articles()), before);

    // Lost for good: its Primary Replica replaced, each of its Replicas out of its In-sync set.
    cluster.stop(lost);
    waited(
        Duration::from_secs(120),
        "each Replica of the lost Node out of its In-sync set, its Primary Replica replaced",
        || {
            let c = cluster.articles();
            let out =
                |s: &ShardRange| s.primary_replica != Some(lost) && !s.in_sync.contains(&lost);
            c.shards.iter().all(out)
        },
    );
    // Still placed, so counted toward `replicas`: the Leader adds nothing (thoth-ng-6xc9.32).
    let c = cluster.articles();
    let on_lost: Vec<u32> = (c.shards.iter())
        .filter(|s| s.placement.contains(&lost))
        .map(|s| s.shard_id)
        .collect();
    assert_eq!(on_lost, [led.min(followed), led.max(followed)], "{c:#?}");
    assert!(c.shards.iter().all(|s| s.placement.len() == 2), "{c:#?}");
    write(&cluster.nodes[0], 40..60);

    // Its removal is refused while it holds Replicas, naming them and the replace call.
    let drain = format!("/cluster/nodes/{lost}/drain");
    let (status, answer) = admin_call(&admin, "POST", &drain, "");
    assert_eq!(status, StatusCode::OK, "{answer}");
    let node = format!("/cluster/nodes/{lost}");
    let (status, answer) = admin_call(&admin, "DELETE", &node, "");
    let (code, message) = refused(&answer);
    assert_eq!(
        (status, code),
        (StatusCode::CONFLICT, "remove_refused"),
        "{answer}"
    );
    for shard in &on_lost {
        assert!(message.contains(&format!("Shard {shard}")), "{answer}");
    }
    assert!(message.contains("/replace"), "{answer}");

    // Each replaced, on the Node the Placement rule picks.
    for shard in &on_lost {
        let (status, answer) = admin_call(&admin, "POST", &path(*shard), "");
        assert_eq!(status, StatusCode::OK, "{answer}");
        let listed = &answer["collections"][0]["shards"][(*shard - 1) as usize]["moving"];
        let under_way = listed["adds"] == true && listed["replaces"] == json!(lost);
        assert!(listed.is_null() || under_way, "{answer}");
    }
    waited(
        Duration::from_secs(300),
        "every Shard back at `replicas`, all in sync, the lost Node in no Placement",
        || {
            let c = cluster.articles();
            let back = |s: &ShardRange| {
                s.placement.len() == 2 && s.moving.is_none() && !s.placement.contains(&lost)
            };
            c.shards.iter().all(back) && in_sync(&c)
        },
    );
    // Made again, answered as replaced, changing nothing.
    let c = cluster.articles();
    let (status, answer) = admin_call(&admin, "POST", &path(led), "");
    assert_eq!(status, StatusCode::OK, "{answer}");
    assert_eq!(placed(&cluster.articles()), placed(&c));

    // Then removed, its seat going to the Node that did not vote.
    let (status, answer) = admin_call(&admin, "DELETE", &node, "");
    assert_eq!(status, StatusCode::OK, "{answer}");
    let listed = answer["nodes"].as_array().unwrap();
    assert!(listed.iter().all(|n| n["id"] != json!(lost)), "{answer}");
    waited(Duration::from_secs(60), "three voters seated", || {
        let catalog = cluster.same();
        let voters = catalog.nodes.values().filter(|n| n.voter).count();
        !catalog.nodes.contains_key(&lost) && voters == 3
    });

    // Every acknowledged write reads, held by every Replica of its Shard.
    let (c, start) = (cluster.articles(), Instant::now());
    let api = cluster.nodes[0].api.clone();
    held_everywhere(&cluster, &c, &api, 0..60);
    println!(
        "every acknowledged write read and held by every Replica: {:?}",
        start.elapsed()
    );
}

/// Below cluster level 0.0.4 the call is refused, 409 `level_refused`, nothing proposed.
#[test]
fn a_replace_below_cluster_level_0_0_4_is_refused_proposing_nothing() {
    fn manual(config: &mut Config) {
        config.server.raise_cluster_level = RaiseClusterLevel::Manual;
    }
    let cluster = Cluster::of(1, manual);
    created(&cluster.nodes[0], &articles(1).to_string());
    let before = cluster.same();
    let c = before.collection(1, "articles").unwrap();
    let (id, node) = (c.id, cluster.nodes[0].id());
    let path = format!("/cluster/collections/{id}/shards/1/replicas/{node}/replace");
    let (status, answer) = admin_call(&cluster.nodes[0].admin, "POST", &path, "");
    let refusal = (status, refused(&answer).0);
    assert_eq!(refusal, (StatusCode::CONFLICT, "level_refused"), "{answer}");
    assert_eq!(cluster.same(), before);
}

//! A Shard whose In-sync set is smaller than its Collection's `replicas` is reported, so an
//! operator knows its redundancy is reduced (clustering design section 13, thoth-ng-6xc9.10):
//! counted by `thoth_cluster_shards_below_replicas`, named in `/readyz`'s body, which stays 200,
//! and marked `below_replicas` in `GET /cluster/placement`. Three Nodes in one process, on one
//! in-memory network, under the default settings.
mod common;

use axum::http::StatusCode;
use axum::Router;
use common::*;
use serde_json::{json, Value};
use std::collections::BTreeSet;
use std::sync::{Arc, OnceLock};
use std::time::{Duration, Instant};
use thoth_engine::fs::RealFs;
use thoth_engine::telemetry::Telemetry;
use thoth_server::admin;
use thoth_server::catalog::{ShardRange, SHARDS_BELOW_REPLICAS};
use thoth_server::coordinator::Coordinator;
use thoth_server::transport::{Faults, InMemoryNetwork};
use uuid::Uuid;

/// A Node: its Coordinator and its two ports.
struct Node {
    coordinator: Arc<Coordinator>,
    api: Router,
    admin: Router,
}

/// Three Nodes, the first the Leader. Dropped, it stops its Nodes before their directories go.
struct Cluster {
    network: Arc<InMemoryNetwork>,
    nodes: Vec<Node>,
    _dirs: Vec<tempfile::TempDir>,
}

impl Cluster {
    fn of_three() -> Self {
        global_telemetry();
        let network = InMemoryNetwork::new(0, Faults::default());
        let dirs: Vec<_> = (0..3).map(|_| tempfile::tempdir().unwrap()).collect();
        let nodes: Vec<Node> = (dirs.iter())
            .map(|dir| {
                let mut config = config(dir.path());
                config.server.cluster_key_file = dir.path().join("cluster.key");
                std::fs::write(&config.server.cluster_key_file, "cluster-key-for-tests").unwrap();
                config.validate().unwrap();
                let node = Coordinator::open_on(Arc::new(RealFs), &config, Arc::clone(&network));
                let coordinator = node.unwrap();
                let started = admin::Started::new(OnceLock::new());
                let _ = started.set(Arc::clone(&coordinator));
                Node {
                    api: thoth_server::http::router(Arc::clone(&coordinator)),
                    admin: admin::router(started, Telemetry::new()),
                    coordinator,
                }
            })
            .collect();
        let leader = address(&nodes[0]);
        for node in &nodes[1..] {
            runtime()
                .block_on(node.coordinator.join(leader.clone()))
                .unwrap();
        }
        Self {
            network,
            nodes,
            _dirs: dirs,
        }
    }

    /// The Node of id `id`.
    fn at(&self, id: Uuid) -> &Node {
        self.nodes
            .iter()
            .find(|n| n.coordinator.node_id() == id)
            .unwrap()
    }
}

impl Drop for Cluster {
    /// Stops every Node before `_dirs` goes, at a test's end or a failure's unwind.
    fn drop(&mut self) {
        stop_all(self.nodes.drain(..).map(|n| n.coordinator));
    }
}

/// `node`'s cluster address, as its Catalog records it.
fn address(node: &Node) -> String {
    let catalog = node.coordinator.catalog();
    let id = node.coordinator.node_id();
    catalog.nodes[&id].addr.cluster.clone().unwrap()
}

/// Waits until `holds` holds, for at most `bound`, `what` saying what it waits for; prints how
/// long it waited.
fn waited(what: &str, bound: Duration, mut holds: impl FnMut() -> bool) {
    let start = Instant::now();
    while !holds() {
        assert!(start.elapsed() < bound, "{what}, past {bound:?}");
        std::thread::sleep(Duration::from_millis(20));
    }
    println!("{what}: {:?}", start.elapsed());
}

/// The first Shard of `articles` as `node`'s Catalog holds it.
fn shard(node: &Node) -> ShardRange {
    let catalog = node.coordinator.catalog();
    catalog.collection(1, "articles").unwrap().shards[0].clone()
}

/// `GET /readyz` on `node`'s admin port, without a key.
fn ready(node: &Node) -> (StatusCode, Value) {
    runtime().block_on(call_as(&node.admin, None, "GET", "/readyz", &[], ""))
}

/// The first Shard of `articles` as `node`'s `GET /cluster/placement` lists it.
fn listed(node: &Node) -> Value {
    let listing = call_as(&node.admin, None, "GET", "/cluster/placement", &[], "");
    let (status, listing) = runtime().block_on(listing);
    assert_eq!(status, StatusCode::OK, "{listing}");
    listing["collections"][0]["shards"][0].clone()
}

/// With one Replica of a `replicas` 2 Shard cut off and removed from the In-sync set, the
/// gauge counts the Shard, readiness names it and stays 200, and the Placement marks it; once
/// the Replica is reached again and re-enters the set, all three clear.
#[test]
fn a_shard_whose_in_sync_set_is_below_its_replicas_is_counted_named_by_readiness_and_marked_in_the_placement(
) {
    let cluster = Cluster::of_three();
    let mut decl = articles(1);
    decl["replicas"] = json!(2);
    let decl = decl.to_string();
    waited("created", Duration::from_secs(120), || {
        let create = call(&cluster.nodes[0].api, "POST", COLLECTIONS, &decl);
        let (status, answer) = runtime().block_on(create);
        if status != StatusCode::CREATED {
            assert_eq!(answer["error"]["code"], "cluster_unavailable", "{answer}");
        }
        status == StatusCode::CREATED
    });
    let whole = |s: &ShardRange| s.in_sync.len() == 2 && s.in_sync == s.placement;
    waited(
        "both Replicas in sync on every Node",
        Duration::from_secs(120),
        || cluster.nodes.iter().all(|n| whole(&shard(n))),
    );
    let catalog = cluster.nodes[0].coordinator.catalog();
    let c = catalog.collection(1, "articles").unwrap().clone();
    let id = c.id.to_string();
    let gauge = || {
        let snapshot = global_telemetry().snapshot();
        snapshot.gauge(SHARDS_BELOW_REPLICAS, &[("collection", id.as_str())])
    };
    // Whole: nothing reported. Each Node sets the gauge once it applied a change, after its
    // Catalog shows it, so the gauge is waited for.
    waited("the gauge at 0", Duration::from_secs(60), || {
        gauge() == Some(0.0)
    });
    for node in &cluster.nodes {
        let (status, body) = ready(node);
        assert_eq!(status, StatusCode::OK, "{body}");
        assert_eq!(body.get("below_replicas"), None, "{body}");
        assert_eq!(listed(node)["below_replicas"], false);
    }

    // The Secondary Replica's Node cut off from both others: removed from the set.
    let s = &c.shards[0];
    let (primary, secondary) = (s.primary_replica.unwrap(), s.secondary_replicas().next());
    let secondary = secondary.unwrap();
    let cut = address(cluster.at(secondary));
    for node in cluster.nodes.iter().filter(|n| address(n) != cut) {
        cluster.network.partition(&cut, &address(node));
    }
    let reached: Vec<&Node> = (cluster.nodes.iter())
        .filter(|n| n.coordinator.node_id() != secondary)
        .collect();
    let alone = BTreeSet::from([primary]);
    // The lease's silence and the lag timeout, 9 s with the default settings, and a Leader
    // elected first when the cut Node led.
    waited(
        "the cut Replica removed, on every Node reached",
        Duration::from_secs(120),
        || reached.iter().all(|n| shard(n).in_sync == alone),
    );
    waited(
        "the Shard counted below replicas",
        Duration::from_secs(60),
        || gauge() == Some(1.0),
    );
    let named = json!({
        "count": 1,
        "shards": [ { "collection": "articles", "collection_id": id, "shard": 1, "in_sync": 1, "replicas": 2 } ]
    });
    for node in &reached {
        let (status, body) = ready(node);
        assert_eq!(status, StatusCode::OK, "{body}");
        assert_eq!(body["ready"], true, "{body}");
        assert_eq!(body["below_replicas"], named, "{body}");
        let listed = listed(node);
        assert_eq!(listed["below_replicas"], true, "{listed}");
        assert_eq!(listed["catching_up"], json!([secondary]), "{listed}");
    }

    // Reached again, it re-enters the set by itself: nothing reported any more.
    cluster.network.heal();
    waited(
        "both Replicas in sync again on every Node",
        Duration::from_secs(120),
        || cluster.nodes.iter().all(|n| whole(&shard(n))),
    );
    waited("the gauge cleared", Duration::from_secs(60), || {
        gauge() == Some(0.0)
    });
    for node in &cluster.nodes {
        let (status, body) = ready(node);
        assert_eq!(status, StatusCode::OK, "{body}");
        assert_eq!(body.get("below_replicas"), None, "{body}");
        assert_eq!(listed(node)["below_replicas"], false);
    }
}

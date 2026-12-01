//! Placement decided at creation (clustering design section 6.4): Nodes in one process, on one
//! in-memory network, each over its own data directory. A create on any Node is one Catalog
//! change the Leader commits, checked and placed when applied, and the Placement is listed
//! without a key, alike on every Node.
mod common;

use axum::http::StatusCode;
use axum::Router;
use common::*;
use serde_json::{json, Value};
use std::collections::BTreeSet;
use std::path::Path;
use std::sync::{Arc, OnceLock};
use std::time::{Duration, Instant};
use thoth_engine::fs::RealFs;
use thoth_engine::telemetry::Telemetry;
use thoth_server::admin;
use thoth_server::catalog::{
    shard_ranges, Catalog, CatalogError, CatalogStore, Change, Cluster, Collection, CollectionState,
};
use thoth_server::coordinator::Coordinator;
use thoth_server::transport::{Faults, InMemoryNetwork};
use uuid::Uuid;

/// A Node: its Coordinator and its two ports.
struct Node {
    coordinator: Arc<Coordinator>,
    api: Router,
    admin: Router,
}

/// A Node over `dir` on `network`, holding the tests' cluster key.
fn node(dir: &Path, network: &Arc<InMemoryNetwork>) -> Node {
    let mut config = config(dir);
    config.server.cluster_key_file = dir.join("cluster.key");
    std::fs::write(&config.server.cluster_key_file, "cluster-key-for-tests").unwrap();
    let coordinator = Coordinator::open_on(Arc::new(RealFs), &config, Arc::clone(network));
    let coordinator = Arc::new(coordinator.unwrap());
    let started = admin::Started::new(OnceLock::new());
    let _ = started.set(Arc::clone(&coordinator));
    Node {
        api: thoth_server::http::router(Arc::clone(&coordinator)),
        admin: admin::router(started, Telemetry::new()),
        coordinator,
    }
}

/// `n` Nodes, the first the Leader and the others joined to it, on directories of their own;
/// once each holds the same Catalog.
fn cluster(n: usize) -> (Vec<tempfile::TempDir>, Vec<Node>) {
    let network = InMemoryNetwork::new(0, Faults::default());
    let dirs: Vec<_> = (0..n).map(|_| tempfile::tempdir().unwrap()).collect();
    let nodes: Vec<Node> = dirs.iter().map(|d| node(d.path(), &network)).collect();
    let leader = nodes[0].coordinator.catalog();
    let address = leader
        .nodes
        .values()
        .next()
        .unwrap()
        .addr
        .cluster
        .clone()
        .unwrap();
    runtime().block_on(async {
        for node in &nodes[1..] {
            let body = json!({ "address": address }).to_string();
            let joined = call(&node.admin, "POST", "/cluster/join", &body).await;
            assert_eq!(joined.0, StatusCode::OK, "{}", joined.1);
        }
    });
    same(&nodes);
    (dirs, nodes)
}

/// Waits until every Node reads the same Catalog, and returns it.
fn same(nodes: &[Node]) -> Arc<Catalog> {
    let start = Instant::now();
    loop {
        let read: Vec<Arc<Catalog>> = nodes.iter().map(|n| n.coordinator.catalog()).collect();
        if read.iter().all(|c| *c == read[0]) {
            return Arc::clone(&read[0]);
        }
        assert!(start.elapsed() < Duration::from_secs(10), "{read:#?}");
        std::thread::sleep(Duration::from_millis(10));
    }
}

/// The Placement listing of `node`'s admin port, read without a key.
async fn placement(node: &Node) -> Value {
    let listed = call_as(&node.admin, None, "GET", "/cluster/placement", &[], "").await;
    assert_eq!(listed.0, StatusCode::OK, "{}", listed.1);
    listed.1
}

#[test]
fn a_create_on_any_node_is_one_change_the_leader_decides_which_spreads_its_shards() {
    let (_dirs, nodes) = cluster(4);
    let before = same(&nodes);
    runtime().block_on(async {
        // On the last Node, which is not the Leader.
        let created = call(&nodes[3].api, "POST", COLLECTIONS, &articles(4).to_string()).await;
        assert_eq!(created.0, StatusCode::CREATED, "{}", created.1);
    });
    // One change, the same on every Node.
    let catalog = same(&nodes);
    assert_eq!(catalog.version, before.version + 1);
    // Each Node is placed one Shard: its one Replica, the Primary Replica at Primary term 0,
    // and the In-sync set.
    let shards = &catalog.collections[0].shards;
    let mut placed = BTreeSet::new();
    for s in shards {
        let only = BTreeSet::from([s.primary_replica.unwrap()]);
        assert_eq!(
            (&s.placement, &s.in_sync, s.primary_term),
            (&only, &only, 0)
        );
        placed.extend(only);
    }
    let all: BTreeSet<Uuid> = catalog.nodes.keys().copied().collect();
    assert_eq!((shards.len(), placed), (4, all));

    // Listed without a key, alike on every Node.
    runtime().block_on(async {
        let listing = placement(&nodes[0]).await;
        for node in &nodes[1..] {
            assert_eq!(placement(node).await, listing);
        }
        assert_eq!(listing["version"], catalog.version);
        let articles = &listing["collections"][0];
        assert_eq!(
            (&articles["name"], &articles["state"]),
            (&json!("articles"), &json!("active"))
        );
        let listed = &articles["shards"][0];
        let shard = &shards[0];
        let node = shard.primary_replica.unwrap().to_string();
        assert_eq!(listed["shard_id"], 1);
        assert_eq!(listed["placement"], json!([node]));
        assert_eq!(listed["primary_replica"], node);
        assert_eq!(listed["primary_term"], 0);
        assert_eq!(listed["in_sync"], json!([node]));
    });
}

/// `name` declared with `fields`, as a create request.
fn named(name: &str, fields: Value) -> String {
    json!({ "name": name, "fields": fields }).to_string()
}

/// Creates `one` on the second Node and `other` on the third at once: one is created, and the
/// other refused with `code`, whichever Node got there first.
fn race(nodes: &[Node], (one, other): (&str, &str), code: &str) {
    let answers = runtime().block_on(async {
        let (a, b) = tokio::join!(
            call(&nodes[1].api, "POST", COLLECTIONS, one),
            call(&nodes[2].api, "POST", COLLECTIONS, other),
        );
        [a, b]
    });
    let statuses: BTreeSet<StatusCode> = answers.iter().map(|a| a.0).collect();
    let expected = BTreeSet::from([StatusCode::CREATED, StatusCode::CONFLICT]);
    assert_eq!(statuses, expected, "{answers:?}");
    let refused = answers
        .iter()
        .find(|a| a.0 == StatusCode::CONFLICT)
        .unwrap();
    assert_eq!(refused.1["error"]["code"], code, "{answers:?}");
}

#[test]
fn a_name_taken_or_a_tenant_over_its_limit_is_refused_alike_on_every_node() {
    // The tests' configuration lets a Tenant hold two Collections.
    let (_dirs, nodes) = cluster(3);
    // The same name, two declarations, on two Nodes at once.
    let filter = named("x", json!({ "lang": { "filter": true } }));
    let text = named("x", json!({ "lang": { "text": {} } }));
    race(&nodes, (&filter, &text), "collection_exists");
    // Two more names at once: only one fits.
    let (y, z) = (named("y", json!({})), named("z", json!({})));
    race(&nodes, (&y, &z), "collection_limit");
    assert_eq!(same(&nodes).collections.len(), 2);
}

/// A create of `name` on a Tenant that may hold `max_collections`.
fn create(name: &str, max_collections: u32) -> Change {
    let collection = Collection {
        tenant_id: 1,
        name: name.into(),
        id: Uuid::now_v7(),
        state: CollectionState::Active,
        shards: shard_ranges(2),
        fields: Default::default(),
        dropped_fields: Default::default(),
        field_ids: Some(Default::default()),
        version: 0,
    };
    Change::Create {
        collection,
        max_collections,
    }
}

#[test]
fn a_change_through_a_node_that_is_not_the_leader_is_applied_or_refused_alike() {
    let network = InMemoryNetwork::new(0, Faults::default());
    let dirs: Vec<_> = (0..3).map(|_| tempfile::tempdir().unwrap()).collect();
    let key = Some(blake3::hash(b"cluster-key-for-tests"));
    let cluster = || Cluster {
        network: network.keyed(key),
        key,
        offers: Arc::default(),
    };
    let open = |dir: &tempfile::TempDir| {
        CatalogStore::open(Arc::new(RealFs), dir.path(), Default::default(), cluster()).unwrap()
    };
    let stores: Vec<CatalogStore> = dirs.iter().map(open).collect();
    let leader = stores[0].snapshot();
    let address = leader
        .nodes
        .values()
        .next()
        .unwrap()
        .addr
        .cluster
        .clone()
        .unwrap();
    for store in &stores[1..] {
        store.join(&address).unwrap();
    }
    // Through a Node that is not the Leader: applied there once it returns.
    let version = stores[1].commit(create("a", 2)).unwrap();
    assert_eq!(stores[1].snapshot().version, version);
    // A name taken, and a Tenant at its limit: refused through every Node, changing nothing.
    for store in &stores {
        for change in [create("a", 2), create("b", 1)] {
            let refused = store.commit(change);
            assert!(
                matches!(refused, Err(CatalogError::Refused(_))),
                "{refused:?}"
            );
            assert_eq!(store.snapshot().version, version);
        }
    }
    let start = Instant::now();
    while stores.iter().any(|s| s.snapshot() != stores[1].snapshot()) {
        assert!(start.elapsed() < Duration::from_secs(10));
        std::thread::sleep(Duration::from_millis(10));
    }
}

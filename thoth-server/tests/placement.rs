//! Placement decided at creation (clustering design section 6.4): Nodes in one process, on one
//! in-memory network, each over its own data directory. A create on any Node is one Catalog
//! change the Leader commits, checked and placed when applied, and the Placement is listed
//! without a key, alike on every Node. Each Node opens the Replicas the Catalog places on it,
//! and a create returns once every one is open (clustering design section 5.3).
mod common;

use axum::http::StatusCode;
use axum::Router;
use common::*;
use serde_json::{json, Value};
use std::collections::BTreeSet;
use std::path::Path;
use std::sync::{Arc, OnceLock};
use std::time::{Duration, Instant};
use thoth_engine::fs::{FaultFs, Fs, OpKind, RealFs};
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
    node_on(Arc::new(RealFs), dir, network, Duration::from_secs(30))
}

/// [`node`], its files through `fs`, with `deadline` as its request deadline.
fn node_on(
    fs: Arc<dyn Fs>,
    dir: &Path,
    network: &Arc<InMemoryNetwork>,
    deadline: Duration,
) -> Node {
    let mut config = config(dir);
    config.server.request_deadline = deadline;
    config.server.cluster_key_file = dir.join("cluster.key");
    std::fs::write(&config.server.cluster_key_file, "cluster-key-for-tests").unwrap();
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

/// `n` Nodes, the first the Leader and the others joined to it, on directories of their own;
/// once each holds the same Catalog.
fn cluster(n: usize) -> (Vec<tempfile::TempDir>, Vec<Node>) {
    let network = InMemoryNetwork::new(0, Faults::default());
    let dirs: Vec<_> = (0..n).map(|_| tempfile::tempdir().unwrap()).collect();
    let nodes: Vec<Node> = dirs.iter().map(|d| node(d.path(), &network)).collect();
    joined(&nodes);
    (dirs, nodes)
}

/// Joins every Node of `nodes` but the first to the first's cluster, and waits until each
/// holds the same Catalog.
fn joined(nodes: &[Node]) {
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
    same(nodes);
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

/// Stops `node`, and returns once its Coordinator is dropped, so its data directory opens again.
fn stop(node: Node) {
    let Node {
        mut coordinator,
        api,
        admin,
    } = node;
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

/// The Shards of Collection `id` whose Replicas the data directory `dir` holds.
fn held(dir: &Path, id: Uuid) -> BTreeSet<u32> {
    let names = std::fs::read_dir(dir.join("collections").join(id.to_string()));
    (names.into_iter().flatten().flatten())
        .filter_map(|e| e.file_name().to_str()?.strip_prefix("shard-")?.parse().ok())
        .collect()
}

/// Checks that each Node holds an open Replica of exactly the Shards of Collection `id` the
/// Catalog places on it, its directory over `dirs`; returns the Catalog.
fn holds_what_is_placed(dirs: &[tempfile::TempDir], nodes: &[Node], id: Uuid) -> Arc<Catalog> {
    let catalog = same(nodes);
    let c = catalog.collections.iter().find(|c| c.id == id).unwrap();
    let mut all = BTreeSet::new();
    for (dir, node) in dirs.iter().zip(nodes) {
        let here = node.coordinator.node_id();
        let placed: BTreeSet<u32> = (c.shards.iter())
            .filter(|s| s.placement.contains(&here))
            .map(|s| s.shard_id)
            .collect();
        assert_eq!(held(dir.path(), id), placed, "Node {here}");
        assert_eq!(node.coordinator.not_open(), [], "Node {here}");
        for shard in &placed {
            let open = shard_open(global_telemetry(), &id.to_string(), *shard);
            assert_eq!(open, Some(1.0), "Shard {shard} on Node {here}");
        }
        all.extend(placed);
    }
    assert_eq!(all.len(), c.shards.len(), "every Shard is placed once");
    catalog
}

/// Sends the create `body` to `node` until it answers 201, as a client does after the 503 of a
/// placed Node that has not opened its Replicas yet, or a 504; returns the Collection.
fn created(node: &Node, body: &str) -> Value {
    let start = Instant::now();
    loop {
        let (status, answer) = runtime().block_on(call(&node.api, "POST", COLLECTIONS, body));
        if status == StatusCode::CREATED {
            return answer;
        }
        let code = answer["error"]["code"].as_str();
        assert!(
            matches!(code, Some("cluster_unavailable" | "deadline")),
            "{answer}"
        );
        assert!(start.elapsed() < Duration::from_secs(120), "{answer}");
    }
}

fn id_of(collection: &Value) -> Uuid {
    collection["id"].as_str().unwrap().parse().unwrap()
}

#[test]
fn each_node_opens_exactly_the_replicas_placed_on_it_and_reconciling_again_changes_nothing() {
    global_telemetry();
    let network = InMemoryNetwork::new(0, Faults::default());
    let dirs: Vec<_> = (0..2).map(|_| tempfile::tempdir().unwrap()).collect();
    let mut nodes: Vec<Node> = dirs.iter().map(|d| node(d.path(), &network)).collect();
    joined(&nodes);
    // On the Node that is not the Leader. Once it returns, each Node holds its two Replicas
    // open, and no other.
    let articles = articles(4).to_string();
    let first = created(&nodes[1], &articles);
    let id = id_of(&first);
    let catalog = holds_what_is_placed(&dirs, &nodes, id);
    // A search through either Node reaches the Shards of both: each Shard answers for its part.
    let path = format!("{COLLECTIONS}/articles/search");
    for node in &nodes {
        let search = call(&node.api, "POST", &path, r#"{"top_k": 1}"#);
        let (status, body) = runtime().block_on(search);
        assert_eq!(status, StatusCode::OK, "{body}");
        assert_eq!(body["freshness"].as_array().unwrap().len(), 4, "{body}");
    }
    // Reconciled again at each Node's start, the Leader's last: nothing changes, and the same
    // create returns the same Collection.
    for at in [1, 0] {
        stop(nodes.remove(at));
        nodes.insert(at, node(dirs[at].path(), &network));
    }
    assert_eq!(holds_what_is_placed(&dirs, &nodes, id), catalog);
    for node in &nodes {
        assert_eq!(created(node, &articles), first);
    }
    assert_eq!(holds_what_is_placed(&dirs, &nodes, id), catalog);
}

#[test]
fn with_a_placed_node_down_a_create_times_out_committed_and_the_node_opens_its_replicas_on_return()
{
    global_telemetry();
    let network = InMemoryNetwork::new(0, Faults::default());
    let dirs: Vec<_> = (0..2).map(|_| tempfile::tempdir().unwrap()).collect();
    let deadline = Duration::from_secs(4);
    let up = |at: usize| node_on(Arc::new(RealFs), dirs[at].path(), &network, deadline);
    let mut nodes = vec![up(0), up(1)];
    joined(&nodes);
    // A first Collection's one Shard is placed on one Node; the other stops.
    created(&nodes[0], &json!({ "name": "first" }).to_string());
    let first = same(&nodes).collections[0].clone();
    let holder = first.shards[0].primary_replica.unwrap();
    let down = (nodes.iter().position(|n| n.coordinator.node_id() != holder)).unwrap();
    let down_id = nodes[down].coordinator.node_id();
    stop(nodes.remove(down));
    // The next one's Shard is placed on the Node that is down: the create waits for it until
    // nine tenths of the request deadline, then answers 503 with the change committed.
    let (started, articles) = (Instant::now(), articles(1).to_string());
    let create = call(&nodes[0].api, "POST", COLLECTIONS, &articles);
    let (status, body) = runtime().block_on(create);
    assert!(started.elapsed() >= deadline * 9 / 10, "{body}");
    assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE, "{body}");
    assert_eq!(body["error"]["code"], "cluster_unavailable", "{body}");
    let message = body["error"]["message"].as_str().unwrap();
    assert!(message.contains("is created"), "{message}");
    assert!(message.contains(&down_id.to_string()), "{message}");
    let catalog = nodes[0].coordinator.catalog();
    let committed = catalog.collection(1, "articles").unwrap();
    assert_eq!(committed.shards[0].placement, BTreeSet::from([down_id]));
    // The Node returns and opens its Replica; the same create returns the Collection committed.
    nodes.insert(down, up(down));
    let again = created(&nodes[0], &articles);
    assert_eq!(id_of(&again), committed.id);
    holds_what_is_placed(&dirs, &nodes, committed.id);
}

/// A create through A of a Collection placed on A and B, the Node `cut` (0 for A, 1 for B) cut
/// at the next hit of the crash point `point`; then that Node restarts on what the cut left.
/// The reconcile at its start, or after the changes it applies, opens what is placed on it, and
/// the create sent again returns once every Replica is open.
fn create_cut_then_restart(cut: usize, point: &str) {
    let what = format!("Node {cut} cut at {point}");
    let network = InMemoryNetwork::new(0, Faults::default());
    let dirs: Vec<_> = (0..2).map(|_| tempfile::tempdir().unwrap()).collect();
    let fault = Arc::new(FaultFs::new(unsynced_fs()));
    let deadline = Duration::from_secs(3);
    let up = |at: usize, fs: Arc<dyn Fs>| node_on(fs, dirs[at].path(), &network, deadline);
    let fs = |at: usize| -> Arc<dyn Fs> {
        match at == cut {
            true => fault.clone(),
            false => unsynced_fs(),
        }
    };
    let mut nodes = vec![up(0, fs(0)), up(1, fs(1))];
    joined(&nodes);
    fault.arm_crash_point_at(point, fault.crash_point_hits(point) + 1);
    let articles = articles(2).to_string();
    let create = call(&nodes[0].api, "POST", COLLECTIONS, &articles);
    let (status, body) = runtime().block_on(create);
    assert_ne!(status, StatusCode::CREATED, "{what}: {body}");
    // On a loaded machine the create can answer at its deadline before the cut Node reaches
    // the cut, which it still does.
    let start = Instant::now();
    while !fault.crashed() {
        assert!(start.elapsed() < Duration::from_secs(60), "{what}: not cut");
        std::thread::sleep(Duration::from_millis(10));
    }
    stop(nodes.remove(cut));
    nodes.insert(cut, up(cut, fault.recover()));
    let again = created(&nodes[0], &articles);
    let catalog = holds_what_is_placed(&dirs, &nodes, id_of(&again));
    let c = &catalog.collections[0];
    assert!(c.shards.iter().all(|s| s.placement.len() == 1), "{what}");
    assert_ne!(c.shards[0].placement, c.shards[1].placement, "{what}");
}

#[test]
fn a_create_cut_at_each_step_on_either_node_is_finished_by_the_reconcile_at_its_restart() {
    global_telemetry();
    // Each Node's steps: its Raft log's write of the change, before and once durable (the
    // Leader's commits it), then its reconcile's field dictionary write, before and once
    // durable, and its Shard's first files. One cluster at a time: creating a Shard syncs its
    // fjall keyspaces for real, and the other tests' Raft groups must keep their Leaders.
    let points = [
        "catalog.synced",
        "catalog.dir_synced",
        "fields.synced",
        "fields.dir_synced",
        "active.renamed",
    ];
    for cut in [0, 1] {
        for point in points {
            create_cut_then_restart(cut, point);
        }
    }
}

const ARTICLES: &str = "/v1/tenants/default/collections/articles";

/// Waits until Collection `id` has left the Catalog of every Node of `nodes`.
fn left_everywhere(nodes: &[Node], id: Uuid, what: &str) {
    let start = Instant::now();
    let holds = |n: &Node| {
        n.coordinator
            .catalog()
            .collections
            .iter()
            .any(|c| c.id == id)
    };
    while nodes.iter().any(holds) {
        assert!(
            start.elapsed() < Duration::from_secs(60),
            "{what}: {:#?}",
            same(nodes)
        );
        std::thread::sleep(Duration::from_millis(10));
    }
}

#[test]
fn a_drop_removes_every_node_s_replicas_and_the_collection_leaves_once_each_reported() {
    global_telemetry();
    let network = InMemoryNetwork::new(0, Faults::default());
    let dirs: Vec<_> = (0..3).map(|_| tempfile::tempdir().unwrap()).collect();
    let mut nodes: Vec<Node> = dirs.iter().map(|d| node(d.path(), &network)).collect();
    joined(&nodes);
    let ids: Vec<Uuid> = nodes.iter().map(|n| n.coordinator.node_id()).collect();
    // Two Shards, on two of the three Nodes.
    let id = id_of(&created(&nodes[0], &articles(2).to_string()));
    let catalog = holds_what_is_placed(&dirs, &nodes, id);
    let shards = &catalog.collections[0].shards;
    let placed = |at: &usize| shards.iter().any(|s| s.placement.contains(&ids[*at]));
    // A placed Node other than the Leader is down during the drop, which goes through the Node
    // holding none.
    let down = (1..3).find(placed).unwrap();
    let up = (0..3).find(|at| *at != down && placed(at)).unwrap();
    let taker = (0..3).find(|at| !placed(at)).unwrap();
    stop(nodes.remove(down));
    let by_id = |id| {
        nodes
            .iter()
            .find(|n| n.coordinator.node_id() == id)
            .unwrap()
    };
    let dropping = runtime().block_on(call(&by_id(ids[taker]).api, "DELETE", ARTICLES, ""));
    assert_eq!(dropping.0, StatusCode::ACCEPTED, "{}", dropping.1);
    // The Node up removes its Replica and reports, which takes it out of the Placement. The
    // Collection stays, its name taken, until the Node down has too.
    let start = Instant::now();
    loop {
        let catalog = by_id(ids[taker]).coordinator.catalog();
        let c = catalog.collection(1, "articles").unwrap();
        let on = |node| c.shards.iter().any(|s| s.placement.contains(&node));
        if !on(ids[up]) {
            assert!(on(ids[down]), "{c:?}");
            break;
        }
        assert!(start.elapsed() < Duration::from_secs(60), "{c:?}");
        std::thread::sleep(Duration::from_millis(10));
    }
    assert_eq!(held(dirs[up].path(), id), BTreeSet::new());
    assert!(!dirs[up]
        .path()
        .join("collections")
        .join(id.to_string())
        .exists());
    runtime().block_on(async {
        let got = call(&by_id(ids[up]).api, "GET", ARTICLES, "").await;
        assert_eq!(got.1["state"], "dropping", "{}", got.1);
        let articles = articles(2).to_string();
        let (status, body) = call(&by_id(ids[up]).api, "POST", COLLECTIONS, &articles).await;
        assert_eq!(status, StatusCode::CONFLICT, "{body}");
        assert_eq!(body["error"]["code"], "collection_dropping", "{body}");
    });
    // The Node down returns and removes its own: the Collection then leaves every Catalog, and
    // its name is free.
    nodes.insert(down, node(dirs[down].path(), &network));
    left_everywhere(&nodes, id, "the last report");
    let again = created(&nodes[taker], &articles(2).to_string());
    assert_ne!(id_of(&again), id);
    for node in nodes {
        stop(node);
    }
    for dir in &dirs {
        nothing_left(dir.path(), id, 2, "after the drop");
    }
}

/// Where a drop is cut on a Node: the `nth` hit of a crash point from the drop on, or its
/// `nth` file removal.
#[derive(Debug, Clone, Copy)]
enum Cut {
    Point(&'static str, u64),
    Remove(u64),
}

/// A drop through A of a Collection with one Shard on A and one on B, the Node `cut` (0 for A,
/// the Leader, 1 for B) cut at `at`; then that Node restarts on what the cut left. Its
/// reconcile, at its start or after the changes it applies, finishes its part, and a drop the
/// cut left uncommitted is sent again: the Collection leaves every Catalog, and nothing of it
/// is left on either Node.
fn drop_cut_then_restart(cut: usize, at: Cut) {
    let what = format!("Node {cut} cut at {at:?}");
    let network = InMemoryNetwork::new(0, Faults::default());
    let dirs: Vec<_> = (0..2).map(|_| tempfile::tempdir().unwrap()).collect();
    let fault = Arc::new(FaultFs::new(unsynced_fs()));
    let deadline = Duration::from_secs(3);
    let up = |at: usize, fs: Arc<dyn Fs>| node_on(fs, dirs[at].path(), &network, deadline);
    let fs = |at: usize| -> Arc<dyn Fs> {
        match at == cut {
            true => fault.clone(),
            false => unsynced_fs(),
        }
    };
    let mut nodes = vec![up(0, fs(0)), up(1, fs(1))];
    joined(&nodes);
    let id = id_of(&created(&nodes[0], &articles(2).to_string()));
    holds_what_is_placed(&dirs, &nodes, id);
    match at {
        Cut::Point(point, nth) => {
            fault.arm_crash_point_at(point, fault.crash_point_hits(point) + nth)
        }
        Cut::Remove(nth) => fault.crash_at(OpKind::Remove, fault.op_count(OpKind::Remove) + nth),
    }
    // Not accepted when the cut leaves the drop uncommitted.
    let _ = runtime().block_on(call(&nodes[0].api, "DELETE", ARTICLES, ""));
    let start = Instant::now();
    while !fault.crashed() {
        assert!(start.elapsed() < Duration::from_secs(60), "{what}: not cut");
        std::thread::sleep(Duration::from_millis(10));
    }
    stop(nodes.remove(cut));
    nodes.insert(cut, up(cut, fault.recover()));
    // A drop left uncommitted is accepted again; one committed is not found.
    loop {
        let (status, body) = runtime().block_on(call(&nodes[0].api, "DELETE", ARTICLES, ""));
        if matches!(status, StatusCode::ACCEPTED | StatusCode::NOT_FOUND) {
            break;
        }
        assert!(start.elapsed() < Duration::from_secs(120), "{what}: {body}");
        std::thread::sleep(Duration::from_millis(100));
    }
    left_everywhere(&nodes, id, &what);
    for node in nodes {
        stop(node);
    }
    for dir in &dirs {
        nothing_left(dir.path(), id, 2, &what);
    }
}

#[test]
fn a_drop_cut_at_each_step_on_either_node_is_finished_by_the_reconcile_at_its_restart() {
    global_telemetry();
    // Each Node's steps: its Raft log's write of the drop, its Shard's keyspaces removed, its
    // first file deleted, and its Raft log's write of the first report, before and once
    // durable. One cluster at a time, as for the create.
    let cuts = [
        Cut::Point("catalog.synced", 1),
        Cut::Point("drop.keyspaces_removed", 1),
        Cut::Remove(1),
        Cut::Point("catalog.synced", 2),
        Cut::Point("catalog.dir_synced", 2),
    ];
    for cut in [0, 1] {
        for at in cuts {
            drop_cut_then_restart(cut, at);
        }
    }
}

/// A drop's report that no Leader commits keeps no Node from stopping: its task holds the
/// Coordinator only while it tries, and the Node sends the report at its next start.
#[test]
fn a_node_whose_drop_report_finds_no_leader_stops_at_once_and_reports_at_its_next_start() {
    global_telemetry();
    let network = InMemoryNetwork::new(0, Faults::default());
    let dirs: Vec<_> = (0..2).map(|_| tempfile::tempdir().unwrap()).collect();
    let fault = Arc::new(FaultFs::new(unsynced_fs()));
    let deadline = Duration::from_secs(3);
    let up = |at: usize, fs: Arc<dyn Fs>| node_on(fs, dirs[at].path(), &network, deadline);
    let mut nodes = vec![up(0, fault.clone()), up(1, unsynced_fs())];
    joined(&nodes);
    // The Leader, the one voter, drains: the Collection's one Shard is placed on the other Node.
    let leader = nodes[0].coordinator.node_id();
    runtime()
        .block_on(nodes[0].coordinator.drain(leader, true))
        .unwrap();
    let id = id_of(&created(
        &nodes[0],
        &json!({ "name": "articles" }).to_string(),
    ));
    holds_what_is_placed(&dirs, &nodes, id);
    // The Leader's power is cut at its Raft log's write of the other Node's report, the next
    // after the drop's, before it is durable; it stays down.
    let point = "catalog.synced";
    fault.arm_crash_point_at(point, fault.crash_point_hits(point) + 2);
    let dropping = runtime().block_on(call(&nodes[0].api, "DELETE", ARTICLES, ""));
    assert_eq!(dropping.0, StatusCode::ACCEPTED, "{}", dropping.1);
    let start = Instant::now();
    while !fault.crashed() {
        assert!(start.elapsed() < Duration::from_secs(60), "not cut");
        std::thread::sleep(Duration::from_millis(10));
    }
    stop(nodes.remove(0));
    // The other Node removed its Replica and sends its report again: it stops at once.
    let files = dirs[1].path().join("collections").join(id.to_string());
    assert!(!files.exists());
    let started = Instant::now();
    stop(nodes.remove(0));
    let stopped = started.elapsed();
    assert!(stopped < Duration::from_secs(10), "{stopped:?}");
    // Both return: the other Node reports at its start, and the Collection leaves.
    let nodes = vec![up(0, fault.recover()), up(1, unsynced_fs())];
    left_everywhere(&nodes, id, "the report at the start");
    for node in nodes {
        stop(node);
    }
    for dir in &dirs {
        nothing_left(dir.path(), id, 1, "after the drop");
    }
}

/// The `index_state` of the field `field` of `articles` on `node`.
fn index_state(node: &Node, field: &str) -> Value {
    let path = format!("{COLLECTIONS}/articles");
    let got = runtime().block_on(call(&node.api, "GET", &path, ""));
    assert_eq!(got.0, StatusCode::OK, "{}", got.1);
    got.1["fields"][field]["index_state"].clone()
}

/// An alter returns once every Replica's Schema is changed (clustering design section 5.3), and
/// a definition is active for the Collection once every Node holding a Replica has reported it
/// Active, by one Catalog change (section 7.2): with a placed Node down, the alter times out
/// committed, its definition is not active though the other Node's Replica holds it Active, and
/// both complete once the Node returns.
#[test]
fn with_a_placed_node_down_an_alter_times_out_committed_and_its_definition_waits_for_every_node() {
    global_telemetry();
    let network = InMemoryNetwork::new(0, Faults::default());
    let dirs: Vec<_> = (0..2).map(|_| tempfile::tempdir().unwrap()).collect();
    let deadline = Duration::from_secs(4);
    let up = |at: usize| node_on(Arc::new(RealFs), dirs[at].path(), &network, deadline);
    let mut nodes = vec![up(0), up(1)];
    joined(&nodes);
    // A Shard on each Node; the one that is not the Leader stops.
    let id = id_of(&created(&nodes[0], &articles(2).to_string()));
    let down_id = nodes[1].coordinator.node_id();
    stop(nodes.remove(1));
    let alter = json!({ "put_fields": { "author": { "filter": true } } }).to_string();
    let path = format!("{COLLECTIONS}/articles");
    let (started, altering) = (Instant::now(), call(&nodes[0].api, "PATCH", &path, &alter));
    let (status, body) = runtime().block_on(altering);
    assert!(started.elapsed() >= deadline * 9 / 10, "{body}");
    assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE, "{body}");
    assert_eq!(body["error"]["code"], "cluster_unavailable", "{body}");
    let message = body["error"]["message"].as_str().unwrap();
    assert!(message.contains("is altered"), "{message}");
    assert!(message.contains(&down_id.to_string()), "{message}");

    // Committed, and Active on the Replica of the Node that is up, which reported it: not
    // active for the Collection.
    let catalog = nodes[0].coordinator.catalog();
    let altered = catalog.collections.iter().find(|c| c.id == id).unwrap();
    let author_id = altered.field_ids.as_ref().unwrap()["author"];
    let author = altered.fields["author"].definitions(author_id)[0].clone();
    assert!(!altered.active.contains(&author));
    let up_id = nodes[0].coordinator.node_id();
    let reported = BTreeSet::from([author.definition_id()]);
    assert_eq!(altered.reported, [(up_id, reported)].into());
    assert_eq!(index_state(&nodes[0], "author"), "backfilling");

    // The Node returns and changes its Replica's Schema: the same alter returns, and once that
    // Node reports, the definition is active, at one Catalog version on both Nodes.
    nodes.insert(1, up(1));
    let start = Instant::now();
    loop {
        let (status, body) = runtime().block_on(call(&nodes[0].api, "PATCH", &path, &alter));
        if status == StatusCode::OK {
            break;
        }
        assert_eq!(body["error"]["code"], "cluster_unavailable", "{body}");
        assert!(start.elapsed() < Duration::from_secs(60), "{body}");
    }
    let start = Instant::now();
    let catalog = loop {
        let catalog = same(&nodes);
        let c = catalog.collections.iter().find(|c| c.id == id).unwrap();
        if c.active.contains(&author) {
            break catalog;
        }
        assert!(start.elapsed() < Duration::from_secs(60), "{c:#?}");
        std::thread::sleep(Duration::from_millis(10));
    };
    let activated = catalog.collections.iter().find(|c| c.id == id).unwrap();
    assert!(activated.version > altered.version);
    assert!(activated.reported.is_empty());
    for node in &nodes {
        assert_eq!(index_state(node, "author"), "active");
    }
    holds_what_is_placed(&dirs, &nodes, id);
}

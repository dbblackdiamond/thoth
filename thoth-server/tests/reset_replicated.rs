//! Resetting a Shard of a Collection of `replicas` above 1 (thoth-ng-6xc9.32, clustering design
//! section 13.4): Nodes in one process, on one in-memory network, each over its own data
//! directory, driven through their HTTP API. A Shard holding a Replica of its In-sync set on a
//! Node that is up is not reset: that Replica holds every write the Shard acknowledged (CL2),
//! and a change of Primary Replica, not a reset, replaces a Primary Replica lost. A Shard whose
//! every Replica is lost is reset onto one Node, and the Leader adds the others it lacks, up to
//! `replicas`, as after a raised `replicas` (`coordinator/resize.rs`).
mod common;

use axum::http::StatusCode;
use axum::Router;
use common::*;
use serde_json::{json, Value};
use std::collections::BTreeSet;
use std::path::Path;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, OnceLock};
use std::time::{Duration, Instant};
use thoth_engine::fs::RealFs;
use thoth_engine::telemetry::Telemetry;
use thoth_server::admin;
use thoth_server::catalog::{Catalog, Collection, ShardRange};
use thoth_server::coordinator::Coordinator;
use thoth_server::transport::{Faults, InMemoryNetwork};
use uuid::Uuid;

/// A Node: its Coordinator and its two ports.
struct Node {
    coordinator: Arc<Coordinator>,
    api: Router,
    admin: Router,
}

/// A Node over `dir`, on `network`, holding the tests' cluster key.
fn node(dir: &Path, network: &Arc<InMemoryNetwork>) -> Node {
    let mut config = config(dir);
    config.server.cluster_key_file = dir.join("cluster.key");
    std::fs::write(&config.server.cluster_key_file, "cluster-key-for-tests").unwrap();
    config.engine.log.seal_age = Duration::from_millis(100);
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

/// A cluster: its network, and its Nodes, each over its own directory, at its place whether it
/// runs or not. Dropped, it stops its Nodes before their directories go.
struct Cluster {
    network: Arc<InMemoryNetwork>,
    dirs: Vec<tempfile::TempDir>,
    ids: Vec<Uuid>,
    addresses: Vec<String>,
    nodes: Vec<Option<Node>>,
}

impl Cluster {
    /// `n` Nodes, the first the Leader and the others joined to it; once each holds the same
    /// Catalog.
    fn of(n: usize) -> Self {
        global_telemetry();
        let network = InMemoryNetwork::new(0, Faults::default());
        let dirs: Vec<_> = (0..n).map(|_| tempfile::tempdir().unwrap()).collect();
        let nodes: Vec<Node> = dirs.iter().map(|d| node(d.path(), &network)).collect();
        let first = nodes[0].coordinator.node_id().to_string();
        runtime().block_on(async {
            for node in &nodes[1..] {
                let body = json!({ "address": first }).to_string();
                let joined = call(&node.admin, "POST", "/cluster/join", &body).await;
                assert_eq!(joined.0, StatusCode::OK, "{}", joined.1);
            }
        });
        let ids: Vec<Uuid> = nodes.iter().map(|n| n.coordinator.node_id()).collect();
        let catalog = nodes[0].coordinator.catalog();
        let address = |id: &Uuid| catalog.nodes[id].addr.cluster.clone().unwrap();
        let cluster = Self {
            network,
            dirs,
            addresses: ids.iter().map(address).collect(),
            ids,
            nodes: nodes.into_iter().map(Some).collect(),
        };
        cluster.same();
        cluster
    }

    /// The Node at `at`, running.
    fn node(&self, at: usize) -> &Node {
        self.nodes[at].as_ref().expect("a Node that runs")
    }

    /// The place of the Node of id `id`.
    fn at(&self, id: Uuid) -> usize {
        self.ids.iter().position(|n| *n == id).unwrap()
    }

    /// Waits until every Node that runs reads the same Catalog, and returns it.
    fn same(&self) -> Arc<Catalog> {
        let start = Instant::now();
        loop {
            let read: Vec<Arc<Catalog>> = (self.nodes.iter().flatten())
                .map(|n| n.coordinator.catalog())
                .collect();
            if read.iter().all(|c| *c == read[0]) {
                return Arc::clone(&read[0]);
            }
            assert!(start.elapsed() < Duration::from_secs(60), "{read:#?}");
            std::thread::sleep(Duration::from_millis(10));
        }
    }

    /// Stops the Node at `at`, and returns once its Coordinator is dropped. Its address answers
    /// as its stopped parts do: its process runs, for a reset.
    fn stop(&mut self, at: usize) {
        let node = self.nodes[at].take().expect("a Node that runs");
        drop((node.api, node.admin));
        assert!(stopped(node.coordinator, Duration::from_secs(60)), "held");
    }

    /// Stops the Node at `at` for good: nothing answers at its address.
    fn lose(&mut self, at: usize) {
        self.stop(at);
        self.network.stop(&self.addresses[at]);
    }

    /// Starts again the Node stopped at `at`, over its directory.
    fn start(&mut self, at: usize) {
        self.nodes[at] = Some(node(self.dirs[at].path(), &self.network));
    }
}

impl Drop for Cluster {
    /// Stops every Node before `dirs` goes, at a test's end or a failure's unwind.
    fn drop(&mut self) {
        stop_all(self.nodes.drain(..).flatten().map(|n| n.coordinator));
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

/// A call to `node`'s admin port with the management key.
fn admin_call(node: &Node, method: &str, path: &str, body: Value) -> (StatusCode, Value) {
    let body = if body.is_null() {
        String::new()
    } else {
        body.to_string()
    };
    runtime().block_on(call(&node.admin, method, path, &body))
}

/// Creates `articles` on `shards` Shards of `replicas` Replicas each through `node`, as a
/// client does after a 503 of a placed Node that has not opened its Replicas yet.
fn create(node: &Node, shards: u32, replicas: u32) {
    let mut decl = articles(shards);
    decl["replicas"] = json!(replicas);
    let decl = decl.to_string();
    let start = Instant::now();
    loop {
        let (status, answer) = runtime().block_on(call(&node.api, "POST", COLLECTIONS, &decl));
        if status == StatusCode::CREATED {
            return;
        }
        assert_eq!(answer["error"]["code"], "cluster_unavailable", "{answer}");
        assert!(start.elapsed() < Duration::from_secs(120), "{answer}");
    }
}

/// Writes `doc-{i}` for each `i` of `ids` through `node`, one batch, acknowledged: under an Op
/// id of its own, sent again under it while answered 504, as a client does.
fn write(node: &Node, ids: std::ops::Range<u64>) {
    static WRITES: AtomicU64 = AtomicU64::new(0);
    let op = format!("write-{}", WRITES.fetch_add(1, Ordering::SeqCst));
    let documents: Vec<Value> = ids.map(batch_article).collect();
    let body = json!({ "documents": documents }).to_string();
    let path = format!("{COLLECTIONS}/articles/documents");
    let start = Instant::now();
    loop {
        let headers = [("Op-Id", &*op)];
        let (status, _, answer) =
            runtime().block_on(send(&node.api, "POST", &path, &headers, &body));
        if status != StatusCode::GATEWAY_TIMEOUT || start.elapsed() > Duration::from_secs(60) {
            assert_eq!(status, StatusCode::OK, "{answer}");
            return;
        }
    }
}

/// A get of `pk` through `node`: its status and answer.
fn get(node: &Node, pk: &str) -> (StatusCode, Value) {
    runtime().block_on(call(&node.api, "GET", &document(pk), ""))
}

/// `articles` as `node` reads it.
fn articles_of(node: &Node) -> Collection {
    let catalog = node.coordinator.catalog();
    catalog.collection(1, "articles").unwrap().clone()
}

/// The Shard of id `shard_id` of `articles` as `node` reads it.
fn shard_of(node: &Node, shard_id: u32) -> ShardRange {
    let c = articles_of(node);
    c.shards
        .into_iter()
        .find(|s| s.shard_id == shard_id)
        .unwrap()
}

/// Waits until every Replica of every Shard of `articles` is in its Shard's In-sync set.
fn all_in_sync(cluster: &Cluster) -> Collection {
    eventually("every Replica in sync", || {
        let c = articles_of(cluster.node(0));
        c.shards.iter().all(|s| s.in_sync == s.placement)
    });
    cluster.same().collection(1, "articles").unwrap().clone()
}

/// Waits until the Leader, asked by `node`, counts each of `ids` down.
fn counted_down(node: &Node, ids: &[Uuid]) {
    eventually("the Leader counts the lost Nodes down", || {
        let (status, listed) = admin_call(node, "GET", "/cluster/nodes", Value::Null);
        assert_eq!(status, StatusCode::OK, "{listed}");
        let nodes = listed["nodes"].as_array().unwrap();
        let down = |id: &Uuid| {
            nodes
                .iter()
                .any(|n| n["id"] == json!(id) && n["down"] == true)
        };
        ids.iter().all(down)
    });
}

/// The reset of Shard `shard_id` of `c` onto `onto`, through `node`'s admin port, confirmed or
/// only asked.
fn reset(
    node: &Node,
    c: &Collection,
    shard_id: u32,
    onto: Uuid,
    confirm: bool,
) -> (StatusCode, Value) {
    let path = format!("/cluster/collections/{}/shards/{shard_id}/reset", c.id);
    admin_call(
        node,
        "POST",
        &path,
        json!({ "node": onto, "confirm": confirm }),
    )
}

/// Whether `doc-{i}` is on the Shard of id `shard_id` of `c`.
fn on(c: &Collection, shard_id: u32, i: u64) -> bool {
    c.shard_of(format!("doc-{i}").as_bytes()) == (shard_id - 1) as usize
}

/// A cluster of four Nodes, the Leader the one voter, and `articles` on one Shard of two
/// Replicas, neither on the Leader, holding acknowledged writes: the cluster, the Leader's
/// place, the Shard's id and Placement, and the place of the Node holding none of it.
fn replicated_off_the_leader() -> (Cluster, usize, u32, [usize; 2], usize) {
    let cluster = Cluster::of(4);
    let leader = cluster.node(0);
    let (status, listed) = admin_call(
        leader,
        "PUT",
        "/cluster/voter-count",
        json!({ "voter_count": 1 }),
    );
    assert_eq!(status, StatusCode::OK, "{listed}");
    // The Leader keeps its seat: the one voter.
    eventually("one voter", || {
        let voters: Vec<Uuid> = (cluster.node(0).coordinator.catalog().nodes.iter())
            .filter(|(_, n)| n.voter)
            .map(|(id, _)| *id)
            .collect();
        voters.len() == 1
    });
    let catalog = cluster.node(0).coordinator.catalog();
    let voter = *(catalog.nodes.iter()).find(|(_, n)| n.voter).unwrap().0;
    let l = cluster.at(voter);
    // Placed off the Leader: it is draining at the create.
    let drain = format!("/cluster/nodes/{voter}/drain");
    assert_eq!(
        admin_call(cluster.node(l), "POST", &drain, Value::Null).0,
        StatusCode::OK
    );
    create(cluster.node(l), 1, 2);
    let undrain = json!({ "draining": false });
    assert_eq!(
        admin_call(cluster.node(l), "POST", &drain, undrain).0,
        StatusCode::OK
    );
    let c = all_in_sync(&cluster);
    write(cluster.node(l), 0..10);
    let s = &c.shards[0];
    let placed: Vec<usize> = s.placement.iter().map(|id| cluster.at(*id)).collect();
    let free = (0..4).find(|at| *at != l && !placed.contains(at)).unwrap();
    (cluster, l, s.shard_id, [placed[0], placed[1]], free)
}

/// (a) A Shard whose Primary Replica's Node is lost, its In-sync set holding a Replica on a
/// Node that is up, is not reset, asked or confirmed, before the change of Primary Replica and
/// after it: 409 `reset_refused`, naming that Node and pointing at the change of Primary
/// Replica. That Replica, made the Primary Replica by the Leader, serves every write the Shard
/// acknowledged. It fails without the refusal's pointer.
#[test]
fn a_shard_with_an_in_sync_replica_on_a_node_up_is_not_reset_and_keeps_every_acknowledged_write() {
    let mut cluster = Cluster::of(3);
    create(cluster.node(0), 3, 2);
    let c = all_in_sync(&cluster);
    write(cluster.node(0), 0..30);
    // A Shard led off the first Node, the Leader: its loss leaves two voters of three.
    let s = (c.shards.iter())
        .find(|s| s.primary_replica != Some(cluster.ids[0]))
        .unwrap()
        .clone();
    let (lost, kept) = (
        s.primary_replica.unwrap(),
        s.secondary_replicas().next().unwrap(),
    );
    let onto = *(cluster.ids.iter())
        .find(|n| !s.placement.contains(n))
        .unwrap();
    let asking = cluster.at(onto);
    cluster.lose(cluster.at(lost));
    counted_down(cluster.node(asking), &[lost]);
    let refused = |cluster: &Cluster| {
        for confirm in [false, true] {
            let (status, answer) = reset(cluster.node(asking), &c, s.shard_id, onto, confirm);
            assert_eq!(status, StatusCode::CONFLICT, "{answer}");
            assert_eq!(answer["error"]["code"], "reset_refused", "{answer}");
            let message = answer["error"]["message"].as_str().unwrap();
            assert!(message.contains(&format!("Node {kept}")), "{message}");
            assert!(message.contains("In-sync set"), "{message}");
            assert!(message.contains("change of Primary Replica"), "{message}");
        }
        let held = shard_of(cluster.node(asking), s.shard_id);
        assert_eq!((held.placement, held.reset), (s.placement.clone(), None));
    };
    refused(&cluster);
    // The Leader makes the Replica kept the Primary Replica; a reset is refused all the same.
    eventually("the change of Primary Replica", || {
        shard_of(cluster.node(asking), s.shard_id).primary_replica == Some(kept)
    });
    refused(&cluster);
    // Every write the Shard acknowledged is served, once the Replica named has waited out the
    // lease it granted (503 `failover` until then, as a client retries).
    for i in (0..30).filter(|i| on(&c, s.shard_id, *i)) {
        let mut got = get(cluster.node(asking), &format!("doc-{i}"));
        let start = Instant::now();
        while got.1["error"]["code"] == "failover" && start.elapsed() < Duration::from_secs(60) {
            std::thread::sleep(Duration::from_millis(100));
            got = get(cluster.node(asking), &format!("doc-{i}"));
        }
        assert_eq!(got.0, StatusCode::OK, "doc-{i}: {}", got.1);
        assert_eq!(got.1["fields"]["year"], 2000 + i, "{}", got.1);
    }
}

/// (b) A Shard whose every Replica is lost is reset onto one Node, asked first, which changes
/// nothing, then confirmed: that Node alone holds it, empty; then the Leader adds the Replica it
/// lacks of its `replicas`, on the one Node up that holds none, which enters the In-sync set,
/// and a write is acknowledged on both.
#[test]
fn a_shard_whose_every_replica_is_lost_is_reset_onto_one_node_and_the_leader_adds_the_others() {
    let (mut cluster, l, shard_id, [x, y], free) = replicated_off_the_leader();
    let c = articles_of(cluster.node(l));
    let lost = [cluster.ids[x], cluster.ids[y]];
    cluster.lose(x);
    cluster.lose(y);
    counted_down(cluster.node(l), &lost);
    // Both lost, the Leader names neither the Primary Replica in place of the other.
    let before = shard_of(cluster.node(l), shard_id);
    let (onto, leader) = (cluster.ids[free], cluster.ids[l]);
    let named = |answer: &Value| (answer["lost"].clone(), answer["node"].clone());
    let (status, asked) = reset(cluster.node(l), &c, shard_id, onto, false);
    assert_eq!(status, StatusCode::OK, "{asked}");
    assert_eq!(asked["reset"], false, "{asked}");
    assert_eq!(named(&asked), (json!(lost), json!(onto)));
    assert_eq!(shard_of(cluster.node(l), shard_id), before);
    let (status, made) = reset(cluster.node(l), &c, shard_id, onto, true);
    assert_eq!(status, StatusCode::OK, "{made}");
    assert_eq!(made["reset"], true, "{made}");
    // Two Replicas again, in sync: the reset Node's, the Primary Replica, and the Leader's.
    eventually("the Shard holds its `replicas` again, in sync", || {
        let s = shard_of(cluster.node(l), shard_id);
        s.moving.is_none() && s.in_sync == BTreeSet::from([onto, leader])
    });
    let s = shard_of(cluster.node(l), shard_id);
    assert_eq!(s.placement, BTreeSet::from([onto, leader]));
    assert_eq!(s.primary_replica, Some(onto));
    assert_eq!(s.primary_term, before.primary_term + 1);
    // Empty, and served.
    assert_eq!(get(cluster.node(l), "doc-0").0, StatusCode::NOT_FOUND);
    write(cluster.node(l), 100..101);
    let (status, got) = get(cluster.node(free), "doc-100");
    assert_eq!(status, StatusCode::OK, "{got}");
    let replica = (cluster.node(l).coordinator.replicas(c.id).into_iter())
        .find(|r| r.identity.shard_id == shard_id)
        .expect("the Leader's Replica");
    eventually("the Leader's Replica holds the write", || {
        replica.shard.get(b"doc-100").unwrap().is_some()
    });
}

/// (b) The reset Node held the Shard before and retired it (a Move took its Replica to a Node
/// lost since), and applies the reset only once the add of the Replica the Shard lacks is listed
/// too (stopped across both): it opens the Shard empty all the same, and the reset answers once
/// it does; then the add ends, two Replicas in sync. It fails with the reset Node's way made
/// only while no Move is listed: its Replica, retired, never opens.
#[test]
fn a_reset_node_that_retired_the_shard_opens_it_though_the_add_of_its_other_replica_is_listed_first(
) {
    let (mut cluster, l, shard_id, [x, y], free) = replicated_off_the_leader();
    let c = articles_of(cluster.node(l));
    let (leader, retired) = (cluster.ids[l], cluster.ids[x]);
    // x's Replica moves to the free Node: x retires the Shard.
    let moved = json!({
        "collection": c.id,
        "shard": shard_id,
        "destination": cluster.ids[free],
        "source": retired,
    });
    let (status, answer) = admin_call(cluster.node(l), "POST", "/cluster/moves", moved);
    assert_eq!(status, StatusCode::OK, "{answer}");
    let root = (cluster.dirs[x].path().join("collections"))
        .join(c.id.to_string())
        .join(format!("shard-{shard_id}"));
    eventually("x retires the Shard", || {
        let s = shard_of(cluster.node(l), shard_id);
        s.moving.is_none() && !s.placement.contains(&retired) && !root.exists()
    });
    // The Nodes holding it lost; x stopped, not counted down yet.
    let lost = [cluster.ids[free], cluster.ids[y]];
    cluster.lose(free);
    cluster.lose(y);
    counted_down(cluster.node(l), &lost);
    cluster.stop(x);
    let admin = cluster.node(l).admin.clone();
    let path = format!("/cluster/collections/{}/shards/{shard_id}/reset", c.id);
    let body = json!({ "node": retired, "confirm": true }).to_string();
    let made = std::thread::spawn(move || runtime().block_on(call(&admin, "POST", &path, &body)));
    eventually("the reset committed", || {
        shard_of(cluster.node(l), shard_id).placement == BTreeSet::from([retired])
    });
    // The add of the Replica it lacks, on the Leader: by the Leader's own look or this call.
    let admin = cluster.node(l).admin.clone();
    let path = format!("/cluster/collections/{}/shards/{shard_id}/replicas", c.id);
    let body = json!({ "node": leader }).to_string();
    let added = std::thread::spawn(move || runtime().block_on(call(&admin, "POST", &path, &body)));
    eventually("the add listed", || {
        let s = shard_of(cluster.node(l), shard_id);
        s.moving.is_some_and(|m| m.adds && m.destination == leader)
    });
    cluster.start(x);
    let (status, made) = made.join().unwrap();
    assert_eq!(status, StatusCode::OK, "{made}");
    assert_eq!(made["reset"], true, "{made}");
    let (status, answer) = added.join().unwrap();
    assert!(
        status == StatusCode::OK || status == StatusCode::SERVICE_UNAVAILABLE,
        "{answer}"
    );
    eventually("the Shard holds its `replicas` again, in sync", || {
        let s = shard_of(cluster.node(l), shard_id);
        s.moving.is_none() && s.in_sync == BTreeSet::from([retired, leader])
    });
    assert_eq!(get(cluster.node(l), "doc-0").0, StatusCode::NOT_FOUND);
    write(cluster.node(l), 100..101);
    let (status, got) = get(cluster.node(x), "doc-100");
    assert_eq!(status, StatusCode::OK, "{got}");
}

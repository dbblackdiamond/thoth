//! A Node that stops lets its Shards go before it closes them (clustering design section 9.3):
//! each Secondary Replica it holds leaves its In-sync set and its Primary Replica acknowledges
//! writes without it at once (`thoth-ng-6xc9.90`), and the Replica named in place of each
//! Primary Replica it held takes writes and gets without waiting out the lease it granted
//! (`thoth-ng-6xc9.91`), each told so once the change is applied on the Node stopping. Three
//! Nodes in one process, on one in-memory network, the first the Leader, on the default
//! settings, driven through their HTTP API, as in `stopping.rs`.
mod common;

use axum::http::StatusCode;
use axum::Router;
use common::*;
use serde_json::json;
use std::collections::BTreeSet;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, OnceLock};
use std::thread::JoinHandle;
use std::time::{Duration, Instant};
use thoth_engine::manifest::ReplicaRole;
use thoth_engine::telemetry::Telemetry;
use thoth_server::admin;
use thoth_server::catalog::{Catalog, Collection};
use thoth_server::coordinator::{Coordinator, Stop, IN_SYNC_CHANGES};
use thoth_server::transport::{Faults, InMemoryNetwork};
use uuid::Uuid;

/// A Node: its Coordinator and its two ports.
struct Node {
    coordinator: Arc<Coordinator>,
    api: Router,
    admin: Router,
}

/// Three Nodes, the first the Leader, each over a directory of its own.
struct Cluster {
    _dirs: Vec<tempfile::TempDir>,
    nodes: Vec<Node>,
}

impl Cluster {
    fn of_three() -> Self {
        global_telemetry();
        let network = InMemoryNetwork::new(0, Faults::default());
        let dirs: Vec<_> = (0..3).map(|_| tempfile::tempdir().unwrap()).collect();
        let nodes: Vec<Node> = dirs.iter().map(|d| node(d.path(), &network)).collect();
        let catalog = nodes[0].coordinator.catalog();
        let id = nodes[0].coordinator.node_id();
        let address = catalog.nodes[&id].addr.cluster.clone().unwrap();
        runtime().block_on(async {
            for node in &nodes[1..] {
                let body = json!({ "address": address }).to_string();
                let joined = call(&node.admin, "POST", "/cluster/join", &body).await;
                assert_eq!(joined.0, StatusCode::OK, "{}", joined.1);
            }
        });
        let cluster = Self { _dirs: dirs, nodes };
        eventually("three voters", || {
            (cluster.same().nodes.values()).filter(|n| n.voter).count() == 3
        });
        cluster
    }

    /// Waits until every Node reads the same Catalog, and returns it.
    fn same(&self) -> Arc<Catalog> {
        let start = Instant::now();
        loop {
            let read: Vec<_> = self.nodes.iter().map(|n| n.coordinator.catalog()).collect();
            if read.iter().all(|c| *c == read[0]) {
                return Arc::clone(&read[0]);
            }
            assert!(start.elapsed() < Duration::from_secs(60), "{read:#?}");
            std::thread::sleep(Duration::from_millis(10));
        }
    }

    /// Where in `nodes` the Node of id `id` is.
    fn at(&self, id: Uuid) -> usize {
        let at = self
            .nodes
            .iter()
            .position(|n| n.coordinator.node_id() == id);
        at.unwrap()
    }

    /// The API of the Node holding no Replica of Shard `at` of `c`.
    fn holding_none(&self, c: &Collection, at: usize) -> Router {
        let placed = &c.shards[at].placement;
        let none = self
            .nodes
            .iter()
            .find(|n| !placed.contains(&n.coordinator.node_id()));
        none.expect("a Node holding nothing of the Shard")
            .api
            .clone()
    }

    /// Ends the Node at `at` as its process ends once stopped: its Shards closed, then its
    /// Coordinator dropped.
    fn exit(&mut self, at: usize) {
        let node = self.nodes.remove(at);
        drop((node.api, node.admin));
        node.coordinator.close();
        assert!(
            stopped(node.coordinator, Duration::from_secs(60)),
            "still held"
        );
    }
}

impl Drop for Cluster {
    /// Stops every Node before its directory goes, at a test's end or a failure's unwind.
    fn drop(&mut self) {
        stop_all(self.nodes.drain(..).map(|n| n.coordinator));
    }
}

fn node(dir: &std::path::Path, network: &Arc<InMemoryNetwork>) -> Node {
    let mut config = config(dir);
    config.server.cluster_key_file = dir.join("cluster.key");
    std::fs::write(&config.server.cluster_key_file, "cluster-key-for-tests").unwrap();
    config.validate().unwrap();
    let fs = Arc::new(thoth_engine::fs::RealFs);
    let coordinator = Coordinator::open_on(fs, &config, Arc::clone(network)).unwrap();
    let started = admin::Started::new(OnceLock::new());
    let _ = started.set(Arc::clone(&coordinator));
    Node {
        api: thoth_server::http::router(Arc::clone(&coordinator)),
        admin: admin::router(started, Telemetry::new()),
        coordinator,
    }
}

fn eventually(what: &str, mut holds: impl FnMut() -> bool) {
    let start = Instant::now();
    while !holds() {
        assert!(start.elapsed() < Duration::from_secs(60), "{what}");
        std::thread::sleep(Duration::from_millis(20));
    }
}

/// `articles` on 3 Shards of 2 Replicas each, created through the Leader once every Replica is
/// in its Shard's In-sync set on every Node; the Collection.
fn created(cluster: &Cluster) -> Collection {
    let mut decl = articles(3);
    decl["replicas"] = json!(2);
    let (body, start) = (decl.to_string(), Instant::now());
    loop {
        let api = &cluster.nodes[0].api;
        let (status, answer) = runtime().block_on(call(api, "POST", COLLECTIONS, &body));
        if status == StatusCode::CREATED {
            break;
        }
        assert_eq!(answer["error"]["code"], "cluster_unavailable", "{answer}");
        assert!(start.elapsed() < Duration::from_secs(120), "{answer}");
    }
    loop {
        let catalog = cluster.same();
        let c = catalog.collection(1, "articles").unwrap();
        if c.shards.iter().all(|s| s.in_sync == s.placement) {
            return c.clone();
        }
        assert!(start.elapsed() < Duration::from_secs(120), "{c:#?}");
        std::thread::sleep(Duration::from_millis(20));
    }
}

/// The first `i` from `from` on whose `doc-{i}` is on Shard `at` of `c`.
fn doc_on(c: &Collection, at: usize, from: u64) -> u64 {
    (from..)
        .find(|i| c.shard_of(format!("doc-{i}").as_bytes()) == at)
        .unwrap()
}

fn put(api: &Router, i: u64) -> StatusCode {
    let (path, body, op) = (document(&format!("doc-{i}")), article(i), format!("w{i}"));
    let headers = [("Op-Id", op.as_str())];
    let sent = runtime().block_on(send(api, "PUT", &path, &headers, &body.to_string()));
    sent.0
}

fn get(api: &Router, i: u64) -> StatusCode {
    let path = document(&format!("doc-{i}"));
    runtime().block_on(call(api, "GET", &path, "")).0
}

/// A client sending, one after the other, to Shard `at` of `c` through `api`, until told to
/// stop: writes of new documents, each sent again under its Op id until acknowledged, or gets
/// of `doc-{reading}`; each one answered 200, and when.
struct Client {
    answered: Arc<Mutex<Vec<(u64, Instant)>>>,
    done: Arc<AtomicBool>,
    running: JoinHandle<()>,
}

impl Client {
    fn start(api: Router, c: &Collection, at: usize, reading: Option<u64>) -> Self {
        let answered: Arc<Mutex<Vec<(u64, Instant)>>> = Arc::default();
        let (c, done) = (c.clone(), Arc::new(AtomicBool::new(false)));
        let (seen, stop) = (Arc::clone(&answered), Arc::clone(&done));
        let running = std::thread::spawn(move || {
            let mut i = doc_on(&c, at, 0);
            while !stop.load(Ordering::SeqCst) {
                let status = match reading {
                    Some(r) => get(&api, r),
                    None => put(&api, i),
                };
                if status == StatusCode::OK {
                    seen.lock()
                        .unwrap()
                        .push((reading.unwrap_or(i), Instant::now()));
                    i = doc_on(&c, at, i + 1);
                    continue;
                }
                assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE, "doc-{i}");
                std::thread::sleep(Duration::from_millis(20));
            }
        });
        Self {
            answered,
            done,
            running,
        }
    }

    fn answered_after(&self, since: Instant) -> usize {
        let answered = self.answered.lock().unwrap();
        answered.iter().filter(|(_, at)| *at > since).count()
    }

    /// Stops it: what it had answered, and when.
    fn end(self) -> Vec<(u64, Instant)> {
        self.done.store(true, Ordering::SeqCst);
        self.running.join().unwrap();
        Arc::try_unwrap(self.answered)
            .unwrap()
            .into_inner()
            .unwrap()
    }
}

/// The longest wait from `since` on between two answers one after the other, the first
/// measured from `since`; and how long after `from` the first answer past it came.
fn waits(answered: &[(u64, Instant)], since: Instant, from: Instant) -> (Duration, Duration) {
    let (mut last, mut longest) = (since, Duration::ZERO);
    for at in answered.iter().map(|(_, at)| *at).filter(|at| *at > since) {
        longest = longest.max(at - last);
        last = at;
    }
    let first = answered.iter().map(|(_, at)| *at).find(|at| *at > from);
    (longest, first.expect("an answer past it") - from)
}

/// Every write `acked` reads back through `api`.
fn none_lost(api: &Router, acked: &[(u64, Instant)]) {
    for (i, _) in acked {
        assert_eq!(get(api, *i), StatusCode::OK, "doc-{i}");
    }
}

/// How many Secondary Replicas of `c` left their In-sync set as their Node stopped, as counted.
fn left_stopping(c: &Collection) -> u64 {
    let id = c.id.to_string();
    let labels = [
        ("collection", id.as_str()),
        ("change", "left"),
        ("cause", "node_stopping"),
    ];
    let counted = global_telemetry().snapshot();
    counted.counter(IN_SYNC_CHANGES, &labels).unwrap_or(0)
}

/// The Node at `stopping`, the Leader or a follower, stops as on SIGTERM, then exits, while a
/// client writes, through the Node holding nothing of the Shard, to the Shard whose Secondary
/// Replica it holds. Its Replica leaves the In-sync set as it stops, by one change counted
/// `left` `node_stopping`; the writes pause less than 2 s from the stop on, a planned stop's
/// budget (design section 9.3; 5.2 to 10.7 s
/// before `thoth-ng-6xc9.90`: the lag timeout, then the removal, which waited for a new Leader
/// when the Leader stopped), the first past the Primary Replica's Node's read of the removal
/// within a second of it, not past the Catalog window CL13 waits out for a member that may
/// serve on (1.5 s); none lost.
fn secondary_replica_leaves(stopping: usize) {
    let mut cluster = Cluster::of_three();
    let c = created(&cluster);
    let gone = cluster.nodes[stopping].coordinator.node_id();
    let at = (c.shards.iter())
        .position(|s| s.secondary_replicas().any(|n| n == gone))
        .expect("a Secondary Replica on the Node stopping");
    let s = c.shards[at].clone();
    let p = Arc::clone(&cluster.nodes[cluster.at(s.primary_replica.unwrap())].coordinator);
    let api = cluster.holding_none(&c, at);
    let started = Instant::now();
    let writer = Client::start(api.clone(), &c, at, None);
    eventually("writes taken", || writer.answered_after(started) >= 3);
    // When the Primary Replica's Node first reads the removal.
    let read: Arc<OnceLock<Instant>> = Arc::default();
    let watch = {
        let (p, read) = (Arc::clone(&p), Arc::clone(&read));
        std::thread::spawn(move || {
            let start = Instant::now();
            while start.elapsed() < Duration::from_secs(60) {
                let catalog = p.catalog();
                if !catalog.collection(1, "articles").unwrap().shards[at]
                    .in_sync
                    .contains(&gone)
                {
                    let _ = read.set(Instant::now());
                    return;
                }
                std::thread::sleep(Duration::from_millis(1));
            }
        })
    };
    let stopped = Instant::now();
    cluster.nodes[stopping].coordinator.stop(Stop::Terminated);
    let returned = stopped.elapsed();
    cluster.exit(stopping);
    watch.join().unwrap();
    let read = *read
        .get()
        .expect("the removal read on the Primary Replica's Node");
    let catalog = p.catalog();
    let now = &catalog.collection(1, "articles").unwrap().shards[at];
    assert_eq!(now.in_sync, BTreeSet::from([s.primary_replica.unwrap()]));
    assert_eq!(
        (now.primary_term, &now.placement),
        (s.primary_term, &s.placement)
    );
    let since = Instant::now();
    eventually("writes taken again", || writer.answered_after(since) >= 3);
    let acked = writer.end();
    let (longest, after_read) = waits(&acked, stopped, read);
    println!(
        "the stop returned in {returned:?}; writes to the Shard whose Secondary Replica it held taken again at most {longest:?} after the stop, the first past the Primary Replica's read of the removal {after_read:?} after it"
    );
    assert!(longest < Duration::from_secs(2), "{longest:?}");
    assert!(after_read < Duration::from_secs(1), "{after_read:?}");
    none_lost(&api, &acked);
    assert!(left_stopping(&c) >= 1);
}

#[test]
fn a_follower_stopping_leaves_the_in_sync_sets_of_its_secondary_replicas_and_their_writes_go_on_within_a_second(
) {
    secondary_replica_leaves(2);
}

#[test]
fn the_leader_stopping_leaves_the_in_sync_sets_of_its_secondary_replicas_and_their_writes_go_on_within_a_second(
) {
    secondary_replica_leaves(0);
}

/// The Node at `stopping`, the Leader or a follower, stops as on SIGTERM, then exits, while one
/// client writes and another gets, through the Node holding nothing of the Shard, the Shard
/// whose Primary Replica it holds. The other member is named in its place as the stop returns,
/// and the writes and gets pause less than 2 s from the stop on, a planned stop's budget
/// (design section 9.3), not to when the one named has waited out the lease it granted the one
/// stopping, 3.5 to 4.5 s (`thoth-ng-6xc9.91`). It takes the role only once the Node stopping
/// has applied the change, so it answers no get that one may still answer. No acknowledged
/// write lost.
fn primary_replica_given_up(stopping: usize) {
    let mut cluster = Cluster::of_three();
    let c = created(&cluster);
    let old = cluster.nodes[stopping].coordinator.node_id();
    let at = (c.shards.iter())
        .position(|s| s.primary_replica == Some(old))
        .expect("a Primary Replica on the Node stopping");
    let s = c.shards[at].clone();
    let named = s.secondary_replicas().next().unwrap();
    let api = cluster.holding_none(&c, at);
    let started = Instant::now();
    let writer = Client::start(api.clone(), &c, at, None);
    eventually("writes taken", || writer.answered_after(started) >= 3);
    let got = writer.answered.lock().unwrap()[0].0;
    let getter = Client::start(api.clone(), &c, at, Some(got));
    // Whether the Node stopping had applied the change when the one named took the role.
    let applied: Arc<OnceLock<bool>> = Arc::default();
    let watch = {
        let n = Arc::clone(&cluster.nodes[cluster.at(named)].coordinator);
        let o = Arc::clone(&cluster.nodes[stopping].coordinator);
        let (applied, c) = (Arc::clone(&applied), c.clone());
        std::thread::spawn(move || {
            let start = Instant::now();
            while start.elapsed() < Duration::from_secs(60) {
                let took = (n.replicas(c.id).iter())
                    .filter(|r| r.identity.shard_id == c.shards[at].shard_id)
                    .any(|r| r.shard.replica().role == ReplicaRole::PrimaryReplica);
                if took {
                    let catalog = o.catalog();
                    let now = &catalog.collection(1, "articles").unwrap().shards[at];
                    let _ = applied.set(now.primary_replica == Some(named));
                    return;
                }
                std::thread::sleep(Duration::from_millis(1));
            }
        })
    };
    let stopped = Instant::now();
    cluster.nodes[stopping].coordinator.stop(Stop::Terminated);
    let changed = Instant::now();
    let catalog = cluster.nodes[stopping].coordinator.catalog();
    let now = &catalog.collection(1, "articles").unwrap().shards[at];
    assert_eq!(now.primary_replica, Some(named));
    assert_eq!(now.primary_term, s.primary_term + 1);
    watch.join().unwrap();
    cluster.exit(stopping);
    let applied = applied.get().copied();
    assert_eq!(
        applied,
        Some(true),
        "taken before the Node stopping applied it"
    );
    let since = Instant::now();
    eventually("writes taken again", || writer.answered_after(since) >= 3);
    eventually("gets answered again", || getter.answered_after(since) >= 3);
    let (acked, gotten) = (writer.end(), getter.end());
    let (longest, writes) = waits(&acked, stopped, changed);
    let (longest_get, gets) = waits(&gotten, stopped, changed);
    println!(
        "replaced as the stop returned, in {:?}; writes taken again {writes:?} after it, at most {longest:?} after the stop; gets {gets:?} after it, at most {longest_get:?} after the stop",
        changed - stopped
    );
    assert!(longest < Duration::from_secs(2), "{longest:?}");
    assert!(longest_get < Duration::from_secs(2), "{longest_get:?}");
    none_lost(&api, &acked);
}

#[test]
fn a_node_stopping_gives_its_primary_replica_s_lease_up_and_the_one_named_takes_writes_and_gets_at_once(
) {
    primary_replica_given_up(2);
}

#[test]
fn the_leader_stopping_gives_its_primary_replica_s_lease_up_and_the_one_named_takes_writes_and_gets_at_once(
) {
    primary_replica_given_up(0);
}

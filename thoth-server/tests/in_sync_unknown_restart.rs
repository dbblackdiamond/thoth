//! CL2, CL4 (thoth-ng-6xc9.128): a Primary Replica whose Node restarts before it learns the
//! outcome of its `Change::InSync` for its Secondary Replica forgets the proposal, which lived in
//! memory only (thoth-ng-6xc9.125); it acknowledges no write alone while the change may still
//! apply. The Leader may have committed it with another Node, and then name that Secondary
//! Replica the Primary Replica (CL4), which must hold every acknowledged write. Nor does the
//! Secondary Replica so counted hold the writes after a restart past a restart's pause while a
//! Leader can commit.
//!
//! Three Nodes in one process, on one in-memory network, the Leader first and drained as the
//! Collection is created, so that the Shard's two Replicas are on the others; the Secondary
//! Replica's asks are dropped until it is to be admitted.
mod common;

use axum::http::StatusCode;
use axum::Router;
use common::*;
use serde_json::json;
use std::path::Path;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};
use thoth_engine::fs::RealFs;
use thoth_server::catalog::{Catalog, Change};
use thoth_server::coordinator::Coordinator;
use thoth_server::shard_service::ShardRequest;
use thoth_server::transport::{Faults, Handler, InMemoryNetwork};
use uuid::Uuid;

/// A Node: its Coordinator and its API.
struct Node {
    coordinator: Arc<Coordinator>,
    api: Router,
}

impl Node {
    fn id(&self) -> Uuid {
        self.coordinator.node_id()
    }

    fn address(&self) -> String {
        let catalog = self.coordinator.catalog();
        catalog.nodes[&self.id()].addr.cluster.clone().unwrap()
    }

    /// Whether this Node's Catalog lists `node` in the In-sync set of `articles`' Shard.
    fn lists_in_sync(&self, node: Uuid) -> bool {
        let catalog = self.coordinator.catalog();
        catalog.collection(1, "articles").unwrap().shards[0]
            .in_sync
            .contains(&node)
    }
}

/// A Node over `dir` on `network`, on the default settings, holding the tests' cluster key.
fn node(dir: &Path, network: &Arc<InMemoryNetwork>) -> Node {
    let mut config = config(dir);
    config.server.cluster_key_file = dir.join("cluster.key");
    std::fs::write(&config.server.cluster_key_file, "cluster-key-for-tests").unwrap();
    config.engine.log.seal_age = Duration::from_millis(100);
    config.engine.log.maintenance_interval = Duration::from_millis(50);
    // The Primary Replica cut off from the Leader is replaced once its Node restarted, with no
    // Leader, on the Catalog it applied (`catalog::WAIT`, 30 s).
    config.server.primary_replica_timeout = Duration::from_secs(20);
    config.validate().unwrap();
    let coordinator = Coordinator::open_on(Arc::new(RealFs), &config, Arc::clone(network));
    let coordinator = coordinator.unwrap();
    Node {
        api: thoth_server::http::router(Arc::clone(&coordinator)),
        coordinator,
    }
}

/// What befalls the first `Change::InSync` the Leader takes.
enum AtInSync {
    /// The Leader's messages to the Node at the first address, which proposes it, are lost from
    /// before it is served, the Leader's own address second; once served, that Node's to the
    /// Leader too.
    Cut(String, String),
    /// It is lost on its way, and the Secondary Replicas' asks are dropped from then on.
    Lost,
}

/// Three Nodes, the first the Leader and the others joined to it. Each Node as first started
/// drops the Secondary Replicas' asks it takes while `asks_dropped`, counts those it answers in
/// `asked` and those it holds in `in_flight`, and does to the first `Change::InSync` it takes
/// what `at_in_sync` says; a Node restarted does none of it.
struct Cluster {
    network: Arc<InMemoryNetwork>,
    dirs: Vec<tempfile::TempDir>,
    nodes: Vec<Node>,
    asks_dropped: Arc<AtomicBool>,
    asked: Arc<AtomicU64>,
    in_flight: Arc<AtomicU64>,
    at_in_sync: Arc<Mutex<Option<AtInSync>>>,
}

impl Cluster {
    fn of_three() -> Self {
        global_telemetry();
        let network = InMemoryNetwork::new(0, Faults::default());
        let dirs: Vec<_> = (0..3).map(|_| tempfile::tempdir().unwrap()).collect();
        let nodes: Vec<Node> = dirs.iter().map(|d| node(d.path(), &network)).collect();
        let leader = nodes[0].id().to_string();
        runtime().block_on(async {
            for n in &nodes[1..] {
                n.coordinator.join(leader.clone()).await.unwrap();
            }
        });
        let asks_dropped = Arc::new(AtomicBool::new(false));
        let (asked, in_flight) = (Arc::new(AtomicU64::new(0)), Arc::new(AtomicU64::new(0)));
        let at_in_sync: Arc<Mutex<Option<AtInSync>>> = Arc::default();
        for node in &nodes {
            let (dropped, asked, in_flight, at) = (
                Arc::clone(&asks_dropped),
                Arc::clone(&asked),
                Arc::clone(&in_flight),
                Arc::clone(&at_in_sync),
            );
            // Held weakly: the network holds this handler.
            let weak = Arc::downgrade(&network);
            network.wrap(&node.address(), move |inner| -> Handler {
                Arc::new(move |request: Vec<u8>| {
                    let ask = matches!(shard_op(&request), Some(ShardRequest::ShipReplica { .. }));
                    // Counted before the check, so an ask let through is counted held.
                    let held = ask.then(|| Held::new(&in_flight));
                    if ask && dropped.load(Ordering::SeqCst) {
                        return Box::pin(async { Vec::new() });
                    }
                    let mut cut = None;
                    if in_sync_change(&request) {
                        match at.lock().unwrap().take() {
                            Some(AtInSync::Lost) => {
                                dropped.store(true, Ordering::SeqCst);
                                return Box::pin(async { Vec::new() });
                            }
                            Some(AtInSync::Cut(node, leader)) => {
                                if let Some(network) = weak.upgrade() {
                                    network.cut_one_way(&leader, &node);
                                }
                                cut = Some((node, leader));
                            }
                            None => {}
                        }
                    }
                    let (inner, asked, weak) =
                        (Arc::clone(&inner), Arc::clone(&asked), weak.clone());
                    Box::pin(async move {
                        let answer = inner(request).await;
                        if let (Some((node, leader)), Some(network)) = (cut, weak.upgrade()) {
                            network.cut_one_way(&node, &leader);
                        }
                        if held.is_some() {
                            asked.fetch_add(1, Ordering::SeqCst);
                        }
                        answer
                    })
                })
            });
        }
        let cluster = Self {
            network,
            dirs,
            nodes,
            asks_dropped,
            asked,
            in_flight,
            at_in_sync,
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

    fn at(&self, id: Uuid) -> usize {
        self.nodes.iter().position(|n| n.id() == id).unwrap()
    }

    /// Sets the Leader, the first Node, draining or not.
    fn drain(&self, draining: bool) {
        let leader = &self.nodes[0].coordinator;
        let drained = runtime().block_on(leader.drain(leader.node_id(), draining));
        drained.unwrap();
    }

    /// Waits until no ask is held, the Secondary Replicas' asks dropped: no write sent from then
    /// on reaches a Secondary Replica.
    fn no_ask_held(&self) {
        eventually("the asks held are answered", || {
            self.in_flight.load(Ordering::SeqCst) == 0
        });
    }

    /// Restarts the Node at `at` on what its files hold, as a supervisor restarts a Node that
    /// stopped: it serves the network with its handler as it is, none of the above.
    fn restart(&mut self, at: usize) {
        let Node { coordinator, api } = self.nodes.remove(at);
        drop(api);
        assert!(stopped(coordinator, Duration::from_secs(60)), "still held");
        let up = node(self.dirs[at].path(), &self.network);
        self.nodes.insert(at, up);
    }
}

impl Drop for Cluster {
    /// Stops every Node before its directory goes, at a test's end or a failure's unwind.
    fn drop(&mut self) {
        stop_all(self.nodes.drain(..).map(|n| n.coordinator));
    }
}

/// One ask a Node holds, counted until answered or dropped.
struct Held(Arc<AtomicU64>);

impl Held {
    fn new(count: &Arc<AtomicU64>) -> Self {
        count.fetch_add(1, Ordering::SeqCst);
        Self(Arc::clone(count))
    }
}

impl Drop for Held {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Ordering::SeqCst);
    }
}

/// The shard op a call between Nodes carries, if it is one.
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

/// Whether a call between Nodes proposes a `Change::InSync` to the Leader.
fn in_sync_change(request: &[u8]) -> bool {
    use ciborium::Value;
    let Ok(Value::Map(call)) = ciborium::from_reader::<Value, _>(request) else {
        return false;
    };
    let Some((Value::Text(name), Value::Map(fields))) = call.into_iter().next() else {
        return false;
    };
    let change = fields
        .into_iter()
        .find(|(k, _)| k.as_text() == Some("change"));
    let change = change.and_then(|(_, c)| c.deserialized::<Change>().ok());
    name == "Change" && matches!(change, Some(Change::InSync { .. }))
}

/// Waits until `holds` holds, for at most 60 s, `what` saying what it waits for.
fn eventually(what: &str, mut holds: impl FnMut() -> bool) {
    let start = Instant::now();
    while !holds() {
        assert!(start.elapsed() < Duration::from_secs(60), "{what}");
        std::thread::sleep(Duration::from_millis(10));
    }
}

/// Puts `doc-{i}` through `api` under the Op id `doc-{i}`, given up after `within`: its status,
/// if answered.
fn put(api: &Router, i: u64, within: Duration) -> Option<StatusCode> {
    let (path, body, op) = (
        document(&format!("doc-{i}")),
        article(i).to_string(),
        format!("doc-{i}"),
    );
    runtime().block_on(async {
        let headers = [("Op-Id", op.as_str())];
        let sent = send(api, "PUT", &path, &headers, &body);
        let answered = tokio::time::timeout(within, sent).await;
        answered.ok().map(|(status, ..)| status)
    })
}

/// `articles`, one Shard of two Replicas on the Nodes besides the Leader, its Secondary
/// Replica's asks dropped, and 10 writes the Primary Replica acknowledged alone. Returns the
/// cluster, where the Primary Replica's Node is, and where the Secondary Replica's is.
fn created() -> (Cluster, usize, usize) {
    let cluster = Cluster::of_three();
    cluster.asks_dropped.store(true, Ordering::SeqCst);
    cluster.drain(true);
    let mut decl = articles(1);
    decl["replicas"] = json!(2);
    let body = decl.to_string();
    eventually("the Collection is created", || {
        let created = runtime().block_on(call(&cluster.nodes[0].api, "POST", COLLECTIONS, &body));
        created.0 == StatusCode::CREATED
    });
    cluster.drain(false);
    let c = cluster.same().collection(1, "articles").unwrap().clone();
    let s = &c.shards[0];
    let (p, d) = (
        cluster.at(s.primary_replica.unwrap()),
        cluster.at(s.secondary_replicas().next().unwrap()),
    );
    assert!(p != 0 && d != 0, "{c:#?}");
    for i in 0..10 {
        let put = put(&cluster.nodes[p].api, i, Duration::from_secs(30));
        assert_eq!(put, Some(StatusCode::OK));
    }
    assert!(!cluster.nodes[p].lists_in_sync(cluster.nodes[d].id()));
    (cluster, p, d)
}

/// CL2, CL4 (thoth-ng-6xc9.128): the Primary Replica's admission of its Secondary Replica is
/// committed by the Leader with the Secondary Replica's Node, the Primary Replica's Node cut off
/// from the Leader both ways from then on, the answer lost; then cut off from the Secondary
/// Replica's Node too and restarted, so it never hears a Leader and opens on the Catalog it
/// applied, which lacks the admission. Two writes are sent through it, the second once the
/// Secondary Replica would lag past `server.replica_lag_timeout`. The Leader replaces the Primary
/// Replica, silent to it, by the Secondary Replica, in sync in the committed Catalog: every
/// acknowledged write is on it. Were the restarted Primary Replica to count only the In-sync set
/// its Catalog lists, as it did, it would acknowledge both alone, read 404 there.
#[test]
fn a_primary_replica_restarted_before_it_learns_its_admission_s_outcome_acknowledges_no_write_its_secondary_replica_lacks(
) {
    let (mut cluster, p, d) = created();
    let d_id = cluster.nodes[d].id();
    let (leader, p_at, d_at) = (
        cluster.nodes[0].address(),
        cluster.nodes[p].address(),
        cluster.nodes[d].address(),
    );
    *cluster.at_in_sync.lock().unwrap() = Some(AtInSync::Cut(p_at.clone(), leader));
    cluster.asks_dropped.store(false, Ordering::SeqCst);
    eventually("the Secondary Replica's Node applies its admission", || {
        cluster.nodes[d].lists_in_sync(d_id)
    });
    assert!(cluster.at_in_sync.lock().unwrap().is_none());
    // Two asks answered since, so one sent once its Node applied the change.
    let asked = cluster.asked.load(Ordering::SeqCst);
    eventually("the Secondary Replica asks", || {
        cluster.asked.load(Ordering::SeqCst) >= asked + 2
    });
    assert!(
        !cluster.nodes[p].lists_in_sync(d_id),
        "the Primary Replica's Node heard of the admission"
    );

    // Alone from here on, its Node restarts on what its files hold.
    cluster.network.partition(&p_at, &d_at);
    let start = Instant::now();
    cluster.restart(p);
    println!(
        "the Primary Replica's Node restarted in {:?}",
        start.elapsed()
    );
    assert!(
        !cluster.nodes[p].lists_in_sync(d_id),
        "the restarted Node heard of the admission"
    );

    // Writes the Secondary Replica cannot hold: one at once, and one once the restarted Primary
    // Replica would find it lacking the first past `server.replica_lag_timeout` (5 s).
    let (start, mut acked) = (Instant::now(), (0..10).collect::<Vec<u64>>());
    for (i, at) in [(100, 0), (101, 8)] {
        let at = start + Duration::from_secs(at);
        std::thread::sleep(at.saturating_duration_since(Instant::now()));
        let sent = Instant::now();
        let answered = put(&cluster.nodes[p].api, i, Duration::from_secs(5));
        println!(
            "doc-{i}, which the Secondary Replica lacks, answered {answered:?} {:?} after it was sent, {:?} after the restart",
            sent.elapsed(),
            start.elapsed()
        );
        if answered == Some(StatusCode::OK) {
            acked.push(i);
        }
    }

    // The Leader replaces the Primary Replica by the Secondary Replica, in sync as it reads it;
    // read through that Replica's Node once it names it so, which routes a get to it.
    eventually("the Secondary Replica is named the Primary Replica", || {
        let catalog = cluster.nodes[d].coordinator.catalog();
        let s = &catalog.collection(1, "articles").unwrap().shards[0];
        s.primary_replica == Some(d_id)
    });
    for i in acked {
        let path = document(&format!("doc-{i}"));
        let mut got = StatusCode::SERVICE_UNAVAILABLE;
        eventually(&format!("doc-{i} is read"), || {
            got = runtime()
                .block_on(call(&cluster.nodes[d].api, "GET", &path, ""))
                .0;
            got != StatusCode::SERVICE_UNAVAILABLE
        });
        assert_eq!(
            got,
            StatusCode::OK,
            "doc-{i}, acknowledged, is not on the new Primary Replica"
        );
    }
}

/// The pause budgets (thoth-ng-6xc9.128): the Primary Replica's admission of its Secondary
/// Replica is lost on its way to the Leader, its outcome unknown to the Primary Replica, and its
/// Node restarts, the Leader reachable, the Secondary Replica's Node cut off from it. The
/// Secondary Replica, counted as its admission may have been committed, holds the writes no
/// longer than a restart's: a write sent at once is acknowledged within a Node restart's budget,
/// 2 s, and 2 s for a loaded machine. It fails with the Replica let go of at its lapse alone,
/// past `server.replica_lag_timeout` (5 s).
#[test]
fn a_primary_replica_restarted_with_its_admission_s_outcome_unknown_takes_writes_within_a_restart_s_budget(
) {
    let (mut cluster, p, d) = created();
    *cluster.at_in_sync.lock().unwrap() = Some(AtInSync::Lost);
    cluster.asks_dropped.store(false, Ordering::SeqCst);
    eventually("the admission is lost", || {
        cluster.at_in_sync.lock().unwrap().is_none()
    });
    cluster.no_ask_held();
    let (p_at, d_at) = (cluster.nodes[p].address(), cluster.nodes[d].address());
    cluster.network.cut_one_way(&d_at, &p_at);
    cluster.restart(p);
    let start = Instant::now();
    let answered = put(&cluster.nodes[p].api, 100, Duration::from_secs(30));
    let paused = start.elapsed();
    println!("doc-100 answered {answered:?} {paused:?} after the Primary Replica's Node restarted");
    assert_eq!(answered, Some(StatusCode::OK));
    assert!(paused < Duration::from_secs(4), "{paused:?}");
}

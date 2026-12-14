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
//! Replica's asks are dropped until it is to be admitted. The pause tests of a restart with a
//! Secondary Replica far behind and asking (thoth-ng-6xc9.144) run four, for three Replicas.
mod common;

use axum::http::StatusCode;
use axum::Router;
use common::*;
use serde_json::json;
use std::ops::Range;
use std::path::Path;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};
use thoth_engine::fs::RealFs;
use thoth_engine::manifest::ReplicaRole;
use thoth_server::catalog::{Catalog, Change};
use thoth_server::config::Config;
use thoth_server::coordinator::{ApiError, Coordinator};
use thoth_server::shard_service::{ShardRequest, ShardResponse};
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

/// Nodes, the first the Leader and the others joined to it. Each Node as first started drops
/// the Secondary Replicas' asks it takes while `asks_dropped`, counts those it answers in
/// `asked` and those it holds in `in_flight`, records in `changes` each Catalog change proposed
/// to it, when it took it, and does to the first `Change::InSync` it takes what `at_in_sync`
/// says; a Node restarted does none of it.
struct Cluster {
    network: Arc<InMemoryNetwork>,
    dirs: Vec<tempfile::TempDir>,
    nodes: Vec<Node>,
    asks_dropped: Arc<AtomicBool>,
    asked: Arc<AtomicU64>,
    in_flight: Arc<AtomicU64>,
    changes: Arc<Mutex<Vec<(Instant, Change)>>>,
    at_in_sync: Arc<Mutex<Option<AtInSync>>>,
}

impl Cluster {
    fn of_three() -> Self {
        Self::of(3)
    }

    fn of(n: usize) -> Self {
        global_telemetry();
        let network = InMemoryNetwork::new(0, Faults::default());
        let dirs: Vec<_> = (0..n).map(|_| tempfile::tempdir().unwrap()).collect();
        let nodes: Vec<Node> = dirs.iter().map(|d| node(d.path(), &network)).collect();
        let leader = nodes[0].id().to_string();
        runtime().block_on(async {
            for n in &nodes[1..] {
                n.coordinator.join(leader.clone()).await.unwrap();
            }
        });
        let asks_dropped = Arc::new(AtomicBool::new(false));
        let (asked, in_flight) = (Arc::new(AtomicU64::new(0)), Arc::new(AtomicU64::new(0)));
        let changes: Arc<Mutex<Vec<(Instant, Change)>>> = Arc::default();
        let at_in_sync: Arc<Mutex<Option<AtInSync>>> = Arc::default();
        for node in &nodes {
            let (dropped, asked, in_flight, proposed, at) = (
                Arc::clone(&asks_dropped),
                Arc::clone(&asked),
                Arc::clone(&in_flight),
                Arc::clone(&changes),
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
                    let change = change(&request);
                    if let Some(change) = &change {
                        proposed
                            .lock()
                            .unwrap()
                            .push((Instant::now(), change.clone()));
                    }
                    let mut cut = None;
                    if matches!(change, Some(Change::InSync { .. })) {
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
            changes,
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
        self.restart_with(at, || ());
    }

    /// [`Self::restart`], running `between` once the Node has stopped, before it starts again:
    /// what it returns.
    fn restart_with<T>(&mut self, at: usize, between: impl FnOnce() -> T) -> T {
        let Node { coordinator, api } = self.nodes.remove(at);
        drop(api);
        assert!(stopped(coordinator, Duration::from_secs(60)), "still held");
        let between = between();
        let up = node(self.dirs[at].path(), &self.network);
        self.nodes.insert(at, up);
        between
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

/// The Catalog change a call between Nodes proposes to the Leader, if it is one.
fn change(request: &[u8]) -> Option<Change> {
    use ciborium::Value;
    let Ok(Value::Map(call)) = ciborium::from_reader::<Value, _>(request) else {
        return None;
    };
    let Some((Value::Text(name), Value::Map(fields))) = call.into_iter().next() else {
        return None;
    };
    let change = fields
        .into_iter()
        .find(|(k, _)| k.as_text() == Some("change"));
    let change = change.and_then(|(_, c)| c.deserialized::<Change>().ok());
    change.filter(|_| name == "Change")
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

/// The documents written while the Secondary Replica A is cut off from its Primary Replica, its
/// removal from the In-sync set included: what it lacks as the Primary Replica's Node restarts.
/// Tunable; A is shipped the log in parts of up to 4 MiB (`file_copy::CHUNK_BYTES`).
const BACKLOG: u64 = 5_000;
/// The documents of each batch the backlog is written in, one Batch each.
const BATCH: u64 = 100;
/// The writes sent after the first one once the Primary Replica's Node restarted.
const AFTER: u64 = 5;

/// The Seq through which the Replica of Collection `id`'s one Shard on `node` holds its log
/// durably.
fn durable(node: &Coordinator, id: Uuid) -> u64 {
    node.replicas(id)[0].shard.durable_seq()
}

/// Puts `doc-{i}` for each `i` of `ids` through `api` in one batch, one Batch, under the Op id
/// `batch-{first}`: its last Seq, if acknowledged within the request deadline.
fn put_batch(api: &Router, ids: Range<u64>) -> Option<u64> {
    let documents: Vec<_> = ids.clone().map(batch_article).collect();
    let body = json!({ "documents": documents }).to_string();
    let (path, op) = (
        format!("{COLLECTIONS}/articles/documents"),
        format!("batch-{}", ids.start),
    );
    runtime().block_on(async {
        let (status, _, answer) = send(api, "POST", &path, &[("Op-Id", &op)], &body).await;
        let last = answer["shards"][0]["last_seq"].as_u64();
        last.filter(|_| status == StatusCode::OK)
    })
}

/// [`put`] of `doc-{i}`, sent again after each 429 `backpressure` as [`send`] does, given up
/// after `within`: its status and the 429s it took, if answered.
fn put_counted(api: &Router, i: u64, within: Duration) -> Option<(StatusCode, u32)> {
    let (path, body, op) = (
        document(&format!("doc-{i}")),
        article(i).to_string(),
        format!("doc-{i}"),
    );
    let headers = [("Op-Id", op.as_str())];
    let sent = async {
        let mut held = 0;
        loop {
            let key = Some(MANAGEMENT_KEY);
            let (status, headers, answer) =
                send_once_as(api, key, "PUT", &path, &headers, &body).await;
            if status != StatusCode::TOO_MANY_REQUESTS || answer["error"]["code"] != "backpressure"
            {
                return (status, held);
            }
            held += 1;
            let secs = headers["retry-after"].to_str().unwrap().parse().unwrap();
            tokio::time::sleep(Duration::from_secs(secs)).await;
        }
    };
    runtime().block_on(async { tokio::time::timeout(within, sent).await.ok() })
}

/// Whether a shard op's answer ships the log, the ask taken.
fn shipped(answer: &[u8]) -> bool {
    let answer = ciborium::from_reader::<Result<ShardResponse, ApiError>, _>(answer);
    matches!(answer, Ok(Ok(ShardResponse::ShipReplica { .. })))
}

/// The Node-restart pause with a Secondary Replica far behind and asking (thoth-ng-6xc9.144):
/// `articles` of `replicas` 3 on the three Nodes besides the Leader, drained as it is created.
/// The Secondary Replica C stays in sync, so the Primary Replica stays under the outside commit;
/// A is cut off from the Primary Replica's Node, leaves the In-sync set past
/// `server.replica_lag_timeout`, and lacks [`BACKLOG`] documents acknowledged without it. The
/// Primary Replica's Node restarts, unplanned, no hand-over (a drop); A is reconnected as it
/// stops, so A lacks the whole backlog at the restart and asks from then on, every second, as
/// after its cut. Reopened under the outside commit, the Primary Replica counts A as an
/// admission of unknown outcome (`Coordinator::reopened`): its commit waits on A until A holds
/// each write or is let go of. A Replica that has not asked by a lag look is let go of at once
/// (the silent case, a removal's round trip); the restarted Node looks first as it opens, before
/// it takes any ask, so reaching the Leader it lets A go then (the natural path). `asking` keeps
/// its messages to the Leader lost until it takes A's first ask, its removals of A reaching no
/// Leader until then: A asking, it is let go of at its lapse only, `server.replica_lag_timeout`
/// past the first look, unless it catches up first (the asking case); any removal of A reaching
/// the Leader sooner than that past the restart is the silent case's, and fails the test. `slow`
/// delays the restarted Node's answers to A's asks it took, so that A cannot catch up within the
/// timeout. Prints the lines `RESTART PAUSE:`. With `THOTH_TEST_BUDGETS=1` the first write after
/// the restart pauses less than `budget`.
fn restart_with_a_far_behind(
    variant: &str,
    asking: bool,
    slow: Option<Duration>,
    budget: Duration,
) {
    let mut cluster = Cluster::of(4);
    cluster.drain(true);
    let mut decl = articles(1);
    decl["replicas"] = json!(3);
    let body = decl.to_string();
    eventually("the Collection is created", || {
        let created = runtime().block_on(call(&cluster.nodes[0].api, "POST", COLLECTIONS, &body));
        created.0 == StatusCode::CREATED
    });
    cluster.drain(false);
    let collection = cluster.same().collection(1, "articles").unwrap().clone();
    let (id, s) = (collection.id, &collection.shards[0]);
    let p = cluster.at(s.primary_replica.unwrap());
    let mut secondaries = s.secondary_replicas().map(|n| cluster.at(n));
    let (a, c) = (secondaries.next().unwrap(), secondaries.next().unwrap());
    assert!(![p, a, c].contains(&0), "{collection:#?}");
    let (p_id, a_id, c_id) = (
        cluster.nodes[p].id(),
        cluster.nodes[a].id(),
        cluster.nodes[c].id(),
    );
    let start = Instant::now();
    eventually("both Secondary Replicas are in sync", || {
        cluster.nodes[p].lists_in_sync(a_id) && cluster.nodes[p].lists_in_sync(c_id)
    });
    println!("both Secondary Replicas in sync in {:?}", start.elapsed());

    // A cut off: the first batch waits for its removal from the In-sync set.
    let (leader_at, p_at, a_at) = (
        cluster.nodes[0].address(),
        cluster.nodes[p].address(),
        cluster.nodes[a].address(),
    );
    cluster.network.partition(&a_at, &p_at);
    let a_cut = durable(&cluster.nodes[a].coordinator, id);
    let (start, mut batches) = (Instant::now(), Vec::new());
    for first in (0..BACKLOG).step_by(BATCH as usize) {
        let ids = first..(first + BATCH).min(BACKLOG);
        let last = put_batch(&cluster.nodes[p].api, ids.clone());
        let last = last.unwrap_or_else(|| panic!("the batch from doc-{first} is not acknowledged"));
        batches.push((last, ids.end - ids.start));
        if first == 0 {
            println!(
                "A removed from the In-sync set, the first batch acknowledged without it, in {:?}",
                start.elapsed()
            );
            assert!(!cluster.nodes[p].lists_in_sync(a_id));
        }
    }
    println!(
        "{BACKLOG} documents acknowledged without A in {:?}",
        start.elapsed()
    );
    assert_eq!(durable(&cluster.nodes[a].coordinator, id), a_cut);

    // The restart, A reconnected as the Primary Replica's Node stops. `asking`: the restarted
    // Node's messages to the Leader are lost until it takes A's first ask (its wrapper, below).
    let term = s.primary_term;
    let (network, a_node) = (
        Arc::clone(&cluster.network),
        Arc::clone(&cluster.nodes[a].coordinator),
    );
    let p_durable = durable(&cluster.nodes[p].coordinator, id);
    let start = Instant::now();
    let (opened_from, a_durable) = cluster.restart_with(p, || {
        network.heal();
        if asking {
            network.cut_one_way(&p_at, &leader_at);
        }
        (Instant::now(), durable(&a_node, id))
    });
    drop(a_node);
    // Each ask of A the restarted Node took: when, and its answer's bytes; the first heals the
    // network, its removals of A proposed from then on reaching the Leader. `slow` delays the
    // answer, the ask taken.
    let taken: Arc<Mutex<Vec<(Instant, usize)>>> = Arc::default();
    let (took, weak) = (Arc::clone(&taken), Arc::downgrade(&cluster.network));
    cluster.network.wrap(&p_at, move |inner| -> Handler {
        Arc::new(move |request: Vec<u8>| {
            let from_a = matches!(shard_op(&request), Some(ShardRequest::ShipReplica { node, .. }) if node == a_id);
            let (inner, took, weak) = (Arc::clone(&inner), Arc::clone(&took), weak.clone());
            Box::pin(async move {
                let answer = inner(request).await;
                if from_a && shipped(&answer) {
                    let first = {
                        let mut took = took.lock().unwrap();
                        took.push((Instant::now(), answer.len()));
                        took.len() == 1
                    };
                    if let Some(network) = weak.upgrade().filter(|_| first) {
                        network.heal();
                    }
                    if let Some(slow) = slow {
                        tokio::time::sleep(slow).await;
                    }
                }
                answer
            })
        })
    });
    let restarted = Instant::now();
    println!(
        "the Primary Replica's Node restarted in {:?}",
        restarted - start
    );
    let api = cluster.nodes[p].api.clone();
    let writes = std::thread::spawn(move || {
        let writes = BACKLOG..=BACKLOG + AFTER;
        (writes.map(|i| {
            let sent = Instant::now();
            let answered = put_counted(&api, i, Duration::from_secs(30));
            (i, answered, sent.elapsed())
        }))
        .collect::<Vec<_>>()
    });

    // It measures the Primary Replica it restarted, under the outside commit.
    let catalog = cluster.nodes[p].coordinator.catalog();
    let held = &catalog.collection(1, "articles").unwrap().shards[0];
    assert_eq!(
        held.primary_replica,
        Some(p_id),
        "measured something else: the restarted Node does not hold the Primary Replica"
    );
    let replica = cluster.nodes[p].coordinator.replicas(id)[0].shard.replica();
    assert!(
        replica.role == ReplicaRole::PrimaryReplica && replica.outside_commit,
        "measured something else: the Primary Replica reopened {replica:?}, not under the outside commit"
    );
    let start = Instant::now();
    eventually("the restarted Node takes A's first ask", || {
        !taken.lock().unwrap().is_empty()
    });
    println!(
        "A's first ask taken {:?} after the restart",
        start.elapsed()
    );
    let writes = writes.join().unwrap();
    let timeout = Config::default().server.replica_lag_timeout;
    let first_ask = taken.lock().unwrap()[0];
    let asked = first_ask.0.saturating_duration_since(opened_from);
    // When the Leader took each change of A's since the restarted Node began to open.
    let of_a = |removal: bool| -> Vec<Duration> {
        (cluster.changes.lock().unwrap().iter())
            .filter(|(at, change)| {
                *at >= opened_from
                    && match change {
                        Change::RemoveFromInSync { node, .. } => removal && *node == a_id,
                        Change::InSync { node, .. } => !removal && *node == a_id,
                        _ => false,
                    }
            })
            .map(|(at, _)| *at - opened_from)
            .collect()
    };
    let (removals, admissions) = (of_a(true), of_a(false));
    let silent = removals.iter().any(|at| *at < timeout);
    let lag = p_durable - a_durable;
    let documents: u64 = (batches.iter())
        .filter(|(last, _)| *last > a_durable)
        .map(|(_, n)| n)
        .sum();

    let says = |line: String| println!("RESTART PAUSE: ({variant}) {line}");
    says(format!(
        "variant: {}, backlog {BACKLOG} documents in batches of {BATCH}",
        match (asking, slow) {
            (false, _) => "natural, the Leader reached as the Node opens".to_string(),
            (true, None) => "realistic backlog, no delay".to_string(),
            (true, Some(slow)) =>
                format!("slow link, the restarted Node's answers to A delayed {slow:?}"),
        }
    ));
    says(format!(
        "A's lag at the restart: {lag} Seqs, {documents} documents (the Primary Replica durable through Seq {p_durable}, A through {a_durable})"
    ));
    says(format!(
        "case: {}; A's first ask taken {asked:?} after the restarted Node began to open ({:?} after it was up), its answer {} bytes, {} asks taken; at the Leader since it began to open, A's removals {removals:?}, admissions {admissions:?}",
        match silent {
            true => "silent (A let go of at a lag look before it asked)",
            false => "asking (A asked before any lag look let it go)",
        },
        first_ask.0.saturating_duration_since(restarted),
        first_ask.1,
        taken.lock().unwrap().len()
    ));
    let answered = |answered: &Option<(StatusCode, u32)>| match answered {
        Some((status, held)) => format!("{status} after {held} 429 backpressure"),
        None => "unanswered".into(),
    };
    let (first, after) = writes.split_first().unwrap();
    says(format!(
        "first write, doc-{}: paused {:?}, {}",
        first.0,
        first.2,
        answered(&first.1)
    ));
    for (i, got, paused) in after {
        says(format!(
            "write after, doc-{i}: paused {paused:?}, {}",
            answered(got)
        ));
    }

    assert!(!asking || !silent, "measured the silent case, not the asking one: A was let go of before it asked, its removals at the Leader {removals:?} after the restart");
    assert!(
        !asking || asked + Duration::from_secs(1) < timeout,
        "could not establish the asking case: A first asked {asked:?} after the restart, near its lapse"
    );
    if slow.is_some() {
        assert!(
            !removals.is_empty(),
            "measured something else: A, its answers slowed, caught up within server.replica_lag_timeout"
        );
    }
    let now = cluster.nodes[0].coordinator.catalog();
    let now = &now.collection(1, "articles").unwrap().shards[0];
    assert_eq!(
        (now.primary_replica, now.primary_term),
        (Some(p_id), term),
        "measured something else: the Primary Replica failed over"
    );
    // Every write acknowledged within 30 s, and none lost: each is on the Primary Replica.
    for (i, answered, _) in &writes {
        assert_eq!(
            answered.map(|(status, _)| status),
            Some(StatusCode::OK),
            "doc-{i} is not acknowledged within 30 s"
        );
    }
    let rt = runtime();
    for i in 0..=BACKLOG + AFTER {
        let path = document(&format!("doc-{i}"));
        let mut got = StatusCode::SERVICE_UNAVAILABLE;
        eventually(&format!("doc-{i} is read"), || {
            got = rt.block_on(call(&cluster.nodes[p].api, "GET", &path, "")).0;
            got != StatusCode::SERVICE_UNAVAILABLE
        });
        assert_eq!(got, StatusCode::OK, "doc-{i}, acknowledged, is lost");
    }
    if budgets() {
        assert!(
            first.2 < budget,
            "the first write after the restart paused {:?}, past its bound {budget:?}",
            first.2
        );
    }
}

/// A Node restart's budget, 2 s (design section 9.3), with a Secondary Replica far behind:
/// the restarted Node reaches the Leader as it opens, and lets go of A at its first lag look,
/// asking or not (thoth-ng-6xc9.144, [`restart_with_a_far_behind`]). The test that guards the
/// budget.
#[test]
fn a_restart_s_pause_with_a_secondary_replica_far_behind_the_leader_reached_as_the_node_opens() {
    restart_with_a_far_behind("natural", false, None, Duration::from_secs(2));
}

/// The Node-restart pause, A far behind by a realistic backlog and asking, no delay, within
/// the Node-restart budget, 2 s (thoth-ng-6xc9.144, [`restart_with_a_far_behind`]).
#[test]
fn a_restart_s_pause_with_a_secondary_replica_far_behind_and_asking() {
    restart_with_a_far_behind("a", true, None, Duration::from_secs(2));
}

/// The Node-restart pause, A far behind and asking over a link too slow for it to catch up
/// within `server.replica_lag_timeout`, the restarted Node's answers to it delayed 10 s
/// (thoth-ng-6xc9.144, [`restart_with_a_far_behind`]): writes wait for A's lapse. The owner's
/// exception to the Node-restart budget (design section 9.3, 2026-12-14): the first write pauses
/// less than `server.replica_lag_timeout` plus 1.5 s, 6.5 s with the defaults.
#[test]
fn a_restart_s_pause_with_a_secondary_replica_far_behind_and_asking_over_a_slow_link() {
    let bound = Config::default().server.replica_lag_timeout + Duration::from_millis(1_500);
    restart_with_a_far_behind("b", true, Some(Duration::from_secs(10)), bound);
}

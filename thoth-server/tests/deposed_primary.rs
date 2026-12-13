//! A deposed Primary Replica's searches (clustering design section 9.4, INVARIANTS RT2 and
//! CL12, thoth-ng-6xc9.95). A Primary Replica serves searches as long as its Node's Catalog
//! names it so; deposed by a change of Primary Replica its Node has not applied, it would answer
//! from a log lacking the writes the Replica named acknowledges. So a Primary Replica whose
//! In-sync set holds other members serves searches only while it holds a lease from each, or
//! its Node's Catalog is current; and the Replica named takes writes only once it has waited out
//! the lease it granted and a Catalog window past the change.
//!
//! Each test runs three Nodes in one process, on one in-memory network: the Leader, draining
//! when the Collection is created, so its one Shard's two Replicas are on the two others. The
//! Primary Replica's Node is cut off from the Secondary Replica's, and the Leader names that one
//! the Primary Replica once the first is silent past `server.primary_replica_timeout`. A client
//! writes through the Leader's Node, each write given up after a second, while another searches
//! through the deposed Primary Replica's Node, which reaches no other Replica: an answered search
//! is that Replica's. No such search starts after a write the Replica named acknowledged.
mod common;

use axum::http::StatusCode;
use axum::Router;
use common::*;
use serde_json::json;
use std::path::Path;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, OnceLock};
use std::thread::JoinHandle;
use std::time::{Duration, Instant};
use thoth_engine::fs::RealFs;
use thoth_engine::telemetry::Telemetry;
use thoth_server::admin;
use thoth_server::catalog::{Catalog, ShardRange};
use thoth_server::coordinator::Coordinator;
use thoth_server::transport::{Faults, Handler, InMemoryNetwork};
use uuid::Uuid;

/// How long a Catalog stays current past its Leader's last word with the default settings: a
/// third of `server.replica_lag_timeout`, 5 s, at most the Catalog's least election timeout.
const WINDOW: Duration = Duration::from_millis(1_500);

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

    fn address(&self) -> String {
        let catalog = self.coordinator.catalog();
        catalog.nodes[&self.id()].addr.cluster.clone().unwrap()
    }

    /// The first Shard of `articles` as this Node reads it.
    fn shard(&self) -> ShardRange {
        let catalog = self.coordinator.catalog();
        catalog.collection(1, "articles").unwrap().shards[0].clone()
    }
}

/// A Node over `dir` on `network`, on the default settings, holding the tests' cluster key.
fn node(dir: &Path, network: &Arc<InMemoryNetwork>) -> Node {
    let mut config = config(dir);
    config.server.cluster_key_file = dir.join("cluster.key");
    std::fs::write(&config.server.cluster_key_file, "cluster-key-for-tests").unwrap();
    config.engine.log.seal_age = Duration::from_millis(100);
    config.engine.log.maintenance_interval = Duration::from_millis(50);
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

/// Three Nodes, the first the Leader and the others joined to it.
struct Cluster {
    network: Arc<InMemoryNetwork>,
    _dirs: Vec<tempfile::TempDir>,
    nodes: Vec<Node>,
}

impl Cluster {
    fn of_three() -> Self {
        global_telemetry();
        let network = InMemoryNetwork::new(0, Faults::default());
        let dirs: Vec<_> = (0..3).map(|_| tempfile::tempdir().unwrap()).collect();
        let nodes: Vec<Node> = dirs.iter().map(|d| node(d.path(), &network)).collect();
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
            _dirs: dirs,
            nodes,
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

    /// Messages between the Nodes at `a` and `b` are lost, either way.
    fn partition(&self, a: usize, b: usize) {
        let (a, b) = (self.nodes[a].address(), self.nodes[b].address());
        self.network.partition(&a, &b);
    }
}

impl Drop for Cluster {
    /// Stops every Node before its directory goes, at a test's end or a failure's unwind.
    fn drop(&mut self) {
        stop_all(self.nodes.drain(..).map(|n| n.coordinator));
    }
}

/// Waits until `holds` holds, for at most 60 s, `what` saying what it waits for.
fn eventually(what: &str, mut holds: impl FnMut() -> bool) {
    let start = Instant::now();
    while !holds() {
        assert!(start.elapsed() < Duration::from_secs(60), "{what}");
        std::thread::sleep(Duration::from_millis(10));
    }
}

/// A search of every document through `api`: its status.
fn search_every(api: &Router) -> StatusCode {
    let every = json!({ "filter": { "range": { "field": "year", "gte": 0 } }, "top_k": 100 });
    let path = format!("{COLLECTIONS}/articles/search");
    runtime()
        .block_on(call(api, "POST", &path, &every.to_string()))
        .0
}

/// What a call between Nodes is: its shard op's name, or its own (`Append`, Raft's).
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

/// `articles`, one Shard of two Replicas, placed on the second and third Nodes, the Leader
/// draining meanwhile; 20 documents written, and searched through the Primary Replica's Node.
/// Returns the cluster, and where the Primary Replica's Node and the Secondary Replica's are.
fn off_the_leader() -> (Cluster, usize, usize) {
    let cluster = Cluster::of_three();
    let leader = &cluster.nodes[0].coordinator;
    let drained = runtime().block_on(leader.drain(leader.node_id(), true));
    drained.unwrap();
    let mut decl = articles(1);
    decl["replicas"] = json!(2);
    let body = decl.to_string();
    eventually("the Collection is created", || {
        let created = runtime().block_on(call(&cluster.nodes[0].api, "POST", COLLECTIONS, &body));
        created.0 == StatusCode::CREATED
    });
    let s = loop {
        let s = cluster.same().collection(1, "articles").unwrap().shards[0].clone();
        if s.placement.len() == 2 && s.in_sync == s.placement {
            break s;
        }
        std::thread::sleep(Duration::from_millis(20));
    };
    let p = cluster.at(s.primary_replica.unwrap());
    let r = cluster.at(s.secondary_replicas().next().unwrap());
    assert!(p != 0 && r != 0, "{s:#?}");
    let documents: Vec<_> = (0..20).map(batch_article).collect();
    let body = json!({ "documents": documents }).to_string();
    let path = format!("{COLLECTIONS}/articles/documents");
    let written = runtime().block_on(call(&cluster.nodes[p].api, "POST", &path, &body));
    assert_eq!(written.0, StatusCode::OK, "{}", written.1);
    eventually("the Primary Replica's Node answers searches", || {
        search_every(&cluster.nodes[p].api) == StatusCode::OK
    });
    (cluster, p, r)
}

/// When each write was acknowledged.
type Acked = Vec<Instant>;

/// Each search's start and status.
type Searched = Vec<(Instant, StatusCode)>;

/// A client writing through one Node, each write given up after a second and each
/// acknowledgement's time kept, and another searching every document through another Node,
/// each search's start and status kept, each about every 20 ms, until stopped.
struct Watch {
    running: Arc<AtomicBool>,
    acked: Arc<Mutex<Acked>>,
    searched: Arc<Mutex<Searched>>,
    threads: Vec<JoinHandle<()>>,
}

impl Watch {
    fn start(writes: &Router, searches: &Router) -> Self {
        let running = Arc::new(AtomicBool::new(true));
        let acked: Arc<Mutex<Acked>> = Arc::default();
        let searched: Arc<Mutex<Searched>> = Arc::default();
        let (api, go, log) = (writes.clone(), Arc::clone(&running), Arc::clone(&acked));
        let writer = std::thread::spawn(move || {
            for i in 1000.. {
                if !go.load(Ordering::SeqCst) {
                    return;
                }
                let (path, body) = (document(&format!("doc-{i}")), article(i).to_string());
                let put = async {
                    let put = call(&api, "PUT", &path, &body);
                    tokio::time::timeout(Duration::from_secs(1), put).await
                };
                let put = runtime().block_on(put);
                if matches!(put, Ok((StatusCode::OK, _))) {
                    log.lock().unwrap().push(Instant::now());
                }
                std::thread::sleep(Duration::from_millis(20));
            }
        });
        let (api, go, log) = (
            searches.clone(),
            Arc::clone(&running),
            Arc::clone(&searched),
        );
        let searcher = std::thread::spawn(move || {
            while go.load(Ordering::SeqCst) {
                let started = Instant::now();
                log.lock().unwrap().push((started, search_every(&api)));
                std::thread::sleep(Duration::from_millis(20));
            }
        });
        Self {
            running,
            acked,
            searched,
            threads: vec![writer, searcher],
        }
    }

    /// Waits until the client has acknowledged `n` writes more than it had.
    fn wrote(&self, n: usize) {
        let from = self.acked.lock().unwrap().len();
        eventually("the client writes", || {
            self.acked.lock().unwrap().len() >= from + n
        });
    }

    /// Stops both: the writes acknowledged and the searches made.
    fn stop(self) -> (Acked, Searched) {
        self.running.store(false, Ordering::SeqCst);
        for thread in self.threads {
            thread.join().unwrap();
        }
        let acked = self.acked.lock().unwrap().clone();
        let searched = self.searched.lock().unwrap().clone();
        (acked, searched)
    }
}

/// Waits, reading every 2 ms, until the Node at `at` reads Node `named` the first Shard's
/// Primary Replica; when it first did.
fn named(cluster: &Cluster, at: usize, named: Uuid) -> Instant {
    eventually("the Replica is named the Primary Replica", || {
        cluster.nodes[at].shard().primary_replica == Some(named)
    });
    Instant::now()
}

/// The Primary Replica's Node at `p` was cut off at `cut` from the Secondary Replica's at `r`,
/// and the Leader hears it no more; the Leader names the Secondary Replica. Checks what `watch` saw: a write acknowledged once the Replica named took
/// the role, within a few seconds of the change, and no search the deposed one answered started
/// after it, though it answered one after the cut.
fn missed_nothing(cluster: &Cluster, (p, r): (usize, usize), watch: Watch, cut: Instant) {
    let id = cluster.nodes[r].id();
    // The deposed Primary Replica can acknowledge nothing after the cut: its In-sync set holds
    // the Replica it is cut off from, and its Node reaches no Leader to remove it.
    let changed = named(cluster, 0, id);
    watch.wrote(5);
    // Settled: the deposed one would have served anything stale by now.
    std::thread::sleep(WINDOW + Duration::from_secs(3));
    let deposed_read = cluster.nodes[p].shard().primary_replica == Some(id);
    let (acked, searched) = watch.stop();
    let first = acked
        .into_iter()
        .find(|at| *at > cut + Duration::from_secs(1));
    let first = first.expect("no write acknowledged by the Replica named");
    let answered = searched.iter().filter(|(_, s)| *s == StatusCode::OK);
    let last = answered
        .map(|(at, _)| *at)
        .max()
        .expect("it answered no search");
    println!(
        "the change read on the Leader {:?} past the cut, the first write acknowledged {:?} past that, the deposed one's last search answered {:?} past the cut, its Node read the change: {deposed_read}",
        changed - cut,
        first.saturating_duration_since(changed),
        last.saturating_duration_since(cut),
    );
    assert!(last > cut, "it answered no search once cut");
    for (at, status) in &searched {
        let after = at.saturating_duration_since(first);
        assert!(
            *status != StatusCode::OK || *at < first,
            "a search the deposed Primary Replica answered started {after:?} after a write the Replica named acknowledged",
        );
    }
    assert!(first < changed + WINDOW + Duration::from_secs(5));
}

/// A deposed Primary Replica cut off from every Node: its Catalog is current no more a window
/// past the cut, the lease from its Secondary Replica runs out within a lease past it, so it
/// serves no search well before that one is named, `server.primary_replica_timeout` past the
/// cut. It fails with the Primary Replica serving searches whatever its contact: it answers its
/// Node's searches from its log without bound.
#[test]
fn a_deposed_primary_replica_cut_off_from_every_node_serves_no_search_missing_a_write_the_one_named_acknowledged(
) {
    let (cluster, p, r) = off_the_leader();
    let watch = Watch::start(&cluster.nodes[0].api, &cluster.nodes[p].api);
    watch.wrote(10);
    cluster.partition(p, r);
    cluster.partition(p, 0);
    let cut = Instant::now();
    missed_nothing(&cluster, (p, r), watch, cut);
}

/// A deposed Primary Replica whose Node hears the Leader: the Leader hears nothing back from it,
/// so it counts it down and names the Secondary Replica, whose lease ran out long before, as
/// the two Nodes are cut off; and its Raft messages reach the deposed one's Node 300 ms late.
/// Its Catalog current, it serves searches until its Node applies the change, a heartbeat and
/// those 300 ms past the commit at most; the Replica named takes writes only a window past its
/// own apply. It fails with no window: the one named, its lease run out, takes writes as it
/// applies the change, and the deposed one answers its Node's searches 300 ms and more on.
#[test]
fn a_deposed_primary_replica_whose_node_hears_the_leader_serves_no_search_missing_a_write_the_one_named_acknowledged(
) {
    let (cluster, p, r) = off_the_leader();
    let late = Arc::new(AtomicBool::new(false));
    let set = Arc::clone(&late);
    cluster
        .network
        .wrap(&cluster.nodes[p].address(), move |inner| -> Handler {
            Arc::new(move |request: Vec<u8>| {
                let (inner, late) = (Arc::clone(&inner), set.load(Ordering::SeqCst));
                Box::pin(async move {
                    if late && call_name(&request).as_deref() == Some("Append") {
                        tokio::time::sleep(Duration::from_millis(300)).await;
                    }
                    inner(request).await
                })
            })
        });
    let watch = Watch::start(&cluster.nodes[0].api, &cluster.nodes[p].api);
    watch.wrote(10);
    late.store(true, Ordering::SeqCst);
    cluster.partition(p, r);
    let (from, to) = (cluster.nodes[p].address(), cluster.nodes[0].address());
    cluster.network.cut_one_way(&from, &to);
    let cut = Instant::now();
    missed_nothing(&cluster, (p, r), watch, cut);
    let id = cluster.nodes[r].id();
    assert_eq!(
        cluster.nodes[p].shard().primary_replica,
        Some(id),
        "its Node hears the Leader"
    );
}

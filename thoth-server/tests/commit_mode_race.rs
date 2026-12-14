//! CL2, CL6 (thoth-ng-6xc9.119): a Primary Replica's Node whose reconcile read the Catalog
//! before its Secondary Replica's admission to the In-sync set, and is held there, never takes
//! the Primary Replica out of the outside commit while the Catalog lists that Replica in the
//! set, nor acknowledges a write the Replica lacks. The reconcile runs under the Node's lock on
//! changes, and so does the admission, which commits `Change::InSync` and reads it applied before
//! it lets go: the admission waits for the reconcile, whose Catalog read is then the latest.
//!
//! Two Nodes in one process, on one in-memory network, each over its own data directory through
//! a `FaultFs` of its own. The reconcile is held at the write of the Collection's field
//! dictionary an alter adding a field makes, after its Catalog read and before it sets the
//! Shard's commit mode (`Coordinator::realign`, then `Coordinator::hold_move`).
mod common;

use axum::http::StatusCode;
use axum::Router;
use common::*;
use serde_json::json;
use std::collections::BTreeSet;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, OnceLock};
use std::time::{Duration, Instant};
use thoth_engine::fs::{FaultFs, RealFs};
use thoth_engine::telemetry::Telemetry;
use thoth_server::admin;
use thoth_server::catalog::{Catalog, Collection};
use thoth_server::coordinator::Coordinator;
use thoth_server::host::ShardHost;
use thoth_server::shard_service::ShardRequest;
use thoth_server::transport::{Faults, Handler, InMemoryNetwork};
use uuid::Uuid;

/// A Node: its Coordinator and its API.
struct Node {
    coordinator: Arc<Coordinator>,
    api: Router,
}

/// Two Nodes, each through a [`FaultFs`] of its own, the first the Leader, the second joined to
/// it; each drops the Secondary Replicas' asks it takes while `asks_dropped`. Dropped, it
/// releases every disk held, which a Node's stop would wait on, then stops its Nodes before
/// their directories go.
struct Cluster {
    dirs: Vec<tempfile::TempDir>,
    faults: Vec<Arc<FaultFs>>,
    nodes: Vec<Node>,
    asks_dropped: Arc<AtomicBool>,
}

impl Cluster {
    fn of_two() -> Self {
        global_telemetry();
        let network = InMemoryNetwork::new(0, Faults::default());
        let dirs: Vec<_> = (0..2).map(|_| tempfile::tempdir().unwrap()).collect();
        let faults: Vec<_> = (0..2)
            .map(|_| Arc::new(FaultFs::new(Arc::new(RealFs))))
            .collect();
        let up = |(dir, fs): (&tempfile::TempDir, &Arc<FaultFs>)| {
            let mut config = config(dir.path());
            config.server.cluster_key_file = dir.path().join("cluster.key");
            std::fs::write(&config.server.cluster_key_file, "cluster-key-for-tests").unwrap();
            config.engine.log.seal_age = Duration::from_millis(100);
            config.engine.log.maintenance_interval = Duration::from_millis(50);
            // No change of Primary Replica: a loaded machine's writer may be slow.
            config.server.primary_replica_timeout = Duration::from_secs(60);
            config.validate().unwrap();
            let coordinator = Coordinator::open_on(fs.clone(), &config, Arc::clone(&network));
            let coordinator = coordinator.unwrap();
            let started = admin::Started::new(OnceLock::new());
            let _ = started.set(Arc::clone(&coordinator));
            let admin = admin::router(started, Telemetry::new());
            let node = Node {
                api: thoth_server::http::router(Arc::clone(&coordinator)),
                coordinator,
            };
            (node, admin)
        };
        let (nodes, admins): (Vec<Node>, Vec<Router>) = dirs.iter().zip(&faults).map(up).unzip();
        let address = |n: &Node| {
            let catalog = n.coordinator.catalog();
            catalog.nodes[&n.coordinator.node_id()].addr.cluster.clone()
        };
        let leader = address(&nodes[0]).unwrap();
        runtime().block_on(async {
            let body = json!({ "address": leader }).to_string();
            let joined = call(&admins[1], "POST", "/cluster/join", &body).await;
            assert_eq!(joined.0, StatusCode::OK, "{}", joined.1);
        });
        drop(admins);
        let asks_dropped = Arc::new(AtomicBool::new(false));
        for node in &nodes {
            let gate = Arc::clone(&asks_dropped);
            network.wrap(&address(node).unwrap(), move |inner| -> Handler {
                let gate = Arc::clone(&gate);
                Arc::new(move |request: Vec<u8>| {
                    let ask = matches!(shard_op(&request), Some(ShardRequest::ShipReplica { .. }));
                    match ask && gate.load(Ordering::SeqCst) {
                        true => Box::pin(async { Vec::new() }),
                        false => inner(request),
                    }
                })
            });
        }
        let cluster = Self {
            dirs,
            faults,
            nodes,
            asks_dropped,
        };
        cluster.same();
        cluster
    }

    /// Waits until both Nodes read the same Catalog, and returns it.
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
        (self.nodes.iter())
            .position(|n| n.coordinator.node_id() == id)
            .unwrap()
    }

    /// The Replica of `articles`' Shard the Node at `at` holds, once open.
    fn replica(&self, at: usize, c: &Collection) -> Arc<ShardHost> {
        let mut found = None;
        eventually("the Replica opens", Duration::from_secs(60), || {
            found = self.nodes[at].coordinator.replicas(c.id).into_iter().next();
            found.is_some()
        });
        found.unwrap()
    }
}

impl Drop for Cluster {
    fn drop(&mut self) {
        self.faults.iter().for_each(|f| f.release());
        stop_all(self.nodes.drain(..).map(|n| n.coordinator));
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

/// Waits until `holds` holds, for at most `within`, `what` saying what it waits for.
fn eventually(what: &str, within: Duration, mut holds: impl FnMut() -> bool) {
    let start = Instant::now();
    while !holds() {
        assert!(start.elapsed() < within, "{what}");
        std::thread::sleep(Duration::from_millis(20));
    }
}

/// Puts `doc-{i}` through `api` under the Op id `doc-{i}`: its status.
fn put(api: &Router, i: u64) -> StatusCode {
    let (path, body, op) = (
        document(&format!("doc-{i}")),
        article(i).to_string(),
        format!("doc-{i}"),
    );
    let headers = [("Op-Id", op.as_str())];
    runtime()
        .block_on(send(api, "PUT", &path, &headers, &body))
        .0
}

/// The first Shard of `articles` as `node` reads it: its In-sync set.
fn in_sync(node: &Node) -> BTreeSet<Uuid> {
    let catalog = node.coordinator.catalog();
    catalog.collection(1, "articles").unwrap().shards[0]
        .in_sync
        .clone()
}

/// CL2, CL6 (thoth-ng-6xc9.119): the Primary Replica's Node's reconcile reads the Catalog, the
/// Secondary Replica outside the In-sync set, and is held before it sets the Primary Replica's
/// commit mode; meanwhile the Secondary Replica catches up and keeps up. Throughout, whenever the
/// Primary Replica's Node's Catalog lists the Secondary Replica in the set, the Primary Replica
/// is under the outside commit; a write taken while the Secondary Replica's asks are dropped is
/// never acknowledged while the set holds it; and once it is in the set, every acknowledged write
/// is on it. The admission waits for the reconcile, so the Catalog it read is the latest. Were
/// the admission let in meanwhile, and the reconcile's commit mode taken from its read alone, not
/// through the wait on a member the read misses (CL13), the write would be acknowledged alone:
/// so it fails with both taken away.
#[test]
fn a_reconcile_held_on_a_catalog_read_before_an_admission_never_takes_the_primary_replica_out_of_the_outside_commit(
) {
    let cluster = Cluster::of_two();
    // Out of the In-sync set from the start: its asks are dropped.
    cluster.asks_dropped.store(true, Ordering::SeqCst);
    let mut decl = articles(1);
    decl["replicas"] = json!(2);
    let (decl, start) = (decl.to_string(), Instant::now());
    loop {
        let sent = call(&cluster.nodes[0].api, "POST", COLLECTIONS, &decl);
        let (status, answer) = runtime().block_on(sent);
        if status == StatusCode::CREATED {
            break;
        }
        // A placed Node that has not opened its Replica yet.
        assert_eq!(answer["error"]["code"], "cluster_unavailable", "{answer}");
        assert!(start.elapsed() < Duration::from_secs(120), "{answer}");
    }
    let c = cluster.same().collection(1, "articles").unwrap().clone();
    let s = c.shards[0].clone();
    let (p, d) = (
        s.primary_replica.unwrap(),
        s.secondary_replicas().next().unwrap(),
    );
    let (p, d) = (cluster.at(p), cluster.at(d));
    let (primary, secondary) = (cluster.replica(p, &c), cluster.replica(d, &c));
    let d_id = cluster.nodes[d].coordinator.node_id();
    for i in 0..10 {
        assert_eq!(put(&cluster.nodes[p].api, i), StatusCode::OK);
    }
    assert_eq!(in_sync(&cluster.nodes[p]).len(), 1);
    assert!(!primary.shard.replica().outside_commit);

    // Whenever the Primary Replica's Node lists the Secondary Replica in sync, the Primary
    // Replica commits from outside: the Catalog read first, so a removal since only keeps it so.
    let watching = Arc::new(AtomicBool::new(true));
    let seen_off: Arc<Mutex<Option<String>>> = Arc::default();
    let watch = {
        let (watching, seen_off) = (Arc::clone(&watching), Arc::clone(&seen_off));
        // Held weakly: a failure's teardown does not wait on it.
        let coordinator = Arc::downgrade(&cluster.nodes[p].coordinator);
        let primary = primary.clone();
        std::thread::spawn(move || {
            while watching.load(Ordering::SeqCst) {
                let Some(catalog) = coordinator.upgrade().map(|c| c.catalog()) else {
                    return;
                };
                let s = &catalog.collection(1, "articles").unwrap().shards[0];
                if s.in_sync.contains(&d_id) && !primary.shard.replica().outside_commit {
                    *seen_off.lock().unwrap() = Some(format!("{s:#?}"));
                }
                std::thread::sleep(Duration::from_millis(1));
            }
        })
    };

    // The reconcile of an alter adding a field holds at its write of the field dictionary.
    let collection = cluster.dirs[p]
        .path()
        .join("collections")
        .join(c.id.to_string());
    cluster.faults[p].hold(&collection.join("fields"));
    let alter = {
        let api = cluster.nodes[d].api.clone();
        std::thread::spawn(move || {
            let body = json!({ "put_fields": { "summary": {} } }).to_string();
            let path = format!("{COLLECTIONS}/articles");
            runtime().block_on(call(&api, "PATCH", &path, &body)).0
        })
    };
    eventually(
        "the Primary Replica's Node applies the alter",
        Duration::from_secs(60),
        || {
            let catalog = cluster.nodes[p].coordinator.catalog();
            catalog.collection(1, "articles").unwrap().version > c.version
        },
    );

    // The Secondary Replica catches up and keeps up, as it would to be admitted.
    cluster.asks_dropped.store(false, Ordering::SeqCst);
    eventually(
        "the Secondary Replica catches up",
        Duration::from_secs(60),
        || secondary.shard.durable_seq() == primary.shard.durable_seq(),
    );
    std::thread::sleep(Duration::from_secs(2));
    let admitted_held = in_sync(&cluster.nodes[p]).contains(&d_id);
    println!("admitted while the reconcile was held: {admitted_held}");

    // A write the Secondary Replica cannot hold: acknowledged only while it is out of the set.
    cluster.asks_dropped.store(true, Ordering::SeqCst);
    let lacked = {
        let (api, coordinator) = (
            cluster.nodes[p].api.clone(),
            Arc::clone(&cluster.nodes[p].coordinator),
        );
        std::thread::spawn(move || {
            let status = put(&api, 100);
            let catalog = coordinator.catalog();
            let s = &catalog.collection(1, "articles").unwrap().shards[0];
            (status, s.in_sync.contains(&d_id))
        })
    };
    std::thread::sleep(Duration::from_millis(500));
    // The alter answers once the Primary Replica's Node has reconciled it: not yet.
    assert!(!alter.is_finished());
    cluster.faults[p].release();
    // Well within `server.replica_lag_timeout` (5 s): the set does not lose it for its lag.
    std::thread::sleep(Duration::from_secs(2));
    if lacked.is_finished() {
        let (status, in_set) = lacked.join().unwrap();
        assert!(
            status != StatusCode::OK || !in_set,
            "a write the in-sync Secondary Replica lacked was acknowledged"
        );
    } else {
        cluster.asks_dropped.store(false, Ordering::SeqCst);
        let (status, _) = lacked.join().unwrap();
        assert_eq!(status, StatusCode::OK);
    }
    cluster.asks_dropped.store(false, Ordering::SeqCst);
    let altered = alter.join().unwrap();
    println!("the alter answered {altered}");

    // Admitted once its Node follows: every acknowledged write on it.
    eventually(
        "the Secondary Replica enters the In-sync set",
        Duration::from_secs(60),
        || in_sync(&cluster.nodes[p]).contains(&d_id),
    );
    assert_eq!(put(&cluster.nodes[p].api, 101), StatusCode::OK);
    let pks = (0..10).chain([100, 101]).map(|i| format!("doc-{i}"));
    for pk in pks {
        let got = primary.shard.get(pk.as_bytes()).unwrap();
        assert!(got.is_some(), "{pk}");
        eventually(&pk, Duration::from_secs(60), || {
            secondary.shard.get(pk.as_bytes()).unwrap() == got
        });
    }
    watching.store(false, Ordering::SeqCst);
    watch.join().unwrap();
    let off = seen_off.lock().unwrap().take();
    assert!(
        off.is_none(),
        "the Primary Replica left the outside commit with the Secondary Replica in sync: {}",
        off.unwrap_or_default()
    );
}

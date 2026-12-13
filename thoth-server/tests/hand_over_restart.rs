//! A Move's destination restarted within its hand-over's window (clustering design sections 8 and
//! 9.4, INVARIANTS RT2 and MV6, thoth-ng-6xc9.107). The destination takes writes only a Catalog
//! window past its Node's read of the change, by when the fenced source serves no search missing
//! them; that wait is in memory, so a Replica reopened as the Primary Replica waits a window past
//! its Node's read of a Catalog naming it so, as one handed over does.
//!
//! Three Nodes in one process, on one in-memory network, the Leader first, draining, so that the
//! Collection's one Replica is on another Node, the Move's source, and moves to the third. A client
//! searches through the source's Node, which no other Node answers a search: an answered search
//! is the source's. The source's Node is cut off from the Leader once fenced, at the append of
//! the change's entry, so it never applies the change and serves on its Catalog while current. As
//! soon as the destination's Node reads the change and the source's retire, it restarts, and a
//! write goes through it at once: no search the source answered starts after that write was
//! acknowledged. It fails on the code before, the restarted destination taking the write at once.
mod common;

use axum::http::StatusCode;
use axum::Router;
use common::*;
use serde_json::json;
use std::path::Path;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};
use thoth_server::catalog::{Catalog, ShardRange};
use thoth_server::coordinator::{ApiError, Coordinator};
use thoth_server::shard_service::ShardResponse;
use thoth_server::transport::{Faults, Handler, InMemoryNetwork};
use uuid::Uuid;

/// How long a Catalog stays current past its Leader's last word with the default settings: a
/// third of `server.replica_lag_timeout`, 5 s, at most the Catalog's least election timeout.
const WINDOW: Duration = Duration::from_millis(1_500);

/// A Node: its Coordinator and its API.
struct Node {
    coordinator: Arc<Coordinator>,
    api: Router,
}

impl Node {
    fn id(&self) -> Uuid {
        self.coordinator.node_id()
    }

    /// Where the network reaches it.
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

/// A Node over `dir` on `network`, on the default settings, holding the tests' cluster key; its
/// files not synced, so that it restarts well within a Catalog window on a loaded machine.
fn node(dir: &Path, network: &Arc<InMemoryNetwork>) -> Node {
    let mut config = config(dir);
    config.server.cluster_key_file = dir.join("cluster.key");
    std::fs::write(&config.server.cluster_key_file, "cluster-key-for-tests").unwrap();
    config.validate().unwrap();
    let coordinator = Coordinator::open_on(unsynced_fs(), &config, Arc::clone(network));
    let coordinator = coordinator.unwrap();
    Node {
        api: thoth_server::http::router(Arc::clone(&coordinator)),
        coordinator,
    }
}

/// Three Nodes, the first the Leader and the others joined to it.
struct Cluster {
    network: Arc<InMemoryNetwork>,
    dirs: Vec<tempfile::TempDir>,
    nodes: Vec<Node>,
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
        let cluster = Self {
            network,
            dirs,
            nodes,
        };
        cluster.same();
        cluster
    }

    /// Waits until every Node reads the same Catalog, and returns it.
    fn same(&self) -> Arc<Catalog> {
        let start = Instant::now();
        loop {
            let read: Vec<_> = (self.nodes.iter())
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

    /// Restarts the Node at `at` on what its files hold, as a supervisor restarts a Node that
    /// stopped.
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

/// What a call between Nodes is: its shard op's name, `true`, or its own (`Append`, Raft's),
/// `false`.
fn call_name(request: &[u8]) -> Option<(String, bool)> {
    use ciborium::Value;
    let Ok(Value::Map(call)) = ciborium::from_reader::<Value, _>(request) else {
        return None;
    };
    match call.first()? {
        (Value::Text(call), Value::Map(op)) if call == "ShardOp" => {
            Some((op.first()?.0.as_text()?.to_owned(), true))
        }
        (Value::Text(call), _) => Some((call.clone(), false)),
        _ => None,
    }
}

/// Whether `request` is Raft's append of entries, not a heartbeat.
fn appends_entries(request: &[u8]) -> bool {
    use ciborium::Value;
    let Ok(Value::Map(call)) = ciborium::from_reader::<Value, _>(request) else {
        return false;
    };
    let Some((Value::Text(name), Value::Array(append))) = call.first() else {
        return false;
    };
    let fields = append.get(1).and_then(Value::as_map);
    let entries = fields.and_then(|f| f.iter().find(|(k, _)| k.as_text() == Some("entries")));
    let entries = entries.and_then(|(_, e)| e.as_array());
    name == "Append" && entries.is_some_and(|e| !e.is_empty())
}

/// The Node at `at` answers each search's clauses round unavailable.
fn refuses_searches(cluster: &Cluster, at: usize) {
    let mut refusal = Vec::new();
    let unavailable = Err::<(), _>(ApiError::ShardUnavailable);
    ciborium::into_writer(&unavailable, &mut refusal).unwrap();
    let wrap = move |inner: Handler| -> Handler {
        Arc::new(move |request: Vec<u8>| {
            if call_name(&request) != Some(("Search".to_owned(), true)) {
                return inner(request);
            }
            let refusal = refusal.clone();
            Box::pin(async move { refusal })
        })
    };
    cluster.network.wrap(&cluster.nodes[at].address(), wrap);
}

/// The Move's source's Node: once fenced, from the first append of entries on, the hand-over's
/// change, Raft's messages reach it no more, the shard ops still do.
#[derive(Default)]
struct Source {
    cutting: AtomicBool,
    deaf: AtomicBool,
    /// The last Seq its Replica committed, as its hand-over answered it; 0 before.
    through: AtomicU64,
    /// When it first answered the hand-over, fenced.
    fenced: Mutex<Option<Instant>>,
}

impl Source {
    /// Wraps the handler of the Node at `at`.
    fn at(cluster: &Cluster, at: usize) -> Arc<Self> {
        let source = Arc::new(Self::default());
        let this = Arc::clone(&source);
        let wrap = move |inner: Handler| -> Handler {
            Arc::new(move |request: Vec<u8>| {
                let (inner, this) = (Arc::clone(&inner), Arc::clone(&this));
                Box::pin(async move {
                    let (name, op) = call_name(&request).unwrap_or_default();
                    if this.cutting.load(Ordering::SeqCst) && appends_entries(&request) {
                        this.deaf.store(true, Ordering::SeqCst);
                    }
                    let raft = !op && ["Append", "Vote", "PreVote", "Snapshot"].contains(&&*name);
                    if raft && this.deaf.load(Ordering::SeqCst) {
                        return Vec::new();
                    }
                    let answer = inner(request).await;
                    let read = ciborium::from_reader::<Result<ShardResponse, ApiError>, _>;
                    if let Ok(Ok(ShardResponse::HandOver { through })) = read(&answer[..]) {
                        this.through.store(through, Ordering::SeqCst);
                        this.fenced.lock().unwrap().get_or_insert_with(Instant::now);
                        this.cutting.store(true, Ordering::SeqCst);
                    }
                    answer
                })
            })
        };
        cluster.network.wrap(&cluster.nodes[at].address(), wrap);
        source
    }
}

/// Moves `articles`, one Shard of one Replica, to another Node under a client searching through
/// the source's Node, cut off from the Leader once fenced; restarts the destination's Node as
/// soon as it reads the change and the source's retire, then writes through it at once. Checks that no search the source
/// answered started after that write was acknowledged, though it answered one once fenced.
#[test]
fn a_destination_restarted_within_its_window_takes_no_write_its_fenced_source_serves_searches_missing(
) {
    let mut cluster = Cluster::of_three();
    let leader = Arc::clone(&cluster.nodes[0].coordinator);
    runtime()
        .block_on(leader.drain(leader.node_id(), true))
        .unwrap();
    let body = articles(1).to_string();
    eventually("the Collection is created", || {
        let created = runtime().block_on(call(&cluster.nodes[0].api, "POST", COLLECTIONS, &body));
        created.0 == StatusCode::CREATED
    });
    let c = loop {
        let catalog = cluster.same();
        let c = catalog.collection(1, "articles").unwrap().clone();
        if c.shards[0].primary_replica.is_some() {
            break c;
        }
        std::thread::sleep(Duration::from_millis(20));
    };
    let a = cluster.at(c.shards[0].primary_replica.unwrap());
    assert_ne!(a, 0, "{c:#?}");
    let b = 3 - a;
    for at in [0, b] {
        refuses_searches(&cluster, at);
    }
    let documents: Vec<_> = (0..20).map(batch_article).collect();
    let body = json!({ "documents": documents }).to_string();
    let path = format!("{COLLECTIONS}/articles/documents");
    let written = runtime().block_on(call(&cluster.nodes[a].api, "POST", &path, &body));
    assert_eq!(written.0, StatusCode::OK, "{}", written.1);
    eventually("the source's Node answers searches", || {
        search_every(&cluster.nodes[a].api) == StatusCode::OK
    });
    let source = Source::at(&cluster, a);
    let running = Arc::new(AtomicBool::new(true));
    let searched: Arc<Mutex<Vec<(Instant, StatusCode)>>> = Arc::default();
    let searcher = {
        let (api, go, log) = (
            cluster.nodes[a].api.clone(),
            Arc::clone(&running),
            Arc::clone(&searched),
        );
        std::thread::spawn(move || {
            while go.load(Ordering::SeqCst) {
                let started = Instant::now();
                log.lock().unwrap().push((started, search_every(&api)));
                std::thread::sleep(Duration::from_millis(20));
            }
        })
    };
    let destination = cluster.nodes[b].id();
    let shard = c.shards[0].shard_id;
    eventually("the Move starts", || {
        let started = runtime().block_on(leader.start_move(c.id, shard, destination));
        assert!(
            matches!(started, Ok(()) | Err(ApiError::ClusterUnavailable(_))),
            "{started:?}"
        );
        started.is_ok()
    });
    let start = Instant::now();
    while cluster.nodes[b].shard().primary_replica != Some(destination) {
        assert!(start.elapsed() < Duration::from_secs(60), "no hand-over");
        std::thread::sleep(Duration::from_millis(2));
    }
    let changed = Instant::now();
    // The source retired too, within a few hundred ms: the destination's Move is done, so its
    // Node stops at once, no Move step holding it.
    eventually("the source retired", || {
        cluster.nodes[b].shard().moving.is_none()
    });
    drop(leader);
    cluster.restart(b);
    let restarted = Instant::now();
    refuses_searches(&cluster, b);
    let (path, body) = (document("probe"), article(0).to_string());
    let written = loop {
        let put = runtime().block_on(call(&cluster.nodes[b].api, "PUT", &path, &body));
        if put.0 == StatusCode::OK {
            break (Instant::now(), put.1["seq"].as_u64().unwrap());
        }
        assert!(changed.elapsed() < Duration::from_secs(60), "{put:?}");
        std::thread::sleep(Duration::from_millis(10));
    };
    // Settled: the source would have served anything stale by now.
    std::thread::sleep(WINDOW + Duration::from_secs(1));
    running.store(false, Ordering::SeqCst);
    searcher.join().unwrap();
    let held = source.through.load(Ordering::SeqCst);
    let fenced = source.fenced.lock().unwrap().expect("the source fenced");
    let (first, seq) = written;
    assert!(
        seq > held,
        "the write at Seq {seq}, the source holding {held}"
    );
    let searched = searched.lock().unwrap().clone();
    let answered = searched.iter().filter(|(_, s)| *s == StatusCode::OK);
    let last = answered
        .map(|(at, _)| *at)
        .max()
        .expect("no search answered");
    println!(
        "the change read on the destination's Node {:?} past the fence, its Node up again {:?} past that, the write acknowledged {:?} past its start; the source's last search answered {:?} past the fence",
        changed.saturating_duration_since(fenced),
        restarted.saturating_duration_since(changed),
        first.saturating_duration_since(restarted),
        last.saturating_duration_since(fenced),
    );
    assert!(last > fenced, "it answered no search once fenced");
    for (at, status) in &searched {
        let after = at.saturating_duration_since(first);
        assert!(
            *status != StatusCode::OK || *at < first,
            "a search the fenced source answered started {after:?} after a write past what it holds was acknowledged",
        );
    }
}

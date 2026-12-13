//! A Move's fenced source's searches (clustering design sections 8 and 9.4, INVARIANTS RT2 and
//! MV6, thoth-ng-6xc9.103). Once the source hands over, the destination takes the Shard's writes
//! as soon as a Catalog names it; the source serves searches until its Node applies that change,
//! and a source whose Node does not hear of it would answer from a log lacking those writes. So
//! a fenced source serves searches only while its Node's Catalog is current, alone in its
//! In-sync set too, and the destination takes writes only a Catalog window past the change.
//!
//! Each test runs three Nodes in one process, on one in-memory network, the Leader first. A
//! client writes through the Leader's Node, each write given up after 5 s, while another searches
//! through the source's Node, which no other Node answers a search: an answered search is the
//! source's. Asked to hand over, the source's Node hears the Leader late from then on, or is cut
//! off from it once fenced, as the change is proposed; no search it answered starts after a
//! write past what it holds was acknowledged, though it answered one once fenced.
mod common;

use axum::http::StatusCode;
use axum::Router;
use common::*;
use serde_json::json;
use std::path::Path;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, OnceLock};
use std::thread::JoinHandle;
use std::time::{Duration, Instant};
use thoth_engine::fs::RealFs;
use thoth_engine::telemetry::Telemetry;
use thoth_server::admin;
use thoth_server::catalog::{Catalog, Collection, ShardRange};
use thoth_server::coordinator::{ApiError, Coordinator};
use thoth_server::shard_service::ShardResponse;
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

    /// Sets the Leader, the first Node, draining or not.
    fn drain(&self, draining: bool) {
        let leader = &self.nodes[0].coordinator;
        let drained = runtime().block_on(leader.drain(leader.node_id(), draining));
        drained.unwrap();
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
/// `false`: a write's shard op is an `Append` too.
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

/// How the Move's source's Node hears the Leader from the destination's ask to hand over on.
#[derive(Clone, Copy, PartialEq)]
enum Hears {
    /// Raft's appends reach it 300 ms late, under the 375 ms an append waits for its answer: its
    /// Node hears the Leader, and applies a change that much after the commit.
    Late,
    /// Once fenced, from the first append of entries on, the hand-over's change: Raft's messages
    /// reach it no more, the shard ops still do. Its Node is cut off from the Leader just before
    /// the commit, the latest a cut leaves it the change to learn.
    CutOff,
}

/// What the Move's source's Node is made to do, and what it saw.
struct Source {
    hears: Hears,
    late: AtomicBool,
    cutting: AtomicBool,
    deaf: AtomicBool,
    /// While set, from its fence until the third Node reads the change, it holds a Secondary
    /// Replica's asks, which it would refuse, so that the asking Replica does not back off and
    /// asks the destination as soon as it can: the destination's commit waits on it (CL2).
    asks_held: AtomicBool,
    /// The last Seq its Replica committed, as its hand-over answered it; 0 before.
    through: AtomicU64,
    /// When it first answered the hand-over, fenced.
    fenced: Mutex<Option<Instant>>,
}

impl Source {
    /// Wraps the handler of the Node at `at`.
    fn at(cluster: &Cluster, at: usize, hears: Hears) -> Arc<Self> {
        let source = Arc::new(Self {
            hears,
            late: AtomicBool::new(false),
            cutting: AtomicBool::new(false),
            deaf: AtomicBool::new(false),
            asks_held: AtomicBool::new(false),
            through: AtomicU64::new(0),
            fenced: Mutex::new(None),
        });
        let this = Arc::clone(&source);
        let wrap = move |inner: Handler| -> Handler {
            Arc::new(move |request: Vec<u8>| {
                let (inner, this) = (Arc::clone(&inner), Arc::clone(&this));
                Box::pin(async move {
                    let (name, op) = call_name(&request).unwrap_or_default();
                    let on = |flag: &AtomicBool| flag.load(Ordering::SeqCst);
                    if on(&this.cutting) && appends_entries(&request) {
                        this.deaf.store(true, Ordering::SeqCst);
                    }
                    let raft = !op && ["Append", "Vote", "PreVote", "Snapshot"].contains(&&*name);
                    if raft && on(&this.deaf) {
                        return Vec::new();
                    }
                    if raft && name == "Append" && on(&this.late) {
                        tokio::time::sleep(Duration::from_millis(300)).await;
                    }
                    // Each held 5 s at most: a hand-over asked again never waits on it.
                    let held = Instant::now();
                    while op && name == "ShipReplica" && on(&this.asks_held) {
                        if held.elapsed() > Duration::from_secs(5) {
                            break;
                        }
                        tokio::time::sleep(Duration::from_millis(10)).await;
                    }
                    if op && name == "HandOver" {
                        this.late.store(this.hears == Hears::Late, Ordering::SeqCst);
                    }
                    let answer = inner(request).await;
                    let read = ciborium::from_reader::<Result<ShardResponse, ApiError>, _>;
                    if let Ok(Ok(ShardResponse::HandOver { through })) = read(&answer[..]) {
                        this.through.store(through, Ordering::SeqCst);
                        this.fenced.lock().unwrap().get_or_insert_with(Instant::now);
                        this.asks_held.store(true, Ordering::SeqCst);
                        let cut = this.hears == Hears::CutOff;
                        this.cutting.store(cut, Ordering::SeqCst);
                    }
                    answer
                })
            })
        };
        cluster.network.wrap(&cluster.nodes[at].address(), wrap);
        source
    }
}

/// `articles`, one Shard of `replicas` Replicas, created while the Leader drains so that none is
/// on its Node, 20 documents written, searched through the Primary Replica's Node, which reaches
/// no other Node's search. Returns the cluster, the Collection, where the Primary Replica's Node
/// is, the Move's source, and the Node the Move goes to: with one Replica the other, with two
/// the Leader, which then drains no more.
fn placed(replicas: u64) -> (Cluster, Collection, usize, usize) {
    let cluster = Cluster::of_three();
    cluster.drain(true);
    let mut decl = articles(1);
    decl["replicas"] = json!(replicas);
    let body = decl.to_string();
    eventually("the Collection is created", || {
        let created = runtime().block_on(call(&cluster.nodes[0].api, "POST", COLLECTIONS, &body));
        created.0 == StatusCode::CREATED
    });
    let c = loop {
        let catalog = cluster.same();
        let c = catalog.collection(1, "articles").unwrap().clone();
        let s = &c.shards[0];
        if s.placement.len() == replicas as usize && s.in_sync == s.placement {
            break c;
        }
        std::thread::sleep(Duration::from_millis(20));
    };
    let a = cluster.at(c.shards[0].primary_replica.unwrap());
    assert_ne!(a, 0, "{c:#?}");
    let b = match replicas {
        1 => 3 - a,
        _ => {
            cluster.drain(false);
            0
        }
    };
    for at in (0..3).filter(|at| *at != a) {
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
    (cluster, c, a, b)
}

/// Each acknowledged write's time and Seq.
type Acked = Vec<(Instant, u64)>;

/// Each search's start and status.
type Searched = Vec<(Instant, StatusCode)>;

/// A client writing through one Node, each write given up after 5 s and each acknowledged
/// put's time and Seq kept, and another searching every document through another Node, each
/// search's start and status kept, each about every 20 ms, until stopped.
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
                    tokio::time::timeout(Duration::from_secs(5), put).await
                };
                if let Ok((StatusCode::OK, answer)) = runtime().block_on(put) {
                    let seq = answer["seq"].as_u64().unwrap();
                    log.lock().unwrap().push((Instant::now(), seq));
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

/// Moves the first Shard of `articles`, of `replicas` Replicas, to another Node under a client
/// writing through the Leader's Node and another searching through the source's Node, which
/// `hears` the Leader as it says once asked to hand over; one more write goes through the
/// destination's Node as soon as that Node reads the change. Checks that no search the source
/// answered started after a write past what it holds was acknowledged, though it answered a
/// search once fenced.
fn moved_under_searches(replicas: u64, hears: Hears) {
    let (cluster, c, a, b) = placed(replicas);
    let source = Source::at(&cluster, a, hears);
    let watch = Watch::start(&cluster.nodes[0].api, &cluster.nodes[a].api);
    watch.wrote(10);
    let destination = cluster.nodes[b].id();
    let (leader, shard) = (&cluster.nodes[0].coordinator, c.shards[0].shard_id);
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
    eventually("the third Node reads the change", || {
        cluster.nodes[3 - a - b].shard().primary_replica == Some(destination)
    });
    source.asks_held.store(false, Ordering::SeqCst);
    let (path, body) = (document("probe"), article(0).to_string());
    let put = runtime().block_on(call(&cluster.nodes[b].api, "PUT", &path, &body));
    assert_eq!(put.0, StatusCode::OK, "{}", put.1);
    let seq = put.1["seq"].as_u64().unwrap();
    watch.acked.lock().unwrap().push((Instant::now(), seq));
    watch.wrote(5);
    // Settled: the source would have served anything stale by now.
    std::thread::sleep(WINDOW + Duration::from_secs(3));
    let (acked, searched) = watch.stop();
    let held = source.through.load(Ordering::SeqCst);
    let fenced = source.fenced.lock().unwrap().expect("the source fenced");
    let past = acked.iter().filter(|(_, seq)| *seq > held);
    let first = past.map(|(at, _)| *at).min();
    let first = first.expect("no write acknowledged past what the source holds");
    let answered = searched.iter().filter(|(_, s)| *s == StatusCode::OK);
    let last = answered.map(|(at, _)| *at).max();
    let last = last.expect("it answered no search");
    let applied = cluster.nodes[a].shard().primary_replica == Some(destination);
    println!(
        "the change read on the destination's Node {:?} past the fence, the first write past Seq {held} acknowledged {:?} past that; the source's last search answered {:?} past the fence, its Node read the change: {applied}",
        changed.saturating_duration_since(fenced),
        first.saturating_duration_since(changed),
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
    // The one through the destination's Node is acknowledged before the searches stop; under a
    // loaded machine its Secondary Replica may take seconds to follow it.
    assert!(first < changed + Duration::from_secs(30));
}

/// A Collection of one Replica, its source's Node cut off from the Leader just before the change:
/// the source alone in its In-sync set serves searches only while its Node's Catalog is current,
/// a window past its Leader's last word, and the destination takes writes a window past the
/// change. It fails with the rule of before, the source alone serving whatever its Catalog,
/// without bound.
#[test]
fn a_fenced_source_alone_in_its_set_cut_off_from_the_leader_serves_no_search_missing_a_write_the_destination_acknowledged(
) {
    moved_under_searches(1, Hears::CutOff);
}

/// A Collection of one Replica, its source's Node hearing the Leader 300 ms late: the source
/// serves searches until its Node applies the change, and the destination takes writes only a
/// window past it. It fails with no window, the destination taking writes as it applies the
/// change, the source serving its Node's searches 300 ms and more on.
#[test]
fn a_fenced_source_alone_in_its_set_whose_node_hears_the_leader_serves_no_search_missing_a_write_the_destination_acknowledged(
) {
    moved_under_searches(1, Hears::Late);
}

/// A Collection of two Replicas, its source's Node cut off from the Leader just before the
/// change, the Secondary Replica's Node and the destination's reached: the source serves on its
/// Catalog, current a window past its Leader's last word at most. It fails with no window, the
/// destination taking writes once the Secondary Replica follows it, within that window.
#[test]
fn a_fenced_source_with_another_member_cut_off_from_the_leader_serves_no_search_missing_a_write_the_destination_acknowledged(
) {
    moved_under_searches(2, Hears::CutOff);
}

/// A Collection of two Replicas, its source's Node hearing the Leader 300 ms late. It fails with
/// no window, as for one Replica.
#[test]
fn a_fenced_source_with_another_member_whose_node_hears_the_leader_serves_no_search_missing_a_write_the_destination_acknowledged(
) {
    moved_under_searches(2, Hears::Late);
}

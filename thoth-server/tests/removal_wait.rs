//! A Primary Replica's wait after a member leaves its Shard's In-sync set (clustering design
//! sections 9.2 and 9.4, INVARIANTS CL13, thoth-ng-6xc9.74). A Secondary Replica removed from the
//! set may not know it yet and serve searches on: its Node's Catalog, current, still lists it,
//! for up to a Catalog heartbeat window past the change, or it is in touch with its Primary
//! Replica. So once its Node applies the removal, the Primary Replica acknowledges no write the
//! removed Replica lacks until that window has passed, and, for one taken out of the Shard
//! whose asks it answered, until it has refused it one; then writes are acknowledged again.
//!
//! Each test runs three Nodes in one process, on one in-memory network: the Leader, draining
//! when the Collection is created, so its one Shard's two Replicas are on the two others, and
//! a client writing through the Primary Replica's Node while another searches through the
//! Secondary Replica's, which reaches no other Replica that serves the Shard's searches: an
//! answered search is that Replica's. No such search starts after a write acknowledged past
//! what that Replica holds.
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
use thoth_server::catalog::{Catalog, Collection, ShardRange};
use thoth_server::coordinator::{ApiError, Coordinator};
use thoth_server::host::ShardHost;
use thoth_server::transport::{Faults, Handler, InMemoryNetwork};
use uuid::Uuid;

/// How long a Catalog stays current past its Leader's last word with the default settings: a
/// third of `server.replica_lag_timeout`, 5 s, at most the Catalog's least election timeout,
/// 1.5 s. The Primary Replica waits that long past a removal.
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

    /// Sets the Leader, the first Node, draining or not.
    fn drain(&self, draining: bool) {
        let leader = &self.nodes[0].coordinator;
        let drained = runtime().block_on(leader.drain(leader.node_id(), draining));
        drained.unwrap();
    }

    /// Waits until every Node reads the first Shard of `articles` holding `n` Replicas, all in
    /// sync, and no Move; returns the Collection.
    fn holding(&self, n: usize) -> Collection {
        let start = Instant::now();
        loop {
            let catalog = self.same();
            let c = catalog.collection(1, "articles").unwrap();
            let s = &c.shards[0];
            if s.placement.len() == n && s.in_sync == s.placement && s.moving.is_none() {
                return c.clone();
            }
            assert!(start.elapsed() < Duration::from_secs(120), "{c:#?}");
            std::thread::sleep(Duration::from_millis(20));
        }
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
        std::thread::sleep(Duration::from_millis(20));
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

/// The Node at `at` answers each call named `name` with `answer`, or none when empty, while
/// the flag returned is set.
fn answers(cluster: &Cluster, at: usize, name: &'static str, answer: Vec<u8>) -> Arc<AtomicBool> {
    let on = Arc::new(AtomicBool::new(false));
    let set = Arc::clone(&on);
    let wrap = move |inner: Handler| -> Handler {
        Arc::new(move |request: Vec<u8>| {
            if !set.load(Ordering::SeqCst) || call_name(&request).as_deref() != Some(name) {
                return inner(request);
            }
            let answer = answer.clone();
            Box::pin(async move { answer })
        })
    };
    cluster.network.wrap(&cluster.nodes[at].address(), wrap);
    on
}

/// `articles`, one Shard of two Replicas, placed on the second and third Nodes, the Leader
/// draining meanwhile; 20 documents written, and searched through the Secondary Replica's Node.
/// Returns the cluster, the Collection, and where the Primary Replica's Node and the Secondary
/// Replica's are in it.
fn off_the_leader() -> (Cluster, Collection, usize, usize) {
    let cluster = Cluster::of_three();
    cluster.drain(true);
    let mut decl = articles(1);
    decl["replicas"] = json!(2);
    let body = decl.to_string();
    eventually("the Collection is created", || {
        let created = runtime().block_on(call(&cluster.nodes[0].api, "POST", COLLECTIONS, &body));
        created.0 == StatusCode::CREATED
    });
    let c = cluster.holding(2);
    let s = &c.shards[0];
    let (p, r) = (
        s.primary_replica.unwrap(),
        s.secondary_replicas().next().unwrap(),
    );
    let (p, r) = (cluster.at(p), cluster.at(r));
    assert!(p != 0 && r != 0, "{s:#?}");
    let documents: Vec<_> = (0..20).map(batch_article).collect();
    let body = json!({ "documents": documents }).to_string();
    let path = format!("{COLLECTIONS}/articles/documents");
    let written = runtime().block_on(call(&cluster.nodes[p].api, "POST", &path, &body));
    assert_eq!(written.0, StatusCode::OK, "{}", written.1);
    eventually("the Secondary Replica's Node answers searches", || {
        search_every(&cluster.nodes[r].api) == StatusCode::OK
    });
    (cluster, c, p, r)
}

/// The Replica of the first Shard of `c` the Node at `at` holds open.
fn replica(cluster: &Cluster, at: usize, c: &Collection) -> Arc<ShardHost> {
    let open = cluster.nodes[at].coordinator.replicas(c.id);
    open.into_iter().next().expect("a Replica open")
}

/// Waits, reading every 2 ms, until the Node at `at` reads Node `out` out of the first Shard's
/// In-sync set, and with `placed` false out of its Placement too: when it first read it out of
/// the set since it last read it in, which a removal for its lag on a loaded machine may do
/// before it is taken out.
fn removal(cluster: &Cluster, at: usize, out: Uuid, placed: bool) -> Instant {
    let (start, mut left) = (Instant::now(), None);
    loop {
        let s = cluster.nodes[at].shard();
        match s.in_sync.contains(&out) {
            true => left = None,
            false => {
                let left = *left.get_or_insert_with(Instant::now);
                if s.placement.contains(&out) == placed {
                    return left;
                }
            }
        }
        assert!(start.elapsed() < Duration::from_secs(120), "{s:#?}");
        std::thread::sleep(Duration::from_millis(2));
    }
}

/// Each acknowledged write's time and Seq.
type Acked = Vec<(Instant, u64)>;

/// Each search's start and status.
type Searched = Vec<(Instant, StatusCode)>;

/// A client writing through one Node, each acknowledged put's time and Seq kept, and another
/// searching every document through another Node, each search's start and status kept, each
/// about every 20 ms, until stopped.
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
                let (status, answer) = runtime().block_on(call(&api, "PUT", &path, &body));
                assert_eq!(status, StatusCode::OK, "{answer}");
                let seq = answer["seq"].as_u64().unwrap();
                log.lock().unwrap().push((Instant::now(), seq));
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

/// Checks what `watch` saw, the Secondary Replica `held`, holding its log through Seq `held`
/// once its Primary Replica's Node read its removal at `removed`: no search it answered started
/// after a write acknowledged past `held`; the first such write was acknowledged once the
/// Primary Replica's wait was over, a [`WINDOW`] past the removal or more (less how late this
/// thread read it), and within a few seconds; and it answered a search after `cut`, when it
/// lost touch with its Primary Replica or the Leader, so it could have served one stale.
fn missed_nothing(watch: Watch, held: &ShardHost, (cut, removed): (Instant, Instant)) {
    // Settled: the Replica holds what it ever will until it is reached again.
    std::thread::sleep(WINDOW + Duration::from_secs(3));
    let (acked, searched) = watch.stop();
    let held = held.shard.durable_seq();
    let past = acked.iter().filter(|(_, seq)| *seq > held);
    let first = past.map(|(at, _)| *at).min();
    let first = first.expect("no write acknowledged past what the removed Replica holds");
    let answered = searched
        .iter()
        .filter(|(_, status)| *status == StatusCode::OK);
    let last = answered
        .map(|(at, _)| *at)
        .max()
        .expect("it answered no search");
    let (last, waited) = (last - cut, first.saturating_duration_since(removed));
    let read = removed - cut;
    println!("its searches answered until {last:?} past the cut, its removal read {read:?} past it, the first write it lacks acknowledged {waited:?} past that");
    assert!(!last.is_zero(), "it answered no search once cut");
    for (at, status) in &searched {
        let after = at.saturating_duration_since(first);
        assert!(
            *status != StatusCode::OK || *at < first,
            "a search it answered started {after:?} after a write past what it holds was acknowledged",
        );
    }
    assert!(waited >= WINDOW - Duration::from_millis(300), "{waited:?}");
    assert!(waited < WINDOW + Duration::from_secs(5), "{waited:?}");
}

/// Window 1 of thoth-ng-6xc9.74: a Secondary Replica cut off from its Primary Replica, its Node
/// hearing the Leader, is removed for its lag (CL3) and serves on its Catalog, current, until
/// its Node applies the removal: about a heartbeat past the commit, here a link 200 ms slow on
/// top. Its Primary Replica acknowledges the write that waited on it only a window past its
/// own apply, by when the removed Replica serves no more. It fails with no wait: the write
/// acknowledged as the removal is applied, the Replica serving its Node's searches 200 ms on.
#[test]
fn a_secondary_replica_removed_for_its_lag_while_hearing_the_leader_serves_no_search_missing_a_write_acknowledged_after(
) {
    let (cluster, c, p, r) = off_the_leader();
    let held = replica(&cluster, r, &c);
    let id = cluster.nodes[r].id();
    // Raft's appends reach the Secondary Replica's Node 200 ms late, under the 375 ms an append
    // waits for its answer.
    cluster
        .network
        .wrap(&cluster.nodes[r].address(), |inner| -> Handler {
            Arc::new(move |request: Vec<u8>| {
                let inner = Arc::clone(&inner);
                Box::pin(async move {
                    if call_name(&request).as_deref() == Some("Append") {
                        tokio::time::sleep(Duration::from_millis(200)).await;
                    }
                    inner(request).await
                })
            })
        });
    let watch = Watch::start(&cluster.nodes[p].api, &cluster.nodes[r].api);
    watch.wrote(10);
    cluster.partition(p, r);
    let cut = Instant::now();
    let removed = removal(&cluster, p, id, true);
    missed_nothing(watch, &held, (cut, removed));
}

/// Window 2: a Secondary Replica lagging by 4.8 s, more than two thirds of
/// `server.replica_lag_timeout`, its asks unanswered while its Node hears the Leader, is then
/// cut off from both. Its Catalog stays current up to 1.5 s past the cut, past the earliest
/// its Primary Replica removes it, 0.2 s past the cut; the wait ends past both. It fails with
/// no wait: the write acknowledged as the removal is applied, the Replica serving on.
#[test]
fn a_secondary_replica_cut_off_from_both_while_lagging_past_two_thirds_of_the_timeout_serves_no_search_missing_a_write_acknowledged_after_its_removal(
) {
    let (cluster, c, p, r) = off_the_leader();
    let held = replica(&cluster, r, &c);
    let id = cluster.nodes[r].id();
    let unanswered = answers(&cluster, p, "ShipReplica", Vec::new());
    let watch = Watch::start(&cluster.nodes[p].api, &cluster.nodes[r].api);
    watch.wrote(10);
    unanswered.store(true, Ordering::SeqCst);
    std::thread::sleep(Duration::from_millis(4_800));
    cluster.partition(r, 0);
    cluster.partition(r, p);
    let cut = Instant::now();
    let removed = removal(&cluster, p, id, true);
    missed_nothing(watch, &held, (cut, removed));
}

/// Window 3, for each change that takes a Replica out of its Shard: a Secondary Replica in
/// touch with its Primary Replica, its Node cut off from the Leader past a window so its
/// Catalog is current no more, taken out of its Shard by `take_out` from the Leader, once
/// `three` made it a Shard of three Replicas or not. Its Primary Replica refuses its asks from
/// then on, which puts it out of touch; it acknowledges a write the removed Replica lacks only
/// a window past the later of its apply and its first refusal.
fn taken_out_while_in_touch(
    three: impl FnOnce(&Cluster, &Collection),
    take_out: impl FnOnce(&Cluster, &Collection, Uuid),
) {
    let (cluster, c, p, r) = off_the_leader();
    cluster.drain(false);
    three(&cluster, &c);
    let held = replica(&cluster, r, &c);
    let id = cluster.nodes[r].id();
    // The Primary Replica's Node serves no search of another Node: the Leader's Replica, if
    // any, is not reached from the Secondary Replica's, which so reads its own Replica alone.
    let mut refusal = Vec::new();
    let unavailable = Err::<(), _>(ApiError::ShardUnavailable);
    ciborium::into_writer(&unavailable, &mut refusal).unwrap();
    answers(&cluster, p, "Search", refusal).store(true, Ordering::SeqCst);
    let watch = Watch::start(&cluster.nodes[p].api, &cluster.nodes[r].api);
    watch.wrote(10);
    cluster.partition(r, 0);
    let cut = Instant::now();
    std::thread::sleep(WINDOW + Duration::from_millis(500));
    // Read from before the call, which answers once the Leader has reconciled too.
    let removed = std::thread::scope(|scope| {
        let removed = scope.spawn(|| removal(&cluster, p, id, false));
        take_out(&cluster, &c, id);
        removed.join().unwrap()
    });
    missed_nothing(watch, &held, (cut, removed));
}

/// The remove call (`thoth-ng-6xc9.65`), of a Shard holding three Replicas, the third added on
/// the Leader. It fails with no wait, and with a Replica that stays in touch once refused.
#[test]
fn a_secondary_replica_the_remove_call_takes_out_while_in_touch_serves_no_search_missing_a_write_acknowledged_after(
) {
    let added = |cluster: &Cluster, c: &Collection| {
        let path = format!("/cluster/collections/{}/shards/1/replicas", c.id);
        let body = json!({ "node": cluster.nodes[0].id() }).to_string();
        let added = runtime().block_on(call(&cluster.nodes[0].admin, "POST", &path, &body));
        assert_eq!(added.0, StatusCode::OK, "{}", added.1);
        cluster.holding(3);
    };
    let removed = |cluster: &Cluster, c: &Collection, out: Uuid| {
        let path = format!("/cluster/collections/{}/shards/1/replicas/{out}", c.id);
        let removed = runtime().block_on(call(&cluster.nodes[0].admin, "DELETE", &path, ""));
        assert_eq!(removed.0, StatusCode::OK, "{}", removed.1);
    };
    taken_out_while_in_touch(added, removed);
}

/// `replicas` lowered from 3 to 2 (`thoth-ng-6xc9.9`): the change takes out the Secondary
/// Replica on the Node of the highest id, a Node joined after the Leader.
#[test]
fn a_secondary_replica_a_lowered_replicas_takes_out_while_in_touch_serves_no_search_missing_a_write_acknowledged_after(
) {
    let alter = |cluster: &Cluster, replicas: u32| {
        let (path, body) = (
            format!("{COLLECTIONS}/articles"),
            json!({ "replicas": replicas }),
        );
        let api = &cluster.nodes[0].api;
        let altered = runtime().block_on(call(api, "PATCH", &path, &body.to_string()));
        assert_eq!(altered.0, StatusCode::OK, "{}", altered.1);
    };
    let raised = |cluster: &Cluster, _: &Collection| {
        alter(cluster, 3);
        cluster.holding(3);
    };
    let lowered = |cluster: &Cluster, c: &Collection, out: Uuid| {
        let s = cluster.nodes[0].shard();
        let highest = s.secondary_replicas().max().unwrap();
        assert_eq!(highest, out, "{c:#?}");
        alter(cluster, 2);
    };
    taken_out_while_in_touch(raised, lowered);
}

/// The end of a Move of a Secondary Replica (`thoth-ng-6xc9.21`), to the Leader: the change that
/// admits the copy to the In-sync set takes the Replica it replaces out (`ShardRange::take_out`).
#[test]
fn a_secondary_replica_a_move_replaces_while_in_touch_serves_no_search_missing_a_write_acknowledged_after(
) {
    let moved = |cluster: &Cluster, c: &Collection, out: Uuid| {
        let to = cluster.nodes[0].id();
        let body = json!({ "collection": c.id, "shard": 1, "source": out, "destination": to });
        let admin = &cluster.nodes[0].admin;
        let started = runtime().block_on(call(admin, "POST", "/cluster/moves", &body.to_string()));
        assert_eq!(started.0, StatusCode::OK, "{}", started.1);
    };
    taken_out_while_in_touch(|_, _| {}, moved);
}

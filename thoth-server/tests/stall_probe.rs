//! A Primary Replica's writer slow, not stuck, keeps its place; one stuck is replaced
//! (clustering design section 9.3, INVARIANTS CL4, thoth-ng-6xc9.99). The Node holding a Primary
//! Replica replaces it for `writer_stalled` once its writer has finished no step for
//! `server.primary_replica_timeout`, not once one probe waits past half of it: a probe waits
//! behind every step queued before it, which a loaded machine's syncs made 5 to 7 s long, while
//! the writer went on. And of several members of a lost Primary Replica's In-sync set none
//! answering its Indexing lag, the Leader names none until the silence passes twice the
//! timeout, where it named the lowest Node id at once. A stuck one's lease is withheld before
//! the change (CL12, thoth-ng-6xc9.115), so its writes come back within the pause budget.
//!
//! Nodes in one process, on one in-memory network, each over its own data directory, driven
//! through their HTTP API, as in `replicas.rs`; their files on the real filesystem without real
//! syncs, so that a loaded machine's disk adds no time of its own, and the syncs of a Shard's
//! active log on one Node made slow, or held, at will.
mod common;

use axum::http::StatusCode;
use axum::Router;
use common::*;
use serde_json::json;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Condvar, Mutex, OnceLock};
use std::time::{Duration, Instant};
use thoth_engine::fs::{Fs, FsError, FsFile};
use thoth_engine::telemetry::Telemetry;
use thoth_server::admin;
use thoth_server::catalog::{Catalog, Collection, ShardRange};
use thoth_server::config::Config;
use thoth_server::coordinator::{Coordinator, PRIMARY_REPLICA_CHANGES};
use thoth_server::host::ShardHost;
use thoth_server::transport::{Faults, Handler, InMemoryNetwork};
use uuid::Uuid;

/// What [`SlowFs`] does to the syncs of the active logs under one directory: each takes
/// `delay`, and while `held`, waits until released, as a disk that hangs there.
#[derive(Default)]
struct Syncs {
    state: Mutex<(Option<PathBuf>, Duration, bool)>,
    released: Condvar,
}

impl Syncs {
    /// The syncs of the active logs under `dir` take `delay` from now on.
    fn slow(&self, dir: &Path, delay: Duration) {
        *self.state.lock().unwrap() = (Some(dir.to_owned()), delay, false);
    }

    /// Those syncs wait until [`Self::release`].
    fn hold(&self) {
        self.state.lock().unwrap().2 = true;
    }

    /// Syncs are as fast as the filesystem's again.
    fn release(&self) {
        *self.state.lock().unwrap() = (None, Duration::ZERO, false);
        self.released.notify_all();
    }

    fn sync(&self, path: &Path) {
        let state = self.state.lock().unwrap();
        if !(state.0.as_deref()).is_some_and(|dir| path.starts_with(dir)) {
            return;
        }
        let state = self.released.wait_while(state, |s| s.2).unwrap();
        let delay = state.1;
        drop(state);
        std::thread::sleep(delay);
    }
}

/// [`unsynced_fs`] whose active logs sync as [`Syncs`] says: a Shard's writer slow, or stuck,
/// in its syncs, the rest of the Node as fast as ever.
struct SlowFs {
    inner: Arc<dyn Fs>,
    syncs: Arc<Syncs>,
}

/// A file of [`SlowFs`], with the path it was created or opened at.
struct SlowFile {
    inner: Box<dyn FsFile>,
    path: PathBuf,
    syncs: Arc<Syncs>,
}

impl SlowFs {
    fn wrap(&self, path: &Path, inner: Box<dyn FsFile>) -> Box<dyn FsFile> {
        let name = path.file_name().and_then(|n| n.to_str()).unwrap_or("");
        match name.starts_with("active.log") {
            true => Box::new(SlowFile {
                inner,
                path: path.to_owned(),
                syncs: Arc::clone(&self.syncs),
            }),
            false => inner,
        }
    }
}

impl Fs for SlowFs {
    fn create(&self, path: &Path) -> Result<Box<dyn FsFile>, FsError> {
        Ok(self.wrap(path, self.inner.create(path)?))
    }
    fn open(&self, path: &Path) -> Result<Box<dyn FsFile>, FsError> {
        self.inner.open(path)
    }
    fn open_append(&self, path: &Path) -> Result<Box<dyn FsFile>, FsError> {
        Ok(self.wrap(path, self.inner.open_append(path)?))
    }
    fn rename(&self, from: &Path, to: &Path) -> Result<(), FsError> {
        self.inner.rename(from, to)
    }
    fn remove(&self, path: &Path) -> Result<(), FsError> {
        self.inner.remove(path)
    }
    fn list(&self, dir: &Path) -> Result<Vec<String>, FsError> {
        self.inner.list(dir)
    }
    fn create_dir_all(&self, path: &Path) -> Result<(), FsError> {
        self.inner.create_dir_all(path)
    }
    fn sync_dir(&self, dir: &Path) -> Result<(), FsError> {
        self.inner.sync_dir(dir)
    }
}

impl FsFile for SlowFile {
    fn len(&self) -> u64 {
        self.inner.len()
    }
    fn append(&mut self, buf: &[u8]) -> Result<(), FsError> {
        self.inner.append(buf)
    }
    fn read_at(&self, offset: u64, buf: &mut [u8]) -> Result<(), FsError> {
        self.inner.read_at(offset, buf)
    }
    fn set_len(&mut self, len: u64) -> Result<(), FsError> {
        self.inner.set_len(len)
    }
    fn sync_data(&self) -> Result<(), FsError> {
        self.syncs.sync(&self.path);
        self.inner.sync_data()
    }
    fn sync_all(&self) -> Result<(), FsError> {
        self.syncs.sync(&self.path);
        self.inner.sync_all()
    }
}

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

/// A cluster of Nodes over [`SlowFs`], each with its own [`Syncs`]. Dropped, it releases every
/// sync held, then stops its Nodes before their directories go.
struct Cluster {
    network: Arc<InMemoryNetwork>,
    dirs: Vec<tempfile::TempDir>,
    syncs: Vec<Arc<Syncs>>,
    nodes: Vec<Node>,
}

impl Cluster {
    /// `n` Nodes on the default settings but `tune`, Packs sealed within a tenth of a second,
    /// the first the Leader and the others joined to it; once each holds the same Catalog.
    fn of(n: usize, tune: fn(&mut Config)) -> Self {
        global_telemetry();
        let network = InMemoryNetwork::new(0, Faults::default());
        let dirs: Vec<_> = (0..n).map(|_| tempfile::tempdir().unwrap()).collect();
        let syncs: Vec<_> = (0..n).map(|_| Arc::new(Syncs::default())).collect();
        let up = |(dir, syncs): (&tempfile::TempDir, &Arc<Syncs>)| {
            let mut config = config(dir.path());
            config.server.cluster_key_file = dir.path().join("cluster.key");
            std::fs::write(&config.server.cluster_key_file, "cluster-key-for-tests").unwrap();
            config.engine.log.seal_age = Duration::from_millis(100);
            config.engine.log.maintenance_interval = Duration::from_millis(50);
            tune(&mut config);
            config.validate().unwrap();
            let fs = SlowFs {
                inner: unsynced_fs(),
                syncs: Arc::clone(syncs),
            };
            let coordinator = Coordinator::open_on(Arc::new(fs), &config, Arc::clone(&network));
            let coordinator = coordinator.unwrap();
            let started = admin::Started::new(OnceLock::new());
            let _ = started.set(Arc::clone(&coordinator));
            Node {
                api: thoth_server::http::router(Arc::clone(&coordinator)),
                admin: admin::router(started, Telemetry::new()),
                coordinator,
            }
        };
        let nodes: Vec<Node> = dirs.iter().zip(&syncs).map(up).collect();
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
            dirs,
            syncs,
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

    /// The directory of Shard `s` of `c` on the Node at `at`.
    fn shard_dir(&self, at: usize, c: &Collection, s: &ShardRange) -> PathBuf {
        let collections = self.dirs[at].path().join("collections");
        (collections.join(c.id.to_string())).join(format!("shard-{}", s.shard_id))
    }

    /// The Replica of Shard `s` of `c` the Node at `at` holds open.
    fn replica(&self, at: usize, c: &Collection, s: &ShardRange) -> Arc<ShardHost> {
        let replicas = self.nodes[at].coordinator.replicas(c.id);
        let found = replicas
            .into_iter()
            .find(|r| r.identity.shard_id == s.shard_id);
        found.expect("the Replica open")
    }
}

impl Drop for Cluster {
    /// Releases the syncs held, which a Node's close would wait on, then stops every Node
    /// before `dirs` goes, at a test's end or a failure's unwind.
    fn drop(&mut self) {
        self.syncs.iter().for_each(|s| s.release());
        stop_all(self.nodes.drain(..).map(|n| n.coordinator));
    }
}

/// Sends the create of `articles` on `shards` Shards of `replicas` Replicas each to `node` until
/// it answers 201, as a client does after a 503 of a placed Node that has not opened its
/// Replicas yet.
fn created(node: &Node, shards: u32, replicas: u32) {
    let mut decl = articles(shards);
    decl["replicas"] = json!(replicas);
    let start = Instant::now();
    loop {
        let body = decl.to_string();
        let (status, answer) = runtime().block_on(call(&node.api, "POST", COLLECTIONS, &body));
        if status == StatusCode::CREATED {
            return;
        }
        assert_eq!(answer["error"]["code"], "cluster_unavailable", "{answer}");
        assert!(start.elapsed() < Duration::from_secs(120), "{answer}");
    }
}

/// Waits until every Replica of every Shard of `articles` is in its Shard's In-sync set, as
/// every Node reads it; returns the Collection.
fn all_in_sync(cluster: &Cluster) -> Collection {
    let start = Instant::now();
    loop {
        let catalog = cluster.same();
        let c = catalog.collection(1, "articles").unwrap();
        if c.shards.iter().all(|s| s.in_sync == s.placement) {
            return c.clone();
        }
        assert!(start.elapsed() < Duration::from_secs(60), "{c:#?}");
        std::thread::sleep(Duration::from_millis(20));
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

/// Puts `doc-{i}` through `api` under the Op id `doc-{i}`: its status.
fn put(api: &Router, i: u64) -> StatusCode {
    let (path, body, op) = (
        document(&format!("doc-{i}")),
        article(i),
        format!("doc-{i}"),
    );
    let (body, headers) = (body.to_string(), [("Op-Id", op.as_str())]);
    runtime()
        .block_on(send(api, "PUT", &path, &headers, &body))
        .0
}

/// The Primary Replica, Primary term and In-sync set of `s`.
fn led(s: &ShardRange) -> (Option<Uuid>, u64, std::collections::BTreeSet<Uuid>) {
    (s.primary_replica, s.primary_term, s.in_sync.clone())
}

/// How many changes of Primary Replica of `c` were counted for `cause`.
fn changes(c: &Collection, cause: &str) -> u64 {
    let id = c.id.to_string();
    let labels = [("collection", id.as_str()), ("cause", cause)];
    (global_telemetry().snapshot())
        .counter(PRIMARY_REPLICA_CHANGES, &labels)
        .unwrap_or(0)
}

/// Clients writing `doc-{i}` through `api`, `n` at a time, each `i` once, until dropped: how
/// many were acknowledged, and the statuses other than 200 they saw.
struct Writers {
    stop: Arc<AtomicBool>,
    acknowledged: Arc<AtomicU64>,
    refused: Arc<Mutex<Vec<StatusCode>>>,
    threads: Vec<std::thread::JoinHandle<()>>,
}

impl Writers {
    fn start(api: &Router, n: u64) -> Self {
        let (stop, acknowledged) = (
            Arc::new(AtomicBool::new(false)),
            Arc::new(AtomicU64::new(0)),
        );
        let refused = Arc::new(Mutex::new(Vec::new()));
        let threads = (0..n)
            .map(|k| {
                let (api, stop) = (api.clone(), Arc::clone(&stop));
                let (acknowledged, refused) = (Arc::clone(&acknowledged), Arc::clone(&refused));
                std::thread::spawn(move || {
                    let mut i = 1_000 * (k + 1);
                    while !stop.load(Ordering::SeqCst) {
                        match put(&api, i) {
                            StatusCode::OK => {
                                acknowledged.fetch_add(1, Ordering::SeqCst);
                            }
                            status => refused.lock().unwrap().push(status),
                        }
                        i += 1;
                    }
                })
            })
            .collect();
        Self {
            stop,
            acknowledged,
            refused,
            threads,
        }
    }
}

impl Writers {
    /// Lets each client end with the write it is waiting on.
    fn stop(&self) {
        self.stop.store(true, Ordering::SeqCst);
    }
}

impl Drop for Writers {
    fn drop(&mut self) {
        self.stop();
        for thread in self.threads.drain(..) {
            let _ = thread.join();
        }
    }
}

/// How long `replica`'s writer takes to answer a probe, which waits behind every step queued
/// to it before.
fn probed(replica: &ShardHost) -> Duration {
    let start = Instant::now();
    runtime().block_on(replica.shard.probe_writer()).unwrap();
    start.elapsed()
}

/// Clustering design section 9.3's pause budget, with the default settings: a Primary Replica
/// stuck on a Node that is up stalls its Shard's writes for at most 15 s. Only the owner raises
/// a budget.
const STUCK_PRIMARY_REPLICA: Duration = Duration::from_secs(15);
/// What a loaded machine (other suites running beside this one) may add to one pause. Each pause
/// is held to its budget plus this; the shortest of the runs to the budget itself, which a
/// change that lengthens every pause cannot pass, though load stretches only some.
const LOADED: Duration = Duration::from_secs(2);

/// CL4 (thoth-ng-6xc9.99): a Primary Replica whose writer is slow, each sync of its log taking
/// 4 s under three clients writing, answers its probe only past half of
/// `server.primary_replica_timeout` again and again, which replaced it before; but it finishes
/// a step every few seconds and acknowledges writes, so it keeps its place, its Primary term
/// and its In-sync set, for twice the timeout past the first such probe. And its lease
/// throughout (CL12, thoth-ng-6xc9.115): its Node withholds it only once the writer has gone the
/// timeout less a lease and the drift bound, 5.5 s, without a step.
#[test]
fn a_primary_replica_whose_writer_is_slow_but_making_progress_keeps_its_place() {
    let cluster = Cluster::of(2, |_| {});
    created(&cluster.nodes[0], 1, 2);
    let c = all_in_sync(&cluster);
    let s = c.shards[0].clone();
    let p = cluster.at(s.primary_replica.unwrap());
    let timeout = cluster.nodes[p]
        .coordinator
        .settings()
        .primary_replica_timeout;
    let primary = cluster.replica(p, &c, &s);
    cluster.syncs[p].slow(&cluster.shard_dir(p, &c, &s), Duration::from_secs(4));
    let writers = Writers::start(&cluster.nodes[p].api, 3);
    let grantor = s.secondary_replicas().next().unwrap().as_u128();
    let watching = Arc::new(AtomicBool::new(true));
    let watch = {
        let (primary, watching) = (Arc::clone(&primary), Arc::clone(&watching));
        std::thread::spawn(move || {
            let (mut longest, mut lapsed) = (Duration::ZERO, 0);
            while watching.load(Ordering::SeqCst) {
                longest = longest.max(primary.shard.since_writer_progress());
                lapsed += usize::from(!primary.shard.leased_by([grantor]));
                std::thread::sleep(Duration::from_millis(20));
            }
            (longest, lapsed)
        })
    };
    let (start, mut slow, mut first_slow) = (Instant::now(), 0, None);
    // Until a probe has waited past half the timeout three times, and the timeout twice since
    // the first: the look, probing every second, had its chances.
    while slow < 3 || first_slow.is_none_or(|at: Instant| at.elapsed() < 2 * timeout) {
        assert!(
            start.elapsed() < Duration::from_secs(120),
            "{slow} slow probes"
        );
        let took = probed(&primary);
        if took > timeout / 2 {
            slow += 1;
            first_slow = first_slow.or(Some(Instant::now()));
            println!("a probe answered {took:?} after it was sent");
        }
        assert_eq!(
            led(&cluster.nodes[p].shard()),
            led(&s),
            "the Primary Replica changed"
        );
        std::thread::sleep(Duration::from_millis(200));
    }
    watching.store(false, Ordering::SeqCst);
    let (longest, lapsed) = watch.join().unwrap();
    println!("the writer went {longest:?} at most without a step");
    assert_eq!(lapsed, 0, "the lease lapsed at {lapsed} looks");
    let acknowledged = writers.acknowledged.load(Ordering::SeqCst);
    let refused = writers.refused.lock().unwrap().clone();
    drop(writers);
    println!(
        "{acknowledged} writes acknowledged in {:?}, {refused:?} not",
        start.elapsed()
    );
    assert!(acknowledged > 0, "the writer made no progress");
    let now = cluster.same().collection(1, "articles").unwrap().shards[0].clone();
    assert_eq!(led(&now), led(&s));
    assert_eq!(changes(&c, "writer_stalled"), 0);
}

/// CL4 (thoth-ng-6xc9.99): a Primary Replica whose writer is slow, each sync of its log taking
/// 2 s under clients writing, keeps its place; once its syncs hang, its writer finishes no step
/// more, and its Node replaces it by the other in-sync Replica, cause `writer_stalled`, the
/// timeout past the writer's last step and within two of its looks more, never sooner. The
/// writes are taken again on the one named within the pause budget: the lease it granted ran
/// out before the change, its grants withheld (CL12, thoth-ng-6xc9.115).
#[test]
fn a_primary_replica_whose_slow_writer_then_hangs_is_replaced_the_timeout_past_its_last_step() {
    hang();
}

/// CL4, CL12 (thoth-ng-6xc9.115): a Primary Replica whose writer hangs has its Shard's writes
/// taken again within the pause budget: its Node withholds its lease once the writer has
/// finished no step for the timeout less a lease and the drift bound, so the Replica named
/// takes the role at the change, not a lease after it (14.1 to 16.4 s before). Three runs,
/// each held to the budget and a loaded machine's slack, the shortest to the budget itself.
#[test]
fn a_primary_replica_whose_writer_hangs_has_its_writes_taken_again_within_the_pause_budget() {
    let pauses: Vec<Duration> = (0..3).map(|_| hang()).collect();
    println!("writes taken again {pauses:?} after the syncs hung");
    for pause in &pauses {
        assert!(
            *pause < STUCK_PRIMARY_REPLICA + LOADED,
            "{pause:?}, past {STUCK_PRIMARY_REPLICA:?} and a loaded machine's {LOADED:?}"
        );
    }
    let shortest = pauses.iter().min().unwrap();
    assert!(
        *shortest < STUCK_PRIMARY_REPLICA,
        "{shortest:?} at the shortest, past the budget {STUCK_PRIMARY_REPLICA:?}"
    );
}

/// Two Nodes on the default settings, a Shard of 2 Replicas whose Primary Replica's writer is
/// slow, then hangs, checked as the test above says: how long after the hang the writes were
/// taken again. Until the change, a get at the stuck one is answered, or refused `no_lease` once
/// its lease, withheld, has run out, which it does before the change; or `failover` as the
/// change is made.
fn hang() -> Duration {
    // The clients' writes held by the hung writer end at their deadline, before the cluster.
    let cluster = Cluster::of(2, |config| {
        config.server.request_deadline = Duration::from_secs(10);
    });
    created(&cluster.nodes[0], 1, 2);
    let c = all_in_sync(&cluster);
    let s = c.shards[0].clone();
    let p = cluster.at(s.primary_replica.unwrap());
    let other = cluster.at(s.secondary_replicas().next().unwrap());
    let timeout = cluster.nodes[p]
        .coordinator
        .settings()
        .primary_replica_timeout;
    // The period of the Node's looks.
    let every = (timeout / 10).clamp(Duration::from_millis(100), Duration::from_secs(1));
    let primary = cluster.replica(p, &c, &s);
    assert_eq!(put(&cluster.nodes[p].api, 1), StatusCode::OK);
    cluster.syncs[p].slow(&cluster.shard_dir(p, &c, &s), Duration::from_secs(2));
    let writers = Writers::start(&cluster.nodes[p].api, 3);
    let acknowledged = || writers.acknowledged.load(Ordering::SeqCst);
    eventually("writes acknowledged while slow", || acknowledged() >= 4);
    let slow = probed(&primary);
    println!("a probe answered {slow:?} after it was sent while the writer was slow");
    cluster.syncs[p].hold();
    let held = Instant::now();
    let named = || cluster.nodes[other].shard().primary_term > s.primary_term;
    let getting = AtomicBool::new(true);
    let (gets, named_in, stuck_for) = std::thread::scope(|scope| {
        let gets = scope.spawn(|| {
            let mut answered = Vec::new();
            while getting.load(Ordering::SeqCst) {
                let path = document("doc-1");
                let (status, answer) =
                    runtime().block_on(call(&cluster.nodes[p].api, "GET", &path, ""));
                let code = answer["error"]["code"].as_str().unwrap_or("").to_owned();
                answered.push((held.elapsed(), status, code));
                std::thread::sleep(Duration::from_millis(50));
            }
            answered
        });
        // Not an assert here: the scope would wait on the gets for ever.
        while !named() && held.elapsed() < 3 * timeout {
            std::thread::sleep(Duration::from_millis(20));
        }
        let (named_in, stuck_for) = (held.elapsed(), primary.shard.since_writer_progress());
        getting.store(false, Ordering::SeqCst);
        (gets.join().unwrap(), named_in, stuck_for)
    });
    assert!(
        named(),
        "never replaced, {named_in:?} after the hang, {stuck_for:?} after the writer's last step: {:#?} on its Node, {:#?} on the other",
        cluster.nodes[p].shard(),
        cluster.nodes[other].shard()
    );
    println!("another Primary Replica named {named_in:?} after the syncs hung, {stuck_for:?} after the writer's last step");
    for (at, status, code) in &gets {
        let refused = (*status, code.as_str());
        let answered = matches!(
            refused,
            (StatusCode::OK, _) | (StatusCode::SERVICE_UNAVAILABLE, "no_lease" | "failover")
        );
        assert!(answered, "a get {at:?} after the hang: {status} {code}");
    }
    let no_lease = gets.iter().find(|(_, _, code)| code == "no_lease");
    let no_lease = no_lease.map(|(at, _, _)| *at);
    println!(
        "a get at the stuck Primary Replica refused no_lease from {no_lease:?} after the hang"
    );
    assert!(
        no_lease.is_some_and(|at| at < named_in),
        "its lease held to the change"
    );
    let replaced = cluster.nodes[other].shard();
    assert_eq!(replaced.primary_replica, Some(cluster.nodes[other].id()));
    assert_eq!(replaced.primary_term, s.primary_term + 1);
    assert!(stuck_for >= timeout, "{stuck_for:?}");
    // Two looks, each its probe's wait and its period; a loaded machine's slack for the change.
    assert!(
        stuck_for < timeout + 2 * every + Duration::from_secs(5),
        "{stuck_for:?}"
    );
    eventually("the change counted", || changes(&c, "writer_stalled") == 1);
    writers.stop();
    let api = &cluster.nodes[other].api;
    let mut i = 50_000;
    loop {
        match put(api, i) {
            StatusCode::OK => break,
            StatusCode::SERVICE_UNAVAILABLE | StatusCode::GATEWAY_TIMEOUT => {}
            status => panic!("{status}"),
        }
        let pause = held.elapsed();
        assert!(
            pause < STUCK_PRIMARY_REPLICA + LOADED,
            "writes not taken again within {pause:?}"
        );
        i += 1;
    }
    let pause = held.elapsed();
    println!("writes taken again {pause:?} after the syncs hung");
    drop(writers);
    for cause in ["node_down", "shard_failed", "node_stopping"] {
        assert_eq!(changes(&c, cause), 0, "{cause}");
    }
    pause
}

/// CL3, CL12 (thoth-ng-6xc9.115): a stuck Primary Replica whose lease its Node withholds still
/// hears its Secondary Replica, whose heartbeats no longer name the Shard, so it does not have
/// it removed from its In-sync set as silent, however late its change: the Secondary Replica
/// not answering its Indexing lag holds the change back to 16 s after the hang, past the lease
/// out (about 8.6 s) and `server.replica_lag_timeout` (5 s), when the removal would come, and
/// with the Primary Replica alone in its set, no change. Once it answers, the change is made.
#[test]
fn a_stuck_primary_replica_whose_lease_is_withheld_keeps_its_secondary_replica_in_sync_until_replaced(
) {
    let cluster = Cluster::of(2, |config| {
        // The write held by the hung writer ends at its deadline, before the cluster.
        config.server.request_deadline = Duration::from_secs(10);
    });
    created(&cluster.nodes[0], 1, 2);
    let c = all_in_sync(&cluster);
    let s = c.shards[0].clone();
    let p = cluster.at(s.primary_replica.unwrap());
    let other = cluster.at(s.secondary_replicas().next().unwrap());
    let timeout = cluster.nodes[p]
        .coordinator
        .settings()
        .primary_replica_timeout;
    let (muted, dropped) = lag_muted(&cluster, other);
    cluster.syncs[p].slow(&cluster.shard_dir(p, &c, &s), Duration::ZERO);
    cluster.syncs[p].hold();
    let held = Instant::now();
    let api = cluster.nodes[p].api.clone();
    let write = std::thread::spawn(move || put(&api, 1));
    let named = || cluster.nodes[other].shard().primary_term > s.primary_term;
    while !named() {
        let now = cluster.nodes[p].shard();
        if now.primary_term == s.primary_term {
            let after = held.elapsed();
            assert_eq!(now.in_sync, s.in_sync, "removed {after:?} after the hang");
        }
        if held.elapsed() > Duration::from_secs(16) && muted.swap(false, Ordering::SeqCst) {
            let asks = dropped.load(Ordering::SeqCst);
            println!(
                "its Indexing lag answered from {:?} after the hang, {asks} asks dropped",
                held.elapsed()
            );
            assert!(asks > 0, "the change was never asked for");
        }
        assert!(held.elapsed() < 4 * timeout, "never replaced");
        std::thread::sleep(Duration::from_millis(20));
    }
    println!("replaced {:?} after the hang", held.elapsed());
    assert!(!muted.load(Ordering::SeqCst), "replaced unanswered");
    let replaced = cluster.nodes[other].shard();
    assert_eq!(replaced.primary_replica, Some(cluster.nodes[other].id()));
    eventually("the change counted", || changes(&c, "writer_stalled") == 1);
    let _ = write.join();
}

/// Drops each `IndexingLag` ask to the Node at `at` while the flag returned is set, counting
/// each dropped, as a Node slow to answer under load, or not answering, does to the Leader.
fn lag_muted(cluster: &Cluster, at: usize) -> (Arc<AtomicBool>, Arc<AtomicU64>) {
    let (muted, dropped) = (Arc::new(AtomicBool::new(true)), Arc::new(AtomicU64::new(0)));
    let (mute, drops) = (Arc::clone(&muted), Arc::clone(&dropped));
    let address = cluster.nodes[at].address();
    cluster.network.wrap(&address, move |inner| -> Handler {
        Arc::new(move |request: Vec<u8>| {
            let ask = request.windows(11).any(|w| w == b"IndexingLag");
            if ask && mute.load(Ordering::SeqCst) {
                drops.fetch_add(1, Ordering::SeqCst);
                return Box::pin(async { Vec::new() });
            }
            inner(request)
        })
    });
    (muted, dropped)
}

/// Three Nodes, `tune`d, `articles` on three Shards of three Replicas, all in sync, and a Shard
/// whose Primary Replica a Node other than the Leader holds: that Node's place, and the Shard.
fn three_led_elsewhere(tune: fn(&mut Config)) -> (Cluster, usize, Collection, ShardRange) {
    let cluster = Cluster::of(3, tune);
    created(&cluster.nodes[0], 3, 3);
    let c = all_in_sync(&cluster);
    let leader = cluster.nodes[0].id();
    let s = (c.shards.iter()).find(|s| s.primary_replica != Some(leader));
    let s = s.expect("a Shard led by another Node").clone();
    let lost = cluster.at(s.primary_replica.unwrap());
    (cluster, lost, c, s)
}

/// The places of the Nodes other than `lost`, the lowest Node id first.
fn members(cluster: &Cluster, lost: usize) -> Vec<usize> {
    let mut members: Vec<usize> = (0..cluster.nodes.len()).filter(|n| *n != lost).collect();
    members.sort_by_key(|n| cluster.nodes[*n].id());
    members
}

/// Stops the Node at `lost` as a process killed: no change of its own.
fn killed(cluster: &mut Cluster, lost: usize) {
    let node = cluster.nodes.remove(lost);
    drop((node.api, node.admin));
    let gone = stopped(node.coordinator, Duration::from_secs(60));
    assert!(gone, "still held");
}

/// Shard `s` as the Leader's Catalog reads it.
fn read(cluster: &Cluster, s: &ShardRange) -> ShardRange {
    let catalog = cluster.nodes[0].coordinator.catalog();
    let c = catalog.collection(1, "articles").unwrap();
    let found = c.shards.iter().find(|r| r.shard_id == s.shard_id);
    found.unwrap().clone()
}

/// CL4 (thoth-ng-6xc9.99): the Leader names no member of a lost Primary Replica's In-sync set
/// for its lowest Node id while another may answer its Indexing lag. Its Node silent past the
/// timeout, neither of the other two members answers: the Leader asks again at each look and
/// names none, where it named the lowest Node id at once; once the one of the higher id
/// answers, the Leader names it, cause `node_down`, though the other never answers.
#[test]
fn the_leader_names_no_member_for_its_lowest_node_id_while_another_may_answer_its_indexing_lag() {
    let (mut cluster, lost, c, s) = three_led_elsewhere(|_| {});
    let members = members(&cluster, lost);
    let muted: Vec<_> = members.iter().map(|n| lag_muted(&cluster, *n)).collect();
    let (lowest, answering) = (
        cluster.nodes[members[0]].id(),
        cluster.nodes[members[1]].id(),
    );
    killed(&mut cluster, lost);
    let gone = Instant::now();
    eventually("the Leader asks each member three times", || {
        (muted.iter()).all(|(_, dropped)| dropped.load(Ordering::SeqCst) >= 3)
    });
    println!(
        "asks unanswered {:?} after the Node stopped",
        gone.elapsed()
    );
    let now = read(&cluster, &s);
    let unchanged = (s.primary_replica, s.primary_term);
    assert_eq!(
        (now.primary_replica, now.primary_term),
        unchanged,
        "named, unanswered"
    );
    muted[1].0.store(false, Ordering::SeqCst);
    eventually("the member answering named", || {
        read(&cluster, &s).primary_term > s.primary_term
    });
    println!("named {:?} after the Node stopped", gone.elapsed());
    let named = read(&cluster, &s).primary_replica;
    assert_eq!(named, Some(answering), "not {lowest}");
    assert!(changes(&c, "node_down") >= 1);
}

/// CL4 (thoth-ng-6xc9.99): with no member of a lost Primary Replica's In-sync set answering its
/// Indexing lag, the Leader names the lowest Node id once the silence passes twice the timeout,
/// so a Shard is never left without one for want of an answer; not before, where it named it at
/// once.
#[test]
fn with_no_member_answering_its_indexing_lag_the_leader_names_the_lowest_node_id_at_twice_the_timeout(
) {
    fn tune(config: &mut Config) {
        config.server.primary_replica_timeout = Duration::from_secs(3);
    }
    let (mut cluster, lost, _, s) = three_led_elsewhere(tune);
    let timeout = cluster.nodes[0]
        .coordinator
        .settings()
        .primary_replica_timeout;
    let members = members(&cluster, lost);
    let _muted: Vec<_> = members.iter().map(|n| lag_muted(&cluster, *n)).collect();
    let lowest = cluster.nodes[members[0]].id();
    killed(&mut cluster, lost);
    let gone = Instant::now();
    eventually("a member named", || {
        read(&cluster, &s).primary_term > s.primary_term
    });
    let named_in = gone.elapsed();
    println!("the lowest Node id named {named_in:?} after the Node stopped");
    assert_eq!(read(&cluster, &s).primary_replica, Some(lowest));
    // Twice the timeout of silence, counted from the Node's last answer to the Leader, which
    // may come a little before its stop.
    assert!(
        named_in >= 2 * timeout - Duration::from_secs(1),
        "{named_in:?}"
    );
}

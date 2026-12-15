//! Power cuts at every step of a change of Primary Replica, of a returning Replica's cut-back, of
//! a Secondary Replica following its Primary Replica's log, and of a Secondary Replica catching
//! up and entering the In-sync set (clustering design section 9.3, thoth-ng-6xc9.14), of a
//! Move of either Replica to a fourth Node (section 8, thoth-ng-6xc9.21), and of a Secondary
//! Replica added again in place, copied anew (section 9.2, thoth-ng-6xc9.20).
//!
//! Three Nodes, or four for a Move, in one process, on one in-memory network, each over its own
//! data directory through a `FaultFs` of its own: Node 0 the Leader and the one voter, draining,
//! so that the Collection's one Shard has its two Replicas on two other Nodes, and a Move's
//! destination is the one left. A clean run of each operation records
//! the crash points each Node hits from the operation's start to its end; then, for each Node,
//! each point and a sample of its hits, the operation runs again with that Node's power cut there,
//! the Node restarts on what its files held durably, and the operation goes on. Whatever the cut,
//! the Shard comes to one Primary Replica under the Catalog's highest Primary term, its other
//! Replica following it Seq for Seq in its In-sync set, and every write acknowledged on the
//! cluster so far reads back. All along, no two Replicas hold the Primary role under one Primary
//! term, the Catalog's highest Primary term never falls, and no member of the In-sync set lacks a
//! Seq its Primary Replica committed.
//!
//! Setting a cluster up costs more than an operation under a loaded machine (its fjall
//! directories sync for real), so each cluster runs the operation again and again, each time cut
//! elsewhere, from where the last run left it settled and checked; a few clusters run at once.
mod common;

use axum::http::StatusCode;
use axum::Router;
use common::*;
use serde_json::{json, Value};
use std::collections::{BTreeMap, BTreeSet};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};
use thoth_engine::fs::{FaultFs, Fs};
use thoth_engine::log::LogError;
use thoth_engine::manifest::ReplicaRole;
use thoth_server::catalog::{replica_holder, ShardRange};
use thoth_server::config::Config;
use thoth_server::coordinator::{ApiError, Coordinator};
use thoth_server::host::ShardHost;
use thoth_server::transport::{Faults, InMemoryNetwork};
use uuid::Uuid;

/// The settings of every Node: the least `server.primary_replica_timeout`, a short lease, and a
/// request deadline short enough that a write held for its commit gives up soon.
fn tune(config: &mut Config) {
    config.server.cluster_key_file = config.server.data_dir.join("cluster.key");
    std::fs::write(&config.server.cluster_key_file, "cluster-key-for-tests").unwrap();
    config.server.primary_replica_timeout = Duration::from_secs(3);
    config.server.replica_lease = Duration::from_secs(1);
    config.server.replica_lease_drift = Duration::from_millis(200);
    config.server.replica_lag_timeout = Duration::from_secs(3);
    config.server.request_deadline = Duration::from_secs(2);
    config.validate().unwrap();
}

/// A Node: its Coordinator and its API.
struct Node {
    coordinator: Arc<Coordinator>,
    api: Router,
}

/// [`tune`], but a Primary Replica replaced only once its Node or its writer has been silent 10 s,
/// for a test that replaces none but those it cuts off: at the least, 3 s, a loaded machine's
/// Node slow through the Catalog changes of a test's setup was replaced unasked, and the Node the
/// test cut off was a Secondary Replica by then (thoth-ng-6xc9.113).
fn slow_failover(config: &mut Config) {
    tune(config);
    config.server.primary_replica_timeout = Duration::from_secs(10);
    config.validate().unwrap();
}

fn node(fs: Arc<dyn Fs>, dir: &Path, (network, tune): (&Arc<InMemoryNetwork>, Tune)) -> Node {
    let started = start(fs, dir, (network, tune));
    started.unwrap_or_else(|e| panic!("{}: {e}", dir.display()))
}

/// A Node's settings: [`tune`] or another.
type Tune = fn(&mut Config);

/// Starts a Node over `fs`, if it starts.
fn start(
    fs: Arc<dyn Fs>,
    dir: &Path,
    (network, tune): (&Arc<InMemoryNetwork>, Tune),
) -> Result<Node, String> {
    let mut config = config(dir);
    tune(&mut config);
    let coordinator = Coordinator::open_on(fs, &config, Arc::clone(network));
    let coordinator = coordinator.map_err(|e| e.to_string())?;
    Ok(Node {
        api: thoth_server::http::router(Arc::clone(&coordinator)),
        coordinator,
    })
}

/// The Nodes of an operation by their part in it, as a [`Cut`] names them: the last only in a
/// cluster of four, a Move's destination.
const ROLES: [&str; 4] = [
    "the Leader",
    "the Primary Replica's Node",
    "the Secondary Replica's Node",
    "the Node holding no Replica",
];

/// Where the power is cut: on the Node of [`ROLES`] at `role`, at the `nth` hit of the crash
/// point `point` counted from the operation's start.
#[derive(Debug, Clone)]
struct Cut {
    role: usize,
    point: String,
    nth: u64,
}

/// The crash points a Node hit, by name, with how many times.
type Hits = BTreeMap<String, u64>;

fn hits(fault: &FaultFs) -> Hits {
    let seen = fault.crash_points_seen().into_iter();
    seen.map(|p| (p.clone(), fault.crash_point_hits(&p)))
        .collect()
}

/// A cluster of three or four Nodes holding `articles`, on which operations run, each `cut` or
/// clean.
struct Run {
    /// Declared first: dropped before their directories.
    nodes: Vec<Node>,
    faults: Vec<Arc<FaultFs>>,
    dirs: Vec<tempfile::TempDir>,
    network: Arc<InMemoryNetwork>,
    /// Its Nodes' settings, as they start and restart.
    tune: Tune,
    /// The operation running, and how it is cut.
    what: String,
    cut: Option<Cut>,
    /// The power was cut, and the Node restarted.
    restarted: bool,
    /// By Node, the hits since the operation's start on the `FaultFs`s it restarted from, and the
    /// hits of its current one when it started, or when the operation did.
    before: Vec<(Hits, Hits)>,
    /// The Collection's id; the Nodes holding its Primary Replica and its Secondary Replica, the
    /// one holding neither (0 in a cluster of three), and the Primary Replica's next Seq, as the
    /// operation started.
    c: Uuid,
    p: usize,
    s: usize,
    d: usize,
    from: u64,
    /// The documents `doc-{i}` whose writes were acknowledged, and the last `i` written.
    acked: BTreeSet<u64>,
    last: u64,
    /// The highest Primary term any Node's Catalog showed, and the Catalog version each showed.
    term: u64,
    versions: Vec<u64>,
}

/// `call`'s answer, an idempotent change, made again while the cluster knows no Leader or its
/// Leader changed under it, as during an election the joins of a loaded machine set off
/// (thoth-ng-6xc9.98), for up to a minute.
async fn led<T, F: std::future::Future<Output = Result<T, ApiError>>>(
    mut call: impl FnMut() -> F,
) -> T {
    let start = Instant::now();
    let electing = |why: &str| {
        why.contains("no Leader is known") || why.contains("discarded on leader change")
    };
    loop {
        match call().await {
            Err(ApiError::ClusterUnavailable(why))
                if electing(&why) && start.elapsed() < Duration::from_secs(60) =>
            {
                tokio::time::sleep(Duration::from_millis(100)).await
            }
            answer => return answer.unwrap(),
        }
    }
}

impl Run {
    /// `n` Nodes, the first the Leader, the one voter and draining, and `articles` created on
    /// one Shard of two Replicas, each on another Node, which hold [`BEFORE`] documents, in sync.
    fn new(what: String, n: usize) -> Self {
        Self::tuned(what, n, tune)
    }

    /// [`Self::new`], its Nodes' settings `tune`d.
    fn tuned(what: String, n: usize, tune: Tune) -> Self {
        global_telemetry();
        let network = InMemoryNetwork::new(0, Faults::default());
        let dirs: Vec<_> = (0..n).map(|_| tempfile::tempdir().unwrap()).collect();
        let faults: Vec<_> = (0..n)
            .map(|_| Arc::new(FaultFs::new(unsynced_fs())))
            .collect();
        let nodes: Vec<Node> = (dirs.iter().zip(&faults))
            .map(|(d, fs)| node(fs.clone(), d.path(), (&network, tune)))
            .collect();
        let leader = nodes[0].coordinator.node_id();
        runtime().block_on(async {
            for n in &nodes[1..] {
                n.coordinator.join(leader.to_string()).await.unwrap();
            }
            let l = &nodes[0].coordinator;
            led(|| l.set_voter_count(1)).await;
            led(|| l.drain(leader, true)).await;
        });
        let mut run = Self {
            nodes,
            faults,
            dirs,
            network,
            tune,
            what,
            cut: None,
            restarted: false,
            before: vec![Default::default(); n],
            c: Uuid::nil(),
            p: 1,
            s: 2,
            d: 0,
            from: 1,
            acked: BTreeSet::new(),
            last: 0,
            term: 0,
            versions: vec![0; n],
        };
        run.until("every Node reads the same Catalog", |r| {
            let read: Vec<_> = (r.nodes.iter()).map(|n| n.coordinator.catalog()).collect();
            read.iter().all(|c| *c == read[0])
        });
        let mut decl = articles(1);
        decl["replicas"] = json!(2);
        let (body, start) = (decl.to_string(), Instant::now());
        loop {
            let created = call(&run.nodes[0].api, "POST", COLLECTIONS, &body);
            let (status, answer) = runtime().block_on(created);
            if status == StatusCode::CREATED {
                break;
            }
            assert_eq!(answer["error"]["code"], "cluster_unavailable", "{answer}");
            assert!(start.elapsed() < Duration::from_secs(120), "{answer}");
        }
        let catalog = run.nodes[0].coordinator.catalog();
        run.c = catalog.collection(1, "articles").unwrap().id;
        run.until("both Replicas in the In-sync set", |r| {
            r.shard().in_sync.len() == 2
        });
        for _ in 0..BEFORE {
            let i = run.next();
            run.until("a write taken", |r| r.put(0, i) == StatusCode::OK);
        }
        run.until("caught up", Run::settled);
        run
    }

    fn id(&self, at: usize) -> Uuid {
        self.nodes[at].coordinator.node_id()
    }

    fn at(&self, id: Uuid) -> usize {
        (0..self.dirs.len()).find(|n| self.id(*n) == id).unwrap()
    }

    /// The Node at `role` of [`ROLES`].
    fn on(&self, role: usize) -> usize {
        [0, self.p, self.s, self.d][role]
    }

    /// The roles of [`ROLES`] its Nodes hold.
    fn roles(&self) -> usize {
        self.dirs.len().min(ROLES.len())
    }

    /// The next document's `i`.
    fn next(&mut self) -> u64 {
        self.last += 1;
        self.last
    }

    /// The Shard as the Leader reads it.
    fn shard(&self) -> ShardRange {
        let catalog = self.nodes[0].coordinator.catalog();
        catalog.collection(1, "articles").unwrap().shards[0].clone()
    }

    /// The Node holding the Primary Replica, as the Leader reads it, and another placed.
    fn led(&self) -> (usize, usize) {
        let s = self.shard();
        let p = self.at(s.primary_replica.unwrap());
        let other = (s.placement.iter().map(|n| self.at(*n))).find(|n| *n != p);
        (p, other.unwrap())
    }

    /// The Nodes the Leader's Catalog places the Shard on.
    fn placed(&self) -> Vec<usize> {
        (self.shard().placement.iter())
            .map(|n| self.at(*n))
            .collect()
    }

    /// The Replica the Node at `at` holds open, if its power is on.
    fn replica(&self, at: usize) -> Option<Arc<ShardHost>> {
        if self.faults[at].crashed() {
            return None;
        }
        let replicas = self.nodes[at].coordinator.replicas(self.c);
        replicas.into_iter().find(|r| r.identity.shard_id == 1)
    }

    /// The Replica's directory on the Node at `at`.
    fn shard_dir(&self, at: usize) -> PathBuf {
        let collections = self.dirs[at].path().join("collections");
        collections.join(self.c.to_string()).join("shard-1")
    }

    /// The crash points the Node at `n` hit since the operation started.
    fn hits_on(&self, n: usize) -> Hits {
        let (earlier, base) = &self.before[n];
        let mut total = earlier.clone();
        for (point, hits) in hits(&self.faults[n]) {
            let since = hits - base.get(&point).copied().unwrap_or(0);
            *total.entry(point).or_default() += since;
        }
        total.retain(|_, n| *n > 0);
        total
    }

    /// The operation starts, from a settled Shard: hits count from here, and the cut is armed.
    fn begin(&mut self) {
        (self.p, self.s) = self.led();
        let placed = self.placed();
        self.d = (1..self.dirs.len())
            .find(|n| !placed.contains(n))
            .unwrap_or(0);
        self.from = self.replica(self.p).unwrap().shard.committed_seq() + 1;
        self.restarted = false;
        for n in 0..self.dirs.len() {
            self.before[n] = (Hits::new(), hits(&self.faults[n]));
            self.arm(n);
        }
    }

    /// The operation ended, its Shard settled: the crash points each Node hit, by [`ROLES`]. A
    /// cut not reached by then is not made.
    fn end(&mut self) -> Vec<Hits> {
        if let Some(cut) = self.cut.clone().filter(|_| !self.restarted) {
            let fault = &self.faults[self.on(cut.role)];
            fault.arm_crash_point_at(&cut.point, u64::MAX);
        }
        (0..self.roles())
            .map(|role| self.hits_on(self.on(role)))
            .collect()
    }

    /// Arms the cut on the current `FaultFs` of the Node at `at`, if it is the cut's, at the hit
    /// the cut names, counted from the hits that `FaultFs` had when the operation started or it
    /// did: a background worker may hit the point meanwhile. A hit passed already is not made.
    fn arm(&self, at: usize) {
        let cut = self.cut.as_ref().filter(|c| self.on(c.role) == at);
        let Some(cut) = cut.filter(|_| !self.restarted) else {
            return;
        };
        let (earlier, base) = &self.before[at];
        let of = |hits: &Hits| hits.get(&cut.point).copied().unwrap_or(0);
        if let Some(left) = cut.nth.checked_sub(of(earlier)).filter(|n| *n > 0) {
            self.faults[at].arm_crash_point_at(&cut.point, of(base) + left);
        }
    }

    /// Restarts the Node at `at`: on what its files held durably with `power_cut`, else on what
    /// they hold, as a supervisor restarts a Node that stopped. A Node whose power the cut cut
    /// meanwhile restarts as [`Self::revive`] restarts it. The cut is armed before the Node
    /// starts: one that falls in its start starts it again, on what its files held durably.
    fn restart(&mut self, at: usize, power_cut: bool) {
        let old = Arc::clone(&self.faults[at]);
        // An operation a hold keeps waiting would keep the Node from stopping.
        old.release();
        let Node {
            mut coordinator,
            api,
        } = self.nodes.remove(at);
        drop(api);
        let stopping = Instant::now();
        loop {
            match Arc::try_unwrap(coordinator) {
                Ok(stopped) => break drop(stopped),
                Err(held) => coordinator = held,
            }
            let what = &self.what;
            assert!(
                stopping.elapsed() < Duration::from_secs(60),
                "{what}: still held"
            );
            std::thread::sleep(Duration::from_millis(10));
        }
        self.restarted |= old.crashed();
        let mut fs = match power_cut || old.crashed() {
            true => old.recover(),
            false => unsynced_fs(),
        };
        loop {
            self.before[at] = (self.hits_on(at), Hits::new());
            let fault = Arc::new(FaultFs::new(fs));
            self.faults[at] = Arc::clone(&fault);
            self.arm(at);
            match start(
                fault.clone(),
                self.dirs[at].path(),
                (&self.network, self.tune),
            ) {
                Ok(up) => return self.nodes.insert(at, up),
                Err(e) => assert!(fault.crashed(), "{}: {e}", self.what),
            }
            self.restarted = true;
            fs = fault.recover();
        }
    }

    /// Restarts the Node whose power the cut cut, once, on what its files held durably, cut off
    /// still if the operation cut it off.
    fn revive(&mut self) {
        let Some(cut) = self.cut.clone() else {
            return;
        };
        let at = self.on(cut.role);
        if !self.restarted && self.faults[at].crashed() {
            self.restarted = true;
            self.restart(at, true);
        }
    }

    /// Whether the cut restarted the Node at `at`.
    fn restarted(&self, at: usize) -> bool {
        self.restarted && self.cut.as_ref().is_some_and(|c| self.on(c.role) == at)
    }

    /// Waits until `holds` holds, for at most 120 s, `what` saying what it waits for; meanwhile
    /// restarts a Node whose power was cut ([`Self::revive`]) and checks the Replicas
    /// ([`Self::look`]).
    fn until(&mut self, what: &str, mut holds: impl FnMut(&mut Self) -> bool) {
        let start = Instant::now();
        loop {
            self.revive();
            self.look();
            if holds(self) {
                return;
            }
            let run = &self.what;
            if start.elapsed() >= Duration::from_secs(120) {
                let catalog = self.nodes[0].coordinator.catalog();
                let s = catalog.collection(1, "articles").map(|c| &c.shards[0]);
                panic!("{run}: {what}; the Leader's Shard: {s:#?}");
            }
            std::thread::sleep(Duration::from_millis(20));
        }
    }

    /// The checks that hold at every moment. No Node's Catalog goes back, a restarted one's
    /// included, nor does the highest Primary term any Node's Catalog shows (CL1). No two
    /// Replicas hold the Primary role under one Primary term, and one holding it under the
    /// Catalog's highest is the Replica that Catalog names (CL1, CL7). Every member of the
    /// In-sync set holds, durably, every Seq its Primary Replica committed (CL2, CL4), the set
    /// read on the Primary Replica's Node before and after the committed Seq.
    fn look(&mut self) {
        if self.c.is_nil() {
            return;
        }
        let what = &self.what;
        let catalogs: Vec<_> = (self.nodes.iter())
            .map(|n| n.coordinator.catalog())
            .collect();
        for (n, c) in catalogs.iter().enumerate() {
            let seen = self.versions[n];
            assert!(
                c.version >= seen,
                "{what}: Node {n}'s Catalog back to {}",
                c.version
            );
            self.versions[n] = c.version;
        }
        let shards = (catalogs.iter()).filter_map(|c| c.collection(1, "articles"));
        let Some(highest) = shards
            .map(|c| c.shards[0].clone())
            .max_by_key(|s| s.primary_term)
        else {
            return;
        };
        assert!(highest.primary_term >= self.term, "{what}: {highest:?}");
        self.term = highest.primary_term;
        let mut primaries = BTreeMap::new();
        for n in 1..self.dirs.len() {
            let Some(state) = self.replica(n).map(|r| r.shard.replica()) else {
                continue;
            };
            if state.role != ReplicaRole::PrimaryReplica {
                continue;
            }
            let other = primaries.insert(state.primary_term, n);
            assert_eq!(other, None, "{what}: two Primary Replicas: {state:?}");
            if state.primary_term == highest.primary_term {
                assert_eq!(highest.primary_replica, Some(self.id(n)), "{what}");
            }
        }
        let Some(at) = highest.primary_replica.map(|p| self.at(p)) else {
            return;
        };
        let Some(primary) = self.replica(at) else {
            return;
        };
        let read = || self.nodes[at].coordinator.catalog();
        let before = read();
        let (committed, state) = (primary.shard.committed_seq(), primary.shard.replica());
        let after = read();
        let Some(c) = after.collection(1, "articles") else {
            return;
        };
        let s = &c.shards[0];
        let leads = s.primary_replica == Some(self.id(at))
            && (state.role, state.primary_term) == (ReplicaRole::PrimaryReplica, s.primary_term);
        if before.version != after.version || !leads {
            return;
        }
        for m in s.in_sync.iter().filter(|m| **m != self.id(at)) {
            let Some(member) = self.replica(self.at(*m)) else {
                continue;
            };
            let durable = member.shard.durable_seq();
            assert!(
                durable >= committed,
                "{what}: in sync, {m} holds through {durable}, {committed} committed"
            );
        }
    }

    /// [`put`] through the Node at `at`, noted if acknowledged.
    fn put(&mut self, at: usize, i: u64) -> StatusCode {
        self.revive();
        let status = put(&self.nodes[at].api, i);
        if status == StatusCode::OK {
            self.acked.insert(i);
        }
        status
    }

    /// The Shard has one Primary Replica under the Catalog's Primary term, which every Node reads
    /// alike, and its other Replica is a Secondary Replica under that term in the In-sync set;
    /// each holds the Primary Replica's log through its end, committed.
    fn settled(&mut self) -> bool {
        let catalog = self.nodes[0].coordinator.catalog();
        if self
            .nodes
            .iter()
            .any(|n| n.coordinator.catalog() != catalog)
        {
            return false;
        }
        let s = &catalog.collection(1, "articles").unwrap().shards[0];
        let primary = s.primary_replica.unwrap();
        let replicas: Option<Vec<_>> = (s.placement.iter())
            .map(|n| self.replica(self.at(*n)).map(|r| (*n, r)))
            .collect();
        let Some(replicas) = replicas.filter(|_| s.in_sync == s.placement) else {
            return false;
        };
        let end = (replicas.iter())
            .find(|(n, _)| *n == primary)
            .map(|(_, r)| r.shard.durable_seq());
        replicas.iter().all(|(n, r)| {
            let state = r.shard.replica();
            let role = match *n == primary {
                true => ReplicaRole::PrimaryReplica,
                false => ReplicaRole::SecondaryReplica,
            };
            (state.role, state.primary_term) == (role, s.primary_term)
                && Some(r.shard.durable_seq()) == end
                && Some(r.shard.committed_seq()) == end
        })
    }

    /// Once settled: every write acknowledged on the cluster reads back through the Leader and
    /// from each Replica, the Replicas hold one log Seq for Seq from the operation's first Seq on,
    /// and the Shard takes a write, on both.
    fn check(&mut self) {
        self.until("the Shard settles", Self::settled);
        let what = self.what.clone();
        for i in self.acked.clone() {
            let pk = format!("doc-{i}");
            let mut got = Value::Null;
            self.until(&format!("{pk} read"), |r| {
                let path = document(&pk);
                let read = send(&r.nodes[0].api, "GET", &path, &[], "");
                let (status, _, answer) = runtime().block_on(read);
                got = answer;
                status == StatusCode::OK
            });
            assert_eq!(got["fields"]["year"], 2000 + i, "{what}: {pk}");
            // A Secondary Replica's PK directory takes a Batch just after its commit.
            self.until(&format!("{pk} on each Replica"), |r| {
                let held = |n| r.replica(n).map(|r| r.shard.get(pk.as_bytes()).unwrap());
                r.placed().into_iter().all(|n| held(n).flatten().is_some())
            });
        }
        // Read settled: a change of Primary Replica since, for a writer slowed by a loaded
        // machine, puts its Primary term marker on one Replica first.
        self.until("the Replicas hold one log", |r| {
            let logs: Vec<_> = (r.placed().into_iter())
                .map(|n| r.replica(n).map(|h| h.shard.ship_log(r.from, u64::MAX)))
                .map(|l| l.map(|l| l.unwrap_or_else(|e| panic!("{what}: {e}"))))
                .collect();
            r.settled() && logs.windows(2).all(|w| w[0].is_some() && w[0] == w[1])
        });
        let i = self.next();
        self.until("a write taken", |r| r.put(0, i) == StatusCode::OK);
        self.until("the Shard settles again", Self::settled);
    }

    /// The Leader's Catalog names another Primary Replica than at `term`, or the cut restarted
    /// the Node holding it, whose cause to be replaced went with the restart.
    fn replaced_or_restarted(&self, term: u64) -> bool {
        self.shard().primary_term > term || self.restarted(self.p)
    }

    /// Alters `articles`' `replicas` to `n` through the Leader, again until its Catalog says
    /// `n`: a cut may leave the alter unanswered, made or not.
    fn resize(&mut self, n: u32) {
        let path = format!("{COLLECTIONS}/articles");
        let body = json!({ "replicas": n }).to_string();
        self.until(&format!("`replicas` {n}"), |r| {
            let altered = call(&r.nodes[0].api, "PATCH", &path, &body);
            let _ = runtime().block_on(altered);
            let catalog = r.nodes[0].coordinator.catalog();
            catalog.collection(1, "articles").unwrap().replicas == n
        });
    }
}

impl Drop for Run {
    /// Stops every Node before its directory goes, at a test's end or a failure's unwind.
    fn drop(&mut self) {
        (self.faults.iter()).for_each(|f| f.release());
        stop_all(self.nodes.drain(..).map(|n| n.coordinator));
    }
}

/// Puts `doc-{i}` through `api` under the Op id `w{i}`: the answer's status.
fn put(api: &Router, i: u64) -> StatusCode {
    let (path, body, op) = (document(&format!("doc-{i}")), article(i), format!("w{i}"));
    let (headers, body) = ([("Op-Id", op.as_str())], body.to_string());
    runtime()
        .block_on(send(api, "PUT", &path, &headers, &body))
        .0
}

/// The documents written before the first operation.
const BEFORE: u64 = 10;

/// An operation on a settled [`Run`], from [`Run::begin`] to [`Run::end`]: it returns the crash
/// points each Node hit, by [`ROLES`].
type Op = fn(&mut Run) -> Vec<Hits>;

/// CL4 (thoth-ng-6xc9.7), cause `node_down`: the Primary Replica's Node is cut off from the
/// others, so the Leader counts it down and names the Secondary Replica; it takes a write
/// meanwhile, never acknowledged, which the other Replica lacks. Reached again, it follows the
/// new Primary Replica, cutting that write back (thoth-ng-6xc9.8), and enters the In-sync set.
/// A Secondary Replica cut, or slowed by a loaded machine, may leave the In-sync set first, and
/// then none is named (CL3): the Shard waits for its Node (thoth-ng-6xc9.113).
fn node_down(run: &mut Run) -> Vec<Hits> {
    run.begin();
    let term = run.shard().primary_term;
    let p = run.id(run.p).to_string();
    for other in [0, run.s] {
        run.network.partition(&p, &run.id(other).to_string());
    }
    let i = run.next();
    run.put(run.p, i);
    run.until(
        "another Primary Replica named, or none in sync to name",
        |r| r.replaced_or_restarted(term) || r.shard().in_sync.len() == 1,
    );
    run.network.heal();
    run.until("the Shard settles", Run::settled);
    run.end()
}

/// CL4 (thoth-ng-6xc9.49), cause `writer_stalled`: the Primary Replica's disk hangs under a write,
/// never acknowledged, so its own Node names the Secondary Replica; its disk back, it follows the
/// new Primary Replica, cutting that write back, and enters the In-sync set. A Secondary Replica
/// cut and slow to restart leaves the In-sync set first, and then none is named (CL3): the Shard
/// waits for its disk.
fn writer_stalled(run: &mut Run) -> Vec<Hits> {
    run.begin();
    let term = run.shard().primary_term;
    run.faults[run.p].hold(&run.shard_dir(run.p));
    let i = run.next();
    let api = run.nodes[run.p].api.clone();
    let writing = std::thread::spawn(move || put(&api, i));
    run.until(
        "another Primary Replica named, or none in sync to name",
        |r| r.replaced_or_restarted(term) || r.shard().in_sync.len() == 1,
    );
    run.faults[run.p].release();
    if writing.join().unwrap() == StatusCode::OK {
        run.acked.insert(i);
    }
    run.until("the Shard settles", Run::settled);
    run.end()
}

/// CL4 (thoth-ng-6xc9.49), cause `shard_failed`: the Primary Replica's disk fails under a write,
/// so its Shard fails, and its Node names the Secondary Replica as it stops; restarted with its
/// disk back, it follows the new Primary Replica and enters the In-sync set.
fn shard_failed(run: &mut Run) -> Vec<Hits> {
    run.begin();
    let term = run.shard().primary_term;
    run.faults[run.p].fail_under(&run.shard_dir(run.p));
    let i = run.next();
    run.put(0, i);
    run.until("another Primary Replica named", |r| {
        r.replaced_or_restarted(term)
    });
    run.until("its Node stops", |r| {
        r.restarted(r.p) || r.nodes[r.p].coordinator.stopping().is_some()
    });
    if !run.restarted(run.p) {
        run.restart(run.p, false);
    }
    run.until("the Shard settles", Run::settled);
    run.end()
}

/// CL2, CL5, CL6, CL10: the Secondary Replica follows its Primary Replica's log through writes
/// one after the other, each acknowledged once both Replicas hold it; cut between its sync of a
/// part and its next ask, its Primary Replica may or may not have counted that part.
fn following(run: &mut Run) -> Vec<Hits> {
    run.begin();
    for _ in 0..BEFORE {
        let i = run.next();
        run.put(0, i);
    }
    run.until("the Shard settles", Run::settled);
    run.end()
}

/// CL2, CL3, CL11, `Change::InSync` (thoth-ng-6xc9.2, thoth-ng-6xc9.3, thoth-ng-6xc9.5): the
/// Secondary Replica, cut off from its Primary Replica while a write waits on it, leaves the
/// In-sync set, and writes are acknowledged by the Primary Replica alone. Then the operation:
/// reached again, it catches up as a Secondary Replica of a Collection just created does, its
/// Primary Replica goes under the outside commit, and the change admitting it to the In-sync set
/// is committed while writes go on.
fn admission(run: &mut Run) -> Vec<Hits> {
    let (p, s) = run.led();
    let (a, b) = (run.id(p).to_string(), run.id(s).to_string());
    run.network.partition(&a, &b);
    let i = run.next();
    run.put(0, i);
    run.until("the Secondary Replica leaves the In-sync set", |r| {
        r.shard().in_sync.len() == 1
    });
    let i = run.next();
    run.until("a write taken by the Primary Replica alone", |r| {
        r.put(0, i) == StatusCode::OK
    });
    run.begin();
    run.network.heal();
    for _ in 0..3 {
        let i = run.next();
        run.put(0, i);
    }
    run.until("the Shard settles", Run::settled);
    run.end()
}

/// CL2, CL8, MV6, `Change::AlterReplicas`, `Change::AddReplica` (thoth-ng-6xc9.9,
/// thoth-ng-6xc9.19): `replicas` lowered to 1 takes the Secondary Replica out of the Shard, and
/// its Node removes it, files and keyspaces, while the Primary Replica takes writes alone; raised
/// to 2 again, the Leader adds a Replica on that Node, which copies the Shard from the Primary
/// Replica, catches up under writes and enters the In-sync set. A cut leaves each change made or
/// not, the removal resumed at the Node's start, and the add resumed or made again.
fn resized(run: &mut Run) -> Vec<Hits> {
    run.begin();
    run.resize(1);
    // The Replica taken out, whichever was the Secondary Replica then: under the least
    // `server.primary_replica_timeout`, a loaded machine's writer stalled 3 s after the operation
    // began and its Replica was replaced, the one taken out (thoth-ng-6xc9.113).
    run.until("the Secondary Replica removed", |r| {
        let placed = r.placed();
        let mut out = [r.p, r.s].into_iter().filter(|n| !placed.contains(n));
        placed.len() == 1 && out.all(|n| r.replica(n).is_none() && !r.shard_dir(n).exists())
    });
    let i = run.next();
    run.until("a write taken by the Primary Replica alone", |r| {
        r.put(0, i) == StatusCode::OK
    });
    run.resize(2);
    for _ in 0..3 {
        let i = run.next();
        run.put(0, i);
    }
    run.until("the Replica added settles", |r| {
        r.shard().placement.len() == 2 && r.settled()
    });
    run.end()
}

/// Clustering design section 8 (thoth-ng-6xc9.21): the Replica on the Secondary Replica's Node
/// if `secondary`, else the Primary Replica, moves to the Node holding none, a write taken right
/// after the call; the call made again, as an operator does, while the Catalog lists no Move and
/// none ended. Whatever the cut, the Move finishes, its source out of the Placement, or is
/// undone, as a change of Primary Replica naming the Secondary Replica, for a source cut off past
/// `server.primary_replica_timeout`, undoes a Move copying from it.
fn moved(run: &mut Run, secondary: bool) -> Vec<Hits> {
    run.begin();
    let (source, to) = (run.id([run.p, run.s][secondary as usize]), run.id(run.d));
    let term = run.shard().primary_term;
    run.until("the Move listed, or ended", |r| {
        let s = r.shard();
        if s.moving.is_some() || s.placement.contains(&to) || s.primary_term != term {
            return true;
        }
        // Unanswered when a cut leaves it uncommitted, or its source not holding it.
        let call = r.nodes[0]
            .coordinator
            .move_replica((r.c, 1), Some(source), to);
        let _ = runtime().block_on(call);
        false
    });
    for _ in 0..3 {
        let i = run.next();
        run.put(0, i);
    }
    run.until("the Move ends", |r| r.shard().moving.is_none());
    run.until("the Shard settles", Run::settled);
    run.end()
}

/// [`tune`], and a retention pin held for a Secondary Replica outside the In-sync set raised once
/// it has held the log back a second (`server.replica_pin_timeout`).
fn short_pin(config: &mut Config) {
    tune(config);
    config.server.replica_pin_timeout = Duration::from_secs(1);
}

/// Writes the documents of [`BEFORE`] again through the Node at 0, one batch under an Op id of
/// its own, until acknowledged: their revisions before go dead, for compaction to drop. Their
/// fields as written first, so what was acknowledged reads as it did.
fn written_again(run: &mut Run) {
    static ROUNDS: AtomicUsize = AtomicUsize::new(0);
    let op = format!("again-{}", ROUNDS.fetch_add(1, Ordering::SeqCst));
    let documents: Vec<Value> = (1..=BEFORE).map(batch_article).collect();
    let body = json!({ "documents": documents }).to_string();
    let (path, headers) = (
        format!("{COLLECTIONS}/articles/documents"),
        [("Op-Id", &*op)],
    );
    run.until("the documents written again", |r| {
        let sent = send(&r.nodes[0].api, "POST", &path, &headers, &body);
        runtime().block_on(sent).0 == StatusCode::OK
    });
}

/// CL8, CL9, `Change::AddReplicaAgain`, `Change::MoveCleared` (thoth-ng-6xc9.20): the Secondary
/// Replica, cut off from its Primary Replica, leaves the In-sync set; the documents are written
/// again and again meanwhile, its pin is raised past `server.replica_pin_timeout`, and compaction
/// takes Seqs it lacks. Then the operation: reached again, it asks for a Seq the log no longer
/// holds, and its Primary Replica has it added again in place: its Node removes what it holds,
/// records that, copies the Shard anew from files, catches up and enters the In-sync set, which
/// ends the Move. A cut leaves each change made or not, the removal resumed at the Node's start,
/// the copy only once the Catalog records the removal, resumed or made again.
fn readded(run: &mut Run) -> Vec<Hits> {
    let (p, s) = run.led();
    let (a, b) = (run.id(p).to_string(), run.id(s).to_string());
    run.network.partition(&a, &b);
    let i = run.next();
    run.put(0, i);
    run.until("the Secondary Replica leaves the In-sync set", |r| {
        r.shard().in_sync.len() == 1
    });
    let asks = run.replica(s).unwrap().shard.committed_seq() + 1;
    for _ in 0..4 {
        written_again(run);
        std::thread::sleep(Duration::from_millis(300));
    }
    let holder = replica_holder(run.id(s));
    run.until("compaction takes Seqs the Secondary Replica lacks", |r| {
        let Some(primary) = r.replica(p) else {
            return false;
        };
        let pins = primary.shard.retention_pins();
        let raised = pins
            .iter()
            .find(|q| q.holder == holder)
            .map_or(0, |q| q.seq);
        let packs = primary.shard.packs().into_iter();
        let past = packs.filter(|q| q.last_seq >= asks && q.last_seq <= raised);
        let ids: Vec<u64> = past.map(|q| q.pack_id).collect();
        if ids.len() > 1 {
            let _ = primary.shard.compact_packs(&ids);
        }
        let shipped = primary.shard.ship_frames(asks, 1 << 20);
        matches!(shipped, Err(LogError::NotShippable { .. }))
    });
    run.begin();
    run.network.heal();
    for _ in 0..3 {
        let i = run.next();
        run.put(0, i);
    }
    run.until("the Replica added again settles", |r| {
        r.shard().moving.is_none() && r.settled()
    });
    run.end()
}

fn primary_moved(run: &mut Run) -> Vec<Hits> {
    moved(run, false)
}

fn secondary_moved(run: &mut Run) -> Vec<Hits> {
    moved(run, true)
}

/// The crash points of the background workers, which their own suites cut at every step
/// (`thoth-engine/tests/*_crash.rs`): a cut at one restarts a Node in the middle of the
/// operation as a cut at the operation's own points does, at many more hits.
const BACKGROUND: [&str; 7] = [
    "codebook.",
    "compaction.",
    "derived.",
    "gc.",
    "projection.",
    "segment.",
    "visibility.",
];

/// How many clusters each test runs at once.
const AT_ONCE: usize = 4;

/// Runs `op` clean, then cut at each crash point each Node hit in that run but the background
/// workers' ([`BACKGROUND`]), each at its first, middle and last hit: a manifest publish hits
/// five points, and an operation publishes a Replica's manifest a few times. Each cluster checks
/// the Shard after each operation ([`Run::check`]) and runs the next from there. A cut that run
/// does not reach, as its hits vary with what ran before (a log rotation, a seal), is listed and
/// not made; at most three quarters may be, so that a change of the operation's steps shows.
fn cut_at_each_step(name: &str, op: (Op, usize)) {
    cut_at_each_step_tuned(name, op, tune);
}

/// [`cut_at_each_step`], its Nodes' settings `tune`d.
fn cut_at_each_step_tuned(name: &str, (op, n): (Op, usize), tune: Tune) {
    let started = Instant::now();
    let mut first = Run::tuned(format!("{name}, clean"), n, tune);
    let hits = op(&mut first);
    first.check();
    let mut cuts = Vec::new();
    for (role, hits) in hits.iter().enumerate() {
        println!("{name}: {}: {hits:?}", ROLES[role]);
        let ours = hits
            .iter()
            .filter(|(p, _)| !BACKGROUND.iter().any(|b| p.starts_with(b)));
        for (point, &n) in ours {
            for nth in BTreeSet::from([1, n.div_ceil(2), n]) {
                let point = point.clone();
                cuts.push(Cut { role, point, nth });
            }
        }
    }
    let (first, next) = (Mutex::new(Some(first)), AtomicUsize::new(0));
    let missed = Mutex::new(Vec::new());
    std::thread::scope(|s| {
        for _ in 0..AT_ONCE {
            s.spawn(|| {
                let mut cluster: Option<Run> = None;
                while let Some(cut) = cuts.get(next.fetch_add(1, Ordering::SeqCst)) {
                    let run = cluster.get_or_insert_with(|| {
                        let taken = first.lock().unwrap().take();
                        taken.unwrap_or_else(|| Run::tuned(format!("{name}, set up"), n, tune))
                    });
                    let (role, point, nth) = (ROLES[cut.role], &cut.point, cut.nth);
                    run.what = format!("{name}, {role} cut at {point} #{nth}, after {}", run.what);
                    // A loaded machine's spurious change of Primary Replica since the last
                    // operation settled leaves the Replica it replaced out of the In-sync set,
                    // none to name if the new one is lost: it settles again first, its cut
                    // disarmed (thoth-ng-6xc9.98).
                    run.until("the Shard settles before the operation", Run::settled);
                    run.cut = Some(cut.clone());
                    op(run);
                    if !run.restarted {
                        let mut missed = missed.lock().unwrap();
                        missed.push(format!("{role} at {point} #{nth}"));
                    }
                    run.check();
                    run.what = format!("{role} cut at {point} #{nth}");
                }
            });
        }
    });
    let missed: Vec<String> = missed.into_inner().unwrap();
    println!(
        "{name}: {} cuts in {:?}, {} not reached: {missed:?}",
        cuts.len(),
        started.elapsed(),
        missed.len()
    );
    assert!(
        missed.len() * 4 <= cuts.len() * 3,
        "{name}: most cuts not reached"
    );
}

#[test]
fn a_change_of_primary_replica_for_a_node_down_cut_at_each_step_on_each_node_finishes() {
    cut_at_each_step("node_down", (node_down, 3));
}

#[test]
fn a_change_of_primary_replica_for_a_stalled_writer_cut_at_each_step_on_each_node_finishes() {
    cut_at_each_step("writer_stalled", (writer_stalled, 3));
}

#[test]
fn a_change_of_primary_replica_for_a_failed_shard_cut_at_each_step_on_each_node_finishes() {
    cut_at_each_step("shard_failed", (shard_failed, 3));
}

#[test]
fn a_secondary_replica_following_its_primary_replica_cut_at_each_step_loses_no_acknowledged_write()
{
    cut_at_each_step("following", (following, 3));
}

#[test]
fn a_secondary_replica_catching_up_and_entering_the_in_sync_set_cut_at_each_step_is_admitted() {
    cut_at_each_step("admission", (admission, 3));
}

#[test]
fn a_move_of_a_primary_replica_cut_at_each_step_on_each_node_finishes_or_is_undone() {
    cut_at_each_step("primary_moved", (primary_moved, 4));
}

#[test]
fn a_move_of_a_secondary_replica_cut_at_each_step_on_each_node_finishes_or_is_undone() {
    cut_at_each_step("secondary_moved", (secondary_moved, 4));
}

#[test]
fn replicas_lowered_then_raised_cut_at_each_step_on_each_node_removes_then_adds_the_replica() {
    cut_at_each_step("resized", (resized, 3));
}

#[test]
fn a_secondary_replica_added_again_in_place_cut_at_each_step_on_each_node_is_copied_anew() {
    cut_at_each_step_tuned("readded", (readded, 3), short_pin);
}

/// Found by the node_down cuts above (`thoth-ng-6xc9.68`). A Node restarted without a Leader
/// within `WAIT` started on its Catalog snapshot (`CatalogStore::recover`), older than the
/// Catalog it applied and reconciled to before it stopped: openraft applied the log past the
/// snapshot only once a Leader told it what is committed. A Primary Replica whose snapshot was
/// taken while its In-sync set held it alone then left the outside commit: it committed what it
/// held unacknowledged, and acknowledged writes alone, while the Leader had named the other
/// Replica, which it followed into the In-sync set since (CL1, CL2). Now the entry its Catalog
/// was applied through is durable before the Node reads that Catalog, and a start applies the
/// log through it again (RG5).
#[test]
fn a_primary_replica_restarted_cut_off_acknowledges_no_write_alone() {
    let mut run = Run::new("restarted cut off".into(), 3);
    let (p, s) = run.led();
    let (a, b) = (run.id(p).to_string(), run.id(s).to_string());
    // The Secondary Replica leaves the In-sync set while every Node takes a Catalog snapshot.
    run.network.partition(&a, &b);
    let i = run.next();
    run.put(0, i);
    run.until("the Secondary Replica leaves the In-sync set", |r| {
        r.shard().in_sync.len() == 1
    });
    let leader = Arc::clone(&run.nodes[0].coordinator);
    runtime().block_on(async {
        for _ in 0..=thoth_server::raft::FAR_BEHIND {
            leader.set_voter_count(1).await.unwrap();
        }
    });
    run.network.heal();
    run.until(
        "the Secondary Replica back in the In-sync set",
        Run::settled,
    );
    // The Primary Replica's Node is cut off from the others, takes a write it never
    // acknowledges, and restarts, still cut off.
    run.begin();
    for other in [0, s] {
        run.network.partition(&a, &run.id(other).to_string());
    }
    let i = run.next();
    assert_ne!(run.put(p, i), StatusCode::OK);
    let version = run.nodes[p].coordinator.catalog().version;
    run.restart(p, true);
    let i = run.next();
    let status = run.put(p, i);
    let after = run.nodes[p].coordinator.catalog();
    let shard = &after.collection(1, "articles").unwrap().shards[0];
    assert_ne!(
        status,
        StatusCode::OK,
        "acknowledged alone, cut off, on Catalog version {} (it applied {version} before): {shard:?}",
        after.version
    );
    run.network.heal();
    run.check();
}

/// The search path of `thoth-ng-6xc9.68`: a deposed Primary Replica that follows the new one into
/// the In-sync set, its Node's Catalog snapshot taken while it led, is restarted cut off from
/// both other Nodes. On that snapshot it would be the Primary Replica, which serves searches
/// whatever it hears, from a log that lacks the writes acknowledged since. It starts on the
/// Catalog it read, a Secondary Replica out of touch whose Catalog is not current, and serves
/// none (RT2, RG5).
#[test]
fn a_secondary_replica_restarted_cut_off_serves_no_search_on_an_older_catalog() {
    let mut run = Run::tuned("restarted cut off, searched".into(), 3, slow_failover);
    // Every Node takes a Catalog snapshot naming `p` the Primary Replica. Named once that is
    // done and the Shard settled: a loaded machine had replaced the Primary Replica meanwhile,
    // and the Node cut off below was a Secondary Replica (thoth-ng-6xc9.113).
    let leader = Arc::clone(&run.nodes[0].coordinator);
    runtime().block_on(async {
        for _ in 0..=thoth_server::raft::FAR_BEHIND {
            leader.set_voter_count(1).await.unwrap();
        }
    });
    run.until("the Shard settles", Run::settled);
    let (p, s) = run.led();
    let a = run.id(p).to_string();
    let cut_off = |run: &Run| {
        for other in [0, s] {
            run.network.partition(&a, &run.id(other).to_string());
        }
    };
    let term = run.shard().primary_term;
    cut_off(&run);
    run.until("the Secondary Replica named", |r| {
        r.shard().primary_term > term
    });
    run.network.heal();
    run.until("the deposed one in the In-sync set again", Run::settled);
    run.begin();
    cut_off(&run);
    let i = run.next();
    run.until("a write taken without it", |r| {
        r.put(0, i) == StatusCode::OK
    });
    let version = run.nodes[p].coordinator.catalog().version;
    run.restart(p, true);
    let every = json!({ "filter": { "range": { "field": "year", "gte": 0 } }, "top_k": 100 });
    let (path, every) = (format!("{COLLECTIONS}/articles/search"), every.to_string());
    let searched = call(&run.nodes[p].api, "POST", &path, &every);
    let (status, answer) = runtime().block_on(searched);
    let after = run.nodes[p].coordinator.catalog();
    assert_eq!(
        status,
        StatusCode::SERVICE_UNAVAILABLE,
        "searched, cut off, on Catalog version {} (it applied {version}): {answer}",
        after.version
    );
    let message = answer["error"]["message"].as_str().unwrap();
    let why =
        "this one: out of touch with its Primary Replica, its Node's Catalog not known current";
    assert!(message.contains(why), "{message}");
    run.network.heal();
    run.check();
}

/// The holders of the retention pins `replica` holds.
fn pinned(replica: &ShardHost) -> BTreeSet<String> {
    let pins = replica.shard.retention_pins().into_iter();
    pins.map(|p| p.holder).collect()
}

/// CL9, CL13, PL4 (thoth-ng-6xc9.152): what the reconcile leaves to threads of their own, each
/// waiting on the Primary Replica's disk that hangs, then the power cut there. `replicas`
/// lowered: the Secondary Replica's pin's release and the leave of the outside commit wait; cut,
/// the Node starts with the pin released and out of the outside commit, and takes writes alone.
/// Raised again: the pin of the add from it waits; cut, the start takes it, and the add copies,
/// catches up and enters the In-sync set, every write acknowledged read back. A pin left by a
/// cut is never one the Catalog names no more, nor is one it names lost.
#[test]
fn pins_and_a_commit_mode_waiting_on_a_disk_that_hangs_cut_there_are_set_at_the_start() {
    let mut run = Run::new("pins held, then cut".into(), 3);
    run.begin();
    let (p, secondary) = (run.p, run.id(run.s));
    run.faults[p].hold(&run.shard_dir(p));
    // The alter answers once both Nodes follow it, the Primary Replica's while its disk hangs.
    let (path, lower) = (format!("{COLLECTIONS}/articles"), r#"{"replicas":1}"#);
    run.until("`replicas` lowered, followed", |r| {
        let altered = call(&r.nodes[0].api, "PATCH", &path, lower);
        runtime().block_on(altered).0 == StatusCode::OK
    });
    // The commit's wait on the member that left is over: its leave of the outside commit is due.
    let lag_timeout = run.nodes[p].coordinator.settings().replica_lag_timeout;
    std::thread::sleep(lag_timeout + Duration::from_secs(1));
    let held = run.replica(p).unwrap();
    assert_eq!(pinned(&held), BTreeSet::from([replica_holder(secondary)]));
    assert!(held.shard.replica().outside_commit);
    drop(held);
    run.faults[p].recover();
    run.restart(p, true);
    let held = run.replica(p).unwrap();
    assert_eq!(pinned(&held), BTreeSet::new());
    assert!(!held.shard.replica().outside_commit);
    drop(held);
    let i = run.next();
    run.until("a write taken by the Primary Replica alone", |r| {
        r.put(0, i) == StatusCode::OK
    });
    run.faults[p].hold(&run.shard_dir(p));
    run.resize(2);
    let c = run.c;
    run.until("the add listed, its source following it", |r| {
        let added = r.nodes[0].coordinator.add_replica(c, 1, secondary);
        runtime().block_on(added).is_ok()
    });
    let held = run.replica(p).unwrap();
    assert_eq!(pinned(&held), BTreeSet::new());
    drop(held);
    run.faults[p].recover();
    run.restart(p, true);
    let m = run.shard().moving.expect("the add listed");
    let held = run.replica(p).unwrap();
    assert_eq!(pinned(&held), BTreeSet::from([m.holder()]));
    drop(held);
    run.until("the Replica added settles", |r| {
        r.shard().placement.len() == 2 && r.settled()
    });
    run.check();
}

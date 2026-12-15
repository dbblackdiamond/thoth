//! A change of role that may wait holds no Node's reconcile (clustering design sections 2 and
//! 9.3, INVARIANTS CL4, CL12 and PL4, thoth-ng-6xc9.57, thoth-ng-6xc9.46): a deposed Primary Replica
//! whose writer is stuck becomes a Secondary Replica, and a Secondary Replica named the Primary
//! Replica waits out the lease it granted, each on a thread of its own, while its Node follows
//! the Catalog for its other Shards.
//!
//! Three Nodes in one process, on one in-memory network, each over its own data directory through
//! a `FaultFs` of its own, so that a Shard's disk can hang: Node 0 the Leader, draining, so that
//! `articles`' one Shard has its two Replicas on the two other Nodes. Each test then drains one
//! of those too, so that a create places its Shard on the Node under test alone, and that Node's
//! reconcile must follow it for the create to answer 201.
mod common;

use axum::http::StatusCode;
use axum::Router;
use common::*;
use serde_json::json;
use std::path::PathBuf;
use std::sync::{Arc, OnceLock};
use std::time::{Duration, Instant};
use thoth_engine::fs::{FaultFs, RealFs};
use thoth_engine::manifest::{ReplicaRole, ReplicaState};
use thoth_engine::telemetry::Telemetry;
use thoth_server::admin;
use thoth_server::catalog::{Catalog, Collection, ShardRange};
use thoth_server::config::Config;
use thoth_server::coordinator::Coordinator;
use thoth_server::host::ShardHost;
use thoth_server::transport::{Faults, InMemoryNetwork};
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

    /// `articles`' Shard as this Node reads it.
    fn shard(&self) -> ShardRange {
        let catalog = self.coordinator.catalog();
        catalog.collection(1, "articles").unwrap().shards[0].clone()
    }
}

/// Three Nodes, `tune`d, each through a [`FaultFs`] of its own: the first the Leader, draining,
/// the others joined to it. Dropped, it releases every disk held, which a Node's stop would wait
/// on, then stops its Nodes before their directories go.
struct Cluster {
    network: Arc<InMemoryNetwork>,
    dirs: Vec<tempfile::TempDir>,
    faults: Vec<Arc<FaultFs>>,
    nodes: Vec<Node>,
}

impl Cluster {
    fn of_three(tune: fn(&mut Config)) -> Self {
        global_telemetry();
        let network = InMemoryNetwork::new(0, Faults::default());
        let dirs: Vec<_> = (0..3).map(|_| tempfile::tempdir().unwrap()).collect();
        let faults: Vec<_> = (0..3)
            .map(|_| Arc::new(FaultFs::new(Arc::new(RealFs))))
            .collect();
        let up = |(dir, fs): (&tempfile::TempDir, &Arc<FaultFs>)| {
            let mut config = config(dir.path());
            config.server.cluster_key_file = dir.path().join("cluster.key");
            std::fs::write(&config.server.cluster_key_file, "cluster-key-for-tests").unwrap();
            config.engine.log.seal_age = Duration::from_millis(100);
            config.engine.log.maintenance_interval = Duration::from_millis(50);
            tune(&mut config);
            config.validate().unwrap();
            let coordinator = Coordinator::open_on(fs.clone(), &config, Arc::clone(&network));
            let coordinator = coordinator.unwrap();
            let started = admin::Started::new(OnceLock::new());
            let _ = started.set(Arc::clone(&coordinator));
            let admin = admin::router(started, Telemetry::new());
            (
                Node {
                    api: thoth_server::http::router(Arc::clone(&coordinator)),
                    coordinator,
                },
                admin,
            )
        };
        let (nodes, admins): (Vec<Node>, Vec<Router>) = dirs.iter().zip(&faults).map(up).unzip();
        let address = nodes[0].address();
        runtime().block_on(async {
            for admin in &admins[1..] {
                let body = json!({ "address": address }).to_string();
                let joined = call(admin, "POST", "/cluster/join", &body).await;
                assert_eq!(joined.0, StatusCode::OK, "{}", joined.1);
            }
        });
        drop(admins);
        let cluster = Self {
            network,
            dirs,
            faults,
            nodes,
        };
        cluster.same();
        cluster.drain(0);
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

    /// Marks the Node at `at` draining, through the Leader: no create places a Shard on it.
    fn drain(&self, at: usize) {
        let leader = &self.nodes[0].coordinator;
        let drained = runtime().block_on(leader.drain(self.nodes[at].id(), true));
        drained.unwrap();
    }

    /// The directory of Shard `s` of `c` on the Node at `at`.
    fn shard_dir(&self, at: usize, c: &Collection, s: &ShardRange) -> PathBuf {
        let collections = self.dirs[at].path().join("collections");
        (collections.join(c.id.to_string())).join(format!("shard-{}", s.shard_id))
    }

    /// The Replica of Shard `s` of `c` the Node at `at` holds open.
    fn replica(&self, at: usize, c: &Collection, s: &ShardRange) -> Arc<ShardHost> {
        let replicas = self.nodes[at].coordinator.replicas(c.id);
        let found = (replicas.into_iter()).find(|r| r.identity.shard_id == s.shard_id);
        found.expect("the Replica open")
    }

    /// Cuts the Node at `at` off from the two others, either way.
    fn cut_off(&self, at: usize) {
        let cut = self.nodes[at].address();
        for node in (self.nodes.iter()).filter(|n| n.id() != self.nodes[at].id()) {
            self.network.partition(&cut, &node.address());
        }
    }
}

impl Drop for Cluster {
    fn drop(&mut self) {
        self.faults.iter().for_each(|f| f.release());
        stop_all(self.nodes.drain(..).map(|n| n.coordinator));
    }
}

/// Sends the create `decl` through the Leader until it answers 201, as a client does after a 503
/// of a placed Node that has not opened its Replicas yet, for at most `within`: how long it took.
fn created(cluster: &Cluster, decl: &serde_json::Value, within: Duration) -> Duration {
    let (body, start) = (decl.to_string(), Instant::now());
    loop {
        let sent = call(&cluster.nodes[0].api, "POST", COLLECTIONS, &body);
        let (status, answer) = runtime().block_on(sent);
        if status == StatusCode::CREATED {
            return start.elapsed();
        }
        assert_eq!(answer["error"]["code"], "cluster_unavailable", "{answer}");
        assert!(start.elapsed() < within, "not created: {answer}");
    }
}

/// `articles` on one Shard of two Replicas, on Nodes 1 and 2, both in its In-sync set: the
/// Collection, and the places of its Primary Replica's Node and of its Secondary Replica's.
fn replicated(cluster: &Cluster) -> (Collection, usize, usize) {
    let mut decl = articles(1);
    decl["replicas"] = json!(2);
    created(cluster, &decl, Duration::from_secs(120));
    let start = Instant::now();
    loop {
        let catalog = cluster.same();
        let c = catalog.collection(1, "articles").unwrap();
        let s = &c.shards[0];
        if s.in_sync == s.placement {
            let p = cluster.at(s.primary_replica.unwrap());
            let q = cluster.at(s.secondary_replicas().next().unwrap());
            return (c.clone(), p, q);
        }
        assert!(start.elapsed() < Duration::from_secs(60), "{c:#?}");
        std::thread::sleep(Duration::from_millis(20));
    }
}

/// `notes`, a Collection of one Shard of one Replica: a create the Nodes not draining take.
fn notes() -> serde_json::Value {
    json!({ "name": "notes", "shards": 1, "fields": { "title": { "text": {} } } })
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

/// The least `server.primary_replica_timeout`, so that a stall or a silence is acted on soon.
fn short_timeouts(config: &mut Config) {
    config.server.primary_replica_timeout = Duration::from_secs(3);
    config.server.request_deadline = Duration::from_secs(5);
}

/// CL4, PL4 (thoth-ng-6xc9.57): a Primary Replica whose disk hangs under a write is replaced by
/// its own Node, whose reconcile then makes it a Secondary Replica on a thread of its own, its
/// writer stuck: meanwhile that Node follows a create placed on it alone, which answers 201
/// while the stuck Replica still holds the Primary role it lost. Once its disk answers, the stuck
/// Replica becomes a Secondary Replica under the new Primary term, follows the new Primary
/// Replica and enters the In-sync set again. It fails with the change of role on the reconcile:
/// the create is never answered while the disk hangs.
#[test]
fn a_node_whose_deposed_primary_replica_s_writer_is_stuck_follows_other_catalog_changes() {
    let cluster = Cluster::of_three(short_timeouts);
    let (c, p, q) = replicated(&cluster);
    let s = c.shards[0].clone();
    // Only the stuck Replica's Node takes the create.
    cluster.drain(q);
    let stuck = cluster.replica(p, &c, &s);
    cluster.faults[p].hold(&cluster.shard_dir(p, &c, &s));
    let api = cluster.nodes[p].api.clone();
    let held = std::thread::spawn(move || put(&api, 1));
    let hung = Instant::now();
    eventually(
        "the stuck Replica's Node names another",
        Duration::from_secs(60),
        || cluster.nodes[p].shard().primary_term > s.primary_term,
    );
    let named = Instant::now();
    let replaced = cluster.nodes[p].shard();
    assert_eq!(replaced.primary_replica, Some(cluster.nodes[q].id()));
    println!(
        "another Primary Replica named {:?} after the disk hung",
        named - hung
    );
    let took = created(&cluster, &notes(), Duration::from_secs(20));
    println!("the create placed on the stuck Replica's Node answered {took:?} after it was sent, the change of role pending");
    let placed = cluster.same();
    let placed = &placed.collection(1, "notes").unwrap().shards[0].placement;
    assert!(placed.contains(&cluster.nodes[p].id()), "{placed:?}");
    // Its writer still stuck: the change of role has not ended, and never held the create.
    let state = stuck.shard.replica();
    assert_eq!(
        (state.role, state.primary_term),
        (ReplicaRole::PrimaryReplica, s.primary_term)
    );
    cluster.faults[p].release();
    let secondary = ReplicaState {
        role: ReplicaRole::SecondaryReplica,
        primary_term: replaced.primary_term,
        outside_commit: true,
    };
    eventually(
        "a Secondary Replica once its disk answers",
        Duration::from_secs(60),
        || stuck.shard.replica() == secondary,
    );
    eventually("back in the In-sync set", Duration::from_secs(60), || {
        let s = cluster.nodes[0].shard();
        s.in_sync == s.placement && s.primary_term == replaced.primary_term
    });
    drop(stuck);
    let status = held.join().unwrap();
    assert_ne!(status, StatusCode::OK);
}

/// The lease of the promotion's test (`server.replica_lease`): long, so its wait outlasts the
/// change of Primary Replica and a create by far.
const LONG_LEASE: Duration = Duration::from_secs(20);

/// CL12, PL4 (thoth-ng-6xc9.46): a Secondary Replica the Leader names the Primary Replica, its
/// Primary Replica's Node cut off, waits out the lease it granted, a 20 s lease, on a thread of its
/// own: meanwhile its Node follows a create placed on it alone, which answers 201 while the
/// Replica still waits, answering gets and writes `failover`. It takes the role only once the
/// lease past its last grant has run out, then takes writes. It fails with the wait on the
/// reconcile: the create is answered only once the role is taken.
#[test]
fn a_node_whose_replica_waits_out_its_lease_to_become_primary_follows_other_catalog_changes() {
    fn tune(config: &mut Config) {
        short_timeouts(config);
        config.server.replica_lease = LONG_LEASE;
    }
    let cluster = Cluster::of_three(tune);
    let (c, p, q) = replicated(&cluster);
    let s = c.shards[0].clone();
    assert_eq!(put(&cluster.nodes[0].api, 1), StatusCode::OK);
    // Only the Node named takes the create.
    cluster.drain(p);
    let named = cluster.replica(q, &c, &s);
    cluster.cut_off(p);
    let cut = Instant::now();
    eventually(
        "the Leader names the other Replica",
        Duration::from_secs(60),
        || cluster.nodes[q].shard().primary_term > s.primary_term,
    );
    println!(
        "named the Primary Replica {:?} after the cut",
        cut.elapsed()
    );
    let took = created(&cluster, &notes(), Duration::from_secs(60));
    let answered = cut.elapsed();
    println!("the create placed on the Node named answered {answered:?} after the cut, {took:?} after it was sent");
    // Still waiting out its lease: the Replica named serves nothing as the Primary Replica.
    assert_eq!(named.shard.replica().role, ReplicaRole::SecondaryReplica);
    let (status, _, got) = runtime().block_on(send(
        &cluster.nodes[q].api,
        "GET",
        &document("doc-1"),
        &[],
        "",
    ));
    assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE, "{got}");
    assert_eq!(got["error"]["code"], "failover", "{got}");
    eventually("the role taken", LONG_LEASE * 2, || {
        named.shard.replica().role == ReplicaRole::PrimaryReplica
    });
    let taken = cut.elapsed();
    println!("the role taken {taken:?} after the cut");
    // A heartbeat every quarter of the lease: its last grant at most that before the cut.
    assert!(taken >= LONG_LEASE * 3 / 4, "{taken:?}");
    eventually("writes taken", Duration::from_secs(30), || {
        put(&cluster.nodes[q].api, 2) == StatusCode::OK
    });
    drop(named);
    cluster.network.heal();
}

/// PL4, CL9, CL13 (thoth-ng-6xc9.152, found by the simulation of thoth-ng-6xc9.13): a Primary
/// Replica whose disk hangs, idle, loses its Secondary Replica to a lowered `replicas`, so that
/// its Node releases that Secondary Replica's retention pin, and, once the commit's wait on the
/// member that left is over (`server.replica_lag_timeout` at most), takes the Replica out of
/// the outside commit, each a manifest publish on the disk that hangs: past that wait the Node
/// still follows a create placed on it alone, which answers 201, and the alter is answered.
/// Once the disk answers, the pin is released and the Replica commits on its own. It fails with
/// either publish under the Node's Catalog changes: the create is never answered while the
/// disk hangs.
#[test]
fn a_node_whose_primary_replica_s_disk_hangs_while_a_retention_pin_goes_follows_other_catalog_changes(
) {
    let cluster = Cluster::of_three(short_timeouts);
    let (c, p, q) = replicated(&cluster);
    let s = c.shards[0].clone();
    // Only the Primary Replica's Node takes the create.
    cluster.drain(q);
    cluster.same();
    let primary = cluster.replica(p, &c, &s);
    cluster.faults[p].hold(&cluster.shard_dir(p, &c, &s));
    let leader = cluster.nodes[0].api.clone();
    let lowered = std::thread::spawn(move || {
        let body = json!({ "replicas": 1 }).to_string();
        let path = format!("{COLLECTIONS}/articles");
        runtime().block_on(call(&leader, "PATCH", &path, &body))
    });
    eventually(
        "the Leader places one Replica",
        Duration::from_secs(30),
        || cluster.nodes[0].shard().placement.len() == 1,
    );
    let placed = cluster.nodes[0].shard();
    assert_eq!(placed.primary_replica, Some(cluster.nodes[p].id()));
    // The commit's wait on the member that left is over: its change of commit mode is due too.
    let lag_timeout = cluster.nodes[p].coordinator.settings().replica_lag_timeout;
    std::thread::sleep(lag_timeout + Duration::from_secs(1));
    let took = created(&cluster, &notes(), Duration::from_secs(20));
    println!("the create placed on the Node whose disk hangs answered {took:?} after it was sent");
    let (status, answer) = lowered.join().unwrap();
    assert_eq!(status, StatusCode::OK, "{answer}");
    // Neither publish made while the disk hangs.
    let state = primary.shard.replica();
    assert!(state.outside_commit, "{state:?}");
    assert_eq!(primary.shard.retention_pins().len(), 1);
    cluster.faults[p].release();
    let what = "the pin released, and the commit the Replica's own";
    eventually(what, Duration::from_secs(30), || {
        primary.shard.retention_pins().is_empty() && !primary.shard.replica().outside_commit
    });
    drop(primary);
}

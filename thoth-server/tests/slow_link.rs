//! A Shard's Replication group whose Nodes reach each other over a slow link, by the real network,
//! HTTP/2 (thoth-ng-5eyq.128): the messages that carry its entries are small enough, and waited for
//! long enough, for a Data Replica to take them. The links are slowed rather than the entries large:
//! what counts is the time a message takes.
mod common;

use axum::http::StatusCode;
use axum::Router;
use common::network::*;
use common::*;
use openraft::async_runtime::WatchReceiver;
use serde_json::json;
use std::sync::atomic::Ordering;
use std::sync::Arc;
use std::time::{Duration, Instant};
use thoth_replication::group::Replica;
use thoth_server::coordinator::Coordinator;
use tokio::runtime::Runtime;

const MIB: usize = 1 << 20;

/// A Shard of three Data Replicas on three Nodes, each reached by the others through a relay.
struct Group {
    nodes: Vec<(Arc<Coordinator>, String)>,
    api: Vec<Router>,
    routes: Vec<Routes>,
    relays: Vec<Relay>,
    /// The Node of the Primary Replica.
    p: usize,
    rt: Runtime,
    _dirs: [tempfile::TempDir; 3],
}

impl Group {
    fn start() -> Self {
        let rt = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(4)
            .enable_all()
            .build()
            .unwrap();
        let dirs = [(); 3].map(|_| tempfile::tempdir().unwrap());
        let routes: Vec<Routes> = (0..3).map(|_| Routes::default()).collect();
        let nodes: Vec<_> = (dirs.iter().zip(&routes))
            .map(|(dir, routes)| {
                let mut config = config(dir.path());
                config.server.max_document_bytes = 32 * MIB;
                real_node(&rt, &config, routes)
            })
            .collect();
        let relays = nodes.iter().map(|(_, at)| relay(&rt, at.clone())).collect();
        for (node, _) in &nodes[1..] {
            rt.block_on(node.join(nodes[0].1.clone())).unwrap();
        }
        let api = nodes
            .iter()
            .map(|(n, _)| thoth_server::http::router(Arc::clone(n)));
        let mut group = Self {
            api: api.collect(),
            nodes,
            routes,
            relays,
            p: 0,
            rt,
            _dirs: dirs,
        };
        for to in 0..3 {
            group.route(to, &group.relays[to].at);
        }
        let decl = json!({ "name": "blobs", "shards": 1, "data_replicas": 3,
            "fields": { "blob": {} } })
        .to_string();
        until("the Collection created", || {
            let created = call(&group.api[0], "POST", COLLECTIONS, &decl);
            group.rt.block_on(created).0 == StatusCode::CREATED
        });
        until("a Primary Replica", || {
            let leads = |n: &usize| {
                group.replica(*n).is_some_and(|r| {
                    let m = r.raft().metrics().borrow_watched().clone();
                    m.current_leader == Some(m.id)
                })
            };
            (0..3).find(leads).map(|p| group.p = p).is_some()
        });
        assert_eq!(group.put(0, 1).0, StatusCode::OK);
        group
    }

    /// Each other Node's calls to Node `to` go to `at`.
    fn route(&self, to: usize, at: &str) {
        for (_, routes) in self.routes.iter().enumerate().filter(|(n, _)| *n != to) {
            let to = self.nodes[to].1.clone();
            routes.lock().unwrap().insert(to, at.to_owned());
        }
    }

    fn replica(&self, n: usize) -> Option<Arc<Replica>> {
        let running = self.nodes[n].0.groups().running_replicas();
        running.into_iter().next().map(|(_, r)| r)
    }

    /// Writes a document of `bytes` bytes through the Primary Replica's Node: its status, and how
    /// long it took.
    fn put(&self, i: usize, bytes: usize) -> (StatusCode, Duration) {
        let path = format!("{COLLECTIONS}/blobs/documents/pk-{i}");
        let doc = json!({ "fields": { "blob": "x".repeat(bytes) } }).to_string();
        let asked = Instant::now();
        let put = self
            .rt
            .block_on(call(&self.api[self.p], "PUT", &path, &doc));
        (put.0, asked.elapsed())
    }
}

/// `done` asked every 20 ms until it says so, for at most a minute.
fn until(what: &str, mut done: impl FnMut() -> bool) {
    let start = Instant::now();
    while !done() {
        assert!(start.elapsed() < Duration::from_secs(60), "{what}");
        std::thread::sleep(Duration::from_millis(20));
    }
}

/// A Data Replica cut off while 70 entries of 256 KiB commit catches up from the Replication WAL
/// over a link of 3 MiB a second, which takes a third of a second for a message of 1 MiB. Fails with
/// the 64 entries openraft counts in each: 16 MiB, more than the link carries by its deadline, sent
/// again and again and never taken.
#[test]
fn a_data_replica_behind_by_large_batches_catches_up_over_a_slow_link() {
    let group = Group::start();
    let d = (group.p + 1) % 3;
    // Nothing listens there.
    group.route(d, "127.0.0.1:1");
    for i in 1..=70 {
        assert_eq!(group.put(i, MIB / 4).0, StatusCode::OK);
    }
    let (behind, primary) = (group.replica(d).unwrap(), group.replica(group.p).unwrap());
    let applied = |r: &Replica| {
        let applied = r.raft().metrics().borrow_watched().last_applied;
        applied.map_or(0, |l| l.index)
    };
    // Not the last applied: a write is answered before openraft counts it.
    let all = primary.raft().metrics().borrow_watched().last_log_index;
    let all = all.unwrap();
    assert!(applied(&behind) + 64 < all, "not cut off");
    group.relays[d].rate.store(3 * MIB, Ordering::SeqCst);
    group.route(d, &group.relays[d].at);
    until("the Data Replica never caught up", || {
        applied(&behind) >= all
    });
    let generation = behind.shard().unwrap().generation();
    assert_eq!(generation, 0, "by a Shard snapshot");
}

/// A Batch of 24 MiB commits though each other Data Replica is over a link that takes three seconds
/// to carry it, and the Shard takes the next write. Fails with openraft's deadline whatever a
/// message carries, 0.75 s: the Batch is sent again and again, never commits, and no write after it.
#[test]
fn a_batch_too_large_for_a_heartbeat_s_deadline_commits_over_a_slow_link() {
    let group = Group::start();
    for (n, relay) in group.relays.iter().enumerate() {
        if n != group.p {
            relay.rate.store(8 * MIB, Ordering::SeqCst);
        }
    }
    let (status, took) = group.put(1, 24 * MIB);
    assert_eq!(status, StatusCode::OK, "after {took:?}");
    assert!(took >= Duration::from_secs(2), "not slowed: {took:?}");
    let (status, took) = group.put(2, 1);
    assert_eq!(status, StatusCode::OK, "after {took:?}");
}

//! A search one in-sync Replica of a Shard refuses as misrouted, and no other answers, routes
//! again on the Catalog the refusal names rather than answer 503 or leave the Shard out
//! (clustering design section 9.4, INVARIANTS RT2, thoth-ng-6xc9.110). At a change of Primary
//! Replica, a search through a Node one Catalog version behind its own shard service was refused
//! `Misrouted` by its own Replica, then sent on to the lost Primary Replica, not reached: that
//! later refusal hid the first, and the search answered 503.
//!
//! Three Nodes in one process, on one in-memory network; a Collection of one Shard of two
//! Replicas, searched through the Node holding neither, so every round is a call to another
//! Node in either mode of the suite. The Replicas' Nodes answer from a script: the first
//! `Search` sent to either is refused `Misrouted` at the searching Node's Catalog version, so the
//! search routed again reads the Shard as before, and a later call to the other is refused
//! unavailable, as a lost Node's is.
mod common;

use axum::http::StatusCode;
use axum::Router;
use common::*;
use serde_json::{json, Value};
use std::collections::VecDeque;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};
use thoth_engine::fs::RealFs;
use thoth_server::coordinator::{ApiError, Coordinator};
use thoth_server::transport::{Faults, Handler, InMemoryNetwork};

/// Three Nodes, the first the Leader, each with its API router. Dropped, it stops its Nodes
/// before their directories go.
struct Cluster {
    network: Arc<InMemoryNetwork>,
    nodes: Vec<(Arc<Coordinator>, Router)>,
    _dirs: Vec<tempfile::TempDir>,
}

impl Cluster {
    fn of_three() -> Self {
        global_telemetry();
        let network = InMemoryNetwork::new(0, Faults::default());
        let dirs: Vec<_> = (0..3).map(|_| tempfile::tempdir().unwrap()).collect();
        let nodes: Vec<_> = (dirs.iter())
            .map(|dir| {
                let mut config = config(dir.path());
                config.server.cluster_key_file = dir.path().join("cluster.key");
                std::fs::write(&config.server.cluster_key_file, "cluster-key-for-tests").unwrap();
                config.engine.log.seal_age = Duration::from_millis(100);
                config.engine.log.maintenance_interval = Duration::from_millis(50);
                config.validate().unwrap();
                let node = Coordinator::open_on(Arc::new(RealFs), &config, Arc::clone(&network));
                let node = node.unwrap();
                let api = thoth_server::http::router(Arc::clone(&node));
                (node, api)
            })
            .collect();
        let leader = address(&nodes[0].0);
        for (node, _) in &nodes[1..] {
            runtime().block_on(node.join(leader.clone())).unwrap();
        }
        Self {
            network,
            nodes,
            _dirs: dirs,
        }
    }
}

impl Drop for Cluster {
    /// Stops every Node before `_dirs` goes, at a test's end or a failure's unwind.
    fn drop(&mut self) {
        stop_all(self.nodes.drain(..).map(|(node, _)| node));
    }
}

/// `node`'s cluster address, as its Catalog records it.
fn address(node: &Coordinator) -> String {
    let catalog = node.catalog();
    catalog.nodes[&node.node_id()].addr.cluster.clone().unwrap()
}

/// Waits until `holds` holds, for at most 60 s, `what` saying what it waits for.
fn eventually(what: &str, mut holds: impl FnMut() -> bool) {
    let start = Instant::now();
    while !holds() {
        assert!(start.elapsed() < Duration::from_secs(60), "{what}");
        std::thread::sleep(Duration::from_millis(20));
    }
}

/// What a call between Nodes is: its shard op's name, or its own.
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

/// The refusals the Nodes at `ats` answer from now on, in turn, shared: a call of the op at the
/// front is answered its refusal, which leaves the script; every other call is served.
type Script = Arc<Mutex<VecDeque<(&'static str, ApiError)>>>;

fn scripted(cluster: &Cluster, ats: &[usize]) -> Script {
    let script: Script = Arc::default();
    for at in ats {
        let script = Arc::clone(&script);
        let node = address(&cluster.nodes[*at].0);
        cluster.network.wrap(&node, move |inner| -> Handler {
            Arc::new(move |request: Vec<u8>| {
                let name = call_name(&request);
                let mut script = script.lock().unwrap();
                if !matches!(script.front(), Some((op, _)) if name.as_deref() == Some(*op)) {
                    drop(script);
                    return inner(request);
                }
                let (_, refusal) = script.pop_front().unwrap();
                let mut answer = Vec::new();
                ciborium::into_writer(&Err::<(), _>(refusal), &mut answer).unwrap();
                Box::pin(async move { answer })
            })
        });
    }
    script
}

/// A search of every document through `api`, allowing partial results or not.
fn search_every(api: &Router, partial: bool) -> (StatusCode, Value) {
    let every = json!({
        "filter": { "range": { "field": "year", "gte": 0 } },
        "top_k": 100,
        "allow_partial": partial
    });
    let path = format!("{COLLECTIONS}/articles/search");
    runtime().block_on(call(api, "POST", &path, &every.to_string()))
}

/// thoth-ng-6xc9.110: a Shard refused `Misrouted` by one in-sync Replica and unavailable on the
/// other, at its clauses round or at its fetch, the search's next run then finding none left to
/// read it on, is read again from the Catalog the refusal names, whichever member the search
/// picked first: answered whole, partial results allowed or not. Each was a 503 before.
#[test]
fn a_shard_refused_misrouted_by_one_in_sync_replica_and_unavailable_on_the_other_routes_again() {
    let cluster = Cluster::of_three();
    let mut decl = articles(1);
    decl["replicas"] = json!(2);
    let decl = decl.to_string();
    eventually("created", || {
        let create = call(&cluster.nodes[0].1, "POST", COLLECTIONS, &decl);
        let (status, answer) = runtime().block_on(create);
        if status != StatusCode::CREATED {
            assert_eq!(answer["error"]["code"], "cluster_unavailable", "{answer}");
        }
        status == StatusCode::CREATED
    });
    eventually("every Replica in sync on every Node", || {
        cluster.nodes.iter().all(|(node, _)| {
            let catalog = node.catalog();
            let s = &catalog.collection(1, "articles").unwrap().shards[0];
            s.in_sync.len() == 2 && s.in_sync == s.placement
        })
    });
    let catalog = cluster.nodes[0].0.catalog();
    let c = catalog.collection(1, "articles").unwrap();
    let holds = |at: &usize| {
        c.shards[0]
            .placement
            .contains(&cluster.nodes[*at].0.node_id())
    };
    let (replicas, neither): (Vec<usize>, Vec<usize>) = (0..3).partition(holds);
    let neither = &cluster.nodes[neither[0]];
    let documents: Vec<Value> = (0..20).map(batch_article).collect();
    let body = json!({ "documents": documents }).to_string();
    let path = format!("{COLLECTIONS}/articles/documents");
    let headers = [("Op-Id", "the-twenty")];
    eventually("written", || {
        let sent = send(&cluster.nodes[0].1, "POST", &path, &headers, &body);
        let (status, _, answer) = runtime().block_on(sent);
        if status != StatusCode::GATEWAY_TIMEOUT {
            assert_eq!(status, StatusCode::OK, "{answer}");
        }
        status == StatusCode::OK
    });
    for at in &replicas {
        for r in cluster.nodes[*at].0.replicas(c.id) {
            eventually("each Replica holds and indexes the twenty", || {
                let (end, pin) = (r.shard.committed_seq(), r.shard.pin());
                let m = pin.manifest();
                r.shard.get(b"doc-19").unwrap().is_some()
                    && m.segment_coverage() >= end
                    && m.derived_checkpoints.visibility_seq >= end
            });
        }
    }
    let version = neither.0.catalog().version;
    let script = scripted(&cluster, &replicas);
    for (later, op) in [
        ("at the clauses round", "Search"),
        ("at the fetch", "Fetch"),
    ] {
        for partial in [false, true] {
            let what = format!("unavailable {later}, partial {partial}");
            *script.lock().unwrap() = VecDeque::from([
                ("Search", ApiError::Misrouted(version)),
                (op, ApiError::ShardUnavailable),
            ]);
            let (status, found) = search_every(&neither.1, partial);
            assert_eq!(status, StatusCode::OK, "{what}: {found}");
            assert_eq!(found["hits"].as_array().unwrap().len(), 20, "{what}");
            if partial {
                assert_eq!(found["partial"], false, "{what}: {found}");
            }
            assert!(script.lock().unwrap().is_empty(), "{what}: not all refused");
        }
    }
}

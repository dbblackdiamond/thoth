//! A Node of four gone without a word, its host's connections left open and nothing answered on them,
//! over the real network (thoth-ng-5eyq.107). Alone in its program, as it reads the process's count of
//! the places searches hold. It judges what was sent, and how often, not how long a search took.
mod common;

use axum::http::StatusCode;
use common::network::*;
use common::*;
use openraft::async_runtime::WatchReceiver;
use serde_json::{json, Value};
use std::sync::atomic::Ordering;
use std::sync::Arc;
use std::time::{Duration, Instant};
use thoth_server::coordinator::{Coordinator, SEARCHES_IN_FLIGHT};

/// `done` asked every 20 ms until it says so, for at most two minutes.
fn until(what: &str, mut done: impl FnMut() -> bool) {
    let start = Instant::now();
    while !done() {
        assert!(start.elapsed() < Duration::from_secs(120), "{what}");
        std::thread::sleep(Duration::from_millis(20));
    }
}

/// thoth-ng-5eyq.107: a Shard's three Data Replicas on all Nodes but `d`. The Node of a Secondary
/// Replica gone, the search through `d` that waits on it finds it gone, and none after is sent to
/// it, where one every second waited on it; and its Shard's Primary Replica sends it the entry it
/// lacks no more often than when each append waited for a connection, three times as often without
/// that wait. Then the other gone too, the majority lost and both found gone, a search by the
/// default policy, which waits for a Replica to answer fresh, holds its place in the search cap less
/// than half its wait, where it held it nearly all of it, asking the two in turn.
#[test]
fn a_node_gone_is_sent_no_search_once_found_so_and_one_waiting_on_its_shard_holds_no_place() {
    let telemetry = global_telemetry();
    let rt = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(4)
        .enable_all()
        .build()
        .unwrap();
    let dirs = [(); 4].map(|_| tempfile::tempdir().unwrap());
    let routes = [(); 4].map(|_| Routes::default());
    // The appends of the Shard's Replication group each Node sends, by the Node they are for.
    let appends = Arc::new(std::sync::Mutex::new(Vec::<String>::new()));
    let nodes: Vec<(Arc<Coordinator>, String)> = (dirs.iter().zip(&routes))
        .map(|(dir, routes)| {
            let mut config = config(dir.path());
            config.engine.log.seal_age = Duration::from_millis(100);
            config.engine.log.maintenance_interval = Duration::from_millis(50);
            config.server.search_freshness_bound = Duration::from_secs(5);
            let appends = Arc::clone(&appends);
            let count: Count = Arc::new(move |to, message| {
                let names = |name: &[u8]| message.windows(name.len()).any(|w| w == name);
                if names(b"ShardGroup") && names(b"Append") {
                    appends.lock().unwrap().push(to.to_owned());
                }
            });
            counted_node(&rt, &config, routes, count)
        })
        .collect();
    let relays: Vec<Relay> = nodes.iter().map(|(_, at)| relay(&rt, at.clone())).collect();
    for (n, routes) in routes.iter().enumerate() {
        for m in (0..4).filter(|m| *m != n) {
            let (to, by) = (nodes[m].1.clone(), relays[m].at.clone());
            routes.lock().unwrap().insert(to, by);
        }
    }
    for (node, _) in &nodes[1..] {
        rt.block_on(node.join(nodes[0].1.clone())).unwrap();
    }
    let api: Vec<axum::Router> = (nodes.iter())
        .map(|(node, _)| thoth_server::http::router(Arc::clone(node)))
        .collect();
    let decl = json!({ "name": "fresh", "shards": 1, "data_replicas": 3,
        "fields": { "title": { "text": {} } } });
    let (decl, doc) = (
        decl.to_string(),
        json!({ "fields": { "title": "found" } }).to_string(),
    );
    let put = format!("{COLLECTIONS}/fresh/documents/pk");
    for (method, path, body, want) in [
        ("POST", COLLECTIONS, &decl, StatusCode::CREATED),
        ("PUT", &put, &doc, StatusCode::OK),
    ] {
        until(path, || {
            rt.block_on(call(&api[0], method, path, body)).0 == want
        });
    }
    until("the Collection on each Node", || {
        (nodes.iter()).all(|(n, _)| n.catalog().collection(1, "fresh").is_some())
    });
    let catalog = nodes[0].0.catalog();
    let replicas = catalog.collection(1, "fresh").unwrap().shards[0].replicas();
    let holds = |n: &usize| replicas.contains(&nodes[*n].0.node_id());
    let d = (0..4).find(|n| !holds(n)).unwrap();
    let leads = |n: &usize| {
        let running = nodes[*n].0.groups().running_replicas();
        running.into_iter().any(|(_, r)| {
            let m = r.raft().metrics().borrow_watched().clone();
            m.current_leader == Some(m.id)
        })
    };
    let path = format!("{COLLECTIONS}/fresh/search");
    let search = |stale: bool| {
        let mut body = json!({ "text": { "query": "found" }, "top_k": 10 });
        if stale {
            body["allow_stale"] = json!(true);
        }
        let (api, path) = (api[d].clone(), path.clone());
        rt.spawn(async move { call(&api, "POST", &path, &body.to_string()).await })
    };
    let searched = |stale| -> (StatusCode, Value) { rt.block_on(search(stale)).unwrap() };
    // Nothing of `gone` reaches another Node, nor of another reaches it.
    let freeze = |gone: usize| {
        for to in routes[gone].lock().unwrap().values_mut() {
            *to = relays[gone].at.clone();
        }
        relays[gone].frozen.store(true, Ordering::SeqCst);
    };
    let sent = |to: usize| relays[to].searches.load(Ordering::SeqCst);

    until("one Primary Replica", || (0..4).filter(leads).count() == 1);
    let gone: Vec<usize> = (0..4).filter(|n| holds(n) && !leads(n)).collect();
    until("no search went to the Node", || {
        searched(false);
        sent(gone[0]) > 0
    });
    freeze(gone[0]);
    let before = sent(gone[0]);
    until("no search went to the Node gone", || {
        searched(false);
        sent(gone[0]) > before
    });
    // That search ended only once it had found the Node gone, by its ping, and asked another.
    let (found_so, mut answered) = (sent(gone[0]), 0);
    // An entry the Node gone lacks, which its Primary Replica sends it until it is taken.
    until("no write is acknowledged", || {
        rt.block_on(call(&api[d], "PUT", &put, &doc)).0 == StatusCode::OK
    });
    let since = Instant::now();
    appends.lock().unwrap().clear();
    for _ in 0..100 {
        answered += u32::from(searched(false).0 == StatusCode::OK);
        std::thread::sleep(Duration::from_millis(50));
    }
    assert_eq!(
        sent(gone[0]),
        found_so,
        "searches sent to a Node found gone"
    );
    assert!(answered >= 50, "{answered} of 100 answered");
    let (to_it, secs) = (&nodes[gone[0]].1, since.elapsed().as_secs_f64());
    let sent_it = std::mem::take(&mut *appends.lock().unwrap());
    let appends = sent_it.iter().filter(|to| *to == to_it).count();
    println!("{appends} appends to the Node gone in {secs:.1} s");
    // Two a second at most: a heartbeat, and the entry again 200 ms after 750 ms without an answer.
    assert!(
        appends as f64 <= secs * 3.0 + 2.0,
        "{appends} appends in {secs:.1} s"
    );

    freeze(gone[1]);
    until("never answered stale", || {
        let (_, found) = searched(true);
        found["failover"].as_array().is_some_and(|f| !f.is_empty())
    });
    let held = || {
        let places = telemetry.snapshot().gauge(SEARCHES_IN_FLIGHT, &[]);
        places.unwrap_or(0.0) > 0.0
    };
    until("a place held still", || !held());
    let waiting = search(false);
    let (mut samples, mut holding) = (0, 0);
    while !waiting.is_finished() {
        samples += 1;
        holding += u32::from(held());
        std::thread::sleep(Duration::from_millis(10));
    }
    let (status, found) = rt.block_on(waiting).unwrap();
    assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE, "{found}");
    println!("held a place in {holding} of {samples} samples");
    assert!(
        holding * 2 < samples,
        "held in {holding} of {samples} samples"
    );
}

//! Collections of several Data Replicas per Shard across Nodes (thoth-ng-5eyq.6; replication
//! design sections 2, 9 and 11): Nodes in one process, on one in-memory network, each over its
//! own data directory. Each Shard runs a Replication group on the Nodes the Catalog places its
//! Data Replicas on, its Raft messages over the Node transport; a write, a get or a search
//! through any Node reaches the Primary Replica the group elected, which the Catalog never
//! names.
mod common;

use axum::http::StatusCode;
use axum::Router;
use common::*;
use openraft::async_runtime::WatchReceiver;
use serde_json::{json, Value};
use std::collections::BTreeSet;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Condvar, Mutex};
use std::time::{Duration, Instant};
use thoth_engine::fs::{Fs, FsError, FsFile, RealFs};
use thoth_engine::log::ShardIdentity;
use thoth_server::catalog::Catalog;
use thoth_server::config::Config;
use thoth_server::coordinator::{ApiError, Coordinator};
use thoth_server::shard_service::{ShardClient, ShardRequest};
use thoth_server::transport::{Faults, Handler, InMemoryNetwork};
use uuid::Uuid;

const CLUSTER_KEY: &str = "cluster-key-for-tests";

/// A Node: its Coordinator and its API port.
struct Node {
    coordinator: Arc<Coordinator>,
    api: Router,
}

impl Node {
    fn id(&self) -> Uuid {
        self.coordinator.node_id()
    }
}

/// The configuration of a Node over `dir`: Packs seal, and Segments are built from them, within
/// a moment, so a search soon finds a write; `deadline` is its request deadline.
fn node_config(dir: &Path, deadline: Duration) -> Config {
    let mut config = config(dir);
    config.server.request_deadline = deadline;
    config.server.max_collections_per_tenant = 3;
    config.engine.log.seal_age = Duration::from_millis(100);
    config.engine.log.maintenance_interval = Duration::from_millis(50);
    config.server.cluster_key_file = dir.join("cluster.key");
    std::fs::write(&config.server.cluster_key_file, CLUSTER_KEY).unwrap();
    config
}

/// A Node over `dir` on `network`, its files through `fs`.
fn up(fs: Arc<dyn Fs>, config: &Config, network: &Arc<InMemoryNetwork>) -> Node {
    let coordinator = Coordinator::open_on(fs, config, Arc::clone(network)).unwrap();
    Node {
        api: thoth_server::http::router(Arc::clone(&coordinator)),
        coordinator,
    }
}

/// A Node for each of `configs` on `network`, the first the Leader and the others joined to it,
/// once each holds the same Catalog; the files of Node `i` through `fs(i)`.
fn cluster_on(
    network: &Arc<InMemoryNetwork>,
    configs: &[Config],
    fs: impl Fn(usize) -> Arc<dyn Fs>,
) -> Vec<Node> {
    let nodes: Vec<Node> = (configs.iter().enumerate())
        .map(|(i, config)| up(fs(i), config, network))
        .collect();
    let address = nodes[0].id().to_string();
    for node in &nodes[1..] {
        runtime()
            .block_on(node.coordinator.join(address.clone()))
            .unwrap();
    }
    same(&nodes);
    nodes
}

fn cluster(
    network: &Arc<InMemoryNetwork>,
    dirs: &[tempfile::TempDir],
    deadline: Duration,
) -> Vec<Node> {
    let configs: Vec<Config> = (dirs.iter())
        .map(|d| node_config(d.path(), deadline))
        .collect();
    cluster_on(network, &configs, |_| Arc::new(RealFs))
}

/// Waits until every Node reads the same Catalog, and returns it.
fn same(nodes: &[Node]) -> Arc<Catalog> {
    let start = Instant::now();
    loop {
        let read: Vec<Arc<Catalog>> = nodes.iter().map(|n| n.coordinator.catalog()).collect();
        if read.iter().all(|c| *c == read[0]) {
            return Arc::clone(&read[0]);
        }
        assert!(start.elapsed() < Duration::from_secs(120), "{read:#?}");
        std::thread::sleep(Duration::from_millis(10));
    }
}

/// Stops `node`, and returns once its Coordinator is dropped, so its data directory opens again.
fn stop(node: Node) {
    let Node {
        mut coordinator,
        api,
    } = node;
    drop(api);
    let start = Instant::now();
    loop {
        match Arc::try_unwrap(coordinator) {
            Ok(stopped) => return drop(stopped),
            Err(held) => coordinator = held,
        }
        assert!(start.elapsed() < Duration::from_secs(60), "still held");
        std::thread::sleep(Duration::from_millis(10));
    }
}

/// A Collection `name` of `shards` Shards and `data_replicas` Data Replicas each, with no vector
/// field: a replicated Collection takes none yet.
fn decl(name: &str, shards: u32, data_replicas: u32) -> Value {
    json!({
        "name": name,
        "shards": shards,
        "data_replicas": data_replicas,
        "fields": {
            "title": { "text": {} },
            "year": { "filter": true }
        }
    })
}

fn doc(i: u64) -> Value {
    json!({ "fields": { "title": format!("replicated search {i}"), "year": 2000 + i } })
}

fn path(collection: &str, pk: &str) -> String {
    format!("{COLLECTIONS}/{collection}/documents/{pk}")
}

/// `body`, a create, through `node` until it answers 201, as a client does after a 503: a
/// group elects its first Primary Replica within an election timeout of its Replicas' start.
fn create(node: &Node, body: &Value) -> Value {
    let start = Instant::now();
    loop {
        let (status, answer) =
            runtime().block_on(call(&node.api, "POST", COLLECTIONS, &body.to_string()));
        if status == StatusCode::CREATED {
            return answer;
        }
        assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE, "{answer}");
        assert!(start.elapsed() < Duration::from_secs(120), "{answer}");
    }
}

/// The Node of `nodes` whose Replica of Shard `identity` is its Primary Replica, by openraft's
/// metrics: a test's view, which routing never takes (thoth-ng-5eyq.28).
fn primary_of(nodes: &[Node], identity: ShardIdentity) -> Option<usize> {
    nodes.iter().position(|n| {
        (n.coordinator.groups().running_replicas().iter()).any(|(i, r)| {
            let m = r.raft().metrics().borrow_watched().clone();
            *i == identity && m.current_leader == Some(m.id)
        })
    })
}

/// Waits until one of `nodes` leads Shard `identity`'s group, and returns it.
fn led(nodes: &[Node], identity: ShardIdentity) -> usize {
    let start = Instant::now();
    loop {
        if let Some(at) = primary_of(nodes, identity) {
            return at;
        }
        assert!(
            start.elapsed() < Duration::from_secs(60),
            "no Primary Replica"
        );
        std::thread::sleep(Duration::from_millis(20));
    }
}

/// A put of `doc(i)` as `pk-{i}` through `node`, under Op id `op` if not empty: status and
/// answer.
async fn put(node: &Node, collection: &str, i: u64, op: &str) -> (StatusCode, Value) {
    let (path, body) = (path(collection, &format!("pk-{i}")), doc(i).to_string());
    let headers: &[(&str, &str)] = match op.is_empty() {
        true => &[],
        false => &[("Op-Id", op)],
    };
    call_with(&node.api, "PUT", &path, headers, &body).await
}

async fn get(node: &Node, collection: &str, i: u64) -> (StatusCode, Value) {
    call(&node.api, "GET", &path(collection, &format!("pk-{i}")), "").await
}

fn search(node: &Node, collection: &str, request: &Value) -> (StatusCode, Value) {
    let path = format!("{COLLECTIONS}/{collection}/search");
    runtime().block_on(call(&node.api, "POST", &path, &request.to_string()))
}

#[test]
fn a_replicated_collection_answers_writes_gets_and_searches_through_any_node() {
    let network = InMemoryNetwork::new(0, Faults::default());
    let dirs: Vec<_> = (0..3).map(|_| tempfile::tempdir().unwrap()).collect();
    let nodes = cluster(&network, &dirs, Duration::from_secs(30));
    let created = create(&nodes[1], &decl("replicated", 2, 3));
    assert_eq!(created["data_replicas"], 3, "{created}");
    let catalog = same(&nodes);
    let c = catalog.collection(1, "replicated").unwrap();
    let ids: BTreeSet<Uuid> = nodes.iter().map(Node::id).collect();
    for s in &c.shards {
        // Every Node holds a Data Replica of each Shard; the Catalog names no Primary Replica.
        assert_eq!((&s.placement, &s.data_replicas), (&ids, &ids));
        assert_eq!((s.primary_replica, s.primary_term), (None, 0));
        assert!(s.in_sync.is_empty());
    }
    // Each group's first Primary Replica is the Data Replica that initialized it, Shard by
    // Shard in turn.
    let first: BTreeSet<usize> = (0..2).map(|s| led(&nodes, c.identity(s))).collect();
    assert_eq!(first.len(), 2, "{first:?}");
    runtime().block_on(async {
        // The first write after the create is answered: each group has a Primary Replica.
        for (n, node) in nodes.iter().enumerate() {
            for i in (n as u64 * 10)..(n as u64 + 1) * 10 {
                let (status, written) = put(node, "replicated", i, &format!("op-{i}")).await;
                assert_eq!(status, StatusCode::OK, "{written}");
            }
        }
        for node in &nodes {
            for i in 0..30 {
                let (status, got) = get(node, "replicated", i).await;
                assert_eq!(status, StatusCode::OK, "{got}");
                assert_eq!(got["fields"], doc(i)["fields"]);
            }
            // The Collection, and the list, from any Node.
            let path = format!("{COLLECTIONS}/replicated");
            let (status, info) = call(&node.api, "GET", &path, "").await;
            assert_eq!(
                (status, &info["data_replicas"]),
                (StatusCode::OK, &json!(3))
            );
            let (status, list) = call(&node.api, "GET", COLLECTIONS, "").await;
            assert_eq!(status, StatusCode::OK, "{list}");
            assert!(list.to_string().contains("replicated"), "{list}");
        }
    });
    // A search through any Node finds every write, from each Shard's Primary Replica.
    let query = json!({ "text": { "query": "replicated" }, "top_k": 50 });
    for node in &nodes {
        let start = Instant::now();
        loop {
            let (status, found) = search(node, "replicated", &query);
            assert_eq!(status, StatusCode::OK, "{found}");
            if found["hits"].as_array().unwrap().len() == 30 {
                break;
            }
            assert!(start.elapsed() < Duration::from_secs(60), "{found}");
            std::thread::sleep(Duration::from_millis(50));
        }
    }
}

/// The name of the shard op `request` carries, if it is one.
fn shard_op(request: &[u8]) -> Option<String> {
    use ciborium::Value;
    let Ok(Value::Map(call)) = ciborium::from_reader::<Value, _>(request) else {
        return None;
    };
    match call.first()? {
        (Value::Text(call), Value::Map(op)) if call == "ShardOp" => {
            op.first()?.0.as_text().map(str::to_owned)
        }
        _ => None,
    }
}

/// Whether `request` is a Raft message of a Shard's Replication group.
fn group_message(request: &[u8]) -> bool {
    use ciborium::Value;
    let Ok(Value::Map(call)) = ciborium::from_reader::<Value, _>(request) else {
        return false;
    };
    matches!(call.first(), Some((Value::Text(call), _)) if call == "ShardGroup")
}

/// Node `node` of `network` serves with what `wrap` makes of its handler; returns the handler
/// it served with before, to serve with again.
fn wrap(network: &InMemoryNetwork, node: Uuid, wrap: impl FnOnce(Handler) -> Handler) -> Handler {
    let saved = Arc::new(Mutex::new(None));
    let keep = Arc::clone(&saved);
    network.wrap(&node.to_string(), move |handler| {
        *keep.lock().unwrap() = Some(Arc::clone(&handler));
        wrap(handler)
    });
    let saved = saved.lock().unwrap().take();
    saved.expect("the Node serves")
}

/// Node `node` of `network` serves with `handler` again ([`wrap`]).
fn restore(network: &InMemoryNetwork, node: Uuid, handler: Handler) {
    network.wrap(&node.to_string(), move |_| handler);
}

/// The Replica of Shard `identity` on `node`, once it runs.
fn replica_on(node: &Node, identity: ShardIdentity) -> Arc<thoth_replication::group::Replica> {
    let start = Instant::now();
    loop {
        let running = node.coordinator.groups().running_replicas();
        if let Some((_, r)) = running.into_iter().find(|(i, _)| *i == identity) {
            return r;
        }
        assert!(start.elapsed() < Duration::from_secs(60), "no Replica runs");
        std::thread::sleep(Duration::from_millis(20));
    }
}

/// The Raft term of `node`'s Replica of Shard `identity`, and the Primary Replica it knows.
fn term_on(node: &Node, identity: ShardIdentity) -> (u64, Option<Uuid>) {
    let replica = replica_on(node, identity);
    let m = replica.raft().metrics().borrow_watched().clone();
    (m.current_term, m.current_leader.map(Uuid::from_u128))
}

/// `call` again until it answers 200, for at most `within`: its last answer.
async fn until_ok<F, Fut>(within: Duration, mut call: F) -> (StatusCode, Value)
where
    F: FnMut() -> Fut,
    Fut: std::future::Future<Output = (StatusCode, Value)>,
{
    let start = Instant::now();
    loop {
        let (status, answer) = call().await;
        if status == StatusCode::OK || start.elapsed() > within {
            return (status, answer);
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

#[test]
fn the_primary_replica_s_node_killed_writes_and_gets_resume_and_the_node_restarted_catches_up() {
    let network = InMemoryNetwork::new(0, Faults::default());
    let dirs: Vec<_> = (0..3).map(|_| tempfile::tempdir().unwrap()).collect();
    let deadline = Duration::from_secs(30);
    let mut nodes = cluster(&network, &dirs, deadline);
    create(&nodes[0], &decl("replicated", 1, 3));
    let identity = same(&nodes)
        .collection(1, "replicated")
        .unwrap()
        .identity(0);
    runtime().block_on(async {
        for i in 0..20 {
            let (status, written) = put(&nodes[i as usize % 3], "replicated", i, "").await;
            assert_eq!(status, StatusCode::OK, "{written}");
        }
    });
    // The Primary Replica's Node stops, as a process killed: no message reaches it or leaves it
    // from now.
    let p = led(&nodes, identity);
    let killed = nodes.remove(p);
    let at = Instant::now();
    network.stop(&killed.id().to_string());
    for node in &nodes {
        network.partition(&killed.id().to_string(), &node.id().to_string());
    }
    let stopped = std::thread::spawn(move || stop(killed));
    // A write through another Node, then a get, each held until a new Primary Replica is
    // elected, within the request deadline.
    let (wrote, read) = runtime().block_on(async {
        let (status, written) = put(&nodes[0], "replicated", 20, "after").await;
        assert_eq!(status, StatusCode::OK, "{written}");
        let wrote = at.elapsed();
        let (status, got) = get(&nodes[1], "replicated", 0).await;
        assert_eq!(status, StatusCode::OK, "{got}");
        (wrote, at.elapsed())
    });
    eprintln!(
        "the Primary Replica's Node killed: a write resumed after {wrote:?}, a get after {read:?}"
    );
    stopped.join().unwrap();
    network.heal();
    // Nothing acknowledged is lost, through either Node.
    runtime().block_on(async {
        for node in &nodes {
            for i in 0..=20 {
                let (status, got) = get(node, "replicated", i).await;
                assert_eq!(
                    (status, &got["fields"]),
                    (StatusCode::OK, &doc(i)["fields"])
                );
            }
        }
    });
    // Restarted, the Node rejoins its group, serves writes again and catches up.
    let config = node_config(dirs[p].path(), deadline);
    let restarted = up(Arc::new(RealFs), &config, &network);
    runtime().block_on(async {
        for i in 21..30 {
            let put = || put(&restarted, "replicated", i, "");
            let (status, written) = until_ok(Duration::from_secs(60), put).await;
            assert_eq!(status, StatusCode::OK, "{written}");
        }
    });
    let replica = replica_on(&restarted, identity);
    let held = |i: u64| {
        let pk = format!("pk-{i}");
        replica.shard().get(pk.as_bytes()).unwrap().is_some()
    };
    let start = Instant::now();
    while !(0..30).all(held) {
        assert!(start.elapsed() < Duration::from_secs(60), "not caught up");
        std::thread::sleep(Duration::from_millis(20));
    }
}

#[test]
fn a_write_with_no_answer_sent_again_through_another_node_returns_its_original_seq() {
    let network = InMemoryNetwork::new(0, Faults::default());
    let dirs: Vec<_> = (0..3).map(|_| tempfile::tempdir().unwrap()).collect();
    let nodes = cluster(&network, &dirs, Duration::from_secs(5));
    create(&nodes[0], &decl("replicated", 1, 3));
    let identity = same(&nodes)
        .collection(1, "replicated")
        .unwrap()
        .identity(0);
    let p = led(&nodes, identity);
    let (a, b) = ((p + 1) % 3, (p + 2) % 3);
    // The Primary Replica's Node writes the first write it is sent, and its answer is lost.
    let lost = Arc::new(AtomicU64::new(0));
    let counted = Arc::clone(&lost);
    let saved = wrap(&network, nodes[p].id(), move |handler| {
        Arc::new(move |request: Vec<u8>| {
            let (handler, counted) = (Arc::clone(&handler), Arc::clone(&counted));
            let lose = shard_op(&request).as_deref() == Some("Append")
                && counted.fetch_add(1, Ordering::SeqCst) == 0;
            Box::pin(async move {
                let answer = handler(request).await;
                if lose {
                    std::future::pending::<()>().await;
                }
                answer
            })
        })
    });
    runtime().block_on(async {
        let (status, unanswered) = put(&nodes[a], "replicated", 1, "lost").await;
        assert_eq!(status, StatusCode::GATEWAY_TIMEOUT, "{unanswered}");
        assert_eq!(lost.load(Ordering::SeqCst), 1, "its answer was lost");
        // A later write, then the group's Primary Replica handed to another Data Replica.
        let (status, later) = put(&nodes[a], "replicated", 2, "later").await;
        assert_eq!(status, StatusCode::OK, "{later}");
        restore(&network, nodes[p].id(), saved);
        let raft = replica_on(&nodes[p], identity).raft().clone();
        raft.trigger()
            .transfer_leader(nodes[a].id().as_u128())
            .await
            .unwrap();
        // Within less than an election timeout (3 s): the hand-over crossed the Node transport.
        let start = Instant::now();
        while primary_of(&nodes, identity) != Some(a) {
            assert!(start.elapsed() < Duration::from_secs(2), "not handed over");
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        // Sent again through each other Node, under its Op id: the original Seq, below the
        // later write's, from the new Primary Replica.
        let retry = || put(&nodes[b], "replicated", 1, "lost");
        let (status, retried) = until_ok(Duration::from_secs(30), retry).await;
        assert_eq!(status, StatusCode::OK, "{retried}");
        assert!(
            retried["seq"].as_u64() < later["seq"].as_u64(),
            "{retried} {later}"
        );
        let (status, again) = put(&nodes[a], "replicated", 1, "lost").await;
        assert_eq!((status, &again), (StatusCode::OK, &retried));
        let (status, got) = get(&nodes[p], "replicated", 1).await;
        assert_eq!((status, &got["seq"]), (StatusCode::OK, &retried["seq"]));
    });
}

#[test]
fn through_a_cut_off_former_primary_replica_a_write_or_get_fails_retryably_or_is_answered_by_the_new_one(
) {
    let network = InMemoryNetwork::new(0, Faults::default());
    let dirs: Vec<_> = (0..3).map(|_| tempfile::tempdir().unwrap()).collect();
    let nodes = cluster(&network, &dirs, Duration::from_secs(5));
    create(&nodes[0], &decl("replicated", 1, 3));
    let identity = same(&nodes)
        .collection(1, "replicated")
        .unwrap()
        .identity(0);
    runtime().block_on(async {
        assert_eq!(put(&nodes[0], "replicated", 1, "").await.0, StatusCode::OK);
    });
    // The Primary Replica's Node is cut off from the others, both ways.
    let p = led(&nodes, identity);
    let others = [(p + 1) % 3, (p + 2) % 3];
    for o in others {
        network.partition(&nodes[p].id().to_string(), &nodes[o].id().to_string());
    }
    let retryable = [StatusCode::SERVICE_UNAVAILABLE, StatusCode::GATEWAY_TIMEOUT];
    let changed = |i: u64| {
        let mut body = doc(i);
        body["fields"]["title"] = json!(format!("changed {i}"));
        body.to_string()
    };
    let pk1 = path("replicated", "pk-1");
    runtime().block_on(async {
        // Through it, before the others elect and after: never answered from its own state.
        let (status, refused) = call(&nodes[p].api, "PUT", &pk1, &changed(100)).await;
        assert!(retryable.contains(&status), "{status} {refused}");
        let (status, refused) = get(&nodes[p], "replicated", 1).await;
        assert!(retryable.contains(&status), "{status} {refused}");
        // Through another Node: answered by the new Primary Replica.
        let o = &nodes[others[0]];
        let body = changed(200);
        let write = || call(&o.api, "PUT", &pk1, &body);
        let (status, written) = until_ok(Duration::from_secs(30), write).await;
        assert_eq!(status, StatusCode::OK, "{written}");
        let (status, refused) = get(&nodes[p], "replicated", 1).await;
        assert!(retryable.contains(&status), "{status} {refused}");
        let (status, refused) = call(&nodes[p].api, "PUT", &pk1, &changed(300)).await;
        assert!(retryable.contains(&status), "{status} {refused}");
        // A search through it is refused too: it checks its lease, not what it last heard.
        let query = json!({ "text": { "query": "replicated" }, "top_k": 5 }).to_string();
        let searched = format!("{COLLECTIONS}/replicated/search");
        let (status, refused) = call(&nodes[p].api, "POST", &searched, &query).await;
        assert!(retryable.contains(&status), "{status} {refused}");
        // Healed, it reads the new Primary Replica's write, not its own.
        network.heal();
        let read = || get(&nodes[p], "replicated", 1);
        let (status, got) = until_ok(Duration::from_secs(30), read).await;
        assert_eq!(status, StatusCode::OK, "{got}");
        assert_eq!(got["fields"]["title"], "changed 200", "{got}");
    });
}

#[test]
fn a_create_of_more_data_replicas_than_nodes_is_refused_and_a_node_holding_no_copy_routes() {
    let network = InMemoryNetwork::new(0, Faults::default());
    let dirs: Vec<_> = (0..4).map(|_| tempfile::tempdir().unwrap()).collect();
    let nodes = cluster(&network, &dirs, Duration::from_secs(30));
    for (n, why) in [(5, "more than the 4 Nodes"), (0, "data_replicas")] {
        let body = decl("replicated", 1, n).to_string();
        let (status, refused) = runtime().block_on(call(&nodes[0].api, "POST", COLLECTIONS, &body));
        assert_eq!(status, StatusCode::BAD_REQUEST, "{refused}");
        assert!(refused.to_string().contains(why), "{refused}");
    }
    create(&nodes[0], &decl("replicated", 1, 3));
    let catalog = same(&nodes);
    let s = &catalog.collection(1, "replicated").unwrap().shards[0];
    assert_eq!(s.data_replicas.len(), 3);
    let outside = (nodes.iter())
        .find(|n| !s.data_replicas.contains(&n.id()))
        .unwrap();
    assert!(outside.coordinator.groups().running_replicas().is_empty());
    runtime().block_on(async {
        for i in 0..10 {
            let (status, written) = put(outside, "replicated", i, "").await;
            assert_eq!(status, StatusCode::OK, "{written}");
            let (status, got) = get(outside, "replicated", i).await;
            assert_eq!(
                (status, &got["fields"]),
                (StatusCode::OK, &doc(i)["fields"])
            );
        }
    });
}

#[test]
fn a_data_replica_cut_off_past_its_election_timeout_rejoins_through_the_node_transport_without_deposing_the_primary_replica(
) {
    let network = InMemoryNetwork::new(0, Faults::default());
    let dirs: Vec<_> = (0..3).map(|_| tempfile::tempdir().unwrap()).collect();
    let nodes = cluster(&network, &dirs, Duration::from_secs(30));
    create(&nodes[0], &decl("replicated", 1, 3));
    let identity = same(&nodes)
        .collection(1, "replicated")
        .unwrap()
        .identity(0);
    let p = led(&nodes, identity);
    let before = term_on(&nodes[p], identity);
    let d = (p + 1) % 3;
    for o in [p, (p + 2) % 3] {
        network.partition(&nodes[d].id().to_string(), &nodes[o].id().to_string());
    }
    // Past its election timeout (3 to 4 s), twice over: it asks, and nobody hears it.
    std::thread::sleep(Duration::from_secs(9));
    network.heal();
    std::thread::sleep(Duration::from_secs(6));
    assert_eq!(
        term_on(&nodes[p], identity),
        before,
        "the Primary Replica leads on"
    );
    let (_, known) = term_on(&nodes[d], identity);
    assert_eq!(
        known,
        Some(nodes[p].id()),
        "it follows the Primary Replica again"
    );
}

#[test]
fn what_a_replicated_collection_does_not_serve_yet_is_refused_saying_so() {
    let network = InMemoryNetwork::new(0, Faults::default());
    let dirs: Vec<_> = (0..3).map(|_| tempfile::tempdir().unwrap()).collect();
    let nodes = cluster(&network, &dirs, Duration::from_secs(30));
    create(&nodes[0], &decl("replicated", 1, 3));
    let c = same(&nodes).collection(1, "replicated").unwrap().clone();
    let identity = c.identity(0);
    let says = |message: &str, what: &str| {
        assert!(message.contains(what), "{message}");
        assert!(message.contains("Data Replicas per Shard"), "{message}");
    };
    let message = |answer: &Value| answer["error"]["message"].as_str().unwrap().to_owned();
    runtime().block_on(async {
        let base = format!("{COLLECTIONS}/replicated");
        // A vector field, at the create.
        let mut vectors = decl("vectors", 1, 3);
        vectors["fields"]["embedding"] = json!({ "vector": { "dims": 2, "metric": "l2" } });
        let vectors = vectors.to_string();
        let (status, refused) = call(&nodes[0].api, "POST", COLLECTIONS, &vectors).await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "{refused}");
        // An alter.
        let alter = json!({ "put_fields": { "author": {} } }).to_string();
        let (status, refused) = call(&nodes[1].api, "PATCH", &base, &alter).await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "{refused}");
        says(&message(&refused), "an alter");
        // A Delete job by filter.
        let job = json!({ "filter": { "eq": { "field": "year", "value": 2001 } } }).to_string();
        let jobs = format!("{base}/delete-jobs");
        let (status, refused) = call(&nodes[2].api, "POST", &jobs, &job).await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "{refused}");
        says(&message(&refused), "a Delete job by filter");
        // A change of `data_replicas`: a create of the same name with another count.
        let one = decl("replicated", 1, 1).to_string();
        let (status, refused) = call(&nodes[0].api, "POST", COLLECTIONS, &one).await;
        assert_eq!(status, StatusCode::CONFLICT, "{refused}");
        // A Move and a reset.
        let (id, shard, to) = (c.id, c.shards[0].shard_id, nodes[1].id());
        match nodes[0].coordinator.start_move(id, shard, to).await {
            Err(ApiError::MoveRefused(why)) => says(&why, "a Move"),
            other => panic!("{other:?}"),
        }
        match nodes[0].coordinator.reset_shard(id, shard, to, true).await {
            Err(ApiError::ResetRefused(why)) => says(&why, "a reset"),
            other => panic!("{other:?}"),
        }
        // A search's round on a Data Replica that is not the Primary Replica, asked directly,
        // and a Delete job's op on any.
        let p = led(&nodes, identity);
        let other = &nodes[(p + 1) % 3];
        let key = Some(blake3::hash(CLUSTER_KEY.as_bytes()));
        let transport = network.keyed(key).transport("test");
        let client = ShardClient::new(transport, &other.id().to_string());
        match client
            .fetch(vec![(identity, Vec::new())], vec![0], false)
            .await
        {
            Err(ApiError::NotPrimaryReplica { from, leader, .. }) => {
                assert_eq!((from, leader), (other.id(), Some(nodes[p].id())));
            }
            refused => panic!("{refused:?}"),
        }
        let jobs = ShardRequest::DeleteJobs {
            shard: identity,
            primary_term: 0,
        };
        match client.call(&jobs).await {
            Err(ApiError::InvalidRequest(why)) => assert!(why.contains("replicated"), "{why}"),
            refused => panic!("{refused:?}"),
        }
    });
}

#[test]
fn a_create_returns_once_each_shard_s_group_has_a_primary_replica_and_answers_503_when_none_has_in_time(
) {
    let network = InMemoryNetwork::new(0, Faults::default());
    let dirs: Vec<_> = (0..3).map(|_| tempfile::tempdir().unwrap()).collect();
    let nodes = cluster(&network, &dirs, Duration::from_secs(10));
    // No group message reaches any Node: no group elects.
    let unheard = |handler: Handler| -> Handler {
        Arc::new(move |request: Vec<u8>| match group_message(&request) {
            true => Box::pin(std::future::pending()),
            false => handler(request),
        })
    };
    let saved: Vec<Handler> = (nodes.iter())
        .map(|n| wrap(&network, n.id(), unheard))
        .collect();
    let body = decl("replicated", 2, 3).to_string();
    let (status, late) = runtime().block_on(call(&nodes[0].api, "POST", COLLECTIONS, &body));
    assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE, "{late}");
    assert_eq!(late["error"]["code"], "cluster_unavailable", "{late}");
    assert!(
        late.to_string().contains("no Primary Replica yet"),
        "{late}"
    );
    for (node, handler) in nodes.iter().zip(saved) {
        restore(&network, node.id(), handler);
    }
    // The same create again returns once each group elected, and the first write is answered.
    let (status, created) = runtime().block_on(call(&nodes[0].api, "POST", COLLECTIONS, &body));
    assert_eq!(status, StatusCode::CREATED, "{created}");
    runtime().block_on(async {
        let (status, written) = put(&nodes[2], "replicated", 1, "").await;
        assert_eq!(status, StatusCode::OK, "{written}");
    });
}

/// A filesystem on the real one whose syncs of the files and directories under a held directory
/// wait until it is released, as a disk that stalls.
#[derive(Default)]
struct HeldFs {
    held: Mutex<Option<PathBuf>>,
    released: Condvar,
    waited: AtomicU64,
}

impl HeldFs {
    fn hold(&self, dir: PathBuf) {
        *self.held.lock().unwrap() = Some(dir);
    }

    fn release(&self) {
        *self.held.lock().unwrap() = None;
        self.released.notify_all();
    }

    /// Waits while `path` is under the held directory.
    fn sync(&self, path: &Path) {
        let under = |held: &Option<PathBuf>| held.as_ref().is_some_and(|d| path.starts_with(d));
        let mut held = self.held.lock().unwrap();
        if under(&held) {
            self.waited.fetch_add(1, Ordering::SeqCst);
        }
        while under(&held) {
            held = self.released.wait(held).unwrap();
        }
    }
}

/// [`HeldFs`] as a filesystem.
struct Held(Arc<HeldFs>);

struct HeldFile {
    file: Box<dyn FsFile>,
    path: PathBuf,
    fs: Arc<HeldFs>,
}

impl Held {
    fn file(&self, path: &Path, file: Box<dyn FsFile>) -> Box<dyn FsFile> {
        let fs = Arc::clone(&self.0);
        let path = path.to_owned();
        Box::new(HeldFile { file, path, fs })
    }
}

impl Fs for Held {
    fn create(&self, path: &Path) -> Result<Box<dyn FsFile>, FsError> {
        Ok(self.file(path, RealFs.create(path)?))
    }
    fn open(&self, path: &Path) -> Result<Box<dyn FsFile>, FsError> {
        Ok(self.file(path, RealFs.open(path)?))
    }
    fn open_append(&self, path: &Path) -> Result<Box<dyn FsFile>, FsError> {
        Ok(self.file(path, RealFs.open_append(path)?))
    }
    fn rename(&self, from: &Path, to: &Path) -> Result<(), FsError> {
        RealFs.rename(from, to)
    }
    fn remove(&self, path: &Path) -> Result<(), FsError> {
        RealFs.remove(path)
    }
    fn list(&self, dir: &Path) -> Result<Vec<String>, FsError> {
        RealFs.list(dir)
    }
    fn create_dir_all(&self, path: &Path) -> Result<(), FsError> {
        RealFs.create_dir_all(path)
    }
    fn sync_dir(&self, dir: &Path) -> Result<(), FsError> {
        self.0.sync(dir);
        RealFs.sync_dir(dir)
    }
}

impl FsFile for HeldFile {
    fn len(&self) -> u64 {
        self.file.len()
    }
    fn append(&mut self, buf: &[u8]) -> Result<(), FsError> {
        self.file.append(buf)
    }
    fn read_at(&self, offset: u64, buf: &mut [u8]) -> Result<(), FsError> {
        self.file.read_at(offset, buf)
    }
    fn will_need(&self, offset: u64, len: u64) {
        self.file.will_need(offset, len)
    }
    fn set_len(&mut self, len: u64) -> Result<(), FsError> {
        self.file.set_len(len)
    }
    fn sync_data(&self) -> Result<(), FsError> {
        self.fs.sync(&self.path);
        self.file.sync_data()
    }
    fn sync_all(&self) -> Result<(), FsError> {
        self.fs.sync(&self.path);
        self.file.sync_all()
    }
}

#[test]
fn with_one_group_s_disk_held_a_node_still_applies_catalog_changes_and_serves_its_other_shards() {
    let network = InMemoryNetwork::new(0, Faults::default());
    let dirs: Vec<_> = (0..3).map(|_| tempfile::tempdir().unwrap()).collect();
    let configs: Vec<Config> = (dirs.iter())
        .map(|d| node_config(d.path(), Duration::from_secs(30)))
        .collect();
    let held = Arc::new(HeldFs::default());
    let fs = Arc::clone(&held);
    let nodes = cluster_on(&network, &configs, move |i| match i {
        0 => Arc::new(Held(Arc::clone(&fs))),
        _ => Arc::new(RealFs),
    });
    create(&nodes[1], &decl("held", 1, 3));
    create(&nodes[1], &decl("other", 1, 3));
    let held_c = same(&nodes).collection(1, "held").unwrap().clone();
    runtime().block_on(async {
        for c in ["held", "other"] {
            assert_eq!(put(&nodes[0], c, 0, "").await.0, StatusCode::OK);
        }
    });
    // Node 0's Replication WAL of Collection `held` stops syncing, and writes go on to it.
    let wal = (dirs[0].path().join("collections"))
        .join(held_c.id.to_string())
        .join(format!("shard-{}", held_c.shards[0].shard_id))
        .join("wal");
    assert!(wal.is_dir(), "{wal:?}");
    held.hold(wal);
    let writing = std::thread::spawn({
        let api = nodes[2].api.clone();
        move || {
            runtime().block_on(async {
                for i in 1..20 {
                    let path = path("held", &format!("pk-{i}"));
                    call(&api, "PUT", &path, &doc(i).to_string()).await;
                }
            })
        }
    });
    let start = Instant::now();
    while held.waited.load(Ordering::SeqCst) == 0 {
        assert!(start.elapsed() < Duration::from_secs(30), "no sync held");
        std::thread::sleep(Duration::from_millis(10));
    }
    // Node 0 applies a create made through another Node: the create returns once each Node
    // opened the Replicas placed on it.
    create(&nodes[1], &decl("third", 1, 3));
    // Through Node 0, the other Collections' writes and gets are answered.
    runtime().block_on(async {
        for c in ["other", "third"] {
            for i in 1..5 {
                let (status, written) = put(&nodes[0], c, i, "").await;
                assert_eq!(status, StatusCode::OK, "{written}");
                let (status, got) = get(&nodes[0], c, i).await;
                assert_eq!(status, StatusCode::OK, "{got}");
            }
        }
    });
    held.release();
    writing.join().unwrap();
}

/// The idle cost of Replication groups: the CPU the process spends, and the group messages each
/// Node receives, over 10 s with nothing written, for 3 Nodes in one process holding a Collection
/// of 0, 1 and 100 Shards of 3 Data Replicas each (one Replica of each Shard per Node), and, for
/// the cost of the Shards without their groups, one of 300 Shards of 1 (100 per Node). Default
/// maintenance and seal intervals.
#[test]
#[ignore = "a measurement, by hand: cargo test -p thoth-server --test replication idle -- --ignored --nocapture"]
fn idle_replication_groups_cost() {
    const OVER: Duration = Duration::from_secs(10);
    let cpu = || {
        // SAFETY: `getrusage` fills the `rusage` it is given, a plain struct of numbers.
        let mut usage: libc::rusage = unsafe { std::mem::zeroed() };
        assert_eq!(unsafe { libc::getrusage(libc::RUSAGE_SELF, &mut usage) }, 0);
        let secs = |t: libc::timeval| t.tv_sec as f64 + t.tv_usec as f64 / 1e6;
        secs(usage.ru_utime) + secs(usage.ru_stime)
    };
    for (shards, data_replicas) in [(0, 3), (1, 3), (100, 3), (300, 1)] {
        let network = InMemoryNetwork::new(0, Faults::default());
        let dirs: Vec<_> = (0..3).map(|_| tempfile::tempdir().unwrap()).collect();
        let configs: Vec<Config> = (dirs.iter())
            .map(|d| {
                let mut config = config(d.path());
                config.server.max_shards_per_collection = 300;
                config.server.cluster_key_file = d.path().join("cluster.key");
                std::fs::write(&config.server.cluster_key_file, CLUSTER_KEY).unwrap();
                config
            })
            .collect();
        let nodes = cluster_on(&network, &configs, |_| Arc::new(RealFs));
        if shards > 0 {
            create(&nodes[0], &decl("idle", shards, data_replicas));
        }
        let messages = Arc::new(AtomicU64::new(0));
        for node in &nodes {
            let counted = Arc::clone(&messages);
            wrap(&network, node.id(), move |handler| {
                Arc::new(move |request: Vec<u8>| {
                    if group_message(&request) {
                        counted.fetch_add(1, Ordering::Relaxed);
                    }
                    handler(request)
                })
            });
        }
        std::thread::sleep(Duration::from_secs(5));
        let (cpu_at, messages_at) = (cpu(), messages.load(Ordering::Relaxed));
        std::thread::sleep(OVER);
        let spent = (cpu() - cpu_at) / OVER.as_secs_f64();
        let sent = (messages.load(Ordering::Relaxed) - messages_at) as f64 / OVER.as_secs_f64();
        let running: usize = (nodes.iter())
            .map(|n| n.coordinator.groups().running_replicas().len())
            .sum();
        eprintln!(
            "{shards} Shards of {data_replicas} Data Replicas ({running} Replicas): {:.2}% of a core and {:.1} group messages/s per Node",
            spent * 100.0 / 3.0,
            sent / 3.0,
        );
        for node in nodes {
            stop(node);
        }
    }
}

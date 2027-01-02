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
use std::collections::{BTreeMap, BTreeSet};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Condvar, Mutex};
use std::time::{Duration, Instant};
use thoth_engine::fs::{FaultFs, Fs, FsError, FsFile, OpKind, RealFs};
use thoth_engine::log::ShardIdentity;
use thoth_engine::vector::kmeans::Rng;
use thoth_format::{Codebook, InlineVector};
use thoth_replication::group::GetError;
use thoth_server::catalog::{Catalog, CodebookVersion, Collection, CollectionState, Timing};
use thoth_server::config::Config;
use thoth_server::coordinator::{ApiError, Coordinator, Stop};
use thoth_server::log_budget::{LOG_BUDGET_BYTES, LOG_BYTES, SNAPSHOTS_GIVEN_UP};
use thoth_server::shard_ops::Clauses;
use thoth_server::shard_service::{ShardClient, ShardRequest, ShardResponse};
use thoth_server::transport::{Faults, Handler, InMemoryNetwork};
use tokio::sync::Semaphore;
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
/// field.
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

/// Makes `nodes[k]` the Primary Replica of Shard `identity`, by a hand-over if it is not.
fn hand_to(nodes: &[Node], k: usize, identity: ShardIdentity) {
    let p = led(nodes, identity);
    if p != k {
        let replica = replica_on(&nodes[p], identity);
        let to = nodes[k].id().as_u128();
        let handed = runtime().block_on(replica.hand_over(to, Duration::from_secs(10)));
        assert_eq!(handed, Ok(()));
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

/// The kind of a Shard's Replication group's message `request` carries, if it is one: `Append`,
/// `Vote`, `PreVote`, `TransferLeader`, `TakesRole`...
fn group_message(request: &[u8]) -> Option<String> {
    use ciborium::Value;
    let Ok(Value::Map(call)) = ciborium::from_reader::<Value, _>(request) else {
        return None;
    };
    let (Value::Text(name), Value::Map(fields)) = call.first()? else {
        return None;
    };
    let message = fields.iter().find(|(k, _)| k.as_text() == Some("message"));
    match (name.as_str(), message) {
        ("ShardGroup", Some((_, Value::Map(message)))) => {
            message.first()?.0.as_text().map(str::to_owned)
        }
        // A message without fields.
        ("ShardGroup", Some((_, Value::Text(message)))) => Some(message.clone()),
        _ => None,
    }
}

/// Whether `answer`, to a vote or a Pre-Vote, granted it.
fn granted(answer: &[u8]) -> Option<bool> {
    use ciborium::Value;
    fn find(v: &Value) -> Option<bool> {
        match v {
            Value::Map(m) => m.iter().find_map(|(k, v)| match (k.as_text(), v) {
                (Some("vote_granted"), Value::Bool(b)) => Some(*b),
                _ => find(v),
            }),
            Value::Array(a) => a.iter().find_map(find),
            _ => None,
        }
    }
    find(&ciborium::from_reader::<Value, _>(answer).ok()?)
}

/// A handler that counts in `counted` the group messages of kind `kind` it is sent, then
/// serves them with `handler`.
fn counting(kind: &'static str, counted: &Arc<AtomicU64>, handler: Handler) -> Handler {
    let counted = Arc::clone(counted);
    Arc::new(move |request: Vec<u8>| {
        if group_message(&request).as_deref() == Some(kind) {
            counted.fetch_add(1, Ordering::SeqCst);
        }
        handler(request)
    })
}

/// Waits until `done`, for at most `within`, a bound a loaded machine stays well inside.
fn until(within: Duration, what: &str, mut done: impl FnMut() -> bool) {
    let start = Instant::now();
    while !done() {
        assert!(start.elapsed() < within, "{what}");
        std::thread::sleep(Duration::from_millis(20));
    }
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

/// Waits until every Replica of Shard `identity` on `nodes` covers all any of them applied in its
/// Segments and Visibility generation: a search any of them answers then finds each write, where
/// before one that has not applied it, or not indexed it, may answer under a Confirmation of
/// before the write, within the Freshness bound (RS9).
fn indexed_everywhere(nodes: &[Node], identity: ShardIdentity) {
    until(Duration::from_secs(60), "not indexed everywhere", || {
        let shards = nodes.iter().map(|n| replica_on(n, identity).shard());
        let shards: Vec<_> = shards
            .map(|s| s.expect("a Data Replica holds its Shard"))
            .collect();
        let applied = shards.iter().map(|s| s.applied().map_or(0, |a| a.seq));
        let applied = applied.max().unwrap_or(0);
        shards.iter().all(|shard| {
            let view = shard.search_view();
            let m = view.manifest();
            m.segment_coverage()
                .min(m.derived_checkpoints.visibility_seq)
                >= applied
        })
    });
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
        let shard = replica.shard().expect("a Data Replica holds its Shard");
        shard.get(pk.as_bytes()).unwrap().is_some()
    };
    let start = Instant::now();
    while !(0..30).all(held) {
        assert!(start.elapsed() < Duration::from_secs(60), "not caught up");
        std::thread::sleep(Duration::from_millis(20));
    }
}

/// thoth-ng-5eyq.55: the Primary Replica's Node hung, as a process stopped whose sockets stay
/// open, on 4 Nodes holding 3 Data Replicas and a Search-only Replica of one Shard: the writes
/// and gets sent through each other Node while it hangs resume as after a kill, once a new
/// Primary Replica is elected (its lease, then an election timeout), not once the calls the hung
/// Node took are given up, which a request deadline of 60 s puts 27 s after each was sent.
#[test]
fn the_primary_replica_s_node_hung_writes_and_gets_through_the_others_resume_as_after_a_kill() {
    let network = InMemoryNetwork::new(0, Faults::default());
    let dirs: Vec<_> = (0..4).map(|_| tempfile::tempdir().unwrap()).collect();
    // Twice the default, so that a call held to its attempt's end stands far past a resume as
    // after a kill, slowed as a loaded machine slows it (thoth-ng-5eyq.65).
    let deadline = Duration::from_secs(60);
    let nodes = cluster(&network, &dirs, deadline);
    let mut body = decl("replicated", 1, 3);
    body["search_replicas"] = json!(4);
    create(&nodes[0], &body);
    let identity = same(&nodes)
        .collection(1, "replicated")
        .unwrap()
        .identity(0);
    runtime().block_on(async {
        for i in 0..8 {
            let (status, written) = put(&nodes[i as usize % 4], "replicated", i, "").await;
            assert_eq!(status, StatusCode::OK, "{written}");
        }
    });
    let p = led(&nodes, identity);
    let others: Vec<&Node> = (nodes.iter().enumerate())
        .filter(|(k, _)| *k != p)
        .map(|(_, n)| n)
        .collect();
    let hung = nodes[p].id().to_string();
    network.hang(&hung);
    let at = Instant::now();
    // Through each other Node, a write and a get every half second for 10 s.
    let ops = (0..20u64).flat_map(|k| {
        let others = &others;
        (0..others.len()).flat_map(move |o| {
            [true, false].map(|write| async move {
                tokio::time::sleep_until((at + Duration::from_millis(500 * k)).into()).await;
                let sent = at.elapsed();
                let (status, answer) = match write {
                    true => put(others[o], "replicated", 100 + k * 10 + o as u64, "").await,
                    false => get(others[o], "replicated", k % 8).await,
                };
                (sent, at.elapsed(), write, status, answer)
            })
        })
    });
    let answered = runtime().block_on(futures_util::future::join_all(ops));
    // Each answered once a new Primary Replica may be elected, the lease and the longest election
    // timeout, 4 heartbeats each, and 10 s more for a loaded machine, or 10 s after it was sent;
    // after a kill, 7.3 s, and under load seen up to 5.6 s after it was sent. Short of the half
    // of nine tenths of the deadline, 27 s, a call the hung Node took was held for.
    let heartbeat = thoth_server::config::ServerConfig::default().replication_heartbeat;
    let (elected, slack) = (heartbeat * 8, Duration::from_secs(10));
    assert!(elected + slack < deadline * 9 / 20);
    let late: Vec<_> = (answered.iter())
        .filter(|(sent, done, ..)| *done > (*sent + slack).max(elected + slack))
        .map(|(sent, done, write, ..)| {
            format!(
                "{} {sent:.2?} -> {done:.2?}",
                if *write { "write" } else { "get" }
            )
        })
        .collect();
    let done = || answered.iter().map(|a| a.1);
    let (first, last) = (done().min().unwrap(), done().max().unwrap());
    eprintln!("the Primary Replica's Node hung: the first answer after {first:?}, the last after {last:?}, the late: {late:?}");
    for (_, _, _, status, answer) in &answered {
        assert_eq!(*status, StatusCode::OK, "{answer}");
    }
    assert!(
        late.is_empty(),
        "held past a new Primary Replica's election: {late:?}"
    );
    // Resumed, the Node rejoins its group, and what it was sent while hung is answered or given up.
    network.resume(&hung);
    runtime().block_on(async {
        let read = || get(&nodes[p], "replicated", 100);
        let (status, got) = until_ok(Duration::from_secs(60), read).await;
        assert_eq!(
            (status, &got["fields"]),
            (StatusCode::OK, &doc(100)["fields"])
        );
    });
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
    // The Primary Replica's Node writes each write it is sent, and its answers are lost: the
    // routing Node asks again under the write's Op id until nine tenths of the deadline.
    let lost = Arc::new(AtomicU64::new(0));
    let counted = Arc::clone(&lost);
    let saved = wrap(&network, nodes[p].id(), move |handler| {
        Arc::new(move |request: Vec<u8>| {
            let lose = shard_op(&request).as_deref() == Some("Append");
            if lose {
                counted.fetch_add(1, Ordering::SeqCst);
            }
            let answer = handler(request);
            Box::pin(async move {
                let answer = answer.await;
                if lose {
                    std::future::pending::<()>().await;
                }
                answer
            })
        })
    });
    // The Leadership transfers that reach Node `a`.
    let transfers = Arc::new(AtomicU64::new(0));
    wrap(&network, nodes[a].id(), |h| {
        counting("TransferLeader", &transfers, h)
    });
    runtime().block_on(async {
        let (status, unanswered) = put(&nodes[a], "replicated", 1, "lost").await;
        assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE, "{unanswered}");
        assert!(lost.load(Ordering::SeqCst) >= 1, "its answer was lost");
        restore(&network, nodes[p].id(), saved);
        // A later write, then the group's Primary Replica handed to another Data Replica.
        let (status, later) = put(&nodes[a], "replicated", 2, "later").await;
        assert_eq!(status, StatusCode::OK, "{later}");
        let replica = replica_on(&nodes[p], identity);
        let handed = replica.hand_over(nodes[a].id().as_u128(), Duration::from_secs(10));
        assert_eq!(handed.await, Ok(()));
        // The hand-over crossed the Node transport, which openraft's default drops.
        let start = Instant::now();
        while primary_of(&nodes, identity) != Some(a) {
            assert!(start.elapsed() < Duration::from_secs(30), "not handed over");
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        assert!(
            transfers.load(Ordering::SeqCst) >= 1,
            "no transfer reached it"
        );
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
        // A search through it is answered only under a Confirmation within the Freshness bound,
        // by its own Replica, the only one it reaches (thoth-ng-5eyq.11; tests/freshness.rs).
        let query = json!({ "text": { "query": "replicated" }, "top_k": 5 }).to_string();
        let searched = format!("{COLLECTIONS}/replicated/search");
        let (status, found) = call(&nodes[p].api, "POST", &searched, &query).await;
        let bound = thoth_server::config::ServerConfig::default().search_freshness_bound;
        match status {
            StatusCode::OK => {
                let age = found["freshness"][0]["confirmation_age_ms"].as_u64();
                assert!(
                    age.is_some_and(|ms| ms <= bound.as_millis() as u64),
                    "{found}"
                );
            }
            status => assert!(retryable.contains(&status), "{status} {found}"),
        }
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
fn a_data_replica_that_hears_no_primary_replica_asks_by_pre_vote_through_the_node_transport_and_deposes_none(
) {
    let network = InMemoryNetwork::new(0, Faults::default());
    let dirs: Vec<_> = (0..3).map(|_| tempfile::tempdir().unwrap()).collect();
    let nodes = cluster(&network, &dirs, Duration::from_secs(30));
    create(&nodes[0], &decl("replicated", 1, 3));
    let identity = same(&nodes)
        .collection(1, "replicated")
        .unwrap()
        .identity(0);
    // A loaded machine may hold up the Primary Replica's heartbeats past another Data Replica's
    // election timeout, which then stands, rightly: that attempt shows nothing of Data Replica
    // `d`'s, and the scenario runs again.
    for attempt in 1..=5 {
        match pre_vote_attempt(&network, &nodes, identity) {
            Some(()) => return,
            None => eprintln!("attempt {attempt}: another Replica stood meanwhile; again"),
        }
    }
    panic!("another Replica stood in each of 5 attempts");
}

/// One attempt of the Pre-Vote test on Shard `identity`'s group, over its three `nodes`: `None`
/// when a Replica other than the one cut off from the Primary Replica stood meanwhile.
fn pre_vote_attempt(
    network: &InMemoryNetwork,
    nodes: &[Node],
    identity: ShardIdentity,
) -> Option<()> {
    let p = led(nodes, identity);
    let before = term_on(&nodes[p], identity);
    let (d, o) = ((p + 1) % 3, (p + 2) % 3);
    // Data Replica `d` follows the Primary Replica before it is cut off: one that never heard
    // it, as when its group started late, or heard it but not yet the entry of its Membership,
    // is not a Data Replica in its own Membership yet, so never stands.
    let in_its_membership = |n: &Node| {
        let state = replica_on(n, identity)
            .raft()
            .metrics()
            .borrow_watched()
            .state;
        state.is_follower()
    };
    until(
        Duration::from_secs(30),
        "Data Replica `d` does not follow",
        || {
            (term_on(&nodes[d], identity) == before && in_its_membership(&nodes[d]))
                || term_on(&nodes[p], identity) != before
        },
    );
    let counter = || Arc::new(AtomicU64::new(0));
    // The Pre-Votes that reach the Primary Replica and the other Data Replica, those they grant,
    // and the votes that reach them: while no other Replica stands, each is `d`'s. A Replica
    // that stands asks `d` too: `stood` counts what reaches `d`.
    let (asked, given, votes, stood) = (counter(), counter(), counter(), counter());
    let mut saved = Vec::new();
    for n in [p, o] {
        let (asked, given, votes) = (asked.clone(), given.clone(), votes.clone());
        let handler = wrap(network, nodes[n].id(), move |handler| {
            Arc::new(move |request: Vec<u8>| {
                let kind = group_message(&request);
                if kind.as_deref() == Some("Vote") {
                    votes.fetch_add(1, Ordering::SeqCst);
                }
                let pre_vote = kind.as_deref() == Some("PreVote");
                let (answer, asked, given) = (handler(request), asked.clone(), given.clone());
                Box::pin(async move {
                    let answer = answer.await;
                    if pre_vote {
                        asked.fetch_add(1, Ordering::SeqCst);
                        if granted(&answer) != Some(false) {
                            given.fetch_add(1, Ordering::SeqCst);
                        }
                    }
                    answer
                })
            })
        });
        saved.push((n, handler));
    }
    // Data Replica `d` hears nothing from the Primary Replica, which the others still hear:
    // past its election timeout it asks them first, and both refuse. Without Pre-Vote on the
    // Node transport it would raise its term and depose the Primary Replica once heard again.
    let counted = Arc::clone(&stood);
    let held = wrap(network, nodes[d].id(), move |handler| {
        Arc::new(
            move |request: Vec<u8>| match group_message(&request).as_deref() {
                Some("Append") => Box::pin(std::future::pending()),
                Some("PreVote" | "Vote") => {
                    counted.fetch_add(1, Ordering::SeqCst);
                    handler(request)
                }
                _ => handler(request),
            },
        )
    });
    let load = |c: &AtomicU64| c.load(Ordering::SeqCst);
    // Led on from before `d` was cut off: an election before that was not counted.
    let ran = term_on(&nodes[p], identity) == before;
    let mut outcome = Ok(());
    if ran {
        let start = Instant::now();
        while load(&asked) < 2 && load(&votes) == 0 && load(&stood) == 0 {
            if start.elapsed() > Duration::from_secs(60) {
                let seen: Vec<String> = [("p", p), ("d", d), ("o", o)]
                    .iter()
                    .map(|(role, n)| {
                        let r = replica_on(&nodes[*n], identity);
                        let m = r.raft().metrics().borrow_watched().clone();
                        format!(
                            "{role}: {:?} term {} led by {:?}, heard {:?}",
                            m.state, m.current_term, m.current_leader, m.last_leader_contact
                        )
                    })
                    .collect();
                let asked = load(&asked);
                panic!("no Pre-Vote asked, nor vote ({asked} asked): {seen:?}");
            }
            std::thread::sleep(Duration::from_millis(20));
        }
        outcome = match (load(&given), load(&votes)) {
            (0, 0) => Ok(()),
            (0, _) => Err("Data Replica `d` stood for election".to_owned()),
            (granted, _) => Err(format!("{granted} Pre-Votes were granted")),
        };
    }
    restore(network, nodes[d].id(), held);
    // It follows the Primary Replica again, at the same term, which leads on.
    if ran && outcome.is_ok() && load(&stood) == 0 {
        runtime().block_on(async {
            let write = || put(&nodes[d], "replicated", 1, "");
            let (status, written) = until_ok(Duration::from_secs(30), write).await;
            assert_eq!(status, StatusCode::OK, "{written}");
        });
        until(Duration::from_secs(30), "it does not follow", || {
            load(&stood) > 0 || term_on(&nodes[d], identity) == before
        });
        if term_on(&nodes[p], identity) != before {
            outcome = Err("the Primary Replica does not lead on".to_owned());
        }
    }
    for (n, handler) in saved {
        restore(network, nodes[n].id(), handler);
    }
    if !ran || load(&stood) > 0 {
        return None;
    }
    if let Err(why) = outcome {
        panic!("{why}");
    }
    Some(())
}

#[test]
fn what_a_replicated_collection_does_not_serve_is_refused_saying_so() {
    let network = InMemoryNetwork::new(0, Faults::default());
    let dirs: Vec<_> = (0..3).map(|_| tempfile::tempdir().unwrap()).collect();
    let nodes = cluster(&network, &dirs, Duration::from_secs(30));
    create(&nodes[0], &decl("replicated", 1, 3));
    let c = same(&nodes).collection(1, "replicated").unwrap().clone();
    let identity = c.identity(0);
    runtime().block_on(async {
        let base = format!("{COLLECTIONS}/replicated");
        // An alter is served (thoth-ng-5eyq.26.11), and so is a Delete job by filter (.26.12).
        let alter = json!({ "put_fields": { "author": {} } }).to_string();
        let (status, altered) = call(&nodes[1].api, "PATCH", &base, &alter).await;
        assert_eq!(status, StatusCode::OK, "{altered}");
        let job = json!({ "filter": { "eq": { "field": "year", "value": 2001 } } }).to_string();
        let jobs = format!("{base}/delete-jobs");
        let (status, job) = call(&nodes[2].api, "POST", &jobs, &job).await;
        assert_eq!(status, StatusCode::ACCEPTED, "{job}");
        // A change of `data_replicas`: a create of the same name with another count.
        let one = decl("replicated", 1, 1).to_string();
        let (status, refused) = call(&nodes[0].api, "POST", COLLECTIONS, &one).await;
        assert_eq!(status, StatusCode::CONFLICT, "{refused}");
        // A Move naming no source, which a replicated Shard's names (thoth-ng-5eyq.26.7).
        let (id, shard, to) = (c.id, c.shards[0].shard_id, nodes[1].id());
        match nodes[0].coordinator.start_move(id, shard, to).await {
            Err(ApiError::MoveRefused(why)) => assert!(why.contains("names its source"), "{why}"),
            other => panic!("{other:?}"),
        }
        // Its Replicas serve: nothing is lost (thoth-ng-5eyq.26.10).
        match nodes[0].coordinator.reset_shard(id, shard, to, true).await {
            Err(ApiError::ResetRefused(why)) => assert!(why.contains("holds it"), "{why}"),
            other => panic!("{other:?}"),
        }
        // A search's round on a Data Replica that is not the Primary Replica, asked directly, is
        // answered: any Replica serves searches (thoth-ng-5eyq.11). A Delete job's op is refused
        // there naming the Primary Replica, as a get is (thoth-ng-5eyq.26.12).
        let p = led(&nodes, identity);
        let other = &nodes[(p + 1) % 3];
        // Once its Replica heard from its Primary Replica: a create returns once a majority of the
        // Data Replicas elected, and one still opening, or that has yet to hear, refuses every op
        // as not the Primary Replica, naming none (thoth-ng-5eyq.59).
        let replica = replica_on(other, identity);
        until(Duration::from_secs(60), "no Primary Replica heard", || {
            let m = replica.raft().metrics();
            let led_by = m.borrow_watched().current_leader;
            led_by == Some(nodes[p].id().as_u128())
        });
        let key = Some(blake3::hash(CLUSTER_KEY.as_bytes()));
        let transport = network.keyed(key).transport("test");
        let client = ShardClient::new(transport, &other.id().to_string());
        let fetched = client.fetch(vec![(identity, Vec::new())], vec![0], false);
        let fetched = fetched.await;
        assert!(matches!(fetched.as_deref(), Ok([Ok(_)])), "{fetched:?}");
        let jobs = ShardRequest::DeleteJobs {
            shard: identity,
            primary_term: 0,
        };
        match client.call(&jobs).await {
            Err(ApiError::NotPrimaryReplica { leader, .. }) => {
                assert_eq!(leader, Some(nodes[p].id()))
            }
            refused => panic!("{refused:?}"),
        }
    });
}

/// `filter`, a Delete job of `collection`'s documents, through `node` under Op id `op`, until it
/// is accepted, as a client sends it again after a 503: its job id.
async fn submit_job(node: &Node, collection: &str, op: &str, filter: &Value) -> String {
    let path = format!("{COLLECTIONS}/{collection}/delete-jobs");
    let body = json!({ "filter": filter }).to_string();
    let start = Instant::now();
    loop {
        let (status, job) = call_with(&node.api, "POST", &path, &[("Op-Id", op)], &body).await;
        if status == StatusCode::ACCEPTED {
            assert_eq!(job["state"], "pending", "{job}");
            return job["job_id"].as_str().unwrap().to_owned();
        }
        assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE, "{job}");
        assert!(start.elapsed() < Duration::from_secs(60), "{job}");
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

/// Delete job `job` of `collection` as read through `node`, until answered 200.
async fn job_state(node: &Node, collection: &str, job: &str) -> Value {
    let path = format!("{COLLECTIONS}/{collection}/delete-jobs/{job}");
    let read = || call(&node.api, "GET", &path, "");
    let (status, job) = until_ok(Duration::from_secs(60), read).await;
    assert_eq!(status, StatusCode::OK, "{job}");
    job
}

/// Delete job `job` of `collection` once it is no longer pending, as read through `node`.
async fn job_finished(node: &Node, collection: &str, job: &str) -> Value {
    let start = Instant::now();
    loop {
        let state = job_state(node, collection, job).await;
        if state["state"] != "pending" {
            return state;
        }
        assert!(start.elapsed() < Duration::from_secs(120), "{state}");
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

/// The years below `year`: the filter of the Delete jobs below.
fn years_below(year: u64) -> Value {
    json!({ "range": { "field": "year", "lt": year } })
}

/// Waits until each of `nodes`' Replicas of each Shard of `c` holds Delete job `job` completed,
/// and returns the count each Shard's Replicas agree on.
fn completed_everywhere(nodes: &[Node], c: &Collection, job: &str) -> Vec<u64> {
    use thoth_engine::manifest::DeleteJobState;
    let id = u64::from_str_radix(job, 16).unwrap();
    let state = |n: &Node, at: usize| {
        let replica = replica_on(n, c.identity(at));
        let shard = replica.shard().expect("a Replica holds its Shard");
        let status = shard.pin().manifest().visibility.delete_job(id);
        status.filter(|s| s.state == DeleteJobState::Completed)
    };
    (0..c.shards.len())
        .map(|at| {
            until(Duration::from_secs(60), "not completed everywhere", || {
                nodes.iter().all(|n| state(n, at).is_some())
            });
            let counts: BTreeSet<Option<u64>> = nodes
                .iter()
                .map(|n| state(n, at).unwrap().resolved)
                .collect();
            assert_eq!(counts.len(), 1, "Shard {at}: {counts:?}");
            counts.into_iter().next().unwrap().unwrap()
        })
        .collect()
}

/// Whether each of `nodes`' Replicas of `c`'s Shards holds `pk-{i}`, by its own Engine.
fn held_everywhere(nodes: &[Node], c: &Collection, i: u64) -> Vec<bool> {
    let pk = format!("pk-{i}");
    let at = c.shard_of(pk.as_bytes());
    (nodes.iter())
        .map(|n| {
            let shard = replica_on(n, c.identity(at)).shard().unwrap();
            shard.get(pk.as_bytes()).unwrap().is_some()
        })
        .collect()
}

/// thoth-ng-5eyq.26.12: a Delete job on a replicated Collection, 2 Shards of 3 Data Replicas
/// and a Search-only Replica each on 4 Nodes, deletes on every Replica the same documents, those
/// matching and live at its cut: not one deleted by id before it, nor a Revision put after it;
/// each Shard's Replicas count it alike. Its state and the list read alike through every Node,
/// and a retry under its Op id names the same job and deletes nothing more.
#[test]
fn a_delete_job_on_a_replicated_collection_deletes_the_same_documents_on_every_replica() {
    let network = InMemoryNetwork::new(0, Faults::default());
    let dirs: Vec<_> = (0..4).map(|_| tempfile::tempdir().unwrap()).collect();
    let configs: Vec<Config> = (dirs.iter())
        .map(|d| {
            let mut config = node_config(d.path(), Duration::from_secs(30));
            // A few chunks each Shard; resolved from the payloads at once.
            config.engine.visibility.delete_chunk_keys = 4;
            config.engine.visibility.index_wait = Duration::ZERO;
            config
        })
        .collect();
    let nodes = cluster_on(&network, &configs, |_| Arc::new(RealFs));
    let mut body = decl("jobs", 2, 3);
    body["search_replicas"] = json!(4);
    create(&nodes[0], &body);
    let c = same(&nodes).collection(1, "jobs").unwrap().clone();
    let job = runtime().block_on(async {
        for i in 0..40 {
            let (status, written) = put(&nodes[i as usize % 4], "jobs", i, "").await;
            assert_eq!(status, StatusCode::OK, "{written}");
        }
        // Deleted before the job: not counted.
        let (status, _) = call(&nodes[1].api, "DELETE", &path("jobs", "pk-5"), "").await;
        assert_eq!(status, StatusCode::OK);
        let job = submit_job(&nodes[3], "jobs", "job-a", &years_below(2030)).await;
        assert_eq!(job, blake3::hash(b"job-a").to_hex()[..16]);
        // Put again after its cut: kept, its Revision of before deleted and counted.
        let (status, written) = put(&nodes[2], "jobs", 7, "").await;
        assert_eq!(status, StatusCode::OK, "{written}");
        let done = job_finished(&nodes[0], "jobs", &job).await;
        assert_eq!(
            (&done["state"], &done["resolved"]),
            (&json!("completed"), &json!(29))
        );
        job
    });
    let counts = completed_everywhere(&nodes, &c, &job);
    assert_eq!(counts.iter().sum::<u64>(), 29, "{counts:?}");
    for i in 0..40 {
        let kept = i == 7 || i >= 30;
        let held = held_everywhere(&nodes, &c, i);
        assert!(held.iter().all(|h| *h == kept), "pk-{i}: {held:?}");
    }
    runtime().block_on(async {
        for node in &nodes {
            let state = job_state(node, "jobs", &job).await;
            assert_eq!(
                (&state["state"], &state["resolved"]),
                (&json!("completed"), &json!(29))
            );
            let path = format!("{COLLECTIONS}/jobs/delete-jobs");
            let (status, list) = call(&node.api, "GET", &path, "").await;
            assert_eq!(status, StatusCode::OK, "{list}");
            let listed = list["jobs"].as_array().expect("a list");
            assert_eq!(listed.len(), 1, "{list}");
            assert_eq!(
                (&listed[0]["job_id"], &listed[0]["resolved"]),
                (&json!(job), &json!(29))
            );
            let (status, _) = get(node, "jobs", 8).await;
            assert_eq!(status, StatusCode::NOT_FOUND);
            let (status, got) = get(node, "jobs", 7).await;
            assert_eq!(
                (status, &got["fields"]),
                (StatusCode::OK, &doc(7)["fields"])
            );
        }
        // A retry names the same job and deletes nothing more: pk-7, put again, stays.
        assert_eq!(
            submit_job(&nodes[1], "jobs", "job-a", &years_below(2030)).await,
            job
        );
        let state = job_state(&nodes[2], "jobs", &job).await;
        assert_eq!(
            (&state["state"], &state["resolved"]),
            (&json!("completed"), &json!(29))
        );
        // The same Op id with another filter: a conflict, on whichever Shard it reaches first.
        let path = format!("{COLLECTIONS}/jobs/delete-jobs");
        let other = json!({ "filter": years_below(2010) }).to_string();
        let (status, conflict) =
            call_with(&nodes[0].api, "POST", &path, &[("Op-Id", "job-a")], &other).await;
        assert_eq!(status, StatusCode::CONFLICT, "{conflict}");
    });
    assert_eq!(completed_everywhere(&nodes, &c, &job), counts);
    assert!(held_everywhere(&nodes, &c, 7).iter().all(|h| *h));
}

/// The configuration of Nodes whose Delete jobs resolve one document a chunk, from the payloads
/// at once, so a job of a few hundred documents runs long enough to fail over under it.
fn one_key_chunks(dir: &Path) -> Config {
    let mut config = node_config(dir, Duration::from_secs(30));
    config.engine.visibility.delete_chunk_keys = 1;
    config.engine.visibility.index_wait = Duration::ZERO;
    config
}

/// thoth-ng-5eyq.26.12: the Primary Replica's Node killed in the middle of a Delete job, one
/// document a chunk, the Primary Replica the others elect resumes the job from the chunks the
/// group committed: it completes with each matching document counted once, the documents put
/// after its cut kept, and a retry under its Op id has no other effect. The Node restarted holds
/// the job completed alike.
#[test]
fn the_primary_replica_s_node_killed_in_the_middle_of_a_delete_job_the_next_resumes_it_once() {
    const MATCHES: u64 = 120;
    let network = InMemoryNetwork::new(0, Faults::default());
    let dirs: Vec<_> = (0..3).map(|_| tempfile::tempdir().unwrap()).collect();
    let configs: Vec<Config> = dirs.iter().map(|d| one_key_chunks(d.path())).collect();
    let mut nodes = cluster_on(&network, &configs, |_| Arc::new(RealFs));
    create(&nodes[0], &decl("jobs", 1, 3));
    let c = same(&nodes).collection(1, "jobs").unwrap().clone();
    let identity = c.identity(0);
    let p = led(&nodes, identity);
    let (job, before) = runtime().block_on(async {
        for i in 0..MATCHES + 20 {
            let (status, written) = put(&nodes[i as usize % 3], "jobs", i, "").await;
            assert_eq!(status, StatusCode::OK, "{written}");
        }
        let through = &nodes[(p + 1) % 3];
        let job = submit_job(through, "jobs", "job-f", &years_below(2000 + MATCHES)).await;
        // Put again after its cut: kept.
        let (status, written) = put(through, "jobs", 3, "").await;
        assert_eq!(status, StatusCode::OK, "{written}");
        // A few chunks in, the job well short of its end.
        loop {
            let state = job_state(&nodes[p], "jobs", &job).await;
            assert_eq!(state["state"], "pending", "{state}");
            if state["resolved"].as_u64().unwrap() >= 5 {
                return (job, state);
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    });
    // The Primary Replica's Node stops, as a process killed.
    assert_eq!(led(&nodes, identity), p, "handed over under the job");
    let killed = nodes.remove(p);
    network.stop(&killed.id().to_string());
    for node in &nodes {
        network.partition(&killed.id().to_string(), &node.id().to_string());
    }
    let stopped = std::thread::spawn(move || stop(killed));
    runtime().block_on(async {
        let done = job_finished(&nodes[0], "jobs", &job).await;
        let resolved = done["resolved"].as_u64().unwrap();
        assert_eq!(
            (&done["state"], resolved),
            (&json!("completed"), MATCHES),
            "{before}"
        );
        // A retry names the same job and deletes nothing more.
        let filter = years_below(2000 + MATCHES);
        assert_eq!(submit_job(&nodes[1], "jobs", "job-f", &filter).await, job);
        let state = job_state(&nodes[1], "jobs", &job).await;
        assert_eq!(state["resolved"], json!(MATCHES), "{state}");
    });
    stopped.join().unwrap();
    network.heal();
    assert_eq!(completed_everywhere(&nodes, &c, &job), [MATCHES]);
    let kept = |i: u64| i == 3 || i >= MATCHES;
    for i in 0..MATCHES + 20 {
        let held = held_everywhere(&nodes, &c, i);
        assert!(held.iter().all(|h| *h == kept(i)), "pk-{i}: {held:?}");
    }
    // Restarted, the Node catches up: the job completed alike, the same documents deleted.
    let restarted = up(Arc::new(RealFs), &configs[p], &network);
    nodes.push(restarted);
    assert_eq!(completed_everywhere(&nodes, &c, &job), [MATCHES]);
    until(Duration::from_secs(60), "not caught up", || {
        (0..MATCHES + 20).all(|i| held_everywhere(&nodes, &c, i).iter().all(|h| *h == kept(i)))
    });
}

/// thoth-ng-5eyq.26.12: a Delete job's state read through its Primary Replica right after the
/// role moves to another Replica, whose Visibility worker is held on its disk chunks behind the
/// last read, reads no lower than that read: the read waits for the worker to consume the job's
/// records the Replica applied, and past its wait is refused, naming that Replica to be asked
/// again (seen asked directly), until the disk is released. Read as the Replica's manifest
/// stood, now or at the end of its wait, it would read chunks back.
#[test]
fn a_delete_job_s_state_read_after_its_primary_replica_moves_reads_no_lower_than_before() {
    // Enough chunks to be read 15 on, few enough to finish within its bound under load.
    const MATCHES: u64 = 60;
    let network = InMemoryNetwork::new(0, Faults::default());
    let dirs: Vec<_> = (0..3).map(|_| tempfile::tempdir().unwrap()).collect();
    let configs: Vec<Config> = dirs.iter().map(|d| one_key_chunks(d.path())).collect();
    let disk = Arc::new(HeldFs::default());
    let fs = Arc::clone(&disk);
    let nodes = cluster_on(&network, &configs, move |i| match i {
        1 => Arc::new(Held(Arc::clone(&fs))),
        _ => Arc::new(RealFs),
    });
    let _released = Releases(Arc::clone(&disk));
    create(&nodes[0], &decl("jobs", 1, 3));
    let c = same(&nodes).collection(1, "jobs").unwrap().clone();
    let identity = c.identity(0);
    hand_to(&nodes, 0, identity);
    runtime().block_on(async {
        for i in 0..MATCHES {
            let (status, written) = put(&nodes[i as usize % 3], "jobs", i, "").await;
            assert_eq!(status, StatusCode::OK, "{written}");
        }
    });
    let filter = years_below(2000 + MATCHES);
    let job = runtime().block_on(submit_job(&nodes[0], "jobs", "job-m", &filter));
    let resolved = |state: &Value| match state["state"].as_str() {
        Some("completed") => u64::MAX,
        _ => state["resolved"].as_u64().unwrap(),
    };
    // Some chunks on, through Node 0, whose worker keeps up.
    let past = |from: u64| {
        runtime().block_on(async {
            loop {
                let state = job_state(&nodes[0], "jobs", &job).await;
                if resolved(&state) >= from {
                    return resolved(&state);
                }
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
    };
    let held = past(5);
    let visibility = (dirs[1].path().join("collections"))
        .join(c.id.to_string())
        .join("shard-1")
        .join("visibility");
    assert!(visibility.is_dir(), "{visibility:?}");
    disk.hold(visibility);
    until(Duration::from_secs(30), "Node 1's worker not held", || {
        !disk.waited.lock().unwrap().is_empty()
    });
    let before = past(held + 10);
    assert!(before < MATCHES, "the job ended before the role moved");
    hand_to(&nodes, 1, identity);
    // Asked directly, held: refused once its wait ends, naming itself to be asked again.
    runtime().block_on(async {
        let key = Some(blake3::hash(CLUSTER_KEY.as_bytes()));
        let transport = network.keyed(key).transport("test");
        let client = ShardClient::new(transport, &nodes[1].id().to_string());
        let read = ShardRequest::DeleteJobState {
            shard: identity,
            primary_term: 0,
            job_id: u64::from_str_radix(&job, 16).unwrap(),
        };
        let start = Instant::now();
        loop {
            match client.call(&read).await {
                Err(ApiError::NotPrimaryReplica { leader, .. })
                    if leader == Some(nodes[1].id()) =>
                {
                    break
                }
                Err(_) if start.elapsed() < Duration::from_secs(30) => {}
                answered => panic!("read {answered:?} with its Visibility held"),
            }
        }
    });
    disk.release();
    let after = resolved(&runtime().block_on(job_state(&nodes[1], "jobs", &job)));
    assert!(
        after >= before,
        "read lower after the role moved: {after} after {before}"
    );
    hand_to(&nodes, 0, identity);
    let done = runtime().block_on(job_finished(&nodes[2], "jobs", &job));
    assert_eq!(done["resolved"], json!(MATCHES), "{done}");
}

/// thoth-ng-5eyq.26.12: the role of Primary Replica handed in the middle of a Delete job to a
/// Data Replica whose Engine is held on its disk, its log holding chunks its Engine has not
/// applied: its resolver's session (`Replica::settle`) does not begin while held, and begins,
/// once released, from a Seq past every chunk the former Primary Replica applied, so it computes
/// the next chunk, not one its log already holds. The job then completes counting each match
/// once. Settled at once, from what its Engine had applied, it begins chunks back (a chunk
/// computed again is deduplicated by its name, so only the session shows it).
#[test]
fn a_new_primary_replica_s_job_session_begins_past_every_chunk_its_log_holds() {
    const MATCHES: u64 = 60;
    let network = InMemoryNetwork::new(0, Faults::default());
    let dirs: Vec<_> = (0..3).map(|_| tempfile::tempdir().unwrap()).collect();
    let configs: Vec<Config> = dirs.iter().map(|d| one_key_chunks(d.path())).collect();
    let disk = Arc::new(HeldFs::default());
    let fs = Arc::clone(&disk);
    let nodes = cluster_on(&network, &configs, move |i| match i {
        2 => Arc::new(Held(Arc::clone(&fs))),
        _ => Arc::new(RealFs),
    });
    let _released = Releases(Arc::clone(&disk));
    create(&nodes[0], &decl("jobs", 1, 3));
    let c = same(&nodes).collection(1, "jobs").unwrap().clone();
    let identity = c.identity(0);
    hand_to(&nodes, 0, identity);
    runtime().block_on(async {
        for i in 0..MATCHES {
            let (status, written) = put(&nodes[i as usize % 3], "jobs", i, "").await;
            assert_eq!(status, StatusCode::OK, "{written}");
        }
    });
    let filter = years_below(2000 + MATCHES);
    let job = runtime().block_on(submit_job(&nodes[0], "jobs", "job-s", &filter));
    let resolved = |state: &Value| match state["state"].as_str() {
        Some("completed") => u64::MAX,
        _ => state["resolved"].as_u64().unwrap(),
    };
    let past = |from: u64| {
        runtime().block_on(async {
            loop {
                let state = job_state(&nodes[0], "jobs", &job).await;
                if resolved(&state) >= from {
                    return resolved(&state);
                }
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
    };
    let held = past(5);
    // Node 2's Canonical log stops syncing: its Engine applies nothing more.
    let docs = (dirs[2].path().join("collections"))
        .join(c.id.to_string())
        .join("shard-1")
        .join("docs");
    assert!(docs.is_dir(), "{docs:?}");
    disk.hold(docs);
    until(Duration::from_secs(30), "Node 2's Engine held", || {
        !disk.waited.lock().unwrap().is_empty()
    });
    assert!(
        past(held + 10) < MATCHES,
        "the job ended before the role moved"
    );
    hand_to(&nodes, 2, identity);
    // Every chunk the former Primary Replica applied, its new one's log holds.
    let applied = |n: usize| {
        (replica_on(&nodes[n], identity).shard()).map_or(0, |s| s.applied().map_or(0, |a| a.seq))
    };
    let chunks = applied(0);
    let replica = replica_on(&nodes[2], identity);
    assert!(
        applied(2) < chunks,
        "Node 2's Engine applied {} of {chunks}",
        applied(2)
    );
    let settled = runtime().block_on(replica.settle(Duration::from_secs(2)));
    assert!(
        matches!(settled, Err(GetError::Behind)),
        "settled {settled:?} with its Engine held, {} of {chunks} applied",
        applied(2)
    );
    disk.release();
    let start = Instant::now();
    let from = loop {
        match runtime().block_on(replica.settle(Duration::from_secs(2))) {
            Ok((_, from)) => break from,
            Err(e) => assert!(start.elapsed() < Duration::from_secs(30), "{e:?}"),
        }
    };
    assert!(
        from >= chunks,
        "a session from {from}, chunks applied through {chunks}"
    );
    let done = runtime().block_on(job_finished(&nodes[0], "jobs", &job));
    assert_eq!(done["resolved"], json!(MATCHES), "{done}");
    assert_eq!(completed_everywhere(&nodes, &c, &job), [MATCHES]);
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
            Some(_) => Box::pin(std::future::pending()),
            None => handler(request),
        })
    };
    let saved: Vec<Handler> = (nodes.iter())
        .map(|n| wrap(&network, n.id(), unheard))
        .collect();
    let body = decl("replicated", 2, 3);
    // Answered 503, naming the groups with no Primary Replica once every Replica is open. A
    // loaded machine may spend the deadline on opening them, which the 503 names instead: sent
    // again, as a client does, the create waits again from the step it reached.
    let (start, sent) = (Instant::now(), body.to_string());
    loop {
        let (status, late) = runtime().block_on(call(&nodes[0].api, "POST", COLLECTIONS, &sent));
        assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE, "{late}");
        assert_eq!(late["error"]["code"], "cluster_unavailable", "{late}");
        let message = late["error"]["message"].as_str().unwrap();
        if message.contains("no Primary Replica yet") {
            break;
        }
        assert!(message.contains("are not open yet"), "{late}");
        assert!(start.elapsed() < Duration::from_secs(120), "{late}");
    }
    for (node, handler) in nodes.iter().zip(saved) {
        restore(&network, node.id(), handler);
    }
    // The same create again returns once each group elected, and the first write is answered.
    create(&nodes[0], &body);
    let c = same(&nodes).collection(1, "replicated").unwrap().clone();
    for at in 0..c.shards.len() {
        let led = primary_of(&nodes, c.identity(at));
        assert!(led.is_some(), "Shard {} has no Primary Replica", at + 1);
    }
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
    /// The files and directories whose syncs waited.
    waited: Mutex<Vec<PathBuf>>,
    /// The directory under which every sync fails, as a disk that fails.
    failing: Mutex<Option<PathBuf>>,
    /// The directory under which every sync takes this long, as a loaded disk.
    slow: Mutex<Option<(PathBuf, Duration)>>,
    /// The Op id whose Batch panics as it is appended to a Canonical log, as an Engine bug
    /// applying it would: in its writer, past the Replica's state machine.
    panicking: Mutex<Option<Vec<u8>>>,
}

/// Releases its disk once dropped: declared after the Nodes, a test that fails while it holds
/// the disk ends instead of waiting on the held syncs as its Nodes stop.
struct Releases(Arc<HeldFs>);

impl Drop for Releases {
    fn drop(&mut self) {
        self.0.release();
    }
}

impl HeldFs {
    fn hold(&self, dir: PathBuf) {
        *self.held.lock().unwrap() = Some(dir);
    }

    fn release(&self) {
        *self.held.lock().unwrap() = None;
        self.released.notify_all();
    }

    fn fail(&self, dir: PathBuf) {
        *self.failing.lock().unwrap() = Some(dir);
    }

    fn slow(&self, dir: &Path, by: Duration) {
        *self.slow.lock().unwrap() = Some((dir.to_owned(), by));
    }

    fn panic_appending(&self, op_id: &[u8]) {
        *self.panicking.lock().unwrap() = Some(op_id.to_vec());
    }

    /// Waits while `path` is under the held directory, and its time under the slow one; fails
    /// under the failing one.
    fn sync(&self, path: &Path) -> Result<(), FsError> {
        let under = |held: &Option<PathBuf>| held.as_ref().is_some_and(|d| path.starts_with(d));
        if under(&self.failing.lock().unwrap()) {
            return Err(FsError::Io(std::io::Error::other("the disk failed")));
        }
        let slow = self.slow.lock().unwrap().clone();
        if let Some((_, by)) = slow.filter(|(dir, _)| path.starts_with(dir)) {
            std::thread::sleep(by);
        }
        let mut held = self.held.lock().unwrap();
        if under(&held) {
            self.waited.lock().unwrap().push(path.to_owned());
        }
        while under(&held) {
            held = self.released.wait(held).unwrap();
        }
        Ok(())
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
        self.0.sync(dir)?;
        RealFs.sync_dir(dir)
    }
}

impl FsFile for HeldFile {
    fn len(&self) -> u64 {
        self.file.len()
    }
    fn append(&mut self, buf: &[u8]) -> Result<(), FsError> {
        // A Canonical log, the active one or the next, never the Replication WAL.
        let log =
            (self.path.file_name()).is_some_and(|n| n.to_string_lossy().starts_with("active.log"));
        let panicking = self.fs.panicking.lock().unwrap().clone();
        if let Some(op_id) = panicking.filter(|o| log && buf.windows(o.len()).any(|w| w == o)) {
            panic!("injected: appending the Batch of Op id {op_id:?} to a Canonical log");
        }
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
        self.fs.sync(&self.path)?;
        self.file.sync_data()
    }
    fn sync_all(&self) -> Result<(), FsError> {
        self.fs.sync(&self.path)?;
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
    // Node 0 holds the Primary Replica of Collection `held`.
    let identity = held_c.identity(0);
    hand_to(&nodes, 0, identity);
    // Its disk there stops syncing: its Replication WAL's files and its Engine's, and writes
    // go on to it.
    let shard = (dirs[0].path().join("collections"))
        .join(held_c.id.to_string())
        .join(format!("shard-{}", held_c.shards[0].shard_id));
    assert!(shard.join("wal").is_dir(), "{shard:?}");
    held.hold(shard.clone());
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
    let wal = shard.join("wal");
    until(Duration::from_secs(60), "no sync held", || {
        let waited = held.waited.lock().unwrap();
        let (wal, engine): (Vec<&PathBuf>, _) = waited.iter().partition(|p| p.starts_with(&wal));
        !wal.is_empty() && !engine.is_empty()
    });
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

/// thoth-ng-5eyq.52: a planned stop stops its Node's Replicas together, so with slow storage it
/// takes as long as the slowest Replica's stop, not their sum. Each of the Node's four Replicas
/// has its Shard held a second past the start of its stop, as a state machine waiting on its
/// disk holds it: the Node closes about a second after its first Replica began to stop, where one
/// Replica after another took four. Fails with the Replicas stopped in turn.
#[test]
fn a_planned_stop_stops_its_node_s_replicas_together_so_slow_storage_costs_the_slowest_not_their_sum(
) {
    const HELD: Duration = Duration::from_secs(1);
    let network = InMemoryNetwork::new(0, Faults::default());
    let dirs: Vec<_> = (0..3).map(|_| tempfile::tempdir().unwrap()).collect();
    let nodes = cluster(&network, &dirs, Duration::from_secs(30));
    create(&nodes[0], &decl("slow", 4, 3));
    let coordinator = Arc::clone(&nodes[2].coordinator);
    let mut held = Vec::new();
    until(Duration::from_secs(60), "four Replicas running", || {
        held = (coordinator.groups().running_replicas().into_iter())
            .filter_map(|(identity, r)| Some((identity, r.shard()?)))
            .collect();
        held.len() == 4
    });
    // Each Shard let go of HELD after its Replica's stop began, which takes it out of those
    // running: when the first one began.
    let watched = Arc::clone(&coordinator);
    let watcher = std::thread::spawn(move || {
        let (mut first, mut letting) = (None, Vec::new());
        while !held.is_empty() || !letting.is_empty() {
            let running: Vec<ShardIdentity> = (watched.groups().running_replicas())
                .into_iter()
                .map(|(identity, _)| identity)
                .collect();
            let (stopping, still): (Vec<_>, Vec<_>) =
                held.into_iter().partition(|(i, _)| !running.contains(i));
            held = still;
            for (_, shard) in stopping {
                first.get_or_insert_with(Instant::now);
                letting.push((Instant::now() + HELD, shard));
            }
            letting.retain(|(until, _)| Instant::now() < *until);
            std::thread::sleep(Duration::from_millis(5));
        }
        first
    });
    coordinator.stop(Stop::Terminated);
    coordinator.close();
    let closed = Instant::now();
    let first = watcher.join().unwrap().expect("its Replicas stopped");
    let took = closed - first;
    assert!(took >= HELD, "{took:?}: a Shard let go before it was");
    assert!(
        took < HELD * 2,
        "{took:?}: its Replicas stopped one after another"
    );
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
                    if group_message(&request).is_some() {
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

/// Its Nodes with Node `n` as the one holding no copy of a Collection of one Shard of 3 Data
/// Replicas, created on 4 Nodes whose request deadline is `deadline`; the Shard's identity and
/// Data Replicas.
fn outside(
    network: &Arc<InMemoryNetwork>,
    dirs: &[tempfile::TempDir],
    deadline: Duration,
) -> (Vec<Node>, usize, ShardIdentity, BTreeSet<Uuid>) {
    let nodes = cluster(network, dirs, deadline);
    create(&nodes[0], &decl("replicated", 1, 3));
    let catalog = same(&nodes);
    let c = catalog.collection(1, "replicated").unwrap();
    let replicas = c.shards[0].data_replicas.clone();
    let n = (nodes.iter())
        .position(|n| !replicas.contains(&n.id()))
        .unwrap();
    (nodes, n, c.identity(0), replicas)
}

#[test]
fn a_node_moves_on_from_a_data_replica_that_takes_its_ops_and_never_answers() {
    let network = InMemoryNetwork::new(0, Faults::default());
    let dirs: Vec<_> = (0..4).map(|_| tempfile::tempdir().unwrap()).collect();
    let deadline = Duration::from_secs(10);
    let (nodes, n, identity, replicas) = outside(&network, &dirs, deadline);
    // Node `n` routes the Shard's ops to its Primary Replica.
    runtime().block_on(async {
        assert_eq!(put(&nodes[n], "replicated", 0, "").await.0, StatusCode::OK);
    });
    let p = led(&nodes, identity);
    let others: Vec<usize> = (0..4)
        .filter(|i| *i != p && replicas.contains(&nodes[*i].id()))
        .collect();
    // It is cut off from the other Data Replicas, which elect another, and takes Node `n`'s
    // shard ops without ever answering them.
    for o in &others {
        network.partition(&nodes[p].id().to_string(), &nodes[*o].id().to_string());
    }
    wrap(&network, nodes[p].id(), |handler| {
        Arc::new(move |request: Vec<u8>| match shard_op(&request) {
            Some(_) => Box::pin(std::future::pending()),
            None => handler(request),
        })
    });
    until(Duration::from_secs(60), "no other Primary Replica", || {
        let leads = |i: &usize| term_on(&nodes[*i], identity).1 == Some(nodes[*i].id());
        others.iter().any(leads)
    });
    runtime().block_on(async {
        // Asked for half the time left, then the next Data Replica: answered in the deadline.
        let start = Instant::now();
        let (status, written) = put(&nodes[n], "replicated", 1, "after").await;
        assert_eq!(status, StatusCode::OK, "{written}");
        assert!(start.elapsed() < deadline, "{:?}", start.elapsed());
        // The route moved on: the next op is not held.
        let start = Instant::now();
        let (status, got) = get(&nodes[n], "replicated", 1).await;
        assert_eq!(status, StatusCode::OK, "{got}");
        assert!(
            start.elapsed() < Duration::from_secs(2),
            "{:?}",
            start.elapsed()
        );
    });
}

#[test]
fn a_node_moves_on_from_a_data_replica_whose_catalog_lags() {
    let network = InMemoryNetwork::new(0, Faults::default());
    let dirs: Vec<_> = (0..4).map(|_| tempfile::tempdir().unwrap()).collect();
    let (nodes, n, identity, replicas) = outside(&network, &dirs, Duration::from_secs(10));
    // Node `n` sends its first op to the lowest Data Replica, which is not the Primary Replica.
    let lowest = (nodes.iter())
        .position(|node| Some(&node.id()) == replicas.first())
        .unwrap();
    let p = led(&nodes, identity);
    if p == lowest {
        let to = (0..4)
            .find(|i| *i != p && replicas.contains(&nodes[*i].id()))
            .unwrap();
        hand_to(&nodes, to, identity);
    }
    // It answers every shard op as a Node whose Catalog does not place the Shard yet.
    let mut lagging = Vec::new();
    let refused = Err::<ShardResponse, ApiError>(ApiError::Misrouted(0));
    ciborium::into_writer(&refused, &mut lagging).unwrap();
    wrap(&network, nodes[lowest].id(), move |handler| {
        Arc::new(move |request: Vec<u8>| match shard_op(&request) {
            Some(_) => Box::pin(std::future::ready(lagging.clone())),
            None => handler(request),
        })
    });
    runtime().block_on(async {
        let (status, written) = put(&nodes[n], "replicated", 1, "").await;
        assert_eq!(status, StatusCode::OK, "{written}");
        let (status, got) = get(&nodes[n], "replicated", 1).await;
        assert_eq!(status, StatusCode::OK, "{got}");
    });
}

/// A filesystem on the real one on which no Replication WAL opens, its directory never made,
/// until `made`.
#[derive(Default)]
struct NoWal {
    refused: AtomicU64,
    made: AtomicBool,
}

impl Fs for NoWal {
    fn create(&self, path: &Path) -> Result<Box<dyn FsFile>, FsError> {
        RealFs.create(path)
    }
    fn open(&self, path: &Path) -> Result<Box<dyn FsFile>, FsError> {
        RealFs.open(path)
    }
    fn open_append(&self, path: &Path) -> Result<Box<dyn FsFile>, FsError> {
        RealFs.open_append(path)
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
        if path.file_name().is_some_and(|n| n == "wal") && !self.made.load(Ordering::SeqCst) {
            self.refused.fetch_add(1, Ordering::SeqCst);
            return Err(FsError::Io(std::io::Error::other(
                "no Replication WAL here",
            )));
        }
        RealFs.create_dir_all(path)
    }
    fn sync_dir(&self, dir: &Path) -> Result<(), FsError> {
        RealFs.sync_dir(dir)
    }
}

/// Node `node`'s `/readyz`: its status and body.
fn readyz(node: &Node) -> (StatusCode, Value) {
    let started = thoth_server::admin::Started::default();
    let _ = started.set(Arc::clone(&node.coordinator));
    let telemetry = thoth_engine::telemetry::Telemetry::new();
    let admin = thoth_server::admin::router(started, telemetry);
    runtime().block_on(call(&admin, "GET", "/readyz", ""))
}

/// What `GET /readyz` answers on `node` once it is ready, waited for only while it has its
/// Replication groups' timing still to decide with the Catalog, as one just started has on a
/// loaded host.
fn ready_once_timed(node: &Node) -> Value {
    let started = Instant::now();
    loop {
        let (status, ready) = readyz(node);
        if status == StatusCode::OK {
            return ready;
        }
        let deciding = ready["waiting"] == json!(["the Replication groups' timing"])
            && ready["not_open"] == json!([]);
        let late = started.elapsed() > Duration::from_secs(60);
        assert!(deciding && !late, "{status}: {ready}");
        std::thread::sleep(Duration::from_millis(50));
    }
}

/// The Shard's Primary Replica's Node, of three holding a Collection of one Shard written
/// `writes` times, is stopped, `damage` done to its Replication WAL directory, and restarted
/// on `fs`, each Node configured by `configure`: its Replica does not start, saying one of
/// `causes`, a failure of its disk, not its state lost ([`rebuilt_at_its_restart`]). The Node
/// lists the Shard not open, is not ready and refuses calls; it neither
/// stands for election nor initializes a group, though it initialized this one; the two others
/// go on serving. The two others, the one restarted, its index among them and directories,
/// and the Collection.
fn refused_at_its_restart(
    writes: u64,
    damage: fn(&Path),
    (fs, configure): (Arc<dyn Fs>, fn(&mut Config)),
    causes: &[&str],
) -> Refused {
    let network = InMemoryNetwork::new(0, Faults::default());
    let dirs: Vec<_> = (0..3).map(|_| tempfile::tempdir().unwrap()).collect();
    let deadline = Duration::from_secs(30);
    let configs: Vec<Config> = (dirs.iter())
        .map(|d| {
            let mut config = node_config(d.path(), deadline);
            configure(&mut config);
            config
        })
        .collect();
    let mut nodes = cluster_on(&network, &configs, |_| Arc::new(RealFs));
    create(&nodes[0], &decl("replicated", 1, 3));
    let c = same(&nodes).collection(1, "replicated").unwrap().clone();
    // With no write, the Data Replica that initialized the group.
    let k = led(&nodes, c.identity(0));
    runtime().block_on(async {
        for i in 0..writes {
            assert_eq!(put(&nodes[k], "replicated", i, "").await.0, StatusCode::OK);
        }
    });
    let down = nodes.remove(k);
    network.stop(&down.id().to_string());
    stop(down);
    // The two others elect, and serve.
    runtime().block_on(async {
        let put = || put(&nodes[0], "replicated", 100, "");
        assert_eq!(
            until_ok(Duration::from_secs(60), put).await.0,
            StatusCode::OK
        );
    });
    let wal = (dirs[k].path().join("collections"))
        .join(c.id.to_string())
        .join("shard-1")
        .join("wal");
    damage(&wal);
    // From now on, any vote or Pre-Vote is the restarted Node's.
    let votes = Arc::new(AtomicU64::new(0));
    for node in &nodes {
        let counted = Arc::clone(&votes);
        wrap(&network, node.id(), move |handler| {
            Arc::new(move |request: Vec<u8>| {
                if matches!(group_message(&request).as_deref(), Some("Vote" | "PreVote")) {
                    counted.fetch_add(1, Ordering::SeqCst);
                }
                handler(request)
            })
        });
    }
    let back = up(fs, &configs[k], &network);
    until(Duration::from_secs(60), "the Shard is not listed", || {
        !back.coordinator.not_open().is_empty()
    });
    let listed = back.coordinator.not_open();
    assert_eq!(
        (listed.len(), listed[0].collection_id),
        (1, c.id),
        "{listed:?}"
    );
    assert_eq!(listed[0].collection, "replicated");
    let cause = &listed[0].cause;
    assert!(causes.iter().any(|c| cause.contains(c)), "{listed:?}");
    let (status, ready) = readyz(&back);
    assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE, "{ready}");
    assert_eq!(ready["ready"], json!(false), "{ready}");
    // Longer than an election timeout.
    std::thread::sleep(Duration::from_secs(5));
    assert!(back.coordinator.groups().running_replicas().is_empty());
    assert_eq!(votes.load(Ordering::SeqCst), 0);
    runtime().block_on(async {
        for i in 0..5 {
            let node = &nodes[i as usize % 2];
            let (status, written) = put(node, "replicated", i, "").await;
            assert_eq!(status, StatusCode::OK, "{written}");
            let (status, got) = get(&nodes[1 - i as usize % 2], "replicated", i).await;
            assert_eq!(status, StatusCode::OK, "{got}");
        }
        let (status, refused) = put(&back, "replicated", 9, "").await;
        assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE, "{refused}");
    });
    Refused {
        nodes,
        back,
        k,
        dirs,
        c,
    }
}

/// What [`refused_at_its_restart`] leaves: the two Nodes up, `back` restarted, `dirs[k]` its
/// directory, and the Collection whose Replica did not start on it.
struct Refused {
    nodes: Vec<Node>,
    back: Node,
    k: usize,
    dirs: Vec<tempfile::TempDir>,
    c: Collection,
}

/// Node `node` of `network` refuses each Replication group message sent to it whose kind
/// `refused` picks; returns the handler it served with before, to serve with again
/// ([`restore`]).
fn refusing(network: &InMemoryNetwork, node: Uuid, refused: fn(&str) -> bool) -> Handler {
    wrap(network, node, |handler| {
        Arc::new(move |request: Vec<u8>| {
            if !group_message(&request).is_some_and(|m| refused(&m)) {
                return handler(request);
            }
            let mut refused = Vec::new();
            let answer = Err::<(), String>("cut off by the test".into());
            ciborium::into_writer(&answer, &mut refused).unwrap();
            Box::pin(async move { refused })
        })
    })
}

/// The Data Replicas and the Search-only Replicas of the committed Membership of the group of
/// Shard `identity`, as `node`'s Replica holds it.
fn membership_on(node: &Node, identity: ShardIdentity) -> (BTreeSet<Uuid>, BTreeSet<Uuid>) {
    let replica = replica_on(node, identity);
    let m = replica.raft().metrics().borrow_watched().clone();
    let held = m.committed_membership_config.membership();
    let data = held.voter_ids().map(Uuid::from_u128).collect();
    let others = held.non_write_voter_ids().map(Uuid::from_u128).collect();
    (data, others)
}

/// The Shard's Primary Replica's Node, of three holding a Collection of one Shard written
/// `writes` times, is stopped, `damage` done to its Replication WAL directory, and restarted
/// on `fs`, each Node configured by `configure` and keeping little of its Replication WAL: its
/// Replica's state is lost, saying one of `causes` (thoth-ng-5eyq.26.8). Its Node is ready all
/// along, naming the Shard among those it rebuilds. The group's Primary Replica takes the
/// Replica out of the Membership first, the two others committing every write meanwhile; once
/// its Node reclaimed what was left of it, it is placed again, empty, and added back as a new
/// member, its group messages refused: held so, it has cast no vote and initialized no group,
/// though it initialized this one. Let through, it is sent a Shard snapshot, serves Replica
/// generation 1 or later and is a Data Replica again, the Collection never dropped and no Node
/// restarted by hand; it holds every write as the others do, its Node serves the Collection, and
/// names the Shard among those it rebuilds no more. With `restart`, the Data Replicas refuse to
/// confirm the Membership until its Node, out of the Placement and its state not reclaimed, is
/// restarted: it opens nothing of the Shard and is not placed meanwhile, then resumes the
/// rebuild. The three Nodes and the Collection.
fn rebuilt_at_its_restart(
    writes: u64,
    damage: fn(&Path),
    (fs, configure): (Arc<dyn Fs>, fn(&mut Config)),
    causes: &[&str],
    restart: bool,
) -> (Vec<Node>, Collection) {
    let network = InMemoryNetwork::new(0, Faults::default());
    let dirs: Vec<_> = (0..3).map(|_| tempfile::tempdir().unwrap()).collect();
    let deadline = Duration::from_secs(30);
    let configs = retaining(dirs.iter().map(|d| {
        let mut config = node_config(d.path(), deadline);
        configure(&mut config);
        config
    }));
    let mut nodes = cluster_on(&network, &configs, |_| Arc::new(RealFs));
    create(&nodes[0], &decl("replicated", 1, 3));
    let c = same(&nodes).collection(1, "replicated").unwrap().clone();
    let identity = c.identity(0);
    // With no write, the Data Replica that initialized the group.
    let k = led(&nodes, identity);
    let write = |node: &Node, i: u64| {
        runtime().block_on(async {
            let put = || put(node, "replicated", i, "");
            let (status, written) = until_ok(Duration::from_secs(60), put).await;
            assert_eq!(status, StatusCode::OK, "{written}");
        })
    };
    for i in 0..writes {
        write(&nodes[k], i);
    }
    let down = nodes.remove(k);
    let lost = down.id();
    network.stop(&lost.to_string());
    stop(down);
    // The two others elect, and serve.
    write(&nodes[0], 100);
    let wal = (dirs[k].path().join("collections"))
        .join(c.id.to_string())
        .join("shard-1")
        .join("wal");
    damage(&wal);
    // From now on, any vote or Pre-Vote is the restarted Node's.
    let votes = Arc::new(AtomicU64::new(0));
    for node in &nodes {
        wrap(&network, node.id(), |handler| {
            let counted = counting("Vote", &votes, handler);
            counting("PreVote", &votes, counted)
        });
    }
    // Its reclaim held: no Primary Replica confirms the Membership to its Node.
    let unconfirmed: Vec<(Uuid, Handler)> = (nodes.iter().filter(|_| restart))
        .map(|n| (n.id(), refusing(&network, n.id(), |m| m == "Membership")))
        .collect();
    let mut back = up(Arc::clone(&fs), &configs[k], &network);
    let mut cut = refusing(&network, lost, |_| true);
    let others: BTreeSet<Uuid> = nodes.iter().map(Node::id).collect();
    until(Duration::from_secs(120), "out of the Membership", || {
        membership_on(&nodes[0], identity).0 == others
    });
    let ready = ready_once_timed(&back);
    let listed = &ready["rebuilding"];
    assert_eq!(listed[0]["collection_id"], json!(c.id), "{ready}");
    let cause = listed[0]["cause"].as_str().unwrap_or_default();
    assert!(causes.iter().any(|c| cause.contains(c)), "{ready}");
    assert_eq!(ready["not_open"], json!([]), "{ready}");
    // The two others commit meanwhile, past what they retain.
    for i in 200..240 {
        write(&nodes[i as usize % 2], i);
    }
    let placed = |back: &Node| {
        let catalog = back.coordinator.catalog();
        let c = catalog.collection(1, "replicated").unwrap();
        c.shards[0].placement.contains(&lost)
    };
    if restart {
        // As the other Nodes read the Catalog: the restarted one's may be behind.
        let started = Instant::now();
        while started.elapsed() < Duration::from_secs(3) {
            let placed = nodes.iter().any(placed);
            assert!(!placed, "placed before its state was reclaimed");
            std::thread::sleep(Duration::from_millis(20));
        }
        network.stop(&lost.to_string());
        stop(back);
        back = up(Arc::clone(&fs), &configs[k], &network);
        cut = refusing(&network, lost, |_| true);
        let started = Instant::now();
        while started.elapsed() < Duration::from_secs(3) {
            let placed = nodes.iter().any(placed);
            assert!(!placed, "placed before its state was reclaimed");
            let running = back.coordinator.groups().running_replicas();
            assert!(running.is_empty(), "opened before it was placed again");
            std::thread::sleep(Duration::from_millis(20));
        }
        let ready = ready_once_timed(&back);
        assert_eq!(
            ready["rebuilding"][0]["collection_id"],
            json!(c.id),
            "{ready}"
        );
    }
    for (node, handler) in unconfirmed {
        restore(&network, node, handler);
    }
    until(
        Duration::from_secs(120),
        "placed again and added back",
        || placed(&back) && membership_on(&nodes[0], identity).1 == BTreeSet::from([lost]),
    );
    let ready = ready_once_timed(&back);
    assert_eq!(ready["rebuilding"][0]["shard"], json!(1), "{ready}");
    assert_eq!(votes.load(Ordering::SeqCst), 0);
    let held = replica_on(&back, identity)
        .raft()
        .metrics()
        .borrow_watched()
        .clone();
    assert_eq!(held.current_leader, None, "it holds no group of its own");
    restore(&network, lost, cut);
    until(Duration::from_secs(120), "a Data Replica again", || {
        let catalog = back.coordinator.catalog();
        let s = &catalog.collection(1, "replicated").unwrap().shards[0];
        let mut all = others.clone();
        all.insert(lost);
        s.replacements.is_empty()
            && membership_on(&nodes[0], identity).0 == all
            && generation_on(&back, identity).is_some_and(|g| g >= 1)
    });
    until(Duration::from_secs(30), "named as rebuilt", || {
        readyz(&back).1["rebuilding"] == json!([])
    });
    assert_eq!(readyz(&back).0, StatusCode::OK);
    write(&back, 300);
    nodes.insert(k, back);
    let written = (0..writes).chain([100]).chain(200..240).chain([300]);
    until(
        Duration::from_secs(60),
        "every write held everywhere",
        || {
            written
                .clone()
                .all(|i| held_everywhere(&nodes, &c, i) == [true; 3])
        },
    );
    (nodes, c)
}

/// thoth-ng-5eyq.26.8: a Data Replica whose Replication WAL was removed while its Node was down,
/// its selection record saying it ran there, rejoins its group as a new member, sent a Shard
/// snapshot, its Node ready all along (INVARIANTS.md RS7).
#[test]
fn a_data_replica_whose_replication_wal_was_removed_while_its_node_was_down_is_rebuilt() {
    let removed: fn(&Path) = |wal| std::fs::remove_dir_all(wal).unwrap();
    let cause = "its Replication WAL is missing";
    rebuilt_at_its_restart(0, removed, (Arc::new(RealFs), |_| ()), &[cause], false);
}

/// thoth-ng-5eyq.26.8: a Data Replica whose Replication WAL was removed while its Node was down,
/// its Node restarted again while the rebuild is held after the Replica left its group: the
/// rebuild resumes, the Replica opened only once placed again.
#[test]
fn a_data_replica_s_rebuild_resumes_after_its_node_restarts_partway() {
    let removed: fn(&Path) = |wal| std::fs::remove_dir_all(wal).unwrap();
    let cause = "its Replication WAL is missing";
    rebuilt_at_its_restart(0, removed, (Arc::new(RealFs), |_| ()), &[cause], true);
}

/// thoth-ng-5eyq.26.8: a Primary Replica whose Catalog is behind, listing a Data Replica lost on
/// its own Node and not placed again while its group took it back since, takes it out of the
/// Data Replicas no more: it reads its Catalog past a barrier first, which a Node behind does not
/// pass. Its Catalog caught up, it asks nothing of it. Fails with the lost Data Replica taken out
/// again, its group left two Data Replicas against the three its Catalog lists, and nothing to
/// add it back.
#[test]
fn a_primary_replica_whose_catalog_is_behind_takes_out_no_data_replica_its_group_took_back() {
    let network = InMemoryNetwork::new(0, Faults::default());
    let dirs: Vec<_> = (0..3).map(|_| tempfile::tempdir().unwrap()).collect();
    let deadline = Duration::from_secs(30);
    let configs = retaining(dirs.iter().map(|d| node_config(d.path(), deadline)));
    let mut nodes = cluster_on(&network, &configs, |_| Arc::new(RealFs));
    create(&nodes[0], &decl("replicated", 1, 3));
    let c = same(&nodes).collection(1, "replicated").unwrap().clone();
    let identity = c.identity(0);
    // The Catalog's Leader, the first Node, its Primary Replica: its Catalog never behind.
    lead_on(&nodes, identity, 0);
    let (x, a) = (nodes[1].id(), nodes[2].id());
    // X's Replication WAL removed while its Node is down.
    let down = nodes.remove(1);
    network.stop(&x.to_string());
    stop(down);
    let wal = (dirs[1].path().join("collections"))
        .join(c.id.to_string())
        .join("shard-1")
        .join("wal");
    std::fs::remove_dir_all(wal).unwrap();
    // Its reclaim held: its Primary Replica confirms the Membership to its Node no more, and A,
    // which does not lead, does not.
    let unconfirmed = refusing(&network, nodes[0].id(), |m| m == "Membership");
    nodes.insert(1, up(Arc::new(RealFs), &configs[1], &network));
    let lost_on = |node: &Node| {
        let catalog = node.coordinator.catalog();
        let s = &catalog.collection(1, "replicated").unwrap().shards[0];
        s.replacements.get(&x) == Some(&x) && !s.placement.contains(&x)
    };
    let two = BTreeSet::from([nodes[0].id(), a]);
    until(Duration::from_secs(120), "out of the Membership", || {
        membership_on(&nodes[0], identity).0 == two && lost_on(&nodes[2])
    });
    // A's Catalog held there: it applies nothing more.
    let held = wrap(&network, a, |handler| {
        Arc::new(move |request: Vec<u8>| {
            if !catalog_append(&request) {
                return handler(request);
            }
            let mut refused = Vec::new();
            let answer = Err::<(), String>("cut off by the test".into());
            ciborium::into_writer(&answer, &mut refused).unwrap();
            Box::pin(async move { refused })
        })
    });
    restore(&network, nodes[0].id(), unconfirmed);
    let all: BTreeSet<Uuid> = nodes.iter().map(Node::id).collect();
    let started = Instant::now();
    loop {
        let catalog = nodes[0].coordinator.catalog();
        let s = &catalog.collection(1, "replicated").unwrap().shards[0];
        let held = membership_on(&nodes[0], identity);
        let running = nodes[1].coordinator.groups().running_replicas();
        let generation = (!running.is_empty()).then(|| generation_on(&nodes[1], identity));
        let done = s.replacements.is_empty() && held.0 == all && generation.flatten().is_some();
        if done {
            break;
        }
        let seen = format!(
            "replacements {:?}, placed {}, membership {held:?}, generation {generation:?}, rebuilding {}",
            s.replacements,
            s.placement.contains(&x),
            readyz(&nodes[1]).1["rebuilding"]
        );
        assert!(
            started.elapsed() < Duration::from_secs(180),
            "a Data Replica again: {seen}"
        );
        std::thread::sleep(Duration::from_millis(50));
    }
    assert!(lost_on(&nodes[2]), "A's Catalog is not behind");
    // A, its Catalog behind, the Primary Replica.
    lead_on(&nodes, identity, 2);
    let started = Instant::now();
    while started.elapsed() < Duration::from_secs(5) {
        let held = membership_on(&nodes[2], identity).0;
        assert_eq!(held, all, "taken out of the Data Replicas again");
        std::thread::sleep(Duration::from_millis(20));
    }
    restore(&network, a, held);
    until(Duration::from_secs(60), "A's Catalog caught up", || {
        !lost_on(&nodes[2])
    });
    let started = Instant::now();
    while started.elapsed() < Duration::from_secs(3) {
        assert_eq!(membership_on(&nodes[2], identity).0, all);
        std::thread::sleep(Duration::from_millis(20));
    }
}

/// Whether `request` is a Catalog append or snapshot, as the Catalog's Leader sends it.
fn catalog_append(request: &[u8]) -> bool {
    use ciborium::Value;
    let Ok(Value::Map(call)) = ciborium::from_reader::<Value, _>(request) else {
        return false;
    };
    matches!(call.first(), Some((Value::Text(name), _)) if name == "Append" || name == "Snapshot")
}

/// thoth-ng-5eyq.26.8: a Data Replica's Shard directory and selection record both removed while
/// its Node was down, its keyspaces kept: its Engine Shard's keyspaces in its Node's store, where
/// no Replication WAL is, tell its state lost, and it is rebuilt.
#[test]
fn a_data_replica_whose_shard_directory_and_selection_record_were_removed_is_rebuilt() {
    let removed: fn(&Path) = |wal| {
        let shard = wal.parent().unwrap();
        std::fs::remove_dir_all(shard).unwrap();
        let collection = shard.parent().unwrap();
        let data = collection.parent().unwrap().parent().unwrap();
        let replicas = data.join("replicas").join(collection.file_name().unwrap());
        std::fs::remove_file(replicas.join(shard.file_name().unwrap())).unwrap();
    };
    let cause = "where its Engine Shard opened here";
    rebuilt_at_its_restart(0, removed, (Arc::new(RealFs), |_| ()), &[cause], false);
}

/// thoth-ng-5eyq.26.8: the Shard directory of a Data Replica that ran, its Replication WAL
/// inside it, removed whole while its Node was down: its selection record, outside the Shard
/// directory, says it ran there, so it is rebuilt as a new member, never started empty under its
/// old identity.
#[test]
fn a_data_replica_whose_shard_directory_was_removed_while_its_node_was_down_is_rebuilt() {
    let removed: fn(&Path) = |wal| std::fs::remove_dir_all(wal.parent().unwrap()).unwrap();
    let cause = "its selection record";
    rebuilt_at_its_restart(0, removed, (Arc::new(RealFs), |_| ()), &[cause], false);
}

/// thoth-ng-5eyq.26.8: a Data Replica's Replication WAL left without a segment while its Node was
/// down is rebuilt too, as its selection record says it ran there.
#[test]
fn a_data_replica_whose_replication_wal_was_emptied_while_its_node_was_down_is_rebuilt() {
    let emptied: fn(&Path) = |wal| {
        for segment in std::fs::read_dir(wal).unwrap() {
            std::fs::remove_file(segment.unwrap().path()).unwrap();
        }
    };
    let cause = "its selection record";
    rebuilt_at_its_restart(0, emptied, (Arc::new(RealFs), |_| ()), &[cause], false);
}

/// thoth-ng-5eyq.26.8: a Data Replica whose Replication WAL lost entries its Engine applied does
/// not open, as no Applied position is consistent: told from a disk that failed, its state is
/// lost, and it is rebuilt.
#[test]
fn a_data_replica_whose_replication_wal_lost_entries_its_engine_applied_is_rebuilt() {
    // The last record, the last write's entry, torn.
    let torn: fn(&Path) = |wal| {
        let mut segments: Vec<_> = (std::fs::read_dir(wal).unwrap())
            .map(|e| e.unwrap().path())
            .collect();
        segments.sort();
        let segment = segments.last().unwrap();
        let file = std::fs::OpenOptions::new().write(true).open(segment);
        let len = std::fs::metadata(segment).unwrap().len();
        file.unwrap().set_len(len - 1).unwrap();
    };
    // Its Engine's durable Replication checkpoint short of the entries written, as no Pack
    // seals, so no manifest is published after the create's: the Replica looks for them in its
    // Replication WAL, which lacks the last. One whose durable Replication checkpoint holds the
    // entry lost is covered by it, and starts: openraft purges its Replication WAL through it,
    // as through a Shard snapshot installed (RS6, thoth-ng-5eyq.8).
    let unsealed: fn(&mut Config) = |c| c.engine.log.seal_age = Duration::from_secs(3600);
    let cause = "no consistent Applied position, the Replica does not serve: the Replication \
                 WAL lacks entry";
    rebuilt_at_its_restart(5, torn, (Arc::new(RealFs), unsealed), &[cause], false);
}

/// A Replica whose Replication WAL does not open, its disk refusing it, is not taken for one
/// whose state is lost: its Node lists its Shard not open and is not ready, and nothing asks the
/// Catalog to rebuild it (thoth-ng-5eyq.26.8).
#[test]
fn a_replica_whose_replication_wal_does_not_open_does_not_start() {
    let fs = Arc::new(NoWal::default());
    let on: (Arc<dyn Fs>, fn(&mut Config)) = (fs.clone(), |_| ());
    let refused = refused_at_its_restart(2, |_| (), on, &["no Replication WAL here"]);
    assert!(fs.refused.load(Ordering::SeqCst) >= 1);
    let catalog = refused.back.coordinator.catalog();
    let s = &catalog.collection(1, "replicated").unwrap().shards[0];
    assert!(s.replacements.is_empty() && s.placement.contains(&refused.back.id()));
    assert_eq!(readyz(&refused.back).1["rebuilding"], json!([]));
}

/// A Node whose Replica did not start, its disk refusing its Replication WAL, lists its Shard
/// not open until its Collection is dropped; then the drop removes what the Node holds, the
/// Shard is listed no more, and the Node is ready again and opens what the Catalog places on it
/// next, with no restart. So does a Node restarted mid-drop on a Catalog, its last snapshot's,
/// that still holds the Collection Active: it opens the Shard the drop half removed, which does
/// not open.
#[test]
fn a_node_whose_replica_did_not_start_is_ready_again_once_its_collection_is_dropped() {
    let fs = Arc::new(NoWal::default());
    let on: (Arc<dyn Fs>, fn(&mut Config)) = (fs.clone(), |_| ());
    let refused = refused_at_its_restart(2, |_| (), on, &["no Replication WAL here"]);
    let Refused {
        nodes,
        back,
        k,
        dirs,
        c,
    } = refused;
    drop_through(&nodes[0], "replicated");
    until_gone(&[&nodes[0], &nodes[1], &back]);
    let files = dirs[k].path().join("collections").join(c.id.to_string());
    until(Duration::from_secs(60), "its files are held", || {
        !files.exists()
    });
    until(Duration::from_secs(60), "its Shard is listed", || {
        back.coordinator.not_open().is_empty()
    });
    assert_eq!(readyz(&back).0, StatusCode::OK);
    fs.made.store(true, Ordering::SeqCst);
    create(&nodes[0], &decl("next", 1, 3));
    let catalog = || back.coordinator.catalog();
    until(Duration::from_secs(60), "not in its Catalog", || {
        catalog().collection(1, "next").is_some()
    });
    let next = catalog().collection(1, "next").unwrap().identity(0);
    until(Duration::from_secs(60), "its Replica runs", || {
        let running = back.coordinator.groups().running_replicas();
        running.iter().any(|(i, _)| *i == next)
    });
    runtime().block_on(async {
        let put = || put(&back, "next", 0, "");
        let (status, written) = until_ok(Duration::from_secs(30), put).await;
        assert_eq!(status, StatusCode::OK, "{written}");
        assert_eq!(get(&back, "next", 0).await.0, StatusCode::OK);
    });
}

#[test]
fn a_shard_whose_replica_s_disk_fails_stops_its_node_and_its_group_elects_among_the_others() {
    let network = InMemoryNetwork::new(0, Faults::default());
    let dirs: Vec<_> = (0..3).map(|_| tempfile::tempdir().unwrap()).collect();
    let configs: Vec<Config> = (dirs.iter())
        .map(|d| node_config(d.path(), Duration::from_secs(30)))
        .collect();
    let disk = Arc::new(HeldFs::default());
    let fs = Arc::clone(&disk);
    let nodes = cluster_on(&network, &configs, move |i| match i {
        2 => Arc::new(Held(Arc::clone(&fs))),
        _ => Arc::new(RealFs),
    });
    create(&nodes[0], &decl("failing", 1, 3));
    let c = same(&nodes).collection(1, "failing").unwrap().clone();
    let identity = c.identity(0);
    runtime().block_on(async {
        assert_eq!(put(&nodes[0], "failing", 0, "").await.0, StatusCode::OK);
    });
    // Node 2 holds the Primary Replica, and its disk fails.
    hand_to(&nodes, 2, identity);
    let shard = (dirs[2].path().join("collections"))
        .join(c.id.to_string())
        .join("shard-1");
    disk.fail(shard);
    // Writes through Node 0 find the Shard failed on Node 2, which stops as a Node whose Shard
    // of one copy failed does; each is answered by the Primary Replica the others elect.
    let start = Instant::now();
    let mut i = 1;
    while nodes[2].coordinator.stopping().is_none() {
        assert!(start.elapsed() < Duration::from_secs(60), "Node 2 serves");
        runtime().block_on(async {
            let (status, written) = put(&nodes[0], "failing", i, "").await;
            assert_eq!(status, StatusCode::OK, "{written}");
        });
        i += 1;
    }
    assert_eq!(nodes[2].coordinator.stopping(), Some(Stop::ShardFailed));
    let listed = nodes[2].coordinator.not_open();
    assert_eq!(
        (listed.len(), listed[0].collection_id),
        (1, c.id),
        "{listed:?}"
    );
    assert_eq!(readyz(&nodes[2]).0, StatusCode::SERVICE_UNAVAILABLE);
    assert!(led(&nodes[..2], identity) < 2);
    runtime().block_on(async {
        for j in 0..i {
            let (status, got) = get(&nodes[1], "failing", j).await;
            assert_eq!(status, StatusCode::OK, "{got}");
        }
    });
}

/// thoth-ng-5eyq.26.14: Node 2, of three, holds a Data Replica of a Collection of one Shard, not
/// its Primary Replica, and the disk under its Replication WAL fails. Writes go through Node 0 to
/// the Primary Replica there, and no shard op reaches Node 2, so no call finds its Replica failed.
/// Node 2 stops all the same, as a Node whose Shard of one copy failed does, the Shard listed not
/// open, and the others write on. Fails without the Replica's watch: Node 2 serves on, the
/// Shard's writes held by two Data Replicas unseen.
#[test]
fn a_data_replica_whose_replication_wal_fails_with_no_call_to_find_it_stops_its_node() {
    let network = InMemoryNetwork::new(0, Faults::default());
    let dirs: Vec<_> = (0..3).map(|_| tempfile::tempdir().unwrap()).collect();
    let configs: Vec<Config> = (dirs.iter())
        .map(|d| node_config(d.path(), Duration::from_secs(30)))
        .collect();
    let disk = Arc::new(HeldFs::default());
    let fs = Arc::clone(&disk);
    let nodes = cluster_on(&network, &configs, move |i| match i {
        2 => Arc::new(Held(Arc::clone(&fs))),
        _ => Arc::new(RealFs),
    });
    create(&nodes[0], &decl("failing", 1, 3));
    let c = same(&nodes).collection(1, "failing").unwrap().clone();
    let identity = c.identity(0);
    hand_to(&nodes, 0, identity);
    runtime().block_on(async {
        let (status, written) =
            until_ok(Duration::from_secs(30), || put(&nodes[0], "failing", 0, "")).await;
        assert_eq!(status, StatusCode::OK, "{written}");
    });
    // Each shard op Node 2 is sent, counted from now on.
    let ops = Arc::new(AtomicU64::new(0));
    let counted = Arc::clone(&ops);
    wrap(&network, nodes[2].id(), move |handler| {
        Arc::new(move |request: Vec<u8>| {
            if shard_op(&request).is_some() {
                counted.fetch_add(1, Ordering::SeqCst);
            }
            handler(request)
        })
    });
    let wal = (dirs[2].path().join("collections"))
        .join(c.id.to_string())
        .join("shard-1")
        .join("wal");
    assert!(wal.is_dir(), "{wal:?}");
    disk.fail(wal);
    let start = Instant::now();
    let mut i = 1;
    while nodes[2].coordinator.stopping().is_none() {
        assert!(
            start.elapsed() < Duration::from_secs(60),
            "Node 2 serves on"
        );
        runtime().block_on(async {
            let (status, written) = put(&nodes[0], "failing", i, "").await;
            assert_eq!(status, StatusCode::OK, "{written}");
        });
        i += 1;
    }
    assert_eq!(nodes[2].coordinator.stopping(), Some(Stop::ShardFailed));
    assert_eq!(ops.load(Ordering::SeqCst), 0, "a call reached Node 2");
    let listed = nodes[2].coordinator.not_open();
    assert_eq!(
        (listed.len(), listed[0].collection_id),
        (1, c.id),
        "{listed:?}"
    );
    assert_eq!(readyz(&nodes[2]).0, StatusCode::SERVICE_UNAVAILABLE);
    runtime().block_on(async {
        let (status, written) = put(&nodes[1], "failing", i, "").await;
        assert_eq!(status, StatusCode::OK, "{written}");
        let (status, got) = get(&nodes[1], "failing", i).await;
        assert_eq!(status, StatusCode::OK, "{got}");
    });
}

/// Node 2, of three, holds the Primary Replica of a Collection of one Shard, whose group fails
/// there on its disk with no call that finds it, its Replica's watch held back
/// (`Groups::hold_watch`, thoth-ng-5eyq.26.14); then a search's round on Node 2 finds it failed:
/// through Node 2, a search it serves on its own Replica; through Node 0, a round sent to Node 2,
/// as a Node routing a search there sends it (any Replica serves a search, so Node 0 serves its
/// own: thoth-ng-5eyq.11). Node 2 stops as a Node whose Shard of one copy failed does, and the
/// others elect: a search through Node 0 is answered.
fn a_search_finds_a_replica_s_group_failed(through: usize) {
    let network = InMemoryNetwork::new(0, Faults::default());
    let dirs: Vec<_> = (0..3).map(|_| tempfile::tempdir().unwrap()).collect();
    let configs: Vec<Config> = (dirs.iter())
        .map(|d| node_config(d.path(), Duration::from_secs(30)))
        .collect();
    let disk = Arc::new(HeldFs::default());
    let fs = Arc::clone(&disk);
    let nodes = cluster_on(&network, &configs, move |i| match i {
        2 => Arc::new(Held(Arc::clone(&fs))),
        _ => Arc::new(RealFs),
    });
    nodes[2].coordinator.groups().hold_watch();
    create(&nodes[0], &decl("failing", 1, 3));
    let c = same(&nodes).collection(1, "failing").unwrap().clone();
    let identity = c.identity(0);
    runtime().block_on(async {
        assert_eq!(put(&nodes[0], "failing", 0, "").await.0, StatusCode::OK);
    });
    let query = json!({ "text": { "query": "replicated" }, "top_k": 5 });
    let hits = |n: &Node| {
        search(n, "failing", &query).1["hits"]
            .as_array()
            .map(Vec::len)
    };
    until(Duration::from_secs(60), "not searchable", || {
        hits(&nodes[0]) == Some(1)
    });
    indexed_everywhere(&nodes, identity);
    hand_to(&nodes, 2, identity);
    let shard = (dirs[2].path().join("collections"))
        .join(c.id.to_string())
        .join("shard-1");
    disk.fail(shard);
    // Written to past the Server, the Replica's group fails on its Replication WAL's sync; a
    // write the Primary Replica just handed the role refuses at first is written again.
    let replica = replica_on(&nodes[2], identity);
    until(Duration::from_secs(10), "its group runs", || {
        let write = replica.write(b"past-the-server".to_vec(), Vec::new(), Duration::ZERO);
        let written = runtime().block_on(write);
        assert!(written.is_err(), "{written:?}");
        replica
            .raft()
            .metrics()
            .borrow_watched()
            .running_state
            .is_err()
    });
    assert_eq!(nodes[2].coordinator.stopping(), None);
    if through != 2 {
        let key = Some(blake3::hash(CLUSTER_KEY.as_bytes()));
        let transport = network
            .keyed(key)
            .transport(&nodes[through].id().to_string());
        let client = ShardClient::new(transport, &nodes[2].id().to_string());
        let none = (Vec::new(), Vec::new());
        let round = runtime().block_on(client.search_random(vec![(identity, 1)], vec![0], 5, none));
        let ((lists, ..), _) = round.unwrap();
        assert!(
            matches!(lists[..], [Err(ApiError::ShardFailed(_))]),
            "{lists:?}"
        );
    }
    let (status, found) = search(&nodes[through], "failing", &query);
    eprintln!("the search through Node {through}: {status} {found}");
    assert_eq!(nodes[2].coordinator.stopping(), Some(Stop::ShardFailed));
    let listed = nodes[2].coordinator.not_open();
    assert_eq!(
        (listed.len(), listed[0].collection_id),
        (1, c.id),
        "{listed:?}"
    );
    if through == 0 {
        assert_eq!(status, StatusCode::OK, "{found}");
        assert_eq!(found["hits"].as_array().map(Vec::len), Some(1), "{found}");
    }
    assert!(led(&nodes[..2], identity) < 2);
    assert_eq!(hits(&nodes[1]), Some(1));
}

#[test]
fn a_search_that_finds_another_node_s_replica_failed_stops_that_node_and_is_answered_by_the_one_the_others_elect(
) {
    a_search_finds_a_replica_s_group_failed(0);
}

#[test]
fn a_search_that_finds_its_own_node_s_replica_failed_stops_its_node() {
    a_search_finds_a_replica_s_group_failed(2);
}

/// A Shard's Replicas halt at a committed entry their Engines refuse (RS2): one a Replica of
/// another release could propose, crafted here past `Replica::write`, which refuses each such
/// Batch before it proposes it. The entry, not a disk, is at fault: the Shard answers 503 to a
/// write, a get and a search through every Node, and no Node stops, lists a Shard not open or
/// stops being ready; another Collection serves throughout.
#[test]
fn a_shard_whose_replicas_halt_at_an_entry_their_engines_refuse_answers_503_and_stops_no_node() {
    let network = InMemoryNetwork::new(0, Faults::default());
    let dirs: Vec<_> = (0..3).map(|_| tempfile::tempdir().unwrap()).collect();
    // A Freshness bound short enough to wait out (RS9).
    let bound = Duration::from_secs(2);
    let configs: Vec<Config> = (dirs.iter())
        .map(|d| {
            let mut config = node_config(d.path(), Duration::from_secs(5));
            config.server.search_freshness_bound = bound;
            config.server.search_probe_interval = Duration::from_millis(200);
            config.validate().unwrap();
            config
        })
        .collect();
    let nodes = cluster_on(&network, &configs, |_| Arc::new(RealFs));
    create(&nodes[0], &decl("halting", 1, 3));
    create(&nodes[0], &decl("serving", 1, 3));
    let c = same(&nodes).collection(1, "halting").unwrap().clone();
    let identity = c.identity(0);
    runtime().block_on(async {
        for name in ["halting", "serving"] {
            let (status, written) =
                until_ok(Duration::from_secs(30), || put(&nodes[0], name, 0, "")).await;
            assert_eq!(status, StatusCode::OK, "{written}");
        }
    });
    let p = led(&nodes, identity);
    let now = std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH);
    let crafted = thoth_replication::group::Proposal {
        op_id: b"crafted".to_vec(),
        frames: vec![0xff; 32],
        proposed_at_ms: now.unwrap().as_millis() as u64,
        op_id_retention_ms: 60_000,
        held: Default::default(),
    };
    let replica = replica_on(&nodes[p], identity);
    let written = runtime().block_on(replica.raft().client_write(crafted));
    assert!(written.is_err(), "{written:?}");
    // Every Replica halted, or holding no Confirmation within the Freshness bound: one whose
    // Primary Replica halted before telling it the entry committed never applies it, and answers
    // a search under an older Confirmation until that expires (RS9).
    until(Duration::from_secs(30), "halted", || {
        (nodes.iter()).all(|n| {
            let replica = replica_on(n, identity);
            let expired = replica.freshness().age().is_none_or(|a| a > bound);
            replica.halted().is_some() || expired
        })
    });
    let query = json!({ "text": { "query": "replicated" }, "top_k": 5 });
    for (k, node) in nodes.iter().enumerate() {
        runtime().block_on(async {
            let (status, written) = put(node, "halting", 1, "").await;
            assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE, "{k}: {written}");
            let (status, got) = get(node, "halting", 0).await;
            assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE, "{k}: {got}");
            let (status, written) = put(node, "serving", 1, "").await;
            assert_eq!(status, StatusCode::OK, "{k}: {written}");
            let (status, got) = get(node, "serving", 0).await;
            assert_eq!(status, StatusCode::OK, "{k}: {got}");
        });
        let (status, found) = search(node, "halting", &query);
        assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE, "{k}: {found}");
    }
    for (k, node) in nodes.iter().enumerate() {
        assert_eq!(node.coordinator.stopping(), None, "Node {k}");
        assert_eq!(node.coordinator.not_open(), vec![], "Node {k}");
        assert_eq!(readyz(node).0, StatusCode::OK, "Node {k}");
    }
}

/// Three Nodes, each on a [`HeldFs`], holding Collections "halting" and "serving" of one Shard of
/// three Data Replicas, one document written to each, with a Freshness bound short enough to wait
/// out (RS9): the Nodes, their disks and configurations, and the halting Shard. A test binds
/// `_dirs`, or its directories go as it destructures the rest.
struct Halting {
    network: Arc<InMemoryNetwork>,
    nodes: Vec<Node>,
    disks: Vec<Arc<HeldFs>>,
    configs: Vec<Config>,
    identity: ShardIdentity,
    _dirs: Vec<tempfile::TempDir>,
}

const HALTING_BOUND: Duration = Duration::from_secs(2);
/// The request deadline where the halted Shard's calls are answered 503 at nine tenths of it; a
/// test that expects none sets 30 s, within which an election or an index a loaded machine holds up
/// is waited out.
const HALTING_DEADLINE: Duration = Duration::from_secs(5);

fn halting(deadline: Duration) -> Halting {
    let network = InMemoryNetwork::new(0, Faults::default());
    let dirs: Vec<_> = (0..3).map(|_| tempfile::tempdir().unwrap()).collect();
    let configs: Vec<Config> = (dirs.iter())
        .map(|d| {
            let mut config = node_config(d.path(), deadline);
            config.server.search_freshness_bound = HALTING_BOUND;
            config.server.search_probe_interval = Duration::from_millis(200);
            config.validate().unwrap();
            config
        })
        .collect();
    let disks: Vec<_> = (0..3).map(|_| Arc::new(HeldFs::default())).collect();
    let held = disks.clone();
    let nodes = cluster_on(&network, &configs, move |i| {
        Arc::new(Held(Arc::clone(&held[i])))
    });
    create(&nodes[0], &decl("halting", 1, 3));
    create(&nodes[0], &decl("serving", 1, 3));
    let identity = same(&nodes).collection(1, "halting").unwrap().identity(0);
    runtime().block_on(async {
        for name in ["halting", "serving"] {
            let (status, written) =
                until_ok(Duration::from_secs(30), || put(&nodes[0], name, 0, "")).await;
            assert_eq!(status, StatusCode::OK, "{written}");
        }
    });
    Halting {
        network,
        nodes,
        disks,
        configs,
        identity,
        _dirs: dirs,
    }
}

/// Through each of `nodes`, Collection "serving" answers a write, a get and a search, and no Node
/// stops, lists a Shard not open or stops being ready.
fn serving_and_ready(nodes: &[Node], i: u64) {
    let query = json!({ "text": { "query": "replicated" }, "top_k": 5 });
    for (k, node) in nodes.iter().enumerate() {
        runtime().block_on(async {
            let (status, written) = put(node, "serving", i, "").await;
            assert_eq!(status, StatusCode::OK, "{k}: {written}");
            let (status, got) = get(node, "serving", i).await;
            assert_eq!(status, StatusCode::OK, "{k}: {got}");
        });
        let (status, found) = search(node, "serving", &query);
        assert_eq!(status, StatusCode::OK, "{k}: {found}");
        assert_eq!(node.coordinator.stopping(), None, "Node {k}");
        assert_eq!(node.coordinator.not_open(), vec![], "Node {k}");
        assert_eq!(readyz(node).0, StatusCode::OK, "Node {k}");
    }
}

/// thoth-ng-5eyq.26.19: every Replica of a Shard panics applying one committed entry, in its
/// Engine's writer, as an Engine bug on that entry would. Each halts that Shard (RS2), as on an
/// entry its Engine refuses: the Shard answers 503 to a write, the write sent again under the
/// entry's Op id included, which no Replica applies, a get, a search and a Delete job through
/// every Node; no Node stops, lists a Shard not open or stops being ready; another Collection
/// serves throughout; dropped, the Collection's halted Replicas close with no Node stopped. Fails
/// without the writer's answer on a panic (`LogError::WriterPanicked`): the entry reads as failed
/// on its disk, and every Node stops.
#[test]
fn a_shard_whose_replicas_each_panic_applying_an_entry_halts_and_stops_no_node() {
    let Halting {
        nodes,
        disks,
        identity,
        _dirs,
        ..
    } = halting(HALTING_DEADLINE);
    for disk in &disks {
        disk.panic_appending(b"poison");
    }
    runtime().block_on(async {
        let (status, written) = put(&nodes[0], "halting", 1, "poison").await;
        assert_ne!(status, StatusCode::OK, "{written}");
    });
    // Every Replica halted, or holding no Confirmation within the Freshness bound: one whose
    // Primary Replica halted before telling it the entry committed never applies it (RS9).
    until(Duration::from_secs(30), "halted", || {
        (nodes.iter()).all(|n| {
            let replica = replica_on(n, identity);
            let expired = replica.freshness().age().is_none_or(|a| a > HALTING_BOUND);
            replica.halted().is_some() || expired
        })
    });
    let halted = (nodes.iter())
        .filter(|n| replica_on(n, identity).halted().is_some())
        .count();
    assert!(halted >= 2, "{halted} halted");
    let query = json!({ "text": { "query": "replicated" }, "top_k": 5 });
    let (jobs, job) = (
        format!("{COLLECTIONS}/halting/delete-jobs"),
        json!({ "filter": years_below(2001) }).to_string(),
    );
    for (k, node) in nodes.iter().enumerate() {
        runtime().block_on(async {
            let (status, written) = put(node, "halting", 1, "poison").await;
            assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE, "{k}: {written}");
            let (status, got) = get(node, "halting", 0).await;
            assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE, "{k}: {got}");
            let submit = call_with(&node.api, "POST", &jobs, &[("Op-Id", "job-0")], &job);
            let (status, submitted) = submit.await;
            assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE, "{k}: {submitted}");
        });
        let (status, found) = search(node, "halting", &query);
        assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE, "{k}: {found}");
    }
    for (k, node) in nodes.iter().enumerate() {
        let shard = replica_on(node, identity).shard().unwrap();
        let record = shard.op_id_record(b"poison").unwrap();
        assert_eq!(record, None, "Node {k} applied the entry");
        assert_eq!(shard.get(b"pk-1").unwrap(), None, "Node {k}");
    }
    serving_and_ready(&nodes, 1);
    // Dropped, each halted Replica's Engine, its writer failed, closes and stops no Node.
    drop_through(&nodes[0], "halting");
    until(Duration::from_secs(90), "\"halting\" still held", || {
        (nodes.iter()).all(|n| {
            let gone = (n.coordinator.catalog().collections.iter()).all(|c| c.name != "halting");
            let running = n.coordinator.groups().running_replicas();
            gone && running.iter().all(|(i, _)| *i != identity)
        })
    });
    serving_and_ready(&nodes, 2);
}

/// thoth-ng-5eyq.26.19: a Shard's Primary Replica alone panics applying one committed entry, in
/// its state machine, as an Engine bug only its Node's state sets off would. It halts that Shard
/// there at once, its Raft stopped with no later entry; the other two Data Replicas elect, apply
/// the entry, which its write sent again under its Op id finds, and serve the Shard through every
/// Node; its Node serves its other Collection, reads and writes, and no Node stops. Fails without
/// the catch around the state machine's apply: the panic ends openraft's state machine task, and
/// the Primary Replica leads on, applying nothing.
#[test]
fn a_primary_replica_that_alone_panics_applying_an_entry_halts_and_the_others_serve_its_shard() {
    let Halting {
        nodes,
        identity,
        _dirs,
        ..
    } = halting(HALTING_DEADLINE);
    let p = led(&nodes, identity);
    let replica = replica_on(&nodes[p], identity);
    replica.panic_applying(b"poison");
    let written = runtime().block_on(replica.write(b"poison".to_vec(), Vec::new(), Duration::ZERO));
    assert!(written.is_err(), "{written:?}");
    // No later entry: nothing but the panic stops its Raft.
    until(
        Duration::from_secs(15),
        "the Primary Replica runs on",
        || {
            let stopped = (replica.raft().metrics().borrow_watched().running_state).is_err();
            replica.halted().is_some() && stopped
        },
    );
    let leads = |k: usize| {
        let m = replica_on(&nodes[k], identity)
            .raft()
            .metrics()
            .borrow_watched()
            .clone();
        m.running_state.is_ok() && m.current_leader == Some(m.id)
    };
    until(Duration::from_secs(30), "no other Primary Replica", || {
        (0..3).any(|k| k != p && leads(k))
    });
    let q = (0..3).find(|&k| k != p && leads(k)).unwrap();
    let primary = replica_on(&nodes[q], identity);
    let again = runtime().block_on(primary.write(b"poison".to_vec(), Vec::new(), Duration::ZERO));
    let again = again.expect("written again");
    assert!(again.appended.deduped, "{again:?}");
    // Through the halted Replica's Node first: it routes as a Node holding no Replica, though
    // its stopped Raft's metrics name it still. Whether a route would hold the op on it otherwise
    // depends on earlier refusals, so `groups::tests::a_node_whose_replica_halted_routes_as_one_
    // holding_none` pins that.
    runtime().block_on(async {
        for k in (0..3).map(|i| (p + i) % 3) {
            let node = &nodes[k];
            let put = || put(node, "halting", 1 + k as u64, "");
            let (status, written) = until_ok(Duration::from_secs(30), put).await;
            assert_eq!(status, StatusCode::OK, "{k}: {written}");
            let (status, got) = get(node, "halting", 0).await;
            assert_eq!(status, StatusCode::OK, "{k}: {got}");
        }
    });
    assert!(replica.halted().is_some());
    serving_and_ready(&nodes, 1);
}

/// thoth-ng-5eyq.26.19: a Data Replica, not the Primary Replica, panics applying one committed
/// entry in its Engine's writer, as a fault of its Node alone would (bad memory, a transient
/// state). It halts that Shard there, its Node serving its other Collection, and the Shard serves
/// on the other two, a Delete job sent through its Node included; no Node stops. Once its Node
/// restarts it applies the entry again, the halt held in memory only, and serves it. Fails
/// without the writer's answer on a panic: the Node stops before its restart.
#[test]
fn a_data_replica_halted_by_a_panic_applying_an_entry_applies_it_once_its_node_restarts() {
    let Halting {
        network,
        mut nodes,
        disks,
        configs,
        identity,
        _dirs,
        ..
    } = halting(Duration::from_secs(30));
    let p = led(&nodes, identity);
    let k = (p + 1) % 3;
    disks[k].panic_appending(b"poison");
    runtime().block_on(async {
        let (status, written) = put(&nodes[p], "halting", 1, "poison").await;
        assert_eq!(status, StatusCode::OK, "{written}");
    });
    let replica = replica_on(&nodes[k], identity);
    until(Duration::from_secs(30), "not halted", || {
        replica.halted().is_some()
    });
    drop(replica);
    serving_and_ready(&nodes, 1);
    // A Delete job through the halted Replica's Node: the others resolve it, and neither that
    // Node's calls nor its Replica, its writer failed, stop it.
    runtime().block_on(async {
        let (status, got) = get(&nodes[k], "halting", 1).await;
        assert_eq!(status, StatusCode::OK, "{got}");
        let job = submit_job(&nodes[k], "halting", "job-0", &years_below(2001)).await;
        let state = job_finished(&nodes[k], "halting", &job).await;
        assert_eq!(state["state"], "completed", "{state}");
        let (status, got) = get(&nodes[k], "halting", 0).await;
        assert_eq!(status, StatusCode::NOT_FOUND, "{got}");
    });
    serving_and_ready(&nodes, 2);
    let restart = |down: Node, fs| {
        network.stop(&down.id().to_string());
        stop(down);
        up(fs, &configs[k], &network)
    };
    // Halted again, it does not keep its Node from being ready (thoth-ng-5eyq.134).
    let still = Arc::new(Held(Arc::clone(&disks[k])));
    let back = restart(nodes.remove(k), still);
    until(Duration::from_secs(60), "halted again, not ready", || {
        replica_on(&back, identity).halted().is_some() && readyz(&back).0 == StatusCode::OK
    });
    let back = restart(back, Arc::new(RealFs));
    let replica = replica_on(&back, identity);
    until(
        Duration::from_secs(60),
        "the entry not applied again",
        || {
            let shard = replica.shard();
            let held = shard.is_some_and(|s| s.get(b"pk-1").unwrap().is_some());
            replica.halted().is_none() && held
        },
    );
    let shard = replica.shard().unwrap();
    assert!(shard.op_id_record(b"poison").unwrap().is_some());
}

#[test]
fn a_search_through_any_node_waits_out_an_election_as_writes_and_gets_do() {
    let network = InMemoryNetwork::new(0, Faults::default());
    let dirs: Vec<_> = (0..3).map(|_| tempfile::tempdir().unwrap()).collect();
    let mut nodes = cluster(&network, &dirs, Duration::from_secs(30));
    create(&nodes[0], &decl("replicated", 1, 3));
    let identity = same(&nodes)
        .collection(1, "replicated")
        .unwrap()
        .identity(0);
    runtime().block_on(async {
        assert_eq!(put(&nodes[0], "replicated", 1, "").await.0, StatusCode::OK);
    });
    let query = json!({ "text": { "query": "replicated" }, "top_k": 5 });
    until(Duration::from_secs(60), "not searchable", || {
        search(&nodes[0], "replicated", &query).1["hits"]
            .as_array()
            .map(Vec::len)
            == Some(1)
    });
    indexed_everywhere(&nodes, identity);
    // The Primary Replica's Node stops: through each other Node, a search waits for the next
    // to be elected, within the request deadline.
    let killed = nodes.remove(led(&nodes, identity));
    network.stop(&killed.id().to_string());
    for node in &nodes {
        network.partition(&killed.id().to_string(), &node.id().to_string());
    }
    let stopped = std::thread::spawn(move || stop(killed));
    for node in &nodes {
        let (status, found) = search(node, "replicated", &query);
        assert_eq!(status, StatusCode::OK, "{found}");
        assert_eq!(found["hits"].as_array().map(Vec::len), Some(1), "{found}");
    }
    stopped.join().unwrap();
}

/// The dimensions of a replicated Collection's vectors (thoth-ng-5eyq.19).
const DIMS: usize = 8;
/// The lists of every Codebook: few, so that probing two leaves out some nearest neighbours.
const LISTS: u32 = 8;

/// Node configurations over `dirs` whose groups snapshot every 16 entries and keep the 16
/// before each, so a Data Replica down for a few dozen writes is behind the retained
/// Replication WAL; a Shard snapshot crosses the Node transport in chunks of 4 KiB, so many.
fn retaining(configs: impl IntoIterator<Item = Config>) -> Vec<Config> {
    let configs = configs.into_iter().map(|mut config| {
        config.server.replication_retention = Some((16, 16));
        config.server.snapshot_chunk_bytes = Some(4 << 10);
        config
    });
    configs.collect()
}

/// Node `n` stopped as a process killed, while `nodes`, the others, commit `writes` through
/// their Shard's group; the role of Primary Replica then handed to Node `to`, not the Primary
/// Replica meanwhile, once it purged its Replication WAL past the entries Node `n` holds;
/// Node `n` then restarted on `config`, still partitioned from the others, for the caller to
/// heal. Node `n`'s Replica is behind the retained Replication WAL.
fn behind_the_purge(
    network: &Arc<InMemoryNetwork>,
    nodes: &mut Vec<Node>,
    at: (usize, &Config, Uuid),
    identity: ShardIdentity,
    writes: std::ops::Range<u64>,
    write: impl Fn(&Node, u64),
) {
    behind_the_purge_on(
        Arc::new(RealFs),
        network,
        nodes,
        at,
        identity,
        writes,
        write,
    );
}

/// [`behind_the_purge`], Node `n` restarted with its files through `fs`.
fn behind_the_purge_on(
    fs: Arc<dyn Fs>,
    network: &Arc<InMemoryNetwork>,
    nodes: &mut Vec<Node>,
    (n, config, to): (usize, &Config, Uuid),
    identity: ShardIdentity,
    writes: std::ops::Range<u64>,
    write: impl Fn(&Node, u64),
) {
    let down = nodes.remove(n);
    network.stop(&down.id().to_string());
    for node in nodes.iter() {
        network.partition(&down.id().to_string(), &node.id().to_string());
    }
    stop(down);
    for i in writes {
        write(&nodes[i as usize % 2], i);
    }
    let q = nodes.iter().position(|node| node.id() == to).unwrap();
    let purged = |node: &Node| {
        let replica = replica_on(node, identity);
        let purged = replica.raft().metrics().borrow_watched().purged;
        purged.map_or(0, |l| l.index)
    };
    until(Duration::from_secs(60), "a Data Replica purged", || {
        purged(&nodes[q]) > 40
    });
    hand_to(nodes, q, identity);
    nodes.insert(n, up(fs, config, network));
}

/// The Replica generation `node`'s Replica of Shard `identity` serves, once it runs.
fn generation_on(node: &Node, identity: ShardIdentity) -> Option<u64> {
    replica_on(node, identity).shard().map(|s| s.generation())
}

/// A Data Replica's Node down while its group commits past the retained Replication WAL, the
/// role of Primary Replica then handed to a Data Replica that purged meanwhile: restarted, its
/// Replica is sent a Shard snapshot over the Node transport, in chunks, and installs it over
/// its state as Replica generation 1, which its selection record names; its Node hosts the
/// generation, and the one switched from is gone. Through it as the Primary Replica, every
/// write reads back and a search finds them all; restarted again, it opens on generation 1.
#[test]
fn a_data_replica_behind_the_retained_replication_wal_catches_up_through_a_shard_snapshot_over_the_node_transport(
) {
    let telemetry = global_telemetry();
    let network = InMemoryNetwork::new(0, Faults::default());
    let dirs: Vec<_> = (0..3).map(|_| tempfile::tempdir().unwrap()).collect();
    let deadline = Duration::from_secs(30);
    let configs = retaining(dirs.iter().map(|d| node_config(d.path(), deadline)));
    let mut nodes = cluster_on(&network, &configs, |_| Arc::new(RealFs));
    create(&nodes[0], &decl("replicated", 1, 3));
    let c = same(&nodes).collection(1, "replicated").unwrap().clone();
    let identity = c.identity(0);
    let write = |node: &Node, i: u64| {
        let put = || put(node, "replicated", i, "");
        let (status, written) = runtime().block_on(until_ok(Duration::from_secs(60), put));
        assert_eq!(status, StatusCode::OK, "{written}");
    };
    for i in 0..10 {
        write(&nodes[i as usize % 3], i);
    }
    let p = led(&nodes, identity);
    let (d, to) = ((p + 1) % 3, nodes[(p + 2) % 3].id());
    let chunks = Arc::new(AtomicU64::new(0));
    behind_the_purge(
        &network,
        &mut nodes,
        (d, &configs[d], to),
        identity,
        10..200,
        write,
    );
    let counted = Arc::clone(&chunks);
    wrap(&network, nodes[d].id(), move |handler| {
        Arc::new(move |request: Vec<u8>| {
            if group_message(&request).as_deref() == Some("SnapshotChunk") {
                counted.fetch_add(1, Ordering::SeqCst);
            }
            handler(request)
        })
    });
    network.heal();
    until(Duration::from_secs(120), "generation 1 served", || {
        generation_on(&nodes[d], identity) == Some(1)
    });
    assert!(chunks.load(Ordering::SeqCst) >= 3, "{chunks:?} chunks");
    let dir = dirs[d].path();
    let shard = dir
        .join("collections")
        .join(c.id.to_string())
        .join("shard-1");
    let record = dir.join("replicas").join(c.id.to_string()).join("shard-1");
    assert!(record.exists(), "its selection record");
    assert!(shard.join("gen-1/CURRENT").exists());
    assert!(shard.join("wal").exists(), "its Replication WAL kept");
    until(Duration::from_secs(60), "generation 0 released", || {
        !shard.join("CURRENT").exists() && !shard.join("docs").exists()
    });
    // Its series left to the host over generation 1 by the host over generation 0's close.
    let open = shard_open(telemetry, &c.id.to_string(), identity.shard_id);
    assert_eq!(open, Some(1.0), "thoth_api_shard_open");
    // Hosted over generation 1: through it as the Primary Replica, every write.
    let primary = led(&nodes, identity);
    for i in 200..205 {
        write(&nodes[primary], i);
    }
    hand_to(&nodes, d, identity);
    runtime().block_on(async {
        for i in 0..205 {
            let (status, got) = get(&nodes[d], "replicated", i).await;
            assert_eq!(
                (status, &got["fields"]),
                (StatusCode::OK, &doc(i)["fields"])
            );
        }
    });
    let query = json!({ "text": { "query": "replicated" }, "top_k": 500 });
    let hits = || {
        let (status, found) = search(&nodes[d], "replicated", &query);
        status == StatusCode::OK && found["hits"].as_array().is_some_and(|h| h.len() == 205)
    };
    until(Duration::from_secs(60), "a search finds every write", hits);
    // Restarted, it opens on generation 1.
    let again = nodes.remove(d);
    network.stop(&again.id().to_string());
    stop(again);
    nodes.insert(d, up(Arc::new(RealFs), &configs[d], &network));
    until(Duration::from_secs(60), "generation 1 reopened", || {
        generation_on(&nodes[d], identity) == Some(1)
    });
    let primary = led(&nodes, identity);
    write(&nodes[primary], 205);
    hand_to(&nodes, d, identity);
    runtime().block_on(async {
        let get = || get(&nodes[d], "replicated", 205);
        assert_eq!(
            until_ok(Duration::from_secs(60), get).await.0,
            StatusCode::OK
        );
    });
}

/// A Data Replica behind the retained Replication WAL is sent a Shard snapshot, whose end, the
/// import and install, takes long: meanwhile its group commits past the retained Replication WAL
/// several times over. The Primary Replica purges nothing past the snapshot until the transfer
/// ends (RS5), so the Replica, once it installs it, catches up from the Replication WAL on that
/// one Replica generation, never behind the purge again and sent another (the cluster
/// simulation found Replicas sent one every time the group committed past the retention, the
/// purge held only while the snapshot's chunks were read).
#[test]
fn a_shard_snapshot_holds_its_primary_replica_s_purge_until_its_transfer_ends() {
    let network = InMemoryNetwork::new(0, Faults::default());
    let dirs: Vec<_> = (0..3).map(|_| tempfile::tempdir().unwrap()).collect();
    let deadline = Duration::from_secs(30);
    let configs = retaining(dirs.iter().map(|d| node_config(d.path(), deadline)));
    let mut nodes = cluster_on(&network, &configs, |_| Arc::new(RealFs));
    create(&nodes[0], &decl("replicated", 1, 3));
    let c = same(&nodes).collection(1, "replicated").unwrap().clone();
    let identity = c.identity(0);
    let write = |node: &Node, i: u64| {
        let put = || put(node, "replicated", i, "");
        let (status, written) = runtime().block_on(until_ok(Duration::from_secs(60), put));
        assert_eq!(status, StatusCode::OK, "{written}");
    };
    for i in 0..10 {
        write(&nodes[i as usize % 3], i);
    }
    let p = led(&nodes, identity);
    let (d, to) = ((p + 1) % 3, nodes[(p + 2) % 3].id());
    behind_the_purge(
        &network,
        &mut nodes,
        (d, &configs[d], to),
        identity,
        10..200,
        write,
    );
    // Its end held until the group committed 80 more entries, five times what it retains.
    let (ended, release) = (
        Arc::new(AtomicBool::new(false)),
        Arc::new(Semaphore::new(0)),
    );
    let (came, held) = (Arc::clone(&ended), Arc::clone(&release));
    wrap(&network, nodes[d].id(), move |handler| {
        Arc::new(move |request: Vec<u8>| {
            let (handler, came, held) =
                (Arc::clone(&handler), Arc::clone(&came), Arc::clone(&held));
            Box::pin(async move {
                if group_message(&request).as_deref() == Some("SnapshotEnd") {
                    came.store(true, Ordering::SeqCst);
                    drop(held.acquire().await);
                }
                handler(request).await
            })
        })
    });
    network.heal();
    until(
        Duration::from_secs(120),
        "the Shard snapshot's end sent",
        || ended.load(Ordering::SeqCst),
    );
    let primary = led(&nodes, identity);
    for i in 200..280 {
        write(&nodes[primary], i);
    }
    let committed = replica_on(&nodes[primary], identity)
        .raft()
        .metrics()
        .borrow_watched()
        .local_committed
        .map(|l| l.index);
    release.add_permits(1 << 20);
    until(
        Duration::from_secs(120),
        "a Shard snapshot installed",
        || generation_on(&nodes[d], identity).is_some_and(|g| g >= 1),
    );
    until(Duration::from_secs(60), "caught up", || {
        let replica = replica_on(&nodes[d], identity);
        let applied = replica.raft().metrics().borrow_watched().last_applied;
        applied.map(|l| l.index) >= committed
    });
    assert_eq!(
        generation_on(&nodes[d], identity),
        Some(1),
        "caught up through another Shard snapshot, not the Replication WAL"
    );
}

/// Three Nodes over `dirs`, their groups keeping 16 entries before each snapshot, and a Shard of
/// three Data Replicas that holds 10 documents: the Nodes, their configurations, and the Shard.
fn retaining_cluster(
    network: &Arc<InMemoryNetwork>,
    dirs: &[tempfile::TempDir],
) -> (Vec<Node>, Vec<Config>, ShardIdentity) {
    let deadline = Duration::from_secs(30);
    let configs = retaining(dirs.iter().map(|d| node_config(d.path(), deadline)));
    let nodes = cluster_on(network, &configs, |_| Arc::new(RealFs));
    create(&nodes[0], &decl("replicated", 1, 3));
    let identity = (same(&nodes).collection(1, "replicated").unwrap()).identity(0);
    for i in 0..10 {
        written(&nodes[i as usize % 3], i);
    }
    (nodes, configs, identity)
}

/// Writes document `i` through `node`, until it is acknowledged.
fn written(node: &Node, i: u64) {
    let put = || put(node, "replicated", i, "");
    let (status, written) = runtime().block_on(until_ok(Duration::from_secs(60), put));
    assert_eq!(status, StatusCode::OK, "{written}");
}

/// A Data Replica's Node stopped, or hung, and past the retained Replication WAL: its Primary
/// Replica keeps asking it to take a Shard snapshot, and drops the one captured once the first ask
/// is not answered, at once or after 10 s: its Replication WAL is back to what it retains (RS5,
/// thoth-ng-5eyq.126). Fails with the snapshot kept while the Node is asked: every entry committed
/// since is kept.
#[test]
fn a_shard_snapshot_for_a_node_gone_holds_no_purge_once_an_ask_is_not_answered() {
    for hung in [false, true] {
        let network = InMemoryNetwork::new(0, Faults::default());
        let dirs: Vec<_> = (0..3).map(|_| tempfile::tempdir().unwrap()).collect();
        let (mut nodes, _configs, identity) = retaining_cluster(&network, &dirs);
        let p = led(&nodes, identity);
        let gone = nodes.remove((p + 1) % 3);
        let p = led(&nodes, identity);
        let id = gone.id().to_string();
        let gone = match hung {
            true => {
                network.hang(&id);
                Some(gone)
            }
            false => {
                network.stop(&id);
                stop(gone);
                None
            }
        };
        let kept = || {
            let m = replica_on(&nodes[p], identity).raft().metrics();
            let m = m.borrow_watched().clone();
            m.last_log_index.unwrap() - m.purged.map_or(0, |l| l.index)
        };
        // A snapshot is first captured within 20 s: dropped 10 s later, where one kept holds the
        // purge, so past 45 s.
        let (since, mut i) = (Instant::now(), 10);
        while since.elapsed() < Duration::from_secs(20) || i < 200 || kept() > 64 {
            let (took, kept) = (since.elapsed(), kept());
            assert!(took.as_secs() < 45, "hung {hung}: {kept} kept of {i}");
            written(&nodes[p], i);
            i += 1;
        }
        if gone.is_some() {
            network.resume(&id);
        }
    }
}

/// A Node that takes four Shard snapshots at once, back with 6 Shards behind the retained
/// Replication WAL, whose Primary Replicas are on two Nodes, is sent four Shard snapshots at once, each Shard's in its turn, and ends with every
/// write (thoth-ng-5eyq.126). Those that wait hold no purge: while the four are held, the two
/// other Primary Replicas' Replication WALs stay at what they retain, as their groups commit on
/// (RS5). Fails with no limit, six at once.
#[test]
fn a_node_back_with_six_shards_behind_is_sent_four_shard_snapshots_at_once_and_one_waiting_holds_no_purge(
) {
    const SHARDS: u32 = 6;
    let network = InMemoryNetwork::new(0, Faults::default());
    let dirs: Vec<_> = (0..3).map(|_| tempfile::tempdir().unwrap()).collect();
    let configs = (dirs.iter()).map(|d| {
        let mut config = node_config(d.path(), Duration::from_secs(30));
        config.server.max_shards_per_collection = SHARDS;
        config.server.snapshots_at_once = Some(4);
        config
    });
    let configs = retaining(configs);
    let mut nodes = cluster_on(&network, &configs, |_| Arc::new(RealFs));
    create(&nodes[0], &decl("replicated", SHARDS, 3));
    let c = same(&nodes).collection(1, "replicated").unwrap().clone();
    let shards: Vec<ShardIdentity> = (0..SHARDS as usize).map(|s| c.identity(s)).collect();
    let metrics = |node: &Node, shard| {
        let m = replica_on(node, shard).raft().metrics();
        let m = m.borrow_watched().clone();
        let purged = m.purged.map_or(0, |l| l.index);
        (m.last_log_index.unwrap_or(0), purged)
    };
    // 30 documents more, at once, past the `from` written: how many are then.
    let write = |node: &Node, from: u64| {
        let puts = (from..from + 30).map(|i| {
            until_ok(Duration::from_secs(60), move || {
                put(node, "replicated", i, "")
            })
        });
        for (status, answer) in runtime().block_on(futures_util::future::join_all(puts)) {
            assert_eq!(status, StatusCode::OK, "{answer}");
        }
        from + 30
    };
    let mut all = write(&nodes[0], 0);
    let down = nodes.remove(2);
    let id = down.id().to_string();
    network.stop(&id);
    for node in &nodes {
        network.partition(&id, &node.id().to_string());
    }
    let held: Vec<u64> = (shards.iter()).map(|s| metrics(&down, *s).0).collect();
    stop(down);
    let behind = |nodes: &[Node]| {
        let each =
            |(s, held): (&ShardIdentity, &u64)| nodes.iter().all(|n| metrics(n, *s).1 > held + 1);
        shards.iter().zip(&held).all(each)
    };
    let since = Instant::now();
    while !behind(&nodes) {
        assert!(since.elapsed() < Duration::from_secs(120), "not behind");
        all = write(&nodes[0], all);
    }
    nodes.push(up(Arc::new(RealFs), &configs[2], &network));
    // The Shards whose transfer is under way, and the most at once; each holds its second chunk
    // while `held`, for less than its sender sends it, a minute.
    let under_way = Arc::new(Mutex::new((BTreeSet::<u64>::new(), 0)));
    let asked = Arc::new(Mutex::new(BTreeSet::<u64>::new()));
    let held = Arc::new(AtomicBool::new(true));
    let seen = (
        Arc::clone(&under_way),
        Arc::clone(&asked),
        Arc::clone(&held),
    );
    wrap(&network, nodes[2].id(), move |handler| {
        Arc::new(move |request: Vec<u8>| {
            let (handler, (under_way, asked, held)) = (Arc::clone(&handler), seen.clone());
            Box::pin(async move {
                let shard = transfer_to(&request);
                match (group_message(&request).as_deref(), shard) {
                    (Some("TakesSnapshot"), Some(shard)) => {
                        asked.lock().unwrap().insert(shard);
                    }
                    (Some("SnapshotChunk"), Some(shard)) => {
                        {
                            let mut u = under_way.lock().unwrap();
                            u.0.insert(shard);
                            u.1 = u.1.max(u.0.len());
                        }
                        while chunk_field(&request, "n") == Some(1) && held.load(Ordering::SeqCst) {
                            tokio::time::sleep(Duration::from_millis(20)).await;
                        }
                    }
                    (Some("SnapshotEnd"), Some(shard)) => {
                        let answer = handler(request).await;
                        under_way.lock().unwrap().0.remove(&shard);
                        return answer;
                    }
                    _ => {}
                }
                handler(request).await
            })
        })
    });
    network.heal();
    until(Duration::from_secs(60), "four held, all asked for", || {
        under_way.lock().unwrap().0.len() >= 4 && asked.lock().unwrap().len() == SHARDS as usize
    });
    assert_eq!(under_way.lock().unwrap().0.len(), 4, "at once");
    // None of them waited for: a Node is ready while its Replicas are sent Shard snapshots.
    until(Duration::from_secs(10), "not ready", || {
        readyz(&nodes[2]).0 == StatusCode::OK
    });
    let primary = |s: &ShardIdentity| led(&nodes, *s);
    let at: Vec<u64> = (shards.iter())
        .map(|s| metrics(&nodes[primary(s)], *s).0)
        .collect();
    let committed = || {
        let on = |(s, at): (&ShardIdentity, &u64)| metrics(&nodes[primary(s)], *s).0 >= at + 40;
        shards.iter().zip(&at).all(on)
    };
    let kept = || {
        let of = |s: &ShardIdentity| {
            let (last, purged) = metrics(&nodes[primary(s)], *s);
            last - purged
        };
        shards.iter().map(of).collect::<Vec<u64>>()
    };
    // Those that wait purge as they commit on; a held one keeps every entry since.
    let since = Instant::now();
    while !committed() || kept().iter().filter(|k| **k <= 48).count() != 2 {
        assert!(since.elapsed() < Duration::from_secs(40), "{:?}", kept());
        all = write(&nodes[0], all);
    }
    println!("held for {:?}, kept {:?}", since.elapsed(), kept());
    assert_eq!(under_way.lock().unwrap().0.len(), 4);
    held.store(false, Ordering::SeqCst);
    until(Duration::from_secs(120), "each installed", || {
        (shards.iter()).all(|s| generation_on(&nodes[2], *s) == Some(1))
    });
    assert_eq!(under_way.lock().unwrap().1, 4, "at once");
    let found = |i: u64| {
        let pk = format!("pk-{i}");
        let of = |s: &ShardIdentity| replica_on(&nodes[2], *s).shard();
        let mut of = shards.iter().filter_map(of);
        of.any(|shard| shard.get(pk.as_bytes()).unwrap().is_some())
    };
    until(Duration::from_secs(60), "every write there", || {
        (0..all).all(found)
    });
}

/// Field `key` of map `of`.
fn field(of: &ciborium::Value, key: &str) -> Option<ciborium::Value> {
    let fields = of.as_map()?;
    let (_, value) = fields.iter().find(|(k, _)| k.as_text() == Some(key))?;
    Some(value.clone())
}

/// The Shard that `request` transfers a Shard snapshot to, if it does: an ask for its turn, a chunk
/// or its end.
fn transfer_to(request: &[u8]) -> Option<u64> {
    let call = field(&ciborium::from_reader(request).ok()?, "ShardGroup")?;
    let message = field(&call, "message")?;
    field(&message.as_map()?.first()?.1, "transfer")?;
    u64::try_from(field(&field(&call, "shard")?, "shard_id")?.as_integer()?).ok()
}

/// Whether `request` appends entries to a Shard's Replication WAL, not a heartbeat alone.
fn appends_entries(request: &[u8]) -> bool {
    let entries = || {
        let call = field(&ciborium::from_reader(request).ok()?, "ShardGroup")?;
        let append = field(&field(&call, "message")?, "Append")?;
        Some(field(&append, "entries")?.as_array()?.len())
    };
    entries().is_some_and(|n| n > 0)
}

/// A cluster of 4 Nodes, a Shard of 3 Data Replicas on three of them, whose writes wait `wait` for
/// their ingest limits, within a request deadline of `deadline`; the Shard, and the Node holding
/// none. An election takes 1.2 s at the least.
fn held_back_cluster(
    network: &Arc<InMemoryNetwork>,
    dirs: &[tempfile::TempDir],
    (wait, deadline): (Duration, Duration),
) -> (Vec<Node>, ShardIdentity, usize) {
    let config = |dir: &tempfile::TempDir| {
        let mut config = node_config(dir.path(), deadline);
        config.server.ingest_wait = wait;
        config.server.replication_heartbeat = Duration::from_millis(300);
        config
    };
    let configs: Vec<Config> = dirs.iter().map(config).collect();
    let nodes = cluster_on(network, &configs, |_| Arc::new(RealFs));
    create(&nodes[0], &decl("replicated", 1, 3));
    let c = same(&nodes).collection(1, "replicated").unwrap().clone();
    let holds = &c.shards[0].data_replicas;
    let none = nodes.iter().position(|n| !holds.contains(&n.id())).unwrap();
    for node in &nodes {
        written(node, 0);
    }
    (nodes, c.identity(0), none)
}

/// 300 ms for the ingest limits, of 8 s ([`held_back_cluster`]).
const BRIEFLY: (Duration, Duration) = (Duration::from_millis(300), Duration::from_secs(8));

/// Shuts the Ingest throttle of Shard `identity` on `node`, as its Segments falling behind engages
/// it; or opens it.
fn shut(node: &Node, identity: ShardIdentity, shut: bool) {
    replica_on(node, identity)
        .shard()
        .unwrap()
        .shut_throttle(shut);
}

/// A put of `doc(i)` through `node` under Op id `op`, sent once: its status, its error's code, its
/// `Retry-After`, and how long it took.
fn put_once(node: &Node, i: u64, op: &str) -> (StatusCode, Value, Option<String>, Duration) {
    let (path, since) = (path("replicated", &format!("pk-{i}")), Instant::now());
    let body = doc(i).to_string();
    let headers = [("Op-Id", op)];
    let sent = send_once_as(
        &node.api,
        Some(MANAGEMENT_KEY),
        "PUT",
        &path,
        &headers,
        &body,
    );
    let (status, headers, answer) = runtime().block_on(sent);
    let after = headers.get("retry-after");
    let after = after.map(|v| v.to_str().unwrap().to_owned());
    (
        status,
        answer["error"]["code"].clone(),
        after,
        since.elapsed(),
    )
}

/// thoth-ng-5eyq.129: a write to a replicated Shard whose Primary Replica's Ingest throttle holds
/// it back waits there for its ingest wait, then is answered 429 with `Retry-After`, through any
/// Node, its Primary Replica's, another's and one holding none; nothing of it is written. Sent
/// again under an Op id written before, it is answered at once; a Delete job is not held back; and
/// once the throttle opens within its wait, a write goes on. Fails with the throttle not waited
/// for, every write answered 200; and, through the Node holding none, with that wait, longer than
/// an election here, taken for a Primary Replica that does not answer: 504.
#[test]
fn a_replicated_write_waits_for_its_ingest_throttle_through_any_node_then_is_429() {
    let network = InMemoryNetwork::new(0, Faults::default());
    let dirs: Vec<_> = (0..4).map(|_| tempfile::tempdir().unwrap()).collect();
    let wait = Duration::from_secs(2);
    let limits = (wait, Duration::from_secs(8));
    let (nodes, identity, _) = held_back_cluster(&network, &dirs, limits);
    let (status, ..) = put_once(&nodes[0], 1, "op-before");
    assert_eq!(status, StatusCode::OK);
    let p = led(&nodes, identity);
    shut(&nodes[p], identity, true);
    for (n, node) in nodes.iter().enumerate() {
        let (status, code, after, took) = put_once(node, 2, &format!("op-{n}"));
        assert_eq!(
            (status, &code),
            (StatusCode::TOO_MANY_REQUESTS, &json!("backpressure"))
        );
        assert_eq!(after.as_deref(), Some("1"));
        assert!(took >= wait, "{took:?} through Node {n}");
        let (status, ..) = put_once(node, 1, "op-before");
        assert_eq!(status, StatusCode::OK, "sent again through Node {n}");
    }
    runtime().block_on(async {
        let documents = [2, 3].map(|i| {
            let mut document = doc(i);
            document["pk"] = json!(format!("pk-{i}"));
            document
        });
        let body = json!({ "documents": documents }).to_string();
        let path = format!("{COLLECTIONS}/replicated/documents");
        let (key, headers) = (Some(MANAGEMENT_KEY), [("Op-Id", "op-batch")]);
        let sent = send_once_as(&nodes[0].api, key, "POST", &path, &headers, &body).await;
        assert_eq!(sent.0, StatusCode::TOO_MANY_REQUESTS, "{}", sent.2);
        assert_eq!(
            get(&nodes[0], "replicated", 2).await.0,
            StatusCode::NOT_FOUND
        );
        let job = json!({ "filter": { "all": true } }).to_string();
        let path = format!("{COLLECTIONS}/replicated/delete-jobs");
        let (status, _, answer) =
            send_once_as(&nodes[0].api, key, "POST", &path, &[("Op-Id", "job")], &job).await;
        assert!(status.is_success(), "{status}: {answer}");
    });
    std::thread::scope(|s| {
        let waits = s.spawn(|| put_once(&nodes[(p + 1) % 4], 4, "op-waits"));
        std::thread::sleep(Duration::from_millis(100));
        shut(&nodes[p], identity, false);
        assert_eq!(waits.join().unwrap().0, StatusCode::OK);
    });
}

/// thoth-ng-5eyq.129: a write's first try is proposed and its answer lost, its Primary Replica cut
/// off from the others then, and the one they elect holds it back: it is never told 429, which
/// would say that nothing was proposed, but sent again until nine tenths of the request deadline,
/// then answered 504, its outcome unknown; sent again under its Op id once the throttle opens, it
/// is written once. One whose every refusal says that it was not proposed is told 429. Fails with
/// the 429 of a later try passed on, and with the last try, cut off in its wait, moving the route.
#[test]
fn a_write_whose_first_answer_was_lost_is_answered_504_never_429_while_it_is_held_back() {
    let network = InMemoryNetwork::new(0, Faults::default());
    let dirs: Vec<_> = (0..4).map(|_| tempfile::tempdir().unwrap()).collect();
    let (nodes, identity, none) = held_back_cluster(&network, &dirs, BRIEFLY);
    let p = led(&nodes, identity);
    let others: Vec<usize> = (0..4).filter(|&n| n != p && n != none).collect();
    for &n in &others {
        shut(&nodes[n], identity, true);
    }
    let (cut, lost) = (Arc::clone(&network), Arc::new(AtomicU64::new(0)));
    let (from, to) = (nodes[p].id(), others.iter().map(|&n| nodes[n].id()));
    let (to, was) = (to.collect::<Vec<_>>(), Arc::clone(&lost));
    wrap(&network, from, move |handler| {
        Arc::new(move |request: Vec<u8>| {
            let (handler, cut) = (Arc::clone(&handler), Arc::clone(&cut));
            let first = shard_op(&request).as_deref() == Some("Append")
                && was.fetch_add(1, Ordering::SeqCst) == 0;
            let to = to.clone();
            Box::pin(async move {
                if !first {
                    return handler(request).await;
                }
                for other in to {
                    cut.partition(&from.to_string(), &other.to_string());
                }
                tokio::spawn(handler(request));
                // Its answer is lost.
                Vec::new()
            })
        })
    });
    let (status, code, _, took) = put_once(&nodes[none], 7, "op-lost");
    let reached = lost.load(Ordering::SeqCst);
    assert!(reached > 0, "its first try reached another Node");
    assert_eq!(
        (status, &code),
        (StatusCode::GATEWAY_TIMEOUT, &json!("deadline"))
    );
    assert!(
        took > Duration::from_secs(6),
        "answered after {took:?} of 8 s"
    );
    // Nothing of this one was proposed anywhere, and each refusal says so. It goes straight to the
    // Primary Replica that held the other back: its last try, cut off within its wait, moved no
    // route.
    let (status, code, after, _) = put_once(&nodes[none], 8, "op-new");
    assert_eq!(
        (status, &code),
        (StatusCode::TOO_MANY_REQUESTS, &json!("backpressure"))
    );
    assert!(after.is_some());
    assert_eq!(
        lost.load(Ordering::SeqCst),
        reached,
        "sent to the one cut off"
    );
    network.heal();
    for &n in &others {
        shut(&nodes[n], identity, false);
    }
    let sent = || put(&nodes[none], "replicated", 7, "op-lost");
    let (status, first) = runtime().block_on(until_ok(Duration::from_secs(30), sent));
    assert_eq!(status, StatusCode::OK, "{first}");
    let (_, again) = runtime().block_on(sent());
    assert_eq!(first["seq"], again["seq"], "written once");
    let (status, _) = runtime().block_on(get(&nodes[none], "replicated", 7));
    assert_eq!(status, StatusCode::OK);
}

/// thoth-ng-5eyq.129: a write proposed through its Primary Replica's own Node, which the others take
/// no entry from, and which is cut off from them once its log holds the write, and steps down: it refuses it itself as of unknown outcome, the one sign that it
/// was proposed, the others not reached. The one they elected holds it back once the cut heals, and
/// it is answered 504. Fails with that refusal taken for one that says it was not proposed: 429.
#[test]
fn a_write_its_primary_replica_stepped_down_with_is_answered_504_never_429_while_it_is_held_back() {
    let network = InMemoryNetwork::new(0, Faults::default());
    let dirs: Vec<_> = (0..4).map(|_| tempfile::tempdir().unwrap()).collect();
    let limits = (BRIEFLY.0, Duration::from_secs(16));
    let (nodes, identity, none) = held_back_cluster(&network, &dirs, limits);
    let p = led(&nodes, identity);
    let others: Vec<usize> = (0..4).filter(|&n| n != p && n != none).collect();
    // Heartbeats reach them: its lease holds, however long the write takes to be proposed.
    let taken: Vec<(Uuid, Handler)> = (others.iter())
        .map(|&n| {
            shut(&nodes[n], identity, true);
            let id = nodes[n].id();
            let saved = wrap(&network, id, |handler| {
                Arc::new(move |request: Vec<u8>| match appends_entries(&request) {
                    true => Box::pin(async { Vec::new() }),
                    false => handler(request),
                })
            });
            (id, saved)
        })
        .collect();
    let logged = || {
        let m = replica_on(&nodes[p], identity).raft().metrics();
        let last = m.borrow_watched().last_log_index;
        last
    };
    let before = logged();
    std::thread::scope(|s| {
        let write = s.spawn(|| put_once(&nodes[p], 7, "op-unknown"));
        until(Duration::from_secs(10), "proposed", || logged() > before);
        for &n in &others {
            network.partition(&nodes[p].id().to_string(), &nodes[n].id().to_string());
        }
        for (id, saved) in taken {
            restore(&network, id, saved);
        }
        // It steps down 3.6 s after the last answer of a majority.
        std::thread::sleep(Duration::from_millis(5_500));
        assert!(!write.is_finished(), "{:?}", write.join());
        network.heal();
        let (status, code, ..) = write.join().unwrap();
        assert_eq!(
            (status, &code),
            (StatusCode::GATEWAY_TIMEOUT, &json!("deadline"))
        );
    });
}

/// thoth-ng-5eyq.129: a write whose router finds its Primary Replica's Node gone, no connection to
/// it made, was not proposed there: held back by the next Primary Replica, it is told 429 after its
/// wait. Fails with a Node not reached taken for one that did not answer: 504 at nine tenths of the
/// request deadline.
#[test]
fn a_write_that_finds_its_primary_replica_s_node_gone_is_told_429_once_the_next_holds_it_back() {
    let network = InMemoryNetwork::new(0, Faults::default());
    let dirs: Vec<_> = (0..4).map(|_| tempfile::tempdir().unwrap()).collect();
    let (mut nodes, identity, none) = held_back_cluster(&network, &dirs, BRIEFLY);
    let through = nodes[none].id();
    let gone = nodes.remove(led(&nodes, identity));
    for node in nodes.iter().filter(|n| n.id() != through) {
        shut(node, identity, true);
    }
    network.stop(&gone.id().to_string());
    stop(gone);
    let through = nodes.iter().find(|n| n.id() == through).unwrap();
    let (status, code, after, _) = put_once(through, 7, "op-gone");
    assert_eq!(
        (status, &code),
        (StatusCode::TOO_MANY_REQUESTS, &json!("backpressure"))
    );
    assert!(after.is_some());
}

/// thoth-ng-5eyq.129: a write's first try is answered so, and its Primary Replica holds back every
/// later one: only a refusal that says itself that nothing was proposed lets it be told 429. An
/// answer lost, and a refusal that does not say, leave its outcome unknown: 504. Fails with either
/// taken for not proposed.
#[test]
fn only_a_refusal_that_says_so_counts_a_write_as_not_proposed() {
    let network = InMemoryNetwork::new(0, Faults::default());
    let dirs: Vec<_> = (0..4).map(|_| tempfile::tempdir().unwrap()).collect();
    let (nodes, identity, none) = held_back_cluster(&network, &dirs, BRIEFLY);
    let p = led(&nodes, identity);
    shut(&nodes[p], identity, true);
    let next = Arc::new(Mutex::new(None::<Vec<u8>>));
    let (from, first) = (nodes[p].id(), Arc::clone(&next));
    wrap(&network, from, move |handler| {
        Arc::new(move |request: Vec<u8>| {
            let append = shard_op(&request).as_deref() == Some("Append");
            match first.lock().unwrap().take_if(|_| append) {
                Some(answer) => Box::pin(async move { answer }),
                None => handler(request),
            }
        })
    });
    let refused = |unproposed| {
        let refusal = ApiError::NotPrimaryReplica {
            shard: identity,
            from,
            leader: None,
            term: 1,
            unproposed,
        };
        let mut answer = Vec::new();
        ciborium::into_writer(&Err::<ShardResponse, _>(refusal), &mut answer).unwrap();
        answer
    };
    let unknown = (StatusCode::GATEWAY_TIMEOUT, json!("deadline"));
    let not_written = (StatusCode::TOO_MANY_REQUESTS, json!("backpressure"));
    for (name, answer, told) in [
        ("lost", Vec::new(), &unknown),
        ("unsaid", refused(false), &unknown),
        ("said", refused(true), &not_written),
    ] {
        *next.lock().unwrap() = Some(answer);
        let (status, code, ..) = put_once(&nodes[none], 9, &format!("op-{name}"));
        assert!(next.lock().unwrap().is_none(), "{name}: not its first try");
        assert_eq!(&(status, code), told, "{name}");
    }
}

/// A Node's Replication WALs are kept within one budget of bytes, of few entries, each of some
/// 1 MiB, where each Shard would keep its last 100,000 (RS5, thoth-ng-5eyq.26.4): the larger is cut
/// and the smaller keeps all it has. So a Data Replica down meanwhile catches up on the smaller
/// from its Replication WAL, and on the larger through a Shard snapshot. Fails with nothing cut,
/// 48 MiB and more held.
#[test]
fn a_node_s_replication_wals_are_kept_within_one_budget_the_largest_cut() {
    const MIB: u64 = 1 << 20;
    const BUDGET: u64 = 24 * MIB;
    let telemetry = global_telemetry();
    let network = InMemoryNetwork::new(0, Faults::default());
    let dirs: Vec<_> = (0..3).map(|_| tempfile::tempdir().unwrap()).collect();
    let config = |dir: &tempfile::TempDir| {
        let mut config = node_config(dir.path(), Duration::from_secs(30));
        config.server.replication_log_bytes = BUDGET;
        config
    };
    let configs: Vec<Config> = dirs.iter().map(config).collect();
    let mut nodes = cluster_on(&network, &configs, |_| Arc::new(RealFs));
    for name in ["small", "large"] {
        create(&nodes[0], &decl(name, 1, 3));
    }
    let catalog = same(&nodes);
    let of = |name: &str| catalog.collection(1, name).unwrap().identity(0);
    let (small, large) = (of("small"), of("large"));
    let gone = nodes.remove(2);
    network.stop(&gone.id().to_string());
    stop(gone);
    let text = "x".repeat(MIB as usize);
    let write = |name: &str, n: u64| {
        for i in 0..n {
            let body = json!({ "fields": { "title": text, "year": i } }).to_string();
            let path = path(name, &format!("pk-{i}"));
            let put = || call(&nodes[0].api, "PUT", &path, &body);
            let (status, written) = runtime().block_on(until_ok(Duration::from_secs(60), put));
            assert_eq!(status, StatusCode::OK, "{written}");
        }
    };
    write("small", 4);
    write("large", 44);
    let log = |node: &Node, shard| replica_on(node, shard).log_bytes();
    until(Duration::from_secs(30), "within the budget", || {
        (nodes.iter()).all(|n| log(n, small) + log(n, large) <= BUDGET)
    });
    for node in &nodes {
        let (small_log, large_log) = (log(node, small), log(node, large));
        println!("{small_log} and {large_log} bytes");
        assert!(small_log > 4 * MIB, "the smaller cut to {small_log}");
        assert!(large_log > 8 * MIB, "the larger cut to {large_log}");
    }
    // Of the process's one recorder, which the Nodes of other tests set too.
    let says = |name: &str, is: &dyn Fn(f64) -> bool| {
        until(Duration::from_secs(30), name, || {
            let metrics = telemetry.snapshot().prometheus();
            let line = metrics.lines().find(|l| l.starts_with(&format!("{name} ")));
            line.is_some_and(|l| is(l.rsplit(' ').next().unwrap().parse().unwrap()))
        })
    };
    says(LOG_BYTES, &|taken| taken > (16 * MIB) as f64);
    says(LOG_BUDGET_BYTES, &|budget| budget == BUDGET as f64);
    nodes.push(up(Arc::new(RealFs), &configs[2], &network));
    until(Duration::from_secs(120), "the third Node caught up", || {
        [small, large].iter().all(|&shard| {
            let applied = |n: &Node| {
                let m = replica_on(n, shard).raft().metrics();
                let applied = m.borrow_watched().last_applied;
                applied.map(|l| l.index)
            };
            generation_on(&nodes[2], shard).is_some() && applied(&nodes[2]) >= applied(&nodes[0])
        })
    });
    assert_eq!(generation_on(&nodes[2], small), Some(0), "from the log");
    // Past 1 where a transfer tried while it was gone was overtaken by a cut and started again.
    let installed = generation_on(&nodes[2], large);
    assert!(installed > Some(0), "{installed:?}: a Shard snapshot");
}

/// A Shard of three Data Replicas whose Nodes give their Replication WALs 24 MiB, written in 1 MiB
/// Batches while each message to one of them that `slow` picks takes `each` longer: that Node
/// stopped first, for its Replica to need a Shard snapshot, if `behind`. Its log stays within the
/// budget on each Node all along, but for a segment and what is written until the next look cut it,
/// some 3 s at the rate this machine writes, where it would hold every write since the Shard
/// snapshot, or that the slow Replica lacks. Once the writes are over, the Replica holds all, from a
/// Shard snapshot.
fn the_log_stays_within_its_budget(behind: bool, slow: fn(&[u8]) -> bool, each: Duration) {
    const MIB: u64 = 1 << 20;
    const BUDGET: u64 = 24 * MIB;
    let network = InMemoryNetwork::new(0, Faults::default());
    let dirs: Vec<_> = (0..3).map(|_| tempfile::tempdir().unwrap()).collect();
    let config = |dir: &tempfile::TempDir| {
        let mut config = node_config(dir.path(), Duration::from_secs(30));
        config.server.replication_log_bytes = BUDGET;
        config
    };
    let configs: Vec<Config> = dirs.iter().map(config).collect();
    let mut nodes = cluster_on(&network, &configs, |_| Arc::new(RealFs));
    create(&nodes[0], &decl("replicated", 1, 3));
    let identity = (same(&nodes).collection(1, "replicated").unwrap()).identity(0);
    hand_to(&nodes, 0, identity);
    let text = "x".repeat(MIB as usize);
    // The most any Node held, and when each write was answered.
    let seen = Mutex::new((0, Vec::new()));
    // Four clients at once: more than the slow Node takes, on a machine however busy.
    let write = |nodes: &[Node], from: u64, n: u64| {
        let next = AtomicU64::new(from);
        let client = || loop {
            let i = next.fetch_add(1, Ordering::SeqCst);
            if i >= from + n {
                return;
            }
            let body = json!({ "fields": { "title": text, "year": i } }).to_string();
            let path = path("replicated", &format!("pk-{i}"));
            let put = || call(&nodes[0].api, "PUT", &path, &body);
            let (status, written) = runtime().block_on(until_ok(Duration::from_secs(60), put));
            assert_eq!(status, StatusCode::OK, "{written}");
            let held = nodes.iter().map(|n| replica_on(n, identity).log_bytes());
            let held = held.max().unwrap();
            let mut seen = seen.lock().unwrap();
            seen.0 = seen.0.max(held);
            seen.1.push(Instant::now());
            drop(seen);
            // Nor so many that what is written in 3 s is most of it.
            std::thread::sleep(Duration::from_millis(300));
        };
        std::thread::scope(|s| (0..4).for_each(|_| drop(s.spawn(client))));
    };
    if behind {
        let gone = nodes.remove(2);
        network.stop(&gone.id().to_string());
        stop(gone);
        write(&nodes, 0, 40);
        nodes.push(up(Arc::new(RealFs), &configs[2], &network));
    }
    let saved = wrap(&network, nodes[2].id(), |handler| {
        Arc::new(move |request: Vec<u8>| {
            let (handler, late) = (Arc::clone(&handler), slow(&request));
            Box::pin(async move {
                if late {
                    tokio::time::sleep(each).await;
                }
                handler(request).await
            })
        })
    });
    write(&nodes[..2], 100, 120);
    let (most, at) = seen.into_inner().unwrap();
    let held = most / MIB;
    let in_3_s = |i: usize| {
        let since = at[..=i].iter();
        since
            .filter(|a| at[i] - **a < Duration::from_secs(3))
            .count() as u64
    };
    let written = (0..at.len()).map(in_3_s).max().unwrap();
    let allowed = BUDGET / MIB + 8 + written;
    println!("{held} MiB held of 24, {written} written in 3 s");
    assert!(held <= allowed, "{held} MiB held, {allowed} allowed");
    restore(&network, nodes[2].id(), saved);
    until(Duration::from_secs(120), "the third Node caught up", || {
        let applied = |n: &Node| {
            let running = n.coordinator.groups().running_replicas();
            let (_, replica) = running.into_iter().find(|(i, _)| *i == identity)?;
            let applied = replica.raft().metrics().borrow_watched().last_applied;
            applied.map(|l| l.index)
        };
        applied(&nodes[2]).is_some() && applied(&nodes[2]) == applied(&nodes[0])
    });
    let installed = generation_on(&nodes[2], identity);
    assert!(installed > Some(0), "{installed:?}: a Shard snapshot");
}

/// RS5, thoth-ng-5eyq.26.4: a Shard snapshot taken slower than its Shard's writes fill the budget
/// is given up, not its log let grow for as long as the transfer lasts; the next is sent once the
/// writes ease. Fails with it kept: every write since the snapshot held, 120 MiB.
#[test]
fn a_shard_snapshot_that_would_take_its_shard_s_log_past_the_budget_is_given_up_and_sent_again() {
    let telemetry = global_telemetry();
    let chunk = |r: &[u8]| group_message(r).as_deref() == Some("SnapshotChunk");
    the_log_stays_within_its_budget(true, chunk, Duration::from_millis(700));
    let metrics = telemetry.snapshot().prometheus();
    let line = metrics.lines().find(|l| l.starts_with(SNAPSHOTS_GIVEN_UP));
    assert!(line.is_some(), "counted");
}

/// RS5, thoth-ng-5eyq.26.4: a Data Replica that answers, slower than its Shard is written, is
/// refused the entries its Primary Replica's Node has no more room for, and sent a Shard snapshot.
/// Fails with it sent them: openraft purges none it lacks, and the log holds them all.
#[test]
fn a_data_replica_slower_than_its_shard_s_writes_does_not_take_its_log_past_the_budget() {
    let entries = |r: &[u8]| r.len() > 1 << 19 && group_message(r).as_deref() == Some("Append");
    the_log_stays_within_its_budget(false, entries, Duration::from_millis(700));
}

/// RS5, thoth-ng-5eyq.26.4: a Node looks at its Replication WALs once a second while cuts wait for
/// its disk, here 5 s each, as no Manifest is published and so no snapshot built to cut behind: so a
/// rate stays on a Shard's writes no longer than a transfer needs it, as one set by hand here.
/// Fails with the looks waiting for the cuts.
#[test]
fn the_logs_are_looked_at_each_second_while_their_cuts_wait_for_the_disk() {
    const MIB: u64 = 1 << 20;
    let network = InMemoryNetwork::new(0, Faults::default());
    let dirs: Vec<_> = (0..3).map(|_| tempfile::tempdir().unwrap()).collect();
    let config = |dir: &tempfile::TempDir| {
        let mut config = node_config(dir.path(), Duration::from_secs(30));
        config.server.replication_log_bytes = 24 * MIB;
        config
    };
    let configs: Vec<Config> = dirs.iter().map(config).collect();
    let disk = Arc::new(HeldFs::default());
    let nodes = cluster_on(&network, &configs, |i| match i {
        0 => Arc::new(Held(Arc::clone(&disk))),
        _ => Arc::new(RealFs),
    });
    let _released = Releases(Arc::clone(&disk));
    create(&nodes[0], &decl("replicated", 1, 3));
    let c = same(&nodes).collection(1, "replicated").unwrap().clone();
    hand_to(&nodes, 0, c.identity(0));
    let shard = (dirs[0].path().join("collections"))
        .join(c.id.to_string())
        .join(format!("shard-{}", c.shards[0].shard_id));
    assert!(shard.join("CURRENT").is_file(), "{shard:?}");
    disk.hold(shard.join("CURRENT.tmp"));
    let (replica, text) = (
        replica_on(&nodes[0], c.identity(0)),
        "x".repeat(MIB as usize),
    );
    for i in 0..28 {
        let body = json!({ "fields": { "title": text, "year": i } }).to_string();
        let path = path("replicated", &format!("pk-{i}"));
        let put = || call(&nodes[0].api, "PUT", &path, &body);
        let (status, written) = runtime().block_on(until_ok(Duration::from_secs(60), put));
        assert_eq!(status, StatusCode::OK, "{written}");
    }
    let over = || replica.log_bytes() > 24 * MIB;
    until(Duration::from_secs(30), "no cut begun", || {
        !disk.waited.lock().unwrap().is_empty()
    });
    for _ in 0..4 {
        let any = thoth_replication::group::Writes {
            bytes: 1e9,
            entries: 1e9,
        };
        replica.slow_writes(Some(any));
        let lifted = || replica.slowed().is_none();
        until(Duration::from_secs(3), "not looked at", lifted);
    }
    assert!(over(), "cut meanwhile");
    disk.release();
    until(Duration::from_secs(30), "never cut", || !over());
}

/// RS5, thoth-ng-5eyq.26.4: a Shard snapshot whose Shard's log passes its share is given up at the next
/// look, while another Shard's cut waits 5 s for its disk. Fails with none given up while a cut runs.
#[test]
fn a_shard_snapshot_is_given_up_in_time_while_another_shard_s_cut_waits_for_the_disk() {
    const MIB: u64 = 1 << 20;
    let network = InMemoryNetwork::new(0, Faults::default());
    let dirs: Vec<_> = (0..3).map(|_| tempfile::tempdir().unwrap()).collect();
    let config = |dir: &tempfile::TempDir| {
        let mut config = node_config(dir.path(), Duration::from_secs(30));
        config.server.replication_log_bytes = 24 * MIB;
        // Its writes are not slowed for it.
        config.server.slowing = Some(Duration::ZERO);
        config
    };
    let configs: Vec<Config> = dirs.iter().map(config).collect();
    let disk = Arc::new(HeldFs::default());
    let mut nodes = cluster_on(&network, &configs, |i| match i {
        0 => Arc::new(Held(Arc::clone(&disk))),
        _ => Arc::new(RealFs),
    });
    let _released = Releases(Arc::clone(&disk));
    let [sent, held] = ["sent", "held"].map(|name| {
        create(&nodes[0], &decl(name, 1, 3));
        let c = same(&nodes).collection(1, name).unwrap().clone();
        hand_to(&nodes, 0, c.identity(0));
        c
    });
    let replica = |c: &Collection| replica_on(&nodes[0], c.identity(0));
    let (sent, other) = (replica(&sent), (replica(&held), &held));
    let (api, text) = (nodes[0].api.clone(), "x".repeat(MIB as usize));
    let put = |name: &str, i: u64| {
        let (api, path) = (api.clone(), path(name, &format!("pk-{i}")));
        let body = json!({ "fields": { "title": text, "year": i } }).to_string();
        async move {
            let put = || call(&api, "PUT", &path, &body);
            let (status, written) = until_ok(Duration::from_secs(60), put).await;
            assert_eq!(status, StatusCode::OK, "{written}");
        }
    };
    let gone = nodes.remove(2);
    network.stop(&gone.id().to_string());
    stop(gone);
    // Past the budget, so that it is cut before what the third Node lacks.
    for i in 0..40 {
        runtime().block_on(put("sent", i));
    }
    nodes.push(up(Arc::new(RealFs), &configs[2], &network));
    wrap(&network, nodes[2].id(), |handler| {
        Arc::new(move |request: Vec<u8>| {
            let handler = Arc::clone(&handler);
            let chunk = group_message(&request).as_deref() == Some("SnapshotChunk");
            Box::pin(async move {
                if chunk {
                    tokio::time::sleep(Duration::from_secs(1)).await;
                }
                handler(request).await
            })
        })
    });
    let under_way = || !sent.sending().is_empty();
    until(Duration::from_secs(60), "no transfer began", under_way);
    // The other Shard's log past the level, with no Manifest published and so no snapshot to cut
    // behind: its cut waits for one from the next look on, for 5 s.
    let (other, c) = other;
    let shard = (dirs[0].path().join("collections"))
        .join(c.id.to_string())
        .join(format!("shard-{}", c.shards[0].shard_id));
    assert!(shard.join("CURRENT").is_file(), "{shard:?}");
    disk.hold(shard.join("CURRENT.tmp"));
    let write = |name: &str, n: std::ops::Range<u64>| {
        let writes = n.map(|i| put(name, i));
        runtime().block_on(futures_util::future::join_all(writes));
    };
    // Each look lifts a rate set by hand, and then gives up.
    let look = || {
        let any = thoth_replication::group::Writes {
            bytes: 1e9,
            entries: 1e9,
        };
        other.slow_writes(Some(any));
        let lifted = || other.slowed().is_none();
        until(Duration::from_secs(10), "no look", lifted);
    };
    write("held", 0..16);
    look();
    assert!(under_way(), "given up before its log is past its share");
    // All of it after the snapshot.
    write("sent", 100..124);
    look();
    until(Duration::from_millis(500), "sent still", || !under_way());
    assert!(other.log_bytes() > 15 * MIB, "no cut waited");
    disk.release();
}

/// A Shard of three Data Replicas written until the first segment of Node `p`'s Replication WAL,
/// that of its large writes, has its index (thoth-ng-5eyq.26.4).
struct Indexed {
    network: Arc<InMemoryNetwork>,
    configs: Vec<Config>,
    /// In their order, but `down` while it is stopped.
    nodes: Vec<Node>,
    ids: Vec<Uuid>,
    identity: ShardIdentity,
    p: usize,
    down: usize,
    writes: u64,
    /// The segment, and its index.
    segment: PathBuf,
    index: PathBuf,
    _dirs: Vec<tempfile::TempDir>,
}

impl Indexed {
    /// With a Node stopped before the writes if `down`, which then lacks them.
    fn new(down: bool) -> Self {
        let network = InMemoryNetwork::new(0, Faults::default());
        let dirs: Vec<_> = (0..3).map(|_| tempfile::tempdir().unwrap()).collect();
        let config = |dir: &tempfile::TempDir| {
            let mut config = node_config(dir.path(), Duration::from_secs(30));
            // Segments of 2 MiB once its first look sets them, and none cut.
            config.server.replication_log_bytes = 8 << 20;
            config
        };
        let configs: Vec<Config> = dirs.iter().map(config).collect();
        let nodes = cluster_on(&network, &configs, |_| Arc::new(RealFs));
        create(&nodes[0], &decl("replicated", 1, 3));
        let c = same(&nodes).collection(1, "replicated").unwrap().clone();
        let identity = c.identity(0);
        let p = led(&nodes, identity);
        let wal = (dirs[p].path().join("collections").join(c.id.to_string())).join("shard-1/wal");
        let first = wal.join(format!("{:020}.segment", 1));
        let mut this = Self {
            ids: nodes.iter().map(Node::id).collect(),
            network,
            configs,
            nodes,
            identity,
            p,
            down: (p + 1) % 3,
            writes: 0,
            index: first.with_extension("index"),
            segment: first,
            _dirs: dirs,
        };
        if down {
            this.stop(this.down);
        }
        // Until it is sealed and the Replication checkpoint covers it.
        while this.writes < 6 || !this.index.exists() {
            assert!(this.writes < 500, "its first segment has no index");
            this.write(0);
        }
        this
    }

    fn text(i: u64) -> String {
        format!("{i} {}", "x".repeat(if i < 6 { 1 << 20 } else { 1 }))
    }

    fn write(&mut self, through: usize) {
        let i = self.writes;
        let body = json!({ "fields": { "title": Self::text(i), "year": i } }).to_string();
        let path = path("replicated", &format!("pk-{i}"));
        let put = || call(&self.nodes[through].api, "PUT", &path, &body);
        let (status, written) = runtime().block_on(until_ok(Duration::from_secs(60), put));
        assert_eq!(status, StatusCode::OK, "{written}");
        self.writes += 1;
    }

    /// Where Node `k` is among `nodes`.
    fn at(&self, k: usize) -> usize {
        (self.nodes.iter().position(|n| n.id() == self.ids[k])).expect("it runs")
    }

    fn stop(&mut self, k: usize) {
        let node = self.nodes.remove(self.at(k));
        self.network.stop(&self.ids[k].to_string());
        stop(node);
    }

    /// Node `k`, the only one stopped, again.
    fn start(&mut self, k: usize) {
        let node = up(Arc::new(RealFs), &self.configs[k], &self.network);
        self.nodes.insert(k, node);
    }

    /// Changes byte `at` of the segment.
    fn damage(&self, at: impl FnOnce(&[u8]) -> usize) {
        let mut bytes = std::fs::read(&self.segment).unwrap();
        let at = at(&bytes);
        bytes[at] ^= 1;
        std::fs::write(&self.segment, &bytes).unwrap();
    }

    /// Waits until Node `p` rebuilt its Replica and every Replica applied as much, no Node
    /// stopping; then every write reads back through each, as the Primary Replica.
    fn rebuilt_and_whole(&self) {
        let applied = |n: &Node| {
            let running = n.coordinator.groups().running_replicas();
            let (_, replica) = (running.into_iter()).find(|(i, _)| *i == self.identity)?;
            let applied = replica.raft().metrics().borrow_watched().last_applied;
            applied.map(|l| l.index)
        };
        until(Duration::from_secs(120), "rebuilt and caught up", || {
            let all: BTreeSet<_> = self.nodes.iter().map(applied).collect();
            let rebuilding = self.nodes[self.p].coordinator.rebuilding();
            rebuilding.is_empty() && all.len() == 1 && !all.contains(&None)
        });
        for (k, node) in self.nodes.iter().enumerate() {
            assert!(node.coordinator.stopping().is_none(), "Node {k}");
            hand_to(&self.nodes, k, self.identity);
            runtime().block_on(async {
                for i in 0..self.writes {
                    let get = || get(node, "replicated", i);
                    let (status, found) = until_ok(Duration::from_secs(60), get).await;
                    assert_eq!(status, StatusCode::OK, "pk-{i} through Node {k}");
                    let title = &found["fields"]["title"];
                    assert_eq!(*title, json!(Self::text(i)), "pk-{i}, Node {k}");
                }
            });
        }
    }
}

/// A byte damaged on disk in a segment of the Primary Replica's Replication WAL that its index
/// stands for, and that a Data Replica down meanwhile needs (thoth-ng-5eyq.26.4). It is found as the
/// entry is read to be sent, which sends nothing: the Primary Replica's group stops there, and its
/// Node with it, the index gone. Another leads, and the one that was down catches up from it. The
/// Node started again reads the segment whole, finds its Replica's state lost, and rebuilds it from
/// the others, and serves on. Every acknowledged write reads back through each of the three. Fails
/// with the index kept: the Node opens on it again, its Replica not lost.
#[test]
fn damage_in_an_indexed_segment_stops_its_node_once_and_its_replica_is_rebuilt_at_the_restart() {
    let mut t = Indexed::new(true);
    let (p, down) = (t.p, t.down);
    // An election since its first writes may have moved the role: the damage is for who sends.
    hand_to(&t.nodes, t.at(p), t.identity);
    t.damage(|bytes| bytes.len() / 2);
    t.start(down);
    until(Duration::from_secs(60), "the damage stops its Node", || {
        t.nodes[p].coordinator.stopping().is_some()
    });
    assert!(!t.index.exists(), "its index stays");
    // The two others go on, the one that was down caught up from the other.
    t.stop(p);
    t.write(0);
    t.start(p);
    t.rebuilt_and_whole();
}

/// The first entry of a Replication WAL damaged on disk while its Node was down, in a segment whose
/// index stands for it: the open does not read it, and openraft does as the Replica's Raft starts
/// (thoth-ng-5eyq.26.4). That is the Replica's state lost, as where the open finds the damage: its
/// Node is ready, naming the Shard among those it rebuilds, and rebuilds it. Fails where it is taken
/// for a disk that failed: the Node lists its Shard not open and is not ready, and nothing rebuilds
/// it until the Node starts again.
#[test]
fn damage_openraft_finds_as_it_starts_in_an_indexed_segment_has_its_replica_rebuilt_at_once() {
    let mut t = Indexed::new(false);
    let p = t.p;
    t.stop(p);
    // The last byte of the segment's second record, after its BEGIN: the log's first entry.
    let after = |bytes: &[u8], at: usize| {
        at + 8 + u32::from_le_bytes(bytes[at..at + 4].try_into().unwrap()) as usize
    };
    t.damage(|bytes| after(bytes, after(bytes, 0)) - 1);
    t.start(p);
    // Not ready while it reads the log back, and never for a Shard that did not open. Named by any
    // answer, as the rebuild may not have begun by the first that is ready, or have ended.
    let mut cause = None;
    until(
        Duration::from_secs(60),
        "ready, its Replica rebuilt",
        || {
            let (status, ready) = readyz(&t.nodes[p]);
            assert_eq!(ready["not_open"], json!([]), "{ready}");
            let named = ready["rebuilding"][0]["cause"].as_str();
            cause = cause.take().or(named.map(str::to_owned));
            status == StatusCode::OK && cause.is_some()
        },
    );
    let cause = cause.unwrap();
    assert!(cause.contains("holds no entry"), "{cause}");
    t.write(0);
    t.rebuilt_and_whole();
}

/// A Data Replica behind the retained Replication WAL takes 11 s over the first chunk of a Shard
/// snapshot, as one whose disk is slow, longer than an answer is waited for, while its group
/// commits past what it retains again and again. The purge is held from the capture on, so the
/// Replica installs that one and catches up from the Replication WAL, sent no other (RS5,
/// thoth-ng-5eyq.126). Fails with the purge let go of as the chunk is not answered: overtaken, it
/// is sent another.
#[test]
fn a_receiver_slow_to_take_its_first_chunk_is_not_overtaken() {
    const SLOW: Duration = Duration::from_secs(11);
    let network = InMemoryNetwork::new(0, Faults::default());
    let dirs: Vec<_> = (0..3).map(|_| tempfile::tempdir().unwrap()).collect();
    let (mut nodes, configs, identity) = retaining_cluster(&network, &dirs);
    let p = led(&nodes, identity);
    let (d, to) = ((p + 1) % 3, nodes[(p + 2) % 3].id());
    let at = (d, &configs[d], to);
    behind_the_purge(&network, &mut nodes, at, identity, 10..100, written);
    // When the first chunk of each transfer first came.
    let began = Arc::new(Mutex::new(BTreeMap::<u64, Instant>::new()));
    let came = Arc::clone(&began);
    wrap(&network, nodes[d].id(), move |handler| {
        Arc::new(move |request: Vec<u8>| {
            let (handler, came) = (Arc::clone(&handler), Arc::clone(&came));
            Box::pin(async move {
                if chunk_field(&request, "n") == Some(0) {
                    let transfer = chunk_field(&request, "transfer").unwrap();
                    let first = *(came.lock().unwrap())
                        .entry(transfer)
                        .or_insert_with(Instant::now);
                    tokio::time::sleep_until((first + SLOW).into()).await;
                }
                handler(request).await
            })
        })
    });
    network.heal();
    let primary = led(&nodes, identity);
    let (since, mut i) = (Instant::now(), 100);
    let applied = |n: usize| {
        let m = replica_on(&nodes[n], identity).raft().metrics();
        let applied = m.borrow_watched().last_applied;
        applied.map_or(0, |l| l.index)
    };
    let state = || {
        let sent = began.lock().unwrap().len();
        (generation_on(&nodes[d], identity), sent)
    };
    while state().0 == Some(0) {
        assert!(since.elapsed() < Duration::from_secs(90), "{:?}", state());
        written(&nodes[primary], i);
        i += 1;
    }
    let installed = state();
    println!("{} sent over {i} documents", installed.1);
    assert_eq!(installed, (Some(1), 1), "sent again");
    // Past the purge, were the one installed behind it.
    for i in i..i + 40 {
        written(&nodes[primary], i);
    }
    let all = applied(primary);
    until(Duration::from_secs(60), "caught up", || applied(d) >= all);
    assert_eq!(state(), installed, "overtaken once installed");
}

/// `request`, if it carries a chunk of a Shard snapshot, or asks whether one is taken, with `edit`
/// applied to its fields.
fn chunk_edited(
    request: &[u8],
    edit: impl FnOnce(&mut Vec<(ciborium::Value, ciborium::Value)>),
) -> Option<Vec<u8>> {
    use ciborium::Value;
    let mut call: Value = ciborium::from_reader(request).ok()?;
    let Value::Map(call_map) = &mut call else {
        return None;
    };
    let (_, Value::Map(fields)) = call_map.first_mut()? else {
        return None;
    };
    let message = fields
        .iter_mut()
        .find(|(k, _)| k.as_text() == Some("message"));
    let (_, Value::Map(message)) = message? else {
        return None;
    };
    let (name, Value::Map(chunk)) = message.first_mut()? else {
        return None;
    };
    if !matches!(name.as_text(), Some("SnapshotChunk" | "TakesSnapshot")) {
        return None;
    }
    edit(chunk);
    let mut out = Vec::new();
    ciborium::into_writer(&call, &mut out).unwrap();
    Some(out)
}

/// Field `key` of the chunk of a Shard snapshot `request` carries, or of an ask for one, an
/// integer.
fn chunk_field(request: &[u8], key: &str) -> Option<u64> {
    let mut found = None;
    chunk_edited(request, |chunk| {
        let value = chunk.iter().find(|(k, _)| k.as_text() == Some(key));
        found = value.and_then(|(_, v)| u64::try_from(v.as_integer()?).ok());
    })?;
    found
}

/// The chunk of a Shard snapshot `request` carries, field `key` set to `value`.
fn chunk_with(request: &[u8], key: &str, value: ciborium::Value) -> Vec<u8> {
    let set = |chunk: &mut Vec<(ciborium::Value, ciborium::Value)>| {
        let field = chunk.iter_mut().find(|(k, _)| k.as_text() == Some(key));
        field.expect("the field").1 = value;
    };
    chunk_edited(request, set).expect("a chunk")
}

/// `vote`, every term in it 0: behind any vote cast.
fn behind(vote: &ciborium::Value) -> ciborium::Value {
    use ciborium::Value;
    match vote {
        Value::Map(m) => Value::Map(
            m.iter()
                .map(|(k, v)| match k.as_text() {
                    Some("term") => (k.clone(), Value::Integer(0.into())),
                    _ => (k.clone(), behind(v)),
                })
                .collect(),
        ),
        v => v.clone(),
    }
}

/// The refusal `answer`, a Node's answer to a group's message, says, if it is one.
fn refusal(answer: &[u8]) -> Option<String> {
    use ciborium::Value;
    let Ok(Value::Map(answer)) = ciborium::from_reader::<Value, _>(answer) else {
        return None;
    };
    match answer.first() {
        Some((k, Value::Text(why))) if k.as_text() == Some("Err") => Some(why.clone()),
        _ => None,
    }
}

/// A Shard snapshot crossing the Node transport in many chunks to a Data Replica behind the
/// retained Replication WAL, beside which messages are injected: a chunk sent again is answered as
/// the first was, and one out of order and an ask for a turn under a vote behind the Replica's are
/// each refused, and the transfer goes on; another transfer's ask drops it, so its next chunk is
/// refused; the Shard snapshot sent again installs, as the second Replica generation begun,
/// nothing left of the one before.
#[test]
fn a_shard_snapshot_s_chunk_sent_again_is_answered_and_one_out_of_order_under_a_stale_vote_or_of_a_replaced_transfer_refused(
) {
    use ciborium::Value;
    let network = InMemoryNetwork::new(0, Faults::default());
    let dirs: Vec<_> = (0..3).map(|_| tempfile::tempdir().unwrap()).collect();
    let deadline = Duration::from_secs(30);
    let configs = retaining(dirs.iter().map(|d| node_config(d.path(), deadline)));
    let mut nodes = cluster_on(&network, &configs, |_| Arc::new(RealFs));
    create(&nodes[0], &decl("replicated", 1, 3));
    let c = same(&nodes).collection(1, "replicated").unwrap().clone();
    let identity = c.identity(0);
    let write = |node: &Node, i: u64| {
        let put = || put(node, "replicated", i, "");
        let (status, written) = runtime().block_on(until_ok(Duration::from_secs(60), put));
        assert_eq!(status, StatusCode::OK, "{written}");
    };
    for i in 0..10 {
        write(&nodes[i as usize % 3], i);
    }
    let p = led(&nodes, identity);
    let (d, to) = ((p + 1) % 3, nodes[(p + 2) % 3].id());
    behind_the_purge(
        &network,
        &mut nodes,
        (d, &configs[d], to),
        identity,
        10..200,
        write,
    );
    // Each chunk injected, and the refusal it was answered, if any.
    let answers = Arc::new(Mutex::new(Vec::<(&str, Option<String>)>::new()));
    let seen = Arc::clone(&answers);
    wrap(&network, nodes[d].id(), move |handler| {
        let (first, step) = (Arc::new(Mutex::new(None)), Arc::new(AtomicU64::new(0)));
        Arc::new(move |request: Vec<u8>| {
            let (handler, seen) = (Arc::clone(&handler), Arc::clone(&seen));
            let (first, step) = (Arc::clone(&first), Arc::clone(&step));
            let ask = {
                let handler = Arc::clone(&handler);
                move |r: Vec<u8>| {
                    let answer = handler(r);
                    async move { refusal(&answer.await) }
                }
            };
            Box::pin(async move {
                if group_message(&request).as_deref() == Some("TakesSnapshot") {
                    *first.lock().unwrap() = Some(request.clone());
                }
                match (chunk_field(&request, "n"), step.load(Ordering::SeqCst)) {
                    (Some(1), 0) => {
                        step.store(1, Ordering::SeqCst);
                        let answer = handler(request.clone()).await;
                        let again = ask(request.clone()).await;
                        let later = ask(chunk_with(&request, "n", Value::Integer(3.into()))).await;
                        let first: Vec<u8> = first.lock().unwrap().clone().unwrap();
                        let mut vote = None;
                        chunk_edited(&first, |c| {
                            vote = c
                                .iter()
                                .find(|(k, _)| k.as_text() == Some("vote"))
                                .map(|(_, v)| behind(v))
                        });
                        let stale = ask(chunk_with(&first, "vote", vote.unwrap())).await;
                        let mut seen = seen.lock().unwrap();
                        seen.extend([("sent again", again), ("out of order", later)]);
                        seen.push(("under a stale vote", stale));
                        return answer;
                    }
                    (Some(2), 1) => {
                        step.store(2, Ordering::SeqCst);
                        let first: Vec<u8> = first.lock().unwrap().clone().unwrap();
                        let other = chunk_field(&first, "transfer").unwrap() ^ 1;
                        let other = chunk_with(&first, "transfer", Value::Integer(other.into()));
                        let replacing = ask(other).await;
                        let answer = handler(request).await;
                        let replaced = refusal(&answer);
                        let mut seen = seen.lock().unwrap();
                        seen.extend([("replacing", replacing), ("replaced", replaced)]);
                        return answer;
                    }
                    _ => {}
                }
                handler(request).await
            }) as std::pin::Pin<Box<dyn std::future::Future<Output = Vec<u8>> + Send>>
        })
    });
    network.heal();
    until(Duration::from_secs(120), "generation 2 served", || {
        generation_on(&nodes[d], identity) == Some(2)
    });
    let shard = (dirs[d].path().join("collections"))
        .join(c.id.to_string())
        .join("shard-1");
    assert!(shard.join("gen-2").exists());
    assert!(!shard.join("gen-1").exists());
    let answers = answers.lock().unwrap().clone();
    let refused = |what: &str, whys: &[&str]| {
        let answer = answers.iter().find(|(w, _)| *w == what);
        let said = answer.and_then(|(_, r)| r.as_deref());
        let said = said.is_some_and(|r| whys.iter().any(|why| r.contains(why)));
        assert!(said, "{what}: {answers:?}");
    };
    assert!(answers.contains(&("sent again", None)), "{answers:?}");
    refused("out of order", &["where chunk 2 comes next"]);
    refused("under a stale vote", &["behind this Replica's"]);
    assert!(answers.contains(&("replacing", None)), "{answers:?}");
    // The other begun already, or waiting until what was imported of this one is removed.
    refused("replaced", &["not begun here", "given up here"]);
}

/// [`node_config`], its Codebooks of [`LISTS`] lists, trained once the Shards hold 64 vectors,
/// and looked at every fifth of a second.
fn vector_config(dir: &Path, deadline: Duration) -> Config {
    let mut config = node_config(dir, deadline);
    let v = &mut config.engine.vector;
    (v.ivf_list_count, v.max_ivf_lists) = (LISTS, LISTS);
    (v.nprobe, v.max_nprobe) = (LISTS, LISTS);
    v.trainer_interval = Duration::from_millis(200);
    v.training_sample_vectors = 64;
    config.validate().unwrap();
    config
}

fn vector_cluster(
    network: &Arc<InMemoryNetwork>,
    dirs: &[tempfile::TempDir],
    deadline: Duration,
) -> Vec<Node> {
    let configs: Vec<Config> = (dirs.iter())
        .map(|d| vector_config(d.path(), deadline))
        .collect();
    cluster_on(network, &configs, |_| Arc::new(RealFs))
}

/// `vectors`, of `shards` Shards of 3 Data Replicas each, with a text field and a vector field.
fn vectors_decl(shards: u32) -> Value {
    json!({
        "name": "vectors",
        "shards": shards,
        "data_replicas": 3,
        "fields": {
            "title": { "text": {} },
            "embedding": { "vector": { "dims": DIMS, "metric": "l2" } }
        }
    })
}

/// A value from `rng` within `range` of 0.
fn noise(rng: &mut Rng, range: f32) -> f32 {
    (rng.below(2_001) as f32 - 1_000.0) / 1_000.0 * range
}

/// `n` documents `doc-{i}` of `seed`, each titled with three of four words and its vector about
/// one of 16 points.
fn vector_documents(n: usize, seed: u64) -> Vec<Value> {
    const WORDS: [&str; 4] = ["alpha", "beta", "gamma", "delta"];
    let mut rng = Rng::new(seed);
    let centres: Vec<Vec<f32>> = (0..16)
        .map(|_| (0..DIMS).map(|_| noise(&mut rng, 10.0)).collect())
        .collect();
    (0..n)
        .map(|i| {
            let centre = &centres[rng.below(16) as usize];
            let v: Vec<f32> = centre.iter().map(|x| x + noise(&mut rng, 2.0)).collect();
            let title: Vec<&str> = (0..3).map(|_| WORDS[rng.below(4) as usize]).collect();
            let fields = json!({ "title": title.join(" ") });
            json!({ "pk": format!("doc-{i}"), "fields": fields, "vectors": { "embedding": v } })
        })
        .collect()
}

/// The vector `v` of a document as an Engine holds it: rounded to f16, widened back.
fn stored(v: &Value) -> Vec<f32> {
    let values = v.as_array().unwrap().iter();
    let values = values.map(|x| x.as_f64().unwrap() as f32).collect();
    let mut row = Vec::new();
    InlineVector::f32(1, values).widen_row_into(0, &mut row);
    row
}

/// Writes `documents` to `vectors` as one batch through `node`, again as a client does after a
/// 503 or 504: a group may be electing its Primary Replica.
fn write_documents(node: &Node, documents: &[Value]) {
    let body = json!({ "documents": documents }).to_string();
    let path = format!("{COLLECTIONS}/vectors/documents");
    let start = Instant::now();
    loop {
        let (status, answer) = runtime().block_on(call(&node.api, "POST", &path, &body));
        if status == StatusCode::OK {
            return;
        }
        let retryable = [503, 504].contains(&status.as_u16());
        assert!(
            retryable && start.elapsed() < Duration::from_secs(120),
            "{answer}"
        );
        std::thread::sleep(Duration::from_millis(100));
    }
}

/// The Codebook version every Node's Catalog names for `vectors`' vector definition, with that
/// Catalog and its Collection, once there is one.
fn named(nodes: &[Node]) -> (Arc<Catalog>, Collection, CodebookVersion) {
    named_from(nodes, 1)
}

/// [`named`], once it is `version` or later.
fn named_from(nodes: &[Node], version: u64) -> (Arc<Catalog>, Collection, CodebookVersion) {
    let start = Instant::now();
    loop {
        let catalog = same(nodes);
        let c = catalog.collection(1, "vectors").unwrap().clone();
        let named = c.codebooks.values().next().cloned();
        if let Some(named) = named.filter(|n| n.version >= version) {
            return (catalog, c, named);
        }
        assert!(start.elapsed() < Duration::from_secs(120), "{c:?}");
        std::thread::sleep(Duration::from_millis(50));
    }
}

/// Where Node `dir` keeps the file of the Codebook version `named` of `c`.
fn file_of(dir: &Path, c: &Collection, named: &CodebookVersion) -> PathBuf {
    let definition = c.vector_definitions()[0].definition_id();
    let name = format!("{definition}-{}.cbk", named.version);
    dir.join("codebooks").join(c.id.to_string()).join(name)
}

/// The Codebook version each Replica of `c` on `node` holds, 0 for none.
fn held(node: &Node, c: &Collection) -> Vec<u64> {
    let field = c.field_ids.as_ref().unwrap()["embedding"];
    let replicas = node.coordinator.replicas(c.id);
    let installed = replicas.iter().map(|r| r.vector(field).unwrap().codebook());
    installed
        .map(|cb| cb.ok().flatten().map_or(0, |cb| cb.version()))
        .collect()
}

/// Waits until each of `nodes` holds open every Replica of `c` placed on it, each on Codebook
/// version `named`, of its hash.
fn everywhere(nodes: &[Node], c: &Collection, named: &CodebookVersion) {
    let field = c.field_ids.as_ref().unwrap()["embedding"];
    let start = Instant::now();
    loop {
        let on = |node: &Node| {
            let replicas = node.coordinator.replicas(c.id);
            let placed = (c.shards.iter()).filter(|s| s.hosted_on(node.id())).count();
            replicas.len() == placed
                && replicas.iter().all(|r| {
                    let cb = r.vector(field).unwrap().codebook().ok().flatten();
                    cb.is_some_and(|cb| {
                        let hash = *blake3::hash(&cb.encode().unwrap()).as_bytes();
                        (cb.version(), hash) == (named.version, named.hash)
                    })
                })
        };
        if nodes.iter().all(on) {
            return;
        }
        let versions: Vec<_> = nodes.iter().map(|n| held(n, c)).collect();
        assert!(
            start.elapsed() < Duration::from_secs(120),
            "{versions:?}, not v{}",
            named.version
        );
        std::thread::sleep(Duration::from_millis(50));
    }
}

/// Whether every Segment of every Replica of `c` on `nodes` has lists built against `named`.
fn lists_built(nodes: &[Node], c: &Collection, named: &CodebookVersion) -> bool {
    let definition = c.vector_definitions()[0].definition_id();
    nodes.iter().all(|node| {
        node.coordinator.replicas(c.id).iter().all(|replica| {
            let view = replica.shard.search_view();
            let m = view.manifest();
            m.segments.iter().all(|s| {
                let lists = s.indexes.iter().find(|i| i.definition_id == definition);
                lists.is_some_and(|i| {
                    m.codebook_of(i)
                        .is_some_and(|cb| cb.version == named.version)
                })
            })
        })
    })
}

/// Moves the Primary Replica of Shard `identity` to `nodes[to]`, handed over by the one there
/// now, asked again every 2 s until `to` leads: its Replica may still be catching up.
fn lead_on(nodes: &[Node], identity: ShardIdentity, to: usize) {
    let (start, mut asked) = (Instant::now(), None::<Instant>);
    while primary_of(nodes, identity) != Some(to) {
        let again = asked.is_none_or(|at| at.elapsed() > Duration::from_secs(2));
        if let Some(p) = primary_of(nodes, identity).filter(|_| again) {
            let raft = replica_on(&nodes[p], identity).raft().clone();
            let to = nodes[to].id().as_u128();
            let _ = runtime().block_on(raft.trigger().transfer_leader(to));
            asked = Some(Instant::now());
        }
        assert!(start.elapsed() < Duration::from_secs(60), "not handed over");
        std::thread::sleep(Duration::from_millis(20));
    }
}

/// The Primary keys of the hits of `request`, a search of `vectors` through `node`; `None` while
/// a Shard has not indexed all it holds.
fn hits(node: &Node, request: &Value) -> Option<Vec<String>> {
    let (status, found) = search(node, "vectors", request);
    assert_eq!(status, StatusCode::OK, "{found}");
    let freshness = found["freshness"].as_array().unwrap();
    if (freshness.iter()).any(|f| f["indexed_seq"] != f["committed_seq"]) {
        return None;
    }
    let hits = found["hits"].as_array().unwrap().iter();
    Some(hits.map(|h| h["pk"].as_str().unwrap().to_owned()).collect())
}

/// thoth-ng-5eyq.19: a replicated Collection with a vector field gets its first Codebook version,
/// trained by the Node the Catalog's placement names, the lowest Node id among the Data Replicas
/// of its lowest Shard, though each Shard's Primary Replica is elsewhere; it samples each Shard at
/// a Data Replica, and every Replica of every Shard installs the version from its file.
#[test]
fn a_replicated_collection_s_first_codebook_is_trained_by_its_lowest_data_replica_and_every_replica_installs_it(
) {
    let network = InMemoryNetwork::new(0, Faults::default());
    let dirs: Vec<_> = (0..3).map(|_| tempfile::tempdir().unwrap()).collect();
    let nodes = vector_cluster(&network, &dirs, Duration::from_secs(30));
    create(&nodes[0], &vectors_decl(2));
    let catalog = same(&nodes);
    let c = catalog.collection(1, "vectors").unwrap().clone();
    let trainer = catalog.trainer(&c).unwrap();
    assert_eq!(Some(&trainer), c.shards[0].data_replicas.first());
    assert_eq!(c.shards[0].primary_replica, None);
    // Each Shard's Primary Replica is on another Node than the trainer.
    let t = nodes.iter().position(|n| n.id() == trainer).unwrap();
    for at in 0..2 {
        lead_on(&nodes, c.identity(at), (t + 1) % 3);
    }
    write_documents(&nodes[1], &vector_documents(120, 3));
    let (_, c, named) = named(&nodes);
    assert_eq!((named.version, named.node), (1, trainer));
    for at in 0..2 {
        let p = primary_of(&nodes, c.identity(at));
        assert_ne!(p, Some(t), "it moved back");
    }
    // The trainer's file is the one named, and every Node installs it from a copy of it.
    let trained = std::fs::read(file_of(dirs[t].path(), &c, &named)).unwrap();
    assert_eq!(
        (*blake3::hash(&trained).as_bytes(), trained.len() as u64),
        (named.hash, named.bytes)
    );
    everywhere(&nodes, &c, &named);
    for dir in &dirs {
        let copied = std::fs::read(file_of(dir.path(), &c, &named)).unwrap();
        assert_eq!(copied, trained);
    }
    // Nothing else trained one: the Catalog changes no more.
    std::thread::sleep(Duration::from_secs(1));
    assert_eq!(same(&nodes).collection(1, "vectors").unwrap(), &c);
}

/// thoth-ng-5eyq.19: the Node that would train a replicated Collection's first Codebook is lost
/// before it names one: once the Leader counts it down, the next Data Replica of the lowest Shard
/// stands in, and every Replica left installs its version; the Catalog still names the same
/// trainer, nothing elected.
#[test]
fn a_replicated_collection_s_trainer_down_before_its_first_codebook_is_stood_in_for_by_the_next_data_replica(
) {
    let network = InMemoryNetwork::new(0, Faults::default());
    let dirs: Vec<_> = (0..3).map(|_| tempfile::tempdir().unwrap()).collect();
    let mut nodes = vector_cluster(&network, &dirs, Duration::from_secs(30));
    create(&nodes[0], &vectors_decl(1));
    let catalog = same(&nodes);
    let c = catalog.collection(1, "vectors").unwrap().clone();
    let trainer = catalog.trainer(&c).unwrap();
    let next = *c.shards[0].data_replicas.iter().nth(1).unwrap();
    let killed = nodes.remove(nodes.iter().position(|n| n.id() == trainer).unwrap());
    network.stop(&trainer.to_string());
    for node in &nodes {
        network.partition(&trainer.to_string(), &node.id().to_string());
    }
    stop(killed);
    // Until the Leader counts the trainer down, and it alone, before any Replica holds vectors.
    let only_trainer = Some(BTreeSet::from([trainer]));
    until(Duration::from_secs(120), "trainer not counted down", || {
        runtime().block_on(nodes[0].coordinator.down()) == only_trainer
    });
    write_documents(&nodes[0], &vector_documents(120, 5));
    let (catalog, c, first) = named(&nodes);
    assert_eq!((first.version, first.node), (1, next));
    assert_eq!(catalog.trainer(&c), Some(trainer), "a trainer elected");
    everywhere(&nodes, &c, &first);
}

/// thoth-ng-5eyq.19: once each Replica holds the Codebook version named and has indexed every
/// document, a vector search and a hybrid search answer the same documents whichever Data
/// Replica serves them: each Node's in turn, as the Primary Replica of every Shard. A vector search
/// finds every document of the lists it probes, up to ten: two lists of eight may hold fewer.
#[test]
fn a_vector_and_a_hybrid_search_answer_the_same_documents_from_every_replica() {
    let network = InMemoryNetwork::new(0, Faults::default());
    let dirs: Vec<_> = (0..3).map(|_| tempfile::tempdir().unwrap()).collect();
    let nodes = vector_cluster(&network, &dirs, Duration::from_secs(30));
    create(&nodes[0], &vectors_decl(2));
    let documents = vector_documents(200, 7);
    write_documents(&nodes[0], &documents);
    let (_, c, named) = named(&nodes);
    everywhere(&nodes, &c, &named);
    (0..2).for_each(|s| indexed_everywhere(&nodes, c.identity(s)));
    until(Duration::from_secs(120), "lists not built", || {
        lists_built(&nodes, &c, &named)
    });
    // The list each document is in.
    let file = std::fs::read(file_of(dirs[0].path(), &c, &named)).unwrap();
    let codebook = Codebook::decode(&file).unwrap();
    let placed: Vec<u32> = (documents.iter())
        .map(|d| codebook.assign(&stored(&d["vectors"]["embedding"])))
        .collect();
    // Queries about five documents, probing two lists of eight, and how many hits each has.
    let (mut rng, mut expected) = (Rng::new(11), Vec::new());
    let requests: Vec<Value> = (0..5)
        .flat_map(|i| {
            let v = documents[i * 40]["vectors"]["embedding"]
                .as_array()
                .unwrap();
            let q: Vec<f32> = (v.iter())
                .map(|x| x.as_f64().unwrap() as f32 + noise(&mut rng, 1.0))
                .collect();
            let vector = json!({ "field": "embedding", "values": q, "nprobe": 2 });
            let lists = codebook.nearest_lists(&q, 2);
            let probed = placed.iter().filter(|l| lists.contains(l)).count();
            expected.extend([probed.min(10), 10]);
            [
                json!({ "vector": vector, "top_k": 10 }),
                json!({ "text": { "query": "alpha" }, "vector": vector, "top_k": 10 }),
            ]
        })
        .collect();
    let mut answers = Vec::new();
    for at in 0..3 {
        for s in 0..2 {
            lead_on(&nodes, c.identity(s), at);
        }
        let start = Instant::now();
        let answer = loop {
            let through = &nodes[(at + 1) % 3];
            let found: Option<Vec<Vec<String>>> =
                requests.iter().map(|r| hits(through, r)).collect();
            if let Some(found) = found {
                break found;
            }
            assert!(start.elapsed() < Duration::from_secs(60), "never indexed");
            std::thread::sleep(Duration::from_millis(100));
        };
        for s in 0..2 {
            let p = primary_of(&nodes, c.identity(s));
            assert_eq!(p, Some(at), "moved meanwhile");
        }
        let found: Vec<usize> = answer.iter().map(Vec::len).collect();
        assert_eq!(found, expected, "{answer:?}");
        answers.push(answer);
    }
    assert_eq!(answers[0], answers[1]);
    assert_eq!(answers[0], answers[2]);
}

/// Whether `request` asks for a chunk of a file another Node offers.
fn file_read(request: &[u8]) -> bool {
    use ciborium::Value;
    match ciborium::from_reader::<Value, _>(request) {
        Ok(Value::Map(call)) => call.first().and_then(|(k, _)| k.as_text()) == Some("FileRead"),
        _ => false,
    }
}

/// Has each of `nodes` refuse every file another Node asks of it while the flag returned is set,
/// and count the search rounds sent to them.
fn hold_files(network: &Arc<InMemoryNetwork>, nodes: &[Node]) -> (Arc<AtomicBool>, Arc<AtomicU64>) {
    let held_back = Arc::new(AtomicBool::new(true));
    let searched = Arc::new(AtomicU64::new(0));
    for node in nodes {
        let (held_back, searched) = (Arc::clone(&held_back), Arc::clone(&searched));
        wrap(network, node.id(), move |handler| {
            Arc::new(move |request: Vec<u8>| {
                if held_back.load(Ordering::SeqCst) && file_read(&request) {
                    let mut refused = Vec::new();
                    ciborium::into_writer(&Err::<(), _>("held back"), &mut refused).unwrap();
                    return Box::pin(std::future::ready(refused));
                }
                if shard_op(&request).as_deref() == Some("Search") {
                    searched.fetch_add(1, Ordering::SeqCst);
                }
                handler(request)
            })
        });
    }
    (held_back, searched)
}

/// A vector search of `vectors` for `values`, its `top_k` 10.
fn vector_search(values: &Value, partial: bool) -> Value {
    let vector = json!({ "field": "embedding", "values": values });
    json!({ "vector": vector, "top_k": 10, "allow_partial": partial })
}

/// thoth-ng-5eyq.19: a Replica that opens after its Collection's Codebook version is named, and
/// cannot copy its file yet, holds no Codebook: as the Primary Replica of its Shard it refuses a
/// vector search's round, saying why, and serves a text search's; a vector search through a Node
/// holding no Replica passes over it for another Data Replica, which answers (thoth-ng-5eyq.11).
/// Once a Node serves the file it installs the version and answers the vector search itself.
#[test]
fn a_replica_without_the_codebook_version_named_refuses_a_vector_search_saying_so_until_it_installs_it(
) {
    let network = InMemoryNetwork::new(0, Faults::default());
    let dirs: Vec<_> = (0..4).map(|_| tempfile::tempdir().unwrap()).collect();
    let deadline = Duration::from_secs(5);
    let mut nodes = vector_cluster(&network, &dirs, deadline);
    create(&nodes[0], &vectors_decl(1));
    let catalog = same(&nodes);
    let c = catalog.collection(1, "vectors").unwrap().clone();
    let (identity, replicas) = (c.identity(0), c.shards[0].data_replicas.clone());
    let trainer = catalog.trainer(&c).unwrap();
    let ids: Vec<Uuid> = nodes.iter().map(Node::id).collect();
    // Node `n` holds no Replica; Node `b` a Data Replica that does not train, and is down while
    // the version is trained.
    let n = ids.iter().position(|id| !replicas.contains(id)).unwrap();
    let b = (1..4).find(|i| *i != n && ids[*i] != trainer).unwrap();
    network.stop(&ids[b].to_string());
    stop(nodes.remove(b));
    let documents = vector_documents(120, 13);
    let through = nodes.iter().position(|node| node.id() == ids[n]).unwrap();
    write_documents(&nodes[through], &documents);
    let (_, c, named) = named(&nodes);
    everywhere(&nodes, &c, &named);
    let (held_back, searched) = hold_files(&network, &nodes);
    // `b` returns and leads its Shard, with no Codebook.
    let config = vector_config(dirs[b].path(), deadline);
    nodes.insert(b, up(Arc::new(RealFs), &config, &network));
    lead_on(&nodes, identity, b);
    until(Duration::from_secs(60), "not open", || {
        held(&nodes[b], &c) == [0]
    });
    let query = &documents[0]["vectors"]["embedding"];
    // Its round of a vector search, asked directly, is refused, saying why.
    refused_for_no_codebook(&network, ids[b], &c, query);
    // A text search through `n` is answered.
    let text = json!({ "text": { "query": "alpha" }, "top_k": 10 });
    until(Duration::from_secs(60), "no text hits", || {
        hits(&nodes[n], &text).is_some_and(|h| !h.is_empty())
    });
    // A vector search through `n` passes over `b` for another Data Replica, which answers.
    let vector = vector_search(query, false);
    for _ in 0..5 {
        let before = searched.load(Ordering::SeqCst);
        let (status, found) = search(&nodes[n], "vectors", &vector);
        assert_eq!(status, StatusCode::OK, "{found}");
        assert_ne!(found["freshness"][0]["replica"], json!(ids[b]), "{found}");
        assert!(searched.load(Ordering::SeqCst) > before, "no round sent");
    }
    assert_eq!(held(&nodes[b], &c), [0]);
    // Served the file, it installs the version and answers a vector search through it, the
    // Primary Replica still.
    held_back.store(false, Ordering::SeqCst);
    until(Duration::from_secs(60), "never answered", || {
        let (status, found) = search(&nodes[b], "vectors", &vector);
        status == StatusCode::OK && found["freshness"][0]["replica"] == json!(ids[b])
    });
    assert_eq!(held(&nodes[b], &c), [1]);
    assert_eq!(primary_of(&nodes, identity), Some(b));
}

/// Node `node`'s round of a vector search of `c`'s Shard 1 for `query`, asked directly, is
/// refused as not eligible, the Replica holding no Codebook while the Catalog names v1.
fn refused_for_no_codebook(
    network: &Arc<InMemoryNetwork>,
    node: Uuid,
    c: &Collection,
    query: &Value,
) {
    let key = Some(blake3::hash(CLUSTER_KEY.as_bytes()));
    let client = ShardClient::new(network.keyed(key).transport("test"), &node.to_string());
    let field = c.field_ids.as_ref().unwrap()["embedding"];
    let values: Vec<f32> = (query.as_array().unwrap().iter())
        .map(|x| x.as_f64().unwrap() as f32)
        .collect();
    let clauses = Clauses {
        text: None,
        vector: Some((field, values, None)),
        filter: None,
        rescore: None,
        top_k: 10,
        active: Some(c.active_ids()),
    };
    let identity = c.identity(0);
    let none = (Vec::new(), Vec::new());
    let searched_once = client.search(vec![identity], vec![0], clauses, true, none);
    match runtime()
        .block_on(searched_once)
        .map(|((mut lists, ..), _)| lists.pop())
    {
        Ok(Some(Err(ApiError::NotEligible { shard, from, why }))) => {
            assert_eq!((shard, from), (identity, node));
            assert!(why.contains("no Codebook") && why.contains("v1"), "{why}");
        }
        other => panic!("{other:?}"),
    }
}

/// A Data Replica down while its Collection's first Codebook version is named and its group
/// commits past the retained Replication WAL, caught up through a Shard snapshot from a Data
/// Replica that could not copy the version yet, holds none in the Replica generation it
/// installed: as its Shard's Primary Replica it refuses a vector search's round, saying so, until
/// its Node copies the version and installs it on that generation, and then answers the search
/// (replication design section 9, "Codebooks"; thoth-ng-5eyq.19, moved here).
#[test]
fn a_data_replica_caught_up_through_a_shard_snapshot_installs_the_codebook_version_named_before_it_is_eligible(
) {
    let network = InMemoryNetwork::new(0, Faults::default());
    let dirs: Vec<_> = (0..3).map(|_| tempfile::tempdir().unwrap()).collect();
    let deadline = Duration::from_secs(10);
    let configs = retaining(dirs.iter().map(|d| vector_config(d.path(), deadline)));
    let mut nodes = cluster_on(&network, &configs, |_| Arc::new(RealFs));
    create(&nodes[0], &vectors_decl(1));
    let catalog = same(&nodes);
    let c = catalog.collection(1, "vectors").unwrap().clone();
    let (identity, trainer) = (c.identity(0), catalog.trainer(&c).unwrap());
    // The trainer leads; `d` and `q` do not train, and no Node serves another a Codebook file.
    let t = nodes.iter().position(|n| n.id() == trainer).unwrap();
    let (d, q) = ((t + 1) % 3, (t + 2) % 3);
    lead_on(&nodes, identity, t);
    let (held_back, _) = hold_files(&network, &nodes);
    let to = nodes[q].id();
    let documents = vector_documents(180, 17);
    let write = |node: &Node, i: u64| {
        let i = i as usize;
        write_documents(node, &documents[2 * i..2 * i + 2]);
    };
    behind_the_purge(
        &network,
        &mut nodes,
        (d, &configs[d], to),
        identity,
        0..90,
        write,
    );
    network.heal();
    let (_, c, named) = named(&nodes);
    assert_eq!(named.version, 1);
    until(Duration::from_secs(120), "generation 1 served", || {
        generation_on(&nodes[d], identity) == Some(1)
    });
    // Its Node hosts generation 1, which holds no Codebook: the Shard snapshot's source held none.
    lead_on(&nodes, identity, d);
    until(Duration::from_secs(60), "hosted over generation 1", || {
        let replicas = nodes[d].coordinator.replicas(c.id);
        replicas.iter().all(|r| r.shard.generation() == 1)
    });
    assert_eq!(held(&nodes[d], &c), [0]);
    let query = &documents[0]["vectors"]["embedding"];
    refused_for_no_codebook(&network, nodes[d].id(), &c, query);
    // Served the file, its Node installs the version on generation 1, which answers: through
    // `d`, its own Replica, once eligible, where another answered before.
    held_back.store(false, Ordering::SeqCst);
    let vector = vector_search(query, false);
    until(Duration::from_secs(60), "never answered", || {
        let (status, found) = search(&nodes[d], "vectors", &vector);
        status == StatusCode::OK && found["freshness"][0]["replica"] == json!(nodes[d].id())
    });
    assert_eq!(held(&nodes[d], &c), [1]);
    assert_eq!(generation_on(&nodes[d], identity), Some(1));
    assert_eq!(primary_of(&nodes, identity), Some(d));
}

/// thoth-ng-5eyq.19: a search, with `allow_partial` or without, passes over a Replica not
/// eligible for it for another of its Shard's Replicas, and answers whole (thoth-ng-5eyq.11:
/// before, only the Primary Replica served a search, and a partial one left the Shard out).
/// Through the Node of that Replica, which reads it as its own round, and through another.
#[test]
fn a_search_passes_over_a_replica_not_eligible_for_it_for_another_of_its_shard() {
    let network = InMemoryNetwork::new(0, Faults::default());
    let dirs: Vec<_> = (0..3).map(|_| tempfile::tempdir().unwrap()).collect();
    let deadline = Duration::from_secs(5);
    let mut nodes = vector_cluster(&network, &dirs, deadline);
    create(&nodes[0], &vectors_decl(2));
    let catalog = same(&nodes);
    let c = catalog.collection(1, "vectors").unwrap().clone();
    let trainer = catalog.trainer(&c).unwrap();
    let ids: Vec<Uuid> = nodes.iter().map(Node::id).collect();
    // `b`, which does not train, is down while the version is trained; `a` is another Node.
    let b = (1..3).find(|i| ids[*i] != trainer).unwrap();
    let a = (0..3).find(|i| *i != b).unwrap();
    network.stop(&ids[b].to_string());
    stop(nodes.remove(b));
    let documents = vector_documents(120, 17);
    write_documents(&nodes[0], &documents);
    let (_, c, named) = named(&nodes);
    everywhere(&nodes, &c, &named);
    let (held_back, _) = hold_files(&network, &nodes);
    let config = vector_config(dirs[b].path(), deadline);
    nodes.insert(b, up(Arc::new(RealFs), &config, &network));
    // `b` leads Shard 1 with no Codebook, `a` Shard 2 on the version named.
    lead_on(&nodes, c.identity(0), b);
    lead_on(&nodes, c.identity(1), a);
    until(Duration::from_secs(60), "not open", || {
        held(&nodes[b], &c) == [0, 0]
    });
    let query = &documents[0]["vectors"]["embedding"];
    // Another Replica of each Shard holds a Confirmation: the Collection is seconds old, and a
    // search allowing partial results leaves out a Shard none of whose Replicas has had one yet.
    // Asked through the third Node, so that `a` and `b` have passed over none.
    until(Duration::from_secs(60), "no other Replica eligible", || {
        let whole = search(&nodes[3 - a - b], "vectors", &vector_search(query, false));
        whole.0 == StatusCode::OK
    });
    for through in [b, a] {
        let (status, found) = search(&nodes[through], "vectors", &vector_search(query, true));
        assert_eq!(status, StatusCode::OK, "{found}");
        assert_eq!(found["partial"], json!(false), "{found}");
        let coverage = json!({ "shards_answered": 2, "shards_total": 2 });
        assert_eq!(found["coverage"], coverage, "{found}");
        assert_ne!(found["freshness"][0]["replica"], json!(ids[b]), "{found}");
        let (status, found) = search(&nodes[through], "vectors", &vector_search(query, false));
        assert_eq!(status, StatusCode::OK, "{found}");
        assert_ne!(found["freshness"][0]["replica"], json!(ids[b]), "{found}");
    }
    assert_eq!(
        primary_of(&nodes, c.identity(0)),
        Some(b),
        "moved meanwhile"
    );
    // Served the file, `b` installs the version, and answers through it from its own Replica.
    held_back.store(false, Ordering::SeqCst);
    everywhere(&nodes, &c, &named);
    until(Duration::from_secs(60), "never answered by b", || {
        let (status, found) = search(&nodes[b], "vectors", &vector_search(query, true));
        assert_eq!(status, StatusCode::OK, "{found}");
        assert_eq!(found["partial"], json!(false), "{found}");
        found["freshness"][0]["replica"] == json!(ids[b])
    });
}

/// thoth-ng-5eyq.12, criterion 2: a search answered stale still needs the Codebook version the
/// Catalog names. `b`, which does not train, down while the version is trained, returns holding
/// none, catches up, and is cut off from the two other Data Replicas: past its Freshness bound, a
/// vector search allowing stale results through it is refused 503, never answered from its view,
/// while a text search allowing them is answered by it, flagged `failover`.
#[test]
fn a_replica_without_the_codebook_version_named_answers_no_vector_search_stale() {
    let network = InMemoryNetwork::new(0, Faults::default());
    let dirs: Vec<_> = (0..3).map(|_| tempfile::tempdir().unwrap()).collect();
    let bound = Duration::from_secs(3);
    let configs: Vec<Config> = (dirs.iter())
        .map(|d| {
            let mut config = vector_config(d.path(), Duration::from_secs(5));
            config.server.search_freshness_bound = bound;
            config.server.search_probe_interval = Duration::from_millis(200);
            config.server.search_clock_margin = Duration::from_millis(50);
            config.validate().unwrap();
            config
        })
        .collect();
    let mut nodes = cluster_on(&network, &configs, |_| Arc::new(RealFs));
    create(&nodes[0], &vectors_decl(1));
    let catalog = same(&nodes);
    let c = catalog.collection(1, "vectors").unwrap().clone();
    let trainer = catalog.trainer(&c).unwrap();
    let ids: Vec<Uuid> = nodes.iter().map(Node::id).collect();
    let b = (1..3).find(|i| ids[*i] != trainer).unwrap();
    network.stop(&ids[b].to_string());
    stop(nodes.remove(b));
    let documents = vector_documents(120, 17);
    write_documents(&nodes[0], &documents);
    let (_, c, named) = named(&nodes);
    everywhere(&nodes, &c, &named);
    let _held_back = hold_files(&network, &nodes);
    nodes.insert(b, up(Arc::new(RealFs), &configs[b], &network));
    until(Duration::from_secs(60), "not open", || {
        held(&nodes[b], &c) == [0]
    });
    // Caught up: its own Replica answers a text search through it, every document indexed.
    let mut text = json!({ "text": { "query": "alpha" }, "top_k": 10 });
    until(Duration::from_secs(60), "never answered by b", || {
        let (status, found) = search(&nodes[b], "vectors", &text);
        let f = &found["freshness"][0];
        let whole = f["indexed_seq"] == f["committed_seq"] && f["replica"] == json!(ids[b]);
        status == StatusCode::OK && whole
    });
    for other in ids.iter().filter(|id| **id != ids[b]) {
        network.partition(&ids[b].to_string(), &other.to_string());
    }
    std::thread::sleep(bound + Duration::from_millis(500));
    let mut vector = vector_search(&documents[0]["vectors"]["embedding"], false);
    vector["allow_stale"] = json!(true);
    let (status, found) = search(&nodes[b], "vectors", &vector);
    assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE, "{found}");
    let message = found["error"]["message"].as_str().unwrap();
    assert!(message.contains("no Codebook"), "{found}");
    text["allow_stale"] = json!(true);
    let (status, found) = search(&nodes[b], "vectors", &text);
    assert_eq!(status, StatusCode::OK, "{found}");
    assert!(!found["hits"].as_array().unwrap().is_empty(), "{found}");
    assert_eq!(found["failover"][0]["replica"], json!(ids[b]), "{found}");
}

/// thoth-ng-5eyq.19: a replicated Collection retrains its Codebook as it grows, and vector
/// searches through every Node answer throughout: a Replica holding the version before the one
/// named serves them while its Node copies the next, as on a Collection of one copy; here the
/// Shard's Primary Replica, on a Node that does not train, held on it until it is let copy.
#[test]
fn vector_searches_on_a_replicated_collection_answer_throughout_a_retrain() {
    let network = InMemoryNetwork::new(0, Faults::default());
    let dirs: Vec<_> = (0..3).map(|_| tempfile::tempdir().unwrap()).collect();
    // Codebooks of 4 lists, retrained to 8 once the Collection holds 75 vectors
    // (tests/codebooks.rs, `growing`).
    let configs: Vec<Config> = (dirs.iter())
        .map(|d| {
            let mut config = vector_config(d.path(), Duration::from_secs(5));
            let v = &mut config.engine.vector;
            (v.training_sample_vectors, v.ivf_list_count, v.nprobe) = (48, 4, 4);
            config.validate().unwrap();
            config
        })
        .collect();
    let nodes = cluster_on(&network, &configs, |_| Arc::new(RealFs));
    create(&nodes[0], &vectors_decl(1));
    let catalog = same(&nodes);
    let c = catalog.collection(1, "vectors").unwrap().clone();
    let trainer = catalog.trainer(&c).unwrap();
    let t = nodes.iter().position(|n| n.id() == trainer).unwrap();
    let p = (t + 1) % 3;
    lead_on(&nodes, c.identity(0), p);
    let documents = vector_documents(75, 19);
    write_documents(&nodes[0], &documents[..54]);
    let (_, c, first) = named(&nodes);
    everywhere(&nodes, &c, &first);
    // Searches through every Node from now on, each answered.
    let (held_back, _) = hold_files(&network, &nodes);
    let done = Arc::new(AtomicBool::new(false));
    let path = format!("{COLLECTIONS}/vectors/search");
    let body = vector_search(&documents[0]["vectors"]["embedding"], false).to_string();
    let searching: Vec<_> = (nodes.iter())
        .map(|node| {
            let (api, done, path, body) = (
                node.api.clone(),
                Arc::clone(&done),
                path.clone(),
                body.clone(),
            );
            std::thread::spawn(move || {
                let mut answered = 0;
                while !done.load(Ordering::SeqCst) {
                    let (status, found) = runtime().block_on(call(&api, "POST", &path, &body));
                    assert_eq!(status, StatusCode::OK, "{found}");
                    answered += 1;
                }
                answered
            })
        })
        .collect();
    write_documents(&nodes[0], &documents[54..]);
    let (_, c, second) = named_from(&nodes, 2);
    assert_eq!((second.version, second.node), (2, trainer));
    // The Primary Replica cannot copy the version named, and serves on the one before it.
    assert_eq!(held(&nodes[p], &c), [1]);
    for node in &nodes {
        let (status, found) = search(
            node,
            "vectors",
            &vector_search(&documents[0]["vectors"]["embedding"], false),
        );
        assert_eq!(status, StatusCode::OK, "{found}");
    }
    assert_eq!(held(&nodes[p], &c), [1]);
    assert_eq!(
        primary_of(&nodes, c.identity(0)),
        Some(p),
        "moved meanwhile"
    );
    held_back.store(false, Ordering::SeqCst);
    everywhere(&nodes, &c, &second);
    done.store(true, Ordering::SeqCst);
    for searches in searching {
        assert!(searches.join().unwrap() > 0);
    }
}

/// The Collection `name`'s id, as `node`'s Catalog holds it.
fn id_of(node: &Node, name: &str) -> Uuid {
    node.coordinator.catalog().collection(1, name).unwrap().id
}

/// Drops Collection `name` through `node`, as a client does: sent again after a 503 or 504
/// (a Catalog Leader change discards the entry it was proposing) until it answers 202, or, once
/// one was sent again, 404 for a Collection no longer active, the drop an earlier one committed.
fn drop_through(node: &Node, name: &str) {
    let path = format!("{COLLECTIONS}/{name}");
    let retryable = [StatusCode::SERVICE_UNAVAILABLE, StatusCode::GATEWAY_TIMEOUT];
    let (start, mut again) = (Instant::now(), false);
    loop {
        let (status, dropping) = runtime().block_on(call(&node.api, "DELETE", &path, ""));
        let committed = |m: &str| m.starts_with("no Collection");
        let message = dropping["error"]["message"].as_str().unwrap_or_default();
        if status == StatusCode::ACCEPTED || (again && committed(message)) {
            return;
        }
        assert!(retryable.contains(&status), "{status} {dropping}");
        assert!(start.elapsed() < Duration::from_secs(120), "{dropping}");
        again = true;
        std::thread::sleep(Duration::from_millis(100));
    }
}

/// Waits until no Catalog of `nodes` holds a Collection.
fn until_gone(nodes: &[&Node]) {
    until(
        Duration::from_secs(90),
        "the Collection is still held",
        || (nodes.iter()).all(|n| n.coordinator.catalog().collections.is_empty()),
    );
}

/// The Replication WAL of each Shard of Collection `id`, of `shards` Shards, holds a segment in
/// `dir`, once it does: what a drop must remove, the vote with it. A Node says its Shards are open,
/// which a create waits for, before their Replicas are (`Groups::start`), and the writes need only
/// a majority.
fn holds_wals(dir: &Path, id: Uuid, shards: u32) {
    let collection = dir.join("collections").join(id.to_string());
    for shard in 1..=shards {
        let wal = collection.join(format!("shard-{shard}")).join("wal");
        until(
            Duration::from_secs(60),
            "no Replication WAL segment",
            || std::fs::read_dir(&wal).is_ok_and(|d| d.count() > 0),
        );
    }
}

/// The files under `dir`, counted down every directory.
fn files_under(dir: &Path) -> u64 {
    let mut files = 0;
    for entry in std::fs::read_dir(dir).unwrap() {
        let path = entry.unwrap().path();
        files += match path.is_dir() {
            true => files_under(&path),
            false => 1,
        };
    }
    files
}

/// Whether `request` is the Catalog message `kind` (`Message::Append`, `Message::Change`) and
/// names a drop (`Change::Drop`): an append carrying one, or a change proposing one.
fn names_drop(request: &[u8], kind: &str) -> bool {
    carries(request, kind, "Drop", |_| true)
}

/// Whether `request` is the Catalog message `kind` (`Message::Append`, `Message::Change`) and
/// carries a change `change` (`Change::Drop`, `Change::IndexesActive`) whose body `is`.
fn carries(
    request: &[u8],
    kind: &str,
    change: &str,
    is: impl Fn(&ciborium::Value) -> bool,
) -> bool {
    use ciborium::Value;
    fn found(value: &Value, change: &str, is: &dyn Fn(&Value) -> bool) -> bool {
        match value {
            Value::Map(m) => (m.iter())
                .any(|(k, v)| (k.as_text() == Some(change) && is(v)) || found(v, change, is)),
            Value::Array(a) => a.iter().any(|v| found(v, change, is)),
            _ => false,
        }
    }
    let Ok(Value::Map(message)) = ciborium::from_reader(request) else {
        return false;
    };
    (message.first())
        .is_some_and(|(name, body)| name.as_text() == Some(kind) && found(body, change, &is))
}

/// The Node a Catalog change comes from, if `request` is one (`Message::Change`).
fn change_from(request: &[u8]) -> Option<u128> {
    let Ok(ciborium::Value::Map(message)) = ciborium::from_reader(request) else {
        return None;
    };
    let (name, change) = message.first()?;
    if name.as_text()? != "Change" {
        return None;
    }
    let mut fields = change.as_map()?.iter();
    let (_, from) = fields.find(|(field, _)| field.as_text() == Some("from"))?;
    from.deserialized().ok()
}

/// A drop sent again through a Node whose Catalog has not applied the first yet, as a client
/// sends it once the first went unanswered, is refused by the Catalog the Leader holds: it
/// answers 404 as the name is no longer active, as on a Node that applied the first drop.
#[test]
fn a_drop_sent_again_through_a_node_yet_to_apply_the_first_answers_not_found() {
    let network = InMemoryNetwork::new(0, Faults::default());
    let dirs: Vec<_> = (0..3).map(|_| tempfile::tempdir().unwrap()).collect();
    // The first Node leads the Catalog, the others joined to it.
    let nodes = cluster(&network, &dirs, Duration::from_secs(30));
    create(&nodes[0], &decl("dropped", 1, 3));
    same(&nodes);
    // The third Node is sent no Catalog entry from the drop on until it proposes the drop
    // itself. What comes before still reaches it (thoth-ng-5eyq.63): its Leader's heartbeats,
    // unheard for an election timeout, would have it stand for election and forget its Leader;
    // and a change it proposed itself just before, its groups' timing as a loaded machine's
    // slower start has it, would wait to apply, holding up the drop sent again behind it.
    let held = Arc::new(AtomicBool::new(true));
    let kept = Arc::clone(&held);
    let third = wrap(&network, nodes[2].id(), move |handler| {
        Arc::new(move |request: Vec<u8>| {
            match names_drop(&request, "Append") && kept.load(Ordering::SeqCst) {
                true => Box::pin(std::future::pending()),
                false => handler(request),
            }
        })
    });
    // Released by the third Node's drop alone: the second Node reports its Shards dropped
    // (`Change::Dropped`) as soon as it applied the drop, maybe before the drop's answer, and
    // the third may report a change of its own.
    let (released, third_id) = (Arc::clone(&held), nodes[2].id().as_u128());
    let first = wrap(&network, nodes[0].id(), move |handler| {
        Arc::new(move |request: Vec<u8>| {
            if change_from(&request) == Some(third_id) && names_drop(&request, "Change") {
                released.store(false, Ordering::SeqCst);
            }
            handler(request)
        })
    });
    drop_through(&nodes[0], "dropped");
    let active = nodes[2]
        .coordinator
        .catalog()
        .collection(1, "dropped")
        .cloned();
    assert_eq!(
        active.map(|c| c.state),
        Some(CollectionState::Active),
        "the third Node applied the drop"
    );
    let path = format!("{COLLECTIONS}/dropped");
    let (status, again) = runtime().block_on(call(&nodes[2].api, "DELETE", &path, ""));
    assert_eq!(status, StatusCode::NOT_FOUND, "{again}");
    assert!(
        again.to_string().contains("no Collection `dropped`"),
        "{again}"
    );
    restore(&network, nodes[2].id(), third);
    restore(&network, nodes[0].id(), first);
    until_gone(&nodes.iter().collect::<Vec<_>>());
    for node in nodes {
        stop(node);
    }
}

/// A report the reconcile thread commits whose entry the Catalog Leader committed but its Node
/// is not sent holds back no change sent through that Node (thoth-ng-5eyq.69): the report waits
/// up to the Catalog's 30 s for its Node to apply it, out of `changes`, so a create, a drop and
/// an alter through that Node each commit and are answered within the request deadline, where
/// each waited behind the report until the deadline answered it 504.
#[test]
fn a_report_held_from_its_node_holds_back_no_create_drop_or_alter_sent_through_it() {
    use ciborium::Value;
    let network = InMemoryNetwork::new(0, Faults::default());
    let dirs: Vec<_> = (0..3).map(|_| tempfile::tempdir().unwrap()).collect();
    // Below the Catalog's 30 s, which a report waits at most, with room.
    let deadline = Duration::from_secs(20);
    // The first Node leads the Catalog, the others joined to it.
    let nodes = cluster(&network, &dirs, deadline);
    create(&nodes[0], &decl("reported", 3, 1));
    let third = nodes[2].id();
    let catalog = same(&nodes);
    let reported = catalog.collection(1, "reported").unwrap();
    assert!(
        (reported.shards.iter()).any(|s| s.placement.contains(&third)),
        "{reported:?}"
    );
    // While `held`, the third Node is sent no Catalog entry from its own report of the
    // definitions its Replica holds Active (`Change::IndexesActive`) on: its commit waits for
    // it. What comes before still reaches it, and the Leader's heartbeats. Released by the
    // third Node's proposal of a drop, or of the barrier that a create and an alter read the
    // Catalog past first (thoth-ng-5eyq.106), each of which needs its entries.
    let held = Arc::new(AtomicBool::new(false));
    let asked = Arc::new(AtomicBool::new(false));
    let of_third = Value::serialized(&third).unwrap();
    let is_third = move |report: &Value| {
        let node = report.as_map().and_then(|m| {
            (m.iter())
                .find(|(field, _)| field.as_text() == Some("node"))
                .map(|(_, node)| node.clone())
        });
        node.as_ref() == Some(&of_third)
    };
    // The reports given to it are held no more: the Leader sends one again, and what follows it,
    // where the answer came late, and held then, it would keep the next alter from the third Node.
    let (kept, given) = (Arc::clone(&held), Mutex::new(Vec::new()));
    let sent = wrap(&network, third, move |handler| {
        Arc::new(move |request: Vec<u8>| {
            let new = |report: &Value| is_third(report) && !given.lock().unwrap().contains(report);
            if kept.load(Ordering::SeqCst) && carries(&request, "Append", "IndexesActive", new) {
                return Box::pin(std::future::pending());
            }
            carries(&request, "Append", "IndexesActive", |report| {
                given.lock().unwrap().push(report.clone());
                false
            });
            handler(request)
        })
    });
    let (released, told, third_id) = (Arc::clone(&held), Arc::clone(&asked), third.as_u128());
    let nil = Value::serialized(&Uuid::nil()).unwrap();
    let barrier = move |report: &Value| {
        let mut fields = report.as_map().into_iter().flatten();
        fields.any(|(field, id)| field.as_text() == Some("id") && *id == nil)
    };
    let leader = wrap(&network, nodes[0].id(), move |handler| {
        Arc::new(move |request: Vec<u8>| {
            if change_from(&request) == Some(third_id) {
                if carries(&request, "Change", "IndexesActive", |_| true) {
                    told.store(true, Ordering::SeqCst);
                }
                if carries(&request, "Change", "Drop", |_| true)
                    || carries(&request, "Change", "Dropped", &barrier)
                {
                    released.store(false, Ordering::SeqCst);
                }
            }
            handler(request)
        })
    });
    let path = format!("{COLLECTIONS}/reported");
    // An alter through the first Node, on a thread of its own, so that the change through the
    // third Node goes out as soon as the third Node proposed its report. The Collection holds no
    // document, so each Node's Replica holds the new text definition Active at once, and each
    // Node reports it. The Catalog Leader may send the third Node's report and the first Node's
    // in the same message, which the test then holds from the third Node too. The first Node
    // then waits for the third Node to reconcile its report, and the alter is answered 503 though
    // it is committed: the test takes 200 or 503 for it.
    let report_held = |field: &str| {
        asked.store(false, Ordering::SeqCst);
        held.store(true, Ordering::SeqCst);
        let alter = json!({ "put_fields": { field: { "text": {} } } }).to_string();
        let (api, path) = (nodes[0].api.clone(), path.clone());
        let altered =
            std::thread::spawn(move || runtime().block_on(call(&api, "PATCH", &path, &alter)));
        let told = "the third Node reports its Replica's definitions";
        until(Duration::from_secs(60), told, || {
            asked.load(Ordering::SeqCst)
        });
        altered
    };
    // Sent once: `call` sends a create answered 504 again.
    type Altered = std::thread::JoinHandle<(StatusCode, serde_json::Value)>;
    let through_third = |altered: Altered, (method, path, body): (&str, &str, &str), answered| {
        let start = Instant::now();
        let sent = send(&nodes[2].api, method, path, &[], body);
        let (status, _, answer) = runtime().block_on(sent);
        assert_eq!(status, answered, "{method} {path}: {answer}");
        assert!(start.elapsed() < deadline, "{method} {path}");
        let (status, altered) = altered.join().unwrap();
        let committed = [StatusCode::OK, StatusCode::SERVICE_UNAVAILABLE];
        assert!(committed.contains(&status), "{status} {altered}");
    };
    let created = decl("created", 1, 1).to_string();
    let create = ("POST", COLLECTIONS, created.as_str());
    through_third(report_held("first"), create, StatusCode::CREATED);
    let dropped = format!("{COLLECTIONS}/created");
    let drop = ("DELETE", dropped.as_str(), "");
    through_third(report_held("second"), drop, StatusCode::ACCEPTED);
    let alter = json!({ "put_fields": { "fourth": { "text": {} } } }).to_string();
    let alter = ("PATCH", path.as_str(), alter.as_str());
    through_third(report_held("third"), alter, StatusCode::OK);
    restore(&network, third, sent);
    restore(&network, nodes[0].id(), leader);
    for node in nodes {
        stop(node);
    }
}

/// thoth-ng-5eyq.26.13: a change sent through a Node whose proposal the Catalog Leader leaves
/// unanswered waits for its commit no later than nine tenths of the request deadline, though
/// that is under the 10 s a change made under `changes` waits at most: an alter is answered 503,
/// where it was answered 504 at the deadline. Fails with the commit waiting those 10 s.
#[test]
fn a_change_whose_commit_is_late_is_answered_503_within_a_request_deadline_under_its_10_s() {
    let network = InMemoryNetwork::new(0, Faults::default());
    let dirs: Vec<_> = (0..3).map(|_| tempfile::tempdir().unwrap()).collect();
    // The first Node leads the Catalog, the others joined to it.
    let nodes = cluster(&network, &dirs, Duration::from_secs(4));
    create(&nodes[0], &decl("late", 1, 1));
    same(&nodes);
    let from = nodes[2].id().as_u128();
    let leader = wrap(&network, nodes[0].id(), move |handler| {
        Arc::new(
            move |request: Vec<u8>| match change_from(&request) == Some(from) {
                true => Box::pin(std::future::pending()),
                false => handler(request),
            },
        )
    });
    let path = format!("{COLLECTIONS}/late");
    let alter = json!({ "put_fields": { "body": { "text": {} } } }).to_string();
    let start = Instant::now();
    let (status, answer) = runtime().block_on(call(&nodes[2].api, "PATCH", &path, &alter));
    let took = start.elapsed();
    restore(&network, nodes[0].id(), leader);
    assert_eq!(
        (status, &answer["error"]["code"]),
        (
            StatusCode::SERVICE_UNAVAILABLE,
            &json!("cluster_unavailable")
        ),
        "{answer} after {took:?}"
    );
    for node in nodes {
        stop(node);
    }
}

/// thoth-ng-5eyq.26.11: an alter of a replicated Collection is accepted, and its new definition
/// activates only once the Shard's Primary Replica reports it `Active` beside a majority of its
/// Replicas, rechecked across a failover. The Primary Replica's reports held from the Catalog,
/// the two other Data Replicas' reports leave it pending, and a search reading it answers 503
/// `index_not_ready`; once the Primary Replica's Node is lost, the Replica elected in its place
/// reports at its later Raft term, and the definition activates: the search is answered.
#[test]
fn a_replicated_definition_waits_for_its_primary_replica_and_activates_once_the_next_one_reports_it(
) {
    let network = InMemoryNetwork::new(0, Faults::default());
    let dirs: Vec<_> = (0..3).map(|_| tempfile::tempdir().unwrap()).collect();
    let nodes: Vec<Node> = (dirs.iter())
        .map(|d| node_config(d.path(), Duration::from_secs(30)))
        .map(|config| up(Arc::new(RealFs), &config, &network))
        .collect();
    let join = |node: &Node| {
        let joined = node.coordinator.join(nodes[0].id().to_string());
        runtime().block_on(joined).unwrap();
    };
    join(&nodes[2]);
    // No report of the second Node's Replica, the Primary Replica, is taken, whichever Node the
    // Catalog's Leader moves to on a loaded host: each is held at the others, and so are its
    // calls for their votes, from before it joins them, so it never leads the Catalog and never
    // commits one itself (thoth-ng-5eyq.88). Not before the third joins: a join has a Node serve
    // with a handler of its own again.
    let held = Arc::new(AtomicU64::new(0));
    // The reports of the others' Replicas: from which Node, at which, and the report.
    let taken = Arc::new(Mutex::new(Vec::new()));
    let primary = nodes[1].id().as_u128();
    let others = [&nodes[0], &nodes[2]];
    let served = others.map(|at| {
        let (held, taken, to) = (Arc::clone(&held), Arc::clone(&taken), at.id());
        wrap(&network, to, move |handler| {
            Arc::new(move |request: Vec<u8>| {
                let of_primary =
                    |id: &ciborium::Value| id.deserialized().is_ok_and(|n: u128| n == primary);
                let votes = (["Vote", "PreVote"].iter())
                    .any(|kind| carries(&request, kind, "node_id", of_primary));
                let from = change_from(&request);
                let report = carries(&request, "Change", "ShardIndexesActive", |report| {
                    if from != Some(primary) {
                        let from = from.map(Uuid::from_u128);
                        taken.lock().unwrap().push((from, to, report.clone()));
                    }
                    true
                });
                if from == Some(primary) && report {
                    held.fetch_add(1, Ordering::SeqCst);
                }
                match votes || (from == Some(primary) && report) {
                    true => Box::pin(std::future::pending()),
                    false => handler(request),
                }
            })
        })
    });
    join(&nodes[1]);
    create(&nodes[0], &decl("activated", 1, 3));
    let identity = same(&nodes).collection(1, "activated").unwrap().identity(0);
    let elect = |on: bool| {
        for other in others {
            replica_on(other, identity)
                .raft()
                .runtime_config()
                .elect(on);
        }
    };
    // The Primary Replica on the second Node, and kept there until it is cut off: the others
    // elect none, from before it is handed over.
    elect(false);
    hand_to(&nodes, 1, identity);
    runtime().block_on(async {
        for i in 0..10 {
            let (status, written) = until_ok(Duration::from_secs(30), || {
                put(&nodes[0], "activated", i, "")
            })
            .await;
            assert_eq!(status, StatusCode::OK, "{written}");
        }
    });
    let base = format!("{COLLECTIONS}/activated");
    let alter = json!({ "put_fields": { "author": { "text": {} } } }).to_string();
    let altered = until_ok(Duration::from_secs(30), || {
        call(&nodes[0].api, "PATCH", &base, &alter)
    });
    let (status, altered) = runtime().block_on(altered);
    assert_eq!(status, StatusCode::OK, "{altered}");
    let pending = |node: &Node| {
        let c = node
            .coordinator
            .catalog()
            .collection(1, "activated")
            .cloned()
            .unwrap();
        let declared = c.definitions(&c.declared_ids().unwrap());
        let new = declared.iter().find(|d| !c.active.contains(d)).cloned();
        (c, new)
    };
    let (_, new) = pending(&nodes[0]);
    let d = new.expect("pending").definition_id();
    let (first, third) = (nodes[0].id(), nodes[2].id());
    // Or activated without it, as it must not be.
    until(
        Duration::from_secs(60),
        "the two other Data Replicas report it",
        || {
            let (c, new) = pending(&nodes[0]);
            let holds = |r: &Uuid| {
                c.shards[0]
                    .indexed
                    .get(r)
                    .is_some_and(|(_, held)| held.contains(&d))
            };
            new.is_none() || (holds(&first) && holds(&third) && held.load(Ordering::SeqCst) > 0)
        },
    );
    let (c, new) = pending(&nodes[0]);
    assert!(
        new.is_some(),
        "active without its Primary Replica: {c:?}; the Primary Replica is on {:?}, and these reports were taken: {:?}",
        primary_of(&nodes, identity).map(|p| nodes[p].id()),
        taken.lock().unwrap()
    );
    assert_eq!(c.shards[0].reported_primary, None, "{c:?}");
    let by_author = json!({ "text": { "query": "replicated", "fields": [{ "field": "author" }] }, "top_k": 10 });
    let (status, refused) = search(&nodes[0], "activated", &by_author);
    let said = (status, refused["error"]["code"].as_str());
    assert_eq!(
        said,
        (StatusCode::SERVICE_UNAVAILABLE, Some("index_not_ready")),
        "{refused}"
    );
    assert_eq!(term_on(&nodes[0], identity).1, Some(nodes[1].id()));
    // The Primary Replica's Node cut off: another Data Replica is elected and reports it.
    elect(true);
    let lost = nodes[1].id().to_string();
    for other in others {
        network.partition(&lost, &other.id().to_string());
    }
    until(
        Duration::from_secs(60),
        "the next Primary Replica reports it",
        || pending(&nodes[0]).1.is_none() && pending(&nodes[2]).1.is_none(),
    );
    let (_, known) = term_on(&nodes[0], identity);
    assert!(known.is_some_and(|k| k != nodes[1].id()), "{known:?}");
    let c = pending(&nodes[0]).0;
    assert!(c.active_ids().contains(&d), "{c:?}");
    assert_eq!(
        (&c.shards[0].indexed, c.shards[0].reported_primary),
        (&Default::default(), None)
    );
    let (status, found) = search(&nodes[2], "activated", &by_author);
    assert_eq!(status, StatusCode::OK, "{found}");
    for (other, handler) in others.into_iter().zip(served) {
        restore(&network, other.id(), handler);
    }
    for node in nodes {
        stop(node);
    }
}

#[test]
fn a_replicated_collection_dropped_leaves_nothing_on_any_node_and_its_name_created_again_starts_empty(
) {
    let network = InMemoryNetwork::new(0, Faults::default());
    let dirs: Vec<_> = (0..3).map(|_| tempfile::tempdir().unwrap()).collect();
    let nodes = cluster(&network, &dirs, Duration::from_secs(30));
    create(&nodes[0], &decl("replicated", 2, 3));
    let id = id_of(&nodes[0], "replicated");
    runtime().block_on(async {
        for i in 0..10 {
            let (status, written) = put(&nodes[i as usize % 3], "replicated", i, "").await;
            assert_eq!(status, StatusCode::OK, "{written}");
        }
    });
    for dir in &dirs {
        holds_wals(dir.path(), id, 2);
    }
    drop_through(&nodes[1], "replicated");
    until_gone(&nodes.iter().collect::<Vec<_>>());
    for node in &nodes {
        assert!(node.coordinator.groups().running_replicas().is_empty());
    }
    // Created again under its name: a new Collection, which holds nothing of the one dropped.
    create(&nodes[2], &decl("replicated", 2, 3));
    assert_ne!(id_of(&nodes[0], "replicated"), id);
    runtime().block_on(async {
        for node in &nodes {
            for i in 0..10 {
                let (status, got) = get(node, "replicated", i).await;
                assert_eq!(status, StatusCode::NOT_FOUND, "{got}");
            }
        }
    });
    let query = json!({ "text": { "query": "replicated" }, "top_k": 50 });
    let (status, found) = search(&nodes[0], "replicated", &query);
    assert_eq!(status, StatusCode::OK, "{found}");
    assert_eq!(found["hits"], json!([]), "{found}");
    for node in nodes {
        stop(node);
    }
    for dir in &dirs {
        nothing_left(dir.path(), id, 2, "after the drop");
    }
}

/// A replicated Collection's drop on Node 2 of three, cut by a power cut where `arm` arms its
/// filesystem, given the files Node 2 holds of the Collection; Node 2 is then restarted on what
/// the cut left, and the drop ends with nothing left on any Node.
fn replicated_drop_cut_then_restart(what: &str, arm: Arm) {
    let network = InMemoryNetwork::new(0, Faults::default());
    let dirs: Vec<_> = (0..3).map(|_| tempfile::tempdir().unwrap()).collect();
    let configs: Vec<Config> = (dirs.iter())
        .map(|d| node_config(d.path(), Duration::from_secs(30)))
        .collect();
    let fault = Arc::new(FaultFs::new(unsynced_fs()));
    let on = Arc::clone(&fault);
    let mut nodes = cluster_on(&network, &configs, move |i| match i {
        2 => on.clone(),
        _ => Arc::new(RealFs),
    });
    create(&nodes[0], &decl("replicated", 1, 3));
    let id = id_of(&nodes[0], "replicated");
    runtime().block_on(async {
        for i in 0..5 {
            assert_eq!(put(&nodes[0], "replicated", i, "").await.0, StatusCode::OK);
        }
    });
    holds_wals(dirs[2].path(), id, 1);
    let files = dirs[2].path().join("collections").join(id.to_string());
    arm(&fault, files_under(&files));
    drop_through(&nodes[0], "replicated");
    until(Duration::from_secs(60), what, || fault.crashed());
    let cut = nodes.remove(2);
    network.stop(&cut.id().to_string());
    stop(cut);
    nodes.push(up(fault.recover(), &configs[2], &network));
    until_gone(&nodes.iter().collect::<Vec<_>>());
    until(Duration::from_secs(60), what, || !files.exists());
    assert!(
        nodes.iter().all(|n| n.coordinator.not_open().is_empty()),
        "{what}"
    );
    create(&nodes[1], &decl("replicated", 1, 3));
    runtime().block_on(async {
        for node in &nodes {
            assert_eq!(get(node, "replicated", 0).await.0, StatusCode::NOT_FOUND);
        }
    });
    for node in nodes {
        stop(node);
    }
    for dir in &dirs {
        nothing_left(dir.path(), id, 1, what);
    }
}

/// Where a drop is cut on a Node, given the files it holds of the Collection.
type Arm = fn(&FaultFs, u64);

#[test]
fn a_replicated_collection_s_drop_cut_at_each_step_on_a_node_is_finished_at_its_next_start() {
    let cuts: [(&str, Arm); 4] = [
        ("its Shard's keyspaces removed", |fault, _| {
            let hits = fault.crash_point_hits("drop.keyspaces_removed");
            fault.arm_crash_point_at("drop.keyspaces_removed", hits + 1)
        }),
        ("its first file deleted", |fault, _| {
            fault.crash_at(OpKind::Remove, fault.op_count(OpKind::Remove) + 1)
        }),
        ("half its files deleted", |fault, files| {
            fault.crash_at(OpKind::Remove, fault.op_count(OpKind::Remove) + files / 2)
        }),
        ("its last file deleted", |fault, files| {
            fault.crash_at(OpKind::Remove, fault.op_count(OpKind::Remove) + files)
        }),
    ];
    for (what, arm) in cuts {
        replicated_drop_cut_then_restart(what, arm);
    }
}

#[test]
fn a_node_down_during_a_drop_removes_what_it_holds_at_its_return_and_its_replica_joins_no_group() {
    let network = InMemoryNetwork::new(0, Faults::default());
    let dirs: Vec<_> = (0..3).map(|_| tempfile::tempdir().unwrap()).collect();
    let deadline = Duration::from_secs(30);
    let mut nodes = cluster(&network, &dirs, deadline);
    create(&nodes[0], &decl("replicated", 1, 3));
    let id = id_of(&nodes[0], "replicated");
    runtime().block_on(async {
        for i in 0..5 {
            assert_eq!(put(&nodes[0], "replicated", i, "").await.0, StatusCode::OK);
        }
    });
    // Node 2 stops, as a process killed.
    let down = nodes.remove(2);
    network.stop(&down.id().to_string());
    for node in &nodes {
        network.partition(&down.id().to_string(), &node.id().to_string());
    }
    stop(down);
    // Dropped: Nodes 0 and 1 report their drop, and the Leader reports Node 2's for it.
    drop_through(&nodes[0], "replicated");
    until_gone(&nodes.iter().collect::<Vec<_>>());
    network.heal();
    // No Replication group runs on Nodes 0 and 1 any more: any group message is Node 2's.
    let messages = Arc::new(AtomicU64::new(0));
    for node in &nodes {
        let counted = Arc::clone(&messages);
        wrap(&network, node.id(), move |handler| {
            Arc::new(move |request: Vec<u8>| {
                if group_message(&request).is_some() {
                    counted.fetch_add(1, Ordering::SeqCst);
                }
                handler(request)
            })
        });
    }
    let files = dirs[2].path().join("collections").join(id.to_string());
    assert!(files.exists());
    let back = up(
        Arc::new(RealFs),
        &node_config(dirs[2].path(), deadline),
        &network,
    );
    until(Duration::from_secs(60), "Node 2 holds its files", || {
        !files.exists()
    });
    // Longer than an election timeout: a Replica that ran would have stood for election.
    std::thread::sleep(Duration::from_secs(5));
    assert!(back.coordinator.groups().running_replicas().is_empty());
    assert_eq!(messages.load(Ordering::SeqCst), 0);
    assert!(back.coordinator.not_open().is_empty());
    nodes.push(back);
    for node in nodes {
        stop(node);
    }
    for dir in &dirs {
        nothing_left(dir.path(), id, 1, "after the drop");
    }
}

/// A Node cut off while a Collection is dropped, whose Leader reported its drop for it, hears of
/// it once healed, and stops its Replica, which waits on its disk, off its Catalog changes: it
/// applies and serves a create meanwhile, and once its disk answers removes what it held.
#[test]
fn a_node_cut_off_during_a_drop_stops_its_replica_off_its_catalog_changes_and_removes_it() {
    let network = InMemoryNetwork::new(0, Faults::default());
    let dirs: Vec<_> = (0..3).map(|_| tempfile::tempdir().unwrap()).collect();
    let configs: Vec<Config> = (dirs.iter())
        .map(|d| node_config(d.path(), Duration::from_secs(10)))
        .collect();
    let held = Arc::new(HeldFs::default());
    let fs = Arc::clone(&held);
    let nodes = cluster_on(&network, &configs, move |i| match i {
        2 => Arc::new(Held(Arc::clone(&fs))),
        _ => Arc::new(RealFs),
    });
    create(&nodes[0], &decl("held", 1, 3));
    let c = same(&nodes).collection(1, "held").unwrap().clone();
    let identity = c.identity(0);
    runtime().block_on(async {
        assert_eq!(put(&nodes[0], "held", 0, "").await.0, StatusCode::OK);
    });
    // Node 2 holds the Primary Replica, and its disk stops syncing while writes go to it.
    hand_to(&nodes, 2, identity);
    let shard = (dirs[2].path().join("collections"))
        .join(c.id.to_string())
        .join("shard-1");
    held.hold(shard.clone());
    let writing = std::thread::spawn({
        let api = nodes[0].api.clone();
        move || {
            runtime().block_on(async {
                for i in 1..5 {
                    let (path, doc) = (path("held", &format!("pk-{i}")), doc(i).to_string());
                    call(&api, "PUT", &path, &doc).await;
                }
            })
        }
    });
    until(Duration::from_secs(60), "no sync held", || {
        !held.waited.lock().unwrap().is_empty()
    });
    // Cut off, Node 2 misses the drop, which the Leader reports for it.
    for node in &nodes[..2] {
        network.partition(&nodes[2].id().to_string(), &node.id().to_string());
    }
    drop_through(&nodes[0], "held");
    until_gone(&[&nodes[0], &nodes[1]]);
    assert_eq!(nodes[2].coordinator.catalog().collections.len(), 1);
    network.heal();
    // Healed, it hears of the drop while its Replica's stop waits on its disk: it applies a
    // create, opens its Replicas and serves them all the same.
    until_gone(&[&nodes[2]]);
    std::thread::sleep(Duration::from_secs(1));
    let body = decl("after", 1, 3).to_string();
    let start = Instant::now();
    loop {
        let (status, _, created) =
            runtime().block_on(send(&nodes[1].api, "POST", COLLECTIONS, &[], &body));
        if status == StatusCode::CREATED {
            break;
        }
        assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE, "{created}");
        assert!(start.elapsed() < Duration::from_secs(40), "{created}");
    }
    runtime().block_on(async {
        let put = || put(&nodes[2], "after", 0, "");
        let (status, written) = until_ok(Duration::from_secs(30), put).await;
        assert_eq!(status, StatusCode::OK, "{written}");
    });
    let files = dirs[2].path().join("collections").join(c.id.to_string());
    assert!(files.exists(), "removed while its disk is held");
    held.release();
    writing.join().unwrap();
    until(Duration::from_secs(60), "Node 2 holds its files", || {
        !files.exists()
    });
    for node in nodes {
        stop(node);
    }
    for dir in &dirs {
        nothing_left(dir.path(), c.id, 1, "after the drop");
    }
}

/// Stops `node` as a SIGTERM does, once its calls drained: it stops serving, closes, which hands
/// each Primary Replica it holds to another Data Replica first, then leaves the network. How
/// long its close took, and the Primary Replicas it held as it began to and those it handed
/// over, as it says.
fn planned_stop(network: &InMemoryNetwork, node: Node) -> (Duration, Option<(usize, usize)>) {
    planned_stop_within(network, node, || {})
}

/// The longest election timeout of a Shard's group (`group::config`).
const ELECTION_TIMEOUT_MAX: Duration = Duration::from_secs(4);

/// Waits until `node`, restarted, is ready, and its Replica of each Shard of `c` hears from a
/// Primary Replica and applied what it had applied when the wait began.
fn caught_up(nodes: &[&Node], node: &Node, c: &thoth_server::catalog::Collection) {
    until(Duration::from_secs(60), "not ready", || {
        readyz(node).0 == StatusCode::OK
    });
    for at in 0..c.shards.len() {
        let identity = c.identity(at);
        let applied = |n: &Node| {
            let m = replica_on(n, identity)
                .raft()
                .metrics()
                .borrow_watched()
                .clone();
            (m.current_leader, m.last_applied.map_or(0, |l| l.index))
        };
        let target = (nodes.iter()).map(|n| applied(n).1).max().unwrap_or(0);
        until(Duration::from_secs(60), "not caught up", || {
            let (leader, index) = applied(node);
            leader.is_some() && index >= target
        });
    }
}

/// Where the Node over `dir` keeps the Replication WAL of Shard 1 of `c`.
fn shard_1_wal(dir: &Path, c: &thoth_server::catalog::Collection) -> PathBuf {
    let collection = dir.join("collections").join(c.id.to_string());
    collection.join("shard-1").join("wal")
}

/// thoth-ng-5eyq.130: a Node restarted is not ready while a Replica of its reads back its
/// Replication WAL, and says so, as it acknowledges nothing and does not vote until then; one of
/// a Collection created meanwhile, with none to read, is not waited for. Fails with `/readyz`
/// answering 200 as soon as the Node serves.
#[test]
fn a_node_restarted_is_not_ready_until_its_replicas_read_back_their_replication_wals() {
    let network = InMemoryNetwork::new(0, Faults::default());
    let dirs: Vec<_> = (0..3).map(|_| tempfile::tempdir().unwrap()).collect();
    let deadline = Duration::from_secs(30);
    let mut nodes = cluster(&network, &dirs, deadline);
    create(&nodes[0], &decl("replicated", 2, 3));
    let c = same(&nodes).collection(1, "replicated").unwrap().clone();
    holds_wals(dirs[2].path(), c.id, 2);
    planned_stop(&network, nodes.remove(2));
    let disk = Arc::new(HeldFs::default());
    disk.hold(shard_1_wal(dirs[2].path(), &c));
    let config = node_config(dirs[2].path(), deadline);
    nodes.push(up(Arc::new(Held(Arc::clone(&disk))), &config, &network));
    let _released = Releases(Arc::clone(&disk));
    let back = &nodes[2];
    let runs = |c: &thoth_server::catalog::Collection, at| {
        let running = back.coordinator.groups().running_replicas();
        running.iter().any(|(s, _)| *s == c.identity(at))
    };
    let says = json!([
        "1 Replication WALs to read back, that of Shard 1 of Collection `replicated` first"
    ]);
    until(Duration::from_secs(60), "Shard 2 not caught up", || {
        runs(&c, 1) && readyz(back).1["waiting"] == says
    });
    let held_back = || {
        let (status, ready) = readyz(back);
        assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE, "{ready}");
        assert_eq!((&ready["waiting"], &ready["not_open"]), (&says, &json!([])));
    };
    held_back();
    create(&nodes[0], &decl("later", 1, 3));
    let later = same(&nodes).collection(1, "later").unwrap().clone();
    until(Duration::from_secs(60), "the later one not running", || {
        held_back();
        runs(&later, 0)
    });
    disk.release();
    until(Duration::from_secs(60), "not ready", || {
        readyz(back).0 == StatusCode::OK
    });
    assert!(runs(&c, 0));
    for node in nodes {
        stop(node);
    }
}

/// thoth-ng-5eyq.134: a Node restarted is not ready while a Data Replica of its lacks what its group
/// committed meanwhile, and says so: with another stopped then, a write would wait until it has it.
/// It hears from its Primary Replica and holds a Confirmation all along. Fails with the Node ready
/// once its Replicas run, or once they heard from their Primary Replicas.
#[test]
fn a_node_restarted_is_not_ready_until_its_data_replicas_caught_up_with_their_groups() {
    let network = InMemoryNetwork::new(0, Faults::default());
    let dirs: Vec<_> = (0..3).map(|_| tempfile::tempdir().unwrap()).collect();
    let deadline = Duration::from_secs(30);
    let mut nodes = cluster(&network, &dirs, deadline);
    create(&nodes[0], &decl("replicated", 1, 3));
    let c = same(&nodes).collection(1, "replicated").unwrap().clone();
    let identity = c.identity(0);
    written(&nodes[0], 0);
    holds_wals(dirs[2].path(), c.id, 1);
    let back = nodes.remove(2);
    let id = back.id().to_string();
    planned_stop(&network, back);
    for i in 1..20 {
        written(&nodes[i as usize % 2], i);
    }
    let last = |node: &Node| {
        let m = replica_on(node, identity).raft().metrics();
        let m = m.borrow_watched().clone();
        m.last_applied.map_or(0, |l| l.index)
    };
    let committed = last(&nodes[led(&nodes, identity)]);
    for node in &nodes {
        network.partition(&id, &node.id().to_string());
    }
    let config = node_config(dirs[2].path(), deadline);
    nodes.push(up(Arc::new(RealFs), &config, &network));
    // No entry reaches it, but heartbeats and the answers to its probes do.
    let held = Arc::new(AtomicBool::new(true));
    let holds = Arc::clone(&held);
    wrap(&network, nodes[2].id(), move |handler| {
        Arc::new(move |request: Vec<u8>| {
            let (handler, holds) = (Arc::clone(&handler), Arc::clone(&holds));
            Box::pin(async move {
                while appends_entries(&request) && holds.load(Ordering::SeqCst) {
                    tokio::time::sleep(Duration::from_millis(20)).await;
                }
                handler(request).await
            })
        })
    });
    network.heal();
    let says = json!([
        "1 Replicas to catch up with their groups, that of Shard 1 of Collection `replicated` first"
    ]);
    let node = &nodes[2];
    let confirmed = || replica_on(node, identity).freshness().age().is_some();
    until(Duration::from_secs(60), "no Confirmation", || {
        readyz(node).1["waiting"] == says && confirmed()
    });
    let since = Instant::now();
    while since.elapsed() < Duration::from_secs(5) {
        let (status, ready) = readyz(node);
        assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE, "{ready}");
        assert_eq!((&ready["waiting"], &ready["not_open"]), (&says, &json!([])));
        std::thread::sleep(Duration::from_millis(50));
    }
    assert!(last(node) < committed);
    held.store(false, Ordering::SeqCst);
    until(Duration::from_secs(60), "not ready", || {
        readyz(node).0 == StatusCode::OK
    });
    assert!(last(node) >= committed);
    for node in nodes {
        stop(node);
    }
}

#[test]
fn three_nodes_restarted_one_after_another_by_a_planned_stop_fail_no_write_or_get() {
    let network = InMemoryNetwork::new(0, Faults::default());
    let dirs: Vec<_> = (0..3).map(|_| tempfile::tempdir().unwrap()).collect();
    // Twice the default, so that a call held to its attempt's end, 27 s, stands far past the
    // bound below, and a write or get a loaded machine slows, seen up to 12.9 s where 30 s
    // bounded them at 10 s, short of it (thoth-ng-5eyq.65).
    let deadline = Duration::from_secs(60);
    let mut nodes = cluster(&network, &dirs, deadline);
    create(&nodes[0], &decl("rolling", 2, 3));
    let c = same(&nodes).collection(1, "rolling").unwrap().clone();
    // The Nodes up, by id. A call holds the read side, so a Node leaves once the calls through
    // it drained, as a SIGTERM's drain and a load balancer that skips a Node not ready see to.
    let routers = (nodes.iter()).map(|n| (n.id(), n.api.clone())).collect();
    let serving = Arc::new(tokio::sync::RwLock::new(routers));
    let done = Arc::new(std::sync::atomic::AtomicBool::new(false));
    // A client writes, then gets what it wrote through another Node, one call after another.
    let client = std::thread::spawn({
        let (serving, done) = (Arc::clone(&serving), Arc::clone(&done));
        move || {
            let serving: Arc<tokio::sync::RwLock<Vec<(Uuid, Router)>>> = serving;
            let (mut i, mut longest, mut failed) = (0u64, [Duration::ZERO; 2], Vec::new());
            runtime().block_on(async {
                while !done.load(Ordering::SeqCst) {
                    let routers = serving.read().await;
                    let (path, body) = (path("rolling", &format!("pk-{i}")), doc(i).to_string());
                    let op = format!("op-{i}");
                    let write = &routers[i as usize % routers.len()].1;
                    let at = Instant::now();
                    let put = call_with(write, "PUT", &path, &[("Op-Id", &op)], &body).await;
                    longest[0] = longest[0].max(at.elapsed());
                    if put.0 != StatusCode::OK {
                        failed.push(format!("put {i}: {} {}", put.0, put.1));
                    }
                    let read = &routers[(i as usize + 1) % routers.len()].1;
                    let at = Instant::now();
                    let (status, got) = call(read, "GET", &path, "").await;
                    longest[1] = longest[1].max(at.elapsed());
                    if (status, &got["fields"]) != (StatusCode::OK, &doc(i)["fields"]) {
                        failed.push(format!("get {i}: {status} {got}"));
                    }
                    drop(routers);
                    i += 1;
                }
            });
            (i, longest, failed)
        }
    });
    for (k, dir) in dirs.iter().enumerate() {
        std::thread::sleep(Duration::from_secs(1));
        // Node k holds each Shard's Primary Replica, so its stop has every one to hand over.
        for at in 0..c.shards.len() {
            hand_to(&nodes, k, c.identity(at));
        }
        let leaving = nodes.remove(k);
        serving.blocking_write().retain(|(n, _)| *n != leaving.id());
        let (closed, handed_over) = planned_stop(&network, leaving);
        eprintln!("Node {k} closed in {closed:?}");
        // Each Primary Replica it held taken by another Data Replica in a later Primary term,
        // as the stopping Replica saw: evidence of the hand-over that no timing stands for.
        let shards = c.shards.len();
        assert_eq!(handed_over, Some((shards, shards)), "Node {k}");
        // Down as long as a real restart, at least an election timeout: a former Primary
        // Replica back sooner takes its role back at once (openraft restores it), which would
        // hide what a stop that hands nothing over costs.
        std::thread::sleep(ELECTION_TIMEOUT_MAX);
        let config = node_config(dir.path(), deadline);
        let back = up(Arc::new(RealFs), &config, &network);
        // Paced by `/readyz` alone, as Kubernetes does (thoth-ng-5eyq.130).
        until(Duration::from_secs(60), "not ready", || {
            readyz(&back).0 == StatusCode::OK
        });
        serving.blocking_write().push((back.id(), back.api.clone()));
        nodes.insert(k, back);
    }
    done.store(true, Ordering::SeqCst);
    let (writes, [put, get], failed) = client.join().unwrap();
    eprintln!(
        "{writes} writes and gets through three planned restarts: the longest write took \
         {put:?}, the longest get {get:?}, beside an election timeout of 3 to 4 s"
    );
    assert!(failed.is_empty(), "{failed:#?}");
    // Measured, not judged: a loaded machine slows the pauses. Bounded well inside the request
    // deadline all the same.
    assert!(put.max(get) < deadline / 3, "{put:?} {get:?}");
}

#[test]
fn a_planned_stop_whose_hand_over_no_data_replica_answers_stops_all_the_same_in_its_bound() {
    let network = InMemoryNetwork::new(0, Faults::default());
    let dirs: Vec<_> = (0..3).map(|_| tempfile::tempdir().unwrap()).collect();
    let mut nodes = cluster(&network, &dirs, Duration::from_secs(30));
    create(&nodes[0], &decl("replicated", 1, 3));
    let identity = same(&nodes)
        .collection(1, "replicated")
        .unwrap()
        .identity(0);
    runtime().block_on(async {
        assert_eq!(put(&nodes[0], "replicated", 0, "").await.0, StatusCode::OK);
    });
    // The Primary Replica's Node is cut off from the others, then stopped as planned: no Data
    // Replica answers its hand-over, each tried for 5 s, 10 s in all, and it stops all the
    // same, its Replica's stop and a loaded machine's margin past that.
    let p = led(&nodes, identity);
    let cut_off = nodes.remove(p);
    for node in &nodes {
        network.partition(&cut_off.id().to_string(), &node.id().to_string());
    }
    let (closed, handed_over) = planned_stop(&network, cut_off);
    assert!(closed < Duration::from_secs(15), "{closed:?}");
    assert_eq!(handed_over, Some((1, 0)));
    network.heal();
    // The others elect and serve.
    runtime().block_on(async {
        let put = || put(&nodes[0], "replicated", 1, "");
        assert_eq!(
            until_ok(Duration::from_secs(60), put).await.0,
            StatusCode::OK
        );
    });
}

/// thoth-ng-5eyq.26.14: the last Node of a full shutdown. Of three Nodes, the two that do not hold
/// the Primary Replica stop as planned, then the one holding it. Their addresses take each call
/// and never answer, as a host gone whose connection hangs, counting the messages they are sent:
/// each is asked once whether it takes the role, passed over once its ask goes unanswered for
/// 1 s, and sent no hand-over, so the close waits out none. Fails without the ask: neither is
/// asked, and each is tried for 5 s, 10 s in all.
#[test]
fn the_last_node_of_a_full_shutdown_waits_out_no_hand_over() {
    let network = InMemoryNetwork::new(0, Faults::default());
    let dirs: Vec<_> = (0..3).map(|_| tempfile::tempdir().unwrap()).collect();
    let mut nodes = cluster(&network, &dirs, Duration::from_secs(30));
    create(&nodes[0], &decl("replicated", 1, 3));
    let identity = same(&nodes)
        .collection(1, "replicated")
        .unwrap()
        .identity(0);
    hand_to(&nodes, 0, identity);
    runtime().block_on(async {
        let put = || put(&nodes[0], "replicated", 0, "");
        assert_eq!(
            until_ok(Duration::from_secs(30), put).await.0,
            StatusCode::OK
        );
    });
    let (asked, handed) = (Arc::new(AtomicU64::new(0)), Arc::new(AtomicU64::new(0)));
    let cluster = network.keyed(Some(blake3::hash(CLUSTER_KEY.as_bytes())));
    for _ in 1..3 {
        let leaving = nodes.remove(1);
        let gone = leaving.id();
        planned_stop(&network, leaving);
        let (asked, handed) = (Arc::clone(&asked), Arc::clone(&handed));
        cluster.serve(
            &gone.to_string(),
            Arc::new(move |request: Vec<u8>| {
                match group_message(&request).as_deref() {
                    Some("TakesRole") => asked.fetch_add(1, Ordering::SeqCst),
                    Some("TransferLeader") => handed.fetch_add(1, Ordering::SeqCst),
                    _ => 0,
                };
                Box::pin(std::future::pending())
            }),
        );
    }
    let (closed, handed_over) = planned_stop(&network, nodes.remove(0));
    assert_eq!(handed_over, Some((1, 0)));
    let counts = (asked.load(Ordering::SeqCst), handed.load(Ordering::SeqCst));
    assert_eq!(
        counts,
        (2, 0),
        "asked whether they take the role, and handed it"
    );
    // A backstop: the hand-overs alone take 10 s without the ask, 2 s with it.
    assert!(closed < Duration::from_secs(9), "{closed:?}");
}

/// The Node of `nodes` whose Replica of Shard `identity` the Primary Replica on `nodes[p]` hands
/// its role to first as its Node stops, each Data Replica holding every entry it holds: the one
/// of the lowest id. Waits until each does.
fn first_handed(nodes: &[Node], p: usize, identity: ShardIdentity) -> usize {
    until(Duration::from_secs(60), "every entry held", || {
        let m = replica_on(&nodes[p], identity)
            .raft()
            .metrics()
            .borrow_watched()
            .clone();
        let mut matched = m.replication.unwrap_or_default().into_values();
        matched.all(|l| l.map(|l| l.index) == m.last_log_index)
    });
    let others = (0..nodes.len()).filter(|k| *k != p);
    others.min_by_key(|k| nodes[*k].id()).unwrap()
}

/// Three Nodes, the Primary Replica of a Collection of one Shard on Node 0 and a write applied
/// everywhere; the Node Node 0 hands the role to first ([`first_handed`]), which leaves, and the
/// other, which stays, by id.
fn two_stopping(network: &Arc<InMemoryNetwork>, dirs: &[tempfile::TempDir]) -> TwoStopping {
    let nodes = cluster(network, dirs, Duration::from_secs(30));
    create(&nodes[0], &decl("replicated", 1, 3));
    let identity = same(&nodes)
        .collection(1, "replicated")
        .unwrap()
        .identity(0);
    hand_to(&nodes, 0, identity);
    runtime().block_on(async {
        let put = || put(&nodes[0], "replicated", 0, "");
        assert_eq!(
            until_ok(Duration::from_secs(30), put).await.0,
            StatusCode::OK
        );
    });
    let leaving = first_handed(&nodes, 0, identity);
    let staying = 3 - leaving;
    let ids = (nodes[leaving].id(), nodes[staying].id());
    TwoStopping {
        nodes,
        identity,
        leaving,
        ids,
    }
}

struct TwoStopping {
    nodes: Vec<Node>,
    identity: ShardIdentity,
    /// The index of the Node that leaves.
    leaving: usize,
    /// The ids of the Node that leaves and of the one that stays.
    ids: (Uuid, Uuid),
}

/// The id of the Node of `nodes` whose Replica of Shard `identity` leads its group, once one does.
fn led_by(nodes: &[Node], identity: ShardIdentity) -> Uuid {
    nodes[led(nodes, identity)].id()
}

/// thoth-ng-5eyq.26.14: two Nodes stopping at once. The Data Replica the Primary Replica would
/// hand its role to first began its planned stop as the Primary Replica's Node stops as planned:
/// asked, it takes no hand-over, and the role goes to the other. Fails without the ask and the
/// refusal: the Node leaving takes it, and its group elects once it stops.
#[test]
fn a_planned_stop_hands_the_primary_replica_to_no_node_leaving_too() {
    let network = InMemoryNetwork::new(0, Faults::default());
    let dirs: Vec<_> = (0..3).map(|_| tempfile::tempdir().unwrap()).collect();
    let TwoStopping {
        mut nodes,
        identity,
        leaving,
        ids: (_, staying),
    } = two_stopping(&network, &dirs);
    nodes[leaving].coordinator.stop(Stop::Terminated);
    let (_, handed_over) = planned_stop(&network, nodes.remove(0));
    assert_eq!(handed_over, Some((1, 1)));
    assert_eq!(led_by(&nodes, identity), staying);
}

/// thoth-ng-5eyq.26.14: a Node that began its planned stop after it answered whether it takes the
/// role, as two Nodes stopping at once may, answered for here by a handler that takes every ask:
/// it refuses the hand-over that follows, so it never leads, and the Primary Replica's Node stops
/// once it waited it out, its group electing the Data Replica that stays. Fails without the
/// refusal: the Node leaving takes the role.
#[test]
fn a_node_leaving_refuses_a_hand_over_it_said_it_would_take() {
    let network = InMemoryNetwork::new(0, Faults::default());
    let dirs: Vec<_> = (0..3).map(|_| tempfile::tempdir().unwrap()).collect();
    let TwoStopping {
        mut nodes,
        identity,
        leaving,
        ids: (gone, staying),
    } = two_stopping(&network, &dirs);
    let mut takes = Vec::new();
    ciborium::into_writer(&Ok::<(), String>(()), &mut takes).unwrap();
    wrap(&network, gone, move |handler| {
        Arc::new(
            move |request: Vec<u8>| match group_message(&request).as_deref() {
                Some("TakesRole") => Box::pin(std::future::ready(takes.clone())),
                _ => handler(request),
            },
        )
    });
    nodes[leaving].coordinator.stop(Stop::Terminated);
    let (_, handed_over) = planned_stop(&network, nodes.remove(0));
    assert_eq!(handed_over, Some((1, 0)));
    assert_eq!(led_by(&nodes, identity), staying);
}

/// thoth-ng-5eyq.75: a planned stop hands its Primary Replica over to a Data Replica whose disk
/// syncs slowly, as a loaded machine's does. Taking the role costs that Data Replica two syncs
/// of its Replication WAL one after the other, its vote as it stands for the role and its vote
/// once granted, each of which its Raft waits on: 1.25 s each here, 2.5 s in all, past the 2 s
/// each Data Replica was given. Its Engine's syncs are as slow, and it is held at the group
/// commit of an entry it has yet to apply, as an Engine stalled on its disk: nothing on the way
/// waits on its applies. Fails with 2 s, the hand-over given up and the group left to elect.
#[test]
fn a_planned_stop_hands_the_primary_replica_over_to_a_data_replica_whose_disk_syncs_slowly() {
    const SLOW: Duration = Duration::from_millis(1_250);
    let network = InMemoryNetwork::new(0, Faults::default());
    let dirs: Vec<_> = (0..3).map(|_| tempfile::tempdir().unwrap()).collect();
    let configs: Vec<Config> = (dirs.iter())
        .map(|d| node_config(d.path(), Duration::from_secs(30)))
        .collect();
    let disks: Vec<Arc<HeldFs>> = (0..3).map(|_| Arc::default()).collect();
    let fs = disks.clone();
    let mut nodes = cluster_on(&network, &configs, move |i| {
        Arc::new(Held(Arc::clone(&fs[i])))
    });
    create(&nodes[0], &decl("replicated", 1, 3));
    let c = same(&nodes).collection(1, "replicated").unwrap().clone();
    let identity = c.identity(0);
    hand_to(&nodes, 0, identity);
    let write = |i: u64| {
        let (status, written) = runtime().block_on(put(&nodes[0], "replicated", i, ""));
        assert_eq!(status, StatusCode::OK, "{written}");
    };
    (0..10).for_each(write);
    // The other Data Replicas' disks slow down, and their Canonical logs stop syncing.
    for k in 1..3 {
        let shard = (dirs[k].path().join("collections"))
            .join(c.id.to_string())
            .join(format!("shard-{}", c.shards[0].shard_id));
        assert!(shard.join("docs").is_dir(), "{shard:?}");
        disks[k].slow(dirs[k].path(), SLOW);
        disks[k].hold(shard.join("docs"));
    }
    write(10);
    until(Duration::from_secs(60), "each Engine held", || {
        (disks[1..].iter()).all(|d| !d.waited.lock().unwrap().is_empty())
    });
    // Each Data Replica holds every entry durably, as the Primary Replica heard: no sync of its
    // Replication WAL is under way, so taking the role costs the two syncs alone.
    until(Duration::from_secs(60), "every entry held", || {
        let m = replica_on(&nodes[0], identity)
            .raft()
            .metrics()
            .borrow_watched()
            .clone();
        let mut matched = m.replication.unwrap_or_default().into_values();
        matched.all(|l| l.map(|l| l.index) == m.last_log_index)
    });
    let (closed, handed_over) = planned_stop(&network, nodes.remove(0));
    // Fast again, so the Nodes left close at once, the check passed or not.
    for k in 1..3 {
        disks[k].slow(dirs[k].path(), Duration::ZERO);
        disks[k].release();
    }
    assert_eq!(handed_over, Some((1, 1)), "closed in {closed:?}");
}

/// The disk of a Replica a Shard snapshot is sent to, as its Replica generations past the first,
/// under `gen-`, are imported: what is written and read there counted, each write as slow as
/// `slow`, and the import held at each of `holds`.
#[derive(Default)]
struct ImportDisk {
    slow: Duration,
    holds: Mutex<Vec<Hold>>,
    /// The crash points passed, in order.
    seen: Mutex<Vec<String>>,
    /// The bytes written and read under a `gen-` directory.
    io: AtomicU64,
    /// The bytes said to be free, if not those that are.
    available: Mutex<Option<u64>>,
}

/// Where an import is held once: at a crash point, or its next write, `"write"`, once it wrote and
/// read `after` bytes; for how long from when it comes there, or until [`ImportDisk::release`].
struct Hold {
    at: &'static str,
    after: u64,
    lasts: Option<Duration>,
    since: Option<Instant>,
}

impl ImportDisk {
    fn hold(&self, at: &'static str, after: u64, lasts: Option<Duration>) {
        let hold = Hold {
            at,
            after,
            lasts,
            since: None,
        };
        self.holds.lock().unwrap().push(hold);
    }

    fn release(&self) {
        self.holds.lock().unwrap().clear();
    }

    /// Whether it is still to hold an import, or holds one.
    fn holds(&self) -> bool {
        !self.holds.lock().unwrap().is_empty()
    }

    /// Whether the import waits where it is held.
    fn reached(&self) -> bool {
        let holds = self.holds.lock().unwrap();
        holds.iter().any(|h| h.since.is_some())
    }

    /// The import comes at `at`: it waits there while it is held there.
    fn come(&self, at: &str) {
        loop {
            {
                let mut holds = self.holds.lock().unwrap();
                let io = self.io.load(Ordering::SeqCst);
                let here = |h: &Hold| h.at == at && io >= h.after;
                let Some(i) = holds.iter().position(here) else {
                    return;
                };
                let since = *holds[i].since.get_or_insert_with(Instant::now);
                if holds[i].lasts.is_some_and(|lasts| since.elapsed() >= lasts) {
                    holds.remove(i);
                    return;
                }
            }
            std::thread::sleep(Duration::from_millis(10));
        }
    }

    fn seen(&self, point: &str) -> bool {
        self.seen.lock().unwrap().iter().any(|p| p == point)
    }
}

/// [`ImportDisk`] as a filesystem.
struct OnImportDisk(Arc<ImportDisk>);

struct ImportFile {
    file: Box<dyn FsFile>,
    disk: Arc<ImportDisk>,
}

impl OnImportDisk {
    fn file(&self, path: &Path, file: Box<dyn FsFile>) -> Box<dyn FsFile> {
        let imported = path.components().any(|c| {
            let name = c.as_os_str().to_string_lossy();
            name.starts_with("gen-")
        });
        let disk = Arc::clone(&self.0);
        match imported {
            true => Box::new(ImportFile { file, disk }),
            false => file,
        }
    }
}

impl Fs for OnImportDisk {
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
        RealFs.sync_dir(dir)
    }
    fn crash_point(&self, name: &str) -> Result<(), FsError> {
        self.0.seen.lock().unwrap().push(name.to_owned());
        self.0.come(name);
        Ok(())
    }
    fn available(&self, path: &Path) -> Result<u64, FsError> {
        match *self.0.available.lock().unwrap() {
            Some(bytes) => Ok(bytes),
            None => RealFs.available(path),
        }
    }
}

impl FsFile for ImportFile {
    fn len(&self) -> u64 {
        self.file.len()
    }
    fn append(&mut self, buf: &[u8]) -> Result<(), FsError> {
        self.disk.come("write");
        std::thread::sleep(self.disk.slow);
        self.disk.io.fetch_add(buf.len() as u64, Ordering::SeqCst);
        self.file.append(buf)
    }
    fn read_at(&self, offset: u64, buf: &mut [u8]) -> Result<(), FsError> {
        self.disk.io.fetch_add(buf.len() as u64, Ordering::SeqCst);
        self.file.read_at(offset, buf)
    }
    fn will_need(&self, offset: u64, len: u64) {
        self.file.will_need(offset, len)
    }
    fn set_len(&mut self, len: u64) -> Result<(), FsError> {
        self.file.set_len(len)
    }
    fn sync_data(&self) -> Result<(), FsError> {
        self.file.sync_data()
    }
    fn sync_all(&self) -> Result<(), FsError> {
        self.file.sync_all()
    }
}

/// A cluster of three whose Data Replica on Node `d`, its files on `disk`, was down while its
/// group committed past the retained Replication WAL, and is back, still cut off from the others:
/// once healed it is sent a Shard snapshot of `large` documents of 64 KiB, sealed and indexed,
/// and a few small ones.
struct BehindThePurge {
    network: Arc<InMemoryNetwork>,
    dirs: Vec<tempfile::TempDir>,
    configs: Vec<Config>,
    nodes: Vec<Node>,
    identity: ShardIdentity,
    d: usize,
}

impl BehindThePurge {
    fn new(disk: &Arc<ImportDisk>, large: u64) -> Self {
        let network = InMemoryNetwork::new(0, Faults::default());
        let dirs: Vec<_> = (0..3).map(|_| tempfile::tempdir().unwrap()).collect();
        let deadline = Duration::from_secs(30);
        let configs = retaining(dirs.iter().map(|d| node_config(d.path(), deadline)));
        let mut nodes = cluster_on(&network, &configs, |_| Arc::new(RealFs));
        let mut declared = decl("replicated", 1, 3);
        declared["fields"]["author"] = json!({});
        create(&nodes[0], &declared);
        let c = same(&nodes).collection(1, "replicated").unwrap().clone();
        let identity = c.identity(0);
        let mut rng = Rng::new(large);
        for i in 0..large {
            // Random, so it compresses by half at most.
            let author: String = (0..4 << 10)
                .map(|_| format!("{:016x}", rng.below(u64::MAX)))
                .collect();
            let body = json!({ "fields": { "title": format!("large {i}"), "author": author } })
                .to_string();
            let path = path("replicated", &format!("pk-large-{i}"));
            let api = &nodes[i as usize % 3].api;
            let written = || call(api, "PUT", &path, &body);
            let written = runtime().block_on(until_ok(Duration::from_secs(60), written));
            assert_eq!(written.0, StatusCode::OK, "{}", written.1);
        }
        let write = |node: &Node, i: u64| write_small(node, i);
        for i in 0..10 {
            write(&nodes[i as usize % 3], i);
        }
        indexed_everywhere(&nodes, identity);
        let p = led(&nodes, identity);
        let (d, to) = ((p + 1) % 3, nodes[(p + 2) % 3].id());
        let at = (d, &configs[d], to);
        let fs = Arc::new(OnImportDisk(Arc::clone(disk)));
        behind_the_purge_on(fs, &network, &mut nodes, at, identity, 10..200, write);
        let served: Vec<_> = (0..3).filter(|n| *n != d).collect();
        until(Duration::from_secs(60), "not sealed and indexed", || {
            served.iter().all(|n| {
                let shard = replica_on(&nodes[*n], identity).shard().unwrap();
                let view = shard.search_view();
                view.manifest().segment_coverage() >= shard.applied().map_or(0, |a| a.seq)
            })
        });
        Self {
            network,
            dirs,
            configs,
            nodes,
            identity,
            d,
        }
    }

    fn generation(&self) -> Option<u64> {
        generation_on(&self.nodes[self.d], self.identity)
    }

    /// Waits until the Replica on Node `d` serves a Replica generation installed and applied what
    /// the Primary Replica committed.
    fn installed_and_caught_up(&self) {
        until(
            Duration::from_secs(180),
            "a Shard snapshot installed",
            || self.generation().is_some_and(|g| g >= 1),
        );
        let primary = led(&self.nodes, self.identity);
        write_small(&self.nodes[primary], 200);
        let applied = |n: usize| applied_and_held(&self.nodes[n], self.identity).0;
        let target = applied(primary);
        until(Duration::from_secs(60), "caught up", || {
            applied(self.d) >= target
        });
    }

    /// Heals the network, and waits until a fourth Shard snapshot is sent to Node `d`, none
    /// installed, each longer after the last chunk of the one before: 0.5 s, 1 s, then 2 s at
    /// least, however slow the machine. The chunks sent, by number.
    fn sent_again_later_each_time(&self) -> Vec<Option<u64>> {
        let came = Arc::new(Mutex::new(Vec::new()));
        let seen = Arc::clone(&came);
        let begun = self.transfers(move |_, n| seen.lock().unwrap().push((Instant::now(), n)));
        self.network.heal();
        until(Duration::from_secs(180), "a fourth transfer", || {
            begun.lock().unwrap().len() >= 4
        });
        assert_eq!(self.generation(), Some(0));
        let came = came.lock().unwrap().clone();
        let next = came.windows(2).filter(|w| w[1].1 == Some(0));
        let waits: Vec<Duration> = next.map(|w| w[1].0 - w[0].0).collect();
        let least = [500, 1_000, 2_000].map(Duration::from_millis);
        let longer = waits.iter().zip(least).all(|(wait, least)| *wait >= least);
        assert!(waits.len() >= 3 && longer, "{waits:?}");
        came.into_iter().map(|(_, n)| n).collect()
    }

    /// What Node `d` is sent of Shard snapshots from now on: the transfers begun, by number, in
    /// order; `before` is given each chunk and end as it comes, by its name and chunk number.
    fn transfers(
        &self,
        before: impl Fn(&str, Option<u64>) + Send + Sync + 'static,
    ) -> Arc<Mutex<Vec<u64>>> {
        let begun = Arc::new(Mutex::new(Vec::new()));
        let (seen, before) = (Arc::clone(&begun), Arc::new(before));
        wrap(&self.network, self.nodes[self.d].id(), move |handler| {
            Arc::new(move |request: Vec<u8>| {
                let name = group_message(&request).unwrap_or_default();
                if name.starts_with("Snapshot") {
                    let n = chunk_field(&request, "n");
                    before(&name, n);
                    let transfer = chunk_field(&request, "transfer").filter(|_| n == Some(0));
                    let mut seen = seen.lock().unwrap();
                    if let Some(transfer) = transfer.filter(|t| seen.last() != Some(t)) {
                        seen.push(transfer);
                    }
                }
                handler(request)
            })
        });
        begun
    }
}

/// Writes small document `i` of the Collection `replicated` through `node`.
fn write_small(node: &Node, i: u64) {
    let put = || put(node, "replicated", i, "");
    let (status, written) = runtime().block_on(until_ok(Duration::from_secs(60), put));
    assert_eq!(status, StatusCode::OK, "{written}");
}

/// thoth-ng-5eyq.26.5: a large Shard's snapshot sent to a slow disk over a poor link installs in
/// the one transfer begun, nothing of it sent anew. Its disk holds a write, then what is left at
/// its end, for longer than an answer is waited for; and a chunk's answer is lost, the two Nodes
/// cut off from each other for 5 s from there. Fails with a transfer given up at the first chunk
/// or end not answered.
#[test]
fn a_large_shard_s_snapshot_to_a_slow_disk_over_a_poor_link_installs_in_one_transfer() {
    // `groups::SNAPSHOT_ANSWER_WITHIN`, and 2 s.
    const LONGER: Option<Duration> = Some(Duration::from_secs(12));
    let disk = Arc::new(ImportDisk {
        slow: Duration::from_millis(5),
        ..Default::default()
    });
    let cluster = BehindThePurge::new(&disk, 160);
    disk.hold("write", 4 << 20, LONGER);
    disk.hold("import.files_synced", 0, LONGER);
    let d = cluster.nodes[cluster.d].id().to_string();
    let others = cluster.nodes.iter().map(|n| n.id().to_string());
    let others: Vec<String> = others.filter(|n| *n != d).collect();
    let (network, cut) = (
        Arc::clone(&cluster.network),
        Arc::new(AtomicBool::new(false)),
    );
    let cut_off = Arc::clone(&cut);
    let begun = cluster.transfers(move |_, n| {
        if n == Some(6) && !cut_off.swap(true, Ordering::SeqCst) {
            for other in &others {
                network.partition(&d, other);
            }
            let network = Arc::clone(&network);
            std::thread::spawn(move || {
                std::thread::sleep(Duration::from_secs(5));
                network.heal();
            });
        }
    });
    let sent = Instant::now();
    cluster.network.heal();
    cluster.installed_and_caught_up();
    println!("installed {:?} after it was reached", sent.elapsed());
    assert!(!disk.holds(), "never held at one of the two");
    assert!(cut.load(Ordering::SeqCst), "never cut off");
    assert!(sent.elapsed() > Duration::from_secs(12 + 12), "held apart");
    assert_eq!(begun.lock().unwrap().len(), 1, "transfers begun");
    assert_eq!(cluster.generation(), Some(1));
    let shard = replica_on(&cluster.nodes[cluster.d], cluster.identity).shard();
    let files = shard.unwrap().pin().manifest().sums.clone();
    let bytes: u64 = files.iter().flatten().map(|s| s.0).sum();
    assert!(bytes > 10 << 20, "a Shard of {bytes} bytes");
    // Through it as the Primary Replica, the large documents read back.
    let (d, identity) = (cluster.d, cluster.identity);
    hand_to(&cluster.nodes, d, identity);
    let path = path("replicated", "pk-large-7");
    let api = &cluster.nodes[d].api;
    let got = || call(api, "GET", &path, "");
    let (status, got) = runtime().block_on(until_ok(Duration::from_secs(60), got));
    let title = &got["fields"]["title"];
    assert_eq!((status, title), (StatusCode::OK, &json!("large 7")));
}

/// What a Shard snapshot of `large` documents of 64 KiB costs its receiver from its end's coming
/// to its answer: the bytes written and read of what it imported, its Node's host over it
/// included, and those its Engine's database wrote; and the bytes of its files, and how many.
fn cost_of_the_end(large: u64) -> (u64, u64, usize) {
    let disk = Arc::new(ImportDisk::default());
    let cluster = BehindThePurge::new(&disk, large);
    let keyspaces = cluster.dirs[cluster.d].path().join("directories/keyspaces");
    let database = move || {
        let mut bytes = 0;
        let mut dirs = vec![keyspaces.clone()];
        while let Some(dir) = dirs.pop() {
            for e in std::fs::read_dir(dir).into_iter().flatten().flatten() {
                match e.file_type() {
                    Ok(t) if t.is_dir() => dirs.push(e.path()),
                    _ => bytes += e.metadata().map_or(0, |m| m.len()),
                }
            }
        }
        bytes
    };
    assert!(database() > 0, "no database there");
    let cost = Arc::new(Mutex::new(None));
    let (io, kept) = (Arc::clone(&disk), Arc::clone(&cost));
    wrap(&cluster.network, cluster.nodes[cluster.d].id(), |handler| {
        Arc::new(move |request: Vec<u8>| {
            let end = group_message(&request).as_deref() == Some("SnapshotEnd");
            let now = end.then(|| (io.io.load(Ordering::SeqCst), database()));
            let answer = handler(request);
            let (io, kept, database) = (Arc::clone(&io), Arc::clone(&kept), database.clone());
            Box::pin(async move {
                let answer = answer.await;
                if let Some((files, written)) = now {
                    let files = io.io.load(Ordering::SeqCst) - files;
                    let cost = files + database().saturating_sub(written);
                    kept.lock().unwrap().get_or_insert(cost);
                }
                answer
            })
        })
    });
    cluster.network.heal();
    cluster.installed_and_caught_up();
    let shard = replica_on(&cluster.nodes[cluster.d], cluster.identity).shard();
    let sums = shard.unwrap().pin().manifest().sums.clone();
    let bytes = sums.iter().flatten().map(|s| s.0).sum();
    let cost = cost.lock().unwrap().expect("an end");
    (cost, bytes, sums.len())
}

/// thoth-ng-5eyq.26.5: what is left of a Shard snapshot once its end came, its Node's host over
/// what it imported included, does not grow with the Shard's bytes, only with the files its
/// Manifest names, a few hundred bytes each: under a hundredth of what a Shard five times as
/// large adds, so one bound holds for every size. Fails with the records imported at its end.
#[test]
fn the_end_of_a_shard_snapshot_costs_its_receiver_the_same_whatever_the_shard_s_size() {
    let (small, small_bytes, small_files) = cost_of_the_end(32);
    let (large, large_bytes, large_files) = cost_of_the_end(160);
    let said = format!(
        "{small} bytes at the end of {small_bytes} in {small_files} files, \
         {large} bytes at the end of {large_bytes} in {large_files}"
    );
    println!("{said}");
    assert!(large_bytes > 4 * small_bytes, "{said}");
    let grew = large.saturating_sub(small);
    assert!(grew < (large_bytes - small_bytes) / 100, "{said}");
}

/// thoth-ng-5eyq.26.5: a Replica whose disk is short of room refuses each Shard snapshot sent to
/// it at its first chunk, and is sent the next after a longer wait each time, not several a
/// second for as long as that lasts; once there is room, one installs.
#[test]
fn a_replica_short_of_room_is_sent_a_shard_snapshot_again_later_each_time_and_installs_once_there_is_room(
) {
    let disk = Arc::new(ImportDisk::default());
    let cluster = BehindThePurge::new(&disk, 0);
    *disk.available.lock().unwrap() = Some(1 << 20);
    let chunks = cluster.sent_again_later_each_time();
    let first = chunks.iter().all(|n| *n == Some(0));
    assert!(first, "a chunk sent past the first refused: {chunks:?}");
    *disk.available.lock().unwrap() = None;
    cluster.installed_and_caught_up();
}

/// thoth-ng-5eyq.26.5: a Shard snapshot whose Primary Replica's disk damaged a file of it is sent
/// again after a longer wait each time too, and installs once the file is as it was written.
/// Fails with its read's failure taken for one of the moment.
#[test]
fn a_shard_snapshot_its_sender_cannot_read_whole_is_sent_again_later_each_time() {
    let cluster = BehindThePurge::new(&Arc::default(), 0);
    let mut written = Vec::new();
    // On both Nodes one may be sent from, every Pack's block directory: a compaction replaces some.
    for n in (0..3).filter(|n| *n != cluster.d) {
        let catalog = cluster.nodes[n].coordinator.catalog();
        let c = catalog.collection(1, "replicated").unwrap().id;
        let packs = (cluster.dirs[n].path().join("collections"))
            .join(c.to_string())
            .join("shard-1/docs/segments");
        let files = std::fs::read_dir(packs).unwrap().map(|e| e.unwrap().path());
        for file in files.filter(|p| p.extension().is_some_and(|e| e == "dir")) {
            let Ok(bytes) = std::fs::read(&file) else {
                continue;
            };
            let mut damaged = bytes.clone();
            damaged[70] ^= 1;
            std::fs::write(&file, damaged).unwrap();
            written.push((file, bytes));
        }
    }
    assert!(!written.is_empty());
    cluster.sent_again_later_each_time();
    for (file, bytes) in written {
        std::fs::write(file, bytes).unwrap();
    }
    cluster.installed_and_caught_up();
}

/// thoth-ng-5eyq.26.5: a Node dropped while its disk holds a Shard snapshot's import waits for it
/// no longer than a stop does, and the Node that sends it not at all, though the in-memory
/// transport runs the one's handlers on the other's runtime. Fails with the import on the runtime
/// that asked, the sender waiting as long, and with the groups' runtime waited out, the receiver
/// then not ending until its disk answers.
#[test]
fn a_node_dropped_while_its_disk_holds_a_shard_snapshot_s_import_ends_and_so_does_its_sender() {
    let disk = Arc::new(ImportDisk::default());
    disk.hold("write", 0, None);
    let mut cluster = BehindThePurge::new(&disk, 0);
    cluster.network.heal();
    until(Duration::from_secs(120), "an import under way", || {
        disk.reached()
    });
    let sender = led(&cluster.nodes, cluster.identity);
    // `groups::LET_GO_WITHIN`, and a loaded machine's margin, for the Node whose disk it is.
    let bounds = [(sender, 15), (cluster.d, 30 + 15)];
    for (id, within) in bounds.map(|(n, within)| (cluster.nodes[n].id(), within)) {
        let at = cluster.nodes.iter().position(|n| n.id() == id);
        let node = cluster.nodes.remove(at.unwrap());
        cluster.network.stop(&id.to_string());
        let (ended, end) = std::sync::mpsc::channel();
        let began = Instant::now();
        std::thread::spawn(move || {
            stop(node);
            let _ = ended.send(());
        });
        let ended = end.recv_timeout(Duration::from_secs(within));
        let held = disk.reached();
        println!("Node {id} dropped in {:?}", began.elapsed());
        if ended.is_err() {
            disk.release();
        }
        assert!(ended.is_ok() && held, "{ended:?}, its disk held: {held}");
    }
    disk.release();
}

/// thoth-ng-5eyq.68, thoth-ng-5eyq.26.5: a Node stops as planned while its Replica imports a
/// Shard snapshot, the import waiting on its disk, at a directory loaded then at a file's write.
/// Its close does not wait for it: it ends within the planned stop's bound while the disk still
/// holds, the generation half imported marked so. Once the disk answers, the import goes no
/// further and the generation is removed. Back, the Replica is sent a Shard snapshot again,
/// installs it and catches up. Fails with the close waiting the import out, and with the import
/// finishing.
#[test]
fn a_planned_stop_with_a_shard_snapshot_import_under_way_closes_in_its_bound_and_the_replica_catches_up_once_back(
) {
    for at in ["import.directory_loaded", "write"] {
        let disk = Arc::new(ImportDisk::default());
        disk.hold(at, 0, None);
        let mut cluster = BehindThePurge::new(&disk, 0);
        let (d, identity) = (cluster.d, cluster.identity);
        cluster.network.heal();
        until(Duration::from_secs(120), "an import under way", || {
            disk.reached()
        });
        let c = same(&cluster.nodes).collection(1, "replicated").unwrap().id;
        let shard = (cluster.dirs[d].path().join("collections"))
            .join(c.to_string())
            .join("shard-1");
        let generations = || {
            let names = std::fs::read_dir(&shard).unwrap();
            let names = names.map(|e| e.unwrap().file_name().into_string().unwrap());
            names
                .filter(|n| n.starts_with("gen-"))
                .collect::<Vec<String>>()
        };
        let leaving = cluster.nodes.remove(d);
        let (closed, _) = planned_stop_within(&cluster.network, leaving, || {
            let [imported] = &generations()[..] else {
                panic!("{at}: {:?}", generations())
            };
            assert!(shard.join(imported).join("IMPORTING").exists(), "{at}");
            // The disk answers again once the close ended: the import goes no further.
            disk.release();
        });
        assert!(closed < CLOSE_BOUND, "{at}: {closed:?}");
        until(
            Duration::from_secs(60),
            "the import's generation removed",
            || generations().is_empty(),
        );
        assert!(!disk.seen("import.unmarked"), "{at}: the import went on");
        // What the import held of the Engine goes once it gave up.
        let back = open_again(Arc::new(RealFs), &cluster.configs[d], &cluster.network);
        cluster.nodes.insert(d, back);
        until(Duration::from_secs(60), "its Replica runs", || {
            !(cluster.nodes[d].coordinator.groups().running_replicas()).is_empty()
        });
        assert!(replica_on(&cluster.nodes[d], identity).shard().is_some());
        cluster.installed_and_caught_up();
    }
}

/// [`planned_stop`], `then` called once its close ended.
fn planned_stop_within(
    network: &InMemoryNetwork,
    node: Node,
    then: impl FnOnce(),
) -> (Duration, Option<(usize, usize)>) {
    node.coordinator.stop(Stop::Terminated);
    let start = Instant::now();
    node.coordinator.close();
    let closed = start.elapsed();
    then();
    let handed_over = node.coordinator.groups().handed_over();
    network.stop(&node.id().to_string());
    stop(node);
    (closed, handed_over)
}

/// A planned stop's close at most, for replicated Shards: the product's bound and a loaded
/// machine's margin.
const CLOSE_BOUND: Duration =
    Duration::from_secs(thoth_server::coordinator::CLOSE_WITHIN.as_secs() + 5);

/// The Node of `config` on `network` opened again, its files through `fs`, once what its last
/// close left still closing let go of its Engine's Database (`Locked`): within 60 s.
fn open_again(fs: Arc<dyn Fs>, config: &Config, network: &Arc<InMemoryNetwork>) -> Node {
    let start = Instant::now();
    loop {
        match Coordinator::open_on(Arc::clone(&fs), config, Arc::clone(network)) {
            Ok(coordinator) => {
                return Node {
                    api: thoth_server::http::router(Arc::clone(&coordinator)),
                    coordinator,
                }
            }
            Err(e) if e.to_string().ends_with("Locked") => {
                assert!(start.elapsed() < Duration::from_secs(60), "{e}");
                std::thread::sleep(Duration::from_millis(100));
            }
            Err(e) => panic!("{e}"),
        }
    }
}

/// The last entry Node `node`'s Replica of Shard `identity` applied, and the last its
/// Replication WAL holds.
fn applied_and_held(node: &Node, identity: ShardIdentity) -> (Option<u64>, Option<u64>) {
    let replica = replica_on(node, identity);
    let m = replica.raft().metrics().borrow_watched().clone();
    (m.last_applied.map(|l| l.index), m.last_log_index)
}

/// thoth-ng-5eyq.68: a Node with two replicated Shards stops as planned while something holds
/// one of them past its Replica's stop, as a Shard snapshot's import or an entry its Engine
/// applies waiting on its disk would. The other Shard closes, its writer drained, as soon as its
/// own Replica let go of it, not once the close's bound ended the wait for the first; back, the
/// Node serves every write acknowledged before and both Replicas catch up. Fails with each
/// Shard's close begun only once the slowest Replica stopped.
#[test]
fn a_planned_stop_closes_each_replicated_shard_as_soon_as_its_own_replica_let_go_of_it() {
    let network = InMemoryNetwork::new(0, Faults::default());
    let dirs: Vec<_> = (0..3).map(|_| tempfile::tempdir().unwrap()).collect();
    let configs: Vec<Config> = (dirs.iter())
        .map(|d| node_config(d.path(), Duration::from_secs(30)))
        .collect();
    let mut nodes = cluster_on(&network, &configs, |_| Arc::new(RealFs));
    create(&nodes[0], &decl("replicated", 2, 3));
    let c = same(&nodes).collection(1, "replicated").unwrap().clone();
    let (a, b) = (c.identity(0), c.identity(1));
    let write = |node: &Node, i: u64| {
        let put = || put(node, "replicated", i, "");
        let (status, written) = runtime().block_on(until_ok(Duration::from_secs(60), put));
        assert_eq!(status, StatusCode::OK, "{written}");
    };
    for i in 0..20 {
        write(&nodes[i as usize % 3], i);
    }
    let n = 2;
    let held = replica_on(&nodes[n], a).shard().unwrap();
    let closed_at = Arc::new(Mutex::new(None));
    let at = Arc::clone(&closed_at);
    let other = replica_on(&nodes[n], b).shard().unwrap();
    other.on_close(move || *at.lock().unwrap() = Some(Instant::now()));
    drop(other);
    let leaving = nodes.remove(n);
    let mut seen = None;
    let (closed, _) = planned_stop_within(&network, leaving, || {
        seen = Some((Instant::now(), *closed_at.lock().unwrap()));
        drop(held);
    });
    assert!(closed < CLOSE_BOUND, "{closed:?}");
    let (ended, b_closed) = seen.unwrap();
    let b_closed = b_closed.expect("Shard B closed before the close ended");
    let before = ended - b_closed;
    assert!(
        before >= Duration::from_secs(2),
        "Shard B closed only {before:?} before the close ended, at {closed:?}"
    );
    nodes.insert(n, open_again(Arc::new(RealFs), &configs[n], &network));
    for i in 0..20 {
        let got = runtime().block_on(until_ok(Duration::from_secs(60), || {
            get(&nodes[n], "replicated", i)
        }));
        assert_eq!(got.0, StatusCode::OK, "pk-{i}: {}", got.1);
    }
    for identity in [a, b] {
        let target = applied_and_held(&nodes[led(&nodes, identity)], identity).0;
        until(Duration::from_secs(60), "caught up", || {
            applied_and_held(&nodes[n], identity).0 >= target
        });
    }
}

/// The filesystem `inner`, where an Engine's group commit waits once it appended, before it
/// syncs, while `held` is set, as a disk that does not answer holds it, and the entries queued
/// behind it with it.
struct CommitHeld {
    inner: Arc<FaultFs>,
    held: Arc<AtomicBool>,
}

impl Fs for CommitHeld {
    fn create(&self, path: &Path) -> Result<Box<dyn FsFile>, FsError> {
        self.inner.create(path)
    }
    fn open(&self, path: &Path) -> Result<Box<dyn FsFile>, FsError> {
        self.inner.open(path)
    }
    fn open_append(&self, path: &Path) -> Result<Box<dyn FsFile>, FsError> {
        self.inner.open_append(path)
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
    fn crash_point(&self, name: &str) -> Result<(), FsError> {
        while name == "commit.appended" && self.held.load(Ordering::SeqCst) {
            std::thread::sleep(Duration::from_millis(10));
        }
        self.inner.crash_point(name)
    }
}

/// thoth-ng-5eyq.68: a Data Replica's Engine stops answering, its writer held in a group commit
/// and the entries committed after it queued behind, while the group acknowledges writes; its
/// Node stops as planned, the close cut at its bound, and the Node's end cuts what is left (a
/// power cut there). Back, the Replica catches up from its Replication WAL, and as the Primary
/// Replica serves every write acknowledged before the stop. Fails with a reopen that takes its
/// Replication WAL's entries as applied (INVARIANTS.md RS4).
#[test]
fn a_replicated_shard_whose_close_a_planned_stop_cut_short_holds_every_acknowledged_write_once_back(
) {
    let network = InMemoryNetwork::new(0, Faults::default());
    let dirs: Vec<_> = (0..3).map(|_| tempfile::tempdir().unwrap()).collect();
    let configs: Vec<Config> = (dirs.iter())
        .map(|d| node_config(d.path(), Duration::from_secs(30)))
        .collect();
    let (fault, held) = (Arc::new(FaultFs::new(unsynced_fs())), Arc::default());
    let fs: Arc<dyn Fs> = Arc::new(CommitHeld {
        inner: Arc::clone(&fault),
        held: Arc::clone(&held),
    });
    let mut nodes = cluster_on(&network, &configs, |i| match i {
        2 => Arc::clone(&fs),
        _ => Arc::new(RealFs),
    });
    create(&nodes[0], &decl("replicated", 1, 3));
    let identity = same(&nodes)
        .collection(1, "replicated")
        .unwrap()
        .identity(0);
    hand_to(&nodes, 0, identity);
    let write = |i: u64| {
        let put = || put(&nodes[0], "replicated", i, "");
        let (status, written) = runtime().block_on(until_ok(Duration::from_secs(60), put));
        assert_eq!(status, StatusCode::OK, "{written}");
    };
    (0..10).for_each(write);
    let applied = applied_and_held(&nodes[0], identity).0;
    until(Duration::from_secs(60), "Node 2 applied them", || {
        applied_and_held(&nodes[2], identity).0 >= applied
    });
    held.store(true, Ordering::SeqCst);
    (10..20).for_each(write);
    let applied = applied_and_held(&nodes[0], identity).0;
    until(
        Duration::from_secs(60),
        "Node 2's Replication WAL holds them",
        || applied_and_held(&nodes[2], identity).1 >= applied,
    );
    let (behind, _) = applied_and_held(&nodes[2], identity);
    assert!(
        behind < applied,
        "Node 2's Engine applied {behind:?} of {applied:?}"
    );
    let leaving = nodes.remove(2);
    let (closed, _) = planned_stop_within(&network, leaving, || {
        // The Node's end: the group commit held cuts the power as it goes on.
        fault.arm_crash_point("commit.appended");
        held.store(false, Ordering::SeqCst);
    });
    assert!(closed < CLOSE_BOUND, "{closed:?}");
    until(Duration::from_secs(60), "the power cut", || fault.crashed());
    nodes.insert(2, open_again(fault.recover(), &configs[2], &network));
    until(Duration::from_secs(120), "caught up", || {
        applied_and_held(&nodes[2], identity).0 >= applied
    });
    hand_to(&nodes, 2, identity);
    for i in 0..20 {
        // Asked again only while refused as unavailable: one not found is lost.
        let start = Instant::now();
        let got = loop {
            let got = runtime().block_on(get(&nodes[2], "replicated", i));
            let unavailable = got.0 == StatusCode::SERVICE_UNAVAILABLE;
            if !unavailable || start.elapsed() > Duration::from_secs(60) {
                break got;
            }
            std::thread::sleep(Duration::from_millis(50));
        };
        assert_eq!(got.0, StatusCode::OK, "pk-{i}: {}", got.1);
    }
}

/// Node `node`'s admin port.
fn admin_of(node: &Node) -> Router {
    let started = thoth_server::admin::Started::default();
    let _ = started.set(Arc::clone(&node.coordinator));
    let telemetry = thoth_engine::telemetry::Telemetry::new();
    thoth_server::admin::router(started, telemetry)
}

/// `PUT /cluster/replication-heartbeat` with `body` through `node`'s admin port, with `key`.
fn set_heartbeat(node: &Node, key: Option<&str>, body: &str) -> (StatusCode, Value) {
    let path = "/cluster/replication-heartbeat";
    runtime().block_on(call_as(&admin_of(node), key, "PUT", path, &[], body))
}

/// `GET /cluster/nodes` through `node`'s admin port.
fn listing(node: &Node) -> Value {
    let admin = admin_of(node);
    let (status, body) = runtime().block_on(call(&admin, "GET", "/cluster/nodes", ""));
    assert_eq!(status, StatusCode::OK, "{body}");
    body
}

/// The timing `node`'s Replica of Shard `identity` runs with, read from its openraft
/// configuration: its heartbeat, and the value its election timeouts are three to four times.
fn running_timing(node: &Node, identity: ShardIdentity) -> Timing {
    let replica = replica_on(node, identity);
    let config = replica.raft().config();
    assert_eq!(
        config.election_timeout_max * 3,
        config.election_timeout_min * 4
    );
    Timing {
        heartbeat_ms: config.heartbeat_interval,
        election_ms: config.election_timeout_min / 3,
    }
}

/// The configuration of three Nodes over `dirs` whose own heartbeat settings are `heartbeats`.
fn beating(dirs: &[tempfile::TempDir], heartbeats: [u64; 3]) -> Vec<Config> {
    (dirs.iter().zip(heartbeats))
        .map(|(dir, ms)| {
            let mut config = node_config(dir.path(), Duration::from_secs(30));
            config.server.replication_heartbeat = Duration::from_millis(ms);
            config
        })
        .collect()
}

/// thoth-ng-5eyq.134: a Node restarted whose Primary Replica's heartbeat is longer than the probes'
/// interval is ready soon after, its Shard idle, as each Confirmation is up to one heartbeat old as
/// it comes: where both run 5 s, and where the Node alone runs 1 s, a change of it rolling out.
/// Fails with one of 2 s or less asked for, or of two of its own heartbeats: it is ready after 5
/// minutes.
#[test]
fn a_node_restarted_under_a_slow_heartbeat_is_ready_once_its_idle_replica_is_confirmed() {
    let network = InMemoryNetwork::new(0, Faults::default());
    let dirs: Vec<_> = (0..3).map(|_| tempfile::tempdir().unwrap()).collect();
    let configs = beating(&dirs, [5_000; 3]);
    let mut nodes = cluster_on(&network, &configs, |_| Arc::new(RealFs));
    create(&nodes[0], &decl("replicated", 1, 3));
    let c = same(&nodes).collection(1, "replicated").unwrap().clone();
    let identity = c.identity(0);
    written(&nodes[0], 0);
    holds_wals(dirs[2].path(), c.id, 1);
    for own in [5_000, 1_000] {
        let body = json!({ "replication_heartbeat_ms": own }).to_string();
        until(Duration::from_secs(60), "the heartbeat not set", || {
            set_heartbeat(&nodes[0], Some(MANAGEMENT_KEY), &body).0 == StatusCode::OK
        });
        planned_stop(&network, nodes.remove(2));
        nodes.push(up(Arc::new(RealFs), &configs[2], &network));
        until(Duration::from_secs(90), "not ready", || {
            readyz(&nodes[2]).0 == StatusCode::OK
        });
        let timing = running_timing(&nodes[2], identity);
        assert_eq!((timing.heartbeat_ms, timing.election_ms), (own, 5_000));
    }
    for node in nodes {
        stop(node);
    }
}

#[test]
fn a_cluster_keeps_its_replication_heartbeat_as_nodes_join_and_an_operator_changes_it_through_the_catalog_leader(
) {
    let network = InMemoryNetwork::new(0, Faults::default());
    let dirs: Vec<_> = (0..3).map(|_| tempfile::tempdir().unwrap()).collect();
    // The Node that starts the cluster records its 200 ms; the two that join set 1 s.
    let nodes = cluster_on(&network, &beating(&dirs, [200, 1_000, 1_000]), |_| {
        Arc::new(RealFs)
    });
    assert_eq!(same(&nodes).replication_heartbeat_ms, Some(200));
    create(&nodes[1], &decl("replicated", 1, 3));
    let identity = same(&nodes)
        .collection(1, "replicated")
        .unwrap()
        .identity(0);
    // Every Node's group runs the Catalog's, and each reports it, readable on any Node.
    for node in &nodes {
        assert_eq!(running_timing(node, identity), Timing::of(200));
    }
    until(Duration::from_secs(60), "every Node reports", || {
        let reported = same(&nodes).heartbeats_in_use.clone();
        reported.len() == 3 && reported.values().all(|t| *t == Timing::of(200))
    });
    let listed = listing(&nodes[2]);
    assert_eq!(listed["replication_heartbeat_ms"], 200, "{listed}");
    for node in listed["nodes"].as_array().unwrap() {
        let in_use = json!({ "heartbeat_ms": 200, "election_ms": 200 });
        assert_eq!(node["heartbeat_in_use"], in_use, "{listed}");
    }
    // Out of 1 ms to 60 s, or not a count of milliseconds: 400, nothing changed.
    // Node 2 joined: the Catalog Leader is Node 0, which started the cluster, as a rule.
    let joined = 2;
    for body in [
        r#"{"replication_heartbeat_ms":0}"#,
        r#"{"replication_heartbeat_ms":60001}"#,
        r#"{"replication_heartbeat":"1s"}"#,
    ] {
        let (status, answer) = set_heartbeat(&nodes[joined], Some(MANAGEMENT_KEY), body);
        assert_eq!(status, StatusCode::BAD_REQUEST, "{body}: {answer}");
        assert_eq!(answer["error"]["code"], "invalid_request", "{answer}");
    }
    let (status, _) = set_heartbeat(&nodes[joined], None, r#"{"replication_heartbeat_ms":500}"#);
    assert_eq!(status, StatusCode::UNAUTHORIZED);
    // Committed through the Catalog Leader, to which the Node asked passes it.
    let body = r#"{"replication_heartbeat_ms":500}"#;
    let (status, answer) = set_heartbeat(&nodes[joined], Some(MANAGEMENT_KEY), body);
    assert_eq!(status, StatusCode::OK, "{answer}");
    assert_eq!(answer["replication_heartbeat_ms"], 500, "{answer}");
    assert_eq!(same(&nodes).replication_heartbeat_ms, Some(500));
    // Taken up at each Node's next restart only: the groups running keep their timing.
    for node in &nodes {
        assert_eq!(running_timing(node, identity), Timing::of(200));
    }
}

/// thoth-ng-5eyq.26.1: a cluster held below the level of the release that adds replicated
/// Collections refuses their create, with Data Replicas or Search-only Replicas alike, as
/// `level_refused` saying that `POST /cluster/level` lifts it, and refuses to set the heartbeat.
/// Once an operator raises the level, it takes the create, and each Node's Replica runs that
/// Node's own heartbeat setting, as the Catalog records none. Below the level no Replication group
/// runs, since no replicated Collection is created there: a Node reporting no timing then, and
/// the heartbeat refused while groups run, are states no cluster reaches any more.
#[test]
fn a_replicated_create_is_refused_until_the_level_is_raised_then_each_node_runs_its_own_heartbeat()
{
    let network = InMemoryNetwork::new(0, Faults::default());
    let dirs: Vec<_> = (0..3).map(|_| tempfile::tempdir().unwrap()).collect();
    // Held below every level, as a cluster upgraded from a release before replicated
    // Collections and the heartbeat, its level not raised yet.
    let mut configs = beating(&dirs, [200, 300, 400]);
    for config in &mut configs {
        config.server.raise_cluster_level = thoth_server::config::RaiseClusterLevel::Manual;
    }
    let nodes = cluster_on(&network, &configs, |_| Arc::new(RealFs));
    let catalog = same(&nodes);
    assert_eq!(
        (catalog.level, catalog.replication_heartbeat_ms),
        (None, None)
    );
    let searched = json!({ "name": "searched", "search_replicas": 2 });
    for body in [decl("replicated", 1, 3), searched] {
        let body = body.to_string();
        let (status, answer) = runtime().block_on(call(&nodes[0].api, "POST", COLLECTIONS, &body));
        assert_eq!(status, StatusCode::CONFLICT, "{answer}");
        assert_eq!(answer["error"]["code"], "level_refused", "{answer}");
        let message = answer["error"]["message"].as_str().unwrap();
        let raise = "raise it with POST /cluster/level to use replicated Collections";
        assert!(message.contains(raise), "{message}");
    }
    assert!(same(&nodes).collections.is_empty());
    let body = r#"{"replication_heartbeat_ms":500}"#;
    let (status, answer) = set_heartbeat(&nodes[1], Some(MANAGEMENT_KEY), body);
    assert_eq!(status, StatusCode::CONFLICT, "{answer}");
    assert_eq!(answer["error"]["code"], "level_refused", "{answer}");
    let admin = admin_of(&nodes[2]);
    let raised = call_as(
        &admin,
        Some(MANAGEMENT_KEY),
        "POST",
        "/cluster/level",
        &[],
        "",
    );
    let (status, answer) = runtime().block_on(raised);
    assert_eq!(status, StatusCode::OK, "{answer}");
    create(&nodes[0], &decl("replicated", 1, 3));
    let identity = same(&nodes)
        .collection(1, "replicated")
        .unwrap()
        .identity(0);
    for (node, ms) in nodes.iter().zip([200, 300, 400]) {
        assert_eq!(running_timing(node, identity), Timing::of(ms));
    }
    assert_eq!(same(&nodes).replication_heartbeat_ms, None);
}

/// How many times the Primary Replica of Shard `identity` changed on `nodes` beyond the
/// hand-overs counted: the Primary terms past `from` that no hand-over took.
fn elections_beyond(nodes: &[Node], identity: ShardIdentity, from: u64, handed: u64) -> u64 {
    let term = (nodes.iter())
        .map(|n| term_on(n, identity).0)
        .max()
        .unwrap();
    term - from - handed
}

/// Hands Shard `identity`'s Primary Replica to `nodes[k]` if another holds it: whether it did.
fn handed_to(nodes: &[Node], k: usize, identity: ShardIdentity) -> bool {
    let p = led(nodes, identity);
    if p == k {
        return false;
    }
    let replica = replica_on(&nodes[p], identity);
    let to = nodes[k].id().as_u128();
    let handed = runtime().block_on(replica.hand_over(to, Duration::from_secs(10)));
    handed
        .inspect_err(|e| eprintln!("hand-over to {k}: {e:?}"))
        .is_ok()
}

/// Three Nodes, a cluster started at a heartbeat of `from` ms with a Collection of one Shard of
/// three Data Replicas, have the heartbeat set to `to` ms, then are restarted one after another by
/// a planned stop under a client's writes and gets, each Node made the Shard's Primary Replica
/// before its stop and again once back, and the client quiet a while each time: what a Primary
/// Replica's heartbeat alone does to Replicas started at another timing shows. Returns the
/// elections beyond the planned hand-overs and the calls that failed, once the Node restarted
/// first is restarted again, and asserts that it then runs `to` alone, every Node reporting a
/// timing `to` fits.
fn rolling_heartbeat_change(from: u64, to: u64) -> (u64, Vec<String>) {
    let network = InMemoryNetwork::new(0, Faults::default());
    let dirs: Vec<_> = (0..3).map(|_| tempfile::tempdir().unwrap()).collect();
    let mut configs = beating(&dirs, [from; 3]);
    // A probe's Read barrier reaches every Data Replica as a heartbeat does, as a write or a get
    // does: at 1 s, three Replicas' probes would keep one whose election comes due after 700 ms
    // from ever timing out, and hide what the heartbeat alone does.
    for config in &mut configs {
        config.server.search_probe_interval = Duration::from_secs(20);
        config.server.search_freshness_bound = Duration::from_secs(60);
    }
    let mut nodes = cluster_on(&network, &configs, |_| Arc::new(RealFs));
    create(&nodes[0], &decl("rolling", 1, 3));
    let c = same(&nodes).collection(1, "rolling").unwrap().clone();
    let identity = c.identity(0);
    let body = json!({ "replication_heartbeat_ms": to }).to_string();
    let (status, answer) = set_heartbeat(&nodes[1], Some(MANAGEMENT_KEY), &body);
    assert_eq!(status, StatusCode::OK, "{answer}");
    let routers = (nodes.iter()).map(|n| (n.id(), n.api.clone())).collect();
    let serving = Arc::new(tokio::sync::RwLock::new(routers));
    let (done, quiet) = (
        Arc::new(AtomicBool::new(false)),
        Arc::new(AtomicBool::new(false)),
    );
    // A client writes, then gets what it wrote through another Node, one call after another,
    // but while it is told to be quiet.
    let client = std::thread::spawn({
        let (serving, done, quiet) = (Arc::clone(&serving), Arc::clone(&done), Arc::clone(&quiet));
        move || {
            let serving: Arc<tokio::sync::RwLock<Vec<(Uuid, Router)>>> = serving;
            let (mut i, mut failed) = (0u64, Vec::new());
            runtime().block_on(async {
                while !done.load(Ordering::SeqCst) {
                    if quiet.load(Ordering::SeqCst) {
                        tokio::time::sleep(Duration::from_millis(10)).await;
                        continue;
                    }
                    let routers = serving.read().await;
                    let (path, body) = (path("rolling", &format!("pk-{i}")), doc(i).to_string());
                    let op = format!("op-{i}");
                    let write = &routers[i as usize % routers.len()].1;
                    let put = call_with(write, "PUT", &path, &[("Op-Id", &op)], &body).await;
                    if put.0 != StatusCode::OK {
                        failed.push(format!("put {i}: {} {}", put.0, put.1));
                    }
                    let read = &routers[(i as usize + 1) % routers.len()].1;
                    let (status, got) = call(read, "GET", &path, "").await;
                    if (status, &got["fields"]) != (StatusCode::OK, &doc(i)["fields"]) {
                        failed.push(format!("get {i}: {status} {got}"));
                    }
                    drop(routers);
                    i += 1;
                }
            });
            failed
        }
    });
    // The client quiet long enough for an election due between a Primary Replica's heartbeats
    // to come.
    let hold = || {
        quiet.store(true, Ordering::SeqCst);
        std::thread::sleep(Duration::from_millis(3 * from.max(to)));
        quiet.store(false, Ordering::SeqCst);
    };
    let start = (nodes.iter())
        .map(|n| term_on(n, identity).0)
        .max()
        .unwrap();
    let mut handed = 0;
    for (k, config) in configs.iter().enumerate() {
        handed += u64::from(handed_to(&nodes, k, identity));
        hold();
        let leaving = nodes.remove(k);
        serving.blocking_write().retain(|(n, _)| *n != leaving.id());
        let (_, handed_over) = planned_stop(&network, leaving);
        handed += handed_over.map_or(0, |(_, h)| h as u64);
        let back = up(Arc::new(RealFs), config, &network);
        caught_up(&nodes.iter().collect::<Vec<_>>(), &back, &c);
        // Its report in, so the Node restarted next reckons with what it runs.
        let runs = running_timing(&back, identity);
        until(Duration::from_secs(60), "its timing reported", || {
            back.coordinator.catalog().heartbeats_in_use.get(&back.id()) == Some(&runs)
        });
        eprintln!("Node {k} back at {runs:?}");
        serving.blocking_write().push((back.id(), back.api.clone()));
        nodes.insert(k, back);
        handed += u64::from(handed_to(&nodes, k, identity));
        hold();
    }
    done.store(true, Ordering::SeqCst);
    let failed = client.join().unwrap();
    drop(serving);
    let elections = elections_beyond(&nodes, identity, start, handed);
    eprintln!("{from} ms to {to} ms: {elections} elections beyond {handed} hand-overs");
    // Every Node runs a timing the new heartbeat fits: the Node restarted next runs it alone.
    let reported = same(&nodes).heartbeats_in_use.clone();
    let fits = |t: &Timing| t.heartbeat_ms <= to && to <= t.election_ms;
    assert!(
        reported.len() == 3 && reported.values().all(fits),
        "{reported:?}"
    );
    let first = nodes.remove(0);
    planned_stop(&network, first);
    let back = up(Arc::new(RealFs), &configs[0], &network);
    caught_up(&nodes.iter().collect::<Vec<_>>(), &back, &c);
    assert_eq!(running_timing(&back, identity), Timing::of(to));
    (elections, failed)
}

#[test]
fn a_rolling_restart_raising_the_replication_heartbeat_holds_no_needless_election_and_fails_no_write(
) {
    let (elections, failed) = rolling_heartbeat_change(100, 1_000);
    assert!(failed.is_empty(), "{failed:#?}");
    assert_eq!(elections, 0);
}

#[test]
fn a_rolling_restart_lowering_the_replication_heartbeat_holds_no_needless_election_and_fails_no_write(
) {
    let (elections, failed) = rolling_heartbeat_change(1_000, 100);
    assert!(failed.is_empty(), "{failed:#?}");
    assert_eq!(elections, 0);
}

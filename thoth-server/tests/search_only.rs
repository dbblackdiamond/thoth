//! Search-only Replicas (thoth-ng-5eyq.10; replication design sections 2, 7 and 9): a create
//! of `search_replicas` above `data_replicas` places as many Search-only Replicas more per Shard,
//! each on a Node of its own, under a Replica incarnation the Catalog gives it. Its group's
//! Primary Replica adds them, one after another, beside the Data Replicas, which alone vote and
//! make the quorum; one whose state is lost is rebuilt under a new incarnation from a Shard
//! snapshot and the Replication WAL; one whose Node drains is taken out of the group, then out
//! of the Catalog, and its Node reclaims its state only once its group's committed Membership no
//! longer holds it. A Data Replica whose Node drains, or left the cluster, is replaced by
//! another Node's, added first as a Search-only Replica, never taken out first
//! (thoth-ng-5eyq.26.7). Nodes in one process, on one in-memory network, each over its own data
//! directory. A Search-only Replica serves searches under the Freshness bound as every Replica
//! does (thoth-ng-5eyq.11, `tests/freshness.rs`).
mod common;

use axum::http::StatusCode;
use axum::Router;
use common::*;
use openraft::async_runtime::WatchReceiver;
use serde_json::{json, Value};
use std::collections::BTreeSet;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};
use thoth_engine::fs::{FaultFs, Fs, FsError, FsFile, RealFs};
use thoth_engine::log::ShardIdentity;
use thoth_server::catalog::{Catalog, Collection};
use thoth_server::config::Config;
use thoth_server::coordinator::Coordinator;
use thoth_server::transport::{Faults, Handler, InMemoryNetwork};
use uuid::Uuid;

const CLUSTER_KEY: &str = "cluster-key-for-tests";

/// What a Node's handler answers a request with.
type Answer = std::pin::Pin<Box<dyn std::future::Future<Output = Vec<u8>> + Send>>;

struct Node {
    coordinator: Arc<Coordinator>,
    api: Router,
}

impl Node {
    fn id(&self) -> Uuid {
        self.coordinator.node_id()
    }
}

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

/// Each Replica builds a Replication checkpoint every 16 entries and keeps 16 behind it, so a
/// Replica added after a few dozen writes is sent a Shard snapshot.
fn retaining(mut config: Config) -> Config {
    config.server.replication_retention = Some((16, 16));
    config.server.snapshot_chunk_bytes = Some(4 << 10);
    config
}

fn up(config: &Config, network: &Arc<InMemoryNetwork>) -> Node {
    up_on(Arc::new(RealFs), config, network)
}

fn up_on(fs: Arc<dyn Fs>, config: &Config, network: &Arc<InMemoryNetwork>) -> Node {
    let coordinator = Coordinator::open_on(fs, config, Arc::clone(network)).unwrap();
    Node {
        api: thoth_server::http::router(Arc::clone(&coordinator)),
        coordinator,
    }
}

/// A Node for each of `configs`, the first the Leader and the others joined to it.
fn cluster(network: &Arc<InMemoryNetwork>, configs: &[Config]) -> Vec<Node> {
    let nodes: Vec<Node> = configs.iter().map(|c| up(c, network)).collect();
    let address = nodes[0].id().to_string();
    for node in &nodes[1..] {
        runtime()
            .block_on(node.coordinator.join(address.clone()))
            .unwrap();
    }
    same(&nodes);
    nodes
}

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

/// Node `n` of `nodes` stopped as a process killed.
fn kill(network: &InMemoryNetwork, nodes: &mut Vec<Node>, n: usize) -> Node {
    let down = nodes.remove(n);
    network.stop(&down.id().to_string());
    down
}

fn decl(name: &str, data_replicas: u32, search_replicas: u32) -> Value {
    sharded(name, 1, data_replicas, search_replicas)
}

fn sharded(name: &str, shards: u32, data_replicas: u32, search_replicas: u32) -> Value {
    json!({
        "name": name,
        "shards": shards,
        "data_replicas": data_replicas,
        "search_replicas": search_replicas,
        "fields": {
            "title": { "text": {} },
            "year": { "filter": true }
        }
    })
}

fn doc(i: u64) -> Value {
    json!({ "fields": { "title": format!("searched copy {i}"), "year": 2000 + i } })
}

fn path(collection: &str, i: u64) -> String {
    format!("{COLLECTIONS}/{collection}/documents/pk-{i}")
}

/// `body`, a create, through `node` until it answers 201, for at most `within`.
fn create_within(node: &Node, body: &Value, within: Duration) -> Value {
    let start = Instant::now();
    loop {
        let (status, answer) =
            runtime().block_on(call(&node.api, "POST", COLLECTIONS, &body.to_string()));
        if status == StatusCode::CREATED {
            return answer;
        }
        assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE, "{answer}");
        assert!(start.elapsed() < within, "{answer}");
    }
}

fn create(node: &Node, body: &Value) -> Value {
    create_within(node, body, Duration::from_secs(120))
}

async fn put(node: &Node, collection: &str, i: u64) -> (StatusCode, Value) {
    call(&node.api, "PUT", &path(collection, i), &doc(i).to_string()).await
}

async fn get(node: &Node, collection: &str, i: u64) -> (StatusCode, Value) {
    call(&node.api, "GET", &path(collection, i), "").await
}

fn search(node: &Node, collection: &str) -> (StatusCode, Value) {
    let path = format!("{COLLECTIONS}/{collection}/search");
    let query = json!({ "text": { "query": "searched" }, "top_k": 500 });
    runtime().block_on(call(&node.api, "POST", &path, &query.to_string()))
}

/// `put` again until it answers 200, for at most a minute: a group may be electing.
fn write(node: &Node, collection: &str, i: u64) {
    let start = Instant::now();
    loop {
        let (status, answer) = runtime().block_on(put(node, collection, i));
        if status == StatusCode::OK {
            return;
        }
        assert!(start.elapsed() < Duration::from_secs(60), "{answer}");
        std::thread::sleep(Duration::from_millis(50));
    }
}

fn until(within: Duration, what: &str, mut done: impl FnMut() -> bool) {
    let start = Instant::now();
    while !done() {
        assert!(start.elapsed() < within, "{what}");
        std::thread::sleep(Duration::from_millis(20));
    }
}

/// The running Replica of Shard `identity` on `node`, if any.
fn running(node: &Node, identity: ShardIdentity) -> Option<Arc<thoth_replication::group::Replica>> {
    let running = node.coordinator.groups().running_replicas();
    running
        .into_iter()
        .find(|(i, _)| *i == identity)
        .map(|(_, r)| r)
}

fn replica_on(node: &Node, identity: ShardIdentity) -> Arc<thoth_replication::group::Replica> {
    let start = Instant::now();
    loop {
        if let Some(r) = running(node, identity) {
            return r;
        }
        assert!(start.elapsed() < Duration::from_secs(60), "no Replica runs");
        std::thread::sleep(Duration::from_millis(20));
    }
}

/// The Node of `nodes` whose Replica of Shard `identity` is its Primary Replica.
fn led(nodes: &[Node], identity: ShardIdentity) -> usize {
    let start = Instant::now();
    loop {
        let leading = nodes.iter().position(|n| {
            running(n, identity).is_some_and(|r| {
                let m = r.raft().metrics().borrow_watched().clone();
                m.current_leader == Some(m.id)
            })
        });
        if let Some(at) = leading {
            return at;
        }
        assert!(
            start.elapsed() < Duration::from_secs(60),
            "no Primary Replica"
        );
        std::thread::sleep(Duration::from_millis(20));
    }
}

/// The Replicas the committed Membership of Shard `identity`'s group holds, as its Primary
/// Replica among `nodes` has it: the Data Replicas, which vote, and the others.
fn membership(nodes: &[Node], identity: ShardIdentity) -> (BTreeSet<Uuid>, BTreeSet<Uuid>) {
    let p = led(nodes, identity);
    let m = replica_on(&nodes[p], identity)
        .raft()
        .metrics()
        .borrow_watched()
        .clone();
    let held = m.committed_membership_config.membership();
    let data = held.voter_ids().map(Uuid::from_u128).collect();
    let others = held.non_write_voter_ids().map(Uuid::from_u128).collect();
    (data, others)
}

/// Shard `identity`'s Replica on `node` applied every entry of its Primary Replica's log, among
/// `nodes`: each write acknowledged by now. Not every one that Primary Replica applied: its metrics
/// may say so only after the write is answered (thoth-ng-5eyq.96: 38 of 283 times it was asked at
/// once, the last write was missing).
fn caught_up(nodes: &[Node], node: &Node, identity: ShardIdentity) -> bool {
    let metrics = |r: Arc<thoth_replication::group::Replica>| {
        let m = r.raft().metrics().borrow_watched().clone();
        (m.last_log_index, m.last_applied.map(|l| l.index))
    };
    let (last, _) = metrics(replica_on(&nodes[led(nodes, identity)], identity));
    running(node, identity).is_some_and(|r| metrics(r).1 >= last)
}

/// The Collection `name`, its one Shard's identity, and the Search-only Replica's Node and
/// Replica incarnation, as `nodes` read the Catalog.
fn search_only(nodes: &[Node], name: &str) -> (Collection, ShardIdentity, Uuid, Uuid) {
    let c = same(nodes).collection(1, name).unwrap().clone();
    let (node, replica) = c.shards[0].search_only_replicas.first_key_value().unwrap();
    let (node, replica) = (*node, *replica);
    (c.clone(), c.identity(0), node, replica)
}

fn at(nodes: &[Node], id: Uuid) -> usize {
    nodes.iter().position(|n| n.id() == id).unwrap()
}

/// What the Replica of Shard `identity` on `node` holds of `pk-{i}`: its pk and payload.
fn held(node: &Node, identity: ShardIdentity, i: u64) -> Option<(Vec<u8>, Vec<u8>)> {
    let shard = replica_on(node, identity).shard().unwrap();
    let revision = shard.get(format!("pk-{i}").as_bytes()).unwrap();
    revision.map(|r| (r.pk, r.payload))
}

/// Every search through each of `nodes` answers all `n` writes, from any Replica, once it does.
fn searches_find(nodes: &[Node], collection: &str, n: usize) {
    for node in nodes {
        let found = || {
            let (status, found) = search(node, collection);
            status == StatusCode::OK && found["hits"].as_array().is_some_and(|h| h.len() == n)
        };
        until(Duration::from_secs(60), "a search finds every write", found);
    }
}

/// The kind of the Replication group message `request` carries, if it is one: `Append`,
/// `Vote`, `SnapshotChunk`, `Membership` and so on.
fn group_message(request: &[u8]) -> Option<String> {
    use ciborium::Value;
    let Ok(Value::Map(call)) = ciborium::from_reader::<Value, _>(request) else {
        return None;
    };
    let (Value::Text(name), Value::Map(fields)) = call.first()? else {
        return None;
    };
    let message = fields.iter().find(|(k, _)| k.as_text() == Some("message"));
    match (name.as_str(), message.map(|(_, m)| m)) {
        ("ShardGroup", Some(Value::Map(message))) => {
            message.first()?.0.as_text().map(str::to_owned)
        }
        ("ShardGroup", Some(Value::Text(unit))) => Some(unit.clone()),
        _ => None,
    }
}

/// The Shard the Replication group message `request` is for, if it is one.
fn group_shard(request: &[u8]) -> Option<u32> {
    use ciborium::Value;
    let Ok(Value::Map(call)) = ciborium::from_reader::<Value, _>(request) else {
        return None;
    };
    let (Value::Text(name), Value::Map(fields)) = call.first()? else {
        return None;
    };
    let field = |m: &Vec<(Value, Value)>, k: &str| {
        let found = m.iter().find(|(f, _)| f.as_text() == Some(k));
        found.map(|(_, v)| v.clone())
    };
    let shard = field(fields, "shard").filter(|_| name == "ShardGroup")?;
    let shard_id = field(shard.as_map()?, "shard_id")?;
    shard_id.as_integer().and_then(|i| u32::try_from(i).ok())
}

/// A refusal, as a Node answers a group message it does not take.
fn refusal() -> Vec<u8> {
    let mut bytes = Vec::new();
    ciborium::into_writer(&Err::<(), String>("cut off by the test".into()), &mut bytes).unwrap();
    bytes
}

/// Node `node` of `network` refuses each group message `refused` names; returns the handler it
/// served with before, to serve with again.
fn refusing(
    network: &InMemoryNetwork,
    node: Uuid,
    refused: impl Fn(&str) -> bool + Send + Sync + 'static,
) -> Handler {
    refusing_requests(network, node, move |request| {
        group_message(request).is_some_and(|m| refused(&m))
    })
}

/// Node `node` of `network` refuses each request `refused` picks; returns the handler it served
/// with before, to serve with again.
fn refusing_requests(
    network: &InMemoryNetwork,
    node: Uuid,
    refused: impl Fn(&[u8]) -> bool + Send + Sync + 'static,
) -> Handler {
    let saved = Arc::new(Mutex::new(None));
    let keep = Arc::clone(&saved);
    let refused = Arc::new(refused);
    network.wrap(&node.to_string(), move |handler: Handler| {
        *keep.lock().unwrap() = Some(Arc::clone(&handler));
        Arc::new(move |request: Vec<u8>| -> Answer {
            if refused(&request) {
                return Box::pin(async { refusal() });
            }
            handler(request)
        })
    });
    let saved = saved.lock().unwrap().take();
    saved.expect("the Node serves")
}

fn restore(network: &InMemoryNetwork, node: Uuid, handler: Handler) {
    network.wrap(&node.to_string(), move |_| handler);
}

/// On 4 Nodes, a Collection of 3 Data Replicas and 4 Replicas per Shard: the Catalog records
/// the Search-only Replica beside the Data Replicas, under its Replica incarnation, and the
/// Collection reports it. Its group's Primary Replica adds it to the committed Membership, not
/// among the Data Replicas, which alone vote; it catches up and holds every write alike with
/// them. Every search through every Node finds every write.
#[test]
fn a_search_only_replica_catches_up_reads_alike_and_is_in_the_membership_beside_the_data_replicas()
{
    let network = InMemoryNetwork::new(0, Faults::default());
    let dirs: Vec<_> = (0..4).map(|_| tempfile::tempdir().unwrap()).collect();
    let configs: Vec<Config> = (dirs.iter())
        .map(|d| node_config(d.path(), Duration::from_secs(30)))
        .collect();
    let nodes = cluster(&network, &configs);
    let created = create(&nodes[0], &decl("searched", 3, 4));
    assert_eq!(
        (&created["data_replicas"], &created["search_replicas"]),
        (&json!(3), &json!(4)),
        "{created}"
    );
    let (c, identity, on, replica) = search_only(&nodes, "searched");
    let s = &c.shards[0];
    let ids: BTreeSet<Uuid> = nodes.iter().map(Node::id).collect();
    assert_eq!(s.placement, ids);
    assert_eq!(s.data_replicas.len(), 3);
    assert!(!s.data_replicas.contains(&on) && !ids.contains(&replica));
    for node in &nodes {
        let path = format!("{COLLECTIONS}/searched");
        let (status, info) = runtime().block_on(call(&node.api, "GET", &path, ""));
        assert_eq!(
            (status, &info["search_replicas"]),
            (StatusCode::OK, &json!(4))
        );
    }
    for i in 0..30 {
        write(&nodes[i as usize % 4], "searched", i);
    }
    let (s_at, data) = (
        at(&nodes, on),
        at(&nodes, *s.data_replicas.first().unwrap()),
    );
    // The Data Replica too: one outside the majority that acknowledged may apply later.
    until(
        Duration::from_secs(60),
        "the Search-only Replica and a Data Replica caught up",
        || caught_up(&nodes, &nodes[s_at], identity) && caught_up(&nodes, &nodes[data], identity),
    );
    let (data_replicas, others) = membership(&nodes, identity);
    assert_eq!(
        (data_replicas, others),
        (s.data_replicas.clone(), BTreeSet::from([replica]))
    );
    for i in 0..30 {
        let (search_only, data_replica) = (
            held(&nodes[s_at], identity, i),
            held(&nodes[data], identity, i),
        );
        assert!(data_replica.is_some(), "pk-{i}");
        assert_eq!(search_only, data_replica, "pk-{i}");
    }
    searches_find(&nodes, "searched", 30);
    runtime().block_on(async {
        for node in &nodes {
            for i in 0..30 {
                let (status, got) = get(node, "searched", i).await;
                assert_eq!(
                    (status, &got["fields"]),
                    (StatusCode::OK, &doc(i)["fields"])
                );
            }
        }
    });
}

/// A Search-only Replica stalled, then down, with one Data Replica down too: every write is
/// acknowledged and every get answered by the two Data Replicas left, none refused for ingest
/// pressure, each write in half the request deadline. Were it a Data Replica, two of four would
/// make no quorum, and no write would be acknowledged: a group message to it waits a minute,
/// three times the deadline.
#[test]
fn a_search_only_replica_stalled_or_down_delays_no_acknowledgement_fails_no_get_and_throttles_no_ingest(
) {
    let network = InMemoryNetwork::new(0, Faults::default());
    let dirs: Vec<_> = (0..4).map(|_| tempfile::tempdir().unwrap()).collect();
    let configs: Vec<Config> = (dirs.iter())
        .map(|d| node_config(d.path(), Duration::from_secs(20)))
        .collect();
    let mut nodes = cluster(&network, &configs);
    create(&nodes[0], &decl("searched", 3, 4));
    let (c, identity, on, _) = search_only(&nodes, "searched");
    for i in 0..10 {
        write(&nodes[i as usize % 4], "searched", i);
    }
    until(
        Duration::from_secs(60),
        "the Search-only Replica caught up",
        || caught_up(&nodes, &nodes[at(&nodes, on)], identity),
    );
    // One Data Replica down, not the Primary Replica: an election is no Search-only Replica's.
    let p = nodes[led(&nodes, identity)].id();
    let down = *(c.shards[0].data_replicas.iter())
        .find(|n| **n != p)
        .unwrap();
    let n = at(&nodes, down);
    let down = kill(&network, &mut nodes, n);
    // Stalled: each group message to it waits a minute before it is taken.
    let stalled = nodes[at(&nodes, on)].id();
    network.wrap(&stalled.to_string(), |handler: Handler| {
        Arc::new(move |request: Vec<u8>| -> Answer {
            let handler = Arc::clone(&handler);
            let message = group_message(&request);
            Box::pin(async move {
                if message.is_some() {
                    tokio::time::sleep(Duration::from_secs(60)).await;
                }
                handler(request).await
            })
        })
    });
    let acknowledged = |nodes: &[Node], from: u64| {
        let mut slowest = Duration::ZERO;
        runtime().block_on(async {
            for i in from..from + 60 {
                let start = Instant::now();
                let (status, answer) = put(&nodes[i as usize % nodes.len()], "searched", i).await;
                assert_eq!(status, StatusCode::OK, "pk-{i}: {answer}");
                slowest = slowest.max(start.elapsed());
            }
            for node in nodes {
                for i in from..from + 60 {
                    let (status, got) = get(node, "searched", i).await;
                    assert_eq!(status, StatusCode::OK, "pk-{i}: {got}");
                }
            }
        });
        slowest
    };
    let slowest = acknowledged(&nodes, 100);
    assert!(slowest < Duration::from_secs(10), "{slowest:?}");
    // Down.
    let s_at = at(&nodes, on);
    stop(kill(&network, &mut nodes, s_at));
    let slowest = acknowledged(&nodes, 200);
    assert!(slowest < Duration::from_secs(10), "{slowest:?}");
    stop(down);
}

/// On 3 Nodes, 2 Data Replicas and a Search-only Replica per Shard: the Primary Replica down,
/// no write is acknowledged through the Data Replica left or the Search-only Replica's Node. The
/// Data Replica left is no majority of the Data Replicas, and the Search-only Replica, which
/// would make one with it if it voted, never votes: past any election, neither is Primary
/// Replica. The refusal is its group's, the Catalog keeping its majority meanwhile. The Data
/// Replica back, writes resume.
#[test]
fn with_its_data_replicas_short_of_a_majority_and_the_search_only_replica_up_writes_stop() {
    let network = InMemoryNetwork::new(0, Faults::default());
    let dirs: Vec<_> = (0..3).map(|_| tempfile::tempdir().unwrap()).collect();
    let configs: Vec<Config> = (dirs.iter())
        .map(|d| node_config(d.path(), Duration::from_secs(4)))
        .collect();
    let mut nodes = cluster(&network, &configs);
    create(&nodes[0], &decl("searched", 2, 3));
    let (_, identity, on, _) = search_only(&nodes, "searched");
    for i in 0..10 {
        write(&nodes[i as usize % 3], "searched", i);
    }
    until(
        Duration::from_secs(60),
        "the Search-only Replica caught up",
        || caught_up(&nodes, &nodes[at(&nodes, on)], identity),
    );
    let p = led(&nodes, identity);
    let k = (dirs.iter())
        .position(|d| configs_dir_of(&nodes[p]) == d.path())
        .unwrap();
    // Stopped, not only unreachable: it sends no heartbeat.
    let gone = nodes[p].id();
    stop(kill(&network, &mut nodes, p));
    // Past any election the two left could win: three of the longest election timeouts.
    std::thread::sleep(Duration::from_secs(12));
    for node in &nodes {
        let r = running(node, identity).unwrap();
        let state = r.raft().metrics().borrow_watched().state;
        assert!(!state.is_leader(), "{} leads", node.id());
    }
    runtime().block_on(async {
        for i in 100..106 {
            let (status, answer) = put(&nodes[i as usize % 2], "searched", i).await;
            assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE, "pk-{i}: {answer}");
            assert_eq!(
                answer["error"]["code"], "shard_unavailable",
                "pk-{i}: {answer}"
            );
        }
    });
    // The Catalog commits a change meanwhile, once it chose its Catalog Leader among the two up.
    let drain = |draining| runtime().block_on(nodes[0].coordinator.drain(gone, draining));
    until(
        Duration::from_secs(60),
        "the Catalog commits a change",
        || drain(true).is_ok(),
    );
    drain(false).unwrap();
    nodes.push(up(&configs[k], &network));
    write(&nodes[0], "searched", 200);
}

/// The data directory `node` runs over.
fn configs_dir_of(node: &Node) -> PathBuf {
    node.coordinator.settings().data_dir.clone()
}

/// A Search-only Replica whose Shard directory was removed while its Node was down: at its
/// restart the Node is ready, and the Replica is rebuilt under a new Replica incarnation, which
/// the Catalog places in its stead and its group's Primary Replica adds in its stead, sent a
/// Shard snapshot and the Replication WAL: it serves Replica generation 1 and holds every write.
/// Meanwhile, its group messages cut off, a create placed on every Node returns: neither the
/// rebuild nor the add waits on a reconcile. The Data Replicas and the quorum stay as they are
/// throughout, and every search finds every write.
#[test]
fn a_search_only_replica_whose_shard_directory_was_lost_is_rebuilt_from_a_shard_snapshot_under_a_new_incarnation(
) {
    let network = InMemoryNetwork::new(0, Faults::default());
    let dirs: Vec<_> = (0..4).map(|_| tempfile::tempdir().unwrap()).collect();
    let configs: Vec<Config> = (dirs.iter())
        .map(|d| retaining(node_config(d.path(), Duration::from_secs(30))))
        .collect();
    let mut nodes = cluster(&network, &configs);
    create(&nodes[0], &decl("searched", 3, 4));
    let (c, identity, on, replica) = search_only(&nodes, "searched");
    let data = c.shards[0].data_replicas.clone();
    for i in 0..10 {
        write(&nodes[i as usize % 4], "searched", i);
    }
    let s_at = at(&nodes, on);
    until(
        Duration::from_secs(60),
        "the Search-only Replica caught up",
        || caught_up(&nodes, &nodes[s_at], identity),
    );
    assert_eq!(
        membership(&nodes, identity),
        (data.clone(), BTreeSet::from([replica]))
    );
    let k = (dirs.iter())
        .position(|d| configs_dir_of(&nodes[s_at]) == d.path())
        .unwrap();
    stop(kill(&network, &mut nodes, s_at));
    for i in 10..100 {
        write(&nodes[i as usize % 3], "searched", i);
    }
    let shard = dirs[k]
        .path()
        .join("collections")
        .join(c.id.to_string())
        .join("shard-1");
    std::fs::remove_dir_all(&shard).unwrap();
    // Back, its group messages refused until the create below returns.
    network.heal();
    nodes.insert(s_at, up(&configs[k], &network));
    let cut = refusing(&network, on, |_| true);
    until(Duration::from_secs(60), "placed anew", || {
        let (_, _, _, anew) = search_only(&nodes, "searched");
        anew != replica
    });
    let (c, _, _, anew) = search_only(&nodes, "searched");
    assert_eq!(c.shards[0].data_replicas, data, "the Data Replicas stay");
    until(Duration::from_secs(60), "added in its stead", || {
        membership(&nodes, identity) == (data.clone(), BTreeSet::from([anew]))
    });
    create_within(&nodes[s_at], &decl("other", 3, 4), Duration::from_secs(60));
    restore(&network, on, cut);
    until(
        Duration::from_secs(120),
        "rebuilt from a Shard snapshot",
        || {
            running(&nodes[s_at], identity)
                .and_then(|r| r.shard())
                .is_some_and(|s| s.generation() >= 1)
                && caught_up(&nodes, &nodes[s_at], identity)
        },
    );
    let readyz = {
        let started = thoth_server::admin::Started::default();
        let _ = started.set(Arc::clone(&nodes[s_at].coordinator));
        let admin = thoth_server::admin::router(started, thoth_engine::telemetry::Telemetry::new());
        runtime().block_on(call(&admin, "GET", "/readyz", ""))
    };
    assert_eq!(readyz.0, StatusCode::OK, "{}", readyz.1);
    let d = at(&nodes, *data.first().unwrap());
    // One outside the majority that acknowledged may apply later.
    until(Duration::from_secs(30), "a Data Replica caught up", || {
        caught_up(&nodes, &nodes[d], identity)
    });
    for i in 0..100 {
        assert!(held(&nodes[d], identity, i).is_some(), "pk-{i}");
        assert_eq!(
            held(&nodes[s_at], identity, i),
            held(&nodes[d], identity, i),
            "pk-{i}"
        );
    }
    assert_eq!(membership(&nodes, identity), (data, BTreeSet::from([anew])));
    searches_find(&nodes, "searched", 100);
}

/// A Search-only Replica whose Replication WAL was damaged while its Node was down, a segment
/// missing between two it holds: its open tells its state lost, not its disk failed, and its
/// Node, ready, rebuilds it under a new Replica incarnation, which its Primary Replica adds in its
/// stead and sends a Shard snapshot; it holds every write, the Data Replicas as they were
/// (thoth-ng-5eyq.26.8).
#[test]
fn a_search_only_replica_whose_replication_wal_is_damaged_is_rebuilt_under_a_new_incarnation() {
    let network = InMemoryNetwork::new(0, Faults::default());
    let dirs: Vec<_> = (0..4).map(|_| tempfile::tempdir().unwrap()).collect();
    let configs: Vec<Config> = (dirs.iter())
        .map(|d| retaining(node_config(d.path(), Duration::from_secs(30))))
        .collect();
    let mut nodes = cluster(&network, &configs);
    create(&nodes[0], &decl("searched", 3, 4));
    let (c, identity, on, replica) = search_only(&nodes, "searched");
    let data = c.shards[0].data_replicas.clone();
    for i in 0..10 {
        write(&nodes[i as usize % 4], "searched", i);
    }
    let s_at = at(&nodes, on);
    until(Duration::from_secs(60), "caught up", || {
        caught_up(&nodes, &nodes[s_at], identity)
    });
    let k = (dirs.iter())
        .position(|d| configs_dir_of(&nodes[s_at]) == d.path())
        .unwrap();
    stop(kill(&network, &mut nodes, s_at));
    for i in 10..100 {
        write(&nodes[i as usize % 3], "searched", i);
    }
    let wal = (dirs[k].path().join("collections").join(c.id.to_string()))
        .join("shard-1")
        .join("wal");
    let mut segments: Vec<String> = (std::fs::read_dir(&wal).unwrap())
        .map(|e| e.unwrap().file_name().into_string().unwrap())
        .collect();
    segments.sort();
    let last = segments.last().unwrap();
    let (n, suffix) = last.split_at(20);
    let past = format!("{:020}{suffix}", n.parse::<u64>().unwrap() + 2);
    std::fs::copy(wal.join(last), wal.join(past)).unwrap();
    network.heal();
    nodes.insert(s_at, up(&configs[k], &network));
    until(
        Duration::from_secs(120),
        "rebuilt under a new incarnation",
        || {
            let anew = search_only(&nodes, "searched").3;
            anew != replica
                && membership(&nodes, identity) == (data.clone(), BTreeSet::from([anew]))
                && running(&nodes[s_at], identity)
                    .and_then(|r| r.shard())
                    .is_some_and(|s| s.generation() >= 1)
                && caught_up(&nodes, &nodes[s_at], identity)
        },
    );
    let readyz = {
        let started = thoth_server::admin::Started::default();
        let _ = started.set(Arc::clone(&nodes[s_at].coordinator));
        let admin = thoth_server::admin::router(started, thoth_engine::telemetry::Telemetry::new());
        runtime().block_on(call(&admin, "GET", "/readyz", ""))
    };
    assert_eq!(readyz.0, StatusCode::OK, "{}", readyz.1);
    let d = at(&nodes, *data.first().unwrap());
    // One outside the majority that acknowledged may apply later.
    until(Duration::from_secs(30), "a Data Replica caught up", || {
        caught_up(&nodes, &nodes[d], identity)
    });
    for i in 0..100 {
        assert!(held(&nodes[d], identity, i).is_some(), "pk-{i}");
        assert_eq!(
            held(&nodes[s_at], identity, i),
            held(&nodes[d], identity, i),
            "pk-{i}"
        );
    }
    assert_eq!(
        same(&nodes).collection(1, "searched").unwrap().shards[0].data_replicas,
        data
    );
}

/// A Search-only Replica cut off from its group, its Node drained: its Primary Replica takes it
/// out of its group's Membership, then the Catalog stops placing it, and the Node may leave. Its
/// Node, which no Primary Replica confirms the committed Membership to meanwhile, stops its
/// Replica, which no message reaches any more, and keeps its state; it reconciles all the same,
/// a create through it returning; it asks again after a longer wait each time, not every
/// second. Once a Primary Replica confirms it, its state is reclaimed. The Data Replicas and the
/// quorum stay as they are. With no Node free, the Search-only Replica was taken out first: once
/// its Node is undrained, it is placed there anew (thoth-ng-5eyq.26.7).
#[test]
fn a_search_only_replica_removed_while_cut_off_keeps_its_state_until_its_group_confirms_and_is_fenced(
) {
    let network = InMemoryNetwork::new(0, Faults::default());
    let dirs: Vec<_> = (0..4).map(|_| tempfile::tempdir().unwrap()).collect();
    let configs: Vec<Config> = (dirs.iter())
        .map(|d| node_config(d.path(), Duration::from_secs(30)))
        .collect();
    let nodes = cluster(&network, &configs);
    create(&nodes[0], &decl("searched", 3, 4));
    let (c, identity, on, replica) = search_only(&nodes, "searched");
    let data = c.shards[0].data_replicas.clone();
    for i in 0..10 {
        write(&nodes[i as usize % 4], "searched", i);
    }
    let s_at = at(&nodes, on);
    until(
        Duration::from_secs(60),
        "the Search-only Replica caught up",
        || caught_up(&nodes, &nodes[s_at], identity),
    );
    assert_eq!(
        membership(&nodes, identity),
        (data.clone(), BTreeSet::from([replica]))
    );
    let k = (dirs.iter())
        .position(|d| configs_dir_of(&nodes[s_at]) == d.path())
        .unwrap();
    let shard = dirs[k]
        .path()
        .join("collections")
        .join(c.id.to_string())
        .join("shard-1");
    let record = dirs[k]
        .path()
        .join("replicas")
        .join(c.id.to_string())
        .join("shard-1");
    assert!(shard.exists() && record.exists());
    // Cut off: no group message reaches it, and no Data Replica answers what its group's
    // committed Membership holds.
    let cut = refusing(&network, on, |_| true);
    let (asked, first) = (Arc::new(AtomicU64::new(0)), Arc::new(Mutex::new(None)));
    let unconfirmed: Vec<(Uuid, Handler)> = (data.iter())
        .map(|d| {
            let (asked, first) = (Arc::clone(&asked), Arc::clone(&first));
            let refused = move |request: &[u8]| {
                let membership = group_message(request).as_deref() == Some("Membership");
                if membership {
                    asked.fetch_add(1, Ordering::SeqCst);
                    first.lock().unwrap().get_or_insert_with(Instant::now);
                }
                membership
            };
            (*d, refusing_requests(&network, *d, refused))
        })
        .collect();
    runtime()
        .block_on(nodes[0].coordinator.drain(on, true))
        .unwrap();
    until(
        Duration::from_secs(60),
        "the Catalog places it no more",
        || {
            let c = same(&nodes).collection(1, "searched").unwrap().clone();
            !c.shards[0].placement.contains(&on) && c.shards[0].search_only_replicas.is_empty()
        },
    );
    assert_eq!(
        membership(&nodes, identity),
        (data.clone(), BTreeSet::new())
    );
    assert_eq!(nodes[0].coordinator.catalog().removable(on), Ok(()));
    // Back: fenced, its state kept.
    restore(&network, on, cut);
    until(Duration::from_secs(30), "its Replica stopped", || {
        running(&nodes[s_at], identity).is_none()
    });
    std::thread::sleep(Duration::from_secs(3));
    assert!(
        shard.exists() && record.exists(),
        "its state is kept until confirmed"
    );
    assert!(running(&nodes[s_at], identity).is_none());
    // Its Node reconciles meanwhile: a create through it returns. Draining still: undrained, it
    // is free, and the Search-only Replica is placed there anew (below).
    create_within(&nodes[s_at], &decl("other", 3, 3), Duration::from_secs(60));
    assert!(
        shard.exists() && record.exists(),
        "its state is kept until confirmed"
    );
    assert_eq!(
        membership(&nodes, identity),
        (data.clone(), BTreeSet::new())
    );
    // Asked again after 0.5, 1, 2, 4 and 8 s, then every 15 s: once a second would be 48 times
    // for each of the 3 Data Replicas after 16 s.
    let since = || first.lock().unwrap().map(|f: Instant| f.elapsed());
    until(Duration::from_secs(30), "16 s of asking", || {
        since().is_some_and(|s| s >= Duration::from_secs(16))
    });
    let (asked, span) = (asked.load(Ordering::SeqCst), since().unwrap());
    let rounds = 7 + span.as_secs() / 15;
    assert!(asked <= 3 * rounds, "{asked} asks in {span:?}");
    // Confirmed: reclaimed.
    for (d, handler) in unconfirmed {
        restore(&network, d, handler);
    }
    until(Duration::from_secs(60), "its state reclaimed", || {
        !shard.exists() && !record.exists()
    });
    assert!(running(&nodes[s_at], identity).is_none());
    assert_eq!(
        membership(&nodes, identity),
        (data.clone(), BTreeSet::new())
    );
    // Undrained, so free: the Search-only Replica is placed there anew, under a new Replica
    // incarnation, opened empty and added (thoth-ng-5eyq.26.7).
    runtime()
        .block_on(nodes[0].coordinator.drain(on, false))
        .unwrap();
    let mut anew = None;
    until(Duration::from_secs(120), "placed anew and added", || {
        let c = same(&nodes).collection(1, "searched").unwrap().clone();
        anew = c.shards[0].search_only_replicas.get(&on).copied();
        anew.is_some_and(|r| membership(&nodes, identity) == (data.clone(), BTreeSet::from([r])))
    });
    assert_ne!(anew, Some(replica), "a new Replica incarnation");
    until(Duration::from_secs(60), "caught up", || {
        caught_up(&nodes, &nodes[s_at], identity)
    });
}

/// Two Shards whose Search-only Replicas are on one Node, which drains: its Node reclaims the
/// first Shard's once its group confirms it, and keeps the second Shard's Shard directory and
/// selection record while that group confirms nothing; the Collection's files go with the last.
#[test]
fn a_node_reclaims_each_shard_s_search_only_replica_once_its_own_group_confirms_it() {
    let network = InMemoryNetwork::new(0, Faults::default());
    let dirs: Vec<_> = (0..4).map(|_| tempfile::tempdir().unwrap()).collect();
    let configs: Vec<Config> = (dirs.iter())
        .map(|d| node_config(d.path(), Duration::from_secs(30)))
        .collect();
    let nodes = cluster(&network, &configs);
    create(&nodes[0], &sharded("searched", 2, 3, 4));
    let c = same(&nodes).collection(1, "searched").unwrap().clone();
    let on: BTreeSet<Uuid> = (c.shards.iter())
        .map(|s| *s.search_only_replicas.first_key_value().unwrap().0)
        .collect();
    assert_eq!(on.len(), 1, "both on the Node of the highest id");
    let on = *on.first().unwrap();
    let s_at = at(&nodes, on);
    for i in 0..20 {
        write(&nodes[i as usize % 4], "searched", i);
    }
    for shard in 0..2 {
        until(Duration::from_secs(60), "caught up", || {
            caught_up(&nodes, &nodes[s_at], c.identity(shard))
        });
    }
    let k = (dirs.iter())
        .position(|d| configs_dir_of(&nodes[s_at]) == d.path())
        .unwrap();
    let (collection, records) = (
        dirs[k].path().join("collections").join(c.id.to_string()),
        dirs[k].path().join("replicas").join(c.id.to_string()),
    );
    let held = |shard: u32| {
        let name = format!("shard-{shard}");
        collection.join(&name).exists() || records.join(&name).exists()
    };
    assert!(held(1) && held(2));
    // The second Shard's group confirms nothing.
    let unconfirmed: Vec<(Uuid, Handler)> = (c.shards[1].data_replicas.iter())
        .map(|d| {
            let refused = |request: &[u8]| {
                group_shard(request) == Some(2)
                    && group_message(request).as_deref() == Some("Membership")
            };
            (*d, refusing_requests(&network, *d, refused))
        })
        .collect();
    runtime()
        .block_on(nodes[0].coordinator.drain(on, true))
        .unwrap();
    until(
        Duration::from_secs(60),
        "the first Shard's reclaimed",
        || !held(1),
    );
    std::thread::sleep(Duration::from_secs(2));
    let kept = (collection.join("shard-2"), records.join("shard-2"));
    assert!(
        kept.0.exists() && kept.1.exists(),
        "the second Shard's state is kept until its group confirms"
    );
    for (d, handler) in unconfirmed {
        restore(&network, d, handler);
    }
    until(
        Duration::from_secs(60),
        "the second Shard's reclaimed",
        || !held(2) && !collection.exists() && !records.exists(),
    );
}

/// A real filesystem whose listing of the directory `at` names waits until it names none.
struct Holding {
    at: Arc<Mutex<Option<PathBuf>>>,
}

impl Fs for Holding {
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
        while self.at.lock().unwrap().as_deref() == Some(dir) {
            std::thread::sleep(Duration::from_millis(10));
        }
        RealFs.list(dir)
    }
    fn create_dir_all(&self, path: &Path) -> Result<(), FsError> {
        RealFs.create_dir_all(path)
    }
    fn sync_dir(&self, dir: &Path) -> Result<(), FsError> {
        RealFs.sync_dir(dir)
    }
}

/// A look at a Search-only Replica's files, held up on its disk, holds up no change on its Node:
/// a create through it returns meanwhile.
#[test]
fn a_look_at_a_search_only_replica_s_files_held_up_on_its_disk_holds_up_no_change_on_its_node() {
    let network = InMemoryNetwork::new(0, Faults::default());
    let dirs: Vec<_> = (0..4).map(|_| tempfile::tempdir().unwrap()).collect();
    let held_at: Vec<_> = (0..4).map(|_| Arc::new(Mutex::new(None))).collect();
    let nodes: Vec<Node> = (dirs.iter().zip(&held_at))
        .map(|(d, at)| {
            let fs = Arc::new(Holding { at: Arc::clone(at) });
            up_on(
                fs,
                &node_config(d.path(), Duration::from_secs(30)),
                &network,
            )
        })
        .collect();
    let address = nodes[0].id().to_string();
    for node in &nodes[1..] {
        runtime()
            .block_on(node.coordinator.join(address.clone()))
            .unwrap();
    }
    same(&nodes);
    create(&nodes[0], &decl("searched", 3, 4));
    let (c, identity, on, _) = search_only(&nodes, "searched");
    let s_at = at(&nodes, on);
    write(&nodes[0], "searched", 0);
    until(Duration::from_secs(60), "caught up", || {
        caught_up(&nodes, &nodes[s_at], identity)
    });
    let shard = (dirs[s_at].path().join("collections"))
        .join(c.id.to_string())
        .join("shard-1");
    *held_at[s_at].lock().unwrap() = Some(shard);
    let _release = Release(Arc::clone(&held_at[s_at]));
    // A Catalog change, which the Node looks at its Search-only Replicas for; then a change
    // through it.
    let other = if s_at == 0 { 1 } else { 0 };
    for (through, name) in [(other, "other"), (s_at, "third")] {
        let body = decl(name, 3, 4).to_string();
        let creating = async {
            loop {
                let (status, answer) = call(&nodes[through].api, "POST", COLLECTIONS, &body).await;
                if status != StatusCode::SERVICE_UNAVAILABLE {
                    return (status, answer);
                }
            }
        };
        let (within, runtime) = (Duration::from_secs(20), runtime());
        let created = runtime.block_on(async { tokio::time::timeout(within, creating).await });
        // Waits for no create still held up.
        runtime.shutdown_background();
        let (status, answer) = created.unwrap_or_else(|_| panic!("the create of {name} returns"));
        assert_eq!(status, StatusCode::CREATED, "{answer}");
    }
}

/// Ends the hold on a listing ([`Holding`]) as it goes, a failed test's too.
struct Release(Arc<Mutex<Option<PathBuf>>>);

impl Drop for Release {
    fn drop(&mut self) {
        *self.0.lock().unwrap_or_else(|p| p.into_inner()) = None;
    }
}

/// A Replica whose Shard directory, selection record and keyspaces (its Node's whole store of
/// them) were all lost while its Node was down, its Node id kept: its Node tells the store lost
/// at its start, so that it is not taken for one never started, and the Replica is rebuilt
/// (thoth-ng-5eyq.26.8). A Search-only Replica is so under a new Replica incarnation, which its
/// Primary Replica adds in its stead; a Data Replica leaves its group's Membership, its group
/// messages refused meanwhile, then rejoins as a new member. Either
/// is sent a Shard snapshot and the Replication WAL, and holds every write; the group serves on,
/// its Membership what it was but for the incarnation. With `cut`, its Node's first start after
/// is cut short as it writes the first selection record, past the Engine's open, which made the
/// store anew: the next start tells the store lost all the same.
fn all_its_state_lost(pick: usize, cut: bool) {
    let network = InMemoryNetwork::new(0, Faults::default());
    let dirs: Vec<_> = (0..4).map(|_| tempfile::tempdir().unwrap()).collect();
    let configs: Vec<Config> = (dirs.iter())
        .map(|d| retaining(node_config(d.path(), Duration::from_secs(30))))
        .collect();
    let mut nodes = cluster(&network, &configs);
    create(&nodes[0], &decl("searched", 3, 4));
    let (c, identity, on, replica) = search_only(&nodes, "searched");
    let data = c.shards[0].data_replicas.clone();
    for i in 0..10 {
        write(&nodes[i as usize % 4], "searched", i);
    }
    // The Search-only Replica's Node, or a Data Replica's but the Primary Replica's.
    let lost = match pick {
        2 => on,
        _ => {
            let primary = nodes[led(&nodes, identity)].id();
            *data.iter().find(|d| **d != primary).unwrap()
        }
    };
    let s_at = at(&nodes, lost);
    until(Duration::from_secs(60), "caught up", || {
        caught_up(&nodes, &nodes[s_at], identity)
    });
    let k = (dirs.iter())
        .position(|d| configs_dir_of(&nodes[s_at]) == d.path())
        .unwrap();
    stop(kill(&network, &mut nodes, s_at));
    for i in 10..100 {
        write(&nodes[i as usize % 3], "searched", i);
    }
    let dir = |dir: &str| (dirs[k].path().join(dir).join(c.id.to_string())).join("shard-1");
    std::fs::remove_dir_all(dir("collections")).unwrap();
    std::fs::remove_file(dir("replicas")).unwrap();
    std::fs::remove_dir_all(dirs[k].path().join("directories")).unwrap();
    network.heal();
    if cut {
        let fault = Arc::new(FaultFs::new(Arc::new(RealFs)));
        fault.arm_crash_point("selection.synced");
        let fs = Arc::clone(&fault) as Arc<dyn Fs>;
        let started = Coordinator::open_on(fs, &configs[k], Arc::clone(&network));
        assert!(fault.crashed(), "no selection record written");
        network.stop(&lost.to_string());
        if let Ok(coordinator) = started {
            let api = thoth_server::http::router(Arc::clone(&coordinator));
            stop(Node { api, coordinator });
        }
        let _ = fault.recover();
        assert!(dirs[k].path().join("directories").exists());
    }
    nodes.insert(s_at, up(&configs[k], &network));
    let (_, _, _, anew) = match pick {
        2 => {
            until(Duration::from_secs(120), "placed anew", || {
                search_only(&nodes, "searched").3 != replica
            });
            search_only(&nodes, "searched")
        }
        _ => {
            // Its group messages refused meanwhile: out of the Membership first, never back
            // under the id it ran under with what it lost.
            let cut = refusing(&network, lost, |_| true);
            let others: BTreeSet<Uuid> = data.iter().copied().filter(|d| *d != lost).collect();
            until(Duration::from_secs(120), "out of the Membership", || {
                membership(&nodes, identity).0 == others
            });
            restore(&network, lost, cut);
            (c.clone(), identity, on, replica)
        }
    };
    until(Duration::from_secs(180), "sent a Shard snapshot", || {
        running(&nodes[s_at], identity)
            .and_then(|r| r.shard())
            .is_some_and(|s| s.generation() >= 1)
            && membership(&nodes, identity) == (data.clone(), BTreeSet::from([anew]))
            && same(&nodes).collection(1, "searched").unwrap().shards[0]
                .replacements
                .is_empty()
            && caught_up(&nodes, &nodes[s_at], identity)
    });
    write(&nodes[0], "searched", 100);
    until(Duration::from_secs(30), "caught up again", || {
        caught_up(&nodes, &nodes[s_at], identity)
    });
    let d = at(&nodes, *data.iter().find(|d| **d != lost).unwrap());
    // One outside the majority that acknowledged may apply later.
    until(Duration::from_secs(30), "a Data Replica caught up", || {
        caught_up(&nodes, &nodes[d], identity)
    });
    for i in 0..=100 {
        assert!(held(&nodes[d], identity, i).is_some(), "pk-{i}");
        assert_eq!(
            held(&nodes[s_at], identity, i),
            held(&nodes[d], identity, i),
            "pk-{i}"
        );
    }
    assert_eq!(membership(&nodes, identity), (data, BTreeSet::from([anew])));
    searches_find(&nodes, "searched", 101);
}

#[test]
fn a_search_only_replica_that_lost_all_its_state_is_rebuilt_under_a_new_incarnation() {
    all_its_state_lost(2, false);
}

#[test]
fn a_data_replica_that_lost_all_its_state_rejoins_its_group_as_a_new_member() {
    all_its_state_lost(1, false);
}

/// thoth-ng-5eyq.26.8: as above, the Node's first start after cut short past the Engine's open,
/// which made its store of keyspaces anew, before it wrote a selection record: its next start
/// tells the store lost all the same, from the mark its first wrote before the open. Fails with
/// the Replica opened empty under the id it ran under, never out of its group's Membership.
#[test]
fn a_data_replica_that_lost_all_its_state_is_rebuilt_after_a_start_cut_short() {
    all_its_state_lost(1, true);
}

/// A group idle with a Search-only Replica: its Primary Replica's Raft publishes its metrics a
/// few times a heartbeat, not in a loop (thoth-ng-5eyq.54). openraft publishes them at each
/// turn of its core, so an `allow_next_revert` at each change of them woke the task that sent
/// it, which sent another, a core busy for good and a log line each turn. No Replica's log is
/// let revert since (thoth-ng-5eyq.26.8); the test guards any task that waits on the metrics.
#[test]
fn an_idle_group_with_a_search_only_replica_does_not_keep_its_primary_replica_busy() {
    let network = InMemoryNetwork::new(0, Faults::default());
    let dirs: Vec<_> = (0..4).map(|_| tempfile::tempdir().unwrap()).collect();
    let configs: Vec<Config> = (dirs.iter())
        .map(|d| node_config(d.path(), Duration::from_secs(30)))
        .collect();
    let nodes = cluster(&network, &configs);
    create(&nodes[0], &decl("idle", 3, 4));
    let (_, identity, on, replica) = search_only(&nodes, "idle");
    write(&nodes[0], "idle", 0);
    until(
        Duration::from_secs(60),
        "the Search-only Replica added",
        || {
            membership(&nodes, identity).1.contains(&replica)
                && caught_up(&nodes, &nodes[at(&nodes, on)], identity)
        },
    );
    let mut metrics = replica_on(&nodes[led(&nodes, identity)], identity)
        .raft()
        .metrics();
    let (mut sent, idle) = (0u64, Duration::from_secs(3));
    // A watch keeps only the latest, so this counts too few, never too many.
    runtime().block_on(async {
        let counting = async {
            while metrics.changed().await.is_ok() {
                sent += 1;
            }
        };
        let _ = tokio::time::timeout(idle, counting).await;
    });
    // A heartbeat a second to three Replicas, each answered: a few turns each, two re-allows.
    assert!(
        sent <= 20 * idle.as_secs(),
        "{sent} metrics sends in {idle:?} idle"
    );
}

/// A create of fewer `search_replicas` than `data_replicas` is refused, saying why, as are more
/// than the Nodes, and Search-only Replicas beside a Data Replica alone; as many is a
/// Collection without Search-only Replicas, which reports none.
#[test]
fn a_create_of_search_replicas_below_its_data_replicas_is_refused() {
    let network = InMemoryNetwork::new(0, Faults::default());
    let dirs: Vec<_> = (0..3).map(|_| tempfile::tempdir().unwrap()).collect();
    let configs: Vec<Config> = (dirs.iter())
        .map(|d| node_config(d.path(), Duration::from_secs(30)))
        .collect();
    let nodes = cluster(&network, &configs);
    for (body, why) in [
        (decl("below", 3, 2), "below `data_replicas`"),
        (decl("over", 2, 4), "more than the 3 Nodes"),
        (decl("alone", 1, 2), "a `data_replicas` of 1"),
    ] {
        let (status, answer) =
            runtime().block_on(call(&nodes[1].api, "POST", COLLECTIONS, &body.to_string()));
        assert_eq!(status, StatusCode::BAD_REQUEST, "{answer}");
        assert!(answer.to_string().contains(why), "{answer}");
    }
    let created = create(&nodes[1], &decl("same", 3, 3));
    assert_eq!(created.get("search_replicas"), None, "{created}");
    let c = same(&nodes).collection(1, "same").unwrap().clone();
    assert_eq!(c.search_replicas, None);
    assert!(c.shards[0].search_only_replicas.is_empty());

    // thoth-ng-5eyq.26.11: `activation_replicas` is for a replicated Collection, 1 to its
    // Replicas per Shard; not given, it reads as a majority of its Data Replicas, not stored.
    assert_eq!(created["activation_replicas"], 2, "{created}");
    assert_eq!(c.activation_replicas, None);
    let with = |mut body: Value, count: u32| {
        body["activation_replicas"] = count.into();
        body.to_string()
    };
    // Refused for a Collection of one copy that exists too, never answered by it.
    let one_copy = json!({ "name": "one-copy" });
    create(&nodes[1], &one_copy);
    for (body, status, why) in [
        (with(one_copy, 1), 400, "is for a replicated Collection"),
        (
            with(decl("over", 3, 3), 4),
            400,
            "is 4: 1 to the 3 Replicas",
        ),
        (with(decl("same", 3, 3), 3), 409, ""),
        (
            with(decl("same", 3, 3), 2),
            201,
            "\"activation_replicas\":2",
        ),
    ] {
        let (answered, answer) =
            runtime().block_on(call(&nodes[1].api, "POST", COLLECTIONS, &body));
        assert_eq!(answered.as_u16(), status, "{body}: {answer}");
        assert!(answer.to_string().contains(why), "{answer}");
    }
}

/// `get` of `pk-{i}` through `node` until it answers 200, for at most a minute, a group electing
/// or handing its Primary Replica's role over meanwhile: it holds the write.
fn got(node: &Node, collection: &str, i: u64) {
    let start = Instant::now();
    loop {
        let (status, answer) = runtime().block_on(get(node, collection, i));
        if status == StatusCode::OK {
            assert_eq!(answer["fields"], doc(i)["fields"], "pk-{i}");
            return;
        }
        assert!(start.elapsed() < Duration::from_secs(60), "{answer}");
        std::thread::sleep(Duration::from_millis(50));
    }
}

/// Collection `name` once every one of `nodes` reads it placing nothing on Node `node`, which
/// it replaces no Data Replica on, its one Shard's group's committed Membership holding as Data
/// Replicas those the Catalog names, and no other Replica but its Search-only Replicas: each
/// Data Replica `node` held replaced and reported.
fn replaced(nodes: &[Node], name: &str, node: Uuid) -> Collection {
    let mut done = None;
    until(
        Duration::from_secs(180),
        "the Data Replica replaced",
        || {
            let c = same(nodes).collection(1, name).unwrap().clone();
            let s = &c.shards[0];
            if s.placement.contains(&node) || !s.replacements.is_empty() {
                return false;
            }
            let search_only = s.search_only_replicas.values().copied().collect();
            let held = membership(nodes, c.identity(0)) == (s.data_replicas.clone(), search_only);
            done = held.then_some(c);
            done.is_some()
        },
    );
    done.unwrap()
}

/// Every Data Replica of Shard `identity` among `nodes` holds the writes `0..n`, alike.
fn alike(nodes: &[Node], data: &BTreeSet<Uuid>, identity: ShardIdentity, n: u64) {
    for d in data {
        let at = at(nodes, *d);
        until(Duration::from_secs(60), "a Data Replica caught up", || {
            caught_up(nodes, &nodes[at], identity)
        });
    }
    let first = at(nodes, *data.first().unwrap());
    for i in 0..n {
        let held_there = held(&nodes[first], identity, i);
        assert!(held_there.is_some(), "pk-{i}");
        for d in data {
            assert_eq!(
                held(&nodes[at(nodes, *d)], identity, i),
                held_there,
                "pk-{i}"
            );
        }
    }
}

/// Node `x` removed through another of `nodes`; the Catalog's Leader keeping its seat, whatever
/// it holds, only the Catalog's check of it when it leads.
fn removed(nodes: &[Node], x: Uuid) {
    let other = &nodes[(nodes.iter().position(|n| n.id() == x).map_or(0, |i| i + 1)) % nodes.len()];
    match runtime().block_on(other.coordinator.remove(x, false)) {
        Ok(()) => {}
        Err(e) if format!("{e:?}").contains("leads") => {
            assert_eq!(other.coordinator.catalog().removable(x), Ok(()));
        }
        Err(e) => panic!("{e:?}"),
    }
}

/// thoth-ng-5eyq.26.7: on 4 Nodes, the Node of a Shard's Primary Replica drains: the Catalog
/// chooses the fourth Node, holding no Replica of the Shard, to replace its Data Replica, and
/// the Node cannot be removed meanwhile. Its group adds the fourth Node's Replica, under its
/// Node's id, which is sent a Shard snapshot; then one change makes it a Data Replica in place
/// of the draining Node's, the Primary Replica's role handed over first; then the Catalog places
/// the draining Node no more, and it is removed. Each write and get through the other Nodes
/// meanwhile is answered, and every Data Replica holds every write alike.
#[test]
fn a_node_holding_a_primary_replica_drains_its_data_replica_replaced_by_a_node_holding_none_and_it_is_removed(
) {
    let network = InMemoryNetwork::new(0, Faults::default());
    let dirs: Vec<_> = (0..4).map(|_| tempfile::tempdir().unwrap()).collect();
    let configs: Vec<Config> = (dirs.iter())
        .map(|d| retaining(node_config(d.path(), Duration::from_secs(30))))
        .collect();
    let nodes = cluster(&network, &configs);
    create(&nodes[0], &decl("replaced", 3, 3));
    let c = same(&nodes).collection(1, "replaced").unwrap().clone();
    let (identity, data) = (c.identity(0), c.shards[0].data_replicas.clone());
    for i in 0..50 {
        write(&nodes[i as usize % 4], "replaced", i);
    }
    let x = nodes[led(&nodes, identity)].id();
    let free = nodes.iter().map(Node::id).find(|n| !data.contains(n));
    let free = free.unwrap();
    runtime()
        .block_on(nodes[0].coordinator.drain(x, true))
        .unwrap();
    let why = nodes[0].coordinator.catalog().removable(x).unwrap_err();
    assert!(why.contains("replace as it drains"), "{why}");
    let others: Vec<usize> = (0..4).filter(|i| nodes[*i].id() != x).collect();
    let mut n = 50;
    let start = Instant::now();
    while same(&nodes).collection(1, "replaced").unwrap().shards[0]
        .placement
        .contains(&x)
    {
        assert!(start.elapsed() < Duration::from_secs(180), "not replaced");
        write(&nodes[others[n as usize % 3]], "replaced", n);
        got(&nodes[others[(n as usize + 1) % 3]], "replaced", n);
        n += 1;
    }
    let c = replaced(&nodes, "replaced", x);
    let now: BTreeSet<Uuid> = (data.iter().copied())
        .filter(|d| *d != x)
        .chain([free])
        .collect();
    assert_eq!(c.shards[0].data_replicas, now);
    assert_eq!(c.shards[0].placement, now);
    assert_ne!(nodes[led(&nodes, identity)].id(), x, "handed over");
    let y = replica_on(&nodes[at(&nodes, free)], identity);
    assert_eq!(y.raft().metrics().borrow_watched().id, free.as_u128());
    assert!(
        y.shard().is_some_and(|s| s.generation() >= 1),
        "sent a Shard snapshot"
    );
    for i in n..n + 10 {
        write(&nodes[others[i as usize % 3]], "replaced", i);
    }
    alike(&nodes, &now, identity, n + 10);
    removed(&nodes, x);
}

/// thoth-ng-5eyq.26.7: a Node holding a Data Replica is killed, then drained: its Data Replica is
/// replaced by the Node holding none, the two Data Replicas left a majority throughout, and the
/// Node is removed. Every write made meanwhile is held alike.
#[test]
fn a_node_killed_then_drained_has_its_data_replica_replaced_then_is_removed() {
    let network = InMemoryNetwork::new(0, Faults::default());
    let dirs: Vec<_> = (0..4).map(|_| tempfile::tempdir().unwrap()).collect();
    let configs: Vec<Config> = (dirs.iter())
        .map(|d| retaining(node_config(d.path(), Duration::from_secs(30))))
        .collect();
    let mut nodes = cluster(&network, &configs);
    create(&nodes[0], &decl("replaced", 3, 3));
    let c = same(&nodes).collection(1, "replaced").unwrap().clone();
    let (identity, data) = (c.identity(0), c.shards[0].data_replicas.clone());
    for i in 0..20 {
        write(&nodes[i as usize % 4], "replaced", i);
    }
    let free = nodes.iter().map(Node::id).find(|n| !data.contains(n));
    let (free, x) = (free.unwrap(), *data.last().unwrap());
    let x_at = at(&nodes, x);
    stop(kill(&network, &mut nodes, x_at));
    for i in 20..40 {
        write(&nodes[i as usize % 3], "replaced", i);
    }
    runtime()
        .block_on(nodes[0].coordinator.drain(x, true))
        .unwrap();
    let c = replaced(&nodes, "replaced", x);
    let now: BTreeSet<Uuid> = (data.iter().copied())
        .filter(|d| *d != x)
        .chain([free])
        .collect();
    assert_eq!(c.shards[0].data_replicas, now);
    alike(&nodes, &now, identity, 40);
    removed(&nodes, x);
    searches_find(&nodes, "replaced", 40);
}

/// thoth-ng-5eyq.102: a Node said to be lost that only the Leader is cut off from may still be a
/// Shard's Primary Replica: a removal of it as lost, through a Node that reaches it, is refused,
/// and nothing changes.
#[test]
fn a_node_cut_off_from_the_leader_alone_is_not_removed_as_lost() {
    let network = InMemoryNetwork::new(0, Faults::default());
    let dirs: Vec<_> = (0..3).map(|_| tempfile::tempdir().unwrap()).collect();
    let configs: Vec<Config> = (dirs.iter())
        .map(|d| node_config(d.path(), Duration::from_secs(30)))
        .collect();
    let nodes = cluster(&network, &configs);
    create(&nodes[0], &decl("held", 3, 3));
    // The first started the cluster, and leads it.
    let [leader, asked, x] = [0, 1, 2].map(|i| nodes[i].id());
    let rt = runtime();
    rt.block_on(nodes[1].coordinator.drain(x, true)).unwrap();
    network.partition(&leader.to_string(), &x.to_string());
    until(Duration::from_secs(60), "counted down", || {
        rt.block_on(nodes[1].coordinator.down())
            .is_some_and(|down| down.contains(&x))
    });
    let refused = rt.block_on(nodes[1].coordinator.remove(x, true));
    let why = format!("{:?}", refused.unwrap_err());
    assert!(
        why.contains("RemoveRefused") && why.contains("it runs"),
        "{why}"
    );
    assert!(nodes[at(&nodes, asked)]
        .coordinator
        .catalog()
        .nodes
        .contains_key(&x));
}

/// The data directory of `node`, one of `dirs`.
fn dir_of(dirs: &[tempfile::TempDir], node: &Node) -> usize {
    (dirs.iter())
        .position(|d| configs_dir_of(node) == d.path())
        .unwrap()
}

/// thoth-ng-5eyq.26.7: on 4 Nodes, a Shard of 3 Data Replicas and a Search-only Replica, a Node
/// of a Data Replica drains: the Node of the Search-only Replica, the one not draining that holds
/// no Data Replica of it, replaces it, its Search-only Replica promoted in place: taken out of
/// the group under its Replica incarnation, reopened under its Node's id over the same state,
/// added, sent no Shard snapshot though the group's log no longer holds what it applied first,
/// and made a Data Replica in place of the draining Node's, which is then removed. No Node is
/// free, so no Search-only Replica is placed anew. Every Data Replica holds every write alike.
#[test]
fn a_node_holding_the_search_only_replica_replaces_a_draining_data_replica_promoted_in_place() {
    let network = InMemoryNetwork::new(0, Faults::default());
    let dirs: Vec<_> = (0..4).map(|_| tempfile::tempdir().unwrap()).collect();
    let configs: Vec<Config> = (dirs.iter())
        .map(|d| retaining(node_config(d.path(), Duration::from_secs(30))))
        .collect();
    let nodes = cluster(&network, &configs);
    create(&nodes[0], &decl("searched", 3, 4));
    let (c, identity, y, replica) = search_only(&nodes, "searched");
    let data = c.shards[0].data_replicas.clone();
    for i in 0..50 {
        write(&nodes[i as usize % 4], "searched", i);
    }
    let y_at = at(&nodes, y);
    until(Duration::from_secs(60), "caught up", || {
        caught_up(&nodes, &nodes[y_at], identity)
    });
    let old = replica_on(&nodes[y_at], identity);
    assert_eq!(old.raft().metrics().borrow_watched().id, replica.as_u128());
    let generation = old.shard().unwrap().generation();
    drop(old);
    let chunks = Arc::new(AtomicU64::new(0));
    let sent = Arc::clone(&chunks);
    let _counting = refusing(&network, y, move |m| {
        if m == "SnapshotChunk" {
            sent.fetch_add(1, Ordering::SeqCst);
        }
        false
    });
    let x = *data.iter().find(|d| **d != nodes[0].id()).unwrap();
    runtime()
        .block_on(nodes[0].coordinator.drain(x, true))
        .unwrap();
    let c = replaced(&nodes, "searched", x);
    let now: BTreeSet<Uuid> = (data.iter().copied())
        .filter(|d| *d != x)
        .chain([y])
        .collect();
    let s = &c.shards[0];
    assert_eq!((&s.data_replicas, &s.placement), (&now, &now));
    assert!(s.search_only_replicas.is_empty(), "no Node free");
    let fresh = replica_on(&nodes[y_at], identity);
    assert_eq!(fresh.raft().metrics().borrow_watched().id, y.as_u128());
    assert_eq!(fresh.shard().unwrap().generation(), generation);
    drop(fresh);
    assert_eq!(chunks.load(Ordering::SeqCst), 0, "sent a Shard snapshot");
    alike(&nodes, &now, identity, 50);
    removed(&nodes, x);
}

/// Files on the disk, but that the first Shard snapshot's install waits once it selected its
/// Replica generation, before its Node hosts it, until released.
#[derive(Default)]
struct HeldInstall {
    imported: AtomicBool,
    waits: AtomicBool,
    released: AtomicBool,
}

impl Fs for HeldInstall {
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
        RealFs.create_dir_all(path)
    }
    fn sync_dir(&self, dir: &Path) -> Result<(), FsError> {
        RealFs.sync_dir(dir)
    }
    fn crash_point(&self, name: &str) -> Result<(), FsError> {
        match name {
            "import.unmarked" => self.imported.store(true, Ordering::SeqCst),
            // Not the selection of a Replica's first start, before any import.
            "selection.dir_synced"
                if self.imported.load(Ordering::SeqCst)
                    && !self.waits.swap(true, Ordering::SeqCst) =>
            {
                while !self.released.load(Ordering::SeqCst) {
                    std::thread::sleep(Duration::from_millis(5));
                }
            }
            _ => {}
        }
        Ok(())
    }
}

/// thoth-ng-5eyq.98: a Search-only Replica is taken out, to be promoted in place, while it
/// installs a Shard snapshot, its generation selected and not hosted yet, and its Node hosts the
/// Collection's other Shard. The install then hosts nothing: the Replica reopens under its Node's
/// id over the generation installed, and replaces the draining Node's Data Replica. Fails with
/// the generation hosted all the same: its Shard looks open, no Replica runs, none reopens it.
#[test]
fn a_search_only_replica_promoted_in_place_as_it_installs_a_shard_snapshot_reopens() {
    let network = InMemoryNetwork::new(0, Faults::default());
    let dirs: Vec<_> = (0..4).map(|_| tempfile::tempdir().unwrap()).collect();
    let configs: Vec<Config> = (dirs.iter())
        .map(|d| retaining(node_config(d.path(), Duration::from_secs(30))))
        .collect();
    let mut nodes = cluster(&network, &configs);
    create(&nodes[0], &sharded("searched", 2, 3, 4));
    let (c, _, y, _) = search_only(&nodes, "searched");
    let x = *(c.shards[0].data_replicas.iter())
        .find(|d| **d != nodes[0].id())
        .unwrap();
    let (y_at, k) = (at(&nodes, y), dir_of(&dirs, &nodes[at(&nodes, y)]));
    // Its Shard directory lost while it is down, it is rebuilt from a Shard snapshot.
    stop(kill(&network, &mut nodes, y_at));
    for i in 0..150 {
        write(&nodes[i as usize % 3], "searched", i);
    }
    let collection = dirs[k].path().join("collections").join(c.id.to_string());
    std::fs::remove_dir_all(collection.join("shard-1")).unwrap();
    network.heal();
    let fs = Arc::new(HeldInstall::default());
    let disk = Arc::clone(&fs) as Arc<dyn Fs>;
    nodes.insert(y_at, up_on(disk, &configs[k], &network));
    until(Duration::from_secs(60), "an install under way", || {
        fs.waits.load(Ordering::SeqCst)
    });
    let drain = nodes[0].coordinator.drain(x, true);
    runtime().block_on(drain).unwrap();
    // Whether the Replica of Shard `identity` there runs under its Node's id.
    let promoted = |identity| {
        running(&nodes[y_at], identity)
            .is_some_and(|r| r.raft().metrics().borrow_watched().id == y.as_u128())
    };
    until(
        Duration::from_secs(60),
        "one taken out, the other hosted",
        || match &nodes[y_at].coordinator.replicas(c.id)[..] {
            [other] => promoted(other.identity),
            _ => false,
        },
    );
    fs.released.store(true, Ordering::SeqCst);
    until(Duration::from_secs(60), "both promoted", || {
        (0..2).all(|s| promoted(c.identity(s)))
    });
    until(Duration::from_secs(120), "drained", || {
        let catalog = same(&nodes);
        let shards = &catalog.collection(1, "searched").unwrap().shards;
        (shards.iter()).all(|s| !s.placement.contains(&x) && s.replacements.is_empty())
    });
    assert!(nodes[y_at].coordinator.not_open().is_empty());
}

/// On 5 Nodes, a Shard of 3 Data Replicas and a Search-only Replica, its Node `y` drains, the
/// fifth Node free: its Search-only Replica is placed anew there first. The Data Replicas answer
/// no ask of what its group's committed Membership holds, so `y`'s reclaim of its state is held;
/// `y` is undrained, then a Node of a Data Replica drains: the Catalog chooses `y`, free, to
/// replace it. While the reclaim is held, `y` holds the Shard's state, runs no Replica of it, and
/// is not placed; `restart`, restarted meanwhile, it opens none at its start either. Once the
/// Data Replicas answer, its state is reclaimed, it reports it holds none, and it replaces the
/// Data Replica.
fn replacing_while_its_reclaim_is_held(restart: bool) {
    let network = InMemoryNetwork::new(0, Faults::default());
    let dirs: Vec<_> = (0..5).map(|_| tempfile::tempdir().unwrap()).collect();
    let configs: Vec<Config> = (dirs.iter())
        .map(|d| node_config(d.path(), Duration::from_secs(30)))
        .collect();
    let mut nodes = cluster(&network, &configs);
    create(&nodes[0], &decl("searched", 3, 4));
    let (c, identity, y, _) = search_only(&nodes, "searched");
    let data = c.shards[0].data_replicas.clone();
    for i in 0..10 {
        write(&nodes[i as usize % 5], "searched", i);
    }
    let y_at = at(&nodes, y);
    until(Duration::from_secs(60), "caught up", || {
        caught_up(&nodes, &nodes[y_at], identity)
    });
    let k = dir_of(&dirs, &nodes[y_at]);
    let shard = (dirs[k].path().join("collections"))
        .join(c.id.to_string())
        .join("shard-1");
    let unconfirmed: Vec<(Uuid, Handler)> = (data.iter())
        .map(|d| (*d, refusing(&network, *d, |m| m == "Membership")))
        .collect();
    runtime()
        .block_on(nodes[0].coordinator.drain(y, true))
        .unwrap();
    until(Duration::from_secs(120), "placed anew, then out", || {
        let c = same(&nodes).collection(1, "searched").unwrap().clone();
        let s = &c.shards[0];
        !s.placement.contains(&y) && s.search_only_replicas.len() == 1
    });
    until(Duration::from_secs(60), "its Replica stopped", || {
        running(&nodes[y_at], identity).is_none()
    });
    runtime()
        .block_on(nodes[0].coordinator.drain(y, false))
        .unwrap();
    let x = *data.first().unwrap();
    runtime()
        .block_on(nodes[0].coordinator.drain(x, true))
        .unwrap();
    until(Duration::from_secs(60), "Node y chosen", || {
        let c = same(&nodes).collection(1, "searched").unwrap().clone();
        c.shards[0].replacements.get(&x) == Some(&y)
    });
    if restart {
        stop(kill(&network, &mut nodes, y_at));
        nodes.insert(y_at, up(&configs[k], &network));
    }
    let start = Instant::now();
    while start.elapsed() < Duration::from_secs(3) {
        let c = same(&nodes).collection(1, "searched").unwrap().clone();
        assert!(shard.exists(), "its state is kept until confirmed");
        assert!(!c.shards[0].placement.contains(&y), "placed holding state");
        assert!(running(&nodes[y_at], identity).is_none(), "opened");
        std::thread::sleep(Duration::from_millis(20));
    }
    for (d, handler) in unconfirmed {
        restore(&network, d, handler);
    }
    let c = replaced(&nodes, "searched", x);
    let now: BTreeSet<Uuid> = (data.iter().copied())
        .filter(|d| *d != x)
        .chain([y])
        .collect();
    assert_eq!(c.shards[0].data_replicas, now);
    let fresh = replica_on(&nodes[y_at], identity);
    assert_eq!(fresh.raft().metrics().borrow_watched().id, y.as_u128());
    drop(fresh);
    alike(&nodes, &now, identity, 10);
}

/// thoth-ng-5eyq.26.7: a Node replacing a Data Replica, whose reclaim of its Search-only
/// Replica's state is held back, reports it holds no state of the Shard only once the reclaim
/// removed it: placed no sooner.
#[test]
fn a_node_replacing_a_data_replica_reports_it_holds_no_state_only_once_its_reclaim_removed_it() {
    replacing_while_its_reclaim_is_held(false);
}

/// thoth-ng-5eyq.26.7: a Node replacing a Data Replica, restarted while its reclaim of its
/// Search-only Replica's state is held back, opens no Replica of the Shard at its start: not
/// placed, it opens none over the state of the incarnation it held.
#[test]
fn a_node_replacing_a_data_replica_restarted_before_it_holds_no_state_opens_no_replica_of_it() {
    replacing_while_its_reclaim_is_held(true);
}

/// Collection `name`'s one Shard, as every one of `nodes` reads it.
fn shard_of(nodes: &[Node], name: &str) -> thoth_server::catalog::ShardRange {
    same(nodes).collection(1, name).unwrap().shards[0].clone()
}

/// `POST {path}` through `node`'s admin router, with the management key.
fn admin_call(node: &Node, path: &str, body: Value) -> (StatusCode, Value) {
    let started = thoth_server::admin::Started::default();
    let _ = started.set(Arc::clone(&node.coordinator));
    let admin = thoth_server::admin::router(started, thoth_engine::telemetry::Telemetry::new());
    runtime().block_on(call(&admin, "POST", path, &body.to_string()))
}

/// `POST /cluster/moves` through `node`, with the management key.
fn move_through(node: &Node, body: Value) -> (StatusCode, Value) {
    admin_call(node, "/cluster/moves", body)
}

/// thoth-ng-5eyq.26.7: on 4 Nodes, a Shard of 3 Data Replicas, its Primary Replica's moved to
/// the fourth Node through `POST /cluster/moves`, which names the Replica's Node, `source`, and
/// is refused 409 without it. Its destination is placed, added and sent a Shard snapshot; while
/// it catches up, the Move is listed and cannot be promoted (409). Once it caught up, the Move is
/// handed over, then one change makes it a Data Replica in place of the source, the Primary
/// Replica's role handed over first, and the Move ends. Each write and get through the other
/// Nodes meanwhile is answered, and every Data Replica holds every write alike.
#[test]
fn a_data_replica_moves_to_a_free_node_its_primary_replica_handing_over_first() {
    let network = InMemoryNetwork::new(0, Faults::default());
    let dirs: Vec<_> = (0..4).map(|_| tempfile::tempdir().unwrap()).collect();
    let configs: Vec<Config> = (dirs.iter())
        .map(|d| retaining(node_config(d.path(), Duration::from_secs(30))))
        .collect();
    let nodes = cluster(&network, &configs);
    create(&nodes[0], &decl("moved", 3, 3));
    let c = same(&nodes).collection(1, "moved").unwrap().clone();
    let (identity, data) = (c.identity(0), c.shards[0].data_replicas.clone());
    for i in 0..50 {
        write(&nodes[i as usize % 4], "moved", i);
    }
    let x = nodes[led(&nodes, identity)].id();
    let free = nodes.iter().map(Node::id).find(|n| !data.contains(n));
    let free = free.unwrap();
    let body = json!({ "collection": c.id, "shard": 1, "destination": free });
    let (status, refused) = move_through(&nodes[1], body.clone());
    assert_eq!(status, StatusCode::CONFLICT, "{refused}");
    assert_eq!(refused["error"]["code"], "move_refused", "{refused}");
    assert!(refused["error"]["message"]
        .as_str()
        .unwrap()
        .contains("source"));
    // Held at its catch-up: no Shard snapshot reaches it yet.
    let held = refusing(&network, free, |m| m == "SnapshotChunk");
    let mut body = body;
    body["source"] = json!(x);
    let (status, placed) = move_through(&nodes[1], body);
    assert_eq!(status, StatusCode::OK, "{placed}");
    let mut listed = None;
    until(Duration::from_secs(60), "added", || {
        let s = shard_of(&nodes, "moved");
        listed = s.moving.clone();
        s.placement.contains(&free) && membership(&nodes, identity).1.contains(&free)
    });
    let listed = listed.unwrap();
    assert_eq!((listed.source, listed.destination), (x, free));
    let promote = format!("/cluster/moves/{}/promote", listed.id);
    let (status, refused) = admin_call(&nodes[0], &promote, json!({ "confirm": true }));
    assert_eq!(status, StatusCode::CONFLICT, "{refused}");
    let others: Vec<usize> = (0..4).filter(|i| nodes[*i].id() != x).collect();
    let mut n = 50;
    for _ in 0..10 {
        write(&nodes[others[n as usize % 3]], "moved", n);
        got(&nodes[others[(n as usize + 1) % 3]], "moved", n);
        n += 1;
    }
    assert_eq!(
        shard_of(&nodes, "moved").moving.map(|m| m.step),
        Some(listed.step)
    );
    restore(&network, free, held);
    let start = Instant::now();
    while shard_of(&nodes, "moved").placement.contains(&x) {
        assert!(start.elapsed() < Duration::from_secs(180), "not moved");
        write(&nodes[others[n as usize % 3]], "moved", n);
        got(&nodes[others[(n as usize + 1) % 3]], "moved", n);
        n += 1;
    }
    let c = replaced(&nodes, "moved", x);
    let now: BTreeSet<Uuid> = (data.iter().copied())
        .filter(|d| *d != x)
        .chain([free])
        .collect();
    assert_eq!(c.shards[0].data_replicas, now);
    assert!(c.shards[0].moving.is_none());
    assert_ne!(nodes[led(&nodes, identity)].id(), x, "handed over");
    let y = replica_on(&nodes[at(&nodes, free)], identity);
    assert_eq!(y.raft().metrics().borrow_watched().id, free.as_u128());
    drop(y);
    alike(&nodes, &now, identity, n);
}

/// The Catalog change `request` passes to the Catalog's Leader, if it does: `Drop`, `Alter` and
/// so on.
fn catalog_change(request: &[u8]) -> Option<String> {
    use ciborium::Value;
    let Ok(Value::Map(message)) = ciborium::from_reader::<Value, _>(request) else {
        return None;
    };
    let (Value::Text(name), Value::Map(fields)) = message.first()? else {
        return None;
    };
    let change = fields.iter().find(|(k, _)| k.as_text() == Some("change"));
    let (_, Value::Map(change)) = change.filter(|_| name == "Change")? else {
        return None;
    };
    change.first()?.0.as_text().map(str::to_owned)
}

/// thoth-ng-5eyq.93: on 4 Nodes, a Data Replica moves to the fourth, whose Replica its group makes
/// a Data Replica in its place; before the Catalog records that, that Replica loses its state, and
/// its Node says so first: the Catalog lists it as replacing the source still, placed nowhere,
/// while its group counts it. The replacement is then recorded, which places it again: its state is
/// told lost again, it leaves its group's Membership first, never opened under the id it ran under
/// with what it lost, and comes back as a new member. The group is whole again, the source out,
/// and every Data Replica holds every write alike. `twice`, its Node loses the rest before the
/// record, its store of keyspaces with it, so nothing there says that its Replica ever ran: told
/// lost at the Node's start all the same, it is neither placed nor opened while its group counts
/// it. Fails with a Replica not placed left out of what that start marks lost
/// (`Coordinator::store_lost`): reported as never started, it opened empty and could vote again.
fn lost_before_the_catalog_records_it(twice: bool) {
    let network = InMemoryNetwork::new(0, Faults::default());
    let dirs: Vec<_> = (0..4).map(|_| tempfile::tempdir().unwrap()).collect();
    let configs: Vec<Config> = (dirs.iter())
        .map(|d| retaining(node_config(d.path(), Duration::from_secs(30))))
        .collect();
    let mut nodes = cluster(&network, &configs);
    create(&nodes[0], &decl("moved", 3, 3));
    let c = same(&nodes).collection(1, "moved").unwrap().clone();
    let (identity, data) = (c.identity(0), c.shards[0].data_replicas.clone());
    for i in 0..50 {
        write(&nodes[i as usize % 4], "moved", i);
    }
    // The Catalog's Leader, so that the group's next Primary Replica is on another Node, and
    // passes it what it reports.
    let x = nodes[0].id();
    assert!(data.contains(&x), "{data:?}");
    let y = nodes.iter().map(Node::id).find(|n| !data.contains(n));
    let y = y.unwrap();
    let unrecorded = refusing_requests(&network, x, |request| {
        catalog_change(request).as_deref() == Some("DataReplicaReplaced")
    });
    let body = json!({ "collection": c.id, "shard": 1, "source": x, "destination": y });
    let (status, placed) = move_through(&nodes[1], body);
    assert_eq!(status, StatusCode::OK, "{placed}");
    let now: BTreeSet<Uuid> = (data.iter().copied())
        .filter(|d| *d != x)
        .chain([y])
        .collect();
    until(Duration::from_secs(120), "made a Data Replica", || {
        membership(&nodes, identity).0 == now
    });
    let y_at = at(&nodes, y);
    let k = dir_of(&dirs, &nodes[y_at]);
    stop(kill(&network, &mut nodes, y_at));
    let wal = (dirs[k].path().join("collections"))
        .join(c.id.to_string())
        .join("shard-1")
        .join("wal");
    std::fs::remove_dir_all(wal).unwrap();
    nodes.insert(y_at, up(&configs[k], &network));
    // Its group messages refused: nothing it says from now on counts for its group.
    let mut cut = refusing(&network, y, |_| true);
    let unplaced = |nodes: &[Node]| {
        let s = shard_of(nodes, "moved");
        !s.placement.contains(&y) && s.replacements.get(&x) == Some(&y)
    };
    until(
        Duration::from_secs(60),
        "its Node says its state is lost",
        || unplaced(&nodes),
    );
    if twice {
        stop(kill(&network, &mut nodes, y_at));
        let dir = |dir: &str| (dirs[k].path().join(dir).join(c.id.to_string())).join("shard-1");
        std::fs::remove_dir_all(dir("collections")).unwrap();
        std::fs::remove_file(dir("replicas")).unwrap();
        std::fs::remove_dir_all(dirs[k].path().join("directories")).unwrap();
        nodes.insert(y_at, up(&configs[k], &network));
        cut = refusing(&network, y, |_| true);
        let start = Instant::now();
        while start.elapsed() < Duration::from_secs(5) {
            assert!(unplaced(&nodes), "placed while its group counts it");
            assert!(running(&nodes[y_at], identity).is_none(), "opened");
            std::thread::sleep(Duration::from_millis(20));
        }
    }
    assert_eq!(membership(&nodes, identity).0, now, "counted still");
    restore(&network, x, unrecorded);
    let others: BTreeSet<Uuid> = now.iter().copied().filter(|d| *d != y).collect();
    until(Duration::from_secs(120), "out of the Membership", || {
        membership(&nodes, identity).0 == others
    });
    restore(&network, y, cut);
    for i in 50..60 {
        write(&nodes[i as usize % 4], "moved", i);
    }
    let c = replaced(&nodes, "moved", x);
    assert_eq!(c.shards[0].data_replicas, now);
    assert_eq!(c.shards[0].placement, now);
    assert!(c.shards[0].moving.is_none());
    alike(&nodes, &now, identity, 60);
}

#[test]
fn a_moved_data_replica_lost_before_the_catalog_records_it_leaves_its_group_and_is_rebuilt() {
    lost_before_the_catalog_records_it(false);
}

#[test]
fn a_moved_data_replica_lost_twice_before_the_catalog_records_it_never_opens_while_counted() {
    lost_before_the_catalog_records_it(true);
}

/// thoth-ng-5eyq.26.7: on 4 Nodes, a Shard of 3 Data Replicas and a Search-only Replica, a Data
/// Replica moved to the Search-only Replica's Node: that one is promoted in place, never in the
/// Membership under its Replica incarnation and its Node's id at once, reopened over the same
/// state and sent no Shard snapshot; a message addressed to its old incarnation is refused once
/// it reopened. Once it is a Data Replica, a Search-only Replica is placed anew on the source,
/// the one Node free, under a new Replica incarnation, and catches up.
#[test]
fn a_data_replica_moved_to_the_search_only_replica_s_node_promotes_it_in_place() {
    let network = InMemoryNetwork::new(0, Faults::default());
    let dirs: Vec<_> = (0..4).map(|_| tempfile::tempdir().unwrap()).collect();
    let configs: Vec<Config> = (dirs.iter())
        .map(|d| retaining(node_config(d.path(), Duration::from_secs(30))))
        .collect();
    let nodes = cluster(&network, &configs);
    create(&nodes[0], &decl("searched", 3, 4));
    let (c, identity, y, replica) = search_only(&nodes, "searched");
    let data = c.shards[0].data_replicas.clone();
    for i in 0..50 {
        write(&nodes[i as usize % 4], "searched", i);
    }
    let y_at = at(&nodes, y);
    until(Duration::from_secs(60), "caught up", || {
        caught_up(&nodes, &nodes[y_at], identity)
    });
    let generation = replica_on(&nodes[y_at], identity)
        .shard()
        .unwrap()
        .generation();
    // Counts the Shard snapshot chunks sent to it, and keeps a message to its incarnation.
    let (chunks, kept) = (Arc::new(AtomicU64::new(0)), Arc::new(Mutex::new(None)));
    let (sent, keep) = (Arc::clone(&chunks), Arc::clone(&kept));
    let _watching = refusing_requests(&network, y, move |request| {
        match group_message(request).as_deref() {
            Some("SnapshotChunk") => drop(sent.fetch_add(1, Ordering::SeqCst)),
            Some("Append") => drop(keep.lock().unwrap().get_or_insert(request.to_vec())),
            _ => {}
        }
        false
    });
    write(&nodes[0], "searched", 50);
    until(Duration::from_secs(30), "a message to it", || {
        kept.lock().unwrap().is_some()
    });
    let p = led(&nodes, identity);
    let x = *data.iter().find(|d| **d != nodes[p].id()).unwrap();
    let moved = nodes[p].coordinator.start_move_from(c.id, 1, Some(x), y);
    runtime().block_on(moved).unwrap();
    until(Duration::from_secs(180), "moved", || {
        let (voters, others) = membership(&nodes, identity);
        let both = others.contains(&replica) && (others.contains(&y) || voters.contains(&y));
        assert!(!both, "in the Membership under both ids");
        let s = shard_of(&nodes, "searched");
        s.moving.is_none() && s.data_replicas.contains(&y)
    });
    let fresh = replica_on(&nodes[y_at], identity);
    assert_eq!(fresh.raft().metrics().borrow_watched().id, y.as_u128());
    assert_eq!(fresh.shard().unwrap().generation(), generation);
    drop(fresh);
    assert_eq!(chunks.load(Ordering::SeqCst), 0, "sent a Shard snapshot");
    // A message to its old incarnation finds no Replica.
    let key = Some(blake3::hash(CLUSTER_KEY.as_bytes()));
    let transport = network.keyed(key).transport("test");
    let old = kept.lock().unwrap().clone().unwrap();
    let answer = runtime()
        .block_on(transport.call(&y.to_string(), old))
        .unwrap();
    let answer: Result<ciborium::Value, String> = ciborium::from_reader(&answer[..]).unwrap();
    assert!(answer.unwrap_err().contains("no Replica"), "fenced");
    // A Search-only Replica placed anew on the source.
    let now: BTreeSet<Uuid> = (data.iter().copied())
        .filter(|d| *d != x)
        .chain([y])
        .collect();
    let mut anew = None;
    until(Duration::from_secs(120), "placed anew and added", || {
        let s = shard_of(&nodes, "searched");
        anew = s.search_only_replicas.get(&x).copied();
        anew.is_some_and(|r| membership(&nodes, identity) == (now.clone(), BTreeSet::from([r])))
    });
    assert_ne!(anew, Some(replica));
    until(Duration::from_secs(60), "caught up", || {
        caught_up(&nodes, &nodes[at(&nodes, x)], identity)
    });
    alike(&nodes, &now, identity, 51);
}

/// thoth-ng-5eyq.26.7: on 5 Nodes, a Shard of 3 Data Replicas and a Search-only Replica, the
/// Search-only Replica moved to the fifth Node: its destination is placed under a Replica
/// incarnation of its own and added; the source stays until the destination caught up, then
/// leaves the group and the Catalog, and its Node reclaims its state. The Move ends.
#[test]
fn a_search_only_replica_moves_to_a_free_node_its_source_leaving_once_the_destination_serves() {
    let network = InMemoryNetwork::new(0, Faults::default());
    let dirs: Vec<_> = (0..5).map(|_| tempfile::tempdir().unwrap()).collect();
    let configs: Vec<Config> = (dirs.iter())
        .map(|d| node_config(d.path(), Duration::from_secs(30)))
        .collect();
    let nodes = cluster(&network, &configs);
    create(&nodes[0], &decl("searched", 3, 4));
    let (c, identity, y, replica) = search_only(&nodes, "searched");
    let data = c.shards[0].data_replicas.clone();
    let placed = &c.shards[0].placement;
    let free = nodes.iter().map(Node::id).find(|n| !placed.contains(n));
    let free = free.unwrap();
    for i in 0..20 {
        write(&nodes[i as usize % 5], "searched", i);
    }
    let y_at = at(&nodes, y);
    until(Duration::from_secs(60), "caught up", || {
        caught_up(&nodes, &nodes[y_at], identity)
    });
    let shard = (dirs[dir_of(&dirs, &nodes[y_at])].path().join("collections"))
        .join(c.id.to_string())
        .join("shard-1");
    // Its destination held back: the source stays.
    let held = refusing(&network, free, |_| true);
    let moved = nodes[0].coordinator.start_move_from(c.id, 1, Some(y), free);
    runtime().block_on(moved).unwrap();
    let s = shard_of(&nodes, "searched");
    let to = s.search_only_replicas[&free];
    assert_ne!(to, replica);
    std::thread::sleep(Duration::from_secs(2));
    let s = shard_of(&nodes, "searched");
    assert_eq!(s.search_only_replicas.get(&y), Some(&replica), "{s:?}");
    assert!(membership(&nodes, identity).1.contains(&replica));
    restore(&network, free, held);
    until(Duration::from_secs(120), "moved", || {
        let s = shard_of(&nodes, "searched");
        s.moving.is_none()
            && !s.placement.contains(&y)
            && membership(&nodes, identity) == (data.clone(), BTreeSet::from([to]))
    });
    until(
        Duration::from_secs(60),
        "the source's state reclaimed",
        || !shard.exists(),
    );
    until(Duration::from_secs(60), "caught up", || {
        caught_up(&nodes, &nodes[at(&nodes, free)], identity)
    });
}

/// thoth-ng-5eyq.26.7: on 4 Nodes, a Shard of 3 Data Replicas, a Move of a Data Replica to the
/// fourth Node, which no group message reaches, so it never catches up: cancelled, its
/// destination leaves the Placement and the group, and the Data Replica stays. Started again,
/// then its destination drains: the Move is abandoned the same way, by the group's Primary
/// Replica.
#[test]
fn a_replicated_move_cancelled_or_whose_destination_drains_before_its_hand_over_ends_with_its_destination_out(
) {
    let network = InMemoryNetwork::new(0, Faults::default());
    let dirs: Vec<_> = (0..4).map(|_| tempfile::tempdir().unwrap()).collect();
    let configs: Vec<Config> = (dirs.iter())
        .map(|d| node_config(d.path(), Duration::from_secs(30)))
        .collect();
    let nodes = cluster(&network, &configs);
    create(&nodes[0], &decl("moved", 3, 3));
    let c = same(&nodes).collection(1, "moved").unwrap().clone();
    let (identity, data) = (c.identity(0), c.shards[0].data_replicas.clone());
    for i in 0..10 {
        write(&nodes[i as usize % 4], "moved", i);
    }
    let free = nodes.iter().map(Node::id).find(|n| !data.contains(n));
    let (free, x) = (free.unwrap(), *data.first().unwrap());
    let _cut = refusing(&network, free, |_| true);
    let back = |nodes: &[Node]| {
        until(Duration::from_secs(120), "its destination out", || {
            let s = shard_of(nodes, "moved");
            s.moving.is_none()
                && s.replacements.is_empty()
                && !s.placement.contains(&free)
                && membership(nodes, identity) == (data.clone(), BTreeSet::new())
        });
    };
    for drained in [false, true] {
        let moved = nodes[0].coordinator.start_move_from(c.id, 1, Some(x), free);
        runtime().block_on(moved).unwrap();
        let mut listed = None;
        until(Duration::from_secs(60), "added", || {
            listed = shard_of(&nodes, "moved").moving;
            membership(&nodes, identity).1.contains(&free)
        });
        let listed = listed.unwrap();
        match drained {
            false => runtime()
                .block_on(nodes[1].coordinator.abort_move(listed.id))
                .unwrap(),
            true => runtime()
                .block_on(nodes[1].coordinator.drain(free, true))
                .unwrap(),
        }
        back(&nodes);
    }
    assert_eq!(shard_of(&nodes, "moved").data_replicas, data);
    write(&nodes[0], "moved", 10);
}

/// thoth-ng-5eyq.26.7: on 5 Nodes, a Shard of 3 Data Replicas and a Search-only Replica, the
/// Search-only Replica's Node drains, the fifth Node free: a Search-only Replica is placed there
/// first, and the draining Node's stays in the group and the Catalog while the new one cannot
/// catch up; once it has, the draining Node's leaves both, and the Node may be removed.
#[test]
fn a_draining_node_s_search_only_replica_is_placed_anew_first_on_a_free_node() {
    let network = InMemoryNetwork::new(0, Faults::default());
    let dirs: Vec<_> = (0..5).map(|_| tempfile::tempdir().unwrap()).collect();
    let configs: Vec<Config> = (dirs.iter())
        .map(|d| node_config(d.path(), Duration::from_secs(30)))
        .collect();
    let nodes = cluster(&network, &configs);
    create(&nodes[0], &decl("searched", 3, 4));
    let (c, identity, y, replica) = search_only(&nodes, "searched");
    let data = c.shards[0].data_replicas.clone();
    let placed = &c.shards[0].placement;
    let free = nodes.iter().map(Node::id).find(|n| !placed.contains(n));
    let free = free.unwrap();
    for i in 0..20 {
        write(&nodes[i as usize % 5], "searched", i);
    }
    let held = refusing(&network, free, |_| true);
    runtime()
        .block_on(nodes[0].coordinator.drain(y, true))
        .unwrap();
    until(Duration::from_secs(60), "placed anew", || {
        shard_of(&nodes, "searched")
            .search_only_replicas
            .contains_key(&free)
    });
    std::thread::sleep(Duration::from_secs(2));
    let s = shard_of(&nodes, "searched");
    assert_eq!(s.search_only_replicas.get(&y), Some(&replica), "{s:?}");
    assert!(membership(&nodes, identity).1.contains(&replica));
    let to = s.search_only_replicas[&free];
    restore(&network, free, held);
    until(Duration::from_secs(120), "the draining Node's out", || {
        let s = shard_of(&nodes, "searched");
        !s.placement.contains(&y)
            && membership(&nodes, identity) == (data.clone(), BTreeSet::from([to]))
    });
    removed(&nodes, y);
}

/// thoth-ng-5eyq.26.7: on 5 Nodes, 3 voting in the Catalog, two of those lost for good, one
/// holding a Data Replica of a Shard of 3: the recovery call on a survivor takes them out of the
/// cluster, then the group, its two Data Replicas left a majority, replaces the lost one by the
/// Node holding none, as a draining Node's. Every write is held alike.
#[test]
fn after_a_recovery_a_group_keeping_a_majority_replaces_the_data_replica_of_a_node_lost_for_good() {
    let network = InMemoryNetwork::new(0, Faults::default());
    // A recovery's ask for a promise may wait out a lease on a loaded machine.
    network.set_wait(Some(Duration::from_secs(60)));
    let dirs: Vec<_> = (0..5).map(|_| tempfile::tempdir().unwrap()).collect();
    let configs: Vec<Config> = (dirs.iter())
        .map(|d| node_config(d.path(), Duration::from_secs(30)))
        .collect();
    let mut nodes = cluster(&network, &configs);
    let catalog = same(&nodes);
    let voting: Vec<Uuid> = (nodes.iter().map(Node::id))
        .filter(|n| catalog.nodes[n].voter)
        .collect();
    assert_eq!(voting.len(), 3);
    // One voter drains, so holds no Data Replica, before the create.
    runtime()
        .block_on(nodes[0].coordinator.drain(voting[2], true))
        .unwrap();
    create(&nodes[0], &decl("replaced", 3, 3));
    let c = same(&nodes).collection(1, "replaced").unwrap().clone();
    let (identity, data) = (c.identity(0), c.shards[0].data_replicas.clone());
    for i in 0..20 {
        write(&nodes[i as usize % 5], "replaced", i);
    }
    // Lost: the drained voter and a voter holding a Data Replica; the third voter survives.
    let lost = match data.contains(&voting[1]) {
        true => voting[1],
        false => voting[0],
    };
    let survivor = *voting
        .iter()
        .find(|v| **v != lost && **v != voting[2])
        .unwrap();
    let free = nodes
        .iter()
        .map(Node::id)
        .find(|n| !data.contains(n) && *n != voting[2]);
    let free = free.unwrap();
    for gone in [voting[2], lost] {
        let gone_at = at(&nodes, gone);
        stop(kill(&network, &mut nodes, gone_at));
    }
    let s_at = at(&nodes, survivor);
    let start = Instant::now();
    loop {
        let lost = BTreeSet::from([voting[2], lost]);
        let recovered = runtime().block_on(nodes[s_at].coordinator.recover(lost, true));
        match recovered {
            Ok(r) if r.made => break,
            other => assert!(
                start.elapsed() < Duration::from_secs(120),
                "{:?}",
                other.map(|r| r.made)
            ),
        }
        std::thread::sleep(Duration::from_millis(200));
    }
    until(Duration::from_secs(60), "out of the cluster", || {
        let catalog = same(&nodes);
        !catalog.nodes.contains_key(&lost) && catalog.nodes.len() == 3
    });
    let c = replaced(&nodes, "replaced", lost);
    let now: BTreeSet<Uuid> = (data.iter().copied())
        .filter(|d| *d != lost)
        .chain([free])
        .collect();
    assert_eq!(c.shards[0].data_replicas, now);
    for i in 20..30 {
        write(&nodes[i as usize % 3], "replaced", i);
    }
    alike(&nodes, &now, identity, 30);
}

/// Write acknowledgement latency while a Search-only Replica is bootstrapped from a Shard
/// snapshot and the Replication WAL, against while it is cut off and takes nothing: sequential
/// writes through the Primary Replica's Node. A measurement, run on its own:
/// `cargo test --release -p thoth-server --test search_only -- --ignored --nocapture`.
#[test]
#[ignore]
fn write_acknowledgement_latency_during_a_search_only_replica_s_bootstrap() {
    let network = InMemoryNetwork::new(0, Faults::default());
    let dirs: Vec<_> = (0..4).map(|_| tempfile::tempdir().unwrap()).collect();
    let configs: Vec<Config> = (dirs.iter())
        .map(|d| {
            let mut config = node_config(d.path(), Duration::from_secs(30));
            config.server.replication_retention = Some((64, 64));
            config
        })
        .collect();
    let nodes = cluster(&network, &configs);
    create(&nodes[0], &decl("searched", 3, 4));
    let (_, identity, on, _) = search_only(&nodes, "searched");
    let cut = refusing(&network, on, |_| true);
    let body = "x".repeat(2 << 10);
    let put = |node: &Node, i: u64| {
        let doc = json!({ "fields": { "title": format!("searched copy {i} {body}"), "year": i } });
        let start = Instant::now();
        let (status, answer) = runtime().block_on(call(
            &node.api,
            "PUT",
            &path("searched", i),
            &doc.to_string(),
        ));
        assert_eq!(status, StatusCode::OK, "{answer}");
        start.elapsed()
    };
    let p = led(&nodes, identity);
    for i in 0..3000 {
        put(&nodes[p], i);
    }
    // Led by a Data Replica that purged, which sends it a Shard snapshot.
    let purged = |node: &Node| {
        let m = replica_on(node, identity)
            .raft()
            .metrics()
            .borrow_watched()
            .clone();
        m.purged.map_or(0, |l| l.index)
    };
    let q = (0..4).find(|q| *q != p && nodes[*q].id() != on).unwrap();
    until(Duration::from_secs(60), "a Data Replica purged", || {
        purged(&nodes[q]) > 1000
    });
    let to = nodes[q].id().as_u128();
    let replica = replica_on(&nodes[p], identity);
    assert_eq!(
        runtime().block_on(replica.hand_over(to, Duration::from_secs(10))),
        Ok(())
    );
    let summary = |mut took: Vec<Duration>| {
        took.sort();
        let at = |f: f64| took[((took.len() - 1) as f64 * f) as usize];
        format!(
            "n={} p50={:?} p99={:?} max={:?}",
            took.len(),
            at(0.5),
            at(0.99),
            at(1.0)
        )
    };
    let i = std::cell::Cell::new(3000);
    let next = || {
        i.set(i.get() + 1);
        put(&nodes[q], i.get())
    };
    let window = |n: usize| -> Vec<Duration> { (0..n).map(|_| next()).collect() };
    // The new Primary Replica warmed up first, then the window without a bootstrap.
    window(200);
    let baseline = window(300);
    restore(&network, on, cut);
    let s_at = at(&nodes, on);
    let started = Instant::now();
    let mut during = Vec::new();
    while !(running(&nodes[s_at], identity)
        .and_then(|r| r.shard())
        .is_some_and(|s| s.generation() >= 1)
        && caught_up(&nodes, &nodes[s_at], identity))
    {
        during.push(next());
        assert!(started.elapsed() < Duration::from_secs(300), "no bootstrap");
    }
    let bootstrap = started.elapsed();
    let after = window(300);
    println!(
        "write acknowledgement, Search-only Replica cut off: {}",
        summary(baseline)
    );
    println!(
        "write acknowledgement, during its bootstrap ({bootstrap:?}): {}",
        summary(during)
    );
    println!(
        "write acknowledgement, once it caught up: {}",
        summary(after)
    );
}

/// Whom a Shard snapshot goes to, under a load that would fill its Shard's share of the budget for
/// the Replication WALs before it is whole ([`sent_under_load`]).
#[derive(Clone, Copy, PartialEq)]
enum To {
    /// A Data Replica back from a stop.
    Back,
    /// A Data Replica added in place of one whose Node drains, no voter of its group yet.
    Added,
    SearchOnly,
    /// A Data Replica, little left of the allowance for its Node.
    Spent,
    /// A Data Replica back from a stop, by a transfer that the writes do not outrun: on time, its log
    /// with four times the room.
    Ample,
}

/// Four clients write 256 KiB documents all along, each pausing 250 ms after one, so that they fill
/// the share in no less than 5 s, which is decided on once a second; while a Shard snapshot of 60 is
/// sent to a Replica of their Shard, each chunk late by its size, by as much as makes the
/// transfer need it. To a Data Replica, the writes are slowed for it: it is whole while they go on,
/// and they are let go of then. To a Search-only Replica, or a Data Replica with too little left of
/// the allowance, they never are, though the transfer is given up, and another is whole once they
/// stop. Either way the log stays within the budget, but for 3 s of writes.
fn sent_under_load(to: To) {
    const DOCUMENT: u64 = 256 << 10;
    let budget = if to == To::Ample { 768 } else { 192 } * DOCUMENT;
    let network = InMemoryNetwork::new(0, Faults::default());
    let dirs: Vec<_> = (0..4).map(|_| tempfile::tempdir().unwrap()).collect();
    let config = |dir: &tempfile::TempDir| {
        let mut config = node_config(dir.path(), Duration::from_secs(30));
        config.server.replication_log_bytes = budget;
        config.server.replication_retention = Some((16, 16));
        config.server.snapshot_chunk_bytes = Some(DOCUMENT as usize);
        config.server.ingest_wait = Duration::from_millis(100);
        config.server.slowing = (to == To::Spent).then_some(Duration::from_secs(2));
        config
    };
    let configs: Vec<Config> = dirs.iter().map(config).collect();
    let mut nodes = cluster(&network, &configs);
    let replicas = if to == To::SearchOnly { 4 } else { 3 };
    create(&nodes[0], &decl("large", 3, replicas));
    let c = same(&nodes).collection(1, "large").unwrap().clone();
    let (identity, data) = (c.identity(0), c.shards[0].data_replicas.clone());
    let ids: Vec<Uuid> = nodes.iter().map(Node::id).collect();
    // Led by one whose Node stays.
    let p = led(&nodes, identity);
    let other = |n: &usize| data.contains(&ids[*n]) && *n != p;
    let target = match to {
        To::Back | To::Spent | To::Ample => (0..4).find(other).unwrap(),
        To::Added | To::SearchOnly => (0..4).find(|&n| !data.contains(&ids[n])).unwrap(),
    };
    let (api, replica) = (nodes[p].api.clone(), replica_on(&nodes[p], identity));
    let (next, going) = (AtomicU64::new(0), AtomicBool::new(true));
    let text = "x".repeat(DOCUMENT as usize);
    // Writes until `done`, and how many were acknowledged.
    let load = |done: &(dyn Fn(u64) -> bool + Sync)| {
        let acked = AtomicU64::new(0);
        std::thread::scope(|s| {
            for _ in 0..4 {
                s.spawn(|| {
                    while !done(acked.load(Ordering::SeqCst)) {
                        let i = next.fetch_add(1, Ordering::SeqCst);
                        let body = json!({ "fields": { "title": text, "year": i } }).to_string();
                        let to = path("large", i);
                        let put = call(&api, "PUT", &to, &body);
                        let (status, answer) = runtime().block_on(put);
                        match status {
                            StatusCode::OK => drop(acked.fetch_add(1, Ordering::SeqCst)),
                            StatusCode::TOO_MANY_REQUESTS => {}
                            _ => panic!("{status}: {answer}"),
                        }
                        std::thread::sleep(Duration::from_millis(250));
                    }
                });
            }
        });
    };
    if to != To::Added {
        until(Duration::from_secs(60), "its Replica runs", || {
            running(&nodes[target], identity).is_some()
        });
        stop(kill(&network, &mut nodes, target));
    }
    let since = Instant::now();
    load(&|acked| acked >= 60);
    let took = since.elapsed();
    // The files it sends, once its Engine is done with them.
    let files = || {
        let view = replica.shard().unwrap().search_view();
        let sums = view.manifest().file_sums().filter_map(|(_, sum)| sum);
        sums.map(|sum| sum.0).sum::<u64>()
    };
    let (mut sent, mut before) = (files(), 0);
    while sent != before {
        std::thread::sleep(Duration::from_secs(1));
        (before, sent) = (sent, files());
    }
    // More than the 168 its log may take, at the rate those 60 were written, for each of one's size:
    // past any doubt where it is to be given up.
    let outrun = match to {
        To::Back | To::Added => 1.2,
        To::SearchOnly | To::Spent => 1.6,
        To::Ample => 0.0,
    };
    let (slows, waited_for) = (outrun == 1.2, outrun < 1.6);
    let each = took.mul_f64(outrun * 168.0 / 60.0 / (sent / DOCUMENT).max(1) as f64);
    let on_time = if to == To::Added {
        let drains = (0..4).find(other).unwrap();
        let on_time = late_chunks(&network, ids[target], each, DOCUMENT);
        let drained = nodes[0].coordinator.drain(ids[drains], true);
        runtime().block_on(drained).unwrap();
        on_time
    } else {
        nodes.insert(target, up(&configs[target], &network));
        late_chunks(&network, ids[target], each, DOCUMENT)
    };
    let whole = || {
        let to = running(&nodes[target], identity);
        to.is_some_and(|r| r.shard().is_some_and(|s| s.generation() > 0))
    };
    let (mut slowed, mut tried, mut most) = (false, BTreeSet::new(), 0);
    let (mut logged, mut burst) = (Vec::new(), 0);
    let whole_meanwhile = std::thread::scope(|s| {
        s.spawn(|| load(&|_| !going.load(Ordering::SeqCst)));
        let since = Instant::now();
        let ended = loop {
            slowed |= replica.slowed().is_some();
            tried.extend(replica.sending().iter().map(|s| s.began));
            most = most.max(replica.log_bytes());
            // Each entry one document.
            let m = replica.raft().metrics().borrow_watched().last_log_index;
            let (now, written) = (Instant::now(), m.unwrap_or(0) * DOCUMENT);
            logged.retain(|(at, _)| now - *at < Duration::from_secs(3));
            logged.push((now, written));
            burst = burst.max(written - logged[0].1);
            // One given up is enough where none is waited for.
            if whole() || (!waited_for && tried.len() > 1) {
                break whole();
            }
            if since.elapsed() > Duration::from_secs(120) {
                break false;
            }
            std::thread::sleep(Duration::from_millis(20));
        };
        // Stopped first, or a failure here waits for them for ever.
        if !ended {
            going.store(false, Ordering::SeqCst);
        } else {
            let lifted = Instant::now();
            while replica.slowed().is_some() && lifted.elapsed() < Duration::from_secs(20) {
                std::thread::sleep(Duration::from_millis(20));
            }
            going.store(false, Ordering::SeqCst);
        }
        ended
    });
    println!(
        "each {} KiB late by {each:?}; {} transfers, {} documents held, {} written in 3 s",
        DOCUMENT >> 10,
        tried.len(),
        most / DOCUMENT,
        burst / DOCUMENT
    );
    // And a segment, a quarter of it.
    assert!(most <= budget / 4 * 5 + burst, "{most} bytes held");
    assert_eq!(slowed, slows, "{} transfers", tried.len());
    assert!(whole_meanwhile || !waited_for, "{} transfers", tried.len());
    assert!(replica.slowed().is_none(), "slowed still");
    restore(&network, ids[target], on_time);
    until(
        Duration::from_secs(180),
        "whole once the writes stop",
        whole,
    );
}

/// Node `to` takes each chunk of a Shard snapshot later by `each` for every `bytes` of it, as a chunk
/// holds whole records, of up to 1 MiB; returns the handler it served with before, to serve with again
/// ([`restore`]).
fn late_chunks(network: &InMemoryNetwork, to: Uuid, each: Duration, bytes: u64) -> Handler {
    let saved = Arc::new(Mutex::new(None));
    let keep = Arc::clone(&saved);
    network.wrap(&to.to_string(), move |handler| {
        *keep.lock().unwrap() = Some(Arc::clone(&handler));
        Arc::new(move |request: Vec<u8>| {
            let late = group_message(&request).as_deref() == Some("SnapshotChunk");
            let handler = Arc::clone(&handler);
            Box::pin(async move {
                if late {
                    let late = each.mul_f64(request.len() as f64 / bytes as f64);
                    tokio::time::sleep(late).await;
                }
                handler(request).await
            })
        })
    });
    let saved = saved.lock().unwrap().take();
    saved.expect("the Node serves")
}

/// RS5, thoth-ng-5eyq.26.4: fails with no write slowed: each transfer is given up, and none is whole
/// while they go on.
#[test]
fn writes_are_slowed_for_a_shard_snapshot_to_a_data_replica_back_from_a_stop() {
    sent_under_load(To::Back);
}

/// RS5, thoth-ng-5eyq.26.4: told from a Search-only Replica by its id, its Node's, as it is no voter
/// yet. Fails with that decided by the group's Membership.
#[test]
fn writes_are_slowed_for_a_shard_snapshot_to_a_data_replica_being_added() {
    sent_under_load(To::Added);
}

/// RS5, thoth-ng-5eyq.26.4 (the owner's decision of 2026-12-31). Fails with its transfer taken for a
/// Data Replica's.
#[test]
fn writes_are_never_slowed_for_a_shard_snapshot_to_a_search_only_replica() {
    sent_under_load(To::SearchOnly);
}

/// RS5, thoth-ng-5eyq.26.4: 2 s are left, where the transfer needs more. Fails with the allowance
/// not asked.
#[test]
fn writes_are_not_slowed_for_a_node_with_too_little_left_of_its_allowance() {
    sent_under_load(To::Spent);
}

/// RS5, thoth-ng-5eyq.26.4: nor is the allowance spent, as no write waits. Fails with them held as
/// soon as the transfer fits.
#[test]
fn writes_are_not_slowed_for_a_shard_snapshot_to_a_data_replica_that_they_do_not_outrun() {
    sent_under_load(To::Ample);
}

//! Search-only Replicas (thoth-ng-5eyq.10; replication design sections 2, 7 and 9): a create
//! of `search_replicas` above `data_replicas` places as many Search-only Replicas more per Shard,
//! each on a Node of its own, under a Replica incarnation the Catalog gives it. Its group's
//! Primary Replica adds them, one after another, beside the Data Replicas, which alone vote and
//! make the quorum; one whose state is lost is rebuilt under a new incarnation from a Shard
//! snapshot and the Replication WAL; one whose Node drains is taken out of the group, then out
//! of the Catalog, and its Node reclaims its state only once its group's committed Membership no
//! longer holds it. Nodes in one process, on one in-memory network, each over its own data
//! directory. Serving searches from a Search-only Replica is thoth-ng-5eyq.11's: none is routed
//! to one here.
mod common;

use axum::http::StatusCode;
use axum::Router;
use common::*;
use openraft::async_runtime::WatchReceiver;
use serde_json::{json, Value};
use std::collections::BTreeSet;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};
use thoth_engine::fs::{Fs, RealFs};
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
    let fs: Arc<dyn Fs> = Arc::new(RealFs);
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
    json!({
        "name": name,
        "shards": 1,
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

/// Shard `identity`'s Replica on `node` applied all its Primary Replica among `nodes` applied.
fn caught_up(nodes: &[Node], node: &Node, identity: ShardIdentity) -> bool {
    let applied = |r: Arc<thoth_replication::group::Replica>| {
        r.raft()
            .metrics()
            .borrow_watched()
            .last_applied
            .map(|l| l.index)
    };
    let primary = applied(replica_on(&nodes[led(nodes, identity)], identity));
    running(node, identity).is_some_and(|r| applied(r) >= primary)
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

/// Every search through each of `nodes` answers all `n` writes, from the Data Replicas.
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
    let saved = Arc::new(Mutex::new(None));
    let keep = Arc::clone(&saved);
    let refused = Arc::new(refused);
    network.wrap(&node.to_string(), move |handler: Handler| {
        *keep.lock().unwrap() = Some(Arc::clone(&handler));
        Arc::new(move |request: Vec<u8>| -> Answer {
            if group_message(&request).is_some_and(|m| refused(&m)) {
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
/// them. Every search through every Node finds every write, none of it routed to it.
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
    let s_at = at(&nodes, on);
    until(
        Duration::from_secs(60),
        "the Search-only Replica caught up",
        || caught_up(&nodes, &nodes[s_at], identity),
    );
    let (data_replicas, others) = membership(&nodes, identity);
    assert_eq!(
        (data_replicas, others),
        (s.data_replicas.clone(), BTreeSet::from([replica]))
    );
    let data = at(&nodes, *s.data_replicas.first().unwrap());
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
/// pressure. Were it a Data Replica, two of four would make no quorum.
#[test]
fn a_search_only_replica_stalled_or_down_delays_no_acknowledgement_fails_no_get_and_throttles_no_ingest(
) {
    let network = InMemoryNetwork::new(0, Faults::default());
    let dirs: Vec<_> = (0..4).map(|_| tempfile::tempdir().unwrap()).collect();
    let configs: Vec<Config> = (dirs.iter())
        .map(|d| node_config(d.path(), Duration::from_secs(10)))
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
    assert!(slowest < Duration::from_secs(5), "{slowest:?}");
    // Down.
    let s_at = at(&nodes, on);
    stop(kill(&network, &mut nodes, s_at));
    let slowest = acknowledged(&nodes, 200);
    assert!(slowest < Duration::from_secs(5), "{slowest:?}");
    stop(down);
}

/// Two of the three Data Replicas down, the Search-only Replica up: no write is acknowledged,
/// through the Data Replica left or the Search-only Replica's Node. One back, writes resume.
#[test]
fn with_two_data_replicas_down_and_the_search_only_replica_up_writes_stop() {
    let network = InMemoryNetwork::new(0, Faults::default());
    let dirs: Vec<_> = (0..4).map(|_| tempfile::tempdir().unwrap()).collect();
    let configs: Vec<Config> = (dirs.iter())
        .map(|d| node_config(d.path(), Duration::from_secs(4)))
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
    let data: Vec<Uuid> = c.shards[0].data_replicas.iter().copied().collect();
    let mut down = Vec::new();
    for id in &data[..2] {
        let n = at(&nodes, *id);
        down.push((n, kill(&network, &mut nodes, n)));
    }
    runtime().block_on(async {
        for i in 100..106 {
            let (status, answer) = put(&nodes[i as usize % 2], "searched", i).await;
            assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE, "pk-{i}: {answer}");
        }
    });
    // One back: its Data Replica and the one left make the quorum again.
    let (_, back) = down.remove(0);
    let k = (dirs.iter())
        .position(|d| configs_dir_of(&back) == d.path())
        .unwrap();
    stop(back);
    nodes.push(up(&configs[k], &network));
    write(&nodes[0], "searched", 200);
    for (_, node) in down {
        stop(node);
    }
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

/// A Search-only Replica cut off from its group, its Node drained: its Primary Replica takes it
/// out of its group's Membership, then the Catalog stops placing it, and the Node may leave. Its
/// Node, which no Primary Replica confirms the committed Membership to meanwhile, stops its
/// Replica, which no message reaches any more, and keeps its state; it reconciles all the same,
/// a create placed on it returning. Once a Primary Replica confirms it, its state is reclaimed.
/// The Data Replicas and the quorum stay as they are.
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
    let unconfirmed: Vec<(Uuid, Handler)> = (data.iter())
        .map(|d| (*d, refusing(&network, *d, |m| m == "Membership")))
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
    // Its Node reconciles meanwhile: a create placed on it returns.
    runtime()
        .block_on(nodes[0].coordinator.drain(on, false))
        .unwrap();
    until(
        Duration::from_secs(60),
        "every Node reads it active",
        || {
            let catalog = same(&nodes);
            catalog.nodes[&on].state == thoth_server::catalog::NodeState::Active
        },
    );
    create_within(&nodes[s_at], &decl("other", 3, 4), Duration::from_secs(60));
    assert!(
        shard.exists() && record.exists(),
        "its state is kept until confirmed"
    );
    assert_eq!(
        membership(&nodes, identity),
        (data.clone(), BTreeSet::new())
    );
    // Confirmed: reclaimed.
    for (d, handler) in unconfirmed {
        restore(&network, d, handler);
    }
    until(Duration::from_secs(60), "its state reclaimed", || {
        !shard.exists() && !record.exists()
    });
    assert!(running(&nodes[s_at], identity).is_none());
    assert_eq!(membership(&nodes, identity), (data, BTreeSet::new()));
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

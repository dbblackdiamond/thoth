//! Writes and gets across Nodes (clustering design sections 6.1 and 6.4): Nodes in one process,
//! on one in-memory network, each over its own data directory. A write, a batch or a get sent to
//! any Node goes, Shard by Shard, to the Node holding the Shard's Primary Replica, under the
//! Primary term its Catalog gives; a Node that does not hold the Replica at that Primary term
//! refuses, and a Node not reached answers 503 for its Shards.
mod common;

use axum::http::StatusCode;
use axum::Router;
use common::*;
use serde_json::{json, Value};
use std::collections::{BTreeMap, BTreeSet};
use std::path::Path;
use std::sync::Arc;
use std::time::{Duration, Instant};
use thoth_engine::fs::{FaultFs, Fs, RealFs};
use thoth_engine::log::ShardIdentity;
use thoth_engine::vector::kmeans::Rng;
use thoth_server::catalog::Catalog;
use thoth_server::coordinator::{ApiError, Coordinator};
use thoth_server::shard_service::ShardClient;
use thoth_server::transport::{Faults, InMemoryNetwork};
use uuid::Uuid;

const CLUSTER_KEY: &str = "cluster-key-for-tests";

/// A Node: its Coordinator and its API port.
struct Node {
    coordinator: Arc<Coordinator>,
    api: Router,
}

/// A Node over `dir` on `network`, its files through `fs`, with `deadline` as its request
/// deadline.
fn node(fs: Arc<dyn Fs>, dir: &Path, network: &Arc<InMemoryNetwork>, deadline: Duration) -> Node {
    let mut config = config(dir);
    config.server.request_deadline = deadline;
    config.server.cluster_key_file = dir.join("cluster.key");
    std::fs::write(&config.server.cluster_key_file, CLUSTER_KEY).unwrap();
    let coordinator = Coordinator::open_on(fs, &config, Arc::clone(network)).unwrap();
    Node {
        api: thoth_server::http::router(Arc::clone(&coordinator)),
        coordinator,
    }
}

/// `n` Nodes on `network`, the first the Leader and the others joined to it, once each holds
/// the same Catalog.
fn cluster(
    network: &Arc<InMemoryNetwork>,
    dirs: &[tempfile::TempDir],
    deadline: Duration,
) -> Vec<Node> {
    let up = |d: &tempfile::TempDir| node(Arc::new(RealFs), d.path(), network, deadline);
    let nodes: Vec<Node> = dirs.iter().map(up).collect();
    let address = nodes[0].coordinator.node_id().to_string();
    for node in &nodes[1..] {
        runtime()
            .block_on(node.coordinator.join(address.clone()))
            .unwrap();
    }
    same(&nodes);
    nodes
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

/// Sends the create `body` to `node` until it answers 201, as a client does after a 503 or 504.
fn created(node: &Node, body: &str) -> Value {
    let start = Instant::now();
    loop {
        let (status, answer) = runtime().block_on(call(&node.api, "POST", COLLECTIONS, body));
        if status == StatusCode::CREATED {
            return answer;
        }
        assert!(start.elapsed() < Duration::from_secs(120), "{answer}");
    }
}

fn documents() -> String {
    format!("{COLLECTIONS}/articles/documents")
}

fn batch(documents: impl IntoIterator<Item = u64>) -> Value {
    json!({ "documents": documents.into_iter().map(batch_article).collect::<Vec<_>>() })
}

/// The Collection `name` of `catalog`, and the position of the Shard Node `node` holds.
fn placed_on(
    catalog: &Catalog,
    name: &str,
    node: Uuid,
) -> (thoth_server::catalog::Collection, usize) {
    let c = catalog.collection(1, name).unwrap().clone();
    let at = (c.shards.iter())
        .position(|s| s.primary_replica == Some(node))
        .unwrap();
    (c, at)
}

/// The first `doc-{i}` whose key Shard `at` of `c` owns.
fn key_on(c: &thoth_server::catalog::Collection, at: usize) -> u64 {
    (0..)
        .find(|i| c.shard_of(format!("doc-{i}").as_bytes()) == at)
        .unwrap()
}

#[test]
fn a_batch_on_any_node_lands_each_part_on_its_shards_node_and_any_node_gets_it() {
    let network = InMemoryNetwork::new(0, Faults::default());
    let dirs: Vec<_> = (0..3).map(|_| tempfile::tempdir().unwrap()).collect();
    let nodes = cluster(&network, &dirs, Duration::from_secs(30));
    created(&nodes[1], &articles(3).to_string());
    let catalog = same(&nodes);
    // Each Node holds one Shard, so each batch has parts on this Node and on the others.
    let c = catalog.collection(1, "articles").unwrap();
    let holders: BTreeSet<_> = c.shards.iter().map(|s| s.primary_replica).collect();
    assert_eq!(holders.len(), 3);
    runtime().block_on(async {
        for (n, node) in nodes.iter().enumerate() {
            let range = (n as u64 * 30)..(n as u64 + 1) * 30;
            let (status, written) = call(
                &node.api,
                "POST",
                &documents(),
                &batch(range.clone()).to_string(),
            )
            .await;
            assert_eq!(status, StatusCode::OK, "{written}");
            // Each Shard's outcome, in Shard order: its Batch, whichever Node holds it.
            let shards = written["shards"].as_array().unwrap();
            assert_eq!(shards.len(), 3, "{written}");
            let mut total = 0;
            for (i, part) in shards.iter().enumerate() {
                assert_eq!(part["shard"], i + 1);
                let documents = part["documents"].as_u64().unwrap();
                let first = part["first_seq"].as_u64().unwrap();
                assert_eq!(part["last_seq"], first + documents + 1, "{part}");
                total += documents;
            }
            assert_eq!(total, 30);
            // Each document is read through every Node, at its Shard and Seq.
            for i in range {
                for other in &nodes {
                    let path = document(&format!("doc-{i}"));
                    let (status, got) = call(&other.api, "GET", &path, "").await;
                    assert_eq!(status, StatusCode::OK, "{got}");
                    assert_eq!(got["fields"], article(i)["fields"]);
                    let at = c.shard_of(format!("doc-{i}").as_bytes());
                    assert_eq!(got["shard"], at + 1);
                    let part = &shards[at];
                    let seq = got["seq"].as_u64().unwrap();
                    assert!(seq > part["first_seq"].as_u64().unwrap(), "{got}");
                    assert!(seq < part["last_seq"].as_u64().unwrap(), "{got}");
                }
            }
        }
        // A put through one Node is the Revision a get through another returns at once.
        for (from, to) in [(0, 1), (1, 2), (2, 0)] {
            let path = document("doc-0");
            let changed = article(1000 + from as u64).to_string();
            let (status, put) = call(&nodes[from].api, "PUT", &path, &changed).await;
            assert_eq!(status, StatusCode::OK, "{put}");
            let (status, got) = call(&nodes[to].api, "GET", &path, "").await;
            assert_eq!(status, StatusCode::OK, "{got}");
            assert_eq!(got["fields"], article(1000 + from as u64)["fields"]);
            assert_eq!((&got["shard"], &got["seq"]), (&put["shard"], &put["seq"]));
        }
    });
}

#[test]
fn a_write_retried_through_another_node_is_deduplicated_by_its_op_id() {
    let network = InMemoryNetwork::new(0, Faults::default());
    let dirs: Vec<_> = (0..3).map(|_| tempfile::tempdir().unwrap()).collect();
    let nodes = cluster(&network, &dirs, Duration::from_secs(30));
    created(&nodes[0], &articles(3).to_string());
    let ingested = |n: usize| nodes[n].coordinator.stats().documents_ingested;
    runtime().block_on(async {
        // A put, then the same through each other Node: the first acknowledgement each time.
        let (path, body) = (document("doc-1"), article(1).to_string());
        let put = |n: usize| call_with(&nodes[n].api, "PUT", &path, &[("Op-Id", "put-1")], &body);
        let (status, first) = put(0).await;
        assert_eq!(status, StatusCode::OK, "{first}");
        for n in [1, 2] {
            assert_eq!(put(n).await, (StatusCode::OK, first.clone()));
        }
        // A batch, then the same through another Node.
        let body = batch(10..40).to_string();
        let path = documents();
        let post = |n: usize| call_with(&nodes[n].api, "POST", &path, &[("Op-Id", "b-1")], &body);
        let (status, first) = post(1).await;
        assert_eq!(status, StatusCode::OK, "{first}");
        assert_eq!(post(2).await, (StatusCode::OK, first));
        // Nothing appended again: a new batch's parts follow the first's.
        let (status, _) = call(&nodes[0].api, "GET", &document("doc-10"), "").await;
        assert_eq!(status, StatusCode::OK);
    });
    // Each Node counts what it appended: the retries appended nothing.
    assert_eq!([ingested(0), ingested(1), ingested(2)], [1, 30, 0]);
}

#[test]
fn an_unreachable_node_answers_503_for_its_shards_part_of_a_batch_and_for_a_get() {
    let network = InMemoryNetwork::new(0, Faults::default());
    let dirs: Vec<_> = (0..3).map(|_| tempfile::tempdir().unwrap()).collect();
    let nodes = cluster(&network, &dirs, Duration::from_secs(30));
    created(&nodes[0], &articles(3).to_string());
    let catalog = same(&nodes);
    // Node 0 coordinates; it no longer reaches Node 1, which holds Shard `cut`.
    let ids: Vec<Uuid> = nodes.iter().map(|n| n.coordinator.node_id()).collect();
    let (c, cut) = placed_on(&catalog, "articles", ids[1]);
    network.partition(&ids[0].to_string(), &ids[1].to_string());
    let (on_cut, elsewhere) = (key_on(&c, cut), key_on(&c, (cut + 1) % 3));
    runtime().block_on(async {
        let body = batch(0..30).to_string();
        let path = documents();
        let post = |n: usize| call_with(&nodes[n].api, "POST", &path, &[("Op-Id", "b-1")], &body);
        let (status, failed) = post(0).await;
        assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE, "{failed}");
        assert_eq!(failed["error"]["code"], "shard_unavailable", "{failed}");
        for part in failed["shards"].as_array().unwrap() {
            let unreached = part["shard"] == cut + 1;
            let code = &part["error"]["code"];
            assert_eq!(code == "shard_unavailable", unreached, "{part}");
            assert_eq!(part["first_seq"].is_u64(), !unreached, "{part}");
        }
        // A get of a key on that Shard answers 503; on another Shard, 200.
        let paths = [on_cut, elsewhere].map(|i| document(&format!("doc-{i}")));
        let get = |n: usize, i: usize| call(&nodes[n].api, "GET", &paths[i], "");
        let (status, got) = get(0, 0).await;
        assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE, "{got}");
        assert_eq!(got["error"]["code"], "shard_unavailable");
        assert_eq!(get(0, 1).await.0, StatusCode::OK);
        // The batch again through a Node that reaches every Shard: the part that failed is
        // appended, the others' first outcomes returned.
        let (status, retried) = post(2).await;
        assert_eq!(status, StatusCode::OK, "{retried}");
        for (before, after) in
            (failed["shards"].as_array().unwrap().iter()).zip(retried["shards"].as_array().unwrap())
        {
            if before["first_seq"].is_u64() {
                assert_eq!(before, after);
            }
        }
        network.heal();
        assert_eq!(get(0, 0).await.0, StatusCode::OK);
    });
}

#[test]
fn a_node_that_lacks_a_shard_refuses_naming_its_catalog_version_and_a_second_refusal_is_503() {
    let network = InMemoryNetwork::new(0, Faults::default());
    let dirs: Vec<_> = (0..3).map(|_| tempfile::tempdir().unwrap()).collect();
    let nodes = cluster(&network, &dirs, Duration::from_secs(4));
    let ids: Vec<Uuid> = nodes.iter().map(|n| n.coordinator.node_id()).collect();
    // Node 2 no longer hears the Leader, Node 0: a create through Node 1 commits without it,
    // and answers 503, or 504 on a loaded machine, once it has waited for Node 2 to open its
    // Replica.
    network.partition(&ids[0].to_string(), &ids[2].to_string());
    let articles = articles(3).to_string();
    let (status, body) = runtime().block_on(call(&nodes[1].api, "POST", COLLECTIONS, &articles));
    let late = [StatusCode::SERVICE_UNAVAILABLE, StatusCode::GATEWAY_TIMEOUT];
    assert!(late.contains(&status), "{body}");
    let start = Instant::now();
    while nodes[1]
        .coordinator
        .catalog()
        .collection(1, "articles")
        .is_none()
    {
        assert!(
            start.elapsed() < Duration::from_secs(120),
            "the create is committed"
        );
        std::thread::sleep(Duration::from_millis(10));
    }
    let catalog = nodes[1].coordinator.catalog();
    let lagging = nodes[2].coordinator.catalog();
    assert!(lagging.collection(1, "articles").is_none());
    let (c, at) = placed_on(&catalog, "articles", ids[2]);
    let i = key_on(&c, at);
    runtime().block_on(async {
        // Asked directly, Node 2 refuses, naming its Catalog version.
        let key = Some(blake3::hash(CLUSTER_KEY.as_bytes()));
        let client = ShardClient::new(network.keyed(key).transport("test"), &ids[2].to_string());
        let shard: ShardIdentity = c.identity(at);
        let refused = client.get(shard, 0, format!("doc-{i}").into_bytes()).await;
        assert_eq!(refused, Err(ApiError::Misrouted(lagging.version)));
        // Through Node 1, whose Catalog is past that version: routed again to Node 2, which
        // refuses again, and the write answers 503.
        let path = document(&format!("doc-{i}"));
        let (status, put) = call(&nodes[1].api, "PUT", &path, &article(i).to_string()).await;
        assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE, "{put}");
        assert_eq!(put["error"]["code"], "shard_unavailable");
        // Once Node 2 holds the change and its Replica, the write lands there.
        network.heal();
        let start = Instant::now();
        loop {
            let (status, put) = call(&nodes[1].api, "PUT", &path, &article(i).to_string()).await;
            if status == StatusCode::OK {
                break;
            }
            assert!(start.elapsed() < Duration::from_secs(120), "{put}");
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        let (status, got) = call(&nodes[0].api, "GET", &path, "").await;
        assert_eq!(status, StatusCode::OK, "{got}");
    });
}

/// The simulation's seeds. A run is drawn from its seed but does not replay exactly: the Nodes'
/// threads (Raft's, each Shard's writer and workers) interleave as the machine schedules them.
const SEEDS: [u64; 3] = [11, 12, 13];
const STEPS: u64 = 150;
const KEYS: u64 = 16;

/// What a key may read: the value of its last acknowledged write, `None` before one, or that of
/// any write after it that had no answer, which may or may not have been applied.
#[derive(Default)]
struct Model(BTreeMap<u64, (Option<u64>, Vec<u64>)>);

impl Model {
    fn acknowledged(&mut self, key: u64, value: u64) {
        self.0.insert(key, (Some(value), Vec::new()));
    }

    fn unanswered(&mut self, key: u64, value: u64) {
        self.0.entry(key).or_default().1.push(value);
    }

    /// Whether a get of `key` may answer `read` (`None`: not found).
    fn may_read(&self, key: u64, read: Option<u64>) -> bool {
        let (acknowledged, unanswered) = self.0.get(&key).cloned().unwrap_or_default();
        read == acknowledged || read.is_some_and(|r| unanswered.contains(&r))
    }
}

/// The value of a get's answer, `None` for not found; `Err` for an answer that says nothing.
fn read(status: StatusCode, body: &Value) -> Result<Option<u64>, ()> {
    match status {
        StatusCode::OK => Ok(Some(body["fields"]["year"].as_u64().unwrap())),
        StatusCode::NOT_FOUND => Ok(None),
        _ => Err(()),
    }
}

/// Three Nodes, a Collection with a Shard on each; writes and gets of a few keys through random
/// Nodes, among partitions, lost and delayed messages, Node restarts and power cuts, all drawn
/// from `seed`. Every get must read what [`Model`] allows; at the end, with every Node up and
/// reached, every key reads through every Node.
fn simulate(seed: u64) {
    let mut rng = Rng::new(seed);
    let network = InMemoryNetwork::new(seed, Faults::default());
    let dirs: Vec<_> = (0..3).map(|_| tempfile::tempdir().unwrap()).collect();
    let deadline = Duration::from_secs(5);
    let mut faults: Vec<Arc<FaultFs>> = (0..3)
        .map(|_| Arc::new(FaultFs::new(unsynced_fs())))
        .collect();
    let up = |at: usize, fs: &Arc<FaultFs>| node(fs.clone(), dirs[at].path(), &network, deadline);
    let mut nodes: Vec<Node> = (0..3).map(|at| up(at, &faults[at])).collect();
    let address = nodes[0].coordinator.node_id().to_string();
    for node in &nodes[1..] {
        runtime()
            .block_on(node.coordinator.join(address.clone()))
            .unwrap();
    }
    same(&nodes);
    created(
        &nodes[0],
        &json!({ "name": "articles", "shards": 3, "fields": { "year": {} } }).to_string(),
    );
    let ids: Vec<String> = nodes
        .iter()
        .map(|n| n.coordinator.node_id().to_string())
        .collect();
    let lossy = Faults {
        drop: 0.05,
        max_delay: Duration::from_millis(2),
    };
    network.set_faults(lossy);
    let (mut model, mut written, mut restarts) = (Model::default(), 0, 0);
    let rt = runtime();
    for step in 0..STEPS {
        let what = format!("seed {seed}, step {step}");
        match rng.below(100) {
            // A write through a random Node, and on no answer once more through another.
            0..=59 => {
                let key = rng.below(KEYS);
                written += 1;
                let (path, op_id) = (document(&format!("k{key}")), format!("w{written}"));
                let body = json!({ "fields": { "year": written } }).to_string();
                let op_id = [("Op-Id", op_id.as_str())];
                let mut tries = vec![rng.below(3) as usize];
                if rng.below(2) == 0 {
                    tries.push((tries[0] + 1 + rng.below(2) as usize) % 3);
                }
                let acknowledged = tries.into_iter().any(|n| {
                    let put = call_with(&nodes[n].api, "PUT", &path, &op_id, &body);
                    rt.block_on(put).0 == StatusCode::OK
                });
                match acknowledged {
                    true => model.acknowledged(key, written),
                    false => model.unanswered(key, written),
                }
            }
            // A get through a random Node.
            60..=79 => {
                let (key, n) = (rng.below(KEYS), rng.below(3) as usize);
                let (status, got) = rt.block_on(call(
                    &nodes[n].api,
                    "GET",
                    &document(&format!("k{key}")),
                    "",
                ));
                if let Ok(value) = read(status, &got) {
                    assert!(model.may_read(key, value), "{what}: k{key} read {value:?}");
                }
            }
            80..=89 => {
                let (a, b) = (rng.below(3) as usize, rng.below(3) as usize);
                network.partition(&ids[a], &ids[b]);
            }
            90..=95 => network.heal(),
            // A Node stops, the first time cleanly and the second by a power cut, and starts
            // again, every message delivered meanwhile: a Node that starts waits for the
            // cluster's Leader.
            _ if restarts < 2 => {
                restarts += 1;
                let n = rng.below(3) as usize;
                network.heal();
                network.set_faults(Faults::default());
                if restarts == 2 {
                    let durable = faults[n].recover();
                    faults[n] = Arc::new(FaultFs::new(durable));
                }
                stop(nodes.remove(n));
                nodes.insert(n, up(n, &faults[n]));
                same(&nodes);
                network.set_faults(lossy);
            }
            _ => {}
        }
    }
    // Every Node up and reached: each key reads what the model allows through every Node, once
    // the Nodes have opened their Replicas again.
    network.heal();
    network.set_faults(Faults::default());
    for key in 0..KEYS {
        for (n, node) in nodes.iter().enumerate() {
            let start = Instant::now();
            let value = loop {
                let (status, got) =
                    rt.block_on(call(&node.api, "GET", &document(&format!("k{key}")), ""));
                match read(status, &got) {
                    Ok(value) => break value,
                    Err(()) => assert!(
                        start.elapsed() < Duration::from_secs(120),
                        "seed {seed}: {got}"
                    ),
                }
                std::thread::sleep(Duration::from_millis(50));
            };
            assert!(
                model.may_read(key, value),
                "seed {seed}: k{key} through Node {n} read {value:?}"
            );
        }
    }
    // The run did write: most keys hold an acknowledged write.
    let held = model
        .0
        .values()
        .filter(|(acknowledged, _)| acknowledged.is_some());
    assert!(held.count() >= KEYS as usize / 2, "seed {seed}");
}

#[test]
fn no_acknowledged_write_is_lost_under_partitions_lost_messages_restarts_and_power_cuts() {
    for seed in SEEDS {
        simulate(seed);
    }
}

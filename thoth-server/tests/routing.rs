//! Writes, gets, Delete jobs and searches across Nodes (clustering design sections 6.1, 6.2 and
//! 6.4): Nodes in one process, on one in-memory network, each over its own data directory. A
//! write, a batch, a get or a Delete job's op sent to any Node goes, Shard by Shard, to the Node
//! holding the Shard's Primary Replica, under the Primary term its Catalog gives; a Node that
//! does not hold the Replica at that Primary term refuses, and a Node not reached answers 503 for
//! its Shards. A search sends each other Node holding its Shards one call per round, the vector
//! clause's rerank and the rescore each one of them, and fails whole, 503, on a Node not reached
//! (unless it asks for partial results, answered from the other Shards and labelled), and 429 on
//! one whose search cap is full.
mod common;

use axum::http::StatusCode;
use axum::Router;
use common::*;
use serde_json::{json, Value};
use std::collections::{BTreeMap, BTreeSet};
use std::future::Future;
use std::path::Path;
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::task::Poll;
use std::time::{Duration, Instant};
use thoth_engine::fs::{FaultFs, Fs, RealFs};
use thoth_engine::log::ShardIdentity;
use thoth_engine::manifest::DeleteJobState;
use thoth_engine::vector::kmeans::Rng;
use thoth_format::DocKey;
use thoth_server::catalog::Catalog;
use thoth_server::config::Config;
use thoth_server::coordinator::{ApiError, Coordinator};
use thoth_server::shard_ops::Clauses;
use thoth_server::shard_service::{ShardClient, ShardRequest, ShardResponse};
use thoth_server::transport::{Faults, Handler, InMemoryNetwork};
use tokio::sync::{watch, Barrier};
use uuid::Uuid;

const CLUSTER_KEY: &str = "cluster-key-for-tests";

/// A Node: its Coordinator and its API port.
struct Node {
    coordinator: Arc<Coordinator>,
    api: Router,
}

/// A Node over `dir` on `network`, its files through `fs`, with `deadline` as its request
/// deadline, its configuration changed by `tune`.
fn tuned(
    fs: Arc<dyn Fs>,
    dir: &Path,
    network: &Arc<InMemoryNetwork>,
    deadline: Duration,
    tune: fn(&mut Config),
) -> Node {
    let mut config = config(dir);
    config.server.request_deadline = deadline;
    tune(&mut config);
    config.server.cluster_key_file = dir.join("cluster.key");
    std::fs::write(&config.server.cluster_key_file, CLUSTER_KEY).unwrap();
    let coordinator = Coordinator::open_on(fs, &config, Arc::clone(network)).unwrap();
    Node {
        api: thoth_server::http::router(Arc::clone(&coordinator)),
        coordinator,
    }
}

/// Packs seal, and Segments are built from them, within a moment: a search soon finds a write.
fn searchable(config: &mut Config) {
    config.engine.log.seal_age = Duration::from_millis(100);
    config.engine.log.maintenance_interval = Duration::from_millis(50);
}

/// [`searchable`], and a Codebook of four lists, trained once the Shards hold 16 vectors.
fn coded(config: &mut Config) {
    searchable(config);
    let v = &mut config.engine.vector;
    (v.ivf_list_count, v.max_ivf_lists, v.nprobe) = (4, 4, 4);
    v.training_sample_vectors = 16;
}

/// `n` Nodes on `network`, the first the Leader and the others joined to it, once each holds
/// the same Catalog.
fn cluster(
    network: &Arc<InMemoryNetwork>,
    dirs: &[tempfile::TempDir],
    deadline: Duration,
) -> Vec<Node> {
    tuned_cluster(network, dirs, deadline, |_| {})
}

/// [`cluster`], each Node's configuration changed by `tune`.
fn tuned_cluster(
    network: &Arc<InMemoryNetwork>,
    dirs: &[tempfile::TempDir],
    deadline: Duration,
    tune: fn(&mut Config),
) -> Vec<Node> {
    let up = |d: &tempfile::TempDir| tuned(Arc::new(RealFs), d.path(), network, deadline, tune);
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

/// [`articles`] with the multi-vector field `tokens`, which [`tokened`] documents fill.
fn tokened_articles(shards: u32) -> Value {
    let mut decl = articles(shards);
    decl["fields"]["tokens"] =
        json!({ "multi_vector": { "dims": 2, "metric": "inner_product", "max_vectors": 2 } });
    decl
}

/// [`batch`], each document with two rows of `tokens`, a rescore's MaxSim different for each.
fn tokened(documents: impl IntoIterator<Item = u64>) -> Value {
    let mut batch = batch(documents);
    for document in batch["documents"].as_array_mut().unwrap() {
        let i = document["fields"]["year"].as_f64().unwrap() - 2000.0;
        document["vectors"]["tokens"] = json!([[1.0, i / 8.0], [i % 3.0, 1.0]]);
    }
    batch
}

/// The rescore of `tokens` over the fused window of `window`.
fn rescore(window: usize) -> Value {
    json!({ "field": "tokens", "query_vectors": [[1.0, 0.5]], "window": window })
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
        // A search's round too: Node 2 holds no in-sync Replica of the Shard in its Catalog.
        let refused = client
            .fetch(vec![(shard, Vec::new())], vec![0], false)
            .await;
        assert_eq!(refused, Err(ApiError::Misrouted(lagging.version)));
        // Through Node 1, whose Catalog is past that version: routed again to Node 2, which
        // refuses again, and the write and the search answer 503.
        let path = document(&format!("doc-{i}"));
        let (status, put) = call(&nodes[1].api, "PUT", &path, &article(i).to_string()).await;
        assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE, "{put}");
        assert_eq!(put["error"]["code"], "shard_unavailable");
        let search = format!("{COLLECTIONS}/articles/search");
        let (status, found) = call(&nodes[1].api, "POST", &search, r#"{"top_k": 1}"#).await;
        assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE, "{found}");
        assert_eq!(found["error"]["code"], "shard_unavailable");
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

const DELETE_JOBS: &str = "/v1/tenants/default/collections/articles/delete-jobs";

/// Submits a Delete job of `filter` through `node` under `op_id`, and returns its id.
async fn submit(node: &Node, op_id: &str, filter: &Value) -> String {
    let body = json!({ "filter": filter }).to_string();
    let headers = [("Op-Id", op_id)];
    let (status, job) = call_with(&node.api, "POST", DELETE_JOBS, &headers, &body).await;
    assert_eq!(status, StatusCode::ACCEPTED, "{job}");
    assert_eq!(job["state"], "pending", "{job}");
    job["job_id"].as_str().unwrap().to_owned()
}

/// What every Node answers to a get of `path`, once they all answer alike and `done` holds of it.
async fn alike(nodes: &[Node], path: &str, done: impl Fn(&Value) -> bool) -> Value {
    let start = Instant::now();
    loop {
        let mut read = Vec::new();
        for node in nodes {
            let (status, body) = call(&node.api, "GET", path, "").await;
            assert_eq!(status, StatusCode::OK, "{body}");
            read.push(body);
        }
        if done(&read[0]) && read.iter().all(|r| *r == read[0]) {
            return read.swap_remove(0);
        }
        assert!(start.elapsed() < Duration::from_secs(60), "{read:?}");
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

/// Resolves a job from the payloads at once rather than waiting for the Segments.
fn at_once(config: &mut Config) {
    config.engine.visibility.index_wait = Duration::ZERO;
}

#[test]
fn a_delete_job_through_any_node_runs_on_every_shard_under_one_job_id_and_reads_alike_on_every_node(
) {
    let network = InMemoryNetwork::new(0, Faults::default());
    let dirs: Vec<_> = (0..3).map(|_| tempfile::tempdir().unwrap()).collect();
    let nodes = tuned_cluster(&network, &dirs, Duration::from_secs(30), at_once);
    created(&nodes[0], &articles(3).to_string());
    let catalog = same(&nodes);
    let c = catalog.collection(1, "articles").unwrap();
    // Before 2015: doc-0 to doc-14, spread over the Shards, one on each Node.
    let early = json!({ "range": { "field": "year", "lt": 2015 } });
    runtime().block_on(async {
        let body = batch(0..30).to_string();
        let (status, written) = call(&nodes[0].api, "POST", &documents(), &body).await;
        assert_eq!(status, StatusCode::OK, "{written}");
        let job = submit(&nodes[1], "early", &early).await;
        assert_eq!(job, blake3::hash(b"early").to_hex()[..16]);
        // The same Op id through another Node names the same job.
        assert_eq!(submit(&nodes[2], "early", &early).await, job);
        let path = format!("{DELETE_JOBS}/{job}");
        let state = alike(&nodes, &path, |s| s["state"] == "completed").await;
        assert_eq!(state["resolved"], 15, "{state}");
        // Each Shard ran it, on its own Node, under that one id; their counts make the
        // Collection's.
        let key = Some(blake3::hash(CLUSTER_KEY.as_bytes()));
        let transport = network.keyed(key).transport("test");
        let mut resolved = 0;
        for (at, s) in c.shards.iter().enumerate() {
            let request = ShardRequest::DeleteJobState {
                shard: c.identity(at),
                primary_term: s.primary_term,
                job_id: u64::from_str_radix(&job, 16).unwrap(),
            };
            let holder = s.primary_replica.unwrap().to_string();
            let answer = ShardClient::new(Arc::clone(&transport), &holder);
            let answer = answer.call(&request).await.unwrap().delete_job_state();
            let status = answer.unwrap().expect("the Shard knows the job");
            assert_eq!(status.state, DeleteJobState::Completed);
            resolved += status.resolved.unwrap();
        }
        assert_eq!(resolved, 15);
        // Every Node lists it alike.
        let listed = |l: &Value| !l["jobs"].as_array().unwrap().is_empty();
        let list = alike(&nodes, DELETE_JOBS, listed).await;
        let jobs = list["jobs"].as_array().unwrap();
        assert_eq!(jobs.len(), 1, "{list}");
        assert_eq!(
            (&jobs[0]["job_id"], &jobs[0]["resolved"]),
            (&json!(job), &json!(15))
        );
        // Its matches are gone through every Node, the others kept.
        for i in 0..30 {
            for node in &nodes {
                let (status, _) = call(&node.api, "GET", &document(&format!("doc-{i}")), "").await;
                assert_eq!(status == StatusCode::OK, i >= 15, "doc-{i}");
            }
        }
    });
}

/// A job waiting for the Segments stays pending in the Shards' manifests. A Node holding none of
/// the Shards counts it, as every Node does: past the cap a new job is refused through any Node,
/// and a retry of the pending one is not.
#[test]
fn the_pending_delete_job_cap_counts_the_jobs_pending_on_every_node() {
    let network = InMemoryNetwork::new(0, Faults::default());
    let dirs: Vec<_> = (0..3).map(|_| tempfile::tempdir().unwrap()).collect();
    let tune = |config: &mut Config| {
        config.engine.visibility.index_wait = Duration::from_secs(3600);
        config.server.max_pending_delete_jobs = 1;
    };
    let nodes = tuned_cluster(&network, &dirs, Duration::from_secs(30), tune);
    created(&nodes[0], &articles(2).to_string());
    let catalog = same(&nodes);
    // Two Shards on three Nodes: one Node holds neither.
    let c = catalog.collection(1, "articles").unwrap();
    let holds =
        |n: &Node| (c.shards.iter()).any(|s| s.primary_replica == Some(n.coordinator.node_id()));
    let empty = nodes.iter().position(|n| !holds(n)).unwrap();
    let fr = json!({ "eq": { "field": "lang", "value": "fr" } });
    runtime().block_on(async {
        let body = batch(0..10).to_string();
        let (status, written) = call(&nodes[0].api, "POST", &documents(), &body).await;
        assert_eq!(status, StatusCode::OK, "{written}");
        let job = submit(&nodes[empty], "fr", &fr).await;
        // Once a Shard's worker holds it pending, every Node lists it alike, its filter named
        // from the field dictionary: the Catalog's on the Node holding no Shard.
        let listed = |l: &Value| !l["jobs"].as_array().unwrap().is_empty();
        let list = alike(&nodes, DELETE_JOBS, listed).await;
        let pending = json!({ "job_id": job, "state": "pending", "resolved": 0, "filter": fr });
        assert_eq!(list, json!({ "jobs": [pending] }));
        let body = json!({ "filter": fr }).to_string();
        for node in &nodes {
            let headers = [("Op-Id", "other")];
            let (status, refused) =
                call_with(&node.api, "POST", DELETE_JOBS, &headers, &body).await;
            assert_eq!(status, StatusCode::TOO_MANY_REQUESTS, "{refused}");
            assert_eq!(refused["error"]["code"], "overloaded");
        }
        assert_eq!(submit(&nodes[(empty + 1) % 3], "fr", &fr).await, job);
    });
}

/// As the single Server refuses a Delete job while one of its Shards is unavailable, a Node that
/// does not reach another refuses the submit, 503, before any Shard holds the job; its state and
/// the list need every Shard too. Sent again once the Node is reached, it runs on every Shard.
#[test]
fn a_delete_job_submitted_while_a_node_is_unreachable_is_refused_and_runs_when_sent_again() {
    let network = InMemoryNetwork::new(0, Faults::default());
    let dirs: Vec<_> = (0..3).map(|_| tempfile::tempdir().unwrap()).collect();
    let nodes = tuned_cluster(&network, &dirs, Duration::from_secs(30), at_once);
    created(&nodes[0], &articles(3).to_string());
    same(&nodes);
    let ids: Vec<String> = (nodes.iter())
        .map(|n| n.coordinator.node_id().to_string())
        .collect();
    let job = blake3::hash(b"all").to_hex()[..16].to_owned();
    let path = format!("{DELETE_JOBS}/{job}");
    runtime().block_on(async {
        let body = batch(0..30).to_string();
        let (status, written) = call(&nodes[0].api, "POST", &documents(), &body).await;
        assert_eq!(status, StatusCode::OK, "{written}");
        network.partition(&ids[0], &ids[1]);
        let body = json!({ "filter": { "all": true } }).to_string();
        let headers = [("Op-Id", "all")];
        let submit = || call_with(&nodes[0].api, "POST", DELETE_JOBS, &headers, &body);
        let (status, refused) = submit().await;
        assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE, "{refused}");
        assert_eq!(refused["error"]["code"], "shard_unavailable", "{refused}");
        for read in [&path, DELETE_JOBS] {
            let (status, answer) = call(&nodes[0].api, "GET", read, "").await;
            assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE, "{answer}");
        }
        // No Shard took it: a Node reaching every Shard knows no such job.
        let (status, unknown) = call(&nodes[2].api, "GET", &path, "").await;
        assert_eq!(status, StatusCode::NOT_FOUND, "{unknown}");
        network.heal();
        let (status, submitted) = submit().await;
        assert_eq!(status, StatusCode::ACCEPTED, "{submitted}");
        assert_eq!(submitted["job_id"], job);
        let state = alike(&nodes, &path, |s| s["state"] == "completed").await;
        assert_eq!(state["resolved"], 30, "{state}");
        for i in 0..30 {
            let (status, _) =
                call(&nodes[i % 3].api, "GET", &document(&format!("doc-{i}")), "").await;
            assert_eq!(status, StatusCode::NOT_FOUND, "doc-{i}");
        }
    });
}

/// The simulation's seeds. A run is drawn from its seed but does not replay exactly: the Nodes'
/// threads (Raft's, each Shard's writer and workers) interleave as the machine schedules them.
const SEEDS: [u64; 3] = [11, 12, 13];
/// The seeds of the simulation with Moves.
const MOVE_SEEDS: [u64; 2] = [21, 22];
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

/// A Move stalled this long is abandoned, in the simulation with Moves.
fn stalls(config: &mut Config) {
    config.server.move_stall_timeout = Duration::from_secs(30);
}

/// Three Nodes, a Collection with a Shard on each; writes and gets of a few keys through random
/// Nodes, among partitions, lost and delayed messages, Node restarts and power cuts, and with
/// `moves`, Moves of a Shard to another Node, some cancelled, all drawn from `seed`. Every get
/// must read what [`Model`] allows; at the end, with every Node up and reached, every Move
/// ended, every key reads through every Node, and no Node holds a Replica the Catalog does not
/// place there or a retention pin. Returns how many Moves it started.
fn simulate(seed: u64, moves: bool) -> usize {
    let mut rng = Rng::new(seed);
    let network = InMemoryNetwork::new(seed, Faults::default());
    let dirs: Vec<_> = (0..3).map(|_| tempfile::tempdir().unwrap()).collect();
    let deadline = Duration::from_secs(5);
    let mut faults: Vec<Arc<FaultFs>> = (0..3)
        .map(|_| Arc::new(FaultFs::new(unsynced_fs())))
        .collect();
    let up = |at: usize, fs: &Arc<FaultFs>| {
        tuned(fs.clone(), dirs[at].path(), &network, deadline, stalls)
    };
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
    let mut started = 0;
    let rt = runtime();
    for step in 0..STEPS {
        let what = format!("seed {seed}, step {step}");
        match rng.below(if moves { 110 } else { 100 }) {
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
            // A Move of a random Shard to a random Node, back to one it left or one a Move of it
            // cancelled or abandoned left too, or the Move listed cancelled, through a random
            // Node.
            100.. => {
                let (at, n) = (rng.below(3) as usize, rng.below(3) as usize);
                let to = Uuid::parse_str(&ids[rng.below(3) as usize]).unwrap();
                let coordinator = &nodes[n].coordinator;
                let catalog = coordinator.catalog();
                let Some(c) = catalog.collection(1, "articles") else {
                    continue;
                };
                match &c.shards[at].moving {
                    Some(m) if rng.below(3) == 0 => {
                        let _ = rt.block_on(coordinator.abort_move(m.id));
                    }
                    Some(_) => {}
                    None => {
                        let shard = c.shards[at].shard_id;
                        let _ = rt.block_on(coordinator.start_move(c.id, shard, to));
                        let catalog = coordinator.catalog();
                        let s = &catalog.collection(1, "articles").unwrap().shards[at];
                        started += s.moving.as_ref().is_some_and(|m| m.destination == to) as usize;
                    }
                }
            }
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
    // Every Node up and reached: every Move ends, and each key reads what the model allows
    // through every Node, once the Nodes have opened their Replicas again.
    network.heal();
    network.set_faults(Faults::default());
    let start = Instant::now();
    let catalog = loop {
        let catalog = same(&nodes);
        let c = catalog.collection(1, "articles").unwrap();
        if c.shards.iter().all(|s| s.moving.is_none()) {
            break catalog;
        }
        assert!(
            start.elapsed() < Duration::from_secs(120),
            "seed {seed}: {c:#?}"
        );
        std::thread::sleep(Duration::from_millis(50));
    };
    for key in 0..KEYS {
        for (n, node) in nodes.iter().enumerate() {
            let start = Instant::now();
            let value = loop {
                let (status, got) =
                    rt.block_on(call(&node.api, "GET", &document(&format!("k{key}")), ""));
                match read(status, &got) {
                    Ok(value) => break value,
                    Err(()) => {
                        let not_open = nodes.iter().map(|n| n.coordinator.not_open());
                        assert!(
                            start.elapsed() < Duration::from_secs(120),
                            "seed {seed}: {got}, not open: {:?}",
                            not_open.collect::<Vec<_>>()
                        )
                    }
                }
                std::thread::sleep(Duration::from_millis(50));
            };
            assert!(
                model.may_read(key, value),
                "seed {seed}: k{key} through Node {n} read {value:?}"
            );
        }
    }
    // Each Node hosts the Replicas the Catalog places on it, and holds no retention pin.
    let c = catalog.collection(1, "articles").unwrap();
    for node in &nodes {
        let here = node.coordinator.node_id();
        let placed: BTreeSet<u32> = (c.shards.iter())
            .filter(|s| s.placement.contains(&here))
            .map(|s| s.shard_id)
            .collect();
        let start = Instant::now();
        loop {
            let replicas = node.coordinator.replicas(c.id);
            let hosted: BTreeSet<u32> = replicas.iter().map(|r| r.identity.shard_id).collect();
            let pinned = replicas
                .iter()
                .any(|r| !r.shard.retention_pins().is_empty());
            if hosted == placed && !pinned {
                break;
            }
            let (elapsed, what) = (start.elapsed(), format!("seed {seed}: Node {here}"));
            assert!(
                elapsed < Duration::from_secs(60),
                "{what}: {hosted:?} {placed:?}"
            );
            std::thread::sleep(Duration::from_millis(50));
        }
    }
    // The run did write: most keys hold an acknowledged write.
    let held = model
        .0
        .values()
        .filter(|(acknowledged, _)| acknowledged.is_some());
    assert!(held.count() >= KEYS as usize / 2, "seed {seed}");
    started
}

#[test]
fn no_acknowledged_write_is_lost_under_partitions_lost_messages_restarts_and_power_cuts() {
    for seed in SEEDS {
        simulate(seed, false);
    }
}

#[test]
fn no_acknowledged_write_is_lost_across_moves_some_cancelled_under_partitions_lost_messages_restarts_and_power_cuts(
) {
    let started: usize = MOVE_SEEDS.iter().map(|seed| simulate(*seed, true)).sum();
    assert!(started > 0);
}

fn search_path(collection: &str) -> String {
    format!("{COLLECTIONS}/{collection}/search")
}

/// `request`, a search of `collection` through `node`, and its answer.
fn search(node: &Node, collection: &str, request: &Value) -> (StatusCode, Value) {
    let (path, body) = (search_path(collection), request.to_string());
    runtime().block_on(call(&node.api, "POST", &path, &body))
}

/// `request`, a search of `collection` through `node`, which must answer 200.
fn searched(node: &Node, collection: &str, request: &Value) -> Value {
    let (status, found) = search(node, collection, request);
    assert_eq!(status, StatusCode::OK, "{request}: {found}");
    found
}

fn pks(found: &Value) -> Vec<String> {
    let hits = found["hits"].as_array().unwrap();
    (hits.iter())
        .map(|h| h["pk"].as_str().unwrap().to_owned())
        .collect()
}

/// Waits until a search of `collection` through each of `nodes` finds `n` documents.
fn indexed(nodes: &[Node], collection: &str, n: usize) {
    let every = json!({ "filter": { "range": { "field": "year", "gte": 0 } }, "top_k": 1000 });
    for node in nodes {
        let start = Instant::now();
        while searched(node, collection, &every)["hits"]
            .as_array()
            .unwrap()
            .len()
            < n
        {
            assert!(start.elapsed() < Duration::from_secs(120), "indexing");
            std::thread::sleep(Duration::from_millis(20));
        }
    }
}

/// Waits until every Replica of `collection` on `nodes` has built every Segment's lists against
/// the Codebook version the Catalog names: a vector search's candidates are approximate on every
/// Shard, left to the rerank.
fn coded_everywhere(nodes: &[Node], collection: &str) {
    let start = Instant::now();
    loop {
        let catalog = same(nodes);
        let c = catalog.collection(1, collection).unwrap();
        let replicas: Vec<_> = (nodes.iter())
            .flat_map(|n| n.coordinator.replicas(c.id))
            .collect();
        let named = c.codebooks.values().next().map(|named| named.version);
        let built = |version: u64| {
            replicas.iter().all(|s| {
                let view = s.shard.search_view();
                let m = view.manifest();
                (m.segments.iter()).all(|segment| {
                    (segment.indexes.iter())
                        .any(|i| m.codebook_of(i).is_some_and(|cb| cb.version == version))
                })
            })
        };
        if replicas.len() == c.shards.len() && named.is_some_and(built) {
            return;
        }
        assert!(start.elapsed() < Duration::from_secs(120), "no Codebook");
        std::thread::sleep(Duration::from_millis(50));
    }
}

/// The shard ops a Node is sent, by op.
type Counts = Arc<Mutex<BTreeMap<String, usize>>>;

/// The shard ops each of `nodes` is sent from now on, counted as they arrive, but the Codebook
/// trainer's `VectorHeld`, which it asks of every Shard at its own pace, whatever is searched.
fn count_shard_ops(network: &InMemoryNetwork, nodes: &[Node]) -> Vec<Counts> {
    let count = |node: &Node| {
        let counts = Counts::default();
        let counted = Arc::clone(&counts);
        network.wrap(&node.coordinator.node_id().to_string(), move |inner| {
            Arc::new(move |request: Vec<u8>| {
                if let Some(op) = shard_op(&request).filter(|op| op != "VectorHeld") {
                    *counted.lock().unwrap().entry(op).or_default() += 1;
                }
                inner(request)
            })
        });
        counts
    };
    nodes.iter().map(count).collect()
}

/// The parts each of `nodes` is sent in each `op`, `Rerank` or `Rescore`, from now on, each
/// Shard's keys.
fn parts_sent(
    network: &InMemoryNetwork,
    nodes: &[Node],
    op: &'static str,
) -> Vec<Arc<Mutex<Vec<Parts>>>> {
    let record = |node: &Node| {
        let sent = Arc::<Mutex<Vec<Parts>>>::default();
        let recorded = Arc::clone(&sent);
        network.wrap(&node.coordinator.node_id().to_string(), move |inner| {
            Arc::new(move |request: Vec<u8>| {
                use ciborium::Value;
                if let Ok(Value::Map(call)) = ciborium::from_reader::<Value, _>(&request[..]) {
                    let sent = call.first().and_then(|(_, op)| op.deserialized().ok());
                    let keys = match sent {
                        Some(ShardRequest::Rerank { keys, .. }) if op == "Rerank" => Some(keys),
                        Some(ShardRequest::Rescore { keys, .. }) if op == "Rescore" => Some(keys),
                        _ => None,
                    };
                    recorded.lock().unwrap().extend(keys);
                }
                inner(request)
            })
        });
        sent
    };
    nodes.iter().map(record).collect()
}

/// A `Rerank`'s or a `Rescore`'s parts: each Shard's keys.
type Parts = Vec<(ShardIdentity, Vec<DocKey>)>;

/// The name of the shard op `request` carries, if it carries one.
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

#[test]
fn a_search_through_any_node_is_one_call_per_round_to_each_other_node_holding_its_shards() {
    let network = InMemoryNetwork::new(0, Faults::default());
    let dirs: Vec<_> = (0..3).map(|_| tempfile::tempdir().unwrap()).collect();
    let nodes = tuned_cluster(&network, &dirs, Duration::from_secs(30), searchable);
    created(&nodes[0], &articles(4).to_string());
    let catalog = same(&nodes);
    let c = catalog.collection(1, "articles").unwrap();
    // Four Shards on three Nodes: one Node holds two, each Node's Shard ids.
    let ids: Vec<Uuid> = nodes.iter().map(|n| n.coordinator.node_id()).collect();
    let held: Vec<BTreeSet<u64>> = (ids.iter())
        .map(|id| {
            let on = c.shards.iter().filter(|s| s.primary_replica == Some(*id));
            on.map(|s| u64::from(s.shard_id)).collect()
        })
        .collect();
    assert_eq!(held.iter().map(BTreeSet::len).max(), Some(2), "{held:?}");
    let body = batch(0..40).to_string();
    let (status, written) = runtime().block_on(call(&nodes[1].api, "POST", &documents(), &body));
    assert_eq!(status, StatusCode::OK, "{written}");
    indexed(&nodes, "articles", 40);

    let counts = count_shard_ops(&network, &nodes);
    let text = json!({ "text": { "query": "search" }, "top_k": 40 });
    let filter = json!({ "filter": { "range": { "field": "year", "gte": 2010 } }, "top_k": 40 });
    let empty = json!({ "top_k": 40, "page_size": 15 });
    let mut through_each: Vec<Vec<Value>> = Vec::new();
    for (n, node) in nodes.iter().enumerate() {
        let mut found = Vec::new();
        for (request, clauses) in [
            (&text, "Search"),
            (&filter, "Search"),
            (&empty, "SearchRandom"),
        ] {
            let page = searched(node, "articles", request);
            // Each other Node is sent one call naming its Shards, and one fetching their hits
            // if the page holds some; this Node none: its Shards are a function call.
            let shards: BTreeSet<u64> = (page["hits"].as_array().unwrap().iter())
                .map(|h| h["shard"].as_u64().unwrap())
                .collect();
            for (m, counted) in counts.iter().enumerate() {
                let counted = std::mem::take(&mut *counted.lock().unwrap());
                let mut want = BTreeMap::new();
                if m != n {
                    want.insert(clauses.to_owned(), 1);
                    if !shards.is_disjoint(&held[m]) {
                        want.insert("Fetch".to_owned(), 1);
                    }
                }
                assert_eq!(
                    counted, want,
                    "through Node {n}, sent to Node {m}: {request}"
                );
            }
            found.push(page);
        }
        through_each.push(found);
    }
    // Every Node answers alike: all 40 for the text search, the 30 years from 2010 filtered.
    let (text_hits, filter_hits) = (&through_each[0][0]["hits"], &through_each[0][1]["hits"]);
    assert_eq!(text_hits.as_array().unwrap().len(), 40);
    assert_eq!(filter_hits.as_array().unwrap().len(), 30);
    for found in &through_each[1..] {
        assert_eq!(
            (&found[0]["hits"], &found[1]["hits"]),
            (text_hits, filter_hits)
        );
    }
    // The empty search's pages, each through another Node, slice the one ranking its seed draws:
    // as through one Node, and each document once.
    let first = searched(&nodes[0], "articles", &empty);
    let walk = |through: [usize; 2]| {
        let (mut request, mut pages) = (empty.clone(), Vec::new());
        request["pagination_token"] = first["pagination_token"].clone();
        for n in through {
            let page = searched(&nodes[n], "articles", &request);
            request["pagination_token"] = page["pagination_token"].clone();
            pages.push(page);
        }
        pages
    };
    let (one, spread) = (walk([0, 0]), walk([1, 2]));
    assert_eq!(one, spread);
    let all: Vec<String> = [&first, &one[0], &one[1]]
        .iter()
        .flat_map(|p| pks(p))
        .collect();
    assert_eq!(all.iter().collect::<BTreeSet<_>>().len(), 40, "{all:?}");
    assert_eq!(one[1].get("pagination_token"), None);

    // Node 0 no longer reaches Node 1: a search through Node 0 fails whole, with no hit.
    network.partition(&ids[0].to_string(), &ids[1].to_string());
    for request in [&text, &filter, &empty] {
        let (status, failed) = search(&nodes[0], "articles", request);
        assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE, "{failed}");
        assert_eq!(failed["error"]["code"], "shard_unavailable", "{failed}");
        assert_eq!(failed.get("hits"), None, "{failed}");
    }
    // Node 2 reaches both: whole.
    assert_eq!(&searched(&nodes[2], "articles", &text)["hits"], text_hits);
    network.heal();
    assert_eq!(&searched(&nodes[0], "articles", &text)["hits"], text_hits);
    // A round carrying a Primary term the Shard is not at is refused by the Node holding it.
    let key = Some(blake3::hash(CLUSTER_KEY.as_bytes()));
    let client = ShardClient::new(network.keyed(key).transport("test"), &ids[1].to_string());
    let (c, at) = placed_on(&catalog, "articles", ids[1]);
    let part = vec![(c.identity(at), Vec::new())];
    let fetched = runtime().block_on(client.fetch(part.clone(), vec![0], false));
    assert_eq!(fetched, Ok(vec![Ok(Vec::new())]));
    let stale = runtime().block_on(client.fetch(part, vec![1], false));
    let version = nodes[1].coordinator.catalog().version;
    assert_eq!(stale, Err(ApiError::Misrouted(version)));
}

#[test]
fn a_vector_or_hybrid_search_reranks_in_one_call_to_each_other_node_holding_candidates() {
    let network = InMemoryNetwork::new(0, Faults::default());
    let dirs: Vec<_> = (0..3).map(|_| tempfile::tempdir().unwrap()).collect();
    let nodes = tuned_cluster(&network, &dirs, Duration::from_secs(30), coded);
    created(&nodes[0], &articles(4).to_string());
    let catalog = same(&nodes);
    let c = catalog.collection(1, "articles").unwrap();
    // Four Shards on three Nodes: one Node holds two.
    let ids: Vec<Uuid> = nodes.iter().map(|n| n.coordinator.node_id()).collect();
    let held: Vec<BTreeSet<u32>> = (ids.iter())
        .map(|id| {
            let on = c.shards.iter().filter(|s| s.primary_replica == Some(*id));
            on.map(|s| s.shard_id).collect()
        })
        .collect();
    assert_eq!(held.iter().map(BTreeSet::len).max(), Some(2), "{held:?}");
    let body = batch(0..40).to_string();
    let (status, written) = runtime().block_on(call(&nodes[2].api, "POST", &documents(), &body));
    assert_eq!(status, StatusCode::OK, "{written}");
    indexed(&nodes, "articles", 40);
    coded_everywhere(&nodes, "articles");

    let counts = count_shard_ops(&network, &nodes);
    let reranks = parts_sent(&network, &nodes, "Rerank");
    let near =
        json!({ "field": "embedding", "values": [0.5, -1.0, 0.25, 2.0, 0.0, 1.5, -0.125, 7.0] });
    let vector = json!({ "vector": near, "top_k": 10 });
    let hybrid = json!({ "text": { "query": "search" }, "vector": near, "top_k": 10 });
    for request in [&vector, &hybrid] {
        let mut answers = Vec::new();
        for (n, node) in nodes.iter().enumerate() {
            let page = searched(node, "articles", request);
            let shards: BTreeSet<u32> = (page["hits"].as_array().unwrap().iter())
                .map(|h| h["shard"].as_u64().unwrap() as u32)
                .collect();
            for (m, (counted, reranked)) in counts.iter().zip(&reranks).enumerate() {
                let counted = std::mem::take(&mut *counted.lock().unwrap());
                let reranked = std::mem::take(&mut *reranked.lock().unwrap());
                let mut want = BTreeMap::new();
                if m != n {
                    // Every Shard holds some of the best candidates (all 40, at a window of 10
                    // times the rerank factor, 32): each other Node is sent one rerank, naming
                    // each of its Shards with its own candidates.
                    want.insert("Search".to_owned(), 1);
                    want.insert("Rerank".to_owned(), 1);
                    if !held[m].is_disjoint(&shards) {
                        want.insert("Fetch".to_owned(), 1);
                    }
                    let [parts] = &reranked[..] else {
                        panic!("{reranked:?}")
                    };
                    let named: BTreeSet<u32> = parts.iter().map(|p| p.0.shard_id).collect();
                    assert_eq!(named, held[m], "{request}");
                    for (shard, keys) in parts {
                        assert!(!keys.is_empty(), "{request}");
                        assert!(keys.iter().all(|k| k.origin_shard_id == shard.shard_id));
                    }
                }
                assert_eq!(
                    counted, want,
                    "through Node {n}, sent to Node {m}: {request}"
                );
            }
            answers.push(page);
        }
        // Every Node answers alike.
        assert_eq!(answers[0]["hits"].as_array().unwrap().len(), 10);
        for found in &answers[1..] {
            assert_eq!(found["hits"], answers[0]["hits"], "{request}");
        }
    }
    let nearest = searched(&nodes[0], "articles", &vector)["hits"].clone();

    // Node 1's answer to the next rerank Node 0 sends it is lost: the search through Node 0
    // fails whole, 503, with no hit, its clauses round answered.
    let (armed, cut) = (Arc::new(AtomicBool::new(true)), Arc::downgrade(&network));
    let (fired, a, b) = (Arc::clone(&armed), ids[0].to_string(), ids[1].to_string());
    network.wrap(&ids[1].to_string(), move |inner| {
        Arc::new(move |request: Vec<u8>| {
            let rerank = shard_op(&request).as_deref() == Some("Rerank");
            if rerank && fired.swap(false, Ordering::SeqCst) {
                cut.upgrade().unwrap().partition(&a, &b);
            }
            inner(request)
        })
    });
    counts[1].lock().unwrap().clear();
    let (status, failed) = search(&nodes[0], "articles", &vector);
    assert!(!armed.load(Ordering::SeqCst), "Node 1 was sent a rerank");
    assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE, "{failed}");
    assert_eq!(failed["error"]["code"], "shard_unavailable", "{failed}");
    assert_eq!(failed.get("hits"), None, "{failed}");
    let sent = std::mem::take(&mut *counts[1].lock().unwrap());
    let want = BTreeMap::from([("Search".to_owned(), 1), ("Rerank".to_owned(), 1)]);
    assert_eq!(sent, want);
    network.heal();
    assert_eq!(searched(&nodes[0], "articles", &vector)["hits"], nearest);
    // A rerank carrying a Primary term the Shard is not at is refused by the Node holding it.
    let key = Some(blake3::hash(CLUSTER_KEY.as_bytes()));
    let client = ShardClient::new(network.keyed(key).transport("test"), &ids[1].to_string());
    let (c, at) = placed_on(&catalog, "articles", ids[1]);
    let clauses = Clauses {
        text: None,
        vector: None,
        filter: None,
        rescore: None,
        top_k: 10,
        active: None,
    };
    let part = vec![(c.identity(at), Vec::new())];
    let stale = client.rerank(clauses, part, vec![c.shards[at].primary_term + 1]);
    let version = nodes[1].coordinator.catalog().version;
    assert_eq!(runtime().block_on(stale), Err(ApiError::Misrouted(version)));
}

#[test]
fn a_rescored_search_rescores_in_one_call_to_each_other_node_holding_part_of_its_window() {
    let network = InMemoryNetwork::new(0, Faults::default());
    let dirs: Vec<_> = (0..3).map(|_| tempfile::tempdir().unwrap()).collect();
    let nodes = tuned_cluster(&network, &dirs, Duration::from_secs(30), searchable);
    created(&nodes[0], &tokened_articles(4).to_string());
    let catalog = same(&nodes);
    let c = catalog.collection(1, "articles").unwrap();
    // Four Shards on three Nodes: one Node holds two.
    let ids: Vec<Uuid> = nodes.iter().map(|n| n.coordinator.node_id()).collect();
    let held: Vec<BTreeSet<u32>> = (ids.iter())
        .map(|id| {
            let on = c.shards.iter().filter(|s| s.primary_replica == Some(*id));
            on.map(|s| s.shard_id).collect()
        })
        .collect();
    assert_eq!(held.iter().map(BTreeSet::len).max(), Some(2), "{held:?}");
    let body = tokened(0..40).to_string();
    let (status, written) = runtime().block_on(call(&nodes[2].api, "POST", &documents(), &body));
    assert_eq!(status, StatusCode::OK, "{written}");
    indexed(&nodes, "articles", 40);

    let counts = count_shard_ops(&network, &nodes);
    let rescores = parts_sent(&network, &nodes, "Rescore");
    let text = json!({ "text": { "query": "search" }, "rescore": rescore(40), "top_k": 10 });
    let filter = json!({ "filter": { "range": { "field": "year", "gte": 2000 } },
        "rescore": rescore(40), "top_k": 10 });
    for request in [&text, &filter] {
        let mut answers = Vec::new();
        for (n, node) in nodes.iter().enumerate() {
            let page = searched(node, "articles", request);
            assert_eq!(page["score_kind"], "maxsim", "{page}");
            let shards: BTreeSet<u32> = (page["hits"].as_array().unwrap().iter())
                .map(|h| h["shard"].as_u64().unwrap() as u32)
                .collect();
            for (m, (counted, rescored)) in counts.iter().zip(&rescores).enumerate() {
                let counted = std::mem::take(&mut *counted.lock().unwrap());
                let rescored = std::mem::take(&mut *rescored.lock().unwrap());
                let mut want = BTreeMap::new();
                if m != n {
                    // The window, all 40, holds some of every Shard: each other Node is sent one
                    // rescore, naming each of its Shards with its own part of the window.
                    want.insert("Search".to_owned(), 1);
                    want.insert("Rescore".to_owned(), 1);
                    if !held[m].is_disjoint(&shards) {
                        want.insert("Fetch".to_owned(), 1);
                    }
                    let [parts] = &rescored[..] else {
                        panic!("{rescored:?}")
                    };
                    let named: BTreeSet<u32> = parts.iter().map(|p| p.0.shard_id).collect();
                    assert_eq!(named, held[m], "{request}");
                    for (shard, keys) in parts {
                        assert!(!keys.is_empty(), "{request}");
                        assert!(keys.iter().all(|k| k.origin_shard_id == shard.shard_id));
                    }
                }
                assert_eq!(
                    counted, want,
                    "through Node {n}, sent to Node {m}: {request}"
                );
            }
            answers.push(page);
        }
        // Every Node answers alike.
        assert_eq!(answers[0]["hits"].as_array().unwrap().len(), 10);
        for found in &answers[1..] {
            assert_eq!(found["hits"], answers[0]["hits"], "{request}");
        }
    }
    let best = searched(&nodes[0], "articles", &text)["hits"].clone();

    // Node 1's answer to the next rescore Node 0 sends it is lost: the search through Node 0
    // fails whole, 503, with no hit, its clauses round answered.
    let (armed, cut) = (Arc::new(AtomicBool::new(true)), Arc::downgrade(&network));
    let (fired, a, b) = (Arc::clone(&armed), ids[0].to_string(), ids[1].to_string());
    network.wrap(&ids[1].to_string(), move |inner| {
        Arc::new(move |request: Vec<u8>| {
            let rescore = shard_op(&request).as_deref() == Some("Rescore");
            if rescore && fired.swap(false, Ordering::SeqCst) {
                cut.upgrade().unwrap().partition(&a, &b);
            }
            inner(request)
        })
    });
    counts[1].lock().unwrap().clear();
    let (status, failed) = search(&nodes[0], "articles", &text);
    assert!(!armed.load(Ordering::SeqCst), "Node 1 was sent a rescore");
    assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE, "{failed}");
    assert_eq!(failed["error"]["code"], "shard_unavailable", "{failed}");
    assert_eq!(failed.get("hits"), None, "{failed}");
    let sent = std::mem::take(&mut *counts[1].lock().unwrap());
    let want = BTreeMap::from([("Search".to_owned(), 1), ("Rescore".to_owned(), 1)]);
    assert_eq!(sent, want);
    network.heal();
    assert_eq!(searched(&nodes[0], "articles", &text)["hits"], best);
    // A rescore carrying a Primary term the Shard is not at is refused by the Node holding it.
    let key = Some(blake3::hash(CLUSTER_KEY.as_bytes()));
    let client = ShardClient::new(network.keyed(key).transport("test"), &ids[1].to_string());
    let (c, at) = placed_on(&catalog, "articles", ids[1]);
    let clauses = Clauses {
        text: None,
        vector: None,
        filter: None,
        rescore: None,
        top_k: 10,
        active: None,
    };
    let part = vec![(c.identity(at), Vec::new())];
    let stale = client.rescore(clauses, part, vec![c.shards[at].primary_term + 1]);
    let version = nodes[1].coordinator.catalog().version;
    assert_eq!(runtime().block_on(stale), Err(ApiError::Misrouted(version)));
}

/// thoth-ng-5eyq.119: a document replaced as a search's later round arrives at its Node was
/// missing from the answer, as unmarked, its new Revision not ranked. The answer is the one of
/// the documents ranked, as from the one view a single Server keeps: one deleted meanwhile too.
#[test]
fn a_hit_replaced_or_deleted_before_the_rerank_the_rescore_or_the_fetch_is_kept() {
    let network = InMemoryNetwork::new(0, Faults::default());
    let dirs: Vec<_> = (0..2).map(|_| tempfile::tempdir().unwrap()).collect();
    let nodes = tuned_cluster(&network, &dirs, Duration::from_secs(30), coded);
    created(&nodes[0], &tokened_articles(2).to_string());
    let catalog = same(&nodes);
    let ids: Vec<Uuid> = nodes.iter().map(|n| n.coordinator.node_id()).collect();
    let (c, at) = placed_on(&catalog, "articles", ids[1]);
    // Enough of them that six are on Node 1, whichever Shard each falls on.
    let body = tokened(0..60).to_string();
    let (status, written) = runtime().block_on(call(&nodes[0].api, "POST", &documents(), &body));
    assert_eq!(status, StatusCode::OK, "{written}");
    indexed(&nodes, "articles", 60);
    coded_everywhere(&nodes, "articles");
    let victims: Vec<String> = (0..60)
        .map(|i| format!("doc-{i}"))
        .filter(|pk| c.shard_of(pk.as_bytes()) == at)
        .take(6)
        .collect();
    // The next op of the name armed that Node 1 is sent, once the clauses round has ranked both
    // victims armed with it: Node 1 replaces the first and deletes the second, and serves the op
    // once a search there shows both.
    type Armed = Arc<Mutex<Option<(&'static str, [String; 2])>>>;
    let (armed, holder) = (Armed::default(), Arc::downgrade(&nodes[1].coordinator));
    let fired = Arc::clone(&armed);
    network.wrap(&ids[1].to_string(), move |inner| {
        Arc::new(
            move |request: Vec<u8>| -> Pin<Box<dyn Future<Output = Vec<u8>> + Send>> {
                let (inner, holder) = (Arc::clone(&inner), holder.clone());
                let op = shard_op(&request);
                let victims = {
                    let mut armed = fired.lock().unwrap();
                    let now = armed
                        .as_ref()
                        .is_some_and(|(o, _)| Some(*o) == op.as_deref());
                    now.then(|| armed.take().unwrap().1)
                };
                Box::pin(async move {
                    if let Some([replaced, deleted]) = victims {
                        let node = holder.upgrade().unwrap();
                        let [replaced, deleted] = [replaced.as_str(), deleted.as_str()];
                        let at = |pk| ("default", "articles", pk);
                        let anew = json!({ "fields": { "title": "anew" } });
                        let anew = serde_json::from_value(anew).unwrap();
                        node.put_document(at(replaced), None, anew).await.unwrap();
                        node.delete_document(at(deleted), None).await.unwrap();
                        let start = Instant::now();
                        loop {
                            let every = serde_json::from_value(json!({ "top_k": 100 })).unwrap();
                            let found = node.search(("default", "articles"), every).await;
                            let hits = found.unwrap().hits;
                            let title = |pk: &str| {
                                let hit = hits.iter().find(|h| h.document.pk == pk);
                                hit.map(|h| h.document.fields["title"].clone())
                            };
                            if title(replaced) == Some("anew".into()) && title(deleted).is_none() {
                                break;
                            }
                            assert!(start.elapsed() < Duration::from_secs(60), "both show");
                            tokio::time::sleep(Duration::from_millis(20)).await;
                        }
                    }
                    inner(request).await
                })
            },
        ) as Handler
    });
    let near =
        json!({ "field": "embedding", "values": [0.5, -1.0, 0.25, 2.0, 0.0, 1.5, -0.125, 7.0] });
    let vector = json!({ "vector": near, "top_k": 60 });
    let text = json!({ "text": { "query": "search" }, "top_k": 60 });
    let rescored = json!({ "text": { "query": "search" }, "rescore": rescore(60), "top_k": 60 });
    for (op, request, victims) in [
        ("Rerank", &vector, &victims[0..2]),
        ("Fetch", &text, &victims[2..4]),
        ("Rescore", &rescored, &victims[4..6]),
    ] {
        let before = pks(&searched(&nodes[0], "articles", request));
        assert!(victims.iter().all(|v| before.contains(v)), "{before:?}");
        *armed.lock().unwrap() = Some((op, [victims[0].clone(), victims[1].clone()]));
        let found = pks(&searched(&nodes[0], "articles", request));
        assert!(armed.lock().unwrap().is_none(), "Node 1 was sent a {op}");
        assert_eq!(found, before, "{op}");
        // The next search ranks neither: one is deleted, the other no longer matches.
        let after = pks(&searched(&nodes[0], "articles", request));
        assert!(!victims.iter().any(|v| after.contains(v)), "{after:?}");
    }
}

/// thoth-ng-yyyx.72: a Node that takes a call of a search's round, or of a get, and never
/// answers it is a 503 `shard_unavailable` at nine tenths of the request deadline, not the
/// deadline's 504 with nothing said.
#[test]
fn a_call_another_node_takes_and_never_answers_is_a_503_before_the_request_deadline() {
    let network = InMemoryNetwork::new(0, Faults::default());
    let dirs: Vec<_> = (0..2).map(|_| tempfile::tempdir().unwrap()).collect();
    let deadline = Duration::from_secs(4);
    let nodes = tuned_cluster(&network, &dirs, deadline, searchable);
    let mut notes = tokened_articles(1);
    notes["name"] = json!("notes");
    created(&nodes[0], &notes.to_string());
    let catalog = same(&nodes);
    let shard = &catalog.collection(1, "notes").unwrap().shards[0];
    let holder = (nodes.iter())
        .position(|n| shard.primary_replica == Some(n.coordinator.node_id()))
        .unwrap();
    let (here, other) = (&nodes[holder], &nodes[1 - holder]);
    let path = format!("{COLLECTIONS}/notes/documents");
    let body = tokened(0..10).to_string();
    let (status, written) = runtime().block_on(call(&here.api, "POST", &path, &body));
    assert_eq!(status, StatusCode::OK, "{written}");
    indexed(&nodes, "notes", 10);

    // The holder takes every call of the op armed, and never answers it.
    let armed = Arc::new(Mutex::new(None::<&'static str>));
    let silent = Arc::clone(&armed);
    network.wrap(&here.coordinator.node_id().to_string(), move |inner| {
        Arc::new(
            move |request: Vec<u8>| -> Pin<Box<dyn Future<Output = Vec<u8>> + Send>> {
                match shard_op(&request).as_deref() == *silent.lock().unwrap() {
                    true => Box::pin(std::future::pending()),
                    false => inner(request),
                }
            },
        ) as Handler
    });
    let text = json!({ "text": { "query": "search" }, "top_k": 10 }).to_string();
    let rescored =
        json!({ "text": { "query": "search" }, "rescore": rescore(10), "top_k": 10 }).to_string();
    let (search, get) = (search_path("notes"), format!("{path}/doc-0"));
    for (op, method, path, body) in [
        ("Search", "POST", &search, &text),
        ("Rescore", "POST", &search, &rescored),
        ("Fetch", "POST", &search, &text),
        ("Get", "GET", &get, &String::new()),
    ] {
        *armed.lock().unwrap() = Some(op);
        let start = Instant::now();
        let (status, answer) = runtime().block_on(call(&other.api, method, path, body));
        let took = start.elapsed();
        assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE, "{op}: {answer}");
        assert_eq!(
            answer["error"]["code"], "shard_unavailable",
            "{op}: {answer}"
        );
        assert!(
            took >= deadline * 9 / 10 && took < deadline,
            "{op}: {took:?}"
        );
    }
    *armed.lock().unwrap() = None;
    let found: Value = serde_json::from_str(&rescored).unwrap();
    assert_eq!(pks(&searched(other, "notes", &found)).len(), 10);
}

/// thoth-ng-yyyx.77: a Delete job's reads, made Shard after Shard, are bounded once for the
/// request. A Node that answers one Shard's read late, then one that takes the next Shard's and
/// never answers it, is a 503 `shard_unavailable` at nine tenths of the request deadline from the
/// request's start, not the deadline's 504: for a job's state, the list, and a submit, whose
/// pending count and job state are read one after the other.
#[test]
fn a_delete_job_read_late_on_one_shard_then_never_answered_on_the_next_is_a_503_before_the_deadline(
) {
    let network = InMemoryNetwork::new(0, Faults::default());
    let dirs: Vec<_> = (0..3).map(|_| tempfile::tempdir().unwrap()).collect();
    let deadline = Duration::from_secs(4);
    let nodes = tuned_cluster(&network, &dirs, deadline, at_once);
    created(&nodes[0], &articles(3).to_string());
    let catalog = same(&nodes);
    let c = catalog.collection(1, "articles").unwrap();
    // One Shard on each Node, read in their order through the Node of the last.
    let holder = |at: usize| {
        (nodes.iter())
            .position(|n| c.shards[at].primary_replica == Some(n.coordinator.node_id()))
            .unwrap()
    };
    let (late, silent, here) = (holder(0), holder(1), &nodes[holder(2)]);
    assert!(late != silent && holder(2) != late && holder(2) != silent);

    // Armed with two ops: the first Shard's Node answers the first 2 s late, under nine tenths
    // of the deadline, and the second's takes the second and never answers it.
    let armed = Arc::new(Mutex::new(None::<[&'static str; 2]>));
    for (i, node) in [late, silent].into_iter().enumerate() {
        let armed = Arc::clone(&armed);
        network.wrap(
            &nodes[node].coordinator.node_id().to_string(),
            move |inner| {
                Arc::new(
                    move |request: Vec<u8>| -> Pin<Box<dyn Future<Output = Vec<u8>> + Send>> {
                        let op = shard_op(&request);
                        let ops = *armed.lock().unwrap();
                        match ops.filter(|ops| op.as_deref() == Some(ops[i])) {
                            None => inner(request),
                            Some(_) if i == 1 => Box::pin(std::future::pending()),
                            Some(_) => {
                                let answer = inner(request);
                                Box::pin(async move {
                                    tokio::time::sleep(Duration::from_secs(2)).await;
                                    answer.await
                                })
                            }
                        }
                    },
                ) as Handler
            },
        );
    }
    let job = format!("{DELETE_JOBS}/{:016x}", 7);
    let all = json!({ "filter": { "all": true } }).to_string();
    for (ops, method, path, body) in [
        (["DeleteJobState"; 2], "GET", job.as_str(), ""),
        (["DeleteJobs"; 2], "GET", DELETE_JOBS, ""),
        (
            ["PendingDeleteJobs", "DeleteJobState"],
            "POST",
            DELETE_JOBS,
            all.as_str(),
        ),
    ] {
        *armed.lock().unwrap() = Some(ops);
        let start = Instant::now();
        let headers = [("Op-Id", "late-then-silent")];
        let called = call_with(&here.api, method, path, &headers, body);
        let (status, answer) = runtime().block_on(called);
        let took = start.elapsed();
        assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE, "{ops:?}: {answer}");
        assert_eq!(
            answer["error"]["code"], "shard_unavailable",
            "{ops:?}: {answer}"
        );
        assert!(
            took >= deadline * 9 / 10 && took < deadline,
            "{ops:?}: {took:?}"
        );
    }
    *armed.lock().unwrap() = None;
    let (status, answer) = runtime().block_on(call(&here.api, "GET", &job, ""));
    assert_eq!(status, StatusCode::NOT_FOUND, "{answer}");
}

/// thoth-ng-yyyx.77: a write whose call another Node takes and never answers is the request
/// deadline's 504, its outcome unknown, logged at WARN naming that Node, the op, the Collection
/// and the Shard.
#[test]
fn a_write_another_node_takes_and_never_answers_is_a_504_logged_naming_the_node_and_the_op() {
    let network = InMemoryNetwork::new(0, Faults::default());
    let dirs: Vec<_> = (0..2).map(|_| tempfile::tempdir().unwrap()).collect();
    let deadline = Duration::from_secs(4);
    let nodes = cluster(&network, &dirs, deadline);
    created(&nodes[0], &articles(1).to_string());
    let catalog = same(&nodes);
    let shard = &catalog.collection(1, "articles").unwrap().shards[0];
    let holder = (nodes.iter())
        .position(|n| shard.primary_replica == Some(n.coordinator.node_id()))
        .unwrap();
    let address = nodes[holder].coordinator.node_id().to_string();
    network.wrap(&address, |inner| {
        Arc::new(
            move |request: Vec<u8>| -> Pin<Box<dyn Future<Output = Vec<u8>> + Send>> {
                match shard_op(&request).as_deref() {
                    Some("Append") => Box::pin(std::future::pending()),
                    _ => inner(request),
                }
            },
        ) as Handler
    });

    let logs = tempfile::tempdir().unwrap();
    let log = logs.path().join("log");
    let file = Arc::new(std::fs::File::create(&log).unwrap());
    let filter = thoth_server::log_filter(Some("warn")).unwrap();
    let (body, path) = (article(1).to_string(), format!("{}/doc-1", documents()));
    let put = || runtime().block_on(call(&nodes[1 - holder].api, "PUT", &path, &body));
    let (status, answer) =
        tracing::subscriber::with_default(thoth_server::json_logs(file, filter), put);
    assert_eq!(status, StatusCode::GATEWAY_TIMEOUT, "{answer}");
    assert_eq!(answer["error"]["code"], "deadline", "{answer}");
    let logged = std::fs::read_to_string(&log).unwrap();
    let lines = logged
        .lines()
        .map(|l| serde_json::from_str::<Value>(l).unwrap());
    let warned = lines
        .filter(|l| l["level"] == "WARN" && l["fields"]["op"] == "Append")
        .collect::<Vec<_>>();
    assert_eq!(warned.len(), 1, "{logged}");
    let fields = &warned[0]["fields"];
    assert_eq!(fields["node"], address, "{logged}");
    assert_eq!(
        (&fields["collection"], &fields["shard"]),
        (&json!("articles"), &json!(shard.shard_id)),
        "{logged}"
    );
}

/// thoth-ng-yyyx.114: a batch whose parts another Node takes and never answers is the request
/// deadline's 504, and each of those parts, appended in a task of its own, is logged at WARN once
/// given up, naming that Node, the op, the Collection and its Shard.
#[test]
fn a_batch_whose_parts_another_node_takes_and_never_answers_logs_each_shard_s_part() {
    let network = InMemoryNetwork::new(0, Faults::default());
    let dirs: Vec<_> = (0..2).map(|_| tempfile::tempdir().unwrap()).collect();
    let deadline = Duration::from_secs(4);
    let nodes = cluster(&network, &dirs, deadline);
    created(&nodes[0], &articles(4).to_string());
    let catalog = same(&nodes);
    let c = catalog.collection(1, "articles").unwrap();
    // The Node holding the most Shards, two at least, takes their parts and never answers.
    let held = |n: &Node| {
        let id = Some(n.coordinator.node_id());
        let held = c.shards.iter().filter(|s| s.primary_replica == id);
        held.map(|s| s.shard_id).collect::<BTreeSet<_>>()
    };
    let silent = (0..2).max_by_key(|&n| held(&nodes[n]).len()).unwrap();
    let theirs = held(&nodes[silent]);
    assert!(theirs.len() >= 2, "{c:?}");
    let address = nodes[silent].coordinator.node_id().to_string();
    network.wrap(&address, |inner| {
        Arc::new(
            move |request: Vec<u8>| -> Pin<Box<dyn Future<Output = Vec<u8>> + Send>> {
                match shard_op(&request).as_deref() {
                    Some("Append") => Box::pin(std::future::pending()),
                    _ => inner(request),
                }
            },
        ) as Handler
    });

    let logs = tempfile::tempdir().unwrap();
    let log = logs.path().join("log");
    let file = Arc::new(std::fs::File::create(&log).unwrap());
    let filter = thoth_server::log_filter(Some("warn")).unwrap();
    // A document on each Shard.
    let body = batch((0..4).map(|at| key_on(c, at))).to_string();
    let path = documents();
    let post = || runtime().block_on(call(&nodes[1 - silent].api, "POST", &path, &body));
    let (status, answer) =
        tracing::subscriber::with_default(thoth_server::json_logs(file, filter), post);
    assert_eq!(status, StatusCode::GATEWAY_TIMEOUT, "{answer}");
    assert_eq!(answer["error"]["code"], "deadline", "{answer}");
    let logged = std::fs::read_to_string(&log).unwrap();
    let lines = logged
        .lines()
        .map(|l| serde_json::from_str::<Value>(l).unwrap());
    let warned: Vec<_> = lines
        .filter(|l| l["level"] == "WARN" && l["fields"]["op"] == "Append")
        .collect();
    for line in &warned {
        let fields = &line["fields"];
        assert_eq!(fields["node"], address, "{logged}");
        assert_eq!(fields["collection"], "articles", "{logged}");
    }
    let shards: Vec<u32> = (warned.iter())
        .map(|l| l["fields"]["shard"].as_u64().unwrap() as u32)
        .collect();
    assert_eq!(shards.len(), theirs.len(), "{logged}");
    assert_eq!(
        shards.into_iter().collect::<BTreeSet<_>>(),
        theirs,
        "{logged}"
    );
}

/// thoth-ng-yyyx.114: a call refused on a stale route is answered by nine tenths of the request
/// deadline from the request's start. A get, a Delete job's state or a search refused late,
/// naming a Catalog version this Node never reaches, is a 503 `shard_unavailable` then, not the
/// deadline's 504: the wait for that version is bounded from the request's start, not from its
/// own. With an ingest wait past that bound, a get or a write refused again and again is held
/// until it, then answered 503 with `Retry-After: 1`, as one held for the ingest wait is, not as
/// a call another Node took and did not answer.
#[test]
fn a_call_refused_on_a_stale_route_is_answered_by_nine_tenths_of_the_deadline_from_its_start() {
    let network = InMemoryNetwork::new(0, Faults::default());
    let dirs: Vec<_> = (0..2).map(|_| tempfile::tempdir().unwrap()).collect();
    let deadline = Duration::from_secs(4);
    // Under the deadline, as the configuration asks, and past nine tenths of it.
    let nodes = tuned_cluster(&network, &dirs, deadline, |config| {
        config.server.ingest_wait = Duration::from_millis(3_900);
    });
    created(&nodes[0], &articles(1).to_string());
    let catalog = same(&nodes);
    let shard = &catalog.collection(1, "articles").unwrap().shards[0];
    let holder = (nodes.iter())
        .position(|n| shard.primary_replica == Some(n.coordinator.node_id()))
        .unwrap();
    let (here, other) = (&nodes[holder], &nodes[1 - holder]);

    // The holder refuses every call of the op armed, so late, naming that Catalog version.
    let armed = Arc::new(Mutex::new(None::<(&'static str, Duration, u64)>));
    let refusing = Arc::clone(&armed);
    network.wrap(&here.coordinator.node_id().to_string(), move |inner| {
        Arc::new(
            move |request: Vec<u8>| -> Pin<Box<dyn Future<Output = Vec<u8>> + Send>> {
                let op = shard_op(&request);
                let armed = *refusing.lock().unwrap();
                let Some((_, late, version)) = armed.filter(|a| op.as_deref() == Some(a.0)) else {
                    return inner(request);
                };
                Box::pin(async move {
                    tokio::time::sleep(late).await;
                    let mut refused = Vec::new();
                    let misrouted = Err::<ShardResponse, _>(ApiError::Misrouted(version));
                    ciborium::into_writer(&misrouted, &mut refused).unwrap();
                    refused
                })
            },
        ) as Handler
    });
    let (job, get) = (format!("{DELETE_JOBS}/{:016x}", 7), document("doc-1"));
    let (search, text) = (
        search_path("articles"),
        json!({ "text": { "query": "search" }, "top_k": 1 }).to_string(),
    );
    let put = article(1).to_string();
    let never = catalog.version + 1_000;
    for (op, late, version, method, path, body) in [
        ("Get", 2, never, "GET", &get, ""),
        ("DeleteJobState", 2, never, "GET", &job, ""),
        ("Search", 2, never, "POST", &search, text.as_str()),
        ("Get", 0, catalog.version, "GET", &get, ""),
        ("Append", 0, catalog.version, "PUT", &get, put.as_str()),
    ] {
        *armed.lock().unwrap() = Some((op, Duration::from_secs(late), version));
        let start = Instant::now();
        let sent = send(&other.api, method, path, &[], body);
        let (status, headers, answer) = runtime().block_on(sent);
        let took = start.elapsed();
        assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE, "{op}: {answer}");
        assert_eq!(
            answer["error"]["code"], "shard_unavailable",
            "{op}: {answer}"
        );
        assert!(
            took >= deadline * 9 / 10 && took < deadline,
            "{op}: {took:?}"
        );
        // Held, not refused naming a version never reached.
        let retry_after = headers.get("retry-after").map(|v| v.to_str().unwrap());
        assert_eq!(retry_after, (version != never).then_some("1"), "{op}");
    }
    *armed.lock().unwrap() = None;
    let (status, answer) = runtime().block_on(call(&other.api, "PUT", &get, &put));
    assert_eq!(status, StatusCode::OK, "{answer}");
}

/// `request` with `allow_partial`.
fn partial(request: &Value) -> Value {
    let mut request = request.clone();
    request["allow_partial"] = json!(true);
    request
}

/// The Shard ids of `found`'s `member`, each of its items naming one under `shard`.
fn shards_in(found: &Value, member: &str) -> BTreeSet<u64> {
    let items = found[member].as_array().unwrap();
    items.iter().map(|h| h["shard"].as_u64().unwrap()).collect()
}

/// thoth-ng-yyyx.80: a text, vector, hybrid or rescored search with `allow_partial`, of a
/// Collection one of whose Nodes is not reached, answers 200 from the Shards that answered,
/// `partial` and its coverage said, ranked as those Shards alone rank, each scoring with its own
/// statistics; without it, 503 as before; at full coverage, as without it but labelled whole. A
/// page asked at another coverage than its token's is refused, 409 `coverage_changed`.
#[test]
fn a_search_allowing_partial_results_answers_from_the_shards_that_answer_and_says_so() {
    let network = InMemoryNetwork::new(0, Faults::default());
    let dirs: Vec<_> = (0..3).map(|_| tempfile::tempdir().unwrap()).collect();
    let nodes = tuned_cluster(&network, &dirs, Duration::from_secs(30), coded);
    created(&nodes[0], &tokened_articles(4).to_string());
    let catalog = same(&nodes);
    let c = catalog.collection(1, "articles").unwrap();
    let ids: Vec<Uuid> = nodes.iter().map(|n| n.coordinator.node_id()).collect();
    // Node 1's Shards, which Node 0 will not reach.
    let cut: BTreeSet<u64> = (c.shards.iter())
        .filter(|s| s.primary_replica == Some(ids[1]))
        .map(|s| u64::from(s.shard_id))
        .collect();
    let (a, b) = (ids[0].to_string(), ids[1].to_string());
    assert!(!cut.is_empty() && cut.len() < 4, "{cut:?}");
    let body = tokened(0..40).to_string();
    let (status, written) = runtime().block_on(call(&nodes[2].api, "POST", &documents(), &body));
    assert_eq!(status, StatusCode::OK, "{written}");
    indexed(&nodes, "articles", 40);
    coded_everywhere(&nodes, "articles");

    // Each `top_k` holds every document, so its ranking holds every Shard's.
    let near =
        json!({ "field": "embedding", "values": [0.5, -1.0, 0.25, 2.0, 0.0, 1.5, -0.125, 7.0] });
    let text = json!({ "text": { "query": "search" }, "top_k": 40 });
    let vector = json!({ "vector": near, "top_k": 40 });
    let hybrid = json!({ "text": { "query": "search" }, "vector": near, "top_k": 40 });
    let rescored = json!({ "text": { "query": "search" }, "rescore": rescore(40), "top_k": 40 });
    let requests = [&text, &vector, &hybrid, &rescored];
    // At full coverage: the same answer, labelled whole only when asked.
    let whole: Vec<Value> = (requests.iter())
        .map(|request| {
            let found = searched(&nodes[0], "articles", request);
            assert_eq!(found.get("partial"), None, "{found}");
            assert_eq!(found.get("coverage"), None, "{found}");
            let labelled = searched(&nodes[0], "articles", &partial(request));
            assert_eq!(labelled["partial"], false, "{labelled}");
            let all = json!({ "shards_answered": 4, "shards_total": 4 });
            assert_eq!(labelled["coverage"], all, "{labelled}");
            assert_eq!(labelled["hits"], found["hits"], "{request}");
            assert_eq!(found["hits"].as_array().unwrap().len(), 40, "{request}");
            found
        })
        .collect();

    // Node 0 no longer reaches Node 1: 503 without the flag, the other Shards' answer with it.
    network.partition(&a, &b);
    for (request, whole) in requests.iter().zip(&whole) {
        let (status, failed) = search(&nodes[0], "articles", request);
        assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE, "{failed}");
        assert_eq!(failed["error"]["code"], "shard_unavailable", "{failed}");
        let found = searched(&nodes[0], "articles", &partial(request));
        assert_eq!(found["partial"], true, "{found}");
        let answered = 4 - cut.len();
        let coverage = json!({ "shards_answered": answered, "shards_total": 4 });
        assert_eq!(found["coverage"], coverage, "{found}");
        assert_eq!(found["score_kind"], whole["score_kind"], "{found}");
        let fresh = shards_in(&found, "freshness");
        assert!(
            fresh.is_disjoint(&cut) && fresh.len() == answered,
            "{found}"
        );
        assert!(shards_in(&found, "hits").is_disjoint(&cut), "{found}");
        // BM25, distances and MaxSim are each Shard's own, so the hits are the whole ranking's
        // without Node 1's; a fusion scores by rank, which moves once those leave: for one
        // vector list, the same order, and for two, the same documents.
        let kept: Vec<&Value> = (whole["hits"].as_array().unwrap().iter())
            .filter(|h| !cut.contains(&h["shard"].as_u64().unwrap()))
            .collect();
        let kept_pks: Vec<String> = (kept.iter())
            .map(|h| h["pk"].as_str().unwrap().to_owned())
            .collect();
        match *request {
            r if r == &vector => assert_eq!(pks(&found), kept_pks),
            r if r == &hybrid => assert_eq!(
                pks(&found).into_iter().collect::<BTreeSet<_>>(),
                kept_pks.into_iter().collect::<BTreeSet<_>>()
            ),
            _ => {
                let hits: Vec<&Value> = found["hits"].as_array().unwrap().iter().collect();
                assert_eq!(hits, kept, "{request}");
            }
        }
    }

    // Pages: each at its token's coverage, or refused.
    let paged = partial(&json!({ "text": { "query": "search" }, "top_k": 40, "page_size": 15 }));
    let next = |page: &Value| {
        let mut request = paged.clone();
        request["pagination_token"] = page["pagination_token"].clone();
        request
    };
    let refused = |node: &Node, request: &Value| {
        let (status, refused) = search(node, "articles", request);
        assert_eq!(status, StatusCode::CONFLICT, "{refused}");
        assert_eq!(refused["error"]["code"], "coverage_changed", "{refused}");
    };
    // Ranked without Node 1's Shards: the pages walk that ranking through Node 0, and are refused
    // through Node 2, which reaches them, and through Node 0 once it does.
    let mut pages = vec![searched(&nodes[0], "articles", &paged)];
    while pages.last().unwrap().get("pagination_token").is_some() {
        let page = searched(&nodes[0], "articles", &next(pages.last().unwrap()));
        assert_eq!(page["partial"], true, "{page}");
        pages.push(page);
    }
    let joined: Vec<String> = pages.iter().flat_map(pks).collect();
    let unpaged = searched(&nodes[0], "articles", &partial(&text));
    assert_eq!(joined, pks(&unpaged));
    refused(&nodes[2], &next(&pages[0]));
    network.heal();
    refused(&nodes[0], &next(&pages[0]));
    // Ranked whole: refused once Node 0 no longer reaches Node 1.
    let first = searched(&nodes[0], "articles", &paged);
    assert_eq!(first["partial"], false, "{first}");
    assert_eq!(
        searched(&nodes[2], "articles", &next(&first))["partial"],
        false
    );
    network.partition(&a, &b);
    refused(&nodes[0], &next(&first));
    network.heal();
}

/// thoth-ng-yyyx.80: with `allow_partial`, a Node that takes a search's clauses round and does
/// not answer it by half the request deadline is left out, and the search answers from the
/// other Shards before nine tenths of it; without, 503 at nine tenths (thoth-ng-yyyx.72), with
/// `allow_stale` alone too (thoth-ng-5eyq.103).
#[test]
fn a_partial_search_leaves_out_a_node_that_does_not_answer_by_half_the_request_deadline() {
    let network = InMemoryNetwork::new(0, Faults::default());
    let dirs: Vec<_> = (0..2).map(|_| tempfile::tempdir().unwrap()).collect();
    let deadline = Duration::from_secs(4);
    let nodes = tuned_cluster(&network, &dirs, deadline, searchable);
    created(&nodes[0], &tokened_articles(2).to_string());
    let catalog = same(&nodes);
    let c = catalog.collection(1, "articles").unwrap();
    let held = |n: usize| {
        let on = Some(nodes[n].coordinator.node_id());
        let at = c
            .shards
            .iter()
            .position(|s| s.primary_replica == on)
            .unwrap();
        u64::from(c.shards[at].shard_id)
    };
    let (kept, silent) = (held(0), held(1));
    let body = tokened(0..20).to_string();
    let (status, written) = runtime().block_on(call(&nodes[0].api, "POST", &documents(), &body));
    assert_eq!(status, StatusCode::OK, "{written}");
    indexed(&nodes, "articles", 20);

    // Node 1 takes every `Search` and never answers it.
    network.wrap(&nodes[1].coordinator.node_id().to_string(), |inner| {
        Arc::new(
            move |request: Vec<u8>| -> Pin<Box<dyn Future<Output = Vec<u8>> + Send>> {
                match shard_op(&request).as_deref() == Some("Search") {
                    true => Box::pin(std::future::pending()),
                    false => inner(request),
                }
            },
        ) as Handler
    });
    let text = json!({ "text": { "query": "search" }, "rescore": rescore(20), "top_k": 20 });
    let start = Instant::now();
    let found = searched(&nodes[0], "articles", &partial(&text));
    let took = start.elapsed();
    assert!(took >= deadline / 2 && took < deadline * 9 / 10, "{took:?}");
    assert_eq!(found["partial"], true, "{found}");
    let coverage = json!({ "shards_answered": 1, "shards_total": 2 });
    assert_eq!(found["coverage"], coverage, "{found}");
    assert_eq!(shards_in(&found, "hits"), BTreeSet::from([kept]), "{found}");
    assert!(!shards_in(&found, "freshness").contains(&silent), "{found}");
    let mut stale = text.clone();
    stale["allow_stale"] = json!(true);
    for request in [&text, &stale] {
        let start = Instant::now();
        let (status, failed) = search(&nodes[0], "articles", request);
        assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE, "{failed}");
        let took = start.elapsed();
        assert!(took >= deadline * 9 / 10, "{took:?}: {request}");
    }
}

/// thoth-ng-5eyq.103: a Node refuses a search's round only for the Shard it cannot serve, one of one
/// copy too. Of the two Node 1 holds, one did not open: a search through Node 0 is answered 503 at
/// once by the default policy, and with `allow_partial` from the three others, the open one of
/// Node 1 among them. Before, the round failed whole there, and both were left out.
#[test]
fn a_node_refuses_a_search_only_for_the_shard_of_one_copy_it_has_not_open() {
    let network = InMemoryNetwork::new(0, Faults::default());
    let dirs: Vec<_> = (0..2).map(|_| tempfile::tempdir().unwrap()).collect();
    let deadline = Duration::from_secs(30);
    let mut nodes = tuned_cluster(&network, &dirs, deadline, searchable);
    created(&nodes[0], &tokened_articles(4).to_string());
    let c = (same(&nodes).collection(1, "articles").unwrap()).clone();
    let holder = Some(nodes[1].coordinator.node_id());
    let held: Vec<u32> = (c.shards.iter())
        .filter(|s| s.primary_replica == holder)
        .map(|s| s.shard_id)
        .collect();
    let [closed, open] = held[..] else {
        panic!("{held:?}");
    };
    let body = tokened(0..40).to_string();
    let (status, written) = runtime().block_on(call(&nodes[0].api, "POST", &documents(), &body));
    assert_eq!(status, StatusCode::OK, "{written}");
    indexed(&nodes, "articles", 40);
    let text = json!({ "text": { "query": "search" }, "top_k": 40 });
    let whole = searched(&nodes[0], "articles", &text);
    // Its root a file, the Shard does not open.
    stop(nodes.pop().unwrap());
    let root = (dirs[1].path().join("collections"))
        .join(c.id.to_string())
        .join(format!("shard-{closed}"));
    std::fs::remove_dir_all(&root).unwrap();
    std::fs::write(&root, b"").unwrap();
    let fs = Arc::new(RealFs);
    nodes.push(tuned(fs, dirs[1].path(), &network, deadline, searchable));
    let start = Instant::now();
    let found = loop {
        let found = searched(&nodes[0], "articles", &partial(&text));
        // Until Node 1's open Shard answers, or never does.
        let answered = shards_in(&found, "freshness").contains(&u64::from(open));
        if answered || start.elapsed() > Duration::from_secs(20) {
            break found;
        }
        std::thread::sleep(Duration::from_millis(50));
    };
    assert_eq!(found["partial"], true, "{found}");
    let coverage = json!({ "shards_answered": 3, "shards_total": 4 });
    assert_eq!(found["coverage"], coverage, "{found}");
    let mut left = whole["hits"].as_array().unwrap().clone();
    left.retain(|h| h["shard"] != json!(closed));
    assert_eq!(pks(&found).len(), left.len(), "{found}");
    let start = Instant::now();
    let (status, failed) = search(&nodes[0], "articles", &text);
    assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE, "{failed}");
    let took = start.elapsed();
    assert!(took < deadline / 4, "{took:?}");
}

/// thoth-ng-yyyx.90: with `allow_partial`, a Node that answers a search's clauses round and then
/// refuses its `Rerank`, `Rescore` or `Fetch` unavailable, as a Shard closed in between, is left
/// out, the search run again without its Shards: 200, `partial`, the Shards answered counted, the
/// hits those of a search that left them out from its clauses round; without the flag, 503 as
/// before. Under that loss the pages walk that one ranking; a next page of it once the Node
/// answers again, or of a ranking with its Shards once it does not, is refused 409.
#[test]
fn a_partial_search_runs_again_without_a_shard_lost_after_its_clauses_round() {
    let network = InMemoryNetwork::new(0, Faults::default());
    let dirs: Vec<_> = (0..3).map(|_| tempfile::tempdir().unwrap()).collect();
    let nodes = tuned_cluster(&network, &dirs, Duration::from_secs(30), coded);
    created(&nodes[0], &tokened_articles(4).to_string());
    let catalog = same(&nodes);
    let c = catalog.collection(1, "articles").unwrap();
    let lossy = nodes[1].coordinator.node_id();
    let cut: BTreeSet<u64> = (c.shards.iter())
        .filter(|s| s.primary_replica == Some(lossy))
        .map(|s| u64::from(s.shard_id))
        .collect();
    assert!(!cut.is_empty() && cut.len() < 4, "{cut:?}");
    let body = tokened(0..40).to_string();
    let (status, written) = runtime().block_on(call(&nodes[2].api, "POST", &documents(), &body));
    assert_eq!(status, StatusCode::OK, "{written}");
    indexed(&nodes, "articles", 40);
    coded_everywhere(&nodes, "articles");

    // Node 1 answers every call of the op armed `shard_unavailable`, and serves the others.
    let armed = Arc::new(Mutex::new(None::<&'static str>));
    let refusing = Arc::clone(&armed);
    network.wrap(&lossy.to_string(), move |inner| {
        Arc::new(
            move |request: Vec<u8>| -> Pin<Box<dyn Future<Output = Vec<u8>> + Send>> {
                let armed = *refusing.lock().unwrap();
                if !shard_op(&request).is_some_and(|op| Some(op.as_str()) == armed) {
                    return inner(request);
                }
                let mut refused = Vec::new();
                let answer = Err::<ShardResponse, _>(ApiError::ShardUnavailable);
                ciborium::into_writer(&answer, &mut refused).unwrap();
                Box::pin(std::future::ready(refused))
            },
        ) as Handler
    });
    let arm = |op: Option<&'static str>| *armed.lock().unwrap() = op;

    // Each `top_k` holds every document, so each round asks every Node.
    let near =
        json!({ "field": "embedding", "values": [0.5, -1.0, 0.25, 2.0, 0.0, 1.5, -0.125, 7.0] });
    let vector = json!({ "vector": near, "top_k": 40 });
    let hybrid = json!({ "text": { "query": "search" }, "vector": near, "top_k": 40 });
    let rescored = json!({ "text": { "query": "search" }, "rescore": rescore(40), "top_k": 40 });
    let text = json!({ "text": { "query": "search" }, "top_k": 40 });
    for (op, request) in [
        ("Rerank", &vector),
        ("Rerank", &hybrid),
        ("Rescore", &rescored),
        ("Fetch", &text),
    ] {
        // As ranked by a search that leaves Node 1's Shards out from its clauses round.
        arm(Some("Search"));
        let left_out = searched(&nodes[0], "articles", &partial(request));
        assert_eq!(left_out["partial"], true, "{left_out}");
        arm(Some(op));
        let (status, failed) = search(&nodes[0], "articles", request);
        assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE, "{op}: {failed}");
        assert_eq!(
            failed["error"]["code"], "shard_unavailable",
            "{op}: {failed}"
        );
        let found = searched(&nodes[0], "articles", &partial(request));
        arm(None);
        assert_eq!(found["partial"], true, "{op}: {found}");
        let coverage = json!({ "shards_answered": 4 - cut.len(), "shards_total": 4 });
        assert_eq!(found["coverage"], coverage, "{op}: {found}");
        assert!(shards_in(&found, "hits").is_disjoint(&cut), "{op}: {found}");
        let fresh = shards_in(&found, "freshness");
        assert_eq!(fresh, shards_in(&left_out, "freshness"), "{op}: {found}");
        assert!(
            !found["hits"].as_array().unwrap().is_empty(),
            "{op}: {found}"
        );
        assert_eq!(found["hits"], left_out["hits"], "{op}: {request}");
    }

    // Pages under a loss at the rerank, each ranked without Node 1's Shards, as its token's.
    let paged = partial(&json!({ "vector": near, "top_k": 40, "page_size": 15 }));
    let next = |page: &Value| {
        let mut request = paged.clone();
        request["pagination_token"] = page["pagination_token"].clone();
        request
    };
    let refused = |request: &Value| {
        let (status, refused) = search(&nodes[0], "articles", request);
        assert_eq!(status, StatusCode::CONFLICT, "{refused}");
        assert_eq!(refused["error"]["code"], "coverage_changed", "{refused}");
    };
    arm(Some("Rerank"));
    let mut pages = vec![searched(&nodes[0], "articles", &paged)];
    while pages.last().unwrap().get("pagination_token").is_some() {
        let page = searched(&nodes[0], "articles", &next(pages.last().unwrap()));
        assert_eq!(page["partial"], true, "{page}");
        pages.push(page);
    }
    assert!(pages.len() > 1, "{pages:?}");
    let joined: Vec<String> = pages.iter().flat_map(pks).collect();
    assert_eq!(
        joined,
        pks(&searched(&nodes[0], "articles", &partial(&vector)))
    );
    arm(None);
    refused(&next(&pages[0]));
    let first = searched(&nodes[0], "articles", &paged);
    assert_eq!(first["partial"], false, "{first}");
    arm(Some("Rerank"));
    refused(&next(&first));
    arm(None);
}

#[test]
fn shards_all_on_the_coordinating_node_take_no_message_and_elsewhere_one_call_per_round() {
    let network = InMemoryNetwork::new(0, Faults::default());
    let dirs: Vec<_> = (0..2).map(|_| tempfile::tempdir().unwrap()).collect();
    let nodes = tuned_cluster(&network, &dirs, Duration::from_secs(30), searchable);
    let tokens = json!({ "dims": 2, "metric": "inner_product", "max_vectors": 1 });
    let notes = json!({ "name": "notes", "shards": 1, "fields": {
        "title": { "text": {} },
        "year": { "filter": true },
        "embedding": { "vector": { "dims": 2, "metric": "l2" } },
        "tokens": { "multi_vector": tokens }
    }});
    created(&nodes[1], &notes.to_string());
    let catalog = same(&nodes);
    let shard = &catalog.collection(1, "notes").unwrap().shards[0];
    let holder = (nodes.iter())
        .position(|n| shard.primary_replica == Some(n.coordinator.node_id()))
        .unwrap();
    let (here, other) = (&nodes[holder], &nodes[1 - holder]);
    runtime().block_on(async {
        for i in 0..10 {
            let document = json!({ "fields": { "title": format!("note {i}"), "year": 2000 + i },
                "vectors": { "embedding": [1.0, i], "tokens": [[1.0, i]] } });
            let path = format!("{COLLECTIONS}/notes/documents/doc-{i}");
            let (status, put) = call(&other.api, "PUT", &path, &document.to_string()).await;
            assert_eq!(status, StatusCode::OK, "{put}");
        }
    });
    indexed(&nodes, "notes", 10);

    let counts = count_shard_ops(&network, &nodes);
    let text = json!({ "text": { "query": "note" }, "top_k": 10 });
    let vector = json!({ "vector": { "field": "embedding", "values": [1.0, 0.0] }, "top_k": 5 });
    let rescore = json!({ "text": { "query": "note" }, "top_k": 5,
        "rescore": { "field": "tokens", "query_vectors": [[1.0, 0.0]], "window": 10 } });
    // Through the Node holding the Shard, every search is today's, a function call: no message.
    let found = searched(here, "notes", &text);
    assert_eq!(pks(&found).len(), 10);
    let nearest = searched(here, "notes", &vector);
    assert_eq!(pks(&nearest), ["doc-0", "doc-1", "doc-2", "doc-3", "doc-4"]);
    let rescored = searched(here, "notes", &rescore);
    assert_eq!(rescored["score_kind"], "maxsim");
    for counted in &counts {
        assert_eq!(*counted.lock().unwrap(), BTreeMap::new());
    }
    // Through the other: a text, a vector and a rescored search reach it and answer alike, its
    // one Shard reranked inside the clauses round, rescored in a round of its own.
    assert_eq!(searched(other, "notes", &text)["hits"], found["hits"]);
    assert_eq!(searched(other, "notes", &vector)["hits"], nearest["hits"]);
    assert_eq!(searched(other, "notes", &rescore)["hits"], rescored["hits"]);
    let sent = std::mem::take(&mut *counts[holder].lock().unwrap());
    let want = BTreeMap::from([
        ("Search".to_owned(), 3),
        ("Rescore".to_owned(), 1),
        ("Fetch".to_owned(), 3),
    ]);
    assert_eq!(sent, want);
}

/// One search in flight at a time on each Node, whose Packs seal within a moment.
fn one_search(config: &mut Config) {
    searchable(config);
    config.server.max_searches_in_flight = 1;
}

/// The `Search` rounds a Node is sent from now on: each served as it comes or, while `held`,
/// kept once the Node has given it its place in its search cap or while it waits for one; how
/// many are kept so now, and how many the Node refused.
struct Rounds {
    held: watch::Sender<bool>,
    holding: AtomicUsize,
    refused: AtomicUsize,
}

fn rounds(network: &InMemoryNetwork, node: &Node) -> Arc<Rounds> {
    let rounds = Arc::new(Rounds {
        held: watch::channel(false).0,
        holding: AtomicUsize::new(0),
        refused: AtomicUsize::new(0),
    });
    let counted = Arc::clone(&rounds);
    network.wrap(&node.coordinator.node_id().to_string(), move |inner| {
        Arc::new(
            move |request: Vec<u8>| -> Pin<Box<dyn Future<Output = Vec<u8>> + Send>> {
                let round = shard_op(&request).as_deref() == Some("Search");
                let (counted, mut answer) = (Arc::clone(&counted), inner(request));
                Box::pin(async move {
                    if !round {
                        return answer.await;
                    }
                    // The Node takes the round's place, or refuses it, before it first waits.
                    if let Poll::Ready(answer) = futures_util::poll!(&mut answer) {
                        let read: Result<ShardResponse, ApiError> =
                            ciborium::from_reader(&answer[..]).unwrap();
                        if read == Err(ApiError::TooManySearches) {
                            counted.refused.fetch_add(1, Ordering::SeqCst);
                        }
                        return answer;
                    }
                    counted.holding.fetch_add(1, Ordering::SeqCst);
                    let mut held = counted.held.subscribe();
                    held.wait_for(|held| !held).await.unwrap();
                    let answer = answer.await;
                    counted.holding.fetch_sub(1, Ordering::SeqCst);
                    answer
                })
            },
        ) as Handler
    });
    rounds
}

/// The search `request` of `articles` through `node`, which must be refused at once as a
/// search past the cap is: 429 `overloaded`, `Retry-After: 1`.
async fn refused(node: &Node, request: &Value) {
    let path = search_path("articles");
    let (status, headers, body) = send(&node.api, "POST", &path, &[], &request.to_string()).await;
    assert_eq!(status, StatusCode::TOO_MANY_REQUESTS, "{body}");
    assert_eq!(body["error"]["code"], "overloaded", "{body}");
    assert_eq!(headers["retry-after"], "1");
}

#[test]
fn a_search_round_takes_a_place_in_the_cap_of_the_node_it_is_sent_to_past_it_one_of_the_rounds_and_past_those_waits(
) {
    let network = InMemoryNetwork::new(0, Faults::default());
    let dirs: Vec<_> = (0..4).map(|_| tempfile::tempdir().unwrap()).collect();
    let nodes = tuned_cluster(&network, &dirs, Duration::from_secs(30), one_search);
    created(&nodes[0], &articles(4).to_string());
    let catalog = same(&nodes);
    // A Shard on each Node: a search through any Node sends each other Node a round.
    let c = catalog.collection(1, "articles").unwrap();
    for node in &nodes {
        let id = Some(node.coordinator.node_id());
        assert!(c.shards.iter().any(|s| s.primary_replica == id), "{c:?}");
    }
    let body = batch(0..30).to_string();
    let (status, written) = runtime().block_on(call(&nodes[1].api, "POST", &documents(), &body));
    assert_eq!(status, StatusCode::OK, "{written}");
    indexed(&nodes, "articles", 30);

    let counted: Vec<_> = nodes.iter().map(|n| rounds(&network, n)).collect();
    let (a, b, c, d) = (&nodes[0], &nodes[1], &nodes[2], &nodes[3]);
    let text = json!({ "text": { "query": "search" }, "top_k": 30 });
    counted[1].held.send_replace(true);
    runtime().block_on(async {
        let start = Instant::now();
        let at_b = |n: usize| {
            let counted = Arc::clone(&counted[1]);
            async move {
                while counted.holding.load(Ordering::SeqCst) < n {
                    assert!(
                        start.elapsed() < Duration::from_secs(60),
                        "B holds {n} rounds"
                    );
                    tokio::time::sleep(Duration::from_millis(10)).await;
                }
            }
        };
        let search = |node: &Node| {
            let (api, path, body) = (node.api.clone(), search_path("articles"), text.to_string());
            tokio::spawn(async move { call(&api, "POST", &path, &body).await })
        };
        // A search through A holds A's place, and its round at B holds B's, kept there.
        let first = search(a);
        at_b(1).await;
        // B's place is the round's: B's own search is refused at once.
        refused(b, &text).await;
        // C's round at B takes a place past B's cap, one of the rounds' (as its round at A,
        // past A's search), kept there; D's round at B, past twice the cap, waits for one.
        let second = search(c);
        at_b(2).await;
        let third = search(d);
        at_b(3).await;
        let refusals: Vec<_> = (counted.iter())
            .map(|c| c.refused.load(Ordering::SeqCst))
            .collect();
        assert_eq!(refusals, [0, 0, 0, 0]);
        // Each Node's own place is its search's: one more through it is refused at once.
        for node in [a, c, d] {
            refused(node, &text).await;
        }
        assert!(!first.is_finished() && !second.is_finished() && !third.is_finished());
        counted[1].held.send_replace(false);
        for search in [first, second, third] {
            let (status, found) = search.await.unwrap();
            assert_eq!(status, StatusCode::OK, "{found}");
            assert_eq!(pks(&found).len(), 30);
        }
    });
    // Every place given back: a search through each Node answers.
    for node in &nodes {
        assert_eq!(pks(&searched(node, "articles", &text)).len(), 30);
    }
}

/// thoth-ng-yyyx.136: a search the Node that took it admitted is not thrown away, 429, because
/// one Node it reaches is at its cap for a moment while the cluster has room.
#[test]
fn a_search_admitted_by_the_node_that_took_it_is_not_refused_by_another_node_at_its_cap() {
    let network = InMemoryNetwork::new(0, Faults::default());
    let dirs: Vec<_> = (0..3).map(|_| tempfile::tempdir().unwrap()).collect();
    let nodes = tuned_cluster(&network, &dirs, Duration::from_secs(30), one_search);
    created(&nodes[0], &articles(3).to_string());
    let body = batch(0..30).to_string();
    let (status, written) = runtime().block_on(call(&nodes[1].api, "POST", &documents(), &body));
    assert_eq!(status, StatusCode::OK, "{written}");
    indexed(&nodes, "articles", 30);

    // B keeps the first `Search` round it is sent that holds its place when first polled, until
    // released. A round already answered then holds none: its search, on the blocking pool, can
    // finish before a loaded machine lets this thread poll it (thoth-ng-yyyx.139). It is not
    // kept, and B waits for the next.
    let (release, holding) = (watch::channel(false).0, Arc::new(AtomicBool::new(false)));
    let (armed, b) = (Arc::new(AtomicBool::new(true)), &nodes[1]);
    let (released, kept) = (release.clone(), Arc::clone(&holding));
    network.wrap(&b.coordinator.node_id().to_string(), move |inner| {
        Arc::new(
            move |request: Vec<u8>| -> Pin<Box<dyn Future<Output = Vec<u8>> + Send>> {
                let round = shard_op(&request).as_deref() == Some("Search");
                let (mut answer, mut released) = (inner(request), released.subscribe());
                let (armed, kept) = (Arc::clone(&armed), Arc::clone(&kept));
                Box::pin(async move {
                    if !round {
                        return answer.await;
                    }
                    if let Poll::Ready(answer) = futures_util::poll!(&mut answer) {
                        return answer;
                    }
                    if !armed.swap(false, Ordering::SeqCst) {
                        return answer.await;
                    }
                    kept.store(true, Ordering::SeqCst);
                    released.wait_for(|r| *r).await.unwrap();
                    answer.await
                })
            },
        ) as Handler
    });
    let (a, c) = (&nodes[0], &nodes[2]);
    let text = json!({ "text": { "query": "search" }, "top_k": 30 });
    runtime().block_on(async {
        // A search through C: its round at B holds B's one place, kept there. A search whose
        // round B answered at once is answered, and C searches again.
        let (api, path, body) = (c.api.clone(), search_path("articles"), text.to_string());
        let search = move || {
            let (api, path, body) = (api.clone(), path.clone(), body.clone());
            tokio::spawn(async move { call(&api, "POST", &path, &body).await })
        };
        let (mut first, start) = (search(), Instant::now());
        while !holding.load(Ordering::SeqCst) {
            if first.is_finished() {
                let (status, found) = (&mut first).await.unwrap();
                assert_eq!(status, StatusCode::OK, "{found}");
                first = search();
            }
            assert!(
                start.elapsed() < Duration::from_secs(60),
                "B holds C's round"
            );
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        // A has room and admits its search: B, at its cap, serves its round all the same.
        let (status, found) =
            call(&a.api, "POST", &search_path("articles"), &text.to_string()).await;
        assert_eq!(status, StatusCode::OK, "{found}");
        assert_eq!(pks(&found).len(), 30);
        release.send_replace(true);
        let (status, found) = first.await.unwrap();
        assert_eq!(status, StatusCode::OK, "{found}");
        assert_eq!(pks(&found).len(), 30);
    });
}

#[test]
fn two_nodes_at_their_caps_each_serve_the_other_s_round_and_local_shards_take_one_place() {
    let network = InMemoryNetwork::new(0, Faults::default());
    let dirs: Vec<_> = (0..2).map(|_| tempfile::tempdir().unwrap()).collect();
    let deadline = Duration::from_secs(30);
    let nodes = tuned_cluster(&network, &dirs, deadline, one_search);
    created(&nodes[0], &articles(2).to_string());
    let body = batch(0..20).to_string();
    let (status, written) = runtime().block_on(call(&nodes[0].api, "POST", &documents(), &body));
    assert_eq!(status, StatusCode::OK, "{written}");
    indexed(&nodes, "articles", 20);

    // The first round each Node is sent waits until the other has been sent its own, so each
    // arrives while the Node's place is its own search's, which waits for the other's round.
    let met = Arc::new(Barrier::new(2));
    for node in &nodes {
        let (met, armed) = (Arc::clone(&met), Arc::new(AtomicBool::new(true)));
        network.wrap(&node.coordinator.node_id().to_string(), move |inner| {
            Arc::new(
                move |request: Vec<u8>| -> Pin<Box<dyn Future<Output = Vec<u8>> + Send>> {
                    let first = shard_op(&request).as_deref() == Some("Search")
                        && armed.swap(false, Ordering::SeqCst);
                    let (met, inner) = (Arc::clone(&met), Arc::clone(&inner));
                    Box::pin(async move {
                        if first {
                            met.wait().await;
                        }
                        inner(request).await
                    })
                },
            ) as Handler
        });
    }
    let text = json!({ "text": { "query": "search" }, "top_k": 20 });
    runtime().block_on(async {
        // Each round takes the place past the cap that only rounds take: neither Node waits for
        // the other, and both answer well before the deadline.
        let start = Instant::now();
        let path = search_path("articles");
        let (body, on) = (text.to_string(), |n: usize| &nodes[n].api);
        let (one, two) = tokio::join!(
            call(on(0), "POST", &path, &body),
            call(on(1), "POST", &path, &body)
        );
        for (status, found) in [one, two] {
            assert_eq!(status, StatusCode::OK, "{found}");
            assert_eq!(pks(&found).len(), 20);
        }
        assert!(start.elapsed() < deadline / 2);
    });
    for node in &nodes {
        assert_eq!(pks(&searched(node, "articles", &text)).len(), 20);
    }

    // A Collection whose Shards are all on the Node searched takes one place, as on one Node.
    let mut notes = articles(1);
    notes["name"] = json!("notes");
    created(&nodes[0], &notes.to_string());
    let catalog = same(&nodes);
    let shard = &catalog.collection(1, "notes").unwrap().shards[0];
    let holder = (nodes.iter())
        .find(|n| shard.primary_replica == Some(n.coordinator.node_id()))
        .unwrap();
    let path = format!("{COLLECTIONS}/notes/documents");
    let (status, written) = runtime().block_on(call(&holder.api, "POST", &path, &body));
    assert_eq!(status, StatusCode::OK, "{written}");
    indexed(std::slice::from_ref(holder), "notes", 20);
    let counts = count_shard_ops(&network, &nodes);
    assert_eq!(pks(&searched(holder, "notes", &text)).len(), 20);
    for counted in &counts {
        assert_eq!(*counted.lock().unwrap(), BTreeMap::new());
    }
}

/// One Engine search turn, whose Packs seal within a moment: by default 4 places in the search
/// cap for each Node of the cluster.
fn one_turn(config: &mut Config) {
    searchable(config);
    config.engine.cpu.max_searching_cores = 1;
}

/// [`one_turn`], 6 places per search turn.
fn six_per_turn(config: &mut Config) {
    one_turn(config);
    config.server.searches_per_search_turn = 6;
}

/// [`one_turn`], a search cap of 5 whatever the Nodes.
fn five_searches(config: &mut Config) {
    one_turn(config);
    config.server.max_searches_in_flight = 5;
}

#[test]
fn by_default_a_node_of_three_holds_three_times_the_searches_of_a_single_node_and_refuses_none_of_them(
) {
    let network = InMemoryNetwork::new(0, Faults::default());
    let dirs: Vec<_> = (0..3).map(|_| tempfile::tempdir().unwrap()).collect();
    let nodes = tuned_cluster(&network, &dirs, Duration::from_secs(30), one_turn);
    created(&nodes[0], &articles(3).to_string());
    let catalog = same(&nodes);
    // A Shard on each Node: a search through A sends B and C a round.
    let c = catalog.collection(1, "articles").unwrap();
    for node in &nodes {
        let id = Some(node.coordinator.node_id());
        assert!(c.shards.iter().any(|s| s.primary_replica == id), "{c:?}");
    }
    let body = batch(0..30).to_string();
    let (status, written) = runtime().block_on(call(&nodes[1].api, "POST", &documents(), &body));
    assert_eq!(status, StatusCode::OK, "{written}");
    indexed(&nodes, "articles", 30);

    let counted: Vec<_> = nodes.iter().map(|n| rounds(&network, n)).collect();
    let (a, b) = (&nodes[0], &nodes[1]);
    let text = json!({ "text": { "query": "search" }, "top_k": 30 });
    counted[1].held.send_replace(true);
    runtime().block_on(async {
        // 12 searches through A, 3 times a single Node's 4 places: each holds a place at A, and
        // its round at B one at B, kept there. A search refused would answer at once.
        let searches: Vec<_> = (0..12)
            .map(|_| {
                let (api, path, body) = (a.api.clone(), search_path("articles"), text.to_string());
                tokio::spawn(async move { call(&api, "POST", &path, &body).await })
            })
            .collect();
        let start = Instant::now();
        while counted[1].holding.load(Ordering::SeqCst) < 12 {
            let answered = searches.iter().position(|s| s.is_finished());
            assert_eq!(answered, None, "a search answered while B holds its round");
            assert!(
                start.elapsed() < Duration::from_secs(60),
                "B holds the rounds"
            );
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        let refusals: Vec<_> = (counted.iter())
            .map(|c| c.refused.load(Ordering::SeqCst))
            .collect();
        assert_eq!(refusals, [0, 0, 0]);
        // Every place of A and of B held: one more search through either is refused at once.
        refused(a, &text).await;
        refused(b, &text).await;
        counted[1].held.send_replace(false);
        for search in searches {
            let (status, found) = search.await.unwrap();
            assert_eq!(status, StatusCode::OK, "{found}");
            assert_eq!(pks(&found).len(), 30);
        }
    });
}

#[test]
fn the_default_search_cap_follows_the_nodes_as_they_join_and_leave_and_an_explicit_one_stays() {
    let network = InMemoryNetwork::new(0, Faults::default());
    let dirs: Vec<_> = (0..3).map(|_| tempfile::tempdir().unwrap()).collect();
    let deadline = Duration::from_secs(30);
    let up = |at: usize, tune: fn(&mut Config)| {
        tuned(Arc::new(RealFs), dirs[at].path(), &network, deadline, tune)
    };
    let nodes = [up(0, one_turn), up(1, six_per_turn), up(2, five_searches)];
    let caps = |nodes: &[Node]| -> Vec<usize> {
        let nodes = nodes.iter();
        nodes.map(|n| n.coordinator.search_cap()).collect()
    };
    // Each alone: 4 places per search turn, or 6, or its explicit cap.
    assert_eq!(caps(&nodes), [4, 6, 5]);
    let address = nodes[0].coordinator.node_id().to_string();
    let join = |node: &Node| {
        let joined = runtime().block_on(node.coordinator.join(address.clone()));
        joined.unwrap();
    };
    join(&nodes[1]);
    same(&nodes[..2]);
    assert_eq!(caps(&nodes), [8, 12, 5]);
    join(&nodes[2]);
    same(&nodes);
    assert_eq!(caps(&nodes), [12, 18, 5]);
    // C leaves: drained, then removed.
    let c = nodes[2].coordinator.node_id();
    runtime().block_on(async {
        nodes[0].coordinator.drain(c, true).await.unwrap();
        nodes[0].coordinator.remove(c, false).await.unwrap();
    });
    let catalog = same(&nodes[..2]);
    assert!(catalog.removed.contains(&c));
    assert_eq!(caps(&nodes[..2]), [8, 12]);
}

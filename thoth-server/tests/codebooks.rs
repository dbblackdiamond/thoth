//! One Codebook version across Nodes (clustering design section 7.3, thoth-ng-yyyx.22): Nodes
//! in one process, on one in-memory network, each over its own data directory. The Node holding
//! the Primary Replica of a Collection's lowest-numbered Shard trains its Codebook from a sample
//! of every Shard, offers the file, and names the version and the file's hash in the Catalog;
//! every Node copies the file, checks it, and installs that version on each Replica it holds.
mod common;

use axum::http::StatusCode;
use axum::Router;
use common::*;
use serde_json::{json, Value};
use std::future::Future;
use std::path::{Path, PathBuf};
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};
use thoth_engine::config::VectorConfig;
use thoth_engine::fs::{FaultFs, Fs, RealFs};
use thoth_engine::vector::kmeans::Rng;
use thoth_format::Codebook;
use thoth_server::catalog::{Catalog, CodebookVersion, Collection};
use thoth_server::coordinator::Coordinator;
use thoth_server::transport::{Faults, InMemoryNetwork};
use uuid::Uuid;

const CLUSTER_KEY: &str = "cluster-key-for-tests";
const DIMS: usize = 8;
/// The lists of every Codebook: few, so that probing one leaves out some nearest neighbours.
const LISTS: u32 = 8;

/// A Node: its Coordinator and its API port.
struct Node {
    coordinator: Arc<Coordinator>,
    api: Router,
}

/// What a test sets of a Node's vector configuration, over [`node`]'s.
type Tune<'a> = &'a dyn Fn(&mut VectorConfig);

/// A Codebook trained from a sample of `n` vectors once the Shards hold as many.
fn sample(n: u32) -> impl Fn(&mut VectorConfig) {
    move |v| v.training_sample_vectors = n
}

/// A Node over `dir` on `network`, its files through `fs`: Packs sealed and Segments built
/// within a tenth of a second, and a Codebook of [`LISTS`] lists, looked at every fifth of a
/// second; then `tune`d.
fn node(fs: Arc<dyn Fs>, dir: &Path, network: &Arc<InMemoryNetwork>, tune: Tune) -> Node {
    let mut config = config(dir);
    config.server.request_deadline = Duration::from_secs(5);
    config.server.cluster_key_file = dir.join("cluster.key");
    std::fs::write(&config.server.cluster_key_file, CLUSTER_KEY).unwrap();
    config.engine.log.seal_age = Duration::from_millis(100);
    config.engine.log.maintenance_interval = Duration::from_millis(50);
    let v = &mut config.engine.vector;
    (v.ivf_list_count, v.max_ivf_lists) = (LISTS, LISTS);
    (v.nprobe, v.max_nprobe) = (LISTS, LISTS);
    v.trainer_interval = Duration::from_millis(200);
    tune(v);
    config.validate().unwrap();
    let coordinator = Coordinator::open_on(fs, &config, Arc::clone(network)).unwrap();
    Node {
        api: thoth_server::http::router(Arc::clone(&coordinator)),
        coordinator,
    }
}

/// Nodes over `dirs` on `network`, their files through `fs`, the first the Leader and the
/// others joined to it, once each holds the same Catalog.
fn cluster(
    network: &Arc<InMemoryNetwork>,
    dirs: &[tempfile::TempDir],
    (fs, tune): (impl Fn(usize) -> Arc<dyn Fs>, Tune),
) -> Vec<Node> {
    let nodes: Vec<Node> = (dirs.iter().enumerate())
        .map(|(at, d)| node(fs(at), d.path(), network, tune))
        .collect();
    let address = nodes[0].coordinator.node_id().to_string();
    for node in &nodes[1..] {
        runtime()
            .block_on(node.coordinator.join(address.clone()))
            .unwrap();
    }
    same(&nodes);
    nodes
}

fn dirs(n: usize) -> Vec<tempfile::TempDir> {
    (0..n).map(|_| tempfile::tempdir().unwrap()).collect()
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

/// Creates `vectors`, of `shards` Shards and one vector field, through `node`, again until it
/// answers 201 as a client does after a 503 or 504; returns it as the Catalog holds it.
fn create(nodes: &[Node], shards: u32) -> Collection {
    create_replicated(nodes, shards, 1)
}

/// [`create`], of `replicas` Replicas of each Shard.
fn create_replicated(nodes: &[Node], shards: u32, replicas: u32) -> Collection {
    let mut decl = json!({
        "name": "vectors",
        "shards": shards,
        "fields": { "embedding": { "vector": { "dims": DIMS, "metric": "l2" } } }
    });
    if replicas > 1 {
        decl["replicas"] = json!(replicas);
    }
    let body = decl.to_string();
    let start = Instant::now();
    loop {
        let create = call(&nodes[0].api, "POST", COLLECTIONS, &body);
        let (status, answer) = runtime().block_on(create);
        if status == StatusCode::CREATED {
            break;
        }
        assert!(start.elapsed() < Duration::from_secs(120), "{answer}");
    }
    same(nodes).collection(1, "vectors").unwrap().clone()
}

/// Writes `documents`, each a Primary key and its vector, as one batch through `node`.
fn write(node: &Node, documents: &[(String, Vec<f32>)]) {
    let documents: Vec<Value> = (documents.iter())
        .map(|(pk, v)| json!({ "pk": pk, "fields": {}, "vectors": { "embedding": v } }))
        .collect();
    let body = json!({ "documents": documents }).to_string();
    let path = format!("{COLLECTIONS}/vectors/documents");
    let (status, answer) = runtime().block_on(call(&node.api, "POST", &path, &body));
    assert_eq!(status, StatusCode::OK, "{answer}");
}

/// A value from `rng` within `range` of 0.
fn noise(rng: &mut Rng, range: f32) -> f32 {
    (rng.below(2_001) as f32 - 1_000.0) / 1_000.0 * range
}

/// The Codebook version the Catalog of every Node names for `vectors`' one vector definition,
/// with that Catalog's Collection, once there is one.
fn named(nodes: &[Node]) -> (Arc<Catalog>, Collection, CodebookVersion) {
    named_from(nodes, 1)
}

/// [`named`], once it is version `from` or above.
fn named_from(nodes: &[Node], from: u64) -> (Arc<Catalog>, Collection, CodebookVersion) {
    let start = Instant::now();
    loop {
        let catalog = same(nodes);
        let c = catalog.collection(1, "vectors").unwrap().clone();
        if let Some(named) = c.codebooks.values().next().filter(|n| n.version >= from) {
            assert_eq!(c.codebooks.len(), 1, "{c:?}");
            let named = named.clone();
            return (catalog, c, named);
        }
        assert!(start.elapsed() < Duration::from_secs(120), "{c:?}");
        std::thread::sleep(Duration::from_millis(50));
    }
}

/// The field id of `embedding` in `c`.
fn field(c: &Collection) -> u16 {
    c.field_ids.as_ref().unwrap()["embedding"]
}

/// Where Node `dir` keeps the file of the Codebook version `named` of `c`.
fn file_of(dir: &Path, c: &Collection, named: &CodebookVersion) -> PathBuf {
    let definition = c.vector_definitions()[0].definition_id();
    let name = format!("{definition}-{}.cbk", named.version);
    dir.join("codebooks").join(c.id.to_string()).join(name)
}

/// Waits until each Node holds open every Replica of `c` placed on it, each on the Codebook
/// version `named`, of its hash; returns that Codebook.
fn everywhere(nodes: &[Node], c: &Collection, named: &CodebookVersion) -> Codebook {
    let start = Instant::now();
    loop {
        let mut installed = Vec::new();
        let mut opened = true;
        for node in nodes {
            let here = node.coordinator.node_id();
            let placed = (c.shards.iter()).filter(|s| s.hosted_on(here));
            let replicas = node.coordinator.replicas(c.id);
            opened &= replicas.len() == placed.count();
            for replica in replicas {
                let index = replica.vector(field(c)).unwrap();
                installed.push(index.codebook().ok().flatten());
            }
        }
        let on = |cb: &Option<Arc<Codebook>>| {
            cb.as_ref().is_some_and(|cb| {
                let file = cb.encode().unwrap();
                (cb.version(), *blake3::hash(&file).as_bytes()) == (named.version, named.hash)
            })
        };
        if opened && installed.iter().all(on) {
            return Codebook::clone(installed[0].as_ref().unwrap());
        }
        let versions: Vec<_> = installed
            .iter()
            .map(|c| c.as_ref().map(|c| c.version()))
            .collect();
        assert!(
            start.elapsed() < Duration::from_secs(120),
            "{versions:?}, not v{}",
            named.version
        );
        std::thread::sleep(Duration::from_millis(50));
    }
}

/// Squared L2 distance.
fn l2(a: &[f32], b: &[f32]) -> f32 {
    a.iter().zip(b).map(|(x, y)| (x - y) * (x - y)).sum()
}

/// thoth-ng-yyyx.22: exactly one Node trains a Collection's Codebook and the Catalog says which;
/// it samples the Shards on the other Nodes; the version and its file's hash are one Catalog
/// change; every Replica on every Node ends on that version.
#[test]
fn one_node_trains_a_collection_s_codebook_from_every_node_s_shards_and_every_replica_installs_it()
{
    global_telemetry();
    let network = InMemoryNetwork::new(0, Faults::default());
    let dirs = dirs(3);
    let nodes = cluster(&network, &dirs, (|_| Arc::new(RealFs), &sample(64)));
    // A Shard on each Node; each Shard's vectors lie about a point of their own, far from the
    // others', so a Codebook trained from one Shard alone has no list by the others. 28 a Shard:
    // two Shards hold fewer than the 64 a training waits for (a Batch's Pack counts a record or
    // two more), so it waits for the third.
    let c = create(&nodes, 3);
    let centre =
        |at: usize| -> Vec<f32> { (0..DIMS).map(|d| f32::from(d == at) * 100.0).collect() };
    let mut rng = Rng::new(7);
    let mut held = [0; 3];
    let documents: Vec<(String, Vec<f32>)> = (0..)
        .map(|i| format!("doc-{i}"))
        .filter(|pk| {
            let at = c.shard_of(pk.as_bytes());
            held[at] += 1;
            held[at] <= 28
        })
        .take(3 * 28)
        .map(|pk| {
            let at = c.shard_of(pk.as_bytes());
            let v = centre(at).into_iter().map(|x| x + noise(&mut rng, 1.0));
            (pk, v.collect())
        })
        .collect();
    write(&nodes[1], &documents);

    // The Node holding the Primary Replica of Shard 1 trains it, and the Catalog names it.
    let (catalog, c, named) = named(&nodes);
    let trainer = catalog.trainer(&c).unwrap();
    assert_eq!(Some(trainer), c.shards[0].primary_replica);
    assert_eq!(named.node, trainer);
    // The version and the hash of the trainer's file are one change of the Collection.
    let t = (nodes.iter())
        .position(|n| n.coordinator.node_id() == trainer)
        .unwrap();
    let trained = std::fs::read(file_of(dirs[t].path(), &c, &named)).unwrap();
    assert_eq!(
        (*blake3::hash(&trained).as_bytes(), trained.len() as u64),
        (named.hash, named.bytes)
    );
    assert_eq!(named.version, 1);

    // Every Replica on every Node ends on that version, from the file each Node copied: the
    // trainer's, byte for byte.
    let codebook = everywhere(&nodes, &c, &named);
    for dir in &dirs {
        assert_eq!(
            std::fs::read(file_of(dir.path(), &c, &named)).unwrap(),
            trained
        );
    }
    // The trainer sampled the Shards of the other Nodes: a list lies by each Shard's point.
    assert_eq!(codebook.nlist(), LISTS);
    for (at, s) in c.shards.iter().enumerate() {
        let near = (0..codebook.nlist()).any(|l| l2(codebook.centroid(l), &centre(at)) < 25.0);
        assert!(near, "no list by Shard {}", s.shard_id);
    }
    // Nothing else trained one: the Catalog changes no more, and names that one version.
    std::thread::sleep(Duration::from_secs(1));
    assert_eq!(same(&nodes).collection(1, "vectors").unwrap(), &c);
}

/// thoth-ng-6xc9.2: a Secondary Replica installs the Codebook version the Catalog names, as
/// every Replica does: from the file its Node copies, the trainer's byte for byte.
#[test]
fn each_secondary_replica_installs_the_codebook_version_the_catalog_names() {
    global_telemetry();
    let network = InMemoryNetwork::new(0, Faults::default());
    let dirs = dirs(2);
    let nodes = cluster(&network, &dirs, (|_| Arc::new(RealFs), &sample(64)));
    // One Shard, on both Nodes: its Primary Replica on one, a Secondary Replica on the other.
    let c = create_replicated(&nodes, 1, 2);
    let s = &c.shards[0];
    let secondary = s.secondary_replicas().next().unwrap();
    let mut rng = Rng::new(7);
    let documents: Vec<(String, Vec<f32>)> = (0..80)
        .map(|i| {
            let v = (0..DIMS).map(|d| d as f32 + noise(&mut rng, 1.0));
            (format!("doc-{i}"), v.collect())
        })
        .collect();
    write(&nodes[0], &documents);
    let (catalog, c, named) = named(&nodes);
    assert_eq!(catalog.trainer(&c), s.primary_replica);
    // The Secondary Replica's Node holds the trainer's file, and its Replica that version.
    everywhere(&nodes, &c, &named);
    let at = (nodes.iter())
        .position(|n| n.coordinator.node_id() == secondary)
        .unwrap();
    let file = std::fs::read(file_of(dirs[at].path(), &c, &named)).unwrap();
    assert_eq!(*blake3::hash(&file).as_bytes(), named.hash);
    let held = nodes[at].coordinator.replicas(c.id);
    let role = held[0].shard.replica().role;
    assert_eq!(role, thoth_engine::manifest::ReplicaRole::SecondaryReplica);
}

/// thoth-ng-yyyx.22: a Node down while its Collection's Codebook is trained installs the version
/// the Catalog names once it returns.
#[test]
fn a_node_down_while_the_codebook_is_trained_installs_its_version_when_it_returns() {
    global_telemetry();
    let network = InMemoryNetwork::new(0, Faults::default());
    let dirs = dirs(3);
    let mut nodes = cluster(&network, &dirs, (|_| Arc::new(RealFs), &sample(64)));
    let c = create(&nodes, 3);
    // A Node that does not train it, nor started the cluster, stops; two of three voters stay.
    let catalog = same(&nodes);
    let trainer = catalog.trainer(&c).unwrap();
    let down = (1..3)
        .find(|at| nodes[*at].coordinator.node_id() != trainer)
        .unwrap();
    let down_id = nodes[down].coordinator.node_id();
    let at_down = (c.shards.iter())
        .position(|s| s.placement.contains(&down_id))
        .unwrap();
    stop(nodes.remove(down));
    // Documents of the Shards up only: the one down is left out of the sample.
    let mut rng = Rng::new(11);
    let documents: Vec<(String, Vec<f32>)> = (0..400)
        .map(|i| format!("doc-{i}"))
        .filter(|pk| c.shard_of(pk.as_bytes()) != at_down)
        .map(|pk| (pk, (0..DIMS).map(|_| noise(&mut rng, 10.0)).collect()))
        .collect();
    write(&nodes[0], &documents);
    let (_, c, named) = named(&nodes);
    everywhere(&nodes, &c, &named);
    assert!(!file_of(dirs[down].path(), &c, &named).exists());

    // It returns, copies the file and installs the version on its Replica.
    nodes.insert(
        down,
        node(Arc::new(RealFs), dirs[down].path(), &network, &sample(64)),
    );
    everywhere(&nodes, &c, &named);
    let copied = std::fs::read(file_of(dirs[down].path(), &c, &named)).unwrap();
    assert_eq!(*blake3::hash(&copied).as_bytes(), named.hash);
}

/// thoth-ng-yyyx.54: once the Node that trained a Collection's Codebook is lost for good, a Node
/// that missed the version copies it from another Node that installed it. The trainer cannot be
/// removed: it holds the Primary Replica of the lowest Shard, and no Move hands one over yet
/// (thoth-ng-yyyx.30); so it stops and is cut off from every Node, as a lost Node is.
#[test]
fn a_node_that_missed_the_codebook_copies_it_from_another_node_once_the_trainer_is_lost() {
    trainer_lost_then_copied(|network, trainer, others| {
        for other in others {
            network.partition(&trainer.to_string(), &other.to_string());
        }
    });
}

/// thoth-ng-oj9f: the trainer lost still takes calls and answers none, as a Node lost over TCP
/// can, where each call waits 30 s, 8 times in a row: a Node that missed the version gives it up
/// after about the request deadline (5 s here), since another Node follows, and installs the
/// version copied from that one within seconds of its return.
#[test]
fn a_node_that_missed_the_codebook_gives_up_on_a_lost_trainer_that_answers_nothing_within_seconds()
{
    let took = trainer_lost_then_copied(|network, trainer, _| {
        let nothing = |_: Vec<u8>| -> Pin<Box<dyn Future<Output = Vec<u8>> + Send>> {
            Box::pin(std::future::pending())
        };
        network.wrap(&trainer.to_string(), |_| Arc::new(nothing));
    });
    assert!(took < Duration::from_secs(30), "{took:?}");
}

/// A Node down while a Collection's Codebook is trained returns once the trainer is stopped and
/// lost as `lose` makes it lost (on `network`, the trainer, the other Nodes); returns how long
/// after its return every Replica holds the version named.
fn trainer_lost_then_copied(lose: impl Fn(&InMemoryNetwork, Uuid, &[Uuid])) -> Duration {
    global_telemetry();
    let network = InMemoryNetwork::new(0, Faults::default());
    let dirs = dirs(3);
    let mut nodes = cluster(&network, &dirs, (|_| Arc::new(RealFs), &sample(64)));
    let c = create(&nodes, 3);
    let ids: Vec<_> = nodes.iter().map(|n| n.coordinator.node_id()).collect();
    let trainer = same(&nodes).trainer(&c).unwrap();
    // A Node that does not train it, nor started the cluster, is down while it is trained.
    let down = (1..3).find(|at| ids[*at] != trainer).unwrap();
    let at_down = (c.shards.iter())
        .position(|s| s.placement.contains(&ids[down]))
        .unwrap();
    stop(nodes.remove(down));
    let mut rng = Rng::new(13);
    let documents: Vec<(String, Vec<f32>)> = (0..400)
        .map(|i| format!("doc-{i}"))
        .filter(|pk| c.shard_of(pk.as_bytes()) != at_down)
        .map(|pk| (pk, (0..DIMS).map(|_| noise(&mut rng, 10.0)).collect()))
        .collect();
    write(&nodes[0], &documents);
    let (_, c, named) = named(&nodes);
    assert_eq!(named.node, trainer);
    everywhere(&nodes, &c, &named);

    // The trainer is lost for good: stopped, and lost to every Node, so nothing of it is
    // served. The Node down returns, while one other Node holds the version.
    let t = (nodes.iter())
        .position(|n| n.coordinator.node_id() == trainer)
        .unwrap();
    stop(nodes.remove(t));
    let others: Vec<Uuid> = ids.iter().copied().filter(|id| *id != trainer).collect();
    lose(&network, trainer, &others);
    let returned = Instant::now();
    nodes.push(node(
        Arc::new(RealFs),
        dirs[down].path(),
        &network,
        &sample(64),
    ));
    everywhere(&nodes, &c, &named);
    let took = returned.elapsed();
    let copied = std::fs::read(file_of(dirs[down].path(), &c, &named)).unwrap();
    assert_eq!(*blake3::hash(&copied).as_bytes(), named.hash);
    for node in nodes {
        stop(node);
    }
    took
}

/// The Primary keys of the ten nearest to `query` of `vectors`, probing `nprobe` lists: a
/// search through the first of `nodes`, its rerank one call to each other Node holding some of
/// the best candidates; `None` while a Shard has not indexed all it holds.
fn nearest(nodes: &[Node], query: &[f32], nprobe: u32) -> Option<Vec<String>> {
    let vector = json!({ "field": "embedding", "values": query, "nprobe": nprobe });
    let body = json!({ "vector": vector, "top_k": 10 }).to_string();
    let path = format!("{COLLECTIONS}/vectors/search");
    let (status, found) = runtime().block_on(call(&nodes[0].api, "POST", &path, &body));
    assert_eq!(status, StatusCode::OK, "{found}");
    let freshness = found["freshness"].as_array().unwrap();
    if (freshness.iter()).any(|f| f["indexed_seq"] != f["committed_seq"]) {
        return None;
    }
    let hits = found["hits"].as_array().unwrap().iter();
    Some(hits.map(|h| h["pk"].as_str().unwrap().to_owned()).collect())
}

/// Whether every Segment of every Replica of `c` on `nodes` has lists built against version
/// `named`.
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

/// The mean recall at 10 of `n` Nodes holding a Collection of three Shards and the documents of
/// `seed`, probing two lists of [`LISTS`] against probing them all.
fn recall(n: usize, seed: u64) -> f64 {
    let network = InMemoryNetwork::new(0, Faults::default());
    let dirs = dirs(n);
    // Trained from 500 of the 600 vectors, so from every Shard in either run: two Shards hold
    // about 400.
    let nodes = cluster(&network, &dirs, (|_| Arc::new(RealFs), &sample(500)));
    create(&nodes, 3);
    // 600 vectors about 16 points, the queries about the vectors.
    let mut rng = Rng::new(seed);
    let centres: Vec<Vec<f32>> = (0..16)
        .map(|_| (0..DIMS).map(|_| noise(&mut rng, 10.0)).collect())
        .collect();
    let documents: Vec<(String, Vec<f32>)> = (0..600)
        .map(|i| {
            let centre = &centres[rng.below(16) as usize];
            let v = centre.iter().map(|x| x + noise(&mut rng, 2.0)).collect();
            (format!("doc-{i}"), v)
        })
        .collect();
    let queries: Vec<Vec<f32>> = (0..100)
        .map(|_| {
            let (_, v) = &documents[rng.below(600) as usize];
            v.iter().map(|x| x + noise(&mut rng, 1.0)).collect()
        })
        .collect();
    write(&nodes[0], &documents);
    let (_, c, named) = named(&nodes);
    everywhere(&nodes, &c, &named);
    let start = Instant::now();
    loop {
        let searched: Option<Vec<(Vec<String>, Vec<String>)>> = (queries.iter())
            .map(|q| {
                let probed = nearest(&nodes, q, 2)?;
                Some((probed, nearest(&nodes, q, LISTS)?))
            })
            .collect();
        if let Some(searched) = searched.filter(|_| lists_built(&nodes, &c, &named)) {
            let found = |(probed, all): &(Vec<String>, Vec<String>)| {
                probed.iter().filter(|k| all.contains(k)).count() as f64 / all.len() as f64
            };
            return searched.iter().map(found).sum::<f64>() / searched.len() as f64;
        }
        assert!(start.elapsed() < Duration::from_secs(120), "never indexed");
        std::thread::sleep(Duration::from_millis(100));
    }
}

/// thoth-ng-yyyx.22: vector search recall on a spread Collection matches the same Collection,
/// of the same documents, on one Node.
#[test]
fn vector_search_recall_on_a_spread_collection_matches_the_same_collection_on_one_node() {
    global_telemetry();
    let (spread, one) = (recall(3, 5), recall(1, 5));
    assert!(spread > 0.9 && one > 0.9, "spread {spread}, one Node {one}");
    assert!(
        (spread - one).abs() <= 0.05,
        "spread {spread}, one Node {one}"
    );
}

/// Two Nodes holding a Shard each of a Collection, the Node that trains its Codebook when
/// `trainer` and the other when not cut at the next hit of the crash point `point`; then that
/// Node restarts on what the cut left. Each Replica ends on the one version the Catalog names,
/// and no Replica on another.
fn train_cut_then_restart(trainer: bool, point: &str) {
    let what = format!("the trainer: {trainer}, cut at {point}");
    let network = InMemoryNetwork::new(0, Faults::default());
    let dirs = dirs(2);
    let faults: Vec<Arc<FaultFs>> = (0..2)
        .map(|_| Arc::new(FaultFs::new(unsynced_fs())))
        .collect();
    let mut nodes = cluster(&network, &dirs, (|at| faults[at].clone(), &sample(64)));
    let c = create(&nodes, 2);
    let trains = same(&nodes).trainer(&c).unwrap();
    let cut = (nodes.iter())
        .position(|n| (n.coordinator.node_id() == trains) == trainer)
        .unwrap();
    let fault = &faults[cut];
    fault.arm_crash_point_at(point, fault.crash_point_hits(point) + 1);
    let mut rng = Rng::new(3);
    let documents: Vec<(String, Vec<f32>)> = (0..200)
        .map(|i| {
            (
                format!("doc-{i}"),
                (0..DIMS).map(|_| noise(&mut rng, 10.0)).collect(),
            )
        })
        .collect();
    write(&nodes[0], &documents);
    let start = Instant::now();
    while !fault.crashed() {
        assert!(start.elapsed() < Duration::from_secs(60), "{what}: not cut");
        std::thread::sleep(Duration::from_millis(10));
    }
    stop(nodes.remove(cut));
    nodes.insert(
        cut,
        node(fault.recover(), dirs[cut].path(), &network, &sample(64)),
    );
    let (_, c, named) = named(&nodes);
    everywhere(&nodes, &c, &named);
    assert_eq!(named.node, trains, "{what}");
    for dir in &dirs {
        let file = std::fs::read(file_of(dir.path(), &c, &named)).unwrap();
        assert_eq!(*blake3::hash(&file).as_bytes(), named.hash, "{what}");
    }
    for node in nodes {
        stop(node);
    }
}

/// thoth-ng-yyyx.22: a cut at each step from the training to the last install, on the Node that
/// trains or on the other, is finished once the Node restarts.
#[test]
fn a_codebook_cut_at_each_step_on_either_node_ends_on_one_version_once_the_node_restarts() {
    global_telemetry();
    // The trainer's steps: its file's write, its Raft log's write of the change, and the install
    // on its Replica; the other's: its Raft log's write of the change, its copy of the file, and
    // the install on its Replica. One cluster at a time, as the create's and the drop's.
    let trainer = [
        "codebook_file.synced",
        "codebook_file.renamed",
        "codebook_file.dir_synced",
        "catalog.synced",
        "catalog.dir_synced",
        "codebook.synced",
    ];
    let other = [
        "catalog.synced",
        "file_copy.synced",
        "file_copy.renamed",
        "codebook.synced",
    ];
    for point in trainer {
        train_cut_then_restart(true, point);
    }
    for point in other {
        train_cut_then_restart(false, point);
    }
}

/// A first Codebook of 4 lists from a sample of 48 vectors; the list-count schedule wants 8
/// once the Collection's Shards hold 64 entries together.
fn growing(v: &mut VectorConfig) {
    (v.training_sample_vectors, v.ivf_list_count, v.nprobe) = (48, 4, 4);
}

/// Documents of Primary keys `{prefix}-0`, `{prefix}-1` and on, `counts[at]` of them for Shard
/// `at` of `c`, each a vector `vector` gives for its Shard.
fn spread(
    c: &Collection,
    prefix: &str,
    counts: &[usize],
    mut vector: impl FnMut(usize) -> Vec<f32>,
) -> Vec<(String, Vec<f32>)> {
    let mut held = vec![0; counts.len()];
    (0..)
        .map(|i| format!("{prefix}-{i}"))
        .filter(|pk| {
            let at = c.shard_of(pk.as_bytes());
            held[at] += 1;
            held[at] <= counts[at]
        })
        .take(counts.iter().sum())
        .map(|pk| {
            let v = vector(c.shard_of(pk.as_bytes()));
            (pk, v)
        })
        .collect()
}

/// Waits until every Segment of every Replica `nodes` hold has lists built against `named`.
fn built(nodes: &[Node], c: &Collection, named: &CodebookVersion) {
    let start = Instant::now();
    while !lists_built(nodes, c, named) {
        assert!(start.elapsed() < Duration::from_secs(120), "never built");
        std::thread::sleep(Duration::from_millis(50));
    }
}

/// Searches `vectors` through `api` for the ten nearest to the origin until `done`, each
/// answered with ten; returns how many it made.
fn search_until(api: &Router, done: &AtomicBool) -> usize {
    let vector = json!({ "field": "embedding", "values": vec![0.0f32; DIMS] });
    let body = json!({ "vector": vector, "top_k": 10 }).to_string();
    let path = format!("{COLLECTIONS}/vectors/search");
    let mut searched = 0;
    while !done.load(Ordering::Relaxed) {
        let (status, found) = runtime().block_on(call(api, "POST", &path, &body));
        assert_eq!(status, StatusCode::OK, "{found}");
        assert_eq!(found["hits"].as_array().unwrap().len(), 10, "{found}");
        searched += 1;
    }
    searched
}

/// thoth-ng-yyyx.39: the list-count schedule counts the entries of every Shard of the Collection
/// on every Node, as each tells them: a Shard on each of three Nodes, 25 entries a Shard, 75
/// together schedule 8 lists where one Node's or two Nodes' Shards schedule 4. The trainer
/// alone retrains, once; every Replica moves to the new version while searches answer
/// throughout; each Node keeps the new version's file, the trainer's, and the old one's no more.
#[test]
fn the_trainer_retrains_once_on_the_entries_of_every_node_and_every_replica_moves_while_searches_answer(
) {
    global_telemetry();
    let network = InMemoryNetwork::new(0, Faults::default());
    let dirs = dirs(3);
    let nodes = cluster(&network, &dirs, (|_| Arc::new(RealFs), &growing));
    let c = create(&nodes, 3);
    let mut rng = Rng::new(17);
    let mut vector = |_: usize| -> Vec<f32> { (0..DIMS).map(|_| noise(&mut rng, 10.0)).collect() };
    write(&nodes[0], &spread(&c, "first", &[18; 3], &mut vector));
    let (catalog, c, first) = named(&nodes);
    let trainer = catalog.trainer(&c).unwrap();
    assert_eq!(
        (first.version, everywhere(&nodes, &c, &first).nlist()),
        (1, 4)
    );

    let done = Arc::new(AtomicBool::new(false));
    let (api, stop_searching) = (nodes[0].api.clone(), Arc::clone(&done));
    let searches = std::thread::spawn(move || search_until(&api, &stop_searching));
    write(&nodes[0], &spread(&c, "more", &[7; 3], &mut vector));
    let (_, c, second) = named_from(&nodes, 2);
    assert_eq!((second.version, second.node), (2, trainer));
    assert_eq!(everywhere(&nodes, &c, &second).nlist(), 8);
    built(&nodes, &c, &second);
    done.store(true, Ordering::Relaxed);
    assert!(searches.join().unwrap() > 0);

    // Once: the Catalog changes no more.
    std::thread::sleep(Duration::from_secs(1));
    assert_eq!(same(&nodes).collection(1, "vectors").unwrap(), &c);
    let t = (nodes.iter())
        .position(|n| n.coordinator.node_id() == trainer)
        .unwrap();
    let trained = std::fs::read(file_of(dirs[t].path(), &c, &second)).unwrap();
    let start = Instant::now();
    for dir in &dirs {
        assert_eq!(
            std::fs::read(file_of(dir.path(), &c, &second)).unwrap(),
            trained
        );
        while file_of(dir.path(), &c, &first).exists() {
            assert!(start.elapsed() < Duration::from_secs(60), "v1 kept");
            std::thread::sleep(Duration::from_millis(50));
        }
    }
}

/// thoth-ng-yyyx.39: with the trainer down no Node retrains, though the Shards up alone now
/// schedule 8 lists, and each Replica up keeps the version named and builds against it; once
/// the trainer returns it retrains, and every Replica moves to the new version.
#[test]
fn with_the_trainer_down_no_node_retrains_and_once_it_returns_every_replica_moves() {
    global_telemetry();
    let network = InMemoryNetwork::new(0, Faults::default());
    let dirs = dirs(3);
    let mut nodes = cluster(&network, &dirs, (|_| Arc::new(RealFs), &growing));
    let c = create(&nodes, 3);
    let mut rng = Rng::new(19);
    let mut vector = |_: usize| -> Vec<f32> { (0..DIMS).map(|_| noise(&mut rng, 10.0)).collect() };
    write(&nodes[0], &spread(&c, "first", &[18; 3], &mut vector));
    let (catalog, c, first) = named(&nodes);
    everywhere(&nodes, &c, &first);
    let trainer = catalog.trainer(&c).unwrap();
    let t = (nodes.iter())
        .position(|n| n.coordinator.node_id() == trainer)
        .unwrap();
    stop(nodes.remove(t));
    // 36 more to each Shard up: 108 together without the trainer's.
    let counts: Vec<usize> = (c.shards.iter())
        .map(|s| {
            if s.placement.contains(&trainer) {
                0
            } else {
                36
            }
        })
        .collect();
    write(&nodes[0], &spread(&c, "more", &counts, &mut vector));
    built(&nodes, &c, &first);
    std::thread::sleep(Duration::from_secs(2));
    let (_, now, named) = named(&nodes);
    assert_eq!(named, first);
    everywhere(&nodes, &now, &first);

    nodes.insert(
        t,
        node(Arc::new(RealFs), dirs[t].path(), &network, &growing),
    );
    let (_, c, second) = named_from(&nodes, 2);
    assert_eq!((second.version, second.node), (2, trainer));
    assert_eq!(everywhere(&nodes, &c, &second).nlist(), 8);
    for node in nodes {
        stop(node);
    }
}

/// Two Nodes holding a Shard each of a Collection on its first Codebook, the trainer cut at the
/// next hit of the crash point `point` as it retrains for the Collection's growth. While it is
/// cut, the Catalog names the first version and the other Node's Replica holds it; once it
/// restarts, every Replica ends on the next version the Catalog names.
fn retrain_cut_then_restart(point: &str) {
    let network = InMemoryNetwork::new(0, Faults::default());
    let dirs = dirs(2);
    let faults: Vec<Arc<FaultFs>> = (0..2)
        .map(|_| Arc::new(FaultFs::new(unsynced_fs())))
        .collect();
    let mut nodes = cluster(&network, &dirs, (|at| faults[at].clone(), &growing));
    let c = create(&nodes, 2);
    let mut rng = Rng::new(23);
    let mut vector = |_: usize| -> Vec<f32> { (0..DIMS).map(|_| noise(&mut rng, 10.0)).collect() };
    write(&nodes[0], &spread(&c, "first", &[25; 2], &mut vector));
    let (catalog, c, first) = named(&nodes);
    everywhere(&nodes, &c, &first);
    let trainer = catalog.trainer(&c).unwrap();
    let cut = (nodes.iter())
        .position(|n| n.coordinator.node_id() == trainer)
        .unwrap();
    let fault = &faults[cut];
    fault.arm_crash_point_at(point, fault.crash_point_hits(point) + 1);
    write(&nodes[0], &spread(&c, "more", &[10; 2], &mut vector));
    let start = Instant::now();
    while !fault.crashed() {
        assert!(
            start.elapsed() < Duration::from_secs(60),
            "{point}: not cut"
        );
        std::thread::sleep(Duration::from_millis(10));
    }
    let other = &nodes[1 - cut..2 - cut];
    std::thread::sleep(Duration::from_secs(1));
    let named = other[0].coordinator.catalog();
    let now = named.collection(1, "vectors").unwrap();
    assert_eq!(
        now.codebooks.values().collect::<Vec<_>>(),
        [&first],
        "{point}"
    );
    everywhere(other, now, &first);

    stop(nodes.remove(cut));
    nodes.insert(
        cut,
        node(fault.recover(), dirs[cut].path(), &network, &growing),
    );
    let (_, c, second) = named_from(&nodes, 2);
    assert_eq!((second.version, second.node), (2, trainer), "{point}");
    everywhere(&nodes, &c, &second);
    for dir in &dirs {
        let file = std::fs::read(file_of(dir.path(), &c, &second)).unwrap();
        assert_eq!(*blake3::hash(&file).as_bytes(), second.hash, "{point}");
    }
    for node in nodes {
        stop(node);
    }
}

/// thoth-ng-yyyx.39: a cut of the trainer between a retrain and the Catalog change naming it, in
/// the file's write or the change's Raft log write, leaves no Node on a version the Catalog
/// does not name, and is finished once the trainer restarts.
#[test]
fn a_trainer_cut_between_a_retrain_and_the_catalog_change_leaves_no_node_on_an_unnamed_version() {
    global_telemetry();
    let points = [
        "codebook_file.synced",
        "codebook_file.renamed",
        "codebook_file.dir_synced",
        "catalog.synced",
    ];
    for point in points {
        retrain_cut_then_restart(point);
    }
}

/// thoth-ng-yyyx.39: new vectors that drift from the Collection's Codebook on the Nodes that do
/// not train it retrain it: those Nodes tell, and the trainer trains the next version, the list
/// count fixed and nothing lost. Drift is judged from 24 new vectors on, more than a Shard's
/// first ones, so the trainer's own Node never judges it. (Its sample may miss the new vectors:
/// the drift is measured as a Segment's lists are written, before the Segment is published, as
/// on one Engine; at these few vectors, that is most of them.)
#[test]
fn new_vectors_that_drift_on_the_other_nodes_retrain_the_collection_s_codebook() {
    global_telemetry();
    let network = InMemoryNetwork::new(0, Faults::default());
    let dirs = dirs(3);
    let drifting = |v: &mut VectorConfig| {
        (v.training_sample_vectors, v.drift_min_vectors) = (48, 24);
    };
    let nodes = cluster(&network, &dirs, (|_| Arc::new(RealFs), &drifting));
    let c = create(&nodes, 3);
    let mut rng = Rng::new(29);
    let mut near =
        |centre: f32| -> Vec<f32> { (0..DIMS).map(|_| centre + noise(&mut rng, 1.0)).collect() };
    write(&nodes[0], &spread(&c, "first", &[20; 3], |_| near(0.0)));
    let (catalog, c, first) = named(&nodes);
    everywhere(&nodes, &c, &first);
    let trainer = catalog.trainer(&c).unwrap();
    let counts: Vec<usize> = (c.shards.iter())
        .map(|s| {
            if s.placement.contains(&trainer) {
                0
            } else {
                40
            }
        })
        .collect();
    // Built against the first version, the first vectors drift nowhere.
    built(&nodes, &c, &first);
    std::thread::sleep(Duration::from_secs(1));
    assert_eq!(named(&nodes).2, first);
    write(&nodes[0], &spread(&c, "far", &counts, |_| near(100.0)));
    let (_, c, second) = named_from(&nodes, 2);
    assert_eq!((second.version, second.node), (2, trainer));
    everywhere(&nodes, &c, &second);
}

/// The directories named `indexes` under `dir`: a Replica's derived files, its Codebooks among
/// them.
fn indexes_under(dir: &Path) -> Vec<PathBuf> {
    let mut found = Vec::new();
    for entry in std::fs::read_dir(dir).unwrap() {
        let path = entry.unwrap().path();
        match (path.is_dir(), path.ends_with("indexes")) {
            (true, true) => found.push(path),
            (true, false) => found.extend(indexes_under(&path)),
            _ => {}
        }
    }
    found
}

/// thoth-ng-yyyx.39: a Codebook lost on a Node that does not train it (its Replica's derived
/// files gone) is told to the trainer, which trains the next version for every Node: the Node
/// that lost it cannot install the version it lost again.
#[test]
fn a_codebook_lost_on_a_node_that_does_not_train_it_is_retrained_for_every_node() {
    global_telemetry();
    let network = InMemoryNetwork::new(0, Faults::default());
    let dirs = dirs(3);
    let mut nodes = cluster(&network, &dirs, (|_| Arc::new(RealFs), &sample(48)));
    let c = create(&nodes, 3);
    let mut rng = Rng::new(31);
    let vector = |_: usize| -> Vec<f32> { (0..DIMS).map(|_| noise(&mut rng, 10.0)).collect() };
    write(&nodes[0], &spread(&c, "first", &[20; 3], vector));
    let (catalog, c, first) = named(&nodes);
    everywhere(&nodes, &c, &first);
    let trainer = catalog.trainer(&c).unwrap();
    let lost = (1..3)
        .find(|at| nodes[*at].coordinator.node_id() != trainer)
        .unwrap();
    stop(nodes.remove(lost));
    let indexes = indexes_under(&dirs[lost].path().join("collections"));
    assert!(!indexes.is_empty());
    for dir in indexes {
        std::fs::remove_dir_all(&dir).unwrap();
        std::fs::create_dir(&dir).unwrap();
    }
    let returned = node(Arc::new(RealFs), dirs[lost].path(), &network, &sample(48));
    nodes.insert(lost, returned);
    let (_, c, second) = named_from(&nodes, 2);
    assert_eq!((second.version, second.node), (2, trainer));
    everywhere(&nodes, &c, &second);
    for node in nodes {
        stop(node);
    }
}

/// The name of the shard op `request` asks for, if it is one.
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

/// The shard ops `op` that `nodes` are sent from now on, counted together as they arrive.
fn count(network: &InMemoryNetwork, nodes: &[&Node], op: &'static str) -> Arc<AtomicUsize> {
    let counted = Arc::new(AtomicUsize::new(0));
    for node in nodes {
        let count = Arc::clone(&counted);
        network.wrap(&node.coordinator.node_id().to_string(), move |inner| {
            Arc::new(move |request: Vec<u8>| {
                if shard_op(&request).as_deref() == Some(op) {
                    count.fetch_add(1, Ordering::Relaxed);
                }
                inner(request)
            })
        });
    }
    counted
}

/// `nodes` but the one that trains `c`'s Codebooks.
fn others<'a>(nodes: &'a [Node], c: &Collection) -> Vec<&'a Node> {
    let trainer = same(nodes).trainer(c).unwrap();
    let other = nodes.iter().filter(|n| n.coordinator.node_id() != trainer);
    other.collect()
}

/// thoth-ng-8x4o: once every Replica holds the version named and has built its lists, an idle
/// spread Collection's trainer asks its Shards what they hold less and less often, from one ask
/// a look (200 ms) to one every 64: over 6.4 s, at most about six asks where one a look would be
/// 32, each a call to each of the two other Nodes.
#[test]
fn an_idle_collection_s_trainer_asks_its_shards_what_they_hold_less_and_less_often() {
    global_telemetry();
    let network = InMemoryNetwork::new(0, Faults::default());
    let dirs = dirs(3);
    let nodes = cluster(&network, &dirs, (|_| Arc::new(RealFs), &sample(48)));
    let c = create(&nodes, 3);
    let mut rng = Rng::new(37);
    let vector = |_: usize| -> Vec<f32> { (0..DIMS).map(|_| noise(&mut rng, 10.0)).collect() };
    write(&nodes[0], &spread(&c, "first", &[20; 3], vector));
    let (_, c, first) = named(&nodes);
    everywhere(&nodes, &c, &first);
    built(&nodes, &c, &first);
    let asked = count(&network, &others(&nodes, &c), "VectorHeld");
    std::thread::sleep(Duration::from_millis(6_400));
    let asked = asked.load(Ordering::Relaxed);
    assert!(asked <= 2 * 8, "{asked} asks of the other Nodes");
    assert_eq!(named(&nodes).2, first);
}

/// thoth-ng-8x4o: a training that fails backs off as the Engine's trainer's does, though the
/// Shards keep changing, so the trainer asks them what they hold at each look: documents
/// without a vector, which the Shards count but give no sample of, are written all along, and
/// in the 5 s from its first try the trainer samples the other Nodes' Shards at most then and
/// after waits of 0.2, 0.4, 0.8 and 1.6 s (the next waits 3.2 s), where it would sample them at
/// each look: the waits start from the Node's `vector.trainer_interval` (thoth-ng-yyyx.63).
#[test]
fn a_failing_training_backs_off_before_sampling_the_shards_again() {
    global_telemetry();
    let network = InMemoryNetwork::new(0, Faults::default());
    let dirs = dirs(3);
    let nodes = cluster(&network, &dirs, (|_| Arc::new(RealFs), &sample(48)));
    let c = create(&nodes, 3);
    let sampled = count(&network, &others(&nodes, &c), "SampleVectors");
    let path = format!("{COLLECTIONS}/vectors/documents");
    let (started, mut first_try) = (Instant::now(), None);
    for batch in 0.. {
        let documents: Vec<Value> = (0..6)
            .map(|i| json!({ "pk": format!("no-vector-{batch}-{i}"), "fields": {} }))
            .collect();
        let body = json!({ "documents": documents }).to_string();
        // They only keep the Shards changing: one a loaded machine answers 503, 504 or 429 is
        // left out.
        let (status, answer) = runtime().block_on(call(&nodes[0].api, "POST", &path, &body));
        let retryable = [503, 504, 429].contains(&status.as_u16());
        assert!(status == StatusCode::OK || retryable, "{answer}");
        if first_try.is_none() && sampled.load(Ordering::Relaxed) > 0 {
            first_try = Some(Instant::now());
        }
        if first_try.is_some_and(|at| at.elapsed() > Duration::from_secs(5)) {
            break;
        }
        assert!(started.elapsed() < Duration::from_secs(120), "never tried");
        std::thread::sleep(Duration::from_millis(100));
    }
    let sampled = sampled.load(Ordering::Relaxed);
    assert!(sampled <= 2 * 5, "{sampled} samples of the other Nodes");
    let c = same(&nodes).collection(1, "vectors").unwrap().clone();
    assert!(c.codebooks.is_empty(), "{c:?}");
}

/// thoth-ng-yyyx.63: the Node that would train a Collection's first Codebook, holding the
/// Primary Replica of its lowest Shard, is lost for good before it names one: once the Leader
/// counts it down, the Node holding the Primary Replica of the next lowest Shard stands in,
/// trains the first version from the Shards it reaches and names it, and every Replica left
/// installs it, no Primary Replica having moved.
#[test]
fn a_trainer_lost_before_its_first_codebook_is_stood_in_for_by_the_next_shard_s_primary() {
    global_telemetry();
    let network = InMemoryNetwork::new(0, Faults::default());
    let dirs = dirs(3);
    let mut nodes = cluster(&network, &dirs, (|_| Arc::new(RealFs), &sample(48)));
    let c = create(&nodes, 3);
    let trainer = same(&nodes).trainer(&c).unwrap();
    let lowest = (c.shards.iter()).position(|s| s.primary_replica == Some(trainer));
    let lowest = lowest.unwrap();
    let at = (nodes.iter()).position(|n| n.coordinator.node_id() == trainer);
    stop(nodes.remove(at.unwrap()));
    network.stop(&trainer.to_string());
    // Until the Leader counts the trainer down, and it alone, before any Node holds vectors to
    // stand in with: a Leader just elected counts down each Node it has not heard from yet, so
    // the last Shard's Node, leading, would stand in for the next Shard's.
    let start = Instant::now();
    let only_trainer = Some(std::collections::BTreeSet::from([trainer]));
    while runtime().block_on(nodes[0].coordinator.down()) != only_trainer {
        assert!(
            start.elapsed() < Duration::from_secs(120),
            "trainer not counted down"
        );
        std::thread::sleep(Duration::from_millis(10));
    }
    let counts: Vec<usize> = (0..3).map(|at| if at == lowest { 0 } else { 30 }).collect();
    let mut rng = Rng::new(53);
    let vector = |_: usize| -> Vec<f32> { (0..DIMS).map(|_| noise(&mut rng, 10.0)).collect() };
    write(&nodes[0], &spread(&c, "first", &counts, vector));
    let (catalog, c, first) = named(&nodes);
    let next = (c.shards.iter())
        .filter(|s| s.primary_replica != Some(trainer))
        .min_by_key(|s| s.shard_id);
    assert_eq!(
        (first.version, Some(first.node)),
        (1, next.unwrap().primary_replica)
    );
    assert_eq!(
        catalog.trainer(&c),
        Some(trainer),
        "a Primary Replica moved"
    );
    everywhere(&nodes, &c, &first);
    for node in nodes {
        stop(node);
    }
}

/// A spread Collection of three Shards, one on each of three Nodes, on its first Codebook
/// version, every Replica holding it: the Nodes, their directories, the Collection and the
/// version.
fn trained(
    network: &Arc<InMemoryNetwork>,
    seed: u64,
) -> (
    Vec<Node>,
    Vec<tempfile::TempDir>,
    Collection,
    CodebookVersion,
) {
    let dirs = dirs(3);
    let nodes = cluster(network, &dirs, (|_| Arc::new(RealFs), &sample(48)));
    let c = create(&nodes, 3);
    let mut rng = Rng::new(seed);
    let vector = |_: usize| -> Vec<f32> { (0..DIMS).map(|_| noise(&mut rng, 10.0)).collect() };
    write(&nodes[0], &spread(&c, "first", &[20; 3], vector));
    let (_, c, first) = named(&nodes);
    everywhere(&nodes, &c, &first);
    (nodes, dirs, c, first)
}

/// thoth-ng-q7wx: a Codebook lost on a Secondary Replica is told to the trainer, which trains
/// the next version for every Replica: the Replica that lost it cannot install the version it
/// lost again. A Move of a Shard between the two Nodes that do not train, held at its catch-up
/// (its source refuses to hand over), gives its destination a Secondary Replica, whose derived
/// files go while the destination is down.
#[test]
fn a_codebook_lost_on_a_secondary_replica_is_retrained_for_every_replica() {
    global_telemetry();
    let network = InMemoryNetwork::new(0, Faults::default());
    let (mut nodes, dirs, c, first) = trained(&network, 43);
    let trainer = same(&nodes).trainer(&c).unwrap();
    let ids: Vec<Uuid> = nodes.iter().map(|n| n.coordinator.node_id()).collect();
    let mut others = (0..3).filter(|at| ids[*at] != trainer);
    let (from, to) = (others.next().unwrap(), others.next().unwrap());
    let shard = (c.shards.iter())
        .find(|s| s.primary_replica == Some(ids[from]))
        .unwrap()
        .shard_id;
    network.wrap(&ids[from].to_string(), |inner| {
        Arc::new(
            move |request: Vec<u8>| match shard_op(&request).as_deref() {
                Some("HandOver") => Box::pin(async { Vec::new() }),
                _ => inner(request),
            },
        )
    });
    let start_move = nodes[0].coordinator.start_move(c.id, shard, ids[to]);
    runtime().block_on(start_move).unwrap();
    let start = Instant::now();
    loop {
        let catalog = same(&nodes);
        let now = catalog.collection(1, "vectors").unwrap();
        let s = now.shards.iter().find(|s| s.shard_id == shard).unwrap();
        let replicas = nodes[to].coordinator.replicas(c.id);
        let open = replicas.iter().any(|r| r.identity.shard_id == shard);
        if s.hosted_on(ids[to]) && s.primary_replica == Some(ids[from]) && open {
            break;
        }
        assert!(start.elapsed() < Duration::from_secs(120), "{s:?}");
        std::thread::sleep(Duration::from_millis(50));
    }

    stop(nodes.remove(to));
    let root = (dirs[to].path().join("collections"))
        .join(c.id.to_string())
        .join(format!("shard-{shard}"));
    let indexes = indexes_under(&root);
    assert!(!indexes.is_empty());
    for dir in indexes {
        std::fs::remove_dir_all(&dir).unwrap();
        std::fs::create_dir(&dir).unwrap();
    }
    nodes.insert(
        to,
        node(Arc::new(RealFs), dirs[to].path(), &network, &sample(48)),
    );
    let (_, c, second) = named_from(&nodes, 2);
    assert_eq!((second.version, second.node), (2, trainer));
    assert!(second.version > first.version);
    everywhere(&nodes, &c, &second);
    for node in nodes {
        stop(node);
    }
}

/// thoth-ng-q7wx: an alter that drops a Collection's vector field removes the files of its
/// Codebook versions from every Node, as the Catalog drops its entry, the Collection kept.
#[test]
fn an_alter_that_drops_a_vector_field_removes_its_codebook_files_from_every_node() {
    global_telemetry();
    let network = InMemoryNetwork::new(0, Faults::default());
    let (nodes, dirs, c, first) = trained(&network, 47);
    for dir in &dirs {
        assert!(file_of(dir.path(), &c, &first).exists());
    }
    let (path, body) = (
        format!("{COLLECTIONS}/vectors"),
        json!({ "drop_fields": ["embedding"] }).to_string(),
    );
    let start = Instant::now();
    loop {
        let (status, answer) = runtime().block_on(call(&nodes[0].api, "PATCH", &path, &body));
        if status == StatusCode::OK {
            break;
        }
        assert!(start.elapsed() < Duration::from_secs(120), "{answer}");
    }
    let now = same(&nodes).collection(1, "vectors").unwrap().clone();
    assert!(now.codebooks.is_empty(), "{now:?}");
    for dir in &dirs {
        while file_of(dir.path(), &c, &first).exists() {
            assert!(start.elapsed() < Duration::from_secs(120), "a file kept");
            std::thread::sleep(Duration::from_millis(50));
        }
    }
}

/// Node `lost` of `nodes` is lost for good: stopped, and its address answers nothing. Returns the
/// Nodes left, once Shard `at` of `c` is reset onto Node `onto` through the first of them, made
/// again while refused, until the Leader counts the lost Node down (clustering design section
/// 13.4).
fn lose_then_reset(
    network: &InMemoryNetwork,
    mut nodes: Vec<Node>,
    lost: usize,
    (c, at, onto): (&Collection, usize, Uuid),
) -> Vec<Node> {
    let lost = nodes.remove(lost);
    let id = lost.coordinator.node_id();
    stop(lost);
    network.stop(&id.to_string());
    let shard = c.shards[at].shard_id;
    let start = Instant::now();
    loop {
        let reset = nodes[0].coordinator.reset_shard(c.id, shard, onto, true);
        let answer = runtime().block_on(reset);
        let catalog = same(&nodes);
        let placed = &catalog.collection(1, "vectors").unwrap().shards[at].placement;
        if *placed == [onto].into() {
            return nodes;
        }
        assert!(start.elapsed() < Duration::from_secs(120), "{answer:?}");
        std::thread::sleep(Duration::from_millis(100));
    }
}

/// thoth-ng-yyyx.86: the Node that trained a Collection's Codebook, the only one placed on it, is
/// lost for good, and its one Shard is reset onto a survivor, which no Node can give the version
/// the Catalog names. The reset Shard serves vector writes and searches, exact over Segments
/// without lists; it is the lowest Shard's Primary Replica, so its Node trains, and once it holds
/// a sample's vectors trains the next version, which it installs.
#[test]
fn a_shard_reset_after_every_node_holding_its_codebook_was_lost_serves_and_trains_the_next_version()
{
    reset_after_its_codebook_was_lost(|_, _| {});
}

/// thoth-ng-yyyx.94: as yyyx.86's, but once the Shard is reset the lost Node's address takes calls
/// and answers none, as a Node lost over TCP can, still in the cluster and counted down by the
/// Leader: a copy of the version from it would wait 8 calls of 30 s at each look. The trainer
/// skips the Node the Leader counts down, and names the next version within seconds of its Shard
/// holding a sample. The address goes silent after the reset, which a process that takes the
/// connection refuses (PL7): over TCP, a connection a dropping address never makes refuses no
/// reset and still holds each call of a copy its 30 s.
#[test]
fn a_reset_shard_s_trainer_trains_the_next_version_at_once_while_the_lost_node_that_held_it_answers_nothing(
) {
    let took = reset_after_its_codebook_was_lost(|network, lost| {
        let nothing = |_: Vec<u8>| -> Pin<Box<dyn Future<Output = Vec<u8>> + Send>> {
            Box::pin(std::future::pending())
        };
        let key = Some(blake3::hash(CLUSTER_KEY.as_bytes()));
        network
            .keyed(key)
            .serve(&lost.to_string(), Arc::new(nothing));
    });
    assert!(took < Duration::from_secs(30), "{took:?}");
}

/// The Node that trained a Collection's Codebook, the only one placed on it, lost for good, its one
/// Shard reset onto a survivor, then `silence` befalls its address (on `network`, the lost Node):
/// the Shard serves vector writes and searches, then trains the next version; returns how long
/// after it holds a sample's vectors the Catalog names that version.
fn reset_after_its_codebook_was_lost(silence: impl Fn(&Arc<InMemoryNetwork>, Uuid)) -> Duration {
    global_telemetry();
    let network = InMemoryNetwork::new(0, Faults::default());
    let dirs = dirs(3);
    let nodes = cluster(&network, &dirs, (|_| Arc::new(RealFs), &sample(48)));
    let c = create(&nodes, 1);
    let mut rng = Rng::new(43);
    let mut vector = |_: usize| -> Vec<f32> { (0..DIMS).map(|_| noise(&mut rng, 10.0)).collect() };
    write(&nodes[0], &spread(&c, "before", &[60], &mut vector));
    let (catalog, c, first) = named(&nodes);
    everywhere(&nodes, &c, &first);
    let ids: Vec<Uuid> = nodes.iter().map(|n| n.coordinator.node_id()).collect();
    let lost = (ids.iter()).position(|id| c.shards[0].hosted_on(*id));
    let lost = lost.unwrap();
    assert_eq!(catalog.trainer(&c), Some(ids[lost]));
    for (at, dir) in dirs.iter().enumerate() {
        assert_eq!(file_of(dir.path(), &c, &first).exists(), at == lost);
    }

    let onto = ids[(lost + 1) % 3];
    let nodes = lose_then_reset(&network, nodes, lost, (&c, 0, onto));
    silence(&network, ids[lost]);
    let after = spread(&c, "after", &[60], &mut vector);
    let found = |(pk, v): &(String, Vec<f32>)| {
        let start = Instant::now();
        loop {
            if let Some(found) = nearest(&nodes, v, LISTS).filter(|f| !f.is_empty()) {
                assert_eq!(&found[0], pk);
                return found.len();
            }
            assert!(start.elapsed() < Duration::from_secs(120), "{pk} not found");
            std::thread::sleep(Duration::from_millis(50));
        }
    };
    write(&nodes[0], &after[..1]);
    assert_eq!(found(&after[0]), 1);
    write(&nodes[0], &after[1..]);
    let sampled = Instant::now();
    let (_, c, second) = named_from(&nodes, first.version + 1);
    let took = sampled.elapsed();
    assert_eq!((second.version, second.node), (first.version + 1, onto));
    everywhere(&nodes, &c, &second);
    built(&nodes, &c, &second);
    assert_eq!(found(&after[59]), 10);
    for node in nodes {
        stop(node);
    }
    took
}

/// thoth-ng-yyyx.86: the Node that trained a Collection's Codebook is lost for good, and its
/// Shard, the lowest, is reset onto a Node that holds none of the Collection, nor the file: that
/// Node, training now, copies the version the Catalog names from the Node holding the other Shard
/// and installs it, and nothing retrains.
#[test]
fn a_shard_reset_onto_a_node_without_its_codebook_installs_the_version_named_from_a_survivor() {
    global_telemetry();
    let network = InMemoryNetwork::new(0, Faults::default());
    let dirs = dirs(3);
    let nodes = cluster(&network, &dirs, (|_| Arc::new(RealFs), &sample(48)));
    let c = create(&nodes, 2);
    let mut rng = Rng::new(47);
    let vector = |_: usize| -> Vec<f32> { (0..DIMS).map(|_| noise(&mut rng, 10.0)).collect() };
    write(&nodes[0], &spread(&c, "before", &[30, 30], vector));
    let (catalog, c, first) = named(&nodes);
    everywhere(&nodes, &c, &first);
    let ids: Vec<Uuid> = nodes.iter().map(|n| n.coordinator.node_id()).collect();
    let trainer = catalog.trainer(&c).unwrap();
    let lowest = (c.shards.iter()).position(|s| s.primary_replica == Some(trainer));
    let lowest = lowest.unwrap();
    let lost = ids.iter().position(|id| *id == trainer).unwrap();
    let onto = (ids.iter()).position(|id| !c.shards.iter().any(|s| s.hosted_on(*id)));
    let onto = onto.unwrap();
    assert!(!file_of(dirs[onto].path(), &c, &first).exists());

    let nodes = lose_then_reset(&network, nodes, lost, (&c, lowest, ids[onto]));
    let (catalog, c, now) = named(&nodes);
    assert_eq!(now, first);
    assert_eq!(catalog.trainer(&c), Some(ids[onto]));
    everywhere(&nodes, &c, &first);
    let copied = std::fs::read(file_of(dirs[onto].path(), &c, &first)).unwrap();
    assert_eq!(*blake3::hash(&copied).as_bytes(), first.hash);
    std::thread::sleep(Duration::from_secs(1));
    assert_eq!(same(&nodes).collection(1, "vectors").unwrap(), &c);
    for node in nodes {
        stop(node);
    }
}

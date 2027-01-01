//! A replicated Shard's Replication group started anew under the next Shard incarnation by an
//! operator (thoth-ng-5eyq.26.10; INVARIANTS.md RS12; replication design section 9, "Lossy
//! recovery under a new Shard incarnation"): from one survivor, which keeps its state, or from
//! nothing, as a reset does, on a Node that removes its own; then given the Replicas its
//! Collection asks. Nodes in one process, on one in-memory network, each over its own data
//! directory.
//!
//! And a Node that starts with no Leader of the Catalog reached: on the Catalog it applied
//! (thoth-ng-5eyq.101), or, its committed position lost, on one of before what it holds, where it
//! removes nothing and opens nothing it gave up until it has caught up (thoth-ng-5eyq.104).
//!
//! And a Move begun again to a Node that holds the copy of one aborted, the Shard reset in between
//! or not (thoth-ng-5eyq.108).
mod common;

use axum::http::StatusCode;
use axum::Router;
use ciborium::Value as Cbor;
use common::*;
use openraft::async_runtime::WatchReceiver;
use serde_json::{json, Value};
use std::collections::BTreeSet;
use std::future::Future;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Condvar, Mutex};
use std::time::{Duration, Instant};
use thoth_engine::fs::{FaultFs, Fs, FsError, FsFile, RealFs};
use thoth_engine::log::ShardIdentity;
use thoth_engine::manifest::DeleteJobState;
use thoth_replication::group::{incarnation_of, Replica};
use thoth_server::catalog::{Collection, ShardRange, StartedFrom};
use thoth_server::config::Config;
use thoth_server::coordinator::{ApiError, Coordinator};
use thoth_server::shard_service::{Holding, ShardClient};
use thoth_server::transport::{Faults, Handler, InMemoryNetwork};
use tracing::field::Field;
use tracing::subscriber::Interest;
use tracing_subscriber::layer::{Context, Layer, SubscriberExt};
use uuid::Uuid;

struct Node {
    coordinator: Arc<Coordinator>,
    api: Router,
}

impl Node {
    fn id(&self) -> Uuid {
        self.coordinator.node_id()
    }

    /// Shard 1 of Collection `kept` as its Catalog has it.
    fn shard(&self) -> ShardRange {
        let catalog = self.coordinator.catalog();
        catalog.collection(1, "kept").unwrap().shards[0].clone()
    }
}

fn node_config(dir: &Path) -> Config {
    let mut config = config(dir);
    config.server.request_deadline = Duration::from_secs(20);
    config.server.max_collections_per_tenant = 8;
    config.engine.log.seal_age = Duration::from_millis(100);
    config.engine.log.maintenance_interval = Duration::from_millis(50);
    // A Delete job, a document a chunk, can be cut short.
    config.engine.visibility.delete_chunk_keys = 1;
    config.engine.visibility.index_wait = Duration::ZERO;
    // A Confirmation expires within a test.
    config.server.search_freshness_bound = Duration::from_secs(3);
    config.server.search_probe_interval = Duration::from_millis(200);
    config.server.search_clock_margin = Duration::from_millis(100);
    config.server.cluster_key_file = dir.join("cluster.key");
    std::fs::write(&config.server.cluster_key_file, "cluster-key-for-tests").unwrap();
    config.validate().unwrap();
    config
}

fn up(dir: &Path, network: &Arc<InMemoryNetwork>) -> Node {
    up_on(Arc::new(RealFs), dir, network)
}

/// [`up`], its files through `fs`.
fn up_on(fs: Arc<dyn Fs>, dir: &Path, network: &Arc<InMemoryNetwork>) -> Node {
    up_as(fs, &node_config(dir), network)
}

fn up_as(fs: Arc<dyn Fs>, config: &Config, network: &Arc<InMemoryNetwork>) -> Node {
    let coordinator = Coordinator::open_on(fs, config, Arc::clone(network));
    let coordinator = coordinator.unwrap();
    Node {
        api: thoth_server::http::router(Arc::clone(&coordinator)),
        coordinator,
    }
}

fn stop(network: &InMemoryNetwork, node: Node) {
    network.stop(&node.id().to_string());
    let Node {
        mut coordinator,
        api,
    } = node;
    drop(api);
    let start = Instant::now();
    while let Err(held) = Arc::try_unwrap(coordinator).map(drop) {
        coordinator = held;
        assert!(start.elapsed() < Duration::from_secs(60), "still held");
        std::thread::sleep(Duration::from_millis(10));
    }
}

fn until(within: Duration, what: &str, mut done: impl FnMut() -> bool) {
    let start = Instant::now();
    while !done() {
        assert!(start.elapsed() < within, "{what}");
        std::thread::sleep(Duration::from_millis(20));
    }
}

/// `call` again until it answers one of `answers`: that answer.
fn answered<F: Future<Output = (StatusCode, Value)>>(
    answers: &[StatusCode],
    mut call: impl FnMut() -> F,
) -> (StatusCode, Value) {
    let start = Instant::now();
    loop {
        let (status, answer) = runtime().block_on(call());
        if answers.contains(&status) {
            return (status, answer);
        }
        let waited = start.elapsed();
        assert!(waited < Duration::from_secs(120), "{status}: {answer}");
        std::thread::sleep(Duration::from_millis(50));
    }
}

fn path(i: u64) -> String {
    format!("{COLLECTIONS}/kept/documents/pk-{i}")
}

fn write(node: &Node, i: u64) {
    write_as(node, i, &format!("op-{}", Uuid::now_v7()));
}

/// [`write`] under Op id `op`: its answer.
fn write_as(node: &Node, i: u64, op: &str) -> Value {
    let doc = json!({ "fields": { "title": format!("kept {i}"), "year": 2000 + i } }).to_string();
    let (path, op) = (path(i), [("Op-Id", op)]);
    let put = || call_with(&node.api, "PUT", &path, &op, &doc);
    answered(&[StatusCode::OK], put).1
}

/// Whether a get of `pk-{i}` through `node` finds it, once answered.
fn found(node: &Node, i: u64) -> bool {
    let path = path(i);
    let answers = [StatusCode::OK, StatusCode::NOT_FOUND];
    answered(&answers, || call(&node.api, "GET", &path, "")).0 == StatusCode::OK
}

fn running(node: &Node, identity: ShardIdentity) -> Option<Arc<Replica>> {
    let running = node.coordinator.groups().running_replicas();
    (running.into_iter().find(|(i, _)| *i == identity)).map(|(_, r)| r)
}

/// The Node of `nodes` whose Replica leads the group, by openraft's metrics.
fn led(nodes: &[Node], identity: ShardIdentity) -> usize {
    let mut at = None;
    until(Duration::from_secs(60), "no Primary Replica", || {
        at = nodes.iter().position(|n| {
            running(n, identity).is_some_and(|r| {
                let m = r.raft().metrics().borrow_watched().clone();
                m.running_state.is_ok() && m.current_leader == Some(m.id)
            })
        });
        at.is_some()
    });
    at.unwrap()
}

/// `count` Nodes of one cluster, the first leading the Catalog.
fn joined(count: usize) -> (Arc<InMemoryNetwork>, Vec<tempfile::TempDir>, Vec<Node>) {
    joined_on(real(count))
}

fn real(count: usize) -> Vec<Arc<dyn Fs>> {
    (0..count)
        .map(|_| Arc::new(RealFs) as Arc<dyn Fs>)
        .collect()
}

/// [`joined`], a Node's files through each of `fs`.
fn joined_on(fs: Vec<Arc<dyn Fs>>) -> (Arc<InMemoryNetwork>, Vec<tempfile::TempDir>, Vec<Node>) {
    let network = InMemoryNetwork::new(0, Faults::default());
    let dirs: Vec<_> = fs.iter().map(|_| tempfile::tempdir().unwrap()).collect();
    let nodes: Vec<Node> = (dirs.iter().zip(fs))
        .map(|(d, fs)| up_on(fs, d.path(), &network))
        .collect();
    let first = nodes[0].id().to_string();
    for node in &nodes[1..] {
        runtime()
            .block_on(node.coordinator.join(first.clone()))
            .unwrap();
    }
    (network, dirs, nodes)
}

/// Collection `kept` made on `nodes`, of `shards` Shards of `data` Data Replicas and `replicas`
/// Replicas each.
fn create(nodes: &[Node], (shards, data, replicas): (u32, u32, u32)) -> Collection {
    let decl = json!({
        "name": "kept", "shards": shards, "data_replicas": data, "search_replicas": replicas,
        "fields": { "title": { "text": {} }, "year": { "filter": true } }
    });
    let decl = decl.to_string();
    answered(&[StatusCode::CREATED], || {
        call(&nodes[0].api, "POST", COLLECTIONS, &decl)
    });
    let c = nodes[0].coordinator.catalog();
    c.collection(1, "kept").unwrap().clone()
}

/// `count` Nodes, and Collection `kept` on them, of one Shard of `data` Data Replicas and
/// `replicas` Replicas, holding documents 0 to 9, each Replica of it every one.
fn kept_on(
    count: usize,
    data: u32,
    replicas: u32,
) -> (
    Arc<InMemoryNetwork>,
    Vec<tempfile::TempDir>,
    Vec<Node>,
    Collection,
) {
    let (network, dirs, nodes) = joined(count);
    create(&nodes, (1, data, replicas));
    for i in 0..10 {
        write(&nodes[0], i);
    }
    until(Duration::from_secs(60), "the Nodes agree", || {
        let first = nodes[0].coordinator.catalog();
        nodes.iter().all(|n| n.coordinator.catalog() == first)
    });
    let c = nodes[0].coordinator.catalog();
    let c = c.collection(1, "kept").unwrap().clone();
    until(Duration::from_secs(60), "each Replica holds it all", || {
        alike(&nodes, &c, replicas as usize, 0..10)
    });
    (network, dirs, nodes, c)
}

/// Whether `count` of `nodes` run a Replica of `c`'s Shard, each holding exactly the documents
/// `held` of those numbered below 100.
fn alike(
    nodes: &[Node],
    c: &Collection,
    count: usize,
    held: impl IntoIterator<Item = u64>,
) -> bool {
    let held: BTreeSet<u64> = held.into_iter().collect();
    let replicas: Vec<_> = (nodes.iter())
        .filter_map(|n| running(n, c.identity(0)))
        .collect();
    replicas.len() == count
        && replicas.iter().all(|r| {
            r.shard().is_some_and(|s| {
                (0..100).all(|i| {
                    let found = s.get(format!("pk-{i}").as_bytes()).unwrap();
                    found.is_some() == held.contains(&i)
                })
            })
        })
}

fn shard_dir(dir: &tempfile::TempDir, c: &Collection) -> PathBuf {
    let collections = dir.path().join("collections");
    collections.join(c.id.to_string()).join("shard-1")
}

/// Node `node`'s admin port.
fn admin(node: &Node) -> Router {
    let started = thoth_server::admin::Started::default();
    let _ = started.set(Arc::clone(&node.coordinator));
    let telemetry = thoth_engine::telemetry::Telemetry::new();
    thoth_server::admin::router(started, telemetry)
}

/// Node `node`'s `/readyz`.
fn readyz(node: &Node) -> (StatusCode, Value) {
    runtime().block_on(call(&admin(node), "GET", "/readyz", ""))
}

/// The recovery of `c`'s Shard asked of `node`, the Nodes `lost` lost for good.
fn recover(node: &Node, c: &Collection, lost: &[Uuid], confirm: bool) -> (StatusCode, Value) {
    let path = format!("/cluster/collections/{}/shards/1/recover", c.id);
    let body = json!({ "lost": lost, "confirm": confirm }).to_string();
    runtime().block_on(call(&admin(node), "POST", &path, &body))
}

/// Why that recovery is refused, confirmed or not.
fn unrecovered(node: &Node, c: &Collection, lost: &[Uuid]) -> String {
    let refused = |confirm| {
        let (mut status, mut answer) = recover(node, c, lost, confirm);
        // Again while an election leaves no Leader to say which Nodes are down.
        until(Duration::from_secs(60), "a Leader", || {
            let said = answer["error"]["message"] != json!("no Leader answers");
            if !said {
                (status, answer) = recover(node, c, lost, confirm);
            }
            said
        });
        let told = (status, answer["error"]["code"].as_str());
        assert_eq!(
            told,
            (StatusCode::CONFLICT, Some("recovery_refused")),
            "{answer}"
        );
        answer["error"]["message"].as_str().unwrap().to_owned()
    };
    refused(false);
    refused(true)
}

/// The recovery confirmed, asked again while another change of the Collection refuses it, as a
/// Node's report or a Data Replica its group had placed.
fn confirmed(node: &Node, c: &Collection, lost: &[Uuid]) -> (StatusCode, Value) {
    loop {
        let (status, answer) = recover(node, c, lost, true);
        let why = answer["error"]["message"].as_str();
        if !why.is_some_and(|why| why.contains("changed at version")) {
            return (status, answer);
        }
    }
}

/// That recovery made.
fn recovered(node: &Node, c: &Collection, lost: &[Uuid]) -> Value {
    let (status, answer) = confirmed(node, c, lost);
    assert_eq!(status, StatusCode::OK, "{answer}");
    assert_eq!(answer["recovered"], json!(true), "{answer}");
    answer
}

/// Waits until the Catalog's Leader counts exactly `gone` down, as told through `node`.
fn counted_down(node: &Node, gone: &[Uuid]) {
    let gone: BTreeSet<Uuid> = gone.iter().copied().collect();
    until(Duration::from_secs(60), "counted down", || {
        runtime().block_on(node.coordinator.down()).as_ref() == Some(&gone)
    });
}

/// Takes the Node `id` out of `nodes`.
fn take(nodes: &mut Vec<Node>, id: Uuid) -> Node {
    nodes.remove(nodes.iter().position(|n| n.id() == id).unwrap())
}

fn of(nodes: &[Node], id: Uuid) -> &Node {
    nodes.iter().find(|n| n.id() == id).unwrap()
}

/// Waits until the Shard of `c` has `data` Data Replicas and `search_only` Search-only Replicas,
/// all in its group's committed Membership and all under Shard incarnation `under`, and its Nodes
/// are each ready.
fn restored(nodes: &[Node], c: &Collection, (data, search_only): (usize, usize), under: u64) {
    let identity = c.identity(0);
    let (start, mut told) = (Instant::now(), 0);
    until(Duration::from_secs(180), "its Replicas restored", || {
        // What holds it back, on a run that fails.
        if start.elapsed().as_secs() / 30 > told {
            told += 1;
            println!("after {:?}: {:?}", start.elapsed(), nodes[0].shard());
            for n in nodes {
                let raft = running(n, identity).map(|r| {
                    let m = r.raft().metrics().borrow_watched().clone();
                    (r.shard_incarnation(), m.to_string())
                });
                println!("{}: {raft:?} {}", n.id(), readyz(n).1);
            }
        }
        let s = nodes[0].shard();
        let placed = s.data_replicas.len() == data
            && s.search_only_replicas.len() == search_only
            && s.replacements.is_empty()
            && s.shard_incarnation == under;
        let runs: Vec<_> = nodes.iter().filter_map(|n| running(n, identity)).collect();
        let ids: BTreeSet<u128> = s.replica_ids().iter().map(Uuid::as_u128).collect();
        placed
            && runs.len() == data + search_only
            && runs.iter().all(|r| {
                let m = r.raft().metrics().borrow_watched().clone();
                let held = m.committed_membership_config.membership();
                let voters = held.voter_ids().count();
                r.shard_incarnation() == under
                    && incarnation_of(m.current_term) == under
                    && voters == data
                    && held.nodes().map(|(id, _)| *id).collect::<BTreeSet<_>>() == ids
            })
    });
    // One restarted meanwhile once its Data Replica knows that it caught up, by a probe or two.
    for node in nodes {
        until(Duration::from_secs(10), "ready", || {
            readyz(node).0 == StatusCode::OK
        });
    }
}

/// What a Node does with the state it holds as its Shard's group starts anew there is what the
/// Catalog records, its Node running as the change is made, or down and started again between
/// the change and its Replica's reopen: named the survivor, a Data Replica or the Search-only
/// Replica, it keeps every document; named the Node the group starts from nothing on, it removes
/// them. Either way it alone starts the group under the next Shard incarnation, the other Nodes
/// remove the state they hold of the one before, and the group is given back the Replicas its
/// Collection asks, which hold what it does, take new writes, and answer no message of before.
#[test]
fn a_node_keeps_or_removes_its_state_as_the_catalog_records_and_its_group_is_restored() {
    for (survivor, search_only, down) in [
        (true, false, true),
        (true, true, true),
        (false, false, true),
        (true, false, false),
        (false, true, false),
    ] {
        println!("survivor {survivor}, Search-only {search_only}, down {down}");
        let (network, dirs, mut nodes, c) = kept_on(4, 3, 4);
        // Its group starts under a Shard incarnation with others below it and above.
        let under = 3;
        // A file in each Shard directory of now, gone with it.
        let of_now = |dir: &tempfile::TempDir| shard_dir(dir, &c).join("of-before");
        for dir in &dirs {
            std::fs::write(of_now(dir), "").unwrap();
        }
        let identity = c.identity(0);
        let p = led(&nodes, identity);
        let holds = |n: &Node| c.shards[0].search_only_replicas.contains_key(&n.id());
        let k = (0..4).find(|k| *k != p && holds(&nodes[*k]) == search_only);
        let k = k.unwrap();
        let id = nodes[k].id();
        let from = match survivor {
            true => StartedFrom::Survivor { node: id },
            false => StartedFrom::Nothing { node: id },
        };
        let files = shard_dir(&dirs[k], &c);
        if down {
            let node = nodes.remove(k);
            stop(&network, node);
        }
        // Asked again while the Catalog elects another Leader, its Node the one stopped.
        until(Duration::from_secs(60), "the group started anew", || {
            let through = &nodes[usize::from(!down && k == 0)];
            let read = through
                .coordinator
                .catalog()
                .collection(1, "kept")
                .unwrap()
                .version;
            let asked = through
                .coordinator
                .start_group_anew((c.id, 1), read, under, from);
            match runtime().block_on(asked) {
                Ok(()) => !down,
                Err(ApiError::ClusterUnavailable(why)) => down && why.contains("starts anew"),
                other => panic!("{other:?}"),
            }
        });
        if down {
            assert!(files.join("docs").exists(), "its state is there still");
            nodes.insert(k, up(dirs[k].path(), &network));
        }
        // What a client finds once the Shard answers: from its first answer on.
        assert_eq!(found(&nodes[(k + 1) % 4], 3), survivor);
        write(&nodes[(k + 2) % 4], 20);
        restored(&nodes, &c, (3, 1), under);
        // Each other Node's state of before is gone from its disk, not only its Replica stopped;
        // its own only if named to start from nothing.
        for (n, dir) in dirs.iter().enumerate() {
            let kept = n == k && survivor;
            assert_eq!(of_now(dir).exists(), kept, "Node {n}, {k} named");
        }
        let kept: Vec<u64> = if survivor { (0..10).collect() } else { vec![] };
        until(Duration::from_secs(60), "each Replica holds it", || {
            alike(&nodes, &c, 4, kept.iter().copied().chain([20]))
        });
        for (n, node) in nodes.iter().enumerate() {
            assert_eq!(found(node, n as u64), survivor);
            assert!(found(node, 20));
        }
        let s = nodes[0].shard();
        assert_eq!(s.started_from, Some(from));
        assert_eq!(s.reset.is_some(), !survivor);

        // A message of its group sent again as under each other Shard incarnation: the first,
        // which is not written, one below its own and one above.
        let p = led(&nodes, identity);
        let sent = Arc::new(Mutex::new(None));
        let (keep, serving) = (Arc::clone(&sent), Arc::new(Mutex::new(None)));
        let served = Arc::clone(&serving);
        network.wrap(&nodes[p].id().to_string(), move |handler: Handler| {
            *served.lock().unwrap() = Some(Arc::clone(&handler));
            Arc::new(move |request: Vec<u8>| {
                if under_another(&request, 0).is_some() {
                    *keep.lock().unwrap() = Some(request.clone());
                }
                handler(request)
            })
        });
        until(Duration::from_secs(30), "no group message", || {
            sent.lock().unwrap().is_some()
        });
        let sent = sent.lock().unwrap().clone().unwrap();
        let handler = serving.lock().unwrap().clone().unwrap();
        for other in [0, under - 1, under + 1] {
            let answer = runtime().block_on(handler(under_another(&sent, other).unwrap()));
            let answer: Result<Cbor, String> = ciborium::from_reader(&answer[..]).unwrap();
            let refused = answer.unwrap_err();
            let why = format!("Shard incarnation {under}, not {other}");
            assert!(refused.contains(&why), "{refused}");
        }
        for node in nodes {
            stop(&network, node);
        }
    }
}

/// `request`, a Replication group's message sent under a later Shard incarnation than the first,
/// as one under `other`, which 0 leaves unwritten; none for any other request.
fn under_another(request: &[u8], other: u64) -> Option<Vec<u8>> {
    let Ok(Cbor::Map(mut call)) = ciborium::from_reader::<Cbor, _>(request) else {
        return None;
    };
    let (Cbor::Text(name), Cbor::Map(fields)) = call.first_mut()? else {
        return None;
    };
    let field = |(k, _): &(Cbor, Cbor)| k.as_text() == Some("shard_incarnation");
    let at = fields.iter().position(field)?;
    if name != "ShardGroup" {
        return None;
    }
    match other {
        0 => drop(fields.remove(at)),
        other => fields[at].1 = Cbor::Integer(other.into()),
    }
    let mut out = Vec::new();
    ciborium::into_writer(&Cbor::Map(call), &mut out).unwrap();
    Some(out)
}

/// Every Node up and every Replica's state lost, the Search-only Replica's too: nothing is left
/// to recover from, and the reset goes through onto a Node that held one, empty, asked first
/// with nothing changed; each Node removes what it held, and the Shard is restored.
#[test]
fn a_replicated_shard_every_replica_of_which_lost_its_state_is_reset_with_every_node_up() {
    let (network, dirs, nodes, c) = kept_on(4, 3, 4);
    let ids: Vec<Uuid> = nodes.iter().map(Node::id).collect();
    for node in nodes {
        stop(&network, node);
    }
    for dir in &dirs {
        std::fs::remove_dir_all(shard_dir(dir, &c).join("wal")).unwrap();
    }
    let nodes: Vec<Node> = dirs.iter().map(|d| up(d.path(), &network)).collect();
    let reset = |confirm| {
        let node = &nodes[1].coordinator;
        runtime().block_on(node.reset_shard(c.id, 1, ids[2], confirm))
    };
    // Once the Catalog has a Leader, and each Node told its Replica lost.
    let mut asked = None;
    until(Duration::from_secs(60), "no Replica to recover", || {
        let (_, answer) = recover(&nodes[1], &c, &[], true);
        let why = answer["error"]["message"].as_str().unwrap();
        why.contains("reset it, which opens it empty")
    });
    // A Leader counts a Node down until its first answer since that Leader's election.
    counted_down(&nodes[1], &[]);
    until(Duration::from_secs(60), "the reset's dry run", || {
        let answer = reset(false);
        if let Err(ApiError::ResetRefused(why)) = &answer {
            assert!(!why.contains("holds it"), "{why}");
        }
        asked = answer.ok();
        asked.is_some()
    });
    let asked = asked.unwrap();
    assert!(!asked.made && asked.lost.contains(&ids[2]), "{asked:?}");
    assert_eq!(nodes[1].shard().shard_incarnation, 0, "nothing changed");
    // Refused, changing nothing, where a Node's rebuild changed the Collection meanwhile, or a
    // Leader elected meanwhile has yet to hear from the Node named.
    let again = |why: &str| why.contains("changed at version") || why.ends_with("is down");
    until(Duration::from_secs(60), "the reset", || match reset(true) {
        Ok(reset) => reset.made && reset.node == ids[2],
        Err(ApiError::ResetRefused(why)) if again(&why) => false,
        // Made, and its Node slower to run it than the call waits.
        Err(ApiError::ClusterUnavailable(why)) => why.contains("starts anew"),
        other => panic!("{other:?}"),
    });
    assert!(!found(&nodes[0], 3), "empty");
    write(&nodes[3], 30);
    restored(&nodes, &c, (3, 1), 1);
    until(Duration::from_secs(60), "each Replica holds it", || {
        alike(&nodes, &c, 4, [30])
    });
    for node in nodes {
        stop(&network, node);
    }
}

/// A replicated Shard of two Data Replicas. Both serving, or one down and the other holding it,
/// a reset is refused, naming the Node that holds a copy, and changes nothing. The other's
/// state lost then, its group cannot take it back: it is listed not open, its Node not ready.
/// The reset goes through onto that very Node, which is ready again with no restart, and its
/// second Data Replica goes to a Node that is up, not to the one down. That one, returning with
/// the state it held, removes it.
#[test]
fn a_reset_is_refused_while_a_copy_is_left_and_readies_the_node_whose_replica_was_lost() {
    let (network, dirs, mut nodes, c) = kept_on(4, 2, 2);
    let ids: Vec<Uuid> = nodes.iter().map(Node::id).collect();
    let data: Vec<usize> = (0..4)
        .filter(|k| c.shards[0].data_replicas.contains(&ids[*k]))
        .collect();
    let [gone, lost] = data[..] else {
        panic!("{data:?}")
    };
    let through = (0..4).find(|k| !data.contains(k)).unwrap();
    let refused = |nodes: &[Node], through: usize, onto: Uuid| {
        let node = &nodes[through].coordinator;
        match runtime().block_on(node.reset_shard(c.id, 1, onto, true)) {
            Err(ApiError::ResetRefused(why)) => why,
            other => panic!("{other:?}"),
        }
    };
    let before = nodes[through].shard();
    let why = refused(&nodes, through, ids[through]);
    assert!(why.contains("holds it through entry"), "{why}");
    let holder = nodes.remove(gone);
    stop(&network, holder);
    let at = |k: usize| k - usize::from(k > gone);
    until(Duration::from_secs(60), "counted down", || {
        let down = runtime().block_on(nodes[at(through)].coordinator.down());
        down.is_some_and(|d| d == BTreeSet::from([ids[gone]]))
    });
    let why = refused(&nodes, at(through), ids[through]);
    assert!(why.contains(&ids[lost].to_string()), "{why}");
    let why = refused(&nodes, at(through), ids[gone]);
    assert!(why.contains("is down"), "{why}");
    assert_eq!(nodes[at(through)].shard(), before);

    let node = nodes.remove(at(lost));
    stop(&network, node);
    std::fs::remove_dir_all(shard_dir(&dirs[lost], &c).join("wal")).unwrap();
    nodes.insert(at(lost), up(dirs[lost].path(), &network));
    until(Duration::from_secs(60), "listed not open", || {
        let (status, ready) = readyz(&nodes[at(lost)]);
        status == StatusCode::SERVICE_UNAVAILABLE && ready["not_open"][0]["shard"] == json!(1)
    });
    until(Duration::from_secs(60), "the reset", || {
        let node = &nodes[at(through)].coordinator;
        match runtime().block_on(node.reset_shard(c.id, 1, ids[lost], true)) {
            Ok(reset) => reset.lost == BTreeSet::from([ids[gone], ids[lost]]),
            Err(ApiError::ClusterUnavailable(_)) => false,
            other => panic!("{other:?}"),
        }
    });
    let (status, ready) = readyz(&nodes[at(lost)]);
    assert_eq!(status, StatusCode::OK, "{ready}");
    assert!(!found(&nodes[at(lost)], 3), "empty");
    restored(&nodes, &c, (2, 0), 1);
    assert!(!nodes[0].shard().data_replicas.contains(&ids[gone]));
    write(&nodes[0], 40);

    assert!(shard_dir(&dirs[gone], &c).join("docs").exists());
    nodes.insert(gone, up(dirs[gone].path(), &network));
    until(Duration::from_secs(60), "its state removed", || {
        !shard_dir(&dirs[gone], &c).exists()
    });
    restored(&nodes, &c, (2, 0), 1);
    until(Duration::from_secs(60), "each Replica holds it", || {
        alike(&nodes, &c, 2, [40])
    });
    for node in nodes {
        stop(&network, node);
    }
}

/// Whether `request` is a Catalog append or snapshot, as the Catalog's Leader sends it.
fn catalog_append(request: &[u8]) -> bool {
    let Ok(Cbor::Map(call)) = ciborium::from_reader::<Cbor, _>(request) else {
        return false;
    };
    matches!(call.first(), Some((Cbor::Text(name), _)) if name == "Append" || name == "Snapshot")
}

/// A Replica of the group of before whose Node has not applied the change serves what one cut
/// off from its group does, while the group started anew from another takes new writes: no get
/// and no write; an unflagged search only while its last Confirmation, of before, is within the
/// Freshness bound, none of the group started anew renewing it; past it, a flagged answer to a
/// search that allows stale results, without the new writes. Its Node applying the change, it
/// goes, and the Node serves as any.
#[test]
fn a_replica_of_before_its_node_behind_the_catalog_serves_as_one_cut_off_from_its_group() {
    let (network, _dirs, nodes, c) = kept_on(4, 3, 4);
    let identity = c.identity(0);
    // Two Data Replicas on other Nodes than the first, which leads the Catalog.
    let data = |k: &usize| c.shards[0].data_replicas.contains(&nodes[*k].id());
    let mut held = (1..4).filter(data);
    let (behind, s) = (held.next().unwrap(), held.next().unwrap());
    // What it answers a search is what its index covers.
    until(Duration::from_secs(60), "its index covers it all", || {
        let shard = running(&nodes[behind], identity).unwrap().shard().unwrap();
        let covered = shard.pin().manifest().segment_coverage();
        covered >= shard.applied().unwrap().seq
    });
    let saved: Arc<Mutex<Option<Handler>>> = Arc::default();
    let keep = Arc::clone(&saved);
    network.wrap(&nodes[behind].id().to_string(), move |handler: Handler| {
        *keep.lock().unwrap() = Some(Arc::clone(&handler));
        Arc::new(move |request: Vec<u8>| match catalog_append(&request) {
            true => Box::pin(std::future::pending::<Vec<u8>>()),
            false => handler(request),
        })
    });
    let from = StartedFrom::Survivor {
        node: nodes[s].id(),
    };
    let asked = nodes[s]
        .coordinator
        .start_group_anew((c.id, 1), c.version, 1, from);
    runtime().block_on(asked).unwrap();
    let started = Instant::now();
    write(&nodes[s], 50);
    let search = |options: &str| {
        let mut asking = json!({ "text": { "query": "kept" }, "top_k": 50 });
        if !options.is_empty() {
            asking[options] = json!(true);
        }
        let (path, asking) = (format!("{COLLECTIONS}/kept/search"), asking.to_string());
        runtime().block_on(call(&nodes[behind].api, "POST", &path, &asking))
    };
    let replica = running(&nodes[behind], identity).expect("it runs still");
    assert_eq!(replica.shard_incarnation(), 0);
    // From its own Replica alone, no other Node reached, and past the bound from the change,
    // whatever it was confirmed at before.
    let own = nodes[behind].id().to_string();
    for (_, other) in nodes.iter().enumerate().filter(|(n, _)| *n != behind) {
        network.partition(&own, &other.id().to_string());
    }
    while started.elapsed() < Duration::from_millis(3_500) {
        std::thread::sleep(Duration::from_millis(50));
    }
    let (status, stale) = search("allow_stale");
    assert_eq!(status, StatusCode::OK, "{stale}");
    assert_eq!(stale["failover"][0]["shard"], json!(1), "{stale}");
    assert_eq!(stale["hits"].as_array().unwrap().len(), 10, "{stale}");
    let (status, refused) = search("");
    assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE, "{refused}");
    let document = path(3);
    let get = call(&nodes[behind].api, "GET", &document, "");
    let (status, refused) = runtime().block_on(get);
    assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE, "{refused}");
    assert_eq!(nodes[behind].shard().shard_incarnation, 0, "behind still");
    drop(replica);
    network.heal();
    let handler = saved.lock().unwrap().take().unwrap();
    network.wrap(&nodes[behind].id().to_string(), move |_| handler);
    restored(&nodes, &c, (3, 1), 1);
    until(Duration::from_secs(60), "each Replica holds it", || {
        alike(&nodes, &c, 4, (0..10).chain([50]))
    });
    assert!(found(&nodes[behind], 50));
    for node in nodes {
        stop(&network, node);
    }
}

/// The Node that started the group anew, restarted with no other Node reached and its committed
/// position lost, so on the Catalog of its last snapshot, of before the change: a survivor, which
/// that Catalog places as a Data Replica of the group of before, runs under the new Shard
/// incarnation all the same; a Node the group started from nothing on, which that Catalog does not
/// place, opens nothing and keeps its state. The others reached again, every write acknowledged
/// since is there, and the survivor takes the role of Primary Replica as any other.
#[test]
fn a_node_restarted_on_a_catalog_of_before_its_group_started_anew_keeps_what_it_wrote_since() {
    for survivor in [true, false] {
        println!("survivor {survivor}");
        let (network, dirs, mut nodes, c) = kept_on(4, 3, 3);
        let identity = c.identity(0);
        snapshot_taken(&nodes);
        let placed = |k: &usize| c.shards[0].placement.contains(&nodes[*k].id());
        let k = (0..4).rev().find(|k| placed(k) == survivor).unwrap();
        let node = nodes[k].id();
        let from = match survivor {
            true => StartedFrom::Survivor { node },
            false => StartedFrom::Nothing { node },
        };
        let read = nodes[k].coordinator.catalog();
        let read = read.collection(1, "kept").unwrap().version;
        let asked = nodes[k]
            .coordinator
            .start_group_anew((c.id, 1), read, 1, from);
        runtime().block_on(asked).unwrap();
        write(&nodes[k], 70);
        restored(&nodes, &c, (3, 0), 1);
        let files = shard_dir(&dirs[k], &c);
        let down = nodes.remove(k);
        for other in &nodes {
            network.partition(&node.to_string(), &other.id().to_string());
        }
        stop(&network, down);
        position_lost(&RealFs, dirs[k].path());
        nodes.insert(k, up(dirs[k].path(), &network));
        let behind = &nodes[k];
        let catalog = behind.coordinator.catalog();
        let s = &catalog.collection(1, "kept").unwrap().shards[0];
        assert_eq!(s.shard_incarnation, 0, "not a Catalog of before");
        assert_eq!(s.placement.contains(&node), survivor);
        if survivor {
            until(Duration::from_secs(60), "it runs", || {
                running(behind, identity).is_some()
            });
            let replica = running(behind, identity).unwrap();
            assert_eq!(replica.shard_incarnation(), 1);
        }
        // Long enough for a look and a reclaim's first asks.
        std::thread::sleep(Duration::from_secs(3));
        assert!(files.join("docs").exists(), "its state is kept");
        assert_eq!(running(behind, identity).is_some(), survivor);
        network.heal();
        write(&nodes[(k + 1) % 4], 71);
        restored(&nodes, &c, (3, 0), 1);
        // It leads as any other: it sends under the Shard incarnation it holds, not the one of the
        // Catalog it opened on.
        if survivor && led(&nodes, identity) != k {
            until(Duration::from_secs(60), "it takes the role", || {
                let p = running(&nodes[led(&nodes, identity)], identity).unwrap();
                let handed = p.hand_over(node.as_u128(), Duration::from_secs(10));
                let _ = runtime().block_on(handed);
                led(&nodes, identity) == k
            });
        }
        let kept: Vec<u64> = if survivor { (0..10).collect() } else { vec![] };
        until(Duration::from_secs(60), "each Replica holds it", || {
            alike(&nodes, &c, 3, kept.iter().copied().chain([70, 71]))
        });
        for node in nodes {
            stop(&network, node);
        }
    }
}

/// Changes enough for each of `nodes` to take a snapshot of the Catalog as it stands, which a
/// restart that meets no Leader starts on once [`position_lost`].
fn snapshot_taken(nodes: &[Node]) {
    for i in 0..110 {
        // Again while an election leaves no Leader.
        until(Duration::from_secs(60), "a Catalog change", || {
            let node = &nodes[0].coordinator;
            let set = node.set_replication_heartbeat(1_000 + (i + 1) % 2);
            runtime().block_on(set).is_ok()
        });
    }
    until(Duration::from_secs(60), "the Nodes agree", || agree(nodes));
}

/// Takes the Catalog's committed position from the data directory `dir` of a Node stopped, its
/// file and the log's own copy: more than a power cut does, which leaves the log's, behind by its
/// last write alone.
fn position_lost(fs: &dyn Fs, dir: &Path) {
    // None, if a power cut took it.
    let _ = fs.remove(&dir.join("raft-committed"));
    let (log, tmp) = (dir.join("raft-log"), dir.join("raft-log.tmp"));
    let file = fs.open(&log).unwrap();
    let mut bytes = vec![0; file.len() as usize];
    file.read_at(0, &mut bytes).unwrap();
    // Its CRC-32C, then a CBOR map (`raft::save`).
    let Cbor::Map(mut fields) = ciborium::from_reader(&bytes[4..]).unwrap() else {
        panic!("not a map");
    };
    fields.retain(|(name, _)| name.as_text() != Some("committed"));
    let mut body = Vec::new();
    ciborium::into_writer(&Cbor::Map(fields), &mut body).unwrap();
    let mut file = fs.create(&tmp).unwrap();
    file.append(&crc32c::crc32c(&body).to_le_bytes()).unwrap();
    file.append(&body).unwrap();
    file.sync_data().unwrap();
    drop(file);
    fs.rename(&tmp, &log).unwrap();
    fs.sync_dir(dir).unwrap();
}

fn agree(nodes: &[Node]) -> bool {
    let first = nodes[0].coordinator.catalog();
    nodes.iter().all(|n| n.coordinator.catalog() == first)
}

/// Collection `kept` on 3 Nodes, of `shards` Shards of one copy, holding documents 0 to 59, its
/// first Shard moved since each Node's last Catalog snapshot; the places of the Nodes it was moved
/// from and to. `before` is called with the first of them just before the Move, whose own look at
/// the Move's end may be yet to end.
fn moved(
    fs: Vec<Arc<dyn Fs>>,
    shards: u32,
    before: impl FnOnce(usize),
) -> (
    Arc<InMemoryNetwork>,
    Vec<tempfile::TempDir>,
    Vec<Node>,
    Collection,
    [usize; 2],
) {
    let (network, dirs, nodes) = joined_on(fs);
    let c = create(&nodes, (shards, 1, 1));
    for i in 0..60 {
        write(&nodes[0], i);
    }
    let on = |k: &usize| c.shards[0].placement == BTreeSet::from([nodes[*k].id()]);
    let from = (0..3).find(on).unwrap();
    let to = (from + 1) % 3;
    snapshot_taken(&nodes);
    before(from);
    let destination = nodes[to].id();
    let moving = nodes[to].coordinator.start_move(c.id, 1, destination);
    runtime().block_on(moving).unwrap();
    until(Duration::from_secs(120), "the Shard moved", || {
        (nodes.iter().enumerate()).all(|(k, n)| {
            let s = n.shard();
            k == from || s.placement == BTreeSet::from([destination]) && s.moving.is_none()
        })
    });
    (network, dirs, nodes, c, [from, to])
}

/// No Node of `nodes` reaches another.
fn apart(network: &InMemoryNetwork, nodes: &[Node]) {
    for (k, node) in nodes.iter().enumerate() {
        for other in &nodes[k + 1..] {
            network.partition(&node.id().to_string(), &other.id().to_string());
        }
    }
}

fn status(node: &Node, method: &str, path: &str, body: &str) -> StatusCode {
    let (status, _) = runtime().block_on(call(&node.api, method, path, body));
    status
}

/// A Node restarted with no Leader reached starts on the Catalog it applied, not its last
/// snapshot's: it serves the documents and the index an alter added since, and is ready. Its
/// committed position lost, it starts on that snapshot's, which its field dictionary is ahead of:
/// it opens its Shard all the same, and, once it has caught up, serves the index again with no
/// restart (thoth-ng-5eyq.101).
#[test]
fn a_node_restarted_with_no_leader_reached_starts_on_the_catalog_it_applied() {
    let (network, dirs, mut nodes) = joined(3);
    let c = create(&nodes, (1, 1, 1));
    for i in 0..5 {
        write(&nodes[0], i);
    }
    snapshot_taken(&nodes);
    let alter = json!({ "put_fields": { "kind": { "filter": true } } }).to_string();
    let altered = format!("{COLLECTIONS}/kept");
    answered(&[StatusCode::OK], || {
        call(&nodes[0].api, "PATCH", &altered, &alter)
    });
    let doc = json!({ "fields": { "title": "kept", "kind": "new" } }).to_string();
    let put = path(5);
    answered(&[StatusCode::OK], || call(&nodes[0].api, "PUT", &put, &doc));
    let search = json!({ "filter": { "eq": { "field": "kind", "value": "new" } }, "top_k": 5 });
    let (searched, search) = (format!("{COLLECTIONS}/kept/search"), search.to_string());
    let hits = |node: &Node| {
        let asked = call(&node.api, "POST", &searched, &search);
        let (status, answer) = runtime().block_on(asked);
        (status == StatusCode::OK).then(|| answer["hits"].as_array().unwrap().len())
    };
    let k = nodes.iter().position(|n| c.shards[0].hosted_on(n.id()));
    let k = k.unwrap();
    until(Duration::from_secs(60), "the index is active", || {
        hits(&nodes[k]) == Some(1) && agree(&nodes)
    });
    // The definitions its Shard holds: `title`, `year` and `kind`.
    let indexes = |node: &Node| {
        let schema = node.coordinator.replicas(c.id)[0].shard.schema();
        schema.live().count()
    };
    assert_eq!(indexes(&nodes[k]), 3);
    let (id, applied) = (nodes[k].id(), nodes[k].coordinator.catalog());
    for other in nodes.iter().filter(|n| n.id() != id) {
        network.partition(&id.to_string(), &other.id().to_string());
    }
    for lost in [false, true] {
        stop(&network, nodes.remove(k));
        if lost {
            position_lost(&RealFs, dirs[k].path());
        }
        nodes.insert(k, up(dirs[k].path(), &network));
        let node = &nodes[k];
        let held = node.coordinator.catalog();
        match lost {
            false => assert!(held == applied && hits(node) == Some(1)),
            true => {
                let c = held.collection(1, "kept").unwrap();
                assert!(!c.fields.contains_key("kind"), "not a Catalog of before");
                assert_eq!(indexes(node), 3, "to be built again");
            }
        }
        assert_eq!(readyz(node).0, StatusCode::OK, "{:?}", readyz(node));
        assert!((0..6).all(|i| found(node, i)));
    }
    network.heal();
    until(Duration::from_secs(60), "the index serves again", || {
        agree(&nodes) && hits(&nodes[k]) == Some(1)
    });
    assert_eq!(readyz(&nodes[k]).0, StatusCode::OK);
    for node in nodes {
        stop(&network, node);
    }
}

/// The variant of `request`, a message between Nodes, if it is one of the Catalog's.
fn catalog_message(request: &[u8]) -> Option<String> {
    let Ok(Cbor::Map(message)) = ciborium::from_reader::<Cbor, _>(request) else {
        return None;
    };
    Some(message.first()?.0.as_text()?.to_owned())
}

/// What befalls a Node's messages of the Catalog: while `deaf`, its Leader's are lost; and how many
/// asked what it lists of a Collection, each answered `late` milliseconds later.
#[derive(Default)]
struct Hearing {
    deaf: AtomicBool,
    late: AtomicU64,
    asked: AtomicUsize,
}

impl Hearing {
    fn of(network: &InMemoryNetwork, node: &Node) -> Arc<Self> {
        let hearing = Arc::<Self>::default();
        let held = Arc::clone(&hearing);
        network.wrap(&node.id().to_string(), |handler| {
            Arc::new(
                move |request: Vec<u8>| match catalog_message(&request).as_deref() {
                    Some("Append" | "Snapshot") if held.deaf.load(Ordering::SeqCst) => {
                        Box::pin(std::future::pending::<Vec<u8>>())
                    }
                    Some("Collection") => {
                        held.asked.fetch_add(1, Ordering::SeqCst);
                        let late = Duration::from_millis(held.late.load(Ordering::SeqCst));
                        let answer = handler(request);
                        Box::pin(async move {
                            tokio::time::sleep(late).await;
                            answer.await
                        })
                    }
                    _ => handler(request),
                },
            )
        });
        hearing
    }
}

/// Collection `name` of `shards` Shards of `data` Data Replicas made through `node`.
fn made(node: &Node, name: &str, (shards, data): (u32, u32)) {
    let decl = json!({
        "name": name, "shards": shards, "data_replicas": data, "search_replicas": data,
        "fields": { "title": { "text": {} }, "year": { "filter": true } }
    });
    let decl = decl.to_string();
    answered(&[StatusCode::CREATED], || {
        call(&node.api, "POST", COLLECTIONS, &decl)
    });
}

/// 5 Nodes, the first 3 voting on the Catalog: Collection `kept`, holding documents 0 to 19, with a
/// Shard of one copy on each but the last, and `own`, with one on that, holding document `a`. That
/// Node started again on the Catalog of before three more were made: `later` on the first three,
/// `here`, which places a Data Replica on it, and `single`, which places a Shard of one copy on it.
/// It hears no Leader since, though it reaches every Node, as its [`Hearing`] has it.
#[allow(clippy::type_complexity)]
fn restarted_behind() -> (
    Arc<InMemoryNetwork>,
    Vec<tempfile::TempDir>,
    Vec<Node>,
    Vec<Arc<Hearing>>,
) {
    let (network, dirs, mut nodes) = joined(5);
    create(&nodes, (4, 1, 1));
    for i in 0..20 {
        write(&nodes[0], i);
    }
    made(&nodes[0], "own", (1, 1));
    let own = json!({ "fields": { "title": "own" } }).to_string();
    let put = format!("{COLLECTIONS}/own/documents/a");
    answered(&[StatusCode::OK], || call(&nodes[0].api, "PUT", &put, &own));
    snapshot_taken(&nodes);
    for (name, shards) in [("later", (1, 3)), ("here", (1, 3)), ("single", (4, 1))] {
        made(&nodes[0], name, shards);
    }
    until(Duration::from_secs(60), "the Nodes agree", || agree(&nodes));
    let node = nodes.pop().unwrap();
    let (id, catalog) = (node.id(), node.coordinator.catalog());
    stop(&network, node);
    position_lost(&RealFs, dirs[4].path());
    let placed = |name| {
        let mut shards = catalog.collection(1, name).unwrap().shards.iter();
        shards.any(|s| s.placement.contains(&id))
    };
    assert_eq!(
        ["kept", "own", "later", "here", "single"].map(placed),
        [false, true, false, true, true]
    );
    for other in &nodes {
        network.partition(&id.to_string(), &other.id().to_string());
    }
    // It waits its 30 s for a Leader.
    nodes.push(up(dirs[4].path(), &network));
    let names: Vec<_> = (nodes[4].coordinator.catalog().collections.iter())
        .map(|c| c.name.clone())
        .collect();
    assert_eq!(names, ["kept", "own"], "not a Catalog of before");
    let hearing: Vec<_> = nodes.iter().map(|n| Hearing::of(&network, n)).collect();
    hearing[4].deaf.store(true, Ordering::SeqCst);
    network.heal();
    let voters = |n: &&Node| !catalog.nodes[&n.id()].voter;
    assert_eq!(nodes.iter().filter(voters).count(), 2);
    assert!(!catalog.nodes[&nodes[3].id()].voter && !catalog.nodes[&id].voter);
    (network, dirs, nodes, hearing)
}

/// What a request is answered through `node`, its status and its error's code, if any.
fn answer(node: &Node, method: &str, path: &str, body: &str) -> (StatusCode, Option<String>) {
    let (status, answer) = runtime().block_on(call(&node.api, method, path, body));
    let code = answer["error"]["code"].as_str().map(str::to_owned);
    (status, code)
}

fn says(status: StatusCode, code: &str) -> (StatusCode, Option<String>) {
    (status, Some(code.to_owned()))
}

/// A Node that starts behind the Catalog and hears no Leader serves a Collection it does not list as
/// any Node does: each kind of request, on one that places nothing here and one that places a Data
/// Replica here, which this Node, running none of it, passes over; and a Replica it does not reach,
/// for another. A Shard of one copy placed here is unavailable, its Collection's others served. A Collection no Node lists is none; an alter and a drop, which this Node checks
/// against its own Catalog, are answered 503. It keeps and opens nothing of them, and, however many
/// requests name a Collection at once, asks each Node once at a time. Fails without the ask: each
/// answered 404 (thoth-ng-5eyq.95).
#[test]
fn a_node_behind_the_catalog_serves_a_collection_it_does_not_list_as_any_other_does() {
    let (network, dirs, nodes, hearing) = restarted_behind();
    let (node, held) = (&nodes[4], nodes[4].coordinator.catalog());
    let doc = json!({ "fields": { "title": "found", "year": 2001 } }).to_string();
    let docs = json!({ "documents": [
        { "pk": "b", "fields": { "title": "found", "year": 2002 } },
        { "pk": "c", "fields": { "title": "found", "year": 2003 } },
    ] });
    let docs = docs.to_string();
    let search = json!({ "text": { "query": "found" }, "top_k": 5 }).to_string();
    let filter = json!({ "filter": { "eq": { "field": "year", "value": 2003 } } }).to_string();
    let ok = |method: &str, path: &str, body: &str| {
        let answers = [StatusCode::OK, StatusCode::ACCEPTED];
        let op = [("Op-Id", &*format!("{method} {path}"))];
        let sent = || async {
            let (status, answer) = call_with(&node.api, method, path, &op, body).await;
            // The real answer, not one a retry finds: but for a search, whose Replicas may lag.
            let given_up = answer["error"]["code"] == json!("shard_unavailable");
            assert!(!given_up || path.ends_with("/search"), "{path}: {answer}");
            (status, answer)
        };
        answered(&answers, sent).1
    };
    let hits = |c: &str| ok("POST", &format!("{c}/search"), &search)["hits"].clone();
    for name in ["later", "here"] {
        let c = format!("{COLLECTIONS}/{name}");
        assert_eq!(ok("GET", &c, "")["name"], json!(name));
        ok("PUT", &format!("{c}/documents/a"), &doc);
        ok("POST", &format!("{c}/documents"), &docs);
        for pk in ["a", "b", "c"] {
            assert_eq!(
                ok("GET", &format!("{c}/documents/{pk}"), "")["pk"],
                json!(pk)
            );
        }
        until(Duration::from_secs(30), "each found", || {
            hits(&c).as_array().unwrap().len() == 3
        });
        ok("DELETE", &format!("{c}/documents/b"), "");
        let job = ok("POST", &format!("{c}/delete-jobs"), &filter)["job_id"].clone();
        let job = format!("{c}/delete-jobs/{}", job.as_str().unwrap());
        until(Duration::from_secs(30), "the job ended", || {
            ok("GET", &job, "")["state"] == json!("completed")
        });
        let jobs = ok("GET", &format!("{c}/delete-jobs"), "")["jobs"].clone();
        assert_eq!(jobs.as_array().unwrap().len(), 1, "{jobs}");
        // Read through a Node that lists it: what was written here is there.
        let there = |pk| status(&nodes[0], "GET", &format!("{c}/documents/{pk}"), "");
        assert_eq!(
            ["a", "b", "c"].map(there),
            [200, 404, 404].map(|s| StatusCode::from_u16(s).unwrap())
        );
        for (method, body) in [("PATCH", "{}"), ("DELETE", "")] {
            let refused = answer(node, method, &c, body);
            assert_eq!(
                refused,
                says(StatusCode::SERVICE_UNAVAILABLE, "cluster_unavailable")
            );
        }
    }

    let (catalog, c) = (
        nodes[0].coordinator.catalog(),
        format!("{COLLECTIONS}/single"),
    );
    let single = catalog.collection(1, "single").unwrap();
    for i in 0..20 {
        let at = single.shard_of(format!("pk-{i}").as_bytes());
        let path = format!("{c}/documents/pk-{i}");
        match single.shards[at].placement.contains(&node.id()) {
            true => {
                let refused = answer(node, "PUT", &path, &doc);
                assert_eq!(
                    refused,
                    says(StatusCode::SERVICE_UNAVAILABLE, "shard_unavailable")
                );
            }
            false => drop(ok("PUT", &path, &doc)),
        }
    }

    // A Replica this Node does not reach: the search goes to another at once.
    let away = *catalog.collection(1, "later").unwrap().shards[0]
        .placement
        .first()
        .unwrap();
    network.partition(&node.id().to_string(), &away.to_string());
    let searched = format!("{COLLECTIONS}/later/search");
    for _ in 0..12 {
        until(Duration::from_secs(30), "searched past it", || {
            let (status, code) = answer(node, "POST", &searched, &search);
            // Again where no Node could say, as during an election; the Shard is never given up.
            assert_ne!(code.as_deref(), Some("shard_unavailable"));
            status == StatusCode::OK
        });
    }
    network.heal();

    let none = format!("{COLLECTIONS}/none");
    for (method, path, body) in [
        ("GET", none.clone(), ""),
        ("PUT", format!("{none}/documents/a"), &doc),
        ("GET", format!("{none}/documents/a"), ""),
        ("POST", format!("{none}/documents"), &docs),
        ("POST", format!("{none}/search"), &search),
        ("POST", format!("{none}/delete-jobs"), &filter),
        ("GET", format!("{none}/delete-jobs"), ""),
        ("GET", format!("{none}/delete-jobs/0000000000000001"), ""),
    ] {
        until(Duration::from_secs(30), "a Node that can say", || {
            let refused = answer(node, method, &path, body);
            refused == says(StatusCode::NOT_FOUND, "not_found")
        });
    }

    // Requests that came together share an ask, and those that came during it the next.
    let asked = || {
        hearing
            .iter()
            .map(|h| h.asked.load(Ordering::SeqCst))
            .collect::<Vec<_>>()
    };
    hearing
        .iter()
        .for_each(|h| h.late.store(200, Ordering::SeqCst));
    let before = asked();
    runtime().block_on(async {
        let gets = (0..50).map(|_| call(&node.api, "GET", &none, ""));
        for (status, answer) in futures_util::future::join_all(gets).await {
            assert_eq!(status, StatusCode::NOT_FOUND, "{answer}");
        }
    });
    for (before, after) in before.iter().zip(asked()) {
        assert!(after - before <= 2, "asked {} times", after - before);
    }

    assert!(node.coordinator.catalog() == held, "kept");
    for c in ["later", "here", "single"].map(|c| catalog.collection(1, c).unwrap()) {
        assert!((0..c.shards.len()).all(|at| running(node, c.identity(at)).is_none()));
    }
    let later = shard_dir(&dirs[4], catalog.collection(1, "later").unwrap());
    assert!(!later.parent().unwrap().exists());
    let list = runtime()
        .block_on(call(&node.api, "GET", COLLECTIONS, ""))
        .1;
    let listed: Vec<_> = list["collections"]
        .as_array()
        .unwrap()
        .iter()
        .map(|c| &c["name"])
        .collect();
    assert_eq!(listed, ["kept", "own"], "what it knows");
    assert!((0..20).all(|i| found(node, i)), "what it lists");
    for node in nodes {
        stop(&network, node);
    }
}

/// A Shard of one copy moved, its destination yet to be told that it was handed the Shard, which
/// every Node that hears the Leader lists. A write and a get of it through a Node behind the
/// Catalog, which run on such a Node's, are refused by the destination, naming a version between the
/// two Catalogs, and sent there again until it was told, a second later. Fails with this Node's own
/// Catalog waited for, which holds no such version while it hears no Leader: 503 after nine tenths
/// of the request deadline (thoth-ng-5eyq.95).
#[test]
fn a_moved_shard_of_one_copy_is_served_through_a_node_behind_once_its_destination_knows_it() {
    let (network, _dirs, nodes, hearing) = restarted_behind();
    let (to, behind) = (&nodes[3], &nodes[4]);
    let catalog = nodes[0].coordinator.catalog();
    let c = catalog.collection(1, "single").unwrap();
    let on_neither = |s: &ShardRange| [to, behind].iter().all(|n| !s.placement.contains(&n.id()));
    let at = c.shards.iter().position(on_neither).unwrap();
    let mut there = (0..).filter(|i| c.shard_of(format!("pk-{i}").as_bytes()) == at);
    let [held, sent] = [(); 2].map(|()| {
        let i = there.next().unwrap();
        format!("{COLLECTIONS}/single/documents/pk-{i}")
    });
    let doc = json!({ "fields": { "title": "moved" } }).to_string();
    answered(&[StatusCode::OK], || {
        call(&nodes[0].api, "PUT", &held, &doc)
    });
    for node in &nodes[..3] {
        let destination = Arc::clone(&hearing[3]);
        network.wrap(&node.id().to_string(), |handler| {
            Arc::new(move |request: Vec<u8>| {
                let name = b"MoveHandedOver";
                if catalog_message(&request).as_deref() == Some("Change")
                    && request.windows(name.len()).any(|w| w == name)
                {
                    destination.deaf.store(true, Ordering::SeqCst);
                }
                handler(request)
            })
        });
    }
    let shard = c.shards[at].shard_id;
    let moving = nodes[0].coordinator.start_move(c.id, shard, to.id());
    runtime().block_on(moving).unwrap();
    let handed = |node: &Node| {
        let catalog = node.coordinator.catalog();
        let c = catalog.collection(1, "single").unwrap();
        c.shards[at].primary_replica == Some(to.id())
    };
    until(Duration::from_secs(120), "handed over", || {
        nodes[..3].iter().all(handed)
    });
    assert!(!handed(to), "the destination was told");
    assert!(behind
        .coordinator
        .catalog()
        .collection(1, "single")
        .is_none());

    // The destination may take longer to be told than the ingest wait holds a call.
    let (start, ok) = (Instant::now(), [StatusCode::OK]);
    std::thread::scope(|s| {
        s.spawn(|| {
            std::thread::sleep(Duration::from_secs(1));
            hearing[3].deaf.store(false, Ordering::SeqCst);
        });
        s.spawn(|| answered(&ok, || call(&behind.api, "PUT", &sent, &doc)));
        s.spawn(|| answered(&ok, || call(&behind.api, "GET", &held, "")));
    });
    // Nine tenths of the 20 s deadline are 18.
    let took = start.elapsed();
    assert!(took >= Duration::from_secs(1), "not refused: {took:?}");
    assert!(took < Duration::from_secs(12), "answered in {took:?}");
    assert_eq!(status(&nodes[0], "GET", &sent, ""), StatusCode::OK);
    for node in nodes {
        stop(&network, node);
    }
}

/// Which Node may say that there is no such Collection: one that has caught up since its start and
/// hears a Leader now. One that ran on and is cut off from the Leader since asks, as one started
/// behind does, and asked, says of a Collection it lists that it does, and of another that it
/// cannot say: 503 where no other Node is reached, never 404; a get of a Collection it lists as
/// dropping is answered so. One it lists that was dropped since, another made in its name, takes no
/// write. Each hears the Leader again: it says so itself, and
/// asks no more (thoth-ng-5eyq.95).
#[test]
fn only_a_node_that_hears_a_leader_says_that_a_collection_does_not_exist() {
    let (network, _dirs, nodes, hearing) = restarted_behind();
    let (cut, behind) = (&nodes[3], &nodes[4]);
    let info = |node, name: &str| answer(node, "GET", &format!("{COLLECTIONS}/{name}"), "");
    let is = |node, name: &str, expected: (StatusCode, Option<String>)| {
        until(
            Duration::from_secs(30),
            &format!("{name}: {expected:?}"),
            || info(node, name) == expected,
        )
    };
    let (listed, none) = (
        (StatusCode::OK, None),
        says(StatusCode::NOT_FOUND, "not_found"),
    );
    let unsaid = says(StatusCode::SERVICE_UNAVAILABLE, "cluster_unavailable");

    // One dropping for as long as the Node behind does not remove its Shard of it.
    let single = format!("{COLLECTIONS}/single");
    let sent = [StatusCode::OK, StatusCode::ACCEPTED, StatusCode::NOT_FOUND];
    answered(&sent, || call(&nodes[0].api, "DELETE", &single, ""));
    let state = |node: &Node| {
        let (_, c) = runtime().block_on(call(&node.api, "GET", &single, ""));
        c["state"].as_str().map(str::to_owned)
    };
    let dropping = Some("dropping".to_owned());
    until(Duration::from_secs(30), "dropping there", || {
        state(cut) == dropping
    });

    // It ran on, and hears no Leader for longer than one is taken as heard.
    let asked = |k: usize| hearing[k].asked.load(Ordering::SeqCst);
    is(cut, "none", none.clone());
    assert!((0..3).all(|k| asked(k) == 0), "it says so itself");
    hearing[3].deaf.store(true, Ordering::SeqCst);
    std::thread::sleep(Duration::from_secs(4));
    made(&nodes[0], "newer", (1, 1));
    let held = cut.coordinator.catalog();
    assert!(held.collection(1, "newer").is_none() && held.collection(1, "later").is_some());
    is(cut, "newer", listed.clone());
    is(cut, "none", none.clone());
    assert!((0..3).any(|k| asked(k) > 0));
    assert_eq!(state(cut), dropping, "as another Node says");

    // Of the Nodes the one behind asks, that one alone answers in time, and lists a Collection
    // dropped since, another made in its name: its Shards take nothing for it.
    let later = format!("{COLLECTIONS}/later");
    answered(&sent, || call(&nodes[0].api, "DELETE", &later, ""));
    made(&nodes[0], "later", (1, 3));
    for h in &hearing[..3] {
        h.late.store(5_000, Ordering::SeqCst);
    }
    let id = |node: &Node| {
        let catalog = node.coordinator.catalog();
        catalog.collection(1, "later").map(|c| c.id)
    };
    assert!(
        id(cut).is_some() && id(cut) != id(&nodes[0]),
        "not dropped since"
    );
    let (put, doc) = (
        format!("{later}/documents/a"),
        json!({ "fields": { "title": "lost" } }),
    );
    let refused = answer(behind, "PUT", &put, &doc.to_string());
    assert_eq!(
        refused,
        says(StatusCode::SERVICE_UNAVAILABLE, "shard_unavailable")
    );
    assert_eq!(status(&nodes[0], "GET", &put, ""), StatusCode::NOT_FOUND);
    for h in &hearing[..3] {
        h.late.store(0, Ordering::SeqCst);
    }

    // The one behind reaches that one alone.
    for other in &nodes[..3] {
        network.partition(&behind.id().to_string(), &other.id().to_string());
    }
    is(behind, "later", listed.clone());
    for name in ["newer", "none"] {
        assert_eq!(info(behind, name), unsaid, "{name}");
    }
    // Neither reaches any: what each lists is served still.
    network.partition(&behind.id().to_string(), &cut.id().to_string());
    for name in ["later", "none"] {
        assert_eq!(info(behind, name), unsaid, "{name}");
    }
    let own = format!("{COLLECTIONS}/own/documents/a");
    assert_eq!(status(behind, "GET", &own, ""), StatusCode::OK);
    // One it lists as dropping is what a get of it answers; whether another took its name since,
    // for a document, it cannot say.
    for other in &nodes[..3] {
        network.partition(&cut.id().to_string(), &other.id().to_string());
    }
    assert_eq!(state(cut), dropping, "as it lists it");
    assert_eq!(info(cut, "none"), unsaid);
    let document = answer(cut, "GET", &format!("{single}/documents/a"), "");
    assert_eq!(document, unsaid);

    network.heal();
    for k in [3, 4] {
        hearing[k].deaf.store(false, Ordering::SeqCst);
    }
    until(Duration::from_secs(60), "the Nodes agree", || agree(&nodes));
    for node in [cut, behind] {
        until(Duration::from_secs(30), "it says so itself", || {
            let before: usize = (0..5).map(asked).sum();
            info(node, "none") == none && before == (0..5).map(asked).sum::<usize>()
        });
        assert_eq!(info(node, "newer"), listed);
    }
    for node in nodes {
        stop(&network, node);
    }
}

/// A Shard of one copy moved, then both its Nodes restarted with no Leader reached and their
/// committed positions lost, each on the Catalog of before the Move, which places it on its source.
/// Its destination, whose Catalog does not place it there, keeps the only copy. Its source, which
/// gave it up, does not open it empty: it answers 503 to its writes, gets and searches,
/// acknowledging nothing, serves its other Shard, and says in `/readyz` what it waits for. The
/// Nodes reached again, both catch up with no other Catalog change, and every document is read
/// through each.
///
/// Fails without the guard on either: every document of the Shard answered 404 for good, and its
/// source acknowledged a write that was gone once it had caught up (thoth-ng-5eyq.104).
#[test]
fn a_moved_shard_of_one_copy_outlives_a_restart_of_its_nodes_on_the_catalog_of_before_its_move() {
    let (network, dirs, mut nodes, c, [from, to]) = moved(real(3), 4, |_| ());
    // A Collection their snapshots do not list, and on the destination a Codebook file of it.
    let later = json!({ "name": "later", "shards": 4, "fields": { "title": { "text": {} } } });
    let later = later.to_string();
    answered(&[StatusCode::CREATED], || {
        call(&nodes[0].api, "POST", COLLECTIONS, &later)
    });
    let later = nodes[0].coordinator.catalog();
    let later = later.collection(1, "later").unwrap().id.to_string();
    let held = [from, to].map(|k| dirs[k].path().join("collections").join(&later));
    until(Duration::from_secs(60), "each holds a Shard of it", || {
        held.iter().all(|d| d.exists())
    });
    let [gone, copy] = [from, to].map(|k| shard_dir(&dirs[k], &c));
    until(Duration::from_secs(60), "the source gave it up", || {
        !gone.exists() && agree(&nodes)
    });
    let version = nodes[0].coordinator.catalog().version;
    // A document of the Shard moved, and one of a Shard that stays on each Node.
    let on = |k: usize| {
        let id = nodes[k].id();
        let placed = |at: usize| at > 0 && c.shards[at].placement.contains(&id);
        (0..60).find(|i| placed(c.shard_of(format!("pk-{i}").as_bytes())))
    };
    let there = (0..60).find(|i| c.shard_of(format!("pk-{i}").as_bytes()) == 0);
    let (there, stays) = (there.unwrap(), [from, to].map(|k| on(k).unwrap()));
    let absent = (100..).find(|i| c.shard_of(format!("pk-{i}").as_bytes()) == 0);
    let absent = absent.unwrap();

    apart(&network, &nodes);
    let ids: Vec<Uuid> = nodes.iter().map(Node::id).collect();
    for k in [from, to] {
        let node = take(&mut nodes, ids[k]);
        stop(&network, node);
        position_lost(&RealFs, dirs[k].path());
    }
    // Its Node down: running and caught up, it removes a file no Index definition names.
    let codebook = dirs[to].path().join("codebooks").join(later);
    std::fs::create_dir_all(&codebook).unwrap();
    std::fs::write(codebook.join("1-1.cbk"), "a Codebook").unwrap();
    // Each waits its 30 s for a Leader.
    let [source, destination] = std::thread::scope(|s| {
        let started = [&dirs[from], &dirs[to]].map(|d| s.spawn(|| up(d.path(), &network)));
        started.map(|n| n.join().unwrap())
    });
    for node in [&source, &destination] {
        let placed = node.shard().placement;
        assert_eq!(
            placed,
            BTreeSet::from([ids[from]]),
            "not a Catalog of before"
        );
    }
    let doc = json!({ "fields": { "title": "kept" } }).to_string();
    let search = json!({ "text": { "query": "kept" }, "top_k": 5 }).to_string();
    let searched = format!("{COLLECTIONS}/kept/search");
    for (asked, method, path, body) in [
        ("a write", "PUT", &path(absent), &doc),
        ("a get", "GET", &path(there), &String::new()),
        ("a search", "POST", &searched, &search),
    ] {
        for node in [&source, &destination] {
            let status = status(node, method, path, body);
            assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE, "{asked}");
        }
    }
    assert!(found(&source, stays[0]) && found(&destination, stays[1]));
    let (ready, says) = readyz(&source);
    assert_eq!(ready, StatusCode::SERVICE_UNAVAILABLE);
    let waiting = says["waiting"][0].as_str().unwrap();
    assert!(
        waiting.starts_with("Shard 1 of Collection `kept`"),
        "{says}"
    );
    assert_eq!(says["not_open"], json!([]));
    assert_eq!(readyz(&destination).0, StatusCode::OK);
    assert!(copy.exists() && !gone.exists());
    assert!(codebook.join("1-1.cbk").exists(), "a Codebook's file goes");
    assert!(held.iter().all(|d| d.exists()), "a Collection not listed");

    nodes.extend([source, destination]);
    network.heal();
    until(Duration::from_secs(60), "both caught up", || {
        agree(&nodes) && nodes.iter().all(|n| readyz(n).0 == StatusCode::OK)
    });
    assert_eq!(nodes[0].coordinator.catalog().version, version);
    for node in &nodes {
        assert!((0..60).all(|i| found(node, i)) && !found(node, absent));
    }
    assert!(copy.exists() && !gone.exists());
    for node in nodes {
        stop(&network, node);
    }
}

/// A Move whose destination is down once its copy is whole, aborted, then another begun to that
/// Node, which returns. In between, the Shard's only Node is lost and the Shard reset onto another,
/// or not, and written. The Node copies the Shard anew: every document acknowledged since is read
/// through each Node, and none of before a reset, whether the copy it held ends past the Shard as
/// its new source holds it, or before (thoth-ng-5eyq.108).
///
/// Fails where that copy is taken for the second Move's: ending past the source, it takes the Shard
/// over as it is, every document since the reset gone and those of before back; ending before, the
/// source's log goes on from its end, the documents at the Seqs it held gone.
#[test]
fn a_move_begun_again_to_a_node_that_holds_the_copy_of_one_aborted_copies_the_shard_anew() {
    let again = |before: u64, since: u64, reset: bool| {
        let what = format!("{before} documents, then {since}, reset {reset}");
        let (network, dirs, mut nodes) = joined(4);
        let c = create(&nodes, (1, 1, 1));
        let from = *c.shards[0].placement.first().unwrap();
        // The one that does not vote, or, if the source, the last that does: a majority is left.
        let at = nodes.iter().rposition(|n| n.id() != from).unwrap();
        let to = nodes[at].id();
        let other = nodes.iter().map(Node::id).find(|n| ![from, to].contains(n));
        let other = other.unwrap();
        for i in 0..before {
            write(of(&nodes, other), i);
        }
        // The first Move goes no further than its catch-up.
        let held = Arc::new(AtomicBool::new(true));
        let hold = Arc::clone(&held);
        network.wrap(&from.to_string(), move |handler| {
            Arc::new(move |request: Vec<u8>| {
                let asked = b"HandOver";
                let asked = request.windows(asked.len()).any(|w| w == asked);
                match asked && hold.load(Ordering::SeqCst) {
                    true => Box::pin(std::future::pending::<Vec<u8>>()),
                    false => handler(request),
                }
            })
        });
        let begin = |through: &Node| {
            until(Duration::from_secs(60), &what, || {
                let begun = through.coordinator.start_move(c.id, 1, to);
                runtime().block_on(begun).is_ok()
            });
        };
        begin(of(&nodes, other));
        let end = |id: Uuid| {
            let shards = of(&nodes, id).coordinator.replicas(c.id);
            shards.first().map(|s| s.shard.committed_seq())
        };
        until(Duration::from_secs(60), &what, || {
            end(to).is_some() && end(to) == end(from)
        });
        let node = take(&mut nodes, to);
        stop(&network, node);
        let left = of(&nodes, other);
        let first = left.shard().moving.unwrap().id;
        let aborted = left.coordinator.abort_move(first);
        runtime().block_on(aborted).unwrap();
        held.store(false, Ordering::SeqCst);
        if reset {
            let node = take(&mut nodes, from);
            stop(&network, node);
            let left = of(&nodes, other);
            until(Duration::from_secs(120), &what, || {
                let reset = left.coordinator.reset_shard(c.id, 1, other, true);
                runtime().block_on(reset).is_ok()
            });
        }
        let new = 100..100 + since;
        for i in new.clone() {
            write(of(&nodes, other), i);
        }
        begin(of(&nodes, other));
        nodes.push(up(dirs[at].path(), &network));
        until(Duration::from_secs(120), &what, || {
            nodes.iter().all(|n| {
                let s = n.shard();
                s.placement == BTreeSet::from([to]) && s.moving.is_none()
            })
        });
        for node in &nodes {
            let gone: Vec<u64> = new.clone().filter(|i| !found(node, *i)).collect();
            let kept = (0..before).filter(|i| found(node, *i)).count() as u64;
            let expected = if reset { 0 } else { before };
            assert_eq!((gone, kept), (vec![], expected), "{what}");
        }
        for node in nodes {
            stop(&network, node);
        }
    };
    std::thread::scope(|s| {
        for (before, since, reset) in [(30, 5, true), (5, 30, true), (10, 10, false)] {
            s.spawn(move || again(before, since, reset));
        }
    });
}

/// The source of a Move that handed its Shard over and hears no more of the Catalog, so its Replica
/// is still there, restarted with no Leader reached and its committed position lost, on the Catalog
/// of before the Move, which names it the Primary Replica: it acknowledges no write, its Replica
/// past that Catalog's Primary term. Once it has caught up it removes that Replica and is ready,
/// with no restart; so too where that Replica did not open on the older Catalog, which left every
/// call refused (thoth-ng-5eyq.104).
#[test]
fn a_source_that_handed_its_shard_over_takes_no_write_on_the_catalog_of_before_its_move() {
    let source = |opens: bool| {
        let (network, dirs, mut nodes) = joined(3);
        let c = create(&nodes, (3, 1, 1));
        for i in 0..30 {
            write(&nodes[0], i);
        }
        snapshot_taken(&nodes);
        // Not the Catalog's Leader, which hears of a change first.
        let at = (0..3).find(|at| !c.shards[*at].placement.contains(&nodes[0].id()));
        let at = at.unwrap();
        let from = *c.shards[at].placement.first().unwrap();
        let k = nodes.iter().position(|n| n.id() == from).unwrap();
        let to = nodes[(1..3).find(|n| *n != k).unwrap()].id();
        network.wrap(&from.to_string(), |handler| {
            Arc::new(move |request: Vec<u8>| {
                let handed = b"MoveHandedOver";
                match request.windows(handed.len()).any(|w| w == handed) {
                    true => Box::pin(std::future::pending::<Vec<u8>>()),
                    false => handler(request),
                }
            })
        });
        let shard = c.shards[at].shard_id;
        let moving = nodes[0].coordinator.start_move(c.id, shard, to);
        runtime().block_on(moving).unwrap();
        let placed = |node: &Node| {
            let catalog = node.coordinator.catalog();
            catalog.collection(1, "kept").unwrap().shards[at].clone()
        };
        until(Duration::from_secs(120), "handed over", || {
            placed(&nodes[0]).primary_replica == Some(to)
        });
        assert_eq!(placed(&nodes[k]).primary_replica, Some(from));
        let files = dirs[k]
            .path()
            .join(format!("collections/{}/shard-{shard}", c.id));
        assert!(files.exists());
        let node = nodes.remove(k);
        for other in &nodes {
            network.partition(&from.to_string(), &other.id().to_string());
        }
        stop(&network, node);
        position_lost(&RealFs, dirs[k].path());
        if !opens {
            // As an import cut short leaves it.
            std::fs::write(files.join("IMPORTING"), "").unwrap();
        }
        let node = up(dirs[k].path(), &network);
        let s = placed(&node);
        assert!(
            s.primary_replica == Some(from) && s.moving.is_none(),
            "{s:?}"
        );
        assert_eq!(node.coordinator.not_open().is_empty(), opens);
        let of_it = |i: &u64| c.shard_of(format!("pk-{i}").as_bytes()) == at;
        let new = (100..).find(of_it).unwrap();
        let doc = json!({ "fields": { "title": "kept" } }).to_string();
        let refused = status(&node, "PUT", &path(new), &doc);
        assert_eq!(refused, StatusCode::SERVICE_UNAVAILABLE);
        assert!(files.exists());
        nodes.insert(k, node);
        network.heal();
        until(Duration::from_secs(60), "it caught up", || {
            agree(&nodes) && readyz(&nodes[k]).0 == StatusCode::OK && !files.exists()
        });
        for node in &nodes {
            assert!((0..30).all(|i| found(node, i)) && !found(node, new));
        }
        for node in nodes {
            stop(&network, node);
        }
    };
    std::thread::scope(|s| {
        for opens in [true, false] {
            s.spawn(move || source(opens));
        }
    });
}

/// The source of a Move cut as it removes its Replica, the keyspaces gone and the files left, then
/// restarted with no Leader reached and its committed position lost, on the Catalog of before the
/// Move: it removes nothing more and opens nothing. Once it has caught up it removes what is left,
/// with no other Catalog change and no restart; cut again there, before a file is gone, its next
/// start does.
#[test]
fn what_a_removal_cut_short_left_goes_once_its_node_has_caught_up_with_no_other_catalog_change() {
    let removed = "retire.keyspaces_removed";
    let left = |cut_again: bool| {
        let faults: Vec<_> = (0..3)
            .map(|_| Arc::new(FaultFs::new(unsynced_fs())))
            .collect();
        let fs = faults.iter().map(|f| Arc::clone(f) as Arc<dyn Fs>);
        let cut = |k: usize| faults[k].arm_crash_point_at(removed, 1);
        let (network, dirs, mut nodes, c, [from, _]) = moved(fs.collect(), 1, cut);
        let files = shard_dir(&dirs[from], &c);
        until(Duration::from_secs(60), "the source is cut", || {
            faults[from].crashed()
        });
        let source = nodes.remove(from);
        for other in &nodes {
            network.partition(&source.id().to_string(), &other.id().to_string());
        }
        stop(&network, source);
        let version = nodes[0].coordinator.catalog().version;
        let disk = faults[from].recover();
        position_lost(&*disk, dirs[from].path());
        let fault = Arc::new(FaultFs::new(disk));
        let mut source = up_on(fault.clone(), dirs[from].path(), &network);
        // Long enough for a look, and what it finds to remove.
        std::thread::sleep(Duration::from_secs(2));
        assert_eq!(source.shard().placement, BTreeSet::from([source.id()]));
        assert_eq!(readyz(&source).0, StatusCode::SERVICE_UNAVAILABLE);
        assert!(files.exists(), "what is left goes");
        if cut_again {
            fault.arm_crash_point_at(removed, fault.crash_point_hits(removed) + 1);
        }
        network.heal();
        if cut_again {
            until(Duration::from_secs(60), "it is cut again", || {
                fault.crashed()
            });
            stop(&network, source);
            assert!(files.exists());
            source = up_on(fault.recover(), dirs[from].path(), &network);
        }
        nodes.insert(from, source);
        until(Duration::from_secs(60), "what was left goes", || {
            !files.exists() && readyz(&nodes[from]).0 == StatusCode::OK
        });
        assert!(agree(&nodes));
        assert_eq!(nodes[from].coordinator.catalog().version, version);
        assert!((0..60).all(|i| found(&nodes[from], i)));
        for node in nodes {
            stop(&network, node);
        }
    };
    std::thread::scope(|s| {
        for cut_again in [false, true] {
            s.spawn(move || left(cut_again));
        }
    });
}

/// The destination of a Move, restarted alone and its committed position lost, so on the Catalog of
/// before it, the other Nodes lost for good, is recovered on: its Raft log holds the Move, so it
/// serves the Shard moved, every document kept.
#[test]
fn a_node_restarted_on_a_catalog_of_before_a_move_is_recovered_on_with_the_shard_moved_to_it() {
    let (network, dirs, mut nodes, c, [_, to]) = moved(real(3), 1, |_| ());
    let destination = nodes[to].id();
    apart(&network, &nodes);
    let lost: BTreeSet<Uuid> = nodes.iter().map(Node::id).collect();
    let lost: BTreeSet<Uuid> = lost.into_iter().filter(|n| *n != destination).collect();
    for node in nodes.drain(..) {
        stop(&network, node);
    }
    position_lost(&RealFs, dirs[to].path());
    let node = up(dirs[to].path(), &network);
    assert!(!node.shard().placement.contains(&destination));
    assert!(shard_dir(&dirs[to], &c).exists());
    until(Duration::from_secs(120), "the recovery", || {
        let recovered = runtime().block_on(node.coordinator.recover(lost.clone(), true));
        recovered.is_ok_and(|r| r.made)
    });
    until(Duration::from_secs(60), "it serves the Shard", || {
        readyz(&node).0 == StatusCode::OK && node.shard().placement.contains(&destination)
    });
    assert!((0..60).all(|i| found(&node, i)));
    stop(&network, node);
}

/// The real filesystem, held at one step until released, as a disk that stalls there: crash point
/// `anew.voted`, in the middle of a start anew; the directory of a Shard's Replication WAL made,
/// before its Replica first opens; a Shard's selection record renamed into place, as an install
/// selects the Replica generation it imported; or, named `list {directory}`, that directory's first
/// listing, the ones after it passed.
struct Stalled {
    step: &'static str,
    /// Whether it was reached, and whether it is released.
    at: Mutex<(bool, bool)>,
    changed: Condvar,
}

impl Stalled {
    fn at(step: &'static str) -> Arc<Self> {
        Arc::new(Self {
            step,
            at: Mutex::default(),
            changed: Condvar::new(),
        })
    }

    fn reached(&self) -> bool {
        self.at.lock().unwrap().0
    }

    fn wait(&self) {
        let mut at = self.at.lock().unwrap();
        at.0 = true;
        let _at = self.changed.wait_while(at, |at| !at.1).unwrap();
    }

    /// Held at the step from now on, passed until then.
    fn arm(&self) {
        *self.at.lock().unwrap() = (false, false);
    }

    fn release(&self) {
        self.at.lock().unwrap().1 = true;
        self.changed.notify_all();
    }
}

impl Fs for Stalled {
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
        if to.ends_with(self.step) {
            self.wait();
        }
        RealFs.rename(from, to)
    }
    fn remove(&self, path: &Path) -> Result<(), FsError> {
        RealFs.remove(path)
    }
    fn list(&self, dir: &Path) -> Result<Vec<String>, FsError> {
        let listed = self.step.strip_prefix("list ");
        if listed.is_some_and(|step| dir.ends_with(step)) && !self.reached() {
            self.wait();
        }
        RealFs.list(dir)
    }
    fn create_dir_all(&self, path: &Path) -> Result<(), FsError> {
        if path.ends_with(self.step) {
            self.wait();
        }
        RealFs.create_dir_all(path)
    }
    fn sync_dir(&self, dir: &Path) -> Result<(), FsError> {
        RealFs.sync_dir(dir)
    }
    fn crash_point(&self, name: &str) -> Result<(), FsError> {
        if name == self.step {
            self.wait();
        }
        Ok(())
    }
}

/// A planned stop of a Node whose Replica starts its group anew, its disk stalled in the middle,
/// closes within its bound (thoth-ng-5eyq.26.13), and the Node started again finishes the start,
/// every document kept.
#[test]
fn a_planned_stop_does_not_wait_out_a_start_anew_held_on_its_disk() {
    let (network, dirs, mut nodes, c) = kept_on(4, 3, 3);
    let data = |k: &usize| c.shards[0].data_replicas.contains(&nodes[*k].id());
    let k = (1..4).find(data).unwrap();
    let from = StartedFrom::Survivor {
        node: nodes[k].id(),
    };
    let node = nodes.remove(k);
    stop(&network, node);
    let asked = nodes[0]
        .coordinator
        .start_group_anew((c.id, 1), c.version, 1, from);
    let slow = runtime().block_on(asked).unwrap_err();
    assert!(matches!(slow, ApiError::ClusterUnavailable(_)), "{slow:?}");
    let fs = Stalled::at("anew.voted");
    let node = up_on(fs.clone(), dirs[k].path(), &network);
    until(Duration::from_secs(60), "the start anew reached", || {
        fs.reached()
    });
    let began = Instant::now();
    node.coordinator.close();
    let took = began.elapsed();
    fs.release();
    // The planned stop's 20 s, and a loaded machine's margin.
    assert!(took < Duration::from_secs(25), "closed in {took:?}");
    stop(&network, node);
    nodes.insert(k, up(dirs[k].path(), &network));
    write(&nodes[k], 60);
    restored(&nodes, &c, (3, 0), 1);
    until(Duration::from_secs(60), "each Replica holds it", || {
        alike(&nodes, &c, 3, (0..10).chain([60]))
    });
    for node in nodes {
        stop(&network, node);
    }
}

/// A reset asked again as the first call's Node has yet to open its Replica, its disk slow, is
/// refused naming that Node, though it held a Replica told lost before: what the group started
/// acknowledges once open is kept, where a second start would drop it.
#[test]
fn a_reset_asked_again_before_its_node_opens_its_replica_starts_the_group_once() {
    let (network, dirs, nodes, c) = kept_on(4, 3, 3);
    let ids: Vec<Uuid> = nodes.iter().map(Node::id).collect();
    let k = (0..4).find(|k| c.shards[0].data_replicas.contains(&ids[*k]));
    let (k, through) = (k.unwrap(), (k.unwrap() + 1) % 4);
    for node in nodes {
        stop(&network, node);
    }
    for dir in &dirs {
        let _ = std::fs::remove_dir_all(shard_dir(dir, &c).join("wal"));
    }
    let fs = Stalled::at("shard-1/wal");
    let nodes: Vec<Node> = (dirs.iter().enumerate())
        .map(|(n, d)| match n == k {
            true => up_on(fs.clone(), d.path(), &network),
            false => up(d.path(), &network),
        })
        .collect();
    let reset = |confirm| {
        let node = &nodes[through].coordinator;
        runtime().block_on(node.reset_shard(c.id, 1, ids[k], confirm))
    };
    until(Duration::from_secs(60), "the reset's dry run", || {
        reset(false).is_ok()
    });
    // Made, and its Node slower to run it than the call waits.
    until(Duration::from_secs(120), "the reset", || {
        match reset(true) {
            Err(ApiError::ResetRefused(why)) if why.contains("changed at version") => false,
            Err(ApiError::ClusterUnavailable(why)) => why.contains("starts anew"),
            other => panic!("{other:?}"),
        }
    });
    until(Duration::from_secs(60), "its open reached", || fs.reached());
    let s = nodes[through].shard();
    assert!(s.placement.contains(&ids[k]), "{s:?}");
    for confirm in [false, true] {
        match reset(confirm) {
            Err(ApiError::ResetRefused(why)) => {
                assert!(why.contains(&ids[k].to_string()), "{why}");
                assert!(why.contains("yet to open"), "{why}");
            }
            other => panic!("{other:?}"),
        }
    }
    assert_eq!(nodes[through].shard(), s, "nothing changed");
    fs.release();
    write(&nodes[through], 80);
    restored(&nodes, &c, (3, 0), 1);
    until(Duration::from_secs(60), "each Replica holds it", || {
        alike(&nodes, &c, 3, [80])
    });
    for node in nodes {
        stop(&network, node);
    }
}

/// The Catalog change `request` proposes to the Leader, if it does.
fn change_of(request: &[u8]) -> Option<String> {
    let Ok(Cbor::Map(call)) = ciborium::from_reader::<Cbor, _>(request) else {
        return None;
    };
    let (Cbor::Text(name), Cbor::Map(fields)) = call.first()? else {
        return None;
    };
    let field = |(k, _): &&(Cbor, Cbor)| k.as_text() == Some("change");
    let (_, change) = fields.iter().find(field).filter(|_| name == "Change")?;
    let change = change.as_map()?.first()?.0.as_text()?;
    Some(change.to_owned())
}

/// The Catalog changes proposed to the Leader that no Node takes, until taken off the list.
type HeldBack = Arc<Mutex<Vec<&'static str>>>;

/// Collection `kept` on 4 Nodes, its Shard's group to start anew from nothing on Node 3, which
/// held a Data Replica of it or not, and does not vote for the Catalog's Leader: every Catalog
/// holds that change, and none the Node's report that its state of before is gone, which is held
/// back, as is any further Data Replica's placing.
fn awaiting_its_start() -> (
    Arc<InMemoryNetwork>,
    Vec<tempfile::TempDir>,
    Vec<Node>,
    Collection,
    HeldBack,
) {
    let (network, dirs, nodes, c) = kept_on(4, 3, 3);
    let x = nodes[3].id();
    assert!(!nodes[0].coordinator.catalog().nodes[&x].voter);
    let held: HeldBack = Arc::new(Mutex::new(vec!["ReplacementEmpty", "DataReplicaPlaced"]));
    for node in &nodes[..3] {
        let held = Arc::clone(&held);
        network.wrap(&node.id().to_string(), |handler| {
            Arc::new(move |request: Vec<u8>| {
                let change = change_of(&request).unwrap_or_default();
                if !held.lock().unwrap().contains(&&*change) {
                    return handler(request);
                }
                let mut refused = Vec::new();
                let answer = Err::<(), String>("held back by the test".into());
                ciborium::into_writer(&answer, &mut refused).unwrap();
                Box::pin(async move { refused })
            })
        });
    }
    let from = StartedFrom::Nothing { node: x };
    let asked = nodes[0]
        .coordinator
        .start_group_anew((c.id, 1), c.version, 1, from);
    let slow = runtime().block_on(asked).unwrap_err();
    assert!(matches!(slow, ApiError::ClusterUnavailable(_)), "{slow:?}");
    until(Duration::from_secs(60), "its state of before gone", || {
        !shard_dir(&dirs[3], &c).exists() && nodes.iter().all(|n| n.shard().starts_empty(x))
    });
    (network, dirs, nodes, c, held)
}

/// Node 3's report let through, its group starts there, alone, and acknowledges writes 70 to 75.
fn started(nodes: &[Node], c: &Collection, held: &HeldBack) {
    *held.lock().unwrap() = vec!["DataReplicaPlaced"];
    until(Duration::from_secs(60), "its group started", || {
        running(&nodes[3], c.identity(0)).is_some_and(|r| r.shard_incarnation() == 1)
    });
    for i in 70..76 {
        write(&nodes[3], i);
    }
}

/// A Node that started a group from nothing, alone, and acknowledged writes, restarted with no
/// Leader reached and its committed position lost: it starts on the Catalog of its last snapshot,
/// which has it start that group from nothing still, with no Placement there, so nothing to confirm
/// a removal but that record. It removes nothing, and with the others reached again, every write is
/// read back.
#[test]
fn a_node_restarted_on_a_catalog_that_awaits_the_start_it_made_keeps_what_it_wrote_since() {
    let (network, dirs, mut nodes, c, held) = awaiting_its_start();
    let x = nodes[3].id();
    snapshot_taken(&nodes);
    started(&nodes, &c, &held);
    let down = nodes.remove(3);
    for other in &nodes {
        network.partition(&x.to_string(), &other.id().to_string());
    }
    stop(&network, down);
    position_lost(&RealFs, dirs[3].path());
    nodes.push(up(dirs[3].path(), &network));
    let s = nodes[3].shard();
    assert!(s.starts_empty(x) && s.shard_incarnation == 1, "{s:?}");
    // Long enough for a look and what it finds to remove.
    std::thread::sleep(Duration::from_secs(3));
    let docs = shard_dir(&dirs[3], &c).join("docs");
    assert!(docs.exists(), "its state is kept");
    network.heal();
    held.lock().unwrap().clear();
    write(&nodes[1], 76);
    restored(&nodes, &c, (3, 0), 1);
    until(Duration::from_secs(60), "each Replica holds it", || {
        alike(&nodes, &c, 3, 70..77)
    });
    for node in nodes {
        stop(&network, node);
    }
}

/// `answer`, a promise's without the last entry its Node holds, any other as it is.
fn without_last_entry(answer: Vec<u8>) -> Vec<u8> {
    let Ok(Cbor::Map(mut read)) = ciborium::from_reader(&answer[..]) else {
        return answer;
    };
    let Some((_, Cbor::Map(promised))) = read.first_mut() else {
        return answer;
    };
    if !promised.iter().any(|(k, _)| k.as_text() == Some("refused")) {
        return answer;
    }
    promised.retain(|(k, _)| k.as_text() != Some("last"));
    let mut out = Vec::new();
    ciborium::into_writer(&Cbor::Map(read), &mut out).unwrap();
    out
}

/// The Catalog taken back for good to before a Node's report that it held nothing, its group
/// started since and writes acknowledged: recovered on a former Leader cut off before it, whose
/// changes no majority took are as many as those it lacks. Refused, naming that Node, which holds
/// the later entry (thoth-ng-5eyq.97); its answers without that entry, compared by version, let it
/// by. The Node keeps its state and is placed with it: every write is read back, and
/// the group is given its other Replicas.
#[test]
fn a_node_whose_start_the_recovered_catalog_awaits_again_is_placed_with_what_it_holds() {
    let (network, _dirs, mut nodes, c, held) = awaiting_its_start();
    let x = nodes[3].id();
    let first = nodes[0].id().to_string();
    for other in &nodes[1..] {
        network.partition(&first, &other.id().to_string());
    }
    let leader = Arc::clone(&nodes[0].coordinator);
    let uncommitted = std::thread::spawn(move || {
        let sets = (0..20).map(|i| leader.set_replication_heartbeat(1_100 + i));
        runtime().block_on(futures_util::future::join_all(sets))
    });
    started(&nodes, &c, &held);
    let took = nodes[3].coordinator.catalog().version;
    assert!(uncommitted.join().unwrap().iter().all(Result::is_err));
    let lost: BTreeSet<Uuid> = nodes[1..3].iter().map(Node::id).collect();
    for _ in 0..2 {
        let node = nodes.remove(1);
        stop(&network, node);
    }
    network.heal();
    let refused = |confirm| {
        let recovered = nodes[0].coordinator.recover(lost.clone(), confirm);
        let refused = runtime().block_on(recovered).unwrap_err();
        refused.to_string()
    };
    let later = format!("Node {x} holds a later Catalog");
    until(Duration::from_secs(120), "refused", || {
        refused(false).contains(&later)
    });
    assert!(refused(true).contains(&later));
    network.wrap(&x.to_string(), |handler| {
        Arc::new(move |request: Vec<u8>| {
            let answered = handler(request);
            Box::pin(async move { without_last_entry(answered.await) })
        })
    });
    let mut told = String::new();
    until(Duration::from_secs(120), "the recovery", || {
        let recovered = runtime().block_on(nodes[0].coordinator.recover(lost.clone(), true));
        let made = recovered.as_ref().is_ok_and(|r| r.made);
        let saw = format!("{:?}", recovered.map(|r| (r.made, r.held)));
        if saw != told {
            println!("Node 3 at version {took}: {saw}");
            told = saw;
        }
        made
    });
    let s = nodes[0].shard();
    assert!(s.starts_empty(x) && s.shard_incarnation == 1, "{s:?}");
    held.lock().unwrap().clear();
    write(&nodes[0], 76);
    restored(&nodes, &c, (2, 0), 1);
    until(Duration::from_secs(60), "each Replica holds it", || {
        alike(&nodes, &c, 2, 70..77)
    });
    for node in nodes {
        stop(&network, node);
    }
}

/// Collection `kept` of two Shards on 3 Nodes, each holding both, and the Node one of whose Replicas,
/// of the first Shard, installs a Shard snapshot, held as its disk selects what it imported: each
/// Node's files, and that Node's place.
#[allow(clippy::type_complexity)]
fn installing() -> (
    Arc<InMemoryNetwork>,
    Vec<tempfile::TempDir>,
    Vec<Arc<Stalled>>,
    Vec<Node>,
    Collection,
    usize,
) {
    let network = InMemoryNetwork::new(0, Faults::default());
    let dirs: Vec<_> = (0..3).map(|_| tempfile::tempdir().unwrap()).collect();
    let slow: Vec<_> = (0..3).map(|_| Stalled::at("shard-1")).collect();
    let nodes: Vec<Node> = (dirs.iter().zip(&slow))
        .map(|(dir, fs)| {
            let mut config = node_config(dir.path());
            // A Replica a few dozen entries behind is sent a Shard snapshot.
            config.server.replication_retention = Some((16, 16));
            config.server.snapshot_chunk_bytes = Some(4 << 10);
            fs.release();
            up_as(fs.clone(), &config, &network)
        })
        .collect();
    let first = nodes[0].id().to_string();
    for node in &nodes[1..] {
        let joined = node.coordinator.join(first.clone());
        runtime().block_on(joined).unwrap();
    }
    let c = create(&nodes, (2, 3, 3));
    let identity = c.identity(0);
    let p = led(&nodes, identity);
    let k = (1..3).find(|k| *k != p).unwrap();
    // Behind what the others retain of the Shard.
    for (_, other) in nodes.iter().enumerate().filter(|(n, _)| *n != k) {
        network.partition(&nodes[k].id().to_string(), &other.id().to_string());
    }
    for i in 0..150 {
        write(&nodes[p], i);
    }
    slow[k].arm();
    network.heal();
    until(Duration::from_secs(60), "its install reached", || {
        slow[k].reached()
    });
    (network, dirs, slow, nodes, c, k)
}

/// The group of `c`'s first Shard started anew through `node` from `from`, asked again while a
/// Node's report changes the Collection, or the Catalog has no Leader.
fn start_anew(node: &Node, c: &Collection, from: StartedFrom) -> Result<(), ApiError> {
    loop {
        let read = node.coordinator.catalog();
        let read = read.collection(1, "kept").unwrap().version;
        let asked = node.coordinator.start_group_anew((c.id, 1), read, 1, from);
        match runtime().block_on(asked) {
            Err(ApiError::ResetRefused(why)) if why.contains("changed at version") => {}
            Err(ApiError::ClusterUnavailable(why)) if !why.contains("starts anew") => {
                println!("{why}");
                std::thread::sleep(Duration::from_millis(500));
            }
            started => return started,
        }
    }
}

/// What holds an install over a Replica's state at its last line logged, if set: the generation it
/// switched from let go, the one it put in place still held by its Replica's state machine, whose
/// task it ends. The tests of this file that install over a state run one at a time ([`INSTALLS`]).
static ENDING: Mutex<Option<Arc<Stalled>>> = Mutex::new(None);
static INSTALLS: Mutex<()> = Mutex::new(());

struct Lines;

impl<S: tracing::Subscriber> Layer<S> for Lines {
    fn register_callsite(&self, line: &'static tracing::Metadata<'static>) -> Interest {
        match line.target() == "thoth_replication::group" {
            true => Interest::always(),
            false => Interest::never(),
        }
    }

    fn on_event(&self, line: &tracing::Event<'_>, _: Context<'_, S>) {
        let mut told = String::new();
        line.record(&mut |field: &Field, value: &dyn std::fmt::Debug| {
            if field.name() == "message" {
                told = format!("{value:?}");
            }
        });
        if told.starts_with("Shard snapshot installed") {
            let ending = ENDING.lock().unwrap().clone();
            if let Some(ending) = ending {
                ending.wait();
            }
        }
    }
}

/// A Shard's group starts anew as one of its Replicas installs a Shard snapshot of the group of
/// before, its disk slow to select what it imported, on a Node that holds another Shard of the
/// Collection. That Node named the survivor, its Replica opens over the generation installed and
/// starts the group; another named, its state goes and its Node is placed again. Fails with the
/// generation hosted once its Replica was taken out (thoth-ng-5eyq.98): neither happens.
#[test]
fn a_shard_snapshot_being_installed_as_its_group_starts_anew_ends_with_its_replica() {
    let _one = INSTALLS.lock().unwrap_or_else(|p| p.into_inner());
    for named in [true, false] {
        println!("the Node installing named the survivor {named}");
        let (network, _dirs, slow, nodes, c, k) = installing();
        let identity = c.identity(0);
        let other = (0..3).find(|n| *n != k).unwrap();
        let node = nodes[if named { k } else { other }].id();
        let from = StartedFrom::Survivor { node };
        std::thread::scope(|on| {
            let starting = on.spawn(|| start_anew(&nodes[0], &c, from));
            until(Duration::from_secs(60), "its Node told", || {
                nodes[k].shard().shard_incarnation == 1
            });
            // Its Replica stopping, the install held still.
            std::thread::sleep(Duration::from_secs(2));
            slow[k].release();
            let started = starting.join().unwrap();
            println!("{started:?}");
        });
        restored(&nodes, &c, (3, 0), 1);
        for i in 150..160 {
            write(&nodes[(i % 3) as usize], i);
        }
        let held = |n: &Node, i: u64| {
            let shard = running(n, identity).and_then(|r| r.shard());
            let found = shard.map(|s| s.get(format!("pk-{i}").as_bytes()).unwrap());
            found.flatten().is_some()
        };
        until(Duration::from_secs(60), "each Replica holds alike", || {
            (0..160).all(|i| nodes.iter().all(|n| held(n, i) == held(&nodes[0], i)))
        });
        for node in nodes {
            stop(&network, node);
        }
    }
}

/// A Replica whose stop finds an install under way opens again only once that install let go of the
/// Shard: past the generation it switched from, closed, it still holds the one it put in place,
/// which opens once at a time. The Node then opens it, where an open before finds it held and leaves
/// the Replica not open until the Node restarts.
#[test]
fn a_replica_opens_again_only_once_an_install_its_stop_found_let_go_of_its_shard() {
    let _one = INSTALLS.lock().unwrap_or_else(|p| p.into_inner());
    let (network, _dirs, slow, nodes, c, k) = installing();
    let ending = Stalled::at("");
    *ENDING.lock().unwrap() = Some(Arc::clone(&ending));
    let lines = tracing_subscriber::registry().with(Lines);
    tracing::subscriber::set_global_default(lines).unwrap();
    let from = StartedFrom::Survivor {
        node: nodes[k].id(),
    };
    std::thread::scope(|on| {
        let starting = on.spawn(|| start_anew(&nodes[0], &c, from));
        until(Duration::from_secs(60), "its Node told", || {
            nodes[k].shard().shard_incarnation == 1
        });
        slow[k].release();
        until(Duration::from_secs(60), "its install about to end", || {
            ending.reached()
        });
        // Long enough for an open that did not wait.
        std::thread::sleep(Duration::from_secs(3));
        let (_, ready) = readyz(&nodes[k]);
        let runs = running(&nodes[k], c.identity(0)).is_some();
        *ENDING.lock().unwrap() = None;
        ending.release();
        assert_eq!(ready["not_open"], json!([]), "it waits: {ready}");
        assert!(!runs, "it waits");
        println!("{:?}", starting.join().unwrap());
    });
    restored(&nodes, &c, (3, 0), 1);
    for node in nodes {
        stop(&network, node);
    }
}

/// Asked what it holds of a Shard by a call that read its Collection at a version its Catalog has
/// yet to reach, a Node answers once its Catalog does; past 5 s, that it is not open, as the change
/// that places it there may be the next it applies.
#[test]
fn a_node_whose_catalog_is_behind_says_what_it_holds_once_it_caught_up_and_within_5_s() {
    let (network, _dirs, nodes, c) = kept_on(5, 3, 3);
    let identity = c.identity(0);
    // Not the first, which leads the Catalog.
    let placed = |k: &usize| c.shards[0].placement.contains(&nodes[*k].id());
    let k = (1..5).find(|k| !placed(k)).unwrap();
    let id = nodes[k].id().to_string();
    let saved: Arc<Mutex<Option<Handler>>> = Arc::default();
    let keep = Arc::clone(&saved);
    network.wrap(&id, move |handler: Handler| {
        *keep.lock().unwrap() = Some(Arc::clone(&handler));
        Arc::new(move |request: Vec<u8>| match catalog_append(&request) {
            true => Box::pin(std::future::pending::<Vec<u8>>()),
            false => handler(request),
        })
    });
    let alter = json!({ "put_fields": { "author": { "text": {} } } }).to_string();
    let path = format!("{COLLECTIONS}/kept");
    println!(
        "{:?}",
        runtime().block_on(call(&nodes[0].api, "PATCH", &path, &alter))
    );
    let read = nodes[0].coordinator.catalog();
    let read = read.collection(1, "kept").unwrap().version;
    assert!(read > c.version);
    let key = Some(blake3::hash(b"cluster-key-for-tests"));
    let client = ShardClient::new(network.keyed(key).transport("a test"), &id);
    let ask = |read| {
        let began = Instant::now();
        let held = runtime().block_on(client.replica_held(identity, read));
        (held.unwrap().1, began.elapsed())
    };
    let (held, took) = ask(c.version);
    assert_eq!(held, Holding::Nothing {}, "it is not behind that version");
    assert!(took < Duration::from_secs(4), "{took:?}");
    let (held, took) = ask(read);
    let behind = matches!(&held, Holding::NotOpen { why } if why.contains("behind"));
    assert!(behind, "{held:?}");
    assert!(took >= Duration::from_secs(5), "{took:?}");
    let caught_up = std::thread::scope(|on| {
        let asked = on.spawn(|| ask(read));
        std::thread::sleep(Duration::from_secs(1));
        let handler = saved.lock().unwrap().take().unwrap();
        network.wrap(&id, move |_| handler);
        asked.join().unwrap()
    });
    assert_eq!(caught_up.0, Holding::Nothing {});
    assert!(caught_up.1 >= Duration::from_millis(900), "{caught_up:?}");
    for node in nodes {
        stop(&network, node);
    }
}

/// A Shard loses two of its three Data Replicas with their Nodes, the third behind, and its
/// Search-only Replica ahead of it: the recovery is refused, changing nothing, while a lost Node is
/// not named or one named runs; its dry run tells what it would keep; and confirmed, the group
/// starts anew from the Search-only Replica, with every write it held. What clients began goes on
/// there: a Delete job cut short in the middle ends, each document once; a write sent again under
/// its Op id is answered as it was; an alter made with the group stopped activates. The lost Nodes
/// returning, their state goes, and the Shard has its Replicas back.
#[test]
fn a_shard_that_lost_its_majority_goes_on_from_the_replica_that_holds_the_most_with_what_was_begun()
{
    let (network, dirs, mut nodes, c) = kept_on(5, 3, 4);
    let identity = c.identity(0);
    let ids: Vec<Uuid> = nodes.iter().map(Node::id).collect();
    let five = nodes[0].coordinator.set_voter_count(5);
    runtime().block_on(five).unwrap();
    until(Duration::from_secs(60), "five voters", || {
        let catalog = nodes[0].coordinator.catalog();
        catalog.nodes.values().filter(|n| n.voter).count() == 5
    });
    let s = nodes[0].shard();
    let p = ids[led(&nodes, identity)];
    let data: Vec<Uuid> = s
        .data_replicas
        .iter()
        .copied()
        .filter(|n| *n != p)
        .collect();
    let (gone, behind) = ([p, data[0]], data[1]);
    let ahead = *s.search_only_replicas.keys().next().unwrap();
    let through = *ids.iter().find(|n| !s.placement.contains(n)).unwrap();
    let why = unrecovered(of(&nodes, through), &c, &[]);
    assert!(why.contains("nothing to recover"), "{why}");

    let cut = |from: Uuid| {
        for other in ids.iter().filter(|n| **n != from) {
            network.partition(&from.to_string(), &other.to_string());
        }
    };
    cut(behind);
    for i in 10..80 {
        write(of(&nodes, p), i);
    }
    let first = write_as(of(&nodes, p), 80, "op-80");
    let jobs = format!("{COLLECTIONS}/kept/delete-jobs");
    let filter = json!({ "filter": { "range": { "field": "year", "lt": 2070 } } }).to_string();
    // Each chunk commits only after some milliseconds, so the job is cut in the middle on any disk.
    let slow = Faults {
        max_delay: Duration::from_millis(30),
        ..Faults::default()
    };
    network.set_faults(slow);
    let (node, op) = (of(&nodes, p), [("Op-Id", "job")]);
    let submit = || call_with(&node.api, "POST", &jobs, &op, &filter);
    let (_, job) = answered(&[StatusCode::ACCEPTED], submit);
    let job = job["job_id"].as_str().unwrap().to_owned();
    let number = u64::from_str_radix(&job, 16).unwrap();
    let deleted = |on: Uuid| {
        let shard = running(of(&nodes, on), identity).unwrap().shard().unwrap();
        shard.pin().manifest().visibility.delete_job(number)
    };
    until(Duration::from_secs(60), "the job begun", || {
        deleted(ahead).is_some_and(|job| job.resolved >= Some(3))
    });
    cut(gone[0]);
    cut(gone[1]);
    network.set_faults(Faults::default());
    let begun = deleted(ahead).unwrap();
    assert_eq!(begun.state, DeleteJobState::Pending, "{begun:?}");
    for id in gone {
        stop(&network, take(&mut nodes, id));
    }
    network.heal();
    let node = of(&nodes, through);
    counted_down(node, &gone);
    // An alter, whose definition no Shard activates meanwhile.
    let alter = json!({ "put_fields": { "author": { "text": {} } } }).to_string();
    let base = format!("{COLLECTIONS}/kept");
    let _ = runtime().block_on(call(&node.api, "PATCH", &base, &alter));
    let active = |n: &Node| {
        let catalog = n.coordinator.catalog();
        let c = catalog.collection(1, "kept").unwrap();
        let declared = c.definitions(&c.declared_ids().unwrap());
        assert!(c.fields.contains_key("author"), "altered");
        declared.iter().all(|d| c.active.contains(d))
    };
    assert!(!active(node), "its definition activates with no majority");

    let before = node.shard();
    let why = unrecovered(node, &c, &[]);
    assert!(why.contains("does not say what it holds"), "{why}");
    assert!(gone.iter().any(|n| why.contains(&n.to_string())), "{why}");
    let why = unrecovered(node, &c, &gone[..1]);
    assert!(why.contains(&gone[1].to_string()), "{why}");
    let why = unrecovered(node, &c, &[gone[0], gone[1], behind]);
    assert!(
        why.contains(&format!("Node {behind}, named lost, is up")),
        "{why}"
    );
    let reset = node.coordinator.reset_shard(c.id, 1, through, true);
    match runtime().block_on(reset) {
        Err(ApiError::ResetRefused(why)) => assert!(why.contains("/recover"), "{why}"),
        other => panic!("{other:?}"),
    }
    let (status, asked) = recover(node, &c, &gone, false);
    assert_eq!(status, StatusCode::OK, "{asked}");
    let last = |n: Uuid| {
        let replica = running(of(&nodes, n), identity).unwrap();
        let m = replica.raft().metrics().borrow_watched().clone();
        json!(m.last_log_index.unwrap())
    };
    assert_eq!(asked["recovered"], json!(false), "{asked}");
    assert_eq!(asked["from"], json!(ahead), "{asked}");
    assert_eq!(asked["last_entry"]["index"], last(ahead), "{asked}");
    assert!(asked["held"].as_u64() > first["seq"].as_u64(), "{asked}");
    assert_eq!(asked["shard_incarnation"], json!(1), "{asked}");
    let replicas = asked["replicas"].as_array().unwrap();
    assert_eq!(replicas.len(), 2, "{asked}");
    let other = replicas
        .iter()
        .find(|r| r["node"] == json!(behind))
        .unwrap();
    assert_eq!(other["last_entry"]["index"], last(behind), "{asked}");
    assert!(last(behind).as_u64() < last(ahead).as_u64(), "{asked}");
    assert_eq!(node.shard(), before, "nothing changed");

    let made = recovered(node, &c, &gone);
    assert_eq!(made["from"], json!(ahead), "{made}");
    assert_eq!(made["shard_incarnation"], json!(1), "{made}");
    write(node, 90);
    let again = write_as(of(&nodes, behind), 80, "op-80");
    assert_eq!(again, first, "the first outcome");
    for id in gone {
        let at = ids.iter().position(|n| *n == id).unwrap();
        nodes.push(up(dirs[at].path(), &network));
    }
    restored(&nodes, &c, (3, 1), 1);
    let state = format!("{jobs}/{job}");
    until(Duration::from_secs(120), "the job ended", || {
        let read = || call(&of(&nodes, behind).api, "GET", &state, "");
        let (_, job) = answered(&[StatusCode::OK], read);
        assert_ne!(job["state"], json!("aborted"), "{job}");
        job["state"] == json!("completed") && job["resolved"] == json!(70)
    });
    until(Duration::from_secs(60), "each Replica holds it", || {
        alike(&nodes, &c, 4, (70..81).chain([90]))
    });
    until(Duration::from_secs(120), "the alter activated", || {
        nodes.iter().all(active)
    });
    for node in nodes {
        stop(&network, node);
    }
}

/// A group started anew from one Replica stops at two Data Replicas, both of which each commit
/// needs, as the second's Node is lost for good: it is recovered again, from the first, by one of
/// two calls made at once on two Nodes. The other is refused, as the group is to start already, or
/// did.
#[test]
fn a_shard_stopped_at_two_data_replicas_whose_second_is_lost_is_recovered_from_the_first() {
    let (network, dirs, mut nodes, c) = kept_on(4, 3, 3);
    let ids: Vec<Uuid> = nodes.iter().map(Node::id).collect();
    let first = (1..4).find(|k| c.shards[0].placement.contains(&ids[*k]));
    let first = ids[first.unwrap()];
    // No third Data Replica is placed until released.
    let held = Arc::new(Mutex::new(true));
    for node in &nodes {
        let (held, catalog) = (Arc::clone(&held), Arc::downgrade(&node.coordinator));
        network.wrap(&node.id().to_string(), |handler| {
            Arc::new(move |request: Vec<u8>| {
                let placed = change_of(&request).is_some_and(|c| c == "DataReplicaPlaced");
                let two = catalog.upgrade().is_some_and(|c| {
                    let catalog = c.catalog();
                    let c = catalog.collection(1, "kept").unwrap();
                    c.shards[0].data_replicas.len() == 2
                });
                if !(placed && two && *held.lock().unwrap()) {
                    return handler(request);
                }
                let mut refused = Vec::new();
                let answer = Err::<(), String>("held back by the test".into());
                ciborium::into_writer(&answer, &mut refused).unwrap();
                Box::pin(async move { refused })
            })
        });
    }
    let from = StartedFrom::Survivor { node: first };
    start_anew(&nodes[0], &c, from).unwrap();
    restored(&nodes, &c, (2, 0), 1);
    write(of(&nodes, first), 20);
    let two = nodes[0].shard().data_replicas;
    let second = *two.iter().find(|n| **n != first).unwrap();
    until(Duration::from_secs(60), "each Replica holds it", || {
        alike(&nodes, &c, 2, (0..10).chain([20]))
    });
    stop(&network, take(&mut nodes, second));
    let node = of(&nodes, first);
    counted_down(node, &[second]);
    let why = unrecovered(node, &c, &[]);
    assert!(why.contains(&second.to_string()), "{why}");
    let other = nodes.iter().find(|n| n.id() != first).unwrap();
    let both = std::thread::scope(|on| {
        let calls = [node, other].map(|n| on.spawn(|| confirmed(n, &c, &[second])));
        calls.map(|call| call.join().unwrap())
    });
    let made = both.iter().filter(|(status, _)| *status == StatusCode::OK);
    let made: Vec<_> = made.map(|(_, answer)| answer["from"].clone()).collect();
    assert_eq!(made, [json!(first)], "{both:?}");
    *held.lock().unwrap() = false;
    write(node, 21);
    let at = ids.iter().position(|n| *n == second).unwrap();
    nodes.push(up(dirs[at].path(), &network));
    restored(&nodes, &c, (3, 0), 2);
    until(Duration::from_secs(60), "each Replica holds it", || {
        alike(&nodes, &c, 3, (0..10).chain([20, 21]))
    });
    // A Shard of one copy has no other to recover it from, and one not listed is not found.
    let decl = json!({ "name": "single", "shards": 1, "fields": { "title": {} } }).to_string();
    answered(&[StatusCode::CREATED], || {
        call(&nodes[0].api, "POST", COLLECTIONS, &decl)
    });
    let single = nodes[0].coordinator.catalog();
    let single = single.collection(1, "single").unwrap().clone();
    let why = unrecovered(&nodes[0], &single, &[]);
    assert!(why.contains("it has one copy"), "{why}");
    let gone = Collection {
        id: Uuid::nil(),
        ..single
    };
    let (status, answer) = recover(&nodes[0], &gone, &[], true);
    assert_eq!(status, StatusCode::NOT_FOUND, "{answer}");
    for node in nodes {
        stop(&network, node);
    }
}

/// The Node of the Replica a recovery kept is lost before its group starts. The others, placed no
/// more, kept what they hold until a group confirms it may go: a second recovery takes one of
/// them. Between its dry run and its confirmation the Replica it told of loses its state too: the
/// confirmed call judges again, and keeps the last.
#[test]
fn a_kept_replica_lost_before_its_group_starts_is_passed_over_for_one_the_catalog_places_no_more() {
    let (network, dirs, mut nodes, c) = kept_on(4, 3, 3);
    let ids: Vec<Uuid> = nodes.iter().map(Node::id).collect();
    let placed = |k: &usize| c.shards[0].placement.contains(&ids[*k]);
    let first = ids[(1..4).find(placed).unwrap()];
    stop(&network, take(&mut nodes, first));
    let from = StartedFrom::Survivor { node: first };
    let slow = start_anew(&nodes[0], &c, from).unwrap_err();
    assert!(matches!(slow, ApiError::ClusterUnavailable(_)), "{slow:?}");
    until(Duration::from_secs(60), "the others taken out", || {
        nodes.iter().all(|n| running(n, c.identity(0)).is_none())
    });
    let through = ids.iter().find(|n| !c.shards[0].placement.contains(n));
    let through = *through.unwrap();
    counted_down(of(&nodes, through), &[first]);
    let why = unrecovered(of(&nodes, through), &c, &[]);
    assert!(why.contains(&first.to_string()), "{why}");
    let (status, asked) = recover(of(&nodes, through), &c, &[first], false);
    assert_eq!(status, StatusCode::OK, "{asked}");
    assert_eq!(asked["shard_incarnation"], json!(2), "{asked}");
    assert_eq!(asked["replicas"].as_array().unwrap().len(), 2, "{asked}");
    let told: Uuid = asked["from"].as_str().unwrap().parse().unwrap();
    let at = |id: Uuid| ids.iter().position(|n| *n == id).unwrap();
    stop(&network, take(&mut nodes, told));
    std::fs::remove_dir_all(shard_dir(&dirs[at(told)], &c).join("wal")).unwrap();
    nodes.push(up(dirs[at(told)].path(), &network));
    let last = ids.iter().find(|n| ![first, told, through].contains(n));
    let node = of(&nodes, through);
    counted_down(node, &[first]);
    let made = recovered(node, &c, &[first]);
    assert_eq!(made["from"], json!(last.unwrap()), "{made}");
    write(node, 30);
    nodes.push(up(dirs[at(first)].path(), &network));
    restored(&nodes, &c, (3, 0), 2);
    until(Duration::from_secs(60), "each Replica holds it", || {
        alike(&nodes, &c, 3, (0..10).chain([30]))
    });
    for node in nodes {
        stop(&network, node);
    }
}

/// Whether `request` asks a Data Replica for its group's Membership, as a Node does before it
/// removes the state of a Replica placed there no more.
fn asks_membership(request: &[u8]) -> bool {
    let Ok(Cbor::Map(call)) = ciborium::from_reader::<Cbor, _>(request) else {
        return false;
    };
    let Some((_, Cbor::Map(fields))) = call.first() else {
        return false;
    };
    let asks =
        |(k, v): &(Cbor, Cbor)| k.as_text() == Some("message") && v.as_text() == Some("Membership");
    fields.iter().any(asks)
}

/// A Data Replica replaced, its Node cut off from its group's word that its state may go, then
/// every Replica placed loses its state, each Node up: the Shard goes on from the one placed no
/// more, of the Shard incarnation the Catalog names still. That one, its Node draining still, is
/// replaced again and reclaimed, also where no look of the reclaim begun before saw it placed
/// (thoth-ng-5eyq.111).
#[test]
fn a_shard_whose_placed_replicas_all_lost_their_state_is_recovered_from_one_placed_no_more() {
    let (network, dirs, mut nodes, c) = kept_on(4, 3, 3);
    let ids: Vec<Uuid> = nodes.iter().map(Node::id).collect();
    let placed = |k: &usize| c.shards[0].placement.contains(&ids[*k]);
    let kept = ids[(1..4).find(placed).unwrap()];
    for node in nodes.iter().filter(|n| n.id() != kept) {
        network.wrap(&node.id().to_string(), |handler| {
            Arc::new(move |request: Vec<u8>| match asks_membership(&request) {
                true => Box::pin(std::future::pending::<Vec<u8>>()),
                false => handler(request),
            })
        });
    }
    let drain = nodes[0].coordinator.drain(kept, true);
    runtime().block_on(drain).unwrap();
    until(
        Duration::from_secs(120),
        "its Data Replica replaced",
        || {
            let s = nodes[0].shard();
            !s.placement.contains(&kept) && s.placement.len() == 3 && s.replacements.is_empty()
        },
    );
    let others: Vec<Uuid> = ids.iter().copied().filter(|n| *n != kept).collect();
    for id in &others {
        stop(&network, take(&mut nodes, *id));
    }
    for id in &others {
        let at = ids.iter().position(|n| n == id).unwrap();
        std::fs::remove_dir_all(shard_dir(&dirs[at], &c).join("wal")).unwrap();
        nodes.push(up(dirs[at].path(), &network));
    }
    let node = of(&nodes, others[0]);
    counted_down(node, &[]);
    let mut made = Value::Null;
    // Each Node's report of its loss changes the Collection, and one just started opens still.
    until(Duration::from_secs(120), "the recovery", || {
        let (status, answer) = recover(node, &c, &[], true);
        made = answer;
        status == StatusCode::OK
    });
    assert_eq!(made["from"], json!(kept), "{made}");
    assert_eq!(made["held"], Value::Null, "not open: {made}");
    write(node, 40);
    until(Duration::from_secs(120), "that one replaced again", || {
        let s = node.shard();
        !s.placement.contains(&kept) && s.placement.len() == 3 && s.replacements.is_empty()
    });
    restored(&nodes, &c, (3, 0), 1);
    until(Duration::from_secs(60), "each Replica holds it", || {
        alike(&nodes, &c, 3, (0..10).chain([40]))
    });
    for node in nodes {
        stop(&network, node);
    }
}

/// A Search-only Replica placed on its Node again, then no more, between two looks of its reclaim,
/// the first held on its disk: the Replica opened meanwhile is closed at the next look, and its
/// state reclaimed. Fails with it closed only as the reclaim begins: it runs until its Node restarts
/// (thoth-ng-5eyq.111).
#[test]
fn a_replica_placed_again_and_no_more_between_two_looks_of_its_reclaim_is_reclaimed() {
    let held: Vec<_> = (0..4).map(|_| Stalled::at("list shard-1/wal")).collect();
    held.iter().for_each(|fs| fs.release());
    let (network, dirs, nodes) = joined_on(held.iter().map(|fs| fs.clone() as _).collect());
    let c = create(&nodes, (1, 3, 4));
    let identity = c.identity(0);
    write(&nodes[0], 0);
    until(Duration::from_secs(60), "each Replica holds it", || {
        alike(&nodes, &c, 4, [0])
    });
    let on = *c.shards[0].search_only_replicas.keys().next().unwrap();
    let k = nodes.iter().position(|n| n.id() == on).unwrap();
    let placed = |placed| {
        until(Duration::from_secs(60), "the Placement", || {
            nodes[k].shard().placement.contains(&on) == placed
        })
    };
    let drain = |draining| {
        let drain = nodes[0].coordinator.drain(on, draining);
        runtime().block_on(drain).unwrap()
    };
    held[k].arm();
    drain(true);
    until(Duration::from_secs(60), "its reclaim reached", || {
        held[k].reached()
    });
    placed(false);
    drain(false);
    placed(true);
    until(Duration::from_secs(60), "it opens again", || {
        running(&nodes[k], identity).is_some()
    });
    drain(true);
    placed(false);
    assert!(running(&nodes[k], identity).is_some());
    held[k].release();
    until(Duration::from_secs(60), "its state reclaimed", || {
        running(&nodes[k], identity).is_none() && !shard_dir(&dirs[k], &c).exists()
    });
    for node in nodes {
        stop(&network, node);
    }
}

/// A Shard's Replicas that hold a state are one that halted, the furthest, and its Search-only
/// Replica behind it, which did not. The recovery is refused, naming both and the ways on. The
/// halted one's Node restarted, its halt clears, and it is kept with every entry. Its group has the
/// other's Node placed, then it halts again, under the new Shard incarnation, before it confirmed
/// that the other's state of before may go: refused again; and stopped and named lost, the other is
/// kept, what only the first held gone.
#[test]
fn a_replica_that_halted_is_kept_over_one_that_did_not_only_once_a_restart_clears_it() {
    let (network, dirs, mut nodes, c) = kept_on(4, 3, 4);
    let identity = c.identity(0);
    let ids: Vec<Uuid> = nodes.iter().map(Node::id).collect();
    let at = |id: Uuid| ids.iter().position(|n| *n == id).unwrap();
    let s = nodes[0].shard();
    let other = *s.search_only_replicas.keys().next().unwrap();
    // Each other Node holds one Replica more, so the next Data Replica goes to this one's.
    let decl = json!({ "name": "beside", "shards": 3, "fields": { "title": {} } }).to_string();
    answered(&[StatusCode::CREATED], || {
        call(&nodes[0].api, "POST", COLLECTIONS, &decl)
    });
    let beside = nodes[0].coordinator.catalog();
    let beside = &beside.collection(1, "beside").unwrap().shards;
    assert!(beside.iter().all(|s| !s.placement.contains(&other)));

    let p = ids[led(&nodes, identity)];
    let halts = *s.data_replicas.iter().find(|n| **n != p).unwrap();
    for id in ids.iter().filter(|n| **n != other) {
        network.partition(&other.to_string(), &id.to_string());
    }
    for i in 10..15 {
        write(of(&nodes, p), i);
    }
    let replica = |nodes: &[Node]| running(of(nodes, halts), identity).unwrap();
    replica(&nodes).panic_applying(b"poison");
    write_as(of(&nodes, p), 15, "poison");
    until(Duration::from_secs(60), "halted", || {
        replica(&nodes).halted().is_some()
    });
    // The two others' states lost, their Nodes up.
    let lost: Vec<Uuid> = (s.data_replicas.iter().copied())
        .filter(|n| *n != halts)
        .collect();
    for id in &lost {
        stop(&network, take(&mut nodes, *id));
        std::fs::remove_dir_all(shard_dir(&dirs[at(*id)], &c).join("wal")).unwrap();
    }
    network.heal();
    for id in &lost {
        nodes.push(up(dirs[at(*id)].path(), &network));
    }
    counted_down(of(&nodes, other), &[]);
    let refused = |nodes: &[Node]| {
        let mut why = String::new();
        until(Duration::from_secs(60), "refused as it halted", || {
            why = unrecovered(of(nodes, other), &c, &[]);
            why.contains("its Replica halted")
        });
        for part in [
            format!("Node {halts} holds the most of it, through entry"),
            format!("Node {other} holds the most, through entry"),
            format!("Restart Node {halts}"),
            format!("stop Node {halts}, name it in `lost`"),
        ] {
            assert!(why.contains(&part), "{part}: {why}");
        }
    };
    refused(&nodes);
    stop(&network, take(&mut nodes, halts));
    nodes.push(up(dirs[at(halts)].path(), &network));
    // It never confirms that a state of before may go.
    network.wrap(&halts.to_string(), |handler| {
        Arc::new(move |request: Vec<u8>| match asks_membership(&request) {
            true => Box::pin(std::future::pending::<Vec<u8>>()),
            false => handler(request),
        })
    });
    counted_down(of(&nodes, other), &[]);
    let mut made = Value::Null;
    until(Duration::from_secs(120), "the recovery", || {
        let (status, answer) = recover(of(&nodes, other), &c, &[], true);
        made = answer;
        status == StatusCode::OK
    });
    assert_eq!(made["from"], json!(halts), "{made}");
    write(of(&nodes, other), 20);
    assert!(found(of(&nodes, other), 15), "every entry is kept");
    let joins = std::collections::BTreeMap::from([(other, other)]);
    until(Duration::from_secs(60), "the other's Node to join", || {
        of(&nodes, other).shard().replacements == joins
    });
    replica(&nodes).panic_applying(b"poison again");
    let doc = json!({ "fields": { "title": "kept 21" } }).to_string();
    let op = [("Op-Id", "poison again")];
    let api = &of(&nodes, halts).api;
    let _ = runtime().block_on(call_with(api, "PUT", &path(21), &op, &doc));
    until(Duration::from_secs(60), "halted again", || {
        let r = replica(&nodes);
        r.shard_incarnation() == 1 && r.halted().is_some()
    });
    refused(&nodes);
    stop(&network, take(&mut nodes, halts));
    let node = of(&nodes, other);
    counted_down(node, &[halts]);
    let made = recovered(node, &c, &[halts]);
    assert_eq!(made["from"], json!(other), "{made}");
    assert_eq!(made["shard_incarnation"], json!(2), "{made}");
    write(node, 30);
    nodes.push(up(dirs[at(halts)].path(), &network));
    restored(&nodes, &c, (3, 1), 2);
    until(Duration::from_secs(60), "each Replica holds it", || {
        alike(&nodes, &c, 4, (0..10).chain([30]))
    });
    for node in nodes {
        stop(&network, node);
    }
}

/// Collection `kept`'s Delete job under Op id `op`, of the documents of the years from `years.0`
/// up to `years.1`, submitted through `node`: its id.
fn submit_job(node: &Node, op: &str, years: (u64, u64)) -> String {
    let (path, op) = (format!("{COLLECTIONS}/kept/delete-jobs"), [("Op-Id", op)]);
    let range = json!({ "field": "year", "gte": years.0, "lt": years.1 });
    let filter = json!({ "filter": { "range": range } }).to_string();
    let submit = || call_with(&node.api, "POST", &path, &op, &filter);
    let (_, job) = answered(&[StatusCode::ACCEPTED], submit);
    job["job_id"].as_str().unwrap().to_owned()
}

/// Delete job `job`'s state as read through `node`, by its id and from the list; none where it is
/// not found.
fn job_states(node: &Node, job: &str) -> [Option<String>; 2] {
    let list = format!("{COLLECTIONS}/kept/delete-jobs");
    let one = format!("{list}/{job}");
    let known = [StatusCode::OK, StatusCode::NOT_FOUND];
    let state = |job: &Value| job["state"].as_str().map(str::to_owned);
    let (_, one) = answered(&known, || call(&node.api, "GET", &one, ""));
    let (_, list) = answered(&known[..1], || call(&node.api, "GET", &list, ""));
    let mut listed = list["jobs"].as_array().unwrap().iter();
    let listed = listed.find(|j| j["job_id"] == json!(job));
    [state(&one), listed.and_then(state)]
}

/// Of a Collection of two Shards, the first is reset, documents are ingested again, and it is then
/// recovered from a Replica that missed a Delete job. That job, and one from before the reset, both
/// completed until then, read aborted, as the Shard knows neither; and each sent again under its Op
/// id deletes none of the documents ingested since the reset. A new job never reads aborted as it is
/// submitted and runs, and deletes what it is to.
#[test]
fn a_job_a_recovered_shard_does_not_know_is_aborted_and_sent_again_deletes_nothing_there() {
    let (network, dirs, mut nodes) = joined(4);
    let c = create(&nodes, (2, 3, 3));
    let identity = c.identity(0);
    let ids: Vec<Uuid> = nodes.iter().map(Node::id).collect();
    let at = |id: Uuid| ids.iter().position(|n| *n == id).unwrap();
    let both = |state: &str| [Some(state.to_owned()), Some(state.to_owned())];
    for i in 0..40 {
        write(&nodes[0], i);
    }
    let before = submit_job(&nodes[0], "before", (2000, 2040));
    until(Duration::from_secs(60), "the first job ended", || {
        job_states(&nodes[0], &before) == both("completed")
    });
    for node in nodes.drain(..) {
        stop(&network, node);
    }
    for dir in &dirs {
        let wal = shard_dir(dir, &c).join("wal");
        if wal.exists() {
            std::fs::remove_dir_all(wal).unwrap();
        }
    }
    nodes.extend(dirs.iter().map(|d| up(d.path(), &network)));
    until(Duration::from_secs(120), "the reset", || {
        let node = &nodes[1].coordinator;
        let reset = runtime().block_on(node.reset_shard(c.id, 1, ids[2], true));
        match reset {
            Err(ApiError::ClusterUnavailable(why)) => why.contains("starts anew"),
            reset => reset.is_ok(),
        }
    });
    restored(&nodes, &c, (3, 0), 1);
    assert_eq!(job_states(&nodes[0], &before), both("completed"), "reset");

    for i in (0..20).chain(40..80) {
        write(&nodes[0], i);
    }
    let holds = |nodes: &[Node], id: Uuid, i: u64| {
        let shard = running(of(nodes, id), identity).and_then(|r| r.shard());
        shard.is_some_and(|s| s.get(format!("pk-{i}").as_bytes()).unwrap().is_some())
    };
    // The documents of the Shard, each acknowledged, so held by its Primary Replica, one elected
    // since once it applied them; and the Replica that misses the next job.
    let there: Vec<u64> = (0..20)
        .chain(40..80)
        .filter(|i| c.shard_of(format!("pk-{i}").as_bytes()) == 0)
        .collect();
    // By the Collection's id, drawn at random: none of the first twenty once in a million runs.
    assert!(
        there.iter().any(|i| *i < 20) && there.iter().any(|i| *i >= 40),
        "the documents drawn for the Shard: {there:?}"
    );
    for i in &there {
        let held = format!("its Primary Replica holds pk-{i}, acknowledged");
        until(Duration::from_secs(60), &held, || {
            holds(&nodes, ids[led(&nodes, identity)], *i)
        });
    }
    let p = ids[led(&nodes, identity)];
    let data = nodes[0].shard().data_replicas;
    let missed = *data.iter().find(|n| **n != p).unwrap();
    until(Duration::from_secs(60), "it holds them", || {
        there.iter().all(|i| holds(&nodes, missed, *i))
    });
    for id in ids.iter().filter(|n| **n != missed) {
        network.partition(&missed.to_string(), &id.to_string());
    }
    let since = submit_job(of(&nodes, p), "since", (2040, 2080));
    until(Duration::from_secs(120), "the second job ended", || {
        job_states(of(&nodes, p), &since) == both("completed")
    });
    let lost: Vec<Uuid> = data.into_iter().filter(|n| *n != missed).collect();
    for id in &lost {
        stop(&network, take(&mut nodes, *id));
        std::fs::remove_dir_all(shard_dir(&dirs[at(*id)], &c).join("wal")).unwrap();
    }
    network.heal();
    for id in &lost {
        nodes.push(up(dirs[at(*id)].path(), &network));
    }
    let node = of(&nodes, missed);
    counted_down(node, &[]);
    let mut made = Value::Null;
    until(Duration::from_secs(120), "the recovery", || {
        let (status, answer) = recover(node, &c, &[], true);
        made = answer;
        status == StatusCode::OK
    });
    assert_eq!(made["from"], json!(missed), "{made}");
    restored(&nodes, &c, (3, 0), 2);

    for job in [&before, &since] {
        assert_eq!(job_states(node, job), both("aborted"));
    }
    assert_eq!(submit_job(node, "before", (2000, 2040)), before);
    assert_eq!(submit_job(node, "since", (2040, 2080)), since);
    // A new one, read all along, which runs after any the retries left there.
    let last = *there.last().unwrap();
    let new = blake3::hash(b"new").to_hex()[..16].to_owned();
    std::thread::scope(|on| {
        let submitted = on.spawn(|| submit_job(node, "new", (2000 + last, 2001 + last)));
        until(Duration::from_secs(120), "the new job ended", || {
            let states = job_states(node, &new);
            let aborted = states.iter().flatten().any(|s| s == "aborted");
            assert!(!aborted, "{states:?}");
            states == both("completed")
        });
        assert_eq!(submitted.join().unwrap(), new);
    });
    for i in (0..20).chain(40..80) {
        // On the other Shard the second job had deleted its own.
        let kept = i != last && (i < 20 || there.contains(&i));
        assert_eq!(
            found(node, i),
            kept,
            "pk-{i}, of the Shard: {}",
            there.contains(&i)
        );
    }
    for job in [&before, &since] {
        assert_eq!(job_states(node, job), both("aborted"), "sent again");
    }
    for node in nodes {
        stop(&network, node);
    }
}

/// A Shard reset, then recovered from a survivor, took a new Delete job, its command committed and
/// its visibility worker held on its disk before it consumed it, while the other Shard ran the job.
/// Neither the job's state nor the list ever reads it aborted, as one lost at the recovery: a
/// replicated Shard answers either only once every job record it applied is consumed, and refuses
/// them until then.
#[test]
fn a_recovered_shard_lists_no_job_as_lost_whose_command_it_has_yet_to_consume() {
    let network = InMemoryNetwork::new(0, Faults::default());
    let dirs: Vec<_> = (0..3).map(|_| tempfile::tempdir().unwrap()).collect();
    // Held as the first Shard's next manifest is committed, wherever it is.
    let held: Vec<_> = (dirs.iter())
        .map(|_| Stalled::at("shard-1/CURRENT"))
        .collect();
    held.iter().for_each(|fs| fs.release());
    let nodes: Vec<Node> = (dirs.iter().zip(&held))
        .map(|(dir, fs)| up_on(fs.clone(), dir.path(), &network))
        .collect();
    for node in &nodes[1..] {
        let joined = node.coordinator.join(nodes[0].id().to_string());
        runtime().block_on(joined).unwrap();
    }
    let c = create(&nodes, (2, 3, 3));
    let node = nodes[1].id();
    start_anew(&nodes[0], &c, StartedFrom::Nothing { node }).unwrap();
    restored(&nodes, &c, (3, 0), 1);
    for i in 0..10 {
        write(&nodes[0], i);
    }
    until(Duration::from_secs(60), "the recovery", || {
        let read = nodes[0].coordinator.catalog();
        let read = read.collection(1, "kept").unwrap().version;
        let from = StartedFrom::Survivor { node };
        let asked = nodes[0]
            .coordinator
            .start_group_anew((c.id, 1), read, 2, from);
        runtime().block_on(asked).is_ok()
    });
    restored(&nodes, &c, (3, 0), 2);
    let s = nodes[0].shard();
    assert!(s.reset.is_some(), "{s:?}");
    assert_eq!(s.started_from, Some(StartedFrom::Survivor { node }));

    held.iter().for_each(|fs| fs.arm());
    let job = submit_job(&nodes[0], "new", (2000, 2010));
    let number = u64::from_str_radix(&job, 16).unwrap();
    until(
        Duration::from_secs(60),
        "it ends on the other Shard",
        || {
            nodes.iter().any(|n| {
                let shard = running(n, c.identity(1)).unwrap().shard().unwrap();
                let state = shard.pin().manifest().visibility.delete_job(number);
                state.is_some_and(|s| s.state == DeleteJobState::Completed)
            })
        },
    );
    let list = format!("{COLLECTIONS}/kept/delete-jobs");
    let p = led(&nodes, c.identity(0));
    let shard = running(&nodes[p], c.identity(0)).unwrap().shard().unwrap();
    assert_eq!(shard.pin().manifest().visibility.delete_job(number), None);
    assert!(thoth_engine::visibility::delete_job_submitted(&shard, number).unwrap());
    drop(shard);
    for path in [list.clone(), format!("{list}/{job}")] {
        let read = call(&nodes[0].api, "GET", &path, "");
        let (status, answer) = runtime().block_on(read);
        assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE, "{answer}");
    }
    held.iter().for_each(|fs| fs.release());
    until(Duration::from_secs(60), "the job ended", || {
        let states = job_states(&nodes[0], &job);
        let aborted = states.iter().flatten().any(|s| s == "aborted");
        assert!(!aborted, "{states:?}");
        states.iter().all(|s| s.as_deref() == Some("completed"))
    });
    for node in nodes {
        stop(&network, node);
    }
}

/// Two groups of one Shard under one Shard incarnation, as a recovery of the Catalog past a start
/// anew leaves them: started anew from one Node while another, `w`, was cut off, the first gave
/// `w` a Replica; the others lost for good, `w` was recovered on, on its Catalog of before, and the
/// Shard from what it holds, which takes that very number. Two of the lost Nodes return on their
/// data, a majority of the first group, and lead it: `w`, whose Catalog records them as gone and
/// names neither a Data Replica of the Shard, takes none of its messages, and keeps every write it
/// acknowledged. One of them emptied joins as a new Node, which `w` hears as any other: it is given
/// a Data Replica (thoth-ng-5eyq.97).
///
/// Fails without the refusal: `w`'s Replica follows the group returned, and every get through `w` is
/// answered 503.
#[test]
fn a_node_takes_no_message_of_lost_nodes_whose_group_holds_the_shard_incarnation_of_its_own() {
    let (network, dirs, mut nodes, c) = kept_on(4, 3, 4);
    let identity = c.identity(0);
    let shard = &nodes[0].shard();
    let w = *shard.search_only_replicas.first_key_value().unwrap().0;
    let mut others = shard.data_replicas.iter().copied();
    let lost @ [x, a, b] = [(); 3].map(|()| others.next().unwrap());
    let gone = lost.map(|id| {
        network.partition(&w.to_string(), &id.to_string());
        let k = nodes.iter().position(|n| n.id() == id).unwrap();
        dirs[k].path()
    });
    // The first group: started anew from `x`, given `a` and `b` again, then `w` as a Search-only
    // Replica, and, `a` drained, in its place.
    let started = of(&nodes, x).coordinator.start_group_anew(
        (c.id, 1),
        c.version,
        1,
        StartedFrom::Survivor { node: x },
    );
    runtime().block_on(started).unwrap();
    let placed = || of(&nodes, x).shard();
    until(Duration::from_secs(120), "its Replicas placed", || {
        let s = placed();
        s.data_replicas == BTreeSet::from([x, a, b])
            && s.replacements.is_empty()
            && s.search_only_replicas.contains_key(&w)
    });
    let drained = of(&nodes, x).coordinator.drain(a, true);
    runtime().block_on(drained).unwrap();
    until(
        Duration::from_secs(120),
        "its group gives `w` a Replica",
        || {
            let replica = running(of(&nodes, x), identity).unwrap();
            let m = replica.raft().metrics().borrow_watched().clone();
            let held = m.membership_config.membership();
            held.get_node(&w.as_u128()).is_some() && placed().replacements.get(&a) == Some(&w)
        },
    );
    assert_eq!(of(&nodes, w).shard().shard_incarnation, 0);
    // Lost for good, but for `w`.
    for id in lost {
        let node = take(&mut nodes, id);
        stop(&network, node);
    }
    network.heal();
    let left = &nodes[0];
    until(Duration::from_secs(120), "the Catalog's recovery", || {
        let recovered = left.coordinator.recover(BTreeSet::from(lost), true);
        runtime().block_on(recovered).is_ok_and(|r| r.made)
    });
    until(Duration::from_secs(120), "the Shard's recovery", || {
        recover(left, &c, &lost, true).0 == StatusCode::OK
    });
    until(Duration::from_secs(60), "its group started", || {
        running(left, identity).is_some_and(|r| r.shard_incarnation() == 1)
    });
    for i in 70..76 {
        write(left, i);
    }
    // The first group again, under the same number, of `x` and `b`.
    let back = std::thread::scope(|s| {
        let started = [gone[0], gone[2]].map(|d| s.spawn(|| up(d, &network)));
        Vec::from(started.map(|n| n.join().unwrap()))
    });
    let leads = led(&back, identity);
    let replica = running(&back[leads], identity).unwrap();
    assert_eq!(replica.shard_incarnation(), 1);
    drop(replica);
    // Long enough for its Primary Replica to send to `w` many times.
    std::thread::sleep(Duration::from_secs(5));
    let held = || (0..10).chain(70..76);
    assert!(held().all(|i| found(left, i)));
    assert_eq!(led(&nodes, identity), 0);
    for node in back {
        stop(&network, node);
    }
    // One joined again, as any new Node.
    std::fs::remove_dir_all(gone[0]).unwrap();
    std::fs::create_dir(gone[0]).unwrap();
    let again = up(gone[0], &network);
    runtime()
        .block_on(again.coordinator.join(w.to_string()))
        .unwrap();
    assert_ne!(again.id(), x);
    nodes.push(again);
    until(Duration::from_secs(120), "it holds a Data Replica", || {
        nodes[0].shard().data_replicas.contains(&nodes[1].id()) && alike(&nodes, &c, 2, held())
    });
    for node in nodes {
        stop(&network, node);
    }
}

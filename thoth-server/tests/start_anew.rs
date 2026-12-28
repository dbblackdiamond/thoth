//! A replicated Shard's Replication group started anew under the next Shard incarnation by an
//! operator (thoth-ng-5eyq.26.10; INVARIANTS.md RS12; replication design section 9, "Lossy
//! recovery under a new Shard incarnation"): from one survivor, which keeps its state, or from
//! nothing, as a reset does, on a Node that removes its own; then given the Replicas its
//! Collection asks. Nodes in one process, on one in-memory network, each over its own data
//! directory.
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
use std::sync::{Arc, Condvar, Mutex};
use std::time::{Duration, Instant};
use thoth_engine::fs::{Fs, FsError, FsFile, RealFs};
use thoth_engine::log::ShardIdentity;
use thoth_replication::group::{incarnation_of, Replica};
use thoth_server::catalog::{Collection, ShardRange, StartedFrom};
use thoth_server::config::Config;
use thoth_server::coordinator::{ApiError, Coordinator};
use thoth_server::transport::{Faults, Handler, InMemoryNetwork};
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
    config.engine.log.seal_age = Duration::from_millis(100);
    config.engine.log.maintenance_interval = Duration::from_millis(50);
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
    let config = node_config(dir);
    let coordinator = Coordinator::open_on(fs, &config, Arc::clone(network));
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
    let title = format!("kept {i}");
    let doc = json!({ "fields": { "title": title } }).to_string();
    let path = path(i);
    answered(&[StatusCode::OK], || call(&node.api, "PUT", &path, &doc));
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
    let network = InMemoryNetwork::new(0, Faults::default());
    let dirs: Vec<_> = (0..count).map(|_| tempfile::tempdir().unwrap()).collect();
    let nodes: Vec<Node> = dirs.iter().map(|d| up(d.path(), &network)).collect();
    let first = nodes[0].id().to_string();
    for node in &nodes[1..] {
        runtime()
            .block_on(node.coordinator.join(first.clone()))
            .unwrap();
    }
    let decl = json!({
        "name": "kept", "shards": 1, "data_replicas": data, "search_replicas": replicas,
        "fields": { "title": { "text": {} } }
    });
    let decl = decl.to_string();
    answered(&[StatusCode::CREATED], || {
        call(&nodes[0].api, "POST", COLLECTIONS, &decl)
    });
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

/// Node `node`'s `/readyz`.
fn readyz(node: &Node) -> (StatusCode, Value) {
    let started = thoth_server::admin::Started::default();
    let _ = started.set(Arc::clone(&node.coordinator));
    let telemetry = thoth_engine::telemetry::Telemetry::new();
    let admin = thoth_server::admin::router(started, telemetry);
    runtime().block_on(call(&admin, "GET", "/readyz", ""))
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
    for node in nodes {
        let (status, ready) = readyz(node);
        assert_eq!(status, StatusCode::OK, "{ready}");
        assert_eq!(ready["not_open"], json!([]), "{ready}");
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
                .start_group_anew((c.id, 1), read, 1, from);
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
        restored(&nodes, &c, (3, 1), 1);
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

        // A message as one of the group of before sends it, under no Shard incarnation.
        let p = led(&nodes, identity);
        let sent = Arc::new(Mutex::new(None));
        let (keep, serving) = (Arc::clone(&sent), Arc::new(Mutex::new(None)));
        let served = Arc::clone(&serving);
        network.wrap(&nodes[p].id().to_string(), move |handler: Handler| {
            *served.lock().unwrap() = Some(Arc::clone(&handler));
            Arc::new(move |request: Vec<u8>| {
                if of_before(&request).is_some() {
                    *keep.lock().unwrap() = Some(request.clone());
                }
                handler(request)
            })
        });
        until(Duration::from_secs(30), "no group message", || {
            sent.lock().unwrap().is_some()
        });
        let before = of_before(&sent.lock().unwrap().clone().unwrap()).unwrap();
        let handler = serving.lock().unwrap().clone().unwrap();
        let answer = runtime().block_on(handler(before));
        let answer: Result<Cbor, String> = ciborium::from_reader(&answer[..]).unwrap();
        let refused = answer.unwrap_err();
        assert!(refused.contains("Shard incarnation 1, not 0"), "{refused}");
        for node in nodes {
            stop(&network, node);
        }
    }
}

/// `request`, a Replication group's message sent under a later Shard incarnation than the
/// first, as one under the first; none for any other request.
fn of_before(request: &[u8]) -> Option<Vec<u8>> {
    let Ok(Cbor::Map(mut call)) = ciborium::from_reader::<Cbor, _>(request) else {
        return None;
    };
    let (Cbor::Text(name), Cbor::Map(fields)) = call.first_mut()? else {
        return None;
    };
    let held = fields.len();
    fields.retain(|(k, _)| k.as_text() != Some("shard_incarnation"));
    if name != "ShardGroup" || fields.len() == held {
        return None;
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
    // Refused, changing nothing, where a Node's rebuild changed the Collection meanwhile.
    until(Duration::from_secs(60), "the reset", || match reset(true) {
        Ok(reset) => reset.made && reset.node == ids[2],
        Err(ApiError::ResetRefused(why)) if why.contains("changed at version") => false,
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

/// The Node that started the group anew, restarted with no other Node reached, so on the Catalog of
/// its last snapshot, of before the change: a survivor, which that Catalog places as a Data
/// Replica of the group of before, runs under the new Shard incarnation all the same; a Node the
/// group started from nothing on, which that Catalog does not place, opens nothing and keeps its
/// state. The others reached again, every write acknowledged since is there, and the survivor takes
/// the role of Primary Replica as any other.
#[test]
fn a_node_restarted_on_a_catalog_of_before_its_group_started_anew_keeps_what_it_wrote_since() {
    for survivor in [true, false] {
        println!("survivor {survivor}");
        let (network, dirs, mut nodes, c) = kept_on(4, 3, 3);
        let identity = c.identity(0);
        // Changes enough for a snapshot that holds the Shard as it was placed.
        for i in 0..110 {
            let node = &nodes[0].coordinator;
            let set = node.set_replication_heartbeat(1_000 + (i + 1) % 2);
            runtime().block_on(set).unwrap();
        }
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
        assert!(files.join("docs").exists(), "its state removed");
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

/// The real filesystem, held at crash point `anew.voted` until released, as a disk that stalls in
/// the middle of a start anew.
#[derive(Default)]
struct Stalled {
    /// Whether it was reached, and whether it is released.
    at: Mutex<(bool, bool)>,
    changed: Condvar,
}

impl Stalled {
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
        if name == "anew.voted" {
            let mut at = self.at.lock().unwrap();
            at.0 = true;
            let _at = self.changed.wait_while(at, |at| !at.1).unwrap();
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
    let fs = Arc::new(Stalled::default());
    let node = up_on(fs.clone(), dirs[k].path(), &network);
    until(Duration::from_secs(60), "the start anew reached", || {
        fs.at.lock().unwrap().0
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

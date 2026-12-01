//! A Node joins a cluster (clustering design section 13): Nodes in one process, on one
//! in-memory network, each over its own data directory. The join call is made on the admin port
//! of the Node that joins, and names the cluster address of any Node of the cluster.
mod common;

use axum::http::StatusCode;
use axum::Router;
use common::*;
use serde_json::{json, Value};
use std::collections::BTreeMap;
use std::path::Path;
use std::sync::{Arc, OnceLock};
use std::time::{Duration, Instant};
use thoth_engine::fs::{FaultFs, Fs, OpKind, RealFs};
use thoth_engine::telemetry::Telemetry;
use thoth_server::admin;
use thoth_server::catalog::{
    shard_ranges, Catalog, CatalogError, CatalogStore, Cluster, Collection, CollectionState,
};
use thoth_server::coordinator::Coordinator;
use thoth_server::transport::{Faults, InMemoryNetwork};
use uuid::Uuid;

const CLUSTER_KEY: &str = "cluster-key-for-tests";

fn network() -> Arc<InMemoryNetwork> {
    InMemoryNetwork::new(0, Faults::default())
}

/// A Node: its Coordinator and its two ports.
struct Node {
    coordinator: Arc<Coordinator>,
    api: Router,
    admin: Router,
}

/// A Node over `dir` on `network`, holding `key` as its cluster key, or none.
fn node(dir: &Path, network: &Arc<InMemoryNetwork>, key: Option<&str>) -> Node {
    let mut config = config(dir);
    if let Some(key) = key {
        config.server.cluster_key_file = dir.join("cluster.key");
        std::fs::write(&config.server.cluster_key_file, key).unwrap();
    }
    let coordinator = Coordinator::open_on(Arc::new(RealFs), &config, Arc::clone(network));
    let coordinator = Arc::new(coordinator.unwrap());
    let started = admin::Started::new(OnceLock::new());
    let _ = started.set(Arc::clone(&coordinator));
    Node {
        api: thoth_server::http::router(Arc::clone(&coordinator)),
        admin: admin::router(started, Telemetry::new()),
        coordinator,
    }
}

/// The Node listing of `node`'s admin port, read without a key.
async fn nodes(node: &Node) -> Value {
    let (status, body) = call_as(&node.admin, None, "GET", "/cluster/nodes", &[], "").await;
    assert_eq!(status, StatusCode::OK, "{body}");
    body
}

/// The id and the cluster address of a Node that is a cluster of one.
async fn alone(node: &Node) -> (String, String) {
    let listing = nodes(node).await;
    assert_eq!(listing["nodes"].as_array().unwrap().len(), 1, "{listing}");
    let me = &listing["nodes"][0];
    (
        me["id"].as_str().unwrap().into(),
        me["cluster"].as_str().unwrap().into(),
    )
}

/// Asks `node`, with `key`, to join the cluster of the Node at `address`.
async fn join(node: &Node, key: Option<&str>, address: &str) -> (StatusCode, Value) {
    let body = json!({ "address": address }).to_string();
    call_as(&node.admin, key, "POST", "/cluster/join", &[], &body).await
}

/// Waits until every one of `catalogs` reads the same Catalog, and returns it.
fn same(catalogs: &[&dyn Fn() -> Arc<Catalog>]) -> Arc<Catalog> {
    let start = Instant::now();
    loop {
        let read: Vec<Arc<Catalog>> = catalogs.iter().map(|c| c()).collect();
        if read.iter().all(|c| *c == read[0]) {
            return Arc::clone(&read[0]);
        }
        assert!(start.elapsed() < Duration::from_secs(10), "{read:#?}");
        std::thread::sleep(Duration::from_millis(10));
    }
}

#[test]
fn a_node_joins_through_any_node_and_holds_the_cluster_s_catalog_and_no_replica() {
    let network = network();
    let dirs: Vec<_> = (0..3).map(|_| tempfile::tempdir().unwrap()).collect();
    let [a, b, c] = [0, 1, 2].map(|i| node(dirs[i].path(), &network, Some(CLUSTER_KEY)));
    runtime().block_on(async {
        let created = call(&a.api, "POST", COLLECTIONS, &articles(2).to_string()).await;
        assert_eq!(created.0, StatusCode::CREATED);
        let (a_id, a_address) = alone(&a).await;
        let (_, b_address) = alone(&b).await;
        // The join needs a management key.
        assert_eq!(join(&b, None, &a_address).await.0, StatusCode::UNAUTHORIZED);
        let (status, body) = join(&b, Some(DOCUMENT_KEY), &a_address).await;
        assert_eq!(status, StatusCode::FORBIDDEN, "{body}");
        // B joins through A, the Leader; C through B, which is not.
        let (status, listing) = join(&b, Some(MANAGEMENT_KEY), &a_address).await;
        assert_eq!(status, StatusCode::OK, "{listing}");
        assert_eq!(listing["nodes"].as_array().unwrap().len(), 2, "{listing}");
        let (status, listing) = join(&c, Some(MANAGEMENT_KEY), &b_address).await;
        assert_eq!(status, StatusCode::OK, "{listing}");
        assert_eq!(listing["nodes"].as_array().unwrap().len(), 3, "{listing}");

        // The same Catalog on every Node: the create and each join are one version each.
        let catalogs = [&a, &b, &c].map(|n| move || n.coordinator.catalog());
        let catalog = same(&[&catalogs[0], &catalogs[1], &catalogs[2]]);
        assert_eq!((catalog.version, catalog.collections.len()), (3, 1));
        // Listed alike on every Node, each Node with its id, addresses and state. A, which
        // started the cluster, votes; the Nodes that joined do not.
        let listing = nodes(&a).await;
        for n in [&b, &c] {
            assert_eq!(nodes(n).await, listing);
        }
        assert_eq!(listing["version"], 3);
        for n in listing["nodes"].as_array().unwrap() {
            let id = n["id"].as_str().unwrap();
            assert_eq!(
                n["cluster"], id,
                "{n}: reached at its id on the in-memory network"
            );
            assert_eq!(n["api"], "127.0.0.1:0", "{n}");
            assert_eq!(n["state"], "active", "{n}");
            assert_eq!(n["voter"], id == a_id, "{n}");
        }
        // B and C hold no Replica.
        for dir in &dirs[1..] {
            assert!(!dir.path().join("collections").exists());
        }
        // A member's join changes nothing, through whichever Node.
        let (status, again) = join(&c, Some(MANAGEMENT_KEY), &a_address).await;
        assert_eq!((status, &again), (StatusCode::OK, &listing));
    });
}

#[test]
fn a_join_is_refused_when_the_node_holds_a_collection_or_another_cluster_key() {
    let network = network();
    let dirs: Vec<_> = (0..4).map(|_| tempfile::tempdir().unwrap()).collect();
    let keys = [
        Some(CLUSTER_KEY),
        Some(CLUSTER_KEY),
        Some("another-key"),
        None,
    ];
    let [a, b, c, d] = [0, 1, 2, 3].map(|i| node(dirs[i].path(), &network, keys[i]));
    runtime().block_on(async {
        let created = call(&b.api, "POST", COLLECTIONS, &articles(1).to_string()).await;
        assert_eq!(created.0, StatusCode::CREATED);
        let (_, a_address) = alone(&a).await;
        let before = [&a, &b, &c, &d].map(|n| n.coordinator.catalog());
        // B holds a Collection, C another cluster key, D none.
        for (n, why) in [
            (&b, "holds a Collection"),
            (&c, "cluster key"),
            (&d, "cluster key"),
        ] {
            let (status, body) = join(n, Some(MANAGEMENT_KEY), &a_address).await;
            assert_eq!(status, StatusCode::CONFLICT, "{body}");
            assert_eq!(body["error"]["code"], "join_refused", "{body}");
            let message = body["error"]["message"].as_str().unwrap();
            assert!(message.contains(why), "{message}");
        }
        // Nothing changed, on either side.
        let after = [&a, &b, &c, &d].map(|n| n.coordinator.catalog());
        assert_eq!(after, before);
        // An address no Node serves: 503, and nothing changed either.
        let (status, body) = join(&c, Some(MANAGEMENT_KEY), "nowhere").await;
        assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE, "{body}");
        assert_eq!(body["error"]["code"], "cluster_unavailable", "{body}");
        assert_eq!(c.coordinator.catalog(), before[2]);
    });
}

#[test]
fn a_node_that_restarts_rejoins_by_itself_and_one_on_an_empty_directory_is_a_new_node() {
    let network = network();
    let dirs: Vec<_> = (0..3).map(|_| tempfile::tempdir().unwrap()).collect();
    let [a, b] = [0, 1].map(|i| node(dirs[i].path(), &network, Some(CLUSTER_KEY)));
    let rt = runtime();
    let (b_id, a_address) = rt.block_on(async {
        let created = call(&a.api, "POST", COLLECTIONS, &articles(2).to_string()).await;
        assert_eq!(created.0, StatusCode::CREATED);
        let (_, a_address) = alone(&a).await;
        let (b_id, _) = alone(&b).await;
        let (status, body) = join(&b, Some(MANAGEMENT_KEY), &a_address).await;
        assert_eq!(status, StatusCode::OK, "{body}");
        (b_id, a_address)
    });
    // B stops; the cluster's Catalog changes meanwhile.
    drop(b);
    rt.block_on(async {
        let notes = json!({ "name": "notes" }).to_string();
        assert_eq!(
            call(&a.api, "POST", COLLECTIONS, &notes).await.0,
            StatusCode::CREATED
        );
    });
    // B restarts on its data directory: the same Node, which catches up by itself and still
    // holds no Replica.
    let b = node(dirs[1].path(), &network, Some(CLUSTER_KEY));
    let catalog = same(&[&|| a.coordinator.catalog(), &|| b.coordinator.catalog()]);
    assert_eq!((catalog.version, catalog.collections.len()), (3, 2));
    assert!(catalog.nodes.contains_key(&b_id.parse::<Uuid>().unwrap()));
    assert!(!dirs[1].path().join("collections").exists());
    // A Server on an empty directory is a new Node: a cluster of one, which joins as another
    // Node; the one it replaces stays listed.
    let fresh = node(dirs[2].path(), &network, Some(CLUSTER_KEY));
    rt.block_on(async {
        let (fresh_id, _) = alone(&fresh).await;
        assert_ne!(fresh_id, b_id);
        let (status, listing) = join(&fresh, Some(MANAGEMENT_KEY), &a_address).await;
        assert_eq!(status, StatusCode::OK, "{listing}");
        let ids: Vec<&str> = (listing["nodes"].as_array().unwrap().iter())
            .map(|n| n["id"].as_str().unwrap())
            .collect();
        assert!(ids.len() == 3 && ids.contains(&&*b_id) && ids.contains(&&*fresh_id));
    });
}

/// A Node's Catalog alone, on `network`, holding the tests' cluster key.
fn store(fs: Arc<dyn Fs>, dir: &Path, network: &Arc<InMemoryNetwork>) -> CatalogStore {
    try_store(fs, dir, network).unwrap()
}

fn try_store(
    fs: Arc<dyn Fs>,
    dir: &Path,
    network: &Arc<InMemoryNetwork>,
) -> Result<CatalogStore, CatalogError> {
    let key = Some(blake3::hash(CLUSTER_KEY.as_bytes()));
    let cluster = Cluster {
        network: Arc::clone(network),
        key,
    };
    CatalogStore::open(fs, dir, Default::default(), cluster)
}

/// The cluster address of the one Node `store` holds as a cluster of one.
fn address(store: &CatalogStore) -> String {
    let catalog = store.snapshot();
    let (_, node) = catalog.nodes.iter().next().unwrap();
    node.addr.cluster.clone().unwrap()
}

/// Waits until `a` and `b` hold the same Catalog, and returns it.
fn agree(a: &CatalogStore, b: &CatalogStore) -> Arc<Catalog> {
    same(&[&|| a.snapshot(), &|| b.snapshot()])
}

#[test]
fn a_node_joins_a_cluster_converted_from_catalog_files_and_gets_its_collections() {
    let (a_dir, b_dir) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
    // The catalog file of a Server of before, holding two Collections.
    let collections: Vec<Collection> = (1..=2)
        .map(|i| Collection {
            tenant_id: 1,
            name: format!("c{i}"),
            id: Uuid::from_u128(i),
            state: CollectionState::Active,
            shards: shard_ranges(1),
            fields: BTreeMap::new(),
            dropped_fields: Default::default(),
            field_ids: None,
            version: i as u64,
        })
        .collect();
    let json = json!({ "version": 2, "collections": collections }).to_string();
    let mut bytes = format!("{:08x}\n", crc32c::crc32c(json.as_bytes())).into_bytes();
    bytes.extend_from_slice(json.as_bytes());
    std::fs::write(a_dir.path().join("catalog-000002"), bytes).unwrap();

    let network = network();
    let a = store(unsynced_fs(), a_dir.path(), &network);
    let b = store(unsynced_fs(), b_dir.path(), &network);
    b.join(&address(&a)).unwrap();
    // Only the snapshot holds the converted Collections: B got it, not the log alone.
    let catalog = agree(&a, &b);
    assert_eq!((catalog.version, &catalog.collections), (3, &collections));
}

/// Joins `b` to `a`'s cluster, with B's operations on `fault`, cut at the `nth` operation of
/// kind `op` from the join on; then restarts B on what the cut left. B is a cluster of one that
/// A never heard of, or a member that finished the join; either joins again.
fn cut_then_restart(op: OpKind, nth: u64, seed: u64) {
    let what = format!("{op:?} #{nth} seed {seed}");
    let (a_dir, b_dir) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
    let network = network();
    let a = store(unsynced_fs(), a_dir.path(), &network);
    let fault = Arc::new(FaultFs::with_partial_dir_entries(unsynced_fs(), seed));
    let b = store(fault.clone(), b_dir.path(), &network);
    let b_id = *b.snapshot().nodes.keys().next().unwrap();
    fault.crash_at(op, fault.op_count(op) + nth);
    let joined = b.join(&address(&a));
    drop(b);
    let fs = fault.recover();
    let b = try_store(Arc::clone(&fs), b_dir.path(), &network)
        .unwrap_or_else(|e| panic!("{what}: restart: {e}"));
    let names = fs.list(b_dir.path()).unwrap();
    assert!(!names.contains(&"join".to_string()), "{what}: {names:?}");
    let catalog = b.snapshot();
    if catalog.nodes.len() == 1 {
        assert!(joined.is_err(), "{what}");
        assert!(catalog.nodes.contains_key(&b_id), "{what}");
        assert_eq!(a.snapshot().nodes.len(), 1, "{what}: A heard of B");
    } else {
        agree(&a, &b);
    }
    b.join(&address(&a))
        .unwrap_or_else(|e| panic!("{what}: again: {e}"));
    let catalog = agree(&a, &b);
    assert_eq!(catalog.nodes.len(), 2, "{what}");
}

#[test]
fn a_cut_at_each_operation_of_a_join_is_finished_or_undone_at_the_restart() {
    let counts: Vec<(OpKind, u64)> = {
        let (a_dir, b_dir) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
        let network = network();
        let a = store(unsynced_fs(), a_dir.path(), &network);
        let fault = Arc::new(FaultFs::new(unsynced_fs()));
        let b = store(fault.clone(), b_dir.path(), &network);
        let before = OpKind::ALL.map(|k| fault.op_count(k));
        b.join(&address(&a)).unwrap();
        // The steps: the mark, B's own Raft state dropped, the mark again, the cluster's
        // Catalog written as it arrives, and the mark removed.
        let points = fault.crash_points_seen();
        assert!(points.iter().any(|p| p == "join.dir_synced"), "{points:?}");
        (OpKind::ALL.iter().zip(before))
            .map(|(&k, n)| (k, fault.op_count(k) - n))
            .collect()
    };
    // Each cut on a network and directories of its own, all at once: they mostly wait.
    std::thread::scope(|s| {
        for (op, n) in &counts {
            for nth in 1..=*n {
                s.spawn(move || cut_then_restart(*op, nth, nth));
            }
        }
    });
}

#[test]
fn a_leader_cut_while_it_adds_a_node_finishes_the_join_after_its_restart() {
    for point in ["catalog.synced", "catalog.renamed", "catalog.dir_synced"] {
        let (a_dir, b_dir) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
        let network = network();
        let fault = Arc::new(FaultFs::new(unsynced_fs()));
        let a = store(fault.clone(), a_dir.path(), &network);
        let b = store(unsynced_fs(), b_dir.path(), &network);
        let to = address(&a);
        // The Leader's next log write is the change that adds B.
        fault.arm_crash_point_at(point, fault.crash_point_hits(point) + 1);
        std::thread::scope(|s| {
            let joining = s.spawn(|| b.join(&to));
            let start = Instant::now();
            while !fault.crashed() {
                assert!(start.elapsed() < Duration::from_secs(10), "{point}");
                std::thread::sleep(Duration::from_millis(10));
            }
            drop(a);
            let a = store(fault.recover(), a_dir.path(), &network);
            joining
                .join()
                .unwrap()
                .unwrap_or_else(|e| panic!("{point}: {e}"));
            assert_eq!(agree(&a, &b).nodes.len(), 2, "{point}");
        });
    }
}

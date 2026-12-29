//! Voters lost for good (clustering design section 13): when the voters left are no majority, the
//! recovery call makes one surviving Node the only voter. Nodes in one process, on one in-memory
//! network, each over its own data directory. A Node lost for good is one whose Server stops,
//! and whose address answers nothing ([`lose`]); a lost Node that returns is one restarted on its
//! data directory.
mod common;

use axum::http::StatusCode;
use axum::Router;
use ciborium::Value as Cbor;
use common::*;
use serde_json::{json, Value};
use std::collections::{BTreeMap, BTreeSet};
use std::path::Path;
use std::sync::{Arc, OnceLock};
use std::time::{Duration, Instant};
use thoth_engine::fs::{FaultFs, Fs, RealFs};
use thoth_engine::telemetry::Telemetry;
use thoth_engine::vector::kmeans::Rng;
use thoth_server::admin;
use thoth_server::catalog::{
    shard_ranges, Catalog, CatalogError, CatalogStore, Change, Cluster, Collection,
    CollectionState, Recovery,
};
use thoth_server::coordinator::Coordinator;
use thoth_server::raft::QUORUM_LOST_AFTER;
use thoth_server::transport::{Faults, Handler, InMemoryNetwork};
use uuid::Uuid;

const CLUSTER_KEY: &str = "cluster-key-for-tests";

/// How long a recovery's ask for a promise waits for its answer here, in place of
/// `raft::ASK_WAIT`'s 10 s: a promise listens a second for a Leader, may wait out a 3 s lease,
/// then writes its vote, and these tests run several clusters at once, which a loaded machine
/// stretches past 10 s. It only bounds a hang.
const ANSWER_WAIT: Duration = Duration::from_secs(60);

fn network() -> Arc<InMemoryNetwork> {
    with_answer_wait(InMemoryNetwork::new(0, Faults::default()))
}

/// `network`, its calls over a new connection waiting [`ANSWER_WAIT`] for their answers.
fn with_answer_wait(network: Arc<InMemoryNetwork>) -> Arc<InMemoryNetwork> {
    network.set_wait(Some(ANSWER_WAIT));
    network
}

/// The Nodes `ids`, whose Servers stopped, answer nothing at their addresses, as a process that
/// exited: lost for good.
fn lose(network: &InMemoryNetwork, ids: &[impl ToString]) {
    for id in ids {
        network.stop(&id.to_string());
    }
}

/// Why `recovery` was refused.
fn refusal(recovery: Result<Recovery, CatalogError>) -> String {
    match recovery {
        Err(CatalogError::RecoveryRefused(why)) => why,
        other => panic!("not refused: {other:?}"),
    }
}

/// Waits until every one of `catalogs` reads the same Catalog with `voters` voters, and returns
/// it. Bounded at a minute, for a loaded machine.
fn same(catalogs: &[&dyn Fn() -> Arc<Catalog>], voters: usize) -> Arc<Catalog> {
    let start = Instant::now();
    loop {
        let read: Vec<Arc<Catalog>> = catalogs.iter().map(|c| c()).collect();
        if read.iter().all(|c| *c == read[0]) && voting(&read[0]).len() == voters {
            return Arc::clone(&read[0]);
        }
        assert!(start.elapsed() < Duration::from_secs(60), "{read:#?}");
        std::thread::sleep(Duration::from_millis(10));
    }
}

/// The ids of `catalog`'s voters.
fn voting(catalog: &Catalog) -> BTreeSet<Uuid> {
    let voters = catalog.nodes.iter().filter(|(_, n)| n.voter);
    voters.map(|(id, _)| *id).collect()
}

fn names(catalog: &Catalog) -> Vec<&str> {
    catalog
        .collections
        .iter()
        .map(|c| c.name.as_str())
        .collect()
}

/// Lost voters return: each restarted on its data directory by `open`, all at once, so that
/// together they may elect a Leader of the cluster of before; returned once every one is open.
fn restarted<T: Send>(dirs: &[&Path], open: impl Fn(&Path) -> T + Sync) -> Vec<T> {
    std::thread::scope(|s| {
        let opening: Vec<_> = dirs.iter().map(|dir| s.spawn(|| open(dir))).collect();
        opening.into_iter().map(|o| o.join().unwrap()).collect()
    })
}

/// A Node: its Coordinator and its two ports.
struct Node {
    coordinator: Arc<Coordinator>,
    api: Router,
    admin: Router,
}

/// A Node over `dir` on `network`, holding the tests' cluster key.
fn node(dir: &Path, network: &Arc<InMemoryNetwork>) -> Node {
    let mut config = config(dir);
    config.server.max_collections_per_tenant = 4;
    config.server.cluster_key_file = dir.join("cluster.key");
    std::fs::write(&config.server.cluster_key_file, CLUSTER_KEY).unwrap();
    let coordinator = Coordinator::open_on(Arc::new(RealFs), &config, Arc::clone(network));
    let coordinator = coordinator.unwrap();
    let started = admin::Started::new(OnceLock::new());
    let _ = started.set(Arc::clone(&coordinator));
    Node {
        api: thoth_server::http::router(Arc::clone(&coordinator)),
        admin: admin::router(started, Telemetry::new()),
        coordinator,
    }
}

/// The id of `node`, a cluster of one.
async fn id(node: &Node) -> String {
    let (status, body) = call_as(&node.admin, None, "GET", "/cluster/nodes", &[], "").await;
    assert_eq!(status, StatusCode::OK, "{body}");
    body["nodes"][0]["id"].as_str().unwrap().to_owned()
}

/// The ids of the Nodes `listing` shows voting.
fn voters(listing: &Value) -> BTreeSet<String> {
    let nodes = listing["nodes"].as_array().unwrap();
    let voting = nodes.iter().filter(|n| n["voter"] == true);
    voting
        .map(|n| n["id"].as_str().unwrap().to_owned())
        .collect()
}

/// Asks `node`, with `key`, to recover its cluster without the Nodes `lost`.
async fn recover(
    node: &Node,
    key: Option<&str>,
    lost: &[&str],
    confirm: bool,
) -> (StatusCode, Value) {
    let body = json!({ "lost": lost, "confirm": confirm }).to_string();
    call_as(&node.admin, key, "POST", "/cluster/recover", &[], &body).await
}

/// Asks `node`, with the management key, to recover its cluster without the Nodes `lost`, again
/// while it is refused as the Leader: a survivor that led when they were lost steps down once
/// none of them has answered it for [`QUORUM_LOST_AFTER`], within an election timeout.
async fn recover_once_not_leader(node: &Node, lost: &[&str], confirm: bool) -> (StatusCode, Value) {
    let start = Instant::now();
    loop {
        let (status, body) = recover(node, Some(MANAGEMENT_KEY), lost, confirm).await;
        let message = body["error"]["message"].as_str().unwrap_or_default();
        if !message.contains("this Node is the Leader") {
            return (status, body);
        }
        assert!(start.elapsed() < QUORUM_LOST_AFTER * 3, "{body}");
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
}

async fn create(node: &Node, name: &str) -> StatusCode {
    let body = json!({ "name": name }).to_string();
    call(&node.api, "POST", COLLECTIONS, &body).await.0
}

#[test]
fn two_voters_of_three_lost_for_good_the_third_is_made_the_only_voter_on_the_admin_port() {
    let network = network();
    let dirs: Vec<_> = (0..4).map(|_| tempfile::tempdir().unwrap()).collect();
    let [a, b, c, d] = [0, 1, 2, 3].map(|i| node(dirs[i].path(), &network));
    let rt = runtime();
    // A creates a Collection; B, C and D join it: A, B and C vote, D does not.
    let ids: Vec<String> = rt.block_on(async {
        assert_eq!(create(&a, "articles").await, StatusCode::CREATED);
        let mut ids = Vec::new();
        for n in [&a, &b, &c, &d] {
            ids.push(id(n).await);
        }
        for n in [&b, &c, &d] {
            let join = json!({ "address": ids[0] }).to_string();
            let joined = call_as(
                &n.admin,
                Some(MANAGEMENT_KEY),
                "POST",
                "/cluster/join",
                &[],
                &join,
            );
            assert_eq!(joined.await.0, StatusCode::OK);
        }
        ids
    });
    let all = [&a, &b, &c, &d].map(|n| move || n.coordinator.catalog());
    let before = same(&all.each_ref().map(|f| f as &dyn Fn() -> Arc<Catalog>), 3);
    let lost = [&*ids[0], &*ids[1]];
    rt.block_on(async {
        // The call needs a management key, and is refused while the Node hears from a Leader.
        assert_eq!(
            recover(&c, None, &lost, true).await.0,
            StatusCode::UNAUTHORIZED
        );
        let (status, _) = recover(&c, Some(DOCUMENT_KEY), &lost, true).await;
        assert_eq!(status, StatusCode::FORBIDDEN);
        let (status, body) = recover(&c, Some(MANAGEMENT_KEY), &lost, true).await;
        assert_eq!(status, StatusCode::CONFLICT, "{body}");
        assert_eq!(body["error"]["code"], "recovery_refused", "{body}");
    });
    assert_eq!(c.coordinator.catalog(), before);

    // A and B are lost for good: C and D are left, without a Leader.
    let (a_dir, b_dir) = (dirs[0].path(), dirs[1].path());
    drop((a, b));
    lose(&network, &ids[..2]);
    rt.block_on(async {
        // Each survivor reports the version it holds, of no recovery yet, and the Catalog the
        // call would make, changing nothing.
        for (n, me) in [(&c, &ids[2]), (&d, &ids[3])] {
            let (status, body) = recover_once_not_leader(n, &lost, false).await;
            assert_eq!(status, StatusCode::OK, "{body}");
            assert_eq!(body["recovered"], false, "{body}");
            assert_eq!(body["held"], before.version, "{body}");
            assert_eq!(body["held_recovery"], 0, "{body}");
            assert_eq!(body["version"], before.version + 1, "{body}");
            assert_eq!(voters(&body), BTreeSet::from([me.clone()]), "{body}");
            assert_eq!(body["nodes"].as_array().unwrap().len(), 2, "{body}");
            assert!(body["price"].as_str().unwrap().contains("gone for good"));
        }
        // Refused, changing nothing: a Node not of the Catalog, the Node itself, and lost
        // voters that leave a majority, which can elect a Leader.
        let unknown = Uuid::now_v7().to_string();
        for lost in [
            [&*ids[0], &*unknown],
            [&*ids[0], &*ids[2]],
            [&*ids[0], &*ids[3]],
        ] {
            let (status, body) = recover(&c, Some(MANAGEMENT_KEY), &lost, true).await;
            assert_eq!(status, StatusCode::CONFLICT, "{lost:?}: {body}");
            assert_eq!(body["error"]["code"], "recovery_refused", "{body}");
        }
        let (term, leader, index) = last_entry(dirs[2].path());
        let held_last = json!({ "term": term, "leader": leader, "index": index });
        // C recovers: the only voter, A and B gone.
        let (status, body) = recover(&c, Some(MANAGEMENT_KEY), &lost, true).await;
        assert_eq!(status, StatusCode::OK, "{body}");
        assert_eq!(body["recovered"], true, "{body}");
        assert_eq!(body["held"], before.version, "{body}");
        assert_eq!(body["held_recovery"], 0, "{body}");
        assert_eq!(body["last_entry"], held_last, "{body}");
        assert_eq!(body["version"], before.version + 1, "{body}");
        assert_eq!(voters(&body), BTreeSet::from([ids[2].clone()]), "{body}");
        // The Catalog changes again.
        assert_eq!(create(&c, "notes").await, StatusCode::CREATED);
    });
    // D follows C.
    let survivors = [&c, &d].map(|n| move || n.coordinator.catalog());
    let survivors = survivors.each_ref().map(|f| f as &dyn Fn() -> Arc<Catalog>);
    let recovered = same(&survivors, 1);
    assert_eq!(recovered.version, before.version + 2);
    assert_eq!(names(&recovered), ["articles", "notes"]);

    // A and B return on their data directories. Together they are a majority of the voters of
    // before and lead its Catalog between themselves; C and D refuse them, and change on.
    let returned = restarted(&[a_dir, b_dir], |dir| node(dir, &network));
    rt.block_on(async {
        let mut island = false;
        for n in &returned {
            island |= create(n, "island").await == StatusCode::CREATED;
        }
        assert!(
            island,
            "the voters of before elect a Leader between themselves"
        );
        assert_eq!(create(&c, "more").await, StatusCode::CREATED);
    });
    let after = same(&survivors, 1);
    assert_eq!(names(&after), ["articles", "notes", "more"]);
    for n in &returned {
        assert_eq!(names(&n.coordinator.catalog()), ["articles", "island"]);
    }

    // C is lost for good too: D, which follows C's recovery, reports it at its dry run.
    stop(c);
    lose(&network, &ids[2..3]);
    let (status, body) = rt.block_on(recover(&d, Some(MANAGEMENT_KEY), &[&*ids[2]], false));
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body["held"], after.version, "{body}");
    assert_eq!(body["held_recovery"], 1, "{body}");
}

/// Stops `node`, and returns once its Coordinator is dropped: no task of its own holds it on,
/// leading.
fn stop(node: Node) {
    let Node {
        mut coordinator,
        api,
        admin,
    } = node;
    drop((api, admin));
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

#[test]
fn a_drop_held_back_only_by_a_node_lost_for_good_finishes_with_the_recovery_and_frees_its_name() {
    let network = network();
    let dirs: Vec<_> = (0..3).map(|_| tempfile::tempdir().unwrap()).collect();
    let [a, b, c] = [0, 1, 2].map(|i| node(dirs[i].path(), &network));
    let rt = runtime();
    // B and C join A, and the three vote; a Collection of three Shards has one on each.
    let ids: Vec<String> = rt.block_on(async {
        let mut ids = Vec::new();
        for n in [&a, &b, &c] {
            ids.push(id(n).await);
        }
        for n in [&b, &c] {
            let join = json!({ "address": ids[0] }).to_string();
            let joined = call_as(
                &n.admin,
                Some(MANAGEMENT_KEY),
                "POST",
                "/cluster/join",
                &[],
                &join,
            );
            assert_eq!(joined.await.0, StatusCode::OK);
        }
        ids
    });
    let all = [&a, &b, &c].map(|n| move || n.coordinator.catalog());
    same(&all.each_ref().map(|f| f as &dyn Fn() -> Arc<Catalog>), 3);
    let created = rt.block_on(call(&a.api, "POST", COLLECTIONS, &articles(3).to_string()));
    assert_eq!(created.0, StatusCode::CREATED, "{}", created.1);

    // C is down during the drop: A and B remove their Replicas and report, and C's Shard holds
    // the drop back.
    let c_id = c.coordinator.node_id();
    stop(c);
    let path = "/v1/tenants/default/collections/articles";
    let dropping = rt.block_on(call(&a.api, "DELETE", path, ""));
    assert_eq!(dropping.0, StatusCode::ACCEPTED, "{}", dropping.1);
    let start = Instant::now();
    loop {
        let catalog = b.coordinator.catalog();
        let held = catalog.collection(1, "articles").unwrap();
        let placed: BTreeSet<Uuid> = (held.shards.iter())
            .flat_map(|s| s.placement.iter().copied())
            .collect();
        if placed == BTreeSet::from([c_id]) {
            break;
        }
        assert!(start.elapsed() < Duration::from_secs(60), "{held:?}");
        std::thread::sleep(Duration::from_millis(10));
    }

    // A is lost for good with C: B, left alone, recovers, once it no longer leads if it did.
    // Taking C out finishes the drop, and the name is free again.
    stop(a);
    lose(&network, &[&ids[0], &ids[2]]);
    rt.block_on(async {
        let lost = [&*ids[0], &*ids[2]];
        let (status, body) = recover_once_not_leader(&b, &lost, true).await;
        assert_eq!(status, StatusCode::OK, "{body}");
        assert_eq!(create(&b, "articles").await, StatusCode::CREATED);
    });
    let catalog = b.coordinator.catalog();
    assert_eq!(names(&catalog), ["articles"]);
    assert_eq!(catalog.collections[0].state, CollectionState::Active);
}

#[test]
fn the_shards_of_nodes_lost_for_good_are_unavailable_on_the_survivor_never_empty_until_each_is_reset_onto_it(
) {
    let network = network();
    let dirs: Vec<_> = (0..3).map(|_| tempfile::tempdir().unwrap()).collect();
    let [a, b, c] = [0, 1, 2].map(|i| node(dirs[i].path(), &network));
    let rt = runtime();
    // B and C join A, and the three vote; a Collection of three Shards has one on each, and a
    // document on each.
    let ids: Vec<String> = rt.block_on(async {
        let mut ids = Vec::new();
        for n in [&a, &b, &c] {
            ids.push(id(n).await);
        }
        for n in [&b, &c] {
            let join = json!({ "address": ids[0] }).to_string();
            let joined = call_as(
                &n.admin,
                Some(MANAGEMENT_KEY),
                "POST",
                "/cluster/join",
                &[],
                &join,
            );
            assert_eq!(joined.await.0, StatusCode::OK);
        }
        ids
    });
    let all = [&a, &b, &c].map(|n| move || n.coordinator.catalog());
    same(&all.each_ref().map(|f| f as &dyn Fn() -> Arc<Catalog>), 3);
    let created = rt.block_on(call(&a.api, "POST", COLLECTIONS, &articles(3).to_string()));
    assert_eq!(created.0, StatusCode::CREATED, "{}", created.1);
    let catalog = b.coordinator.catalog();
    let spread = catalog.collection(1, "articles").unwrap();
    let key = |at: usize| {
        let on = |i: &u64| spread.shard_of(format!("doc-{i}").as_bytes()) == at;
        format!("doc-{}", (0..).find(on).unwrap())
    };
    rt.block_on(async {
        for at in 0..3 {
            let (path, body) = (document(&key(at)), article(1).to_string());
            assert_eq!(call(&a.api, "PUT", &path, &body).await.0, StatusCode::OK);
        }
    });
    let b_id = b.coordinator.node_id();
    let kept = (spread.shards.iter())
        .position(|s| s.placement == BTreeSet::from([b_id]))
        .unwrap();

    // A and C are lost for good with their Shards' documents: B, left alone, recovers. Its
    // answer, asked first and confirmed, lists their Shards as unavailable, and not its own.
    stop(a);
    stop(c);
    lose(&network, &[&ids[0], &ids[2]]);
    let listed: Vec<Value> = (0..3)
        .filter(|at| *at != kept)
        .map(|at| {
            let s = &spread.shards[at];
            json!({
                "collection_id": spread.id,
                "collection": "articles",
                "shard_id": s.shard_id,
                "placement": s.placement,
            })
        })
        .collect();
    rt.block_on(async {
        let lost = [&*ids[0], &*ids[2]];
        for confirm in [false, true] {
            let (status, body) = recover_once_not_leader(&b, &lost, confirm).await;
            assert_eq!(status, StatusCode::OK, "{body}");
            assert_eq!(body["recovered"], confirm, "{body}");
            assert_eq!(body["unavailable"], json!(listed), "{body}");
        }
    });
    // Their Shards are unavailable through B, never empty: no write lands there, no get or
    // search answers as if they held nothing, and B holds no Replica of them; its own Shard
    // serves. So again once B restarts, its start reconciling every Collection.
    let unavailable = |b: &Node| {
        rt.block_on(async {
            for at in (0..3).filter(|at| *at != kept) {
                let path = document(&key(at));
                for (method, body) in [("GET", String::new()), ("PUT", article(2).to_string())] {
                    let (status, answer) = call(&b.api, method, &path, &body).await;
                    assert_eq!(
                        status,
                        StatusCode::SERVICE_UNAVAILABLE,
                        "{method}: {answer}"
                    );
                    assert_eq!(answer["error"]["code"], "shard_unavailable", "{answer}");
                }
                let shard = format!("shard-{}", spread.shards[at].shard_id);
                let collection = dirs[1]
                    .path()
                    .join("collections")
                    .join(spread.id.to_string());
                assert!(!collection.join(shard).exists(), "Shard {at} opened on B");
            }
            let (status, got) = call(&b.api, "GET", &document(&key(kept)), "").await;
            assert_eq!(status, StatusCode::OK, "{got}");
            let search = format!("{COLLECTIONS}/articles/search");
            let (status, found) = call(&b.api, "POST", &search, r#"{"top_k": 3}"#).await;
            assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE, "{found}");
            assert_eq!(found["error"]["code"], "shard_unavailable", "{found}");
        })
    };
    unavailable(&b);
    stop(b);
    let b = node(dirs[1].path(), &network);
    unavailable(&b);

    // The way out for one Shard: reset onto B, asked first, which changes nothing. B's own Shard
    // is not reset, B holding it, up, nor is a lost one onto a lost Node, out of the cluster.
    let b_id = b.coordinator.node_id();
    let reset = |at: usize, onto: Uuid, confirm: bool| {
        let s = &spread.shards[at];
        let path = format!(
            "/cluster/collections/{}/shards/{}/reset",
            spread.id, s.shard_id
        );
        let body = json!({ "node": onto, "confirm": confirm }).to_string();
        let reset = call_as(&b.admin, Some(MANAGEMENT_KEY), "POST", &path, &[], &body);
        rt.block_on(reset)
    };
    let (status, answer) = reset(kept, b_id, true);
    assert_eq!(status, StatusCode::CONFLICT, "{answer}");
    assert_eq!(answer["error"]["code"], "reset_refused", "{answer}");
    let lost: Vec<usize> = (0..3).filter(|at| *at != kept).collect();
    let a_id = ids[0].parse().unwrap();
    assert_eq!(reset(lost[0], a_id, true).0, StatusCode::NOT_FOUND);
    for &at in &lost {
        let named = json!(spread.shards[at].placement);
        let (status, asked) = reset(at, b_id, false);
        assert_eq!(status, StatusCode::OK, "{asked}");
        assert_eq!((&asked["reset"], &asked["lost"]), (&json!(false), &named));
        let held = b.coordinator.catalog();
        let held = &held.collection(1, "articles").unwrap().shards[at];
        assert_eq!(held, &spread.shards[at]);
        let (status, made) = reset(at, b_id, true);
        assert_eq!(status, StatusCode::OK, "{made}");
        assert_eq!((&made["reset"], &made["lost"]), (&json!(true), &named));
    }
    // B holds every Shard: the lost ones empty, its own keeping its document. The Collection
    // serves writes, gets and searches again, as after B restarts.
    rt.block_on(async {
        for at in 0..3 {
            let (path, body) = (document(&key(at)), article(2).to_string());
            let (status, got) = call(&b.api, "GET", &path, "").await;
            let expected = match at == kept {
                true => StatusCode::OK,
                false => StatusCode::NOT_FOUND,
            };
            assert_eq!(status, expected, "{got}");
            if at != kept {
                assert_eq!(call(&b.api, "PUT", &path, &body).await.0, StatusCode::OK);
            }
        }
    });
    let served = |b: &Node| {
        rt.block_on(async {
            for at in 0..3 {
                let (status, got) = call(&b.api, "GET", &document(&key(at)), "").await;
                assert_eq!(status, StatusCode::OK, "{got}");
            }
            let search = format!("{COLLECTIONS}/articles/search");
            let start = Instant::now();
            loop {
                let (status, found) = call(&b.api, "POST", &search, r#"{"top_k": 10}"#).await;
                assert_eq!(status, StatusCode::OK, "{found}");
                if found["hits"].as_array().unwrap().len() == 3 {
                    break;
                }
                assert!(start.elapsed() < Duration::from_secs(60), "{found}");
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
        })
    };
    served(&b);
    stop(b);
    let b = node(dirs[1].path(), &network);
    served(&b);

    // The way out for the Collection: dropping it, which frees its name.
    let path = format!("{COLLECTIONS}/articles");
    let dropping = rt.block_on(call(&b.api, "DELETE", &path, ""));
    assert_eq!(dropping.0, StatusCode::ACCEPTED, "{}", dropping.1);
    let start = Instant::now();
    while b.coordinator.catalog().collection(1, "articles").is_some() {
        assert!(
            start.elapsed() < Duration::from_secs(60),
            "the drop finishes"
        );
        std::thread::sleep(Duration::from_millis(10));
    }
    assert_eq!(rt.block_on(create(&b, "articles")), StatusCode::CREATED);
}

/// A Node's Catalog alone, on `network`, holding the tests' cluster key.
fn store(fs: Arc<dyn Fs>, dir: &Path, network: &Arc<InMemoryNetwork>) -> CatalogStore {
    let key = Some(blake3::hash(CLUSTER_KEY.as_bytes()));
    let cluster = Cluster {
        network: network.keyed(key),
        key,
        offers: Arc::default(),
    };
    CatalogStore::open(fs, dir, Default::default(), cluster).unwrap()
}

/// Waits until `stores` hold the same Catalog, `voters` of its Nodes voting, and returns it.
fn settled(stores: &[&CatalogStore], voters: usize) -> Arc<Catalog> {
    let read: Vec<_> = stores.iter().map(|s| move || s.snapshot()).collect();
    same(
        &read
            .iter()
            .map(|f| f as &dyn Fn() -> Arc<Catalog>)
            .collect::<Vec<_>>(),
        voters,
    )
}

/// The change that creates a Collection `name`.
fn change(name: &str) -> Change {
    let collection = Collection {
        tenant_id: 1,
        name: name.into(),
        id: Uuid::now_v7(),
        state: CollectionState::Active,
        shards: shard_ranges(1),
        fields: BTreeMap::new(),
        dropped_fields: Default::default(),
        field_ids: None,
        active: Vec::new(),
        reported: Default::default(),
        codebooks: Default::default(),
        version: 0,
        data_replicas: 1,
        search_replicas: None,
        activation_replicas: None,
    };
    Change::Create {
        collection,
        max_collections: u32::MAX,
    }
}

/// Commits the create of `name` through whichever of `stores` leads.
fn commit(stores: &[&CatalogStore], name: &str) {
    let (change, start) = (change(name), Instant::now());
    while !stores.iter().any(|s| s.commit(change.clone()).is_ok()) {
        assert!(
            start.elapsed() < Duration::from_secs(10),
            "no Leader took {name}"
        );
        std::thread::sleep(Duration::from_millis(10));
    }
}

/// A cluster of a Node over each of `dirs`, over `fs` or one of its own: the first creates a
/// Collection, the others join it in turn, and the first three vote. With each Node's id.
fn cluster(
    dirs: &[tempfile::TempDir],
    fs: &[Arc<dyn Fs>],
    network: &Arc<InMemoryNetwork>,
) -> (Vec<CatalogStore>, Vec<Uuid>) {
    let fs = |i: usize| fs.get(i).cloned().unwrap_or_else(unsynced_fs);
    let stores: Vec<CatalogStore> = (dirs.iter().enumerate())
        .map(|(i, dir)| store(fs(i), dir.path(), network))
        .collect();
    let ids: Vec<Uuid> = (stores.iter())
        .map(|s| *s.snapshot().nodes.keys().next().unwrap())
        .collect();
    commit(&[&stores[0]], "articles");
    for s in &stores[1..] {
        s.join(&ids[0].to_string()).unwrap();
    }
    let catalog = settled(&stores.iter().collect::<Vec<_>>(), 3);
    assert_eq!(voting(&catalog), ids[..3].iter().copied().collect());
    (stores, ids)
}

#[test]
fn a_leader_whose_voters_are_lost_for_good_stops_leading_and_the_recovery_on_it_is_made() {
    let network = network();
    let dirs: Vec<_> = (0..3).map(|_| tempfile::tempdir().unwrap()).collect();
    let (mut stores, ids) = cluster(&dirs, &[], &network);
    // The Leader, with its quorum: the three hear it.
    let start = Instant::now();
    let at = loop {
        let heard = |at: usize| stores.iter().all(|s| s.leader() == Some(ids[at]));
        if let Some(at) = (0..3).find(|at| heard(*at)) {
            break at;
        }
        assert!(start.elapsed() < Duration::from_secs(60), "no Leader");
        std::thread::sleep(Duration::from_millis(10));
    };
    // The two other voters are lost for good. It leads still, and refuses the recovery.
    let leader = stores.remove(at);
    let lost: BTreeSet<Uuid> = ids.iter().copied().filter(|id| *id != ids[at]).collect();
    drop(stores);
    lose(&network, &lost.iter().collect::<Vec<_>>());
    let lost_at = Instant::now();
    assert_eq!(leader.leader(), Some(ids[at]));
    let why = refusal(leader.make_only_voter(&lost, false));
    assert!(why.contains("this Node is the Leader"), "{why}");
    // It stops leading once none has answered it for QUORUM_LOST_AFTER, within an election
    // timeout (3 s), and some slack for a loaded machine. Once its lease (3 s) is out, a change
    // made on it finds no Leader at once, the hand-over included: it is not passed to the voter
    // it hands its leadership to (thoth-ng-yyyx.111).
    while leader.leader() == Some(ids[at]) {
        let bound = QUORUM_LOST_AFTER + Duration::from_secs(10);
        assert!(lost_at.elapsed() < bound, "leads still");
        if lost_at.elapsed() > Duration::from_secs(4) {
            match leader.commit(change("refused")) {
                Err(CatalogError::Unavailable(why)) if why == "no Leader is known" => {}
                other => panic!("{other:?}"),
            }
        }
        std::thread::sleep(Duration::from_millis(10));
    }
    let made = leader.make_only_voter(&lost, true).unwrap();
    assert!(made.made);
    assert_eq!(voting(&made.catalog), BTreeSet::from([ids[at]]));
}

#[test]
fn recovered_from_a_non_voter_the_survivors_follow_it_are_seated_and_refuse_the_lost_voters() {
    let network = network();
    let dirs: Vec<_> = (0..5).map(|_| tempfile::tempdir().unwrap()).collect();
    let (mut stores, ids) = cluster(&dirs, &[], &network);
    let before = stores[0].snapshot();
    // A and B, two voters of three, are lost for good.
    let lost = BTreeSet::from([ids[0], ids[1]]);
    drop(stores.drain(..2));
    lose(&network, &ids[..2]);
    let [c, d, e] = [&stores[0], &stores[1], &stores[2]];
    // D, a non-voter, reports what it holds, then recovers: the only voter.
    let report = d.make_only_voter(&lost, false).unwrap();
    assert!(!report.made);
    assert_eq!(
        (report.held, report.catalog.version),
        (before.version, before.version + 1)
    );
    assert_eq!(voting(&report.catalog), BTreeSet::from([ids[3]]));
    assert_eq!(report.catalog.nodes.len(), 3);
    assert_eq!(d.snapshot(), before);
    let made = d.make_only_voter(&lost, true).unwrap();
    assert!(made.made);
    assert_eq!(
        (made.held, made.catalog.version),
        (before.version, before.version + 1)
    );
    // C, a voter of before, and E follow D; the Leader seats them, in one more version.
    let seated = settled(&[c, d, e], 3);
    assert_eq!(voting(&seated), ids[2..].iter().copied().collect());
    assert_eq!(seated.version, before.version + 2);
    // The Catalog changes again, and a new Node joins, through any Node.
    commit(&[c, d, e], "notes");
    let f_dir = tempfile::tempdir().unwrap();
    let f = store(unsynced_fs(), f_dir.path(), &network);
    f.join(&ids[2].to_string()).unwrap();
    let joined = settled(&[c, d, e, &f], 3);
    assert_eq!(names(&joined), ["articles", "notes"]);
    assert_eq!(joined.nodes.len(), 4);

    // A and B return on their data directories, lead the Catalog of before between themselves,
    // and are refused by the survivors, whose Catalog changes on.
    let returned = restarted(&[dirs[0].path(), dirs[1].path()], |dir| {
        store(unsynced_fs(), dir, &network)
    });
    commit(&returned.iter().collect::<Vec<_>>(), "island");
    commit(&[c, d, e, &f], "more");
    assert_eq!(
        names(&settled(&[c, d, e, &f], 3)),
        ["articles", "notes", "more"]
    );
    for r in &returned {
        let catalog = r.snapshot();
        assert_eq!(names(&catalog), ["articles", "island"]);
        assert_eq!(voting(&catalog), ids[..3].iter().copied().collect());
    }
}

/// Recovers D, a non-voter, once A and B are lost, cut at the crash point `point` of the writes
/// of Node `at`: D's own (its vote, its snapshot) or E's (its promise's vote). Restarts that Node
/// on what the cut left, and makes the call again unless it was made.
fn cut_then_recover(at: usize, point: &str) {
    let network = network();
    let dirs: Vec<_> = (0..5).map(|_| tempfile::tempdir().unwrap()).collect();
    let fault = Arc::new(FaultFs::new(unsynced_fs()));
    let mut fs: Vec<Arc<dyn Fs>> = (0..5).map(|_| unsynced_fs()).collect();
    fs[at] = fault.clone();
    let (mut stores, ids) = cluster(&dirs, &fs, &network);
    let before = stores[0].snapshot();
    let lost = BTreeSet::from([ids[0], ids[1]]);
    drop(stores.drain(..2));
    lose(&network, &ids[..2]);
    let cut = format!("{} {point}", ["D", "E"][at - 3]);
    fault.arm_crash_point_at(point, fault.crash_point_hits(point) + 1);
    assert!(stores[1].make_only_voter(&lost, true).is_err(), "{cut}");
    assert!(fault.crashed(), "{cut}");
    // Without a Leader, the start waits for one, then opens on what the Node applied.
    drop(stores.remove(at - 2));
    let reopened = store(fault.recover(), dirs[at].path(), &network);
    stores.insert(at - 2, reopened);
    let [c, d, e] = [&stores[0], &stores[1], &stores[2]];
    // Made once D's snapshot is durable, and not before.
    let made = voting(&d.snapshot()) == BTreeSet::from([ids[3]]);
    assert_eq!(made, cut == "D snapshot.dir_synced", "{cut}");
    if !made {
        let report = d.make_only_voter(&lost, false).unwrap();
        assert_eq!(report.held, before.version, "{cut}");
        d.make_only_voter(&lost, true)
            .unwrap_or_else(|e| panic!("{cut}: again: {e}"));
    }
    // C and E follow D, which seats them: one version more.
    let recovered = settled(&[c, d, e], 3);
    assert_eq!(
        voting(&recovered),
        ids[2..].iter().copied().collect(),
        "{cut}"
    );
    assert_eq!(recovered.version, before.version + 2, "{cut}");
    commit(&[c, d, e], "notes");
    assert_eq!(
        names(&settled(&[c, d, e], 3)),
        ["articles", "notes"],
        "{cut}"
    );
}

#[test]
fn a_cut_at_each_write_of_a_recovery_leaves_it_made_or_not_and_the_call_again_makes_it() {
    let points = |files: &[&str]| -> Vec<String> {
        let steps = ["synced", "renamed", "dir_synced"];
        let each = files
            .iter()
            .flat_map(|f| steps.map(|step| format!("{f}.{step}")));
        each.collect()
    };
    // D's vote and snapshot; E's promise, its vote.
    let cuts = (points(&["catalog", "snapshot"]).into_iter().map(|p| (3, p)))
        .chain(points(&["catalog"]).into_iter().map(|p| (4, p)));
    // Each cut on a network and directories of its own, all at once: most wait for a Leader.
    std::thread::scope(|s| {
        for (at, point) in cuts {
            s.spawn(move || cut_then_recover(at, &point));
        }
    });
}

/// Two calls confirmed at once, on C and on D, A and B lost: on a network whose messages are each
/// held up to 20 ms, drawn from `seed`, the second call `seed / 2` times 300 ms after the first,
/// and up to 30 ms more drawn from it, the first on C for an even seed, on D for an odd one.
fn at_once(seed: u64) {
    let faults = Faults {
        drop: 0.0,
        max_delay: Duration::from_millis(20),
    };
    let network = with_answer_wait(InMemoryNetwork::new(seed, faults));
    let dirs: Vec<_> = (0..4).map(|_| tempfile::tempdir().unwrap()).collect();
    let (mut stores, ids) = cluster(&dirs, &[], &network);
    let lost = BTreeSet::from([ids[0], ids[1]]);
    drop(stores.drain(..2));
    lose(&network, &ids[..2]);
    let (c, d) = (&stores[0], &stores[1]);
    // C leads if an election at the set-up chose it, and refuses the call until it stops leading.
    let lost_at = Instant::now();
    while c.leader() == Some(ids[2]) {
        assert!(lost_at.elapsed() < QUORUM_LOST_AFTER * 3, "C leads still");
        std::thread::sleep(Duration::from_millis(10));
    }
    // In either order, the second at once or in a later step of the first, which takes about
    // 2.5 s: it listens for a Leader a second, asks the others a second, then takes its vote.
    let mut rng = Rng::new(seed);
    let after = Duration::from_millis(seed / 2 * 300 + rng.below(30));
    let waits = match seed % 2 {
        0 => [Duration::ZERO, after],
        _ => [after, Duration::ZERO],
    };
    let call = |s: &CatalogStore, wait| {
        std::thread::sleep(wait);
        s.make_only_voter(&lost, true)
    };
    let calls = std::thread::scope(|t| {
        let on_c = t.spawn(|| call(c, waits[0]));
        let on_d = t.spawn(|| call(d, waits[1]));
        [on_c.join().unwrap(), on_d.join().unwrap()]
    });
    let at = format!("seed {seed}, the second after {after:?}");
    // Made on one at most. The other is refused, naming the Node whose promise it lacks, or
    // already follows it.
    let mut made = Vec::new();
    for ((called, me), other) in calls
        .into_iter()
        .zip([ids[2], ids[3]])
        .zip([ids[3], ids[2]])
    {
        match called {
            Ok(recovery) => {
                assert!(recovery.made, "{at}");
                made.push(me);
            }
            Err(CatalogError::RecoveryRefused(why)) => {
                let named = why.contains(&other.to_string());
                let follows = why.contains("no Node of its Catalog");
                assert!(named || follows, "{at}: {why}");
            }
            Err(e) => panic!("{at}: {e}"),
        }
    }
    assert!(made.len() <= 1, "{at}: both made");
    // Neither made: the call again, on the one or the other, makes it.
    let voter = match made.first() {
        Some(made) => *made,
        None => {
            let (again, me) = [(c, ids[2]), (d, ids[3])][rng.below(2) as usize];
            let again = again.make_only_voter(&lost, true);
            assert!(again.unwrap_or_else(|e| panic!("{at}: again: {e}")).made);
            me
        }
    };
    let recovered = settled(&[c, d], 1);
    assert_eq!(voting(&recovered), BTreeSet::from([voter]), "{at}");
    commit(&[c, d], "notes");
    assert_eq!(names(&settled(&[c, d], 1)), ["articles", "notes"], "{at}");
}

#[test]
fn two_calls_at_once_on_two_survivors_make_one_at_most_and_the_call_again_makes_it() {
    std::thread::scope(|s| {
        for seed in 0..20 {
            s.spawn(move || at_once(seed));
        }
    });
}

/// C and D cut off from each other, each naming the other lost, both reaching E: two calls at
/// once, as [`at_once`] draws them from `seed` but 100 ms apart a step. Each needs E's promise,
/// and E promises one Node a recovery's term.
fn cut_off_at_once(seed: u64) {
    let faults = Faults {
        drop: 0.0,
        max_delay: Duration::from_millis(20),
    };
    let network = with_answer_wait(InMemoryNetwork::new(seed, faults));
    let dirs: Vec<_> = (0..5).map(|_| tempfile::tempdir().unwrap()).collect();
    let (mut stores, ids) = cluster(&dirs, &[], &network);
    drop(stores.drain(..2));
    lose(&network, &ids[..2]);
    network.partition(&ids[2].to_string(), &ids[3].to_string());
    let (c, d) = (&stores[0], &stores[1]);
    let mut rng = Rng::new(seed);
    let after = Duration::from_millis(seed / 2 * 100 + rng.below(30));
    let waits = match seed % 2 {
        0 => [Duration::ZERO, after],
        _ => [after, Duration::ZERO],
    };
    let call = |s: &CatalogStore, other: Uuid, wait| {
        std::thread::sleep(wait);
        s.make_only_voter(&BTreeSet::from([ids[0], ids[1], other]), true)
    };
    let made = std::thread::scope(|t| {
        let on_c = t.spawn(|| call(c, ids[3], waits[0]));
        let on_d = t.spawn(|| call(d, ids[2], waits[1]));
        [on_c.join().unwrap(), on_d.join().unwrap()]
    });
    let made = made.iter().filter(|m| m.is_ok()).count();
    assert!(
        made <= 1,
        "seed {seed}, the second after {after:?}: both made"
    );
}

#[test]
fn two_calls_at_once_naming_each_other_lost_through_a_node_both_reach_make_one_at_most() {
    std::thread::scope(|s| {
        for seed in 0..12 {
            s.spawn(move || cut_off_at_once(seed));
        }
    });
}

#[test]
fn a_second_call_on_another_survivor_once_one_is_made_is_refused_heard_or_not() {
    let network = network();
    let dirs: Vec<_> = (0..4).map(|_| tempfile::tempdir().unwrap()).collect();
    let fault = Arc::new(FaultFs::new(unsynced_fs()));
    let fs = [unsynced_fs(), unsynced_fs(), unsynced_fs(), fault.clone()];
    let (mut stores, ids) = cluster(&dirs, &fs, &network);
    let lost = BTreeSet::from([ids[0], ids[1]]);
    let d = stores.pop().unwrap();
    drop(stores.drain(..2));
    lose(&network, &ids[..2]);
    let c = &stores[0];
    // D's recovery is made, its snapshot durable, and D stops at once: C promised it, and is cut
    // off from D before D starts again, so it holds the Catalog of before.
    let point = "snapshot.dir_synced";
    fault.arm_crash_point_at(point, fault.crash_point_hits(point) + 1);
    assert!(d.make_only_voter(&lost, true).is_err());
    drop(d);
    let (c_at, d_at) = (ids[2].to_string(), ids[3].to_string());
    network.partition(&c_at, &d_at);
    let d = store(fault.recover(), dirs[3].path(), &network);
    assert_eq!(voting(&d.snapshot()), BTreeSet::from([ids[3]]));
    assert_eq!(voting(&c.snapshot()), ids[..3].iter().copied().collect());
    // C hears nothing from D: refused, as D does not answer.
    for confirm in [false, true] {
        let why = refusal(c.make_only_voter(&lost, confirm));
        assert!(
            why.contains(&format!("Node {d_at} does not answer")),
            "{why}"
        );
    }
    // C hears from D, and follows it: refused, naming it.
    network.heal();
    settled(&[c, &d], 1);
    let why = refusal(c.make_only_voter(&lost, true));
    assert!(why.contains(&d_at), "{why}");
    assert_eq!(voting(&settled(&[c, &d], 1)), BTreeSet::from([ids[3]]));
}

/// The recovery count of the vote the Raft log of `dir` holds: its term's bits above the 40 of
/// one recovery (`raft::RECOVERY_SHIFT`).
fn vote_recovery(dir: &Path) -> u64 {
    #[derive(serde::Deserialize)]
    struct Log {
        vote: Vote,
    }
    #[derive(serde::Deserialize)]
    struct Vote {
        leader_id: Leader,
    }
    #[derive(serde::Deserialize)]
    struct Leader {
        term: u64,
    }
    let bytes = std::fs::read(dir.join("raft-log")).unwrap();
    // Past its CRC-32C.
    let log: Log = ciborium::from_reader(&bytes[4..]).unwrap();
    log.vote.leader_id.term >> 40
}

/// The Raft log of `dir`, a CBOR map past its CRC-32C (`raft::save`).
fn raft_log(dir: &Path) -> Cbor {
    let bytes = std::fs::read(dir.join("raft-log")).unwrap();
    ciborium::from_reader(&bytes[4..]).unwrap()
}

/// The field `name` of `map`.
fn field<'a>(map: &'a mut Cbor, name: &str) -> &'a mut Cbor {
    let fields = map.as_map_mut().unwrap().iter_mut();
    let mut fields = fields.filter(|(key, _)| key.as_text() == Some(name));
    &mut fields.next().unwrap().1
}

/// The last entry the Raft log of `dir` holds: its term, its Leader and its index.
fn last_entry(dir: &Path) -> (u64, Uuid, u64) {
    let mut log = raft_log(dir);
    let (_, entry) = field(&mut log, "entries")
        .as_map_mut()
        .unwrap()
        .last_mut()
        .unwrap();
    let id = field(entry, "log_id");
    let leader = field(id, "leader_id").clone();
    #[derive(serde::Deserialize)]
    struct Leader {
        term: u64,
        node_id: u128,
    }
    let Leader { term, node_id } = leader.deserialized().unwrap();
    let index = field(id, "index").deserialized().unwrap();
    (term, Uuid::from_u128(node_id), index)
}

/// What refuses a recovery on the Node over the second directory, of that recovery and at that
/// version, for Node `node`'s later Catalog, over the first.
fn held_later(
    (node, recovery, version, dir): (&str, u64, u64, &Path),
    (own_recovery, own_version, own_dir): (u64, u64, &Path),
) -> String {
    let last = |dir| {
        let (term, leader, index) = last_entry(dir);
        format!("its last entry of term {term}, Leader {leader}, index {index}")
    };
    format!(
        "Node {node} holds a later Catalog, of recovery {recovery} at version {version}, {}, than \
         this Node's, of recovery {own_recovery} at version {own_version}, {}: recover on",
        last(dir),
        last(own_dir)
    )
}

/// thoth-ng-5eyq.97: two survivors whose last entries are of one term. Of two Leaders of that term,
/// the later entry is that of the one with the higher Node id, however fewer it holds; of one
/// Leader, that at the higher index, no majority holding it included. The recovery is refused on
/// the other, at the dry run, naming both entries, and made on its Node, whose longer log it keeps.
#[test]
fn of_two_last_entries_of_one_term_the_later_leader_s_or_the_longer_log_s_is_recovered_on() {
    // How many entries C and D hold past those both do, D's of the term's other Leader or not.
    let held = |(of_c, of_d): (u64, u64), other: bool| {
        let network = network();
        let dirs: Vec<_> = (0..4).map(|_| tempfile::tempdir().unwrap()).collect();
        let (stores, ids) = cluster(&dirs, &[], &network);
        drop(stores);
        lose(&network, &ids);
        let (term, leader, index) = last_entry(dirs[2].path());
        assert_eq!(last_entry(dirs[3].path()), (term, leader, index));
        let next = *ids[..3].iter().max().unwrap();
        assert!(leader < next, "the last Node to join leads");
        for (dir, leader, count) in [
            (dirs[2].path(), leader, of_c),
            (dirs[3].path(), if other { next } else { leader }, of_d),
        ] {
            let mut log = raft_log(dir);
            let entries = field(&mut log, "entries").as_map_mut().unwrap();
            let mut entry = entries.last().unwrap().1.clone();
            *field(&mut entry, "payload") = Cbor::Text("Blank".into());
            let id = field(&mut entry, "log_id");
            let by = Cbor::serialized(&leader.as_u128()).unwrap();
            *field(field(id, "leader_id"), "node_id") = by;
            let by = field(id, "leader_id").clone();
            for index in index + 1..=index + count {
                *field(field(&mut entry, "log_id"), "index") = index.into();
                entries.push((index.into(), entry.clone()));
            }
            *field(field(&mut log, "vote"), "leader_id") = by;
            let mut body = Vec::new();
            ciborium::into_writer(&log, &mut body).unwrap();
            let bytes = [&crc32c::crc32c(&body).to_le_bytes()[..], &body].concat();
            std::fs::write(dir.join("raft-log"), bytes).unwrap();
        }
        let later = |version| {
            held_later(
                (&ids[3].to_string(), 0, version, dirs[3].path()),
                (0, version, dirs[2].path()),
            )
        };
        let lost = BTreeSet::from([ids[0], ids[1]]);
        let survivors = [dirs[2].path(), dirs[3].path()];
        let stores = restarted(&survivors, |dir| store(unsynced_fs(), dir, &network));
        let [c, d] = &stores[..] else { panic!() };
        let version = c.snapshot().version;
        assert_eq!(d.snapshot().version, version);
        let why = refusal(c.make_only_voter(&lost, false));
        assert!(why.contains(&later(version)), "{why}");
        let made = d.make_only_voter(&lost, true).unwrap();
        assert!(made.made);
        settled(&[c, d], 1);
    };
    std::thread::scope(|s| {
        s.spawn(|| held((20, 1), true));
        s.spawn(|| held((1, 20), false));
    });
}

/// A survivor that never caught up with a recovery, the recovered Node named lost, would draw the
/// Nodes that follow the recovered Catalog back to the Catalog of before: refused at the dry run,
/// naming the Node that holds the later recovery, with nothing stopped or written. Made on that
/// Node, the survivor with the highest held, the other following.
#[test]
fn a_survivor_behind_a_recovery_is_refused_naming_a_node_that_holds_it_and_nothing_is_written() {
    let network = network();
    let dirs: Vec<_> = (0..5).map(|_| tempfile::tempdir().unwrap()).collect();
    let fault = Arc::new(FaultFs::new(unsynced_fs()));
    let mut fs: Vec<Arc<dyn Fs>> = (0..5).map(|_| unsynced_fs()).collect();
    fs[3] = fault.clone();
    let (mut stores, ids) = cluster(&dirs, &fs, &network);
    let (e, d) = (stores.pop().unwrap(), stores.pop().unwrap());
    drop(stores.drain(..2));
    lose(&network, &ids[..2]);
    let c = &stores[0];
    let (c_at, d_at, e_at) = (ids[2].to_string(), ids[3].to_string(), ids[4].to_string());
    // D's recovery is made, its snapshot durable, and D stops at once: C and E promised it, and C
    // is cut off from D before D starts again, so it holds the Catalog of before.
    let point = "snapshot.dir_synced";
    fault.arm_crash_point_at(point, fault.crash_point_hits(point) + 1);
    let lost = BTreeSet::from([ids[0], ids[1]]);
    assert!(d.make_only_voter(&lost, true).is_err());
    drop(d);
    network.partition(&c_at, &d_at);
    let d = store(fault.recover(), dirs[3].path(), &network);
    // E follows D, the only voter, and the Catalog changes on; then D is lost for good too.
    commit(&[&d], "notes");
    d.set_voter_count(1).unwrap();
    let newer = settled(&[&d, &e], 1);
    assert_eq!(names(&newer), ["articles", "notes"]);
    drop(d);
    lose(&network, &[&d_at]);
    let before = c.snapshot();
    assert_eq!(names(&before), ["articles"]);

    // C, A, B and D named lost: refused, naming E, at the dry run and at the confirm. Neither
    // C nor E writes a vote of the next recovery, and E keeps the newer Catalog.
    let lost = BTreeSet::from([ids[0], ids[1], ids[3]]);
    let later = held_later(
        (&e_at, 1, newer.version, dirs[4].path()),
        (0, before.version, dirs[2].path()),
    );
    for confirm in [false, true] {
        let why = refusal(c.make_only_voter(&lost, confirm));
        assert!(why.contains(&later), "{why}");
    }
    let voted = [2, 4].map(|i| vote_recovery(dirs[i].path()));
    assert_eq!(voted, [1, 1]);
    assert_eq!((c.snapshot(), e.snapshot()), (before, Arc::clone(&newer)));

    // E's dry run, D named lost, reports the later recovery C's refusal names.
    let ahead = e.make_only_voter(&BTreeSet::from([ids[3]]), false).unwrap();
    assert_eq!((ahead.held_recovery, ahead.held), (1, newer.version));

    // Made on E, D named lost: C promises it, its group running, and follows it.
    let made = e.make_only_voter(&BTreeSet::from([ids[3]]), true).unwrap();
    assert!(made.made);
    assert_eq!((made.held_recovery, made.held), (1, newer.version));
    commit(&[c, &e], "more");
    let recovered = settled(&[c, &e], 1);
    assert_eq!(names(&recovered), ["articles", "notes", "more"]);
    assert_eq!(voting(&recovered), BTreeSet::from([ids[4]]));
}

/// thoth-ng-5eyq.97: a Leader cut off from every other Node, whose changes no majority took are
/// more than the one the others took since, holds the higher version and not the later Catalog. The
/// two other voters lost for good, its recovery is refused, at the dry run and at the confirm,
/// naming the survivor that holds that change; made on that one, the former Leader follows it, and
/// the change a majority took is kept.
#[test]
fn a_former_leader_ahead_by_changes_no_majority_took_is_refused_naming_a_survivor_of_a_lower_version(
) {
    let network = network();
    let dirs: Vec<_> = (0..4).map(|_| tempfile::tempdir().unwrap()).collect();
    let (mut stores, ids) = cluster(&dirs, &[], &network);
    let start = Instant::now();
    let at = loop {
        let heard = |at: usize| stores.iter().all(|s| s.leader() == Some(ids[at]));
        if let Some(at) = (0..3).find(|at| heard(*at)) {
            break at;
        }
        assert!(start.elapsed() < Duration::from_secs(60), "no Leader");
        std::thread::sleep(Duration::from_millis(10));
    };
    for other in ids.iter().filter(|id| **id != ids[at]) {
        network.partition(&ids[at].to_string(), &other.to_string());
    }
    let leader = stores.remove(at);
    std::thread::scope(|s| {
        for i in 0..10 {
            let (leader, change) = (&leader, change(&format!("cut-off-{i}")));
            s.spawn(move || assert!(leader.commit(change).is_err()));
        }
        commit(&stores.iter().collect::<Vec<_>>(), "notes");
    });
    let survivor = stores.pop().unwrap();
    until_names(&survivor, &["articles", "notes"]);
    let lost: BTreeSet<Uuid> = (ids[..3].iter().copied())
        .filter(|id| *id != ids[at])
        .collect();
    drop(stores);
    lose(&network, &lost.iter().collect::<Vec<_>>());
    network.heal();
    for confirm in [false, true] {
        let why = refusal(leader.make_only_voter(&lost, confirm));
        let later = format!("Node {} holds a later Catalog, of recovery 0", ids[3]);
        assert!(why.contains(&later), "{why}");
    }
    assert!(survivor.make_only_voter(&lost, true).unwrap().made);
    let both = settled(&[&leader, &survivor], 1);
    assert_eq!(names(&both), ["articles", "notes"]);
}

/// Waits until the Catalog of `store` lists the Collections `expected`.
fn until_names(store: &CatalogStore, expected: &[&str]) {
    let start = Instant::now();
    while names(&store.snapshot()) != expected {
        assert!(start.elapsed() < Duration::from_secs(60), "{expected:?}");
        std::thread::sleep(Duration::from_millis(10));
    }
}

#[test]
fn a_lost_voter_that_returns_cannot_recover_the_cluster_back_to_the_catalog_of_before() {
    let network = network();
    let dirs: Vec<_> = (0..5).map(|_| tempfile::tempdir().unwrap()).collect();
    let (mut stores, ids) = cluster(&dirs, &[], &network);
    drop(stores.drain(..2));
    lose(&network, &ids[..2]);
    // D recovers, A and B lost; C, D and E vote, then C and D are lost too: E has no Leader.
    let lost = BTreeSet::from([ids[0], ids[1]]);
    assert!(stores[1].make_only_voter(&lost, true).unwrap().made);
    let recovered = settled(&stores.iter().collect::<Vec<_>>(), 3);
    let e = stores.pop().unwrap();
    drop(stores);
    lose(&network, &ids[2..4]);
    // A returns on its data directory, without a Leader either, and asks E, which refuses it.
    let a = store(unsynced_fs(), dirs[0].path(), &network);
    let why = refusal(a.make_only_voter(&BTreeSet::from([ids[1], ids[2], ids[3]]), true));
    let refused = format!("Node {} refuses: Node {} is not in", ids[4], ids[0]);
    assert!(why.contains(&refused), "{why}");
    assert_eq!(e.snapshot(), recovered);
}

#[test]
fn every_node_not_named_lost_must_promise_and_a_node_named_lost_must_not_run() {
    let network = network();
    let dirs: Vec<_> = (0..5).map(|_| tempfile::tempdir().unwrap()).collect();
    let (mut stores, ids) = cluster(&dirs, &[], &network);
    let e = stores.pop().unwrap();
    drop(stores.drain(..2));
    lose(&network, &ids[..2]);
    let (c, d) = (&stores[0], &stores[1]);
    let lost = BTreeSet::from([ids[0], ids[1]]);
    let e_at = ids[4].to_string();
    // E answers as a Node of an earlier release, which does not read the ask: refused, naming it.
    let earlier: Handler = Arc::new(|_| {
        Box::pin(async {
            let mut answer = Vec::new();
            let unknown = Err::<(), _>("unknown variant `Promise`".to_owned());
            ciborium::into_writer(&unknown, &mut answer).unwrap();
            answer
        })
    });
    let key = Some(blake3::hash(CLUSTER_KEY.as_bytes()));
    network.keyed(key).serve(&e_at, earlier);
    let why = refusal(d.make_only_voter(&lost, true));
    assert!(why.contains(&format!("Node {e_at} refuses")), "{why}");
    // E stops: refused, naming it, until it is named lost.
    drop(e);
    lose(&network, &ids[4..]);
    for confirm in [false, true] {
        let why = refusal(d.make_only_voter(&lost, confirm));
        assert!(
            why.contains(&format!("Node {e_at} does not answer")),
            "{why}"
        );
    }
    // C, named lost, answers: it runs.
    let why = refusal(d.make_only_voter(&BTreeSet::from([ids[0], ids[1], ids[2]]), true));
    let c_at = ids[2].to_string();
    assert!(
        why.contains(&format!("Node {c_at} is named lost and runs (it answers)")),
        "{why}"
    );
    // E named lost too: made, C following.
    let lost = BTreeSet::from([ids[0], ids[1], ids[4]]);
    assert!(d.make_only_voter(&lost, true).unwrap().made);
    let recovered = settled(&[c, d], 1);
    assert_eq!(voting(&recovered), BTreeSet::from([ids[3]]));
    assert_eq!(recovered.nodes.len(), 2);
}

/// A Node named lost that is reached runs, however late its answer: it refuses the recovery, so a
/// live Node that is slow, as one whose durable vote takes past the wait under load, is never
/// left out of it. One no connection reaches is lost, as the operator says.
#[test]
fn a_node_named_lost_that_is_reached_and_answers_past_the_wait_refuses_the_recovery() {
    let network = network();
    let dirs: Vec<_> = (0..4).map(|_| tempfile::tempdir().unwrap()).collect();
    let (mut stores, ids) = cluster(&dirs, &[], &network);
    let d = stores.pop().unwrap();
    drop(stores.drain(..2));
    lose(&network, &ids[..2]);
    let (c_at, lost) = (ids[2].to_string(), BTreeSet::from([ids[0], ids[1], ids[2]]));
    // C answers a second late, past the wait: 200 ms here in place of 10 s.
    network.wrap(&c_at, |handler| {
        Arc::new(move |request| {
            let handler = Arc::clone(&handler);
            Box::pin(async move {
                tokio::time::sleep(Duration::from_secs(1)).await;
                handler(request).await
            })
        })
    });
    network.set_wait(Some(Duration::from_millis(200)));
    for confirm in [false, true] {
        let why = refusal(d.make_only_voter(&lost, confirm));
        let runs = format!("Node {c_at} is named lost and runs (Node `{c_at}` was reached");
        assert!(why.contains(&runs), "{why}");
    }
    network.set_wait(Some(ANSWER_WAIT));
    // C stopped: no connection reaches it, and the recovery is made.
    drop(stores);
    lose(&network, &[&c_at]);
    assert!(d.make_only_voter(&lost, true).unwrap().made);
    assert_eq!(voting(&d.snapshot()), BTreeSet::from([ids[3]]));
}

/// What the recovery does not guard: two survivors cut off from each other, each named lost by
/// the other's call, two statements of the operator that contradict each other and that neither
/// Node can check, as neither reaches the other. Both are made, of one recovery count; when they
/// meet, neither Catalog is drawn into the other: each holds the other out of its membership,
/// sends it nothing and refuses its join.
#[test]
fn two_survivors_cut_off_each_naming_the_other_lost_are_both_made_and_refuse_each_other() {
    let network = network();
    let dirs: Vec<_> = (0..4).map(|_| tempfile::tempdir().unwrap()).collect();
    let (mut stores, ids) = cluster(&dirs, &[], &network);
    drop(stores.drain(..2));
    lose(&network, &ids[..2]);
    let (c, d) = (&stores[0], &stores[1]);
    let (c_at, d_at) = (ids[2].to_string(), ids[3].to_string());
    network.partition(&c_at, &d_at);
    let made = |s: &CatalogStore, lost: [Uuid; 3]| {
        assert!(s.make_only_voter(&lost.into(), true).unwrap().made);
    };
    made(d, [ids[0], ids[1], ids[2]]);
    made(c, [ids[0], ids[1], ids[3]]);
    network.heal();
    commit(&[c], "on-c");
    commit(&[d], "on-d");
    for (s, other) in [(c, &d_at), (d, &c_at)] {
        let joined = s.join(other).unwrap_err();
        assert!(joined.to_string().contains("was removed"), "{joined}");
    }
    // Several heartbeats after they meet, each holds its own Catalog.
    std::thread::sleep(Duration::from_secs(2));
    let (on_c, on_d) = (c.snapshot(), d.snapshot());
    assert_eq!(names(&on_c), ["articles", "on-c"]);
    assert_eq!(names(&on_d), ["articles", "on-d"]);
    assert_eq!(voting(&on_c), BTreeSet::from([ids[2]]));
    assert_eq!(voting(&on_d), BTreeSet::from([ids[3]]));
    assert!(on_c.removed.contains(&ids[3]) && on_d.removed.contains(&ids[2]));
}

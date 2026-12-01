//! Voters lost for good (clustering design section 13): when the voters left are no majority, the
//! recovery call makes one surviving Node the only voter. Nodes in one process, on one in-memory
//! network, each over its own data directory. A Node lost for good is one whose Server stops; a
//! lost Node that returns is one restarted on its data directory.
mod common;

use axum::http::StatusCode;
use axum::Router;
use common::*;
use serde_json::{json, Value};
use std::collections::{BTreeMap, BTreeSet};
use std::path::Path;
use std::sync::{Arc, OnceLock};
use std::time::{Duration, Instant};
use thoth_engine::fs::{FaultFs, Fs, RealFs};
use thoth_engine::telemetry::Telemetry;
use thoth_server::admin;
use thoth_server::catalog::{
    shard_ranges, Catalog, CatalogStore, Change, Cluster, Collection, CollectionState,
};
use thoth_server::coordinator::Coordinator;
use thoth_server::transport::{Faults, InMemoryNetwork};
use uuid::Uuid;

const CLUSTER_KEY: &str = "cluster-key-for-tests";

fn network() -> Arc<InMemoryNetwork> {
    InMemoryNetwork::new(0, Faults::default())
}

/// Waits until every one of `catalogs` reads the same Catalog with `voters` voters, and returns
/// it.
fn same(catalogs: &[&dyn Fn() -> Arc<Catalog>], voters: usize) -> Arc<Catalog> {
    let start = Instant::now();
    loop {
        let read: Vec<Arc<Catalog>> = catalogs.iter().map(|c| c()).collect();
        if read.iter().all(|c| *c == read[0]) && voting(&read[0]).len() == voters {
            return Arc::clone(&read[0]);
        }
        assert!(start.elapsed() < Duration::from_secs(10), "{read:#?}");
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
    rt.block_on(async {
        // Each survivor reports the version it holds and the Catalog the call would make,
        // changing nothing.
        for (n, me) in [(&c, &ids[2]), (&d, &ids[3])] {
            let (status, body) = recover(n, Some(MANAGEMENT_KEY), &lost, false).await;
            assert_eq!(status, StatusCode::OK, "{body}");
            assert_eq!(body["recovered"], false, "{body}");
            assert_eq!(body["held"], before.version, "{body}");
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
        // C recovers: the only voter, A and B gone.
        let (status, body) = recover(&c, Some(MANAGEMENT_KEY), &lost, true).await;
        assert_eq!(status, StatusCode::OK, "{body}");
        assert_eq!(body["recovered"], true, "{body}");
        assert_eq!(body["held"], before.version, "{body}");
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

    // A, the Leader, is lost for good with C: B, left alone, recovers. Taking C out finishes the
    // drop, and the name is free again.
    stop(a);
    rt.block_on(async {
        let lost = [&*ids[0], &*ids[2]];
        let (status, body) = recover(&b, Some(MANAGEMENT_KEY), &lost, true).await;
        assert_eq!(status, StatusCode::OK, "{body}");
        assert_eq!(create(&b, "articles").await, StatusCode::CREATED);
    });
    let catalog = b.coordinator.catalog();
    assert_eq!(names(&catalog), ["articles"]);
    assert_eq!(catalog.collections[0].state, CollectionState::Active);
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
fn recovered_from_a_non_voter_the_survivors_follow_it_are_seated_and_refuse_the_lost_voters() {
    let network = network();
    let dirs: Vec<_> = (0..5).map(|_| tempfile::tempdir().unwrap()).collect();
    let (mut stores, ids) = cluster(&dirs, &[], &network);
    let before = stores[0].snapshot();
    // A and B, two voters of three, are lost for good.
    let lost = BTreeSet::from([ids[0], ids[1]]);
    drop(stores.drain(..2));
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

/// Recovers D, a non-voter, once A and B are lost, cut at the crash point `point` of D's
/// writes; restarts D on what the cut left, and makes the call again unless it was made.
fn cut_then_recover(point: &str) {
    let network = network();
    let dirs: Vec<_> = (0..4).map(|_| tempfile::tempdir().unwrap()).collect();
    let fault = Arc::new(FaultFs::new(unsynced_fs()));
    let fs = [
        unsynced_fs(),
        unsynced_fs(),
        unsynced_fs(),
        fault.clone() as Arc<dyn Fs>,
    ];
    let (mut stores, ids) = cluster(&dirs, &fs, &network);
    let before = stores[0].snapshot();
    let lost = BTreeSet::from([ids[0], ids[1]]);
    let d = stores.pop().unwrap();
    drop(stores.drain(..2));
    let c = &stores[0];
    fault.arm_crash_point_at(point, fault.crash_point_hits(point) + 1);
    assert!(d.make_only_voter(&lost, true).is_err(), "{point}");
    assert!(fault.crashed(), "{point}");
    drop(d);
    // Without a Leader, the start waits for one, then opens on what D applied.
    let d = store(fault.recover(), dirs[3].path(), &network);
    // Made once the snapshot is durable, and not before.
    let made = voting(&d.snapshot()) == BTreeSet::from([ids[3]]);
    assert_eq!(made, point == "snapshot.dir_synced", "{point}");
    if !made {
        let report = d.make_only_voter(&lost, false).unwrap();
        assert_eq!(report.held, before.version, "{point}");
        d.make_only_voter(&lost, true)
            .unwrap_or_else(|e| panic!("{point}: again: {e}"));
    }
    let recovered = settled(&[c, &d], 1);
    assert_eq!(voting(&recovered), BTreeSet::from([ids[3]]), "{point}");
    assert_eq!(recovered.version, before.version + 1, "{point}");
    commit(&[&d], "notes");
    assert_eq!(
        names(&settled(&[c, &d], 1)),
        ["articles", "notes"],
        "{point}"
    );
}

#[test]
fn a_cut_at_each_write_of_a_recovery_leaves_it_made_or_not_and_the_call_again_makes_it() {
    let points = ["catalog", "snapshot"]
        .map(|file| ["synced", "renamed", "dir_synced"].map(|step| format!("{file}.{step}")));
    // Each cut on a network and directories of its own, all at once: most wait for a Leader.
    std::thread::scope(|s| {
        for point in points.iter().flatten() {
            s.spawn(move || cut_then_recover(point));
        }
    });
}

//! A Node joins a cluster (clustering design section 13): Nodes in one process, on one
//! in-memory network, each over its own data directory. The join call is made on the admin port
//! of the Node that joins, and names the cluster address of any Node of the cluster.
mod common;

use axum::http::StatusCode;
use axum::Router;
use ciborium::Value as CborValue;
use common::*;
use serde_json::{json, Value};
use std::collections::{BTreeMap, BTreeSet};
use std::path::Path;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, OnceLock};
use std::time::{Duration, Instant};
use thoth_engine::fs::{FaultFs, Fs, OpKind, RealFs};
use thoth_engine::telemetry::Telemetry;
use thoth_server::admin;
use thoth_server::catalog::{
    shard_ranges, Catalog, CatalogError, CatalogStore, Change, Cluster, Collection,
    CollectionState, Level, NodeAddr, RELEASE,
};
use thoth_server::config::{Config, RaiseClusterLevel};
use thoth_server::coordinator::{Coordinator, Stop};
use thoth_server::raft::{ask, Join, JoinAnswer, FAR_BEHIND};
use thoth_server::transport::{Faults, Handler, InMemoryNetwork};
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
    node_with(config(dir), network, key)
}

/// [`node`], over `config`'s data directory and with `config`.
fn node_with(mut config: Config, network: &Arc<InMemoryNetwork>, key: Option<&str>) -> Node {
    if let Some(key) = key {
        config.server.cluster_key_file = config.server.data_dir.join("cluster.key");
        std::fs::write(&config.server.cluster_key_file, key).unwrap();
    }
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

/// How many of the Nodes `listing` shows vote.
fn voting(listing: &Value) -> usize {
    let nodes = listing["nodes"].as_array().unwrap();
    nodes.iter().filter(|n| n["voter"] == true).count()
}

/// Waits until every one of `nodes` lists the same Nodes, `voters` of them voting, and returns
/// the listing.
async fn seated(nodes: &[&Node], voters: usize) -> Value {
    let start = Instant::now();
    loop {
        let mut listings = Vec::new();
        for n in nodes {
            listings.push(self::nodes(n).await);
        }
        if listings.iter().all(|l| *l == listings[0]) && voting(&listings[0]) == voters {
            return listings.swap_remove(0);
        }
        assert!(start.elapsed() < Duration::from_secs(10), "{listings:#?}");
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
}

#[test]
fn a_cluster_of_one_to_five_nodes_has_one_one_three_three_and_three_voters() {
    let network = network();
    let dirs: Vec<_> = (0..5).map(|_| tempfile::tempdir().unwrap()).collect();
    let all: Vec<Node> = (dirs.iter())
        .map(|dir| node(dir.path(), &network, Some(CLUSTER_KEY)))
        .collect();
    runtime().block_on(async {
        // Each Node joins through the one that joined before it. Each join is one version, and
        // so is the third's promotion of two Nodes.
        let (mut address, mut ids) = (String::new(), Vec::new());
        let steps = [(1, 0), (1, 1), (3, 3), (3, 4), (3, 5)];
        for (n, (voters, version)) in steps.into_iter().enumerate() {
            let (id, next) = alone(&all[n]).await;
            if n > 0 {
                let (status, body) = join(&all[n], Some(MANAGEMENT_KEY), &address).await;
                assert_eq!(status, StatusCode::OK, "{body}");
            }
            ids.push(id);
            address = next;
            let members: Vec<&Node> = all[..=n].iter().collect();
            let listing = seated(&members, voters).await;
            assert_eq!(listing["voter_count"], 3, "{listing}");
            assert_eq!(listing["version"], version, "{listing}");
            // The first Nodes to join vote; the others hold the same Catalog without a vote.
            for node in listing["nodes"].as_array().unwrap() {
                let joined = ids.iter().position(|id| node["id"] == **id).unwrap();
                assert_eq!(node["voter"], joined < voters, "{listing}");
            }
            let catalogs: Vec<_> = members.iter().map(|m| m.coordinator.catalog()).collect();
            assert!(catalogs.iter().all(|c| *c == catalogs[0]));
        }
    });
}

/// Waits until every one of `nodes` lists the same Nodes, the Leader counting down exactly
/// those of `down`, and returns the listing.
async fn counted_down(nodes: &[&Node], down: &[&str]) -> Value {
    let start = Instant::now();
    let mut down = down.to_vec();
    down.sort_unstable();
    loop {
        let mut listings = Vec::new();
        for n in nodes {
            listings.push(self::nodes(n).await);
        }
        let listed = listings[0]["nodes"].as_array().unwrap().iter();
        let counted: Vec<&str> = (listed.filter(|n| n["down"] == true))
            .map(|n| n["id"].as_str().unwrap())
            .collect();
        if listings.iter().all(|l| *l == listings[0]) && counted == down {
            return listings.swap_remove(0);
        }
        assert!(start.elapsed() < Duration::from_secs(15), "{listings:#?}");
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

/// `thoth_cluster_voters_down`, as `node`'s `/metrics` renders it.
async fn voters_down(node: &Node) -> f64 {
    use tower::ServiceExt;
    let request = axum::http::Request::get("/metrics").body(axum::body::Body::empty());
    let response = node.admin.clone().oneshot(request.unwrap()).await.unwrap();
    let body = axum::body::to_bytes(response.into_body(), usize::MAX).await;
    let text = String::from_utf8(body.unwrap().to_vec()).unwrap();
    let sample = text
        .lines()
        .find_map(|l| l.strip_prefix("thoth_cluster_voters_down "));
    sample.unwrap_or_else(|| panic!("{text}")).parse().unwrap()
}

/// Asks `node`, with `key`, to take the vote from the Node `id`, giving its seat to `successor`.
async fn unseat(
    node: &Node,
    key: Option<&str>,
    id: &str,
    successor: Option<&str>,
) -> (StatusCode, Value) {
    let path = format!("/cluster/nodes/{id}/unseat");
    let body = successor.map_or(String::new(), |s| json!({ "successor": s }).to_string());
    call_as(&node.admin, key, "POST", &path, &[], &body).await
}

/// The ids of the Nodes `listing` shows voting, in order.
fn voter_ids(listing: &Value) -> Vec<String> {
    let nodes = listing["nodes"].as_array().unwrap().iter();
    let voters = nodes.filter(|n| n["voter"] == true);
    let mut ids: Vec<String> = voters.map(|n| n["id"].as_str().unwrap().into()).collect();
    ids.sort_unstable();
    ids
}

/// `ids`, in order.
fn sorted<const N: usize>(mut ids: [&str; N]) -> [&str; N] {
    ids.sort_unstable();
    ids
}

#[test]
fn a_voter_that_stops_keeps_its_seat_until_an_operator_gives_it_to_a_node_that_is_up() {
    let network = network();
    let dirs: Vec<_> = (0..6).map(|_| tempfile::tempdir().unwrap()).collect();
    let mut all: Vec<Option<Node>> = (dirs.iter())
        .map(|dir| Some(node(dir.path(), &network, Some(CLUSTER_KEY))))
        .collect();
    let rt = runtime();
    // Six Nodes join through the first: A, B and C vote, D, E and F do not.
    let ids: Vec<String> = rt.block_on(async {
        let (mut ids, mut address) = (Vec::new(), String::new());
        for n in all.iter().flatten() {
            let (id, me) = alone(n).await;
            if ids.is_empty() {
                address = me;
            } else {
                let (status, body) = join(n, Some(MANAGEMENT_KEY), &address).await;
                assert_eq!(status, StatusCode::OK, "{body}");
            }
            ids.push(id);
        }
        let listing = seated(&all.iter().flatten().collect::<Vec<_>>(), 3).await;
        assert_eq!(voter_ids(&listing), sorted([&*ids[0], &ids[1], &ids[2]]));
        ids
    });
    let [a, b, c, d, e, f] = [0, 1, 2, 3, 4, 5].map(|i| ids[i].as_str());
    // C, a voter, and F stop.
    all[2] = None;
    all[5] = None;
    let up: Vec<&Node> = all.iter().flatten().collect();
    rt.block_on(async {
        // The Leader, asked through any Node, counts them down once it has had no answer from
        // them for a while; C keeps its seat all along, and no Node is seated in its place.
        let listing = counted_down(&up, &[c, f]).await;
        assert_eq!(voter_ids(&listing), sorted([a, b, c]));
        // The Leader's metric counts the voter down; every other Node's is 0.
        let mut counted = Vec::new();
        for n in &up {
            counted.push(voters_down(n).await);
        }
        let leader = counted
            .iter()
            .position(|v| *v == 1.0)
            .expect("the Leader counts C");
        counted.sort_by(f64::total_cmp);
        assert_eq!(counted, [0.0, 0.0, 0.0, 1.0]);
        let leader_id = ids[[0, 1, 3, 4][leader]].clone();

        // Through B: the call needs a management key, and names a Node of the cluster.
        let [_, b_node, d_node, _] = [up[0], up[1], up[2], up[3]];
        assert_eq!(
            unseat(b_node, None, c, None).await.0,
            StatusCode::UNAUTHORIZED
        );
        let (status, body) = unseat(b_node, Some(DOCUMENT_KEY), c, None).await;
        assert_eq!(status, StatusCode::FORBIDDEN, "{body}");
        let nowhere = Uuid::now_v7().to_string();
        let (status, body) = unseat(b_node, Some(MANAGEMENT_KEY), &nowhere, None).await;
        assert_eq!(status, StatusCode::NOT_FOUND, "{body}");
        // A successor that is down or votes, or the Leader losing its seat, is refused.
        for (node, successor, why) in [
            (c, Some(f), "is down"),
            (c, Some(a), "votes already"),
            (c, Some(nowhere.as_str()), "not in the cluster"),
            (leader_id.as_str(), None, "keeps its seat"),
        ] {
            let (status, body) = unseat(b_node, Some(MANAGEMENT_KEY), node, successor).await;
            assert_eq!(status, StatusCode::CONFLICT, "{body}");
            assert_eq!(body["error"]["code"], "seat_refused", "{body}");
            let message = body["error"]["message"].as_str().unwrap();
            assert!(message.contains(why), "{message}");
        }
        assert_eq!(voter_ids(&nodes(b_node).await), sorted([a, b, c]));

        // Without a successor named, the seat goes to the Node that is up with the most recent
        // Catalog, the lowest id breaking ties: D or E, both caught up. Two versions: the
        // successor seated, then C's vote taken. C stays a Node, down.
        let before = b_node.coordinator.catalog().version;
        let (status, listing) = unseat(b_node, Some(MANAGEMENT_KEY), c, None).await;
        assert_eq!(status, StatusCode::OK, "{listing}");
        let first = d.min(e);
        let voters = sorted([a, b, first]);
        assert_eq!(voter_ids(&listing), voters, "{listing}");
        assert_eq!(listing["version"], before + 2, "{listing}");
        let listing = counted_down(&up, &[c, f]).await;
        assert_eq!(voter_ids(&listing), voters, "{listing}");
        // Again: C no longer votes, and nothing changes.
        let (status, again) = unseat(d_node, Some(MANAGEMENT_KEY), c, None).await;
        assert_eq!((status, &again), (StatusCode::OK, &listing));

        // Named, the other of D and E takes the seat of the voter of A and B that does not lead.
        let (other, leaving) = (d.max(e), if leader_id == a { b } else { a });
        let (status, listing) = unseat(d_node, Some(MANAGEMENT_KEY), leaving, Some(other)).await;
        assert_eq!(status, StatusCode::OK, "{listing}");
        let voters = sorted([leader_id.as_str(), first, other]);
        assert_eq!(voter_ids(&counted_down(&up, &[c, f]).await), voters);
    });
}

/// `listing` without whether the Leader counts each Node down: what the Catalog records. The
/// Leader is asked at each listing, which shows `null` when it does not answer within a second,
/// as a loaded Leader may not just after the seats change (thoth-ng-yyyx.139).
fn recorded(listing: &Value) -> Value {
    let mut recorded = listing.clone();
    for node in recorded["nodes"].as_array_mut().unwrap() {
        node.as_object_mut().unwrap().remove("down");
    }
    recorded
}

/// Asks `node`, with `key`, to set the voter count, `body` being the call's body.
async fn voter_count(node: &Node, key: Option<&str>, body: &str) -> (StatusCode, Value) {
    call_as(&node.admin, key, "PUT", "/cluster/voter-count", &[], body).await
}

#[test]
fn the_voter_count_takes_a_management_key_and_is_one_three_or_five() {
    let network = network();
    let dirs: Vec<_> = (0..3).map(|_| tempfile::tempdir().unwrap()).collect();
    let [a, b, c] = [0, 1, 2].map(|i| node(dirs[i].path(), &network, Some(CLUSTER_KEY)));
    runtime().block_on(async {
        let (a_id, a_address) = alone(&a).await;
        for n in [&b, &c] {
            let (status, body) = join(n, Some(MANAGEMENT_KEY), &a_address).await;
            assert_eq!(status, StatusCode::OK, "{body}");
        }
        let listing = seated(&[&a, &b, &c], 3).await;
        let set = |count: usize| json!({ "voter_count": count }).to_string();

        // The call needs a management key, and takes 1, 3 or 5 alone; nothing changes otherwise.
        assert_eq!(
            voter_count(&b, None, &set(1)).await.0,
            StatusCode::UNAUTHORIZED
        );
        let (status, body) = voter_count(&b, Some(DOCUMENT_KEY), &set(1)).await;
        assert_eq!(status, StatusCode::FORBIDDEN, "{body}");
        let wrong = [0, 2, 4, 6, 7].map(set);
        let other = [
            r#"{"voter_count":"three"}"#,
            "{}",
            r#"{"voter_count":3,"x":1}"#,
        ];
        for body in wrong.iter().map(String::as_str).chain(other) {
            let (status, answer) = voter_count(&b, Some(MANAGEMENT_KEY), body).await;
            assert_eq!(status, StatusCode::BAD_REQUEST, "{body}: {answer}");
            assert_eq!(answer["error"]["code"], "invalid_request", "{answer}");
        }
        assert_eq!(recorded(&nodes(&b).await), recorded(&listing));

        // Through a Node that does not lead, 1: the Leader, A, keeps its seat. Two versions:
        // the count, then the seats.
        let version = listing["version"].as_u64().unwrap();
        let (status, set_one) = voter_count(&b, Some(MANAGEMENT_KEY), &set(1)).await;
        assert_eq!(status, StatusCode::OK, "{set_one}");
        assert_eq!(set_one["voter_count"], 1, "{set_one}");
        assert_eq!(voter_ids(&set_one), [a_id], "{set_one}");
        assert_eq!(set_one["version"], version + 2, "{set_one}");
        assert_eq!(
            recorded(&seated(&[&a, &b, &c], 1).await),
            recorded(&set_one)
        );
        // 5, of three Nodes: the three vote, the largest odd number they allow.
        let (status, set_five) = voter_count(&c, Some(MANAGEMENT_KEY), &set(5)).await;
        assert_eq!(status, StatusCode::OK, "{set_five}");
        assert_eq!(
            (voting(&set_five), &set_five["voter_count"]),
            (3, &json!(5))
        );
        assert_eq!(set_five["version"], version + 4, "{set_five}");
        // The count it is already changes nothing.
        let (status, again) = voter_count(&a, Some(MANAGEMENT_KEY), &set(5)).await;
        assert_eq!(
            (status, recorded(&again)),
            (StatusCode::OK, recorded(&set_five))
        );
    });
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
        let (_, a_address) = alone(&a).await;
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

        // Listed alike on every Node, each Node with its id, addresses and state; of three
        // Nodes, three vote. The create, each join and the promotion are one version each.
        let listing = seated(&[&a, &b, &c], 3).await;
        assert_eq!(listing["version"], 4);
        assert_eq!(c.coordinator.catalog().collections.len(), 1);
        for n in listing["nodes"].as_array().unwrap() {
            let id = n["id"].as_str().unwrap();
            assert_eq!(
                n["cluster"], id,
                "{n}: reached at its id on the in-memory network"
            );
            assert_eq!(n["api"], "127.0.0.1:0", "{n}");
            assert_eq!(n["state"], "active", "{n}");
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
    // B stops; the cluster's Catalog changes meanwhile, by an alter of a Collection placed on A
    // (a create would place its Shard on B: tests/placement.rs).
    drop(b);
    rt.block_on(async {
        let note = json!({ "put_fields": { "note": {} } }).to_string();
        let path = format!("{COLLECTIONS}/articles");
        assert_eq!(call(&a.api, "PATCH", &path, &note).await.0, StatusCode::OK);
    });
    // B restarts on its data directory: the same Node, which catches up by itself and still
    // holds no Replica.
    let b = node(dirs[1].path(), &network, Some(CLUSTER_KEY));
    let catalog = same(&[&|| a.coordinator.catalog(), &|| b.coordinator.catalog()]);
    assert_eq!((catalog.version, catalog.collections.len()), (3, 1));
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

/// The `api` that `listing` gives the Node `id`.
fn api_of<'a>(listing: &'a Value, id: &str) -> &'a Value {
    let nodes = listing["nodes"].as_array().unwrap();
    &nodes.iter().find(|n| n["id"] == id).unwrap()["api"]
}

#[test]
fn a_node_is_listed_at_the_api_address_it_sets_and_restarted_with_another_at_that_one() {
    let network = network();
    let dirs = [0, 1].map(|_| tempfile::tempdir().unwrap());
    let a = node(dirs[0].path(), &network, Some(CLUSTER_KEY));
    let b_at = |api_address: &str| {
        let mut config = config(dirs[1].path());
        config.server.api_address = api_address.into();
        node_with(config, &network, Some(CLUSTER_KEY))
    };
    let b = b_at("thoth-1.thoth-headless:8080");
    let rt = runtime();
    let (a_id, b_id, version) = rt.block_on(async {
        let (a_id, a_address) = alone(&a).await;
        let (b_id, _) = alone(&b).await;
        let (status, body) = join(&b, Some(MANAGEMENT_KEY), &a_address).await;
        assert_eq!(status, StatusCode::OK, "{body}");
        // Listed alike on both: B at the address it sets, A, which sets none, at its api_bind.
        let listing = seated(&[&a, &b], 1).await;
        assert_eq!(api_of(&listing, &b_id), "thoth-1.thoth-headless:8080");
        assert_eq!(api_of(&listing, &a_id), "127.0.0.1:0");
        (a_id, b_id, listing["version"].as_u64().unwrap())
    });
    // B, which does not lead, restarts with another: its start has the Leader record it, one
    // Catalog change, as a new cluster address is.
    drop(b);
    let b = b_at("thoth-1.elsewhere:8080");
    rt.block_on(async {
        let listing = seated(&[&a, &b], 1).await;
        assert_eq!(listing["version"], version + 1, "{listing}");
        assert_eq!(api_of(&listing, &b_id), "thoth-1.elsewhere:8080");
        assert_eq!(api_of(&listing, &a_id), "127.0.0.1:0");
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
        network: network.keyed(key),
        key,
        offers: Arc::default(),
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

/// How many of `catalog`'s Nodes vote.
fn voters_of(catalog: &Catalog) -> usize {
    catalog.nodes.values().filter(|n| n.voter).count()
}

/// Waits until `stores` hold the same Catalog, `voters` of its Nodes voting, and returns it.
fn settled(stores: &[&CatalogStore], voters: usize) -> Arc<Catalog> {
    once(stores, |catalog| voters_of(catalog) == voters)
}

/// Waits until `stores` hold the same Catalog and `holds` is true of it, and returns it.
fn once(stores: &[&CatalogStore], holds: impl Fn(&Catalog) -> bool) -> Arc<Catalog> {
    let start = Instant::now();
    loop {
        let read: Vec<Arc<Catalog>> = stores.iter().map(|s| s.snapshot()).collect();
        if read.iter().all(|c| *c == read[0]) && holds(&read[0]) {
            return Arc::clone(&read[0]);
        }
        assert!(start.elapsed() < Duration::from_secs(20), "{read:#?}");
        std::thread::sleep(Duration::from_millis(10));
    }
}

/// The change that creates a Collection `name`.
fn create(name: &str) -> Change {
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

/// Commits `change` through the first of the Nodes up in `stores` that takes it, trying for
/// `wait`: that Node's index, or `None` if none did. A Node that is not the Leader passes it to
/// the Leader, and fails while there is none.
fn commit(stores: &[Option<CatalogStore>], change: &Change, wait: Duration) -> Option<usize> {
    let start = Instant::now();
    while start.elapsed() < wait {
        for (i, store) in stores.iter().enumerate() {
            if store
                .as_ref()
                .is_some_and(|s| s.commit(change.clone()).is_ok())
            {
                return Some(i);
            }
        }
        std::thread::sleep(Duration::from_millis(10));
    }
    None
}

#[test]
fn a_node_restarted_at_another_address_is_recorded_there_never_at_another_node_s() {
    let network = network();
    let dirs = [0, 1].map(|_| tempfile::tempdir().unwrap());
    let a = store(Arc::new(RealFs), dirs[0].path(), &network);
    let b = store(Arc::new(RealFs), dirs[1].path(), &network);
    let (a_address, b_id) = (address(&a), address(&b).parse::<Uuid>().unwrap());
    b.join(&a_address).unwrap();
    let before = agree(&a, &b);
    // Asked to record B at A's address, the Leader refuses, and nothing changes.
    let key = Some(blake3::hash(CLUSTER_KEY.as_bytes()));
    let at = |cluster: &str| NodeAddr {
        api: None,
        api_address: None,
        cluster: Some(cluster.into()),
        release: None,
    };
    let join = Join {
        id: b_id.as_u128(),
        addr: at(&a_address),
        add: true,
        forwarded: false,
    };
    let transport = network.keyed(key).transport("a test");
    let answer = runtime().block_on(ask(&*transport, &a_address, &join));
    let refused =
        matches!(&answer, JoinAnswer::Refused(why) if why.contains("holds that cluster address"));
    assert!(refused, "{answer:?}");
    assert_eq!(a.snapshot(), before);
    // B, which does not lead, restarts at another address: its start has the Leader record it
    // there, one Catalog change, and catches up.
    drop(b);
    let cluster = Cluster {
        network: network.keyed(key),
        key,
        offers: Arc::default(),
    };
    let b = CatalogStore::open(Arc::new(RealFs), dirs[1].path(), at("b-moved"), cluster).unwrap();
    let catalog = agree(&a, &b);
    assert_eq!(catalog.version, before.version + 1);
    assert_eq!(catalog.nodes[&b_id].addr, at("b-moved"));
    // The Leader reaches it there.
    a.commit(create("notes")).unwrap();
    assert_eq!(agree(&a, &b).collections.len(), 1);
}

#[test]
fn a_new_node_at_the_cluster_address_of_a_listed_node_is_refused_until_that_node_is_removed() {
    let network = network();
    let dirs = [0, 1, 2].map(|_| tempfile::tempdir().unwrap());
    let a = store(Arc::new(RealFs), dirs[0].path(), &network);
    let b = store(Arc::new(RealFs), dirs[1].path(), &network);
    let (a_address, b_address) = (address(&a), address(&b));
    let b_id: Uuid = b_address.parse().unwrap();
    b.join(&a_address).unwrap();
    let before = agree(&a, &b);
    let key = Some(blake3::hash(CLUSTER_KEY.as_bytes()));
    let at_b = NodeAddr {
        api: None,
        api_address: None,
        cluster: Some(b_address.clone()),
        release: None,
    };
    let join = |id: Uuid, add| Join {
        id: id.as_u128(),
        addr: at_b.clone(),
        add,
        forwarded: false,
    };
    let transport = network.keyed(key).transport("a test");
    let ask = |join: &Join| runtime().block_on(ask(&*transport, &a_address, join));
    // B asking to be added at its own address is a member already; another Node asking to be
    // added there is refused.
    assert_eq!(ask(&join(b_id, true)), JoinAnswer::Member);
    let answer = ask(&join(Uuid::now_v7(), true));
    let held = |why: &str| why.contains(&format!("Node {b_id} holds that cluster address"));
    assert!(
        matches!(&answer, JoinAnswer::Refused(why) if held(why)),
        "{answer:?}"
    );
    // B's volume is lost: a Server on an empty one at B's address, as at B's stable name, is a
    // new Node. It refuses B's Raft messages, which the Leader still sends there, and starts a
    // cluster of one; its join is refused while B is listed, from its first ask, which asks only
    // whether it would be added, so it drops nothing. Nothing changes.
    drop(b);
    let cluster = Cluster {
        network: network.keyed(key),
        key,
        offers: Arc::default(),
    };
    let c = CatalogStore::open(Arc::new(RealFs), dirs[2].path(), at_b.clone(), cluster).unwrap();
    let alone = c.snapshot();
    let c_id = *alone.nodes.keys().next().unwrap();
    std::thread::sleep(Duration::from_millis(300));
    let refused = c.join(&a_address);
    assert!(
        matches!(&refused, Err(CatalogError::JoinRefused(why)) if held(why)),
        "{refused:?}"
    );
    // Its Raft group runs, and leads it: a change that changes nothing commits.
    assert_eq!(c.commit(Change::VoterCount(3)).unwrap(), alone.version);
    assert_eq!((a.snapshot(), c.snapshot()), (before, alone));
    // B drained and removed, the new Node joins at that address.
    let drain = Change::Drain {
        node: b_id,
        draining: true,
    };
    a.commit(drain).unwrap();
    a.remove(b_id, false).unwrap();
    c.join(&a_address).unwrap();
    let catalog = agree(&a, &c);
    assert!(!catalog.nodes.contains_key(&b_id));
    assert_eq!(catalog.nodes[&c_id].addr, at_b);
}

#[test]
fn with_three_voters_the_catalog_changes_after_one_voter_stops_and_not_after_two() {
    let network = network();
    let dirs: Vec<_> = (0..4).map(|_| tempfile::tempdir().unwrap()).collect();
    let mut stores: Vec<Option<CatalogStore>> = (dirs.iter())
        .map(|dir| Some(store(unsynced_fs(), dir.path(), &network)))
        .collect();
    let ids: Vec<Uuid> = (stores.iter().flatten())
        .map(|s| *s.snapshot().nodes.keys().next().unwrap())
        .collect();
    let to = address(stores[0].as_ref().unwrap());
    for store in stores[1..].iter().flatten() {
        store.join(&to).unwrap();
    }
    let up = |stores: &[Option<CatalogStore>]| -> Vec<Arc<Catalog>> {
        stores.iter().flatten().map(|s| s.snapshot()).collect()
    };
    // A, B and C vote; D, the fourth, holds the same Catalog without a vote.
    let catalog = settled(&stores.iter().flatten().collect::<Vec<_>>(), 3);
    for (i, id) in ids.iter().enumerate() {
        assert_eq!(catalog.nodes[id].voter, i < 3, "{catalog:#?}");
    }

    // A, the Leader, stops: B or C is elected, and the Catalog changes on every Node up.
    stores[0] = None;
    let took = commit(&stores, &create("one"), Duration::from_secs(10));
    took.expect("two voters of three elect a Leader");
    let catalog = settled(&stores.iter().flatten().collect::<Vec<_>>(), 3);
    assert_eq!(catalog.collections.len(), 1);
    let elected = stores[3].as_ref().unwrap().leader();
    let leader = (ids.iter()).position(|id| Some(*id) == elected).unwrap();
    assert!(
        leader == 1 || leader == 2,
        "a Node that does not vote never leads"
    );

    // The Leader stops too: one voter and D are left, a majority of the Nodes up and not of the
    // voters, and the Catalog no longer changes, through either.
    stores[leader] = None;
    let refused = commit(&stores, &create("two"), Duration::from_secs(2));
    assert_eq!(refused, None);
    assert!(up(&stores).iter().all(|c| *c == catalog));
}

#[test]
fn a_leader_cut_between_an_add_and_the_promotion_promotes_after_its_restart() {
    for point in ["catalog.synced", "catalog.renamed", "catalog.dir_synced"] {
        let dirs: Vec<_> = (0..3).map(|_| tempfile::tempdir().unwrap()).collect();
        let network = network();
        let fault = Arc::new(FaultFs::new(unsynced_fs()));
        let a = store(fault.clone(), dirs[0].path(), &network);
        let [b, c] = [1, 2].map(|i| store(unsynced_fs(), dirs[i].path(), &network));
        let to = address(&a);
        b.join(&to).unwrap();
        // The Leader's next log writes: the change that adds C, then the promotion's first.
        fault.arm_crash_point_at(point, fault.crash_point_hits(point) + 2);
        std::thread::scope(|s| {
            let joining = s.spawn(|| c.join(&to));
            let start = Instant::now();
            while !fault.crashed() {
                assert!(start.elapsed() < Duration::from_secs(10), "{point}");
                std::thread::sleep(Duration::from_millis(10));
            }
            // Cut between the two: A applied the add, and only A votes.
            let cut = a.snapshot();
            assert_eq!((cut.nodes.len(), voters_of(&cut)), (3, 1), "{point}");
            drop(a);
            let a = store(fault.recover(), dirs[0].path(), &network);
            joining
                .join()
                .unwrap()
                .unwrap_or_else(|e| panic!("{point}: {e}"));
            // The Leader after the restart promotes B and C, in one version.
            let catalog = settled(&[&a, &b, &c], 3);
            assert_eq!(catalog.version, cut.version + 1, "{point}");
        });
    }
}

/// The Nodes `catalog` shows voting.
fn voter_set(catalog: &Catalog) -> Vec<Uuid> {
    let voters = catalog.nodes.iter().filter(|(_, n)| n.voter);
    voters.map(|(id, _)| *id).collect()
}

/// `ids`, in order.
fn ordered(ids: &[Uuid]) -> Vec<Uuid> {
    let mut ids = ids.to_vec();
    ids.sort_unstable();
    ids
}

#[test]
fn a_change_of_the_voter_count_seats_in_join_order_keeps_the_leader_and_the_catalog_changing() {
    let network = network();
    let dirs: Vec<_> = (0..5).map(|_| tempfile::tempdir().unwrap()).collect();
    let stores: Vec<CatalogStore> = (dirs.iter())
        .map(|dir| store(unsynced_fs(), dir.path(), &network))
        .collect();
    let ids: Vec<Uuid> = (stores.iter())
        .map(|s| *s.snapshot().nodes.keys().next().unwrap())
        .collect();
    let to = address(&stores[0]);
    for store in &stores[1..] {
        store.join(&to).unwrap();
    }
    let all: Vec<&CatalogStore> = stores.iter().collect();
    let catalog = settled(&all, 3);
    assert_eq!(voter_set(&catalog), ordered(&ids[..3]));
    assert!(stores.iter().all(|s| s.leader() == Some(ids[0])));

    let stop = std::sync::atomic::AtomicBool::new(false);
    std::thread::scope(|s| {
        // Throughout, E, which never votes, commits creates: each is taken at once, and every
        // Node sees A lead.
        let creating = s.spawn(|| {
            let mut created = 0;
            while !stop.load(std::sync::atomic::Ordering::Relaxed) {
                let start = Instant::now();
                stores[4].commit(create(&format!("c{created}"))).unwrap();
                assert!(start.elapsed() < Duration::from_secs(5), "a create stalled");
                for store in &stores {
                    assert_eq!(store.leader(), Some(ids[0]), "the Leader changed");
                }
                created += 1;
            }
            created
        });
        // Raised, the Nodes are seated in join order; lowered, the voters that joined most
        // recently lose their seat and the Leader keeps its own; the voters are always odd.
        let mut during = 0;
        for (count, through, voters) in [(5, 1, 5), (3, 3, 3), (1, 4, 1), (3, 2, 3)] {
            let before = stores[0].snapshot().collections.len();
            stores[through].set_voter_count(count).unwrap();
            let catalog = settled(&all, voters);
            assert_eq!(catalog.voter_count, count);
            assert_eq!(voter_set(&catalog), ordered(&ids[..voters]), "{count}");
            during += catalog.collections.len() - before;
        }
        stop.store(true, std::sync::atomic::Ordering::Relaxed);
        let created = creating.join().unwrap();
        assert!(
            during > 0,
            "no create was committed while the count changed"
        );
        assert_eq!(settled(&all, 3).collections.len(), created);
    });
}

#[test]
fn a_leader_cut_between_the_voter_count_and_the_seats_seats_them_after_its_restart() {
    for point in ["catalog.synced", "catalog.renamed", "catalog.dir_synced"] {
        let dirs: Vec<_> = (0..3).map(|_| tempfile::tempdir().unwrap()).collect();
        let network = network();
        let fault = Arc::new(FaultFs::new(unsynced_fs()));
        let a = store(fault.clone(), dirs[0].path(), &network);
        let [b, c] = [1, 2].map(|i| store(unsynced_fs(), dirs[i].path(), &network));
        let to = address(&a);
        b.join(&to).unwrap();
        c.join(&to).unwrap();
        settled(&[&a, &b, &c], 3);
        a.set_voter_count(1).unwrap();
        settled(&[&a, &b, &c], 1);
        // The Leader's next log writes: the count, then the promotion's first.
        fault.arm_crash_point_at(point, fault.crash_point_hits(point) + 2);
        a.commit(Change::VoterCount(3)).unwrap();
        let start = Instant::now();
        while !fault.crashed() {
            assert!(start.elapsed() < Duration::from_secs(10), "{point}");
            std::thread::sleep(Duration::from_millis(10));
        }
        // Cut between the two: A applied the count, and only A votes.
        let cut = a.snapshot();
        assert_eq!((cut.voter_count, voters_of(&cut)), (3, 1), "{point}");
        drop(a);
        let a = store(fault.recover(), dirs[0].path(), &network);
        // The Leader after the restart seats B and C, in one version.
        let catalog = settled(&[&a, &b, &c], 3);
        assert_eq!(catalog.version, cut.version + 1, "{point}");
    }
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
            active: Vec::new(),
            reported: Default::default(),
            codebooks: Default::default(),
            version: i as u64,
            data_replicas: 1,
            search_replicas: None,
            activation_replicas: None,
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
    // Only the snapshot holds the converted Collections: B got it, not the log alone. They are
    // placed on A, which held them.
    let catalog = agree(&a, &b);
    let a_id = Uuid::parse_str(&address(&a)).unwrap();
    let placed = |mut c: Collection| {
        c.shards.iter_mut().for_each(|s| s.place(a_id));
        c
    };
    let collections: Vec<Collection> = collections.into_iter().map(placed).collect();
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

/// A join drops the Node's own Raft state whole, its committed position too, which a check of the
/// log's entries would hide if left (thoth-ng-5eyq.101): cut once dropped, before the group of the
/// cluster joined writes any.
#[test]
fn a_join_drops_every_file_of_the_catalog_s_log_of_before() {
    let (a_dir, b_dir) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
    let network = network();
    let a = store(unsynced_fs(), a_dir.path(), &network);
    let fault = Arc::new(FaultFs::new(unsynced_fs()));
    let b = store(fault.clone(), b_dir.path(), &network);
    let of_the_log = |fs: &dyn Fs| -> Vec<String> {
        let names = fs.list(b_dir.path()).unwrap().into_iter();
        names.filter(|n| n.starts_with("raft-")).collect()
    };
    let before = of_the_log(&*fault);
    assert!(before.contains(&"raft-committed".to_string()), "{before:?}");
    // The mark written again, that state dropped.
    fault.arm_crash_point_at("join.synced", 2);
    b.join(&address(&a)).unwrap_err();
    drop(b);
    assert_eq!(of_the_log(&*fault.recover()), Vec::<String>::new());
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

/// Asks `node`, with `key`, to mark the Node `id` draining, with `body` (`""` marks it,
/// `{"draining": false}` takes the mark away).
async fn drain(node: &Node, key: Option<&str>, id: &str, body: &str) -> (StatusCode, Value) {
    let path = format!("/cluster/nodes/{id}/drain");
    call_as(&node.admin, key, "POST", &path, &[], body).await
}

/// Asks `node`, with `key`, to take the Node `id` out of the cluster.
async fn remove(node: &Node, key: Option<&str>, id: &str) -> (StatusCode, Value) {
    let path = format!("/cluster/nodes/{id}");
    call_as(&node.admin, key, "DELETE", &path, &[], "").await
}

/// The state `listing` gives the Node `id`.
fn state<'a>(listing: &'a Value, id: &str) -> &'a str {
    let nodes = listing["nodes"].as_array().unwrap();
    let node = nodes.iter().find(|n| n["id"] == id);
    let node = node.unwrap_or_else(|| panic!("{id}: {listing}"));
    node["state"].as_str().unwrap()
}

/// The Nodes holding a Replica of a Shard of `catalog`'s Collection `name`.
fn holding(catalog: &Catalog, name: &str) -> BTreeSet<String> {
    let c = catalog.collections.iter().find(|c| c.name == name).unwrap();
    let placed = c.shards.iter().flat_map(|s| &s.placement);
    placed.map(Uuid::to_string).collect()
}

#[test]
fn a_draining_node_is_placed_nothing_keeps_its_mark_as_nodes_join_and_the_same_call_lifts_it() {
    let network = network();
    let dirs: Vec<_> = (0..3).map(|_| tempfile::tempdir().unwrap()).collect();
    let [a, b, c] = [0, 1, 2].map(|i| node(dirs[i].path(), &network, Some(CLUSTER_KEY)));
    runtime().block_on(async {
        let (_, address) = alone(&a).await;
        let (b_id, _) = alone(&b).await;
        let (status, body) = join(&b, Some(MANAGEMENT_KEY), &address).await;
        assert_eq!(status, StatusCode::OK, "{body}");
        // The call needs a management key, and names a Node of the cluster.
        let (status, _) = drain(&b, None, &b_id, "").await;
        assert_eq!(status, StatusCode::UNAUTHORIZED);
        let (status, body) = drain(&b, Some(DOCUMENT_KEY), &b_id, "").await;
        assert_eq!(status, StatusCode::FORBIDDEN, "{body}");
        let nowhere = Uuid::now_v7().to_string();
        let (status, body) = drain(&b, Some(MANAGEMENT_KEY), &nowhere, "").await;
        assert_eq!(status, StatusCode::NOT_FOUND, "{body}");

        // Marked through A, one version; marked again, nothing changes.
        let before = a.coordinator.catalog().version;
        let (status, listing) = drain(&a, Some(MANAGEMENT_KEY), &b_id, "").await;
        assert_eq!(status, StatusCode::OK, "{listing}");
        assert_eq!(state(&listing, &b_id), "draining", "{listing}");
        assert_eq!(listing["version"], before + 1, "{listing}");
        let (status, again) = drain(&a, Some(MANAGEMENT_KEY), &b_id, "").await;
        assert_eq!(status, StatusCode::OK, "{again}");
        assert_eq!(again["version"], listing["version"], "{again}");

        // C joins and is promoted, the membership changing twice: B keeps its mark, on every
        // Node.
        let (status, body) = join(&c, Some(MANAGEMENT_KEY), &address).await;
        assert_eq!(status, StatusCode::OK, "{body}");
        let listing = seated(&[&a, &b, &c], 3).await;
        assert_eq!(state(&listing, &b_id), "draining", "{listing}");

        // A create places nothing on B.
        let created = call(&c.api, "POST", COLLECTIONS, &articles(2).to_string()).await;
        assert_eq!(created.0, StatusCode::CREATED, "{}", created.1);
        let placed = holding(&c.coordinator.catalog(), "articles");
        assert!(placed.len() == 2 && !placed.contains(&b_id), "{placed:?}");

        // The same call takes the mark away: B, holding nothing, takes the next Shard.
        let lift = r#"{"draining": false}"#;
        let (status, listing) = drain(&b, Some(MANAGEMENT_KEY), &b_id, lift).await;
        assert_eq!(status, StatusCode::OK, "{listing}");
        assert_eq!(state(&listing, &b_id), "active", "{listing}");
        let notes = json!({ "name": "notes", "shards": 1 }).to_string();
        let created = call(&b.api, "POST", COLLECTIONS, &notes).await;
        assert_eq!(created.0, StatusCode::CREATED, "{}", created.1);
        let placed = holding(&b.coordinator.catalog(), "notes");
        assert_eq!(placed, BTreeSet::from([b_id.clone()]));
    });
}

#[test]
fn a_node_leaves_only_drained_a_voter_s_seat_goes_by_the_rule_and_it_cannot_come_back() {
    let network = network();
    let dirs: Vec<_> = (0..4).map(|_| tempfile::tempdir().unwrap()).collect();
    let mut all: Vec<Option<Node>> = (dirs.iter())
        .map(|dir| Some(node(dir.path(), &network, Some(CLUSTER_KEY))))
        .collect();
    let rt = runtime();
    // Four Nodes join through the first: three vote, D does not.
    let (ids, voters) = rt.block_on(async {
        let (mut ids, mut address) = (Vec::new(), String::new());
        for n in all.iter().flatten() {
            let (id, me) = alone(n).await;
            if ids.is_empty() {
                address = me;
            } else {
                let (status, body) = join(n, Some(MANAGEMENT_KEY), &address).await;
                assert_eq!(status, StatusCode::OK, "{body}");
            }
            ids.push(id);
        }
        let listing = seated(&all.iter().flatten().collect::<Vec<_>>(), 3).await;
        (ids, voter_ids(&listing))
    });
    let at = |id: &str| ids.iter().position(|i| i == id).unwrap();
    let d = ids.iter().find(|i| !voters.contains(i)).unwrap().clone();
    let (leader, v, w) = rt.block_on(async {
        let d_node = all[at(&d)].as_ref().unwrap();
        // The call needs a management key, and names a Node of the cluster.
        let (status, _) = remove(d_node, None, &voters[0]).await;
        assert_eq!(status, StatusCode::UNAUTHORIZED);
        let (status, body) = remove(d_node, Some(DOCUMENT_KEY), &voters[0]).await;
        assert_eq!(status, StatusCode::FORBIDDEN, "{body}");
        let nowhere = Uuid::now_v7().to_string();
        let (status, body) = remove(d_node, Some(MANAGEMENT_KEY), &nowhere).await;
        assert_eq!(status, StatusCode::NOT_FOUND, "{body}");
        // Refused, through D: the Leader, which keeps its seat, and the other voters, which are
        // not draining; and D itself, through itself.
        let (mut leader, mut others) = (None, Vec::new());
        for voter in &voters {
            let (status, body) = remove(d_node, Some(MANAGEMENT_KEY), voter).await;
            assert_eq!(status, StatusCode::CONFLICT, "{body}");
            assert_eq!(body["error"]["code"], "remove_refused", "{body}");
            let message = body["error"]["message"].as_str().unwrap();
            if message.contains("leads") {
                leader = Some(voter.clone());
            } else {
                assert!(message.contains("not draining"), "{message}");
                others.push(voter.clone());
            }
        }
        let (status, body) = remove(d_node, Some(MANAGEMENT_KEY), &d).await;
        assert_eq!(status, StatusCode::CONFLICT, "{body}");
        assert!(body["error"]["message"]
            .as_str()
            .unwrap()
            .contains("itself"));
        let [v, w] = <[String; 2]>::try_from(others).unwrap();
        (leader.unwrap(), v, w)
    });
    rt.block_on(async {
        let d_node = all[at(&d)].as_ref().unwrap();
        // V drained, a create places its Shards on the three others, one each.
        let (status, body) = drain(d_node, Some(MANAGEMENT_KEY), &v, "").await;
        assert_eq!(status, StatusCode::OK, "{body}");
        let created = call(&d_node.api, "POST", COLLECTIONS, &articles(3).to_string()).await;
        assert_eq!(created.0, StatusCode::CREATED, "{}", created.1);
        let placed = holding(&d_node.coordinator.catalog(), "articles");
        assert_eq!(
            placed,
            BTreeSet::from([leader.clone(), w.clone(), d.clone()])
        );
        // W drained holds a Replica still: refused, naming its Shard. Its mark is taken away.
        let (status, body) = drain(d_node, Some(MANAGEMENT_KEY), &w, "").await;
        assert_eq!(status, StatusCode::OK, "{body}");
        let (status, body) = remove(d_node, Some(MANAGEMENT_KEY), &w).await;
        assert_eq!(status, StatusCode::CONFLICT, "{body}");
        let message = body["error"]["message"].as_str().unwrap();
        assert!(
            message.contains("`articles`") && message.contains("Shard"),
            "{message}"
        );
        let lift = r#"{"draining": false}"#;
        let (status, body) = drain(d_node, Some(MANAGEMENT_KEY), &w, lift).await;
        assert_eq!(status, StatusCode::OK, "{body}");

        // V, a voter drained and holding nothing, leaves. The three Nodes left are due three
        // voters, so its seat goes by the rule of the voter tickets: to D, the only Node up that
        // does not vote.
        let (status, listing) = remove(d_node, Some(MANAGEMENT_KEY), &v).await;
        assert_eq!(status, StatusCode::OK, "{listing}");
        let listed = listing["nodes"].as_array().unwrap();
        assert!(listed.iter().all(|n| n["id"] != *v), "{listing}");
        let left: Vec<&Node> = (all.iter().zip(&ids))
            .filter(|(_, id)| **id != v)
            .filter_map(|(n, _)| n.as_ref())
            .collect();
        let listing = seated(&left, 3).await;
        let mut seated_now = [leader.as_str(), &w, &d];
        seated_now.sort_unstable();
        assert_eq!(voter_ids(&listing), seated_now, "{listing}");
        // Again: removed already, so nothing changes.
        let (status, again) = remove(d_node, Some(MANAGEMENT_KEY), &v).await;
        assert_eq!(status, StatusCode::OK, "{again}");
        assert_eq!(again["version"], listing["version"], "{again}");

        // V, still running on its data directory, is refused if it asks to join again.
        let v_node = all[at(&v)].as_ref().unwrap();
        let (status, body) = join(v_node, Some(MANAGEMENT_KEY), &leader).await;
        assert_eq!(status, StatusCode::CONFLICT, "{body}");
        assert_eq!(body["error"]["code"], "join_refused", "{body}");
        let message = body["error"]["message"].as_str().unwrap();
        assert!(message.contains("removed"), "{message}");
    });
    // On an empty data directory it is a new Node, which joins.
    all[at(&v)] = None;
    let v_dir = dirs[at(&v)].path();
    std::fs::remove_dir_all(v_dir).unwrap();
    std::fs::create_dir(v_dir).unwrap();
    let fresh = node(v_dir, &network, Some(CLUSTER_KEY));
    rt.block_on(async {
        let (fresh_id, _) = alone(&fresh).await;
        assert_ne!(fresh_id, v);
        let (status, listing) = join(&fresh, Some(MANAGEMENT_KEY), &leader).await;
        assert_eq!(status, StatusCode::OK, "{listing}");
        assert_eq!(listing["nodes"].as_array().unwrap().len(), 4, "{listing}");
    });
}

#[test]
fn a_removed_node_restarted_on_its_data_directory_has_what_it_asks_of_the_leader_refused() {
    let network = network();
    let dirs = [0, 1, 2].map(|_| tempfile::tempdir().unwrap());
    let a = store(Arc::new(RealFs), dirs[0].path(), &network);
    let b = store(Arc::new(RealFs), dirs[1].path(), &network);
    let (a_id, b_id) = (address(&a).parse().unwrap(), address(&b).parse().unwrap());
    b.join(&address(&a)).unwrap();
    // B, a member that does not lead, passes its changes to the Leader: its draining mark, then
    // a create, placed on A.
    let drain = Change::Drain {
        node: b_id,
        draining: true,
    };
    b.commit(drain).unwrap();
    b.commit(create("notes")).unwrap();
    assert_eq!(agree(&a, &b).collections.len(), 1);
    // Removed, then restarted on its data directory, B still knows the Leader, which refuses
    // what it asks: a create, a vote taken, a removal. Nothing changes.
    a.remove(b_id, false).unwrap();
    drop(b);
    let b = store(Arc::new(RealFs), dirs[1].path(), &network);
    let before = a.snapshot();
    let why = format!("Node {b_id} is not in the cluster");
    let refused = b.commit(create("articles"));
    let ok = matches!(&refused, Err(CatalogError::Unavailable(w)) if w.contains(&why));
    assert!(ok, "{refused:?}");
    let refused = b.unseat(a_id, None);
    let ok = matches!(&refused, Err(CatalogError::SeatRefused(w)) if w.contains(&why));
    assert!(ok, "{refused:?}");
    let refused = b.remove(a_id, false);
    let ok = matches!(&refused, Err(CatalogError::RemoveRefused(w)) if w.contains(&why));
    assert!(ok, "{refused:?}");
    assert_eq!(a.snapshot(), before);
    // A member's change still goes through: a Node that joins now passes its create on.
    let c = store(Arc::new(RealFs), dirs[2].path(), &network);
    c.join(&address(&a)).unwrap();
    c.commit(create("articles")).unwrap();
    assert_eq!(agree(&a, &c).collections.len(), 2);
}

// The release gate (clustering design section 13.5): the cluster level, the earliest release
// every Node runs, which the Leader raises by itself.

/// [`store`], its Node running `release`, as it records it.
fn store_of(dir: &Path, network: &Arc<InMemoryNetwork>, release: &str) -> CatalogStore {
    try_store_of(dir, network, release).unwrap()
}

fn try_store_of(
    dir: &Path,
    network: &Arc<InMemoryNetwork>,
    release: &str,
) -> Result<CatalogStore, CatalogError> {
    try_store_raising(dir, network, release, RaiseClusterLevel::Auto)
}

/// [`try_store_of`], the Node raising the cluster level as `raise` says.
fn try_store_raising(
    dir: &Path,
    network: &Arc<InMemoryNetwork>,
    release: &str,
    raise: RaiseClusterLevel,
) -> Result<CatalogStore, CatalogError> {
    let key = Some(blake3::hash(CLUSTER_KEY.as_bytes()));
    let cluster = Cluster {
        network: network.keyed(key),
        key,
        offers: Arc::default(),
    };
    let addr = NodeAddr {
        release: Some(release.into()),
        ..Default::default()
    };
    CatalogStore::open_raising(Arc::new(RealFs), dir, addr, cluster, raise)
}

/// Whether `started` is the refusal of a Node `id` running `release` to start below the cluster
/// level `level`, naming both, as the Leader's refusal of its record does.
fn refused_below(
    started: &Result<CatalogStore, CatalogError>,
    id: Uuid,
    release: &str,
    level: Level,
) -> bool {
    let why = format!(
        "Node {id} runs release {release}, earlier than {level}, the cluster level: start it on \
         release {level} or a later one"
    );
    matches!(started, Err(e @ CatalogError::ReleaseRefused(w)) if *w == why && e.to_string().contains("going back"))
}

/// Asks the Node at `to` to record the member `id`, reached at `address`, as running `release`:
/// the join its start on that release sends. The cluster's answer, once it is not "not now".
fn record_release(
    network: &Arc<InMemoryNetwork>,
    to: &str,
    (id, address): (Uuid, &str),
    release: &str,
) -> JoinAnswer {
    let key = Some(blake3::hash(CLUSTER_KEY.as_bytes()));
    let transport = network.keyed(key).transport("a test");
    let join = Join {
        id: id.as_u128(),
        addr: NodeAddr {
            cluster: Some(address.into()),
            release: Some(release.into()),
            ..Default::default()
        },
        add: true,
        forwarded: false,
    };
    let start = Instant::now();
    loop {
        match runtime().block_on(ask(&*transport, to, &join)) {
            JoinAnswer::Retry(why) => {
                assert!(start.elapsed() < Duration::from_secs(10), "{why}");
                std::thread::sleep(Duration::from_millis(50));
            }
            answer => return answer,
        }
    }
}

#[test]
fn a_node_starts_its_cluster_at_its_release_s_level_at_version_0_and_a_restart_keeps_it() {
    let network = network();
    let dir = tempfile::tempdir().unwrap();
    let level = Level::of(RELEASE);
    let a = store_of(dir.path(), &network, RELEASE);
    // Raised by the Node itself, before any change, which counts from 0 as before.
    let started = a.snapshot();
    assert_eq!((started.level, started.version), (level, 0));
    assert!(started.at_least(Level::FIRST));
    assert_eq!(a.commit(create("notes")).unwrap(), 1);
    let before = a.snapshot();
    drop(a);
    // Raised once: the restart finds it, and changes nothing.
    let a = store_of(dir.path(), &network, RELEASE);
    assert_eq!(a.snapshot(), before);
    assert_eq!(a.commit(create("articles")).unwrap(), 2);
    assert_eq!(a.snapshot().level, level);
}

#[test]
fn a_cluster_of_one_upgraded_from_v0_0_2_records_its_release_then_raises_its_level() {
    let network = network();
    let dir = tempfile::tempdir().unwrap();
    // A Node of v0.0.2, which has no cluster level, and whose Catalog holds none.
    let a = store_of(dir.path(), &network, "0.0.2");
    assert_eq!(a.commit(create("notes")).unwrap(), 1);
    assert_eq!(a.snapshot().level, None);
    drop(a);
    // Restarted on this release: recorded at it, then the level raised, a version each, by the
    // time it serves.
    let a = store_of(dir.path(), &network, RELEASE);
    let upgraded = a.snapshot();
    assert_eq!((upgraded.level, upgraded.version), (Level::of(RELEASE), 3));
    drop(a);
    let a = store_of(dir.path(), &network, RELEASE);
    assert_eq!(a.snapshot(), upgraded);
}

#[test]
fn a_rolling_upgrade_raises_the_cluster_level_once_its_last_node_records_the_release() {
    let network = network();
    let dirs = [0, 1, 2].map(|_| tempfile::tempdir().unwrap());
    let mut stores = (dirs.each_ref()).map(|dir| Some(store_of(dir.path(), &network, "0.0.2")));
    let ids = (stores.each_ref()).map(|s| address(s.as_ref().unwrap()).parse::<Uuid>().unwrap());
    for store in stores[1..].iter().flatten() {
        store.join(&ids[0].to_string()).unwrap();
    }
    let before = settled(&stores.iter().flatten().collect::<Vec<_>>(), 3);
    assert_eq!(before.level, None);
    // One Node at a time restarts on this release, the Node that started the cluster last: its
    // start has the Leader record it there, one version. While a Node of v0.0.2 is recorded,
    // the level is not raised.
    for (upgraded, i) in [1, 2, 0].into_iter().enumerate() {
        stores[i] = None;
        stores[i] = Some(store_of(dirs[i].path(), &network, RELEASE));
        let all: Vec<&CatalogStore> = stores.iter().flatten().collect();
        let last = upgraded == 2;
        let recorded = once(&all, |c| {
            c.nodes[&ids[i]].addr.release.as_deref() == Some(RELEASE) && c.level.is_some() == last
        });
        if !last {
            std::thread::sleep(Duration::from_millis(300));
            let catalog = once(&all, |_| true);
            let version = before.version + upgraded as u64 + 1;
            assert_eq!((catalog.level, catalog.version), (None, version));
            continue;
        }
        // Once the last Node is recorded, whichever Node leads raises it: one version more.
        let version = before.version + 3 + 1;
        assert_eq!(
            (recorded.level, recorded.version),
            (Level::of(RELEASE), version)
        );
    }
}

#[test]
fn a_new_leader_raises_the_cluster_level_the_leader_before_it_did_not() {
    let network = network();
    let dirs = [0, 1, 2].map(|_| tempfile::tempdir().unwrap());
    let [a, b, c] = (dirs.each_ref()).map(|dir| store_of(dir.path(), &network, "0.0.2"));
    let addresses = [&a, &b, &c].map(address);
    for joining in [&b, &c] {
        joining.join(&addresses[0]).unwrap();
    }
    let before = settled(&[&a, &b, &c], 3);
    // While `held`, no Node takes a raise of the level from another: the Leader appends it
    // once every Node is recorded at this release, and never commits it, as one stopped there.
    let held = Arc::new(AtomicBool::new(true));
    for address in &addresses {
        let held = Arc::clone(&held);
        network.wrap(address, |handler| -> Handler {
            Arc::new(move |request: Vec<u8>| {
                let raise = request.windows(10).any(|bytes| bytes == b"RaiseLevel");
                if !(raise && held.load(Ordering::SeqCst)) {
                    return handler(request);
                }
                let refused: Result<(), String> = Err("held by the test".into());
                let mut answer = Vec::new();
                ciborium::into_writer(&refused, &mut answer).unwrap();
                Box::pin(async move { answer })
            })
        });
    }
    // Each Node is recorded at this release, as its start on it has the Leader record it.
    for address in &addresses {
        let node = (address.parse().unwrap(), address.as_str());
        let answer = record_release(&network, &addresses[0], node, RELEASE);
        assert_eq!(answer, JoinAnswer::Member);
    }
    let upgraded = |c: &Catalog| {
        let mut releases = c.nodes.values().map(|n| n.addr.release.as_deref());
        releases.all(|release| release == Some(RELEASE))
    };
    once(&[&a, &b, &c], upgraded);
    std::thread::sleep(Duration::from_millis(500));
    let recorded = once(&[&a, &b, &c], upgraded);
    assert_eq!(
        (recorded.level, recorded.version),
        (None, before.version + 3)
    );
    // The Node that started the cluster stops. The Node that leads after it finds every Node
    // at this release, and raises the level: one version.
    drop(a);
    held.store(false, Ordering::SeqCst);
    let raised = once(&[&b, &c], |c| c.level.is_some());
    assert_eq!(
        (raised.level, raised.version),
        (Level::of(RELEASE), recorded.version + 1)
    );
}

#[test]
fn once_the_cluster_level_is_raised_a_node_of_an_earlier_release_neither_joins_nor_is_recorded_at_its_start(
) {
    let network = network();
    let dirs = [0, 1, 2].map(|_| tempfile::tempdir().unwrap());
    let a = store_of(dirs[0].path(), &network, RELEASE);
    let b = store_of(dirs[1].path(), &network, RELEASE);
    let (a_address, b_address) = (address(&a), address(&b));
    b.join(&a_address).unwrap();
    let before = agree(&a, &b);
    let level = before.level.unwrap();
    let earlier =
        |id: Uuid| format!("Node {id} runs release 0.0.2, earlier than {level}, the cluster level");
    // A Node of v0.0.2 asks to join, through the Leader or through B, which does not lead: it
    // is refused from its first ask, which drops nothing, the answer naming its release and the
    // level. Nothing changes, on either side.
    let c = store_of(dirs[2].path(), &network, "0.0.2");
    let alone = c.snapshot();
    let c_id = *alone.nodes.keys().next().unwrap();
    for through in [&a_address, &b_address] {
        let refused = c.join(through);
        let named =
            matches!(&refused, Err(CatalogError::JoinRefused(why)) if why.contains(&earlier(c_id)));
        assert!(named, "{refused:?}");
    }
    assert_eq!((a.snapshot(), c.snapshot()), (before.clone(), alone));
    // B restarts on an earlier release: its own Catalog holds the level, so it does not start,
    // naming both; and the Leader refuses to record it there. Nothing changes.
    let b_id: Uuid = b_address.parse().unwrap();
    drop(b);
    let started = try_store_of(dirs[1].path(), &network, "0.0.2");
    assert!(
        refused_below(&started, b_id, "0.0.2", level),
        "{:?}",
        started.as_ref().err()
    );
    let answer = record_release(&network, &a_address, (b_id, &b_address), "0.0.2");
    let named = matches!(&answer, JoinAnswer::Refused(why) if why.contains(&earlier(b_id)));
    assert!(named, "{answer:?}");
    assert_eq!(a.snapshot(), before);
    // On this release again, each is taken: B as it is recorded, and C joins.
    drop(c);
    let b = store_of(dirs[1].path(), &network, RELEASE);
    let c = store_of(dirs[2].path(), &network, RELEASE);
    c.join(&a_address).unwrap();
    let joined = once(&[&a, &b, &c], |catalog| catalog.nodes.contains_key(&c_id));
    assert_eq!(joined.level, Some(level));
    assert_eq!(joined.nodes[&b_id].addr, before.nodes[&b_id].addr);
}

#[test]
fn a_node_whose_catalog_holds_a_cluster_level_above_its_release_does_not_start_and_says_why() {
    let network = network();
    let dirs = [0, 1].map(|_| tempfile::tempdir().unwrap());
    // With no level, as in a cluster of v0.0.2, a Node starts on any release, as before.
    for release in ["0.0.2", "0.0.1", "not-a-version"] {
        let a = store_of(dirs[0].path(), &network, release);
        assert_eq!(a.snapshot().level, None);
    }
    // A cluster of one at this release's level, past version 0.
    let b = store_of(dirs[1].path(), &network, RELEASE);
    let level = b.snapshot().level.unwrap();
    b.commit(create("notes")).unwrap();
    let before = b.snapshot();
    let id = *before.nodes.keys().next().unwrap();
    drop(b);
    // Restarted on an earlier release, or on one that is not a version, it does not start,
    // naming its release and the level.
    for release in ["0.0.2", "not-a-version"] {
        let started = try_store_of(dirs[1].path(), &network, release);
        let refused = refused_below(&started, id, release, level);
        assert!(refused, "{:?}", started.as_ref().err());
    }
    // At the level it starts on the Catalog of before, and above it too, recorded there.
    assert_eq!(
        store_of(dirs[1].path(), &network, RELEASE).snapshot(),
        before
    );
    let b = store_of(dirs[1].path(), &network, "99.0.0");
    let catalog = b.snapshot();
    let recorded = catalog.nodes[&id].addr.release.as_deref();
    assert_eq!((catalog.level, recorded), (Some(level), Some("99.0.0")));
}

#[test]
fn a_member_whose_start_record_is_refused_for_its_release_does_not_start_and_one_finding_no_leader_does(
) {
    let network = network();
    let dirs = [0, 1].map(|_| tempfile::tempdir().unwrap());
    // A cluster of v0.0.2, with no level: A, its only voter, and B.
    let a = store_of(dirs[0].path(), &network, "0.0.2");
    let b = store_of(dirs[1].path(), &network, "0.0.2");
    let (a_address, b_address) = (address(&a), address(&b));
    let b_id: Uuid = b_address.parse().unwrap();
    b.join(&a_address).unwrap();
    // B restarts on this release, is recorded there, and stops.
    drop(b);
    let b = store_of(dirs[1].path(), &network, RELEASE);
    once(&[&a, &b], |c| {
        c.nodes[&b_id].addr.release.as_deref() == Some(RELEASE)
    });
    drop(b);
    // A restarts on it too, and raises the level, which B, down, does not hold.
    drop(a);
    let a = store_of(dirs[0].path(), &network, RELEASE);
    let raised = a.snapshot();
    let level = raised.level.unwrap();
    // B restarts on an earlier release. Its own Catalog holds no level, so it asks the Leader to
    // record it there, which refuses it for its release; B then catches up on the Catalog the
    // Leader refused it on, and does not start, naming its release and the level. Nothing
    // changes.
    let started = try_store_of(dirs[1].path(), &network, "0.0.2");
    let refused = refused_below(&started, b_id, "0.0.2", level);
    assert!(refused, "{:?}", started.as_ref().err());
    assert_eq!(a.snapshot(), raised);
    // With no Leader, B on the earlier release is refused all the same, at once, from the level
    // its log now holds. A start record that fails otherwise fails no start, as before: on a
    // release above the level, B waits for a Leader, then starts on the Catalog it applied.
    drop(a);
    let started = try_store_of(dirs[1].path(), &network, "0.0.2");
    let refused = refused_below(&started, b_id, "0.0.2", level);
    assert!(refused, "{:?}", started.as_ref().err());
    drop(store_of(dirs[1].path(), &network, "99.0.0"));
}

/// The member `key` of the CBOR map `value`, if it is one that holds it.
fn member<'a>(value: &'a mut CborValue, key: &str) -> Option<&'a mut CborValue> {
    let map = value.as_map_mut()?;
    map.iter_mut()
        .find(|(k, _)| k.as_text() == Some(key))
        .map(|(_, v)| v)
}

/// `request`, if it is an append that holds a change, with each change it holds one no release
/// knows, as a later release's new change reads to this one.
fn of_a_later_release(request: &[u8]) -> Option<CborValue> {
    let later = CborValue::Map(vec![("ALaterChange".into(), CborValue::Null)]);
    let mut message: CborValue = ciborium::from_reader(request).ok()?;
    let append = member(&mut message, "Append")?.as_array_mut()?;
    let entries = member(&mut append[1], "entries")?.as_array_mut()?;
    let mut renamed = false;
    for entry in entries {
        let payload = member(entry, "payload");
        if let Some(change) = payload.and_then(|p| member(p, "Normal")) {
            renamed |= *change != later;
            *change = later.clone();
        }
    }
    renamed.then_some(message)
}

/// The Node id and the request of the append `message`.
fn appended(message: &mut CborValue) -> &mut [CborValue] {
    member(message, "Append").unwrap().as_array_mut().unwrap()
}

fn cbor(value: &impl serde::Serialize) -> Vec<u8> {
    let mut bytes = Vec::new();
    ciborium::into_writer(value, &mut bytes).unwrap();
    bytes
}

#[test]
fn a_node_whose_leader_sends_it_an_entry_its_release_cannot_read_stops_and_says_why() {
    let network = network();
    let dirs = [0, 1].map(|_| tempfile::tempdir().unwrap());
    let a = store_of(dirs[0].path(), &network, RELEASE);
    let b = node(dirs[1].path(), &network, Some(CLUSTER_KEY));
    let rt = runtime();
    let (a_address, (_, b_address)) = (address(&a), rt.block_on(alone(&b)));
    let (status, body) = rt.block_on(join(&b, Some(MANAGEMENT_KEY), &a_address));
    assert_eq!(status, StatusCode::OK, "{body}");
    // B is sent A's changes as a later release's, which this one cannot read: held back while
    // `held`, the first kept.
    let held = Arc::new(AtomicBool::new(true));
    let kept = Arc::new(Mutex::new(None));
    let (holds, keeps) = (Arc::clone(&held), Arc::clone(&kept));
    network.wrap(&b_address, move |handler| -> Handler {
        Arc::new(move |request: Vec<u8>| {
            let Some(later) = of_a_later_release(&request) else {
                return handler(request);
            };
            if !holds.load(Ordering::SeqCst) {
                return handler(cbor(&later));
            }
            keeps.lock().unwrap().get_or_insert(later);
            let refused: Result<(), String> = Err("held by the test".into());
            Box::pin(async move { cbor(&refused) })
        })
    });
    a.commit(create("notes")).unwrap();
    let start = Instant::now();
    let mut append = loop {
        if let Some(append) = kept.lock().unwrap().clone() {
            break append;
        }
        assert!(start.elapsed() < Duration::from_secs(10), "no append");
        std::thread::sleep(Duration::from_millis(10));
    };
    // What B cannot read and that is not an append from its Leader in its term stops nothing,
    // as it may come from outside its Raft group: bytes that are not a message, the same append
    // under the next term, or for another Node.
    let mut next = append.clone();
    let vote = member(&mut appended(&mut next)[1], "vote").unwrap();
    let term = member(member(vote, "leader_id").unwrap(), "term").unwrap();
    *term = CborValue::from(u64::try_from(term.as_integer().unwrap()).unwrap() + 1);
    let mut other = append.clone();
    appended(&mut other)[0] = CborValue::serialized(&a.id().as_u128()).unwrap();
    let key = Some(blake3::hash(CLUSTER_KEY.as_bytes()));
    let transport = network.keyed(key).transport("a test");
    for request in [vec![0xff], cbor(&next), cbor(&other)] {
        let answer = rt.block_on(transport.call(&b_address, request)).unwrap();
        let answer: Result<(), String> = ciborium::from_reader(answer.as_slice()).unwrap();
        assert!(answer.is_err());
    }
    std::thread::sleep(Duration::from_millis(200));
    assert_eq!(b.coordinator.stopping(), None);
    // From its Leader, B stops: it cannot follow its Catalog, held below the cluster's, and the
    // words name the entry, as at a start on a log that holds it.
    held.store(false, Ordering::SeqCst);
    let entries = member(&mut appended(&mut append)[1], "entries").unwrap();
    let first = (entries.as_array_mut().unwrap().iter_mut()).find_map(|e| {
        member(e, "payload").and_then(|p| member(p, "Normal"))?;
        member(member(e, "log_id")?, "index").cloned()
    });
    let index = u64::try_from(first.unwrap().as_integer().unwrap()).unwrap();
    let why = format!(
        "raft-log entry {index} was written by a release later than {RELEASE}, which cannot \
         read it: start this Node on that release again (going back is restoring the data \
         directory copied before the upgrade)"
    );
    let start = Instant::now();
    while b.coordinator.stopping().is_none() {
        assert!(start.elapsed() < Duration::from_secs(10), "B does not stop");
        std::thread::sleep(Duration::from_millis(10));
    }
    assert_eq!(b.coordinator.stopping(), Some(Stop::CannotFollow(why)));
}

/// The index of the first change the append `message` holds.
fn first_change(message: &mut CborValue) -> u64 {
    let entries = member(&mut appended(message)[1], "entries").unwrap();
    let first = (entries.as_array_mut().unwrap().iter_mut()).find_map(|e| {
        member(e, "payload").and_then(|p| member(p, "Normal"))?;
        member(member(e, "log_id")?, "index").cloned()
    });
    u64::try_from(first.unwrap().as_integer().unwrap()).unwrap()
}

#[test]
fn a_node_sent_an_entry_its_release_cannot_read_as_its_start_catches_up_does_not_start_and_says_why(
) {
    let network = network();
    let dirs = [0, 1].map(|_| tempfile::tempdir().unwrap());
    let a = store_of(dirs[0].path(), &network, RELEASE);
    let b = store_of(dirs[1].path(), &network, RELEASE);
    let (a_address, b_address) = (address(&a), address(&b));
    b.join(&a_address).unwrap();
    agree(&a, &b);
    // B stops, and A takes a change B lacks.
    drop(b);
    network.stop(&b_address);
    a.commit(create("notes")).unwrap();
    // B starts again and is sent it as a later release's, which this one cannot read: cut off from
    // A until it serves, its handler wrapped then. The index of that change kept.
    network.partition(&a_address, &b_address);
    let index = Arc::new(Mutex::new(None));
    let wrapping = std::thread::spawn({
        let (network, b_address, index) = (Arc::clone(&network), b_address, Arc::clone(&index));
        move || {
            let wrapped = AtomicBool::new(false);
            while !wrapped.load(Ordering::SeqCst) {
                let index = Arc::clone(&index);
                network.wrap(&b_address, |handler| -> Handler {
                    wrapped.store(true, Ordering::SeqCst);
                    Arc::new(move |request: Vec<u8>| {
                        let Some(mut later) = of_a_later_release(&request) else {
                            return handler(request);
                        };
                        let first = first_change(&mut later);
                        index.lock().unwrap().get_or_insert(first);
                        handler(cbor(&later))
                    })
                });
                std::thread::sleep(Duration::from_millis(1));
            }
            network.heal();
        }
    });
    // It does not start, rather than wait out its start and serve until A sends it again: the
    // words of a start on a log that holds it.
    let started = try_store_of(dirs[1].path(), &network, RELEASE);
    wrapping.join().unwrap();
    let index = index.lock().unwrap().unwrap();
    let why = format!(
        "raft-log entry {index} was written by a release later than {RELEASE}, which cannot read \
         it: start this Node on that release again (going back is restoring the data directory \
         copied before the upgrade)"
    );
    assert_eq!(started.err().map(|e| e.to_string()), Some(why));
}

/// `request`, if it is a snapshot, with each Node of its Catalog in a state no release knows, as
/// a later release's new state reads to this one.
fn snapshot_of_a_later_release(request: &[u8]) -> Option<CborValue> {
    let mut message: CborValue = ciborium::from_reader(request).ok()?;
    let snapshot = member(&mut message, "Snapshot")?.as_array_mut()?;
    let applied = snapshot[1].as_array_mut()?.get_mut(2)?;
    let nodes = member(member(applied, "catalog")?, "nodes")?.as_map_mut()?;
    for (_, node) in nodes {
        *member(node, "state")? = "later".into();
    }
    Some(message)
}

/// Whether the Node over `dir` has purged its log, as its `raft-log` says.
fn purged(dir: &Path) -> bool {
    let bytes = std::fs::read(dir.join("raft-log")).unwrap();
    let mut log: CborValue = ciborium::from_reader(&bytes[4..]).unwrap();
    member(&mut log, "purged").is_some_and(|p| !p.is_null())
}

#[test]
fn a_node_whose_leader_sends_it_a_snapshot_its_release_cannot_read_stops_and_says_why() {
    let network = network();
    let dirs = [0, 1].map(|_| tempfile::tempdir().unwrap());
    let a = store_of(dirs[0].path(), &network, RELEASE);
    let b = node(dirs[1].path(), &network, Some(CLUSTER_KEY));
    let rt = runtime();
    let (a_address, (_, b_address)) = (address(&a), rt.block_on(alone(&b)));
    let (status, body) = rt.block_on(join(&b, Some(MANAGEMENT_KEY), &a_address));
    assert_eq!(status, StatusCode::OK, "{body}");
    // B is cut off while A takes more entries than its log keeps, each a create of `notes`, all
    // but the first refused: A then sends B its snapshot, whose Catalog B reads as a later
    // release's, which this one cannot read.
    network.partition(&a_address, &b_address);
    for _ in 0..=FAR_BEHIND {
        let _ = a.commit(create("notes"));
    }
    let sent = Arc::new(AtomicBool::new(false));
    let sends = Arc::clone(&sent);
    network.wrap(&b_address, move |handler| -> Handler {
        Arc::new(move |request: Vec<u8>| {
            let Some(later) = snapshot_of_a_later_release(&request) else {
                return handler(request);
            };
            sends.store(true, Ordering::SeqCst);
            handler(cbor(&later))
        })
    });
    // Healed once A has purged its log, after its snapshot: else it may send B the entries.
    let start = Instant::now();
    while !purged(dirs[0].path()) {
        assert!(
            start.elapsed() < Duration::from_secs(20),
            "A does not purge"
        );
        std::thread::sleep(Duration::from_millis(10));
    }
    network.heal();
    // B stops, naming the snapshot, as it does on an append it cannot read.
    let why = format!(
        "the Leader's snapshot was written by a release later than {RELEASE}, which cannot read \
         it: start this Node on that release again (going back is restoring the data directory \
         copied before the upgrade)"
    );
    let start = Instant::now();
    while b.coordinator.stopping().is_none() {
        let sent = sent.load(Ordering::SeqCst);
        assert!(
            start.elapsed() < Duration::from_secs(20),
            "B does not stop, sent: {sent}"
        );
        std::thread::sleep(Duration::from_millis(10));
    }
    assert_eq!(b.coordinator.stopping(), Some(Stop::CannotFollow(why)));
}

/// A cluster of v0.0.2, with no level, of A, its only voter, and B, restarted on this release and
/// recorded there; both stopped. Their data directories, and A's and B's cluster addresses.
fn b_upgraded(network: &Arc<InMemoryNetwork>) -> ([tempfile::TempDir; 2], String, String) {
    let dirs = [0, 1].map(|_| tempfile::tempdir().unwrap());
    let a = store_of(dirs[0].path(), network, "0.0.2");
    let b = store_of(dirs[1].path(), network, "0.0.2");
    let (a_address, b_address) = (address(&a), address(&b));
    b.join(&a_address).unwrap();
    drop(b);
    let b = store_of(dirs[1].path(), network, RELEASE);
    let b_id: Uuid = b_address.parse().unwrap();
    once(&[&a, &b], |c| {
        c.nodes[&b_id].addr.release.as_deref() == Some(RELEASE)
    });
    (dirs, a_address, b_address)
}

/// The tests' cluster key, on `network`.
fn keyed(network: &Arc<InMemoryNetwork>) -> Cluster {
    let key = Some(blake3::hash(CLUSTER_KEY.as_bytes()));
    Cluster {
        network: network.keyed(key),
        key,
        offers: Arc::default(),
    }
}

/// [`b_upgraded`]: B goes back to v0.0.2, at its address or, `moved`, at another, while no
/// Leader answers its start record, and starts, recorded still at this release. A, the last Node
/// of the upgrade, restarts on this release cut off from B, finds every Node recorded at it, and
/// raises the cluster level. Once they reach each other, B stops, as its start would refuse it:
/// the Server's stop, naming its release and the level.
fn goes_back_while_no_leader_answers(moved: bool) {
    let network = network();
    let (dirs, a_address, b_address) = b_upgraded(&network);
    let b_id: Uuid = b_address.parse().unwrap();
    let b_at = if moved { "b-moved".into() } else { b_address };
    network.partition(&a_address, &b_at);
    let mut config = config(dirs[1].path());
    config.server.release = Some("0.0.2".into());
    let (fs, cluster) = (Arc::new(RealFs), keyed(&network));
    let b = Coordinator::open_in(fs, &config, cluster, Some(b_at.clone())).unwrap();
    assert_eq!(b.catalog().level, None);
    let a = store_of(dirs[0].path(), &network, RELEASE);
    let level = a.snapshot().level.unwrap();
    assert_eq!(b.stopping(), None);
    network.heal();
    let why = format!(
        "Node {b_id} runs release 0.0.2, earlier than {level}, the cluster level: start it on \
         release {level} or a later one"
    );
    let start = Instant::now();
    while b.stopping().is_none() {
        assert!(
            start.elapsed() < Duration::from_secs(20),
            "{:#?}",
            b.catalog()
        );
        std::thread::sleep(Duration::from_millis(10));
    }
    assert_eq!(b.stopping(), Some(Stop::ReleaseRefused(why)));
    // The Leader reaches B where it runs.
    let at = a.snapshot().nodes[&b_id].addr.cluster.clone();
    assert_eq!(at, Some(b_at));
}

#[test]
fn a_node_gone_back_while_no_leader_answered_its_start_stops_once_it_applies_a_level_above_it() {
    goes_back_while_no_leader_answers(false);
}

#[test]
fn a_node_gone_back_at_a_new_address_while_no_leader_answered_its_start_asks_on_is_reached_and_stops(
) {
    goes_back_while_no_leader_answers(true);
}

#[test]
fn a_member_at_a_new_address_whose_start_record_is_refused_for_its_release_is_reached_and_does_not_start(
) {
    let network = network();
    let (dirs, _, b_address) = b_upgraded(&network);
    let b_id: Uuid = b_address.parse().unwrap();
    // A restarts on this release, and raises the level, which B, down, does not hold.
    let a = store_of(dirs[0].path(), &network, RELEASE);
    let level = a.snapshot().level.unwrap();
    // B restarts on an earlier release at a new address. The Leader refuses its record for its
    // release; it asks to be recorded at its new address alone, is reached there, catches up on
    // the level, and does not start.
    let addr = NodeAddr {
        cluster: Some("b-moved".into()),
        release: Some("0.0.2".into()),
        ..Default::default()
    };
    let started = CatalogStore::open(Arc::new(RealFs), dirs[1].path(), addr, keyed(&network));
    let refused = refused_below(&started, b_id, "0.0.2", level);
    assert!(refused, "{:?}", started.as_ref().err());
    let at = a.snapshot().nodes[&b_id].addr.cluster.clone();
    assert_eq!(at.as_deref(), Some("b-moved"));
}

#[test]
fn the_node_listing_shows_the_cluster_level() {
    let network = network();
    let dir = tempfile::tempdir().unwrap();
    let a = node(dir.path(), &network, Some(CLUSTER_KEY));
    runtime().block_on(async {
        // A new Server: its level set, its Catalog at version 0, which stays a number.
        let listing = nodes(&a).await;
        let level = Level::of(RELEASE).unwrap().to_string();
        assert_eq!(listing["level"], level, "{listing}");
        assert_eq!(listing["version"], 0, "{listing}");
        assert_eq!(listing["nodes"][0]["release"], RELEASE, "{listing}");
        assert!(listing["nodes"][0]["cluster"].is_string(), "{listing}");
        // Raised already, nothing is due: the operator's call changes nothing.
        assert_eq!(listing["level_due"], Value::Null, "{listing}");
        let (status, again) = raise_level(&a, Some(MANAGEMENT_KEY)).await;
        assert_eq!((status, &again), (StatusCode::OK, &listing));
    });
}

// Holding the cluster level for a window to go back after an upgrade:
// `server.raise_cluster_level: manual`, and `POST /cluster/level` (clustering design 13.5).

/// [`node`], the cluster level raised at an operator's call only.
fn manual(dir: &Path, network: &Arc<InMemoryNetwork>) -> Node {
    let mut config = config(dir);
    config.server.raise_cluster_level = RaiseClusterLevel::Manual;
    node_with(config, network, Some(CLUSTER_KEY))
}

/// Asks `node`, with `key`, to raise the cluster level.
async fn raise_level(node: &Node, key: Option<&str>) -> (StatusCode, Value) {
    call_as(&node.admin, key, "POST", "/cluster/level", &[], "").await
}

/// The version, the level and the level due a Node listing shows.
fn levels(listing: &Value) -> (Value, Value, Value) {
    let field = |name: &str| listing[name].clone();
    (field("version"), field("level"), field("level_due"))
}

#[test]
fn held_for_an_operator_the_cluster_level_is_raised_by_its_call_alone_one_version_through_any_node()
{
    let network = network();
    let dirs = [0, 1].map(|_| tempfile::tempdir().unwrap());
    let level = json!(Level::of(RELEASE).unwrap().to_string());
    // A new Server leads at once and raises nothing: its start waits for no raise, and its
    // Catalog stays at version 0, by which join.sh tells it.
    let start = Instant::now();
    let a = manual(dirs[0].path(), &network);
    assert!(
        start.elapsed() < Duration::from_secs(15),
        "{:?}",
        start.elapsed()
    );
    let b = manual(dirs[1].path(), &network);
    runtime().block_on(async {
        let listing = nodes(&a).await;
        assert_eq!(levels(&listing), (json!(0), Value::Null, level.clone()));
        let (_, a_address) = alone(&a).await;
        let (status, body) = join(&b, Some(MANAGEMENT_KEY), &a_address).await;
        assert_eq!(status, StatusCode::OK, "{body}");
        // Every Node runs this release, and no Leader raises the level by itself.
        let listing = seated(&[&a, &b], 1).await;
        tokio::time::sleep(Duration::from_millis(500)).await;
        assert_eq!(seated(&[&a, &b], 1).await, listing);
        let version = listing["version"].as_u64().unwrap();
        assert_eq!(
            levels(&listing),
            (json!(version), Value::Null, level.clone())
        );
        // The call takes a management key.
        assert_eq!(raise_level(&b, None).await.0, StatusCode::UNAUTHORIZED);
        let (status, body) = raise_level(&b, Some(DOCUMENT_KEY)).await;
        assert_eq!(status, StatusCode::FORBIDDEN, "{body}");
        assert_eq!(nodes(&a).await, listing);
        // Made on B, which does not lead: the level due, one version.
        let (status, raised) = raise_level(&b, Some(MANAGEMENT_KEY)).await;
        assert_eq!(status, StatusCode::OK, "{raised}");
        assert_eq!(levels(&raised), (json!(version + 1), level, Value::Null));
        assert_eq!(seated(&[&a, &b], 1).await, raised);
        // Again, on either Node: nothing is due, and nothing changes.
        for n in [&a, &b] {
            let (status, again) = raise_level(n, Some(MANAGEMENT_KEY)).await;
            assert_eq!((status, &again), (StatusCode::OK, &raised));
        }
    });
}

#[test]
fn held_for_an_operator_the_raise_is_refused_naming_a_node_of_an_earlier_release_or_none_changing_nothing(
) {
    let network = network();
    let dirs = [0, 1, 2].map(|_| tempfile::tempdir().unwrap());
    let a = manual(dirs[0].path(), &network);
    let level = Level::of(RELEASE).unwrap();
    let (_, a_address) = runtime().block_on(alone(&a));
    let refused = |id: &str, runs: &str| {
        format!("Node {id} runs {runs}, earlier than {level}: the cluster level is not raised to {level}")
    };
    // Asked of A, the call is refused, 409, naming the Node `id`, and nothing changes.
    let refuses = |id: &str, runs: &str| {
        runtime().block_on(async {
            let before = levels(&nodes(&a).await);
            assert_eq!(before.2, Value::Null, "nothing is due");
            let (status, body) = raise_level(&a, Some(MANAGEMENT_KEY)).await;
            assert_eq!(status, StatusCode::CONFLICT, "{body}");
            assert_eq!(body["error"]["code"], "level_refused", "{body}");
            assert_eq!(body["error"]["message"], refused(id, runs), "{body}");
            assert_eq!(levels(&nodes(&a).await), before);
        })
    };
    // B runs v0.0.2, which does not read the raise.
    let b = store_of(dirs[1].path(), &network, "0.0.2");
    let b_address = address(&b);
    b.join(&a_address).unwrap();
    refuses(&b_address, "release 0.0.2");
    // B upgraded, as its start on this release records it; C, recorded with no release, joins.
    let b_id = b_address.parse().unwrap();
    let upgraded = record_release(&network, &a_address, (b_id, &b_address), RELEASE);
    assert_eq!(upgraded, JoinAnswer::Member);
    let c = store(Arc::new(RealFs), dirs[2].path(), &network);
    let c_address = address(&c);
    c.join(&a_address).unwrap();
    refuses(&c_address, "a release not recorded");
    // C upgraded too: the level is due, and the call raises it, one version.
    let c_id = c_address.parse().unwrap();
    let upgraded = record_release(&network, &a_address, (c_id, &c_address), RELEASE);
    assert_eq!(upgraded, JoinAnswer::Member);
    let recorded = once(&[&b, &c], |catalog| catalog.level_due(RELEASE).is_some());
    runtime().block_on(async {
        let (status, raised) = raise_level(&a, Some(MANAGEMENT_KEY)).await;
        assert_eq!(status, StatusCode::OK, "{raised}");
        let version = json!(recorded.version + 1);
        assert_eq!(
            levels(&raised),
            (version, json!(level.to_string()), Value::Null)
        );
    });
}

#[test]
fn a_raise_is_never_appended_after_a_join_the_leader_read_its_catalog_before() {
    let network = network();
    let dirs = [0, 1, 2, 3].map(|_| tempfile::tempdir().unwrap());
    // Three voters at this release, the level held for an operator: it is due.
    let manual = |i: usize| {
        let raise = RaiseClusterLevel::Manual;
        try_store_raising(dirs[i].path(), &network, RELEASE, raise).unwrap()
    };
    let [a, b, c] = [0, 1, 2].map(manual);
    let addresses = [&a, &b, &c].map(address);
    for joining in [&b, &c] {
        joining.join(&addresses[0]).unwrap();
    }
    let before = settled(&[&a, &b, &c], 3);
    assert_eq!(a.leader(), Some(addresses[0].parse().unwrap()));
    assert!(before.level_due(RELEASE).is_some());
    // D runs v0.0.2. While `held`, B and C take no entry that records it, so the Leader appends
    // D's join and commits nothing: its Catalog, read before the join is applied, says the level
    // is due. Any raise sent to any Node is counted.
    let d = store_of(dirs[3].path(), &network, "0.0.2");
    let d_address = address(&d);
    let held = Arc::new(AtomicBool::new(true));
    let appended = Arc::new(AtomicBool::new(false));
    let sent = Arc::new(AtomicBool::new(false));
    for (i, address) in addresses.iter().chain([&d_address]).enumerate() {
        let (held, appended, sent) = (held.clone(), appended.clone(), sent.clone());
        let records_d = d_address.clone().into_bytes();
        network.wrap(address, |handler| -> Handler {
            Arc::new(move |request: Vec<u8>| {
                let has = |bytes: &[u8]| request.windows(bytes.len()).any(|w| w == bytes);
                if has(b"RaiseLevel") {
                    sent.store(true, Ordering::SeqCst);
                }
                let holds = (i == 1 || i == 2) && held.load(Ordering::SeqCst);
                if !(holds && has(&records_d)) {
                    return handler(request);
                }
                appended.store(true, Ordering::SeqCst);
                let refused: Result<(), String> = Err("held by the test".into());
                let mut answer = Vec::new();
                ciborium::into_writer(&refused, &mut answer).unwrap();
                Box::pin(async move { answer })
            })
        });
    }
    let d_id: Uuid = d_address.parse().unwrap();
    let refused = std::thread::scope(|s| {
        let joined = s.spawn(|| d.join(&addresses[0]));
        let start = Instant::now();
        while !appended.load(Ordering::SeqCst) {
            assert!(
                start.elapsed() < Duration::from_secs(10),
                "D's join appended"
            );
            std::thread::sleep(Duration::from_millis(10));
        }
        // The operator's raise, made on the Leader, as its own would be.
        let raised = s.spawn(|| a.raise_level());
        std::thread::sleep(Duration::from_millis(300));
        held.store(false, Ordering::SeqCst);
        joined.join().unwrap().unwrap();
        raised.join().unwrap()
    });
    // Once D's join is applied, the raise is refused for D's release, and no Node was sent it.
    let named =
        matches!(&refused, Err(CatalogError::Refused(why)) if why.contains(&d_id.to_string()));
    assert!(named, "{refused:?}");
    assert!(
        !sent.load(Ordering::SeqCst),
        "a raise was appended after D's join"
    );
    let joined = once(&[&a, &b, &c, &d], |c| c.nodes.contains_key(&d_id));
    assert_eq!(joined.level, None);
}

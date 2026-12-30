//! Searches on any Replica of a replicated Shard, held to the Freshness bound (thoth-ng-5eyq.11;
//! replication design section 6; INVARIANTS.md RS9): Nodes in one process, on one in-memory
//! network, each over its own data directory, the clock each ages its Confirmations on hours
//! apart from the others'. Data Replicas, the Primary Replica among them, and Search-only
//! Replicas are held to the one rule. And a search once no Replica of a Shard may answer within
//! the bound, as a majority is lost (thoth-ng-5eyq.12; INVARIANTS.md RS10): 503 by default, the
//! Shard left out with `allow_partial`, answered stale and flagged `failover` with `allow_stale`.
mod common;

use axum::http::StatusCode;
use axum::Router;
use common::*;
use openraft::async_runtime::WatchReceiver;
use serde_json::{json, Value};
use std::collections::BTreeSet;
use std::path::Path;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};
use thoth_engine::fs::RealFs;
use thoth_engine::log::ShardIdentity;
use thoth_engine::search::metric_names::CLAUSES;
use thoth_server::catalog::Collection;
use thoth_server::config::Config;
use thoth_server::coordinator::{ApiError, Coordinator, IN_MEMORY_NODES};
use thoth_server::groups::{
    APPLIED_INDEXED_LAG, APPLIED_VISIBLE_LAG, COMMITTED_APPLIED_LAG, CONFIRMATION_AGE,
    SEARCHES_REFUSED,
};
use thoth_server::shard_service::{ShardClient, ShardRequest, ShardResponse};
use thoth_server::transport::{Faults, Handler, InMemoryNetwork};
use uuid::Uuid;

const CLUSTER_KEY: &str = "cluster-key-for-tests";
/// The Freshness bound of these tests' Nodes, short for a test to wait it out, and long beside
/// what a Replica's youngest Confirmation reaches before the next arrives: about two heartbeat
/// intervals, 2 s, as a probe rides the next heartbeat.
const BOUND: Duration = Duration::from_secs(5);
const PROBE_INTERVAL: Duration = Duration::from_millis(200);
const CLOCK_MARGIN: Duration = Duration::from_millis(50);
/// How far apart the clocks of two Nodes in turn run.
const HOURS_APART: Duration = Duration::from_secs(5 * 3600);

/// A Node: its Coordinator and its API port.
struct Node {
    coordinator: Arc<Coordinator>,
    api: Router,
}

impl Node {
    fn id(&self) -> Uuid {
        self.coordinator.node_id()
    }
}

/// The configuration of Node `i` over `dir`: Packs seal, and Segments are built from them,
/// within a moment; a Freshness bound of `bound`, probing every [`PROBE_INTERVAL`]; its clock
/// `i` × [`HOURS_APART`] ahead of Node 0's.
fn node_config(dir: &Path, i: usize, bound: Duration) -> Config {
    let mut config = config(dir);
    config.server.request_deadline = Duration::from_secs(4);
    config.engine.log.seal_age = Duration::from_millis(100);
    config.engine.log.maintenance_interval = Duration::from_millis(50);
    config.server.cluster_key_file = dir.join("cluster.key");
    std::fs::write(&config.server.cluster_key_file, CLUSTER_KEY).unwrap();
    config.server.search_freshness_bound = bound;
    config.server.search_probe_interval = PROBE_INTERVAL;
    config.server.search_clock_margin = CLOCK_MARGIN;
    config.server.freshness_clock_offset = HOURS_APART * i as u32;
    config.validate().unwrap();
    config
}

fn up(config: &Config, network: &Arc<InMemoryNetwork>) -> Node {
    let coordinator = Coordinator::open_on(Arc::new(RealFs), config, Arc::clone(network)).unwrap();
    Node {
        api: thoth_server::http::router(Arc::clone(&coordinator)),
        coordinator,
    }
}

/// A Node over each of `dirs`, three or four, Node `i` configured by [`node_config`] then
/// `tune(i, ..)`, joined to Node 0; then a Collection `fresh` of one Shard on all of them, its
/// Primary Replica on Node 0, and `docs` documents written: the Nodes, their configurations and
/// the Shard's identity. A fourth Node holds a Search-only Replica beside the 3 Data Replicas,
/// and comes last.
fn three(
    network: &Arc<InMemoryNetwork>,
    dirs: &[tempfile::TempDir],
    (bound, docs): (Duration, u64),
    tune: impl Fn(usize, &mut Config),
) -> (Vec<Node>, Vec<Config>, ShardIdentity) {
    global_telemetry();
    let mut configs: Vec<Config> = (dirs.iter().enumerate())
        .map(|(i, d)| {
            let mut config = node_config(d.path(), i, bound);
            tune(i, &mut config);
            config
        })
        .collect();
    let mut nodes: Vec<Node> = configs.iter().map(|c| up(c, network)).collect();
    for node in &nodes[1..] {
        runtime()
            .block_on(node.coordinator.join(nodes[0].id().to_string()))
            .unwrap();
    }
    let fields = json!({ "title": { "text": {} } });
    let identity = create(&nodes, "fresh", fields);
    if let Some(s) = search_only_at(&nodes, "fresh") {
        let last = nodes.len() - 1;
        nodes.swap(s, last);
        configs.swap(s, last);
        hand_to(&nodes, 0, identity);
    }
    runtime().block_on(async {
        for i in 0..docs {
            let (status, written) = until_served(|| put(&nodes[i as usize % nodes.len()], i)).await;
            assert_eq!(status, StatusCode::OK, "{written}");
        }
    });
    (nodes, configs, identity)
}

/// A Collection `name` of one Shard with `fields`, on all `nodes`, 3 Data Replicas and a
/// Search-only Replica on a fourth Node, if any, its Primary Replica on Node 0, or on Node 1
/// where Node 0 holds the Search-only Replica: its Shard's identity.
fn create(nodes: &[Node], name: &str, fields: Value) -> ShardIdentity {
    let replicas = nodes.len();
    let decl = json!({
        "name": name, "shards": 1, "data_replicas": 3, "search_replicas": replicas, "fields": fields
    });
    created(nodes, &decl);
    let identity = until_some(|| {
        let catalog = nodes[2].coordinator.catalog();
        Some(catalog.collection(1, name)?.identity(0))
    });
    hand_to(
        nodes,
        usize::from(search_only_at(nodes, name) == Some(0)),
        identity,
    );
    identity
}

/// `decl`, a create, through Node 0 until it answers 201, as a client does after a 503.
fn created(nodes: &[Node], decl: &Value) {
    let start = Instant::now();
    loop {
        let body = decl.to_string();
        let (status, answer) = runtime().block_on(call(&nodes[0].api, "POST", COLLECTIONS, &body));
        if status == StatusCode::CREATED {
            return;
        }
        assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE, "{answer}");
        assert!(start.elapsed() < Duration::from_secs(120), "{answer}");
    }
}

/// The position among `nodes` of the Node of Collection `name`'s Search-only Replica, if any.
fn search_only_at(nodes: &[Node], name: &str) -> Option<usize> {
    let catalog = until_some(|| {
        let catalog = nodes[0].coordinator.catalog();
        catalog.collection(1, name).is_some().then_some(catalog)
    });
    let shard = &catalog.collection(1, name)?.shards[0];
    let (on, _) = shard.search_only_replicas.first_key_value()?;
    nodes.iter().position(|n| n.id() == *on)
}

/// Stops `node`, its Coordinator dropped once nothing else holds it.
fn stop(network: &InMemoryNetwork, node: Node) {
    network.stop(&node.id().to_string());
    drop(node.api);
    let mut coordinator = node.coordinator;
    let coordinator = loop {
        match Arc::try_unwrap(coordinator) {
            Ok(stopped) => break stopped,
            Err(held) => coordinator = held,
        }
        std::thread::sleep(Duration::from_millis(10));
    };
    drop(coordinator);
}

/// `find` again until it finds something, for at most a minute.
fn until_some<T>(mut find: impl FnMut() -> Option<T>) -> T {
    let start = Instant::now();
    loop {
        if let Some(found) = find() {
            return found;
        }
        assert!(start.elapsed() < Duration::from_secs(60), "never found");
        std::thread::sleep(Duration::from_millis(20));
    }
}

/// The Replica of Shard `identity` on `node`, once it runs.
fn replica_on(node: &Node, identity: ShardIdentity) -> Arc<thoth_replication::group::Replica> {
    until_some(|| {
        let running = node.coordinator.groups().running_replicas();
        running
            .into_iter()
            .find(|(i, _)| *i == identity)
            .map(|(_, r)| r)
    })
}

/// Makes `nodes[k]` the Primary Replica of Shard `identity`, of which the others of `nodes` may
/// hold no Replica.
fn hand_to(nodes: &[Node], k: usize, identity: ShardIdentity) {
    let leads = |n: &Node| {
        let running = n.coordinator.groups().running_replicas();
        let replica = running.into_iter().find(|(i, _)| *i == identity);
        replica.is_some_and(|(_, r)| {
            let m = r.raft().metrics().borrow_watched().clone();
            m.current_leader == Some(m.id)
        })
    };
    let p = until_some(|| nodes.iter().position(leads));
    if p != k {
        let replica = replica_on(&nodes[p], identity);
        let to = nodes[k].id().as_u128();
        let handed = runtime().block_on(replica.hand_over(to, Duration::from_secs(10)));
        assert_eq!(handed, Ok(()));
    }
}

fn doc(i: u64) -> Value {
    json!({ "fields": { "title": format!("replicated search {i}") } })
}

async fn put(node: &Node, i: u64) -> (StatusCode, Value) {
    let path = format!("{COLLECTIONS}/fresh/documents/pk-{i}");
    call(&node.api, "PUT", &path, &doc(i).to_string()).await
}

async fn get(node: &Node, i: u64) -> (StatusCode, Value) {
    let path = format!("{COLLECTIONS}/fresh/documents/pk-{i}");
    call(&node.api, "GET", &path, "").await
}

fn search(node: &Node, request: &Value) -> (StatusCode, Value) {
    let path = format!("{COLLECTIONS}/fresh/search");
    runtime().block_on(call(&node.api, "POST", &path, &request.to_string()))
}

fn query() -> Value {
    json!({ "text": { "query": "replicated" }, "top_k": 50 })
}

/// The Node whose Replica answered `found`, of a Collection of one Shard.
fn replica_of(found: &Value) -> Option<Uuid> {
    found["freshness"][0]["replica"].as_str()?.parse().ok()
}

fn hits(found: &Value) -> usize {
    found["hits"].as_array().map_or(0, Vec::len)
}

/// A search through `node` again until it is answered by Node `by`'s Replica with `n` hits: the
/// answer.
fn answered_by(node: &Node, by: Uuid, n: usize) -> Value {
    let start = Instant::now();
    loop {
        let (status, found) = search(node, &query());
        if status == StatusCode::OK && replica_of(&found) == Some(by) && hits(&found) == n {
            return found;
        }
        assert!(
            start.elapsed() < Duration::from_secs(60),
            "{status} {found}"
        );
        std::thread::sleep(Duration::from_millis(50));
    }
}

/// The age of the Confirmation `found` was answered under, checked within `bound`.
fn age_within(found: &Value, bound: Duration) -> u64 {
    let age = found["freshness"][0]["confirmation_age_ms"].as_u64();
    let age = age.unwrap_or_else(|| panic!("no Confirmation age in {found}"));
    assert!(age <= bound.as_millis() as u64, "{found}");
    age
}

/// A search round on `to`'s Replica of Shard `identity`, sent as a routing Node sends it: the
/// age of the Confirmation it answered under, or its refusal.
fn round(
    network: &Arc<InMemoryNetwork>,
    to: &Node,
    identity: ShardIdentity,
) -> Result<Option<u64>, ApiError> {
    round_as(network, to, identity, false).map(|(age, _)| age)
}

/// [`round`], answered stale, flagged `failover`, if `stale` allows it and the Replica may not
/// answer fresh: its age and whether it answered stale.
fn round_as(
    network: &Arc<InMemoryNetwork>,
    to: &Node,
    identity: ShardIdentity,
    stale: bool,
) -> Result<(Option<u64>, bool), ApiError> {
    let key = Some(blake3::hash(CLUSTER_KEY.as_bytes()));
    let client = ShardClient::new(network.keyed(key).transport("test"), &to.id().to_string());
    let asked = client.search_random(vec![(identity, 1)], vec![0], 5, (vec![stale], Vec::new()));
    let ((mut lists, ages, failover), _) = runtime().block_on(asked)?;
    lists.pop().expect("one Shard's")?;
    let failover = failover.first().copied().unwrap_or(false);
    Ok((ages.first().copied().flatten(), failover))
}

/// Whether `refused` is a refusal of a Replica that may not answer within the Freshness bound,
/// for `why`.
fn stale(refused: &Result<Option<u64>, ApiError>, why: &str) -> bool {
    match refused {
        Err(ApiError::NotEligible { why: said, .. }) => {
            said.contains("Freshness bound") && said.contains(why)
        }
        _ => false,
    }
}

/// The kind of a Replication group's message `request` carries, sent to a Node, if it is one:
/// `Append` (heartbeats among them), `Probe`, ...
fn group_message(request: &[u8]) -> Option<String> {
    use ciborium::Value;
    let Ok(Value::Map(call)) = ciborium::from_reader::<Value, _>(request) else {
        return None;
    };
    let (Value::Text(name), Value::Map(fields)) = call.first()? else {
        return None;
    };
    let message = fields.iter().find(|(k, _)| k.as_text() == Some("message"));
    match (name.as_str(), message) {
        ("ShardGroup", Some((_, Value::Map(message)))) => {
            message.first()?.0.as_text().map(str::to_owned)
        }
        _ => None,
    }
}

/// The name of the shard op `request` is, sent to a Node, as `Search`.
fn shard_op(request: &[u8]) -> Option<String> {
    use ciborium::Value;
    let Ok(Value::Map(call)) = ciborium::from_reader::<Value, _>(request) else {
        return None;
    };
    match call.first()? {
        (Value::Text(name), Value::Map(op)) if name == "ShardOp" => {
            op.first()?.0.as_text().map(str::to_owned)
        }
        _ => None,
    }
}

/// Whether `request`, sent to a Node, is a Replica's probe for a Confirmation.
fn probe(request: &[u8]) -> bool {
    group_message(request).as_deref() == Some("Probe")
}

/// Node `node` serves with what `wrap` makes of its handler; returns the handler it served with
/// before, to serve with again ([`restore`]).
fn wrap(network: &InMemoryNetwork, node: Uuid, wrap: impl FnOnce(Handler) -> Handler) -> Handler {
    let saved = Arc::new(Mutex::new(None));
    let keep = Arc::clone(&saved);
    network.wrap(&node.to_string(), move |handler| {
        *keep.lock().unwrap() = Some(Arc::clone(&handler));
        wrap(handler)
    });
    let saved = saved.lock().unwrap().take();
    saved.expect("the Node serves")
}

fn restore(network: &InMemoryNetwork, node: Uuid, handler: Handler) {
    network.wrap(&node.to_string(), move |_| handler);
}

/// Has Node `node` refuse every probe it is sent, as a Primary Replica that never confirms;
/// returns its handler of before.
fn refuse_probes(network: &InMemoryNetwork, node: Uuid) -> Handler {
    wrap(network, node, |handler| {
        Arc::new(move |request: Vec<u8>| {
            if !probe(&request) {
                return handler(request);
            }
            let mut refused = Vec::new();
            ciborium::into_writer(&Err::<(), _>("probes refused"), &mut refused).unwrap();
            Box::pin(std::future::ready(refused))
        })
    })
}

/// `metric` of Shard `identity`, in this process, which all three Nodes set.
fn metric(identity: ShardIdentity, metric: &str) -> (Option<f64>, Option<u64>) {
    let collection = Uuid::from_u128(identity.collection_id).to_string();
    let shard = identity.label();
    let labels = [
        ("collection", collection.as_str()),
        ("shard", shard.as_str()),
    ];
    let snapshot = global_telemetry().snapshot();
    (
        snapshot.gauge(metric, &labels),
        snapshot.counter(metric, &labels),
    )
}

/// Criteria 1, 6, 8, 9 and 12: each Data Replica, the Primary Replica among them, answers a
/// search through its Node under a Confirmation of its own, aged on its own clock, the three
/// hours apart; a later page goes to the Replica its token names while it is eligible, and to
/// another once it is not.
#[test]
fn every_data_replica_answers_searches_under_a_confirmation_of_its_own_whatever_its_wall_clock() {
    let network = InMemoryNetwork::new(0, Faults::default());
    let dirs: Vec<_> = (0..3).map(|_| tempfile::tempdir().unwrap()).collect();
    let (nodes, _, identity) = three(&network, &dirs, (BOUND, 20), |_, _| {});
    let ids: Vec<Uuid> = nodes.iter().map(Node::id).collect();
    for (n, node) in nodes.iter().enumerate() {
        let found = answered_by(node, ids[n], 20);
        let age = age_within(&found, BOUND);
        eprintln!("Node {n}'s Replica answered under a Confirmation {age} ms old");
    }
    // The metrics of a Replica's freshness, which every Replica sets.
    let age = metric(identity, CONFIRMATION_AGE).0.expect("an age");
    assert!(age <= BOUND.as_secs_f64(), "{age}");
    for lag in [
        COMMITTED_APPLIED_LAG,
        APPLIED_INDEXED_LAG,
        APPLIED_VISIBLE_LAG,
    ] {
        assert!(metric(identity, lag).0.is_some_and(|l| l >= 0.0), "{lag}");
    }
    // A first page through Node 1, answered by its Replica; the next, through Node 2, by Node
    // 1's still, as its token names it.
    let whole = answered_by(&nodes[1], ids[1], 20);
    let mut request = query();
    request["page_size"] = json!(5);
    let first = until_some(|| {
        let (status, found) = search(&nodes[1], &request);
        (status == StatusCode::OK && replica_of(&found) == Some(ids[1])).then_some(found)
    });
    request["pagination_token"] = first["pagination_token"].clone();
    let (status, second) = search(&nodes[2], &request);
    assert_eq!(status, StatusCode::OK, "{second}");
    assert_eq!(replica_of(&second), Some(ids[1]), "{second}");
    assert_eq!(
        second["hits"],
        json!(whole["hits"].as_array().unwrap()[5..10])
    );
    // The Primary Replica's Node refuses every probe from now: Node 1's Replica holds no
    // Confirmation within the bound once it passes, nor does Node 2's. The next page through
    // Node 2 passes over both for the Primary Replica, which checks itself by the same rule.
    let refused = metric(identity, SEARCHES_REFUSED).1.unwrap_or(0);
    let saved = refuse_probes(&network, ids[0]);
    std::thread::sleep(BOUND);
    assert!(stale(
        &round(&network, &nodes[1], identity),
        "no Confirmation"
    ));
    request["pagination_token"] = second["pagination_token"].clone();
    let (status, third) = search(&nodes[2], &request);
    assert_eq!(status, StatusCode::OK, "{third}");
    assert_eq!(replica_of(&third), Some(ids[0]), "{third}");
    age_within(&third, BOUND);
    assert_eq!(hits(&third), 5, "{third}");
    assert!(metric(identity, SEARCHES_REFUSED).1.unwrap_or(0) > refused);
    until_some(|| (metric(identity, CONFIRMATION_AGE).0? > BOUND.as_secs_f64()).then_some(()));
    // Confirmed again, Node 1's Replica answers again.
    restore(&network, ids[0], saved);
    answered_by(&nodes[1], ids[1], 20);
}

/// Criterion 2, of Data Replicas (with a Search-only Replica, the test after the next): the Primary
/// Replica cut off alone while the other two Data Replicas elect and acknowledge writes answers
/// no search sent through its Node later than the Freshness bound after the cut, by the test's
/// clock, each search's send time recorded; healed, it answers again.
#[test]
fn a_primary_replica_cut_off_alone_answers_no_search_sent_later_than_the_bound_after_the_cut() {
    let network = InMemoryNetwork::new(0, Faults::default());
    let dirs: Vec<_> = (0..3).map(|_| tempfile::tempdir().unwrap()).collect();
    let (nodes, _, identity) = three(&network, &dirs, (BOUND, 20), |_, _| {});
    let ids: Vec<Uuid> = nodes.iter().map(Node::id).collect();
    // Answered under a Confirmation young enough to answer searches for seconds after the cut.
    until_some(|| {
        let found = answered_by(&nodes[0], ids[0], 20);
        (age_within(&found, BOUND) < 2_500).then_some(())
    });
    let cut = Instant::now();
    for other in &ids[1..] {
        network.partition(&ids[0].to_string(), &other.to_string());
    }
    let sent = std::thread::scope(|s| {
        let searches = s.spawn(|| {
            let mut sent = Vec::new();
            while cut.elapsed() < BOUND * 2 {
                let at = cut.elapsed();
                let (status, found) = search(&nodes[0], &query());
                sent.push((at, status));
                match status {
                    StatusCode::OK => {
                        assert!(at < BOUND, "sent {at:?} after the cut: {found}");
                        assert_eq!(replica_of(&found), Some(ids[0]), "{found}");
                        age_within(&found, BOUND);
                    }
                    StatusCode::SERVICE_UNAVAILABLE => {}
                    status => panic!("{status} {found}"),
                }
            }
            sent
        });
        runtime().block_on(async {
            for i in 20..25 {
                let (status, written) = until_ok(|| put(&nodes[1], i)).await;
                assert_eq!(status, StatusCode::OK, "{written}");
            }
        });
        let elected = (replica_on(&nodes[1], identity).raft().metrics())
            .borrow_watched()
            .clone();
        assert_ne!(elected.current_leader, Some(ids[0].as_u128()));
        searches.join().unwrap()
    });
    eprintln!("searches through the cut-off Node, by send time after the cut: {sent:?}");
    assert!(sent
        .iter()
        .any(|(at, s)| *at < BOUND && *s == StatusCode::OK));
    assert!(sent.iter().any(|(at, _)| *at > BOUND));
    network.heal();
    answered_by(&nodes[0], ids[0], 25);
}

/// Criterion 1 with a Search-only Replica: on 4 Nodes, 3 Data Replicas and 4 Replicas per
/// Shard, the Primary Replica, the other Data Replicas and the Search-only Replica alike answer
/// searches through their Nodes, each under a Confirmation of its own; a later page through
/// another Node goes to the Search-only Replica its token names.
#[test]
fn every_replica_a_search_only_replica_among_them_answers_searches_under_a_confirmation_of_its_own()
{
    let network = InMemoryNetwork::new(0, Faults::default());
    let dirs: Vec<_> = (0..4).map(|_| tempfile::tempdir().unwrap()).collect();
    let (nodes, _, _) = three(&network, &dirs, (BOUND, 20), |_, _| {});
    let ids: Vec<Uuid> = nodes.iter().map(Node::id).collect();
    assert_eq!(search_only_at(&nodes, "fresh"), Some(3));
    for (n, node) in nodes.iter().enumerate() {
        let found = answered_by(node, ids[n], 20);
        let age = age_within(&found, BOUND);
        eprintln!("Node {n}'s Replica answered under a Confirmation {age} ms old");
    }
    let mut request = query();
    request["page_size"] = json!(5);
    let first = until_some(|| {
        let (status, found) = search(&nodes[3], &request);
        (status == StatusCode::OK && replica_of(&found) == Some(ids[3])).then_some(found)
    });
    request["pagination_token"] = first["pagination_token"].clone();
    let (status, second) = search(&nodes[1], &request);
    assert_eq!(status, StatusCode::OK, "{second}");
    assert_eq!(replica_of(&second), Some(ids[3]), "{second}");
    assert_eq!(hits(&second), 5, "{second}");
}

/// Criterion 2 with a Search-only Replica: the Primary Replica and the Search-only Replica cut
/// off together while the other two Data Replicas elect and acknowledge writes. Neither answers
/// a search sent through its Node later than the Freshness bound after the cut, by the test's
/// clock, each search's send time recorded, though the old Primary Replica's heartbeats still
/// reach the Search-only Replica past it; healed, both answer again.
#[test]
fn a_search_only_replica_cut_off_with_its_primary_replica_answers_no_search_sent_later_than_the_bound(
) {
    let network = InMemoryNetwork::new(0, Faults::default());
    let dirs: Vec<_> = (0..4).map(|_| tempfile::tempdir().unwrap()).collect();
    let (nodes, _, identity) = three(&network, &dirs, (BOUND, 20), |_, _| {});
    let ids: Vec<Uuid> = nodes.iter().map(Node::id).collect();
    // Each answered under a Confirmation young enough to answer searches for seconds after it.
    for n in [3, 0] {
        until_some(|| {
            let found = answered_by(&nodes[n], ids[n], 20);
            (age_within(&found, BOUND) < 2_500).then_some(())
        });
    }
    // When each Replication group message reaching the Search-only Replica's Node arrives: past
    // the cut, only the old Primary Replica's.
    let appends = Arc::new(Mutex::new(Vec::new()));
    let seen = Arc::clone(&appends);
    let _ = wrap(&network, ids[3], move |handler| {
        Arc::new(move |request: Vec<u8>| {
            if group_message(&request).as_deref() == Some("Append") {
                seen.lock().unwrap().push(Instant::now());
            }
            handler(request)
        })
    });
    let cut = Instant::now();
    for off in [ids[0], ids[3]] {
        for other in [ids[1], ids[2]] {
            network.partition(&off.to_string(), &other.to_string());
        }
    }
    // Through each Node on a thread of its own: a search refused by every Replica it reaches
    // waits out its deadline for the two it does not.
    let sent = std::thread::scope(|s| {
        let searches = [0, 3].map(|n| {
            let (nodes, ids) = (&nodes, &ids);
            s.spawn(move || {
                let mut sent = Vec::new();
                while cut.elapsed() < BOUND * 2 {
                    let at = cut.elapsed();
                    let (status, found) = search(&nodes[n], &query());
                    let by = replica_of(&found).and_then(|by| ids.iter().position(|i| *i == by));
                    sent.push((n, at, status, by));
                    match status {
                        StatusCode::OK => {
                            assert!(at < BOUND, "sent {at:?} after the cut: {found}");
                            assert!(by == Some(0) || by == Some(3), "{found}");
                            age_within(&found, BOUND);
                        }
                        StatusCode::SERVICE_UNAVAILABLE => {}
                        status => panic!("{status} {found}"),
                    }
                    std::thread::sleep(Duration::from_millis(50));
                }
                sent
            })
        });
        runtime().block_on(async {
            for i in 20..25 {
                let (status, written) = until_ok(|| put(&nodes[1], i)).await;
                assert_eq!(status, StatusCode::OK, "{written}");
            }
        });
        let elected = (replica_on(&nodes[1], identity).raft().metrics())
            .borrow_watched()
            .clone();
        assert_ne!(elected.current_leader, Some(ids[0].as_u128()));
        searches.map(|s| s.join().unwrap()).concat()
    });
    for n in [0, 3] {
        let through = sent.iter().filter(|(m, ..)| *m == n);
        let ok = through.clone().filter(|(.., s, _)| *s == StatusCode::OK);
        let last = ok.clone().map(|(_, at, ..)| *at).max();
        let after: Vec<_> = (through.filter(|(_, at, ..)| *at > BOUND))
            .map(|(_, at, s, _)| (*at, *s))
            .collect();
        eprintln!(
            "through Node {n}: {} answered, the last sent {last:?} after the cut; sent past the bound: {after:?}",
            ok.count()
        );
    }
    for n in [0, 3] {
        let answered = |(m, at, status, by): &(usize, Duration, StatusCode, Option<usize>)| {
            *m == n && *at < BOUND && *status == StatusCode::OK && *by == Some(n)
        };
        assert!(
            sent.iter().any(answered),
            "Node {n}'s Replica never answered"
        );
        assert!(sent.iter().any(|(m, at, _, _)| *m == n && *at > BOUND));
    }
    let late = (appends.lock().unwrap().iter())
        .filter(|at| at.saturating_duration_since(cut) > BOUND)
        .count();
    eprintln!("group messages from the old Primary Replica past the bound: {late}");
    assert!(late > 0, "the old Primary Replica's heartbeats stopped");
    network.heal();
    answered_by(&nodes[3], ids[3], 25);
    answered_by(&nodes[0], ids[0], 25);
}

/// thoth-ng-5eyq.10's criterion 5: a Search-only Replica rebuilt from a Shard snapshot answers
/// no search until a Confirmation covers its view. Running empty under its new Replica
/// incarnation, its Shard snapshot held back, it holds Confirmations it has not applied through
/// and refuses every search round, stale results allowed or not (RS10), while every search
/// through its Node is answered whole by another Replica. Sent its Shard snapshot, it answers.
#[test]
fn a_search_only_replica_rebuilt_from_a_shard_snapshot_answers_no_search_until_a_confirmation_covers_its_view(
) {
    let network = InMemoryNetwork::new(0, Faults::default());
    let dirs: Vec<_> = (0..4).map(|_| tempfile::tempdir().unwrap()).collect();
    // Each Replica builds a Replication checkpoint every 16 entries and keeps 16 behind it, so
    // one rebuilt after 40 writes more is sent a Shard snapshot.
    let retaining = |_: usize, config: &mut Config| {
        config.server.replication_retention = Some((16, 16));
        config.server.snapshot_chunk_bytes = Some(4 << 10);
    };
    let (mut nodes, configs, identity) = three(&network, &dirs, (BOUND, 10), retaining);
    let ids: Vec<Uuid> = nodes.iter().map(Node::id).collect();
    let incarnation = |nodes: &[Node]| {
        let catalog = nodes[0].coordinator.catalog();
        let shard = &catalog.collection(1, "fresh").unwrap().shards[0];
        shard.search_only_replicas[&ids[3]]
    };
    let before = incarnation(&nodes);
    answered_by(&nodes[3], ids[3], 10);
    stop(&network, nodes.pop().unwrap());
    runtime().block_on(async {
        for i in 10..50 {
            let (status, written) = until_ok(|| put(&nodes[i as usize % 3], i)).await;
            assert_eq!(status, StatusCode::OK, "{written}");
        }
    });
    // Each Replica left answers whole from now on: its view never shrinks.
    for (n, node) in nodes.iter().enumerate() {
        answered_by(node, ids[n], 50);
    }
    let collection = Uuid::from_u128(identity.collection_id).to_string();
    let shard = (configs[3]
        .server
        .data_dir
        .join("collections")
        .join(collection))
    .join(format!("shard-{}", identity.shard_id));
    std::fs::remove_dir_all(&shard).unwrap();
    // Back, its Shard snapshot refused until the hold below ends.
    nodes.push(up(&configs[3], &network));
    let saved = wrap(&network, ids[3], |handler| {
        Arc::new(move |request: Vec<u8>| {
            if group_message(&request).as_deref() != Some("SnapshotChunk") {
                return handler(request);
            }
            let mut refused = Vec::new();
            ciborium::into_writer(&Err::<(), _>("held by the test"), &mut refused).unwrap();
            Box::pin(std::future::ready(refused))
        })
    });
    let running = |node: &Node| {
        let running = node.coordinator.groups().running_replicas();
        running
            .into_iter()
            .find(|(i, _)| *i == identity)
            .map(|(_, r)| r)
    };
    let replica = until_some(|| {
        let anew = incarnation(&nodes);
        let r = running(&nodes[3])?;
        let id = r.raft().metrics().borrow_watched().id;
        (anew != before && id == anew.as_u128() && r.freshness().age().is_some()).then_some(r)
    });
    let (held, mut unapplied) = (Instant::now(), 0);
    while held.elapsed() < Duration::from_secs(3) {
        let refused = round(&network, &nodes[3], identity);
        assert!(stale(&refused, ""), "{refused:?}");
        unapplied += usize::from(stale(&refused, "not applied through"));
        // Stale results allowed too (RS10): awaiting its Shard snapshot, it applied nothing.
        let refused = round_as(&network, &nodes[3], identity, true).map(|(age, _)| age);
        assert!(stale(&refused, ""), "{refused:?}");
        let (status, found) = search(&nodes[3], &query());
        assert_eq!(status, StatusCode::OK, "{found}");
        assert_ne!(replica_of(&found), Some(ids[3]), "{found}");
        assert_eq!(hits(&found), 50, "{found}");
        std::thread::sleep(Duration::from_millis(100));
    }
    assert!(unapplied > 0);
    restore(&network, ids[3], saved);
    answered_by(&nodes[3], ids[3], 50);
    assert!(replica.shard().is_some_and(|s| s.generation() >= 1));
}

/// `call` again until it answers 200, for at most 30 seconds: its last answer.
async fn until_ok<F, Fut>(mut call: F) -> (StatusCode, Value)
where
    F: FnMut() -> Fut,
    Fut: std::future::Future<Output = (StatusCode, Value)>,
{
    let start = Instant::now();
    loop {
        let (status, answer) = call().await;
        if status == StatusCode::OK || start.elapsed() > Duration::from_secs(30) {
            return (status, answer);
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

/// `call` again while it answers 503, as a client does, for at most 30 seconds: its last answer.
/// On a loaded machine a write or get on a healthy Primary Replica can outlast what the 4 s
/// request deadline leaves it, and is answered 503, retryable (thoth-ng-5eyq.65).
async fn until_served<F, Fut>(mut call: F) -> (StatusCode, Value)
where
    F: FnMut() -> Fut,
    Fut: std::future::Future<Output = (StatusCode, Value)>,
{
    let start = Instant::now();
    loop {
        let (status, answer) = call().await;
        if status != StatusCode::SERVICE_UNAVAILABLE || start.elapsed() > Duration::from_secs(30) {
            return (status, answer);
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

/// Criteria 3 and 7: a probe's answer arriving later than the bound qualifies nothing, aged
/// from when it was asked, not answered; and a get rests on no Confirmation: a write
/// acknowledged meanwhile, after the last Confirmation that qualifies, is read by a get sent at
/// once through any Node.
#[test]
fn a_confirmation_answered_later_than_the_bound_qualifies_nothing_and_a_get_rests_on_none() {
    let network = InMemoryNetwork::new(0, Faults::default());
    let dirs: Vec<_> = (0..3).map(|_| tempfile::tempdir().unwrap()).collect();
    // A bound short enough for a probe's answer to arrive past it, by half a second, within the
    // 2.5 s a probe waits for its answer, and longer than a probe's round, the next heartbeat.
    let bound = Duration::from_millis(1_500);
    let (nodes, _, identity) = three(&network, &dirs, (bound, 20), |_, _| {});
    let ids: Vec<Uuid> = nodes.iter().map(Node::id).collect();
    answered_by(&nodes[1], ids[1], 20);
    until_some(|| round(&network, &nodes[1], identity).ok());
    // The Primary Replica's Node answers each probe 2 s after it arrived, its round taken.
    let late = Duration::from_secs(2);
    let answered = Arc::new(AtomicU64::new(0));
    let counted = Arc::clone(&answered);
    let saved = wrap(&network, ids[0], move |handler| {
        Arc::new(move |request: Vec<u8>| {
            if !probe(&request) {
                return handler(request);
            }
            let (answer, counted) = (handler(request), Arc::clone(&counted));
            Box::pin(async move {
                let arrived = tokio::time::Instant::now();
                let answer = answer.await;
                tokio::time::sleep_until(arrived + late).await;
                counted.fetch_add(1, Ordering::SeqCst);
                answer
            })
        })
    });
    let held = Instant::now();
    let replica = replica_on(&nodes[1], identity);
    while held.elapsed() < late * 4 {
        if held.elapsed() > bound {
            let refused = round(&network, &nodes[1], identity);
            assert!(stale(&refused, "no Confirmation"), "{refused:?}");
            // A late answer is as old as its probe, never younger than the delay, so the youngest
            // Confirmation held, a late one or one of before the delay kept past the bound for a
            // stale answer to report (RS10), is past the bound.
            let age = replica.freshness().age();
            assert!(age.is_none_or(|a| a >= bound), "{age:?}");
        }
        // A 503 is sent again: it says the call was not served in time, which no late probe
        // answer causes; a get resting on a Confirmation would be refused all the delay long.
        runtime().block_on(async {
            let i = 100 + held.elapsed().as_millis() as u64;
            let (status, written) = until_served(|| put(&nodes[i as usize % 3], i)).await;
            assert_eq!(status, StatusCode::OK, "{written}");
            for node in &nodes {
                let (status, got) = until_served(|| get(node, i)).await;
                assert_eq!(
                    (status, &got["fields"]),
                    (StatusCode::OK, &doc(i)["fields"])
                );
            }
        });
        std::thread::sleep(Duration::from_millis(100));
    }
    assert!(
        answered.load(Ordering::SeqCst) >= 2,
        "no late answer arrived"
    );
    restore(&network, ids[0], saved);
    until_some(|| round(&network, &nodes[1], identity).ok());
}

/// Criterion 4: a restarted Replica holds no Confirmation until a probe it sends since its start
/// succeeds; meanwhile a search through its Node is answered by another Replica.
#[test]
fn a_restarted_replica_answers_no_search_until_a_new_probe_succeeds() {
    let network = InMemoryNetwork::new(0, Faults::default());
    let dirs: Vec<_> = (0..3).map(|_| tempfile::tempdir().unwrap()).collect();
    let (mut nodes, configs, identity) = three(&network, &dirs, (BOUND, 20), |_, _| {});
    let ids: Vec<Uuid> = nodes.iter().map(Node::id).collect();
    answered_by(&nodes[2], ids[2], 20);
    // The Primary Replica's view covers every write too, as a loaded machine's slower indexing
    // may not have it yet, refusing short of its Confirmation (thoth-ng-5eyq.65).
    answered_by(&nodes[0], ids[0], 20);
    let saved = refuse_probes(&network, ids[0]);
    stop(&network, nodes.pop().unwrap());
    nodes.push(up(&configs[2], &network));
    let replica = replica_on(&nodes[2], identity);
    let restarted = Instant::now();
    while restarted.elapsed() < BOUND {
        assert_eq!(replica.freshness().age(), None);
        let refused = round(&network, &nodes[2], identity);
        assert!(stale(&refused, "no Confirmation"), "{refused:?}");
        let (status, found) = search(&nodes[2], &query());
        assert_eq!(status, StatusCode::OK, "{found}");
        assert_ne!(replica_of(&found), Some(ids[2]), "{found}");
        std::thread::sleep(Duration::from_millis(100));
    }
    restore(&network, ids[0], saved);
    answered_by(&nodes[2], ids[2], 20);
    assert!(replica.freshness().age().is_some());
}

/// Criterion 5, indexing held: Node 2 never seals a Pack, so its Segments cover nothing written.
#[test]
fn a_replica_whose_indexing_is_held_answers_under_an_older_confirmation_its_view_covers_until_it_expires(
) {
    held_view(
        |config| config.engine.log.seal_age = Duration::from_secs(3600),
        false,
    );
}

/// Criterion 5, Visibility held: Node 2 runs no visibility worker, so its Visibility generation
/// covers nothing written, while its Segments come to cover all of it.
#[test]
fn a_replica_whose_visibility_is_held_answers_under_an_older_confirmation_its_view_covers_until_it_expires(
) {
    held_view(
        |config| config.engine.visibility.interval = Duration::ZERO,
        true,
    );
}

/// Criterion 5: Node 2's view held by `hold`, its Replica, once a Seq is written past what that
/// view covers, answers under an older Confirmation its view covers, until that expires; its
/// younger ones, ahead of its view, qualify nothing, so it then refuses and a search through its
/// Node is answered by another Replica. With `indexed`, its Segments are seen to cover the write
/// meanwhile, its Visibility generation alone held.
fn held_view(hold: impl Fn(&mut Config), indexed: bool) {
    let network = InMemoryNetwork::new(0, Faults::default());
    let dirs: Vec<_> = (0..3).map(|_| tempfile::tempdir().unwrap()).collect();
    // A long bound, so that the write and the search after it fit well within it, however
    // loaded the machine.
    let bound = Duration::from_secs(10);
    let held = |i: usize, config: &mut Config| {
        if i == 2 {
            hold(config);
        }
    };
    let (nodes, _, identity) = three(&network, &dirs, (bound, 0), held);
    let ids: Vec<Uuid> = nodes.iter().map(Node::id).collect();
    // Answered under a Confirmation young enough to stay within the bound past the write.
    until_some(|| {
        let found = answered_by(&nodes[2], ids[2], 0);
        (age_within(&found, bound) < 3_000).then_some(())
    });
    let refused = metric(identity, SEARCHES_REFUSED).1.unwrap_or(0);
    let written = Instant::now();
    let (status, answer) = runtime().block_on(put(&nodes[0], 0));
    assert_eq!(status, StatusCode::OK, "{answer}");
    // Under a Confirmation asked for before the write, which maps to a Seq its view covers.
    let (status, found) = search(&nodes[2], &query());
    assert_eq!(status, StatusCode::OK, "{found}");
    if replica_of(&found) != Some(ids[2]) {
        let refused = round(&network, &nodes[2], identity);
        let age = replica_on(&nodes[2], identity).freshness().age();
        let since = written.elapsed();
        panic!("{found}: Node 2's round {refused:?}, its youngest Confirmation {age:?} old, {since:?} after the write");
    }
    assert_eq!(hits(&found), 0, "{found}");
    age_within(&found, bound);
    let replica = replica_on(&nodes[2], identity);
    if indexed {
        let shard = replica.shard().expect("its Shard");
        let applied = until_some(|| shard.applied().map(|a| a.seq).filter(|s| *s > 0));
        let view = || shard.pin().manifest().clone();
        until_some(|| (view().segment_coverage() >= applied).then_some(()));
        let visible = view().derived_checkpoints.visibility_seq;
        assert!(
            visible < applied,
            "Visibility not held: {visible} of {applied}"
        );
    }
    // Once that expires, it refuses, though it holds Confirmations younger than the bound.
    std::thread::sleep(bound.saturating_sub(written.elapsed()));
    let refused_now = round(&network, &nodes[2], identity);
    assert!(stale(&refused_now, "short of Seq"), "{refused_now:?}");
    assert!(replica.freshness().age().is_some_and(|a| a < bound));
    let found = answered_by(&nodes[2], ids[0], 1);
    age_within(&found, bound);
    assert!(metric(identity, SEARCHES_REFUSED).1.unwrap_or(0) > refused);
}

/// A Replica that holds no Confirmation within the bound refuses a search before its round,
/// doing none of its work, through the transport and on the routing Node alike: of a vector
/// search's page whose token names Node 2's Replica, sent through Node 1, while neither holds a
/// Confirmation, the Primary Replica's round alone runs the vector clause. (The only vector
/// searches of this process's tests.)
#[test]
fn a_replica_holding_no_confirmation_refuses_a_search_before_its_round() {
    let network = InMemoryNetwork::new(0, Faults::default());
    let dirs: Vec<_> = (0..3).map(|_| tempfile::tempdir().unwrap()).collect();
    let (nodes, _, _) = three(&network, &dirs, (BOUND, 0), |_, _| {});
    let ids: Vec<Uuid> = nodes.iter().map(Node::id).collect();
    let fields = json!({ "embedding": { "vector": { "dims": 2, "metric": "l2" } } });
    let identity = create(&nodes, "vectors", fields);
    runtime().block_on(async {
        for i in 0..10 {
            let path = format!("{COLLECTIONS}/vectors/documents/v-{i}");
            let body = json!({ "vectors": { "embedding": [1.0, i as f64] } }).to_string();
            let put = || call(&nodes[0].api, "PUT", &path, &body);
            let (status, written) = until_served(put).await;
            assert_eq!(status, StatusCode::OK, "{written}");
        }
    });
    let search = |node: &Node, request: &Value| {
        let path = format!("{COLLECTIONS}/vectors/search");
        runtime().block_on(call(&node.api, "POST", &path, &request.to_string()))
    };
    let mut request = json!({ "vector": { "field": "embedding", "values": [1.0, 0.0] },
        "top_k": 10, "page_size": 5 });
    let first = until_some(|| {
        let (status, found) = search(&nodes[2], &request);
        let by_2 = status == StatusCode::OK && replica_of(&found) == Some(ids[2]);
        (by_2 && hits(&found) == 5).then_some(found)
    });
    let saved = refuse_probes(&network, ids[0]);
    for node in &nodes[1..] {
        until_some(|| stale(&round(&network, node, identity), "no Confirmation").then_some(()));
    }
    let vector_clauses = || {
        let snapshot = global_telemetry().snapshot();
        snapshot
            .counter(CLAUSES, &[("clause", "vector")])
            .unwrap_or(0)
    };
    // A round of an earlier search, given up as a loaded machine slows it, ends first.
    let mut last = vector_clauses();
    until_some(|| {
        std::thread::sleep(Duration::from_secs(1));
        let now = vector_clauses();
        std::mem::replace(&mut last, now).eq(&now).then_some(())
    });
    // The rounds the Primary Replica's Node is sent: one, or more where a loaded machine has a
    // round outlast its bound and run again.
    let sent = Arc::new(AtomicU64::new(0));
    let counted = Arc::clone(&sent);
    wrap(&network, ids[0], move |handler| {
        Arc::new(move |request: Vec<u8>| {
            if shard_op(&request).as_deref() == Some("Search") {
                counted.fetch_add(1, Ordering::SeqCst);
            }
            handler(request)
        })
    });
    let before = vector_clauses();
    request["pagination_token"] = first["pagination_token"].clone();
    let (status, second) = search(&nodes[1], &request);
    assert_eq!(status, StatusCode::OK, "{second}");
    assert_eq!(replica_of(&second), Some(ids[0]), "{second}");
    assert_eq!(hits(&second), 5, "{second}");
    // Each runs the vector clause once, a round given up among them once it ends.
    let sent = sent.load(Ordering::SeqCst);
    until_some(|| (vector_clauses() - before >= sent).then_some(()));
    assert_eq!(
        (vector_clauses() - before, sent > 0),
        (sent, true),
        "vector clauses run"
    );
    restore(&network, ids[0], saved);
}

/// The variant of a probe's answer `answer`: `Confirmed` or `Refused`, or what refused it.
fn probe_answer(answer: &[u8]) -> String {
    use ciborium::Value;
    let decoded = ciborium::from_reader::<Value, _>(answer).expect("an answer");
    let ok = decoded
        .as_map()
        .and_then(|m| m.first())
        .filter(|(k, _)| k.as_text() == Some("Ok"));
    match ok.and_then(|(_, v)| v.as_map()?.first()?.0.as_text()) {
        Some(variant) => variant.to_owned(),
        None => format!("{decoded:?}"),
    }
}

/// A Primary Replica's Node stopped while the other Replicas' probes wait on it for its round
/// lets go of its data directory as it stops, and opens again at once. A probe is served on the
/// Primary Replica's Node's own runtime, which its stop ends, not on the asking Node's, where
/// the probe's wait would hold the Replica, its Shard and its Engine until it ended.
#[test]
fn a_primary_replica_s_node_stopped_while_probes_wait_on_it_opens_again_at_once() {
    let network = InMemoryNetwork::new(0, Faults::default());
    let dirs: Vec<_> = (0..3).map(|_| tempfile::tempdir().unwrap()).collect();
    let (mut nodes, configs, identity) = three(&network, &dirs, (BOUND, 0), |_, _| {});
    let ids: Vec<Uuid> = nodes.iter().map(Node::id).collect();
    answered_by(&nodes[1], ids[1], 0);
    // The others take each heartbeat 2 s late: every probe waiting at the Primary Replica for
    // a round sent after it arrived waits out its own 2 s.
    for other in &ids[1..] {
        let _ = wrap(&network, *other, |handler| {
            Arc::new(move |request: Vec<u8>| {
                let late = group_message(&request).as_deref() == Some("Append");
                let answer = handler(request);
                Box::pin(async move {
                    if late {
                        tokio::time::sleep(Duration::from_secs(2)).await;
                    }
                    answer.await
                })
            })
        });
    }
    std::thread::sleep(Duration::from_millis(500));
    stop(&network, nodes.remove(0));
    nodes.insert(0, up(&configs[0], &network));
    replica_on(&nodes[0], identity);
}

/// The Primary Replica serves one probe in flight per Replica asking and Shard: the same probe
/// sent twice at once, the second is refused while the first waits for its round, so a Replica
/// holds at most one pending read at the Primary Replica. And once every Replica stops, the
/// metrics of their freshness read none held and no lag, not the last values set.
#[test]
fn a_primary_replica_serves_one_probe_in_flight_per_replica_and_metrics_reset_once_replicas_stop() {
    let network = InMemoryNetwork::new(0, Faults::default());
    let dirs: Vec<_> = (0..3).map(|_| tempfile::tempdir().unwrap()).collect();
    let (nodes, _, identity) = three(&network, &dirs, (BOUND, 0), |_, _| {});
    let ids: Vec<Uuid> = nodes.iter().map(Node::id).collect();
    let answers = Arc::new(Mutex::new(Vec::new()));
    let kept = Arc::clone(&answers);
    let saved = wrap(&network, ids[0], move |handler| {
        Arc::new(move |request: Vec<u8>| {
            if !probe(&request) {
                return handler(request);
            }
            let (first, again) = (handler(request.clone()), handler(request));
            let kept = Arc::clone(&kept);
            Box::pin(async move {
                let (first, again) = tokio::join!(first, again);
                let pair = (probe_answer(&first), probe_answer(&again));
                kept.lock().unwrap().push(pair);
                first
            })
        })
    });
    let pairs = until_some(|| {
        let answers = answers.lock().unwrap();
        (answers.len() >= 6).then(|| answers.clone())
    });
    restore(&network, ids[0], saved);
    assert!(
        pairs.iter().all(|(_, again)| again == "Refused"),
        "{pairs:?}"
    );
    assert!(
        pairs.iter().any(|(first, _)| first == "Confirmed"),
        "{pairs:?}"
    );
    // The metrics every Replica of the Shard set, held, once all three stop.
    until_some(|| (metric(identity, CONFIRMATION_AGE).0? <= BOUND.as_secs_f64()).then_some(()));
    for node in nodes {
        stop(&network, node);
    }
    until_some(|| {
        let lags = [
            COMMITTED_APPLIED_LAG,
            APPLIED_INDEXED_LAG,
            APPLIED_VISIBLE_LAG,
        ];
        let none = lags.iter().all(|lag| metric(identity, lag).0 == Some(0.0));
        (none && metric(identity, CONFIRMATION_AGE).0 == Some(f64::INFINITY)).then_some(())
    });
}

/// Criterion 10 and the cost of a search on a replicated Shard, at the default bound, probe
/// interval and clock margin: probe messages per second for an idle Shard and their latency at
/// the Primary Replica's Node, then search latency on a Shard of three Data Replicas and on one
/// of one copy, both answered on the Node searched, one at a time and 64 in flight.
#[test]
#[ignore = "a measurement, by hand: cargo test --release -p thoth-server --test freshness measure -- --ignored --nocapture"]
fn measure_probes_and_search_latency() {
    const DOCS: u64 = 1000;
    let network = InMemoryNetwork::new(0, Faults::default());
    let dirs: Vec<_> = (0..3).map(|_| tempfile::tempdir().unwrap()).collect();
    let defaults = |_: usize, config: &mut Config| {
        let d = thoth_server::config::ServerConfig::default();
        config.server.search_freshness_bound = d.search_freshness_bound;
        config.server.search_probe_interval = d.search_probe_interval;
        config.server.search_clock_margin = d.search_clock_margin;
        config.server.freshness_clock_offset = Duration::ZERO;
        config.server.request_deadline = Duration::from_secs(30);
    };
    let (nodes, _, _) = three(&network, &dirs, (BOUND, 0), defaults);
    let ids: Vec<Uuid> = nodes.iter().map(Node::id).collect();
    // The idle Shard's probes and Replication heartbeats (its only AppendEntries, any a probe's
    // Read barrier forces among them), each answered, counted where they arrive; the probes timed
    // at the Primary Replica's Node.
    let (probes, heartbeats, latencies) = (
        Arc::new(AtomicU64::new(0)),
        Arc::new(AtomicU64::new(0)),
        Arc::new(Mutex::new(Vec::new())),
    );
    for id in &ids {
        let (probes, latencies) = (Arc::clone(&probes), Arc::clone(&latencies));
        let heartbeats = Arc::clone(&heartbeats);
        wrap(&network, *id, move |handler| {
            Arc::new(move |request: Vec<u8>| {
                match group_message(&request).as_deref() {
                    Some("Probe") => {}
                    Some("Append") => {
                        heartbeats.fetch_add(1, Ordering::Relaxed);
                        return handler(request);
                    }
                    _ => return handler(request),
                }
                probes.fetch_add(1, Ordering::Relaxed);
                let start = Instant::now();
                let (answer, latencies) = (handler(request), Arc::clone(&latencies));
                Box::pin(async move {
                    let answer = answer.await;
                    latencies.lock().unwrap().push(start.elapsed());
                    answer
                })
            })
        });
    }
    std::thread::sleep(Duration::from_secs(3));
    let over = Duration::from_secs(20);
    let counts = || {
        let count = |c: &AtomicU64| c.load(Ordering::Relaxed);
        (count(&probes), count(&heartbeats))
    };
    let (probed, beat) = counts();
    latencies.lock().unwrap().clear();
    std::thread::sleep(over);
    let rate = |n: u64| n as f64 / over.as_secs_f64();
    let (sent, heard) = (rate(counts().0 - probed), rate(counts().1 - beat));
    let mut timed = latencies.lock().unwrap().clone();
    timed.sort();
    let at = |q: f64| timed[((timed.len() - 1) as f64 * q) as usize];
    eprintln!(
        "an idle Shard of 3 Data Replicas: {sent:.2} probes/s and {heard:.2} heartbeats/s, each answered: {:.2} messages/s; probe latency at the Primary Replica's Node p50 {:?} p99 {:?} max {:?} ({} probes)",
        sent + heard,
        at(0.5),
        at(0.99),
        at(1.0),
        timed.len()
    );
    // A Collection of one copy beside it, searched through the Node holding it.
    let decl = json!({ "name": "one", "shards": 1, "fields": { "title": { "text": {} } } });
    let body = decl.to_string();
    let (status, created) = runtime().block_on(call(&nodes[0].api, "POST", COLLECTIONS, &body));
    assert_eq!(status, StatusCode::CREATED, "{created}");
    let one = until_some(|| {
        let catalog = nodes[0].coordinator.catalog();
        catalog.collection(1, "one")?.shards[0]
            .in_sync
            .first()
            .copied()
    });
    let n = ids.iter().position(|id| *id == one).unwrap();
    runtime().block_on(async {
        for collection in ["fresh", "one"] {
            for i in 0..DOCS {
                let path = format!("{COLLECTIONS}/{collection}/documents/pk-{i}");
                let body = doc(i).to_string();
                let (status, written) = call(&nodes[i as usize % 3].api, "PUT", &path, &body).await;
                assert_eq!(status, StatusCode::OK, "{written}");
            }
        }
    });
    let request = json!({ "text": { "query": "replicated search" }, "top_k": 10 }).to_string();
    for collection in ["fresh", "one"] {
        let path = format!("{COLLECTIONS}/{collection}/search");
        until_some(|| {
            let (status, found) = runtime().block_on(call(&nodes[n].api, "POST", &path, &request));
            let f = &found["freshness"][0];
            let complete = f["indexed_seq"] == f["committed_seq"];
            (status == StatusCode::OK && complete && hits(&found) == 10).then_some(())
        });
    }
    let rt = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
        .unwrap();
    for (collection, in_flight, each) in [
        ("fresh", 1, 500),
        ("one", 1, 500),
        ("fresh", 64, 20),
        ("one", 64, 20),
    ] {
        let path = format!("{COLLECTIONS}/{collection}/search");
        let started = Instant::now();
        let tasks: Vec<_> = (0..in_flight)
            .map(|_| {
                let (api, path, request) = (nodes[n].api.clone(), path.clone(), request.clone());
                rt.spawn(async move {
                    let mut timed = Vec::new();
                    for _ in 0..each {
                        let start = Instant::now();
                        let (status, found) = call(&api, "POST", &path, &request).await;
                        assert_eq!(status, StatusCode::OK, "{found}");
                        timed.push(start.elapsed());
                    }
                    timed
                })
            })
            .collect();
        let mut timed: Vec<Duration> = rt.block_on(async {
            let mut all = Vec::new();
            for task in tasks {
                all.extend(task.await.unwrap());
            }
            all
        });
        let took = started.elapsed();
        timed.sort();
        let at = |q: f64| timed[((timed.len() - 1) as f64 * q) as usize];
        let copies = match collection {
            "one" => "one copy",
            _ => "3 Data Replicas",
        };
        eprintln!(
            "{collection} ({copies}), {in_flight} in flight: p50 {:?} p99 {:?}, {:.0} searches/s",
            at(0.5),
            at(0.99),
            timed.len() as f64 / took.as_secs_f64()
        );
    }
}

/// The search [`query`] with each of `options` set: `allow_stale`, `allow_partial`.
fn asking(options: &[&str]) -> Value {
    let mut request = query();
    for option in options {
        request[*option] = json!(true);
    }
    request
}

/// `request`, a search through `node`, refused retryably: 503 `shard_unavailable`, within the
/// request deadline (4 s); with `Retry-After`, saying why, if `refused` (when given), a Replica
/// of the Shard that fails it having refused as not fresh, where a Shard none of whose Replicas
/// is reached says nothing more (RT2).
fn refused_retryably(node: &Node, request: &Value, refused: Option<bool>) {
    let path = format!("{COLLECTIONS}/fresh/search");
    let (sent, body) = (Instant::now(), request.to_string());
    let (status, headers, found) = runtime().block_on(send(&node.api, "POST", &path, &[], &body));
    assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE, "{found}");
    assert_eq!(found["error"]["code"], "shard_unavailable", "{found}");
    assert!(
        sent.elapsed() < Duration::from_secs(4),
        "{:?}",
        sent.elapsed()
    );
    if let Some(refused) = refused {
        let message = found["error"]["message"].as_str().unwrap();
        assert_eq!(message.contains("Freshness bound"), refused, "{found}");
        assert_eq!(headers.contains_key("retry-after"), refused, "{headers:?}");
    }
}

/// The entry of `found`'s `member` (`freshness`, `failover`) for Shard `shard`.
fn of_shard<'a>(found: &'a Value, member: &str, shard: u32) -> &'a Value {
    let entries = found[member]
        .as_array()
        .map(Vec::as_slice)
        .unwrap_or_default();
    let entry = entries.iter().find(|f| f["shard"] == shard);
    entry.unwrap_or_else(|| panic!("no {member} of Shard {shard} in {found}"))
}

/// That `found` is flagged `failover` for Shard `shard` alone, answered by Node `by`'s Replica,
/// as RS10 states it: the age of a Confirmation past the bound less the clock margin, none in the
/// Shard's `freshness`, and its Seqs as `freshness` has them.
fn failover_by(found: &Value, shard: u32, by: Uuid) {
    let flagged = found["failover"].as_array().expect("flagged");
    assert_eq!(flagged.len(), 1, "{found}");
    let (entry, f) = (&flagged[0], of_shard(found, "freshness", shard));
    assert_eq!(entry["shard"], json!(shard), "{found}");
    assert_eq!(entry["replica"], json!(by), "{found}");
    let age = entry["confirmation_age_ms"].as_u64().expect("an age");
    assert!(age > (BOUND - CLOCK_MARGIN).as_millis() as u64, "{found}");
    assert!(f.get("confirmation_age_ms").is_none(), "{found}");
    for (seq, of) in [
        ("applied_seq", "committed_seq"),
        ("indexed_seq", "indexed_seq"),
        ("visibility_seq", "visibility_seq"),
    ] {
        assert_eq!(entry[seq], f[of], "{found}");
    }
}

/// The Primary keys of `found`'s hits of Shard `shard`.
fn pks_of(found: &Value, shard: u32) -> Vec<String> {
    let hits = found["hits"].as_array().unwrap().iter();
    let of = hits.filter(|h| h["shard"] == shard);
    of.map(|h| h["pk"].as_str().unwrap().to_owned()).collect()
}

/// Cuts each of `off` off from every other of `ids`, both ways.
fn cut_off(network: &InMemoryNetwork, ids: &[Uuid], off: &[Uuid]) {
    for x in off {
        for other in ids.iter().filter(|o| *o != x) {
            network.partition(&x.to_string(), &other.to_string());
        }
    }
}

/// A search allowing stale results through `node` again until answered whole, `n` hits, flagged
/// for no Shard, each by Node `by`'s Replica: how long after `since` that was.
fn unflagged_again(node: &Node, by: Uuid, n: usize, since: Instant) -> Duration {
    until_some(|| {
        let (status, found) = search(node, &asking(&["allow_stale"]));
        let whole = status == StatusCode::OK && hits(&found) == n;
        let by = found["freshness"]
            .as_array()?
            .iter()
            .all(|f| f["replica"] == json!(by));
        (whole && by && found["failover"] == json!([])).then(|| since.elapsed())
    })
}

/// Four Nodes configured by [`node_config`] then `tune(i, ..)`, joined to Node 0, and a Collection
/// `fresh` of two Shards of 3 Data Replicas each, no Search-only Replica, holding `docs`
/// documents: the Nodes and the Collection.
fn two_shards(
    network: &Arc<InMemoryNetwork>,
    dirs: &[tempfile::TempDir],
    docs: u64,
    tune: impl Fn(usize, &mut Config),
) -> (Vec<Node>, Collection) {
    global_telemetry();
    let configs: Vec<Config> = (dirs.iter().enumerate())
        .map(|(i, d)| {
            let mut config = node_config(d.path(), i, BOUND);
            tune(i, &mut config);
            config
        })
        .collect();
    let nodes: Vec<Node> = configs.iter().map(|c| up(c, network)).collect();
    for node in &nodes[1..] {
        runtime()
            .block_on(node.coordinator.join(nodes[0].id().to_string()))
            .unwrap();
    }
    let decl = json!({ "name": "fresh", "shards": 2, "data_replicas": 3,
        "fields": { "title": { "text": {} } } });
    created(&nodes, &decl);
    let c = until_some(|| {
        let read: Option<Vec<Collection>> = (nodes.iter())
            .map(|n| n.coordinator.catalog().collection(1, "fresh").cloned())
            .collect();
        read?.pop()
    });
    runtime().block_on(async {
        for i in 0..docs {
            let (status, written) = until_ok(|| put(&nodes[i as usize % 4], i)).await;
            assert_eq!(status, StatusCode::OK, "{written}");
        }
    });
    (nodes, c)
}

/// Waits until each Replica of every Shard of `c` has indexed and made visible all any Replica
/// of its Shard applied, and holds a Confirmation its view covers: whichever Replica a search goes
/// to finds every write, where RS9 lets one answer under an older Confirmation its view covers
/// (thoth-ng-5eyq.86), and answers fresh, where one that just started holds none until a probe
/// is answered, up to a heartbeat later (thoth-ng-5eyq.103).
fn covered(nodes: &[Node], c: &Collection) {
    for (at, shard) in c.shards.iter().enumerate() {
        let replicas: Vec<_> = (shard.replicas().iter())
            .map(|r| nodes.iter().find(|n| n.id() == *r).unwrap())
            .map(|n| replica_on(n, c.identity(at)))
            .map(|r| (r.shard().expect("its Shard"), r))
            .collect();
        until_some(|| {
            let applied = replicas.iter().map(|(s, _)| s.applied());
            let applied = applied.map(|a| a.map_or(0, |a| a.seq)).max()?;
            let covered = replicas.iter().all(|(s, r)| {
                let view = s.search_view();
                let m = view.manifest();
                let (indexed, visible) =
                    (m.segment_coverage(), m.derived_checkpoints.visibility_seq);
                let covers = indexed.min(visible);
                let confirmed = (r.freshness()).covered_age(s.applied(), s.generation(), covers);
                covers >= applied && confirmed.is_some()
            });
            covered.then_some(())
        });
    }
}

/// thoth-ng-5eyq.12, criteria 1, 3 and 4: two of Shard `s`'s three Data Replicas cut off, the
/// third, `a`, answers searches through its Node unflagged until its Confirmations pass the
/// Freshness bound. Then a search answers by its policy: by default 503, retryable; with
/// `allow_partial` from the other Shard alone, saying so; with `allow_stale` whole, at once, not
/// at the request deadline, `s` flagged `failover` with the age of `a`'s youngest Confirmation its
/// view covers and its Seqs applied, indexed and visible, and its pages through another Node go
/// back to `a`, stale through the transport. A get of a document of `s` fails retryably. Healed,
/// `a`'s answers are unflagged again once its next probe succeeds: the time it takes is printed.
#[test]
fn with_a_shard_s_majority_cut_off_a_search_answers_unflagged_until_the_bound_then_by_its_policy() {
    let network = InMemoryNetwork::new(0, Faults::default());
    let dirs: Vec<_> = (0..4).map(|_| tempfile::tempdir().unwrap()).collect();
    let (nodes, c) = two_shards(&network, &dirs, 20, |_, _| {});
    let ids: Vec<Uuid> = nodes.iter().map(Node::id).collect();
    let at = |id: &Uuid| ids.iter().position(|i| i == id).unwrap();
    // `s` loses its majority and `t` keeps one: two of `s`'s Data Replicas cut off, one of them
    // `t`'s too, and `a`, the third, holds `t`'s.
    let replicas = |s: usize| c.shards[s].replicas();
    let (s, off, a) = (0..2)
        .flat_map(|s| replicas(s).into_iter().map(move |a| (s, a)))
        .map(|(s, a)| {
            let off: Vec<Uuid> = replicas(s).into_iter().filter(|x| *x != a).collect();
            (s, off, a)
        })
        .find(|(s, off, a)| {
            let t = replicas(1 - s);
            t.contains(a) && t.iter().filter(|x| !off.contains(x)).count() == 2
        })
        .expect("a placement");
    let t = 1 - s;
    let (sid, tid) = (c.shards[s].shard_id, c.shards[t].shard_id);
    let z = *ids.iter().find(|i| !off.contains(i) && **i != a).unwrap();
    hand_to(&nodes, at(&a), c.identity(t));
    // `a` answers both Shards, whole, under Confirmations young enough to last past the cut.
    let through = &nodes[at(&a)];
    let whole = until_some(|| {
        let (status, found) = search(through, &query());
        let young = (found["freshness"].as_array()?.iter()).all(|f| {
            f["replica"] == json!(a)
                && f["confirmation_age_ms"]
                    .as_u64()
                    .is_some_and(|ms| ms < 2_000)
        });
        (status == StatusCode::OK && hits(&found) == 20 && young).then_some(found)
    });
    let (in_s, in_t) = (pks_of(&whole, sid), pks_of(&whole, tid));
    let cut = Instant::now();
    cut_off(&network, &ids, &off);
    let (status, found) = search(through, &asking(&["allow_stale"]));
    assert!(
        cut.elapsed() < Duration::from_secs(2),
        "{:?}",
        cut.elapsed()
    );
    assert_eq!((status, hits(&found)), (StatusCode::OK, 20), "{found}");
    assert_eq!(found["failover"], json!([]), "{found}");
    for f in found["freshness"].as_array().unwrap() {
        assert!(
            f["confirmation_age_ms"]
                .as_u64()
                .is_some_and(|ms| ms <= BOUND.as_millis() as u64),
            "{f}"
        );
    }
    // Past the bound.
    std::thread::sleep(BOUND.saturating_sub(cut.elapsed()));
    let s_round = || round(&network, through, c.identity(s));
    until_some(|| stale(&s_round(), "Freshness bound").then_some(()));
    // Criterion 3: a get of a document of `s` fails retryably, one of `t` is answered.
    let get_path = |pk: &str| format!("{COLLECTIONS}/fresh/documents/{pk}");
    let of_s = get_path(&in_s[0]);
    let (status, headers, got) = runtime().block_on(send(&through.api, "GET", &of_s, &[], ""));
    assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE, "{got}");
    assert!(headers.contains_key("retry-after"), "{headers:?}");
    let (status, got) = runtime().block_on(call(&through.api, "GET", &get_path(&in_t[0]), ""));
    assert_eq!(status, StatusCode::OK, "{got}");
    // By default: 503.
    refused_retryably(through, &query(), Some(true));
    // With `allow_partial`: `t` alone, saying so.
    let (status, found) = search(through, &asking(&["allow_partial"]));
    assert_eq!(status, StatusCode::OK, "{found}");
    assert_eq!(found["partial"], json!(true), "{found}");
    let coverage = json!({ "shards_answered": 1, "shards_total": 2 });
    assert_eq!(found["coverage"], coverage, "{found}");
    assert_eq!(found["freshness"].as_array().unwrap().len(), 1, "{found}");
    assert_eq!(
        (pks_of(&found, tid), hits(&found)),
        (in_t.clone(), in_t.len())
    );
    assert!(found.get("failover").is_none(), "{found}");
    // With `allow_stale`: whole, `s` flagged, at once.
    let sent = Instant::now();
    let (status, stale_whole) = search(through, &asking(&["allow_stale"]));
    let took = sent.elapsed();
    assert_eq!(
        (status, hits(&stale_whole)),
        (StatusCode::OK, 20),
        "{stale_whole}"
    );
    assert!(took < Duration::from_secs(2), "{took:?}");
    failover_by(&stale_whole, sid, a);
    let f = of_shard(&stale_whole, "freshness", tid);
    assert!(
        f["confirmation_age_ms"]
            .as_u64()
            .is_some_and(|ms| ms <= BOUND.as_millis() as u64),
        "{f}"
    );
    eprintln!("answered stale in {took:?}: {}", stale_whole["failover"]);
    // With both: whole, `s` flagged, not partial.
    let (status, found) = search(through, &asking(&["allow_stale", "allow_partial"]));
    assert_eq!((status, hits(&found)), (StatusCode::OK, 20), "{found}");
    assert_eq!(found["partial"], json!(false), "{found}");
    failover_by(&found, sid, a);
    // Pages: the second through `z`, which holds no Replica of `s`, goes back to `a`.
    let mut request = asking(&["allow_stale"]);
    request["page_size"] = json!(5);
    let (status, first) = search(through, &request);
    assert_eq!(status, StatusCode::OK, "{first}");
    let ranked = stale_whole["hits"].as_array().unwrap();
    assert_eq!(first["hits"], json!(ranked[..5]));
    request["pagination_token"] = first["pagination_token"].clone();
    let (status, second) = search(&nodes[at(&z)], &request);
    assert_eq!(status, StatusCode::OK, "{second}");
    assert_eq!(second["hits"], json!(ranked[5..10]));
    failover_by(&second, sid, a);
    // Criterion 4: healed, unflagged once `a`'s next probe succeeds.
    network.heal();
    let resumed = unflagged_again(through, a, 20, Instant::now());
    eprintln!("the majority back, a complete unflagged search {resumed:?} after");
}

/// thoth-ng-5eyq.12, criteria 1 and 4 with a Search-only Replica, and a Replica that may answer
/// fresh preferred: on 4 Nodes, 3 Data Replicas and a Search-only Replica. With probes refused at
/// the Primary Replica, past the bound only it, asking itself, may answer fresh: a search allowing
/// stale results through the Search-only Replica's Node is answered by it, unflagged. A round
/// naming a Shard the Node does not hold is refused, stale allowed or not. Then the two other
/// Data Replicas cut off: past the bound, a search allowing stale results through the Search-only
/// Replica's Node is answered by it, flagged `failover`, and a page through the Primary Replica's
/// Node goes back to it, stale through the transport; healed, it answers unflagged again.
#[test]
fn a_search_only_replica_answers_stale_flagged_failover_once_no_replica_may_answer_fresh() {
    let network = InMemoryNetwork::new(0, Faults::default());
    let dirs: Vec<_> = (0..4).map(|_| tempfile::tempdir().unwrap()).collect();
    let (nodes, _, identity) = three(&network, &dirs, (BOUND, 20), |_, _| {});
    let ids: Vec<Uuid> = nodes.iter().map(Node::id).collect();
    assert_eq!(search_only_at(&nodes, "fresh"), Some(3));
    answered_by(&nodes[3], ids[3], 20);
    // The Primary Replica's view covers every write too, as a loaded machine's slower indexing
    // may not have it yet, refusing short of its Confirmation (thoth-ng-5eyq.65).
    answered_by(&nodes[0], ids[0], 20);
    let saved = refuse_probes(&network, ids[0]);
    for node in &nodes[1..] {
        until_some(|| stale(&round(&network, node, identity), "no Confirmation").then_some(()));
    }
    // Through each Node, its Replica and others refusing first, as each search's seed has it.
    for _ in 0..3 {
        for node in &nodes[1..] {
            let (status, found) = search(node, &asking(&["allow_stale"]));
            assert_eq!((status, hits(&found)), (StatusCode::OK, 20), "{found}");
            assert_eq!(replica_of(&found), Some(ids[0]), "{found}");
            assert_eq!(found["failover"], json!([]), "{found}");
            age_within(&found, BOUND);
        }
    }
    // Asked directly, stale allowed, it answers stale; a Shard of no Collection it holds, never.
    let (age, failover) = round_as(&network, &nodes[3], identity, true).unwrap();
    assert!(failover && age > Some((BOUND - CLOCK_MARGIN).as_millis() as u64));
    let other = ShardIdentity {
        collection_id: identity.collection_id ^ 1,
        ..identity
    };
    let refused = round_as(&network, &nodes[3], other, true);
    assert!(refused.is_err(), "{refused:?}");
    restore(&network, ids[0], saved);
    answered_by(&nodes[3], ids[3], 20);
    let cut = Instant::now();
    cut_off(&network, &ids, &ids[1..3]);
    std::thread::sleep(BOUND.saturating_sub(cut.elapsed()));
    for n in [0, 3] {
        let refused = || round(&network, &nodes[n], identity);
        until_some(|| stale(&refused(), "Freshness bound").then_some(()));
    }
    refused_retryably(&nodes[3], &query(), Some(true));
    let (status, whole) = search(&nodes[3], &asking(&["allow_stale"]));
    assert_eq!((status, hits(&whole)), (StatusCode::OK, 20), "{whole}");
    failover_by(&whole, identity.shard_id, ids[3]);
    let mut request = asking(&["allow_stale"]);
    request["page_size"] = json!(5);
    let (status, first) = search(&nodes[3], &request);
    assert_eq!(status, StatusCode::OK, "{first}");
    request["pagination_token"] = first["pagination_token"].clone();
    let (status, second) = search(&nodes[0], &request);
    assert_eq!(status, StatusCode::OK, "{second}");
    let ranked = whole["hits"].as_array().unwrap();
    assert_eq!(second["hits"], json!(ranked[5..10]));
    failover_by(&second, identity.shard_id, ids[3]);
    network.heal();
    let resumed = unflagged_again(&nodes[3], ids[3], 20, Instant::now());
    eprintln!("the majority back, a complete unflagged search {resumed:?} after");
}

/// thoth-ng-5eyq.12, criterion 5: every Replica of Shard `s` out of reach of Node `d`, which holds
/// none of it: `s` adds nothing to a search through `d`, stale results allowed or not. By default
/// the search answers 503, retryable, and with `allow_partial` it answers from `t` alone, saying
/// so, `t` flagged `failover` as `d`'s Replica of it, alone too, passed the bound.
#[test]
fn a_shard_none_of_whose_replicas_is_reached_adds_nothing_even_with_stale_results_allowed() {
    let network = InMemoryNetwork::new(0, Faults::default());
    let dirs: Vec<_> = (0..4).map(|_| tempfile::tempdir().unwrap()).collect();
    let (nodes, c) = two_shards(&network, &dirs, 20, |_, _| {});
    covered(&nodes, &c);
    let ids: Vec<Uuid> = nodes.iter().map(Node::id).collect();
    let (d, s) = (0..4)
        .flat_map(|n| (0..2).map(move |s| (n, s)))
        .find(|(n, s)| !c.shards[*s].replicas().contains(&ids[*n]))
        .unwrap();
    let t = 1 - s;
    assert!(c.shards[t].replicas().contains(&ids[d]));
    let tid = c.shards[t].shard_id;
    let whole = until_some(|| {
        let (status, found) = search(&nodes[d], &query());
        (status == StatusCode::OK && hits(&found) == 20).then_some(found)
    });
    let in_t = pks_of(&whole, tid);
    let cut = Instant::now();
    cut_off(&network, &ids, &ids[d..=d]);
    std::thread::sleep(BOUND.saturating_sub(cut.elapsed()));
    let refused = || round(&network, &nodes[d], c.identity(t));
    until_some(|| stale(&refused(), "Freshness bound").then_some(()));
    refused_retryably(&nodes[d], &query(), None);
    refused_retryably(&nodes[d], &asking(&["allow_stale"]), Some(false));
    let (status, found) = search(&nodes[d], &asking(&["allow_stale", "allow_partial"]));
    assert_eq!(status, StatusCode::OK, "{found}");
    assert_eq!(found["partial"], json!(true), "{found}");
    let coverage = json!({ "shards_answered": 1, "shards_total": 2 });
    assert_eq!(found["coverage"], coverage, "{found}");
    assert_eq!(found["freshness"].as_array().unwrap().len(), 1, "{found}");
    assert_eq!(
        (pks_of(&found, tid), hits(&found)),
        (in_t.clone(), in_t.len())
    );
    failover_by(&found, tid, ids[d]);
}

/// thoth-ng-5eyq.12, a fix: a search with `allow_partial` passes over a Replica it does not reach
/// for another of its Shard's, as one without it passes, and leaves the Shard out only once none
/// answers: a page whose token names the Replica of a Node cut off is answered whole through
/// another Node. Before, the Shard was left out at once and, the Collection's one Shard, the
/// search answered 503.
#[test]
fn a_partial_search_passes_over_a_replica_it_does_not_reach_for_another_of_its_shard() {
    let network = InMemoryNetwork::new(0, Faults::default());
    let dirs: Vec<_> = (0..3).map(|_| tempfile::tempdir().unwrap()).collect();
    let (nodes, _, _) = three(&network, &dirs, (BOUND, 20), |_, _| {});
    let ids: Vec<Uuid> = nodes.iter().map(Node::id).collect();
    answered_by(&nodes[1], ids[1], 20);
    let mut request = asking(&["allow_partial"]);
    request["page_size"] = json!(5);
    let first = until_some(|| {
        let (status, found) = search(&nodes[2], &request);
        (status == StatusCode::OK && replica_of(&found) == Some(ids[2])).then_some(found)
    });
    cut_off(&network, &ids, &ids[2..]);
    request["pagination_token"] = first["pagination_token"].clone();
    let (status, second) = search(&nodes[1], &request);
    assert_eq!(status, StatusCode::OK, "{second}");
    assert_eq!(second["partial"], json!(false), "{second}");
    assert_ne!(replica_of(&second), Some(ids[2]), "{second}");
    assert_eq!(hits(&second), 5, "{second}");
}

/// thoth-ng-5eyq.14, a fix: a search with `allow_partial` none of whose Shards may answer waits
/// within the request deadline as one without it does, and is answered whole once a Replica
/// may: here every Node is cut off from the others past the bound, then healed as the search is
/// sent. Before, its one Shard was left out at once and the search answered 503, where the
/// default policy waited and answered (the cluster simulation refused 18% of `allow_partial`
/// searches, nearly all within 0.2 s, against 12% by default).
#[test]
fn a_partial_search_none_of_whose_shards_may_answer_waits_as_without_and_answers_once_one_may() {
    let network = InMemoryNetwork::new(0, Faults::default());
    let dirs: Vec<_> = (0..3).map(|_| tempfile::tempdir().unwrap()).collect();
    let (nodes, _, identity) = three(&network, &dirs, (BOUND, 20), |_, _| {});
    let ids: Vec<Uuid> = nodes.iter().map(Node::id).collect();
    answered_by(&nodes[1], ids[1], 20);
    cut_off(&network, &ids, &ids);
    for node in &nodes {
        until_some(|| stale(&round(&network, node, identity), "").then_some(()));
    }
    let healing = std::thread::spawn({
        let network = Arc::clone(&network);
        move || {
            std::thread::sleep(Duration::from_millis(300));
            network.heal();
        }
    });
    let sent = Instant::now();
    let (status, found) = search(&nodes[1], &asking(&["allow_partial"]));
    let took = sent.elapsed();
    healing.join().unwrap();
    assert_eq!(status, StatusCode::OK, "after {took:?}: {found}");
    assert_eq!(found["partial"], json!(false), "{found}");
    assert_eq!(hits(&found), 20, "{found}");
    eprintln!("answered whole {took:?} after it was sent, healed after 300ms");
}

/// thoth-ng-5eyq.56: searches by the default policy waiting for a Replica of a Shard whose
/// majority is lost to answer fresh give their places in the search cap back while they wait, so
/// they never fill it: more of them than the cap holds, sent one after the other, are each
/// refused (503 at the end of their wait, or 429 if no place is free for a round run again),
/// while a search allowing stale results is answered at
/// once, flagged `failover`, and a search of a Collection of one copy too. Before, each held its
/// place for its whole wait, nine tenths of the request deadline, and once the cap was full every
/// search sent to the Node was refused 429, those allowing stale results and those of other
/// Collections among them (on plexsrv, 45 s into a majority lost, at 10 searches a second).
#[test]
fn searches_waiting_on_a_shard_that_lost_its_majority_leave_the_search_cap_to_the_others() {
    const CAP: u32 = 4;
    let network = InMemoryNetwork::new(0, Faults::default());
    let dirs: Vec<_> = (0..4).map(|_| tempfile::tempdir().unwrap()).collect();
    let (nodes, _, identity) = three(&network, &dirs, (BOUND, 20), |_, config| {
        config.server.max_searches_in_flight = CAP;
    });
    let ids: Vec<Uuid> = nodes.iter().map(Node::id).collect();
    // `one`, of one copy, on Node `o`, which stays up.
    let decl = json!({ "name": "one", "shards": 1, "fields": { "title": { "text": {} } } });
    created(&nodes, &decl);
    let o = until_some(|| {
        let catalog = nodes[0].coordinator.catalog();
        let on = *catalog.collection(1, "one")?.shards[0].in_sync.first()?;
        ids.iter().position(|id| *id == on)
    });
    let one = format!("{COLLECTIONS}/one");
    let (pk, body) = (format!("{one}/documents/pk-0"), doc(0).to_string());
    let (status, written) = runtime().block_on(call(&nodes[o].api, "PUT", &pk, &body));
    assert_eq!(status, StatusCode::OK, "{written}");
    // Two of `fresh`'s three Data Replicas cut off, neither on `o`; `d`, the other Node up, routes.
    let off: Vec<Uuid> = (0..3).filter(|n| *n != o).take(2).map(|n| ids[n]).collect();
    let d = (0..4).find(|n| *n != o && !off.contains(&ids[*n])).unwrap();
    // `d`'s Replica holds a Confirmation its view covers, whose age its stale answer tells.
    answered_by(&nodes[d], ids[d], 20);
    let cut = Instant::now();
    cut_off(&network, &ids, &off);
    std::thread::sleep(BOUND.saturating_sub(cut.elapsed()));
    for n in [o, d] {
        let refused = || round(&network, &nodes[n], identity);
        until_some(|| stale(&refused(), "Freshness bound").then_some(()));
    }
    // Twice as many searches by the default policy as the cap holds, one every 100 ms, so that
    // their pauses do not end together.
    let rt = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
        .unwrap();
    let path = format!("{COLLECTIONS}/fresh/search");
    let waiting: Vec<_> = (0..2 * CAP)
        .map(|_| {
            let (api, path) = (nodes[d].api.clone(), path.clone());
            let task = rt.spawn(async move {
                let sent = Instant::now();
                let (status, found) = call(&api, "POST", &path, &query().to_string()).await;
                (status, found, sent.elapsed())
            });
            std::thread::sleep(Duration::from_millis(100));
            task
        })
        .collect();
    let sent = Instant::now();
    let (status, found) = search(&nodes[d], &asking(&["allow_stale"]));
    let took = sent.elapsed();
    assert_eq!((status, hits(&found)), (StatusCode::OK, 20), "{found}");
    failover_by(&found, identity.shard_id, ids[d]);
    let request = query().to_string();
    let (status, found) = runtime().block_on(call(
        &nodes[d].api,
        "POST",
        &format!("{one}/search"),
        &request,
    ));
    assert_eq!((status, hits(&found)), (StatusCode::OK, 1), "{found}");
    eprintln!(
        "answered stale in {took:?} beside {} searches waiting",
        2 * CAP
    );
    // Each takes a place again for each round it runs again, so on a loaded machine one may
    // find none free and be refused 429.
    for task in waiting {
        let (status, found, took) = rt.block_on(task).unwrap();
        let refused = match status {
            StatusCode::SERVICE_UNAVAILABLE => found["error"]["code"] == "shard_unavailable",
            status => status == StatusCode::TOO_MANY_REQUESTS,
        };
        assert!(refused, "{status} after {took:?}: {found}");
    }
}

/// thoth-ng-5eyq.26.2: the searches waiting at once for a Replica of a Shard whose majority is
/// lost are capped apart from the search cap, `max_searches_waiting`: twice the cap's searches by
/// the default policy, sent one after the other, the cap's wait out the failover's wait and are
/// answered 503, the others are refused 429 at once; then as many again all wait, their places
/// given back. It fails without the cap, every one waiting, and with a place never given back,
/// the last refused 429.
#[test]
fn searches_waiting_on_a_shard_that_lost_its_majority_are_capped_apart() {
    const WAITING: u32 = 2;
    let network = InMemoryNetwork::new(0, Faults::default());
    let dirs: Vec<_> = (0..3).map(|_| tempfile::tempdir().unwrap()).collect();
    let (nodes, configs, identity) = three(&network, &dirs, (BOUND, 20), |_, config| {
        config.server.max_searches_waiting = WAITING;
    });
    let ids: Vec<Uuid> = nodes.iter().map(Node::id).collect();
    let server = &configs[0].server;
    let failover = server.replication_heartbeat * 10 + server.search_probe_interval * 2;
    let wait = failover.min(server.request_deadline * 9 / 10);
    let cut = Instant::now();
    cut_off(&network, &ids, &ids[1..]);
    std::thread::sleep(BOUND.saturating_sub(cut.elapsed()));
    until_some(|| stale(&round(&network, &nodes[0], identity), "Freshness bound").then_some(()));
    let rt = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
        .unwrap();
    let path = format!("{COLLECTIONS}/fresh/search");
    // `n` searches sent 100 ms apart: how many waited and were answered 503, and how many were
    // refused 429 at once.
    let send = |n: u32| {
        let sent: Vec<_> = (0..n)
            .map(|_| {
                let (api, path) = (nodes[0].api.clone(), path.clone());
                let task = rt.spawn(async move {
                    let sent = Instant::now();
                    let (status, found) = call(&api, "POST", &path, &query().to_string()).await;
                    (status, found, sent.elapsed())
                });
                std::thread::sleep(Duration::from_millis(100));
                task
            })
            .collect();
        let (mut waited, mut refused) = (0, 0);
        for task in sent {
            let (status, found, took) = rt.block_on(task).unwrap();
            let code = &found["error"]["code"];
            match status {
                StatusCode::SERVICE_UNAVAILABLE if code == "shard_unavailable" && took >= wait => {
                    waited += 1
                }
                StatusCode::TOO_MANY_REQUESTS if code == "overloaded" && took < wait / 2 => {
                    refused += 1
                }
                status => panic!("{status} after {took:?}, the wait {wait:?}: {found}"),
            }
        }
        (waited, refused)
    };
    assert_eq!(send(2 * WAITING), (WAITING, WAITING));
    // Each place given back as its search is answered: as many wait again.
    assert_eq!(send(WAITING), (WAITING, 0), "a place not given back");
}

/// thoth-ng-5eyq.56: by the default policy, and with `allow_partial`, a search none of whose
/// Shard's Replicas may answer fresh waits about as long as an ordinary failover takes, then is
/// answered 503 with `Retry-After`, well before nine tenths of its 30 s deadline: with two of the
/// three Data Replicas cut off, after the former Primary Replica's lease, an election timeout and
/// the new Primary Replica's Confirmation, with a margin (10 heartbeats and two probe intervals),
/// where it waited 27 s. A failover that short ends in a fresh answer, not a 503: every Node cut off from
/// the others past the bound, then the two Data Replicas other than the Primary Replica's let
/// reach each other, a search sent then waits for them to elect and is answered fresh.
#[test]
fn by_default_a_search_waits_out_a_failover_then_answers_503_well_before_its_deadline() {
    let network = InMemoryNetwork::new(0, Faults::default());
    let dirs: Vec<_> = (0..3).map(|_| tempfile::tempdir().unwrap()).collect();
    let (nodes, configs, identity) = three(&network, &dirs, (BOUND, 20), |_, config| {
        config.server.request_deadline = Duration::from_secs(30);
    });
    let ids: Vec<Uuid> = nodes.iter().map(Node::id).collect();
    let server = &configs[0].server;
    let failover = server.replication_heartbeat * 10 + server.search_probe_interval * 2;
    answered_by(&nodes[0], ids[0], 20);
    let cut = Instant::now();
    cut_off(&network, &ids, &ids[1..]);
    std::thread::sleep(BOUND.saturating_sub(cut.elapsed()));
    until_some(|| stale(&round(&network, &nodes[0], identity), "Freshness bound").then_some(()));
    let path = format!("{COLLECTIONS}/fresh/search");
    let refused = |request: Value| {
        let (api, path) = (nodes[0].api.clone(), path.clone());
        std::thread::spawn(move || {
            let sent = Instant::now();
            let body = request.to_string();
            let (status, headers, found) =
                runtime().block_on(send(&api, "POST", &path, &[], &body));
            (
                status,
                headers.contains_key("retry-after"),
                found,
                sent.elapsed(),
            )
        })
    };
    let waits = [refused(query()), refused(asking(&["allow_partial"]))];
    for waited in waits {
        let (status, retry_after, found, took) = waited.join().unwrap();
        assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE, "{found}");
        assert_eq!(found["error"]["code"], "shard_unavailable", "{found}");
        assert!(retry_after, "{found}");
        let late = failover + Duration::from_secs(4);
        assert!(
            took >= failover && took < late,
            "{took:?}, not about {failover:?}"
        );
        eprintln!("refused after {took:?}, the failover's wait {failover:?}: {found}");
    }
    network.heal();
    hand_to(&nodes, 0, identity);
    answered_by(&nodes[1], ids[1], 20);
    let name = |n: usize| ids[n].to_string();
    let cut = Instant::now();
    for (x, y) in (0..3).flat_map(|x| (0..3).map(move |y| (x, y))) {
        if x != y {
            network.cut_one_way(&name(x), &name(y));
        }
    }
    std::thread::sleep(BOUND.saturating_sub(cut.elapsed()));
    for node in &nodes {
        until_some(|| stale(&round(&network, node, identity), "Freshness bound").then_some(()));
    }
    for (x, y) in [(1, 2), (2, 1)] {
        network.uncut_one_way(&name(x), &name(y));
    }
    let sent = Instant::now();
    let (status, found) = search(&nodes[1], &query());
    let took = sent.elapsed();
    assert_eq!(
        (status, hits(&found)),
        (StatusCode::OK, 20),
        "after {took:?}: {found}"
    );
    age_within(&found, BOUND);
    let elected = cut.elapsed();
    eprintln!("answered fresh {took:?} after it was sent, {elected:?} after the cut");
}

/// thoth-ng-5eyq.12, a fix: a search with `allow_partial` and `allow_stale` whose call to the
/// Replica of Shard `s` it goes to is answered past the clauses round's bound, half the request
/// deadline, passes that Replica over and is answered whole, fresh, by another, the clauses
/// round run again within half the time then left; no Replica that answers in time is passed
/// over. Before, the round ran again under the bound passed, so each other Replica's call failed
/// at once and was passed over in turn, and `s` was left out. With `allow_stale` alone, no such
/// bound: that late answer is the search's, as every Replica of an overloaded cluster may be as
/// late (thoth-ng-5eyq.103).
#[test]
fn a_partial_search_passes_over_a_replica_answering_past_the_clauses_bound_for_another() {
    let network = InMemoryNetwork::new(0, Faults::default());
    let dirs: Vec<_> = (0..4).map(|_| tempfile::tempdir().unwrap()).collect();
    // A deadline long enough for the round run again, given 2 s, to be answered on a loaded
    // machine, where the 4 s of the others gave it 0.8 s (thoth-ng-5eyq.65).
    let deadline = Duration::from_secs(10);
    let (bound, tune) = (deadline / 2, |_, c: &mut Config| {
        c.server.request_deadline = deadline
    });
    let (nodes, c) = two_shards(&network, &dirs, 20, tune);
    let ids: Vec<Uuid> = nodes.iter().map(Node::id).collect();
    // `d` holds no Replica of `s`, so each search through it calls one of them; `t` it answers.
    let (d, s) = (0..4)
        .flat_map(|n| (0..2).map(move |s| (n, s)))
        .find(|(n, s)| !c.shards[*s].replicas().contains(&ids[*n]))
        .unwrap();
    let (sid, tid) = (c.shards[s].shard_id, c.shards[1 - s].shard_id);
    let replicas = c.shards[s].replicas();
    until_some(|| {
        let (status, found) = search(&nodes[d], &query());
        let whole = status == StatusCode::OK && hits(&found) == 20;
        let own = || of_shard(&found, "freshness", tid)["replica"] == json!(ids[d]);
        (whole && own()).then_some(())
    });
    covered(&nodes, &c);
    // Each Replica of `s` may answer fresh, none refusing for a reason of its own, as one still
    // applying the writes above on a loaded machine does (thoth-ng-5eyq.65).
    for r in &replicas {
        let node = &nodes[ids.iter().position(|i| i == r).unwrap()];
        until_some(|| round(&network, node, c.identity(s)).ok());
    }
    // The first search call to a Replica of `s` answered 1 s past the clauses round's bound.
    let (first, called_late) = (Arc::new(AtomicBool::new(true)), Arc::new(Mutex::new(None)));
    for r in &replicas {
        let (r, first, late) = (*r, Arc::clone(&first), Arc::clone(&called_late));
        wrap(&network, r, move |handler| {
            Arc::new(move |request: Vec<u8>| {
                let search = shard_op(&request).as_deref() == Some("Search");
                let answer = handler(request);
                if !(search && first.swap(false, Ordering::SeqCst)) {
                    return answer;
                }
                *late.lock().unwrap() = Some(r);
                Box::pin(async move {
                    tokio::time::sleep(bound + Duration::from_secs(1)).await;
                    answer.await
                })
            })
        });
    }
    let sent = Instant::now();
    let (status, found) = search(&nodes[d], &asking(&["allow_partial", "allow_stale"]));
    let took = sent.elapsed();
    let late = called_late.lock().unwrap().expect("a call answered late");
    assert_eq!((status, hits(&found)), (StatusCode::OK, 20), "{found}");
    assert_eq!(found["partial"], json!(false), "{found}");
    assert_eq!(found["failover"], json!([]), "{found}");
    let by = &of_shard(&found, "freshness", sid)["replica"];
    let other = replicas.iter().any(|r| *r != late && *by == json!(r));
    assert!(other, "{found}");
    assert!(took > bound, "{took:?}");
    // Of `s`'s Replicas, at most the one answered late passed over.
    let avoided = nodes[d]
        .coordinator
        .groups()
        .avoided(c.identity(s), &replicas, None);
    assert!(avoided.is_subset(&BTreeSet::from([late])), "{avoided:?}");
    first.store(true, Ordering::SeqCst);
    let sent = Instant::now();
    let (status, found) = search(&nodes[d], &asking(&["allow_stale"]));
    let took = sent.elapsed();
    let late = called_late.lock().unwrap().expect("a call answered late");
    assert_eq!((status, hits(&found)), (StatusCode::OK, 20), "{found}");
    let by = &of_shard(&found, "freshness", sid)["replica"];
    assert!(*by == json!(late) && took > bound, "{took:?}: {found}");
}

/// What [`fail_rounds`] fails: the calls of shard op `op` (`Search`, `Fetch`) naming the Shard,
/// with `error`, for that Shard inside the answer, as an Engine's error comes back, or `whole`;
/// with `one`, only those to the first Replica given one, each of them.
#[derive(Clone)]
struct Failing {
    op: &'static str,
    whole: bool,
    error: ApiError,
    one: bool,
}

/// The Shards `request`, a search or a fetch sent to a Node, names, in its order.
fn named(request: &[u8]) -> Vec<ShardIdentity> {
    use ciborium::Value;
    let Ok(Value::Map(call)) = ciborium::from_reader::<Value, _>(request) else {
        return Vec::new();
    };
    let op = match call.first() {
        Some((Value::Text(name), op)) if name == "ShardOp" => op.deserialized::<ShardRequest>(),
        _ => return Vec::new(),
    };
    match op {
        Ok(ShardRequest::Search { shards, .. }) => shards,
        Ok(ShardRequest::Fetch { keys, .. }) => keys.into_iter().map(|(s, _)| s).collect(),
        _ => Vec::new(),
    }
}

/// Each of `replicas`, the Replicas of Shard `shard`, fails the calls `failing` says while it
/// says some, and adds itself to `failed` for each, the first of which is the one with `one`.
fn fail_rounds(
    network: &InMemoryNetwork,
    (shard, replicas): (ShardIdentity, &BTreeSet<Uuid>),
    failing: &Arc<Mutex<Option<Failing>>>,
    failed: &Arc<Mutex<Vec<Uuid>>>,
) {
    for r in replicas {
        let (r, failing, failed) = (*r, Arc::clone(failing), Arc::clone(failed));
        wrap(network, r, move |handler| {
            Arc::new(move |request: Vec<u8>| {
                let at = named(&request).iter().position(|s| *s == shard);
                let armed = failing.lock().unwrap().clone();
                let f = armed.filter(|f| shard_op(&request).as_deref() == Some(f.op));
                let mut by = failed.lock().unwrap();
                let other = |f: &Failing| f.one && by.first().is_some_and(|first| *first != r);
                let (Some(f), Some(at)) = (f.filter(|f| !other(f)), at) else {
                    drop(by);
                    return handler(request);
                };
                by.push(r);
                drop(by);
                let answer = (!f.whole).then(|| handler(request));
                Box::pin(async move {
                    let mut answer: Result<ShardResponse, ApiError> = match answer {
                        Some(answer) => ciborium::from_reader(&answer.await[..]).unwrap(),
                        None => Err(f.error.clone()),
                    };
                    match &mut answer {
                        Ok(ShardResponse::Search { lists, .. }) => lists[at] = Err(f.error),
                        Ok(ShardResponse::Fetch { revisions }) => revisions[at] = Err(f.error),
                        _ => {}
                    }
                    let mut bytes = Vec::new();
                    ciborium::into_writer(&answer, &mut bytes).unwrap();
                    bytes
                })
            })
        });
    }
}

/// [`two_shards`] of 20 documents, each Node's request deadline `deadline`, and a Node `d`
/// holding no Replica of Shard `s`, so that each search through it calls one, once a search
/// through it is answered whole: the Nodes, the Collection, `d` and `s`.
fn one_shard_away(
    network: &Arc<InMemoryNetwork>,
    dirs: &[tempfile::TempDir],
    deadline: Duration,
) -> (Vec<Node>, Collection, usize, usize) {
    let tune = |_, config: &mut Config| config.server.request_deadline = deadline;
    let (nodes, c) = two_shards(network, dirs, 20, tune);
    let ids: Vec<Uuid> = nodes.iter().map(Node::id).collect();
    let (d, s) = (0..4)
        .flat_map(|n| (0..2).map(move |s| (n, s)))
        .find(|(n, s)| !c.shards[*s].replicas().contains(&ids[*n]))
        .unwrap();
    until_some(|| {
        let (status, found) = search(&nodes[d], &query());
        (status == StatusCode::OK && hits(&found) == 20).then_some(())
    });
    (nodes, c, d, s)
}

/// thoth-ng-5eyq.64: a search passes over a Replica whose round fails for a reason of its own, an
/// internal or storage error, for another Replica of its Shard, by the default policy and with
/// `allow_stale` alike, at its clauses round or a later one: each search, then fetch, call from
/// Node `d`, which holds none of Shard `s`, to the first Replica of `s` it calls fails `internal`,
/// for `s` inside its answer, as an Engine's read error comes back, or whole. Before, the search
/// answered 500, though two other Replicas would answer (the cluster simulation, seed 43: a Node's
/// power cut while a search had a round on it).
#[test]
fn a_search_passes_over_a_replica_whose_round_fails_on_an_internal_error_for_another() {
    let error = ApiError::Internal("injected".into());
    one_replica_refusing(
        error,
        &[
            ("Search", false, &[]),
            ("Search", true, &["allow_stale"]),
            ("Fetch", false, &[]),
            ("Fetch", true, &["allow_stale"]),
        ],
    );
}

/// thoth-ng-5eyq.26.3: a search passes over a Replica that has not built a definition yet
/// (`IndexNotReady`) for another Replica of its Shard that has, by the default policy and with
/// `allow_stale` alike, refused inside its answer or whole. Before, the first Replica's refusal
/// failed the search with 503 `index_not_ready`, though two other Replicas would answer.
#[test]
fn a_search_passes_over_a_replica_that_has_not_built_a_definition_yet_for_another() {
    let error = ApiError::IndexNotReady("injected: building".into());
    one_replica_refusing(
        error,
        &[("Search", false, &[]), ("Search", true, &["allow_stale"])],
    );
}

/// thoth-ng-5eyq.26.11: a search passes over a Replica that holds no definition of a field the
/// routing Node's Catalog declares (`NotIndexed`, as one whose Node has not aligned an alter yet
/// answers) for another Replica of its Shard, by the default policy and with `allow_stale` alike,
/// refused inside its answer or whole. Before, it failed the search 400 `not_indexed`, as the
/// request's own fault, though two other Replicas would answer.
#[test]
fn a_search_passes_over_a_replica_holding_no_definition_of_a_declared_field_for_another() {
    let error = ApiError::NotIndexed("injected: field `title` has no text definition".into());
    one_replica_refusing(
        error,
        &[
            ("Search", false, &[]),
            ("Search", true, &[]),
            ("Search", false, &["allow_stale"]),
        ],
    );
}

/// The first Replica of Shard `s` a search through Node `d`, which holds none of `s`, calls
/// refuses each of `cases`, a call (`Search`, `Fetch`), inside its answer or whole, under the
/// options given, with `error`: the search is answered whole, 200, by another Replica of `s`.
fn one_replica_refusing(error: ApiError, cases: &[(&'static str, bool, &[&str])]) {
    let network = InMemoryNetwork::new(0, Faults::default());
    let dirs: Vec<_> = (0..4).map(|_| tempfile::tempdir().unwrap()).collect();
    let (nodes, c, d, s) = one_shard_away(&network, &dirs, Duration::from_secs(4));
    let (sid, replicas) = (c.shards[s].shard_id, c.shards[s].replicas());
    covered(&nodes, &c);
    let (failing, failed) = (Arc::new(Mutex::new(None)), Arc::new(Mutex::new(Vec::new())));
    fail_rounds(&network, (c.identity(s), &replicas), &failing, &failed);
    for &(op, whole, options) in cases {
        let (error, one) = (error.clone(), true);
        *failing.lock().unwrap() = Some(Failing {
            op,
            whole,
            error,
            one,
        });
        let (status, found) = search(&nodes[d], &asking(options));
        *failing.lock().unwrap() = None;
        let failed = std::mem::take(&mut *failed.lock().unwrap());
        let case = format!("{op}, whole {whole}, {options:?}, {failed:?} failed");
        assert!(!failed.is_empty(), "{case}");
        let answered = (status, hits(&found));
        assert_eq!(answered, (StatusCode::OK, 20), "{case}: {found}");
        let by = &of_shard(&found, "freshness", sid)["replica"];
        let other = replicas.iter().any(|r| *r != failed[0] && *by == json!(r));
        assert!(other, "{case}: {found}");
    }
}

/// A search through a Node holding no Replica of Shard `s`, every Replica of which refuses each
/// search round with `error`, inside its answer or `whole`, by the default policy and with
/// `allow_stale` alike: answered `status`, saying `code`, once each Replica refused, at once,
/// well before the bound: at a 30 s request deadline, the failover's wait, 10 heartbeats of 1 s
/// and two probe intervals.
fn every_replica_refusing(error: ApiError, whole: bool, (status, code): (StatusCode, &str)) {
    let network = InMemoryNetwork::new(0, Faults::default());
    let dirs: Vec<_> = (0..4).map(|_| tempfile::tempdir().unwrap()).collect();
    let (nodes, c, d, s) = one_shard_away(&network, &dirs, Duration::from_secs(30));
    let replicas = c.shards[s].replicas();
    let (failing, failed) = (Arc::new(Mutex::new(None)), Arc::new(Mutex::new(Vec::new())));
    fail_rounds(&network, (c.identity(s), &replicas), &failing, &failed);
    let (op, one) = ("Search", false);
    *failing.lock().unwrap() = Some(Failing {
        op,
        whole,
        error,
        one,
    });
    let bound = Duration::from_secs(10) + PROBE_INTERVAL * 2;
    let path = format!("{COLLECTIONS}/fresh/search");
    for options in [&[][..], &["allow_stale"][..]] {
        let (sent, body) = (Instant::now(), asking(options).to_string());
        let (answered, headers, found) =
            runtime().block_on(send(&nodes[d].api, "POST", &path, &[], &body));
        let took = sent.elapsed();
        let said = (answered, found["error"]["code"].as_str());
        assert_eq!(said, (status, Some(code)), "{options:?}, {took:?}: {found}");
        let retry = status != StatusCode::INTERNAL_SERVER_ERROR;
        assert_eq!(headers.contains_key("retry-after"), retry, "{headers:?}");
        assert!(took < bound / 2, "{options:?}: {took:?}");
        let refused: BTreeSet<Uuid> = std::mem::take(&mut *failed.lock().unwrap())
            .into_iter()
            .collect();
        assert_eq!(refused, replicas, "{options:?}");
    }
}

/// thoth-ng-5eyq.64, a fix: a search every Replica of whose Shard fails its round on an internal
/// error answers 500 at once, as a Shard of one copy does: waiting would mend nothing. Before, it
/// waited for the bound and answered 503, the cause lost.
#[test]
fn a_search_every_replica_of_whose_shard_fails_on_an_internal_error_answers_500_at_once() {
    let error = ApiError::Internal("injected".into());
    let status = StatusCode::INTERNAL_SERVER_ERROR;
    every_replica_refusing(error, false, (status, "internal"));
}

/// thoth-ng-5eyq.64, a fix: a search every Replica of whose Shard sheds its round, its Node out of
/// places for rounds, passes over each once, then answers 429 at once, with `Retry-After`, as a
/// Shard of one copy does. Before, it waited for the bound and answered 503.
#[test]
fn a_search_every_replica_of_whose_shard_sheds_load_answers_429_at_once() {
    let error = ApiError::TooManySearches;
    every_replica_refusing(error, true, (StatusCode::TOO_MANY_REQUESTS, "overloaded"));
}

/// thoth-ng-5eyq.26.3: a search every Replica of whose Shard has not built a definition yet
/// passes over each once, then answers 503 `index_not_ready` at once, with `Retry-After`, as a
/// Shard of one copy does while it backfills: waiting for the bound would not build it. Before,
/// the first Replica's refusal answered it, the others never asked.
#[test]
fn a_search_no_replica_of_whose_shard_has_built_a_definition_yet_answers_index_not_ready_at_once() {
    let error = ApiError::IndexNotReady("injected: building".into());
    let status = StatusCode::SERVICE_UNAVAILABLE;
    every_replica_refusing(error, false, (status, "index_not_ready"));
}

/// Node `gone` powered off: it calls none of `ids`, and a call to it fails once `after` passed, as
/// one whose connection is not made does (2 s over HTTP/2). Returns how many searches' rounds it is
/// sent.
fn power_off(
    network: &InMemoryNetwork,
    ids: &[Uuid],
    gone: Uuid,
    after: Duration,
) -> Arc<AtomicU64> {
    let rounds = Arc::new(AtomicU64::new(0));
    let sent = Arc::clone(&rounds);
    let _before = wrap(network, gone, |_| {
        Arc::new(move |request: Vec<u8>| {
            let search = shard_op(&request).as_deref() == Some("Search");
            sent.fetch_add(u64::from(search), Ordering::SeqCst);
            Box::pin(async move {
                tokio::time::sleep(after).await;
                Vec::new()
            })
        })
    });
    for other in ids.iter().filter(|o| **o != gone) {
        network.cut_one_way(&gone.to_string(), &other.to_string());
    }
    rounds
}

/// thoth-ng-5eyq.103: a Shard whose majority is on Nodes powered off, a call to which fails only
/// after longer than a probe interval, is answered by each search's policy once each Replica
/// refused it, each of those Nodes asked once: with `allow_stale` whole, flagged, `allow_partial`
/// set too or not; with `allow_partial` alone from the other Shard. Before, the first refusals were
/// forgotten by the last, so no search knew every Replica had refused, and each asked them again
/// and again to the bound of its wait, 10.4 s here: there the first answered 503, the last only
/// then.
#[test]
fn a_shard_whose_majority_is_powered_off_is_answered_by_policy_once_each_replica_refused() {
    let network = InMemoryNetwork::new(0, Faults::default());
    let dirs: Vec<_> = (0..4).map(|_| tempfile::tempdir().unwrap()).collect();
    let (nodes, c) = two_shards(&network, &dirs, 20, |_, config| {
        config.server.request_deadline = Duration::from_secs(30);
    });
    let ids: Vec<Uuid> = nodes.iter().map(Node::id).collect();
    let at = |id: &Uuid| ids.iter().position(|i| i == id).unwrap();
    // Shard `s` loses two of its Data Replicas, one of them the other Shard's too at most; `a`
    // holds the third, and one of the other Shard's.
    let replicas = |s: usize| c.shards[s].replicas();
    let (s, a) = (0..2)
        .flat_map(|s| replicas(s).into_iter().map(move |a| (s, a)))
        .find(|(s, a)| {
            let other = replicas(1 - s);
            let kept = other.difference(&replicas(*s)).count() + usize::from(other.contains(a));
            other.contains(a) && kept == 2
        })
        .expect("a placement");
    hand_to(&nodes, at(&a), c.identity(1 - s));
    covered(&nodes, &c);
    let through = &nodes[at(&a)];
    until_some(|| (hits(&search(through, &query()).1) == 20).then_some(()));
    let off = replicas(s).into_iter().filter(|r| *r != a);
    let rounds: Vec<_> = off
        .map(|gone| power_off(&network, &ids, gone, PROBE_INTERVAL * 3))
        .collect();
    std::thread::sleep(BOUND);
    let refused = || round(&network, through, c.identity(s));
    until_some(|| stale(&refused(), "Freshness bound").then_some(()));
    let asked = |options: &[&str]| {
        // Past what the search before it left avoided.
        std::thread::sleep(PROBE_INTERVAL * 2);
        rounds.iter().for_each(|r| r.store(0, Ordering::SeqCst));
        let (status, found) = search(through, &asking(options));
        assert_eq!(status, StatusCode::OK, "{options:?}: {found}");
        let each: Vec<u64> = rounds.iter().map(|r| r.load(Ordering::SeqCst)).collect();
        assert_eq!(each, [1, 1], "{options:?}: rounds sent to each Node gone");
        found
    };
    let sid = c.shards[s].shard_id;
    for options in [&["allow_stale"][..], &["allow_stale", "allow_partial"]] {
        let whole = asked(options);
        assert_eq!(hits(&whole), 20, "{options:?}: {whole}");
        failover_by(&whole, sid, a);
    }
    let partial = asked(&["allow_partial"]);
    let coverage = json!({ "shards_answered": 1, "shards_total": 2 });
    assert_eq!(partial["coverage"], coverage, "{partial}");
    assert!(pks_of(&partial, sid).is_empty(), "{partial}");
}

/// thoth-ng-5eyq.103: a search allowing stale results is answered stale, once each Replica refused,
/// though the bound of its wait passed meanwhile, 2.4 s here at a 200 ms heartbeat, the two Nodes
/// powered off having taken 3 s to fail their calls.
#[test]
fn a_search_allowing_stale_results_is_answered_so_though_dead_nodes_used_its_wait_up() {
    let network = InMemoryNetwork::new(0, Faults::default());
    let dirs: Vec<_> = (0..3).map(|_| tempfile::tempdir().unwrap()).collect();
    let (nodes, _, identity) = three(&network, &dirs, (BOUND, 20), |_, config| {
        config.server.request_deadline = Duration::from_secs(30);
        config.server.replication_heartbeat = Duration::from_millis(200);
    });
    let ids: Vec<Uuid> = nodes.iter().map(Node::id).collect();
    answered_by(&nodes[0], ids[0], 20);
    for gone in &ids[1..] {
        power_off(&network, &ids, *gone, Duration::from_millis(1_500));
    }
    std::thread::sleep(BOUND);
    let refused = || round(&network, &nodes[0], identity);
    until_some(|| stale(&refused(), "Freshness bound").then_some(()));
    let sent = Instant::now();
    let (status, found) = search(&nodes[0], &asking(&["allow_stale"]));
    assert_eq!((status, hits(&found)), (StatusCode::OK, 20), "{found}");
    failover_by(&found, identity.shard_id, ids[0]);
    assert!(sent.elapsed() > Duration::from_millis(2_400), "in its wait");
}

/// thoth-ng-5eyq.103: a Node that takes a call and never answers holds it until the search's bound for
/// it, half the request deadline with `allow_partial`. A search whose other Replicas are not fresh
/// asks them stale then, not it again, though its hint, still young, would have it asked first: it
/// waited on it once, and is answered with the time left. And the searches right after one that went
/// to it go to another Replica, for a probe interval, though a bound says nothing of whether it is
/// there.
#[test]
fn a_node_that_never_answers_is_passed_over_by_the_next_searches_and_asked_once_by_a_stale_one() {
    let network = InMemoryNetwork::new(0, Faults::default());
    let dirs: Vec<_> = (0..4).map(|_| tempfile::tempdir().unwrap()).collect();
    let interval = Duration::from_secs(3);
    let (nodes, c) = two_shards(&network, &dirs, 20, |_, config| {
        config.server.request_deadline = Duration::from_secs(10);
        config.server.search_probe_interval = interval;
    });
    covered(&nodes, &c);
    let ids: Vec<Uuid> = nodes.iter().map(Node::id).collect();
    let (d, s) = (0..4)
        .flat_map(|n| (0..2).map(move |s| (n, s)))
        .find(|(n, s)| !c.shards[*s].replicas().contains(&ids[*n]))
        .unwrap();
    let (shard, replicas) = (c.identity(s), c.shards[s].replicas());
    // The highest Node id: a stale round goes to it first among those covering as much.
    let hung = *replicas.last().unwrap();
    let (live, gone): (Vec<Node>, Vec<Node>) = nodes.into_iter().partition(|n| n.id() != hung);
    let through = live.iter().find(|n| n.id() == ids[d]).unwrap();
    let whole = |options: &[&str]| {
        let (status, found) = search(through, &asking(options));
        assert_eq!((status, hits(&found)), (StatusCode::OK, 20), "{found}");
        found
    };
    // `d` holds a hint of each of the three, covering as much, as its searches' answers bring them.
    until_some(|| {
        let found = search(through, &query()).1;
        let hints = through.coordinator.groups().readiness(shard);
        let covers: BTreeSet<u64> = hints.iter().map(|(.., r)| r.covered).collect();
        (hits(&found) == 20 && hints.len() == 3 && covers.len() == 1).then_some(())
    });
    let fresh = Arc::new(AtomicBool::new(false));
    let others = Arc::clone(&fresh);
    let script: Script = Arc::new(move |of, _, _| {
        let says = match of == shard && !others.load(Ordering::SeqCst) {
            true => Scripted::NotFresh,
            false => Scripted::Fresh,
        };
        (says, Duration::ZERO)
    });
    script_rounds(&network, &live, &script);
    std::thread::sleep(interval);
    let rounds = power_off(&network, &ids, hung, Duration::from_secs(3600));
    let found = whole(&["allow_stale", "allow_partial"]);
    assert_eq!(found["failover"][0]["shard"], json!(shard.shard_id));
    assert_eq!(rounds.load(Ordering::SeqCst), 1, "asked once: {found}");
    // The two others fresh again. Each search asks the three in an order of its own: until one went
    // to it, then those after it, as many as begin while it is passed over.
    fresh.store(true, Ordering::SeqCst);
    let since = until_some(|| {
        std::thread::sleep(interval);
        rounds.store(0, Ordering::SeqCst);
        whole(&["allow_partial"]);
        (rounds.load(Ordering::SeqCst) == 1).then(Instant::now)
    });
    for _ in 0..30 {
        let passed_over = since.elapsed() < interval / 2;
        whole(&["allow_partial"]);
        if passed_over {
            assert_eq!(rounds.load(Ordering::SeqCst), 1, "it was gone to again");
        }
    }
    drop(gone);
}

/// thoth-ng-5eyq.103: a search whose time runs out says nothing of the Replica it was asking then.
/// Node `d`, cut off from the others, holds a Replica of Shard `t` and none of `s`, its rounds on its
/// own Replica going through the transport, whose calls a search's bound cuts as those to another
/// Node. A search by the default policy ends at its bound, its last round cut; the next, right
/// after, allowing stale and partial results, is answered by `d`'s Replica, `t` flagged. Before, the
/// first had marked it as not reached, so the second took no Replica of `t` to be there and answered
/// 503.
#[test]
fn a_replica_asked_as_a_search_s_time_ran_out_is_not_taken_as_unreached_by_the_next() {
    let network = InMemoryNetwork::new(0, Faults::default());
    let dirs: Vec<_> = (0..4).map(|_| tempfile::tempdir().unwrap()).collect();
    let (nodes, c) = two_shards(&network, &dirs, 20, |_, config| {
        config.server.shard_ops_through_transport = true;
    });
    covered(&nodes, &c);
    let ids: Vec<Uuid> = nodes.iter().map(Node::id).collect();
    let (d, s) = (0..4)
        .flat_map(|n| (0..2).map(move |s| (n, s)))
        .find(|(n, s)| !c.shards[*s].replicas().contains(&ids[*n]))
        .unwrap();
    let t = 1 - s;
    cut_off(&network, &ids, &ids[d..=d]);
    std::thread::sleep(BOUND);
    let refused = || round(&network, &nodes[d], c.identity(t));
    until_some(|| stale(&refused(), "Freshness bound").then_some(()));
    for _ in 0..2 {
        refused_retryably(&nodes[d], &query(), None);
        let (status, found) = search(&nodes[d], &asking(&["allow_stale", "allow_partial"]));
        assert_eq!(status, StatusCode::OK, "{found}");
        let coverage = json!({ "shards_answered": 1, "shards_total": 2 });
        assert_eq!(found["coverage"], coverage, "{found}");
        failover_by(&found, c.shards[t].shard_id, ids[d]);
    }
}

/// thoth-ng-5eyq.103: a search allowing stale results asks no Replica stale that was not reached a
/// moment ago, by it or by a search before it. The Search-only Replica's Node, whose view covers
/// none of the last writes, holds hints saying the three Data Replicas' cover them, each gone since,
/// the Primary Replica's Node powered off, a call to which takes a while to fail: both searches
/// through it are answered by its own Replica, and that Node is sent one round in all. Before, a
/// stale round went to it first in each, for as long again.
#[test]
fn a_stale_search_asks_no_replica_that_was_not_reached_a_moment_ago() {
    let network = InMemoryNetwork::new(0, Faults::default());
    let dirs: Vec<_> = (0..4).map(|_| tempfile::tempdir().unwrap()).collect();
    // Avoided for 3 s once not reached, so that the second search finds them so.
    let interval = Duration::from_secs(3);
    let (mut nodes, mut configs, identity) = three(&network, &dirs, (BOUND, 10), |_, config| {
        config.server.search_probe_interval = interval;
        config.server.request_deadline = Duration::from_secs(30);
    });
    let ids: Vec<Uuid> = nodes.iter().map(Node::id).collect();
    assert_eq!(search_only_at(&nodes, "fresh"), Some(3));
    answered_by(&nodes[3], ids[3], 10);
    configs[3].engine.log.seal_age = Duration::from_secs(3600);
    stop(&network, nodes.pop().unwrap());
    nodes.push(up(&configs[3], &network));
    runtime().block_on(async {
        for i in 10..20 {
            let (status, written) = until_ok(|| put(&nodes[0], i)).await;
            assert_eq!(status, StatusCode::OK, "{written}");
        }
    });
    let primary = replica_on(&nodes[0], identity).shard().expect("its Shard");
    let applied = primary.applied().map_or(0, |a| a.seq);
    let groups = nodes[3].coordinator.groups();
    until_some(|| {
        let hints = groups.readiness(identity);
        let covers = |n: &Uuid| (hints.iter().find(|(m, ..)| m == n)).map(|(.., r)| r.covered);
        let ahead = ids[..3].iter().all(|n| covers(n) >= Some(applied));
        (ahead && covers(&ids[3]) < Some(applied)).then_some(())
    });
    let refused = || round(&network, &nodes[3], identity);
    until_some(|| stale(&refused(), "Freshness bound").then_some(()));
    cut_off(&network, &ids, &ids[1..3]);
    let rounds = power_off(&network, &ids, ids[0], Duration::from_millis(400));
    // Judged once the second is answered while that Node is still passed over for the first, as
    // on a machine not held up for seconds between them.
    until_some(|| {
        std::thread::sleep(interval);
        rounds.store(0, Ordering::SeqCst);
        let sent = Instant::now();
        for search_of in ["first", "second"] {
            let (status, found) = search(&nodes[3], &asking(&["allow_stale"]));
            let answered = (status, hits(&found));
            assert_eq!(answered, (StatusCode::OK, 10), "{search_of}: {found}");
            assert_eq!(found["failover"][0]["replica"], json!(ids[3]), "{found}");
        }
        (sent.elapsed() < interval).then(|| assert_eq!(rounds.load(Ordering::SeqCst), 1))
    });
}

/// How a Replica answers a search's round for one Shard, as a test scripts it.
#[derive(Clone, Copy)]
enum Scripted {
    /// As it would: fresh, on a cluster left alone.
    Fresh,
    /// As one not fresh: refused, or answered stale, flagged, if the round lets it.
    NotFresh,
    /// Refused as not fresh, stale too, as one that applied no entry.
    Refused,
    /// Refused as unavailable, as one closing: its Node answers.
    NotServing,
    /// No answer comes back from its Node, for any Shard of the round.
    Unreached,
}

/// Given a Shard, the Node of the Replica asked and whether it may answer stale: how it answers, and
/// after how long.
type Script = Arc<dyn Fn(ShardIdentity, Uuid, bool) -> (Scripted, Duration) + Send + Sync>;

/// Has each search's round sent to one of `nodes` answered as `script` says; a Node's rounds on its
/// own Replicas too, where they go through the transport (`shard_ops_through_transport`).
fn script_rounds(network: &InMemoryNetwork, nodes: &[Node], script: &Script) {
    for node in nodes {
        let (id, own) = (node.id(), node.coordinator.in_memory_network());
        let scripted = |script: Script| {
            move |handler: Handler| -> Handler {
                Arc::new(move |request: Vec<u8>| {
                    let asked = searched(&request);
                    let says: Vec<_> = (asked.iter())
                        .map(|(s, stale)| script(*s, id, *stale))
                        .collect();
                    if says.iter().all(|(says, _)| matches!(says, Scripted::Fresh)) {
                        return handler(request);
                    }
                    let answer = handler(request);
                    Box::pin(async move {
                        let after = says.iter().map(|(_, after)| *after).max().unwrap();
                        tokio::time::sleep(after).await;
                        if (says.iter()).any(|(says, _)| matches!(says, Scripted::Unreached)) {
                            return Vec::new();
                        }
                        let mut answer: Result<ShardResponse, ApiError> =
                            ciborium::from_reader(&answer.await[..]).unwrap();
                        if let Ok(ShardResponse::Search {
                            lists, failover, ..
                        }) = &mut answer
                        {
                            failover.resize(lists.len(), false);
                            for (at, ((says, _), (shard, stale))) in
                                says.iter().zip(&asked).enumerate()
                            {
                                let not_fresh = ApiError::NotEligible {
                                    shard: *shard,
                                    from: id,
                                    why: "scripted: not fresh".into(),
                                };
                                match says {
                                    Scripted::Fresh => {}
                                    Scripted::NotFresh if *stale => failover[at] = true,
                                    Scripted::NotFresh | Scripted::Refused => {
                                        lists[at] = Err(not_fresh)
                                    }
                                    Scripted::NotServing => {
                                        lists[at] = Err(ApiError::ShardUnavailable)
                                    }
                                    Scripted::Unreached => unreachable!("no answer"),
                                }
                            }
                        }
                        let mut bytes = Vec::new();
                        ciborium::into_writer(&answer, &mut bytes).unwrap();
                        bytes
                    })
                })
            }
        };
        network.wrap(&id.to_string(), scripted(Arc::clone(script)));
        if let Some(own) = own {
            own.wrap(IN_MEMORY_NODES[1], scripted(Arc::clone(script)));
        }
    }
}

/// The Shards the search's round `request` names, each with whether it may answer stale; none for
/// any other message.
fn searched(request: &[u8]) -> Vec<(ShardIdentity, bool)> {
    use ciborium::Value;
    let Ok(Value::Map(call)) = ciborium::from_reader::<Value, _>(request) else {
        return Vec::new();
    };
    match call.first() {
        Some((Value::Text(name), op)) if name == "ShardOp" => match op.deserialized() {
            Ok(ShardRequest::Search { shards, stale, .. }) => {
                let stale = stale.into_iter().chain(std::iter::repeat(false));
                shards.into_iter().zip(stale).collect()
            }
            _ => Vec::new(),
        },
        _ => Vec::new(),
    }
}

/// thoth-ng-5eyq.103: a Replica that refused a search as not fresh longer than a probe interval ago
/// is asked again, fresh, before any is asked stale (INVARIANTS.md RS10: stale only once none may
/// answer fresh). Of Shard `s`'s Replicas, none on the Node `d` searched through, one is not
/// reached, which takes three probe intervals to tell, one is not fresh until then, and one, the
/// highest Node id, which a stale round goes to first among those covering as much, never is: each
/// search allowing stale results is answered unflagged, no Replica asked stale.
#[test]
fn a_replica_not_fresh_a_while_ago_is_asked_fresh_again_before_any_is_asked_stale() {
    let network = InMemoryNetwork::new(0, Faults::default());
    let dirs: Vec<_> = (0..4).map(|_| tempfile::tempdir().unwrap()).collect();
    let (nodes, c, d, s) = one_shard_away(&network, &dirs, Duration::from_secs(30));
    covered(&nodes, &c);
    let shard = c.identity(s);
    let replicas: Vec<Uuid> = c.shards[s].replicas().into_iter().collect();
    let [gone, later, _] = replicas[..] else {
        panic!("{replicas:?}");
    };
    // The rounds for `s`, each its Replica's Node and whether stale.
    let rounds = Arc::new(Mutex::new(Vec::new()));
    let asked = Arc::clone(&rounds);
    let script: Script = Arc::new(move |of, r, stale| {
        if of != shard {
            return (Scripted::Fresh, Duration::ZERO);
        }
        let mut asked = asked.lock().unwrap();
        // One round after the other: once `gone` was asked, the next comes as its call failed.
        let failed = asked.iter().any(|(r, _)| *r == gone);
        asked.push((r, stale));
        match r == gone {
            true => (Scripted::Unreached, PROBE_INTERVAL * 3),
            false if r == later && failed => (Scripted::Fresh, Duration::ZERO),
            false => (Scripted::NotFresh, Duration::ZERO),
        }
    });
    script_rounds(&network, &nodes, &script);
    // Each search asks the three in an order of its own: until one asked `later` before `gone`.
    until_some(|| {
        std::thread::sleep(PROBE_INTERVAL * 2);
        rounds.lock().unwrap().clear();
        let (status, found) = search(&nodes[d], &asking(&["allow_stale"]));
        assert_eq!((status, hits(&found)), (StatusCode::OK, 20), "{found}");
        let rounds = rounds.lock().unwrap().clone();
        assert_eq!(found["failover"], json!([]), "{rounds:?}: {found}");
        assert!(rounds.iter().all(|(_, stale)| !stale), "{rounds:?}");
        let first = |r| rounds.iter().position(|(to, _)| *to == r);
        (first(gone).is_some() && first(later) < first(gone)).then_some(())
    });
}

/// thoth-ng-5eyq.103: a search that paused for one Shard asks the Replicas of the others again too.
/// Of the other Shard, `t`, the Node `d` searched through holds a Replica never fresh; the next
/// asked does not serve, and the third answers. Shard `s`'s then refuse, stale too, until the search
/// pauses. After it `t`'s third is not fresh any more and the one that did not serve does, fresh: it
/// answers, `t` unflagged. With `t`'s refusals kept through the pause, it is not asked, and `d`'s
/// own answers stale.
#[test]
fn a_replica_that_refused_before_a_pause_for_another_shard_is_asked_again_after_it() {
    let network = InMemoryNetwork::new(0, Faults::default());
    let dirs: Vec<_> = (0..4).map(|_| tempfile::tempdir().unwrap()).collect();
    let (nodes, c) = two_shards(&network, &dirs, 20, |_, config| {
        config.server.request_deadline = Duration::from_secs(30);
        // `d`'s rounds on its own Replica are scripted too.
        config.server.shard_ops_through_transport = true;
    });
    covered(&nodes, &c);
    let ids: Vec<Uuid> = nodes.iter().map(Node::id).collect();
    let (d, s) = (0..4)
        .flat_map(|n| (0..2).map(move |s| (n, s)))
        .find(|(n, s)| !c.shards[*s].replicas().contains(&ids[*n]))
        .unwrap();
    until_some(|| (hits(&search(&nodes[d], &query()).1) == 20).then_some(()));
    let (shard, own) = (c.identity(s), ids[d]);
    // The rounds for `s`, those that asked it stale, and `t`'s Replica that did not serve.
    let state = Arc::new(Mutex::new((0, 0, None::<Uuid>)));
    let seen = Arc::clone(&state);
    let script: Script = Arc::new(move |of, r, stale| {
        let (rounds, refused_stale, closed) = &mut *seen.lock().unwrap();
        let paused = *refused_stale == 3;
        if of == shard {
            *rounds += 1;
            // Its first two answer beside `t`'s first two, whose refusals the search then takes.
            if *rounds <= 2 || paused {
                return (Scripted::Fresh, Duration::ZERO);
            }
            *refused_stale += usize::from(stale);
            // Past the probe interval another search's refusals would be passed over for.
            return (Scripted::Refused, PROBE_INTERVAL / 2);
        }
        let says = match r == own {
            true => Scripted::NotFresh,
            false => match (*closed.get_or_insert(r) == r, paused) {
                (true, false) => Scripted::NotServing,
                (false, true) => Scripted::NotFresh,
                _ => Scripted::Fresh,
            },
        };
        (says, Duration::ZERO)
    });
    std::thread::sleep(PROBE_INTERVAL * 2);
    script_rounds(&network, &nodes, &script);
    let (status, found) = search(&nodes[d], &asking(&["allow_stale"]));
    assert_eq!((status, hits(&found)), (StatusCode::OK, 20), "{found}");
    let (_, refused_stale, closed) = *state.lock().unwrap();
    assert_eq!(refused_stale, 3, "the search paused for `s`: {found}");
    assert_eq!(found["failover"], json!([]), "{found}");
    let by = &of_shard(&found, "freshness", c.shards[1 - s].shard_id)["replica"];
    assert_eq!(*by, json!(closed), "{found}");
}

/// thoth-ng-5eyq.103: a Node that answers is taken as reached, and refuses only the Shards it cannot
/// serve. Of the Shards `s` and `t` Node `n` holds, its Replica of `s` is closed, for good, and its
/// Replica of `t`, not fresh, is the last able to answer `t` stale, the Node `d` searched through
/// holding one that applied nothing. `s` has no Replica that serves. Each search allowing stale and
/// partial results is answered by `n`, `t` flagged, `s` left out. Before, a round naming both failed
/// whole there, each such refusal was `t`'s too, and read as `n` not reached: `t` was left out of
/// what the search asked stale, and it answered 503.
#[test]
fn a_node_that_refuses_a_shard_answers_another_stale_as_the_last_able_to() {
    let network = InMemoryNetwork::new(0, Faults::default());
    let dirs: Vec<_> = (0..4).map(|_| tempfile::tempdir().unwrap()).collect();
    let (nodes, c) = two_shards(&network, &dirs, 20, |_, config| {
        config.server.request_deadline = Duration::from_secs(30);
        // `d`'s rounds on its own Replica are scripted too.
        config.server.shard_ops_through_transport = true;
    });
    covered(&nodes, &c);
    let ids: Vec<Uuid> = nodes.iter().map(Node::id).collect();
    let (d, s) = (0..4)
        .flat_map(|n| (0..2).map(move |s| (n, s)))
        .find(|(n, s)| !c.shards[*s].replicas().contains(&ids[*n]))
        .unwrap();
    let (closed, last, own) = (c.identity(s), c.identity(1 - s), ids[d]);
    let (of_s, of_t) = (c.shards[s].replicas(), c.shards[1 - s].replicas());
    let both: Vec<Uuid> = of_s.intersection(&of_t).copied().collect();
    let [n, gone] = both[..] else {
        panic!("{both:?}");
    };
    let whole = until_some(|| {
        let found = search(&nodes[d], &query()).1;
        (hits(&found) == 20).then_some(found)
    });
    let in_t = pks_of(&whole, last.shard_id);
    let holding = nodes.iter().find(|node| node.id() == n).unwrap();
    runtime().block_on(replica_on(holding, closed).shutdown());
    // The rounds that asked `n` for both Shards, `t` stale.
    let asked_both = Arc::new(AtomicU64::new(0));
    let counted = Arc::clone(&asked_both);
    network.wrap(&n.to_string(), |handler| {
        Arc::new(move |request: Vec<u8>| {
            let asked = searched(&request);
            let both = asked.len() == 2 && asked.contains(&(last, true));
            counted.fetch_add(u64::from(both), Ordering::SeqCst);
            handler(request)
        })
    });
    let script: Script = Arc::new(move |of, r, _| {
        let says = match (of == closed, r) {
            (_, r) if r == gone => Scripted::Unreached,
            // As its Node answers.
            (true, r) if r == n => Scripted::Fresh,
            (true, _) => Scripted::NotServing,
            (false, r) if r == own => Scripted::Refused,
            (false, _) => Scripted::NotFresh,
        };
        (says, Duration::ZERO)
    });
    script_rounds(&network, &nodes, &script);
    let mut searches = 0;
    until_some(|| {
        std::thread::sleep(PROBE_INTERVAL * 2);
        let (status, found) = search(&nodes[d], &asking(&["allow_stale", "allow_partial"]));
        assert_eq!(status, StatusCode::OK, "{found}");
        let coverage = json!({ "shards_answered": 1, "shards_total": 2 });
        assert_eq!(found["coverage"], coverage, "{found}");
        assert_eq!(pks_of(&found, last.shard_id), in_t, "{found}");
        let by = &of_shard(&found, "failover", last.shard_id)["replica"];
        assert_eq!(*by, json!(n), "{found}");
        searches += 1;
        (searches >= 5 && asked_both.load(Ordering::SeqCst) > 0).then_some(())
    });
}

/// thoth-ng-5eyq.103: a search allowing stale results asks a Shard's Replicas stale after a pause as
/// before it, though the bound of its wait, 5.4 s here at a 500 ms heartbeat, passes meanwhile. None
/// answers its first stale rounds; after the pause the one asked first, the highest Node id among
/// those covering as much, is not reached, which takes past the bound to tell: the next then answers
/// stale, flagged.
#[test]
fn a_stale_round_after_a_pause_is_not_cut_by_the_bound_a_dead_node_used_up() {
    let network = InMemoryNetwork::new(0, Faults::default());
    let dirs: Vec<_> = (0..4).map(|_| tempfile::tempdir().unwrap()).collect();
    let (nodes, c) = two_shards(&network, &dirs, 20, |_, config| {
        config.server.request_deadline = Duration::from_secs(30);
        config.server.replication_heartbeat = Duration::from_millis(500);
    });
    covered(&nodes, &c);
    let ids: Vec<Uuid> = nodes.iter().map(Node::id).collect();
    let (d, s) = (0..4)
        .flat_map(|n| (0..2).map(move |s| (n, s)))
        .find(|(n, s)| !c.shards[*s].replicas().contains(&ids[*n]))
        .unwrap();
    let (shard, replicas) = (c.identity(s), c.shards[s].replicas());
    let gone = *replicas.last().unwrap();
    // `d` holds hints saying each covers every write, as its searches' answers bring them.
    let holding = nodes.iter().find(|n| replicas.contains(&n.id())).unwrap();
    let applied = replica_on(holding, shard).shard().expect("its Shard");
    let applied = applied.applied().map_or(0, |a| a.seq);
    let hinted = || {
        let whole = hits(&search(&nodes[d], &query()).1) == 20;
        let hints = nodes[d].coordinator.groups().readiness(shard);
        let covers = hints.iter().filter(|(.., r)| r.covered >= applied);
        (whole && covers.count() == 3).then_some(())
    };
    until_some(hinted);
    let bound = Duration::from_millis(5_400);
    let refused_stale = Arc::new(AtomicU64::new(0));
    let script: Script = Arc::new(move |of, r, stale| match (of == shard, r == gone) {
        (false, _) => (Scripted::Fresh, Duration::ZERO),
        (true, true) if stale => (Scripted::Unreached, bound + Duration::from_millis(500)),
        (true, true) => (Scripted::Unreached, PROBE_INTERVAL * 2),
        (true, false) if stale && refused_stale.fetch_add(1, Ordering::SeqCst) >= 2 => {
            (Scripted::NotFresh, Duration::ZERO)
        }
        (true, false) => (Scripted::Refused, Duration::ZERO),
    });
    // Past the probe interval a refusal of the searches above is passed over for.
    std::thread::sleep(PROBE_INTERVAL * 2);
    script_rounds(&network, &nodes, &script);
    let sent = Instant::now();
    let (status, found) = search(&nodes[d], &asking(&["allow_stale"]));
    assert_eq!((status, hits(&found)), (StatusCode::OK, 20), "{found}");
    assert_eq!(found["failover"][0]["shard"], json!(shard.shard_id));
    assert!(
        sent.elapsed() > bound,
        "the bound passed: {:?}",
        sent.elapsed()
    );
}

/// thoth-ng-5eyq.26.3: each Node holding a Replica of a Shard holds a readiness hint of every
/// Replica of it, no older than the stated staleness (`Groups::hints_within`), as the probes
/// carry them, saying it applied and covers every write and holds a Confirmation; a Node
/// holding none holds them too once a search through it asked them of a Replica of the Shard.
#[test]
fn every_node_routing_to_a_shard_learns_the_readiness_of_each_of_its_replicas_within_the_staleness()
{
    let network = InMemoryNetwork::new(0, Faults::default());
    let dirs: Vec<_> = (0..4).map(|_| tempfile::tempdir().unwrap()).collect();
    let (nodes, c, d, s) = one_shard_away(&network, &dirs, Duration::from_secs(4));
    covered(&nodes, &c);
    let (identity, replicas) = (c.identity(s), c.shards[s].replicas());
    let holding: Vec<&Node> = (nodes.iter())
        .filter(|n| replicas.contains(&n.id()))
        .collect();
    let applied = (holding.iter())
        .map(|n| replica_on(n, identity).shard().expect("its Shard"))
        .map(|shard| shard.applied().map_or(0, |a| a.seq))
        .max()
        .unwrap();
    assert!(applied > 0);
    let within = nodes[d].coordinator.groups().hints_within();
    let ready = |node: &Node, within: Duration| {
        let hints = node.coordinator.groups().readiness(identity);
        let known: BTreeSet<Uuid> = (hints.iter())
            .filter(|(_, age, _)| Duration::from_millis(*age) <= within)
            .filter(|(_, _, r)| (r.applied, r.covered) == (applied, applied))
            .filter(|(_, _, r)| r.confirmed.is_some() && r.building.is_empty())
            .map(|(n, ..)| *n)
            .collect();
        (known == replicas).then_some(()).ok_or(hints)
    };
    for node in holding {
        until_some(|| ready(node, within).ok());
    }
    let start = Instant::now();
    let last = until_some(|| {
        let (status, found) = search(&nodes[d], &query());
        assert_eq!((status, hits(&found)), (StatusCode::OK, 20), "{found}");
        let hints = ready(&nodes[d], within + start.elapsed());
        (hints.is_ok() || start.elapsed() > Duration::from_secs(10)).then_some(hints)
    });
    assert_eq!(last, Ok(()), "Node {d}, holding no Replica of Shard {s}");
}

/// thoth-ng-5eyq.26.3: a search allowing stale results goes first to the Replica whose view
/// covers most, as the hints its routing Node holds have it (INVARIANTS.md RS10). The Search-only
/// Replica's Node restarted to seal no Pack, writes land that its view does not cover; the two
/// other Data Replicas cut off, past the bound a search allowing stale results through its Node
/// is answered whole by the Primary Replica, flagged `failover`. Before, the Node's own Replica
/// answered first, however far behind: the writes before the restart alone; and before
/// thoth-ng-5eyq.100 at times still, as when it is sent here, the Primary Replica's hint past the
/// staleness though it answers each probe.
#[test]
fn a_search_allowing_stale_results_goes_first_to_the_replica_whose_view_covers_most() {
    let network = InMemoryNetwork::new(0, Faults::default());
    let dirs: Vec<_> = (0..4).map(|_| tempfile::tempdir().unwrap()).collect();
    let (mut nodes, mut configs, identity) = three(&network, &dirs, (BOUND, 10), |_, _| {});
    let ids: Vec<Uuid> = nodes.iter().map(Node::id).collect();
    assert_eq!(search_only_at(&nodes, "fresh"), Some(3));
    answered_by(&nodes[3], ids[3], 10);
    configs[3].engine.log.seal_age = Duration::from_secs(3600);
    stop(&network, nodes.pop().unwrap());
    nodes.push(up(&configs[3], &network));
    runtime().block_on(async {
        for i in 10..20 {
            let (status, written) = until_ok(|| put(&nodes[0], i)).await;
            assert_eq!(status, StatusCode::OK, "{written}");
        }
    });
    answered_by(&nodes[0], ids[0], 20);
    // Node 3's Replica applied every write and its view covers none of the last; Node 3 holds
    // the Primary Replica's hint saying its view covers them.
    let primary = replica_on(&nodes[0], identity).shard().expect("its Shard");
    let applied = primary.applied().map_or(0, |a| a.seq);
    let behind = replica_on(&nodes[3], identity).shard().expect("its Shard");
    until_some(|| (behind.applied().map_or(0, |a| a.seq) >= applied).then_some(()));
    let groups = nodes[3].coordinator.groups();
    until_some(|| {
        let hints = groups.readiness(identity);
        let covered = |n: Uuid| (hints.iter().find(|(m, ..)| *m == n)).map(|(.., r)| r.covered);
        let (first, last) = (covered(ids[0])?, covered(ids[3])?);
        (first >= applied && last < applied).then_some(())
    });
    // The majority lost, a probe waits its whole 2 s. One of Node 3's refused after 1.5 s puts its
    // probes that far from the Primary Replica's own, whose hint is then oldest as the next comes.
    let first = AtomicBool::new(true);
    let _before = wrap(&network, ids[0], |handler| {
        Arc::new(move |request: Vec<u8>| {
            if !probe(&request) || !first.swap(false, Ordering::SeqCst) {
                return handler(request);
            }
            let mut refused = Vec::new();
            ciborium::into_writer(&Err::<(), _>("probe refused"), &mut refused).unwrap();
            Box::pin(async move {
                tokio::time::sleep(Duration::from_millis(1_500)).await;
                refused
            })
        })
    });
    let cut = Instant::now();
    cut_off(&network, &ids, &ids[1..3]);
    std::thread::sleep(BOUND.saturating_sub(cut.elapsed()));
    for n in [0, 3] {
        let refused = || round(&network, &nodes[n], identity);
        until_some(|| stale(&refused(), "Freshness bound").then_some(()));
    }
    // Past the staleness, 4.4 s here, and well within a probe's wait more.
    let old = groups.hints_within().as_millis() as u64;
    until_some(|| {
        let hints = groups.readiness(identity);
        let (_, age, _) = hints.iter().find(|(n, ..)| *n == ids[0])?;
        (old + 400..old + 1_200).contains(age).then_some(())
    });
    let (status, whole) = search(&nodes[3], &asking(&["allow_stale"]));
    assert_eq!((status, hits(&whole)), (StatusCode::OK, 20), "{whole}");
    failover_by(&whole, identity.shard_id, ids[0]);
}

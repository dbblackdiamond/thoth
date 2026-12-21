//! Searches on any Replica of a replicated Shard, held to the Freshness bound (thoth-ng-5eyq.11;
//! replication design section 6; INVARIANTS.md RS9): Nodes in one process, on one in-memory
//! network, each over its own data directory, the clock each ages its Confirmations on hours
//! apart from the others'. Data Replicas, the Primary Replica among them, and Search-only
//! Replicas are held to the one rule.
mod common;

use axum::http::StatusCode;
use axum::Router;
use common::*;
use openraft::async_runtime::WatchReceiver;
use serde_json::{json, Value};
use std::path::Path;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};
use thoth_engine::fs::RealFs;
use thoth_engine::log::ShardIdentity;
use thoth_engine::search::metric_names::CLAUSES;
use thoth_server::config::Config;
use thoth_server::coordinator::{ApiError, Coordinator};
use thoth_server::groups::{
    APPLIED_INDEXED_LAG, APPLIED_VISIBLE_LAG, COMMITTED_APPLIED_LAG, CONFIRMATION_AGE,
    SEARCHES_REFUSED,
};
use thoth_server::shard_service::ShardClient;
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
            let (status, written) = put(&nodes[i as usize % nodes.len()], i).await;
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
    let start = Instant::now();
    loop {
        let body = decl.to_string();
        let (status, answer) = runtime().block_on(call(&nodes[0].api, "POST", COLLECTIONS, &body));
        if status == StatusCode::CREATED {
            break;
        }
        assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE, "{answer}");
        assert!(start.elapsed() < Duration::from_secs(120), "{answer}");
    }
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

/// Makes `nodes[k]` the Primary Replica of Shard `identity`.
fn hand_to(nodes: &[Node], k: usize, identity: ShardIdentity) {
    let leads = |n: &Node| {
        let m = replica_on(n, identity)
            .raft()
            .metrics()
            .borrow_watched()
            .clone();
        m.current_leader == Some(m.id)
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
    let key = Some(blake3::hash(CLUSTER_KEY.as_bytes()));
    let client = ShardClient::new(network.keyed(key).transport("test"), &to.id().to_string());
    let asked = client.search_random(vec![(identity, 1)], vec![0], 5);
    let (mut lists, ages) = runtime().block_on(asked)?;
    lists.pop().expect("one Shard's")?;
    Ok(ages.first().copied().flatten())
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
/// and refuses every search round, while every search through its Node is answered whole by
/// another Replica. Sent its Shard snapshot, it answers.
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
            // A late answer is as old as its probe: never younger than the delay. A check drops
            // what is older than the bound, so between answers the Replica holds none.
            let age = replica.freshness().age();
            assert!(age.is_none_or(|a| a >= late), "{age:?}");
        }
        runtime().block_on(async {
            let i = 100 + held.elapsed().as_millis() as u64;
            let (status, written) = put(&nodes[i as usize % 3], i).await;
            assert_eq!(status, StatusCode::OK, "{written}");
            for node in &nodes {
                let (status, got) = get(node, i).await;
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
            let (status, written) = call(&nodes[0].api, "PUT", &path, &body).await;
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
    let before = vector_clauses();
    request["pagination_token"] = first["pagination_token"].clone();
    let (status, second) = search(&nodes[1], &request);
    assert_eq!(status, StatusCode::OK, "{second}");
    assert_eq!(replica_of(&second), Some(ids[0]), "{second}");
    assert_eq!(hits(&second), 5, "{second}");
    assert_eq!(vector_clauses() - before, 1, "vector clauses run");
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

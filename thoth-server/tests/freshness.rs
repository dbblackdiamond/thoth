//! Searches on any Replica of a replicated Shard, held to the Freshness bound (thoth-ng-5eyq.11;
//! replication design section 6; INVARIANTS.md RS8): Nodes in one process, on one in-memory
//! network, each over its own data directory, the clock each ages its Confirmations on hours
//! apart from the others'. Search-only Replicas are bead thoth-ng-5eyq.10's: these tests hold
//! Data Replicas to the rule, the Primary Replica among them.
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
/// The Freshness bound of these tests' Nodes, short for a test to wait it out.
const BOUND: Duration = Duration::from_secs(2);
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

/// Three Nodes over `dirs`, Node `i` configured by [`node_config`] then `tune(i, ..)`, joined
/// to Node 0; then a Collection `fresh` of one Shard on all three, its Primary Replica on Node
/// 0, and `docs` documents written: the Nodes, their configurations and the Shard's identity.
fn three(
    network: &Arc<InMemoryNetwork>,
    dirs: &[tempfile::TempDir],
    (bound, docs): (Duration, u64),
    tune: impl Fn(usize, &mut Config),
) -> (Vec<Node>, Vec<Config>, ShardIdentity) {
    global_telemetry();
    let configs: Vec<Config> = (dirs.iter().enumerate())
        .map(|(i, d)| {
            let mut config = node_config(d.path(), i, bound);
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
    let decl = json!({ "name": "fresh", "shards": 1, "data_replicas": 3,
        "fields": { "title": { "text": {} } } });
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
        Some(catalog.collection(1, "fresh")?.identity(0))
    });
    hand_to(&nodes, 0, identity);
    runtime().block_on(async {
        for i in 0..docs {
            let (status, written) = put(&nodes[i as usize % 3], i).await;
            assert_eq!(status, StatusCode::OK, "{written}");
        }
    });
    (nodes, configs, identity)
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

/// Whether `request`, sent to a Node, is a Replica's probe for a Confirmation.
fn probe(request: &[u8]) -> bool {
    use ciborium::Value;
    let Ok(Value::Map(call)) = ciborium::from_reader::<Value, _>(request) else {
        return false;
    };
    let Some((Value::Text(name), Value::Map(fields))) = call.first() else {
        return false;
    };
    let message = fields.iter().find(|(k, _)| k.as_text() == Some("message"));
    match (name.as_str(), message) {
        ("ShardGroup", Some((_, Value::Map(message)))) => {
            message.first().and_then(|(k, _)| k.as_text()) == Some("Probe")
        }
        _ => false,
    }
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

/// Criterion 2, of Data Replicas (a Search-only Replica's is thoth-ng-5eyq.10's): the Primary
/// Replica cut off alone while the other two Data Replicas elect and acknowledge writes answers
/// no search sent through its Node later than the Freshness bound after the cut, by the test's
/// clock, each search's send time recorded; healed, it answers again.
#[test]
fn a_primary_replica_cut_off_alone_answers_no_search_sent_later_than_the_bound_after_the_cut() {
    let network = InMemoryNetwork::new(0, Faults::default());
    let dirs: Vec<_> = (0..3).map(|_| tempfile::tempdir().unwrap()).collect();
    let (nodes, _, identity) = three(&network, &dirs, (BOUND, 20), |_, _| {});
    let ids: Vec<Uuid> = nodes.iter().map(Node::id).collect();
    answered_by(&nodes[0], ids[0], 20);
    let cut = Instant::now();
    for other in &ids[1..] {
        network.partition(&ids[0].to_string(), &other.to_string());
    }
    let sent = std::thread::scope(|s| {
        let searches = s.spawn(|| {
            let mut sent = Vec::new();
            while cut.elapsed() < BOUND * 3 {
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
    let (nodes, _, identity) = three(&network, &dirs, (BOUND, 20), |_, _| {});
    let ids: Vec<Uuid> = nodes.iter().map(Node::id).collect();
    answered_by(&nodes[1], ids[1], 20);
    assert!(round(&network, &nodes[1], identity).is_ok());
    // The Primary Replica's Node answers each probe past the bound, within the 2.5 s a probe
    // waits for its answer.
    let late = BOUND + Duration::from_millis(200);
    let answered = Arc::new(AtomicU64::new(0));
    let counted = Arc::clone(&answered);
    let saved = wrap(&network, ids[0], move |handler| {
        Arc::new(move |request: Vec<u8>| {
            if !probe(&request) {
                return handler(request);
            }
            let (answer, counted) = (handler(request), Arc::clone(&counted));
            Box::pin(async move {
                tokio::time::sleep(late).await;
                let answer = answer.await;
                counted.fetch_add(1, Ordering::SeqCst);
                answer
            })
        })
    });
    let held = Instant::now();
    let replica = replica_on(&nodes[1], identity);
    while held.elapsed() < late * 4 {
        if held.elapsed() > BOUND {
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
    let stopped = nodes.pop().unwrap();
    network.stop(&ids[2].to_string());
    drop(stopped.api);
    let mut coordinator = stopped.coordinator;
    let coordinator = loop {
        match Arc::try_unwrap(coordinator) {
            Ok(stopped) => break stopped,
            Err(held) => coordinator = held,
        }
        std::thread::sleep(Duration::from_millis(10));
    };
    drop(coordinator);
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

/// Criterion 5: Node 2's indexing held, its Replica, once Seqs are written past what its
/// Segments cover, answers under an older Confirmation its view covers, until that expires;
/// its younger ones, ahead of its view, qualify nothing, so it then refuses and a search
/// through its Node is answered by another Replica.
#[test]
fn a_replica_whose_indexing_is_held_answers_under_an_older_confirmation_its_view_covers_until_it_expires(
) {
    let network = InMemoryNetwork::new(0, Faults::default());
    let dirs: Vec<_> = (0..3).map(|_| tempfile::tempdir().unwrap()).collect();
    // Node 2 never seals a Pack, so its Segments cover nothing; a longer bound, for the
    // searches between the write and the expiry.
    let bound = Duration::from_secs(4);
    let held = |i: usize, config: &mut Config| {
        if i == 2 {
            config.engine.log.seal_age = Duration::from_secs(3600);
        }
    };
    let (nodes, _, identity) = three(&network, &dirs, (bound, 0), held);
    let ids: Vec<Uuid> = nodes.iter().map(Node::id).collect();
    // Answered under a Confirmation young enough to stay within the bound past the write.
    until_some(|| {
        let found = answered_by(&nodes[2], ids[2], 0);
        (age_within(&found, bound) < 1000).then_some(())
    });
    let refused = metric(identity, SEARCHES_REFUSED).1.unwrap_or(0);
    let written = Instant::now();
    let (status, answer) = runtime().block_on(put(&nodes[0], 0));
    assert_eq!(status, StatusCode::OK, "{answer}");
    // Under a Confirmation asked for before the write, which maps to a Seq its view covers.
    let (status, found) = search(&nodes[2], &query());
    assert!(written.elapsed() < bound / 2, "{:?}", written.elapsed());
    assert_eq!(status, StatusCode::OK, "{found}");
    if replica_of(&found) != Some(ids[2]) {
        let refused = round(&network, &nodes[2], identity);
        let age = replica_on(&nodes[2], identity).freshness().age();
        panic!("{found}: Node 2's round {refused:?}, its youngest Confirmation {age:?} old");
    }
    assert_eq!(hits(&found), 0, "{found}");
    age_within(&found, bound);
    // Once that expires, it refuses, though it holds Confirmations younger than the bound.
    std::thread::sleep(bound.saturating_sub(written.elapsed()));
    let held = replica_on(&nodes[2], identity);
    let refused_now = round(&network, &nodes[2], identity);
    assert!(stale(&refused_now, "short of Seq"), "{refused_now:?}");
    assert!(held.freshness().age().is_some_and(|a| a < bound));
    let found = answered_by(&nodes[2], ids[0], 1);
    age_within(&found, bound);
    assert!(metric(identity, SEARCHES_REFUSED).1.unwrap_or(0) > refused);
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
    // Probes of the idle Shard, counted where they arrive, timed at the Primary Replica's Node.
    let (probes, latencies) = (
        Arc::new(AtomicU64::new(0)),
        Arc::new(Mutex::new(Vec::new())),
    );
    for id in &ids {
        let (probes, latencies) = (Arc::clone(&probes), Arc::clone(&latencies));
        wrap(&network, *id, move |handler| {
            Arc::new(move |request: Vec<u8>| {
                if !probe(&request) {
                    return handler(request);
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
    let (at, over) = (probes.load(Ordering::Relaxed), Duration::from_secs(20));
    std::thread::sleep(over);
    let sent = (probes.load(Ordering::Relaxed) - at) as f64 / over.as_secs_f64();
    let mut timed = latencies.lock().unwrap().clone();
    timed.sort();
    let at = |q: f64| timed[((timed.len() - 1) as f64 * q) as usize];
    eprintln!(
        "an idle Shard of 3 Data Replicas: {sent:.2} probe messages/s; probe latency at the Primary Replica's Node p50 {:?} p99 {:?} max {:?} ({} probes)",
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

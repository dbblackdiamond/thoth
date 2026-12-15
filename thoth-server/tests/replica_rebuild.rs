//! A Secondary Replica down for long, and the retention pin its Primary Replica holds for it
//! (clustering design section 9.2, thoth-ng-6xc9.20): past `server.replica_pin_timeout` the pin
//! of a Replica outside the In-sync set is raised, so compaction may take the log it lacks;
//! back, it asks for a Seq the log no longer holds as frames, and its Primary Replica has it
//! added again in place, copied anew from files, between Nodes of one release only. Back within
//! the limit, it catches up from the log, copying no file. One cut off, its Node up, and copied
//! anew while it waits on an ask, asks then for the log past its copy. One back behind a new
//! Primary Replica that compacted its log as a Secondary Replica, holding no pin for it, is
//! copied anew too (`thoth-ng-6xc9.151`, the last test, copied from `simulation_replicas.rs`).
//!
//! Three Nodes in one process, on one in-memory network, each over its own data directory, and
//! `articles` on one Shard of two Replicas, as in `replicas.rs`.
mod common;

use axum::http::StatusCode;
use axum::Router;
use common::*;
use serde_json::{json, Value};
use std::collections::BTreeSet;
use std::path::Path;
use std::sync::atomic::{AtomicU64, AtomicU8, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};
use thoth_engine::log::LogError;
use thoth_server::catalog::{replica_holder, Catalog, Collection, MoveStep, ShardRange};
use thoth_server::config::Config;
use thoth_server::coordinator::{Coordinator, Stop, REPLICA_PIN_AGE, REPLICA_PIN_HELD_BACK};
use thoth_server::host::ShardHost;
use thoth_server::transport::{Faults, Handler, InMemoryNetwork};
use uuid::Uuid;

/// A Node: its Coordinator and its API.
struct Node {
    coordinator: Arc<Coordinator>,
    api: Router,
}

impl Node {
    fn id(&self) -> Uuid {
        self.coordinator.node_id()
    }

    fn address(&self) -> String {
        let catalog = self.coordinator.catalog();
        catalog.nodes[&self.id()].addr.cluster.clone().unwrap()
    }
}

/// A Node over `dir` on `network`, holding the tests' cluster key, Packs sealed within a tenth
/// of a second, its configuration then `tune`d.
fn node(dir: &Path, network: &Arc<InMemoryNetwork>, tune: fn(&mut Config)) -> Node {
    let mut config = config(dir);
    config.server.cluster_key_file = dir.join("cluster.key");
    std::fs::write(&config.server.cluster_key_file, "cluster-key-for-tests").unwrap();
    config.engine.log.seal_age = Duration::from_millis(100);
    config.engine.log.maintenance_interval = Duration::from_millis(50);
    tune(&mut config);
    config.validate().unwrap();
    let coordinator = Coordinator::open_on(unsynced_fs(), &config, Arc::clone(network)).unwrap();
    Node {
        api: thoth_server::http::router(Arc::clone(&coordinator)),
        coordinator,
    }
}

/// Three Nodes, the first the Leader and the others joined to it; each Node stays at its
/// directory's place in `nodes` across [`Cluster::stop`] and [`Cluster::start`]. Dropped, it
/// stops its Nodes before their directories go.
struct Cluster {
    network: Arc<InMemoryNetwork>,
    dirs: Vec<tempfile::TempDir>,
    nodes: Vec<Node>,
    tune: fn(&mut Config),
}

impl Cluster {
    fn of(tune: fn(&mut Config)) -> Self {
        global_telemetry();
        let network = InMemoryNetwork::new(0, Faults::default());
        let dirs: Vec<_> = (0..3).map(|_| tempfile::tempdir().unwrap()).collect();
        let nodes: Vec<Node> = (dirs.iter())
            .map(|d| node(d.path(), &network, tune))
            .collect();
        let leader = nodes[0].id().to_string();
        runtime().block_on(async {
            for n in &nodes[1..] {
                n.coordinator.join(leader.clone()).await.unwrap();
            }
        });
        let cluster = Self {
            network,
            dirs,
            nodes,
            tune,
        };
        cluster.same();
        cluster
    }

    /// Waits until every Node reads the same Catalog, and returns it.
    fn same(&self) -> Arc<Catalog> {
        let start = Instant::now();
        loop {
            let read: Vec<Arc<Catalog>> = (self.nodes.iter())
                .map(|n| n.coordinator.catalog())
                .collect();
            if read.iter().all(|c| *c == read[0]) {
                return Arc::clone(&read[0]);
            }
            assert!(start.elapsed() < Duration::from_secs(60), "{read:#?}");
            std::thread::sleep(Duration::from_millis(10));
        }
    }

    fn at(&self, id: Uuid) -> usize {
        self.nodes.iter().position(|n| n.id() == id).unwrap()
    }

    /// Stops the Node at `at`, as for SIGTERM, and returns once its Coordinator is dropped.
    fn stop(&mut self, at: usize) {
        let node = self.nodes.remove(at);
        drop(node.api);
        assert!(stopped(node.coordinator, Duration::from_secs(60)), "held");
    }

    /// Starts the Node stopped at `at` again, over the `at`th directory, `tune`d.
    fn start_with(&mut self, at: usize, tune: fn(&mut Config)) {
        let up = node(self.dirs[at].path(), &self.network, tune);
        self.nodes.insert(at, up);
    }

    fn start(&mut self, at: usize) {
        self.start_with(at, self.tune);
    }

    /// The first Shard of `articles`, as the Leader reads it.
    fn shard(&self) -> ShardRange {
        let catalog = self.nodes[0].coordinator.catalog();
        catalog.collection(1, "articles").unwrap().shards[0].clone()
    }

    /// `articles` as every Node reads it.
    fn collection(&self) -> Collection {
        self.same().collection(1, "articles").unwrap().clone()
    }
}

impl Drop for Cluster {
    fn drop(&mut self) {
        stop_all(self.nodes.drain(..).map(|n| n.coordinator));
    }
}

/// Waits until `holds` holds, for at most `bound`, `what` saying what it waits for; returns how
/// long it waited, printed past 10 s.
fn eventually_within(bound: Duration, what: &str, mut holds: impl FnMut() -> bool) -> Duration {
    let start = Instant::now();
    while !holds() {
        assert!(start.elapsed() < bound, "{what}, after {bound:?}");
        std::thread::sleep(Duration::from_millis(20));
    }
    let took = start.elapsed();
    if took > Duration::from_secs(10) {
        println!("{what}: after {took:?}");
    }
    took
}

/// [`eventually_within`] 60 s.
fn eventually(what: &str, holds: impl FnMut() -> bool) -> Duration {
    eventually_within(Duration::from_secs(60), what, holds)
}

/// How long a copy anew may take at most: a Move's copy took past a minute on a loaded machine
/// (`replicas.rs`, `MOVE_WAIT`).
const MOVE_WAIT: Duration = Duration::from_secs(300);

/// `articles` on one Shard of two Replicas, created through the Leader; once both Replicas are
/// in its In-sync set, the Collection, its Primary Replica's Node and its Secondary Replica's.
fn created(cluster: &Cluster) -> (Collection, Uuid, Uuid) {
    let mut decl = articles(1);
    decl["replicas"] = json!(2);
    let (body, start) = (decl.to_string(), Instant::now());
    loop {
        let created = call(&cluster.nodes[0].api, "POST", COLLECTIONS, &body);
        let (status, answer) = runtime().block_on(created);
        if status == StatusCode::CREATED {
            break;
        }
        assert_eq!(answer["error"]["code"], "cluster_unavailable", "{answer}");
        assert!(start.elapsed() < Duration::from_secs(120), "{answer}");
    }
    eventually_within(Duration::from_secs(120), "both Replicas in sync", || {
        let s = cluster.collection().shards[0].clone();
        s.in_sync == s.placement
    });
    let c = cluster.collection();
    let s = &c.shards[0];
    let secondary = s.secondary_replicas().next().unwrap();
    (c.clone(), s.primary_replica.unwrap(), secondary)
}

/// Writes `doc-{i}` for each `i` of `ids` through `node`, one batch under an Op id of its own,
/// sent again while answered 504 or 503, as a client does: a write of documents written before
/// supersedes their revisions.
fn write(node: &Node, ids: std::ops::Range<u64>) {
    static WRITES: AtomicU64 = AtomicU64::new(0);
    let op = format!("write-{}", WRITES.fetch_add(1, Ordering::SeqCst));
    let documents: Vec<Value> = ids.map(batch_article).collect();
    let body = json!({ "documents": documents }).to_string();
    let (path, headers) = (
        format!("{COLLECTIONS}/articles/documents"),
        [("Op-Id", &*op)],
    );
    let start = Instant::now();
    loop {
        let sent = send(&node.api, "POST", &path, &headers, &body);
        let (status, _, answer) = runtime().block_on(sent);
        let again =
            status == StatusCode::GATEWAY_TIMEOUT || status == StatusCode::SERVICE_UNAVAILABLE;
        if !again || start.elapsed() > Duration::from_secs(60) {
            assert_eq!(status, StatusCode::OK, "{answer}");
            return;
        }
        std::thread::sleep(Duration::from_millis(50));
    }
}

/// Writes `ids` again `rounds` times, each round sealed in Packs of its own.
fn written_again(node: &Node, ids: std::ops::Range<u64>, rounds: usize) {
    for _ in 0..rounds {
        write(node, ids.clone());
        std::thread::sleep(Duration::from_millis(250));
    }
}

/// The Replica of Shard `s` of `c` the Node of id `id` holds open, once it does.
fn replica_on(cluster: &Cluster, id: Uuid, c: &Collection, s: &ShardRange) -> Arc<ShardHost> {
    let node = &cluster.nodes[cluster.at(id)];
    let found = || {
        let replicas = node.coordinator.replicas(c.id);
        replicas
            .into_iter()
            .find(|r| r.identity.shard_id == s.shard_id)
    };
    eventually(&format!("{id} opens Shard {}", s.shard_id), || {
        found().is_some()
    });
    found().unwrap()
}

/// The Seq of the retention pin `primary` holds for the Secondary Replica on Node `node`.
fn pin(primary: &ShardHost, node: Uuid) -> Option<u64> {
    let holder = replica_holder(node);
    let pins = primary.shard.retention_pins();
    pins.into_iter().find(|p| p.holder == holder).map(|p| p.seq)
}

/// The value of the gauge `name` of the Secondary Replica on Node `node` of `c`'s first Shard.
fn gauge(name: &str, c: &Collection, node: Uuid) -> f64 {
    let (id, shard, node) = (c.id.to_string(), c.identity(0).label(), node.to_string());
    let labels = [
        ("collection", id.as_str()),
        ("shard", &shard),
        ("node", &node),
    ];
    let snapshot = global_telemetry().snapshot();
    snapshot.gauge(name, &labels).unwrap_or_default()
}

/// What a call between Nodes is: its shard op, or what else it is (`FileRead`).
fn call_name(request: &[u8]) -> Option<String> {
    use ciborium::Value;
    let Ok(Value::Map(call)) = ciborium::from_reader::<Value, _>(request) else {
        return None;
    };
    match call.first()? {
        (Value::Text(call), Value::Map(op)) if call == "ShardOp" => {
            op.first()?.0.as_text().map(str::to_owned)
        }
        (Value::Text(call), _) => Some(call.clone()),
        _ => None,
    }
}

/// The calls a copy from files makes of its source.
const COPY: [&str; 3] = ["ExportShard", "ExportPart", "FileRead"];

/// The calls a Node takes from [`taken`] on until it restarts: those of a copy from files
/// ([`COPY`]), and the asks of Secondary Replicas (`ShipReplica`).
#[derive(Default)]
struct Taken {
    copies: AtomicU64,
    asks: AtomicU64,
}

fn taken(cluster: &Cluster, to: Uuid) -> Arc<Taken> {
    let taken = Arc::new(Taken::default());
    let counts = Arc::clone(&taken);
    let address = cluster.nodes[cluster.at(to)].address();
    cluster.network.wrap(&address, move |inner| -> Handler {
        let counts = Arc::clone(&counts);
        Arc::new(move |request: Vec<u8>| {
            match call_name(&request).as_deref() {
                Some(n) if COPY.contains(&n) => counts.copies.fetch_add(1, Ordering::SeqCst),
                Some("ShipReplica") => counts.asks.fetch_add(1, Ordering::SeqCst),
                _ => 0,
            };
            inner(request)
        })
    });
    taken
}

/// Waits until `secondary` holds `primary`'s whole log, committed, and each of `ids` as it does.
fn holds_alike(primary: &ShardHost, secondary: &ShardHost, ids: std::ops::Range<u64>) {
    eventually_within(
        MOVE_WAIT,
        "the Replica holds the whole log, committed",
        || {
            let end = primary.shard.durable_seq();
            primary.shard.committed_seq() == end && secondary.shard.committed_seq() == end
        },
    );
    for i in ids {
        let pk = format!("doc-{i}");
        let got = primary.shard.get(pk.as_bytes()).unwrap();
        assert!(got.is_some(), "{pk}");
        // The committed Seq moves before the PK directory records the group (L6).
        eventually(&pk, || secondary.shard.get(pk.as_bytes()).unwrap() == got);
    }
}

/// The limit the tests that pass it run under (`server.replica_pin_timeout`).
const PIN_TIMEOUT: Duration = Duration::from_secs(2);

fn short_pin(config: &mut Config) {
    config.server.replica_pin_timeout = PIN_TIMEOUT;
}

/// [`short_pin`], the Node recorded at a later release than the others.
fn short_pin_later(config: &mut Config) {
    short_pin(config);
    config.server.release = Some("0.0.5".into());
}

fn no_change(_: &mut Config) {}

/// The Secondary Replica on `secondary` is `cut_off` from its Primary Replica, and `articles`'
/// documents `0..20` are written again and again meanwhile, then `20..30`: its pin, held past
/// [`PIN_TIMEOUT`], is raised, and compaction takes Seqs it lacks.
fn left_behind(
    cluster: &mut Cluster,
    (c, primary, secondary): (&Collection, Uuid, Uuid),
    cut_off: impl FnOnce(&mut Cluster),
) {
    let s = &c.shards[0];
    write(&cluster.nodes[cluster.at(primary)], 0..20);
    let p = replica_on(cluster, primary, c, s);
    holds_alike(&p, &replica_on(cluster, secondary, c, s), 0..20);
    let asks = replica_on(cluster, secondary, c, s).shard.committed_seq() + 1;
    cut_off(cluster);
    eventually("the Replica cut off out of the In-sync set", || {
        cluster.shard().in_sync == BTreeSet::from([primary])
    });
    let held = pin(&p, secondary).unwrap();
    assert!(held < asks, "{held} {asks}");
    written_again(&cluster.nodes[cluster.at(primary)], 0..20, 6);
    write(&cluster.nodes[cluster.at(primary)], 20..30);
    // Held, the gauges show the log it holds back, until the limit.
    let mut shown = (0.0, 0.0);
    // Past the limit, raised onto the latest Pack.
    let raised = eventually("the pin raised past the limit", || {
        let bytes = gauge(REPLICA_PIN_HELD_BACK, c, secondary);
        let age = gauge(REPLICA_PIN_AGE, c, secondary);
        shown = (f64::max(shown.0, bytes), f64::max(shown.1, age));
        pin(&p, secondary).is_some_and(|seq| seq >= asks)
    });
    // Not asserted: writes slowed past the limit have the pin raised before a look shows it
    // held back; `a_secondary_replica_back_within_the_pin_timeout_...` checks the gauges.
    println!("the pin raised {raised:?} after the writes; held back at most {shown:?}");
    // Compaction takes what it lacks, which the log ships no more.
    let compacted = eventually("compaction takes Seqs the Replica lacks", || {
        let raised = pin(&p, secondary).unwrap();
        let packs = p.shard.packs().into_iter();
        let past = packs.filter(|q| q.last_seq >= asks && q.last_seq <= raised);
        let ids: Vec<u64> = past.map(|q| q.pack_id).collect();
        if ids.len() > 1 {
            let _ = p.shard.compact_packs(&ids);
        }
        let shipped = p.shard.ship_frames(asks, 1 << 20);
        matches!(shipped, Err(LogError::NotShippable { .. }))
    });
    println!("Seq {asks} not shippable {compacted:?} after the pin's raise");
}

/// CL9 bounded (thoth-ng-6xc9.20): a Secondary Replica down past `server.replica_pin_timeout`
/// holds its Primary Replica's compaction back no more, the gauges showing what its pin held
/// back until then; back, it asks for a Seq the log no longer holds, is added again in place,
/// placed all along, copied anew from files, and enters the In-sync set holding every
/// acknowledged write.
#[test]
fn a_secondary_replica_down_past_the_pin_timeout_is_copied_anew_once_back_and_enters_the_in_sync_set(
) {
    let mut cluster = Cluster::of(short_pin);
    let (c, primary, secondary) = created(&cluster);
    let b = cluster.at(secondary);
    left_behind(&mut cluster, (&c, primary, secondary), |c| c.stop(b));
    let taken = taken(&cluster, primary);
    cluster.start(b);
    let started = Instant::now();
    let mut listed = None;
    eventually_within(MOVE_WAIT, "added again, in the In-sync set", || {
        let s = cluster.shard();
        if let Some(m) = s.moving.as_ref().filter(|m| m.destination == secondary) {
            listed.get_or_insert(m.clone());
        }
        assert!(s.placement.contains(&secondary), "{s:#?}");
        s.in_sync.contains(&secondary) && s.moving.is_none()
    });
    println!(
        "added again and in sync {:?} after its start",
        started.elapsed()
    );
    let m = listed.expect("a Move added the Replica again");
    assert!(
        m.adds && m.replaces.is_none() && m.source == primary,
        "{m:?}"
    );
    assert!(taken.copies.load(Ordering::SeqCst) > 0, "copied from files");
    let c = cluster.collection();
    let s = &c.shards[0];
    let p = replica_on(&cluster, primary, &c, s);
    holds_alike(&p, &replica_on(&cluster, secondary, &c, s), 0..30);
    write(&cluster.nodes[cluster.at(primary)], 30..35);
    holds_alike(&p, &replica_on(&cluster, secondary, &c, s), 0..35);
}

/// What a Node does with the asks of Secondary Replicas (`ShipReplica`) as [`asks_to`] gates
/// them: answers them, loses them unheard, or hears them and holds their answers until it
/// answers again.
const ANSWERED: u8 = 0;
const LOST: u8 = 1;
const HELD: u8 = 2;

/// The gate of the asks the Node of id `to` hears ([`ANSWERED`] first).
fn asks_to(cluster: &Cluster, to: Uuid) -> Arc<AtomicU8> {
    let gate = Arc::new(AtomicU8::new(ANSWERED));
    let gated = Arc::clone(&gate);
    let address = cluster.nodes[cluster.at(to)].address();
    cluster.network.wrap(&address, move |inner| -> Handler {
        Arc::new(move |request: Vec<u8>| {
            let gate = Arc::clone(&gated);
            match gate.load(Ordering::SeqCst) {
                _ if call_name(&request).as_deref() != Some("ShipReplica") => inner(request),
                // An answer the asker cannot read, as a call that failed.
                LOST => Box::pin(async { Vec::new() }),
                HELD => {
                    let answer = inner(request);
                    Box::pin(async move {
                        let answer = answer.await;
                        while gate.load(Ordering::SeqCst) == HELD {
                            tokio::time::sleep(Duration::from_millis(20)).await;
                        }
                        answer
                    })
                }
                _ => inner(request),
            }
        })
    });
    gate
}

/// A Secondary Replica cut off from its Primary Replica, its Node up, past
/// `server.replica_pin_timeout`, is added again while the thread following its Primary Replica
/// waits on an ask: its Replica is removed and copied anew in the meantime, as on a host fast
/// enough to copy it between two asks (thoth-ng-6xc9.20). What that thread agreed with its
/// Primary Replica held of the Replica removed, not of the copy: it asks for the log past what
/// the copy holds, and the copy enters the In-sync set.
#[test]
fn a_secondary_replica_added_again_while_waiting_on_an_ask_asks_for_the_log_past_its_copy() {
    let mut cluster = Cluster::of(short_pin);
    let (c, primary, secondary) = created(&cluster);
    let asks = asks_to(&cluster, primary);
    // Its Primary Replica hears from it no more: a write leaves it behind.
    let lost = |cluster: &mut Cluster| {
        asks.store(LOST, Ordering::SeqCst);
        write(&cluster.nodes[cluster.at(primary)], 0..1);
    };
    left_behind(&mut cluster, (&c, primary, secondary), lost);
    asks.store(HELD, Ordering::SeqCst);
    let started = Instant::now();
    eventually_within(MOVE_WAIT, "added again, its copy made", || {
        let s = cluster.shard();
        let m = s.moving.as_ref().filter(|m| m.destination == secondary);
        m.is_some_and(|m| m.adds && m.step == MoveStep::CatchUp)
    });
    println!(
        "added again and copied {:?} after its ask",
        started.elapsed()
    );
    asks.store(ANSWERED, Ordering::SeqCst);
    let started = Instant::now();
    eventually("in the In-sync set", || {
        let s = cluster.shard();
        s.in_sync.contains(&secondary) && s.moving.is_none()
    });
    println!(
        "in sync {:?} after its asks were answered",
        started.elapsed()
    );
    let s = &c.shards[0];
    let p = replica_on(&cluster, primary, &c, s);
    holds_alike(&p, &replica_on(&cluster, secondary, &c, s), 0..30);
}

/// A Secondary Replica back within `server.replica_pin_timeout` catches up from the log its
/// Primary Replica kept for it, compaction refused past its pin meanwhile, the gauges showing
/// its age and what it held back: no Move, no file copied.
#[test]
fn a_secondary_replica_back_within_the_pin_timeout_catches_up_from_the_log_copying_no_file() {
    let mut cluster = Cluster::of(no_change);
    let (c, primary, secondary) = created(&cluster);
    let s = &c.shards[0];
    write(&cluster.nodes[cluster.at(primary)], 0..20);
    let p = replica_on(&cluster, primary, &c, s);
    holds_alike(&p, &replica_on(&cluster, secondary, &c, s), 0..20);
    let asks = replica_on(&cluster, secondary, &c, s).shard.committed_seq() + 1;
    let taken = taken(&cluster, primary);
    let b = cluster.at(secondary);
    cluster.stop(b);
    eventually("the stopped Replica out of the In-sync set", || {
        cluster.shard().in_sync == BTreeSet::from([primary])
    });
    let held = pin(&p, secondary).unwrap();
    written_again(&cluster.nodes[cluster.at(primary)], 0..20, 6);
    write(&cluster.nodes[cluster.at(primary)], 20..30);
    eventually(
        "the gauges show the pin's age and the log it holds back",
        || {
            gauge(REPLICA_PIN_HELD_BACK, &c, secondary) > 0.0
                && gauge(REPLICA_PIN_AGE, &c, secondary) > 0.0
        },
    );
    // Compaction takes nothing past the pin, which stays where it was.
    let packs = p.shard.packs().into_iter();
    let past: Vec<u64> = (packs.filter(|q| q.first_seq > held))
        .map(|q| q.pack_id)
        .collect();
    assert!(past.len() > 1, "{past:?}");
    let refused = p.shard.compact_packs(&past);
    assert!(
        matches!(refused, Err(LogError::CompactionRefused(_))),
        "{refused:?}"
    );
    assert_eq!(pin(&p, secondary), Some(held));
    assert!(p.shard.ship_frames(asks, 1 << 20).is_ok());
    cluster.start(b);
    let started = Instant::now();
    eventually_within(MOVE_WAIT, "back in the In-sync set", || {
        let s = cluster.shard();
        assert!(s.moving.is_none(), "{s:#?}");
        s.in_sync.contains(&secondary)
    });
    println!("back in sync {:?} after its start", started.elapsed());
    holds_alike(&p, &replica_on(&cluster, secondary, &c, s), 0..30);
    assert_eq!(taken.copies.load(Ordering::SeqCst), 0, "no file copied");
    assert!(cluster.shard().moving.is_none());
    eventually("the pin follows it: nothing held back", || {
        gauge(REPLICA_PIN_HELD_BACK, &c, secondary) == 0.0
    });
}

/// Owner's decision of 2026-12-10 (design sections 2 and 13.5): a Replica is copied anew from
/// files only between Nodes of one release, as a Move is (`Catalog::refuses_move`). Back on a
/// later release than its Primary Replica's, a Secondary Replica that asks for a Seq the log no
/// longer holds is not added again, and waits, placed and out of the In-sync set; on its
/// Primary Replica's release again, it is.
#[test]
fn a_replica_to_copy_anew_waits_while_its_node_runs_another_release_than_its_primary_replica_s() {
    let mut cluster = Cluster::of(short_pin);
    let (c, primary, secondary) = created(&cluster);
    let b = cluster.at(secondary);
    left_behind(&mut cluster, (&c, primary, secondary), |c| c.stop(b));
    let taken = taken(&cluster, primary);
    cluster.start_with(b, short_pin_later);
    eventually("the later release recorded", || {
        let catalog = cluster.same();
        catalog.nodes[&secondary].addr.release.as_deref() == Some("0.0.5")
    });
    // It asks, answered nothing it can append, while its Primary Replica looks many times.
    let asked = taken.asks.load(Ordering::SeqCst);
    eventually("it asks", || taken.asks.load(Ordering::SeqCst) >= asked + 3);
    let until = Instant::now() + Duration::from_secs(3);
    while Instant::now() < until {
        let s = cluster.shard();
        assert!(s.moving.is_none(), "{s:#?}");
        assert!(s.placement.contains(&secondary) && !s.in_sync.contains(&secondary));
        std::thread::sleep(Duration::from_millis(50));
    }
    assert_eq!(taken.copies.load(Ordering::SeqCst), 0, "nothing copied");
    // Its upgrade undone, on its Primary Replica's release again, it is added again.
    cluster.stop(b);
    cluster.start_with(b, short_pin);
    let started = Instant::now();
    eventually_within(MOVE_WAIT, "added again, in the In-sync set", || {
        let s = cluster.shard();
        s.in_sync.contains(&secondary) && s.moving.is_none()
    });
    println!(
        "added again and in sync {:?} after its start",
        started.elapsed()
    );
    assert!(taken.copies.load(Ordering::SeqCst) > 0, "copied from files");
    let c = cluster.collection();
    let s = &c.shards[0];
    let p = replica_on(&cluster, primary, &c, s);
    holds_alike(&p, &replica_on(&cluster, secondary, &c, s), 0..30);
}

/// The settings of `tests/simulation_replicas.rs` (`thoth-ng-6xc9.13`), from which the test
/// below is copied: the least `server.primary_replica_timeout` (3 s), a 1 s lease under 200 ms
/// of drift, a 3 s lag timeout, a 5 s request deadline, a Move stalled 30 s abandoned; and
/// Packs compacted, two at a time, every 200 ms.
fn compacting(config: &mut Config) {
    config.server.primary_replica_timeout = Duration::from_secs(3);
    config.server.replica_lease = Duration::from_secs(1);
    config.server.replica_lease_drift = Duration::from_millis(200);
    config.server.replica_lag_timeout = Duration::from_secs(3);
    config.server.request_deadline = Duration::from_secs(5);
    config.server.move_stall_timeout = Duration::from_secs(30);
    config.engine.compaction.interval = Duration::from_millis(200);
    config.engine.compaction.small_pack_count_trigger = 2;
}

/// Four Nodes on one network, each up or down, stopped before their directories go.
struct Four {
    nodes: Vec<Option<Node>>,
    network: Arc<InMemoryNetwork>,
}

impl Drop for Four {
    fn drop(&mut self) {
        stop_all(self.nodes.drain(..).flatten().map(|n| n.coordinator));
    }
}

impl Four {
    fn node(&self, n: usize) -> &Node {
        self.nodes[n].as_ref().unwrap()
    }

    fn at(&self, id: Uuid) -> usize {
        (0..self.nodes.len())
            .find(|n| (self.nodes[*n].as_ref()).is_some_and(|x| x.id() == id))
            .unwrap()
    }

    /// The Replica of Shard 1 of Collection `c` that Node `n` holds.
    fn replica(&self, n: usize, c: Uuid) -> Arc<ShardHost> {
        let held = self.node(n).coordinator.replicas(c);
        held.into_iter().find(|h| h.identity.shard_id == 1).unwrap()
    }

    /// Stops Node `n`, crashed or stopped as `planned`, unreached from then on.
    fn down(&mut self, n: usize, planned: bool) {
        let node = self.nodes[n].take().unwrap();
        if planned {
            node.coordinator.stop(Stop::Terminated);
            node.coordinator.close();
        }
        self.network.stop(&node.id().to_string());
        drop(node.api);
        assert!(stopped(node.coordinator, Duration::from_secs(60)));
    }
}

/// Found by the simulation (`thoth-ng-6xc9.13`, bug `thoth-ng-6xc9.151`): a Secondary Replica down
/// while its
/// Shard took writes asks, once back, the Replica named the Primary Replica meanwhile for the log
/// from the Seq after its own; that Replica compacted its log as a Secondary Replica, holding no
/// retention pin for the other, so it cannot ship that Seq (`LogError::NotShippable`, CL9). It
/// has it added again in place, copied anew from files (`Change::AddReplicaAgain`), and the
/// Replica enters its In-sync set.
///
/// Four Nodes, the first the Leader and the one voter, holding no Replica; `replicas` 3 on the
/// others. The Secondary Replica on `x` stops; writes overwrite two keys until the other
/// Secondary Replica, on `b`, can no longer ship from the Seq after `x`'s; the Primary
/// Replica's Node stops as planned, so `b` is named; `x` starts again, and must enter `b`'s
/// In-sync set.
#[test]
fn a_secondary_replica_behind_a_new_primary_replica_s_compacted_log_enters_the_in_sync_set_again() {
    global_telemetry();
    let network = InMemoryNetwork::new(0, Faults::default());
    let dirs: Vec<_> = (0..4).map(|_| tempfile::tempdir().unwrap()).collect();
    let up = |n: usize| node(dirs[n].path(), &network, compacting);
    let mut cluster = Four {
        nodes: (0..4).map(|n| Some(up(n))).collect(),
        network: Arc::clone(&network),
    };
    let rt = runtime();
    let leader = cluster.node(0).id();
    let retried = |call: &dyn Fn() -> Result<(), thoth_server::coordinator::ApiError>| {
        let began = Instant::now();
        while let Err(e) = call() {
            assert!(began.elapsed() < Duration::from_secs(60), "{e}");
            std::thread::sleep(Duration::from_millis(100));
        }
    };
    for n in 1..4 {
        let c = &cluster.node(n).coordinator;
        retried(&|| rt.block_on(c.join(leader.to_string())));
    }
    let l = &cluster.node(0).coordinator;
    retried(&|| rt.block_on(l.set_voter_count(1)));
    retried(&|| rt.block_on(l.drain(leader, true)));
    let body = json!({ "name": "articles", "replicas": 3, "fields": { "year": {} } }).to_string();
    eventually_within(Duration::from_secs(120), "created", || {
        let created = call(&cluster.node(0).api, "POST", COLLECTIONS, &body);
        rt.block_on(created).0 == StatusCode::CREATED
    });
    let read = |cluster: &Four, n: usize| {
        let catalog = cluster.node(n).coordinator.catalog();
        catalog.collection(1, "articles").unwrap().shards[0].clone()
    };
    eventually_within(Duration::from_secs(120), "every Replica in sync", || {
        let s = read(&cluster, 0);
        s.in_sync == s.placement && s.placement.len() == 3
    });
    let s = read(&cluster, 0);
    let c = (cluster.node(0).coordinator.catalog())
        .collection(1, "articles")
        .unwrap()
        .id;
    let p = cluster.at(s.primary_replica.unwrap());
    let others: Vec<usize> = (s.placement.iter().map(|n| cluster.at(*n)))
        .filter(|n| *n != p)
        .collect();
    let (b, x) = (others[0], others[1]);
    let put = |cluster: &Four, i: u64| {
        let path = document(&format!("k{}", i % 2));
        let (op, body) = (
            format!("w{i}"),
            json!({ "fields": { "year": i } }).to_string(),
        );
        let headers = [("Op-Id", op.as_str())];
        let sent = send(&cluster.node(p).api, "PUT", &path, &headers, &body);
        rt.block_on(sent).0
    };
    // Sent again under its Op id while it times out, as on a host under load.
    for i in 0..20 {
        eventually("a write", || put(&cluster, i) == StatusCode::OK);
    }
    let from = cluster.replica(x, c).shard.durable_seq() + 1;
    cluster.down(x, false);
    // Compaction drops a superseded Put only once b's PK directory and Segments cover the
    // Revision superseding it (CC2), which writes outrun while they go on, as on a fast host: so
    // each round writes, waits until both cover what b holds, then compacts b's Packs. The PK
    // directory flushes at its memtable budget, which two keys never fill (thoth-ng-6xc9.169).
    let (mut i, began, mut told) = (20, Instant::now(), Instant::now());
    let floor = |host: &ShardHost| {
        let pin = host.shard.pin();
        let m = pin.manifest();
        let packs = host.shard.packs();
        let cuts: Vec<u64> = (m.visibility.pending_jobs.iter())
            .map(|j| j.snapshot_cut)
            .collect();
        format!(
            "durable {} pk_directory_seq {} segment_coverage {} (Segments {}) job cuts {cuts:?} Packs {} first {:?}",
            host.shard.durable_seq(),
            host.shard.pk_directory_seq(),
            m.segment_coverage(),
            m.segments.len(),
            packs.len(),
            packs.first().map(|q| (q.first_seq, q.last_seq, q.record_count)),
        )
    };
    loop {
        // Some time out while x leaves the In-sync set.
        for _ in 0..20 {
            i += 1;
            put(&cluster, i);
        }
        let host = cluster.replica(b, c);
        let round = Instant::now();
        while round.elapsed() < Duration::from_secs(5) {
            host.shard.flush_pk_directory().unwrap();
            let held = host.shard.durable_seq();
            let covered = host.shard.pin().manifest().segment_coverage();
            if host.shard.pk_directory_seq() >= held && covered >= held {
                break;
            }
            std::thread::sleep(Duration::from_millis(50));
        }
        // Refused while background compaction takes some of them first: asked again.
        let mut compacted = None;
        for _ in 0..50 {
            let horizon = host.shard.pk_directory_seq();
            let packs = host.shard.packs().into_iter();
            let ids: Vec<u64> = (packs.filter(|q| q.last_seq <= horizon))
                .map(|q| q.pack_id)
                .collect();
            if ids.len() < 2 {
                break;
            }
            let outcome = host.shard.compact_packs(&ids).map(|_| ids.len());
            let done = outcome.is_ok();
            compacted = Some(outcome);
            if done {
                break;
            }
            std::thread::sleep(Duration::from_millis(20));
        }
        if host.shard.ship_frames(from, u64::MAX).is_err() {
            break;
        }
        if told.elapsed() > Duration::from_secs(3) {
            println!(
                "b ships from Seq {from} still: {}, its Packs compacted {compacted:?}",
                floor(&host)
            );
            told = Instant::now();
        }
        let waited = began.elapsed();
        assert!(
            waited < Duration::from_secs(120),
            "b's log ships from x's next Seq {from} no more, after {waited:?}: {}, its Packs compacted {compacted:?}",
            floor(&host)
        );
    }
    println!(
        "b ships from Seq {from} no more {:?} after x's stop",
        began.elapsed()
    );
    cluster.down(p, true);
    let named = cluster.node(b).id();
    eventually_within(
        Duration::from_secs(60),
        "b named the Primary Replica",
        || read(&cluster, b).primary_replica == Some(named),
    );
    cluster.nodes[x] = Some(up(x));
    let id = cluster.node(x).id();
    let took = eventually_within(Duration::from_secs(60), "x in b's In-sync set", || {
        read(&cluster, b).in_sync.contains(&id)
    });
    println!("x entered b's In-sync set {took:?} after its start");
    drop(cluster);
}

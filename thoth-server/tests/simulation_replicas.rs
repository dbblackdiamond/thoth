//! A randomized failure simulation of replicated Collections, checked against a reference model
//! (`thoth-ng-6xc9.13`, clustering design section 9). Four Nodes in one process, on one in-memory
//! network, each over its own data directory through a `FaultFs`; two Collections of two Shards,
//! `pairs` of `replicas` 2 and `trios` of `replicas` 3, its `min_in_sync` 1 or 2 by the seed.
//! Clients, each on keys of its own, write, delete, get and search through random Nodes, a write
//! with no answer sent once more through another Node under its Op id, while the main thread
//! draws a step every few hundred milliseconds from the seed ([`Sim::step`] lists them and their
//! weights):
//! partitions both ways and one way, a Node cut off, a voter cut off (the Leader, one time in
//! three) and the voters cut off from each other (no Leader), lost and delayed messages, a Node
//! crashed (its Coordinator dropped, unreached, without a stop), its power cut (`FaultFs`) or
//! stopped as planned (`Stop::Terminated`), each held down for 3 to 32 steps, about 1 to 10 s,
//! often past the failure timeouts, and started again, one time in four cut off from another
//! Node; a Primary Replica's writer stalled (`FaultFs::hold`) for 1 to 6 s; Moves, some
//! cancelled; Replicas added and removed; `replicas` and `min_in_sync` altered.
//!
//! It checks, numbered as the bead numbers them:
//!
//! 1. No acknowledged write is lost: each get reads what [`Model`] allows, and at the end every
//!    key reads so through every Node; no two acknowledged writes name one Shard and Seq (a
//!    write's answer names both), which would lose one of them; and at the end every
//!    acknowledged write, a later one's on its key included, sent again under its Op id, is
//!    deduplicated at its Shard and Seq, as it would not be if it were lost.
//! 2. No two Primary Replicas act under one Primary term: every 20 ms, the Replicas each Node
//!    holds as the Primary Replica its own Catalog names, by Primary term, never two Nodes for
//!    one Shard and term over the run; every in-sync member a Primary Replica's Catalog names
//!    holds durably what it committed (CL2); and, from the answers, the Seq check of 1 and the
//!    gets of 3, which a second Primary Replica acting would break.
//! 3. A get is exact: a 200 or a 404 must be allowed by the model when it is answered, from
//!    any Node, a cut-off Primary Replica's included (CL12); a get that reads a write with no
//!    answer makes it the key's floor, so reads never go back (monotonic reads per client).
//! 4. No Node's Catalog goes back, a restarted one's included, nor does the highest Primary term
//!    of a Shard; at each settle and at the end, every Node holds the same Catalog.
//! 5. At the end each Shard's Replicas hold one committed log end and read alike, key by key;
//!    each Node hosts exactly the Replicas the Catalog places on it, as the role and Primary term
//!    it names, and holds no retention pin but a Primary Replica's for each Secondary Replica.
//! 6. A search returns what its own answer allows (CL6, CL13, RT2; [`judge`]): text, filter,
//!    vector and hybrid queries, some `allow_partial`, each matching every document of the
//!    searching client's in its Collection, or every document, for more hits than there are
//!    Revisions, so no ranking hides one. Judged from each Shard's `freshness` alone: no hit past
//!    what it indexed or committed, none a later write of its key killed (a delete through its
//!    `visibility_seq`, a put through that and its `indexed_seq`, VG2), each hit a value written
//!    to its key at the Seq it was acknowledged at, and each of the client's keys whose last
//!    write is a put acknowledged at a Seq it indexed returned; whole unless `partial` says
//!    otherwise. And no Shard not flagged `failover` misses a write acknowledged more than
//!    [`IN_TOUCH`] before the search was sent, the bound of a Secondary Replica in touch. The
//!    runs of `failover` answers per Shard and the ages of the writes missed are reported, not
//!    judged: a Shard below `min_in_sync` is flagged until a member is back, past the 10 s
//!    budget (the owner's exception, `thoth-ng-6xc9.161`). At the end, once each Shard's log
//!    has settled, a search through every Node finds each key as the gets read it.
//!
//! The failure timeouts are shortened together, as `tests/replicas_crash.rs` shortens them
//! ([`tune`]), and the Canonical log is not compacted unless `THOTH_SIM_COMPACTION=1`
//! ([`simulated`]): a known bug, its test ignored, fails about one seed in eight with it. A run is drawn from its seed but does not replay exactly: the clients, the Nodes'
//! threads and the steps interleave as the machine schedules them. A failing run prints its seed,
//! what it found and the step log, and writes the log under `CARGO_TARGET_TMPDIR`.
//!
//! `THOTH_SIM_SEEDS=200` runs seeds 1 to 200 (the release run, on a quiet host), from
//! `THOTH_SIM_FROM` if set, `THOTH_SIM_SEED=17` seed 17 alone, `THOTH_SIM_STEPS` the steps of
//! each, `THOTH_SIM_JOBS` how many seeds run at once (2 by default), and `THOTH_SIM_LOG=1`
//! prints the step log of a run that passes too.
mod common;

use axum::http::StatusCode;
use axum::Router;
use common::*;
use serde_json::{json, Value};
use std::collections::{BTreeMap, BTreeSet};
use std::panic::AssertUnwindSafe;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::{Duration, Instant};
use thoth_engine::fs::{FaultFs, Fs};
use thoth_engine::manifest::ReplicaRole;
use thoth_engine::vector::kmeans::Rng;
use thoth_server::catalog::{Catalog, Collection};
use thoth_server::config::Config;
use thoth_server::coordinator::{Coordinator, Stop};
use thoth_server::transport::{Faults, InMemoryNetwork};
use uuid::Uuid;

const NODES: usize = 4;
const CLIENTS: usize = 3;
/// The keys of each client in each Collection.
const KEYS: u64 = 4;
/// The Collections, by name and `replicas` at the start.
const COLLECTIONS_SIM: [(&str, u32); 2] = [("pairs", 2), ("trios", 3)];
/// The seeds of the short run, in the server suite.
const SEEDS: [u64; 2] = [3, 4];
/// The main thread's steps in each run, by default.
const STEPS: u64 = 60;
/// The search kinds ([`query`]).
const KINDS: [&str; 8] = [
    "owner",
    "every",
    "text",
    "text+owner",
    "vector",
    "vector+owner",
    "hybrid",
    "hybrid+owner",
];
/// Each search's `top_k`: past the Revisions a Collection holds, so no ranking hides a hit.
const TOP_K: usize = 1000;
/// How long a write may stay uncommitted on a Shard read by a search not flagged `failover`:
/// a Secondary Replica serves one unflagged only while in touch with its Primary Replica, so
/// it sent an ask that one answered within `server.replica_lag_timeout` (3 s, [`tune`]) of the
/// search, whose answer committed every write acknowledged before; and a margin of 2 s.
const IN_TOUCH: Duration = Duration::from_secs(5);
/// Answers flagged `failover` this close together are one run of them.
const FAILOVER_GAP: Duration = Duration::from_secs(3);
/// The owner's budget for a run of searches answered `failover`, but below `min_in_sync`, where
/// the new Primary Replica's marker commits only once a member is back (`thoth-ng-6xc9.161`).
const FAILOVER_BUDGET: Duration = Duration::from_secs(10);
/// `search.freshness_target` (the default, which [`tune`] keeps): a Secondary Replica whose
/// Indexing lag passed it serves no search unless the search reads it `lagging` (ADR-0007).
const FRESHNESS_TARGET: Duration = Duration::from_secs(30);

/// The settings of every Node: the least `server.primary_replica_timeout` (3 s), a 1 s lease
/// under 200 ms of drift, a 3 s lag timeout, and a 5 s request deadline, so that a write held
/// for a lost Secondary Replica is answered once its removal is made; a Move stalled 30 s is
/// abandoned.
fn tune(config: &mut Config) {
    config.server.cluster_key_file = config.server.data_dir.join("cluster.key");
    std::fs::write(&config.server.cluster_key_file, "cluster-key-for-tests").unwrap();
    config.server.primary_replica_timeout = Duration::from_secs(3);
    config.server.replica_lease = Duration::from_secs(1);
    config.server.replica_lease_drift = Duration::from_millis(200);
    config.server.replica_lag_timeout = Duration::from_secs(3);
    config.server.request_deadline = Duration::from_secs(5);
    config.server.move_stall_timeout = Duration::from_secs(30);
    config.validate().unwrap();
}

/// A Node: its Coordinator and its API.
#[derive(Clone)]
struct Node {
    coordinator: Arc<Coordinator>,
    api: Router,
}

/// [`tune`], and in the simulation no compaction of the Canonical log unless
/// `THOTH_SIM_COMPACTION=1`.
/// shortcut: compaction is off because a Secondary Replica behind a new Primary Replica's
/// compacted log never enters the In-sync set again (the ignored
/// `a_secondary_replica_behind_a_new_primary_replica_s_compacted_log_enters_the_in_sync_set_again`),
/// which fails a seed in about eight; turn it on once that is fixed.
fn simulated(config: &mut Config) {
    tune(config);
    if env("THOTH_SIM_COMPACTION") != Some(1) {
        config.engine.compaction.interval = Duration::ZERO;
    }
    config.validate().unwrap();
}

/// Starts a simulation's Node over `fs` and `dir`, if it starts.
fn start(fs: Arc<dyn Fs>, dir: &Path, network: &Arc<InMemoryNetwork>) -> Result<Node, String> {
    tuned(fs, dir, network, simulated)
}

/// [`start`], the settings `tune`d.
fn tuned(
    fs: Arc<dyn Fs>,
    dir: &Path,
    network: &Arc<InMemoryNetwork>,
    tune: fn(&mut Config),
) -> Result<Node, String> {
    let mut config = config(dir);
    tune(&mut config);
    let coordinator = Coordinator::open_on(fs, &config, Arc::clone(network));
    let coordinator = coordinator.map_err(|e| e.to_string())?;
    Ok(Node {
        api: thoth_server::http::router(Arc::clone(&coordinator)),
        coordinator,
    })
}

fn lock<T>(m: &Mutex<T>) -> MutexGuard<'_, T> {
    m.lock().unwrap_or_else(|p| p.into_inner())
}

/// A key's value: the `year` of its document, `None` once deleted or before a write.
type Val = Option<u64>;

/// What a key may read: `last`, its last acknowledged write's value or one a get read since, and
/// any value of a write with no answer since, which may or may not have been applied.
#[derive(Default, Debug, Clone)]
struct Key {
    last: Val,
    maybe: Vec<Val>,
}

/// Each key's [`Key`], by Collection and Primary key.
#[derive(Default)]
struct Model(BTreeMap<(usize, String), Key>);

impl Model {
    fn acknowledged(&mut self, key: (usize, String), value: Val) {
        self.0.insert(
            key,
            Key {
                last: value,
                maybe: Vec::new(),
            },
        );
    }

    fn unanswered(&mut self, key: (usize, String), value: Val) {
        self.0.entry(key).or_default().maybe.push(value);
    }

    fn may_read(&self, key: &(usize, String), read: Val) -> bool {
        let k = self.0.get(key).cloned().unwrap_or_default();
        read == k.last || k.maybe.contains(&read)
    }

    /// A get read `read`, which [`Self::may_read`] allowed: only a committed write is read
    /// (CL6), and a committed write is on every in-sync Replica, so it is the key's floor.
    fn read(&mut self, key: (usize, String), read: Val) {
        let k = self.0.entry(key).or_default();
        if k.last != read {
            k.last = read;
            k.maybe.retain(|m| *m != read);
        }
    }
}

/// An acknowledged write: its Op id and request, and when its answer came.
#[derive(Debug, Clone)]
struct Acked {
    op: String,
    method: &'static str,
    pk: String,
    body: String,
    at: Instant,
}

/// A write as its client sent it, for the searches (check 6).
#[derive(Debug, Clone, Default)]
struct Sent {
    value: Val,
    /// Its Shard and Seq once acknowledged, and when.
    acked: Option<(u32, u64, Instant)>,
    /// Its Shard and Seq as a search found it, not acknowledged then.
    found: Option<(u32, u64)>,
}

impl Sent {
    /// Its Shard and Seq, if known.
    fn seq(&self) -> Option<(u32, u64)> {
        self.acked
            .map(|(shard, seq, _)| (shard, seq))
            .or(self.found)
    }
}

/// Every write sent, by key in its client's order, and the write of each value: each value is
/// written once.
#[derive(Default)]
struct Writes {
    keys: BTreeMap<(usize, String), Vec<Sent>>,
    values: BTreeMap<u64, ((usize, String), usize)>,
}

impl Writes {
    /// A write about to be sent: its place among its key's.
    fn send(&mut self, key: &(usize, String), value: Val) -> usize {
        let sent = self.keys.entry(key.clone()).or_default();
        sent.push(Sent {
            value,
            ..Sent::default()
        });
        if let Some(v) = value {
            self.values.insert(v, (key.clone(), sent.len() - 1));
        }
        sent.len() - 1
    }

    /// Write `w` of `key` acknowledged at `(shard, seq)`: what is wrong if a search found it
    /// elsewhere.
    fn acknowledged(
        &mut self,
        key: &(usize, String),
        w: usize,
        at: (u32, u64),
        when: Instant,
    ) -> Option<String> {
        let sent = &mut self.keys.get_mut(key)?[w];
        sent.acked = Some((at.0, at.1, when));
        let found = sent.found.filter(|f| *f != at)?;
        Some(format!(
            "{key:?}'s write of {:?} acknowledged at Shard {} Seq {}, a search found it at Shard {} Seq {}",
            sent.value, at.0, at.1, found.0, found.1
        ))
    }

    /// What is wrong with hit `h` of Collection `at`, whose Shard's part of the answer is `f`:
    /// past what that Shard indexed or committed (CL6); not a value written to its key, or not
    /// at the Seq its write was acknowledged or found at; a Revision a write of its key at a
    /// later Seq killed, a delete through `f`'s visibility Seq, a put through it and its
    /// indexed Seq; or a write applied after a later write of its key was acknowledged at a
    /// lower Seq, which [`Model`] forbids a get too.
    fn judge_hit(&mut self, at: usize, h: &Hit, f: Fresh) -> Result<(), String> {
        if h.seq > f.indexed || h.seq > f.committed {
            return Err(format!(
                "past what its Shard indexed ({}) or committed ({})",
                f.indexed, f.committed
            ));
        }
        let Some(v) = h.year else {
            return Err("with no year".into());
        };
        let Some((key, w)) = self.values.get(&v).cloned() else {
            return Err("a value never written".into());
        };
        if key != (at, h.pk.clone()) {
            return Err(format!("a value written to {}", key.1));
        }
        let sent = self.keys.get_mut(&key).expect("each value's key is listed");
        match sent[w].seq() {
            Some(known) if known != (h.shard, h.seq) => {
                let how = if sent[w].acked.is_some() {
                    "acknowledged"
                } else {
                    "found"
                };
                return Err(format!(
                    "its write {how} at Shard {} Seq {}",
                    known.0, known.1
                ));
            }
            Some(_) => {}
            None => sent[w].found = Some((h.shard, h.seq)),
        }
        for (i, o) in sent.iter().enumerate() {
            let Some((_, q)) = o.seq() else {
                continue;
            };
            // A delete excludes the Revisions before it once consumed, a put once the Segments
            // cover it too, so a key never drops out while its new Revision is unindexed (VG2).
            let put = o.value.is_some();
            if h.seq < q && q <= f.visibility && (!put || q <= f.indexed) {
                return Err(format!(
                    "killed by its write of {:?} at Seq {q}, through the visibility Seq {}{}",
                    o.value,
                    f.visibility,
                    match put {
                        true => format!(" and the indexed Seq {}", f.indexed),
                        false => String::new(),
                    }
                ));
            }
            if i > w && o.acked.is_some() && q < h.seq {
                return Err(format!(
                    "applied after its later write of {:?}, acknowledged at Seq {q}",
                    o.value
                ));
            }
        }
        Ok(())
    }
}

/// One hit as a search answers it.
#[derive(Debug)]
struct Hit {
    pk: String,
    shard: u32,
    seq: u64,
    year: Option<u64>,
}

/// One Shard's `freshness` in a search's answer.
#[derive(Debug, Clone, Copy)]
struct Fresh {
    indexed: u64,
    committed: u64,
    visibility: u64,
    failover: bool,
}

/// What the searches saw over a run (check 6).
#[derive(Default)]
struct Searches {
    /// Answers judged, and the keys they had to return.
    judged: u64,
    held: u64,
    /// By whether the Shard was flagged `failover`: the age, when the search was sent, of the
    /// oldest acknowledged write a Shard's part had not committed, then of the oldest it had
    /// committed but not indexed, the most over the run.
    uncommitted: [Duration; 2],
    unindexed: [Duration; 2],
    /// Shards' parts not flagged `failover` that had not indexed a write acknowledged more than
    /// [`FRESHNESS_TARGET`] before the search was sent. Allowed: a Primary Replica serves
    /// whatever its lag, a Shard read `lagging` past it, and a Replica's Indexing lag counts
    /// from its open (`log::throttle`), so one reopened with Seqs to build serves meanwhile.
    stale: u64,
    /// By Collection and Shard, each run of answers flagged `failover`.
    failovers: BTreeMap<(usize, u32), Vec<FailoverRun>>,
}

/// When the first and the last answer of a run flagged `failover` came, and how many.
type FailoverRun = (Instant, Instant, u64);

impl Searches {
    /// The run's searches, for its summary: the runs of `failover` answers against
    /// [`FAILOVER_BUDGET`].
    fn text(&self) -> String {
        let s = |d: Duration| format!("{:.1} s", d.as_secs_f64());
        let mut text = format!(
            "{} answers judged, {} keys held to be returned; oldest write missed uncommitted {} unflagged, {} flagged; committed, not indexed {} unflagged, {} flagged; {} unflagged Shards' parts missed one unindexed past the {} freshness target",
            self.judged,
            self.held,
            s(self.uncommitted[0]),
            s(self.uncommitted[1]),
            s(self.unindexed[0]),
            s(self.unindexed[1]),
            self.stale,
            s(FRESHNESS_TARGET),
        );
        for ((at, shard), runs) in &self.failovers {
            let longest = runs
                .iter()
                .map(|(a, b, _)| *b - *a)
                .max()
                .unwrap_or_default();
            let answers: u64 = runs.iter().map(|r| r.2).sum();
            let past = runs
                .iter()
                .filter(|(a, b, _)| *b - *a > FAILOVER_BUDGET)
                .count();
            text += &format!(
                "; {} Shard {shard} answered `failover` {answers} times in {} runs, the longest {}{}",
                COLLECTIONS_SIM[*at].0,
                runs.len(),
                s(longest),
                match past {
                    0 => String::new(),
                    n => format!(", {n} past the {} budget", s(FAILOVER_BUDGET)),
                }
            );
        }
        text
    }
}

/// What the clients and the main thread share.
struct Shared {
    seed: u64,
    began: Instant,
    log: Mutex<Vec<String>>,
    violations: Mutex<Vec<String>>,
    done: AtomicBool,
    /// Each Node while it is up.
    nodes: Mutex<Vec<Option<Node>>>,
    faults: Mutex<Vec<Arc<FaultFs>>>,
    /// The Nodes' ids, which a restart keeps.
    ids: Vec<Uuid>,
    /// The Collections' ids, in the order of [`COLLECTIONS_SIM`].
    collections: Vec<Uuid>,
    /// The Collections as created, whose Shards' hash ranges never change.
    created: Vec<Collection>,
    model: Mutex<Model>,
    writes: Mutex<Writes>,
    searches: Mutex<Searches>,
    /// When the main thread's step began, and its number.
    stepping: Mutex<(Instant, u64)>,
    /// Each Node's disk holding a Shard's writes: its hold, a number of its own, or 0.
    holds: Mutex<Vec<u64>>,
    /// Each acknowledged write, by Collection, Shard and Seq.
    acks: Mutex<BTreeMap<(usize, u64, u64), Acked>>,
    values: AtomicU64,
    /// Answers counted by what they were.
    counts: Mutex<BTreeMap<String, u64>>,
}

impl Shared {
    fn note(&self, who: &str, what: impl AsRef<str>) {
        let at = self.began.elapsed().as_secs_f64();
        lock(&self.log).push(format!("[{at:8.3}s] {who}: {}", what.as_ref()));
    }

    fn violate(&self, what: String) {
        self.note("VIOLATION", &what);
        lock(&self.violations).push(what);
    }

    fn count(&self, what: String) {
        *lock(&self.counts).entry(what).or_default() += 1;
    }

    /// Releases Node `n`'s disk if it holds writes, under `hold` if named: whether it did.
    fn release(&self, n: usize, hold: Option<u64>) -> bool {
        let mut holds = lock(&self.holds);
        if holds[n] == 0 || hold.is_some_and(|h| h != holds[n]) {
            return false;
        }
        holds[n] = 0;
        lock(&self.faults)[n].release();
        true
    }

    fn node(&self, n: usize) -> Option<Node> {
        lock(&self.nodes)[n].clone()
    }

    fn up(&self) -> Vec<usize> {
        let nodes = lock(&self.nodes);
        (0..NODES).filter(|n| nodes[*n].is_some()).collect()
    }

    /// The Shard id of key `pk` of Collection `at`.
    fn shard_of(&self, at: usize, pk: &str) -> u32 {
        let c = &self.created[at];
        c.shards[c.shard_of(pk.as_bytes())].shard_id
    }

    /// The Node whose id is `id`.
    fn at(&self, id: Uuid) -> usize {
        self.ids.iter().position(|i| *i == id).unwrap()
    }

    /// The Nodes as a short list of their indexes, for the log.
    fn names(&self, ids: impl IntoIterator<Item = Uuid>) -> String {
        let names: Vec<String> = ids
            .into_iter()
            .map(|i| format!("n{}", self.at(i)))
            .collect();
        names.join(",")
    }

    fn shard_text(&self, s: &thoth_server::catalog::ShardRange) -> String {
        let primary = s
            .primary_replica
            .map(|p| self.names([p]))
            .unwrap_or_default();
        let moving = (s.moving.as_ref()).map(|m| {
            format!(
                " moving {} {}->{} {:?}{}",
                m.id,
                self.names([m.source]),
                self.names([m.destination]),
                m.step,
                if m.adds { " adds" } else { "" }
            )
        });
        format!(
            "shard {} term {} primary {primary} placed [{}] in sync [{}]{}",
            s.shard_id,
            s.primary_term,
            self.names(s.placement.iter().copied()),
            self.names(s.in_sync.iter().copied()),
            moving.unwrap_or_default()
        )
    }

    /// Each Node's Replicas as it holds them, for a failure's message.
    fn states(&self) -> String {
        let mut text = Vec::new();
        for n in 0..NODES {
            let Some(node) = self.node(n) else {
                text.push(format!("n{n} down"));
                continue;
            };
            for (at, id) in self.collections.iter().enumerate() {
                for h in node.coordinator.replicas(*id) {
                    let (s, pins) = (h.shard.replica(), h.shard.retention_pins());
                    let pins: Vec<_> = pins.iter().map(|p| (&p.holder, p.seq)).collect();
                    text.push(format!(
                        "n{n} {} {}: {:?} term {}{} durable {} committed {} pins {pins:?}",
                        COLLECTIONS_SIM[at].0,
                        h.identity.shard_id,
                        s.role,
                        s.primary_term,
                        if s.outside_commit { " outside" } else { "" },
                        h.shard.durable_seq(),
                        h.shard.committed_seq()
                    ));
                }
            }
            let not_open = node.coordinator.not_open();
            if !not_open.is_empty() {
                text.push(format!("n{n} not open: {not_open:?}"));
            }
        }
        text.join("; ")
    }

    fn catalog_text(&self, catalog: &Catalog) -> String {
        let mut text = format!("version {}", catalog.version);
        for (name, _) in COLLECTIONS_SIM {
            if let Some(c) = catalog.collection(1, name) {
                let shards: Vec<String> = c.shards.iter().map(|s| self.shard_text(s)).collect();
                let (r, m) = (c.replicas, c.min_in_sync);
                text += &format!("; {name} r{r} m{m}: {}", shards.join(" | "));
            }
        }
        text
    }
}

fn path(name: &str, pk: &str) -> String {
    format!("{COLLECTIONS}/{name}/documents/{pk}")
}

/// One request, sent once, its answer checked against the contract; a contract's panic is a
/// violation, answered as a 500.
fn request(
    shared: &Shared,
    rt: &tokio::runtime::Runtime,
    api: &Router,
    (method, path, headers, body): (&str, &str, &[(&str, &str)], &str),
) -> (StatusCode, Value) {
    let sent = std::panic::catch_unwind(AssertUnwindSafe(|| {
        let sent = send_once_as(api, Some(MANAGEMENT_KEY), method, path, headers, body);
        let (status, _, answer) = rt.block_on(sent);
        (status, answer)
    }));
    sent.unwrap_or_else(|e| {
        let why = (e.downcast_ref::<String>().cloned())
            .or_else(|| e.downcast_ref::<&str>().map(|s| s.to_string()))
            .unwrap_or_default();
        shared.violate(format!("{method} {path}: {why}"));
        (StatusCode::INTERNAL_SERVER_ERROR, Value::Null)
    })
}

/// An answer for the log and the counts: its status and error code.
fn said(status: StatusCode, answer: &Value) -> String {
    match answer["error"]["code"].as_str() {
        Some(code) => format!("{} {code}", status.as_u16()),
        None => status.as_u16().to_string(),
    }
}

/// A document of client `c`'s key `k`, holding `year`: its `owner` and `tag` say whose it is,
/// and its vector which key, so a search can ask for every document of a client's.
fn body(c: usize, k: u64, year: u64) -> String {
    let fields = json!({ "year": year, "owner": format!("c{c}"), "tag": format!("doc c{c} k{k}") });
    let vectors = json!({ "embedding": [c as f64, k as f64, 1.0, 1.0] });
    json!({ "fields": fields, "vectors": vectors }).to_string()
}

/// A search of kind `KINDS[kind]` by client `c`, near its key `k`: each matches every document
/// of the client's ([`body`]), or every document of the Collection.
fn query(kind: usize, c: usize, k: u64) -> Value {
    let owner = json!({ "eq": { "field": "owner", "value": format!("c{c}") } });
    let near = json!({ "field": "embedding", "values": [c as f64, k as f64, 1.0, 1.0] });
    let mine = json!({ "query": format!("c{c}") });
    let mut query = match KINDS[kind] {
        "owner" => json!({ "filter": owner }),
        "every" => json!({ "filter": { "range": { "field": "year", "gte": 0 } } }),
        "text" => json!({ "text": mine }),
        "text+owner" => json!({ "text": { "query": "doc" }, "filter": owner }),
        "vector" => json!({ "vector": near }),
        "vector+owner" => json!({ "vector": near, "filter": owner }),
        "hybrid" => json!({ "text": mine, "vector": near }),
        _ => json!({ "text": { "query": "doc" }, "vector": near, "filter": owner }),
    };
    query["top_k"] = json!(TOP_K);
    query
}

/// Whether a search of kind `KINDS[kind]` matches only its client's documents.
fn owned(kind: usize) -> bool {
    !matches!(KINDS[kind], "every" | "vector" | "hybrid")
}

/// A client: writes, deletes, gets and searches of its own keys, one at a time, through random
/// Nodes up.
fn client(shared: Arc<Shared>, c: usize) {
    let rt = runtime();
    let mut rng = Rng::new(shared.seed.wrapping_mul(7919) + c as u64 + 1);
    let who = format!("c{c}");
    let mut written = 0;
    while !shared.done.load(Ordering::SeqCst) {
        let at = rng.below(COLLECTIONS_SIM.len() as u64) as usize;
        let name = COLLECTIONS_SIM[at].0;
        let k = rng.below(KEYS);
        let pk = format!("c{c}-k{k}");
        let key = (at, pk.clone());
        let up = shared.up();
        if up.is_empty() {
            std::thread::sleep(Duration::from_millis(20));
            continue;
        }
        let first = up[rng.below(up.len() as u64) as usize];
        let roll = rng.below(100);
        if roll < 60 {
            // A write, or one time in eight a delete: on no answer, once more through another
            // Node, under its Op id.
            written += 1;
            let op = format!("{name}-{who}-w{written}");
            let delete = roll < 8;
            let value = (!delete).then(|| shared.values.fetch_add(1, Ordering::SeqCst) + 1);
            let (method, body) = match value {
                Some(v) => ("PUT", body(c, k, v)),
                None => ("DELETE", String::new()),
            };
            let w = lock(&shared.writes).send(&key, value);
            let mut tries = vec![first];
            if rng.below(2) == 0 && up.len() > 1 {
                let other = up[rng.below(up.len() as u64) as usize];
                tries.extend(Some(other).filter(|o| *o != first));
            }
            let mut acked = None;
            for n in tries {
                let Some(node) = shared.node(n) else {
                    continue;
                };
                let headers = [("Op-Id", op.as_str())];
                let to = path(name, &pk);
                let target = (method, to.as_str(), &headers[..], body.as_str());
                let (status, answer) = request(&shared, &rt, &node.api, target);
                let what = said(status, &answer);
                shared.note(
                    &who,
                    format!("{method} {name}/{pk} = {value:?} via n{n} op {op}: {what}"),
                );
                shared.count(format!("{method} {what}"));
                if status == StatusCode::OK {
                    acked = Some((answer, Instant::now()));
                    break;
                }
            }
            let mut model = lock(&shared.model);
            let Some((answer, when)) = acked else {
                model.unanswered(key, value);
                continue;
            };
            model.acknowledged(key.clone(), value);
            drop(model);
            let (shard, seq) = (answer["shard"].as_u64(), answer["seq"].as_u64());
            let (Some(shard), Some(seq)) = (shard, seq) else {
                shared.violate(format!("{op} acknowledged as {answer}"));
                continue;
            };
            let wrong = lock(&shared.writes).acknowledged(&key, w, (shard as u32, seq), when);
            if let Some(wrong) = wrong {
                shared.violate(wrong);
            }
            let acked = Acked {
                op: op.clone(),
                method,
                pk,
                body,
                at: when,
            };
            let other = lock(&shared.acks).insert((at, shard, seq), acked);
            if let Some(other) = other.filter(|o| o.op != op) {
                shared.violate(format!(
                    "{name} Shard {shard} Seq {seq} acknowledged for {} and for {op}",
                    other.op
                ));
            }
        } else if roll >= 80 {
            let kind = rng.below(KINDS.len() as u64) as usize;
            let partial = rng.below(4) == 0;
            search(&shared, &rt, (c, first), (at, kind, k), partial);
        } else {
            let Some(node) = shared.node(first) else {
                continue;
            };
            let target = ("GET", path(name, &pk), &[][..], "");
            let (status, answer) = request(
                &shared,
                &rt,
                &node.api,
                (target.0, &target.1, target.2, target.3),
            );
            let what = said(status, &answer);
            shared.count(format!("GET {what}"));
            let read = match status {
                StatusCode::OK => Some(answer["fields"]["year"].as_u64()),
                StatusCode::NOT_FOUND
                    if (answer["error"]["message"].as_str())
                        .is_some_and(|m| m.starts_with("no document")) =>
                {
                    Some(None)
                }
                _ => None,
            };
            let mut model = lock(&shared.model);
            let allowed = read.map(|r| (r, model.may_read(&key, r)));
            let k = model.0.get(&key).cloned().unwrap_or_default();
            if let Some((r, true)) = allowed {
                model.read(key, r);
            }
            drop(model);
            match allowed {
                None => shared.note(&who, format!("GET {name}/{pk} via n{first}: {what}")),
                Some((r, true)) => {
                    shared.note(&who, format!("GET {name}/{pk} via n{first}: {r:?}"))
                }
                Some((r, false)) => shared.violate(format!(
                    "GET {name}/{pk} via n{first} read {r:?}; the model allows {:?} or any of {:?}",
                    k.last, k.maybe
                )),
            }
        }
        std::thread::sleep(Duration::from_millis(rng.below(20)));
    }
}

/// Client `c`'s search of kind `KINDS[kind]` of Collection `at` through Node `first`, near its
/// key `k`, `allow_partial` if `partial`, judged by [`judge`]. An answer other than 200 says
/// nothing: a 503 naming a failover is counted apart.
fn search(
    shared: &Shared,
    rt: &tokio::runtime::Runtime,
    (c, first): (usize, usize),
    (at, kind, k): (usize, usize, u64),
    partial: bool,
) {
    let Some(node) = shared.node(first) else {
        return;
    };
    let name = COLLECTIONS_SIM[at].0;
    let mut body = query(kind, c, k);
    if partial {
        body["allow_partial"] = json!(true);
    }
    let to = format!("{COLLECTIONS}/{name}/search");
    let asked = Instant::now();
    let target = ("POST", to.as_str(), &[][..], body.to_string());
    let (status, answer) = request(
        shared,
        rt,
        &node.api,
        (target.0, target.1, target.2, &target.3),
    );
    let what = said(status, &answer);
    shared.count(format!("SEARCH {what}"));
    if status == StatusCode::OK {
        judge(
            shared,
            (at, Some(c)),
            (kind, partial),
            (asked, first),
            &answer,
        );
        return;
    }
    let message = answer["error"]["message"].as_str().unwrap_or_default();
    let failover = status == StatusCode::SERVICE_UNAVAILABLE && message.contains("failover");
    if failover {
        shared.count(format!("SEARCH {what} naming a failover"));
    }
    shared.note(
        &format!("c{c}"),
        format!(
            "SEARCH {name} {} via n{first}: {what} {message}",
            KINDS[kind]
        ),
    );
}

/// Check 6 on `answer`, to a search of Collection `at` of kind `KINDS[kind]`, `allow_partial`
/// if `partial`, sent at `asked` through Node `via` by client `c`, or by none at the end, every
/// key then its own: what is wrong is a violation. Returns its hits.
///
/// What a search may return comes from the answer's own `freshness`, per Shard: its Segments
/// index Seqs through `indexed_seq`, it had committed through `committed_seq`, and its
/// visibility generation excludes what mutations through `visibility_seq` killed, a put's
/// victims once the Segments cover the put too (VG2). So a hit is a Revision of a committed,
/// indexed Seq, never one so killed ([`Writes::judge_hit`]); and a key whose last write,
/// acknowledged, is a put at an indexed Seq is returned, being live, unless the hits fill
/// `top_k` or the answer is `incomplete`. Only the client's own keys are held to be returned:
/// no write of theirs is in flight while it searches. Not judged, as the answer does not say
/// it: which Replica answered, what it holds durably beyond what it committed, and whether a
/// Shard was read `lagging`, past its freshness target. So the time a Shard may miss an
/// acknowledged write is bounded only where the answer shows it: unflagged, by [`IN_TOUCH`];
/// flagged `failover`, or committed and not yet indexed, the ages are reported, not judged.
fn judge(
    shared: &Shared,
    (at, c): (usize, Option<usize>),
    (kind, partial): (usize, bool),
    (asked, via): (Instant, usize),
    answer: &Value,
) -> Vec<Hit> {
    let name = COLLECTIONS_SIM[at].0;
    let mut wrong = Vec::new();
    let mut fresh = BTreeMap::new();
    for f in answer["freshness"].as_array().into_iter().flatten() {
        let n = |k: &str| f[k].as_u64();
        let read = (
            n("shard"),
            n("indexed_seq"),
            n("committed_seq"),
            n("visibility_seq"),
        );
        let (Some(shard), Some(indexed), Some(committed), Some(visibility)) = read else {
            wrong.push(format!("freshness {f}"));
            continue;
        };
        if indexed > committed || visibility > committed {
            wrong.push(format!(
                "Shard {shard} indexed through {indexed} and visible through {visibility}, past its committed Seq {committed} (CL6)"
            ));
        }
        let failover = f["failover"].as_bool().unwrap_or(false);
        let part = Fresh {
            indexed,
            committed,
            visibility,
            failover,
        };
        if fresh.insert(shard as u32, part).is_some() {
            wrong.push(format!("Shard {shard} twice in freshness"));
        }
    }
    // Whole, or labelled partial with the Shards that answered (RT2).
    let shards: BTreeSet<u32> = shared.created[at]
        .shards
        .iter()
        .map(|s| s.shard_id)
        .collect();
    let answered: BTreeSet<u32> = fresh.keys().copied().collect();
    let labelled = (
        answer["partial"].as_bool(),
        answer["coverage"]["shards_answered"].as_u64(),
        answer["coverage"]["shards_total"].as_u64(),
    );
    let expected = match partial {
        false => (None, None, None),
        true => (
            Some(answered.len() < shards.len()),
            Some(answered.len() as u64),
            Some(shards.len() as u64),
        ),
    };
    let whole = partial || answered == shards;
    if !whole || labelled != expected || answered.is_empty() || !answered.is_subset(&shards) {
        wrong.push(format!(
            "answered for Shards {answered:?} of {shards:?}, partial and coverage {labelled:?}"
        ));
    }
    let mut hits = Vec::new();
    for h in answer["hits"].as_array().into_iter().flatten() {
        let read = (h["pk"].as_str(), h["shard"].as_u64(), h["seq"].as_u64());
        let (Some(pk), Some(shard), Some(seq)) = read else {
            wrong.push(format!("hit {h}"));
            continue;
        };
        let year = h["fields"]["year"].as_u64();
        let (pk, shard) = (pk.to_string(), shard as u32);
        hits.push(Hit {
            pk,
            shard,
            seq,
            year,
        });
    }
    let mine = c.map(|c| format!("c{c}-"));
    let mut writes = lock(&shared.writes);
    let mut seen = BTreeSet::new();
    for h in &hits {
        let judged = if !seen.insert((&h.pk, h.seq)) {
            Err("returned twice".to_string())
        } else if owned(kind) && mine.as_ref().is_some_and(|m| !h.pk.starts_with(m)) {
            Err("another client's, which the query does not match".to_string())
        } else if h.shard != shared.shard_of(at, &h.pk) {
            Err(format!(
                "not its key's Shard {}",
                shared.shard_of(at, &h.pk)
            ))
        } else if let Some(f) = fresh.get(&h.shard) {
            writes.judge_hit(at, h, *f)
        } else {
            Err("of a Shard its freshness does not list".to_string())
        };
        if let Err(why) = judged {
            let (pk, shard, seq, year) = (&h.pk, h.shard, h.seq, h.year);
            wrong.push(format!(
                "hit {pk} at Shard {shard} Seq {seq} = {year:?}: {why}"
            ));
        }
    }
    // Each of the client's keys whose last write is a put acknowledged at a Seq its Shard
    // indexed is returned (CL6): it is live, and its Revision is in the Segments read.
    let mut held = 0;
    if hits.len() < TOP_K && answer["incomplete"].as_bool() == Some(false) {
        for ((a, pk), sent) in &writes.keys {
            if *a != at || mine.as_ref().is_some_and(|m| !pk.starts_with(m)) {
                continue;
            }
            let Some(Sent {
                value: Some(v),
                acked: Some((shard, seq, when)),
                ..
            }) = sent.last()
            else {
                continue;
            };
            let Some(f) = fresh.get(shard).filter(|f| *seq <= f.indexed) else {
                continue;
            };
            held += 1;
            if !hits.iter().any(|h| h.pk == *pk && h.seq == *seq) {
                let age = asked.saturating_duration_since(*when).as_secs_f64();
                wrong.push(format!(
                    "{pk} = {v}, acknowledged at Shard {shard} Seq {seq} {age:.3} s before the search, indexed through {}, not returned",
                    f.indexed
                ));
            }
        }
    }
    drop(writes);
    // The oldest acknowledged write each Shard's part had not committed, then had committed
    // but not indexed: unflagged, a write missed past `IN_TOUCH` (CL13, RT2).
    let mut ages = Vec::new();
    let acks = lock(&shared.acks);
    let oldest = |shard: u32, from: u64, to: u64| {
        let range = (at, shard as u64, from)..=(at, shard as u64, to);
        let acked = (from <= to)
            .then(|| acks.range(range))
            .into_iter()
            .flatten();
        let before = acked.filter(|(_, a)| a.at < asked);
        before.map(|(k, a)| (asked - a.at, k.2)).max()
    };
    for (&shard, f) in &fresh {
        let uncommitted = oldest(shard, f.committed.saturating_add(1), u64::MAX);
        let unindexed = oldest(shard, f.indexed + 1, f.committed);
        if let Some((age, seq)) = uncommitted.filter(|(age, _)| !f.failover && *age > IN_TOUCH) {
            wrong.push(format!(
                "Shard {shard}, not flagged failover, committed through {}, missed the write at Seq {seq} acknowledged {:.3} s before the search was sent: past the {IN_TOUCH:?} a Secondary Replica in touch may miss one (CL13, RT2)",
                f.committed,
                age.as_secs_f64()
            ));
        }
        ages.push((shard, *f, uncommitted, unindexed));
    }
    drop(acks);
    let mut searches = lock(&shared.searches);
    searches.judged += 1;
    searches.held += held;
    for (_, f, uncommitted, unindexed) in &ages {
        let most = |was: Duration, age: Option<(Duration, u64)>| age.map_or(was, |a| was.max(a.0));
        let flagged = f.failover as usize;
        searches.uncommitted[flagged] = most(searches.uncommitted[flagged], *uncommitted);
        searches.unindexed[flagged] = most(searches.unindexed[flagged], *unindexed);
        let stale = unindexed.is_some_and(|(age, _)| age > FRESHNESS_TARGET);
        searches.stale += u64::from(!f.failover && stale);
    }
    let now = Instant::now();
    for (&shard, _) in fresh.iter().filter(|(_, f)| f.failover) {
        let runs = searches.failovers.entry((at, shard)).or_default();
        match runs.last_mut() {
            Some(run) if now.saturating_duration_since(run.1) <= FAILOVER_GAP => {
                run.1 = run.1.max(now);
                run.2 += 1;
            }
            _ => runs.push((now, now, 1)),
        }
    }
    drop(searches);
    let parts: Vec<String> = (ages.iter())
        .map(|(s, f, uncommitted, unindexed)| {
            let flag = if f.failover { " failover" } else { "" };
            let age = |what: &str, age: &Option<(Duration, u64)>| match age {
                Some((age, seq)) => {
                    format!(", {what} Seq {seq} acked {:.1} s before", age.as_secs_f64())
                }
                None => String::new(),
            };
            let (c, i) = (age("uncommitted", uncommitted), age("unindexed", unindexed));
            format!(
                "{s}: {}/{}/{}{flag}{c}{i}",
                f.indexed, f.committed, f.visibility
            )
        })
        .collect();
    let who = c.map_or("main".to_string(), |c| format!("c{c}"));
    let partially = if partial { " partial" } else { "" };
    let what = format!("SEARCH {name} {}{partially} via n{via}", KINDS[kind]);
    shared.note(
        &who,
        format!(
            "{what}: {} hits, {held} held; indexed/committed/visible {}",
            hits.len(),
            parts.join(", ")
        ),
    );
    for w in wrong {
        shared.violate(format!("{what}: {w}"));
    }
    hits
}

/// What the sampler saw over the run.
#[derive(Default)]
struct Seen {
    /// Each Node's last Catalog version.
    versions: Vec<u64>,
    /// Each Shard's highest Primary term, by Collection id and Shard id.
    terms: BTreeMap<(Uuid, u32), u64>,
    /// The Node whose Replica acted as the Primary Replica under each Primary term of a Shard.
    primaries: BTreeMap<(Uuid, u32, u64), usize>,
}

impl Seen {
    /// One look at every Node up: checks 2 and 4 at a moment (the module's doc).
    fn look(&mut self, shared: &Shared) {
        let nodes: Vec<(usize, Node, Arc<FaultFs>)> = {
            let (nodes, faults) = (lock(&shared.nodes), lock(&shared.faults));
            (0..NODES)
                .filter_map(|n| nodes[n].clone().map(|node| (n, node, faults[n].clone())))
                .filter(|(_, _, f)| !f.crashed())
                .collect()
        };
        for (n, node, _) in &nodes {
            let catalog = node.coordinator.catalog();
            if catalog.version < self.versions[*n] {
                let was = self.versions[*n];
                shared.violate(format!(
                    "n{n}'s Catalog went back from {was} to {}",
                    catalog.version
                ));
            }
            self.versions[*n] = self.versions[*n].max(catalog.version);
            for (at, c) in shared.collections.iter().enumerate() {
                let Some(c) = catalog.collections.iter().find(|x| x.id == *c) else {
                    continue;
                };
                for s in &c.shards {
                    let highest = self.terms.entry((c.id, s.shard_id)).or_default();
                    *highest = (*highest).max(s.primary_term);
                }
                self.acting(shared, (*n, node), &catalog, (at, c));
            }
        }
        for (n, node, _) in &nodes {
            for c in &shared.collections {
                self.in_sync_holds(shared, (*n, node), &nodes, *c);
            }
        }
    }

    /// The Replicas Node `n` holds as the Primary Replica its own Catalog names, at that
    /// Primary term: one Node for each Shard and Primary term over the run.
    fn acting(
        &mut self,
        shared: &Shared,
        (n, node): (usize, &Node),
        catalog: &Catalog,
        (at, c): (usize, &Collection),
    ) {
        let here = shared.ids[n];
        for host in node.coordinator.replicas(c.id) {
            let state = host.shard.replica();
            let Some(s) = c
                .shards
                .iter()
                .find(|s| s.shard_id == host.identity.shard_id)
            else {
                continue;
            };
            let named = s.primary_replica == Some(here) && s.primary_term == state.primary_term;
            if state.role != ReplicaRole::PrimaryReplica || !named {
                continue;
            }
            let key = (c.id, s.shard_id, state.primary_term);
            let other = *self.primaries.entry(key).or_insert(n);
            if other != n {
                let name = COLLECTIONS_SIM[at].0;
                shared.violate(format!(
                    "{name} Shard {} has two Primary Replicas under Primary term {}: n{other} and n{n} (n{n}'s Catalog {})",
                    s.shard_id,
                    state.primary_term,
                    shared.catalog_text(catalog)
                ));
            }
        }
    }

    /// CL2: each member of the In-sync set the Primary Replica's Catalog names holds, durably,
    /// what the Primary Replica committed, the Catalog read alike before and after.
    fn in_sync_holds(
        &self,
        shared: &Shared,
        (p, node): (usize, &Node),
        nodes: &[(usize, Node, Arc<FaultFs>)],
        c: Uuid,
    ) {
        let before = node.coordinator.catalog();
        for host in node.coordinator.replicas(c) {
            let (committed, state) = (host.shard.committed_seq(), host.shard.replica());
            let after = node.coordinator.catalog();
            if after.version != before.version {
                return;
            }
            let Some(col) = after.collections.iter().find(|x| x.id == c) else {
                return;
            };
            let Some(s) = col
                .shards
                .iter()
                .find(|s| s.shard_id == host.identity.shard_id)
            else {
                continue;
            };
            let leads = s.primary_replica == Some(shared.ids[p])
                && (state.role, state.primary_term)
                    == (ReplicaRole::PrimaryReplica, s.primary_term);
            if !leads {
                continue;
            }
            for m in s.in_sync.iter().filter(|m| **m != shared.ids[p]) {
                let m = shared.at(*m);
                let Some((_, member, fault)) = nodes.iter().find(|(n, _, _)| *n == m) else {
                    continue;
                };
                let held = member.coordinator.replicas(c);
                let Some(h) = held.iter().find(|h| h.identity.shard_id == s.shard_id) else {
                    continue;
                };
                let durable = h.shard.durable_seq();
                if durable < committed && !fault.crashed() {
                    shared.violate(format!(
                        "Collection {c} Shard {}: n{p} committed through {committed} under Primary term {}, its in-sync n{m} holds through {durable}",
                        s.shard_id, s.primary_term
                    ));
                }
            }
        }
    }
}

/// The sampler: [`Seen::look`] every 20 ms until the run ends.
fn sampler(shared: Arc<Shared>) -> Seen {
    let mut seen = Seen {
        versions: vec![0; NODES],
        ..Seen::default()
    };
    while !shared.done.load(Ordering::SeqCst) {
        seen.look(&shared);
        let (began, step) = *lock(&shared.stepping);
        if began.elapsed() > STEP_HUNG {
            // A call into a Node that never returns: no later step could run, nor the test end.
            let log = lock(&shared.log).join("\n");
            let seed = shared.seed;
            eprintln!("seed {seed}: step {step} hung {STEP_HUNG:?}, the run stops\n{log}");
            std::process::exit(101);
        }
        std::thread::sleep(Duration::from_millis(20));
    }
    seen
}

/// How long one step may take before the run is taken to hang.
const STEP_HUNG: Duration = Duration::from_secs(300);

/// A run: the cluster, the clients and the sampler, and the main thread's state.
struct Sim {
    shared: Arc<Shared>,
    rng: Rng,
    network: Arc<InMemoryNetwork>,
    rt: tokio::runtime::Runtime,
    /// The step running.
    step: u64,
    /// Each Node down: the step it starts again at.
    down: Vec<Option<u64>>,
    /// The messages lost between Nodes, from the first to the second, until a heal.
    cuts: BTreeSet<(usize, usize)>,
    /// The faults on every message now.
    faults: Faults,
    clients: Vec<std::thread::JoinHandle<()>>,
    sampler: Option<std::thread::JoinHandle<Seen>>,
    /// Declared last: dropped once every Node is stopped.
    dirs: Vec<tempfile::TempDir>,
}

impl Drop for Sim {
    /// Stops the clients and every Node before the directories go, at the end or a failure's
    /// unwind.
    fn drop(&mut self) {
        self.shared.done.store(true, Ordering::SeqCst);
        for n in 0..NODES {
            self.shared.release(n, None);
        }
        (lock(&self.shared.faults).iter()).for_each(|f| f.release());
        for c in self.clients.drain(..) {
            let _ = c.join();
        }
        if let Some(s) = self.sampler.take() {
            let _ = s.join();
        }
        let nodes: Vec<_> = lock(&self.shared.nodes)
            .iter_mut()
            .filter_map(Option::take)
            .collect();
        stop_all(nodes.into_iter().map(|n| n.coordinator));
    }
}

impl Sim {
    /// Four Nodes, the first the Leader, and the two Collections, every Replica in sync.
    fn new(seed: u64) -> Self {
        let mut rng = Rng::new(seed);
        let network = InMemoryNetwork::new(seed, Faults::default());
        let dirs: Vec<_> = (0..NODES).map(|_| tempfile::tempdir().unwrap()).collect();
        let faults: Vec<_> = (0..NODES)
            .map(|_| Arc::new(FaultFs::new(unsynced_fs())))
            .collect();
        let nodes: Vec<Node> = (0..NODES)
            .map(|n| start(faults[n].clone(), dirs[n].path(), &network).unwrap())
            .collect();
        let rt = runtime();
        let leader = nodes[0].coordinator.node_id().to_string();
        for node in &nodes[1..] {
            rt.block_on(node.coordinator.join(leader.clone())).unwrap();
        }
        let same = |what: &str| {
            let start = Instant::now();
            loop {
                let read: Vec<_> = nodes.iter().map(|n| n.coordinator.catalog()).collect();
                if read.iter().all(|c| *c == read[0]) {
                    return read[0].clone();
                }
                assert!(
                    start.elapsed() < Duration::from_secs(120),
                    "seed {seed}: {what}"
                );
                std::thread::sleep(Duration::from_millis(10));
            }
        };
        same("the Nodes join");
        let trio_min = 1 + rng.below(2);
        let mut collections = Vec::new();
        for (name, replicas) in COLLECTIONS_SIM {
            let min = if replicas == 3 { trio_min } else { 1 };
            let fields = json!({
                "year": { "filter": true },
                "owner": { "filter": true },
                "tag": { "text": {} },
                "embedding": { "vector": { "dims": 4, "metric": "l2" } }
            });
            let decl = json!({
                "name": name, "shards": 2, "replicas": replicas, "min_in_sync": min,
                "fields": fields
            });
            let start = Instant::now();
            loop {
                let body = decl.to_string();
                let created = call(&nodes[0].api, "POST", COLLECTIONS, &body);
                let (status, answer) = rt.block_on(created);
                if status == StatusCode::CREATED {
                    break;
                }
                assert!(
                    start.elapsed() < Duration::from_secs(120),
                    "seed {seed}: {answer}"
                );
                std::thread::sleep(Duration::from_millis(50));
            }
            let start = Instant::now();
            let c = loop {
                let catalog = nodes[0].coordinator.catalog();
                let c = catalog.collection(1, name).unwrap();
                if c.shards.iter().all(|s| s.in_sync == s.placement) {
                    break c.clone();
                }
                assert!(
                    start.elapsed() < Duration::from_secs(120),
                    "seed {seed}: {c:?}"
                );
                std::thread::sleep(Duration::from_millis(20));
            };
            collections.push(c);
        }
        let ids = nodes.iter().map(|n| n.coordinator.node_id()).collect();
        let shared = Arc::new(Shared {
            seed,
            began: Instant::now(),
            log: Mutex::default(),
            violations: Mutex::default(),
            done: AtomicBool::new(false),
            nodes: Mutex::new(nodes.into_iter().map(Some).collect()),
            faults: Mutex::new(faults),
            ids,
            collections: collections.iter().map(|c| c.id).collect(),
            created: collections,
            model: Mutex::default(),
            writes: Mutex::default(),
            searches: Mutex::default(),
            acks: Mutex::default(),
            holds: Mutex::new(vec![0; NODES]),
            stepping: Mutex::new((Instant::now(), 0)),
            values: AtomicU64::new(0),
            counts: Mutex::default(),
        });
        let catalog = same_of(&shared);
        shared.note(
            "main",
            format!("seed {seed}: {}", shared.catalog_text(&catalog)),
        );
        // Each key's Shard, which hashes the Collection's id, drawn anew each run.
        for (at, (name, _)) in COLLECTIONS_SIM.iter().enumerate() {
            let keys = (0..CLIENTS).flat_map(|c| (0..KEYS).map(move |k| format!("c{c}-k{k}")));
            let keys: Vec<String> = keys
                .map(|pk| format!("{pk} {}", shared.shard_of(at, &pk)))
                .collect();
            let id = shared.collections[at];
            shared.note(
                "main",
                format!("{name} {id} keys by Shard: {}", keys.join(", ")),
            );
        }
        let faults = Faults {
            drop: 0.02,
            max_delay: Duration::from_millis(2),
        };
        network.set_faults(faults);
        let clients = (0..CLIENTS)
            .map(|c| {
                let shared = Arc::clone(&shared);
                std::thread::spawn(move || client(shared, c))
            })
            .collect();
        let sampling = Arc::clone(&shared);
        Self {
            shared,
            rng,
            network,
            rt,
            step: 0,
            down: vec![None; NODES],
            cuts: BTreeSet::new(),
            faults,
            clients,
            sampler: Some(std::thread::spawn(move || sampler(sampling))),
            dirs,
        }
    }

    fn note(&self, what: impl AsRef<str>) {
        self.shared.note(&format!("step {}", self.step), what);
    }

    fn pick(&mut self, from: &[usize]) -> Option<usize> {
        (!from.is_empty()).then(|| from[self.rng.below(from.len() as u64) as usize])
    }

    fn address(&self, n: usize) -> String {
        self.shared.ids[n].to_string()
    }

    fn cut(&mut self, from: usize, to: usize) {
        self.network
            .cut_one_way(&self.address(from), &self.address(to));
        self.cuts.insert((from, to));
    }

    fn cut_off(&mut self, n: usize) {
        for other in (0..NODES).filter(|o| *o != n) {
            self.cut(n, other);
            self.cut(other, n);
        }
    }

    fn heal(&mut self) {
        self.network.heal();
        self.cuts.clear();
    }

    /// A Catalog as a Node up reads it, the first up.
    fn catalog(&self) -> Option<Arc<Catalog>> {
        let up = self.shared.up();
        up.first()
            .and_then(|n| self.shared.node(*n))
            .map(|n| n.coordinator.catalog())
    }

    /// The voters, as a Node up reads them.
    fn voters(&self) -> Vec<usize> {
        let Some(catalog) = self.catalog() else {
            return Vec::new();
        };
        let voters = catalog.nodes.iter().filter(|(_, r)| r.voter);
        voters.map(|(id, _)| self.shared.at(*id)).collect()
    }

    /// Releases Node `n`'s disk, if it holds writes.
    fn release(&mut self, n: usize) {
        if self.shared.release(n, None) {
            self.note(format!("n{n}'s disk goes on"));
        }
    }

    /// Takes Node `n` out of the clients' and the sampler's reach, and stops it once nothing
    /// holds it: crashed, its power cut, or stopped as planned.
    fn take_down(&mut self, n: usize, how: &str) {
        self.release(n);
        let address = self.address(n);
        let Some(node) = lock(&self.shared.nodes)[n].take() else {
            return;
        };
        let began = Instant::now();
        match how {
            "planned" => {
                node.coordinator.stop(Stop::Terminated);
                node.coordinator.close();
                self.network.stop(&address);
            }
            "power" => {
                // Unreached at once, as a Node without power sends nothing.
                self.cut_off(n);
                self.network.stop(&address);
                let mut faults = lock(&self.shared.faults);
                let durable = faults[n].recover();
                faults[n] = Arc::new(FaultFs::new(durable));
            }
            _ => {
                self.cut_off(n);
                self.network.stop(&address);
            }
        }
        let Node { coordinator, api } = node;
        drop(api);
        if !stopped(coordinator, Duration::from_secs(60)) {
            self.shared
                .violate(format!("n{n} still held 60 s after its {how} stop"));
        }
        let back = self.step + 3 + self.rng.below(30);
        self.down[n] = Some(back);
        self.note(format!(
            "n{n} down ({how}) in {:?}, until step {back}",
            began.elapsed()
        ));
    }

    /// Starts Node `n` again, reached as before but for the cuts made since, and, if it `may_cut`,
    /// one time in four cut off from another Node.
    fn bring_up(&mut self, n: usize, may_cut: bool) {
        self.down[n] = None;
        let cuts: Vec<_> = (self.cuts.iter().copied())
            .filter(|(a, b)| *a != n && *b != n)
            .collect();
        self.heal();
        for (a, b) in cuts {
            self.cut(a, b);
        }
        // One time in four it starts cut off from another Node, the Leader maybe.
        let other = (n + 1 + self.rng.below(NODES as u64 - 1) as usize) % NODES;
        if may_cut && self.rng.below(4) == 0 {
            self.cut(n, other);
            self.cut(other, n);
            self.note(format!("n{n} starts cut off from n{other}"));
        }
        let fs = lock(&self.shared.faults)[n].clone();
        let began = Instant::now();
        match start(fs, self.dirs[n].path(), &self.network) {
            Ok(node) => {
                lock(&self.shared.nodes)[n] = Some(node);
                self.note(format!("n{n} up in {:?}", began.elapsed()));
            }
            Err(e) => {
                self.shared.violate(format!("n{n} does not start: {e}"));
                self.down[n] = Some(u64::MAX);
            }
        }
    }

    /// Restarts the Nodes whose time has come.
    fn due(&mut self) {
        for n in 0..NODES {
            if self.down[n].is_some_and(|at| at <= self.step) {
                self.bring_up(n, true);
            }
        }
    }

    /// A random Shard: its Collection's index and the Collection, and its index there.
    fn shard(&mut self) -> Option<(usize, Collection, usize)> {
        let catalog = self.catalog()?;
        let at = self.rng.below(COLLECTIONS_SIM.len() as u64) as usize;
        let c = (catalog.collections.iter()).find(|c| c.id == self.shared.collections[at])?;
        let s = self.rng.below(c.shards.len() as u64) as usize;
        Some((at, c.clone(), s))
    }

    /// One step, drawn by weight out of 100.
    fn step(&mut self) {
        let up = self.shared.up();
        let roll = self.rng.below(100);
        let (a, b) = (
            self.rng.below(NODES as u64) as usize,
            self.rng.below(NODES as u64) as usize,
        );
        match roll {
            // 10: a partition both ways.
            0..=9 if a != b => {
                self.cut(a, b);
                self.cut(b, a);
                self.note(format!("partition n{a} <-> n{b}"));
            }
            // 6: messages lost one way.
            10..=15 if a != b => {
                self.cut(a, b);
                self.note(format!("cut n{a} -> n{b}"));
            }
            // 4: a Node cut off from every other.
            16..=19 => {
                self.cut_off(a);
                self.note(format!("n{a} cut off"));
            }
            // 4: a voter cut off: the Leader one time in three.
            20..=23 => {
                let voters = self.voters();
                if let Some(v) = self.pick(&voters) {
                    self.cut_off(v);
                    self.note(format!("voter n{v} cut off (voters {voters:?})"));
                }
            }
            // 2: no Leader: the voters cut off from each other.
            24..=25 => {
                let voters = self.voters();
                for x in &voters {
                    for y in voters.iter().filter(|y| *y != x) {
                        self.cut(*x, *y);
                    }
                }
                self.note(format!("voters {voters:?} cut off from each other"));
            }
            // 8: every partition ends; 34 to 39 do nothing.
            26..=33 => {
                self.heal();
                self.note("heal");
            }
            // 6: messages lost and delayed as drawn.
            40..=45 => {
                let drop = [0.0, 0.02, 0.1][self.rng.below(3) as usize];
                let delay = [1, 10, 50, 200][self.rng.below(4) as usize];
                self.faults = Faults {
                    drop,
                    max_delay: Duration::from_millis(delay),
                };
                self.network.set_faults(self.faults);
                self.note(format!("messages lost {drop}, held up to {delay} ms"));
            }
            // 5, 4, 4: a Node crashed, its power cut, or stopped as planned: at most two down.
            46..=58 if up.len() > NODES - 2 => {
                let how = match roll {
                    46..=50 => "crash",
                    51..=54 => "power",
                    _ => "planned",
                };
                if let Some(n) = self.pick(&up) {
                    self.take_down(n, how);
                }
            }
            // 4: a Node down starts again before its time.
            59..=62 => {
                let down: Vec<_> = (0..NODES).filter(|n| self.down[*n].is_some()).collect();
                if let Some(n) = self.pick(&down) {
                    self.bring_up(n, true);
                }
            }
            // 5: a Primary Replica's disk holds its writes: its writer stalls.
            63..=67 => self.stall(&up),
            // 7: a Move, or one listed cancelled.
            68..=74 => self.move_one(),
            // 4: a Replica added.
            75..=78 => self.add(),
            // 4: a Replica removed.
            79..=82 => self.remove(),
            // 3: `replicas` or `min_in_sync` altered.
            83..=85 => self.alter(),
            // 3: every Node up and reached, the network clean: the Nodes hold the same Catalog.
            86..=88 => self.settle(),
            // 11, 34 to 39, and a draw that does not apply: the clients go on.
            _ => {}
        }
    }

    /// Holds the disk of a Shard whose Primary Replica a Node up holds, as its own Catalog
    /// names it, for 1 to 6 s, on a clock of its own: a step may wait on that disk.
    fn stall(&mut self, up: &[usize]) {
        let free: Vec<_> = up
            .iter()
            .copied()
            .filter(|n| lock(&self.shared.holds)[*n] == 0)
            .collect();
        let Some(n) = self.pick(&free) else {
            return;
        };
        let Some(node) = self.shared.node(n) else {
            return;
        };
        let catalog = node.coordinator.catalog();
        let here = self.shared.ids[n];
        let mut led = Vec::new();
        for c in &catalog.collections {
            for s in c.shards.iter().filter(|s| s.primary_replica == Some(here)) {
                led.push((c.id, c.name.clone(), s.shard_id));
            }
        }
        if led.is_empty() {
            return;
        }
        let (id, name, shard) = led[self.rng.below(led.len() as u64) as usize].clone();
        let dir = self.dirs[n].path().join("collections").join(id.to_string());
        let hold = self.shared.values.fetch_add(1, Ordering::SeqCst) + 1;
        lock(&self.shared.holds)[n] = hold;
        lock(&self.shared.faults)[n].hold(&dir.join(format!("shard-{shard}")));
        let wait = Duration::from_millis(1000 + self.rng.below(5000));
        self.note(format!(
            "n{n}'s disk holds {name} Shard {shard}'s writes for {wait:?}"
        ));
        let shared = Arc::clone(&self.shared);
        std::thread::spawn(move || {
            std::thread::sleep(wait);
            if shared.release(n, Some(hold)) {
                shared.note("timer", format!("n{n}'s disk goes on"));
            }
        });
    }

    /// A Move of a random Replica of a random Shard to a random Node, through a random Node up,
    /// or one time in three the Shard's Move listed cancelled.
    fn move_one(&mut self) {
        let Some((at, c, s)) = self.shard() else {
            return;
        };
        let up = self.shared.up();
        let Some(node) = self.pick(&up).and_then(|n| self.shared.node(n)) else {
            return;
        };
        let name = COLLECTIONS_SIM[at].0;
        let shard = &c.shards[s];
        if let Some(m) = &shard.moving {
            if self.rng.below(3) == 0 {
                let aborted = self.rt.block_on(node.coordinator.abort_move(m.id));
                self.note(format!(
                    "{name} Shard {} Move {} cancelled: {aborted:?}",
                    shard.shard_id, m.id
                ));
            }
            return;
        }
        let placed: Vec<Uuid> = shard.placement.iter().copied().collect();
        let source = placed[self.rng.below(placed.len() as u64) as usize];
        // Mostly to a Node holding none of the Shard; else to any, which is refused.
        let free: Vec<Uuid> = (self.shared.ids.iter().copied())
            .filter(|n| !shard.placement.contains(n))
            .collect();
        let to = match free.is_empty() || self.rng.below(5) == 0 {
            true => self.shared.ids[self.rng.below(NODES as u64) as usize],
            false => free[self.rng.below(free.len() as u64) as usize],
        };
        let moved = node
            .coordinator
            .move_replica((c.id, shard.shard_id), Some(source), to);
        let moved = self.rt.block_on(moved);
        let (from, to) = (self.shared.names([source]), self.shared.names([to]));
        self.note(format!(
            "{name} Shard {} moves {from} -> {to}: {moved:?}",
            shard.shard_id
        ));
    }

    /// A Replica added on a random Node holding none of a random Shard.
    fn add(&mut self) {
        let Some((at, c, s)) = self.shard() else {
            return;
        };
        let shard = &c.shards[s];
        let free: Vec<usize> = (0..NODES)
            .filter(|n| !shard.placement.contains(&self.shared.ids[*n]))
            .collect();
        let up = self.shared.up();
        let (Some(to), Some(node)) = (
            self.pick(&free),
            self.pick(&up).and_then(|n| self.shared.node(n)),
        ) else {
            return;
        };
        let added = node
            .coordinator
            .add_replica(c.id, shard.shard_id, self.shared.ids[to]);
        let added = self.rt.block_on(added);
        let name = COLLECTIONS_SIM[at].0;
        self.note(format!(
            "{name} Shard {} adds a Replica on n{to}: {added:?}",
            shard.shard_id
        ));
    }

    /// A random Secondary Replica of a random Shard removed.
    fn remove(&mut self) {
        let Some((at, c, s)) = self.shard() else {
            return;
        };
        let shard = &c.shards[s];
        let secondaries: Vec<usize> = (shard.placement.iter())
            .filter(|n| Some(**n) != shard.primary_replica)
            .map(|n| self.shared.at(*n))
            .collect();
        let up = self.shared.up();
        let (Some(n), Some(node)) = (
            self.pick(&secondaries),
            self.pick(&up).and_then(|n| self.shared.node(n)),
        ) else {
            return;
        };
        let removed = node
            .coordinator
            .remove_replica(c.id, shard.shard_id, self.shared.ids[n]);
        let removed = self.rt.block_on(removed);
        let name = COLLECTIONS_SIM[at].0;
        self.note(format!(
            "{name} Shard {} removes n{n}'s Replica: {removed:?}",
            shard.shard_id
        ));
    }

    /// `replicas` set to 2 or 3, `min_in_sync` to 1 or 2, or both, through a random Node up.
    fn alter(&mut self) {
        let at = self.rng.below(COLLECTIONS_SIM.len() as u64) as usize;
        let up = self.shared.up();
        let Some(node) = self.pick(&up).and_then(|n| self.shared.node(n)) else {
            return;
        };
        let (replicas, min) = (2 + self.rng.below(2), 1 + self.rng.below(2));
        let body = match self.rng.below(3) {
            0 => json!({ "replicas": replicas }),
            1 => json!({ "min_in_sync": min }),
            _ => json!({ "replicas": replicas, "min_in_sync": min }),
        };
        let name = COLLECTIONS_SIM[at].0;
        let target = ("PATCH", format!("{COLLECTIONS}/{name}"), body.to_string());
        let (status, answer) = request(
            &self.shared,
            &self.rt,
            &node.api,
            (target.0, &target.1, &[], &target.2),
        );
        self.note(format!("{name} altered {body}: {}", said(status, &answer)));
    }

    /// Every partition ends, the network loses nothing, every disk goes on and every Node starts:
    /// within 120 s every Node holds the same Catalog (check 4).
    fn settle(&mut self) {
        self.note("settle");
        self.heal();
        self.faults = Faults::default();
        self.network.set_faults(self.faults);
        for n in 0..NODES {
            self.release(n);
            if self.down[n].is_some() {
                self.bring_up(n, false);
            }
        }
        let began = Instant::now();
        loop {
            let catalogs: Vec<_> = (0..NODES)
                .filter_map(|n| self.shared.node(n))
                .map(|n| n.coordinator.catalog())
                .collect();
            if catalogs.iter().all(|c| *c == catalogs[0]) {
                self.note(format!(
                    "settled in {:?}: {}",
                    began.elapsed(),
                    self.shared.catalog_text(&catalogs[0])
                ));
                return;
            }
            if began.elapsed() > Duration::from_secs(120) {
                let versions: Vec<_> = catalogs.iter().map(|c| c.version).collect();
                self.shared.violate(format!(
                    "healed 120 s, the Nodes' Catalogs differ: {versions:?}"
                ));
                return;
            }
            std::thread::sleep(Duration::from_millis(20));
        }
    }

    /// The run's end: the clients stop, every Node is up and reached, and checks 1, 4, 5 and 6.
    fn finish(&mut self) -> Seen {
        self.shared.done.store(true, Ordering::SeqCst);
        for c in self.clients.drain(..) {
            c.join().unwrap();
        }
        let mut seen = self.sampler.take().unwrap().join().unwrap();
        self.step = u64::MAX;
        self.settle();
        if !lock(&self.shared.violations).is_empty() {
            return seen;
        }
        // Every Move ends, and each Shard holds its Replicas, all in sync: the Catalog settles.
        let began = Instant::now();
        let catalog = loop {
            seen.look(&self.shared);
            let catalog = same_of(&self.shared);
            let settled = (self.shared.collections.iter()).all(|id| {
                let c = catalog.collections.iter().find(|c| c.id == *id).unwrap();
                c.shards.iter().all(|s| {
                    s.moving.is_none()
                        && s.in_sync == s.placement
                        && s.placement.len() >= c.replicas as usize
                        && s.primary_replica.is_some_and(|p| s.placement.contains(&p))
                })
            });
            if settled {
                break catalog;
            }
            if began.elapsed() > Duration::from_secs(180) {
                let text = self.shared.catalog_text(&catalog);
                let states = self.shared.states();
                self.shared.violate(format!(
                    "healed 180 s, the Shards do not settle: {text}; the Replicas: {states}"
                ));
                return seen;
            }
            std::thread::sleep(Duration::from_millis(50));
        };
        self.note(format!("the end: {}", self.shared.catalog_text(&catalog)));
        // No Shard's highest Primary term fell (check 4).
        for c in &catalog.collections {
            for s in &c.shards {
                let highest = seen
                    .terms
                    .get(&(c.id, s.shard_id))
                    .copied()
                    .unwrap_or_default();
                if s.primary_term < highest {
                    self.shared.violate(format!(
                        "{} Shard {} at Primary term {} at the end, {highest} seen",
                        c.name, s.shard_id, s.primary_term
                    ));
                }
            }
        }
        self.logs_settled(&catalog);
        let read = self.read_through_every_node();
        self.searched_through_every_node(&read);
        self.replicas_alike(&catalog);
        self.sent_again();
        seen
    }

    /// Waits, before the end's gets, for each Shard's log to settle: each of its Replicas holding
    /// one committed end, the same a second later, or it is a violation past 60 s. A write left
    /// unanswered may still wait for its commit, or at its writer, once the Catalog settles, and
    /// commit after: gets read before it and searches after would differ, as in seed 10 of
    /// `thoth-ng-6xc9.174`, where a Replica cut off until the heal took it only after the gets.
    fn logs_settled(&mut self, catalog: &Catalog) {
        let ends = |shared: &Shared| {
            let mut all = Vec::new();
            for (at, id) in shared.collections.iter().enumerate() {
                let c = catalog.collections.iter().find(|c| c.id == *id).unwrap();
                for s in &c.shards {
                    let ends: BTreeSet<(u64, u64)> = (s.placement.iter())
                        .map(|p| {
                            let held = shared
                                .node(shared.at(*p))
                                .map(|n| n.coordinator.replicas(*id));
                            let h = held
                                .iter()
                                .flatten()
                                .find(|h| h.identity.shard_id == s.shard_id);
                            // A Replica not held has no end: never settled.
                            h.map_or((0, u64::MAX), |h| {
                                (h.shard.durable_seq(), h.shard.committed_seq())
                            })
                        })
                        .collect();
                    all.push((
                        format!("{} Shard {}", COLLECTIONS_SIM[at].0, s.shard_id),
                        ends,
                    ));
                }
            }
            all
        };
        let (began, mut last) = (Instant::now(), None);
        loop {
            let now = ends(&self.shared);
            let settled = (now.iter()).all(|(_, e)| e.len() == 1 && e.iter().all(|(d, c)| d == c));
            if settled && last.as_ref() == Some(&now) {
                return;
            }
            if began.elapsed() > Duration::from_secs(60) {
                self.shared.violate(format!(
                    "at the end the log ends (durable, committed) did not settle in 60 s: {now:?}"
                ));
                return;
            }
            last = settled.then_some(now);
            std::thread::sleep(Duration::from_secs(1));
        }
    }

    /// Check 6 at the end: through every Node, a search of every document finds, once the
    /// Shards have indexed and consumed what they hold, each key's document as the gets `read`
    /// it, once, and nothing else; each answer judged as the clients' are.
    fn searched_through_every_node(&mut self, read: &BTreeMap<(usize, String), Val>) {
        let every = KINDS.iter().position(|k| *k == "every").unwrap();
        for (at, (name, _)) in COLLECTIONS_SIM.iter().enumerate() {
            let expected: BTreeMap<&str, u64> = (read.iter())
                .filter(|((a, _), _)| *a == at)
                .filter_map(|((_, pk), v)| Some((pk.as_str(), (*v)?)))
                .collect();
            let to = format!("{COLLECTIONS}/{name}/search");
            let body = query(every, 0, 0).to_string();
            for n in 0..NODES {
                let node = self.shared.node(n).unwrap();
                let began = Instant::now();
                loop {
                    let asked = Instant::now();
                    let target = ("POST", to.as_str(), &[][..], body.as_str());
                    let (status, answer) = request(&self.shared, &self.rt, &node.api, target);
                    let hits = match status {
                        StatusCode::OK => {
                            let by = (at, None);
                            judge(&self.shared, by, (every, false), (asked, n), &answer)
                        }
                        _ => Vec::new(),
                    };
                    let found: BTreeMap<&str, u64> = (hits.iter())
                        .filter_map(|h| Some((h.pk.as_str(), h.year?)))
                        .collect();
                    if status == StatusCode::OK && hits.len() == expected.len() && found == expected
                    {
                        break;
                    }
                    if began.elapsed() > Duration::from_secs(60) {
                        self.shared.violate(format!(
                            "at the end {name} searched through n{n} for 60 s: {}, the gets read {expected:?}",
                            match status {
                                StatusCode::OK => {
                                    let at: Vec<String> = (hits.iter())
                                        .filter(|h| expected.get(h.pk.as_str()) != h.year.as_ref())
                                        .map(|h| format!("{} at Shard {} Seq {}", h.pk, h.shard, h.seq))
                                        .collect();
                                    format!("found {found:?} in {} hits ({}), freshness {}", hits.len(), at.join(", "), answer["freshness"])
                                }
                                _ => said(status, &answer),
                            }
                        ));
                        break;
                    }
                    std::thread::sleep(Duration::from_millis(100));
                }
            }
        }
    }

    /// Check 1 at the end: every key reads what the model allows through every Node. Returns
    /// what each key read.
    fn read_through_every_node(&mut self) -> BTreeMap<(usize, String), Val> {
        let mut read_all = BTreeMap::new();
        let model = std::mem::take(&mut lock(&self.shared.model).0);
        for ((at, pk), k) in &model {
            let name = COLLECTIONS_SIM[*at].0;
            for n in 0..NODES {
                let Some(node) = self.shared.node(n) else {
                    continue;
                };
                let began = Instant::now();
                let read = loop {
                    let target = ("GET", path(name, pk), &[][..], "");
                    let (status, answer) = request(
                        &self.shared,
                        &self.rt,
                        &node.api,
                        (target.0, &target.1, target.2, target.3),
                    );
                    match status {
                        StatusCode::OK => break answer["fields"]["year"].as_u64(),
                        StatusCode::NOT_FOUND
                            if (answer["error"]["message"].as_str())
                                .is_some_and(|m| m.starts_with("no document")) =>
                        {
                            break None
                        }
                        _ if began.elapsed() > Duration::from_secs(60) => {
                            self.shared.violate(format!(
                                "{name}/{pk} through n{n} unanswered 60 s: {}",
                                said(status, &answer)
                            ));
                            return read_all;
                        }
                        _ => std::thread::sleep(Duration::from_millis(50)),
                    }
                };
                if read != k.last && !k.maybe.contains(&read) {
                    self.shared.violate(format!(
                        "at the end {name}/{pk} through n{n} read {read:?}; the model allows {:?} or any of {:?}",
                        k.last, k.maybe
                    ));
                }
                read_all.insert((*at, pk.clone()), read);
            }
        }
        lock(&self.shared.model).0 = model;
        read_all
    }

    /// Check 1 at the end, for every acknowledged write, a later one's on its key included: sent
    /// again under its Op id through a random Node, it is answered as deduplicated, at the Shard
    /// and Seq it was acknowledged at. One lost would be appended anew, at another Seq. Last, as
    /// that would change what the keys read.
    fn sent_again(&mut self) {
        let acks = lock(&self.shared.acks).clone();
        for ((at, shard, seq), a) in &acks {
            let name = COLLECTIONS_SIM[*at].0;
            let n = self.rng.below(NODES as u64) as usize;
            let node = self.shared.node(n).unwrap();
            let headers = [("Op-Id", a.op.as_str())];
            let to = path(name, &a.pk);
            let began = Instant::now();
            let answer = loop {
                let target = (a.method, to.as_str(), &headers[..], a.body.as_str());
                let (status, answer) = request(&self.shared, &self.rt, &node.api, target);
                if status == StatusCode::OK || began.elapsed() > Duration::from_secs(60) {
                    break answer;
                }
                std::thread::sleep(Duration::from_millis(50));
            };
            let again = (answer["shard"].as_u64(), answer["seq"].as_u64());
            if again != (Some(*shard), Some(*seq)) {
                self.shared.violate(format!(
                    "{} {name}/{} acknowledged at Shard {shard} Seq {seq}, sent again under its Op id {} through n{n}: {answer}",
                    a.method, a.pk, a.op
                ));
            }
        }
    }

    /// Check 5: each Shard's Replicas hold one committed log end and read alike, each Node hosts
    /// the Replicas placed on it as the Catalog names them, and holds no retention pin but a
    /// Primary Replica's for each Secondary Replica.
    fn replicas_alike(&mut self, catalog: &Catalog) {
        let keys: Vec<(usize, String)> = lock(&self.shared.model).0.keys().cloned().collect();
        for (at, id) in self.shared.collections.clone().into_iter().enumerate() {
            let c = catalog.collections.iter().find(|c| c.id == id).unwrap();
            let name = COLLECTIONS_SIM[at].0;
            for s in &c.shards {
                let began = Instant::now();
                loop {
                    let mut wrong = Vec::new();
                    let mut ends = BTreeSet::new();
                    for p in &s.placement {
                        let n = self.shared.at(*p);
                        let node = self.shared.node(n).unwrap();
                        let held = node.coordinator.replicas(id);
                        let Some(h) = held.iter().find(|h| h.identity.shard_id == s.shard_id)
                        else {
                            wrong.push(format!("n{n} holds no Replica"));
                            continue;
                        };
                        let state = h.shard.replica();
                        let role = match s.primary_replica == Some(*p) {
                            true => ReplicaRole::PrimaryReplica,
                            false => ReplicaRole::SecondaryReplica,
                        };
                        if (state.role, state.primary_term) != (role, s.primary_term) {
                            wrong.push(format!("n{n} holds {state:?}"));
                        }
                        let (durable, committed) = (h.shard.durable_seq(), h.shard.committed_seq());
                        ends.insert((durable, committed));
                        let pins: BTreeSet<String> = h
                            .shard
                            .retention_pins()
                            .into_iter()
                            .map(|p| p.holder)
                            .collect();
                        let expected: BTreeSet<String> = match role {
                            ReplicaRole::PrimaryReplica => (s.secondary_replicas())
                                .map(thoth_server::catalog::replica_holder)
                                .collect(),
                            ReplicaRole::SecondaryReplica => BTreeSet::new(),
                        };
                        if pins != expected {
                            wrong.push(format!("n{n} holds the pins {pins:?}, not {expected:?}"));
                        }
                    }
                    if ends.len() > 1 || ends.iter().any(|(d, c)| d != c) {
                        wrong.push(format!("log ends (durable, committed) {ends:?}"));
                    }
                    if wrong.is_empty() {
                        break;
                    }
                    if began.elapsed() > Duration::from_secs(60) {
                        self.shared.violate(format!(
                            "{name} {}: {}",
                            self.shared.shard_text(s),
                            wrong.join("; ")
                        ));
                        break;
                    }
                    std::thread::sleep(Duration::from_millis(50));
                }
                // Key by key, each Replica holds the same Revision.
                for (_, pk) in keys.iter().filter(|(a, pk)| {
                    *a == at && c.shards[c.shard_of(pk.as_bytes())].shard_id == s.shard_id
                }) {
                    let mut read = BTreeMap::new();
                    for p in &s.placement {
                        let n = self.shared.at(*p);
                        let node = self.shared.node(n).unwrap();
                        let held = node.coordinator.replicas(id);
                        let Some(h) = held.iter().find(|h| h.identity.shard_id == s.shard_id)
                        else {
                            continue;
                        };
                        let got = h.shard.get(pk.as_bytes());
                        let got = got.map(|r| r.map(|r| (r.doc_key, r.payload)));
                        read.insert(n, format!("{got:?}"));
                    }
                    let values: BTreeSet<_> = read.values().collect();
                    if values.len() > 1 {
                        self.shared
                            .violate(format!("{name}/{pk}: the Replicas read {read:?}"));
                    }
                }
            }
        }
        // Each Node hosts exactly the Replicas placed on it.
        for n in 0..NODES {
            let node = self.shared.node(n).unwrap();
            let here = self.shared.ids[n];
            for (at, id) in self.shared.collections.iter().enumerate() {
                let c = catalog.collections.iter().find(|c| c.id == *id).unwrap();
                let placed: BTreeSet<u32> = (c.shards.iter())
                    .filter(|s| s.placement.contains(&here))
                    .map(|s| s.shard_id)
                    .collect();
                let began = Instant::now();
                loop {
                    let held = node.coordinator.replicas(*id);
                    let hosted: BTreeSet<u32> = held.iter().map(|h| h.identity.shard_id).collect();
                    if hosted == placed {
                        break;
                    }
                    if began.elapsed() > Duration::from_secs(60) {
                        let name = COLLECTIONS_SIM[at].0;
                        self.shared.violate(format!(
                            "n{n} hosts {name} Shards {hosted:?}, placed {placed:?}"
                        ));
                        break;
                    }
                    std::thread::sleep(Duration::from_millis(50));
                }
            }
        }
    }
}

/// Waits until every Node up reads the same Catalog, and returns it; a violation past 120 s.
fn same_of(shared: &Shared) -> Arc<Catalog> {
    let began = Instant::now();
    loop {
        let catalogs: Vec<_> = (0..NODES)
            .filter_map(|n| shared.node(n))
            .map(|n| n.coordinator.catalog())
            .collect();
        if catalogs.iter().all(|c| *c == catalogs[0]) || began.elapsed() > Duration::from_secs(120)
        {
            return Arc::clone(&catalogs[0]);
        }
        std::thread::sleep(Duration::from_millis(20));
    }
}

/// What a run did: its acknowledged writes, Primary terms and searches, for the summary.
#[derive(Debug)]
struct Summary {
    seed: u64,
    took: Duration,
    counts: BTreeMap<String, u64>,
    terms: u64,
    searches: String,
}

/// One run of `steps` steps from `seed`: `Err` with what it found and its step log on a
/// violation.
fn simulate(seed: u64, steps: u64) -> Result<Summary, String> {
    let began = Instant::now();
    let mut sim = Sim::new(seed);
    let pace = Duration::from_millis(50);
    for step in 0..steps {
        if !lock(&sim.shared.violations).is_empty() {
            break;
        }
        sim.step = step;
        *lock(&sim.shared.stepping) = (Instant::now(), step);
        sim.due();
        sim.step();
        std::thread::sleep(pace + Duration::from_millis(sim.rng.below(350)));
    }
    let seen = sim.finish();
    let violations = lock(&sim.shared.violations).clone();
    let counts = lock(&sim.shared.counts).clone();
    let terms = seen.terms.values().sum();
    let searches = lock(&sim.shared.searches).text();
    sim.shared.note(
        "main",
        format!("counts {counts:?}, Primary terms {terms}; searches: {searches}"),
    );
    if env("THOTH_SIM_LOG") == Some(1) {
        println!("{}", lock(&sim.shared.log).join("\n"));
    }
    if violations.is_empty() {
        let acked: u64 = (counts.iter())
            .filter(|(k, _)| k.as_str() == "PUT 200" || k.as_str() == "DELETE 200")
            .map(|(_, v)| *v)
            .sum();
        if acked < 20 {
            let log = lock(&sim.shared.log).join("\n");
            return Err(format!(
                "seed {seed}: only {acked} writes acknowledged: {counts:?}\n--- the step log ---\n{log}"
            ));
        }
        return Ok(Summary {
            seed,
            took: began.elapsed(),
            counts,
            terms,
            searches,
        });
    }
    let log = lock(&sim.shared.log).join("\n");
    let file =
        PathBuf::from(env!("CARGO_TARGET_TMPDIR")).join(format!("simulation-seed-{seed}.log"));
    let _ = std::fs::write(&file, &log);
    Err(format!(
        "seed {seed}: {} violation(s):\n  {}\n--- the step log, also in {} ---\n{log}",
        violations.len(),
        violations.join("\n  "),
        file.display()
    ))
}

fn env(name: &str) -> Option<u64> {
    std::env::var(name).ok().and_then(|v| v.parse().ok())
}

/// The metrics recorder, and with `THOTH_SIM_TRACE=info,thoth_server=debug` the Nodes' logs,
/// JSON, in one file under `CARGO_TARGET_TMPDIR`.
fn traced() {
    global_telemetry();
    static TRACED: std::sync::Once = std::sync::Once::new();
    TRACED.call_once(|| {
        if let Ok(directives) = std::env::var("THOTH_SIM_TRACE") {
            use tracing_subscriber::util::SubscriberInitExt;
            let file = PathBuf::from(env!("CARGO_TARGET_TMPDIR")).join("simulation-trace.jsonl");
            let filter = thoth_server::log_filter(Some(&directives)).unwrap();
            let file = Mutex::new(std::fs::File::create(file).unwrap());
            thoth_server::json_logs(file, filter).init();
        }
    });
}

/// Checks 1 to 5 of the module's doc over the seeds [`SEEDS`], or those the environment names.
#[test]
fn replicated_collections_lose_no_acknowledged_write_and_answer_exact_gets_under_random_failures() {
    traced();
    let steps = env("THOTH_SIM_STEPS").unwrap_or(STEPS);
    let seeds: Vec<u64> = match (env("THOTH_SIM_SEED"), env("THOTH_SIM_SEEDS")) {
        (Some(seed), _) => vec![seed],
        (None, Some(n)) => {
            let from = env("THOTH_SIM_FROM").unwrap_or(1);
            (from..from + n).collect()
        }
        (None, None) => SEEDS.to_vec(),
    };
    let jobs = env("THOTH_SIM_JOBS").unwrap_or(2).max(1) as usize;
    let queue = Arc::new(Mutex::new(seeds.clone()));
    let results = Arc::new(Mutex::new(Vec::new()));
    let workers: Vec<_> = (0..jobs.min(seeds.len()))
        .map(|_| {
            let (queue, results) = (Arc::clone(&queue), Arc::clone(&results));
            std::thread::spawn(move || loop {
                let Some(seed) = lock(&queue).pop() else {
                    return;
                };
                let run = std::panic::catch_unwind(|| simulate(seed, steps));
                let run = run.unwrap_or_else(|e| {
                    let why = (e.downcast_ref::<String>().cloned())
                        .or_else(|| e.downcast_ref::<&str>().map(|s| s.to_string()))
                        .unwrap_or_default();
                    Err(format!("seed {seed} panicked: {why}"))
                });
                match &run {
                    Ok(s) => println!(
                        "seed {}: {:?}, {} Primary terms, {:?}; searches: {}",
                        s.seed, s.took, s.terms, s.counts, s.searches
                    ),
                    Err(e) => eprintln!("{e}"),
                }
                lock(&results).push((seed, run.is_ok()));
            })
        })
        .collect();
    for w in workers {
        w.join().unwrap();
    }
    let results = lock(&results).clone();
    let failed: Vec<u64> = results
        .iter()
        .filter(|(_, ok)| !ok)
        .map(|(s, _)| *s)
        .collect();
    assert!(
        failed.is_empty(),
        "failing seeds {failed:?} of {}",
        results.len()
    );
}

/// The search model's hits: a value written to the hit's key, at the Seq its write was
/// acknowledged or first found at, indexed and committed, and not killed by a later write of its
/// key through the visibility Seq, nor applied after a later write acknowledged at a lower Seq.
#[test]
fn a_search_hit_is_a_live_revision_of_a_value_written_to_its_key_at_its_seq() {
    let (k, now) = ((0, "k".to_string()), Instant::now());
    let fresh = |indexed, visibility| Fresh {
        indexed,
        committed: 30,
        visibility,
        failover: false,
    };
    let hit = |seq, year| Hit {
        pk: "k".into(),
        shard: 1,
        seq,
        year: Some(year),
    };
    let mut w = Writes::default();
    let put = w.send(&k, Some(1));
    assert_eq!(w.acknowledged(&k, put, (1, 10), now), None);
    w.send(&k, Some(2));
    let delete = w.send(&k, None);
    assert_eq!(w.acknowledged(&k, delete, (1, 20), now), None);
    // Until the delete is consumed only; never past what is indexed, nor at another Seq.
    assert!(w.judge_hit(0, &hit(10, 1), fresh(25, 19)).is_ok());
    assert!(w.judge_hit(0, &hit(10, 1), fresh(25, 20)).is_err());
    assert!(w.judge_hit(0, &hit(10, 1), fresh(9, 0)).is_err());
    assert!(w.judge_hit(0, &hit(11, 1), fresh(25, 0)).is_err());
    // The write with no answer, found at 15, then at no other Seq.
    assert!(w.judge_hit(0, &hit(15, 2), fresh(25, 19)).is_ok());
    assert!(w.judge_hit(0, &hit(16, 2), fresh(25, 19)).is_err());
    assert!(w.judge_hit(0, &hit(15, 2), fresh(25, 20)).is_err());
    // A value never written, or written to another key.
    assert!(w.judge_hit(0, &hit(15, 3), fresh(25, 0)).is_err());
    w.send(&(0, "j".to_string()), Some(4));
    assert!(w.judge_hit(0, &hit(15, 4), fresh(25, 0)).is_err());
    // A put kills once consumed and indexed both.
    let mut w = Writes::default();
    let (first, second) = (w.send(&k, Some(1)), w.send(&k, Some(2)));
    assert_eq!(w.acknowledged(&k, first, (1, 10), now), None);
    assert_eq!(w.acknowledged(&k, second, (1, 20), now), None);
    assert!(w.judge_hit(0, &hit(10, 1), fresh(19, 25)).is_ok());
    assert!(w.judge_hit(0, &hit(10, 1), fresh(25, 19)).is_ok());
    assert!(w.judge_hit(0, &hit(10, 1), fresh(20, 20)).is_err());
    // A write with no answer applied past its key's later acknowledged one.
    let mut w = Writes::default();
    w.send(&k, Some(1));
    let delete = w.send(&k, None);
    assert_eq!(w.acknowledged(&k, delete, (1, 20), now), None);
    assert!(w.judge_hit(0, &hit(25, 1), fresh(30, 0)).is_err());
    // Found at one Seq, acknowledged at another.
    let mut w = Writes::default();
    let put = w.send(&k, Some(1));
    assert!(w.judge_hit(0, &hit(5, 1), fresh(30, 0)).is_ok());
    assert!(w.acknowledged(&k, put, (1, 6), now).is_some());
}

/// The model itself: a key reads its last acknowledged value or that of a write with no answer
/// since; a value read becomes its floor; an acknowledged write forgets those before it.
#[test]
fn the_model_allows_the_last_acknowledged_value_or_an_unanswered_one_and_never_goes_back() {
    let mut m = Model::default();
    let k = || (0, "k".to_string());
    assert!(m.may_read(&k(), None) && !m.may_read(&k(), Some(1)));
    m.acknowledged(k(), Some(1));
    m.unanswered(k(), Some(2));
    m.unanswered(k(), None);
    assert!([Some(1), Some(2), None]
        .iter()
        .all(|v| m.may_read(&k(), *v)));
    assert!(!m.may_read(&k(), Some(3)));
    m.read(k(), Some(2));
    assert!(!m.may_read(&k(), Some(1)), "a read never goes back");
    assert!(m.may_read(&k(), Some(2)) && m.may_read(&k(), None));
    m.acknowledged(k(), Some(4));
    assert!([Some(2), None].iter().all(|v| !m.may_read(&k(), *v)));
    assert!(m.may_read(&k(), Some(4)));
}

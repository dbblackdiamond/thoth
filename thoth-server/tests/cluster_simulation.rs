//! The cluster simulation (thoth-ng-5eyq.13), the judge of the replication prototype: four Nodes
//! in one process on one in-memory network, each over its own data directory through a
//! `FaultFs`, hold two Collections of two Shards of three Data Replicas each, with Canonical
//! compaction on. Clients write, delete and get through random Nodes; a write with no answer is
//! sent once more through another Node under its Op id. Meanwhile steps drawn from a seed cut
//! the network both ways and one way, cut off a Node, a Shard's Primary Replica or the Catalog's
//! voters from each other, lose and delay messages, crash a Node, cut its power or stop it as
//! planned and start it again 1 to 10 s later, stall a Primary Replica's Engine writer, drop a
//! Collection and create it again, and keep a Data Replica away while its group commits past the
//! retained Replication WAL (16 entries here), so it catches up through a Shard snapshot over the
//! Node transport. Each loss of a Primary Replica starts a probe: a write and
//! a get of a key of its Shard through the other Nodes, timed from the loss and each answered
//! within 120 s of it, and for a Primary Replica cut off, a get through it once the write is
//! acknowledged (a Node cut off answers no get, by design). Each check is a violation
//! the run reports, not a panic in a thread, and the run fails with the seed, a replay line and
//! its step log.
//!
//! **What repeats from a seed.** The plan: each step's kind, its Nodes or Shards (a Node by its
//! index, or "the Primary Replica of Shard s", or "the first or second Data Replica of Shard s
//! but its Primary Replica", resolved as the step runs), when it begins and how long it holds;
//! each client's draws of operation, Collection, key and Node (a step's writes too); the in-memory
//! network's draw of whether each message is lost and how long it is held, in the order messages
//! are sent. Nothing else does: Nodes run on real threads in real time (their runtimes, their
//! Engines' writers, openraft's timers), so which Replica is a Shard's Primary Replica when a
//! step names one, which requests are in flight when a Node goes down, the order messages are
//! sent in (and so each one's fate), and what each Engine and Replication WAL had synced when a
//! power cut comes all vary from run to run (thoth-ng-5eyq.5's comment: replaying a run needs
//! paused time on one thread, which a Server does not run on). So a seed replays the plan, not
//! the run, and the step log is written to diagnose a failure without a replay: what each step
//! resolved to and when it ran, each Shard's Primary Replica as it changes, each Node's stops and
//! starts and how long they took, and, for a failure, every operation on each key it names.
//!
//! **What a get may read.** Per incarnation of a Collection (each create of its name) and key,
//! once the incarnation ends (before its drop, or once the run is over, with the faults healed),
//! every write is resolved: sent again under its Op id until answered, it answers the Shard and
//! Seq it committed at, an acknowledged write the ones it was acknowledged with (a write with no
//! answer may or may not have happened, and sending it again decides). Then its Replicas are
//! compared, over every key any of them holds, and each write takes its commit time from its Op
//! id record. The gets are checked against the writes so resolved. A get answered with a
//! document must read a write committed at the Seq it names, committed before the get was
//! answered, with the very fields it put; a get answered 404 must be explained by a delete
//! committed before it was answered, or by the key never written: a write that commits only
//! when it is sent again to resolve it explains no get. Either must read at or past every write
//! acknowledged before the get was sent, and at or past what the same client last read of the
//! key (a client's reads never go back): a 404 counts as read at the earliest Seq that explains
//! it. No two writes commit at one Shard and Seq. A get answered 404 for any other reason than
//! no document or (on a Node yet to apply a create) no Collection fails the run, and so does a
//! run with less than half its writes acknowledged or its gets answered.
mod common;

use axum::http::StatusCode;
use axum::Router;
use common::*;
use openraft::async_runtime::WatchReceiver;
use serde_json::{json, Value};
use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Condvar, Mutex, MutexGuard};
use std::thread::JoinHandle;
use std::time::{Duration, Instant};
use thoth_engine::fs::{FaultFs, Fs, FsError, FsFile};
use thoth_engine::log::metric_names::COMPACTION_RUNS;
use thoth_engine::log::ShardIdentity;
use thoth_engine::vector::kmeans::Rng;
use thoth_replication::group::Replica;
use thoth_server::catalog::Collection;
use thoth_server::config::Config;
use thoth_server::coordinator::{Coordinator, Stop};
use thoth_server::transport::{Faults, InMemoryNetwork};
use uuid::Uuid;

const NODES: usize = 4;
/// The Collections the clients write to, each of [`SHARDS`] Shards of three Data Replicas.
const NAMES: [&str; 2] = ["alpha", "beta"];
const SHARDS: usize = 2;
const SHARD_COUNT: usize = NAMES.len() * SHARDS;
/// Each Collection's keys `k0` to `k7`: few, so writes to one key race.
const KEYS: u64 = 8;
const CLIENTS: usize = 5;
const CLUSTER_KEY: &str = "cluster-key-for-tests";
/// Each Node's request deadline.
const DEADLINE: Duration = Duration::from_secs(10);
/// A request unanswered this long after it was sent, its deadline and a loaded machine's margin
/// past, is a violation.
const ANSWER_WITHIN: Duration = Duration::from_secs(20);
/// A planned stop's close: the hand-overs' bound (`LEAVE_WITHIN` and its second) and a margin.
const CLOSE_WITHIN: Duration = Duration::from_secs(20);
/// A Node's Coordinator let go of and dropped, once it is stopped, crashed or its power cut.
const STOP_WITHIN: Duration = Duration::from_secs(60);
/// A Node's start.
const OPEN_WITHIN: Duration = Duration::from_secs(60);
/// A Catalog change (a drop, a create) through any Node, retried while refused for want of a
/// quorum or of a Primary Replica.
const CATALOG_WITHIN: Duration = Duration::from_secs(120);
/// Each Shard's Replicas agreeing once the faults are healed.
const SETTLE_WITHIN: Duration = Duration::from_secs(120);
/// A Replica's Engine at an entry its Replica's openraft does not report committed this long
/// after: past the lag of openraft's metrics behind its state machine.
const COMMIT_LAG: Duration = Duration::from_secs(2);
/// The least part of a run's writes acknowledged, and of its gets answered: the 100-seed run's
/// least was some 75% of writes, 80% of gets.
const MIN_ANSWERED: f64 = 0.5;
/// The least part of a Shard's gets answered, once it took [`MIN_SHARD_GETS`]: the 100-seed
/// run's least was 46% (6 of 13).
const MIN_SHARD_ANSWERED: f64 = 0.2;
const MIN_SHARD_GETS: usize = 10;
/// After a Primary Replica's loss, a write and then a get of its Shard answered within: twice the
/// longest the 100-seed run took, 60 s, with other steps under way.
const RESUME_WITHIN: Duration = Duration::from_secs(120);
/// A probe ends within: its bound, and its last request's.
const PROBE_WITHIN: Duration = Duration::from_secs(120 + 20 * 2 + 10);
/// A step naming a Shard's Primary Replica waits this long for one to be known.
const PRIMARY_WITHIN: Duration = Duration::from_secs(5);
/// A whole seed's run, on a loaded machine: its steps, two drops and creates at their bounds,
/// and the end's settling and checks.
const SEED_WITHIN: Duration = Duration::from_secs(15 * 60);
/// A run aborted past its bound, its threads' own bounds at most.
const ABORTED_WITHIN: Duration = Duration::from_secs(5 * 60);
/// Each Replication group builds a snapshot every 16 entries and keeps the 16 before each, where
/// a Server keeps 10,000 (`server.replication_retention`, for tests): a Data Replica kept away
/// for a few dozen writes is behind the retained Replication WAL, one away for a Node's usual
/// hold of 1 to 10 s, the clients writing a Shard about once a second, not.
const RETENTION: (u64, u64) = (16, 16);
/// A step putting a Data Replica behind the purge writes to its Shard until another Data Replica
/// purged past it, for this long at most; the plan keeps other Nodes up, and the Collection
/// standing, for [`BEHIND_HOLD`].
const BEHIND_WITHIN: Duration = Duration::from_secs(60);
const BEHIND_HOLD: Duration = Duration::from_secs(20);
/// A Replica put behind the purge, brought back, installs a Shard snapshot within this long of
/// no other step under way and every Node up, or it is a violation; unless it catches up through
/// the Replication WAL, from a Primary Replica another step moved to a Replica that still held
/// the entries it lacks.
const INSTALL_WITHIN: Duration = Duration::from_secs(60);
/// A Replica put behind the purge that has not caught up this long after it was brought back,
/// other steps under way all along, is logged, not a violation (one that never catches up fails
/// the end's comparison).
const INSTALL_UNDECIDED: Duration = Duration::from_secs(300);
/// The steps counted: of the Replicas a step put behind the purge, those that installed a Shard
/// snapshot.
const INSTALLED: &str = "Shard snapshot installed, of Replicas behind the purge";

fn ms(n: u64) -> Duration {
    Duration::from_millis(n)
}

/// The wall clock, in ms since the Unix epoch, as `SystemClock` reads it.
fn wall_ms() -> u64 {
    let since = std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH);
    since.expect("after the epoch").as_millis() as u64
}

fn lock<T>(m: &Mutex<T>) -> MutexGuard<'_, T> {
    m.lock().unwrap_or_else(|p| p.into_inner())
}

/// A distinct seed for stream `k` of `seed`.
fn stream(seed: u64, k: u64) -> u64 {
    seed ^ (k + 1).wrapping_mul(0x9e37_79b9_7f4a_7c15)
}

/// Runs `f` on a thread of its own and waits for it at most `within`: its value, or `None` if it
/// did not return in time (the thread is left to run).
fn within<T: Send + 'static>(
    within: Duration,
    f: impl FnOnce() -> T + Send + 'static,
) -> Option<T> {
    let (tx, rx) = std::sync::mpsc::channel();
    std::thread::spawn(move || {
        let _ = tx.send(f());
    });
    rx.recv_timeout(within).ok()
}

// ---------------------------------------------------------------------------------------------
// The plan.

/// How a step takes a Node down.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Down {
    /// Its process killed: what it wrote stays, synced or not.
    Crash,
    /// Its power cut: its disk goes back to what it synced.
    PowerCut,
    /// SIGTERM: it hands its Primary Replicas over and closes.
    Planned,
}

/// How a step keeps a Data Replica from its group.
#[derive(Debug, Clone, Copy)]
enum Away {
    Down(Down),
    /// Its Node hears no other, nor they it.
    CutOff,
}

/// A Node a step names: by index, or as the Node of a Shard's Primary Replica when it runs.
#[derive(Debug, Clone, Copy)]
enum Target {
    Node(usize),
    PrimaryOf(usize),
}

#[derive(Debug, Clone)]
enum Step {
    /// The two Nodes do not hear each other.
    Partition(usize, usize),
    /// The first Node's messages to the second are lost; the other way they arrive.
    OneWay(usize, usize),
    /// The Node hears no other, nor they it.
    CutOff(usize),
    /// The Node of Shard s's Primary Replica is cut off.
    CutOffPrimary(usize),
    /// The Catalog's voters do not hear each other.
    VotersApart,
    /// Every message is lost at this rate, and held up to this long.
    Lossy {
        drop_permille: u64,
        max_delay_ms: u64,
    },
    Down(Down, Target),
    /// The syncs of the Engine of Shard s's Primary Replica wait, its Replication WAL's not.
    Stall(usize),
    /// The Collection is dropped and created again.
    Recreate(usize),
    /// Of Shard `shard`'s two Data Replicas not its Primary Replica, the `pick`th is kept away
    /// while its group commits past the retained Replication WAL.
    Behind {
        shard: usize,
        away: Away,
        pick: usize,
    },
}

impl Step {
    /// Whether the executor ends it at its hold; the others run on a thread of their own.
    fn network(&self) -> bool {
        matches!(
            self,
            Step::Partition(..)
                | Step::OneWay(..)
                | Step::CutOff(_)
                | Step::CutOffPrimary(_)
                | Step::VotersApart
                | Step::Lossy { .. }
        )
    }

    /// Its kind, as the steps fired are counted.
    fn kind(&self) -> &'static str {
        match self {
            Step::Partition(..) => "partition",
            Step::OneWay(..) => "one-way cut",
            Step::CutOff(_) => "Node cut off",
            Step::CutOffPrimary(_) => "Primary Replica cut off",
            Step::VotersApart => "voters apart",
            Step::Lossy { .. } => "messages lost and delayed",
            Step::Down(Down::Crash, _) => "crash",
            Step::Down(Down::PowerCut, _) => "power cut",
            Step::Down(Down::Planned, _) => "planned stop",
            Step::Stall(_) => "Engine stall",
            Step::Recreate(_) => "drop and create again",
            Step::Behind { .. } => "Data Replica behind the purge",
        }
    }
}

#[derive(Debug, Clone)]
struct Planned {
    /// From the start of the steps.
    at: Duration,
    hold: Duration,
    step: Step,
}

/// The steps of `seed`: one every 200 to 800 ms, some slots left quiet. At most one Node is down
/// (or kept away for a Data Replica to fall behind the purge) at a time, at most two network cuts
/// hold at once, and one message loss, one cut of the voters and one recreate of each Collection
/// at a time.
fn plan(seed: u64, steps: usize) -> Vec<Planned> {
    let mut rng = Rng::new(seed);
    let zero = Duration::ZERO;
    let (mut at, mut down_free, mut lossy_free, mut voters_free) = (zero, zero, zero, zero);
    let mut recreate_free = [zero; NAMES.len()];
    let mut cuts: Vec<Duration> = Vec::new();
    let mut plan = Vec::new();
    while plan.len() < steps {
        at += ms(200 + rng.below(600));
        let hold = ms(1_000 + rng.below(7_000));
        let down_hold = ms(1_000 + rng.below(9_000));
        let a = rng.below(NODES as u64) as usize;
        let b = (a + 1 + rng.below(NODES as u64 - 1) as usize) % NODES;
        let shard = rng.below(SHARD_COUNT as u64) as usize;
        let target = match rng.below(10) < 6 {
            true => Target::PrimaryOf(shard),
            false => Target::Node(a),
        };
        let c = rng.below(NAMES.len() as u64) as usize;
        let (drop_permille, max_delay_ms) = (10 + rng.below(190), 5 + rng.below(195));
        cuts.retain(|end| *end > at);
        let cut_free = cuts.len() < 2;
        let kind = rng.below(100);
        let (step, hold) = match kind {
            0..10 if cut_free => (Step::Partition(a, b), hold),
            10..20 if cut_free => (Step::OneWay(a, b), hold),
            20..28 if cut_free => (Step::CutOff(a), hold),
            28..38 if cut_free => (Step::CutOffPrimary(shard), hold),
            38..43 if cut_free && at >= voters_free => {
                voters_free = at + hold;
                (Step::VotersApart, hold)
            }
            43..51 if at >= lossy_free => {
                lossy_free = at + hold;
                let lossy = Step::Lossy {
                    drop_permille,
                    max_delay_ms,
                };
                (lossy, hold)
            }
            51..75 if at >= down_free => {
                // Its restart, and its Replicas catching up, before the next.
                down_free = at + down_hold + Duration::from_secs(5);
                let down = [Down::Crash, Down::PowerCut, Down::Planned][(kind - 51) as usize / 8];
                (Step::Down(down, target), down_hold)
            }
            75..85 => (Step::Stall(shard), down_hold),
            85..90 if at >= recreate_free[c] => {
                recreate_free[c] = at + Duration::from_secs(30);
                (Step::Recreate(c), zero)
            }
            // A Node kept away, as a Node down is, and its Collection left standing meanwhile.
            90..98 if at >= down_free && at >= recreate_free[shard / SHARDS] => {
                (down_free, recreate_free[shard / SHARDS]) = (at + BEHIND_HOLD, at + BEHIND_HOLD);
                let away = match rng.below(4) {
                    3 if cut_free => Away::CutOff,
                    k => Away::Down([Down::Crash, Down::PowerCut, Down::Planned][k as usize % 3]),
                };
                let pick = rng.below(2) as usize;
                (Step::Behind { shard, away, pick }, BEHIND_HOLD)
            }
            _ => continue,
        };
        if matches!(
            step,
            Step::Partition(..)
                | Step::OneWay(..)
                | Step::CutOff(_)
                | Step::CutOffPrimary(_)
                | Step::VotersApart
                | Step::Behind {
                    away: Away::CutOff,
                    ..
                }
        ) {
            cuts.push(at + hold);
        }
        plan.push(Planned { at, hold, step });
    }
    plan
}

// ---------------------------------------------------------------------------------------------
// A disk whose syncs a step holds.

/// The directories whose syncs wait, each but for one directory under it.
#[derive(Default)]
struct Holds {
    held: Mutex<Vec<(PathBuf, PathBuf)>>,
    released: Condvar,
}

impl Holds {
    /// The syncs of files and directories under `dir` wait, but those under `except`.
    fn hold(&self, dir: PathBuf, except: PathBuf) {
        lock(&self.held).push((dir, except));
    }

    /// Ends one hold of `dir`: another step's stall of the same Engine holds on to its end.
    fn release(&self, dir: &Path) {
        let mut held = lock(&self.held);
        if let Some(at) = held.iter().position(|(d, _)| d == dir) {
            held.remove(at);
        }
        drop(held);
        self.released.notify_all();
    }

    fn release_all(&self) {
        lock(&self.held).clear();
        self.released.notify_all();
    }

    fn wait(&self, path: &Path) {
        let held = |h: &Vec<(PathBuf, PathBuf)>| {
            (h.iter()).any(|(dir, except)| path.starts_with(dir) && !path.starts_with(except))
        };
        let mut h = lock(&self.held);
        while held(&h) {
            h = self.released.wait(h).unwrap_or_else(|p| p.into_inner());
        }
    }
}

/// A Node's disk: its `FaultFs`, whose syncs under a held directory wait first.
struct HoldFs {
    inner: Arc<dyn Fs>,
    holds: Arc<Holds>,
}

struct HoldFile {
    file: Box<dyn FsFile>,
    path: PathBuf,
    holds: Arc<Holds>,
}

impl HoldFs {
    fn file(&self, path: &Path, file: Box<dyn FsFile>) -> Box<dyn FsFile> {
        let (path, holds) = (path.to_owned(), Arc::clone(&self.holds));
        Box::new(HoldFile { file, path, holds })
    }
}

impl Fs for HoldFs {
    fn create(&self, path: &Path) -> Result<Box<dyn FsFile>, FsError> {
        Ok(self.file(path, self.inner.create(path)?))
    }
    fn open(&self, path: &Path) -> Result<Box<dyn FsFile>, FsError> {
        Ok(self.file(path, self.inner.open(path)?))
    }
    fn open_append(&self, path: &Path) -> Result<Box<dyn FsFile>, FsError> {
        Ok(self.file(path, self.inner.open_append(path)?))
    }
    fn rename(&self, from: &Path, to: &Path) -> Result<(), FsError> {
        self.inner.rename(from, to)
    }
    fn remove(&self, path: &Path) -> Result<(), FsError> {
        self.inner.remove(path)
    }
    fn list(&self, dir: &Path) -> Result<Vec<String>, FsError> {
        self.inner.list(dir)
    }
    fn create_dir_all(&self, path: &Path) -> Result<(), FsError> {
        self.inner.create_dir_all(path)
    }
    fn sync_dir(&self, dir: &Path) -> Result<(), FsError> {
        self.holds.wait(dir);
        self.inner.sync_dir(dir)
    }
    fn crash_point(&self, name: &str) -> Result<(), FsError> {
        self.inner.crash_point(name)
    }
}

impl FsFile for HoldFile {
    fn len(&self) -> u64 {
        self.file.len()
    }
    fn append(&mut self, buf: &[u8]) -> Result<(), FsError> {
        self.file.append(buf)
    }
    fn read_at(&self, offset: u64, buf: &mut [u8]) -> Result<(), FsError> {
        self.file.read_at(offset, buf)
    }
    fn will_need(&self, offset: u64, len: u64) {
        self.file.will_need(offset, len)
    }
    fn set_len(&mut self, len: u64) -> Result<(), FsError> {
        self.file.set_len(len)
    }
    fn sync_data(&self) -> Result<(), FsError> {
        self.holds.wait(&self.path);
        self.file.sync_data()
    }
    fn sync_all(&self) -> Result<(), FsError> {
        self.holds.wait(&self.path);
        self.file.sync_all()
    }
}

// ---------------------------------------------------------------------------------------------
// The Nodes.

/// A running Node.
struct Up {
    coordinator: Arc<Coordinator>,
    api: Router,
    fault: Arc<FaultFs>,
    holds: Arc<Holds>,
    /// Set once the Node goes down: a client's call through it ends then, unanswered.
    gone: tokio::sync::watch::Sender<bool>,
    start: u32,
}

/// One of the four Nodes, up or down.
struct Slot {
    addr: String,
    up: Mutex<Option<Up>>,
    starts: AtomicU64,
}

impl Slot {
    fn is_up(&self) -> bool {
        lock(&self.up).is_some()
    }

    fn coordinator(&self) -> Option<(Arc<Coordinator>, u32)> {
        (lock(&self.up).as_ref()).map(|u| (Arc::clone(&u.coordinator), u.start))
    }

    /// Its API and the signal it goes down by.
    fn client(&self) -> Option<(Router, tokio::sync::watch::Receiver<bool>)> {
        (lock(&self.up).as_ref()).map(|u| (u.api.clone(), u.gone.subscribe()))
    }
}

/// The configuration of Node `dir`: Packs seal and compact within moments.
fn node_config(dir: &Path) -> Config {
    let mut config = config(dir);
    config.server.request_deadline = DEADLINE;
    config.server.max_collections_per_tenant = 3;
    config.engine.log.seal_age = ms(100);
    config.engine.log.maintenance_interval = ms(50);
    config.engine.compaction.interval = ms(500);
    config.engine.compaction.small_pack_count_trigger = 4;
    config.engine.compaction.dead_fraction_trigger = 0.3;
    config.server.cluster_key_file = dir.join("cluster.key");
    std::fs::write(&config.server.cluster_key_file, CLUSTER_KEY).unwrap();
    config.server.replication_retention = Some(RETENTION);
    config.validate().unwrap();
    config
}

// ---------------------------------------------------------------------------------------------
// What the clients did.

#[derive(Debug, Clone, PartialEq)]
enum Outcome {
    Acked {
        shard: u32,
        seq: u64,
    },
    /// Refused before it was written: never written.
    NotTaken(String),
    /// No answer, or one that does not say: it may or may not have been written.
    Unknown(String),
}

#[derive(Debug, Clone)]
struct Attempt {
    node: usize,
    sent: Duration,
    answered: Duration,
    outcome: Outcome,
}

#[derive(Debug, Clone)]
struct Write {
    client: usize,
    coll: usize,
    epoch: u32,
    key: String,
    op_id: String,
    /// What a put stores; `None` for a delete.
    fields: Option<Value>,
    attempts: Vec<Attempt>,
    /// The Shard and Seq it committed at, once resolved; `None` if it did not.
    committed: Option<(u32, u64)>,
    /// When it committed, from the start of the run by the wall clock, as its Op id record
    /// says (the replicated time it was proposed at, or its previous entry's if later: never
    /// after it was applied), once its incarnation's Replicas are compared.
    committed_at: Option<Duration>,
}

impl Write {
    fn sent(&self) -> Duration {
        self.attempts[0].sent
    }

    /// The Shard and Seq it was acknowledged with, and when.
    fn acked(&self) -> Option<(u32, u64, Duration)> {
        self.attempts.iter().find_map(|a| match a.outcome {
            Outcome::Acked { shard, seq } => Some((shard, seq, a.answered)),
            _ => None,
        })
    }

    fn taken(&self) -> bool {
        (self.attempts.iter()).any(|a| !matches!(a.outcome, Outcome::NotTaken(_)))
    }

    fn describe(&self) -> String {
        let what = match &self.fields {
            Some(_) => "put",
            None => "delete",
        };
        let attempts: Vec<String> = (self.attempts.iter())
            .map(|a| {
                let (s, r) = (a.sent.as_secs_f64(), a.answered.as_secs_f64());
                format!("n{} {s:.3}s-{r:.3}s {:?}", a.node, a.outcome)
            })
            .collect();
        format!(
            "{what} of {}.{} {} as {} by client {} [{}] committed {:?}",
            NAMES[self.coll],
            self.epoch,
            self.key,
            self.op_id,
            self.client,
            attempts.join("; "),
            self.committed,
        ) + &(self.committed_at)
            .map(|t| format!(" at {:.3}s", t.as_secs_f64()))
            .unwrap_or_default()
    }
}

#[derive(Debug, Clone, PartialEq)]
enum Read {
    Doc { shard: u32, seq: u64, fields: Value },
    Absent,
    Failed(String),
}

#[derive(Debug, Clone)]
struct Get {
    client: usize,
    coll: usize,
    epoch: u32,
    /// The position of its key's Shard.
    shard: usize,
    key: String,
    node: usize,
    sent: Duration,
    answered: Duration,
    /// When it was answered, from the start of the run by the wall clock.
    answered_wall: Duration,
    read: Read,
}

impl Get {
    fn describe(&self) -> String {
        let (s, r) = (self.sent.as_secs_f64(), self.answered.as_secs_f64());
        let read = match &self.read {
            Read::Doc { shard, seq, fields } => {
                format!("Shard {shard} Seq {seq} title {}", fields["title"])
            }
            other => format!("{other:?}"),
        };
        format!(
            "get of {}.{} {} by client {} through n{} {s:.3}s-{r:.3}s: {read}",
            NAMES[self.coll], self.epoch, self.key, self.client, self.node
        )
    }
}

#[derive(Default)]
struct History {
    writes: Vec<Write>,
    gets: Vec<Get>,
}

/// A Collection's incarnation the clients write to.
struct Held {
    epoch: u32,
    collection: Arc<Collection>,
    paused: bool,
    in_flight: usize,
}

/// A Replica a step put behind the purge, brought back: what [`Sim::installed`] waits on.
struct Back {
    /// Its Node.
    d: usize,
    identity: ShardIdentity,
    label: String,
    /// The Collection and incarnation of its Shard.
    of: (usize, u32),
    /// The Replica generation it served as it was kept away.
    generation: Option<u64>,
    /// The entry the Data Replica its Primary Replica moved to purged through, past it.
    through: u64,
}

/// A Shard's Primary Replica lost, and how long writes and gets took to be answered again.
struct Loss {
    cause: &'static str,
    /// Whether no other step was under way.
    alone: bool,
    shard: String,
    /// The Collection and incarnation of its Shard.
    of: (usize, u32),
    at: Duration,
    wrote: Option<Duration>,
    read: Option<Duration>,
    /// Its probe ended.
    ended: bool,
}

/// What the run saw of each Shard's Primary Replicas.
#[derive(Default)]
struct Primaries {
    /// Each Shard and term: the Nodes whose Replica led in it.
    by_term: HashMap<(ShardIdentity, u64), BTreeSet<usize>>,
    /// Each Shard's Primary Replica in the latest term seen.
    current: HashMap<ShardIdentity, (u64, usize)>,
}

/// An entry of a Replication group: its term and index.
type Entry = (u64, u64);

/// An entry an Engine applied that its Replica did not report committed, since when.
type Suspect = Option<(Entry, Instant)>;

// ---------------------------------------------------------------------------------------------
// The run.

struct Sim {
    seed: u64,
    start: Instant,
    /// The wall clock at `start`, in ms since the Unix epoch: the clock the Primary Replicas
    /// stamp proposals with.
    wall: u64,
    lines: Mutex<Vec<String>>,
    network: Arc<InMemoryNetwork>,
    dirs: Vec<tempfile::TempDir>,
    configs: Vec<Config>,
    disks: Vec<Arc<dyn Fs>>,
    slots: Vec<Slot>,
    /// How many steps cut each direction between two Nodes.
    cuts: Mutex<HashMap<(usize, usize), u32>>,
    /// The gets sent through a Node cut off from every other, and how many it answered (200 or
    /// 404) while still cut off, each checked as any other.
    cut_off_gets: (AtomicU64, AtomicU64),
    held: Mutex<Vec<Held>>,
    drained: Condvar,
    history: Mutex<History>,
    primaries: Mutex<Primaries>,
    /// Each Shard's label.
    names: Mutex<HashMap<ShardIdentity, String>>,
    /// Held by a step dropping and creating a Collection again: one at a time, so writes
    /// resolved before a drop are sent to their own incarnation, and one Collection at least
    /// takes the clients' operations meanwhile.
    recreating: Mutex<()>,
    /// The step that holds the one Node down at a time, taken once every Node is up
    /// ([`Self::claim_down`]): no other takes a Node down, or brings one up, meanwhile.
    claim: Mutex<Option<usize>>,
    /// The steps under way.
    active: AtomicU64,
    /// Each kind of step: how many began, and how many did what they name (a step that finds
    /// no Primary Replica, or its Node down, does nothing).
    fired: Mutex<BTreeMap<&'static str, (u64, u64)>>,
    losses: Mutex<Vec<Loss>>,
    /// The Shard snapshots the sampler saw installed, by any step.
    installs: AtomicU64,
    violations: Mutex<Vec<String>>,
    reported: Mutex<HashSet<String>>,
    /// The clients and probes stop.
    stop: AtomicBool,
    /// The sampler stops.
    done: AtomicBool,
    /// A bound was passed that the run cannot go on from.
    aborted: AtomicBool,
    probes: Mutex<Vec<JoinHandle<()>>>,
}

impl Sim {
    fn at(&self) -> Duration {
        self.start.elapsed()
    }

    fn line(&self, text: impl AsRef<str>) {
        let at = self.at().as_secs_f64();
        lock(&self.lines).push(format!("{at:>8.3}s {}", text.as_ref()));
    }

    fn violation(&self, text: impl Into<String>) {
        let text = text.into();
        self.line(format!("VIOLATION: {text}"));
        lock(&self.violations).push(text);
    }

    /// A violation reported once for its `key`.
    fn violation_once(&self, key: String, text: impl Into<String>) {
        if lock(&self.reported).insert(key) {
            self.violation(text);
        }
    }

    /// A violation the run cannot go on from: it stops scheduling steps and reports.
    fn fatal(&self, text: impl Into<String>) {
        self.violation(text);
        self.aborted.store(true, Ordering::SeqCst);
        self.stop.store(true, Ordering::SeqCst);
    }

    fn aborted(&self) -> bool {
        self.aborted.load(Ordering::SeqCst)
    }

    /// A step of `kind` began (`fired` false) or did what it names (true).
    fn count(&self, kind: &'static str, fired: bool) {
        let mut counts = lock(&self.fired);
        let (began, did) = counts.entry(kind).or_default();
        match fired {
            false => *began += 1,
            true => *did += 1,
        }
    }

    fn label(&self, coll: usize, epoch: u32, at: usize) -> String {
        format!("{}.{epoch} Shard {}", NAMES[coll], at + 1)
    }

    /// Shard `identity`'s label, as [`Self::label`] names it.
    fn name(&self, identity: ShardIdentity) -> String {
        let named = lock(&self.names).get(&identity).cloned();
        named.unwrap_or_else(|| identity.label())
    }

    /// Names the Shards of incarnation `epoch` of Collection `coll`.
    fn named(&self, coll: usize, epoch: u32, collection: &Collection) {
        let mut names = lock(&self.names);
        for at in 0..SHARDS {
            names.insert(collection.identity(at), self.label(coll, epoch, at));
        }
    }

    /// Shard `s`'s incarnation now: its Collection index, epoch, position and identity.
    fn shard(&self, s: usize) -> (usize, u32, usize, ShardIdentity) {
        let (coll, at) = (s / SHARDS, s % SHARDS);
        let held = lock(&self.held);
        (
            coll,
            held[coll].epoch,
            at,
            held[coll].collection.identity(at),
        )
    }

    fn add_cut(&self, from: usize, to: usize) {
        let mut cuts = lock(&self.cuts);
        let n = cuts.entry((from, to)).or_default();
        *n += 1;
        if *n == 1 {
            self.network
                .cut_one_way(&self.slots[from].addr, &self.slots[to].addr);
        }
    }

    /// Whether Node `n` is cut off both ways from every other.
    fn cut_off(&self, n: usize) -> bool {
        let cuts = lock(&self.cuts);
        let cut = |a, b| cuts.get(&(a, b)).is_some_and(|k| *k > 0);
        (0..NODES)
            .filter(|o| *o != n)
            .all(|o| cut(n, o) && cut(o, n))
    }

    fn remove_cut(&self, from: usize, to: usize) {
        let mut cuts = lock(&self.cuts);
        // None once the run's end healed every cut.
        let Some(n) = cuts.get_mut(&(from, to)) else {
            return;
        };
        *n -= 1;
        if *n == 0 {
            cuts.remove(&(from, to));
            self.network
                .uncut_one_way(&self.slots[from].addr, &self.slots[to].addr);
        }
    }

    /// The first Node up from `from` on, but `not`.
    fn up_from(&self, from: usize, not: Option<usize>) -> Option<usize> {
        (0..NODES)
            .map(|k| (from + k) % NODES)
            .find(|&n| Some(n) != not && self.slots[n].is_up())
    }

    /// The Node of Shard `identity`'s Primary Replica, as last seen, if it is up.
    fn primary(&self, identity: ShardIdentity) -> Option<(u64, usize)> {
        let current = lock(&self.primaries).current.get(&identity).copied();
        current.filter(|(_, n)| self.slots[*n].is_up())
    }

    /// Shard `identity`'s Primary Replica once one is known, within [`PRIMARY_WITHIN`]: a step
    /// that names it waits out an election.
    fn primary_within(&self, identity: ShardIdentity) -> Option<(u64, usize)> {
        let began = Instant::now();
        loop {
            let known = self.primary(identity);
            if known.is_some() || began.elapsed() > PRIMARY_WITHIN || self.aborted() {
                return known;
            }
            std::thread::sleep(ms(50));
        }
    }

    // --- clients ------------------------------------------------------------------------------

    /// An operation on the Collection `pick` (or the next one) begins, unless both are paused:
    /// its index, epoch and Collection.
    fn begin_op(&self, pick: usize, only: bool) -> Option<(usize, u32, Arc<Collection>)> {
        let mut held = lock(&self.held);
        let tries = if only { 1 } else { held.len() };
        for k in 0..tries {
            let c = (pick + k) % held.len();
            if !held[c].paused {
                held[c].in_flight += 1;
                return Some((c, held[c].epoch, Arc::clone(&held[c].collection)));
            }
        }
        None
    }

    fn end_op(&self, coll: usize) {
        lock(&self.held)[coll].in_flight -= 1;
        self.drained.notify_all();
    }

    /// One request through Node `node`, which ends unanswered if the Node goes down meanwhile
    /// or no answer comes within [`ANSWER_WITHIN`] (a violation). The request runs on a worker
    /// of `rt` ([`client_runtime`]), so a handler that blocks its thread is bounded too.
    fn call(
        &self,
        rt: &tokio::runtime::Runtime,
        node: usize,
        (method, path, headers, body): (&str, &str, &[(&str, &str)], &str),
    ) -> Result<(StatusCode, Value), String> {
        let Some((api, mut gone)) = self.slots[node].client() else {
            return Err("its Node is down".into());
        };
        let sent = self.at();
        let (m, p, b) = (method.to_owned(), path.to_owned(), body.to_owned());
        let h: Vec<(String, String)> = (headers.iter())
            .map(|(k, v)| (k.to_string(), v.to_string()))
            .collect();
        let send = rt.spawn(async move {
            let h: Vec<(&str, &str)> = h.iter().map(|(k, v)| (k.as_str(), v.as_str())).collect();
            send_once_as(&api, Some(MANAGEMENT_KEY), &m, &p, &h, &b).await
        });
        // Not answered, the request is dropped, and the Node's handle with it.
        let abort = send.abort_handle();
        let answer = rt.block_on(async {
            tokio::select! {
                sent = send => match sent {
                    Ok((status, _, answer)) => Ok((status, answer)),
                    Err(e) if e.is_panic() => std::panic::resume_unwind(e.into_panic()),
                    Err(e) => Err(e.to_string()),
                },
                _ = gone.wait_for(|g| *g) => Err("its Node went down".to_owned()),
                _ = tokio::time::sleep(ANSWER_WITHIN) => Err("unanswered".to_owned()),
            }
        });
        abort.abort();
        if answer.as_ref().is_err_and(|e| e == "unanswered") {
            let at = sent.as_secs_f64();
            self.violation(format!(
                "{method} {path} through n{node}, sent at {at:.3}s, was not answered within {ANSWER_WITHIN:?}"
            ));
        }
        answer
    }

    /// One attempt of a write through `node`.
    fn attempt(
        &self,
        rt: &tokio::runtime::Runtime,
        node: usize,
        path: &str,
        op_id: &str,
        fields: &Option<Value>,
    ) -> Attempt {
        let sent = self.at();
        let headers = [("Op-Id", op_id)];
        let call = match fields {
            Some(fields) => {
                let body = json!({ "fields": fields }).to_string();
                self.call(rt, node, ("PUT", path, &headers, &body))
            }
            None => self.call(rt, node, ("DELETE", path, &headers, "")),
        };
        let outcome = match call {
            Ok((StatusCode::OK, written)) => Outcome::Acked {
                shard: written["shard"].as_u64().unwrap() as u32,
                seq: written["seq"].as_u64().unwrap(),
            },
            Ok((StatusCode::NOT_FOUND, refused)) => {
                Outcome::NotTaken(refused["error"]["message"].to_string())
            }
            Ok((
                status @ (StatusCode::SERVICE_UNAVAILABLE
                | StatusCode::GATEWAY_TIMEOUT
                | StatusCode::TOO_MANY_REQUESTS),
                answer,
            )) => Outcome::Unknown(format!("{status} {}", answer["error"]["code"])),
            Ok((status, answer)) => {
                self.violation(format!(
                    "a write of {path} under Op id {op_id} through n{node} answered {status}: {answer}"
                ));
                match status.is_client_error() {
                    true => Outcome::NotTaken(format!("{status}")),
                    false => Outcome::Unknown(format!("{status}")),
                }
            }
            Err(why) => Outcome::Unknown(why),
        };
        Attempt {
            node,
            sent,
            answered: self.at(),
            outcome,
        }
    }

    /// A write of `key`, and, unanswered, once more through `second` under its Op id. Its
    /// outcome.
    #[allow(clippy::too_many_arguments)]
    fn write(
        &self,
        rt: &tokio::runtime::Runtime,
        client: usize,
        (coll, epoch): (usize, u32),
        key: &str,
        op_id: String,
        fields: Option<Value>,
        (first, second): (usize, usize),
    ) -> Option<(u32, u64, Duration)> {
        let path = format!("{COLLECTIONS}/{}/documents/{key}", NAMES[coll]);
        let mut attempts = vec![self.attempt(rt, first, &path, &op_id, &fields)];
        if matches!(attempts[0].outcome, Outcome::Unknown(_)) {
            let second = self.up_from(second, Some(first)).unwrap_or(second);
            attempts.push(self.attempt(rt, second, &path, &op_id, &fields));
        }
        let write = Write {
            client,
            coll,
            epoch,
            key: key.to_owned(),
            op_id,
            fields,
            attempts,
            committed: None,
            committed_at: None,
        };
        let acks: BTreeSet<(u32, u64)> = (write.attempts.iter())
            .filter_map(|a| match a.outcome {
                Outcome::Acked { shard, seq } => Some((shard, seq)),
                _ => None,
            })
            .collect();
        if acks.len() > 1 {
            self.violation(format!(
                "one Op id acknowledged at two Seqs: {}",
                write.describe()
            ));
        }
        let acked = write.acked();
        lock(&self.history).writes.push(write);
        acked
    }

    /// A get of `key` through `node`: what it read.
    fn get(
        &self,
        rt: &tokio::runtime::Runtime,
        client: usize,
        (coll, epoch): (usize, u32),
        key: &str,
        node: usize,
    ) -> Read {
        let path = format!("{COLLECTIONS}/{}/documents/{key}", NAMES[coll]);
        // The caller's operation holds the incarnation: it is not dropped meanwhile.
        let shard = lock(&self.held)[coll].collection.shard_of(key.as_bytes());
        let (sent, cut_off) = (self.at(), self.cut_off(node));
        let read = match self.call(rt, node, ("GET", &path, &[], "")) {
            Ok((StatusCode::OK, got)) => Read::Doc {
                shard: got["shard"].as_u64().unwrap() as u32,
                seq: got["seq"].as_u64().unwrap(),
                fields: got["fields"].clone(),
            },
            Ok((StatusCode::NOT_FOUND, refused)) => {
                let message = refused["error"]["message"].as_str().unwrap_or_default();
                if message.starts_with("no document") {
                    Read::Absent
                } else {
                    // Only a Node yet to apply the incarnation's create may not know it.
                    if !message.starts_with("no Collection") {
                        self.violation(format!(
                            "a get of {path} through n{node} answered 404: {message}"
                        ));
                    }
                    Read::Failed(message.to_owned())
                }
            }
            Ok((
                status @ (StatusCode::SERVICE_UNAVAILABLE
                | StatusCode::GATEWAY_TIMEOUT
                | StatusCode::TOO_MANY_REQUESTS),
                answer,
            )) => Read::Failed(format!("{status} {}", answer["error"]["code"])),
            Ok((status, answer)) => {
                self.violation(format!(
                    "a get of {path} through n{node} answered {status}: {answer}"
                ));
                Read::Failed(format!("{status}"))
            }
            Err(why) => Read::Failed(why),
        };
        if cut_off {
            self.cut_off_gets.0.fetch_add(1, Ordering::SeqCst);
            if !matches!(read, Read::Failed(_)) && self.cut_off(node) {
                self.cut_off_gets.1.fetch_add(1, Ordering::SeqCst);
            }
        }
        let get = Get {
            client,
            coll,
            epoch,
            shard,
            key: key.to_owned(),
            node,
            sent,
            answered: self.at(),
            answered_wall: ms(wall_ms().saturating_sub(self.wall)),
            read: read.clone(),
        };
        lock(&self.history).gets.push(get);
        read
    }

    /// Client `me`: puts, deletes and gets through random Nodes until the run stops. Each turn
    /// draws all it may use first, so its draws repeat from the seed whatever the answers.
    fn client(self: &Arc<Self>, me: usize) {
        let mut rng = Rng::new(stream(self.seed, 100 + me as u64));
        let rt = client_runtime();
        let mut n = 0;
        while !self.stop.load(Ordering::SeqCst) {
            let (op, key) = (rng.below(100), format!("k{}", rng.below(KEYS)));
            let (node, second) = (rng.below(NODES as u64), rng.below(NODES as u64));
            let (pick, think) = (rng.below(NAMES.len() as u64), rng.below(10));
            n += 1;
            let Some((coll, epoch, _)) = self.begin_op(pick as usize, false) else {
                std::thread::sleep(ms(50));
                continue;
            };
            let Some(node) = self.up_from(node as usize, None) else {
                self.end_op(coll);
                std::thread::sleep(ms(50));
                continue;
            };
            let op_id = format!("c{me}-{n}");
            let turn = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| match op {
                0..45 => {
                    let fields = json!({ "title": format!("v {op_id}"), "year": n });
                    let at = (coll, epoch);
                    let nodes = (node, second as usize);
                    self.write(&rt, me, at, &key, op_id, Some(fields), nodes);
                }
                45..60 => {
                    let nodes = (node, second as usize);
                    self.write(&rt, me, (coll, epoch), &key, op_id, None, nodes);
                }
                _ => {
                    self.get(&rt, me, (coll, epoch), &key, node);
                }
            }));
            self.end_op(coll);
            if let Err(panic) = turn {
                let why = panicked(panic);
                self.violation(format!("client {me}'s turn {n} panicked: {why}"));
            }
            std::thread::sleep(ms(think));
        }
    }

    // --- the sampler --------------------------------------------------------------------------

    /// Every 25 ms until the run is done: the Primary Replica each running Replica's vote names,
    /// in which term, and why a Node up stops, if it does.
    ///
    /// shortcut: the votes are sampled every 25 ms, so a Primary Replica whose term ends within
    /// one sample on every Replica that took its vote goes unseen; a hook on each vote a Replica
    /// saves would see each (thoth-ng-5eyq.26).
    fn sample(self: &Arc<Self>) {
        // The Replica generation each Replica was last seen to serve, by Node and Shard, and the
        // entry it had applied then: a higher one is a Shard snapshot it installed over its state
        // (RS7). One installed by a Replica that served none yet is not counted.
        let mut generations: HashMap<(usize, ShardIdentity), (u64, u64)> = HashMap::new();
        while !self.done.load(Ordering::SeqCst) {
            for n in 0..NODES {
                let Some((coordinator, start)) = self.slots[n].coordinator() else {
                    continue;
                };
                // A Node the run takes down stops as planned, or fails once its power is cut:
                // only a Node still up and of the same start counts.
                let stopping = coordinator
                    .stopping()
                    .filter(|why| *why != Stop::Terminated);
                let same = || self.slots[n].coordinator().is_some_and(|(_, s)| s == start);
                if let Some(why) = stopping.filter(|_| same()) {
                    let not_open = coordinator.not_open();
                    self.violation_once(
                        format!("stops {n} {start}"),
                        format!("n{n} (start {start}) stops: {why:?}; not open: {not_open:?}"),
                    );
                }
                for (identity, replica) in coordinator.groups().running_replicas() {
                    let m = replica.raft().metrics().borrow_watched().clone();
                    if let Some(g) = replica.shard().map(|s| s.generation()) {
                        let applied = m.last_applied.map_or(0, |l| l.index);
                        let seen = generations.entry((n, identity)).or_insert((g, applied));
                        // One install, the generation skipping any an import took and never
                        // installed; not the entry applied once it is seen, which can lag it.
                        if g > seen.0 {
                            self.installs.fetch_add(1, Ordering::SeqCst);
                            self.line(format!(
                                "{}: n{n}'s Replica serves Replica generation {g}, where it served {} through entry {}: a Shard snapshot installed",
                                self.name(identity),
                                seen.0,
                                seen.1
                            ));
                        }
                        *seen = (g, applied);
                    }
                    // A vote committed names its term's Primary Replica: its own once elected,
                    // and the one a Data Replica took entries from (it takes the vote with
                    // them), until a later term. Each Replica that took it shows it.
                    if m.vote.committed {
                        let (term, leader) = (m.vote.leader_id.term, m.vote.leader_id.voted_for);
                        let addr = Uuid::from_u128(leader).to_string();
                        match self.slots.iter().position(|s| s.addr == addr) {
                            Some(at) => self.saw_primary(identity, term, at),
                            None => self.violation_once(
                                format!("vote {addr}"),
                                format!("a Replica on n{n} took a vote for {addr}, no Node of the cluster"),
                            ),
                        }
                    }
                }
            }
            std::thread::sleep(ms(25));
        }
    }

    fn saw_primary(&self, identity: ShardIdentity, term: u64, n: usize) {
        let mut p = lock(&self.primaries);
        let leaders = p.by_term.entry((identity, term)).or_default();
        if leaders.insert(n) && leaders.len() > 1 {
            let nodes: Vec<String> = leaders.iter().map(|n| format!("n{n}")).collect();
            let text = format!(
                "two Primary Replicas of {} in term {term}: {}",
                self.name(identity),
                nodes.join(", ")
            );
            drop(p);
            self.violation(text);
            p = lock(&self.primaries);
        }
        if p.current
            .get(&identity)
            .is_none_or(|(t, at)| term > *t || (term == *t && n != *at))
        {
            p.current.insert(identity, (term, n));
            drop(p);
            self.line(format!(
                "{}: Primary Replica n{n} in term {term}",
                self.name(identity)
            ));
        }
    }

    /// Every 25 ms until the run is done, each running Replica's Engine: the entry it applied
    /// last, from the Replica's start, is one its Replica committed, of the same term. The
    /// Engine is read first: openraft commits an entry before it applies it, and takes the entry
    /// applied as committed at its start, so the Replica holds it committed by the time it is
    /// asked. An entry not committed [`COMMIT_LAG`] later was applied uncommitted; an entry whose
    /// index the Replica committed at another term was applied in place of the entry committed.
    /// An entry the Replica purged since passes. A Replica that does not answer within 500 ms
    /// (its Raft stopped, or busy) is judged by its metrics' committed index, its log unread.
    fn sample_engines(self: &Arc<Self>) {
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_time()
            .build();
        let rt = rt.expect("a runtime");
        // Each Replica, by Node, start and Shard: the last entry its Engine held found
        // committed, and an entry not yet found so, since when.
        let mut checked: HashMap<(usize, u32, ShardIdentity), (Option<Entry>, Suspect)> =
            HashMap::new();
        while !self.done.load(Ordering::SeqCst) {
            for n in 0..NODES {
                let Some((coordinator, start)) = self.slots[n].coordinator() else {
                    continue;
                };
                for (identity, replica) in coordinator.groups().running_replicas() {
                    let applied = (replica.shard())
                        .and_then(|s| s.replication_checkpoint()?.entry)
                        .map(|e| (e.primary_term, e.index));
                    let (found, suspect) = checked.entry((n, start, identity)).or_default();
                    let fresh = applied.filter(|a| Some(*a) != *found);
                    let entries: Vec<Entry> = (suspect.map(|(e, _)| e).into_iter())
                        .chain(fresh.filter(|_| suspect.is_none()))
                        .collect();
                    let Some(&(_, index)) = entries.first() else {
                        continue;
                    };
                    let state = replica.raft().with_raft_state(move |st| {
                        let term = st.log_ids.get(index).map(|l| l.leader_id.term);
                        (term, st.local_committed().map(|c| c.index))
                    });
                    let asked = rt.block_on(async { tokio::time::timeout(ms(500), state).await });
                    // Its Replica stopped, or is busy: what its metrics last said it committed,
                    // its log unread.
                    let (term, committed) = match asked {
                        Ok(Ok(asked)) => asked,
                        _ => {
                            let m = replica.raft().metrics().borrow_watched().clone();
                            (None, m.local_committed.map(|l| l.index))
                        }
                    };
                    let entry = entries[0];
                    let what = format!(
                        "the Engine of {}'s Replica on n{n} (start {start}) applied entry {index} of term {}",
                        self.name(identity),
                        entry.0
                    );
                    if committed.is_some_and(|c| c >= index) {
                        *suspect = None;
                        *found = Some(entry);
                        if let Some(term) = term.filter(|t| *t != entry.0) {
                            self.violation(format!(
                                "{what}, where its Replica committed entry {index} of term {term}"
                            ));
                        }
                        continue;
                    }
                    match *suspect {
                        None => *suspect = Some((entry, Instant::now())),
                        Some((_, since)) if since.elapsed() > COMMIT_LAG => {
                            *suspect = None;
                            *found = Some(entry);
                            self.violation(format!(
                                "{what}, which its Replica does not hold committed {COMMIT_LAG:?} later (committed through {committed:?})"
                            ));
                        }
                        Some(_) => {}
                    }
                }
            }
            std::thread::sleep(ms(25));
        }
    }

    // --- Nodes down and up --------------------------------------------------------------------

    /// Step `i` takes the one Node down at a time, once every Node is up and no other step holds
    /// it, waiting and taking as one (thoth-ng-5eyq.53: two steps that both saw every Node up
    /// each took the same Node, and the second brought it up under the first): false if it was
    /// not free within [`OPEN_WITHIN`], or the run is aborted.
    fn claim_down(&self, i: usize) -> bool {
        let began = Instant::now();
        loop {
            {
                let mut claim = lock(&self.claim);
                if claim.is_none() && self.slots.iter().all(Slot::is_up) {
                    *claim = Some(i);
                    return true;
                }
            }
            if self.aborted() || began.elapsed() > OPEN_WITHIN {
                let held = *lock(&self.claim);
                let down: Vec<String> = (0..self.slots.len())
                    .filter(|o| !self.slots[*o].is_up())
                    .map(|o| format!("n{o}"))
                    .collect();
                self.line(format!(
                    "step {i}: the one Node down is held by step {held:?}, {down:?} down: nothing taken down"
                ));
                return false;
            }
            std::thread::sleep(ms(20));
        }
    }

    /// Step `i` lets go of the one Node down.
    fn release_down(&self, i: usize) {
        let mut claim = lock(&self.claim);
        if *claim == Some(i) {
            *claim = None;
        }
    }

    /// Takes Node `n` down by `down`, for the step holding the one Node down: false if a bound
    /// was passed (the run is aborted), or the Node is down already, which no step holding it
    /// finds (a violation).
    fn take_down(&self, n: usize, down: Down) -> bool {
        let Some(up) = lock(&self.slots[n].up).take() else {
            let held = *lock(&self.claim);
            self.violation(format!(
                "n{n} is to go down ({down:?}) but is down already, the one Node down held by step {held:?}"
            ));
            return false;
        };
        let Up {
            coordinator,
            api,
            fault,
            holds,
            gone,
            start,
        } = up;
        let began = Instant::now();
        if down == Down::Planned {
            coordinator.stop(Stop::Terminated);
            let closing = Arc::clone(&coordinator);
            if within(CLOSE_WITHIN, move || closing.close()).is_none() {
                self.fatal(format!(
                    "n{n}'s planned stop did not close within {CLOSE_WITHIN:?}"
                ));
                return false;
            }
            let handed = coordinator.groups().handed_over();
            let took = began.elapsed();
            self.line(format!(
                "n{n} closed in {took:?}: Primary Replicas held and handed over {handed:?}"
            ));
        }
        self.network.stop(&self.slots[n].addr);
        for o in (0..NODES).filter(|o| *o != n) {
            self.add_cut(n, o);
            self.add_cut(o, n);
        }
        let _ = gone.send(true);
        holds.release_all();
        // shortcut: a crash lets the Node's Coordinator drop, its threads ending on their own,
        // where a killed process's stop at once (`tests/processes.rs` kills Servers); and a power
        // cut loses nothing of the fjall Database holding the Operation and PK directories, which
        // writes past `Fs` (`thoth-replication/tests/expiry.rs` loses an Operation directory at
        // a cut). Kill and cut so once a Node runs in a process of its own and the Engine's
        // Database writes through `Fs` (thoth-ng-5eyq.26).
        if down == Down::PowerCut && within(STOP_WITHIN, move || drop(fault.recover())).is_none() {
            self.fatal(format!(
                "n{n}'s disk did not settle within {STOP_WITHIN:?} of its power cut"
            ));
            return false;
        }
        drop(api);
        let mut coordinator = coordinator;
        let held = Instant::now();
        let stopped = loop {
            match Arc::try_unwrap(coordinator) {
                Ok(stopped) => break stopped,
                Err(still) => coordinator = still,
            }
            if held.elapsed() > STOP_WITHIN {
                self.fatal(format!(
                    "n{n} (start {start}) was not stopped within {STOP_WITHIN:?} of its {down:?}: its Coordinator is still held"
                ));
                return false;
            }
            std::thread::sleep(ms(10));
        };
        if within(STOP_WITHIN, move || drop(stopped)).is_none() {
            self.fatal(format!(
                "n{n}'s Coordinator did not drop within {STOP_WITHIN:?} of its {down:?}"
            ));
            return false;
        }
        let took = began.elapsed();
        self.line(format!("n{n} down ({down:?}) in {took:?}"));
        true
    }

    /// Starts Node `n` again on what its disk holds, for step `by`, which holds the one Node
    /// down (a step that does not is a violation), or for the run's end: false if it does not
    /// start.
    fn bring_up(&self, n: usize, by: Option<usize>) -> bool {
        if let Some(i) = by {
            let held = *lock(&self.claim);
            if held != Some(i) {
                self.violation(format!(
                    "step {i} brings n{n} up, where step {held:?} holds the one Node down"
                ));
            }
        }
        if self.slots[n].is_up() {
            return true;
        }
        for o in (0..NODES).filter(|o| *o != n) {
            self.remove_cut(n, o);
            self.remove_cut(o, n);
        }
        let began = Instant::now();
        let fault = Arc::new(FaultFs::new(Arc::clone(&self.disks[n])));
        let holds = Arc::new(Holds::default());
        let fs: Arc<dyn Fs> = Arc::new(HoldFs {
            inner: Arc::clone(&fault) as Arc<dyn Fs>,
            holds: Arc::clone(&holds),
        });
        // shortcut: a crash drops the Node's Coordinator in this process, its threads ending on
        // their own, and one may still hold the fjall Database, and its lock, when the Node starts
        // again (a killed process's lock goes with it): an open refused so is tried again, until
        // the Node has been down STOP_WITHIN, a Database held longer failing the run. Kill so once
        // a Node runs in a process of its own (thoth-ng-5eyq.26).
        let mut tries = 0;
        let opened = loop {
            tries += 1;
            let (fs, config) = (Arc::clone(&fs), self.configs[n].clone());
            let network = Arc::clone(&self.network);
            let opened = within(OPEN_WITHIN, move || {
                Coordinator::open_on(fs, &config, network).map_err(|e| e.to_string())
            });
            match opened {
                Some(Err(why)) if why.ends_with("Locked") && began.elapsed() < STOP_WITHIN => {
                    std::thread::sleep(ms(100));
                }
                opened => break opened,
            }
        };
        if tries > 1 {
            self.line(format!(
                "n{n}'s Database was still held as it started: open tried {tries} times"
            ));
        }
        let coordinator = match opened {
            None => {
                self.fatal(format!("n{n} did not start within {OPEN_WITHIN:?}"));
                return false;
            }
            Some(Err(why)) => {
                self.fatal(format!("n{n} does not start again: {why}"));
                return false;
            }
            Some(Ok(coordinator)) => coordinator,
        };
        let start = self.slots[n].starts.fetch_add(1, Ordering::SeqCst) as u32 + 1;
        let up = Up {
            api: thoth_server::http::router(Arc::clone(&coordinator)),
            coordinator,
            fault,
            holds,
            gone: tokio::sync::watch::channel(false).0,
            start,
        };
        *lock(&self.slots[n].up) = Some(up);
        self.line(format!("n{n} up (start {start}) in {:?}", began.elapsed()));
        true
    }

    /// The Shards whose Primary Replica is on Node `n` are lost for `cause`: a probe of each
    /// times how long writes and gets take to be answered again.
    fn lost(self: &Arc<Self>, n: usize, cause: &'static str) {
        for s in 0..SHARD_COUNT {
            let (coll, epoch, at, identity) = self.shard(s);
            if self.primary(identity).map(|(_, p)| p) != Some(n) {
                continue;
            }
            let label = self.label(coll, epoch, at);
            let k = {
                let mut losses = lock(&self.losses);
                losses.push(Loss {
                    cause,
                    alone: self.active.load(Ordering::SeqCst) <= 1,
                    shard: label.clone(),
                    of: (coll, epoch),
                    at: self.at(),
                    wrote: None,
                    read: None,
                    ended: false,
                });
                losses.len() - 1
            };
            self.line(format!(
                "{label}'s Primary Replica on n{n} lost ({cause}): probe {k}"
            ));
            let sim = Arc::clone(self);
            let probe = std::thread::spawn(move || {
                sim.probe(k, (coll, epoch, at), n);
                lock(&sim.losses)[k].ended = true;
            });
            lock(&self.probes).push(probe);
        }
    }

    /// Probe `k`: a write, then a get, of a key of Shard `at` of incarnation `epoch` of
    /// Collection `coll`, through any Node but `lost`, until each is answered, past the clients'
    /// stop. Either not answered within [`RESUME_WITHIN`] of the loss is a violation. A drop of
    /// the incarnation waits for its probes before it pauses it, so only a probe of a loss
    /// during the drop itself ends without its answers, its Shard about to go. Once the write is
    /// acknowledged, a get of the key through `lost` too while it is still cut off, by a client
    /// of its own on a thread of its own so as not to delay the probe's get: a former Primary
    /// Replica's get must read the write it did not see, or be refused.
    fn probe(self: &Arc<Self>, k: usize, (coll, epoch, at): (usize, u32, usize), lost: usize) {
        let mut rng = Rng::new(stream(self.seed, 1_000 + k as u64));
        let rt = client_runtime();
        let client = 1_000 + k;
        let (since, cause) = {
            let losses = lock(&self.losses);
            (losses[k].at, losses[k].cause)
        };
        let mut key = None;
        let (mut wrote, mut n) = (false, 0);
        let mut through_lost = None;
        while !self.aborted() {
            if self.at().saturating_sub(since) > RESUME_WITHIN {
                let what = if wrote { "a get" } else { "a write" };
                let (label, at) = (self.label(coll, epoch, at), since.as_secs_f64());
                self.violation(format!(
                    "probe {k}: {what} of {label} not answered within {RESUME_WITHIN:?} of its Primary Replica's loss ({cause}) at {at:.3}s"
                ));
                break;
            }
            // Paused or dropped: a loss during the drop of the incarnation.
            let unanswered = || {
                let (label, what) = (
                    self.label(coll, epoch, at),
                    if wrote { "get" } else { "write" },
                );
                self.line(format!(
                    "probe {k} ends without its {what}: {label} is being dropped"
                ));
            };
            let Some((c, e, collection)) = self.begin_op(coll, true) else {
                unanswered();
                break;
            };
            if e != epoch || c != coll {
                self.end_op(c);
                unanswered();
                break;
            }
            let key = key.get_or_insert_with(|| {
                let on = |i: &u64| collection.shard_of(format!("p{i}").as_bytes()) == at;
                format!("p{}", (0..).find(on).unwrap())
            });
            let from = rng.below(NODES as u64) as usize;
            let Some(node) = self.up_from(from, Some(lost)) else {
                self.end_op(coll);
                std::thread::sleep(ms(20));
                continue;
            };
            n += 1;
            let answered = if !wrote {
                let fields = json!({ "title": format!("probe {k}-{n}"), "year": n });
                let op_id = format!("probe{k}-{n}");
                let second = rng.below(NODES as u64) as usize;
                let acked = self.write(
                    &rt,
                    client,
                    (coll, epoch),
                    key,
                    op_id,
                    Some(fields),
                    (node, second),
                );
                acked.map(|(_, _, at)| at)
            } else {
                let read = self.get(&rt, client, (coll, epoch), key, node);
                (!matches!(read, Read::Failed(_))).then(|| self.at())
            };
            self.end_op(coll);
            if let Some(answered) = answered {
                let took = answered.saturating_sub(since);
                let mut losses = lock(&self.losses);
                match wrote {
                    false => losses[k].wrote = Some(took),
                    true => {
                        losses[k].read = Some(took);
                        break;
                    }
                }
                drop(losses);
                wrote = true;
                if cause == "cut off" && self.cut_off(lost) {
                    let (sim, key) = (Arc::clone(self), key.clone());
                    through_lost = Some(std::thread::spawn(move || {
                        if let Some((c, e, _)) = sim.begin_op(coll, true) {
                            if (c, e) == (coll, epoch) {
                                let rt = client_runtime();
                                sim.get(&rt, 2_000 + k, (coll, epoch), &key, lost);
                            }
                            sim.end_op(c);
                        }
                    }));
                }
            }
            std::thread::sleep(ms(20));
        }
        if let Some(get) = through_lost {
            get.join().expect("a get through a Node cut off");
        }
    }

    // --- steps --------------------------------------------------------------------------------

    /// A network step begins: the cuts it made, to undo at its end.
    fn begin(self: &Arc<Self>, i: usize, step: &Step) -> Vec<(usize, usize)> {
        let both = |a: usize, b: usize| vec![(a, b), (b, a)];
        let off = |n: usize| -> Vec<(usize, usize)> {
            (0..NODES)
                .filter(|o| *o != n)
                .flat_map(|o| both(n, o))
                .collect()
        };
        let kind = step.kind();
        let cuts = match *step {
            Step::Partition(a, b) => both(a, b),
            Step::OneWay(from, to) => vec![(from, to)],
            Step::CutOff(n) => {
                self.lost(n, "cut off");
                off(n)
            }
            Step::CutOffPrimary(s) => {
                let (coll, epoch, at, identity) = self.shard(s);
                // Not waited for: the executor runs this step and keeps the plan's times.
                match self.primary(identity) {
                    Some((term, n)) => {
                        let label = self.label(coll, epoch, at);
                        self.line(format!(
                            "step {i}: {label}'s Primary Replica is n{n} (term {term})"
                        ));
                        self.lost(n, "cut off");
                        off(n)
                    }
                    None => {
                        self.line(format!("step {i}: no Primary Replica known, nothing cut"));
                        Vec::new()
                    }
                }
            }
            Step::VotersApart => {
                let catalog = (0..NODES).find_map(|n| self.slots[n].coordinator());
                let voters: Vec<usize> = match catalog {
                    Some((c, _)) => (c.catalog().nodes.iter())
                        .filter(|(_, r)| r.voter)
                        .filter_map(|(id, _)| {
                            let addr = id.to_string();
                            self.slots.iter().position(|s| s.addr == addr)
                        })
                        .collect(),
                    None => Vec::new(),
                };
                self.line(format!("step {i}: the voters are {voters:?}"));
                let mut cuts = Vec::new();
                for (k, a) in voters.iter().enumerate() {
                    for b in &voters[k + 1..] {
                        cuts.extend(both(*a, *b));
                    }
                }
                cuts
            }
            Step::Lossy {
                drop_permille,
                max_delay_ms,
            } => {
                let faults = Faults {
                    drop: drop_permille as f64 / 1_000.0,
                    max_delay: ms(max_delay_ms),
                };
                self.network.set_faults(faults);
                self.count(kind, true);
                Vec::new()
            }
            _ => unreachable!("not a network step"),
        };
        if !cuts.is_empty() {
            self.count(kind, true);
        }
        for (from, to) in &cuts {
            self.add_cut(*from, *to);
        }
        cuts
    }

    fn end(&self, step: &Step, cuts: Vec<(usize, usize)>) {
        for (from, to) in cuts {
            self.remove_cut(from, to);
        }
        if matches!(step, Step::Lossy { .. }) {
            self.network.set_faults(Faults::default());
        }
    }

    /// Step `i`, `down` of `target`, its Node started again at `until`, or `hold` after it went
    /// down if the step began late (it waits for the one Node down, every Node up).
    fn down_step(
        self: &Arc<Self>,
        i: usize,
        down: Down,
        target: Target,
        (until, hold): (Instant, Duration),
    ) {
        // One Node down at a time: one a step put behind the purge keeps away may outlast its
        // plan.
        if !self.claim_down(i) {
            return;
        }
        self.take_down_and_up(i, down, target, (until, hold));
        self.release_down(i);
    }

    /// [`Self::down_step`], once step `i` holds the one Node down.
    fn take_down_and_up(
        self: &Arc<Self>,
        i: usize,
        down: Down,
        target: Target,
        (until, hold): (Instant, Duration),
    ) {
        let n = match target {
            Target::Node(n) => n,
            Target::PrimaryOf(s) => {
                let (coll, epoch, at, identity) = self.shard(s);
                match self.primary_within(identity) {
                    Some((_, n)) => n,
                    None => {
                        let label = self.label(coll, epoch, at);
                        self.line(format!(
                            "step {i}: {label} has no Primary Replica known: nothing taken down"
                        ));
                        return;
                    }
                }
            }
        };
        self.line(format!("step {i}: n{n} goes down ({down:?})"));
        self.count(Step::Down(down, target).kind(), true);
        let cause = match down {
            Down::Crash => "crashed",
            Down::PowerCut => "power cut",
            Down::Planned => "planned stop",
        };
        self.lost(n, cause);
        let until = until.max(Instant::now() + hold);
        if !self.take_down(n, down) {
            return;
        }
        while Instant::now() < until && !self.aborted() {
            std::thread::sleep(ms(20));
        }
        if !self.aborted() {
            self.bring_up(n, Some(i));
        }
    }

    /// Step `i`: the Engine of Shard `s`'s Primary Replica stalls until `until`.
    fn stall_step(self: &Arc<Self>, i: usize, s: usize, until: Instant) {
        let (coll, epoch, at, identity) = self.shard(s);
        let label = self.label(coll, epoch, at);
        let Some((_, n)) = self.primary_within(identity) else {
            self.line(format!(
                "step {i}: {label} has no Primary Replica known: no stall"
            ));
            return;
        };
        let Some(holds) = (lock(&self.slots[n].up).as_ref()).map(|u| Arc::clone(&u.holds)) else {
            self.line(format!(
                "step {i}: {label}'s Primary Replica's n{n} is down: no stall"
            ));
            return;
        };
        let shard_id = {
            let held = lock(&self.held);
            held[coll].collection.shards[at].shard_id
        };
        let dir = (self.dirs[n].path().join("collections"))
            .join(Uuid::from_u128(identity.collection_id).to_string())
            .join(format!("shard-{shard_id}"));
        self.line(format!("step {i}: {label}'s Engine on n{n} stalls"));
        self.count(Step::Stall(s).kind(), true);
        holds.hold(dir.clone(), dir.join("wal"));
        while Instant::now() < until && !self.aborted() {
            std::thread::sleep(ms(20));
        }
        holds.release(&dir);
        self.line(format!("step {i}: {label}'s Engine on n{n} goes on"));
    }

    /// The index of the Node whose id is `id`, as its Replicas name it in their group.
    fn node_index(&self, id: u128) -> Option<usize> {
        let addr = Uuid::from_u128(id).to_string();
        self.slots.iter().position(|s| s.addr == addr)
    }

    /// Node `n`'s running Replica of Shard `identity`, if it is up and runs one.
    fn replica_on(&self, n: usize, identity: ShardIdentity) -> Option<Arc<Replica>> {
        let (coordinator, _) = self.slots[n].coordinator()?;
        let running = coordinator.groups().running_replicas();
        running
            .into_iter()
            .find(|(i, _)| *i == identity)
            .map(|(_, r)| r)
    }

    /// Step `i`: of Shard `s`'s two Data Replicas not its Primary Replica, the `pick`th, on Node
    /// `d`, kept away by `away`, while the step writes to the Shard until the third Replica, not
    /// the Primary Replica then, purged its Replication WAL past the last entry any Replica held
    /// once the one on `d` was away, within [`BEHIND_WITHIN`]; the role of Primary Replica then
    /// handed to that third Replica, as openraft's Primary Replica purges nothing a Replica it
    /// replicates to may still be sent; then Node `d` brought back. Its Replica is behind the retained Replication WAL
    /// (RS5): it is sent a Shard snapshot over the Node transport, which it installs as a new
    /// Replica generation (RS7), waited for within [`INSTALL_WITHIN`]. The step's writes are a
    /// client's, and checked as any other: through the install, none acknowledged is lost, and
    /// the Replicas, their Op id records too, end alike.
    fn behind_step(self: &Arc<Self>, i: usize, s: usize, away: Away, pick: usize) {
        // The one Node down, as a Node down is kept away, until the Replica is back.
        if !self.claim_down(i) {
            return;
        }
        let back = self.keep_behind(i, s, away, pick);
        self.release_down(i);
        if let Some(back) = back {
            self.installed(i, back);
        }
    }

    /// [`Self::behind_step`] while step `i` holds the one Node down: once the Replica it put
    /// behind the purge is back, what [`Self::installed`] waits on.
    fn keep_behind(self: &Arc<Self>, i: usize, s: usize, away: Away, pick: usize) -> Option<Back> {
        const HAND_WITHIN: Duration = Duration::from_secs(10);
        let (coll, epoch, at, identity) = self.shard(s);
        let label = self.label(coll, epoch, at);
        let Some((term, p)) = self.primary_within(identity) else {
            self.line(format!(
                "step {i}: {label} has no Primary Replica known: no Replica kept away"
            ));
            return None;
        };
        let collection = Arc::clone(&lock(&self.held)[coll].collection);
        let placement = &collection.shards[at].placement;
        let three: Vec<usize> = (placement.iter())
            .filter_map(|id| self.slots.iter().position(|s| s.addr == id.to_string()))
            .collect();
        let others: Vec<usize> = three.iter().copied().filter(|n| *n != p).collect();
        let others: Option<[usize; 2]> = others.as_slice().try_into().ok();
        let Some([a, b]) = others.filter(|_| collection.identity(at) == identity) else {
            self.line(format!(
                "step {i}: {label}'s Primary Replica n{p} is not one of 3 Data Replicas on {three:?}: no Replica kept away"
            ));
            return None;
        };
        let (d, q) = if pick == 0 { (a, b) } else { (b, a) };
        let Some((held, generation)) = self.replica_on(d, identity).map(|r| {
            let last = r.raft().metrics().borrow_watched().last_log_index;
            (last.unwrap_or(0), r.shard().map(|s| s.generation()))
        }) else {
            self.line(format!(
                "step {i}: n{d} runs no Replica of {label}: no Replica kept away"
            ));
            return None;
        };
        let cause = match away {
            Away::Down(Down::Crash) => "crashed",
            Away::Down(Down::PowerCut) => "power cut",
            Away::Down(Down::Planned) => "planned stop",
            Away::CutOff => "cut off",
        };
        self.line(format!(
            "step {i}: n{d}'s Replica of {label}, through entry {held} at Replica generation {generation:?}, kept away ({cause}); n{p} its Primary Replica in term {term}, n{q} the other"
        ));
        self.lost(d, cause);
        let mut cuts = Vec::new();
        match away {
            Away::Down(down) => {
                if !self.take_down(d, down) {
                    return None;
                }
            }
            Away::CutOff => {
                for o in (0..NODES).filter(|o| *o != d) {
                    for cut in [(d, o), (o, d)] {
                        self.add_cut(cut.0, cut.1);
                        cuts.push(cut);
                    }
                }
                // A message sent before the cut lands within the longest delay a step draws.
                std::thread::sleep(ms(250));
            }
        }
        // What the Replica on `d` holds, past what it held as the step began: it took entries
        // until it was away (a planned stop's take a second), none the others did not hold then.
        let last = |n: usize| {
            let r = self.replica_on(n, identity);
            r.and_then(|r| r.raft().metrics().borrow_watched().last_log_index)
        };
        let held = [p, q].into_iter().filter_map(last).fold(held, u64::max);
        self.line(format!(
            "step {i}: n{d}'s Replica away, through entry {held} at most"
        ));
        // Writes to the Shard until the Replica neither kept away nor the Primary Replica purged
        // past it.
        let rt = client_runtime();
        let mut rng = Rng::new(stream(self.seed, 3_000 + i as u64));
        let keys: Vec<String> = ((0..).map(|j| format!("b{j}")))
            .filter(|k| collection.shard_of(k.as_bytes()) == at)
            .take(4)
            .collect();
        let purged = |n: usize| {
            let purged = (self.replica_on(n, identity))
                .and_then(|r| r.raft().metrics().borrow_watched().purged);
            purged.map_or(0, |l| l.index)
        };
        let (writing, mut n, mut behind) = (Instant::now(), 0, None);
        while !self.aborted() && writing.elapsed() < BEHIND_WITHIN {
            let primary = self.primary(identity).map(|(_, n)| n);
            let third = (three.iter().copied()).find(|n| *n != d && Some(*n) != primary);
            if let (Some(primary), Some(third)) = (primary, third) {
                let through = purged(third);
                if through > held {
                    behind = Some((third, primary, through));
                    break;
                }
            }
            let Some((c, e, _)) = self.begin_op(coll, true) else {
                break;
            };
            if (c, e) != (coll, epoch) {
                self.end_op(c);
                break;
            }
            n += 1;
            let from = rng.below(NODES as u64) as usize;
            let second = rng.below(NODES as u64) as usize;
            let Some(node) = self.up_from(from, Some(d)) else {
                self.end_op(coll);
                std::thread::sleep(ms(20));
                continue;
            };
            let fields = json!({ "title": format!("behind {i}-{n}"), "year": n });
            let (key, op_id) = (&keys[n % keys.len()], format!("behind{i}-{n}"));
            self.write(
                &rt,
                3_000 + i,
                (coll, epoch),
                key,
                op_id,
                Some(fields),
                (node, second),
            );
            self.end_op(coll);
        }
        let took = writing.elapsed();
        // The entry the third Data Replica purged through, past the Replica on `d`, before it is
        // made the Primary Replica: as it was then, not read again from a Replica since gone.
        let through = behind.map_or(0, |(_, _, through)| through);
        let fell = match behind {
            None => {
                self.line(format!(
                    "step {i}: no Replica of {label} purged past entry {held} after {n} writes in {took:?}"
                ));
                false
            }
            Some((third, primary, _)) => {
                self.line(format!(
                    "step {i}: n{third} purged {label}'s Replication WAL through entry {through} after {n} writes in {took:?}; n{primary} the Primary Replica"
                ));
                let handed = match (primary == third, self.replica_on(primary, identity)) {
                    (true, _) => Ok(()),
                    (false, None) => Err("its Node runs no Replica".to_owned()),
                    (false, Some(r)) => {
                        let to = Uuid::parse_str(&self.slots[third].addr).unwrap().as_u128();
                        let bound = HAND_WITHIN + Duration::from_secs(5);
                        let handing = rt.block_on(async {
                            tokio::time::timeout(bound, r.hand_over(to, HAND_WITHIN)).await
                        });
                        match handing {
                            Ok(handed) => handed.map_err(|e| format!("{e:?}")),
                            Err(_) => Err(format!("unanswered within {bound:?}")),
                        }
                    }
                };
                match &handed {
                    Ok(()) => self.line(format!(
                        "step {i}: n{third} is {label}'s Primary Replica: n{d}'s Replica is behind the purge"
                    )),
                    Err(why) => self.line(format!(
                        "step {i}: n{primary}'s hand-over of {label} to n{third} failed: {why}"
                    )),
                }
                handed.is_ok()
            }
        };
        match away {
            Away::Down(_) => {
                if self.aborted() || !self.bring_up(d, Some(i)) {
                    return None;
                }
            }
            Away::CutOff => cuts.into_iter().for_each(|(f, t)| self.remove_cut(f, t)),
        }
        if !fell {
            return None;
        }
        self.count(
            Step::Behind {
                shard: s,
                away,
                pick,
            }
            .kind(),
            true,
        );
        self.count(INSTALLED, false);
        Some(Back {
            d,
            identity,
            label,
            of: (coll, epoch),
            generation,
            through,
        })
    }

    /// Step `i`'s Replica put behind the purge, `back`, installs a Shard snapshot within
    /// [`INSTALL_WITHIN`] of no other step under way and every Node up, or catches up through the
    /// Replication WAL.
    fn installed(self: &Arc<Self>, i: usize, back: Back) {
        let Back {
            d,
            identity,
            label,
            of: (coll, epoch),
            generation,
            through,
        } = back;
        let since = Instant::now();
        // Since when no other step is under way and every Node is up.
        let mut quiet: Option<Instant> = None;
        loop {
            let now = self.replica_on(d, identity).map(|r| {
                let applied = r.raft().metrics().borrow_watched().last_applied;
                (r.shard().map(|s| s.generation()), applied.map(|l| l.index))
            });
            let (serves, applied) = now.unwrap_or_default();
            if serves.is_some() && serves > generation {
                self.line(format!(
                    "step {i}: n{d}'s Replica of {label} installed a Shard snapshot in {:?}: Replica generation {serves:?}, applied through {applied:?}",
                    since.elapsed()
                ));
                self.count(INSTALLED, true);
                return;
            }
            // Entries past the purge reached it without a Shard snapshot: the Primary Replica
            // moved to a Replica that held them.
            if applied.is_some_and(|a| a > through) {
                self.line(format!(
                    "step {i}: n{d}'s Replica of {label} caught up through the Replication WAL in {:?}, no Shard snapshot installed: Replica generation {serves:?}, applied through {applied:?}, past entry {through}",
                    since.elapsed()
                ));
                return;
            }
            // This step is under way itself.
            let alone = self.active.load(Ordering::SeqCst) <= 1;
            quiet = (alone && self.slots.iter().all(Slot::is_up))
                .then(|| quiet.unwrap_or_else(Instant::now));
            // A Collection recreated since, between two looks included, ends the step unjudged.
            let recreated = lock(&self.held)[coll].epoch != epoch;
            let late = !recreated && quiet.is_some_and(|q| q.elapsed() > INSTALL_WITHIN);
            if late {
                self.violation(format!(
                    "step {i}: n{d}'s Replica of {label} installed no Shard snapshot within {INSTALL_WITHIN:?} of no other step under way and every Node up, {:?} after it was brought back: Replica generation {serves:?}, applied through {applied:?}",
                    since.elapsed()
                ));
            }
            if late || recreated || self.aborted() || since.elapsed() > INSTALL_UNDECIDED {
                self.line(format!(
                    "step {i}: n{d}'s Replica of {label} installed no Shard snapshot in {:?}: Replica generation {serves:?}, applied through {applied:?}",
                    since.elapsed()
                ));
                // What each Replica saw then, to tell a stuck transfer from a stuck group.
                for n in 0..NODES {
                    if let Some(r) = self.replica_on(n, identity) {
                        let m = r.raft().metrics().borrow_watched().clone();
                        self.line(format!(
                            "step {i}:   n{n}: term {}, Primary Replica {:?}, last entry {:?}, applied {:?}, purged {:?}, snapshot {:?}, matching {:?}",
                            m.current_term,
                            m.current_leader.and_then(|l| self.node_index(l)),
                            m.last_log_index,
                            m.last_applied.map(|l| l.index),
                            m.purged.map(|l| l.index),
                            m.snapshot.map(|l| l.index),
                            m.replication.as_ref().map(|r| {
                                (r.iter())
                                    .map(|(to, at)| (self.node_index(*to), at.map(|l| l.index)))
                                    .collect::<Vec<_>>()
                            }),
                        ));
                    }
                }
                return;
            }
            std::thread::sleep(ms(50));
        }
    }

    /// Step `i`: Collection `coll` is dropped and created again. Its clients pause, its writes
    /// are resolved, then it is dropped, gone from every Node up, and created again as a new
    /// incarnation.
    fn recreate_step(self: &Arc<Self>, i: usize, coll: usize) {
        let name = NAMES[coll];
        let _alone = match self.recreating.try_lock() {
            Ok(alone) => alone,
            Err(_) => {
                self.line(format!(
                    "step {i}: a Collection is being created again: this step waits"
                ));
                lock(&self.recreating)
            }
        };
        // The incarnation's probes first, each bounded: none is cut short by the pause.
        let epoch = lock(&self.held)[coll].epoch;
        let probes = || -> Vec<usize> {
            let losses = lock(&self.losses);
            (losses.iter().enumerate())
                .filter(|(_, l)| l.of == (coll, epoch) && !l.ended)
                .map(|(k, _)| k)
                .collect()
        };
        let live = probes();
        if !live.is_empty() {
            self.line(format!(
                "step {i}: {name}.{epoch} waits for its probes {live:?} before its pause"
            ));
            let began = Instant::now();
            while probes().iter().any(|k| live.contains(k)) {
                if began.elapsed() > PROBE_WITHIN {
                    self.fatal(format!(
                        "step {i}: the probes of {name}.{epoch} did not end within {PROBE_WITHIN:?}"
                    ));
                    return;
                }
                std::thread::sleep(ms(100));
            }
        }
        let epoch = {
            let mut held = lock(&self.held);
            held[coll].paused = true;
            let began = Instant::now();
            while held[coll].in_flight > 0 {
                if began.elapsed() > ANSWER_WITHIN * 2 {
                    drop(held);
                    self.fatal(format!(
                        "step {i}: the operations on {name} did not end within {:?}",
                        ANSWER_WITHIN * 2
                    ));
                    return;
                }
                held = (self.drained.wait_timeout(held, ms(100)).unwrap()).0;
            }
            held[coll].epoch
        };
        self.line(format!(
            "step {i}: {name}.{epoch} paused; its writes being resolved"
        ));
        if !self.resolve(coll, epoch) {
            return;
        }
        let collection = Arc::clone(&lock(&self.held)[coll].collection);
        self.line(format!(
            "step {i}: {name}.{epoch}'s writes resolved: its Replicas compared"
        ));
        compare_incarnation(self, coll, epoch, &collection);
        let old = collection.id;
        let path = format!("{COLLECTIONS}/{name}");
        let dropped = self.catalog_call(i, ("DELETE", &path, ""), |s, a| {
            s == StatusCode::ACCEPTED
                || (s == StatusCode::NOT_FOUND && a.to_string().contains("no Collection"))
        });
        if dropped.is_none() {
            return;
        }
        self.line(format!("step {i}: {name}.{epoch} dropping"));
        let began = Instant::now();
        loop {
            let holds = (0..NODES)
                .filter_map(|n| self.slots[n].coordinator())
                .any(|(c, _)| (c.catalog().collections.iter()).any(|held| held.id == old));
            if !holds {
                break;
            }
            if began.elapsed() > CATALOG_WITHIN {
                self.fatal(format!(
                    "step {i}: {name}.{epoch} was not dropped within {CATALOG_WITHIN:?}"
                ));
                return;
            }
            std::thread::sleep(ms(50));
        }
        let decl = decl(name).to_string();
        let created = self.catalog_call(i, ("POST", COLLECTIONS, &decl), |s, _| {
            s == StatusCode::CREATED
        });
        let Some((_, created)) = created else {
            return;
        };
        let id: Uuid = created["id"].as_str().unwrap().parse().unwrap();
        let collection = (0..NODES)
            .filter_map(|n| self.slots[n].coordinator())
            .find_map(|(c, _)| c.catalog().collections.iter().find(|h| h.id == id).cloned());
        let Some(collection) = collection else {
            self.fatal(format!(
                "step {i}: {name} created as {id}, which no Node up holds"
            ));
            return;
        };
        self.named(coll, lock(&self.held)[coll].epoch + 1, &collection);
        let mut held = lock(&self.held);
        held[coll].epoch += 1;
        held[coll].collection = Arc::new(collection);
        held[coll].paused = false;
        let epoch = held[coll].epoch;
        drop(held);
        self.line(format!("step {i}: {name}.{epoch} created ({id})"));
        self.count(Step::Recreate(coll).kind(), true);
    }

    /// A Catalog call through any Node up, again while refused for want of a quorum or a
    /// Primary Replica, until `done` says it was answered; past [`CATALOG_WITHIN`] the run is
    /// aborted.
    fn catalog_call(
        &self,
        i: usize,
        (method, path, body): (&str, &str, &str),
        done: impl Fn(StatusCode, &Value) -> bool,
    ) -> Option<(StatusCode, Value)> {
        let rt = client_runtime();
        let began = Instant::now();
        let (mut k, mut last) = (0, String::new());
        loop {
            k += 1;
            if let Some(n) = self.up_from(k % NODES, None) {
                if let Ok((status, answer)) = self.call(&rt, n, (method, path, &[], body)) {
                    if done(status, &answer) {
                        return Some((status, answer));
                    }
                    // Each change of answer is logged, not each answer.
                    let why = format!("{status} {}", answer["error"]["message"]);
                    if why != last {
                        self.line(format!("step {i}: {method} {path} through n{n}: {why}"));
                        last = why;
                    }
                    let retryable = [
                        StatusCode::SERVICE_UNAVAILABLE,
                        StatusCode::GATEWAY_TIMEOUT,
                        StatusCode::CONFLICT,
                        StatusCode::NOT_FOUND,
                    ];
                    if !retryable.contains(&status) {
                        self.fatal(format!(
                            "step {i}: {method} {path} through n{n} answered {status}: {answer}"
                        ));
                        return None;
                    }
                }
            }
            if self.aborted() {
                return None;
            }
            if began.elapsed() > CATALOG_WITHIN {
                self.fatal(format!(
                    "step {i}: {method} {path} was not answered within {CATALOG_WITHIN:?}"
                ));
                return None;
            }
            std::thread::sleep(ms(100));
        }
    }

    /// Resolves every write of incarnation `epoch` of Collection `coll` that may have been
    /// taken: each is sent again under its Op id until answered, which is the Shard and Seq it
    /// committed at, or commits it now. An acknowledged one must answer what it was
    /// acknowledged with. False if one was not answered in time (the run is aborted).
    fn resolve(self: &Arc<Self>, coll: usize, epoch: u32) -> bool {
        let todo: Vec<usize> = (lock(&self.history).writes.iter().enumerate())
            .filter(|(_, w)| w.coll == coll && w.epoch == epoch && w.taken())
            .map(|(k, _)| k)
            .collect();
        let chunks: Vec<Vec<usize>> = (0..4)
            .map(|t| todo.iter().copied().skip(t).step_by(4).collect())
            .collect();
        let workers: Vec<JoinHandle<bool>> = (chunks.into_iter().enumerate())
            .map(|(t, chunk)| {
                let sim = Arc::clone(self);
                std::thread::spawn(move || {
                    let rt = client_runtime();
                    chunk.into_iter().all(|k| sim.resolve_one(&rt, k, t))
                })
            })
            .collect();
        let resolved: Vec<bool> = (workers.into_iter())
            .map(|w| {
                w.join().unwrap_or_else(|p| {
                    self.fatal(format!("a write's resolution panicked: {}", panicked(p)));
                    false
                })
            })
            .collect();
        resolved.into_iter().all(|r| r)
    }

    fn resolve_one(&self, rt: &tokio::runtime::Runtime, k: usize, t: usize) -> bool {
        let w = lock(&self.history).writes[k].clone();
        let path = format!("{COLLECTIONS}/{}/documents/{}", NAMES[w.coll], w.key);
        let began = Instant::now();
        let mut n = t;
        loop {
            n += 1;
            if let Some(node) = self.up_from(n % NODES, None) {
                let attempt = self.attempt(rt, node, &path, &w.op_id, &w.fields);
                match attempt.outcome {
                    Outcome::Acked { shard, seq } => {
                        if let Some((s, q, _)) = w.acked() {
                            if (s, q) != (shard, seq) {
                                self.violation(format!(
                                    "an acknowledged write sent again under its Op id answers Shard {shard} Seq {seq}: {}",
                                    w.describe()
                                ));
                            }
                        }
                        lock(&self.history).writes[k].committed = Some((shard, seq));
                        return true;
                    }
                    Outcome::NotTaken(why) if !why.contains("no Collection") => {
                        self.violation(format!(
                            "a write sent again under its Op id is refused ({why}): {}",
                            w.describe()
                        ));
                        return true;
                    }
                    _ => {}
                }
            }
            if self.aborted() {
                return false;
            }
            if began.elapsed() > CATALOG_WITHIN {
                self.fatal(format!(
                    "a write sent again under its Op id was not answered within {CATALOG_WITHIN:?}: {}",
                    w.describe()
                ));
                return false;
            }
            std::thread::sleep(ms(100));
        }
    }
}

/// A Collection of the clients: two Shards of three Data Replicas.
fn decl(name: &str) -> Value {
    json!({
        "name": name,
        "shards": SHARDS,
        "data_replicas": 3,
        "fields": { "title": { "text": {} }, "year": { "filter": true } }
    })
}

// ---------------------------------------------------------------------------------------------
// Setting up, running and checking a seed.

/// Four Nodes joined into one cluster, each over its own directory through a `FaultFs`, and the
/// two Collections created.
fn set_up(seed: u64) -> Arc<Sim> {
    let network = InMemoryNetwork::new(seed, Faults::default());
    let dirs: Vec<tempfile::TempDir> = (0..NODES).map(|_| tempfile::tempdir().unwrap()).collect();
    let configs: Vec<Config> = dirs.iter().map(|d| node_config(d.path())).collect();
    let disks: Vec<Arc<dyn Fs>> = (0..NODES).map(|_| unsynced_fs()).collect();
    let mut ups = Vec::new();
    for n in 0..NODES {
        let fault = Arc::new(FaultFs::new(Arc::clone(&disks[n])));
        let holds = Arc::new(Holds::default());
        let fs: Arc<dyn Fs> = Arc::new(HoldFs {
            inner: Arc::clone(&fault) as Arc<dyn Fs>,
            holds: Arc::clone(&holds),
        });
        let coordinator = Coordinator::open_on(fs, &configs[n], Arc::clone(&network)).unwrap();
        ups.push(Up {
            api: thoth_server::http::router(Arc::clone(&coordinator)),
            coordinator,
            fault,
            holds,
            gone: tokio::sync::watch::channel(false).0,
            start: 0,
        });
    }
    let first = ups[0].coordinator.node_id().to_string();
    for up in &ups[1..] {
        runtime()
            .block_on(up.coordinator.join(first.clone()))
            .unwrap();
    }
    let began = Instant::now();
    while ups
        .iter()
        .any(|u| u.coordinator.catalog() != ups[0].coordinator.catalog())
    {
        assert!(began.elapsed() < CATALOG_WITHIN, "the Nodes do not join");
        std::thread::sleep(ms(10));
    }
    let mut held = Vec::new();
    for name in NAMES {
        let began = Instant::now();
        loop {
            let body = decl(name).to_string();
            let created = runtime().block_on(call(&ups[0].api, "POST", COLLECTIONS, &body));
            match created {
                (StatusCode::CREATED, _) => break,
                (StatusCode::SERVICE_UNAVAILABLE, _) if began.elapsed() < CATALOG_WITHIN => {}
                other => panic!("{name} is not created: {other:?}"),
            }
        }
        let collection = ups[0]
            .coordinator
            .catalog()
            .collection(1, name)
            .unwrap()
            .clone();
        held.push(Held {
            epoch: 0,
            collection: Arc::new(collection),
            paused: false,
            in_flight: 0,
        });
    }
    let slots = (ups.into_iter())
        .map(|up| Slot {
            addr: up.coordinator.node_id().to_string(),
            up: Mutex::new(Some(up)),
            starts: AtomicU64::new(0),
        })
        .collect();
    let sim = Arc::new(Sim {
        seed,
        start: Instant::now(),
        wall: wall_ms(),
        lines: Mutex::default(),
        network,
        dirs,
        configs,
        disks,
        slots,
        cuts: Mutex::default(),
        cut_off_gets: (AtomicU64::new(0), AtomicU64::new(0)),
        held: Mutex::new(held),
        drained: Condvar::new(),
        history: Mutex::default(),
        primaries: Mutex::default(),
        names: Mutex::default(),
        recreating: Mutex::new(()),
        claim: Mutex::new(None),
        active: AtomicU64::new(0),
        fired: Mutex::default(),
        losses: Mutex::default(),
        installs: AtomicU64::new(0),
        violations: Mutex::default(),
        reported: Mutex::default(),
        stop: AtomicBool::new(false),
        done: AtomicBool::new(false),
        aborted: AtomicBool::new(false),
        probes: Mutex::default(),
    });
    for (coll, held) in lock(&sim.held).iter().enumerate() {
        sim.named(coll, held.epoch, &held.collection);
    }
    sim
}

/// Runs `plan` on `sim`: each step at its time, a network step undone at its hold's end; the
/// others on threads of their own, returned.
fn execute(sim: &Arc<Sim>, plan: &[Planned]) -> Vec<JoinHandle<()>> {
    let mut events: Vec<(Duration, bool, usize)> = Vec::new();
    for (i, p) in plan.iter().enumerate() {
        events.push((p.at, true, i));
        if p.step.network() {
            events.push((p.at + p.hold, false, i));
        }
    }
    // At one time, an end before a begin.
    events.sort_by_key(|(at, begin, i)| (*at, *begin, *i));
    let t0 = Instant::now();
    let mut undo: HashMap<usize, Vec<(usize, usize)>> = HashMap::new();
    let mut workers = Vec::new();
    for (at, begin, i) in events {
        while t0.elapsed() < at && !sim.aborted() {
            std::thread::sleep(ms(5));
        }
        if sim.aborted() {
            break;
        }
        let p = &plan[i];
        let late = t0.elapsed().saturating_sub(at);
        if !begin {
            sim.line(format!("step {i} ends: {:?}", p.step));
            sim.end(&p.step, undo.remove(&i).unwrap_or_default());
            sim.active.fetch_sub(1, Ordering::SeqCst);
            continue;
        }
        sim.line(format!(
            "step {i} (planned at {:.3}s, {late:?} late, holds {:?}): {:?}",
            at.as_secs_f64(),
            p.hold,
            p.step
        ));
        let until = t0 + p.at + p.hold;
        let s = Arc::clone(sim);
        sim.active.fetch_add(1, Ordering::SeqCst);
        sim.count(p.step.kind(), false);
        match p.step.clone() {
            step if step.network() => {
                undo.insert(i, sim.begin(i, &step));
            }
            Step::Down(down, target) => {
                let hold = p.hold;
                workers.push(worker(s, move |s| {
                    s.down_step(i, down, target, (until, hold))
                }));
            }
            Step::Stall(shard) => {
                workers.push(worker(s, move |s| s.stall_step(i, shard, until)));
            }
            Step::Recreate(coll) => {
                workers.push(worker(s, move |s| s.recreate_step(i, coll)));
            }
            Step::Behind { shard, away, pick } => {
                workers.push(worker(s, move |s| s.behind_step(i, shard, away, pick)));
            }
            _ => unreachable!(),
        }
    }
    for (i, cuts) in undo {
        sim.end(&plan[i].step, cuts);
    }
    workers
}

/// A runtime for a client's requests: each runs on its worker ([`Sim::call`]).
fn client_runtime() -> tokio::runtime::Runtime {
    tokio::runtime::Builder::new_multi_thread()
        .worker_threads(1)
        .enable_all()
        .build()
        .unwrap()
}

/// A step's thread, running `run`; the step counts as under way until it returns.
fn worker(sim: Arc<Sim>, run: impl FnOnce(&Arc<Sim>) + Send + 'static) -> JoinHandle<()> {
    std::thread::spawn(move || {
        run(&sim);
        sim.active.fetch_sub(1, Ordering::SeqCst);
    })
}

/// What a thread's panic says.
fn panicked(panic: Box<dyn std::any::Any + Send>) -> String {
    (panic.downcast_ref::<String>().cloned())
        .or_else(|| panic.downcast_ref::<&str>().map(|s| s.to_string()))
        .unwrap_or_default()
}

/// Joins `handle` within `bound`: why not, if it did not end in time or panicked.
fn join_within<T>(handle: JoinHandle<T>, bound: Duration) -> Result<T, String> {
    let began = Instant::now();
    while !handle.is_finished() {
        if began.elapsed() > bound {
            return Err(format!("did not end within {bound:?}"));
        }
        std::thread::sleep(ms(10));
    }
    handle
        .join()
        .map_err(|p| format!("panicked: {}", panicked(p)))
}

/// What a seed's run came to.
struct Report {
    text: String,
    /// The step log and every operation, for the file.
    log: String,
    failed: bool,
    /// Each loss of a Primary Replica: its cause, whether no other step was under way, and
    /// how long writes and gets took to be answered again (`None`: the probe gave up).
    losses: Vec<(&'static str, bool, Option<Duration>, Option<Duration>)>,
    /// Each kind of step: how many began, and how many did what they name.
    fired: BTreeMap<&'static str, (u64, u64)>,
    /// The gets sent through a Node cut off, and how many it answered while still cut off.
    cut_off: (u64, u64),
    /// The Shard snapshots installed.
    installs: u64,
}

/// Seed `seed`'s run of `steps` steps; its Sim is in `running` while it runs, for the runner to
/// abort past its bound.
fn run_seed(seed: u64, steps: usize, running: &Mutex<Option<Arc<Sim>>>) -> Report {
    let compactions = || global_telemetry().snapshot().counter(COMPACTION_RUNS, &[]);
    let compacted = compactions().unwrap_or(0);
    let sim = set_up(seed);
    *lock(running) = Some(Arc::clone(&sim));
    let plan = plan(seed, steps);
    sim.line(format!("seed {seed}: {} steps planned", plan.len()));
    for (i, p) in plan.iter().enumerate() {
        sim.line(format!(
            "  plan {i}: at {:.3}s hold {:?}: {:?}",
            p.at.as_secs_f64(),
            p.hold,
            p.step
        ));
    }
    let sampler = {
        let s = Arc::clone(&sim);
        std::thread::spawn(move || s.sample())
    };
    let engines = {
        let s = Arc::clone(&sim);
        std::thread::spawn(move || s.sample_engines())
    };
    let clients: Vec<JoinHandle<()>> = (0..CLIENTS)
        .map(|me| {
            let s = Arc::clone(&sim);
            std::thread::spawn(move || s.client(me))
        })
        .collect();
    let workers = execute(&sim, &plan);
    for worker in workers {
        let bound = PROBE_WITHIN + OPEN_WITHIN + CATALOG_WITHIN * 3 + SETTLE_WITHIN;
        if let Err(why) = join_within(worker, bound) {
            sim.fatal(format!("a step's thread {why}"));
        }
    }
    sim.line("the steps are over: the clients stop, the probes go on until answered");
    sim.stop.store(true, Ordering::SeqCst);
    for (me, client) in clients.into_iter().enumerate() {
        if let Err(why) = join_within(client, ANSWER_WITHIN * 2 + Duration::from_secs(10)) {
            sim.fatal(format!("client {me}'s last turn {why}"));
        }
    }
    let probes = std::mem::take(&mut *lock(&sim.probes));
    for probe in probes {
        if let Err(why) = join_within(probe, PROBE_WITHIN) {
            sim.fatal(format!("a probe's last turn {why}"));
        }
    }
    if !sim.aborted() {
        finish(&sim);
    }
    sim.done.store(true, Ordering::SeqCst);
    if let Err(why) = join_within(sampler, Duration::from_secs(10)) {
        sim.violation(format!("the sampler {why}"));
    }
    if let Err(why) = join_within(engines, Duration::from_secs(10)) {
        sim.violation(format!("the Engines' sampler {why}"));
    }
    let compacted = compactions().unwrap_or(0).saturating_sub(compacted);
    lock(running).take();
    report(&sim, compacted)
}

/// Heals the cluster, starts every Node, resolves the writes of each Collection's last
/// incarnation and checks every Shard's Replicas, then every get.
fn finish(sim: &Arc<Sim>) {
    sim.network.heal();
    lock(&sim.cuts).clear();
    sim.network.set_faults(Faults::default());
    for n in 0..NODES {
        if let Some(up) = lock(&sim.slots[n].up).as_ref() {
            up.holds.release_all();
        }
        if !sim.slots[n].is_up() && !sim.bring_up(n, None) {
            return;
        }
    }
    sim.line("healed, every Node up: the last incarnations' writes resolved");
    for coll in 0..NAMES.len() {
        let epoch = lock(&sim.held)[coll].epoch;
        if !sim.resolve(coll, epoch) {
            return;
        }
    }
    sim.line("resolved: each Shard's Replicas checked");
    check_replicas(sim);
    check_gets(sim);
    check_answered(sim);
}

/// Of the writes, at least [`MIN_ANSWERED`] acknowledged, and of the gets as many answered (200
/// or 404), and of each Shard's (each Collection's Shard, over its incarnations) at least
/// [`MIN_SHARD_ANSWERED`] once it took [`MIN_SHARD_GETS`]: a run whose clients' operations mostly
/// fail tells little.
fn check_answered(sim: &Arc<Sim>) {
    let history = lock(&sim.history);
    let part = |n: usize, of: usize| n as f64 / of.max(1) as f64;
    let acked = history
        .writes
        .iter()
        .filter(|w| w.acked().is_some())
        .count();
    let writes = history.writes.len();
    let answered = |g: &&Get| !matches!(g.read, Read::Failed(_));
    let read = history.gets.iter().filter(answered).count();
    let gets = history.gets.len();
    let mut few = Vec::new();
    if part(acked, writes) < MIN_ANSWERED {
        few.push(format!("{acked} of {writes} writes acknowledged"));
    }
    if part(read, gets) < MIN_ANSWERED {
        few.push(format!("{read} of {gets} gets answered"));
    }
    for (coll, name) in NAMES.iter().enumerate() {
        for at in 0..SHARDS {
            let on = |g: &&Get| g.coll == coll && g.shard == at;
            let gets = history.gets.iter().filter(on).count();
            let read = history.gets.iter().filter(on).filter(answered).count();
            if gets >= MIN_SHARD_GETS && part(read, gets) < MIN_SHARD_ANSWERED {
                let shard = at + 1;
                few.push(format!(
                    "{read} of {gets} gets of {name}'s Shard {shard} answered"
                ));
            }
        }
    }
    drop(history);
    for few in few {
        sim.violation(format!("too few operations answered: {few}"));
    }
}

/// Every Node's Shards open, and each Collection's last incarnation compared
/// ([`compare_incarnation`]).
fn check_replicas(sim: &Arc<Sim>) {
    for n in 0..NODES {
        if let Some((c, start)) = sim.slots[n].coordinator() {
            let not_open = c.not_open();
            if !not_open.is_empty() {
                sim.violation(format!(
                    "n{n} (start {start}) has Shards not open: {not_open:?}"
                ));
            }
        }
    }
    let held: Vec<(usize, u32, Arc<Collection>)> = (lock(&sim.held).iter().enumerate())
        .map(|(c, h)| (c, h.epoch, Arc::clone(&h.collection)))
        .collect();
    for (coll, epoch, collection) in held {
        compare_incarnation(sim, coll, epoch, &collection);
    }
}

/// Incarnation `epoch` of Collection `coll`, its writes resolved: each Shard's Replicas, once
/// settled, hold one applied log id and one membership; alike under every key any of them
/// holds; under a key a client wrote to the Shard, what the writes committed last, and under any
/// other key nothing; and each write's Op id record at the Shard and Seq it committed at, with
/// one commit time, which the write takes as its own. Compared before each drop, and at the end
/// for the incarnations left.
fn compare_incarnation(sim: &Arc<Sim>, coll: usize, epoch: u32, collection: &Collection) {
    let history = lock(&sim.history).writes.clone();
    let incarnation: Vec<(usize, &Write)> = (history.iter().enumerate())
        .filter(|(_, w)| w.coll == coll && w.epoch == epoch)
        .collect();
    for at in 0..SHARDS {
        let identity = collection.identity(at);
        let label = sim.label(coll, epoch, at);
        let replicas = || -> Vec<(usize, u32, Arc<thoth_replication::group::Replica>)> {
            (0..NODES)
                .filter_map(|n| {
                    let (c, start) = sim.slots[n].coordinator()?;
                    let running = c.groups().running_replicas();
                    let (_, r) = running.into_iter().find(|(i, _)| *i == identity)?;
                    Some((n, start, r))
                })
                .collect()
        };
        let state = |r: &thoth_replication::group::Replica| {
            let m = r.raft().metrics().borrow_watched().clone();
            (m.last_applied, format!("{:?}", m.membership_config))
        };
        let began = Instant::now();
        // Mid-run, a step may take a Node down while its Replica is compared: compared again.
        'compare: loop {
            let settled = loop {
                let rs = replicas();
                let states: Vec<_> = rs.iter().map(|(_, _, r)| state(r)).collect();
                // A Replica opened without a Shard holds one once it installs or applies.
                let held = rs.iter().all(|(_, _, r)| r.shard().is_some());
                if rs.len() == 3 && held && states.iter().all(|s| *s == states[0]) {
                    break Some(rs);
                }
                if sim.aborted() {
                    break None;
                }
                if began.elapsed() > SETTLE_WITHIN {
                    let seen: Vec<String> = (rs.iter().zip(&states))
                        .map(|((n, _, _), (applied, _))| format!("n{n} applied {applied:?}"))
                        .collect();
                    sim.violation(format!(
                        "{label}'s Replicas do not settle within {SETTLE_WITHIN:?}: {}",
                        seen.join(", ")
                    ));
                    break None;
                }
                std::thread::sleep(ms(50));
            };
            let Some(replicas) = settled else {
                break;
            };
            let shards: Vec<(usize, Arc<thoth_engine::log::Shard>)> = (replicas.iter())
                .map(|(n, _, r)| (*n, r.shard().expect("a settled Replica holds its Shard")))
                .collect();
            let (mut found, mut times_at) = (Vec::new(), Vec::new());
            // Every key any Replica's log names, and every key a client sent to the incarnation.
            let mut keys: BTreeSet<Vec<u8>> = (incarnation.iter())
                .map(|(_, w)| w.key.as_bytes().to_vec())
                .collect();
            for (n, shard) in &shards {
                let named = shard.replay(0, |r| match &r.body {
                    thoth_format::RecordBody::Put(put) => {
                        keys.insert(put.pk.clone());
                    }
                    thoth_format::RecordBody::DeleteById { pk } => {
                        keys.insert(pk.clone());
                    }
                    _ => {}
                });
                if let Err(e) = named {
                    found.push(format!("{label} on n{n}: its log does not replay: {e}"));
                }
            }
            let writes: Vec<(usize, &Write)> = (incarnation.iter().copied())
                .filter(|(_, w)| collection.shard_of(w.key.as_bytes()) == at)
                .collect();
            for key in &keys {
                let text = String::from_utf8_lossy(key);
                let last = (writes.iter())
                    .filter(|(_, w)| w.key.as_bytes() == key.as_slice())
                    .filter_map(|(_, w)| Some((w.committed?, w)))
                    .max_by_key(|((_, seq), _)| *seq);
                let expected = last.and_then(|((_, seq), w)| w.fields.as_ref().map(|_| seq));
                let mut held = Vec::new();
                for (n, shard) in &shards {
                    match shard.get(key) {
                        Ok(revision) => held.push((
                            *n,
                            revision.as_ref().map(|r| r.doc_key.put_seq),
                            revision.map(|r| r.payload),
                        )),
                        Err(e) => found.push(format!("{label} on n{n}: a get of {text}: {e}")),
                    }
                }
                let seqs = || -> String {
                    let seqs: Vec<String> = (held.iter())
                        .map(|(n, s, _)| format!("n{n} {s:?}"))
                        .collect();
                    seqs.join(", ")
                };
                if (held.iter()).any(|(_, s, p)| (s, p) != (&held[0].1, &held[0].2)) {
                    found.push(format!("{label}'s Replicas read {text} unlike: {}", seqs()));
                }
                if held.iter().any(|(_, s, _)| *s != expected) {
                    let wrote = writes
                        .iter()
                        .any(|(_, w)| w.key.as_bytes() == key.as_slice());
                    found.push(match wrote {
                    true => format!(
                        "{label}'s Replicas hold {text} at {}, the writes committed {expected:?} last",
                        seqs()
                    ),
                    false => format!(
                        "{label}'s Replicas hold {text}, which no client wrote to this Shard, at {}",
                        seqs()
                    ),
                });
                }
            }
            let shard_id = collection.shards[at].shard_id;
            for (k, w) in &writes {
                let mut times = BTreeSet::new();
                for (n, shard) in &shards {
                    let record = shard.op_id_record(w.op_id.as_bytes());
                    let held = record.map(|r| r.map(|(ack, t)| ((shard_id, ack.first_seq + 1), t)));
                    match held {
                        Ok(held) if held.map(|(at, _)| at) == w.committed => {
                            times.extend(held.map(|(_, t)| t));
                        }
                        held => found.push(format!(
                            "{label}'s Replica on n{n} holds Op id {} at {held:?}: {}",
                            w.op_id,
                            w.describe()
                        )),
                    }
                }
                match times.len() {
                    0 => {}
                    1 => {
                        let t = times.into_iter().next().unwrap().saturating_sub(sim.wall);
                        times_at.push((*k, ms(t)));
                    }
                    _ => found.push(format!(
                        "{label}'s Replicas hold Op id {} with commit times {times:?}: {}",
                        w.op_id,
                        w.describe()
                    )),
                }
            }
            let moved: Vec<String> = (replicas.iter())
                .filter(|(n, start, _)| sim.slots[*n].coordinator().map(|(_, s)| s) != Some(*start))
                .map(|(n, _, _)| format!("n{n}"))
                .collect();
            if !moved.is_empty() {
                let moved = moved.join(", ");
                sim.line(format!(
                    "{label}: {moved} went down while compared: compared again"
                ));
                continue 'compare;
            }
            for found in found {
                sim.violation(found);
            }
            for (k, t) in times_at {
                lock(&sim.history).writes[k].committed_at = Some(t);
            }
            break;
        }
    }
}

/// Every get read what the writes allow (the module's documentation).
fn check_gets(sim: &Arc<Sim>) {
    let history = lock(&sim.history);
    for violation in judge_gets(&history) {
        sim.violation(violation);
    }
}

/// What `history`'s gets read that its writes do not allow. A write counts as committed before
/// a get was answered by its commit time, as its Op id record holds it: a write that committed
/// only when its incarnation's writes were resolved, sent again under its Op id, explains no
/// get. Without its record (its Replicas never settled, a violation already), by when it was
/// sent.
fn judge_gets(history: &History) -> Vec<String> {
    let mut violations = Vec::new();
    let committed_by = |w: &Write, g: &Get| match w.committed_at {
        Some(at) => at <= g.answered_wall,
        None => w.sent() <= g.answered,
    };
    // Each incarnation's key: its committed writes by Seq.
    type Key = (usize, u32, String);
    let mut committed: HashMap<Key, BTreeMap<u64, &Write>> = HashMap::new();
    let mut at_seq: HashMap<(usize, u32, u32, u64), &Write> = HashMap::new();
    for w in &history.writes {
        let Some((shard, seq)) = w.committed else {
            continue;
        };
        if let Some(other) = at_seq.insert((w.coll, w.epoch, shard, seq), w) {
            violations.push(format!(
                "two writes committed at Shard {shard} Seq {seq}: {} and {}",
                other.describe(),
                w.describe()
            ));
        }
        let key = (w.coll, w.epoch, w.key.clone());
        committed.entry(key).or_default().insert(seq, w);
    }
    let mut last_read: HashMap<(usize, Key), u64> = HashMap::new();
    for g in &history.gets {
        if matches!(g.read, Read::Failed(_)) {
            continue;
        }
        let key = (g.coll, g.epoch, g.key.clone());
        let writes = committed.get(&key);
        let all = || writes.into_iter().flat_map(|w| w.values());
        // Every write acknowledged before the get was sent.
        let acked = (all())
            .filter(|w| w.acked().is_some_and(|(_, _, at)| at < g.sent))
            .filter_map(|w| w.committed.map(|(_, seq)| seq))
            .max()
            .unwrap_or(0);
        let before = last_read
            .get(&(g.client, key.clone()))
            .copied()
            .unwrap_or(0);
        let floor = acked.max(before);
        let read = match &g.read {
            Read::Doc { seq, fields, .. } => {
                match writes.and_then(|w| w.get(seq)) {
                    None => Err(format!("no write committed at Seq {seq}")),
                    Some(w) if w.fields.as_ref() != Some(fields) => {
                        Err(format!("other fields than {} put", w.describe()))
                    }
                    Some(w) if !committed_by(w, g) => {
                        Err(format!("{}, committed after it was answered", w.describe()))
                    }
                    Some(_) if *seq < floor => Err(format!(
                        "Seq {seq}, behind Seq {floor} (acknowledged before it was sent: {acked}; read before by its client: {before})"
                    )),
                    Some(_) => Ok(*seq),
                }
            }
            // Read as of the earliest Seq at or past `floor` where the key holds nothing: `floor`
            // itself if nothing was written by it or a delete was written there, else the first
            // delete past it committed before the get was answered. The earliest, so that the
            // client's next read is held to no more than this one showed.
            Read::Absent => {
                let at_floor = writes.and_then(|w| w.get(&floor));
                let delete = (all())
                    .filter(|w| w.fields.is_none() && committed_by(w, g))
                    .filter_map(|w| w.committed.map(|(_, seq)| seq))
                    .find(|seq| *seq > floor);
                match (at_floor, delete) {
                    (None, _) if floor == 0 => Ok(0),
                    (Some(w), _) if w.fields.is_none() => Ok(floor),
                    (_, Some(seq)) => Ok(seq),
                    _ => Err(format!(
                        "nothing, with no delete committed at or past Seq {floor} (acknowledged before it was sent: {acked}; read before by its client: {before})"
                    )),
                }
            }
            Read::Failed(_) => unreachable!(),
        };
        match read {
            Ok(seq) => {
                last_read.insert((g.client, key), seq);
            }
            Err(why) => violations.push(format!(
                "a get of {}.{} {} read {why}: {}",
                NAMES[g.coll],
                g.epoch,
                g.key,
                g.describe()
            )),
        }
    }
    violations
}

/// The run's report: its summary, and for a failure its violations, step log and the history
/// of each key a violation names.
fn report(sim: &Arc<Sim>, compacted: u64) -> Report {
    let violations = lock(&sim.violations).clone();
    let history = lock(&sim.history);
    let losses = lock(&sim.losses);
    let (writes, gets) = (history.writes.len(), history.gets.len());
    let acked = history
        .writes
        .iter()
        .filter(|w| w.acked().is_some())
        .count();
    let read = (history.gets.iter())
        .filter(|g| !matches!(g.read, Read::Failed(_)))
        .count();
    let cut_off = &sim.cut_off_gets;
    let (cut_off, cut_off_read) = (
        cut_off.0.load(Ordering::SeqCst),
        cut_off.1.load(Ordering::SeqCst),
    );
    let installs = sim.installs.load(Ordering::SeqCst);
    let mut text = format!(
        "seed {}: {writes} writes ({acked} acknowledged), {gets} gets ({read} answered; {cut_off} through a Node cut off, {cut_off_read} answered while it was), {} Primary Replicas lost, {installs} Shard snapshots installed, {compacted} compaction runs, {} violations\n",
        sim.seed,
        losses.len(),
        violations.len()
    );
    for loss in losses.iter() {
        let alone = if loss.alone {
            "alone"
        } else {
            "with other steps"
        };
        text += &format!(
            "  {} lost at {:.3}s ({}, {alone}): writes again after {:?}, gets after {:?}\n",
            loss.shard,
            loss.at.as_secs_f64(),
            loss.cause,
            loss.wrote,
            loss.read
        );
    }
    let fired = lock(&sim.fired).clone();
    text += &format!(
        "  steps that did what they name, of those begun: {}\n",
        fired_text(&fired)
    );
    let failed = !violations.is_empty();
    let mut log = String::from("step log:\n");
    for line in lock(&sim.lines).iter() {
        log += &format!("  {line}\n");
    }
    log +=
        "what the Nodes logged while it ran (with other seeds' lines when seeds run alongside):\n";
    let end = Instant::now();
    for (at, line) in lock(&LOGGED).iter() {
        if *at >= sim.start && *at <= end {
            let at = at.duration_since(sim.start).as_secs_f64();
            log += &format!("  {at:>8.3}s {line}\n");
        }
    }
    log += "every operation, in the order they were sent:\n";
    let mut ops: Vec<(Duration, String)> = Vec::new();
    ops.extend(history.writes.iter().map(|w| (w.sent(), w.describe())));
    ops.extend(history.gets.iter().map(|g| (g.sent, g.describe())));
    ops.sort_by_key(|(at, _)| *at);
    for (_, op) in ops {
        log += &format!("  {op}\n");
    }
    if failed {
        text += &format!(
            "replay the plan: THOTH_CLUSTER_SIM_SEED={} cargo test -p thoth-server --test cluster_simulation -- --nocapture\n",
            sim.seed
        );
        text += "violations:\n";
        for v in &violations {
            text += &format!("  {v}\n");
        }
        text += "step log:\n";
        for line in lock(&sim.lines).iter() {
            text += &format!("  {line}\n");
        }
        // Each key a violation names: every operation on it, in the order they were sent.
        for (coll, name) in NAMES.iter().enumerate() {
            for key in (0..KEYS)
                .map(|k| format!("k{k}"))
                .chain((0..20).map(|k| format!("p{k}")))
                .chain((0..40).map(|k| format!("b{k}")))
            {
                let named = format!("{name}.");
                if !violations
                    .iter()
                    .any(|v| v.contains(&named) && v.contains(&format!(" {key} ")))
                {
                    continue;
                }
                text += &format!("history of {name} {key}:\n");
                let mut ops: Vec<(Duration, String)> = Vec::new();
                for w in history
                    .writes
                    .iter()
                    .filter(|w| w.coll == coll && w.key == key)
                {
                    ops.push((w.sent(), w.describe()));
                }
                for g in history
                    .gets
                    .iter()
                    .filter(|g| g.coll == coll && g.key == key)
                {
                    ops.push((g.sent, g.describe()));
                }
                ops.sort_by_key(|(at, _)| *at);
                for (_, op) in ops {
                    text += &format!("  {op}\n");
                }
            }
        }
    }
    let losses = losses
        .iter()
        .map(|l| (l.cause, l.alone, l.wrote, l.read))
        .collect();
    Report {
        text,
        log,
        failed,
        losses,
        fired,
        cut_off: (cut_off, cut_off_read),
        installs,
    }
}

/// `kind did/began, ...`.
fn fired_text(fired: &BTreeMap<&'static str, (u64, u64)>) -> String {
    let counts: Vec<String> = (fired.iter())
        .map(|(kind, (began, did))| format!("{kind} {did}/{began}"))
        .collect();
    counts.join(", ")
}

/// Each line the Nodes logged, with when: at WARN and above, the Shard snapshots sent and
/// installed and the Replicas started at INFO, or as `THOTH_CLUSTER_SIM_LOG` sets (the Server's
/// `THOTH_LOG` directives).
static LOGGED: Mutex<Vec<(Instant, String)>> = Mutex::new(Vec::new());

/// Writes each line logged into [`LOGGED`].
struct Logged;

impl std::io::Write for Logged {
    fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
        let line = String::from_utf8_lossy(buf).trim_end().to_owned();
        lock(&LOGGED).push((Instant::now(), line));
        Ok(buf.len())
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

/// Logs what the Nodes log into [`LOGGED`].
fn log_to_memory() {
    use tracing_subscriber::layer::SubscriberExt;
    use tracing_subscriber::util::SubscriberInitExt;
    let directives =
        std::env::var("THOTH_CLUSTER_SIM_LOG").unwrap_or_else(|_| {
        "warn,openraft=error,thoth_replication::snapshot=info,thoth_replication::group=info,thoth_server::groups=info".into()
    });
    let filter = thoth_server::log_filter(Some(&directives)).unwrap();
    let lines = (tracing_subscriber::fmt::layer())
        .with_ansi(false)
        .with_writer(|| Logged);
    let _ = tracing_subscriber::registry()
        .with(lines)
        .with(filter)
        .try_init();
}

fn env(name: &str) -> Option<u64> {
    std::env::var(name).ok().map(|v| v.parse().unwrap())
}

/// Min, median and max of `times`, or "none".
fn spread(mut times: Vec<Duration>) -> String {
    times.sort();
    match times.len() {
        0 => "none".into(),
        n => format!(
            "min {:?}, median {:?}, max {:?} ({n})",
            times[0],
            times[n / 2],
            times[n - 1]
        ),
    }
}

/// The checker's own test: a put acknowledged at Seq 5, then a delete with no answer, then a get
/// answered 404. The delete explains the 404 if it committed before the get was answered, not
/// if it committed only when its incarnation's writes were resolved, sent again under its Op id.
#[test]
fn a_404_is_explained_only_by_a_delete_committed_before_it_was_answered() {
    let s = Duration::from_secs;
    let write = |op_id: &str, fields: Option<Value>, outcome, seq, committed_at| Write {
        client: 0,
        coll: 0,
        epoch: 0,
        key: "k0".into(),
        op_id: op_id.into(),
        fields,
        attempts: vec![Attempt {
            node: 0,
            sent: s(seq),
            answered: s(seq) + ms(100),
            outcome,
        }],
        committed: Some((1, seq)),
        committed_at: Some(committed_at),
    };
    let put = write(
        "put",
        Some(json!({ "title": "t" })),
        Outcome::Acked { shard: 1, seq: 5 },
        5,
        s(5),
    );
    let get = Get {
        client: 1,
        coll: 0,
        epoch: 0,
        shard: 0,
        key: "k0".into(),
        node: 0,
        sent: s(30),
        answered: s(30) + ms(50),
        answered_wall: s(30) + ms(50),
        read: Read::Absent,
    };
    let judged = |delete_committed_at| {
        let unanswered = Outcome::Unknown("unanswered".into());
        let delete = write("delete", None, unanswered, 20, delete_committed_at);
        judge_gets(&History {
            writes: vec![put.clone(), delete],
            gets: vec![get.clone()],
        })
    };
    assert!(judged(s(21)).is_empty(), "{:?}", judged(s(21)));
    let late = judged(s(60));
    assert!(
        late.len() == 1 && late[0].contains("nothing, with no delete"),
        "{late:?}"
    );
}

/// The cluster simulation over `THOTH_CLUSTER_SIM_SEEDS` seeds (1 by default, the short run of
/// the Server suite) from `THOTH_CLUSTER_SIM_FIRST_SEED` (1), or the one seed
/// `THOTH_CLUSTER_SIM_SEED`, each of `THOTH_CLUSTER_SIM_STEPS` steps (40), on
/// `THOTH_CLUSTER_SIM_THREADS` threads (1): the long run is
/// `THOTH_CLUSTER_SIM_SEEDS=100 THOTH_CLUSTER_SIM_THREADS=4 cargo test -p thoth-server --test cluster_simulation -- --nocapture`.
#[test]
fn four_nodes_under_seeded_faults_lose_no_acknowledged_write_and_read_nothing_stale() {
    let seeds: Vec<u64> = match env("THOTH_CLUSTER_SIM_SEED") {
        Some(seed) => vec![seed],
        None => {
            let first = env("THOTH_CLUSTER_SIM_FIRST_SEED").unwrap_or(1);
            (first..first + env("THOTH_CLUSTER_SIM_SEEDS").unwrap_or(1)).collect()
        }
    };
    let steps = env("THOTH_CLUSTER_SIM_STEPS").unwrap_or(40) as usize;
    let threads = env("THOTH_CLUSTER_SIM_THREADS").unwrap_or(1).max(1) as usize;
    log_to_memory();
    let out = Path::new(env!("CARGO_TARGET_TMPDIR")).join("cluster-simulation");
    std::fs::create_dir_all(&out).unwrap();
    let began = Instant::now();
    let queue = Arc::new(Mutex::new(seeds.clone()));
    let results = Arc::new(Mutex::new(Vec::new()));
    let runners: Vec<JoinHandle<()>> = (0..threads)
        .map(|_| {
            let (queue, results, out) = (Arc::clone(&queue), Arc::clone(&results), out.clone());
            std::thread::spawn(move || loop {
                let Some(seed) = lock(&queue).pop() else {
                    return;
                };
                let sim: Arc<Mutex<Option<Arc<Sim>>>> = Arc::default();
                let run = {
                    let sim = Arc::clone(&sim);
                    std::thread::spawn(move || {
                        let run = std::panic::AssertUnwindSafe(|| run_seed(seed, steps, &sim));
                        std::panic::catch_unwind(run)
                    })
                };
                let ended = |within: Duration| {
                    let began = Instant::now();
                    while !run.is_finished() && began.elapsed() < within {
                        std::thread::sleep(ms(100));
                    }
                    run.is_finished()
                };
                // Past its bound, a run is aborted: its steps, clients and probes end, and its
                // Nodes with them, so as not to slow the seeds after it.
                let mut aborted = None;
                if !ended(SEED_WITHIN) {
                    aborted = Some(Instant::now());
                    if let Some(sim) = lock(&sim).as_ref() {
                        sim.fatal(format!("the run did not end within {SEED_WITHIN:?}"));
                    }
                }
                let run = match (aborted.is_some() && !ended(ABORTED_WITHIN), run) {
                    (false, run) => Some(run.join().expect("the run catches its panics")),
                    (true, _) => None,
                };
                let ended_after = aborted.filter(|_| run.is_some()).map(|at| at.elapsed());
                let mut report = match run {
                    Some(Ok(report)) => report,
                    Some(Err(panic)) => Report {
                        text: format!(
                            "seed {seed}: the run panicked: {}\nreplay the plan: THOTH_CLUSTER_SIM_SEED={seed} cargo test -p thoth-server --test cluster_simulation -- --nocapture\n",
                            panicked(panic)
                        ),
                        log: String::new(),
                        failed: true,
                        losses: Vec::new(),
                        fired: BTreeMap::new(),
                        cut_off: (0, 0),
                        installs: 0,
                    },
                    None => Report {
                        text: format!("seed {seed}: the run did not end within {SEED_WITHIN:?}, nor {ABORTED_WITHIN:?} after it was aborted\nreplay the plan: THOTH_CLUSTER_SIM_SEED={seed} cargo test -p thoth-server --test cluster_simulation -- --nocapture\n"),
                        log: String::new(),
                        failed: true,
                        losses: Vec::new(),
                        fired: BTreeMap::new(),
                        cut_off: (0, 0),
                        installs: 0,
                    },
                };
                if let Some(after) = ended_after {
                    report.text += &format!("its run ended {after:?} after it was aborted\n");
                }
                let file = format!("{}\n{}", report.text, report.log);
                std::fs::write(out.join(format!("seed-{seed}.log")), file).unwrap();
                eprintln!("{}", report.text.lines().next().unwrap_or_default());
                lock(&results).push((seed, report));
            })
        })
        .collect();
    for runner in runners {
        runner.join().unwrap();
    }
    let results = std::mem::take(&mut *lock(&results));
    let failed: Vec<&(u64, Report)> = results.iter().filter(|(_, r)| r.failed).collect();
    let mut summary = format!(
        "{} seeds in {:?}: {} failed {:?}; logs in {}\n",
        results.len(),
        began.elapsed(),
        failed.len(),
        failed.iter().map(|(s, _)| s).collect::<Vec<_>>(),
        out.display()
    );
    type Times = (Vec<Duration>, Vec<Duration>, usize);
    let mut by_cause: BTreeMap<(&str, bool), Times> = BTreeMap::new();
    let mut fired: BTreeMap<&'static str, (u64, u64)> = BTreeMap::new();
    let (mut cut_off, mut cut_off_read, mut installs) = (0, 0, 0);
    for (_, report) in &results {
        installs += report.installs;
        cut_off += report.cut_off.0;
        cut_off_read += report.cut_off.1;
        for (kind, (began, did)) in &report.fired {
            let (b, d) = fired.entry(kind).or_default();
            (*b, *d) = (*b + began, *d + did);
        }
        for (cause, alone, wrote, read) in &report.losses {
            let (w, r, lost) = by_cause.entry((cause, *alone)).or_default();
            w.extend(wrote);
            r.extend(read);
            *lost += 1;
        }
    }
    summary += &format!(
        "  steps that did what they name, of those begun: {}\n  {installs} Shard snapshots installed in all, by any step\n",
        fired_text(&fired)
    );
    // A Node cut off answers no get by design: its own Replica's Read barrier needs the others'
    // answers (RT3), and a get it routes to another Node's Primary Replica does not reach it.
    // Any it answers is checked as any other.
    summary += &match cut_off_read {
        0 => format!("  {cut_off} gets through a Node cut off, none answered while it was, as designed: its Read barrier, or its call to the Primary Replica, needs the other Nodes\n"),
        read => format!("  {cut_off} gets through a Node cut off, {read} answered while it was, each checked as any other\n"),
    };
    for ((cause, alone), (wrote, read, lost)) in by_cause {
        let alone = if alone { "alone" } else { "with other steps" };
        summary += &format!(
            "  {lost} Primary Replicas lost ({cause}, {alone}): writes again after {}; gets after {}\n",
            spread(wrote),
            spread(read)
        );
    }
    eprintln!("{summary}");
    if let Some((_, report)) = failed.first() {
        panic!("{}\n{summary}", report.text);
    }
}

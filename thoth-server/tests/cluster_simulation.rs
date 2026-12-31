//! The cluster simulation (thoth-ng-5eyq.13), the judge of the replication prototype: four Nodes
//! in one process on one network (or five, each a Catalog voter), each over its own
//! data directory through a `FaultFs`, hold two Collections of two Shards of three Data Replicas
//! and a Search-only Replica each, with Canonical compaction on. Clients write, delete, get and
//! search (text, filter, vector and hybrid, some allowing partial or stale results) through
//! random Nodes; a write with no answer is sent once more through another Node under its Op id.
//! Meanwhile steps drawn from a seed cut the network both ways and one way, cut off a Node, a
//! Shard's Primary Replica (alone, or with its Search-only Replica while the step writes through
//! the others and searches through the two) or the Catalog's voters from each other, lose and
//! delay messages, crash a Node, cut its power or stop it as planned and start it again 1 to
//! 10 s later, stall the Engine writer of a Shard's Primary Replica or of its Search-only Replica,
//! hold a Replica's indexing or its Visibility, hold the answers to the probes its Primary Replica
//! serves, drop a Collection and create it again, drain a Node, each Data Replica on it replaced
//! by another Node's and each Search-only Replica on it moved to a free Node or taken out, then
//! placed anew once a Node is free, move a Shard's Data Replica or Search-only Replica to another
//! Node (a Data Replica to the Search-only Replica's, promoted in place, then a Search-only
//! Replica placed anew), each while Nodes go down and the network is cut, and keep a Data Replica
//! or the Search-only Replica away while its group
//! commits past the retained Replication WAL (16 entries here), so it catches up through a Shard
//! snapshot over the Node transport, its install maybe cut short by a power cut at one of its
//! steps. Each loss of a Primary Replica starts a probe: a write and a get of a key of its Shard
//! through the other Nodes, timed from the loss and each answered within 120 s of it, and for a
//! Primary Replica cut off, a get through it once the write is acknowledged (a Node cut off
//! answers no get, by design). Each check is a violation the run reports, not a panic in a
//! thread, and the run fails with the seed, a replay line and its step log.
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
//! **The network.** Half the seeds run on the in-memory network, where a message lost or cut off
//! fails its call at once, and half over the real network code, `transport::http2`, its client and
//! its listener's routes, on connections carried in process as TCP carries them ([`wire`],
//! thoth-ng-5eyq.107): there what is lost or cut off is sent again, so it arrives late, seconds
//! after its caller gave up; a cut lets no connection be made; a process that ends closes its
//! connections, and one whose power is cut says nothing. The seed says which ([`over_http2`]), or
//! `THOTH_CLUSTER_SIM_NETWORK`, `http2` or `memory`, for all. Over HTTP/2 a Node from which nothing
//! comes back is marked gone by each that calls it: each mark must have a silence behind it, as the
//! wire carried it, and none may be left soon after the faults are healed ([`check_marks`]); a
//! sweep must make some and see them cleared.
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
//!
//! **What a search may answer.** The Nodes hold searches to a Freshness bound of 3 s ([`BOUND`]).
//! As it is answered, a search's policy is checked (`failover` only with `allow_stale`, `partial`
//! and `coverage` only with `allow_partial`, every Shard without it; each Shard by one of its
//! Replicas, unflagged within the bound, flagged past it less the margin, its `failover` entry
//! as its `freshness` entry). Once its incarnation's writes are resolved, each Shard it answered
//! is read through the view its `freshness` reports ([`judge_searches`]): each hit a put
//! committed at its Seq, with its fields, answering the clauses, indexed and not hidden by the
//! view's Visibility generation; every revision the view shows a hit, unless the answer is cut
//! short, or, answered by another Node's Replica, which fetches by DocKey through a new view,
//! the revision was written again before the answer; and unflagged, the view covering every
//! write acknowledged more than the bound before the search was sent. A search through the two
//! Nodes of a Primary Replica cut off with its Search-only Replica, sent past the bound and
//! answered before the cut ends, answers that Shard refused, left out or flagged. Before each
//! drop and at the end, every Replica's view shows the revisions the writes left live, no
//! other, and its own text and vector indexes find them as their puts' fields say
//! ([`read_alike`]).
//!
//! **What a Delete job does** (thoth-ng-5eyq.26.12). A third Collection, [`JOBS`], replicated
//! like the others but never dropped, takes a Delete job a round from its own client
//! ([`Sim::jobs`]), its chunks two DocKeys each so the faults land in the middle of a job: each
//! job must complete within [`JOB_WITHIN`] of its submit counting each of its matches once, a
//! submit sent again must name the same job, and a get must read the document put again after
//! the job's cut and no other match. At the end, every Replica of its Shards holds each job seen
//! completed, completed and counted alike, and the documents it left, no other ([`check_jobs`]).
//!
//! **A majority lost for good** (thoth-ng-5eyq.26.10) is a simulation of its own beside this one,
//! with its own Nodes, seeds and judges ([`majority_loss`]): a recovery drops writes by design and
//! takes their Seqs again, which every judge here calls a violation.
mod common;
#[path = "cluster_simulation/majority_loss.rs"]
mod majority_loss;
#[path = "cluster_simulation/wire.rs"]
mod wire;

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
use thoth_engine::log::{Shard, ShardIdentity};
use thoth_engine::vector::kmeans::Rng;
use thoth_replication::group::Replica;
use thoth_server::catalog::Collection;
use thoth_server::config::Config;
use thoth_server::coordinator::{ApiError, Coordinator, Stop};
use thoth_server::transport::{Faults, InMemoryNetwork};
use uuid::Uuid;
use wire::{Process, Wire};

/// The Nodes of a run, and of the run with five Catalog voters ([`FIVE_VOTERS`]).
const NODES: usize = 4;
const FIVE_VOTERS: usize = 5;
/// The Collections the clients write to, each of [`SHARDS`] Shards of three Data Replicas and a
/// Search-only Replica.
const NAMES: [&str; 2] = ["alpha", "beta"];
const SHARDS: usize = 2;
const SHARD_COUNT: usize = NAMES.len() * SHARDS;
/// Each Collection's keys `k0` to `k7`: few, so writes to one key race.
const KEYS: u64 = 8;
const CLIENTS: usize = 5;
/// The Collection of the Delete job client ([`Sim::jobs`]), of [`SHARDS`] Shards of three Data
/// Replicas and a Search-only Replica: no other client writes to it and no step names its
/// Shards, so what its jobs delete leaves the other judges alone.
const JOBS: &str = "gamma";
/// The documents each round's Delete job matches, two a chunk ([`node_config`]).
const JOB_MATCHES: u64 = 12;
/// How long a Delete job client's call may go unanswered as it asks, through one Node after
/// another, and its job stay pending from its submit, faults and all.
const JOB_WITHIN: Duration = Duration::from_secs(120);
const CLUSTER_KEY: &str = "cluster-key-for-tests";
/// Each Node's request deadline.
const DEADLINE: Duration = Duration::from_secs(10);
/// A request unanswered this long after it was sent, its deadline and a loaded machine's margin
/// past, is a violation.
const ANSWER_WITHIN: Duration = Duration::from_secs(20);
/// A planned stop's close: the product cuts it at 20 s from its start, hand-overs included, for
/// replicated Shards, the only ones here (`coordinator::CLOSE_WITHIN`, thoth-ng-5eyq.68), and a
/// loaded machine's margin past it, the 10 s it had past the product's 10 s before: past its
/// bound a close only joins threads and finds no Shard of one copy or pin publish here, so a
/// close that returns later waited for a thread descheduled that long. A stop past it held
/// something past that bound (thoth-ng-5eyq.57): [`held_open`] says which Replica, running or
/// stopped, and its Shard's holders. What the close left still closing, the restart waits out
/// (`Locked`, [`STOP_WITHIN`]).
const CLOSE_WITHIN: Duration = Duration::from_secs(30);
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
/// The searches a run sends under a policy before [`min_searches_answered`] judges them.
const MIN_POLICY_SEARCHES: usize = 10;

/// The least part of a run's searches answered under `policy`, of those sent (refused and
/// failed among them): by default 15%, with `allow_partial` alone 15% (refused only as by
/// default, or once every Shard is left out), with `allow_stale` 80%, as a Shard none of whose
/// Replicas may answer fresh is answered flagged. The 100-seed run's least was 26%, 45%, 95% and
/// 100% (with both), of seeds sending 10 or more.
fn min_searches_answered(policy: &str) -> f64 {
    match policy {
        "default" | "allow_partial" => 0.15,
        _ => 0.8,
    }
}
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
/// A drain's Data Replicas replaced and Search-only Replicas taken out, each reported to the
/// Catalog, within this long, or it is a violation ([`Step::Drain`]); the plan keeps each
/// Collection standing, no Replica kept away and no other drain for [`DRAIN_HOLD`] (the step
/// holds the recreates all the same), while Nodes go down and the network is cut meanwhile.
/// Long enough for elections, Shard snapshot installs and up to two Nodes down within one drain
/// on a loaded machine (seed 6 took 117 s): the run checks that a drain ends, not how fast.
const DRAIN_WITHIN: Duration = Duration::from_secs(240);
const DRAIN_HOLD: Duration = Duration::from_secs(30);
/// A Move of a replicated Shard's Replica ended, and the Shard back at the Search-only Replicas
/// its Collection asks, each in its group's committed Membership, within this long, or it is a
/// violation ([`Step::Move`]); the plan holds it as it holds a drain, for [`DRAIN_HOLD`].
const MOVE_WITHIN: Duration = Duration::from_secs(240);
/// A Replica whose state a step lost is rebuilt, and its Shard back at its full committed
/// Membership, within [`MOVE_WITHIN`] of its Node's restart, or it is a violation
/// ([`Step::LoseState`]); the plan keeps other Nodes up, and the Collection standing, for this
/// long after the step begins: the Node's restart and the rebuild's first Membership change.
const LOSE_HOLD: Duration = Duration::from_secs(30);
/// The steps counted: of the Moves of a Data Replica, those to the Search-only Replica's Node,
/// which promote it in place.
const IN_PLACE: &str = "Move of a Data Replica in place";
/// The steps counted: of the Shards a drain or a Move left short of a Search-only Replica, those
/// placed one anew and back in their group's committed Membership.
const PLACED_ANEW: &str = "Search-only Replica placed anew";
/// A Replica put behind the purge that has not caught up this long after it was brought back,
/// other steps under way all along, is logged, not a violation (one that never catches up fails
/// the end's comparison).
const INSTALL_UNDECIDED: Duration = Duration::from_secs(300);
/// The steps counted: of the Replicas a step put behind the purge, those that installed a Shard
/// snapshot.
const INSTALLED: &str = "Shard snapshot installed, of Replicas behind the purge";
/// The steps counted: of the installs a step armed a power cut in, those it cut.
const INTERRUPTED: &str = "Shard snapshot install interrupted, of those armed";
/// The steps counted: those to take a Node down that found the one Node down held past
/// [`OPEN_WITHIN`], and took none down.
const DOWN_HELD: &str = "Node not taken down, the one Node down held";
/// The seeds of a sweep from which [`run_seeds`] fails one whose steps never installed a Shard
/// snapshot, never interrupted an install, or never had a search judged through a Primary
/// Replica cut off with its Search-only Replica.
const SWEEP_SEEDS: usize = 20;
/// The steps of an install a power cut may interrupt, at the receiving Replica's Node: its import
/// into a new Replica generation, its selection record, its switch, the old generation's removal.
const INSTALL_POINTS: [&str; 9] = [
    "import.files_synced",
    "import.marked",
    "import.directory_loaded",
    "import.unmarked",
    "selection.synced",
    "selection.renamed",
    "selection.dir_synced",
    "install.published",
    "generation.keyspaces_removed",
];
/// An install armed to be interrupted is cut within this long of its Node's return, or the step
/// lets the install go on unarmed.
const INTERRUPT_WITHIN: Duration = Duration::from_secs(30);
/// The marks of Nodes gone are cleared within this long of the run's other checks, with the faults
/// healed: an attempt to reach one takes 2 s at most, or 5 s held, half a second from the last, and a
/// loaded machine's margin.
const MARKS_CLEAR_WITHIN: Duration = Duration::from_secs(10);
/// The Freshness bound of the Nodes, their probe interval and clock margin: short, so that a
/// Shard's majority cut off, a Replica stalled, its view held or its probes' answers delayed past
/// it make Confirmations expire within a step's hold (1 to 10 s); long beside what a Replica's
/// youngest Confirmation reaches before the next arrives, about a heartbeat interval (1 s), as a
/// probe rides the next heartbeat, and its indexing lag (Packs seal within 100 ms here).
const BOUND: Duration = Duration::from_secs(3);
const PROBE_INTERVAL: Duration = Duration::from_millis(200);
const CLOCK_MARGIN: Duration = Duration::from_millis(100);
/// A search's `top_k` and page: past every document a Collection's incarnation holds (its 8 keys,
/// its probes' and its steps' a few dozen), so an answer holds every hit its view shows.
const TOP_K: usize = 500;
/// The words a put's title starts with, one each, which a text search looks for.
const WORDS: [&str; 3] = ["red", "green", "blue"];
/// The vector field's dimensions; every put stores a vector.
const DIMS: usize = 4;
/// A search through a Node cut off with a Shard's Primary Replica, sent this long past the cut
/// (the bound and a margin for the cut's own time), answers that Shard unflagged from neither.
const PAIR_STALE_AFTER: Duration = Duration::from_millis(3_050);
/// The policies of the searches through a Primary Replica cut off with its Search-only Replica,
/// one thread each: `(allow_partial, allow_stale)`.
const SEARCHERS: [(bool, bool); 4] = [(false, false), (true, false), (false, true), (true, true)];
/// The first client of the steps cutting a Primary Replica off with its Search-only Replica: step
/// `i`'s is `PAIR_CLIENTS + i`.
const PAIR_CLIENTS: usize = 5_000;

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

/// What Node `c` still holds open of each Shard it hosts, for a planned stop that does not
/// close: whether the Replica still runs (its Raft's stop) or stopped with its Shard held, and
/// how many hold its Shard, its host one of them.
fn held_open(c: &Coordinator) -> String {
    let running: Vec<ShardIdentity> = (c.groups().running_replicas().into_iter())
        .map(|(i, _)| i)
        .collect();
    let mut each = Vec::new();
    for collection in &c.catalog().collections {
        for host in c.replicas(collection.id) {
            let state = ["stopped", "running"][running.contains(&host.identity) as usize];
            let held = Arc::strong_count(&host.shard);
            let shard = host.identity.shard_id;
            each.push(format!(
                "{} Shard {shard}'s Replica {state}, its Shard held {held} times",
                collection.name
            ));
        }
    }
    match each.is_empty() {
        true => "no Shard hosted".to_owned(),
        false => each.join("; "),
    }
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

/// How a step keeps a Replica from its group.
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

/// Which Replica of a Shard a step names, as it runs.
#[derive(Debug, Clone, Copy)]
enum Which {
    Primary,
    SearchOnly,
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
    /// The Nodes of Shard s's Primary Replica and of its Search-only Replica hear each other and
    /// no other, nor the others them, while the step writes to the Shard through the others and
    /// searches it through the two: the scenario of `thoth-ng-6xc9.181` (the model's `voters5`).
    CutOffWithSearchOnly(usize),
    /// The Catalog's voters do not hear each other.
    VotersApart,
    /// Every message is lost at this rate, and held up to this long.
    Lossy {
        drop_permille: u64,
        max_delay_ms: u64,
    },
    Down(Down, Target),
    /// The syncs of the Engine of a Replica of Shard s wait, its Replication WAL's not.
    Stall(usize, Which),
    /// The indexing (the syncs of its Segments, so its seals) or the Visibility (the syncs of its
    /// runs) of the `pick`th Replica of Shard `shard`, by Node, is held.
    HoldView {
        shard: usize,
        pick: usize,
        visibility: bool,
    },
    /// The answers to the probes for a Confirmation the Node of Shard s's Primary Replica serves
    /// are held this long past their arrival, its Read barrier taken.
    DelayProbes {
        shard: usize,
        delay_ms: u64,
    },
    /// The Collection is dropped and created again.
    Recreate(usize),
    /// The Node drains (thoth-ng-5eyq.26.7): each group replaces its Data Replica there by
    /// another Node's and moves its Search-only Replica there to a free Node, or takes it out
    /// where none is free, which the Catalog then places no more; then it is active again, and
    /// each Shard short of a Search-only Replica is placed one anew.
    Drain(usize),
    /// Of Shard `shard`'s Replicas, the `pick`th (0 its Primary Replica's, 1 another Data
    /// Replica, 2 its Search-only Replica) is moved (thoth-ng-5eyq.26.7), to a Node holding none
    /// of the Shard (five Nodes), else, a Data Replica, to the Search-only Replica's Node.
    Move {
        shard: usize,
        pick: usize,
    },
    /// Of Shard `shard`'s Replicas but its Primary Replica, the `pick`th (0 and 1 its Data
    /// Replicas, 2 its Search-only Replica) is kept away while its group commits past the
    /// retained Replication WAL; with `interrupt`, the power of its Node is cut at that step of
    /// the Shard snapshot install that brings it back ([`INSTALL_POINTS`]).
    Behind {
        shard: usize,
        away: Away,
        pick: usize,
        interrupt: Option<usize>,
    },
    /// Of Shard `shard`'s Replicas, the `pick`th (0 its Primary Replica's, 1 another Data
    /// Replica, 2 its Search-only Replica) loses `what` of its state while its Node is down,
    /// crashed (0 its Replication WAL, 1 its Shard directory, 2 that and its selection record),
    /// its keyspaces kept; started again, its Node rebuilds it (thoth-ng-5eyq.26.8).
    LoseState {
        shard: usize,
        pick: usize,
        what: usize,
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
            Step::CutOffWithSearchOnly(_) => "Primary Replica cut off with the Search-only Replica",
            Step::VotersApart => "voters apart",
            Step::Lossy { .. } => "messages lost and delayed",
            Step::Down(Down::Crash, _) => "crash",
            Step::Down(Down::PowerCut, _) => "power cut",
            Step::Down(Down::Planned, _) => "planned stop",
            Step::Stall(_, Which::Primary) => "Engine stall",
            Step::Stall(_, Which::SearchOnly) => "Search-only Replica's Engine stall",
            Step::HoldView {
                visibility: false, ..
            } => "indexing held",
            Step::HoldView {
                visibility: true, ..
            } => "Visibility held",
            Step::DelayProbes { .. } => "probes' answers delayed",
            Step::Recreate(_) => "drop and create again",
            Step::Drain(_) => "drain",
            Step::Move { pick: 2, .. } => "Move of the Search-only Replica",
            Step::Move { .. } => "Move of a Data Replica",
            Step::Behind { pick: 2, .. } => "Search-only Replica behind the purge",
            Step::Behind { .. } => "Data Replica behind the purge",
            Step::LoseState { pick: 2, .. } => "Search-only Replica's state lost",
            Step::LoseState { .. } => "Data Replica's state lost",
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

/// The steps of `seed` on `nodes` Nodes: one every 200 to 800 ms, some slots left quiet. At most
/// one Node is down (or kept away for a Replica to fall behind the purge, or to lose a Replica's
/// state) at a time, at most two
/// network cuts hold at once, and one message loss, one cut of the voters, one drain or Move and
/// one recreate of each Collection at a time; a drain or a Move begins with no Node down, and
/// while it holds no recreate and no Replica kept away begins, though Nodes go down and cuts
/// hold. On four Nodes no Node is free of a Shard, so only Data Replicas move, in place.
fn plan(seed: u64, steps: usize, nodes: usize) -> Vec<Planned> {
    let mut rng = Rng::new(seed);
    let zero = Duration::ZERO;
    let (mut at, mut down_free, mut lossy_free, mut voters_free) = (zero, zero, zero, zero);
    let mut drain_free = zero;
    let mut recreate_free = [zero; NAMES.len()];
    let mut cuts: Vec<Duration> = Vec::new();
    let mut plan = Vec::new();
    while plan.len() < steps {
        at += ms(200 + rng.below(600));
        let hold = ms(1_000 + rng.below(7_000));
        let down_hold = ms(1_000 + rng.below(9_000));
        let a = rng.below(nodes as u64) as usize;
        let b = (a + 1 + rng.below(nodes as u64 - 1) as usize) % nodes;
        let shard = rng.below(SHARD_COUNT as u64) as usize;
        let target = match rng.below(10) < 6 {
            true => Target::PrimaryOf(shard),
            false => Target::Node(a),
        };
        let c = rng.below(NAMES.len() as u64) as usize;
        let (drop_permille, max_delay_ms) = (10 + rng.below(190), 5 + rng.below(195));
        cuts.retain(|end| *end > at);
        let cut_free = cuts.len() < 2;
        let kind = rng.below(128);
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
            75..80 => (Step::Stall(shard, Which::Primary), down_hold),
            80..85 => (Step::Stall(shard, Which::SearchOnly), down_hold),
            85..90 if at >= recreate_free[c] => {
                recreate_free[c] = at + Duration::from_secs(30);
                (Step::Recreate(c), zero)
            }
            // A Node kept away, as a Node down is, and its Collection left standing meanwhile.
            90..98 if at >= down_free.max(drain_free) && at >= recreate_free[shard / SHARDS] => {
                (down_free, recreate_free[shard / SHARDS]) = (at + BEHIND_HOLD, at + BEHIND_HOLD);
                let away = match rng.below(4) {
                    3 if cut_free => Away::CutOff,
                    k => Away::Down([Down::Crash, Down::PowerCut, Down::Planned][k as usize % 3]),
                };
                let pick = rng.below(3) as usize;
                let interrupt =
                    (rng.below(3) == 0).then(|| rng.below(INSTALL_POINTS.len() as u64) as usize);
                let behind = Step::Behind {
                    shard,
                    away,
                    pick,
                    interrupt,
                };
                (behind, BEHIND_HOLD)
            }
            // Held past the bound, for searches through the two to be judged.
            98..106 if cut_free => (Step::CutOffWithSearchOnly(shard), hold + ms(3_000)),
            106..112 => {
                let (pick, visibility) = (rng.below(4) as usize, rng.below(2) == 0);
                let held = Step::HoldView {
                    shard,
                    pick,
                    visibility,
                };
                (held, down_hold)
            }
            // Within the 2.5 s a probe waits for its answer, some answers past the bound less its
            // margin, all past most of it.
            112..118 => {
                let delay_ms = 500 + rng.below(2_000);
                (Step::DelayProbes { shard, delay_ms }, hold)
            }
            118..121
                if at >= down_free.max(drain_free)
                    && recreate_free.iter().all(|free| at >= *free) =>
            {
                drain_free = at + DRAIN_HOLD;
                recreate_free = [drain_free; NAMES.len()];
                (Step::Drain(a), DRAIN_HOLD)
            }
            121..124
                if at >= down_free.max(drain_free)
                    && recreate_free.iter().all(|free| at >= *free) =>
            {
                drain_free = at + DRAIN_HOLD;
                recreate_free = [drain_free; NAMES.len()];
                let pick = rng.below(2 + (nodes > NODES) as u64) as usize;
                (Step::Move { shard, pick }, DRAIN_HOLD)
            }
            // A Node down, as a Node down is, and its Collection left standing meanwhile.
            124..128 if at >= down_free.max(drain_free) && at >= recreate_free[shard / SHARDS] => {
                (down_free, recreate_free[shard / SHARDS]) = (at + LOSE_HOLD, at + LOSE_HOLD);
                let (pick, what) = (rng.below(3) as usize, rng.below(3) as usize);
                (Step::LoseState { shard, pick, what }, LOSE_HOLD)
            }
            _ => continue,
        };
        if matches!(
            step,
            Step::Partition(..)
                | Step::OneWay(..)
                | Step::CutOff(_)
                | Step::CutOffPrimary(_)
                | Step::CutOffWithSearchOnly(_)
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
    /// Over HTTP/2, its process's side of the wire.
    process: Option<Process>,
}

/// One of the Nodes, up or down.
struct Slot {
    addr: String,
    up: Mutex<Option<Up>>,
    starts: AtomicU64,
    /// Down, whether the other Nodes and it are cut off from each other: not one whose process ended
    /// over HTTP/2, whose host closes and refuses connections, but by a power cut.
    silent: AtomicBool,
    /// How long, in ms, the answers to the probes it serves are held past their arrival (0:
    /// not held), across its starts ([`delay_probes`]).
    probe_delay: Arc<AtomicU64>,
}

impl Slot {
    fn is_up(&self) -> bool {
        lock(&self.up).is_some()
    }

    /// Whether it is up with its power cut, a step's crash point reached: it is about to go
    /// down, and what it answers meanwhile says nothing.
    fn crashed(&self) -> bool {
        lock(&self.up).as_ref().is_some_and(|u| u.fault.crashed())
    }

    fn coordinator(&self) -> Option<(Arc<Coordinator>, u32)> {
        (lock(&self.up).as_ref()).map(|u| (Arc::clone(&u.coordinator), u.start))
    }

    /// Its API and the signal it goes down by.
    fn client(&self) -> Option<(Router, tokio::sync::watch::Receiver<bool>)> {
        (lock(&self.up).as_ref()).map(|u| (u.api.clone(), u.gone.subscribe()))
    }
}

/// Whether `request`, sent to a Node, is a Replica's probe for a Confirmation: a `Probe` message
/// inside `ShardGroup`.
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
            (message.first()).and_then(|(k, _)| k.as_text()) == Some("Probe")
        }
        _ => false,
    }
}

/// Node `addr`, just started, holds each answer to a probe it serves `delay` ms past the probe's
/// arrival, its Read barrier taken, while `delay` is not 0: the answer is as old as its probe.
fn delay_probes(network: &InMemoryNetwork, addr: &str, delay: Arc<AtomicU64>) {
    network.wrap(addr, move |handler| {
        Arc::new(move |request: Vec<u8>| {
            let held = delay.load(Ordering::SeqCst);
            if held == 0 || !probe(&request) {
                return handler(request);
            }
            let answer = handler(request);
            Box::pin(async move {
                let arrived = tokio::time::Instant::now();
                let answer = answer.await;
                tokio::time::sleep_until(arrived + ms(held)).await;
                answer
            })
        })
    });
}

/// The configuration of Node `dir`: Packs seal and compact within moments; searches held to
/// [`BOUND`].
fn node_config(dir: &Path) -> Config {
    let mut config = config(dir);
    config.server.request_deadline = DEADLINE;
    // The two the clients write to, [`JOBS`], and one dropped while created again.
    config.server.max_collections_per_tenant = 4;
    config.engine.log.seal_age = ms(100);
    config.engine.log.maintenance_interval = ms(50);
    // A Delete job of a few chunks, so a fault lands in the middle of one; its unindexed tail
    // read from the payloads soon.
    config.engine.visibility.delete_chunk_keys = 2;
    config.engine.visibility.index_wait = ms(2_000);
    config.engine.compaction.interval = ms(500);
    config.engine.compaction.small_pack_count_trigger = 4;
    config.engine.compaction.dead_fraction_trigger = 0.3;
    config.server.cluster_key_file = dir.join("cluster.key");
    std::fs::write(&config.server.cluster_key_file, CLUSTER_KEY).unwrap();
    config.server.replication_retention = Some(RETENTION);
    config.server.search_freshness_bound = BOUND;
    config.server.search_probe_interval = PROBE_INTERVAL;
    config.server.search_clock_margin = CLOCK_MARGIN;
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

/// A search's clauses.
#[derive(Debug, Clone)]
enum Query {
    /// The documents whose title holds `WORDS[w]`.
    Text(usize),
    /// The documents whose year is in the range.
    Filter(i64, i64),
    /// Every document, nearest first: each holds a vector, and the vector field has no Codebook
    /// yet, so its search scans every vector.
    ///
    /// shortcut: a Codebook is trained only past 256Ki Rowset entries (`ivf_list_count` 256), far
    /// past a run's few thousand writes, so the vector clause is judged as an exact scan, never
    /// as an IVF probe whose recall is not total; judge one once a run trains a Codebook (a
    /// small `ivf_list_count` and its recall allowed for).
    Vector(Vec<f32>),
    /// The two fused: every document.
    Hybrid(usize, Vec<f32>),
}

/// A search a client asks: its clauses and its policy.
#[derive(Debug, Clone)]
struct Ask {
    query: Query,
    partial: bool,
    stale: bool,
}

impl Ask {
    /// The draws of one search, as many whatever it comes to.
    fn draw(rng: &mut Rng) -> Self {
        let (kind, w) = (rng.below(4), rng.below(WORDS.len() as u64) as usize);
        let (lo, span) = (rng.below(300) as i64, rng.below(400) as i64);
        let (partial, stale) = (rng.below(4) == 0, rng.below(3) == 0);
        let values = vector(rng);
        let query = match kind {
            0 => Query::Text(w),
            1 => Query::Filter(lo, lo + span),
            2 => Query::Vector(values),
            _ => Query::Hybrid(w, values),
        };
        Ask {
            query,
            partial,
            stale,
        }
    }

    fn request(&self) -> Value {
        let mut request = json!({ "top_k": TOP_K, "page_size": TOP_K });
        let text = |w: usize| json!({ "query": WORDS[w] });
        let vector = |values: &[f32]| json!({ "field": "embedding", "values": values });
        match &self.query {
            Query::Text(w) => request["text"] = text(*w),
            Query::Filter(lo, hi) => {
                request["filter"] = json!({ "range": { "field": "year", "gte": lo, "lte": hi } })
            }
            Query::Vector(values) => request["vector"] = vector(values),
            Query::Hybrid(w, values) => {
                request["text"] = text(*w);
                request["vector"] = vector(values);
            }
        }
        if self.partial {
            request["allow_partial"] = json!(true);
        }
        if self.stale {
            request["allow_stale"] = json!(true);
        }
        request
    }

    /// Whether a put of `fields` answers its clauses.
    fn matches(&self, fields: &Value) -> bool {
        match &self.query {
            Query::Text(w) => (fields["title"].as_str().unwrap_or_default())
                .split_whitespace()
                .any(|t| t == WORDS[*w]),
            Query::Filter(lo, hi) => fields["year"]
                .as_i64()
                .is_some_and(|y| *lo <= y && y <= *hi),
            Query::Vector(_) | Query::Hybrid(..) => true,
        }
    }

    fn describe(&self) -> String {
        let query = match &self.query {
            Query::Text(w) => format!("text {:?}", WORDS[*w]),
            Query::Filter(lo, hi) => format!("year {lo} to {hi}"),
            Query::Vector(_) => "vector".to_owned(),
            Query::Hybrid(w, _) => format!("hybrid {:?}", WORDS[*w]),
        };
        let partial = if self.partial { ", allow_partial" } else { "" };
        let stale = if self.stale { ", allow_stale" } else { "" };
        format!("{query}{partial}{stale}")
    }
}

/// A random vector, as a put stores and a search asks for.
fn vector(rng: &mut Rng) -> Vec<f32> {
    (0..DIMS)
        .map(|_| rng.below(2_001) as f32 / 100.0 - 10.0)
        .collect()
}

/// The vector a put under Op id `op_id` stores: drawn from it, so a write sent again under its
/// Op id names the same content.
fn vector_of(op_id: &str) -> Vec<f32> {
    let seed = (op_id.bytes()).fold(0xcbf2_9ce4_8422_2325u64, |h, b| {
        (h ^ b as u64).wrapping_mul(0x100_0000_01b3)
    });
    vector(&mut Rng::new(seed))
}

#[derive(Debug, Clone, PartialEq)]
struct Hit {
    pk: String,
    shard: u32,
    seq: u64,
    fields: Value,
}

/// One Shard's part of a search's answer: its `freshness` entry and, flagged, its `failover`'s.
#[derive(Debug, Clone)]
struct Part {
    shard: u32,
    /// The Node whose Replica answered it, by its id.
    replica: Option<String>,
    /// The age of the Confirmation it answered under, unflagged.
    age_ms: Option<u64>,
    applied: u64,
    indexed: u64,
    visible: u64,
    /// Answered stale: the age of the youngest Confirmation its view covers, if any.
    flagged: Option<Option<u64>>,
    /// Answered by the routing Node's own Replica through one view pinned from the clauses to
    /// the fetch, so no hit drops out between them; else fetched by DocKey through a new view,
    /// which drops a revision dead since (clustering design section 6.2).
    pinned: bool,
}

impl Part {
    /// The Seq both its Segments and its Visibility generation cover.
    fn covered(&self) -> u64 {
        self.indexed.min(self.visible)
    }
}

#[derive(Debug, Clone)]
enum Found {
    Answered {
        hits: Vec<Hit>,
        parts: Vec<Part>,
        /// A clause's list was cut short, or hits remain past the page: not every hit its view
        /// shows is in it.
        incomplete: bool,
    },
    /// Refused retryably: its status and error.
    Refused(String),
    /// No answer, or its Node down.
    Failed(String),
}

#[derive(Debug, Clone)]
struct Search {
    client: usize,
    coll: usize,
    epoch: u32,
    node: usize,
    sent: Duration,
    answered: Duration,
    /// When it was answered, from the start of the run by the wall clock.
    answered_wall: Duration,
    ask: Ask,
    found: Found,
}

impl Search {
    fn describe(&self) -> String {
        let (s, r) = (self.sent.as_secs_f64(), self.answered.as_secs_f64());
        let found = match &self.found {
            Found::Answered { hits, parts, .. } => {
                let parts: Vec<String> = (parts.iter())
                    .map(|p| {
                        let by = (p.replica.as_deref())
                            .and_then(|r| r.get(..8))
                            .unwrap_or("?");
                        let how = match p.flagged {
                            Some(age) => format!("flagged, age {age:?} ms"),
                            None => format!("age {:?} ms", p.age_ms),
                        };
                        format!(
                            "Shard {} by {by} ({how}; applied {}, indexed {}, visible {})",
                            p.shard, p.applied, p.indexed, p.visible
                        )
                    })
                    .collect();
                let hits: Vec<String> = (hits.iter())
                    .map(|h| format!("{}@{}:{}", h.pk, h.shard, h.seq))
                    .collect();
                format!("{} [{}]", parts.join("; "), hits.join(" "))
            }
            Found::Refused(why) => format!("refused: {why}"),
            Found::Failed(why) => format!("failed: {why}"),
        };
        format!(
            "search ({}) of {}.{} by client {} through n{} {s:.3}s-{r:.3}s: {found}",
            self.ask.describe(),
            NAMES[self.coll],
            self.epoch,
            self.client,
            self.node
        )
    }
}

#[derive(Default)]
struct History {
    writes: Vec<Write>,
    gets: Vec<Get>,
    searches: Vec<Search>,
}

/// A Shard's Primary Replica and its Search-only Replica cut off together by a step
/// ([`Step::CutOffWithSearchOnly`]): from when, and until when the cut held.
#[derive(Debug, Clone)]
struct PairCut {
    step: usize,
    of: (usize, u32),
    shard: u32,
    nodes: [usize; 2],
    from: Duration,
    until: Option<Duration>,
}

/// A round of the Delete job client whose job it saw completed ([`Sim::jobs`]): checked again on
/// every Replica at the end ([`check_jobs`]).
#[derive(Debug, Clone)]
struct JobRound {
    round: u64,
    job: String,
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

/// A Replica whose state a step lost, its Node up again: what [`Sim::lose_state_step`] waits on.
struct Rebuilt {
    /// Its Node.
    n: usize,
    identity: ShardIdentity,
    /// Its Shard's position in its Collection.
    at: usize,
    label: String,
    /// The Collection and incarnation of its Shard.
    of: (usize, u32),
    /// Whether each other Data Replica's log was purged as it lost its state: none can send it
    /// the group's first entry, so it is rebuilt from a Shard snapshot, at Replica generation 1
    /// or later.
    purged: bool,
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
    /// How many Nodes, each a Catalog voter up to five.
    nodes: usize,
    start: Instant,
    /// The wall clock at `start`, in ms since the Unix epoch: the clock the Primary Replicas
    /// stamp proposals with.
    wall: u64,
    lines: Mutex<Vec<String>>,
    network: Arc<InMemoryNetwork>,
    /// What carries the Nodes' messages over HTTP/2, under `network`'s faults; without it, `network`.
    wire: Option<Arc<Wire>>,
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
    /// takes the clients' operations meanwhile. Held by a drain too ([`Step::Drain`]).
    recreating: Mutex<()>,
    /// The Nodes each Collection incarnation, by id, was seen to place or replace a Data Replica
    /// on as a Node drained: a search may be answered by any of them, beside the Replicas it was
    /// created with.
    placed_since: Mutex<HashMap<Uuid, BTreeSet<String>>>,
    /// The step that holds the one Node down at a time, taken once every Node is up
    /// ([`Self::claim_down`]): no other takes a Node down, or brings one up, meanwhile.
    claim: Mutex<Option<usize>>,
    /// The steps under way.
    active: AtomicU64,
    /// Each kind of step: how many began, and how many did what they name (a step that finds
    /// no Primary Replica, or its Node down, does nothing).
    fired: Mutex<BTreeMap<&'static str, (u64, u64)>>,
    losses: Mutex<Vec<Loss>>,
    pair_cuts: Mutex<Vec<PairCut>>,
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
    /// The Delete job client's rounds whose job completed ([`Sim::jobs`]).
    rounds: Mutex<Vec<JobRound>>,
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
        (0..self.nodes)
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
        (0..self.nodes)
            .map(|k| (from + k) % self.nodes)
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
        // A step cut its power, and takes it down next: what its disk failing made it answer
        // says nothing.
        if self.slots[node].crashed() {
            return Err("its Node's power was cut".to_owned());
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
                let vectors = json!({ "embedding": vector_of(op_id) });
                let body = json!({ "fields": fields, "vectors": vectors }).to_string();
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

    /// A search of incarnation `epoch` of Collection `coll` through `node`, asking `ask`: what
    /// it found. What a policy answers is checked at once ([`Self::policy`]), its hits and
    /// freshness against the writes once they are resolved ([`judge_searches`]).
    fn search(
        &self,
        rt: &tokio::runtime::Runtime,
        client: usize,
        (coll, epoch): (usize, u32),
        collection: &Collection,
        node: usize,
        ask: Ask,
    ) -> Found {
        let path = format!("{COLLECTIONS}/{}/search", NAMES[coll]);
        let sent = self.at();
        let body = ask.request().to_string();
        let found = match self.call(rt, node, ("POST", &path, &[], &body)) {
            Ok((StatusCode::OK, found)) => match self.answer(&ask, collection, node, &found) {
                Ok(answered) => answered,
                Err(why) => {
                    self.violation(format!(
                        "a search ({}) through n{node} sent at {:.3}s answered {why}: {found}",
                        ask.describe(),
                        sent.as_secs_f64()
                    ));
                    Found::Failed(why)
                }
            },
            Ok((StatusCode::NOT_FOUND, refused)) => {
                let message = refused["error"]["message"].as_str().unwrap_or_default();
                // Only a Node yet to apply the incarnation's create may not know it.
                if !message.starts_with("no Collection") {
                    self.violation(format!(
                        "a search of {path} through n{node} answered 404: {message}"
                    ));
                }
                Found::Failed(message.to_owned())
            }
            Ok((
                status @ (StatusCode::SERVICE_UNAVAILABLE
                | StatusCode::GATEWAY_TIMEOUT
                | StatusCode::TOO_MANY_REQUESTS),
                answer,
            )) => {
                let error = &answer["error"];
                Found::Refused(format!("{status} {} {}", error["code"], error["message"]))
            }
            Ok((status, answer)) => {
                self.violation(format!(
                    "a search ({}) through n{node} answered {status}: {answer}",
                    ask.describe()
                ));
                Found::Failed(format!("{status}"))
            }
            Err(why) => Found::Failed(why),
        };
        let search = Search {
            client,
            coll,
            epoch,
            node,
            sent,
            answered: self.at(),
            answered_wall: ms(wall_ms().saturating_sub(self.wall)),
            ask,
            found: found.clone(),
        };
        lock(&self.history).searches.push(search);
        found
    }

    /// A search's answer `found`, read, once its policy is seen to answer as RS9 and RS10 say:
    /// `failover` present only with `allow_stale`; `partial` and `coverage` only with
    /// `allow_partial`, every Shard answered without it; each Shard answered by one of its
    /// Replicas, unflagged under a Confirmation within the bound, flagged with none in its
    /// `freshness`, the youngest its view covers past the bound less the margin, and its Seqs as
    /// `freshness` has them; each hit of a Shard that answered.
    fn answer(
        &self,
        ask: &Ask,
        collection: &Collection,
        node: usize,
        found: &Value,
    ) -> Result<Found, String> {
        // As `common::config` sets it: every shard op through the transport, by DocKey after
        // the clauses round, the routing Node's own Replica's too.
        let transport = std::env::var_os("THOTH_TEST_SHARD_TRANSPORT").is_some();
        let entries = |member: &str| -> Result<Vec<Value>, String> {
            match &found[member] {
                Value::Null => Ok(Vec::new()),
                Value::Array(entries) => Ok(entries.clone()),
                other => Err(format!("`{member}` {other}")),
            }
        };
        let (freshness, failover) = (entries("freshness")?, entries("failover")?);
        if found.get("failover").is_some() != ask.stale {
            return Err("with `failover` as no `allow_stale` has it, or without it".into());
        }
        let shards = freshness.len();
        let partial = (found.get("partial"), found.get("coverage"));
        match (ask.partial, partial) {
            (false, (None, None)) if shards == SHARDS => {}
            (false, _) => return Err(format!("{shards} Shards, or partial, unasked")),
            (true, (Some(partial), Some(coverage))) => {
                let total = json!({ "shards_answered": shards, "shards_total": SHARDS });
                if *partial != json!(shards < SHARDS) || *coverage != total {
                    return Err(format!(
                        "{shards} Shards: partial {partial}, coverage {coverage}"
                    ));
                }
            }
            (true, _) => return Err("without `partial` and `coverage`".into()),
        }
        let seq = |v: &Value, k: &str| v[k].as_u64().ok_or_else(|| format!("no `{k}` in {v}"));
        let mut parts = Vec::new();
        for f in &freshness {
            let shard = seq(f, "shard")? as u32;
            let flagged = failover.iter().find(|e| e["shard"] == shard);
            let replica = f["replica"].as_str().map(str::to_owned);
            let part = Part {
                shard,
                pinned: !transport && replica.as_deref() == Some(self.slots[node].addr.as_str()),
                replica,
                age_ms: f["confirmation_age_ms"].as_u64(),
                applied: seq(f, "committed_seq")?,
                indexed: seq(f, "indexed_seq")?,
                visible: seq(f, "visibility_seq")?,
                flagged: flagged.map(|e| e["confirmation_age_ms"].as_u64()),
            };
            let since = lock(&self.placed_since).get(&collection.id).cloned();
            let replicas: BTreeSet<String> = (collection.shards.iter())
                .filter(|s| s.shard_id == shard)
                .flat_map(|s| s.replicas())
                .map(|id| id.to_string())
                .chain(since.into_iter().flatten())
                .collect();
            if !part.replica.as_ref().is_some_and(|r| replicas.contains(r)) {
                return Err(format!(
                    "Shard {shard} by no Replica of it, of {replicas:?}"
                ));
            }
            match (flagged, part.age_ms, part.flagged) {
                (None, Some(age), _) if age <= BOUND.as_millis() as u64 => {}
                (None, age, _) => {
                    return Err(format!("Shard {shard} unflagged, aged {age:?} ms"));
                }
                (Some(_), Some(_), _) => {
                    return Err(format!("Shard {shard} flagged, with an age in `freshness`"));
                }
                (Some(e), None, Some(age)) => {
                    let past = (BOUND - CLOCK_MARGIN).as_millis() as u64;
                    let alike = e["replica"] == f["replica"]
                        && e["applied_seq"] == f["committed_seq"]
                        && e["indexed_seq"] == f["indexed_seq"]
                        && e["visibility_seq"] == f["visibility_seq"];
                    if age.is_some_and(|a| a <= past) || !alike {
                        return Err(format!("Shard {shard} flagged as {e}, of {f}"));
                    }
                }
                (Some(_), None, None) => unreachable!("flagged"),
            }
            parts.push(part);
        }
        if let Some(e) = failover
            .iter()
            .find(|e| !parts.iter().any(|p| e["shard"] == p.shard))
        {
            return Err(format!("{e} flagged, of no Shard that answered"));
        }
        let mut hits = Vec::new();
        for h in found["hits"].as_array().ok_or("no hits")? {
            let hit = Hit {
                pk: h["pk"].as_str().ok_or("a hit with no pk")?.to_owned(),
                shard: seq(h, "shard")? as u32,
                seq: seq(h, "seq")?,
                fields: h["fields"].clone(),
            };
            if !parts.iter().any(|p| p.shard == hit.shard) {
                return Err(format!(
                    "a hit of Shard {}, which did not answer",
                    hit.shard
                ));
            }
            hits.push(hit);
        }
        let incomplete = found["incomplete"] == json!(true)
            || found.get("pagination_token").is_some()
            || hits.len() >= TOP_K;
        Ok(Found::Answered {
            hits,
            parts,
            incomplete,
        })
    }

    /// Client `me`: puts, deletes, gets and searches through random Nodes until the run stops.
    /// Each turn draws all it may use first, so its draws repeat from the seed whatever the
    /// answers.
    fn client(self: &Arc<Self>, me: usize) {
        let mut rng = Rng::new(stream(self.seed, 100 + me as u64));
        let rt = client_runtime();
        let mut n = 0;
        while !self.stop.load(Ordering::SeqCst) {
            let (op, key) = (rng.below(100), format!("k{}", rng.below(KEYS)));
            let (node, second) = (rng.below(self.nodes as u64), rng.below(self.nodes as u64));
            let (pick, think) = (rng.below(NAMES.len() as u64), rng.below(10));
            let (word, ask) = (rng.below(WORDS.len() as u64) as usize, Ask::draw(&mut rng));
            n += 1;
            let Some((coll, epoch, collection)) = self.begin_op(pick as usize, false) else {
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
                0..38 => {
                    let title = format!("{} {op_id}", WORDS[word]);
                    let fields = json!({ "title": title, "year": n });
                    let at = (coll, epoch);
                    let nodes = (node, second as usize);
                    self.write(&rt, me, at, &key, op_id, Some(fields), nodes);
                }
                38..50 => {
                    let nodes = (node, second as usize);
                    self.write(&rt, me, (coll, epoch), &key, op_id, None, nodes);
                }
                50..75 => {
                    self.get(&rt, me, (coll, epoch), &key, node);
                }
                _ => {
                    self.search(&rt, me, (coll, epoch), &collection, node, ask);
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

    // --- the Delete job client -----------------------------------------------------------------

    /// thoth-ng-5eyq.26.12: Delete jobs on [`JOBS`], round after round until the run stops, its
    /// draws stream 4000's. A round puts [`JOB_MATCHES`] documents of the round's year and one of
    /// another, submits a job of the round's year, puts its first document again after the
    /// job's cut, and waits for the job, each call sent through a Node drawn and again through
    /// another until answered ([`Self::job_call`]). Then the job must have completed within
    /// [`JOB_WITHIN`] of its submit, counting each match once; a retry under its Op id names the
    /// same job and counts as many; and a get reads the document put after the cut and the
    /// other year's, and no other. The round's last call ends once the run stops, so a job may
    /// be pending as the steps end; one seen completed is checked on every Replica at the end
    /// ([`check_jobs`]).
    fn jobs(self: &Arc<Self>) {
        let mut rng = Rng::new(stream(self.seed, 4_000));
        let rt = client_runtime();
        let mut round = 0;
        while !self.stop.load(Ordering::SeqCst) && !self.aborted() {
            round += 1;
            let turn = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                self.job_round(&rt, &mut rng, round)
            }));
            if let Err(panic) = turn {
                let why = panicked(panic);
                self.violation(format!(
                    "the Delete job client's round {round} panicked: {why}"
                ));
            }
        }
    }

    /// One round of [`Self::jobs`].
    fn job_round(&self, rt: &tokio::runtime::Runtime, rng: &mut Rng, round: u64) {
        let (year, other) = (3_000 + round, 9_000 + round);
        let docs = format!("{COLLECTIONS}/{JOBS}/documents");
        let jobs = format!("{COLLECTIONS}/{JOBS}/delete-jobs");
        let put = |rng: &mut Rng, key: &str, year: u64, op: &str| {
            let body = json!({ "fields": { "title": format!("deleted {key}"), "year": year } });
            let (path, body) = (format!("{docs}/{key}"), body.to_string());
            let request = ("PUT", path.as_str(), &[("Op-Id", op)][..], body.as_str());
            self.job_call(rt, rng, request, &[StatusCode::OK]).is_some()
        };
        for i in 0..JOB_MATCHES {
            let key = format!("r{round}-m{i}");
            if !put(rng, &key, year, &format!("{key}-put")) {
                return;
            }
        }
        if !put(
            rng,
            &format!("r{round}-o"),
            other,
            &format!("r{round}-o-put"),
        ) {
            return;
        }
        self.count("delete job round", false);
        let submitted = Instant::now();
        let filter = json!({ "filter": { "eq": { "field": "year", "value": year } } }).to_string();
        let op = format!("job-{round}");
        let submit = (
            "POST",
            jobs.as_str(),
            &[("Op-Id", op.as_str())][..],
            filter.as_str(),
        );
        let Some((_, job)) = self.job_call(rt, rng, submit, &[StatusCode::ACCEPTED]) else {
            return;
        };
        let job = job["job_id"].as_str().unwrap_or_default().to_owned();
        let state_path = format!("{jobs}/{job}");
        // Past its cut: kept.
        let again = format!("r{round}-m0");
        if !put(rng, &again, year, &format!("{again}-again")) {
            return;
        }
        let state = loop {
            let read = ("GET", state_path.as_str(), &[][..], "");
            let Some((_, state)) = self.job_call(rt, rng, read, &[StatusCode::OK]) else {
                return;
            };
            if state["state"] != "pending" {
                break state;
            }
            if submitted.elapsed() > JOB_WITHIN {
                let at = self.at().as_secs_f64();
                self.violation(format!("{JOBS}'s Delete job {job} of round {round} still pending {JOB_WITHIN:?} after its submit, at {at:.3}s: {state}"));
                return;
            }
            std::thread::sleep(ms(100));
        };
        let took = submitted.elapsed();
        let counted = |state: &Value| (state["state"].clone(), state["resolved"].as_u64());
        if counted(&state) != (json!("completed"), Some(JOB_MATCHES)) {
            self.violation(format!("{JOBS}'s Delete job {job} of round {round} ended {state}, not completed counting {JOB_MATCHES}"));
        }
        self.line(format!(
            "{JOBS}: Delete job {job} of round {round} ended within {took:?}: {state}"
        ));
        self.count("delete job round", true);
        let Some((_, retried)) = self.job_call(rt, rng, submit, &[StatusCode::ACCEPTED]) else {
            return;
        };
        if retried["job_id"] != json!(job) {
            self.violation(format!(
                "{JOBS}'s Delete job {job} of round {round}, submitted again, names {retried}"
            ));
        }
        let read = ("GET", state_path.as_str(), &[][..], "");
        let Some((_, state)) = self.job_call(rt, rng, read, &[StatusCode::OK]) else {
            return;
        };
        if counted(&state) != (json!("completed"), Some(JOB_MATCHES)) {
            self.violation(format!(
                "{JOBS}'s Delete job {job} of round {round}, submitted again, reads {state}"
            ));
        }
        let keys = (0..JOB_MATCHES).map(|i| (format!("r{round}-m{i}"), i == 0));
        for (key, kept) in keys.chain([(format!("r{round}-o"), true)]) {
            let path = format!("{docs}/{key}");
            let ok = [StatusCode::OK, StatusCode::NOT_FOUND];
            let Some((status, got)) = self.job_call(rt, rng, ("GET", &path, &[], ""), &ok) else {
                return;
            };
            if (status == StatusCode::OK) != kept {
                self.violation(format!("{JOBS}'s Delete job {job} of round {round} completed: a get of {key} answers {status}: {got}"));
            }
        }
        lock(&self.rounds).push(JobRound { round, job });
    }

    /// `request` through a Node drawn from `rng`, then through another after each failure (a
    /// Node down, an answer 503, 504 or 429), until answered one of `ok`: the answer. `None` if
    /// answered otherwise or not within [`JOB_WITHIN`], each a violation, or once the run
    /// aborts.
    fn job_call(
        &self,
        rt: &tokio::runtime::Runtime,
        rng: &mut Rng,
        (method, path, headers, body): (&str, &str, &[(&str, &str)], &str),
        ok: &[StatusCode],
    ) -> Option<(StatusCode, Value)> {
        let began = Instant::now();
        loop {
            if self.aborted() {
                return None;
            }
            if began.elapsed() > JOB_WITHIN {
                self.violation(format!(
                    "{method} {path} was not answered {ok:?} within {JOB_WITHIN:?}"
                ));
                return None;
            }
            let drawn = rng.below(self.nodes as u64) as usize;
            if let Some(node) = self.up_from(drawn, None) {
                match self.call(rt, node, (method, path, headers, body)) {
                    Ok((status, answer)) if ok.contains(&status) => return Some((status, answer)),
                    Ok((
                        StatusCode::SERVICE_UNAVAILABLE
                        | StatusCode::GATEWAY_TIMEOUT
                        | StatusCode::TOO_MANY_REQUESTS,
                        _,
                    ))
                    | Err(_) => {}
                    Ok((status, answer)) => {
                        self.violation(format!(
                            "{method} {path} through n{node} answered {status}: {answer}"
                        ));
                        return None;
                    }
                }
            }
            std::thread::sleep(ms(100));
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
            for n in 0..self.nodes {
                let Some((coordinator, start)) = self.slots[n].coordinator() else {
                    continue;
                };
                // A Node the run takes down stops as planned, or fails once its power is cut:
                // only a Node still up and of the same start counts.
                let stopping = coordinator
                    .stopping()
                    .filter(|why| *why != Stop::Terminated);
                // One whose power a step cut at a crash point stops on its disk's failure, and
                // goes down next.
                let same = || self.slots[n].coordinator().is_some_and(|(_, s)| s == start);
                let crashed = self.slots[n].crashed();
                if let Some(why) = stopping.filter(|_| same() && !crashed) {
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
            for n in 0..self.nodes {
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
                self.count(DOWN_HELD, false);
                self.count(DOWN_HELD, true);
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
            process,
        } = up;
        let began = Instant::now();
        if down == Down::Planned {
            coordinator.stop(Stop::Terminated);
            let (tx, closed) = std::sync::mpsc::channel();
            let closing = Arc::clone(&coordinator);
            std::thread::spawn(move || {
                closing.close();
                let _ = tx.send(());
            });
            if closed.recv_timeout(CLOSE_WITHIN).is_err() {
                let held = held_open(&coordinator);
                self.fatal(format!(
                    "n{n}'s planned stop did not close within {CLOSE_WITHIN:?}: {held}"
                ));
                // For the step log, which no replay reproduces: whether it closes at all.
                let late = closed.recv_timeout(CLOSE_WITHIN * 2).is_ok();
                let (closed, took) = (["has not closed", "closed"][late as usize], began.elapsed());
                self.line(format!(
                    "n{n}'s planned stop {closed} {took:?} after it began"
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
        let silent = process.is_none() || down == Down::PowerCut;
        self.slots[n].silent.store(silent, Ordering::SeqCst);
        for o in (0..self.nodes).filter(|o| silent && *o != n) {
            self.add_cut(n, o);
            self.add_cut(o, n);
        }
        if let Some(process) = process {
            process.end(down == Down::PowerCut);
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
        let silent = self.slots[n].silent.load(Ordering::SeqCst);
        for o in (0..self.nodes).filter(|o| silent && *o != n) {
            self.remove_cut(n, o);
            self.remove_cut(o, n);
        }
        let began = Instant::now();
        let start = self.slots[n].starts.fetch_add(1, Ordering::SeqCst) as u32 + 1;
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
            let on = (Arc::clone(&self.network), self.wire.clone());
            let name = process_name(self.seed, n, start);
            let opened = within(OPEN_WITHIN, move || open(on, name, fs, &config));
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
        let (coordinator, process) = match opened {
            None => {
                self.fatal(format!("n{n} did not start within {OPEN_WITHIN:?}"));
                return false;
            }
            Some(Err(why)) => {
                self.fatal(format!("n{n} does not start again: {why}"));
                return false;
            }
            Some(Ok(opened)) => opened,
        };
        let delay = Arc::clone(&self.slots[n].probe_delay);
        delay_probes(&self.network, &self.slots[n].addr, delay);
        let up = Up {
            api: thoth_server::http::router(Arc::clone(&coordinator)),
            coordinator,
            fault,
            holds,
            gone: tokio::sync::watch::channel(false).0,
            start,
            process,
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
            let from = rng.below(self.nodes as u64) as usize;
            let Some(node) = self.up_from(from, Some(lost)) else {
                self.end_op(coll);
                std::thread::sleep(ms(20));
                continue;
            };
            n += 1;
            let answered = if !wrote {
                let fields = json!({ "title": format!("probe {k}-{n}"), "year": n });
                let op_id = format!("probe{k}-{n}");
                let second = rng.below(self.nodes as u64) as usize;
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
            (0..self.nodes)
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
                let catalog = (0..self.nodes).find_map(|n| self.slots[n].coordinator());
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

    /// The Node of Shard `s`'s Search-only Replica in its incarnation at position `at` of
    /// Collection `coll`, as the Catalog placed it.
    fn search_only_of(&self, coll: usize, at: usize) -> Option<usize> {
        let collection = Arc::clone(&lock(&self.held)[coll].collection);
        let node = collection.shards[at]
            .search_only_replicas
            .keys()
            .next()?
            .to_string();
        self.slots.iter().position(|s| s.addr == node)
    }

    /// Of Shard `identity`'s group, as the committed Membership of its Replica on Node `p` holds
    /// it now, the Node running a Replica that is no Data Replica and holding no Data Replica:
    /// none while that Membership is joint or names `p`'s Replica no Data Replica.
    fn not_voting_with(&self, identity: ShardIdentity, p: usize) -> Option<usize> {
        let m = self
            .replica_on(p, identity)?
            .raft()
            .metrics()
            .borrow_watched()
            .clone();
        let held = m.committed_membership_config.membership();
        let voters: BTreeSet<u128> = held.voter_ids().collect();
        if held.get_joint_config().len() != 1 || !voters.contains(&m.id) {
            return None;
        }
        let others: BTreeSet<u128> = held.non_write_voter_ids().collect();
        (0..self.nodes).find(|n| {
            let node: Uuid = self.slots[*n].addr.parse().unwrap();
            let running = self.replica_on(*n, identity);
            let id = running.map(|r| r.raft().metrics().borrow_watched().id);
            !voters.contains(&node.as_u128()) && id.is_some_and(|id| others.contains(&id))
        })
    }

    /// The directory of Shard `s`'s Replica on Node `n`, its Replication WAL under it as `wal`
    /// and each later Replica generation's root as `gen-<g>`.
    fn shard_dir(&self, n: usize, coll: usize, at: usize, identity: ShardIdentity) -> PathBuf {
        let shard_id = lock(&self.held)[coll].collection.shards[at].shard_id;
        (self.dirs[n].path().join("collections"))
            .join(Uuid::from_u128(identity.collection_id).to_string())
            .join(format!("shard-{shard_id}"))
    }

    /// Step `i`: the Engine of Shard `s`'s Primary Replica, or of its Search-only Replica,
    /// stalls until `until`: its syncs wait, its Replication WAL's not. The Engine's time runs
    /// on (thoth-ng-5eyq.23): the Replica applies nothing past what its Engine holds unsynced,
    /// its Confirmations age, and a search it answers meanwhile is refused or flagged.
    fn stall_step(self: &Arc<Self>, i: usize, s: usize, which: Which, until: Instant) {
        let (coll, epoch, at, identity) = self.shard(s);
        let label = self.label(coll, epoch, at);
        let n = match which {
            Which::Primary => self.primary_within(identity).map(|(_, n)| n),
            Which::SearchOnly => self.search_only_of(coll, at),
        };
        let Some(n) = n else {
            self.line(format!(
                "step {i}: {label} has no {which:?} Replica known: no stall"
            ));
            return;
        };
        let Some(holds) = (lock(&self.slots[n].up).as_ref()).map(|u| Arc::clone(&u.holds)) else {
            self.line(format!(
                "step {i}: {label}'s {which:?} Replica's n{n} is down: no stall"
            ));
            return;
        };
        let dir = self.shard_dir(n, coll, at, identity);
        self.line(format!(
            "step {i}: {label}'s Engine on n{n} ({which:?}) stalls"
        ));
        self.count(Step::Stall(s, which).kind(), true);
        holds.hold(dir.clone(), dir.join("wal"));
        while Instant::now() < until && !self.aborted() {
            std::thread::sleep(ms(20));
        }
        holds.release(&dir);
        self.line(format!("step {i}: {label}'s Engine on n{n} goes on"));
    }

    /// Step `i`: of Shard `s`'s Replicas by Node, the `pick`th's Segment syncs (so its seals,
    /// and its indexed Seq) or its Visibility runs' syncs (so its Visibility generation) wait
    /// until `until`, at its Replica generation now. Its applies go on: a search it answers
    /// under a Confirmation its view does not cover is refused or flagged.
    fn hold_view_step(
        self: &Arc<Self>,
        i: usize,
        s: usize,
        pick: usize,
        visibility: bool,
        until: Instant,
    ) {
        let (coll, epoch, at, identity) = self.shard(s);
        let label = self.label(coll, epoch, at);
        let collection = Arc::clone(&lock(&self.held)[coll].collection);
        let nodes: Vec<usize> = (collection.shards[at].replicas().iter())
            .filter_map(|id| self.slots.iter().position(|s| s.addr == id.to_string()))
            .collect();
        let n = nodes[pick % nodes.len()];
        let what = if visibility { "Visibility" } else { "indexing" };
        let up = lock(&self.slots[n].up)
            .as_ref()
            .map(|u| Arc::clone(&u.holds));
        let generation =
            (self.replica_on(n, identity)).and_then(|r| r.shard().map(|s| s.generation()));
        let (Some(holds), Some(generation)) = (up, generation) else {
            self.line(format!(
                "step {i}: n{n} runs no Replica of {label} holding its Shard: no {what} held"
            ));
            return;
        };
        let dir = self.shard_dir(n, coll, at, identity);
        let root = match generation {
            0 => dir,
            g => dir.join(format!("gen-{g}")),
        };
        let held = match visibility {
            true => root.join("visibility"),
            false => root.join("docs").join("segments"),
        };
        self.line(format!(
            "step {i}: {label}'s {what} on n{n} held, at Replica generation {generation}"
        ));
        self.count(
            Step::HoldView {
                shard: s,
                pick,
                visibility,
            }
            .kind(),
            true,
        );
        holds.hold(held.clone(), held.join(".none"));
        while Instant::now() < until && !self.aborted() {
            std::thread::sleep(ms(20));
        }
        holds.release(&held);
        self.line(format!("step {i}: {label}'s {what} on n{n} goes on"));
    }

    /// Step `i`: the Node of Shard `s`'s Primary Replica holds each answer to a probe it serves
    /// `delay_ms` past the probe's arrival, until `until`: a Confirmation arrives that old, and
    /// one past the bound less the margin answers nothing unflagged.
    fn delay_probes_step(self: &Arc<Self>, i: usize, s: usize, delay_ms: u64, until: Instant) {
        let (coll, epoch, at, identity) = self.shard(s);
        let label = self.label(coll, epoch, at);
        let Some((term, n)) = self.primary_within(identity) else {
            self.line(format!(
                "step {i}: {label} has no Primary Replica known: no probe delayed"
            ));
            return;
        };
        self.line(format!(
            "step {i}: n{n}, {label}'s Primary Replica in term {term}, holds its probes' answers {delay_ms} ms"
        ));
        self.count(Step::DelayProbes { shard: s, delay_ms }.kind(), true);
        let delay = &self.slots[n].probe_delay;
        delay.store(delay_ms, Ordering::SeqCst);
        while Instant::now() < until && !self.aborted() {
            std::thread::sleep(ms(20));
        }
        // Another step's delay, set since, stays.
        let _ = delay.compare_exchange(delay_ms, 0, Ordering::SeqCst, Ordering::SeqCst);
        self.line(format!("step {i}: n{n} answers its probes at once again"));
    }

    /// Step `i`: the Nodes of Shard `s`'s Primary Replica and of its Search-only Replica hear
    /// each other and no other, nor the others them, until `until`. Meanwhile the step writes to
    /// the Shard through the others, where its two other Data Replicas elect a Primary Replica,
    /// and searches it through the two Nodes cut off, on a thread per policy: one sent
    /// [`PAIR_STALE_AFTER`] past the cut and answered before it ends answers the Shard refused,
    /// left out or flagged, never unflagged ([`judge_searches`]). Those without `allow_stale`,
    /// which wait out the request deadline for a Replica that may answer, send their first then.
    ///
    /// The Search-only Replica is the one the Primary Replica's committed Membership holds as the
    /// step begins, on a Node holding no Data Replica: so the two are less than a majority of the
    /// Data Replicas, as a drain may have made the Search-only Replica the Catalog placed at the
    /// create a Data Replica; and no change of the Membership makes them one while they are cut
    /// off, as it takes a majority of the Data Replicas before and after it.
    fn pair_step(self: &Arc<Self>, i: usize, s: usize, until: Instant) {
        let (coll, epoch, at, identity) = self.shard(s);
        let label = self.label(coll, epoch, at);
        let primary = self.primary_within(identity);
        let search_only = primary.and_then(|(_, p)| self.not_voting_with(identity, p));
        let (Some((term, p)), Some(q)) = (primary, search_only) else {
            self.line(format!(
                "step {i}: {label}'s Primary Replica {primary:?}, or a Replica its committed Membership holds beside the Data Replicas {search_only:?}, unknown: nothing cut"
            ));
            return;
        };
        if !self.slots[p].is_up() || !self.slots[q].is_up() {
            self.line(format!("step {i}: n{p} or n{q} is down: nothing cut"));
            return;
        }
        let pair = [p, q];
        let mut cuts = Vec::new();
        for x in pair {
            for o in (0..self.nodes).filter(|o| !pair.contains(o)) {
                for cut in [(x, o), (o, x)] {
                    self.add_cut(cut.0, cut.1);
                    cuts.push(cut);
                }
            }
        }
        let (from, started) = (self.at(), Instant::now());
        self.line(format!(
            "step {i}: n{p}, {label}'s Primary Replica in term {term}, and n{q}, its Search-only Replica, cut off together"
        ));
        self.count(Step::CutOffWithSearchOnly(s).kind(), true);
        self.lost(p, "cut off with the Search-only Replica");
        let shard_id = lock(&self.held)[coll].collection.shards[at].shard_id;
        lock(&self.pair_cuts).push(PairCut {
            step: i,
            of: (coll, epoch),
            shard: shard_id,
            nodes: pair,
            from,
            until: None,
        });
        let collection = Arc::clone(&lock(&self.held)[coll].collection);
        let keys: Vec<String> = ((0..).map(|j| format!("c{j}")))
            .filter(|k| collection.shard_of(k.as_bytes()) == at)
            .take(4)
            .collect();
        let others: Vec<usize> = (0..self.nodes).filter(|o| !pair.contains(o)).collect();
        // One turn of `who` (0 writes through the others, 1 to 4 search through the two cut off,
        // by [`SEARCHERS`]' policies): false once the step is over or its incarnation dropped.
        let turn = |who: usize, n: usize, rng: &mut Rng, rt: &tokio::runtime::Runtime| {
            let (from, second) = (
                rng.below(others.len() as u64) as usize,
                rng.below(2) as usize,
            );
            let (word, mut ask) = (rng.below(WORDS.len() as u64) as usize, Ask::draw(rng));
            if Instant::now() >= until || self.aborted() {
                return false;
            }
            let Some((c, e, _)) = self.begin_op(coll, true) else {
                return false;
            };
            if (c, e) != (coll, epoch) {
                self.end_op(c);
                return false;
            }
            let (node, client) = (others[from], PAIR_CLIENTS + i);
            match who {
                0 if self.slots[node].is_up() => {
                    let title = format!("{} pair {i}-{n}", WORDS[word]);
                    let fields = json!({ "title": title, "year": n });
                    let (key, op_id) = (&keys[n % keys.len()], format!("pair{i}-{n}"));
                    let nodes = (node, others[(from + 1) % others.len()]);
                    self.write(rt, client, (coll, epoch), key, op_id, Some(fields), nodes);
                }
                1.. if self.slots[pair[second]].is_up() => {
                    (ask.partial, ask.stale) = SEARCHERS[who - 1];
                    let at = (coll, epoch);
                    self.search(rt, client, at, &collection, pair[second], ask);
                }
                _ => {}
            }
            self.end_op(coll);
            // A search answered flagged comes back at once: a few a second is enough.
            std::thread::sleep(ms([50, 200][(who > 0) as usize]));
            true
        };
        let turns: Vec<usize> = std::thread::scope(|scope| {
            let each: Vec<_> = (0..=SEARCHERS.len())
                .map(|who| {
                    scope.spawn(move || {
                        let (rt, mut n) = (client_runtime(), 0);
                        let stale = (SEARCHERS.get(who.wrapping_sub(1))).is_none_or(|p| p.1);
                        let first = started + PAIR_STALE_AFTER;
                        while !stale && Instant::now() < first.min(until) && !self.aborted() {
                            std::thread::sleep(ms(20));
                        }
                        let stream_of = 10_000 + 8 * i as u64 + who as u64;
                        let mut rng = Rng::new(stream(self.seed, stream_of));
                        while turn(who, n, &mut rng, &rt) {
                            n += 1;
                        }
                        n
                    })
                })
                .collect();
            // The cut ends at its hold, not once a write to a Shard none answers gives up.
            while Instant::now() < until && !self.aborted() {
                std::thread::sleep(ms(20));
            }
            cuts.into_iter().for_each(|(f, t)| self.remove_cut(f, t));
            let ended = self.at();
            for cut in lock(&self.pair_cuts).iter_mut().filter(|c| c.step == i) {
                cut.until = Some(ended);
            }
            self.line(format!("step {i}: n{p} and n{q} hear the others again"));
            each.into_iter().map(|t| t.join().unwrap()).collect()
        });
        let n = turns.iter().sum::<usize>();
        self.line(format!(
            "step {i}: its writes and searches over after {n} turns"
        ));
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

    /// Step `i`: of Shard `s`'s Replicas but its Primary Replica, the `pick`th (0 and 1 its two
    /// other Data Replicas, 2 its Search-only Replica), on Node `d`, kept away by `away`, while
    /// the step writes to the Shard until a Data Replica neither kept away nor the Primary
    /// Replica purged its Replication WAL past the last entry any Replica held once the one on
    /// `d` was away, within [`BEHIND_WITHIN`]; the role of Primary Replica then handed to that
    /// Data Replica, as openraft's Primary Replica purges nothing a Replica it replicates to may
    /// still be sent; then Node `d` brought back. Its Replica is behind the retained Replication
    /// WAL (RS5): it is sent a Shard snapshot over the Node transport, which it installs as a
    /// new Replica generation (RS7), waited for within [`INSTALL_WITHIN`]. With `interrupt`, the
    /// power of Node `d` is cut at that step of the install ([`INSTALL_POINTS`]) once it is back,
    /// and the Node started again, the install then waited for. The step's writes are a
    /// client's, and checked as any other: through the install, none acknowledged is lost, and
    /// the Replicas, their Op id records and indexes too, end alike.
    fn behind_step(
        self: &Arc<Self>,
        i: usize,
        s: usize,
        away: Away,
        pick: usize,
        interrupt: Option<usize>,
    ) {
        // The one Node down, as a Node down is kept away, until the Replica is back.
        if !self.claim_down(i) {
            return;
        }
        let back = self.keep_behind(i, s, away, pick, interrupt);
        if let (Some(back), Some(k)) = (&back, interrupt) {
            self.interrupt(i, back.d, INSTALL_POINTS[k]);
        }
        self.release_down(i);
        if let Some(back) = back {
            self.installed(i, back);
        }
    }

    /// Step `i`, holding the one Node down, has Node `d`'s power cut at crash point `point`, armed
    /// as its Replica came back, if its install reaches it within [`INTERRUPT_WITHIN`], and the
    /// Node started again; else disarms it.
    fn interrupt(self: &Arc<Self>, i: usize, d: usize, point: &'static str) {
        let began = Instant::now();
        while !self.slots[d].crashed() && began.elapsed() < INTERRUPT_WITHIN && !self.aborted() {
            std::thread::sleep(ms(10));
        }
        if !self.slots[d].crashed() {
            if let Some(up) = lock(&self.slots[d].up).as_ref() {
                up.fault.arm_crash_point_at(point, u64::MAX);
            }
            self.line(format!(
                "step {i}: n{d} did not reach {point} within {:?}: disarmed",
                began.elapsed()
            ));
            return;
        }
        self.line(format!(
            "step {i}: n{d}'s power cut at {point}, {:?} after its Replica came back",
            began.elapsed()
        ));
        self.count(INTERRUPTED, true);
        if self.take_down(d, Down::PowerCut) && !self.aborted() {
            self.bring_up(d, Some(i));
        }
    }

    /// [`Self::behind_step`] while step `i` holds the one Node down: once the Replica it put
    /// behind the purge is back, what [`Self::installed`] waits on.
    fn keep_behind(
        self: &Arc<Self>,
        i: usize,
        s: usize,
        away: Away,
        pick: usize,
        interrupt: Option<usize>,
    ) -> Option<Back> {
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
        let index = |id: &Uuid| self.slots.iter().position(|s| s.addr == id.to_string());
        let three: Vec<usize> = (collection.shards[at].data_replicas.iter())
            .filter_map(index)
            .collect();
        let search_only = self.search_only_of(coll, at);
        let others: Vec<usize> = three.iter().copied().filter(|n| *n != p).collect();
        let others: Option<[usize; 2]> = others.as_slice().try_into().ok();
        let (Some([a, b]), Some(o)) = (
            others.filter(|_| collection.identity(at) == identity),
            search_only,
        ) else {
            self.line(format!(
                "step {i}: {label}'s Primary Replica n{p} is not one of 3 Data Replicas on {three:?} beside a Search-only Replica on {search_only:?}: no Replica kept away"
            ));
            return None;
        };
        let (d, q) = match pick {
            0 => (a, b),
            1 => (b, a),
            _ => (o, a),
        };
        let rest: Vec<usize> = [p, a, b, o].into_iter().filter(|n| *n != d).collect();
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
                for o in (0..self.nodes).filter(|o| *o != d) {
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
        let held = rest.iter().copied().filter_map(last).fold(held, u64::max);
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
            let from = rng.below(self.nodes as u64) as usize;
            let second = rng.below(self.nodes as u64) as usize;
            let Some(node) = self.up_from(from, Some(d)) else {
                self.end_op(coll);
                std::thread::sleep(ms(20));
                continue;
            };
            // A word in its title, so the end's text search of each Replica reads these too:
            // no other step writes them, so they are what a Shard snapshot installed holds.
            let title = format!("{} behind {i}-{n}", WORDS[n % WORDS.len()]);
            let fields = json!({ "title": title, "year": n });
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
        // Its install to be interrupted: the crash point armed as it comes back, not before its
        // Node's open, which an armed selection step would fail.
        let arm = interrupt.filter(|_| fell).map(|k| INSTALL_POINTS[k]);
        let armed = || {
            if let (Some(point), Some(up)) = (arm, lock(&self.slots[d].up).as_ref()) {
                up.fault.arm_crash_point(point);
                self.line(format!("step {i}: n{d}'s power to be cut at {point}"));
                self.count(INTERRUPTED, false);
            }
        };
        match away {
            Away::Down(_) => {
                if self.aborted() || !self.bring_up(d, Some(i)) {
                    return None;
                }
                armed();
            }
            Away::CutOff => {
                armed();
                cuts.into_iter().for_each(|(f, t)| self.remove_cut(f, t));
            }
        }
        if !fell {
            return None;
        }
        self.count(
            Step::Behind {
                shard: s,
                away,
                pick,
                interrupt,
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

    /// Step `i`: of Shard `s`'s Replicas, the `pick`th (0 its Primary Replica's, 1 another Data
    /// Replica, 2 its Search-only Replica), its Node crashed, loses `what` of its state (0 its
    /// Replication WAL, 1 its Shard directory, 2 that and its selection record), its keyspaces
    /// kept; then its Node is started again. Its Replica is rebuilt (thoth-ng-5eyq.26.8): a Data
    /// Replica rejoins its group as a new member, a Search-only Replica is placed anew under a
    /// new Replica incarnation, each sent a Shard snapshot. Within [`MOVE_WITHIN`] the Shard is
    /// back at its full committed Membership ([`Self::settled_of`]), a Replica of it running on
    /// the Node again, which ran none while its state was lost. Every write acknowledged is
    /// checked at the end as any other: the rebuild loses none.
    fn lose_state_step(self: &Arc<Self>, i: usize, s: usize, pick: usize, what: usize) {
        if !self.claim_down(i) {
            return;
        }
        let lost = self.lose_state(i, s, pick, what);
        // The one Node down held until the rebuild ends, or its bound passes: another Node down
        // meanwhile could leave the group no majority to take the Replica back.
        let rebuilt = lost.is_some_and(|lost| self.rebuilt(i, lost));
        self.release_down(i);
        if !rebuilt {
            return;
        }
        self.read_held_again();
        self.count(
            Step::LoseState {
                shard: s,
                pick,
                what,
            }
            .kind(),
            true,
        );
    }

    /// Whether step `i`'s Replica that lost its state, `lost`, runs again within [`MOVE_WITHIN`],
    /// its Shard settled ([`Self::settled_of`]), from a Shard snapshot where its group's logs were
    /// purged; a violation otherwise, but for a run aborted or a Collection created again. Its
    /// Shard settles as it joins, before that Shard snapshot comes: until it applied an entry it is
    /// waited for (thoth-ng-5eyq.96), and one it applied without the Shard snapshot is a violation.
    fn rebuilt(self: &Arc<Self>, i: usize, lost: Rebuilt) -> bool {
        let Rebuilt {
            n,
            identity,
            at,
            label,
            of: (coll, epoch),
            purged,
        } = lost;
        let id = Uuid::from_u128(identity.collection_id);
        let began = Instant::now();
        loop {
            let runs = self.replica_on(n, identity).and_then(|r| r.shard());
            let settled = self.settled_of(id, at);
            let applied = |s: &Shard| s.applied().is_some_and(|a| a.entry.is_some());
            match (runs, settled) {
                (Some(shard), Ok(_)) if !purged || applied(&shard) => {
                    let generation = shard.generation();
                    self.line(format!(
                        "step {i}: n{n}'s Replica of {label} rebuilt after {:?}, at Replica generation {generation}",
                        began.elapsed()
                    ));
                    if purged && generation == 0 {
                        self.violation(format!(
                            "step {i}: n{n}'s Replica of {label} rebuilt at Replica generation 0, though each other Data Replica's log was purged: it was sent no Shard snapshot"
                        ));
                        return false;
                    }
                    return true;
                }
                _ if self.aborted() || lock(&self.held)[coll].epoch != epoch => return false,
                (runs, settled) if began.elapsed() > MOVE_WITHIN => {
                    let runs = runs.map(|s| s.generation());
                    self.violation(format!(
                        "step {i}: n{n}'s Replica of {label} not rebuilt within {MOVE_WITHIN:?}: running at Replica generation {runs:?}, the Shard {settled:?}"
                    ));
                    return false;
                }
                _ => std::thread::sleep(ms(100)),
            }
        }
    }

    /// [`Self::lose_state_step`] while step `i` holds the one Node down: the Replica that lost
    /// its state, once its Node is up again.
    fn lose_state(
        self: &Arc<Self>,
        i: usize,
        s: usize,
        pick: usize,
        what: usize,
    ) -> Option<Rebuilt> {
        let (coll, epoch, at, identity) = self.shard(s);
        let label = self.label(coll, epoch, at);
        let collection = Arc::clone(&lock(&self.held)[coll].collection);
        let primary = self.primary_within(identity).map(|(_, n)| n);
        let index = |id: &Uuid| self.slots.iter().position(|s| s.addr == id.to_string());
        let data: Vec<usize> = (collection.shards[at].data_replicas.iter())
            .filter_map(index)
            .collect();
        let n = match pick {
            0 => primary,
            1 => data.iter().copied().find(|d| Some(*d) != primary),
            _ => self.search_only_of(coll, at),
        };
        let runs = n.filter(|n| self.replica_on(*n, identity).is_some());
        let held = collection.identity(at) == identity && data.len() == 3;
        let Some(n) = runs.filter(|_| held) else {
            self.line(format!(
                "step {i}: {label}'s Replica {pick}, of Data Replicas on {data:?} and its Primary Replica on {primary:?}, runs on no Node up: no state lost"
            ));
            return None;
        };
        let lost = [
            "its Replication WAL",
            "its Shard directory",
            "its Shard directory and selection record",
        ][what];
        self.line(format!(
            "step {i}: n{n}'s Replica of {label} to lose {lost}"
        ));
        let purged = (data.iter().filter(|d| **d != n)).all(|d| {
            let m = self
                .replica_on(*d, identity)
                .map(|r| r.raft().metrics().borrow_watched().clone());
            m.is_some_and(|m| m.purged.is_some())
        });
        self.lost(n, "crashed");
        if !self.take_down(n, Down::Crash) {
            return None;
        }
        let dir = self.shard_dir(n, coll, at, identity);
        let record = (self.dirs[n].path().join("replicas"))
            .join(collection.id.to_string())
            .join(dir.file_name().unwrap());
        let removed = match what {
            0 => std::fs::remove_dir_all(dir.join("wal")),
            1 => std::fs::remove_dir_all(&dir),
            _ => std::fs::remove_dir_all(&dir).and_then(|()| std::fs::remove_file(&record)),
        };
        if let Err(e) = &removed {
            self.line(format!(
                "step {i}: n{n}'s Replica of {label} did not lose {lost}: {e}"
            ));
        }
        if self.aborted() || !self.bring_up(n, Some(i)) {
            return None;
        }
        removed.ok()?;
        Some(Rebuilt {
            n,
            identity,
            at,
            label,
            of: (coll, epoch),
            purged,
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
                for n in 0..self.nodes {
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
            let holds = (0..self.nodes)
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
        let collection = (0..self.nodes)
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

    /// Step `i`: Node `n` drains (thoth-ng-5eyq.26.7). Each group replaces its Data Replica
    /// there by another Node's, added first, and moves its Search-only Replica there to a free
    /// Node, placed and caught up first, or, none free, takes it out, which the Catalog then
    /// places no more. Within [`DRAIN_WITHIN`] no Shard is placed on it, and each group's
    /// committed Data Replicas are the Catalog's; then it is active again, so free, and within
    /// [`DRAIN_WITHIN`] each Shard holds the Search-only Replicas its Collection asks, each in its
    /// group's committed Membership ([`Sim::settled_of`]): one taken out, or its Node promoted in
    /// place, is placed anew. Then each Collection is read again from the Catalog, for the steps
    /// and the comparisons after it. It begins with no Node down or kept away, then lets go of
    /// the one Node down, so that a Node, the draining one or a Primary Replica's, may go down
    /// while it runs, mid-replacement; it holds the recreates throughout.
    fn drain_step(self: &Arc<Self>, i: usize, n: usize) {
        let _recreating = lock(&self.recreating);
        if !self.claim_down(i) {
            return;
        }
        let node: Uuid = self.slots[n].addr.parse().unwrap();
        let draining = self.set_draining(i, node, true);
        self.release_down(i);
        let drained = draining && {
            self.line(format!("step {i}: n{n} drains"));
            let began = Instant::now();
            loop {
                match self.drained_of(node) {
                    Ok(()) => {
                        self.line(format!(
                            "step {i}: n{n} drained in {:?}: no Shard placed on it",
                            began.elapsed()
                        ));
                        break true;
                    }
                    Err(_) if self.aborted() => break false,
                    Err(why) if began.elapsed() > DRAIN_WITHIN => {
                        self.violation(format!(
                            "step {i}: n{n} not drained within {DRAIN_WITHIN:?}: {why}"
                        ));
                        break false;
                    }
                    Err(_) => std::thread::sleep(ms(100)),
                }
            }
        };
        let before = self.search_only_held();
        let undrained = self.set_draining(i, node, false);
        let settled = drained && undrained && self.settled(i, &before);
        self.read_held_again();
        if settled {
            self.count(Step::Drain(n).kind(), true);
        }
    }

    /// The Search-only Replicas of each Shard of the Collections held, as last read: by
    /// Collection id and Shard position.
    fn search_only_held(&self) -> BTreeMap<(Uuid, usize), BTreeMap<Uuid, Uuid>> {
        let held = lock(&self.held);
        let shards = held.iter().flat_map(|h| {
            let c = &h.collection;
            (c.shards.iter().enumerate())
                .map(|(at, s)| ((c.id, at), s.search_only_replicas.clone()))
        });
        shards.collect()
    }

    /// Whether, for step `i`, each Shard of the Collections held settled ([`Self::settled_of`])
    /// within [`MOVE_WITHIN`]: a violation if not. Each whose Search-only Replicas are not those
    /// of `before` is counted as one placed anew ([`PLACED_ANEW`]).
    fn settled(&self, i: usize, before: &BTreeMap<(Uuid, usize), BTreeMap<Uuid, Uuid>>) -> bool {
        let began = Instant::now();
        let mut after = BTreeMap::new();
        for (&(id, at), was) in before {
            loop {
                match self.settled_of(id, at) {
                    Ok(now) => {
                        after.insert((id, at), now);
                        break;
                    }
                    Err(_) if self.aborted() => return false,
                    Err(why) if began.elapsed() > MOVE_WITHIN => {
                        if self.search_only_moved(was, id, at) {
                            self.count(PLACED_ANEW, false);
                        }
                        self.violation(format!(
                            "step {i}: {id} Shard {} not back at its Replicas within {MOVE_WITHIN:?}: {why}",
                            at + 1
                        ));
                        return false;
                    }
                    Err(_) => std::thread::sleep(ms(100)),
                }
            }
        }
        for (key, now) in &after {
            if before.get(key) != Some(now) {
                self.count(PLACED_ANEW, false);
                self.count(PLACED_ANEW, true);
            }
        }
        self.line(format!(
            "step {i}: each Shard back at its Replicas after {:?}",
            began.elapsed()
        ));
        true
    }

    /// Whether Shard `at` of Collection `id`, as a Node up reads its Catalog, no longer holds the
    /// Search-only Replicas `was`.
    fn search_only_moved(&self, was: &BTreeMap<Uuid, Uuid>, id: Uuid, at: usize) -> bool {
        let up = self
            .up_from(0, None)
            .and_then(|n| self.slots[n].coordinator());
        let Some((c, _)) = up else {
            return false;
        };
        let catalog = c.catalog();
        let c = catalog.collections.iter().find(|c| c.id == id);
        c.is_some_and(|c| c.shards[at].search_only_replicas != *was)
    }

    /// Whether, as a Node up reads its Catalog, Shard `at` of Collection `id` lists no Move and
    /// replaces no Data Replica, holds the Search-only Replicas its Collection asks, and its
    /// group's committed Membership, as its Primary Replica has it, holds the Catalog's Data
    /// Replicas as voters and its Search-only Replicas, no other, beside them: its Search-only
    /// Replicas, or why not. Records the Nodes it places ([`Sim::placed_since`]).
    fn settled_of(&self, id: Uuid, at: usize) -> Result<BTreeMap<Uuid, Uuid>, String> {
        let up = self
            .up_from(0, None)
            .and_then(|n| self.slots[n].coordinator());
        let catalog = up.ok_or("no Node up")?.0.catalog();
        let c = (catalog.collections.iter())
            .find(|c| c.id == id)
            .ok_or("the Collection is not in the Catalog")?;
        let s = &c.shards[at];
        let on = s.placement.iter().chain(s.replacements.values());
        let mut since = lock(&self.placed_since);
        since.entry(id).or_default().extend(on.map(Uuid::to_string));
        drop(since);
        if s.moving.is_some() || !s.replacements.is_empty() {
            return Err(format!(
                "moving {:?}, replacing {:?}",
                s.moving, s.replacements
            ));
        }
        let wanted = c.search_only_wanted();
        if s.search_only_replicas.len() != wanted {
            return Err(format!(
                "{} Search-only Replicas of {wanted}: {:?}",
                s.search_only_replicas.len(),
                s.search_only_replicas
            ));
        }
        let identity = c.identity(at);
        let committed = (0..self.nodes).find_map(|n| {
            let r = self.replica_on(n, identity)?;
            let m = r.raft().metrics().borrow_watched().clone();
            let held = m.committed_membership_config.membership();
            let data = held
                .voter_ids()
                .map(Uuid::from_u128)
                .collect::<BTreeSet<_>>();
            let others = held.non_write_voter_ids().map(Uuid::from_u128).collect();
            (m.current_leader == Some(m.id)).then_some((data, others))
        });
        let search_only: BTreeSet<Uuid> = s.search_only_replicas.values().copied().collect();
        if committed.as_ref() != Some(&(s.data_replicas.clone(), search_only)) {
            return Err(format!(
                "its committed Membership {committed:?}, the Catalog's {:?} and {:?}",
                s.data_replicas, s.search_only_replicas
            ));
        }
        Ok(s.search_only_replicas.clone())
    }

    /// Step `i`: of Shard `shard`'s Replicas, the `pick`th (0 its Primary Replica's, 1 another
    /// Data Replica, 2 its Search-only Replica) moved (thoth-ng-5eyq.26.7) through the
    /// Coordinator's call behind `POST /cluster/moves`, naming its source: to the Node holding no
    /// Replica of the Shard (five Nodes), or, none free, a Data Replica to the Search-only
    /// Replica's Node, which promotes it in place ([`IN_PLACE`]); a Search-only Replica with no
    /// Node free is not moved.
    /// Within [`MOVE_WITHIN`] the Move ends and the Shard settles ([`Sim::settled_of`]): after a
    /// Move in place, a Search-only Replica is placed anew, on the source ([`PLACED_ANEW`]). Then
    /// each Collection is read again. It begins with no Node down, then lets go of the one Node
    /// down, so Nodes go down and cuts hold while it runs; it holds the recreates throughout. A
    /// Move the Catalog refuses, the Shard's Replicas changed since they were read, is logged.
    fn move_step(self: &Arc<Self>, i: usize, shard: usize, pick: usize) {
        let _recreating = lock(&self.recreating);
        if !self.claim_down(i) {
            return;
        }
        let (coll, _, at, identity) = self.shard(shard);
        let id = lock(&self.held)[coll].collection.id;
        let primary = self
            .primary_within(identity)
            .map(|(_, n)| self.slots[n].addr.clone());
        let up = self
            .up_from(0, None)
            .and_then(|n| self.slots[n].coordinator());
        let Some(catalog) = up.map(|(c, _)| c.catalog()) else {
            self.release_down(i);
            return;
        };
        let Some(c) = catalog.collections.iter().find(|c| c.id == id) else {
            self.release_down(i);
            return;
        };
        let s = &c.shards[at];
        let search_only = s.search_only_replicas.keys().next().copied();
        let primary = primary.and_then(|p| p.parse::<Uuid>().ok());
        let source = match pick {
            0 => primary.filter(|p| s.data_replicas.contains(p)),
            1 => s
                .data_replicas
                .iter()
                .find(|d| Some(**d) != primary)
                .copied(),
            _ => search_only,
        };
        let active = |n: &&Uuid| {
            (catalog.nodes.get(*n))
                .is_some_and(|r| r.state == thoth_server::catalog::NodeState::Active)
        };
        let free = catalog
            .nodes
            .keys()
            .filter(active)
            .find(|n| !s.placement.contains(n));
        let destination = match (pick, free) {
            (_, Some(free)) => Some(*free),
            (0 | 1, None) => search_only,
            _ => None,
        };
        let in_place = destination.is_some() && destination == search_only && pick < 2;
        let (Some(source), Some(destination)) = (source, destination) else {
            self.line(format!(
                "step {i}: nothing to move of {} (pick {pick}): source {source:?}, destination {destination:?}",
                self.name(identity)
            ));
            self.release_down(i);
            return;
        };
        let before = BTreeMap::from([((id, at), s.search_only_replicas.clone())]);
        let started = self.start_move(i, id, s.shard_id, source, destination);
        self.release_down(i);
        if !started {
            return;
        }
        if in_place {
            self.count(IN_PLACE, false);
        }
        self.line(format!(
            "step {i}: {} moves from {source} to {destination}{}",
            self.name(identity),
            if in_place { ", in place" } else { "" }
        ));
        let settled = self.settled(i, &before);
        self.read_held_again();
        if settled {
            let kind = Step::Move { shard, pick }.kind();
            self.count(kind, true);
            if in_place {
                self.count(IN_PLACE, true);
            }
        }
    }

    /// Shard `shard` of Collection `id` moved from Node `source` to `destination`, as
    /// `POST /cluster/moves` does, through any Node up, again while it fails for want of a quorum
    /// or an answer, within [`CATALOG_WITHIN`]: whether it started. One refused
    /// ([`ApiError::MoveRefused`]), as the Shard's Replicas changed since they were read, is
    /// logged.
    fn start_move(&self, i: usize, id: Uuid, shard: u32, source: Uuid, destination: Uuid) -> bool {
        let rt = client_runtime();
        let began = Instant::now();
        let mut k = 0;
        loop {
            k += 1;
            let up = self.up_from(k % self.nodes, None);
            let why = match up.and_then(|n| self.slots[n].coordinator()) {
                Some((c, _)) => {
                    match rt.block_on(c.start_move_from(id, shard, Some(source), destination)) {
                        Ok(()) => return true,
                        Err(ApiError::MoveRefused(why)) => {
                            self.line(format!("step {i}: the Move refused: {why}"));
                            return false;
                        }
                        Err(e) => format!("{e:?}"),
                    }
                }
                None => "no Node up".into(),
            };
            if self.aborted() {
                return false;
            }
            if began.elapsed() > CATALOG_WITHIN {
                self.violation(format!(
                    "step {i}: no Move started within {CATALOG_WITHIN:?}: {why}"
                ));
                return false;
            }
            std::thread::sleep(ms(100));
        }
    }

    /// Node `node` drains, or is active again, through any Node up, again while refused, within
    /// [`CATALOG_WITHIN`]: false past it, the run aborted.
    fn set_draining(&self, i: usize, node: Uuid, draining: bool) -> bool {
        let rt = client_runtime();
        let began = Instant::now();
        let mut k = 0;
        loop {
            k += 1;
            let up = self.up_from(k % self.nodes, None);
            let why = match up.and_then(|n| self.slots[n].coordinator()) {
                Some((c, _)) => match rt.block_on(c.drain(node, draining)) {
                    Ok(()) => return true,
                    Err(e) => format!("{e:?}"),
                },
                None => "no Node up".into(),
            };
            if self.aborted() {
                return false;
            }
            if began.elapsed() > CATALOG_WITHIN {
                self.fatal(format!(
                    "step {i}: {node} not set draining {draining} within {CATALOG_WITHIN:?}: {why}"
                ));
                return false;
            }
            std::thread::sleep(ms(100));
        }
    }

    /// Whether, as a Node up reads its Catalog, no Shard of the Collections held is placed on
    /// Node `node` or replaces a Data Replica, and each one's group's committed Data Replicas,
    /// as its Primary Replica has them, are the Catalog's: why not. Records the Nodes each places
    /// or replaces a Data Replica on ([`Sim::placed_since`]).
    fn drained_of(&self, node: Uuid) -> Result<(), String> {
        let up = self
            .up_from(0, None)
            .and_then(|n| self.slots[n].coordinator());
        let catalog = up.ok_or("no Node up")?.0.catalog();
        let ids: Vec<Uuid> = (lock(&self.held).iter()).map(|h| h.collection.id).collect();
        let held: Vec<Collection> = (catalog.collections.iter())
            .filter(|c| ids.contains(&c.id))
            .cloned()
            .collect();
        for c in &held {
            let mut since = lock(&self.placed_since);
            let since = since.entry(c.id).or_default();
            for s in &c.shards {
                let on = s.placement.iter().chain(s.replacements.values());
                since.extend(on.map(Uuid::to_string));
            }
        }
        if held.len() != ids.len() {
            return Err("a Collection held is not in the Catalog".into());
        }
        for c in &held {
            for (at, s) in c.shards.iter().enumerate() {
                if s.placement.contains(&node) || !s.replacements.is_empty() {
                    return Err(format!(
                        "{} Shard {} placed on {:?}, replacing {:?}",
                        c.name, s.shard_id, s.placement, s.replacements
                    ));
                }
                let identity = c.identity(at);
                let committed = (0..self.nodes).find_map(|n| {
                    let r = self.replica_on(n, identity)?;
                    let m = r.raft().metrics().borrow_watched().clone();
                    let held = m.committed_membership_config.membership();
                    let data = held.voter_ids().map(Uuid::from_u128);
                    (m.current_leader == Some(m.id)).then(|| data.collect::<BTreeSet<_>>())
                });
                if committed.as_ref() != Some(&s.data_replicas) {
                    return Err(format!(
                        "{} Shard {}'s committed Data Replicas {committed:?}, the Catalog's {:?}",
                        c.name, s.shard_id, s.data_replicas
                    ));
                }
            }
        }
        Ok(())
    }

    /// Each Collection held read again from the Catalog of a Node up: where a drain left its
    /// Replicas.
    fn read_held_again(&self) {
        let up = self
            .up_from(0, None)
            .and_then(|n| self.slots[n].coordinator());
        let Some((c, _)) = up else {
            return;
        };
        let catalog = c.catalog();
        for h in lock(&self.held).iter_mut() {
            if let Some(now) = catalog.collections.iter().find(|c| c.id == h.collection.id) {
                h.collection = Arc::new(now.clone());
            }
        }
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
            if let Some(n) = self.up_from(k % self.nodes, None) {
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
            if let Some(node) = self.up_from(n % self.nodes, None) {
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
        "search_replicas": 4,
        "fields": {
            "title": { "text": {} },
            "year": { "filter": true },
            "embedding": { "vector": { "dims": DIMS, "metric": "l2" } }
        }
    })
}

// ---------------------------------------------------------------------------------------------
// Setting up, running and checking a seed.

/// Whether seed `seed`'s run on `nodes` Nodes goes over HTTP/2: every other one, as each network
/// shows what the other does not, but as `THOTH_CLUSTER_SIM_NETWORK` says for all.
fn over_http2(seed: u64, nodes: usize) -> bool {
    match std::env::var("THOTH_CLUSTER_SIM_NETWORK").as_deref() {
        Ok("http2") => true,
        Ok("memory") => false,
        Ok(other) => panic!("THOTH_CLUSTER_SIM_NETWORK is `http2` or `memory`, not `{other}`"),
        Err(_) => (seed + nodes as u64) % 2 == 1,
    }
}

/// How a report names a run's network, and `THOTH_CLUSTER_SIM_NETWORK` forces it.
fn network_name(http2: bool) -> &'static str {
    ["memory", "http2"][http2 as usize]
}

/// The threads of start `start` of Node `n`'s process, as what it logs names them ([`marks`]).
fn process_name(seed: u64, n: usize, start: u32) -> String {
    format!("s{seed}-n{n}.{start}")
}

/// Opens the Node of `config`, a process whose threads are named `name` over the wire, or on the
/// in-memory network without one.
fn open(
    (network, wire): (Arc<InMemoryNetwork>, Option<Arc<Wire>>),
    name: String,
    fs: Arc<dyn Fs>,
    config: &Config,
) -> Result<(Arc<Coordinator>, Option<Process>), String> {
    let (opened, process) = match wire {
        None => (Coordinator::open_on(fs, config, network), None),
        Some(wire) => {
            let (network, process) = wire.node(name);
            let cluster = thoth_server::catalog::Cluster {
                network,
                key: Some(blake3::hash(CLUSTER_KEY.as_bytes())),
                offers: Arc::default(),
            };
            (
                Coordinator::open_in(fs, config, cluster, None),
                Some(process),
            )
        }
    };
    Ok((opened.map_err(|e| e.to_string())?, process))
}

/// The Nodes of a run as they start.
struct Cluster {
    network: Arc<InMemoryNetwork>,
    wire: Option<Arc<Wire>>,
    dirs: Vec<tempfile::TempDir>,
    configs: Vec<Config>,
    disks: Vec<Arc<dyn Fs>>,
    delays: Vec<Arc<AtomicU64>>,
    ups: Vec<Up>,
}

/// `nodes` Nodes joined into one cluster, each over its own directory through a `FaultFs`, as
/// many Catalog voters as they make up to five; and `spares` more, up on their own, joined to
/// none. Over `http2`, or on the in-memory network.
fn cluster(seed: u64, nodes: usize, spares: usize, http2: bool) -> Cluster {
    let network = InMemoryNetwork::new(seed, Faults::default());
    let wire = http2.then(|| Wire::new(Arc::clone(&network)));
    let all = nodes + spares;
    let dirs: Vec<tempfile::TempDir> = (0..all).map(|_| tempfile::tempdir().unwrap()).collect();
    let configs: Vec<Config> = dirs.iter().map(|d| node_config(d.path())).collect();
    let disks: Vec<Arc<dyn Fs>> = (0..all).map(|_| unsynced_fs()).collect();
    let delays: Vec<Arc<AtomicU64>> = (0..all).map(|_| Arc::default()).collect();
    let mut ups = Vec::new();
    for n in 0..all {
        let fault = Arc::new(FaultFs::new(Arc::clone(&disks[n])));
        let holds = Arc::new(Holds::default());
        let fs: Arc<dyn Fs> = Arc::new(HoldFs {
            inner: Arc::clone(&fault) as Arc<dyn Fs>,
            holds: Arc::clone(&holds),
        });
        let on = (Arc::clone(&network), wire.clone());
        let (coordinator, process) = open(on, process_name(seed, n, 0), fs, &configs[n]).unwrap();
        let addr = coordinator.node_id().to_string();
        delay_probes(&network, &addr, Arc::clone(&delays[n]));
        ups.push(Up {
            api: thoth_server::http::router(Arc::clone(&coordinator)),
            coordinator,
            fault,
            holds,
            gone: tokio::sync::watch::channel(false).0,
            start: 0,
            process,
        });
    }
    let first = ups[0].coordinator.node_id().to_string();
    for up in &ups[1..nodes] {
        runtime()
            .block_on(up.coordinator.join(first.clone()))
            .unwrap();
    }
    let voters = nodes.min(5) - (nodes.min(5) + 1) % 2;
    if voters > 3 {
        let started = thoth_server::admin::Started::new(std::sync::OnceLock::new());
        let _ = started.set(Arc::clone(&ups[0].coordinator));
        let admin = thoth_server::admin::router(started, thoth_engine::telemetry::Telemetry::new());
        let body = json!({ "voter_count": voters }).to_string();
        let began = Instant::now();
        loop {
            let path = "/cluster/voter-count";
            let set = runtime().block_on(call_as(
                &admin,
                Some(MANAGEMENT_KEY),
                "PUT",
                path,
                &[],
                &body,
            ));
            match set {
                (StatusCode::OK | StatusCode::NO_CONTENT, _) => break,
                _ if began.elapsed() < CATALOG_WITHIN => std::thread::sleep(ms(100)),
                other => panic!("the voter count is not set to {voters}: {other:?}"),
            }
        }
    }
    let began = Instant::now();
    let voting = |u: &Up| {
        (u.coordinator.catalog().nodes.values())
            .filter(|r| r.voter)
            .count()
    };
    while ups[..nodes]
        .iter()
        .any(|u| u.coordinator.catalog() != ups[0].coordinator.catalog() || voting(u) != voters)
    {
        assert!(
            began.elapsed() < CATALOG_WITHIN,
            "the Nodes do not join, {voters} voting"
        );
        std::thread::sleep(ms(10));
    }
    Cluster {
        network,
        wire,
        dirs,
        configs,
        disks,
        delays,
        ups,
    }
}

/// Collection `name` of the clients, created through Node `up`.
fn created(up: &Up, name: &str) -> Held {
    let began = Instant::now();
    loop {
        let body = decl(name).to_string();
        let created = runtime().block_on(call(&up.api, "POST", COLLECTIONS, &body));
        match created {
            (StatusCode::CREATED, _) => break,
            (StatusCode::SERVICE_UNAVAILABLE, _) if began.elapsed() < CATALOG_WITHIN => {}
            other => panic!("{name} is not created: {other:?}"),
        }
    }
    let catalog = up.coordinator.catalog();
    let collection = catalog.collection(1, name).unwrap().clone();
    Held {
        epoch: 0,
        collection: Arc::new(collection),
        paused: false,
        in_flight: 0,
    }
}

/// `nodes` Nodes ([`cluster`]), the two Collections of the clients and [`JOBS`] created.
fn set_up(seed: u64, nodes: usize) -> Arc<Sim> {
    let cluster = cluster(seed, nodes, 0, over_http2(seed, nodes));
    let ups = &cluster.ups;
    let held: Vec<Held> = NAMES.iter().map(|name| created(&ups[0], name)).collect();
    let began = Instant::now();
    loop {
        let mut body = decl(JOBS);
        body["fields"].as_object_mut().unwrap().remove("embedding");
        let created = runtime().block_on(call(&ups[0].api, "POST", COLLECTIONS, &body.to_string()));
        match created {
            (StatusCode::CREATED, _) => break,
            (StatusCode::SERVICE_UNAVAILABLE, _) if began.elapsed() < CATALOG_WITHIN => {}
            other => panic!("{JOBS} is not created: {other:?}"),
        }
    }
    let sim = Arc::new(sim_of(seed, cluster, held));
    for (coll, held) in lock(&sim.held).iter().enumerate() {
        sim.named(coll, held.epoch, &held.collection);
    }
    let jobs = jobs_collection(&sim).expect("created above");
    for at in 0..SHARDS {
        let label = format!("{JOBS} Shard {}", at + 1);
        lock(&sim.names).insert(jobs.identity(at), label);
    }
    sim
}

/// The run of seed `seed` over `cluster`, its clients' Collections `held`.
fn sim_of(seed: u64, cluster: Cluster, held: Vec<Held>) -> Sim {
    let Cluster {
        network,
        wire,
        dirs,
        configs,
        disks,
        delays,
        ups,
    } = cluster;
    let nodes = ups.len();
    let slots = (ups.into_iter().zip(delays))
        .map(|(up, probe_delay)| Slot {
            addr: up.coordinator.node_id().to_string(),
            up: Mutex::new(Some(up)),
            starts: AtomicU64::new(0),
            silent: AtomicBool::new(false),
            probe_delay,
        })
        .collect();
    Sim {
        seed,
        nodes,
        start: Instant::now(),
        wall: wall_ms(),
        lines: Mutex::default(),
        network,
        wire,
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
        placed_since: Mutex::default(),
        claim: Mutex::new(None),
        active: AtomicU64::new(0),
        fired: Mutex::default(),
        losses: Mutex::default(),
        pair_cuts: Mutex::default(),
        installs: AtomicU64::new(0),
        violations: Mutex::default(),
        reported: Mutex::default(),
        stop: AtomicBool::new(false),
        done: AtomicBool::new(false),
        aborted: AtomicBool::new(false),
        probes: Mutex::default(),
        rounds: Mutex::default(),
    }
}

/// [`JOBS`] as the Catalog of the first Node up holds it.
fn jobs_collection(sim: &Sim) -> Option<Collection> {
    let n = sim.up_from(0, None)?;
    let catalog = sim.slots[n].coordinator()?.0.catalog();
    catalog.collection(1, JOBS).cloned()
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
            Step::Stall(shard, which) => {
                workers.push(worker(s, move |s| s.stall_step(i, shard, which, until)));
            }
            Step::HoldView {
                shard,
                pick,
                visibility,
            } => {
                let held = move |s: &Arc<Sim>| s.hold_view_step(i, shard, pick, visibility, until);
                workers.push(worker(s, held));
            }
            Step::DelayProbes { shard, delay_ms } => {
                let delay = move |s: &Arc<Sim>| s.delay_probes_step(i, shard, delay_ms, until);
                workers.push(worker(s, delay));
            }
            Step::CutOffWithSearchOnly(shard) => {
                workers.push(worker(s, move |s| s.pair_step(i, shard, until)));
            }
            Step::Recreate(coll) => {
                workers.push(worker(s, move |s| s.recreate_step(i, coll)));
            }
            Step::Drain(n) => {
                workers.push(worker(s, move |s| s.drain_step(i, n)));
            }
            Step::Move { shard, pick } => {
                workers.push(worker(s, move |s| s.move_step(i, shard, pick)));
            }
            Step::Behind {
                shard,
                away,
                pick,
                interrupt,
            } => {
                let behind = move |s: &Arc<Sim>| s.behind_step(i, shard, away, pick, interrupt);
                workers.push(worker(s, behind));
            }
            Step::LoseState { shard, pick, what } => {
                workers.push(worker(s, move |s| s.lose_state_step(i, shard, pick, what)));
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
    /// Over HTTP/2, the marks of a Node gone that the Nodes made, and those they cleared.
    marks: Option<(u64, u64)>,
    searches: SearchFigures,
}

/// Seed `seed`'s run of `steps` steps; its Sim is in `running` while it runs, for the runner to
/// abort past its bound.
fn run_seed(seed: u64, steps: usize, nodes: usize, running: &Running) -> Report {
    let compactions = || global_telemetry().snapshot().counter(COMPACTION_RUNS, &[]);
    let compacted = compactions().unwrap_or(0);
    let sim = set_up(seed, nodes);
    *lock(running) = Some(Arc::clone(&sim));
    let plan = plan(seed, steps, nodes);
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
    let jobs = {
        let s = Arc::clone(&sim);
        std::thread::spawn(move || s.jobs())
    };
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
    // Its round's last call each sent until answered, its job waited for.
    if let Err(why) = join_within(jobs, JOB_WITHIN * 4 + ANSWER_WITHIN) {
        sim.fatal(format!("the Delete job client's last round {why}"));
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
    for n in 0..sim.nodes {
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
    check_jobs(sim);
    check_gets(sim);
    check_searches(sim);
    check_answered(sim);
    check_marks(sim);
}

/// A Node marked gone by another, or its mark cleared, as the other logged it.
struct Mark {
    at: Instant,
    /// The Node that marked it, and which of its starts.
    by: (usize, u32),
    of: usize,
    gone: bool,
}

/// The marks of `sim`'s Nodes, in the order they were made and cleared: each Node's process logs its
/// own, on threads that bear its name ([`process_name`]).
fn marks(sim: &Sim) -> Vec<Mark> {
    let threads = format!("s{}-n", sim.seed);
    let read = |(at, line): &(Instant, String)| {
        let gone = line.contains(": a Node is gone: ");
        if !gone && !line.contains(": a Node gone is back: ") {
            return None;
        }
        let of = sim.slots.iter().position(|s| line.contains(&s.addr))?;
        let by = line
            .split_whitespace()
            .find_map(|w| w.strip_prefix(&threads));
        let (n, start) = by?.split_once('.')?;
        let by = (n.parse().ok()?, start.parse().ok()?);
        let at = *at;
        Some(Mark { at, by, of, gone })
    };
    lock(&LOGGED).iter().filter_map(read).collect()
}

/// Over HTTP/2, the faults healed and every Node up: no Node is marked gone still
/// [`MARKS_CLEAR_WITHIN`] later; and each marked gone all along had sent the one that marked it
/// nothing that arrived for [`wire::SILENT`], on the connections that one made, or something was
/// under way on one as long.
fn check_marks(sim: &Arc<Sim>) {
    let Some(wire) = &sim.wire else {
        return;
    };
    let began = Instant::now();
    let marks = loop {
        let marks = marks(sim);
        // Counted, as one made and cleared within a moment may be logged in the other order.
        let mut left = BTreeMap::<_, i64>::new();
        for m in &marks {
            *left.entry((m.by, m.of)).or_default() += if m.gone { 1 } else { -1 };
        }
        // Those a process since ended made went with it.
        let up =
            |(n, start): (usize, u32)| sim.slots[n].coordinator().is_some_and(|u| u.1 == start);
        left.retain(|(by, _), gone| *gone > 0 && up(*by));
        if left.is_empty() {
            break marks;
        }
        if began.elapsed() > MARKS_CLEAR_WITHIN {
            for ((by, start), of) in left.into_keys() {
                sim.violation(format!(
                    "n{of} is marked gone by n{by} (start {start}) {MARKS_CLEAR_WITHIN:?} after every other check, the faults healed before them"
                ));
            }
            break marks;
        }
        std::thread::sleep(ms(20));
    };
    for m in marks.iter().filter(|m| m.gone) {
        let ((by, start), of) = (m.by, m.of);
        let (silence, heard) = wire.silence(&sim.slots[by].addr, &sim.slots[of].addr, m.at);
        if silence < wire::SILENT {
            let at = m.at.saturating_duration_since(sim.start).as_secs_f64();
            sim.violation(format!(
                "n{of} was marked gone by n{by} (start {start}) at {at:.3}s, silent to it, or something under way between them, for {silence:?} at most: n{by} was brought something of it {heard} times in the 7 s before"
            ));
        }
    }
}

/// Of the writes, at least [`MIN_ANSWERED`] acknowledged, and of the gets as many answered (200
/// or 404), and of each Shard's (each Collection's Shard, over its incarnations) at least
/// [`MIN_SHARD_ANSWERED`] once it took [`MIN_SHARD_GETS`]; of the searches under each policy, at
/// least [`min_searches_answered`] once it sent [`MIN_POLICY_SEARCHES`]: a run whose clients'
/// operations mostly fail tells little, and a Node refusing every search passes no judge.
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
    let mut by_policy: BTreeMap<&'static str, (usize, usize)> = BTreeMap::new();
    // Not those through a Primary Replica cut off with its Search-only Replica, refused by design.
    for s in history.searches.iter().filter(|s| s.client < PAIR_CLIENTS) {
        let (answered, sent) = by_policy.entry(policy(&s.ask)).or_default();
        *answered += matches!(s.found, Found::Answered { .. }) as usize;
        *sent += 1;
    }
    for (policy, (answered, sent)) in by_policy {
        if sent >= MIN_POLICY_SEARCHES && part(answered, sent) < min_searches_answered(policy) {
            few.push(format!(
                "{answered} of {sent} searches answered under {policy}"
            ));
        }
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
    for n in 0..sim.nodes {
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

/// thoth-ng-5eyq.26.12: each Delete job the job client saw completed ([`Sim::jobs`]) holds
/// completed on every Replica of [`JOBS`], once its Shards' Replicas settle, each Shard's alike
/// and its matches counted once over its Shards; and every Replica holds of the job's round the
/// document put again after its cut and the other year's, and no other.
fn check_jobs(sim: &Arc<Sim>) {
    use thoth_engine::manifest::DeleteJobState;
    let Some(c) = jobs_collection(sim) else {
        return sim.violation(format!("no Node up holds {JOBS}"));
    };
    let rounds = lock(&sim.rounds).clone();
    sim.line(format!(
        "{JOBS}: {} Delete job rounds completed",
        rounds.len()
    ));
    for at in 0..SHARDS {
        let identity = c.identity(at);
        let placed = c.shards[at].replicas().len();
        let state = |r: &Replica, id: u64| {
            let shard = r.shard()?;
            let status = shard.pin().manifest().visibility.delete_job(id)?;
            (status.state == DeleteJobState::Completed).then_some(status.resolved)
        };
        let began = Instant::now();
        let settled = loop {
            let rs = replicas_of(sim, identity);
            let applied: BTreeSet<_> = (rs.iter())
                .map(|(_, r)| r.raft().metrics().borrow_watched().last_applied)
                .collect();
            // Each round's job completed in each Replica's manifest: its Visibility generation
            // consumed the job's records.
            let consumed = (rs.iter()).all(|(_, r)| {
                let id = |j: &JobRound| u64::from_str_radix(&j.job, 16).unwrap_or_default();
                rounds.iter().all(|j| state(r, id(j)).is_some())
            });
            if rs.len() == placed && applied.len() == 1 && consumed {
                break rs;
            }
            if began.elapsed() > SETTLE_WITHIN || sim.aborted() {
                let nodes: Vec<usize> = rs.iter().map(|(n, _)| *n).collect();
                return sim.violation(format!("{JOBS} Shard {}'s Replicas, on {nodes:?} of {placed}, do not settle with each Delete job completed within {SETTLE_WITHIN:?}: applied {applied:?}", at + 1));
            }
            std::thread::sleep(ms(50));
        };
        for j in &rounds {
            let id = u64::from_str_radix(&j.job, 16).unwrap_or_default();
            let counts: BTreeSet<Option<u64>> = (settled.iter())
                .map(|(_, r)| state(r, id).flatten())
                .collect();
            if counts.len() != 1 {
                sim.violation(format!(
                    "{JOBS} Shard {}'s Replicas count Delete job {} of round {} unlike: {counts:?}",
                    at + 1,
                    j.job,
                    j.round
                ));
            }
        }
    }
    for j in &rounds {
        let id = u64::from_str_radix(&j.job, 16).unwrap_or_default();
        let mut counted = 0;
        for at in 0..SHARDS {
            let r = replicas_of(sim, c.identity(at)).into_iter().next();
            let shard = r.and_then(|(_, r)| r.shard());
            let status = shard.and_then(|s| s.pin().manifest().visibility.delete_job(id));
            counted += status.and_then(|s| s.resolved).unwrap_or_default();
        }
        if counted != JOB_MATCHES {
            sim.violation(format!("{JOBS}'s Delete job {} of round {} counts {counted} over its Shards, not {JOB_MATCHES}", j.job, j.round));
        }
        let keys = (0..JOB_MATCHES).map(|i| (format!("r{}-m{i}", j.round), i == 0));
        for (key, kept) in keys.chain([(format!("r{}-o", j.round), true)]) {
            let identity = c.identity(c.shard_of(key.as_bytes()));
            for (n, r) in replicas_of(sim, identity) {
                let held = r
                    .shard()
                    .map(|s| s.get(key.as_bytes()).map(|r| r.is_some()));
                if !matches!(held, Some(Ok(h)) if h == kept) {
                    sim.violation(format!("{JOBS}'s Replica on n{n}, Delete job {} of round {} completed, holds {key}: {held:?}", j.job, j.round));
                }
            }
        }
    }
}

/// Each running Replica of Shard `identity`, by its Node.
fn replicas_of(sim: &Sim, identity: ShardIdentity) -> Vec<(usize, Arc<Replica>)> {
    (0..sim.nodes)
        .filter_map(|n| {
            let (coordinator, _) = sim.slots[n].coordinator()?;
            let running = coordinator.groups().running_replicas();
            let (_, r) = running.into_iter().find(|(i, _)| *i == identity)?;
            Some((n, r))
        })
        .collect()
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
        let placed = collection.shards[at].replicas().len();
        let replicas = || -> Vec<(usize, u32, Arc<thoth_replication::group::Replica>)> {
            (0..sim.nodes)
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
                if rs.len() == placed && held && states.iter().all(|s| *s == states[0]) {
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
            // The revisions the writes left live in the Shard, by Seq: the put of each.
            let mut live: BTreeMap<u64, &Write> = BTreeMap::new();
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
                if let (Some(seq), Some((_, w))) = (expected, last) {
                    live.insert(seq, w);
                }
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
            for (n, _, _) in &replicas {
                found.extend(
                    read_alike(sim, *n, (identity, collection), &live)
                        .map(|why| format!("{label} on n{n}: {why}")),
                );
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

/// Whether Node `n`'s Replica of Shard `identity` of `collection`, settled, shows through its
/// view every revision whose Seq `live` holds, and no other, once its Segments and its
/// Visibility generation cover all it applied, within [`SETTLE_WITHIN`]; and its own indexes
/// find them: its text index each word in the titles holding it, its vector index, searched
/// exactly, each at the distance its put's vector lies. So a Replica no client search reaches,
/// one that installed a Shard snapshot among them, is judged too. Why not, if not.
fn read_alike(
    sim: &Arc<Sim>,
    n: usize,
    (identity, collection): (ShardIdentity, &Collection),
    live: &BTreeMap<u64, &Write>,
) -> Option<String> {
    let began = Instant::now();
    let names = collection.field_names();
    let id = |name: &str| (names.iter().position(|n| n == name)).map(|i| i as u16);
    let (Some(title), Some(embedding)) = (id("title"), id("embedding")) else {
        return Some(format!(
            "its field dictionary names no title or embedding: {names:?}"
        ));
    };
    let seqs: BTreeSet<u64> = live.keys().copied().collect();
    let titled = |w: &Write, word: &str| {
        (w.fields.as_ref().and_then(|f| f["title"].as_str()))
            .is_some_and(|t| t.split_whitespace().any(|t| t == word))
    };
    let at = [0.5_f32; DIMS];
    let distance = |w: &Write| -> f32 {
        let v = vector_of(&w.op_id);
        v.iter().zip(&at).map(|(a, b)| (a - b) * (a - b)).sum()
    };
    'settle: loop {
        let (coordinator, _) = sim.slots[n].coordinator()?;
        let hosts = coordinator.replicas(Uuid::from_u128(identity.collection_id));
        let Some(host) = hosts.into_iter().find(|h| h.identity == identity) else {
            return Some("its Replica holds no Shard open to search".to_owned());
        };
        let search = |text, vector| {
            let clauses = thoth_server::shard_ops::Clauses {
                text,
                vector,
                filter: None,
                rescore: None,
                top_k: 10_000,
                active: None,
            };
            thoth_server::shard_ops::search_clauses(&host, clauses, true, None).map(|(_, l)| l)
        };
        let lists = match search(None, None) {
            Ok(lists) => lists,
            Err(e) => return Some(format!("a search of every document fails: {e:?}")),
        };
        let f = lists.freshness;
        let covered = f.indexed_seq >= f.committed_seq && f.visibility_seq >= f.committed_seq;
        if covered {
            let shown: BTreeSet<u64> = (lists.unscored.unwrap_or_default().iter())
                .map(|k| k.put_seq)
                .collect();
            let through = f.committed_seq;
            let differ = |what: String, want: &BTreeSet<u64>, got: &BTreeSet<u64>| {
                let missing: Vec<_> = want.difference(got).collect();
                let extra: Vec<_> = got.difference(want).collect();
                format!("{what}, through Seq {through}, other revisions than the writes left live: missing Seqs {missing:?}, past them {extra:?}")
            };
            if shown != seqs {
                return Some(differ("its view shows".into(), &seqs, &shown));
            }
            for word in WORDS {
                let text = thoth_engine::search::TextQuery {
                    text: word.to_owned(),
                    fields: vec![thoth_engine::search::FieldBoost {
                        field_id: title,
                        boost: 1.0,
                    }],
                };
                let lists = match search(Some(text), None) {
                    Ok(lists) => lists,
                    Err(e) => return Some(format!("a text search of {word:?} fails: {e:?}")),
                };
                if lists.freshness.committed_seq != through {
                    continue 'settle;
                }
                let found: BTreeSet<u64> = (lists.text.unwrap_or_default().iter())
                    .map(|(k, _)| k.put_seq)
                    .collect();
                let want: BTreeSet<u64> = (live.iter())
                    .filter(|(_, w)| titled(w, word))
                    .map(|(seq, _)| *seq)
                    .collect();
                if found != want || lists.incomplete {
                    let what = format!(
                        "its text index finds {word:?} (cut short: {}) in",
                        lists.incomplete
                    );
                    return Some(differ(what, &want, &found));
                }
            }
            let lists = match search(None, Some((embedding, at.to_vec(), None))) {
                Ok(lists) => lists,
                Err(e) => return Some(format!("a vector search fails: {e:?}")),
            };
            if lists.freshness.committed_seq != through {
                continue 'settle;
            }
            let found: BTreeMap<u64, f32> = (lists.vector.unwrap_or_default().iter())
                .map(|(k, d)| (k.put_seq, *d))
                .collect();
            let keys: BTreeSet<u64> = found.keys().copied().collect();
            if keys != seqs || lists.incomplete {
                let what = format!("its vector index (cut short: {}) finds", lists.incomplete);
                return Some(differ(what, &seqs, &keys));
            }
            let off: Vec<String> = (found.iter())
                .filter(|(seq, d)| {
                    let want = distance(live[*seq]);
                    (**d - want).abs() > 1e-3 * want.max(1.0)
                })
                .map(|(seq, d)| format!("Seq {seq} at {d}, not {}", distance(live[seq])))
                .collect();
            return (!off.is_empty()).then(|| {
                format!("its vector index, through Seq {through}, finds revisions at other distances than their puts' vectors lie: {}", off.join(", "))
            });
        }
        if began.elapsed() > SETTLE_WITHIN || sim.aborted() {
            return Some(format!(
                "its view does not cover what it applied within {SETTLE_WITHIN:?}: {f:?}"
            ));
        }
        std::thread::sleep(ms(50));
    }
}

/// Every search answered what the writes allow ([`judge_searches`]).
fn check_searches(sim: &Arc<Sim>) {
    let history = lock(&sim.history);
    let cuts = lock(&sim.pair_cuts).clone();
    let (violations, _) = judge_searches(&history, &cuts);
    drop(history);
    for violation in violations {
        sim.violation(violation);
    }
}

/// What the searches came to beside what [`judge_searches`] judges: the figures of criterion 8
/// of thoth-ng-5eyq.14. Those through a cut-off pair count only in [`Self::pair`],
/// [`Self::complete`] and [`Self::pinned`].
#[derive(Default, Clone)]
struct SearchFigures {
    /// By policy: the searches answered, refused, and failed (unanswered, or their Node down),
    /// but those through a cut-off pair ([`Self::pair`]).
    policies: BTreeMap<&'static str, (u64, u64, u64)>,
    /// The Shards answers under `allow_partial` left out, of the Shards they could answer.
    left_out: (u64, u64),
    /// The Shards answered flagged, of those answered under `allow_stale`.
    flagged: (u64, u64),
    /// Each run of one Shard's answers flagged, under `allow_stale`, in the order searches were
    /// sent: its answers, and from the first sent to the last answered.
    runs: Vec<(u64, Duration)>,
    /// Of each Shard answered that missed a write acknowledged before its search was sent, the
    /// age of the oldest it missed as the search was sent: answered unflagged, and flagged.
    missed: (Vec<Duration>, Vec<Duration>),
    /// Of the searches through a Node cut off with a Shard's Primary Replica and its Search-only
    /// Replica, sent [`PAIR_STALE_AFTER`] past the cut and answered before it ended: refused,
    /// answered without that Shard, answered with it flagged, and with it unflagged (each a
    /// violation); and sent then but answered once it ended, not judged; by policy.
    pair: BTreeMap<&'static str, [u64; 5]>,
    /// The cuts of a Primary Replica with its Search-only Replica one of whose searches was
    /// judged, of those that ended.
    pair_cuts: (u64, u64),
    /// The answers not cut short, whose every revision the view shows is judged a hit, of
    /// those answered.
    complete: (u64, u64),
    /// The Shards answered by the routing Node's own Replica through one pinned view, of those
    /// answered: the others fetch by DocKey through a new view.
    pinned: (u64, u64),
}

impl SearchFigures {
    fn add(&mut self, other: &SearchFigures) {
        for (policy, (a, r, f)) in &other.policies {
            let p = self.policies.entry(policy).or_default();
            *p = (p.0 + a, p.1 + r, p.2 + f);
        }
        self.left_out = (
            self.left_out.0 + other.left_out.0,
            self.left_out.1 + other.left_out.1,
        );
        self.flagged = (
            self.flagged.0 + other.flagged.0,
            self.flagged.1 + other.flagged.1,
        );
        self.runs.extend(&other.runs);
        self.missed.0.extend(&other.missed.0);
        self.missed.1.extend(&other.missed.1);
        for (policy, counts) in &other.pair {
            let p = self.pair.entry(policy).or_default();
            (0..5).for_each(|k| p[k] += counts[k]);
        }
        self.pair_cuts = (
            self.pair_cuts.0 + other.pair_cuts.0,
            self.pair_cuts.1 + other.pair_cuts.1,
        );
        self.complete = (
            self.complete.0 + other.complete.0,
            self.complete.1 + other.complete.1,
        );
        self.pinned = (
            self.pinned.0 + other.pinned.0,
            self.pinned.1 + other.pinned.1,
        );
    }

    fn text(&self) -> String {
        let policies: Vec<String> = (self.policies.iter())
            .map(|(policy, (a, r, f))| {
                let refused = 100.0 * *r as f64 / (a + r).max(1) as f64;
                format!("{policy} {a} answered, {r} refused ({refused:.1}% of those answered or refused), {f} failed")
            })
            .collect();
        let longest = self.runs.iter().map(|(n, _)| *n).max().unwrap_or(0);
        let longest_for = self.runs.iter().map(|(_, d)| *d).max().unwrap_or_default();
        let pair: Vec<String> = (self.pair.iter())
            .map(|(policy, [refused, left_out, flagged, unflagged, after])| {
                format!("{policy}: refused {refused}, left out {left_out}, flagged {flagged}, unflagged {unflagged} (answered once the cut ended, not judged: {after})")
            })
            .collect();
        format!(
            "  searches: {}; {} of {} answers not cut short, each revision their views show judged a hit; {} of {} Shards answered through one pinned view by the routing Node's own Replica\n  {} of {} Shards left out under allow_partial; {} of {} Shards answered flagged under allow_stale, in {} runs of flagged answers per Shard (longest {longest} answers, longest {longest_for:?} from first sent to last answered)\n  writes acknowledged before a search was sent that its Shard's answer missed, by the oldest one's age: unflagged {}; flagged {}\n  searches through a Primary Replica cut off with its Search-only Replica, past the bound, its Shard by policy: {}; {} of {} cuts judged a search\n",
            policies.join("; "),
            self.complete.0,
            self.complete.1,
            self.pinned.0,
            self.pinned.1,
            self.left_out.0,
            self.left_out.1,
            self.flagged.0,
            self.flagged.1,
            self.runs.len(),
            spread(self.missed.0.clone()),
            spread(self.missed.1.clone()),
            pair.join("; "),
            self.pair_cuts.0,
            self.pair_cuts.1,
        )
    }
}

fn policy(ask: &Ask) -> &'static str {
    match (ask.partial, ask.stale) {
        (false, false) => "default",
        (true, false) => "allow_partial",
        (false, true) => "allow_stale",
        (true, true) => "allow_partial and allow_stale",
    }
}

/// What `history`'s searches answered that its writes do not allow, and their figures. Of each
/// Shard an answer holds, read through the view its `freshness` reports:
/// - each hit is a put committed at its Seq before the search was answered, under its key, with
///   the fields it stored, answering the search's clauses; its Seq indexed, and no later write to
///   its key within the view's Visibility generation a delete or an indexed put;
/// - unless the answer is cut short, each revision the view shows answering the clauses is a hit;
///   or, fetched by DocKey through a new view (a Replica on another Node), was written again
///   before the answer, and its Put compacted away by then;
/// - answered unflagged, the view covers every write to the Shard acknowledged more than the
///   Freshness bound before the search was sent (RS9): one it misses is a stale read;
///   flagged, what it misses is counted, not judged (RS10).
///
/// And a search through a Node cut off with a Shard's Primary Replica and its Search-only
/// Replica, sent [`PAIR_STALE_AFTER`] past the cut and answered before it ended, answers that
/// Shard refused, left out or flagged: neither Replica may hold a Confirmation that young.
fn judge_searches(history: &History, pair_cuts: &[PairCut]) -> (Vec<String>, SearchFigures) {
    let mut violations = Vec::new();
    let mut figures = SearchFigures::default();
    // Each incarnation's Shard, by its id: its committed writes by Seq.
    type Of = (usize, u32, u32);
    let mut by_seq: HashMap<Of, BTreeMap<u64, &Write>> = HashMap::new();
    // Each incarnation's key: the Seqs its writes committed at.
    let mut by_key: HashMap<(usize, u32, &str), BTreeSet<u64>> = HashMap::new();
    for w in &history.writes {
        let Some((shard, seq)) = w.committed else {
            continue;
        };
        (by_seq.entry((w.coll, w.epoch, shard)).or_default()).insert(seq, w);
        (by_key.entry((w.coll, w.epoch, w.key.as_str())).or_default()).insert(seq);
    }
    let committed_by = |w: &Write, s: &Search| match w.committed_at {
        Some(at) => at <= s.answered_wall,
        None => w.sent() <= s.answered,
    };
    let mut searches: Vec<&Search> = history.searches.iter().collect();
    searches.sort_by_key(|s| s.sent);
    // Each incarnation's Shard: its run of flagged answers under way.
    let mut runs: HashMap<Of, (u64, Duration, Duration)> = HashMap::new();
    for s in searches {
        // Those through a cut-off pair are judged as any other, counted on their own
        // ([`SearchFigures::pair`]).
        let general = s.client < PAIR_CLIENTS;
        let mut ignored = (0, 0, 0);
        let counts = match general {
            true => figures.policies.entry(policy(&s.ask)).or_default(),
            false => &mut ignored,
        };
        let (hits, parts, incomplete) = match &s.found {
            Found::Answered {
                hits,
                parts,
                incomplete,
            } => {
                counts.0 += 1;
                figures.complete.0 += !*incomplete as u64;
                figures.complete.1 += 1;
                (hits, parts, *incomplete)
            }
            Found::Refused(_) => {
                counts.1 += 1;
                continue;
            }
            Found::Failed(_) => {
                counts.2 += 1;
                continue;
            }
        };
        if s.ask.partial && general {
            figures.left_out.0 += (SHARDS - parts.len()) as u64;
            figures.left_out.1 += SHARDS as u64;
        }
        let mut found = Vec::new();
        for part in parts {
            figures.pinned.0 += part.pinned as u64;
            figures.pinned.1 += 1;
            let of = (s.coll, s.epoch, part.shard);
            let writes = by_seq.get(&of);
            let all = || writes.into_iter().flat_map(|w| w.iter());
            let later = |key: &str, seq: u64| {
                let seqs = by_key.get(&(s.coll, s.epoch, key));
                seqs.and_then(|seqs| seqs.range(seq + 1..).next().copied())
            };
            // The write that hides the revision of `key` at `seq` from the view: the first
            // later one to its key within its Visibility generation that is a delete or a put its
            // Segments cover. A put they do not cover yet kills it only once they do, so that a
            // key never drops out of search while its new revision is unindexed; and a delete or
            // a covered put kills the key's revision and each one whose kill waited, before it,
            // on a put not covered (the visibility module's `supersede`).
            let killer = |key: &str, seq: u64| {
                let seqs = by_key.get(&(s.coll, s.epoch, key))?;
                let within = seqs.range(seq + 1..).take_while(|l| **l <= part.visible);
                within.copied().find(|l| {
                    let deletes =
                        (writes.and_then(|w| w.get(l))).is_some_and(|w| w.fields.is_none());
                    *l <= part.indexed || deletes
                })
            };
            let shown: Vec<&Hit> = hits.iter().filter(|h| h.shard == part.shard).collect();
            for hit in &shown {
                let why = match writes.and_then(|w| w.get(&hit.seq)) {
                    None => Some("no write committed at its Seq".to_owned()),
                    Some(w) if w.key != hit.pk || w.fields.as_ref() != Some(&hit.fields) => {
                        Some(format!("other than {} wrote", w.describe()))
                    }
                    Some(w) if !committed_by(w, s) => {
                        Some(format!("{}, committed after it was answered", w.describe()))
                    }
                    Some(_) if !s.ask.matches(&hit.fields) => Some("not what it asks".into()),
                    Some(_) if hit.seq > part.indexed => Some("past its view's indexed Seq".into()),
                    Some(_) => (killer(&hit.pk, hit.seq))
                        .map(|l| format!("deleted, or written again and indexed, at Seq {l}, within its view's Visibility generation")),
                };
                if let Some(why) = why {
                    found.push(format!(
                        "its hit {}@{}:{} reads {why}",
                        hit.pk, hit.shard, hit.seq
                    ));
                }
            }
            if !incomplete {
                for (seq, w) in all() {
                    let shows = *seq <= part.indexed
                        && (w.fields.as_ref()).is_some_and(|f| s.ask.matches(f));
                    let killed = killer(&w.key, *seq).is_some();
                    // Through one pinned view, a revision is gone before its view's Visibility
                    // generation kills it only once compaction drops its Put: deleted, or
                    // written again by a put the Segments cover, as the PK directory says
                    // (`thoth_engine::log::compaction`), never for a put they do not cover yet.
                    // Fetched by DocKey through a new view, one whose next write committed before
                    // the answer may have been compacted away since the clauses round. Dead alone,
                    // it is a hit all the same (thoth-ng-5eyq.119): `tests/routing.rs` judges that,
                    // as an answer does not say which of the two a missing one was.
                    // shortcut: by DocKey, excused by any such write, as the answer reports the
                    // clauses round's view, not the fetch's; narrow it to the writes the fetch's
                    // view covers once an answer reports that view
                    let gone = |l: &u64| {
                        let w = writes.and_then(|w| w.get(l));
                        let early = !part.pinned || *l <= part.indexed;
                        w.is_some_and(|w| committed_by(w, s) && (early || w.fields.is_none()))
                    };
                    let dropped = match part.pinned {
                        true => (by_key.get(&(s.coll, s.epoch, w.key.as_str())))
                            .is_some_and(|seqs| seqs.range(*seq + 1..).any(gone)),
                        false => later(&w.key, *seq).as_ref().is_some_and(gone),
                    };
                    if shows && !killed && !dropped && !shown.iter().any(|h| h.seq == *seq) {
                        found.push(format!(
                            "its view shows {}, not among its hits",
                            w.describe()
                        ));
                    }
                }
            }
            let missed = (all())
                .filter_map(|(seq, w)| {
                    let (_, _, acked) = w.acked()?;
                    (acked < s.sent && *seq > part.covered()).then(|| (s.sent - acked, w))
                })
                .max_by_key(|(age, _)| *age);
            if let Some((age, w)) = missed {
                match part.flagged {
                    _ if !general => {}
                    None => figures.missed.0.push(age),
                    Some(_) => figures.missed.1.push(age),
                }
                if part.flagged.is_none() && age > BOUND {
                    found.push(format!(
                        "stale-read: its Shard {} unflagged, its view covering Seq {}, misses {}, acknowledged {age:?} before the search was sent",
                        part.shard,
                        part.covered(),
                        w.describe()
                    ));
                }
            }
            if s.ask.stale && general {
                figures.flagged.1 += 1;
                match part.flagged {
                    Some(_) => {
                        figures.flagged.0 += 1;
                        let run = runs.entry(of).or_insert((0, s.sent, s.answered));
                        run.0 += 1;
                        run.2 = run.2.max(s.answered);
                    }
                    None => {
                        if let Some((n, from, to)) = runs.remove(&of) {
                            figures.runs.push((n, to - from));
                        }
                    }
                }
            }
        }
        if !found.is_empty() {
            violations.push(format!("{}: {}", s.describe(), found.join("; ")));
        }
    }
    (figures.runs).extend(runs.into_values().map(|(n, from, to)| (n, to - from)));
    for cut in pair_cuts {
        let Some(until) = cut.until else {
            violations.push(format!(
                "step {}'s cut of n{} and n{} at {:.3}s never ended: its searches are not judged",
                cut.step,
                cut.nodes[0],
                cut.nodes[1],
                cut.from.as_secs_f64()
            ));
            continue;
        };
        figures.pair_cuts.1 += 1;
        let mut judged = false;
        for s in &history.searches {
            let through = cut.nodes.contains(&s.node)
                && (s.coll, s.epoch) == cut.of
                && s.sent >= cut.from + PAIR_STALE_AFTER
                && s.sent < until;
            if !through {
                continue;
            }
            let counts = figures.pair.entry(policy(&s.ask)).or_default();
            if s.answered > until {
                counts[4] += 1;
                continue;
            }
            judged |= !matches!(s.found, Found::Failed(_));
            let part = match &s.found {
                Found::Answered { parts, .. } => parts.iter().find(|p| p.shard == cut.shard),
                Found::Refused(_) => {
                    counts[0] += 1;
                    continue;
                }
                Found::Failed(_) => continue,
            };
            match part {
                None => counts[1] += 1,
                Some(p) if p.flagged.is_some() => counts[2] += 1,
                Some(p) => {
                    counts[3] += 1;
                    violations.push(format!(
                        "stale-read: step {}'s cut of n{} and n{} at {:.3}s: {} answered its Shard {} unflagged, by {:?}",
                        cut.step,
                        cut.nodes[0],
                        cut.nodes[1],
                        cut.from.as_secs_f64(),
                        s.describe(),
                        p.shard,
                        p.replica
                    ));
                }
            }
        }
        figures.pair_cuts.0 += judged as u64;
    }
    (violations, figures)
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
    let network = network_name(sim.wire.is_some());
    let marks = sim.wire.as_ref().map(|_| {
        let (made, cleared): (Vec<Mark>, Vec<Mark>) = marks(sim).into_iter().partition(|m| m.gone);
        (made.len() as u64, cleared.len() as u64)
    });
    let marked = marks.map_or_else(String::new, |(made, cleared)| {
        format!("{made} marks of a Node gone, {cleared} cleared, ")
    });
    let mut text = format!(
        "seed {} ({network}): {writes} writes ({acked} acknowledged), {gets} gets ({read} answered; {cut_off} through a Node cut off, {cut_off_read} answered while it was), {} Primary Replicas lost, {installs} Shard snapshots installed, {marked}{compacted} compaction runs, {} violations\n",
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
    let (_, searches) = judge_searches(&history, &lock(&sim.pair_cuts));
    text += &searches.text();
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
    ops.extend(history.searches.iter().map(|q| (q.sent, q.describe())));
    ops.sort_by_key(|(at, _)| *at);
    for (_, op) in ops {
        log += &format!("  {op}\n");
    }
    if failed {
        text += &format!(
            "replay the plan: THOTH_CLUSTER_SIM_SEED={} THOTH_CLUSTER_SIM_NETWORK={network} cargo test -p thoth-server --test cluster_simulation -- --nocapture\n",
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
                .chain((0..40).map(|k| format!("c{k}")))
            {
                let named = format!("{name}.");
                if !violations
                    .iter()
                    // A write names its key " k3 ", a hit "k3@" before its Shard and Seq.
                    .any(|v| {
                        v.contains(&named)
                            && (v.contains(&format!(" {key} ")) || v.contains(&format!(" {key}@")))
                    })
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
        marks,
        searches,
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
    // The marks of Nodes gone are read from it ([`marks`]).
    let directives = format!("{directives},thoth_server::transport=info");
    let filter = thoth_server::log_filter(Some(&directives)).unwrap();
    let lines = (tracing_subscriber::fmt::layer())
        .with_ansi(false)
        .with_thread_names(true)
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
            searches: Vec::new(),
        })
    };
    assert!(judged(s(21)).is_empty(), "{:?}", judged(s(21)));
    let late = judged(s(60));
    assert!(
        late.len() == 1 && late[0].contains("nothing, with no delete"),
        "{late:?}"
    );
}

/// The checker's own test: a put of `k0` at Seq 10, indexed, then one at Seq 20, committed and
/// visible but not indexed, and a search answered without `k0`. Through the routing Node's own
/// Replica, one pinned view from the clauses to the fetch, `k0` at Seq 10 may not drop out (its
/// new Revision unindexed, it stays visible): a violation. Fetched by DocKey through a new view,
/// Seq 10 may have died since the clauses round: no violation. With a delete at Seq 20 instead,
/// committed past the view's Visibility generation, compaction may have dropped Seq 10's Put
/// from the pinned view too: no violation.
#[test]
fn a_revision_missing_from_a_pinned_view_is_excused_by_no_later_unindexed_put() {
    let s = Duration::from_secs;
    let write = |seq: u64, fields: Option<Value>| Write {
        client: 0,
        coll: 0,
        epoch: 0,
        key: "k0".into(),
        op_id: format!("w{seq}"),
        fields,
        attempts: vec![Attempt {
            node: 0,
            sent: s(seq),
            answered: s(seq) + ms(100),
            outcome: Outcome::Acked { shard: 1, seq },
        }],
        committed: Some((1, seq)),
        committed_at: Some(s(seq)),
    };
    let red = Some(json!({ "title": "red" }));
    let judged = |pinned, then: Option<Value>| {
        let part = Part {
            shard: 1,
            replica: Some("n0".into()),
            age_ms: Some(100),
            applied: 20,
            indexed: 10,
            visible: 15,
            flagged: None,
            pinned,
        };
        let search = Search {
            client: 1,
            coll: 0,
            epoch: 0,
            node: 0,
            sent: s(21),
            answered: s(21) + ms(50),
            answered_wall: s(21) + ms(50),
            ask: Ask {
                query: Query::Text(0),
                partial: false,
                stale: false,
            },
            found: Found::Answered {
                hits: Vec::new(),
                parts: vec![part],
                incomplete: false,
            },
        };
        let history = History {
            writes: vec![write(10, red.clone()), write(20, then)],
            gets: Vec::new(),
            searches: vec![search],
        };
        judge_searches(&history, &[]).0
    };
    let pinned = judged(true, red.clone());
    assert!(
        pinned.len() == 1 && pinned[0].contains("not among its hits"),
        "{pinned:?}"
    );
    for (pinned, then) in [(false, red.clone()), (true, None), (false, None)] {
        let found = judged(pinned, then.clone());
        assert!(found.is_empty(), "{pinned} {then:?}: {found:?}");
    }
}

/// thoth-ng-5eyq.26.7: some seeds' plans drain a Node, each with no other drain, no Node kept
/// away and no recreate beginning for [`DRAIN_HOLD`] after it; Nodes go down, a Primary Replica's
/// among them, and the network is cut during some.
#[test]
fn a_drain_is_planned_with_no_replica_kept_away_and_no_recreate_while_nodes_go_down_and_cuts_hold()
{
    let (mut drains, mut downs, mut primaries, mut cuts) = (Vec::new(), 0, 0, 0);
    for seed in 1..=100 {
        let plan = plan(seed, 40, NODES);
        for d in plan.iter().filter(|p| matches!(p.step, Step::Drain(_))) {
            drains.push(seed);
            let within = |p: &&Planned| p.at > d.at && p.at < d.at + DRAIN_HOLD;
            let overlapping = (plan.iter().filter(within)).find(|p| {
                matches!(
                    p.step,
                    Step::Drain(_)
                        | Step::Behind { .. }
                        | Step::LoseState { .. }
                        | Step::Recreate(_)
                )
            });
            assert!(overlapping.is_none(), "seed {seed}: {overlapping:?}");
            let down = |p: &&Planned| matches!(p.step, Step::Down(..));
            let primary = |p: &&Planned| matches!(p.step, Step::Down(_, Target::PrimaryOf(_)));
            downs += plan.iter().filter(within).filter(down).count();
            primaries += plan.iter().filter(within).filter(primary).count();
            cuts += (plan.iter().filter(within))
                .filter(|p| p.step.network())
                .count();
        }
    }
    assert!(drains.len() >= 10, "{drains:?}");
    assert!(
        primaries >= 10 && downs > primaries && cuts >= 10,
        "{downs} {primaries} {cuts}"
    );
}

/// thoth-ng-5eyq.26.7: some seeds' plans move a Replica, each with no drain, no other Move, no
/// Node kept away and no recreate beginning for [`DRAIN_HOLD`] after it, Nodes going down and the
/// network cut during some; on four Nodes only Data Replicas, on five the Search-only Replica too.
#[test]
fn a_move_is_planned_with_no_drain_and_no_recreate_while_nodes_go_down_and_cuts_hold() {
    for (nodes, picks) in [(NODES, 2), (FIVE_VOTERS, 3)] {
        let (mut moves, mut downs, mut cuts, mut picked) = (0, 0, 0, BTreeSet::new());
        for seed in 1..=150 {
            let plan = plan(seed, 40, nodes);
            for m in plan.iter() {
                let Step::Move { pick, .. } = m.step else {
                    continue;
                };
                moves += 1;
                picked.insert(pick);
                let within = |p: &&Planned| p.at > m.at && p.at < m.at + DRAIN_HOLD;
                let overlapping = (plan.iter().filter(within)).find(|p| {
                    matches!(
                        p.step,
                        Step::Drain(_)
                            | Step::Move { .. }
                            | Step::Behind { .. }
                            | Step::LoseState { .. }
                            | Step::Recreate(_)
                    )
                });
                assert!(overlapping.is_none(), "seed {seed}: {overlapping:?}");
                let down = |p: &&Planned| matches!(p.step, Step::Down(..));
                downs += plan.iter().filter(within).filter(down).count();
                cuts += (plan.iter().filter(within))
                    .filter(|p| p.step.network())
                    .count();
            }
        }
        assert!(
            moves >= 10 && downs >= 10 && cuts >= 10,
            "{moves} {downs} {cuts}"
        );
        assert_eq!(picked, (0..picks).collect(), "{nodes} Nodes");
    }
}

/// thoth-ng-5eyq.26.8: some seeds' plans lose a Replica's state, each of the three Replicas of a
/// Shard and each of the three losses, with no other Node down, no drain or Move and no recreate
/// of its Collection beginning for [`LOSE_HOLD`] after it.
#[test]
fn a_loss_of_state_is_planned_of_each_replica_with_no_other_node_down_and_no_recreate() {
    let (mut losses, mut picked) = (0, BTreeSet::new());
    for seed in 1..=100 {
        let plan = plan(seed, 40, NODES);
        for l in plan.iter() {
            let Step::LoseState { shard, pick, what } = l.step else {
                continue;
            };
            losses += 1;
            picked.insert((pick, what));
            let within = |p: &&Planned| p.at > l.at && p.at < l.at + LOSE_HOLD;
            let overlapping = (plan.iter().filter(within)).find(|p| match p.step {
                Step::Recreate(c) => c == shard / SHARDS,
                Step::Down(..)
                | Step::Behind { .. }
                | Step::LoseState { .. }
                | Step::Drain(_)
                | Step::Move { .. } => true,
                _ => false,
            });
            assert!(overlapping.is_none(), "seed {seed}: {overlapping:?}");
        }
    }
    assert!(losses >= 20, "{losses}");
    let all: BTreeSet<_> = (0..3).flat_map(|p| (0..3).map(move |w| (p, w))).collect();
    assert_eq!(picked, all);
}

/// The cluster simulation over `THOTH_CLUSTER_SIM_SEEDS` seeds (1 by default, the short run of
/// the Server suite) from `THOTH_CLUSTER_SIM_FIRST_SEED` (1), or the one seed
/// `THOTH_CLUSTER_SIM_SEED`, each of `THOTH_CLUSTER_SIM_STEPS` steps (40), on
/// `THOTH_CLUSTER_SIM_THREADS` threads (1): the long run is
/// `THOTH_CLUSTER_SIM_SEEDS=100 THOTH_CLUSTER_SIM_THREADS=4 cargo test -p thoth-server --test cluster_simulation -- --nocapture`.
#[test]
fn four_nodes_under_seeded_faults_lose_no_acknowledged_write_and_read_nothing_stale() {
    run_plans(NODES, "THOTH_CLUSTER_SIM_SEEDS");
}

/// The cluster simulation on five Nodes, each a Catalog voter, over
/// `THOTH_CLUSTER_SIM_VOTERS5_SEEDS` seeds (1), the other settings as
/// [`four_nodes_under_seeded_faults_lose_no_acknowledged_write_and_read_nothing_stale`] reads
/// them: the `voters5` scenario of `thoth-ng-6xc9.181`, a Primary Replica and its Search-only
/// Replica cut off together with two of five Catalog voters, which led to the restriction of no
/// Replicas with more than three Catalog voters (`thoth-ng-6xc9.187`). The long run is
/// `THOTH_CLUSTER_SIM_VOTERS5_SEEDS=40 THOTH_CLUSTER_SIM_THREADS=4 cargo test --release -p thoth-server --test cluster_simulation five_catalog_voters -- --nocapture`.
#[test]
fn five_nodes_and_five_catalog_voters_under_seeded_faults_read_nothing_stale() {
    run_plans(FIVE_VOTERS, "THOTH_CLUSTER_SIM_VOTERS5_SEEDS");
}

/// The seeds of a test: the one `THOTH_CLUSTER_SIM_SEED` names, or as many as the variable
/// `count` says, `default` without it, from `THOTH_CLUSTER_SIM_FIRST_SEED` (1).
fn seeds(count: &str, default: u64) -> Vec<u64> {
    match env("THOTH_CLUSTER_SIM_SEED") {
        Some(seed) => vec![seed],
        None => {
            let first = env("THOTH_CLUSTER_SIM_FIRST_SEED").unwrap_or(1);
            (first..first + env(count).unwrap_or(default)).collect()
        }
    }
}

/// The threads the seeds run on.
fn threads() -> usize {
    env("THOTH_CLUSTER_SIM_THREADS").unwrap_or(1).max(1) as usize
}

/// The seeds `count` names (see the tests above), each a plan of steps on `nodes` Nodes.
fn run_plans(nodes: usize, count: &str) {
    let steps = env("THOTH_CLUSTER_SIM_STEPS").unwrap_or(40) as usize;
    let run = move |seed: u64, running: &Running| run_seed(seed, steps, nodes, running);
    run_seeds(&nodes.to_string(), seeds(count, 1), run, true);
}

/// The run under way of a seed, for its runner to abort past its bound.
type Running = Mutex<Option<Arc<Sim>>>;

/// Runs `run` on each of `seeds`, its logs in the directory `cluster-simulation-<name>`, and
/// fails with the first that failed; `planned`, over a sweep, if no seed's steps did what only
/// some judges look at.
fn run_seeds(
    name: &str,
    seeds: Vec<u64>,
    run: impl Fn(u64, &Running) -> Report + Clone + Send + 'static,
    planned: bool,
) {
    let threads = threads();
    // A majority's loss runs in memory alone.
    let nodes: Option<usize> = name.parse().ok();
    log_to_memory();
    let out = Path::new(env!("CARGO_TARGET_TMPDIR")).join(format!("cluster-simulation-{name}"));
    std::fs::create_dir_all(&out).unwrap();
    let began = Instant::now();
    let queue = Arc::new(Mutex::new(seeds.clone()));
    let results = Arc::new(Mutex::new(Vec::new()));
    let runners: Vec<JoinHandle<()>> = (0..threads)
        .map(|_| {
            let (queue, results, out) = (Arc::clone(&queue), Arc::clone(&results), out.clone());
            let one = run.clone();
            std::thread::spawn(move || loop {
                let Some(seed) = lock(&queue).pop() else {
                    return;
                };
                let sim: Arc<Running> = Arc::default();
                let run = {
                    let (sim, one) = (Arc::clone(&sim), one.clone());
                    std::thread::spawn(move || {
                        let run = std::panic::AssertUnwindSafe(|| one(seed, &sim));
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
                let network = network_name(nodes.is_some_and(|nodes| over_http2(seed, nodes)));
                let replay = format!("replay the plan: THOTH_CLUSTER_SIM_SEED={seed} THOTH_CLUSTER_SIM_NETWORK={network} cargo test -p thoth-server --test cluster_simulation -- --nocapture\n");
                let mut report = match run {
                    Some(Ok(report)) => report,
                    Some(Err(panic)) => Report {
                        text: format!(
                            "seed {seed} ({network}): the run panicked: {}\n{replay}",
                            panicked(panic)
                        ),
                        log: String::new(),
                        failed: true,
                        losses: Vec::new(),
                        fired: BTreeMap::new(),
                        cut_off: (0, 0),
                        installs: 0,
                        marks: None,
                        searches: SearchFigures::default(),
                    },
                    None => Report {
                        text: format!("seed {seed} ({network}): the run did not end within {SEED_WITHIN:?}, nor {ABORTED_WITHIN:?} after it was aborted\n{replay}"),
                        log: String::new(),
                        failed: true,
                        losses: Vec::new(),
                        fired: BTreeMap::new(),
                        cut_off: (0, 0),
                        installs: 0,
                        marks: None,
                        searches: SearchFigures::default(),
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
    let marks: Vec<(u64, u64)> = results.iter().filter_map(|(_, r)| r.marks).collect();
    let (made, cleared) = marks.iter().fold((0, 0), |(a, b), m| (a + m.0, b + m.1));
    let mut searches = SearchFigures::default();
    for (_, report) in &results {
        installs += report.installs;
        searches.add(&report.searches);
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
    summary += &searches.text();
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
    summary += &format!(
        "  {} seeds over HTTP/2: {made} marks of a Node gone, {cleared} cleared\n",
        marks.len()
    );
    // Over a sweep, the steps whose judges are the only ones on what they do did it at least once.
    let mut unexercised = Vec::new();
    if planned && results.len() >= SWEEP_SEEDS {
        let did = |kind: &str| fired.get(kind).map_or(0, |(_, did)| *did);
        if did(INSTALLED) == 0 || installs == 0 {
            unexercised.push("no Shard snapshot installed");
        }
        if did(INTERRUPTED) == 0 {
            unexercised.push("no Shard snapshot install interrupted");
        }
        if searches.pair_cuts.0 == 0 {
            unexercised.push(
                "no search judged through a Primary Replica cut off with its Search-only Replica",
            );
        }
        if !marks.is_empty() && (made == 0 || cleared == 0) {
            unexercised.push("no Node marked gone over HTTP/2, or none back");
        }
    }
    eprintln!("{summary}");
    if let Some((_, report)) = failed.first() {
        panic!("{}\n{summary}", report.text);
    }
    assert!(
        unexercised.is_empty(),
        "{} seeds, yet {}\n{summary}",
        results.len(),
        unexercised.join(", ")
    );
}

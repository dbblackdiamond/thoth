//! The simulation of one Shard's Replication group (thoth-ng-5eyq.23): three Data Replicas in one
//! process, each a real Engine Shard over a directory of its own, on the in-memory network and
//! the seeded runtime, on one thread in paused time ([`harness`]). Every step is drawn from the
//! seed: a partition both ways or one way, the Primary Replica cut off, messages lost, delayed and
//! so reordered, an Engine's writer stalled (in real time only, [`Sim::stall`]), a Replica's clock
//! set up to five hours from the group's either way, past every Op id retention period, while
//! the group's moves on past them at times, a catch-up of hundreds of entries, a clean restart of
//! a Replica (its Engine and Replication WAL closed and opened again), a power cut on a Replica
//! (both its disks back to what they synced, on `FaultFs`, at times its Engine's directories lost
//! too and rebuilt, and its Node restarted), between steps or with writes in flight, at times
//! inside one of its Replication WAL's syncs ([`Sim::power_cut`]); each Replica restarted
//! proposes under a retention period drawn anew (30 minutes, an hour or three), and its Engine
//! seals, sweeps Op ids and compacts by its own clock at times ([`Sim::maintain`]). Clients write
//! under Op ids, send a write left unanswered once more through another Replica, send a write
//! acknowledged once more through the next Primary Replica after an election, its clock set
//! around the Op id's expiry ([`Sim::retry_around_an_election`]), and get through the Primary
//! Replica they see (`Replica::get`), which is at times cut off with gets in flight. openraft
//! builds a snapshot and purges each Replica's Replication WAL on its own, at the production
//! cadence scaled to a run ([`BUILD_EVERY`], [`KEEP`]), while Replicas lag; every one is purged
//! through its last entry at times, all caught up ([`Sim::purge`]); and up to two Search-only
//! Replicas join the group mid-run, each on a Node of its own with its directories empty
//! ([`Sim::add_search_only`]): after a purge it is sent a Shard snapshot, whose first transfer
//! may be damaged, cut short, held while the receiving or the sending Replica loses power, or
//! held while hundreds of writes commit; before any, it applies every entry from the first. A
//! Data Replica stopped while its group commits past a purge is started again behind it, and
//! installs a Shard snapshot over its state as a new Replica generation, its power cut at a step
//! of the install one time in two ([`Sim::install_over_state`]).
//!
//! The checks, at each settle (links healed, every Replica caught up) and at the end, against a
//! model that decides each committed entry from the committed history alone, as RS1 says every
//! Replica decides it:
//! - the committed history only grows: each settle's is the last one's and more;
//! - every two Replicas' Canonical logs hold the same Batch at each entry and the same record at
//!   each Seq both hold (also reported when the Replication group cannot settle);
//! - each Replica's Canonical log holds the model's Batches, entry for entry and Seq for Seq, and
//!   nothing else, but for those compaction may drop: none of their Puts a key's latest, their
//!   Op id expired at the time the Replica's durable Replication checkpoint expires Op ids
//!   through, read after its log (RS4); its Operation directory holds every Op id whose last
//!   Batch was committed after that time, at that Batch's Seqs, read without a write, so every
//!   Op id live at the model's time; its PK directory reads each key at the model's latest Put;
//!   an Op id the group never committed, or that expired (a sample of a catch-up's), is written
//!   anew with other content at the end, so an Operation directory that kept it decides
//!   otherwise and its log differs;
//! - every answer is the model's decision for the entry it names, which holds the write's own Op
//!   id and frames: its Seq range, deduplicated or not, so a write sent again under its Op id is
//!   answered the original Seq range while inside retention, or a conflict;
//! - no two Replicas are seen Primary Replica, nor answer writes as one, under one Primary term
//!   (seen at the end of each step and at each settle);
//! - no Replica stopped, and none counts an entry in flight once caught up;
//! - a Replica restarted or cut off power serves again, reopened at or past every entry an
//!   acknowledged write's Batch holds that it applied, and at or before the group's committed
//!   entry (RS4);
//! - a get answered reads a committed Put, and every write acknowledged before it was sent, and
//!   no older Put than a get answered before it was sent read (RS3); one refused is refused
//!   retryably within its deadline; one sent through the Primary Replica every Replica sees,
//!   every Replica running, every link up and no message lost, is answered unless a fault began
//!   before its answer;
//! - a catch-up's writes are all acknowledged, its Data Replica ends more than one AppendEntries
//!   behind, and every Replica applies the whole log after;
//! - a Search-only Replica is checked as every Replica is, so it reads alike once caught up, and
//!   is never Primary Replica; the Data Replicas are the three the group started with (RS6);
//! - no Replica's Replication WAL is purged past its durable Replication checkpoint, nor any
//!   Replica left behind its group's purge (RS5), and no Shard snapshot's retention pin outlives
//!   its transfer, nor a Replica's power cut (RS6);
//! - every Replica holds one Replica generation, the one its durable selection record names,
//!   and serves it (RS7), also right after a power cut inside an install.
//!
//! A write refused as none of the simulation's may be fails the run at the next settle, a get so
//! refused at the end of the step it was answered in, naming the refusal.
//!
//! The state machine's own debug assertions (entries in order, none twice, Seqs without a gap)
//! run under every step. A failing seed prints itself and its step log; a seed run twice makes
//! the same step log. `THOTH_SIM_SEEDS=n` runs n seeds (`THOTH_SIM_FIRST_SEED`, `THOTH_SIM_STEPS`,
//! `THOTH_SIM_THREADS`), `THOTH_SIM_SEED=s` runs seed s alone and prints its log.
//!
//! shortcut: power is never cut inside a Canonical log sync, nor while the state machine waits
//! for one: on one thread, it blocks the runtime until the Engine answers, and the Engine's
//! writer syncs on a thread of its own, its group commits and its background seals and manifests
//! in an order that does not repeat ([`TokioClock`]), so a cut there would not either. A cut
//! inside a Canonical sync is the sweeps' of `tests/recovery.rs` and the Engine's crash tests;
//! a missing durable wait goes unseen here too (the threaded tests
//! `a_replica_applies_an_entry_only_once_its_own_replication_wal_holds_it_durably` and
//! `a_data_replica_cut_off_power_with_a_membership_change_before_a_batch_unsynced_reopens_and_serves`
//! catch it). The cluster simulation (`thoth-server/tests/cluster_simulation.rs`) cuts power
//! among the Engines' syncs as they come, not repeatably. Cut there once the Engine's writer runs
//! on a tick the simulation drives (thoth-ng-5eyq.26).
//!
//! A Shard here has no indexes (no Deriver runs): they are built from the Canonical log alone,
//! which is checked. The cluster simulation judges them: its searches, through random Nodes and
//! from every Replica of a Shard, its Search-only Replica's too, each hit against the writes and
//! each unflagged answer against the Freshness bound, and at its end every Replica's view against
//! the writes (thoth-ng-5eyq.14).
mod common;
mod harness;

use futures_util::future::join_all;
use harness::*;
use openraft::storage::RaftLogStorage;
use openraft::{EntryPayload, Instant as _, RaftLogReader, RaftMetrics};
use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::panic::AssertUnwindSafe;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::Duration;
use thoth_engine::config::EngineConfig;
use thoth_engine::vector::kmeans::Rng;
use thoth_format::{EntryId, LogRecord, RecordBody};
use thoth_replication::group::{
    self, Budget, GetError, NodeId, Proposal, Replica, Types, WriteError,
};
use thoth_replication::snapshot::PIN_HOLDER;

/// How long a client waits for a write's answer before it gives up.
const CLIENT_TIMEOUT: Duration = Duration::from_secs(10);
/// A get's deadline.
const GET_DEADLINE: Duration = Duration::from_secs(5);
/// The Op ids clients draw from, so writes are sent again and collide.
const OPS: u64 = 60;
const SETTLE_EVERY: u64 = 50;
/// A snapshot every 40 entries, and the 400 before it kept ([`Sim::start`]).
const BUILD_EVERY: u64 = 40;
const KEEP: u64 = 400;
/// The most writes sent at once between two observations of the committed history
/// ([`Sim::observe`]), well within what openraft keeps.
const OBSERVED_EVERY: usize = KEEP as usize / 4;
const HOUR_MS: i64 = 3_600_000;
/// The Op id retention periods a Replica proposes under, drawn at each start.
const RETENTIONS: [Duration; 4] = [
    Duration::from_secs(1_800),
    RETENTION,
    RETENTION,
    Duration::from_secs(3 * 3_600),
];

/// What a client was answered.
#[derive(Debug, Clone, PartialEq)]
enum Answer {
    Acked {
        /// None where its Replica had applied the same Batch before, and proposed nothing.
        entry: Option<EntryId>,
        first: u64,
        last: u64,
        deduped: bool,
    },
    /// Its Op id names other content: refused at `entry`.
    Conflict { entry: EntryId },
    /// Not proposed: not the Primary Replica, or past the budget; why.
    NotTaken(String),
    /// It may have committed: the Primary Replica changed, stopped, or the client gave up.
    Unanswered,
    /// Refused as no write of the simulation may be: the run fails at the next settle.
    Unexpected(String),
}

/// A client's write.
struct Attempt {
    op: String,
    value: String,
    through: NodeId,
    /// `None` while in flight.
    answer: Option<Answer>,
}

/// A client's get.
struct GetAttempt {
    at: String,
    pk: Vec<u8>,
    /// The least Seq it may read its key at: of the Put of a write acknowledged, or that a get
    /// answered read, before it was sent; read as it is sent.
    floor: u64,
    /// `None` while in flight.
    answer: Option<GetAnswer>,
}

/// What a get was answered.
#[derive(Debug, Clone, PartialEq)]
enum GetAnswer {
    /// Its key's Put, its payload and Seq.
    Read(Option<(Vec<u8>, u64)>),
    /// Refused retryably within its deadline, or the Replica stopped: why.
    Refused(String),
    /// Refused as no get of the simulation may be, or with nothing in its way, or past its
    /// deadline: the run fails at the end of the step.
    Unexpected(String),
}

/// What the steps and the clients' tasks share, and what a failure prints.
#[derive(Default)]
struct Shared {
    log: Vec<String>,
    attempts: Vec<Attempt>,
    gets: Vec<GetAttempt>,
    /// Each key's least Seq a get sent now may read it at ([`GetAttempt::floor`]).
    floor: HashMap<Vec<u8>, u64>,
    /// Writes and gets.
    in_flight: usize,
    /// Faults begun: a cut, a heal, a loss or delay set, a stall, a restart, a catch-up, a
    /// settle. A get in flight when one begins is owed no answer.
    disturbed: u64,
}

type Log = Arc<Mutex<Shared>>;

fn lock(shared: &Log) -> MutexGuard<'_, Shared> {
    shared.lock().unwrap_or_else(PoisonError::into_inner)
}

/// Raises `pk`'s floor to `seq`.
fn raise(floor: &mut HashMap<Vec<u8>, u64>, pk: Vec<u8>, seq: u64) {
    let at = floor.entry(pk).or_default();
    *at = (*at).max(seq);
}

/// What the committed history decides for an entry that carries a Batch.
#[derive(Debug, Clone, Copy, PartialEq)]
enum Decision {
    New { first: u64, last: u64 },
    Dedup { first: u64, last: u64 },
    Conflict,
}

/// A new Batch: its entry, Op id, Seqs and commit time, as its `BatchStart` and `BatchCommit`
/// record it.
type Batch = (EntryId, Vec<u8>, u64, u64, u64);

/// The committed history, decided entry by entry as RS1 says every Replica decides it: at the
/// higher of its proposed time and the time before, its Op id live only if committed after every
/// Batch entry's logical time so far less the retention period it carried, a new Batch at the
/// next Seqs.
#[derive(Default)]
struct Model {
    decided: BTreeMap<EntryId, Decision>,
    batches: Vec<Batch>,
    /// Each Put's payload, by key and Seq.
    puts: BTreeMap<(Vec<u8>, u64), Vec<u8>>,
    /// Each key's latest Put: its payload and Seq.
    latest: BTreeMap<Vec<u8>, (Vec<u8>, u64)>,
    /// Each Op id's latest new Batch: its frames, Seqs and commit time.
    ops: HashMap<Vec<u8>, (Vec<u8>, u64, u64, u64)>,
    /// Each entry's Op id and frames.
    proposed: BTreeMap<EntryId, (Vec<u8>, Vec<u8>)>,
    /// The new Batches whose Op id named an earlier Batch, expired.
    expired: u64,
    /// The entries that moved the logical time on by an Op id's retention or more at once,
    /// expiring every Op id written before.
    waves: u64,
    time: u64,
    /// Every Op id committed at or before it is expired.
    through: Option<u64>,
}

impl Model {
    fn of(history: &[(EntryId, Option<Proposal>)]) -> Self {
        let (mut m, mut next) = (Self::default(), 1);
        for (entry, p) in history {
            let Some(p) = p else { continue };
            let at = p.proposed_at_ms.max(m.time);
            m.waves += u64::from(m.time > 0 && at >= m.time + p.op_id_retention_ms);
            m.time = at;
            m.through = m.through.max(at.checked_sub(p.op_id_retention_ms));
            m.proposed
                .insert(*entry, (p.op_id.clone(), p.frames.clone()));
            let live = (m.ops.get(&p.op_id)).filter(|o| m.live_at(o.3));
            let decision = match live {
                Some(o) if o.0 != p.frames => Decision::Conflict,
                Some(o) => Decision::Dedup {
                    first: o.1,
                    last: o.2,
                },
                None => {
                    m.expired += u64::from(m.ops.contains_key(&p.op_id));
                    let mutations = decode(&p.frames);
                    // A BatchStart, its mutations, then its BatchCommit.
                    let (first, last) = (next, next + mutations.len() as u64 + 1);
                    next = last + 1;
                    for (k, body) in mutations.into_iter().enumerate() {
                        let RecordBody::Put(put) = body else {
                            panic!("the simulation writes Puts only")
                        };
                        let seq = first + 1 + k as u64;
                        m.puts.insert((put.pk.clone(), seq), put.payload.clone());
                        m.latest.insert(put.pk, (put.payload, seq));
                    }
                    let op = p.op_id.clone();
                    m.ops
                        .insert(op.clone(), (p.frames.clone(), first, last, at));
                    m.batches.push((*entry, op, first, last, at));
                    Decision::New { first, last }
                }
            };
            m.decided.insert(*entry, decision);
        }
        m
    }

    /// Whether an Op id committed at `committed_at` is live.
    fn live_at(&self, committed_at: u64) -> bool {
        self.through.is_none_or(|h| committed_at > h)
    }

    /// Whether `op` names a live Batch.
    fn live(&self, op: &str) -> bool {
        (self.ops.get(op.as_bytes())).is_some_and(|o| self.live_at(o.3))
    }

    /// Whether compaction may have dropped `batch` whole from a Replica whose durable
    /// Replication checkpoint expires Op ids `through`, the only time it drops one at (RS4), at
    /// or before the model's: none of its Puts a key's latest, its Op id expired there.
    fn droppable(batch: &Batch, latest: &BTreeSet<u64>, through: Option<u64>) -> bool {
        let (_, _, first, last, at) = *batch;
        through.is_some_and(|h| at <= h) && latest.range(first..=last).next().is_none()
    }
}

/// The mutations of a Batch's frames.
fn decode(frames: &[u8]) -> Vec<RecordBody> {
    let (mut out, mut at) = (Vec::new(), 0);
    while at < frames.len() {
        let (record, len) = LogRecord::decode(&frames[at..]).unwrap();
        out.push(record.body);
        at += len;
    }
    out
}

/// The new Batches of a Canonical log, as [`Model::batches`] lists them.
fn batches(records: &[LogRecord]) -> Vec<Batch> {
    let (mut out, mut start) = (Vec::new(), None);
    for r in records {
        match &r.body {
            RecordBody::BatchStart(s) => start = Some((s.op_id.clone(), r.seq)),
            RecordBody::BatchCommit(c) => {
                let (op, first) = start.take().expect("a BatchCommit closes a BatchStart");
                let entry = c
                    .entry
                    .expect("a Batch of a Replication group names its entry");
                out.push((entry, op, first, r.seq, c.committed_at_ms));
            }
            _ => {}
        }
    }
    out
}

/// A run of one seed.
struct Sim {
    group: Group,
    rng: Rng,
    shared: Log,
    start: tokio::time::Instant,
    step: u64,
    /// Each Replica's Primary term, Primary Replica and last applied entry, as last logged.
    seen: BTreeMap<NodeId, String>,
    /// Every Op id written.
    ops: BTreeSet<String>,
    /// The committed history at the last settle.
    history: Vec<(EntryId, Option<Proposal>)>,
    settles: u64,
    /// The Replica seen as Primary Replica under each Primary term.
    primaries: BTreeMap<u64, NodeId>,
    /// The group's clock, from the epoch's: it only moves on.
    clock_ms: i64,
    /// The model's expiry waves and Op ids written anew past their retention, at the last
    /// settle.
    expiry: (u64, u64),
    /// The last entry each Replica restarted applied before, until it applies past it
    /// ([`Self::reopen_bounds`]).
    reopened: HashMap<NodeId, u64>,
}

impl Sim {
    async fn start(seed: u64, shared: Log) -> Self {
        let mut rng = Rng::new(seed);
        // Small budgets make the state machine wait for room in a catch-up.
        let entries = [8, 32, 1_024][rng.below(3) as usize];
        let budget = Budget {
            entries,
            ..Budget::of(&EngineConfig::default())
        };
        let mut setup = Setup {
            budget,
            power: true,
            ..Setup::paused(seed)
        };
        // A writer sweeps whenever its clock moved since its last sweep.
        setup.engine.log.op_id_sweep_interval = Duration::from_millis(1);
        // The production cadence scaled to a run's entries, a tenth of the retention between
        // builds as in `group::config`: openraft builds and purges on its own, a catch-up's Data
        // Replica, 300 entries behind at most, catching up from the Replication WAL.
        let mut config = (*setup.config).clone();
        config.snapshot_policy = openraft::SnapshotPolicy::LogsSinceLast(BUILD_EVERY);
        config.max_in_snapshot_log_to_keep = KEEP;
        setup.config = Arc::new(config.validate().unwrap());
        let mut group = Group::open(setup, Net::new(seed), 0, None);
        let mut retentions = Vec::new();
        for id in group.ids() {
            let retention = RETENTIONS[rng.below(RETENTIONS.len() as u64) as usize];
            group.members.get_mut(&id).unwrap().retention = retention;
            retentions.push(retention.as_secs() / 60);
        }
        group.start_replicas().await;
        group.initialize().await;
        group.wait_primary(None).await;
        let sim = Self {
            group,
            rng,
            shared,
            start: tokio::time::Instant::now(),
            step: 0,
            seen: BTreeMap::new(),
            ops: BTreeSet::new(),
            history: Vec::new(),
            settles: 0,
            primaries: BTreeMap::new(),
            clock_ms: 0,
            expiry: (0, 0),
            reopened: HashMap::new(),
        };
        sim.log(format!(
            "seed {seed}: budget of {entries} entries, retentions {retentions:?} min"
        ));
        sim
    }

    /// Replica `id`, about to start again, proposes under a retention period drawn anew.
    fn redraw_retention(&mut self, id: NodeId) -> String {
        let retention = self.pick(&RETENTIONS);
        self.group.members.get_mut(&id).unwrap().retention = retention;
        format!("retention {} min", retention.as_secs() / 60)
    }

    fn now(&self) -> u128 {
        self.start.elapsed().as_millis()
    }

    fn log(&self, line: String) {
        let line = format!("{:>8} ms {:>4} {line}", self.now(), self.step);
        lock(&self.shared).log.push(line);
    }

    fn draw(&mut self, n: u64) -> u64 {
        self.rng.below(n)
    }

    fn pick<T: Copy>(&mut self, from: &[T]) -> T {
        from[self.draw(from.len() as u64) as usize]
    }

    fn running(&self) -> Vec<NodeId> {
        let members = self.group.members.values();
        members
            .filter(|m| m.replica.is_some())
            .map(|m| m.id)
            .collect()
    }

    /// The running Replica that sees itself Primary Replica under the highest Primary term.
    fn primary(&self) -> Option<NodeId> {
        let mut primaries = self.group.primaries();
        primaries.sort_by_key(|&(_, term)| term);
        primaries.last().map(|&(id, _)| id)
    }

    /// Where a client sends a write: the Primary Replica it sees, or any Replica.
    fn target(&mut self) -> NodeId {
        match self.primary() {
            Some(id) if self.draw(10) > 0 => id,
            _ => {
                let running = self.running();
                self.pick(&running)
            }
        }
    }

    /// A write of `value` under `op` through `through`, its answer recorded once it comes: every
    /// other one an entry of the log even where that Replica applied the same one before.
    fn write(
        &self,
        through: NodeId,
        op: String,
        value: String,
    ) -> impl std::future::Future<Output = ()> {
        let replica: Arc<Replica> =
            Arc::clone(self.group.members[&through].replica.as_ref().unwrap());
        let (shared, start) = (Arc::clone(&self.shared), self.start);
        let (clock, retention) = (
            self.group.clock(through),
            self.group.members[&through].retention,
        );
        let index = {
            let mut s = lock(&shared);
            s.in_flight += 1;
            s.attempts.push(Attempt {
                op: op.clone(),
                value: value.clone(),
                through,
                answer: None,
            });
            s.attempts.len() - 1
        };
        self.log(format!("write #{index} {op}={value} through {through}"));
        async move {
            let write = async {
                let holds = mutations(&op, &value);
                match index % 2 {
                    0 => replica.write(op.clone().into(), holds, INGEST_WAIT).await,
                    _ => propose(&replica, &*clock, retention, &op, holds).await,
                }
            };
            let answer = match tokio::time::timeout(CLIENT_TIMEOUT, write).await {
                Ok(Ok(w)) => Answer::Acked {
                    entry: w.entry,
                    first: w.appended.ack.first_seq,
                    last: w.appended.ack.last_seq,
                    deduped: w.appended.deduped,
                },
                Ok(Err(WriteError::OpIdConflict { entry })) => Answer::Conflict { entry },
                Ok(Err(
                    e @ (WriteError::NotPrimaryReplica { .. } | WriteError::Backpressure { .. }),
                )) => Answer::NotTaken(e.to_string()),
                Ok(Err(WriteError::Unknown { .. } | WriteError::Stopped(_))) | Err(_) => {
                    Answer::Unanswered
                }
                // Not a panic: in a spawned task it would leave `in_flight` counted for ever.
                Ok(Err(e)) => Answer::Unexpected(e.to_string()),
            };
            let mut s = lock(&shared);
            if let Answer::Acked { first, .. } = answer {
                for (k, m) in mutations(&op, &value).into_iter().enumerate() {
                    if let RecordBody::Put(p) = m {
                        raise(&mut s.floor, p.pk, first + 1 + k as u64);
                    }
                }
            }
            let line = format!(
                "{:>8} ms      answer #{index} {op}={value} through {through}: {answer:?}",
                start.elapsed().as_millis()
            );
            s.log.push(line);
            s.attempts[index].answer = Some(answer);
            s.in_flight -= 1;
        }
    }

    fn spawn_write(&self, through: NodeId, op: String, value: String) {
        tokio::spawn(self.write(through, op, value));
    }

    /// An Op id from the pool, and mostly the one value every write of it carries: another
    /// one is refused as a conflict while the first is inside retention.
    fn draw_write(&mut self) -> (String, String) {
        // One in four of the shared key alone ([`mutations`]), soon wholly dead.
        let pool = self.pick(&["op", "op", "op", "sh"]);
        let op = format!("{pool}-{}", self.draw(OPS));
        let value = match self.draw(10) {
            0 => format!("other-{}", self.step),
            _ => "v".to_owned(),
        };
        self.ops.insert(op.clone());
        (op, value)
    }

    async fn step(&mut self) {
        let pause = Duration::from_millis(self.draw(800));
        tokio::time::sleep(pause).await;
        let ids: Vec<NodeId> = self.group.ids().into_iter().collect();
        let kind = self.draw(100);
        if matches!(kind, 52..=77 | 81..=85 | 97..=99) {
            self.disturb();
        }
        match kind {
            0..=27 => {
                let (op, value) = self.draw_write();
                let through = self.target();
                self.spawn_write(through, op, value);
            }
            28..=32 => {
                let through = self.target();
                for _ in 0..2 + self.draw(15) {
                    let (op, value) = self.draw_write();
                    self.spawn_write(through, op, value);
                }
            }
            33..=39 => self.retry(),
            40..=49 => {
                let through = self.target();
                self.get(through);
            }
            50..=51 => match self.primary() {
                Some(id) => self.cut_with_gets(id).await,
                None => self.log("gets: no Primary Replica to cut off".to_owned()),
            },
            52..=55 => {
                let id = self.pick(&ids);
                self.log(format!("partition: {id} cut off both ways"));
                self.group.net.isolate(id, ids.iter().copied());
            }
            56..=61 => match self.primary() {
                Some(id) => {
                    self.log(format!("partition: the Primary Replica {id} cut off"));
                    self.group.net.isolate(id, ids.iter().copied());
                }
                None => self.log("partition: no Primary Replica to cut off".to_owned()),
            },
            62..=66 => {
                let (from, to) = self.pair(&ids);
                let link = match self.draw(2) {
                    0 => Link::Cut,
                    _ => Link::Deaf,
                };
                self.log(format!("partition: {from} to {to} one way, {link:?}"));
                self.group.net.set(from, to, link);
            }
            67..=70 => {
                self.log("heal".to_owned());
                self.group.net.heal();
            }
            71..=74 => {
                let lost = [0, 0, 20, 100, 300][self.draw(5) as usize];
                let delay = Duration::from_millis([0, 5, 50, 300][self.draw(4) as usize]);
                self.log(format!(
                    "messages: {lost} in 1000 lost, delays up to {delay:?}"
                ));
                self.group.net.faults(lost, delay);
            }
            75..=77 => self.stall(),
            // The group's clock moves on, at times past an Op id's retention, so the logical time
            // a Replica set ahead brings expires Op ids several times a run; each Replica's clock
            // sits up to five hours from the group's either way, past every retention period.
            78..=80 => {
                self.clock_ms += self.pick(&[0, HOUR_MS / 2, 2 * HOUR_MS]);
                let id = self.pick(&ids);
                let skew = [
                    -5 * HOUR_MS,
                    -3 * HOUR_MS,
                    -HOUR_MS,
                    0,
                    HOUR_MS / 2,
                    2 * HOUR_MS,
                    4 * HOUR_MS,
                ];
                let skew = self.clock_ms + self.pick(&skew) + self.draw(60_000) as i64;
                self.log(format!(
                    "clock: Replica {id} set {skew} ms from the epoch's"
                ));
                self.group.set_skew(id, skew);
            }
            81..=83 => {
                let id = self.pick(&ids);
                match self.draw(3) {
                    0 => self.restart(id).await,
                    1 => self.power_cut(id, Lost::Nothing).await,
                    _ => {
                        let lost = [Lost::Directories, Lost::OperationEntries];
                        let lost = self.pick(&lost);
                        self.power_cut(id, lost).await
                    }
                }
            }
            84..=85 => self.catch_up().await,
            // Long enough for an election.
            86..=91 => {
                let secs = 1 + self.draw(10);
                self.log(format!("time passes: {secs} s"));
                tokio::time::sleep(Duration::from_secs(secs)).await;
            }
            92 => match self.draw(2) {
                0 => self.purge().await,
                _ => self.install_over_state().await,
            },
            93 => self.add_search_only().await,
            94..=96 => self.maintain().await,
            _ => self.retry_around_an_election().await,
        }
        self.observe().await;
        self.sample();
        let s = lock(&self.shared);
        let refused = s
            .gets
            .iter()
            .enumerate()
            .find_map(|(i, g)| match &g.answer {
                Some(GetAnswer::Unexpected(e)) => Some(format!("get #{i}, {}: {e}", g.at)),
                _ => None,
            });
        drop(s);
        if let Some(why) = refused {
            panic!("step {}: {why}", self.step);
        }
    }

    /// A fault begins: no get in flight is owed an answer.
    fn disturb(&self) {
        lock(&self.shared).disturbed += 1;
    }

    /// The Primary term under which `through` is the Primary Replica every Replica sees, every
    /// Replica running, every link up and no message lost: a get sent through it now is owed an
    /// answer unless a fault begins before it (RS3).
    fn calm(&self, through: NodeId) -> Option<u64> {
        let ids = self.group.ids();
        if !self.group.net.quiet() || self.running().len() < ids.len() {
            return None;
        }
        let m = self.group.metrics(through);
        let agreed = ids.iter().all(|&id| {
            let seen = self.group.metrics(id);
            seen.current_leader == Some(through) && seen.current_term == m.current_term
        });
        (agreed && m.state == openraft::ServerState::Leader).then_some(m.current_term)
    }

    fn pair(&mut self, ids: &[NodeId]) -> (NodeId, NodeId) {
        let from = self.pick(ids);
        let others: Vec<_> = ids.iter().copied().filter(|&i| i != from).collect();
        (from, self.pick(&others))
    }

    /// Sends a write left unanswered, or still in flight, once more under its Op id, through
    /// another Replica than the first time.
    fn retry(&mut self) {
        let open: Vec<(usize, String, String, NodeId)> = {
            let s = lock(&self.shared);
            let open = s
                .attempts
                .iter()
                .enumerate()
                .filter(|(_, a)| matches!(a.answer, None | Some(Answer::Unanswered)));
            open.map(|(i, a)| (i, a.op.clone(), a.value.clone(), a.through))
                .collect()
        };
        if open.is_empty() {
            return;
        }
        let (i, op, value, before) = open[self.draw(open.len() as u64) as usize].clone();
        let through = match self.primary() {
            Some(p) if p != before => p,
            _ => {
                let others: Vec<_> = self
                    .running()
                    .into_iter()
                    .filter(|&r| r != before)
                    .collect();
                self.pick(&others)
            }
        };
        self.log(format!("retry of #{i}"));
        self.spawn_write(through, op, value);
    }

    /// Sends a get of a key through `through`, its answer recorded once it comes, with the least
    /// Seq it may read the key at (RS3): a get answered reads every write acknowledged before it
    /// was sent, whichever Primary Replica acknowledged it, and what every get answered before it
    /// read; one refused is refused within its deadline.
    fn get(&mut self, through: NodeId) {
        let pk = match self.draw(4) {
            0 => b"pk-shared".to_vec(),
            _ => format!("pk-op-{}", self.draw(OPS)).into_bytes(),
        };
        self.get_of(through, pk);
    }

    fn get_of(&mut self, through: NodeId, pk: Vec<u8>) {
        let replica: Arc<Replica> =
            Arc::clone(self.group.members[&through].replica.as_ref().unwrap());
        let (shared, start) = (Arc::clone(&self.shared), self.start);
        let at = format!("get of {} through {through}", String::from_utf8_lossy(&pk));
        let calm = self.calm(through);
        let (index, disturbed) = {
            let mut s = lock(&shared);
            s.in_flight += 1;
            let (at, pk) = (at.clone(), pk.clone());
            s.gets.push(GetAttempt {
                at,
                pk,
                floor: 0,
                answer: None,
            });
            (s.gets.len() - 1, s.disturbed)
        };
        let owed = if calm.is_some() {
            ", owed an answer"
        } else {
            ""
        };
        self.log(format!("get #{index}: {at}{owed}"));
        tokio::spawn(async move {
            // Sent now: in the same poll as the get's request to its Raft.
            let floor = {
                let mut s = lock(&shared);
                let floor = s.floor.get(&pk).copied().unwrap_or(0);
                s.gets[index].floor = floor;
                floor
            };
            let sent = tokio::time::Instant::now();
            let got = replica.get(&pk, GET_DEADLINE).await;
            let took = sent.elapsed();
            let mut s = lock(&shared);
            // No fault began while it was in flight, and its Primary Replica stands.
            let owed = calm.is_some_and(|term| {
                use openraft::async_runtime::WatchReceiver;
                let m = replica.raft().metrics().borrow_watched().clone();
                let primary = m.state == openraft::ServerState::Leader && m.current_term == term;
                s.disturbed == disturbed && primary
            });
            let answer = match got {
                _ if took > GET_DEADLINE => GetAnswer::Unexpected(format!("answered in {took:?}")),
                Ok(read) => GetAnswer::Read(read.map(|r| (r.payload, r.doc_key.put_seq))),
                Err(GetError::Read(e)) => GetAnswer::Unexpected(e.to_string()),
                Err(e) if owed => {
                    GetAnswer::Unexpected(format!("refused, nothing in its way: {e}"))
                }
                Err(e) => GetAnswer::Refused(e.to_string()),
            };
            if let GetAnswer::Read(Some((_, seq))) = &answer {
                raise(&mut s.floor, pk, *seq);
            }
            let line = match &answer {
                GetAnswer::Read(read) => format!(
                    "Seq {:?}, at Seq {floor} or later",
                    read.as_ref().map(|r| r.1)
                ),
                other => format!("{other:?}"),
            };
            let line = format!(
                "{:>8} ms      answer get #{index}: {line}",
                start.elapsed().as_millis()
            );
            s.log.push(line);
            s.gets[index].answer = Some(answer);
            s.in_flight -= 1;
        });
    }

    /// Sends gets through the Primary Replica `id` and cuts it off with them in flight: at once,
    /// before they reach it, or once their rounds are on their way. Then sends gets to the next
    /// Primary Replica the moment it sees itself one, before its first entry may have committed;
    /// and once it acknowledged a write, gets of what the write changed through both, the one
    /// cut off still seeing itself Primary Replica.
    async fn cut_with_gets(&mut self, id: NodeId) {
        for _ in 0..1 + self.draw(4) {
            self.get(id);
        }
        let ms = self.pick(&[0, 0, 1, 5, 30]);
        if ms > 0 {
            tokio::time::sleep(Duration::from_millis(ms)).await;
        }
        self.log(format!(
            "partition: the Primary Replica {id} cut off, gets in flight"
        ));
        self.disturb();
        self.group.net.isolate(id, self.group.ids());
        for _ in 0..15_000 {
            tokio::time::sleep(Duration::from_millis(1)).await;
            if let Some(next) = self.primary().filter(|&p| p != id) {
                for _ in 0..1 + self.draw(3) {
                    self.get(next);
                }
                let (op, value) = self.draw_write();
                self.write(next, op, value).await;
                for through in [id, next] {
                    self.get_of(through, b"pk-shared".to_vec());
                }
                return;
            }
        }
        self.log("gets: no other Primary Replica within 15 s".to_owned());
    }

    /// Holds a Replica's Engine syncs for a few ms of real time: its writer stalls. On one
    /// thread, a state machine waiting for it blocks every Replica, in no virtual time: a stall
    /// costs real time only, so no election, Backpressure answer or client timeout comes of it.
    /// It checks that a slow Engine neither deadlocks the run nor changes its schedule, nothing
    /// more. A slow Engine in virtual time is the threaded tests' of `tests/group.rs`, Budget and
    /// answers; a Replica lagging behind a slow Engine under random failures is the cluster
    /// simulation's (`thoth-server/tests/cluster_simulation.rs`): its stalls hold the Engine of a
    /// Shard's Primary Replica or of its Search-only Replica for 1 to 10 s on the Nodes' own
    /// runtimes, where time moves, and searches judge what they answer meanwhile
    /// (thoth-ng-5eyq.14).
    fn stall(&mut self) {
        let id = self.pick(&self.running());
        let ms = 1 + self.draw(20);
        self.log(format!("stall: Replica {id}'s Engine"));
        let syncs = Arc::clone(&self.group.members[&id].engine_fs.syncs);
        syncs.hold(true);
        std::thread::spawn(move || {
            std::thread::sleep(Duration::from_millis(ms));
            syncs.hold(false);
        });
    }

    /// Runs a Replica's Engine maintenance by its own clock moved on 6 to 60 s
    /// ([`Group::maintain`]): it seals its active log by age, publishes a manifest with its live
    /// Replication checkpoint, sweeps the Op ids the durable one expires, and compacts every Pack.
    /// What it removes follows the durable Replication checkpoint, which does not repeat from a
    /// seed ([`TokioClock`]); what any Replica decides does not depend on it (RS1, RS4). One time
    /// in three its power is cut next, its Operation directory lost: rebuilt from its Packs, the
    /// PK directory flushed over them, it skips those whose Op ids are expired.
    async fn maintain(&mut self) {
        let running: Vec<_> = (self.running().into_iter())
            .filter(|&id| self.group.replica(id).shard().is_some())
            .collect();
        let id = self.pick(&running);
        let secs = 6 + self.draw(55);
        self.log(format!(
            "maintenance: Replica {id}'s Engine, its clock {secs} s on"
        ));
        self.group.maintain(id, Duration::from_secs(secs));
        if self.draw(3) == 0 {
            self.disturb();
            self.power_cut(id, Lost::OperationEntries).await;
        }
    }

    /// Writes a new Op id through the Primary Replica, acknowledged, and cuts it off; once
    /// another is elected and has applied the Batch, sets its clock around the Op id's expiry
    /// under the retention period it proposes under (a minute or a millisecond before, at it, a
    /// millisecond or a minute after) and sends the write again through it. Both entries reach
    /// the log, and every Replica decides the second alike: the first Batch's duplicate inside
    /// retention, a second Batch from the expiry on (RS1), which the settle checks.
    async fn retry_around_an_election(&mut self) {
        self.log("election retry: links healed, no message lost or delayed".to_owned());
        self.group.net.heal();
        self.group.net.faults(0, Duration::ZERO);
        self.drain().await;
        let (old, _) = self.caught_up().await;
        let op = format!("el-{}", self.step);
        self.ops.insert(op.clone());
        let index = lock(&self.shared).attempts.len();
        self.write(old, op.clone(), "v".into()).await;
        let answer = lock(&self.shared).attempts[index].answer.clone();
        let Some(Answer::Acked {
            entry: Some(entry), ..
        }) = answer
        else {
            return self.log(format!("election retry: {op} not acknowledged"));
        };
        self.log(format!("election retry: the Primary Replica {old} cut off"));
        self.group.net.isolate(old, self.group.ids());
        let mut next = None;
        for _ in 0..15_000 {
            tokio::time::sleep(Duration::from_millis(1)).await;
            next = self.primary().filter(|&p| p != old);
            let applied = next.and_then(|p| self.group.shard(p).applied()?.entry);
            if applied.is_some_and(|a| a.index >= entry.index) {
                break;
            }
        }
        let applied = next.filter(|&p| {
            let a = self.group.shard(p).applied().and_then(|a| a.entry);
            a.is_some_and(|a| a.index >= entry.index)
        });
        let Some(new) = applied else {
            return self.log("election retry: no other Primary Replica applied it in 15 s".into());
        };
        // Its commit time as the committed history decides it, not as a Replica's Canonical log
        // holds it, whose compaction may have dropped it at a time no seed repeats; kept first
        // from the others, as `new` may have installed a Shard snapshot past it.
        self.observe().await;
        let history = self.history(new, entry.index).await;
        let committed_at = Model::of(&history).ops[op.as_bytes()].3;
        let retention = self.group.members[&new].retention.as_millis() as i64;
        let from_expiry = self.pick(&[-60_000, -1, 0, 1, 60_000]);
        let at = committed_at as i64 + retention + from_expiry;
        self.group.set_now(new, at as u64);
        self.log(format!(
            "election retry: {op} again through {new}, {from_expiry} ms from its expiry"
        ));
        self.write(new, op, "v".into()).await;
    }

    /// Stops a Replica, closes its Engine and Replication WAL, and starts it again.
    async fn restart(&mut self, id: NodeId) {
        let retention = self.redraw_retention(id);
        self.log(format!("restart: Replica {id}, {retention}"));
        let bounds = self.reopen_bounds(id);
        self.group.stop_member(id).await;
        self.group.reopen_engine(id);
        self.group.start_member(id).await;
        self.check_reopen(id, bounds);
    }

    /// Where Replica `id`, about to restart, may reopen (RS4): at or past every entry an
    /// acknowledged write's Batch holds that it applied, as its Engine synced that Batch before
    /// it answered; at or before the group's committed entry, as it applies no other. Where
    /// between depends on when its Engine last published a manifest, in real time
    /// ([`TokioClock`]): [`Self::sample`] logs it as reopened until it applies past where it
    /// was, so a seed's log repeats.
    ///
    /// Its Engine's Applied position, not openraft's, which learns of an apply a moment later:
    /// on this thread no entry is in flight in the Engine here, every one handed answered.
    fn reopen_bounds(&mut self, id: NodeId) -> (u64, u64) {
        let shard = self.group.replica(id).shard();
        let applied = shard.and_then(|s| s.applied()?.entry);
        let applied = applied.map_or(0, |e| e.index);
        self.reopened.insert(id, applied);
        let shared = lock(&self.shared);
        let acked = shared.attempts.iter().filter_map(|a| match a.answer {
            Some(Answer::Acked {
                entry: Some(entry),
                deduped: false,
                ..
            }) if entry.index <= applied => Some(entry.index),
            _ => None,
        });
        let floor = acked.max().unwrap_or(0);
        drop(shared);
        let committed = (self.running().into_iter())
            .filter_map(|r| self.group.metrics(r).local_committed)
            .map(|l| l.index)
            .max()
            .unwrap_or(0);
        (floor, committed)
    }

    /// A Search-only Replica that held no Shard holds none after.
    fn check_reopen(&self, id: NodeId, (floor, committed): (u64, u64)) {
        let Some(shard) = self.group.replica(id).shard() else {
            return assert_eq!(floor, 0, "Replica {id} lost its Shard");
        };
        let reopened = shard.reopened().unwrap();
        let at = reopened.position.map_or(0, |e| e.index);
        assert!(
            floor <= at && at <= committed,
            "Replica {id} reopened at entry {at}, not between the last acknowledged write's it \
             applied, {floor}, and the group's committed entry, {committed}"
        );
    }

    /// Cuts a Replica's power: its disks keep only what they synced (its Engine's directories
    /// too, or its Operation directory alone, if `lost` says so, rebuilt from its Canonical log),
    /// and its Node restarts, proposing under a retention period drawn anew. It must serve again,
    /// and reopen within [`Self::reopen_bounds`]: a reopen that finds no consistent Applied
    /// position fails the run. The power goes between steps, every entry the state machine took
    /// synced in both logs; or with writes in flight through the Primary Replica a client sees,
    /// after a drawn wait, or inside a drawn Replication WAL sync of the Replica's, as it appends
    /// one of them or one it is sent.
    async fn power_cut(&mut self, id: NodeId, lost: Lost) {
        let retention = self.redraw_retention(id);
        let losing = lost;
        let lost = match lost {
            Lost::Nothing => format!(", {retention}"),
            Lost::Directories => format!(", {retention}, its directories lost"),
            Lost::OperationEntries => format!(", {retention}, its Operation directory lost"),
        };
        let how = self.draw(3);
        let through = self.target();
        if how > 0 {
            for _ in 0..1 + self.draw(4) {
                let (op, value) = self.draw_write();
                self.spawn_write(through, op, value);
            }
        }
        match how {
            0 => self.log(format!("power cut: Replica {id}{lost}")),
            1 => {
                let ms = self.draw(50);
                tokio::time::sleep(Duration::from_millis(ms)).await;
                self.log(format!("power cut: Replica {id}{lost}, writes in flight"));
            }
            _ => {
                let nth = 1 + self.draw(4);
                let syncs = Arc::clone(&self.group.members[&id].wal_fs.syncs);
                syncs.fail_from(nth);
                // One more write every 20 ms, so the sync comes unless the Replica is cut off.
                let mut waited = 0;
                while !syncs.tripped() && waited < 2_000 {
                    if waited % 20 == 19 {
                        let (op, value) = self.draw_write();
                        self.spawn_write(through, op, value);
                    }
                    tokio::time::sleep(Duration::from_millis(1)).await;
                    waited += 1;
                }
                let inside = match syncs.tripped() {
                    true => format!("inside its Replication WAL's sync {nth} from then"),
                    false => format!("its Replication WAL's sync {nth} not come in 2 s"),
                };
                self.log(format!("power cut: Replica {id}{lost}, {inside}"));
            }
        }
        self.disturb();
        let bounds = self.reopen_bounds(id);
        let served = self.group.power_cut_losing(id, losing).await;
        served.unwrap_or_else(|e| panic!("Replica {id} does not serve after a power cut: {e}"));
        self.check_reopen(id, bounds);
    }

    /// Cuts a Data Replica off, writes 100 to 300 entries without it, and lets it catch up on
    /// them. It is behind by more than an AppendEntries carries (`max_payload_entries`, 64), so
    /// it takes them in several; openraft applies them in ranges of its choosing (it merges
    /// adjacent commit advances, reading ahead up to 1,024 entries). With a Budget of 8 or 32
    /// entries, the state machine waits for room inside a range; one of 1,024 never fills.
    async fn catch_up(&mut self) {
        self.log("catch-up: links healed, no message lost or delayed".to_owned());
        self.group.net.heal();
        self.group.net.faults(0, Duration::ZERO);
        self.drain().await;
        let (primary, _) = self.caught_up().await;
        let data_replicas: Vec<_> = (self.running().into_iter())
            .filter(|&r| r != primary)
            .collect();
        let behind = self.pick(&data_replicas);
        let n = 100 + self.draw(200);
        self.log(format!(
            "catch-up: Replica {behind} cut off, {n} writes through {primary}"
        ));
        self.group.net.isolate(behind, self.group.ids());
        let ops: Vec<_> = (0..n).map(|k| format!("cu-{}-{k}", self.step)).collect();
        self.ops.extend(ops.iter().cloned());
        let from = lock(&self.shared).attempts.len();
        for wave in ops.chunks(self.group.setup.budget.entries as usize) {
            let wave = wave
                .iter()
                .map(|op| self.write(primary, op.clone(), "v".into()));
            join_all(wave.collect::<Vec<_>>()).await;
        }
        // Each acknowledged by the one Primary Replica: none dropped, none past the budget.
        for (i, a) in lock(&self.shared).attempts.iter().enumerate().skip(from) {
            assert!(
                matches!(a.answer, Some(Answer::Acked { .. })),
                "catch-up write #{i} {} answered {:?}",
                a.op,
                a.answer
            );
        }
        let log_end = |id| self.group.metrics(id).last_log_index.unwrap_or(0);
        let lag = log_end(primary) - log_end(behind);
        assert!(
            lag > 64,
            "Replica {behind} only {lag} entries behind: a catch-up of one AppendEntries"
        );
        self.log(format!(
            "catch-up: Replica {behind}, {lag} entries behind, rejoins"
        ));
        self.group.net.heal();
        let (_, last) = self.caught_up().await;
        self.log(format!(
            "catch-up: every Replica applied through entry {last}"
        ));
    }

    /// Waits for every client's write to be answered.
    async fn drain(&self) {
        while lock(&self.shared).in_flight > 0 {
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    }

    /// Logs each Replica's Primary term, Primary Replica and last applied entry as they change,
    /// and checks that no two Replicas were seen Primary Replica under one Primary term.
    fn sample(&mut self) {
        for id in self.running() {
            let m = self.group.metrics(id);
            if m.state == openraft::ServerState::Leader {
                let seen = *self.primaries.entry(m.current_term).or_insert(id);
                assert!(
                    seen == id,
                    "Replicas {seen} and {id} both seen Primary Replica under Primary term {}",
                    m.current_term
                );
            }
            let applied = m.last_applied.map(|l| l.index);
            let applied = match self.reopened.get(&id) {
                Some(&before) if applied <= Some(before) => {
                    format!("reopened, before at entry {before}")
                }
                _ => {
                    self.reopened.remove(&id);
                    format!("applied {applied:?}")
                }
            };
            let now = format!(
                "term {} primary {:?} {applied}",
                m.current_term, m.current_leader
            );
            if self.seen.get(&id) != Some(&now) {
                self.log(format!("Replica {id}: {now}"));
                self.seen.insert(id, now);
            }
        }
    }

    /// Waits, with every link up, for a Primary Replica every Replica knows and has applied the
    /// whole log of, and that takes writes; its id and last entry. Fails at once if a Replica
    /// stopped, and after two minutes of virtual time: the Replication group cannot settle.
    ///
    /// Takes writes: openraft refuses a write past the Primary Replica's leader lease (its
    /// `election_timeout_max` since a quorum last acknowledged it), `NotPrimaryReplica` with no
    /// Primary Replica named, while its metrics name it Leader still, until a heartbeat after a
    /// heal renews it.
    ///
    /// shortcut: a fixed bound of 120 s of virtual time, some 30 election timeouts; scale it
    /// with what a step may leave behind if a longer catch-up or a slower Engine needs more.
    async fn caught_up(&self) -> (NodeId, u64) {
        for _ in 0..1_200 {
            let ids = self.running();
            let metrics: Vec<_> = ids.iter().map(|&id| self.group.metrics(id)).collect();
            for m in &metrics {
                assert!(
                    m.running_state.is_ok(),
                    "Replica {} stopped: {:?}",
                    m.id,
                    m.running_state
                );
            }
            let seen = metrics[0].current_leader;
            let primary = seen.and_then(|l| metrics.iter().find(|m| m.id == l));
            if let Some(p) = primary.filter(|p| p.state == openraft::ServerState::Leader) {
                let last = p.last_log_index;
                let lease = Duration::from_millis(group::config().election_timeout_max);
                let acked = p.last_quorum_acked.as_deref().copied();
                let writable = acked.is_some_and(|at| at.elapsed() < lease);
                let agreed = writable
                    && metrics.iter().all(|m| {
                        m.current_leader == seen
                            && m.current_term == p.current_term
                            && m.last_applied.map(|a| a.index) == last
                    });
                if agreed {
                    return (p.id, last.unwrap());
                }
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
        let ids = self.running();
        let states = ids.iter().map(|&id| {
            let m = self.group.metrics(id);
            format!(
                "Replica {id}: {:?} term {} primary {:?} last {:?} applied {:?} generations {:?}",
                m.state,
                m.current_term,
                m.current_leader,
                m.last_log_index,
                m.last_applied,
                self.group.generations(id)
            )
        });
        let states = states.collect::<Vec<_>>().join("; ");
        let agree = self.agree().err().unwrap_or_default();
        let refused = self.group.net.refused.lock().unwrap();
        let refused = &refused[refused.len().saturating_sub(3)..];
        panic!("not settled within 120 s, links up: {states}. {agree} Last transfers refused: {refused:?}");
    }

    /// Whether every two Replicas' Canonical logs hold the same Batch at each entry both hold a
    /// Batch at, and the same record at each Seq both hold: compaction drops records on each
    /// Replica apart.
    fn agree(&self) -> Result<(), String> {
        let ids = self.running();
        let logs: Vec<_> = (ids.iter())
            .map(|&id| records(&self.group.shard(id)))
            .collect();
        let held: Vec<BTreeMap<EntryId, Batch>> = (logs.iter())
            .map(|log| batches(log).into_iter().map(|b| (b.0, b)).collect())
            .collect();
        let by_seq: Vec<BTreeMap<u64, &LogRecord>> = (logs.iter())
            .map(|log| log.iter().map(|r| (r.seq, r)).collect())
            .collect();
        for (i, a) in ids.iter().enumerate() {
            for (j, b) in ids.iter().enumerate().skip(i + 1) {
                let entry = held[i]
                    .iter()
                    .find(|(e, x)| held[j].get(e).is_some_and(|y| x != &y));
                if let Some((e, x)) = entry {
                    return Err(format!(
                        "Replicas {a} and {b} hold other Batches at {e:?}: {x:?} against {:?}",
                        held[j][e]
                    ));
                }
                let seq = by_seq[i]
                    .iter()
                    .find(|(s, x)| by_seq[j].get(s).is_some_and(|y| x != &y));
                if let Some((s, x)) = seq {
                    return Err(format!(
                        "Replicas {a} and {b} hold other records at Seq {s}: {x:?} against {:?}",
                        by_seq[j][s]
                    ));
                }
            }
        }
        Ok(())
    }

    /// Heals every link, lets the clients' writes end, waits for a Primary Replica that every
    /// Replica applied the whole history of, and checks.
    async fn settle(&mut self) {
        self.log("settle".to_owned());
        self.disturb();
        self.group.net.heal();
        self.group.net.faults(0, Duration::ZERO);
        self.drain().await;
        for (i, a) in lock(&self.shared).attempts.iter().enumerate() {
            if let Some(Answer::Unexpected(e)) = &a.answer {
                panic!(
                    "write #{i} {}={} through {}: refused: {e}",
                    a.op, a.value, a.through
                );
            }
        }
        let (primary, last) = self.caught_up().await;
        self.sample();
        self.check(primary, last).await;
        self.settles += 1;
    }

    /// The entries through `last` of Replica `id`'s Replication WAL, which must have committed
    /// them, as [`Model::of`] reads them; those it purged, the committed history's at the last
    /// settle or purge, which holds every one a purge removed.
    async fn history(&self, id: NodeId, last: u64) -> Vec<(EntryId, Option<Proposal>)> {
        let mut wal = self.group.members[&id].wal.clone().unwrap();
        let purged = wal.get_log_state().await.unwrap().last_purged_log_id;
        let from = purged.map_or(0, |p| p.index + 1);
        assert!(
            from as usize <= self.history.len(),
            "Replica {id}'s Replication WAL is purged through entry {}, past the committed \
             history kept, {} entries",
            from - 1,
            self.history.len()
        );
        let entries = match from <= last {
            true => wal.try_get_log_entries(from..=last).await.unwrap(),
            false => Vec::new(),
        };
        let kept = self.history[..(from as usize).min(last as usize + 1)]
            .iter()
            .cloned();
        let history = (entries.into_iter()).map(|e| {
            let entry = EntryId {
                primary_term: e.log_id.leader_id.term,
                index: e.log_id.index,
            };
            let proposal = match e.payload {
                EntryPayload::Normal(p) => Some(p),
                _ => None,
            };
            (entry, proposal)
        });
        kept.chain(history).collect()
    }

    /// Keeps the committed history as it grows, read from the running Replica whose Replication
    /// WAL holds the most entries it committed past what is kept: openraft purges every one on
    /// its own, through [`KEEP`] entries before each snapshot it builds, more than a step
    /// commits; and a Data Replica that installs a Shard snapshot over its state purges through
    /// the snapshot's entry, which can be past what is kept (RS7), so the others hold them.
    async fn observe(&mut self) {
        let from = self.history.len() as u64;
        let mut most = None;
        for id in self.running() {
            let committed = self.group.metrics(id).local_committed.map(|l| l.index);
            let Some(last) = committed.filter(|&c| c >= from) else {
                continue;
            };
            let mut wal = self.group.members[&id].wal.clone().unwrap();
            let purged = wal.get_log_state().await.unwrap().last_purged_log_id;
            if purged.is_none_or(|p| p.index < from) && most.is_none_or(|(_, l)| last > l) {
                most = Some((id, last));
            }
        }
        if let Some((id, last)) = most {
            let history = self.history(id, last).await;
            self.keep(history);
        }
    }

    /// Keeps `history`, which must hold the committed history kept so far.
    fn keep(&mut self, history: Vec<(EntryId, Option<Proposal>)>) {
        assert!(
            history.starts_with(&self.history),
            "the committed history changed: {} entries at the last settle, of which the first \
             not kept is {:?}",
            self.history.len(),
            (self.history.iter().zip(&history)).find(|(a, b)| a != b)
        );
        self.history = history;
    }

    /// Purges every Replica's Replication WAL through the committed history's last entry, all
    /// caught up, so none is sent a Shard snapshot over its state, as in
    /// [`Self::install_over_state`]: each builds a snapshot, which publishes its live Replication
    /// checkpoint, and openraft purges through it (RS5). The committed history is kept first: its
    /// entries are read from no WAL again. Beside the purges openraft makes on its own
    /// ([`BUILD_EVERY`], [`KEEP`]).
    async fn purge(&mut self) {
        self.log("purge: links healed, no message lost or delayed".to_owned());
        self.group.net.heal();
        self.group.net.faults(0, Duration::ZERO);
        self.drain().await;
        let (primary, last) = self.caught_up().await;
        let history = self.history(primary, last).await;
        self.keep(history);
        self.group.purge(last).await;
        self.log(format!("purge: every Replication WAL through entry {last}"));
    }

    /// The entry the Replication WAL of Replica `id` is purged through.
    async fn purged(&self, id: NodeId) -> Option<u64> {
        let mut wal = self.group.members[&id].wal.clone().unwrap();
        let purged = wal.get_log_state().await.unwrap().last_purged_log_id;
        purged.map(|p| p.index)
    }

    /// Stops a Data Replica, all caught up, while 50 to 150 writes commit through the Primary
    /// Replica; the third Data Replica is made to build a snapshot and purge its Replication WAL
    /// through their last, where the Primary Replica keeps [`KEEP`] entries, and the Primary
    /// Replica's role passes to it. Started again, the Data Replica stopped is behind the purge:
    /// it is sent a Shard snapshot, which it installs over its state as a new Replica generation
    /// (RS7). One time in two its power is cut at a step of the install drawn from
    /// [`INSTALL_STEPS`]: it reopens on the one generation its selection record names, and is
    /// sent a Shard snapshot again if that is the one switched from. It catches up and reads
    /// alike by the next settle, which checks RS7 again.
    async fn install_over_state(&mut self) {
        self.log("install over state: links healed, no message lost or delayed".to_owned());
        self.group.net.heal();
        self.group.net.faults(0, Duration::ZERO);
        self.drain().await;
        let (primary, _) = self.caught_up().await;
        let others: Vec<_> = (1..=3).filter(|&id| id != primary).collect();
        let behind = self.pick(&others);
        let next = others.into_iter().find(|&id| id != behind).unwrap();
        let n = 50 + self.draw(101);
        self.log(format!(
            "install over state: Replica {behind} stopped, {n} writes through {primary}"
        ));
        self.group.stop_member(behind).await;
        let ops: Vec<_> = (0..n).map(|k| format!("is-{}-{k}", self.step)).collect();
        self.ops.extend(ops.iter().cloned());
        for wave in ops.chunks(self.group.setup.budget.entries as usize) {
            let wave = wave
                .iter()
                .map(|op| self.write(primary, op.clone(), "v".into()));
            join_all(wave.collect::<Vec<_>>()).await;
        }
        let (primary, last) = self.caught_up().await;
        // The committed history is kept first: its entries are read from no WAL again.
        let history = self.history(primary, last).await;
        self.keep(history);
        let raft = self.group.replica(next).raft().clone();
        let built = |m: &RaftMetrics<Types>| m.snapshot.is_some_and(|s| s.index >= last);
        for tries in 0.. {
            raft.trigger().snapshot().await.unwrap();
            let wait = raft.wait(Some(Duration::from_secs(1)));
            if wait.metrics(built, "a snapshot").await.is_ok() {
                break;
            }
            assert!(tries < 60, "Replica {next} built no snapshot within 60 s");
        }
        raft.trigger().purge_log(last).await.unwrap();
        let purged = |m: &RaftMetrics<Types>| m.purged.is_some_and(|p| p.index >= last);
        let wait = raft.wait(Some(Duration::from_secs(60)));
        wait.metrics(purged, "a purge").await.unwrap();
        if primary != next {
            self.group.transfer(primary, next).await;
        }
        let step = match self.draw(2) {
            0 => None,
            _ => Some(self.pick(&INSTALL_STEPS)),
        };
        let held = match step {
            Some("transfer") => self.draw(3) as usize,
            _ => 0,
        };
        self.log(format!(
            "install over state: Replica {behind} started again behind {next}'s purge through \
             entry {last}, its power cut at {step:?}"
        ));
        if step.is_some() {
            self.group.net.plan_transfers([Transfer::Held(held)]);
        }
        self.group.start_member(behind).await;
        let Some(step) = step else {
            return;
        };
        let mut holding = false;
        for _ in 0..30_000 {
            holding = (self.group.net.holding).load(std::sync::atomic::Ordering::SeqCst);
            if holding {
                break;
            }
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
        if !holding {
            self.group.net.clear_transfers();
            return self.log("install over state: no transfer begun within 30 s".to_owned());
        }
        if step != "transfer" {
            let power = Arc::clone(self.group.members[&behind].power.as_ref().unwrap());
            power.arm_crash_point(step);
            self.group.net.release();
            for _ in 0..30_000 {
                if power.crashed() {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(1)).await;
            }
            // Not reached: cut anyway, which drops the disk the crash point is armed on.
            let reached = match power.crashed() {
                true => "reached",
                false => "not reached within 30 s",
            };
            self.log(format!("install over state: {step} {reached}"));
        }
        self.power_cut(behind, Lost::Nothing).await;
        self.group.net.release();
        self.check_generations(behind);
    }

    /// RS7: Replica `id` holds exactly one Replica generation, the one its durable selection
    /// record names, and serves it.
    fn check_generations(&self, id: NodeId) {
        let (selected, held, serving) = self.group.generations(id);
        assert!(
            serving.is_some() && selected == serving && held == BTreeSet::from_iter(serving),
            "Replica {id} serves generation {serving:?}, its selection record names \
             {selected:?}, and its Node holds {held:?}"
        );
    }

    /// Adds a Search-only Replica on a Node of its own, its directories empty, through the
    /// Primary Replica, all caught up (`Raft::add_learner`), up to two a run. Once a purge removed
    /// the Replication WALs' beginning, it is sent a Shard snapshot, whose first transfer is
    /// whole, damaged, cut short, held while the receiving or the sending Replica loses power, or
    /// held while up to 600 writes commit, past [`KEEP`] at times, which the sender's builds wait
    /// for (RS5); before any, it applies every entry from the first, its Shard opened empty. It
    /// catches up and reads alike by the next settle, the Data Replicas and the quorum unchanged
    /// (RS6).
    async fn add_search_only(&mut self) {
        let id = self.group.ids().into_iter().max().unwrap_or(0) + 1;
        if id > 5 {
            return self.log("search-only: two added already".to_owned());
        }
        self.log("search-only: links healed, no message lost or delayed".to_owned());
        self.group.net.heal();
        self.group.net.faults(0, Duration::ZERO);
        self.drain().await;
        let (primary, _) = self.caught_up().await;
        let purged = self.purged(primary).await;
        let n = self.draw(3) as usize;
        let fault = match purged {
            Some(_) => self.draw(6),
            None => 0,
        };
        let plan = match fault {
            1 => Some(Transfer::Damaged(n)),
            2 => Some(Transfer::CutShort(n)),
            3..=5 => Some(Transfer::Held(n)),
            _ => None,
        };
        let how = match purged {
            None => "its entries from the first".to_owned(),
            Some(p) => format!("behind the purge through entry {p}, its first transfer {plan:?}"),
        };
        self.log(format!(
            "search-only: Replica {id} added through {primary}, {how}"
        ));
        self.group.net.plan_transfers(plan);
        self.group.add_member(id).await;
        let added = self
            .group
            .replica(primary)
            .raft()
            .add_learner(id, Default::default(), false);
        if let Err(e) = added.await {
            panic!("Search-only Replica {id} not added through {primary}, settled: {e}");
        }
        if fault < 3 {
            return;
        }
        let mut held = false;
        for _ in 0..30_000 {
            held = self
                .group
                .net
                .holding
                .load(std::sync::atomic::Ordering::SeqCst);
            if held {
                break;
            }
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
        if !held {
            self.group.net.clear_transfers();
            return self.log("search-only: no transfer begun within 30 s".to_owned());
        }
        if fault == 5 {
            let n = 100 + self.draw(500);
            self.log(format!(
                "search-only: the transfer to Replica {id} held while {n} writes commit"
            ));
            let ops: Vec<_> = (0..n).map(|k| format!("held-{}-{k}", self.step)).collect();
            self.ops.extend(ops.iter().cloned());
            // The committed history is kept through the snapshot's entry first: past it, only
            // the sender's Replication WAL holds every entry until the transfer ends (RS5).
            self.observe().await;
            let wave = (self.group.setup.budget.entries as usize).min(OBSERVED_EVERY);
            for wave in ops.chunks(wave) {
                let wave = wave
                    .iter()
                    .map(|op| self.write(primary, op.clone(), "v".into()));
                join_all(wave.collect::<Vec<_>>()).await;
                self.observe().await;
            }
            return self.group.net.release();
        }
        let (who, side) = match fault {
            3 => (id, "receiving"),
            _ => (primary, "sending"),
        };
        self.log(format!(
            "search-only: the {side} Replica {who} loses power mid-transfer"
        ));
        self.power_cut(who, Lost::Nothing).await;
        self.group.net.release();
    }

    async fn check(&mut self, primary: NodeId, last: u64) {
        self.agree().unwrap_or_else(|e| panic!("{e}"));
        let ids = self.running();
        for &id in &ids {
            let m = self.group.metrics(id);
            assert!(
                m.running_state.is_ok(),
                "Replica {id} stopped: {:?}",
                m.running_state
            );
            let applying = self.group.replica(id).applying();
            assert_eq!(
                applying,
                (0, 0),
                "Replica {id} counts entries in flight, caught up"
            );
        }
        // The committed history: what every Replica applied; kept first from the others, as the
        // Primary Replica may have installed a Shard snapshot past it.
        self.observe().await;
        let history = self.history(primary, last).await;
        self.keep(history);
        // No Replication WAL purged past its durable Replication checkpoint (RS5), no Shard
        // snapshot's retention pin left once no transfer is in flight (RS6), and the Data
        // Replicas the three the group started with, a Search-only Replica never Primary Replica.
        self.group.net.clear_transfers();
        for &id in &ids {
            let shard = self.group.shard(id);
            let pins = shard.retention_pins().into_iter().map(|p| p.holder);
            let pins: Vec<_> = pins.filter(|h| h.starts_with(PIN_HOLDER)).collect();
            assert!(
                pins.is_empty(),
                "Replica {id} holds Shard snapshot pins {pins:?}"
            );
            let mut wal = self.group.members[&id].wal.clone().unwrap();
            let purged = wal.get_log_state().await.unwrap().last_purged_log_id;
            let durable = shard.durable_checkpoint().and_then(|c| c.entry);
            assert!(
                purged.map(|p| p.index) <= durable.map(|e| e.index),
                "Replica {id}'s Replication WAL is purged through {purged:?}, past its durable \
                 Replication checkpoint's entry {durable:?}"
            );
        }
        for &id in &ids {
            self.check_generations(id);
        }
        let metrics = self.group.metrics(primary);
        let voters = metrics.membership_config.membership().voter_ids();
        assert_eq!(
            voters.collect::<BTreeSet<_>>(),
            BTreeSet::from([1, 2, 3]),
            "the Data Replicas changed"
        );
        assert!(
            primary <= 3,
            "the Search-only Replica {primary} is Primary Replica"
        );
        let model = Model::of(&self.history);
        self.expiry = (model.waves, model.expired);
        // Each Replica's Canonical log: the model's Batches, but for those compaction may have
        // dropped, and nothing else.
        let latest: BTreeSet<u64> = model.latest.values().map(|l| l.1).collect();
        for &id in &ids {
            let held = batches(&records(&self.group.shard(id)));
            // Read after the records: no compaction before them dropped a Batch past it.
            let durable = self.group.shard(id).durable_checkpoint();
            let through = durable.and_then(|c| c.op_ids_expired_through_ms);
            let mut rest = held.iter().peekable();
            for b in &model.batches {
                if rest.peek() == Some(&b) {
                    rest.next();
                    continue;
                }
                assert!(
                    Model::droppable(b, &latest, through),
                    "Replica {id}'s Canonical log lacks the committed history's Batch {b:?}, \
                     which compaction may not drop where its durable Replication checkpoint \
                     expires Op ids, {through:?}; it holds {:?} there",
                    rest.peek()
                );
            }
            let extra = rest.next();
            assert!(
                extra.is_none(),
                "Replica {id}'s Canonical log holds a Batch the committed history does not: \
                 {extra:?}"
            );
        }
        // Every Op id whose last Batch the committed history wrote after the time a Replica's
        // durable Replication checkpoint expires Op ids through, the only one it removes a record
        // at (RS4), is in its Operation directory at that Batch's Seqs and commit time, read
        // without a write; so is every Op id live at the model's time, never earlier (RS1). That
        // time is read after the records: no sweep before them removed one past it.
        for &id in &ids {
            let shard = self.group.shard(id);
            let held: BTreeMap<&Vec<u8>, _> = (model.ops.keys())
                .map(|op| (op, shard.op_id_record(op).unwrap()))
                .collect();
            let durable = shard.durable_checkpoint();
            let through = durable.and_then(|c| c.op_ids_expired_through_ms);
            for (op, held) in held {
                let o = &model.ops[op];
                let held = held.map(|(ack, at)| (ack.first_seq, ack.last_seq, at));
                assert!(
                    held == Some((o.1, o.2, o.3)) || through.is_some_and(|h| o.3 <= h),
                    "Replica {id}'s Operation directory holds {} as {held:?}; the committed \
                     history's last Batch of it is at Seqs {}..={}, committed at {}, after \
                     {through:?}, where its durable Replication checkpoint expires Op ids",
                    String::from_utf8_lossy(op),
                    o.1,
                    o.2,
                    o.3
                );
            }
        }
        // Each key at the model's latest Put on every Replica, and in a get through the Primary
        // Replica; never-committed ones nowhere.
        let mut pks: BTreeSet<Vec<u8>> = (self.ops.iter())
            .map(|op| format!("pk-{op}").into_bytes())
            .collect();
        pks.insert(b"pk-shared".to_vec());
        for pk in &pks {
            let want = model.latest.get(pk).cloned();
            let got = self.group.replica(primary).get(pk, GET_DEADLINE).await;
            let got = got.map(|r| r.map(|r| (r.payload, r.doc_key.put_seq)));
            assert!(
                got.as_ref().is_ok_and(|got| got == &want),
                "a get of {} through the Primary Replica {primary}, settled, answered {:?}, the \
                 committed history at {:?}",
                String::from_utf8_lossy(pk),
                got.map(|g| g.map(|g| g.1)),
                want.map(|w| w.1)
            );
            for &id in &ids {
                let got = self.group.shard(id).get(pk).unwrap();
                let got = got.map(|r| (r.payload, r.doc_key.put_seq));
                assert!(
                    got == want,
                    "Replica {id} reads {} at {:?}, the committed history at {:?}",
                    String::from_utf8_lossy(pk),
                    got.map(|g| g.1),
                    want.map(|w| w.1)
                );
            }
        }
        // What clients were answered.
        let s = lock(&self.shared);
        let mut terms: BTreeMap<u64, NodeId> = BTreeMap::new();
        for (i, a) in s.attempts.iter().enumerate() {
            let ours = |entry: &EntryId| {
                model.proposed.get(entry).is_some_and(|(op, frames)| {
                    op == a.op.as_bytes() && decode(frames) == mutations(&a.op, &a.value)
                })
            };
            let (entry, want) = match &a.answer {
                // From what its Replica applied before: that Batch, whose entry wrote it.
                Some(Answer::Acked {
                    entry: None,
                    first,
                    last,
                    deduped,
                }) => {
                    let (first, last) = (*first, *last);
                    let wrote = Decision::New { first, last };
                    let mut decided = model.decided.iter();
                    assert!(
                        *deduped && decided.any(|(entry, d)| *d == wrote && ours(entry)),
                        "write #{i} {}={} answered {first} to {last} of a Batch sent before, which \
                         no entry of the committed history wrote",
                        a.op,
                        a.value
                    );
                    continue;
                }
                Some(Answer::Acked {
                    entry: Some(entry),
                    first,
                    last,
                    deduped,
                }) => {
                    let (first, last) = (*first, *last);
                    let want = match deduped {
                        false => Decision::New { first, last },
                        true => Decision::Dedup { first, last },
                    };
                    (entry, want)
                }
                Some(Answer::Conflict { entry }) => (entry, Decision::Conflict),
                _ => continue,
            };
            let decided = model.decided.get(entry);
            assert!(
                decided == Some(&want),
                "write #{i} {}={} answered {want:?} at {entry:?}; the committed history decides \
                 {decided:?}",
                a.op,
                a.value
            );
            let proposed = model.proposed.get(entry);
            assert!(
                ours(entry),
                "write #{i} {}={} answered at {entry:?}, which holds another write's: {:?}",
                a.op,
                a.value,
                proposed.map(|(op, _)| String::from_utf8_lossy(op))
            );
            let other = terms.insert(entry.primary_term, a.through);
            assert!(
                other.is_none_or(|o| o == a.through),
                "Replicas {other:?} and {} both answered writes as Primary Replica under Primary \
                 term {}",
                a.through,
                entry.primary_term
            );
        }
        // Every get answered read a committed Put, at its floor or later.
        for (i, g) in s.gets.iter().enumerate() {
            let read = match &g.answer {
                Some(GetAnswer::Read(read)) => read,
                Some(GetAnswer::Unexpected(e)) => panic!("get #{i}, {}: refused: {e}", g.at),
                _ => continue,
            };
            let seq = read.as_ref().map_or(0, |r| r.1);
            assert!(
                seq >= g.floor,
                "get #{i}, {}: Seq {seq}, below Seq {} that a write acknowledged or a get \
                 answered before it was sent put",
                g.at,
                g.floor
            );
            if let Some((payload, seq)) = read {
                let put = model.puts.get(&(g.pk.clone(), *seq));
                assert!(
                    put == Some(payload),
                    "get #{i}, {}: Seq {seq}, which no committed Put wrote",
                    g.at
                );
            }
        }
        drop(s);
        self.log(format!(
            "checked: {} entries committed, {} Batches",
            self.history.len(),
            model.batches.len()
        ));
    }

    /// Settles, sends once more every write left unanswered, a sample of those acknowledged,
    /// and writes every Op id that names no live Batch with other content, then settles again.
    async fn finish(&mut self) {
        self.settle().await;
        let model = Model::of(&self.history);
        let again: Vec<(String, String, Option<Answer>)> = {
            let s = lock(&self.shared);
            (s.attempts.iter())
                .map(|a| (a.op.clone(), a.value.clone(), a.answer.clone()))
                .collect()
        };
        let mut writes = Vec::new();
        for (op, value, answer) in again {
            let acked = matches!(answer, Some(Answer::Acked { .. }));
            let unanswered = answer == Some(Answer::Unanswered);
            if unanswered || (acked && self.draw(20) == 0) {
                writes.push((op, value));
            }
        }
        // Those never committed, the expired ones of the pool and the election retries, and one
        // in ten of a catch-up's expired ones.
        // shortcut: nine in ten of a catch-up's expired Op ids are never probed, as all of them
        // would double a run's writes and the sweep's time; probe every one once a seed runs fast
        // enough to spare it, or once a catch-up writes fewer Op ids.
        for op in self.ops.clone() {
            let committed = model.ops.contains_key(op.as_bytes());
            let sample = !op.starts_with("cu-") || self.draw(10) == 0;
            if !model.live(&op) && (!committed || sample) {
                writes.push((op, format!("probe-{}", self.step)));
            }
        }
        self.log(format!(
            "finish: {} writes sent again or probing",
            writes.len()
        ));
        let (primary, _) = self.caught_up().await;
        let wave = (self.group.setup.budget.entries as usize).min(OBSERVED_EVERY);
        for chunk in writes.chunks(wave) {
            let wave: Vec<_> = (chunk.iter().cloned())
                .map(|(op, value)| self.write(primary, op, value))
                .collect();
            join_all(wave).await;
            // Kept as it commits: hundreds of entries at once would pass openraft's purge.
            self.observe().await;
        }
        self.settle().await;
    }
}

/// Runs `seed` for `steps` steps on one thread in paused time.
async fn simulate(seed: u64, steps: u64, shared: Log) {
    let mut sim = Sim::start(seed, shared).await;
    for step in 0..steps {
        sim.step = step;
        sim.step().await;
        if step % SETTLE_EVERY == SETTLE_EVERY - 1 {
            sim.settle().await;
        }
    }
    sim.step = steps;
    sim.finish().await;
    let acked = (lock(&sim.shared).attempts.iter())
        .filter(|a| matches!(a.answer, Some(Answer::Acked { .. })))
        .count();
    let (waves, expired) = sim.expiry;
    sim.log(format!(
        "done: {acked} writes acknowledged, {waves} expiry waves, {expired} Op ids written anew \
         past their retention"
    ));
}

/// The step log of `seed`, or why it failed with its step log so far. A seed still running
/// after `limit` of real time fails.
fn run_seed(seed: u64, steps: u64, limit: Duration) -> Result<Vec<String>, String> {
    let shared = Log::default();
    let (tx, rx) = std::sync::mpsc::channel();
    let in_thread = Arc::clone(&shared);
    std::thread::spawn(move || {
        let ran = std::panic::catch_unwind(AssertUnwindSafe(|| {
            run(simulate(seed, steps, in_thread));
        }));
        let _ = tx.send(ran.map_err(|e| {
            let text = e.downcast_ref::<String>().cloned();
            text.or_else(|| e.downcast_ref::<&str>().map(|s| s.to_string()))
                .unwrap_or_default()
        }));
    });
    // shortcut: a seed past the limit is left running on its thread, holding its temporary
    // directories, until the process ends; stop it from outside once a long run hits the limit
    // often enough to run out of threads or disk.
    let why = match rx.recv_timeout(limit) {
        Ok(Ok(())) => return Ok(std::mem::take(&mut lock(&shared).log)),
        Ok(Err(why)) => why,
        Err(_) => format!("still running after {limit:?}"),
    };
    let log = lock(&shared).log.join("\n");
    Err(format!(
        "seed {seed} failed: {why}\nreplay: THOTH_SIM_SEED={seed} THOTH_SIM_STEPS={steps} cargo \
         test -p thoth-replication --test simulation\nstep log:\n{log}"
    ))
}

fn env(name: &str) -> Option<u64> {
    std::env::var(name).ok().map(|v| v.parse().expect(name))
}

/// Seeds 0 to 3, or those the environment names: `THOTH_SIM_SEEDS` seeds from
/// `THOTH_SIM_FIRST_SEED`, on `THOTH_SIM_THREADS` threads, or `THOTH_SIM_SEED` alone.
#[test]
fn seeded_runs_keep_every_acknowledged_write_and_every_replica_alike() {
    let steps = env("THOTH_SIM_STEPS").unwrap_or(150);
    let limit = Duration::from_secs(600);
    if let Some(seed) = env("THOTH_SIM_SEED") {
        let log = run_seed(seed, steps, limit).unwrap_or_else(|e| panic!("{e}"));
        println!("{}", log.join("\n"));
        return;
    }
    let first = env("THOTH_SIM_FIRST_SEED").unwrap_or(0);
    let count = env("THOTH_SIM_SEEDS").unwrap_or(4);
    let threads = env("THOTH_SIM_THREADS").unwrap_or(2).max(1);
    let next = Arc::new(Mutex::new(first..first + count));
    let failures = Arc::new(Mutex::new(Vec::new()));
    let started = std::time::Instant::now();
    let workers: Vec<_> = (0..threads)
        .map(|_| {
            let (next, failures) = (Arc::clone(&next), Arc::clone(&failures));
            std::thread::spawn(move || loop {
                let Some(seed) = next.lock().unwrap().next() else {
                    return;
                };
                if let Err(e) = run_seed(seed, steps, limit) {
                    eprintln!("{e}");
                    failures.lock().unwrap().push(seed);
                }
            })
        })
        .collect();
    for w in workers {
        w.join().unwrap();
    }
    let failed = failures.lock().unwrap().clone();
    println!(
        "{count} seeds from {first}, {steps} steps each: {} failed {failed:?}, in {:?}",
        failed.len(),
        started.elapsed()
    );
    assert!(failed.is_empty(), "seeds failed: {failed:?}");
}

/// A seed run twice makes the same step log: the same partitions, elections, commits and
/// answers, through restarts, power cuts (with writes in flight, and inside a Replication WAL
/// sync, the directories or the Operation directory lost), a stalled Engine, a catch-up, clocks
/// hours apart, Engines sealing, sweeping and compacting by their own clocks, a write sent again
/// through the next Primary Replica around its Op id's expiry, a Primary Replica cut off with
/// gets in flight, purges, and a Search-only Replica added behind one, sent a Shard snapshot
/// whose sender loses power mid-transfer; and its Op ids expire in several waves.
#[test]
fn a_seed_run_twice_makes_the_same_schedule() {
    let limit = Duration::from_secs(600);
    // Seed 56 draws every kind of step since an install over a Replica's state can be cut inside
    // the removal of the generation switched from (thoth-ng-5eyq.9).
    let first = run_seed(56, 150, limit).unwrap_or_else(|e| panic!("{e}"));
    let again = run_seed(56, 150, limit).unwrap_or_else(|e| panic!("{e}"));
    for kind in [
        "restart:",
        "power cut:",
        "its directories lost",
        "its Operation directory lost",
        "stall:",
        "catch-up: every Replica applied",
        "clock:",
        "maintenance:",
        "ms from its expiry",
        "retry of",
        "partition:",
        "gets in flight",
        "writes in flight",
        "inside its Replication WAL's sync",
        "purge: every Replication WAL",
        "search-only: Replica 4 added through",
        "behind the purge",
        "loses power mid-transfer",
    ] {
        assert!(first.iter().any(|l| l.contains(kind)), "no {kind} step");
    }
    let done: Vec<&str> = first.last().unwrap().split_whitespace().collect();
    let count = |word| done[done.iter().position(|w| *w == word).unwrap() - 1].parse::<u64>();
    let (waves, expired) = (count("expiry").unwrap(), count("Op").unwrap());
    assert!(
        waves >= 3 && expired >= 30,
        "{waves} expiry waves, {expired} Op ids written anew past their retention"
    );
    if let Some(i) = (0..first.len().max(again.len())).find(|&i| first.get(i) != again.get(i)) {
        panic!(
            "the runs part at line {i}:\n{:?}\n{:?}\n\nfirst run:\n{}",
            first.get(i),
            again.get(i),
            first.join("\n")
        );
    }
}

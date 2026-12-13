//! The single serialized writer of a Shard's Canonical log.
//!
//! Each wake it takes every queued Batch as one group: append them all, sync once, record their
//! outcomes in the Operation directory, then acknowledge. Between groups it seals the active log
//! by size or age and sweeps expired Op ids. Any filesystem or directory error is fatal: the
//! writer fails every waiting and later Batch, and the Shard must be reopened, which recovers
//! the durable committed prefix.
use super::active::{self, batch_crc_append, Recovered};
use super::compaction::PoolHold;
use super::metrics::{Budget, LogMetrics};
use super::pk::PkWrites;
use super::sealer::{self, SealJob};
use super::{Ack, AppendError, Committed, LogError, Prepared, Shared, ShipTimes};
use crate::config::EngineConfig;
use crate::fs::FsFile;
use crate::manifest::{ManifestDelta, ReplicaRole, ReplicaState};
use std::panic::{catch_unwind, AssertUnwindSafe};
use std::sync::mpsc::{self, Receiver, RecvTimeoutError, SyncSender};
use std::sync::Arc;
use std::time::Instant;
use thoth_format::{
    restamp_frame_seq, BatchCommit, BatchStart, DocKey, FileHeader, LogRecord, RecordBody,
    RecordKind,
};
use tokio::sync::OwnedSemaphorePermit;

pub(crate) struct Request {
    pub prepared: Prepared,
    /// Backlog and ingest-byte budget, released when the request is dropped after its group, or
    /// under an outside commit once its Batch commits.
    pub _permits: (OwnedSemaphorePermit, OwnedSemaphorePermit),
}

/// Under an outside commit, a durable Batch past the committed Seq: the directories take it,
/// and its caller hears, only once committed (CL6).
struct Held {
    /// Without its frames, which are durable.
    prepared: Prepared,
    ack: Ack,
    committed_at: u64,
    /// When the writer synced it, for the commit wait; none for one recovered or shipped.
    synced: Option<Instant>,
    /// Its units of the ingest budgets, kept until it commits: Batches waiting for their commit
    /// stay within the budgets, so a commit that does not come holds new ones back.
    _permits: Option<(OwnedSemaphorePermit, OwnedSemaphorePermit)>,
}

/// What the writer serves. Compaction's requests go through it so they never race a seal.
pub(crate) enum Message {
    Batch(Box<Request>),
    /// Reserve `count` Pack ids below the next active log's: the writer rotates the active log (or
    /// replaces it, when empty) to an id past them, and replies with the first one. Parked while
    /// a seal is in flight and the active log is not empty.
    Reserve {
        count: u64,
        reply: SyncSender<Result<u64, LogError>>,
    },
    /// Reply once the background seal in flight, if any, has finished; parked meanwhile.
    Settle {
        reply: SyncSender<Result<(), LogError>>,
    },
    /// Shipped Batches, appended at the Seqs they carry as one group, unless the first is not
    /// the next Seq; replies with the committed Seq and where the append spent its time (CL10).
    Ship {
        batches: Vec<Prepared>,
        reply: tokio::sync::oneshot::Sender<Result<(u64, ShipTimes), AppendError>>,
    },
    /// A change of this Replica's role or Primary term, taken once every Batch queued before
    /// it is decided; replies with the last committed Seq (CL7).
    Replica {
        replica: ReplicaState,
        reply: tokio::sync::oneshot::Sender<Result<u64, AppendError>>,
    },
    /// Under an outside commit, commit the durable Batches through `through`, once every Batch
    /// queued before it is decided; replies with the committed Seq (CL6).
    Commit {
        through: u64,
        reply: tokio::sync::oneshot::Sender<Result<u64, AppendError>>,
    },
    /// A Secondary Replica's cut of its log back to `through`, once every Batch queued before
    /// it is decided; replies with the durable Seq (clustering design 9.3).
    Cut {
        through: u64,
        reply: tokio::sync::oneshot::Sender<Result<u64, AppendError>>,
    },
    /// The Shard is closing: under an outside commit, fail the Batches held for their commit
    /// and refuse every later one (CL6).
    Close,
}

pub(crate) struct Writer {
    shared: Arc<Shared>,
    file: Box<dyn FsFile>,
    header: FileHeader,
    next_seq: u64,
    /// What decides whether a Batch commits (CL5, CL7): the manifest's at open, then each
    /// change of role, which reaches the writer before the manifest.
    replica: ReplicaState,
    config: EngineConfig,
    metrics: LogMetrics,
    budgets: [Budget; 2],
    seal_tx: Option<mpsc::Sender<SealJob>>,
    seal_done: mpsc::Receiver<Result<(), LogError>>,
    seal_thread: Option<std::thread::JoinHandle<()>>,
    /// A rotated log is being sealed in the background.
    sealing: bool,
    /// Reservations and settles waiting for the seal in flight.
    parked: Vec<Message>,
    /// When the active log received its first Batch; `None` while it is empty.
    first_batch_at: Option<u64>,
    last_sweep: u64,
    last_gc: u64,
    /// The last sweep hit its batch limit: continue on the next tick.
    sweep_pending: bool,
    /// The committed and visibility-applied Seqs at the last tick that saw them move, and when;
    /// `None` once the idle flush has run for them.
    quiet: ((u64, u64), Option<u64>),
    /// The idle flush ran and its memtables' release waits for the flushes to land.
    releasing: bool,
    failure: Option<Arc<LogError>>,
    /// Under an outside commit, the durable Batches past the committed Seq, in Seq order (CL6).
    uncommitted: Vec<Held>,
    /// Under an outside commit, client and engine Batches waiting while the active log is full
    /// and holds Batches past the committed Seq: a rotation waits for those to commit, so the
    /// Batches behind them wait too, holding their budgets, and the active log stays bounded
    /// under steady ingest (thoth-ng-6xc9.26).
    deferred: Vec<Request>,
    /// [`super::Shard::close`] was called: under an outside commit no Batch is admitted.
    closing: bool,
}

impl Writer {
    pub fn new(
        shared: Arc<Shared>,
        recovered: Recovered,
        sealing: Option<Recovered>,
        config: EngineConfig,
        metrics: LogMetrics,
        budgets: [Budget; 2],
        pool: PoolHold,
    ) -> Result<Self, LogError> {
        let now = shared.clock.now_ms();
        let replica = shared.replica();
        let mut uncommitted = Vec::new();
        if replica.outside_commit {
            for p in super::uncommitted(&shared)? {
                let (first_seq, at) = p.shipped.expect("read from the log, with its Seq");
                let last_seq = first_seq + p.frame_lens.len() as u64 + 1;
                let prepared = Prepared {
                    frames: Vec::new(),
                    ..p
                };
                uncommitted.push(Held {
                    prepared,
                    ack: Ack {
                        first_seq,
                        last_seq,
                    },
                    committed_at: at,
                    synced: None,
                    _permits: None,
                });
            }
        }
        let empty = recovered.committed_len == FileHeader::LEN as u64;
        metrics.active_bytes.set(recovered.committed_len as f64);
        let (seal_tx, jobs) = mpsc::channel();
        let (done, seal_done) = mpsc::channel();
        let seal_thread = {
            let (shared, pack, metrics) =
                (Arc::clone(&shared), config.pack.clone(), metrics.clone());
            std::thread::Builder::new()
                .name(format!("thoth-seal-{}", recovered.header.origin_shard_id))
                .spawn(move || sealer::run(shared, pack, pool, metrics, jobs, done))
                .map_err(crate::fs::FsError::Io)?
        };
        let mut writer = Self {
            shared,
            file: recovered.file,
            header: recovered.header,
            next_seq: recovered.committed_seq + 1,
            replica,
            config,
            metrics,
            budgets,
            seal_tx: Some(seal_tx),
            seal_done,
            seal_thread: Some(seal_thread),
            sealing: false,
            parked: Vec::new(),
            // A recovered log's age is unknown: count it from now.
            first_batch_at: (!empty).then_some(now),
            last_sweep: now,
            last_gc: now,
            sweep_pending: false,
            quiet: ((0, 0), None),
            releasing: false,
            failure: None,
            uncommitted,
            deferred: Vec::new(),
            closing: false,
        };
        // A log rotated before the crash whose Pack was not published: seal it again.
        if let Some(s) = sealing {
            let job = SealJob {
                staged: writer.shared.manifests.stage(&[s.header.pack_id]),
                active_pack_id: writer.header.pack_id,
                file: s.file,
                header: s.header,
                len: s.committed_len,
            };
            writer.send_seal(job)?;
        }
        Ok(writer)
    }

    /// Serves until the Shard is dropped. A panic is caught and turned into a writer failure, so
    /// no waiter is left without an outcome; the writer then keeps failing whatever arrives.
    pub fn run(mut self, rx: Receiver<Message>) {
        while let Err(panic) = catch_unwind(AssertUnwindSafe(|| self.serve(&rx))) {
            let what = panic
                .downcast_ref::<&str>()
                .map(|s| s.to_string())
                .or_else(|| panic.downcast_ref::<String>().cloned())
                .unwrap_or_default();
            self.fail(LogError::WriterStopped(format!(
                "the writer panicked: {what}"
            )));
            let error = AppendError::Failed(Arc::clone(self.failure.as_ref().unwrap()));
            self.shared.ops.fail_all(&error);
            self.budgets.iter().for_each(Budget::report);
        }
        // Closing: the seal in flight finishes and publishes; nothing new is queued.
        drop(self.seal_tx.take());
        if let Some(thread) = self.seal_thread.take() {
            let _ = thread.join();
        }
    }

    /// The writer finished a step and goes on to the next (`Shard::since_writer_progress`).
    fn progressed(&self) {
        self.shared.writer_progressed(true);
    }

    fn serve(&mut self, rx: &Receiver<Message>) {
        loop {
            // Waiting for a message, it is stuck in nothing.
            self.shared.writer_progressed(false);
            let received = rx.recv_timeout(self.config.log.maintenance_interval);
            self.progressed();
            match received {
                Ok(first) => {
                    let (mut group, mut requests) = (Vec::new(), Vec::new());
                    for m in std::iter::once(first).chain(rx.try_iter()) {
                        match m {
                            Message::Batch(r) => group.push(*r),
                            // The Batches queued before it are decided under the old role, every
                            // later one under the new.
                            Message::Replica { replica, reply } => {
                                self.commit_group(std::mem::take(&mut group), false);
                                let _ = reply.send(self.change_role(replica));
                                self.progressed();
                            }
                            Message::Commit { through, reply } => {
                                self.commit_group(std::mem::take(&mut group), true);
                                let _ = reply.send(self.commit_through(through));
                                self.progressed();
                            }
                            Message::Cut { through, reply } => {
                                self.commit_group(std::mem::take(&mut group), false);
                                let _ = reply.send(self.cut_back(through));
                                self.progressed();
                            }
                            // The held Batches stay held, durable, for a reopen to decide: only
                            // their callers hear, so none holds the Shard open (CL6).
                            Message::Close => {
                                self.commit_group(std::mem::take(&mut group), false);
                                self.closing = true;
                                for h in &self.uncommitted {
                                    self.shared
                                        .ops
                                        .resolve(&h.prepared.op_id, &Err(AppendError::Closing));
                                }
                            }
                            other => requests.push(other),
                        }
                    }
                    // Deferred Batches go once a commit emptied the hold.
                    if !group.is_empty() || !self.deferred.is_empty() {
                        self.commit_group(group, true);
                        self.progressed();
                    }
                    for r in requests {
                        match r {
                            Message::Ship { batches, reply } => {
                                let _ = reply.send(self.append_shipped(batches));
                            }
                            r => self.serve_compaction(r),
                        }
                        self.progressed();
                    }
                }
                Err(RecvTimeoutError::Timeout) => {}
                Err(RecvTimeoutError::Disconnected) => return,
            }
            if self.failure.is_none() {
                if let Err(e) = self.maintain() {
                    self.fail(e);
                }
            }
        }
    }

    fn stopped(&self) -> Option<LogError> {
        self.failure
            .as_ref()
            .map(|e| LogError::WriterStopped(format!("the canonical log writer failed: {e}")))
    }

    /// Serves a reservation or a settle, or parks it while a seal is in flight, so the writer
    /// never waits for a seal on their behalf. A reservation on an empty active log needs no
    /// sealing log and is served at once.
    fn serve_compaction(&mut self, request: Message) {
        if let Some(e) = self.stopped() {
            return reply_err(request, e);
        }
        // A settle covers the rotation that is due too, not only the seal in flight: a recovered
        // log already past its seal size is rotated by the next tick, after the settle would have
        // been answered (thoth-ng-5vb). A rotation due while a seal runs waits for it, so it
        // is left to the tick.
        if matches!(request, Message::Settle { .. }) && !self.sealing && self.rotation_due() {
            if let Err(e) = self.rotate(0) {
                self.fail(e);
                return reply_err(request, self.stopped().expect("just failed"));
            }
        }
        // A reservation seals the active log, which may hold only committed Batches (CL6); one
        // parked until the outside commits could hold a closing Shard forever.
        if matches!(request, Message::Reserve { .. }) && !self.uncommitted.is_empty() {
            let refused = "the active log holds Batches past the committed Seq".to_string();
            return reply_err(request, LogError::CompactionRefused(refused));
        }
        let waits = match &request {
            Message::Batch(_)
            | Message::Ship { .. }
            | Message::Replica { .. }
            | Message::Commit { .. }
            | Message::Cut { .. }
            | Message::Close => unreachable!("served by `serve`"),
            Message::Reserve { .. } => self.sealing && !self.active_empty(),
            Message::Settle { .. } => self.sealing,
        };
        if waits {
            self.parked.push(request);
            return;
        }
        match request {
            Message::Reserve { count, reply } => {
                let outcome = self.rotate(count).map_err(|e| {
                    self.fail(e);
                    self.stopped().expect("just failed")
                });
                let _ = reply.send(outcome);
            }
            Message::Settle { reply } => {
                let _ = reply.send(Ok(()));
            }
            Message::Batch(_)
            | Message::Ship { .. }
            | Message::Replica { .. }
            | Message::Commit { .. }
            | Message::Cut { .. }
            | Message::Close => unreachable!("served by `serve`"),
        }
    }

    /// Serves the parked requests whose seal has finished, in arrival order; a reservation
    /// whose rotation starts another seal parks the ones behind it again.
    fn serve_parked(&mut self) {
        for request in std::mem::take(&mut self.parked) {
            self.serve_compaction(request);
        }
    }

    /// The active log is full, or aged with no seal in flight. A log full again while the last
    /// seal runs is due too: its rotation waits for that seal (backpressure); one only aged
    /// waits for the next tick instead. Never while it holds a Batch past the committed Seq: a
    /// Pack holds only committed Batches (CL6).
    fn rotation_due(&self) -> bool {
        let log = &self.config.log;
        self.uncommitted.is_empty()
            && self.first_batch_at.is_some_and(|first| {
                let aged = self.shared.clock.now_ms().saturating_sub(first)
                    >= log.seal_age.as_millis() as u64;
                self.file.len() >= log.seal_size_bytes || (aged && !self.sealing)
            })
    }

    /// The active log is full and holds a Batch past the committed Seq: its rotation waits for
    /// that commit, and new Batches wait with it ([`Self::commit_group`]).
    fn rotation_waits(&self) -> bool {
        !self.uncommitted.is_empty() && self.file.len() >= self.config.log.seal_size_bytes
    }

    /// Under an outside commit the hold is empty only between a commit and the next Batch, so
    /// a log due rotates then, before that Batch lands in it (thoth-ng-6xc9.26).
    fn rotate_before_held(&mut self) -> Result<(), LogError> {
        if self.replica.outside_commit && self.rotation_due() {
            self.rotate(0)?;
        }
        Ok(())
    }

    fn active_empty(&self) -> bool {
        self.shared.committed().len == FileHeader::LEN as u64
    }

    fn fail(&mut self, error: LogError) {
        tracing::error!(%error, "canonical log writer failed; the Shard must be reopened");
        self.failure = Some(Arc::new(error));
        // Throttled appends would otherwise wait for an update that never comes.
        self.shared.throttle.release();
        // Parked requests would otherwise never be answered.
        let stopped = self.stopped().expect("just failed");
        for request in std::mem::take(&mut self.parked) {
            reply_err(request, LogError::WriterStopped(stopped.to_string()));
        }
        // Nor would the Batches waiting to commit: durable, a reopen decides them (CL6); nor
        // those deferred behind them, never written.
        let failed = AppendError::Failed(Arc::clone(self.failure.as_ref().unwrap()));
        for h in std::mem::take(&mut self.uncommitted) {
            self.shared
                .ops
                .resolve(&h.prepared.op_id, &Err(failed.clone()));
        }
        for r in std::mem::take(&mut self.deferred) {
            self.shared
                .ops
                .resolve(&r.prepared.op_id, &Err(failed.clone()));
        }
    }

    /// Commits `group`, behind any Batch deferred before it. Under an outside commit, while the
    /// active log is full and holds Batches past the committed Seq, the whole group is deferred
    /// instead if `may_wait`, until those commit and the log rotates; a change of role or a
    /// close passes `false`, as the Batches queued before it are decided before it is.
    fn commit_group(&mut self, group: Vec<Request>, may_wait: bool) {
        self.deferred.extend(group);
        if self.deferred.is_empty() {
            return;
        }
        if self.failure.is_none() && !self.closing {
            if may_wait && self.replica.outside_commit && self.rotation_waits() {
                return;
            }
            if let Err(e) = self.rotate_before_held() {
                self.fail(e);
            }
        }
        let group = std::mem::take(&mut self.deferred);
        // Whatever the entry checks saw, a Batch this writer's role or Primary term refuses is
        // never written (CL5, CL7).
        let mut refused = Vec::new();
        let group: Vec<Request> = (group.into_iter())
            .filter(|r| match self.admit(&r.prepared) {
                Ok(()) => true,
                Err(e) => {
                    refused.push((r.prepared.op_id.clone(), e));
                    false
                }
            })
            .collect();
        let (mut batches, mut permits): (Vec<_>, Vec<_>) =
            group.into_iter().map(|r| (r.prepared, r._permits)).unzip();
        let held = self.uncommitted.len();
        let outcome = match &self.failure {
            Some(e) => Err(Arc::clone(e)),
            None if batches.is_empty() => Ok(Vec::new()),
            None => self
                .write_group(&mut batches, &mut ShipTimes::default())
                .map_err(|e| {
                    self.fail(e);
                    Arc::clone(self.failure.as_ref().unwrap())
                }),
        };
        // Held for their commit, the Batches keep their budgets until it (CL6). A failure
        // emptied the hold.
        let held = (self.uncommitted.iter_mut()).skip(held);
        for (h, p) in held.zip(permits.drain(..)) {
            h._permits = Some(p);
        }
        // Release the budgets (and report them) before any ack: a client woken by its ack must
        // find its bytes and backlog unit free, and the gauges at zero (thoth-ng-gud).
        drop(permits);
        let op_ids: Vec<_> = batches.into_iter().map(|p| p.op_id).collect();
        self.budgets.iter().for_each(Budget::report);
        for (op_id, e) in refused {
            self.shared.ops.resolve(&op_id, &Err(e));
        }
        match outcome {
            Ok(acks) => {
                for (op_id, ack) in op_ids.iter().zip(acks) {
                    self.shared.ops.resolve(op_id, &Ok(ack));
                }
            }
            Err(e) => {
                for op_id in &op_ids {
                    self.shared
                        .ops
                        .resolve(op_id, &Err(AppendError::Failed(e.clone())));
                }
            }
        }
    }

    /// Whether this writer commits `p`: only as the Primary Replica, and not under a Primary
    /// term below its own (CL5, CL7). A Primary term marker's Batch makes it that Primary Replica
    /// first, so the marker is the first Batch of its term. Under an outside commit, not once
    /// the Shard is closing: it would be held, and a retry of an Op id whose caller heard it
    /// closing would append it twice (CL6).
    fn admit(&mut self, p: &Prepared) -> Result<(), AppendError> {
        if self.closing && self.replica.outside_commit {
            return Err(AppendError::Closing);
        }
        if let Some(replica) = p.promotes {
            // The marker commits as the Batches before it do: an outside commit changes with
            // the role's own message (CL6).
            let outside_commit = self.replica.outside_commit;
            self.take_role(ReplicaState {
                outside_commit,
                ..replica
            })?;
        }
        let current = self.replica.primary_term;
        match p.primary_term {
            _ if self.replica.role != ReplicaRole::PrimaryReplica => {
                Err(AppendError::NotPrimaryReplica)
            }
            Some(primary_term) if primary_term < current => Err(AppendError::StalePrimaryTerm {
                primary_term,
                current,
            }),
            _ => Ok(()),
        }
    }

    /// Takes `replica` as the role and Primary term Batches are decided under; the Primary term
    /// only grows (CL1).
    fn take_role(&mut self, replica: ReplicaState) -> Result<(), AppendError> {
        let current = self.replica.primary_term;
        if replica.primary_term < current {
            let primary_term = replica.primary_term;
            return Err(AppendError::StalePrimaryTerm {
                primary_term,
                current,
            });
        }
        self.replica = replica;
        Ok(())
    }

    /// A change of role, every Batch queued before it decided: replies with the last committed
    /// Seq, past which a Secondary Replica's writer commits no Batch of its own (CL7); the last
    /// durable one under an outside commit. Leaving an outside commit commits what is durable.
    /// A change of commit mode is published before any Batch is served under it (CL6).
    fn change_role(&mut self, replica: ReplicaState) -> Result<u64, AppendError> {
        if let Some(e) = &self.failure {
            return Err(AppendError::Failed(Arc::clone(e)));
        }
        let mode_changes = replica.outside_commit != self.replica.outside_commit;
        self.take_role(replica)?;
        if !replica.outside_commit {
            self.commit_through(u64::MAX)?;
        }
        if mode_changes {
            // A reopen under the old mode would commit, or consume, past what this one allows.
            let delta = ManifestDelta {
                replica: Some(replica),
                committed_seq: Some(self.shared.committed_seq()),
                ..Default::default()
            };
            if let Err(e) = self.shared.publish(delta) {
                self.fail(e);
                return Err(AppendError::Failed(Arc::clone(
                    self.failure.as_ref().unwrap(),
                )));
            }
        }
        Ok(self.next_seq - 1)
    }

    /// Cuts a Secondary Replica's log back to Seq `through`, the end of a Batch at or past the
    /// committed Seq, and replies with the durable Seq: past it the log parts from its Primary
    /// Replica's, as one deposed or following a new one may, and it copies that one's from there
    /// (clustering design 9.3). Only the active log holds Batches past the committed Seq, and
    /// nothing derived, nor a Pack, holds one (CL6), so the cut takes nothing consumed. The
    /// appends held for the Batches cut fail with `NotPrimaryReplica`, their Op ids no longer
    /// held; those through `through` stay held for their commit. A cut that would take a
    /// committed Batch, or end inside a Batch or past the log, or on a Primary Replica, is
    /// refused with `ShipRefused`, changing nothing. A crash before the cut is synced reopens
    /// with the log whole.
    fn cut_back(&mut self, through: u64) -> Result<u64, AppendError> {
        if let Some(e) = &self.failure {
            return Err(AppendError::Failed(Arc::clone(e)));
        }
        let (durable, committed) = (self.next_seq - 1, self.shared.committed_seq());
        let refused = |reason: String| {
            let next_seq = durable + 1;
            Err(AppendError::ShipRefused { next_seq, reason })
        };
        if self.replica.role != ReplicaRole::SecondaryReplica {
            return refused("the Primary Replica's log is the one its Replicas copy".into());
        }
        if through < committed {
            return refused(format!(
                "Seq {through} is below the committed Seq {committed}"
            ));
        }
        if through == durable {
            return Ok(durable);
        }
        match self.cut_at(through) {
            Ok(true) => Ok(through),
            Ok(false) => refused(format!("Seq {through} ends no Batch of the log")),
            Err(e) => {
                self.fail(e);
                Err(AppendError::Failed(Arc::clone(
                    self.failure.as_ref().unwrap(),
                )))
            }
        }
    }

    /// [`Self::cut_back`]'s cut, if a Batch starts at `through + 1`.
    fn cut_at(&mut self, through: u64) -> Result<bool, LogError> {
        let start =
            (self.shared.active_index().start_for(through)).unwrap_or(FileHeader::LEN as u64);
        let (mut at, mut cut) = (start, None);
        let path = &self.shared.paths.active;
        active::scan_frames_from(&*self.file, path, start, self.file.len(), |f| {
            if f.seq > through {
                cut = (f.seq == through + 1 && f.kind == RecordKind::BatchStart).then_some(at);
                return false;
            }
            at += f.bytes.len() as u64;
            true
        })?;
        let Some(cut) = cut else {
            return Ok(false);
        };
        let durable = self.next_seq - 1;
        tracing::info!(
            through,
            durable,
            "a Secondary Replica cuts its log back to where its Primary Replica's parts from it"
        );
        self.file.set_len(cut)?;
        self.file.sync_data()?;
        self.shared.fs.crash_point("replica.cut")?;
        self.next_seq = through + 1;
        (self.shared.active_index().entries).retain(|(seq, _)| *seq <= through);
        self.shared
            .set_committed(|c| (c.durable_seq, c.len) = (through, cut));
        self.metrics.active_bytes.set(cut as f64);
        if cut == FileHeader::LEN as u64 {
            self.first_batch_at = None;
        }
        let kept = (self.uncommitted).partition_point(|h| h.ack.last_seq <= through);
        for h in self.uncommitted.drain(kept..) {
            (self.shared.ops).resolve(&h.prepared.op_id, &Err(AppendError::NotPrimaryReplica));
        }
        self.budgets.iter().for_each(Budget::report);
        Ok(true)
    }

    /// Commits the durable Batches through `through`, the last whole one at or below it, and
    /// replies with the committed Seq (CL6).
    fn commit_through(&mut self, through: u64) -> Result<u64, AppendError> {
        if let Some(e) = &self.failure {
            return Err(AppendError::Failed(Arc::clone(e)));
        }
        let n = (self.uncommitted).partition_point(|h| h.ack.last_seq <= through);
        if n > 0 {
            if let Err(e) = self.commit(n) {
                self.fail(e);
                return Err(AppendError::Failed(Arc::clone(
                    self.failure.as_ref().unwrap(),
                )));
            }
        }
        Ok(self.shared.committed_seq())
    }

    /// Commits the first `n` uncommitted Batches: the directories take them, recording the
    /// committed Seq with them, and their appends resolve. The manifest records it with its
    /// next publish, before anything there runs past it: no publish on the commit's path
    /// (CL6, thoth-ng-6xc9.27).
    fn commit(&mut self, n: usize) -> Result<(), LogError> {
        let seq = self.uncommitted[n - 1].ack.last_seq;
        self.shared.fs.crash_point("commit.taking")?;
        self.shared.set_committed(|c| c.seq = seq);
        let now = self.shared.clock.now_ms();
        self.shared
            .throttle
            .note_commit(self.uncommitted[0].ack.first_seq, now);
        let batches = (self.uncommitted[..n].iter()).map(|h| (&h.prepared, h.ack, h.committed_at));
        self.record(batches, seq, &mut ShipTimes::default(), &mut Instant::now())?;
        let mut resolved = Vec::with_capacity(n);
        for h in self.uncommitted.drain(..n) {
            if let Some(synced) = h.synced {
                (self.metrics.commit_wait_seconds).record(synced.elapsed().as_secs_f64());
            }
            resolved.push((h.prepared.op_id, h.ack));
        }
        // Their budgets went with them: free before any ack, as a group's (thoth-ng-gud).
        self.budgets.iter().for_each(Budget::report);
        for (op_id, ack) in resolved {
            self.shared.ops.resolve(&op_id, &Ok(ack));
        }
        Ok(())
    }

    /// Appends shipped Batches as one group, unless the first is not the next Seq: nothing is
    /// appended then, and the writer goes on (CL10). `batches` is not empty.
    fn append_shipped(
        &mut self,
        mut batches: Vec<Prepared>,
    ) -> Result<(u64, ShipTimes), AppendError> {
        if let Some(e) = &self.failure {
            return Err(AppendError::Failed(Arc::clone(e)));
        }
        let first = batches[0].shipped.expect("shipped").0;
        if first != self.next_seq {
            let reason = format!("the first Batch is at Seq {first}");
            let next_seq = self.next_seq;
            return Err(AppendError::ShipRefused { next_seq, reason });
        }
        // Shipped by a Primary Replica named before this Replica's Primary term (CL5).
        let current = self.replica.primary_term;
        if let Some(primary_term) = batches[0].primary_term.filter(|t| *t < current) {
            return Err(AppendError::StalePrimaryTerm {
                primary_term,
                current,
            });
        }
        let mut times = ShipTimes::default();
        let written =
            (self.rotate_before_held()).and_then(|()| self.write_group(&mut batches, &mut times));
        match written {
            Ok(_) => Ok((self.next_seq - 1, times)),
            Err(e) => {
                self.fail(e);
                Err(AppendError::Failed(Arc::clone(
                    self.failure.as_ref().unwrap(),
                )))
            }
        }
    }

    /// Commits `group`, `times` taking where it spent them, and returns its Acks. Under an
    /// outside commit it only makes `group` durable, takes it to hold until it commits, and
    /// returns none (CL6).
    fn write_group(
        &mut self,
        group: &mut Vec<Prepared>,
        times: &mut ShipTimes,
    ) -> Result<Vec<Ack>, LogError> {
        let fs = &*self.shared.fs;
        let mut at = Instant::now();
        // The time since the last lap, which starts the next.
        let mut lap = || std::mem::replace(&mut at, Instant::now()).elapsed();
        // One commit time per group, read at its start: each BatchCommit carries it, and those
        // frames are the bytes the sync makes durable, so it cannot be read after the sync. A
        // shipped Batch keeps the Seq and commit time it carries.
        let now = self.shared.clock.now_ms();
        let committed_at = |p: &Prepared| p.shipped.map_or(now, |(_, at)| at);
        if self.file.len() == FileHeader::LEN as u64 {
            self.first_batch_at = Some(now);
        }
        let mut acks = Vec::with_capacity(group.len());
        let mut frame = Vec::new();
        let mut indexed = Vec::new();
        for p in group.iter_mut() {
            let first_seq = self.next_seq;
            if p.shipped.is_some_and(|(seq, _)| seq != first_seq) {
                return Err(active::inconsistent(
                    &self.shared.paths.active,
                    format!("a shipped Batch out of line at Seq {first_seq}"),
                ));
            }
            let count = p.frame_lens.len() as u32;
            frame.clear();
            encode(
                &mut frame,
                first_seq,
                RecordBody::BatchStart(BatchStart {
                    op_id: p.op_id.clone(),
                    expected_count: count,
                    payload_hash: p.payload_hash,
                }),
            );
            self.file.append(&frame)?;
            let base = self.file.len();
            let (mut at, mut crc) = (0usize, 0u32);
            for (i, &len) in p.frame_lens.iter().enumerate() {
                let frame = &mut p.frames[at..at + len as usize];
                let seq = first_seq + 1 + i as u64;
                crc = batch_crc_append(crc, restamp_frame_seq(frame, seq));
                indexed.push((seq, base + at as u64));
                at += len as usize;
            }
            self.file.append(&p.frames)?;
            let last_seq = first_seq + 1 + u64::from(count);
            frame.clear();
            encode(
                &mut frame,
                last_seq,
                RecordBody::BatchCommit(BatchCommit {
                    op_id: p.op_id.clone(),
                    actual_count: count,
                    batch_crc32c: crc,
                    committed_at_ms: committed_at(p),
                }),
            );
            self.file.append(&frame)?;
            self.next_seq = last_seq + 1;
            acks.push(Ack {
                first_seq,
                last_seq,
            });
        }
        fs.crash_point("commit.appended")?;
        times.write = lap();
        self.progressed();
        self.file.sync_data()?;
        self.progressed();
        let took = lap();
        times.sync = took;
        self.metrics.sync_seconds.record(took.as_secs_f64());
        self.metrics.syncs.increment(1);
        self.metrics.sync_micros.increment(took.as_micros() as u64);
        fs.crash_point("commit.synced")?;

        let committed = Committed {
            seq: self.next_seq - 1,
            durable_seq: self.next_seq - 1,
            len: self.file.len(),
        };
        {
            let mut index = self.shared.active_index();
            for (seq, offset) in indexed {
                index.note(seq, offset);
            }
        }
        self.metrics.active_bytes.set(committed.len as f64);
        if self.replica.outside_commit {
            // Durable, and committed only once the outside says so (CL6).
            let (seq, len) = (committed.seq, committed.len);
            self.shared
                .set_committed(|c| (c.durable_seq, c.len) = (seq, len));
            self.metrics.groups.increment(1);
            self.metrics.group_batches.record(group.len() as f64);
            let synced = Instant::now();
            for (p, ack) in group.drain(..).zip(acks) {
                self.shared.ops.hold(&p.op_id, p.payload_hash);
                let committed_at = committed_at(&p);
                let synced = p.shipped.is_none().then_some(synced);
                let prepared = Prepared {
                    frames: Vec::new(),
                    ..p
                };
                self.uncommitted.push(Held {
                    prepared,
                    ack,
                    committed_at,
                    synced,
                    _permits: None,
                });
            }
            return Ok(Vec::new());
        }
        self.shared.set_committed(|c| *c = committed);
        self.shared.throttle.note_commit(acks[0].first_seq, now);
        times.pk = lap();
        let batches = group
            .iter()
            .zip(&acks)
            .map(|(p, a)| (p, *a, committed_at(p)));
        self.record(batches, committed.seq, times, &mut at)?;
        self.metrics.groups.increment(1);
        self.metrics.group_batches.record(group.len() as f64);
        Ok(acks)
    }

    /// Records committed `batches`, each with its Ack and commit time, in the Operation and PK
    /// directories in one fjall batch with the applied Seq `seq` (L6, P1); `at` starts the lap
    /// `times` takes next.
    fn record<'a>(
        &self,
        batches: impl Iterator<Item = (&'a Prepared, Ack, u64)> + Clone,
        seq: u64,
        times: &mut ShipTimes,
        at: &mut Instant,
    ) -> Result<(), LogError> {
        let mut lap = || std::mem::replace(at, Instant::now()).elapsed();
        let outcomes: Vec<_> = (batches.clone())
            .map(|(p, ack, committed_at)| (&p.op_id[..], p.payload_hash, ack, committed_at))
            .collect();
        let mut writes = PkWrites::new();
        for (p, ack, _) in batches.clone() {
            for (i, pk, is_put) in &p.pk_writes {
                let doc_key = DocKey {
                    origin_shard_id: self.header.origin_shard_id,
                    put_seq: ack.first_seq + 1 + *i as u64,
                };
                // Later mutations of the same key overwrite earlier ones.
                writes.insert(pk.clone(), is_put.then_some(doc_key));
            }
        }
        let (ops, pk, engine) = (&self.shared.ops, &self.shared.pk, &self.shared.engine);
        times.pk += lap();
        engine.wait_for_room()?;
        self.progressed();
        times.room = lap();
        let mut batch = ops.database().batch();
        ops.stage(&mut batch, &outcomes, seq);
        times.ops = lap();
        let jobs = batches.flat_map(|(p, _, _)| &p.job_writes);
        pk.stage(&mut batch, &mut writes, jobs, seq)?;
        times.pk += lap();
        ops.commit(batch)?;
        self.progressed();
        engine.note_batch();
        pk.note_committed(seq);
        self.report_pk(seq);
        times.commit = lap();
        self.shared.fs.crash_point("commit.recorded")?;
        Ok(())
    }

    /// The memtable and op cache pools, stall and frozen peak are engine-wide: every writer
    /// reports the same.
    fn report_pk(&self, committed_seq: u64) {
        let (durable, engine) = (self.shared.pk.durable_seq(), &self.shared.engine);
        self.metrics.pk_seq.set(durable as f64);
        self.metrics
            .pk_lag
            .set(committed_seq.saturating_sub(durable) as f64);
        self.shared.report_visibility(committed_seq);
        self.metrics
            .memtable_pool
            .set(engine.memtable_bytes() as f64);
        self.metrics
            .op_cache_pool
            .set(engine.op_cache_bytes() as f64);
        self.metrics.pk_stall_seconds.set(engine.stall_seconds());
        self.metrics.pk_frozen_peak.set(engine.frozen_peak() as f64);
    }

    fn maintain(&mut self) -> Result<(), LogError> {
        // Flushes finish in the background: advance the durable watermark between groups too.
        self.shared.pk.poll_durable();
        self.report_pk(self.shared.committed().seq);
        self.poll_seal()?;
        self.progressed();
        if !self.sealing {
            self.serve_parked();
            self.progressed();
        }
        let now = self.shared.clock.now_ms();
        let log = self.config.log.clone();
        // A full log waits for the seal in flight; parked requests go first, so a parked
        // reservation's rotation (which also empties the full log) is never overtaken.
        if self.sealing && self.file.len() >= log.seal_size_bytes {
            self.wait_for_seal()?;
            self.progressed();
            self.serve_parked();
            self.progressed();
        }
        if self.rotation_due() {
            self.rotate(0)?;
            self.progressed();
        }
        // A Shard quiet for `seal_age` flushes its directory memtables, or they hold their share
        // of the memtable pool until writes resume (thoth-ng-4dk). Once per quiet period.
        let mark = (
            self.shared.committed().seq,
            self.shared
                .vis_applied
                .load(std::sync::atomic::Ordering::Acquire),
        );
        if mark != self.quiet.0 {
            self.quiet = (mark, Some(now));
            self.releasing = false;
        } else if (self.quiet.1)
            .is_some_and(|since| now.saturating_sub(since) >= log.seal_age.as_millis() as u64)
        {
            self.quiet.1 = None;
            self.shared.pk.rotate()?;
            self.progressed();
            self.shared.vis.rotate_memtable()?;
            self.progressed();
            self.releasing = true;
        }
        // fjall keeps a flushed memtable's heap until its next rotation of any keyspace, which a
        // quiet Database does not have (P4, thoth-ng-ua7t): once the flushes land, one rotation
        // of the Operation memtable releases them. It moves neither Seq, so it runs once.
        if self.releasing && self.shared.pk.frozen() + self.shared.vis.sealed_memtable_count() == 0
        {
            self.releasing = false;
            if self.shared.engine.holds_inactive_memtables() {
                self.shared.ops.rotate_to_release()?;
                self.progressed();
            }
        }
        let gc_every = self.config.manifest.gc_interval.as_millis() as u64;
        if now.saturating_sub(self.last_gc) >= gc_every {
            // Not fatal: a failed GC leaves garbage, and the next run recomputes reachability.
            if let Err(error) = self.shared.gc() {
                tracing::warn!(%error, "manifest GC failed");
            }
            self.progressed();
            self.last_gc = now;
        }
        let due =
            now.saturating_sub(self.last_sweep) >= log.op_id_sweep_interval.as_millis() as u64;
        if self.sweep_pending || due {
            // One bounded batch per tick, so a large expiry backlog never stalls a group commit.
            let limit = log.op_id_sweep_batch_entries as usize;
            self.shared.engine.wait_for_room()?;
            self.progressed();
            let (swept, examined) = self.shared.ops.sweep(now, limit)?;
            self.progressed();
            self.shared.engine.note_batch();
            self.metrics.ops_swept.increment(swept as u64);
            if examined > 0 {
                self.metrics.ops_sweep_batch.record(examined as f64);
            }
            self.sweep_pending = examined == limit;
            if !self.sweep_pending {
                self.last_sweep = now;
            }
        }
        Ok(())
    }

    /// Reports a finished background seal, if one finished: its failure fails the writer.
    fn poll_seal(&mut self) -> Result<(), LogError> {
        match self.seal_done.try_recv() {
            Ok(outcome) => {
                self.sealing = false;
                outcome
            }
            Err(_) => Ok(()),
        }
    }

    /// Waits for the background seal in flight, if any: at most one log is sealing.
    fn wait_for_seal(&mut self) -> Result<(), LogError> {
        if !self.sealing {
            return Ok(());
        }
        self.metrics.seal_waits.increment(1);
        self.metrics.seal_waiting.set(1.0);
        let outcome = self.seal_done.recv().unwrap_or_else(|_| {
            Err(LogError::WriterStopped(
                "the background seal worker stopped".into(),
            ))
        });
        self.metrics.seal_waiting.set(0.0);
        self.sealing = false;
        outcome
    }

    /// Rotates the active log and hands the old one to the background seal worker; an empty
    /// active log is only replaced. The new active log's id is `reserve` past the next one;
    /// those ids are compaction's, returned as the first (CC3). Waits for a seal still in
    /// flight first, so a log reaching its seal size again before the last seal finished holds
    /// ingest back here.
    fn rotate(&mut self, reserve: u64) -> Result<u64, LogError> {
        let shared = Arc::clone(&self.shared);
        let fs = &*shared.fs;
        let empty = self.active_empty();
        // An empty active log is only replaced: no second sealing log, so no wait.
        if !empty {
            self.wait_for_seal()?;
            self.progressed();
        }
        let committed = shared.committed();
        // So the next log's first Seq records a commit through the one before it, which a
        // reopen under an outside commit reads as such (CL6).
        debug_assert_eq!(
            committed.seq, committed.durable_seq,
            "a Pack holds only committed Batches"
        );
        let first_reserved = self.header.pack_id + u64::from(!empty);
        let next = FileHeader {
            pack_id: first_reserved + reserve,
            first_seq: committed.seq + 1,
            ..self.header
        };
        // Readers keep the old log through their handle until the view swap below.
        let file = if empty {
            active::create(fs, &shared.paths.docs, &next)?
        } else {
            active::rotate(fs, &shared.paths.docs, &next)?
        };
        self.progressed();
        // Reserved ids need the new active Pack id published before any of them can name a file
        // (CC3). Otherwise the seal publishes it with the Pack, whose id the manifest's active
        // one still covers, so GC leaves the Pack alone meanwhile (M6).
        if reserve > 0 {
            shared.manifests.publish(ManifestDelta {
                active_pack_id: Some(next.pack_id),
                committed_seq: Some(committed.seq),
                pk_directory_seq: Some(shared.pk.durable_seq()),
                ..Default::default()
            })?;
        }
        let pin = shared
            .manifests
            .pin()
            .expect("an open Shard always has a committed manifest");
        let reader: Arc<dyn FsFile> = Arc::from(fs.open(&shared.paths.active)?);
        let sealing = if empty {
            None
        } else {
            Some(Arc::from(fs.open(&shared.paths.sealing)?))
        };
        // The new active log, its index and committed length, and the sealing log always go
        // in together. The pin only if no newer manifest was published meanwhile.
        let mut view = shared.advance_view(pin, Some(reader));
        let index = std::mem::replace(
            &mut *shared.active_index(),
            active::ActiveIndex::new(shared.index_stride),
        );
        if let Some(file) = sealing {
            view.sealing = Some(Arc::new(super::SealingLog {
                file,
                last_seq: committed.seq,
                len: committed.len,
                index,
            }));
        }
        shared
            .committed
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .len = FileHeader::LEN as u64;
        drop(view);
        let old = std::mem::replace(&mut self.file, file);
        let old_header = std::mem::replace(&mut self.header, next);
        if !empty {
            debug_assert!(
                (shared.view().pin.manifest().packs.iter()).all(|p| p.pack_id < old_header.pack_id),
                "a sealed Pack's id must be fresh: the read caches key Packs by id (P6)"
            );
            let job = SealJob {
                file: old,
                header: old_header,
                len: committed.len,
                active_pack_id: next.pack_id,
                staged: shared.manifests.stage(&[old_header.pack_id]),
            };
            self.send_seal(job)?;
        }
        self.first_batch_at = None;
        self.metrics.active_bytes.set(FileHeader::LEN as f64);
        Ok(first_reserved)
    }

    fn send_seal(&mut self, job: SealJob) -> Result<(), LogError> {
        let tx = self.seal_tx.as_ref().expect("lives as long as the writer");
        tx.send(job)
            .map_err(|_| LogError::WriterStopped("the background seal worker stopped".into()))?;
        self.sealing = true;
        Ok(())
    }
}

/// Answers a reservation or a settle with `error`.
fn reply_err(request: Message, error: LogError) {
    match request {
        Message::Reserve { reply, .. } => {
            let _ = reply.send(Err(error));
        }
        Message::Settle { reply } => {
            let _ = reply.send(Err(error));
        }
        Message::Batch(_)
        | Message::Ship { .. }
        | Message::Replica { .. }
        | Message::Commit { .. }
        | Message::Cut { .. }
        | Message::Close => unreachable!("served by `serve`"),
    }
}

/// Appends one framing record. Its op id and count were checked at admission.
fn encode(out: &mut Vec<u8>, seq: u64, body: RecordBody) {
    LogRecord { seq, body }
        .encode(out)
        .expect("Batch framing is within the limits checked at admission");
}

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
use super::{Ack, AppendError, Appended, Committed, LogError, Prepared, Shared, ShipTimes};
use crate::config::EngineConfig;
use crate::fs::FsFile;
use crate::manifest::{ManifestDelta, ReplicaRole, ReplicaState};
use std::collections::HashMap;
use std::panic::{catch_unwind, AssertUnwindSafe};
use std::sync::mpsc::{self, Receiver, RecvTimeoutError, SyncSender};
use std::sync::Arc;
use std::time::Instant;
use thoth_format::{
    restamp_frame_seq, BatchCommit, BatchStart, DocKey, EntryId, FileHeader, LogRecord,
    MembershipRecord, RecordBody,
};
use tokio::sync::OwnedSemaphorePermit;

pub(crate) struct Request {
    pub prepared: Prepared,
    /// Backlog and ingest-byte budget, released when the request is dropped after its group.
    pub _permits: (OwnedSemaphorePermit, OwnedSemaphorePermit),
}

/// A committed entry for a Shard with a Replication group: its Batch
/// ([`super::Shard::apply_committed`]), or none and maybe a Membership change
/// ([`super::Shard::apply_without_batch`]).
pub(crate) struct Apply {
    pub entry: EntryId,
    pub batch: Option<EntryBatch>,
    /// A Membership change's encoding, kept in the Replication checkpoint unread.
    pub membership: Option<Vec<u8>>,
    pub reply: tokio::sync::oneshot::Sender<Result<Option<Appended>, AppendError>>,
}

pub(crate) struct EntryBatch {
    pub prepared: Prepared,
    pub proposed_at_ms: u64,
    pub retention_ms: u64,
}

/// An [`Apply`]'s answer: its Batch's, `None` for an entry without one.
pub(crate) type Answer = tokio::sync::oneshot::Receiver<Result<Option<Appended>, AppendError>>;

type Reply = tokio::sync::oneshot::Sender<Result<Option<Appended>, AppendError>>;

/// The replies of the committed entries a group applies: if the writer panics holding them, each
/// is answered [`LogError::WriterPanicked`] as it unwinds, not dropped, which would read as the
/// writer stopped on its disk, so its Replica halts the Shard and its Node serves on (RS2). Each
/// is taken out only as it is sent, so none is answered twice.
struct Holding(std::collections::VecDeque<Reply>);

impl Holding {
    fn take(&mut self) -> Vec<Reply> {
        self.0.drain(..).collect()
    }
}

impl Drop for Holding {
    fn drop(&mut self) {
        if std::thread::panicking() {
            let panicked = AppendError::Failed(Arc::new(LogError::WriterPanicked));
            for reply in self.take() {
                let _ = reply.send(Err(panicked.clone()));
            }
        }
    }
}

/// What the writer serves. Compaction's requests go through it so they never race a seal.
pub(crate) enum Message {
    Batch(Box<Request>),
    /// Applied in arrival order, which is the Replication group's (RS1).
    Apply(Box<Apply>),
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
    /// The last sweep hit its batch limit: continue on the next tick.
    sweep_pending: bool,
    /// The committed and visibility-applied Seqs at the last tick that saw them move, and when;
    /// `None` once the idle flush has run for them.
    quiet: ((u64, u64), Option<u64>),
    /// The idle flush ran and its memtables' release waits for the flushes to land.
    releasing: bool,
    failure: Option<Arc<LogError>>,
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
        let empty = recovered.committed_len == FileHeader::LEN as u64;
        metrics.active_bytes.set(recovered.committed_len as f64);
        let (seal_tx, jobs) = mpsc::channel();
        let (done, seal_done) = mpsc::channel();
        let seal_thread = {
            let (shared, pack, metrics) =
                (Arc::clone(&shared), config.pack.clone(), metrics.clone());
            let gc = (config.log.maintenance_interval, config.manifest.gc_interval);
            std::thread::Builder::new()
                .name(format!("thoth-seal-{}", recovered.header.origin_shard_id))
                .spawn(move || sealer::run(shared, pack, gc, pool, metrics, jobs, done))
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
            sweep_pending: false,
            quiet: ((0, 0), None),
            releasing: false,
            failure: None,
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

    fn serve(&mut self, rx: &Receiver<Message>) {
        loop {
            match rx.recv_timeout(self.config.log.maintenance_interval) {
                Ok(first) => {
                    let (mut group, mut requests) = (Vec::new(), Vec::new());
                    let mut applies = Vec::new();
                    for m in std::iter::once(first).chain(rx.try_iter()) {
                        match m {
                            Message::Batch(r) => group.push(*r),
                            Message::Apply(a) => applies.push(*a),
                            // The Batches queued before it are decided under the old role, every
                            // later one under the new.
                            Message::Replica { replica, reply } => {
                                self.commit_group(std::mem::take(&mut group));
                                let _ = reply.send(self.change_role(replica));
                            }
                            other => requests.push(other),
                        }
                    }
                    if !group.is_empty() {
                        self.commit_group(group);
                    }
                    if !applies.is_empty() {
                        self.apply_group(applies);
                    }
                    for r in requests {
                        match r {
                            Message::Ship { batches, reply } => {
                                let _ = reply.send(self.append_shipped(batches));
                            }
                            r => self.serve_compaction(r),
                        }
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
        let waits = match &request {
            Message::Batch(_)
            | Message::Apply(_)
            | Message::Ship { .. }
            | Message::Replica { .. } => {
                unreachable!("served by `serve`")
            }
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
            | Message::Apply(_)
            | Message::Ship { .. }
            | Message::Replica { .. } => {
                unreachable!("served by `serve`")
            }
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
    /// waits for the next tick instead.
    fn rotation_due(&self) -> bool {
        let log = &self.config.log;
        self.first_batch_at.is_some_and(|first| {
            let aged =
                self.shared.clock.now_ms().saturating_sub(first) >= log.seal_age.as_millis() as u64;
            self.file.len() >= log.seal_size_bytes || (aged && !self.sealing)
        })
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
    }

    fn commit_group(&mut self, group: Vec<Request>) {
        let (mut batches, permits): (Vec<_>, Vec<_>) =
            group.into_iter().map(|r| (r.prepared, r._permits)).unzip();
        // Whatever the entry checks saw, a Batch this writer's role or Primary term refuses is
        // never written (CL5, CL7).
        let mut refused = Vec::new();
        batches.retain(|p| {
            let admitted = self.admit(p);
            if let Err(e) = &admitted {
                refused.push((p.op_id.clone(), e.clone()));
            }
            admitted.is_ok()
        });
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

    /// Applies committed entries of a Shard with a Replication group, in their order (RS1). Each
    /// entry's Op id is decided at the logical time it brings, the higher of its proposed time
    /// and the last entry's: live only if committed after the time Op ids are expired through,
    /// which that time less the retention period the entry carries raises and nothing lowers, so
    /// an Op id expired for one entry is expired for every later one, whatever retention that one
    /// carries; against the Batches this group writes first, then the Operation directory. The
    /// new Batches are written as one group, stamped from the next Seq; then the live Replication
    /// checkpoint moves past every entry, and every entry is answered. An entry without a Batch
    /// moves it alone (RS4).
    fn apply_group(&mut self, applies: Vec<Apply>) {
        enum Decided {
            /// The `i`th Batch this group writes; `deduped` when an earlier entry wrote it.
            Written {
                i: usize,
                deduped: bool,
            },
            Recorded(Ack),
            Refused(AppendError),
            NoBatch,
        }
        let answer_all = |applies: Vec<Apply>, e: AppendError| {
            for a in applies {
                let _ = a.reply.send(Err(e.clone()));
            }
        };
        if let Some(e) = &self.failure {
            return answer_all(applies, AppendError::Failed(Arc::clone(e)));
        }
        let Some(mut position) = self.shared.live_checkpoint() else {
            return answer_all(applies, AppendError::NotReplicated);
        };
        let mut batches = Vec::new();
        let mut decided = Vec::new();
        let (replies, applies): (std::collections::VecDeque<_>, Vec<_>) = (applies.into_iter())
            .map(|a| (a.reply, (a.entry, a.batch, a.membership)))
            .unzip();
        let mut replies = Holding(replies);
        // Op id -> (payload hash, Batch, commit time) of each Batch this group writes.
        let mut written: HashMap<Vec<u8>, ([u8; 32], usize, u64)> = HashMap::new();
        for (entry, batch, membership) in applies {
            // Indexes alone order a committed history: a later entry's Primary term is never
            // lower.
            if let Some(applied) = position.entry.filter(|last| entry.index <= last.index) {
                decided.push(Decided::Refused(AppendError::EntryApplied {
                    entry,
                    applied,
                }));
                continue;
            }
            position.entry = Some(entry);
            let Some(EntryBatch {
                mut prepared,
                proposed_at_ms,
                retention_ms,
            }) = batch
            else {
                if let Some(encoded) = membership {
                    position.membership = Some(MembershipRecord { entry, encoded });
                }
                decided.push(Decided::NoBatch);
                continue;
            };
            let at = proposed_at_ms.max(position.logical_time_ms);
            position.logical_time_ms = at;
            let through = (position.op_ids_expired_through_ms)
                .max(super::ops::expired_through(at, retention_ms));
            position.op_ids_expired_through_ms = through;
            let hash = prepared.payload_hash;
            let earlier = (written.get(&prepared.op_id))
                .filter(|&&(_, _, t)| !super::ops::expired_by(t, through));
            let found = match earlier {
                Some(&(h, i, _)) => Ok(Some((h, Err(i)))),
                None => (self.shared.ops.lookup_at(&prepared.op_id, through))
                    .map(|r| r.map(|r| (r.payload_hash, Ok(r.ack)))),
            };
            decided.push(match found {
                Ok(Some((h, _))) if h != hash => Decided::Refused(AppendError::OpIdConflict),
                Ok(Some((_, Ok(ack)))) => Decided::Recorded(ack),
                Ok(Some((_, Err(i)))) => Decided::Written { i, deduped: true },
                Ok(None) => {
                    prepared.entry = Some((entry, at));
                    written.insert(prepared.op_id.clone(), (hash, batches.len(), at));
                    batches.push(prepared);
                    let i = batches.len() - 1;
                    Decided::Written { i, deduped: false }
                }
                Err(e) => {
                    self.fail(LogError::OpDirectory(e));
                    let e = AppendError::Failed(Arc::clone(self.failure.as_ref().unwrap()));
                    for reply in replies.take() {
                        let _ = reply.send(Err(e.clone()));
                    }
                    return;
                }
            });
        }
        let acks = match batches.is_empty() {
            true => Ok(Vec::new()),
            false => (self.write_group(&mut batches, &mut ShipTimes::default())).map_err(|e| {
                self.fail(e);
                AppendError::Failed(Arc::clone(self.failure.as_ref().unwrap()))
            }),
        };
        if acks.is_ok() {
            // After the Canonical sync: a manifest published from here on covers only synced
            // Batches (RS4).
            position.seq = self.next_seq - 1;
            self.shared.set_live_checkpoint(position);
        }
        for (i, d) in decided.into_iter().enumerate() {
            if i as u64 == (self.shared.panic_answering).load(std::sync::atomic::Ordering::Relaxed)
            {
                panic!("injected: a panic answering committed entry {i} of a group");
            }
            let outcome = match (d, &acks) {
                (_, Err(e)) => Err(e.clone()),
                (Decided::Written { i, deduped }, Ok(acks)) => Ok(Some(Appended {
                    ack: acks[i],
                    deduped,
                })),
                (Decided::Recorded(ack), Ok(_)) => Ok(Some(Appended { ack, deduped: true })),
                (Decided::Refused(e), Ok(_)) => Err(e),
                (Decided::NoBatch, Ok(_)) => Ok(None),
            };
            if let Some(reply) = replies.0.pop_front() {
                let _ = reply.send(outcome);
            }
        }
    }

    /// Whether this writer commits `p`: only as the Primary Replica, and not under a Primary
    /// term below its own (CL5, CL7). A Primary term marker's Batch makes it that Primary Replica
    /// first, so the marker is the first Batch of its term.
    fn admit(&mut self, p: &Prepared) -> Result<(), AppendError> {
        if let Some(replica) = p.promotes {
            self.take_role(replica)?;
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
    /// Seq, past which a Secondary Replica's writer commits no Batch of its own (CL7).
    fn change_role(&mut self, replica: ReplicaState) -> Result<u64, AppendError> {
        if let Some(e) = &self.failure {
            return Err(AppendError::Failed(Arc::clone(e)));
        }
        self.take_role(replica)?;
        Ok(self.next_seq - 1)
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
        let mut times = ShipTimes::default();
        match self.write_group(&mut batches, &mut times) {
            Ok(_) => Ok((self.next_seq - 1, times)),
            Err(e) => {
                self.fail(e);
                Err(AppendError::Failed(Arc::clone(
                    self.failure.as_ref().unwrap(),
                )))
            }
        }
    }

    /// Commits `group`, `times` taking where it spent them.
    fn write_group(
        &mut self,
        group: &mut [Prepared],
        times: &mut ShipTimes,
    ) -> Result<Vec<Ack>, LogError> {
        let fs = &*self.shared.fs;
        let mut at = Instant::now();
        // The time since the last lap, which starts the next.
        let mut lap = || std::mem::replace(&mut at, Instant::now()).elapsed();
        // One commit time per group, read at its start: each BatchCommit carries it, and those
        // frames are the bytes the sync makes durable, so it cannot be read after the sync. A
        // shipped Batch keeps the Seq and commit time it carries, and a committed entry's takes
        // the replicated logical time (RS1).
        let now = self.shared.clock.now_ms();
        let committed_at = |p: &Prepared| {
            (p.shipped.map(|(_, at)| at))
                .or(p.entry.map(|(_, at)| at))
                .unwrap_or(now)
        };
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
                    entry: p.entry.map(|(entry, _)| entry),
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
        self.file.sync_data()?;
        let took = lap();
        times.sync = took;
        self.metrics.sync_seconds.record(took.as_secs_f64());
        self.metrics.syncs.increment(1);
        self.metrics.sync_micros.increment(took.as_micros() as u64);
        fs.crash_point("commit.synced")?;

        let committed = Committed {
            seq: self.next_seq - 1,
            len: self.file.len(),
        };
        {
            let mut index = self.shared.active_index();
            for (seq, offset) in indexed {
                index.note(seq, offset);
            }
        }
        *self
            .shared
            .committed
            .lock()
            .unwrap_or_else(|p| p.into_inner()) = committed;
        self.metrics.active_bytes.set(committed.len as f64);
        self.shared.throttle.note_commit(acks[0].first_seq, now);
        let outcomes: Vec<_> = group
            .iter()
            .zip(&acks)
            .map(|(p, ack)| (&p.op_id[..], p.payload_hash, *ack, committed_at(p)))
            .collect();
        let mut writes = PkWrites::new();
        for (p, ack) in group.iter().zip(&acks) {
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
        times.pk = lap();
        engine.wait_for_room()?;
        times.room = lap();
        let mut batch = ops.database().batch();
        ops.stage(&mut batch, &outcomes, committed.seq);
        times.ops = lap();
        let jobs = group.iter().flat_map(|p| &p.job_writes);
        pk.stage(&mut batch, &mut writes, jobs, committed.seq)?;
        times.pk += lap();
        ops.commit(batch)?;
        engine.note_batch();
        pk.note_committed(committed.seq);
        self.report_pk(committed.seq);
        times.commit = lap();
        fs.crash_point("commit.recorded")?;
        self.metrics.groups.increment(1);
        self.metrics.group_batches.record(group.len() as f64);
        Ok(acks)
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
        if !self.sealing {
            self.serve_parked();
        }
        let now = self.shared.clock.now_ms();
        let log = self.config.log.clone();
        // A full log waits for the seal in flight; parked requests go first, so a parked
        // reservation's rotation (which also empties the full log) is never overtaken.
        if self.sealing && self.file.len() >= log.seal_size_bytes {
            self.wait_for_seal()?;
            self.serve_parked();
        }
        if self.rotation_due() {
            self.rotate(0)?;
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
            self.shared.vis.rotate_memtable()?;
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
            }
        }
        let due =
            now.saturating_sub(self.last_sweep) >= log.op_id_sweep_interval.as_millis() as u64;
        // A Shard with a Replication group sweeps only Op ids expired at its durable Replication
        // checkpoint, none before an entry expired one (RS4): a reopen applies again every entry
        // after that Replication checkpoint, and each finds expired what it expired, so a
        // duplicate among them still finds its Op id (spec/recovery).
        let expiry = match self.shared.applied() {
            None => Some(super::ops::expired_through(
                now,
                self.shared.ops.retention_ms(),
            )),
            Some(_) => self.shared.durable_expiry().map(Some),
        };
        if let Some(through) = expiry.filter(|_| self.sweep_pending || due) {
            // One bounded batch per tick, so a large expiry backlog never stalls a group commit.
            let limit = log.op_id_sweep_batch_entries as usize;
            self.shared.engine.wait_for_room()?;
            let (swept, examined) = self.shared.ops.sweep(through, limit)?;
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
        }
        let committed = shared.committed();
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
        Message::Batch(_) | Message::Apply(_) | Message::Ship { .. } | Message::Replica { .. } => {
            unreachable!("served by `serve`")
        }
    }
}

/// Appends one framing record. Its op id and count were checked at admission.
fn encode(out: &mut Vec<u8>, seq: u64, body: RecordBody) {
    LogRecord { seq, body }
        .encode(out)
        .expect("Batch framing is within the limits checked at admission");
}

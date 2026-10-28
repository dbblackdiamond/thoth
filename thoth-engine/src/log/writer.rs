//! The single serialized writer of a Shard's Canonical log.
//!
//! Each wake it takes every queued Batch as one group: append them all, sync once, record their
//! outcomes in the Operation directory, then acknowledge. Between groups it seals the active log
//! by size or age and sweeps expired Op ids. Any filesystem or directory error is fatal: the
//! writer fails every waiting and later Batch, and the Shard must be reopened, which recovers
//! the durable committed prefix.
use super::active::{self, batch_crc_append, Recovered};
use super::compaction::CompactionPool;
use super::metrics::{Budget, LogMetrics};
use super::pk::PkWrites;
use super::{pack, Ack, AppendError, Committed, LogError, Prepared, Shared};
use crate::config::EngineConfig;
use crate::fs::FsFile;
use crate::manifest::{ManifestDelta, ManifestError, PackStats};
use std::panic::{catch_unwind, AssertUnwindSafe};
use std::sync::mpsc::{Receiver, RecvTimeoutError, SyncSender};
use std::sync::Arc;
use std::time::Instant;
use thoth_format::{
    restamp_frame_seq, BatchCommit, BatchStart, DocKey, FileHeader, LogRecord, RecordBody,
};
use tokio::sync::OwnedSemaphorePermit;

pub(crate) struct Request {
    pub prepared: Prepared,
    /// Backlog and ingest-byte budget, released when the request is dropped after its group.
    pub _permits: (OwnedSemaphorePermit, OwnedSemaphorePermit),
}

/// What the writer serves. Compaction's requests go through it so they never race a seal.
pub(crate) enum Message {
    Batch(Request),
    /// Reserve `count` Pack ids below the next active log's: the writer seals the active log (or
    /// rotates it, when empty) to an id past them, and replies with the first one.
    Reserve {
        count: u64,
        reply: SyncSender<Result<u64, LogError>>,
    },
    /// Publish a compaction's swap with its outputs' statistics, then move the readers' view.
    Publish {
        delta: ManifestDelta,
        stats: Vec<(u64, PackStats)>,
        reply: SyncSender<Result<(), LogError>>,
    },
}

pub(crate) struct Writer {
    shared: Arc<Shared>,
    file: Box<dyn FsFile>,
    header: FileHeader,
    next_seq: u64,
    config: EngineConfig,
    metrics: LogMetrics,
    budgets: [Budget; 2],
    pool: Arc<CompactionPool>,
    /// When the active log received its first Batch; `None` while it is empty.
    first_batch_at: Option<u64>,
    last_sweep: u64,
    last_gc: u64,
    /// The last sweep hit its batch limit: continue on the next tick.
    sweep_pending: bool,
    failure: Option<Arc<LogError>>,
}

impl Writer {
    pub fn new(
        shared: Arc<Shared>,
        recovered: Recovered,
        config: EngineConfig,
        metrics: LogMetrics,
        budgets: [Budget; 2],
        pool: Arc<CompactionPool>,
    ) -> Self {
        let now = shared.clock.now_ms();
        let empty = recovered.committed_len == FileHeader::LEN as u64;
        metrics.active_bytes.set(recovered.committed_len as f64);
        Self {
            shared,
            file: recovered.file,
            header: recovered.header,
            next_seq: recovered.committed_seq + 1,
            config,
            metrics,
            budgets,
            pool,
            // A recovered log's age is unknown: count it from now.
            first_batch_at: (!empty).then_some(now),
            last_sweep: now,
            last_gc: now,
            sweep_pending: false,
            failure: None,
        }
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
    }

    fn serve(&mut self, rx: &Receiver<Message>) {
        loop {
            match rx.recv_timeout(self.config.log.maintenance_interval) {
                Ok(first) => {
                    let (mut group, mut requests) = (Vec::new(), Vec::new());
                    for m in std::iter::once(first).chain(rx.try_iter()) {
                        match m {
                            Message::Batch(r) => group.push(r),
                            other => requests.push(other),
                        }
                    }
                    if !group.is_empty() {
                        self.commit_group(group);
                    }
                    for r in requests {
                        self.serve_compaction(r);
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

    fn serve_compaction(&mut self, request: Message) {
        match request {
            Message::Batch(_) => unreachable!("Batches are grouped"),
            Message::Reserve { count, reply } => {
                let outcome = match self.stopped() {
                    Some(e) => Err(e),
                    None => self.seal(count).map_err(|e| {
                        self.fail(e);
                        self.stopped().expect("just failed")
                    }),
                };
                let _ = reply.send(outcome);
            }
            Message::Publish {
                delta,
                stats,
                reply,
            } => {
                let outcome = match self.stopped() {
                    Some(e) => Err(e),
                    None => self.publish_compaction(delta, stats),
                };
                let _ = reply.send(outcome);
            }
        }
    }

    /// A conflicting delta publishes nothing and is the caller's error; any other failure may
    /// have left `CURRENT` naming the new manifest, so it is fatal, as in a seal.
    fn publish_compaction(
        &mut self,
        mut delta: ManifestDelta,
        stats: Vec<(u64, PackStats)>,
    ) -> Result<(), LogError> {
        let shared = Arc::clone(&self.shared);
        let mut next = shared.stats().packs.clone();
        for id in &delta.remove_packs {
            next.remove(id);
        }
        next.extend(stats);
        delta.pack_stats = Some(next.clone());
        let published = match shared.manifests.publish(delta) {
            Ok(m) => m,
            Err(e @ ManifestError::Conflict(_)) => return Err(e.into()),
            Err(e) => {
                self.fail(e.into());
                return Err(self.stopped().expect("just failed"));
            }
        };
        let pin = shared
            .manifests
            .pin()
            .expect("a manifest was just published");
        debug_assert_eq!(pin.manifest().manifest_id, published.manifest_id);
        shared.stats().packs = next;
        // shortcut: the block-directory cache keeps the inputs' open handles until it evicts
        // them, so their disk space frees up to `pack.max_open_packs` Packs late; evict them
        // here once the cache has a removal (ds2.18 reworks it).
        shared.view.write().unwrap_or_else(|p| p.into_inner()).pin = pin;
        Ok(())
    }

    fn fail(&mut self, error: LogError) {
        tracing::error!(%error, "canonical log writer failed; the Shard must be reopened");
        self.failure = Some(Arc::new(error));
    }

    fn commit_group(&mut self, mut group: Vec<Request>) {
        let outcome = match &self.failure {
            Some(e) => Err(Arc::clone(e)),
            None => self.write_group(&mut group).map_err(|e| {
                self.fail(e);
                Arc::clone(self.failure.as_ref().unwrap())
            }),
        };
        match outcome {
            Ok(acks) => {
                for (request, ack) in group.iter().zip(acks) {
                    self.shared.ops.resolve(&request.prepared.op_id, &Ok(ack));
                }
            }
            Err(e) => {
                for request in &group {
                    self.shared.ops.resolve(
                        &request.prepared.op_id,
                        &Err(AppendError::Failed(e.clone())),
                    );
                }
            }
        }
        drop(group);
        self.budgets.iter().for_each(Budget::report);
    }

    fn write_group(&mut self, group: &mut [Request]) -> Result<Vec<Ack>, LogError> {
        let fs = &*self.shared.fs;
        // One commit time per group, read at its start: each BatchCommit carries it, and those
        // frames are the bytes the sync makes durable, so it cannot be read after the sync.
        let now = self.shared.clock.now_ms();
        if self.file.len() == FileHeader::LEN as u64 {
            self.first_batch_at = Some(now);
        }
        let mut acks = Vec::with_capacity(group.len());
        let mut frame = Vec::new();
        let mut indexed = Vec::new();
        for request in group.iter_mut() {
            let p = &mut request.prepared;
            let first_seq = self.next_seq;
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
                    committed_at_ms: now,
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
        let started = Instant::now();
        self.file.sync_data()?;
        let took = started.elapsed();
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
        let outcomes: Vec<_> = group
            .iter()
            .zip(&acks)
            .map(|(r, ack)| (&r.prepared.op_id[..], r.prepared.payload_hash, *ack, now))
            .collect();
        let mut writes = PkWrites::new();
        // Puts this group makes Dead revisions, for compaction's dead-fraction trigger.
        let mut dead = Vec::new();
        for (request, ack) in group.iter().zip(&acks) {
            for (i, pk, is_put) in &request.prepared.pk_writes {
                let doc_key = DocKey {
                    origin_shard_id: self.header.origin_shard_id,
                    put_seq: ack.first_seq + 1 + *i as u64,
                };
                // Later mutations of the same key overwrite earlier ones.
                if let Some(Some(earlier)) = writes.insert(pk.clone(), is_put.then_some(doc_key)) {
                    dead.push(earlier.put_seq);
                }
            }
        }
        let (ops, pk) = (&self.shared.ops, &self.shared.pk);
        for key in writes.keys() {
            if let Some(current) = pk.get(key)? {
                dead.push(current.put_seq);
            }
        }
        if !dead.is_empty() {
            let manifest = Arc::clone(self.shared.view().pin.manifest());
            self.shared.stats().note_dead(&manifest, &dead);
        }
        pk.wait_for_room();
        let mut batch = ops.database().batch();
        ops.stage(&mut batch, &outcomes, committed.seq);
        pk.stage(&mut batch, &writes, committed.seq);
        ops.commit(batch)?;
        pk.note_committed(committed.seq);
        self.report_pk(committed.seq);
        fs.crash_point("commit.recorded")?;
        self.metrics.groups.increment(1);
        self.metrics.group_batches.record(group.len() as f64);
        Ok(acks)
    }

    fn report_pk(&self, committed_seq: u64) {
        let durable = self.shared.pk.durable_seq();
        self.metrics.pk_seq.set(durable as f64);
        self.metrics
            .pk_lag
            .set(committed_seq.saturating_sub(durable) as f64);
        self.metrics
            .memtable_pool
            .set(self.shared.pk.memtable_bytes() as f64);
        self.metrics
            .pk_stall_seconds
            .set(self.shared.pk.stall_seconds());
        self.metrics
            .pk_frozen_peak
            .set(self.shared.pk.frozen_peak() as f64);
    }

    fn maintain(&mut self) -> Result<(), LogError> {
        // Flushes finish in the background: advance the durable watermark between groups too.
        self.shared.pk.poll_durable();
        self.report_pk(self.shared.committed().seq);
        let now = self.shared.clock.now_ms();
        let log = self.config.log.clone();
        if let Some(first) = self.first_batch_at {
            let aged = now.saturating_sub(first) >= log.seal_age.as_millis() as u64;
            if aged || self.file.len() >= log.seal_size_bytes {
                self.seal(0)?;
            }
        }
        let gc_every = self.config.manifest.gc_interval.as_millis() as u64;
        if now.saturating_sub(self.last_gc) >= gc_every {
            // Not fatal: a failed GC leaves garbage, and the next run recomputes reachability.
            if let Err(error) = self.shared.manifests.gc() {
                tracing::warn!(%error, "manifest GC failed");
            }
            self.last_gc = now;
        }
        let due =
            now.saturating_sub(self.last_sweep) >= log.op_id_sweep_interval.as_millis() as u64;
        if self.sweep_pending || due {
            // One bounded batch per tick, so a large expiry backlog never stalls a group commit.
            let limit = log.op_id_sweep_batch_entries as usize;
            let (swept, examined) = self.shared.ops.sweep(now, limit)?;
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

    /// Seals the active log into a Pack, swaps in an empty active log, publishes the Pack in a
    /// new manifest, then swaps both into the readers' view. The new active log's id is
    /// `reserve` past the next one; those ids are compaction's, returned as the first. An empty
    /// active log is not sealed but rotated, its own id then being the first reserved.
    fn seal(&mut self, reserve: u64) -> Result<u64, LogError> {
        let shared = Arc::clone(&self.shared);
        let fs = &*shared.fs;
        let committed = shared.committed();
        let empty = committed.len == FileHeader::LEN as u64;
        // Redundant today: GC never touches ids at or above the manifest's active_pack_id, which
        // this one is, and it must not rely on the guard alone, which drops on the error path
        // after the seal committed. It keeps seals on the same protocol as compaction's outputs,
        // whose ids sit below active_pack_id and which only staging protects.
        let _staged = shared.manifests.stage(&[self.header.pack_id]);
        let built = if empty {
            None
        } else {
            let built = pack::seal(
                fs,
                &*self.file,
                &self.header,
                committed.len,
                &shared.paths.segments,
                &self.config.pack,
                &self.pool,
            )?;
            self.metrics.seal_peak.set(built.peak as f64);
            // The directory must not depend on this log once it is gone.
            shared.ops.persist()?;
            Some(built)
        };
        let first_reserved = self.header.pack_id + u64::from(!empty);
        let next = FileHeader {
            pack_id: first_reserved + reserve,
            first_seq: built
                .as_ref()
                .map_or(self.header.first_seq, |b| b.info.last_seq + 1),
            ..self.header
        };
        // Readers keep the old active log through their handle until the view swap below.
        let file = active::create(fs, &shared.paths.docs, &next)?;
        let pack_stats = {
            let mut stats = shared.stats();
            if let Some(b) = &built {
                let dead_puts = std::mem::take(&mut stats.active_dead);
                stats.packs.insert(
                    b.info.pack_id,
                    PackStats {
                        puts: b.puts,
                        dead_puts,
                    },
                );
            }
            stats.packs.clone()
        };
        shared.manifests.publish(ManifestDelta {
            add_packs: built.into_iter().map(|b| b.info).collect(),
            active_pack_id: Some(next.pack_id),
            committed_seq: Some(committed.seq),
            pk_directory_seq: Some(shared.pk.durable_seq()),
            pack_stats: Some(pack_stats),
            ..Default::default()
        })?;
        let pin = shared
            .manifests
            .pin()
            .expect("a manifest was just published");
        let reader: Arc<dyn FsFile> = Arc::from(fs.open(&shared.paths.active)?);
        let mut view = shared.view.write().unwrap_or_else(|p| p.into_inner());
        self.file = file;
        self.header = next;
        view.pin = pin;
        view.active = reader;
        shared.active_index().clear();
        shared
            .committed
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .len = FileHeader::LEN as u64;
        drop(view);
        self.first_batch_at = None;
        if !empty {
            self.metrics.seals.increment(1);
        }
        self.metrics.active_bytes.set(FileHeader::LEN as f64);
        Ok(first_reserved)
    }
}

/// Appends one framing record. Its op id and count were checked at admission.
fn encode(out: &mut Vec<u8>, seq: u64, body: RecordBody) {
    LogRecord { seq, body }
        .encode(out)
        .expect("Batch framing is within the limits checked at admission");
}

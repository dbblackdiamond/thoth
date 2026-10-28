//! The single serialized writer of a Shard's Canonical log.
//!
//! Each wake it takes every queued Batch as one group: append them all, sync once, record their
//! outcomes in the Operation directory, then acknowledge. Between groups it seals the active log
//! by size or age and sweeps expired Op ids. Any filesystem or directory error is fatal: the
//! writer fails every waiting and later Batch, and the Shard must be reopened, which recovers
//! the durable committed prefix.
use super::active::{self, batch_crc_append, Recovered};
use super::metrics::{Budget, LogMetrics};
use super::{pack, Ack, AppendError, Committed, LogError, Prepared, Shared};
use crate::config::EngineConfig;
use crate::fs::FsFile;
use std::panic::{catch_unwind, AssertUnwindSafe};
use std::sync::mpsc::{Receiver, RecvTimeoutError};
use std::sync::Arc;
use std::time::Instant;
use thoth_format::{restamp_frame_seq, BatchCommit, BatchStart, FileHeader, LogRecord, RecordBody};
use tokio::sync::OwnedSemaphorePermit;

pub(crate) struct Request {
    pub prepared: Prepared,
    /// Backlog and ingest-byte budget, released when the request is dropped after its group.
    pub _permits: (OwnedSemaphorePermit, OwnedSemaphorePermit),
}

pub(crate) struct Writer {
    shared: Arc<Shared>,
    file: Box<dyn FsFile>,
    header: FileHeader,
    next_seq: u64,
    config: EngineConfig,
    metrics: LogMetrics,
    budgets: [Budget; 2],
    /// When the active log received its first Batch; `None` while it is empty.
    first_batch_at: Option<u64>,
    last_sweep: u64,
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
            // A recovered log's age is unknown: count it from now.
            first_batch_at: (!empty).then_some(now),
            last_sweep: now,
            sweep_pending: false,
            failure: None,
        }
    }

    /// Serves until the Shard is dropped. A panic is caught and turned into a writer failure, so
    /// no waiter is left without an outcome; the writer then keeps failing whatever arrives.
    pub fn run(mut self, rx: Receiver<Request>) {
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

    fn serve(&mut self, rx: &Receiver<Request>) {
        loop {
            match rx.recv_timeout(self.config.log.maintenance_interval) {
                Ok(first) => {
                    let mut group = vec![first];
                    group.extend(rx.try_iter());
                    self.commit_group(group);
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
            let (mut at, mut crc) = (0usize, 0u32);
            for (i, &len) in p.frame_lens.iter().enumerate() {
                let frame = &mut p.frames[at..at + len as usize];
                crc = batch_crc_append(crc, restamp_frame_seq(frame, first_seq + 1 + i as u64));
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
        self.shared.ops.record(&outcomes, committed.seq)?;
        fs.crash_point("commit.recorded")?;
        self.metrics.groups.increment(1);
        self.metrics.group_batches.record(group.len() as f64);
        Ok(acks)
    }

    fn maintain(&mut self) -> Result<(), LogError> {
        let now = self.shared.clock.now_ms();
        let log = self.config.log.clone();
        if let Some(first) = self.first_batch_at {
            let aged = now.saturating_sub(first) >= log.seal_age.as_millis() as u64;
            if aged || self.file.len() >= log.seal_size_bytes {
                self.seal()?;
            }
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

    /// Seals the active log into a Pack, then swaps in an empty active log.
    fn seal(&mut self) -> Result<(), LogError> {
        let shared = Arc::clone(&self.shared);
        let fs = &*shared.fs;
        let committed_len = shared.committed().len;
        let info = pack::seal(
            fs,
            &*self.file,
            &self.header,
            committed_len,
            &shared.paths.segments,
            &self.config.pack,
            &self.metrics,
        )?;
        // The directory must not depend on this log once it is gone.
        shared.ops.persist()?;
        let next = FileHeader {
            pack_id: self.header.pack_id + 1,
            first_seq: info.last_seq + 1,
            ..self.header
        };
        let file = active::stage(fs, &shared.paths.docs, &next)?;
        {
            // Rename and publish under the write side, so a replay snapshot pairs the Pack list
            // with the log at the path; a later failure leaves the view matching the disk.
            let mut view = shared.view.write().unwrap_or_else(|p| p.into_inner());
            active::install(fs, &shared.paths.docs)?;
            view.packs.push(info);
            shared
                .committed
                .lock()
                .unwrap_or_else(|p| p.into_inner())
                .len = FileHeader::LEN as u64;
        }
        self.file = file;
        self.header = next;
        self.first_batch_at = None;
        self.metrics.seals.increment(1);
        self.metrics.active_bytes.set(FileHeader::LEN as f64);
        active::finish(fs, &shared.paths.docs)
    }
}

/// Appends one framing record. Its op id and count were checked at admission.
fn encode(out: &mut Vec<u8>, seq: u64, body: RecordBody) {
    LogRecord { seq, body }
        .encode(out)
        .expect("Batch framing is within the limits checked at admission");
}

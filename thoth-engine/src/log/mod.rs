//! The Canonical log of one Shard: a single serialized writer with backlog-driven group commit,
//! committed-prefix recovery, Op id dedupe through the Operation directory, and sealing of the
//! active log into Packs.
//!
//! Layout under the Shard directory:
//! - `docs/active.log`: `FileHeader | frame*`. Only whole Batches inside the synced prefix count.
//! - `docs/segments/doc-{pack_id:06}.pack` and `.dir`: sealed Packs and their block directories.
//! - `derived/directories/`: the fjall database holding the Operation directory (ADR-0004).
use crate::clock::Clock;
use crate::config::EngineConfig;
use crate::fs::{Fs, FsError};
use std::path::{Path, PathBuf};
use std::sync::mpsc;
use std::sync::{Arc, Mutex, RwLock};
use thoth_format::limits::{MAX_BATCH_BYTES, MAX_BATCH_RECORDS, MAX_OP_ID_BYTES, MAX_RECORD_BYTES};
use thoth_format::{FileHeader, FormatError, LogRecord, RecordBody};

mod active;
mod frames;
mod metrics;
mod ops;
mod pack;
mod writer;

pub use metrics::names as metric_names;
pub use pack::PackInfo;

/// Who owns a Shard's files; every file header carries it and opening checks it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ShardIdentity {
    pub tenant_id: u64,
    pub collection_id: u128,
    pub shard_id: u32,
}

/// Outcome of a committed Batch: `first_seq` is its BatchStart, `last_seq` its BatchCommit.
/// Mutation `i` of the Batch has Seq `first_seq + 1 + i`; a Put's Seq is its DocKey's put_seq.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Ack {
    pub first_seq: u64,
    pub last_seq: u64,
}

/// Why a Shard cannot open, replay or keep writing.
#[derive(Debug, thiserror::Error)]
pub enum LogError {
    #[error(transparent)]
    Fs(#[from] FsError),
    /// Bytes that fail their checks and cannot be a torn tail: acknowledged data was damaged.
    #[error("{path}: corrupt at offset {offset}: {error}")]
    Corrupt {
        path: PathBuf,
        offset: u64,
        error: FormatError,
    },
    /// Checksum-valid content that breaks Batch framing, Seq order, identity or file layout.
    #[error("{path}: {reason}")]
    Inconsistent { path: PathBuf, reason: String },
    #[error("operation directory: {0}")]
    OpDirectory(#[from] fjall::Error),
    /// The writer stopped (it panicked, or the Shard is closing).
    #[error("{0}")]
    WriterStopped(String),
}

/// Why a Batch was not acknowledged.
#[derive(Debug, Clone, thiserror::Error)]
pub enum AppendError {
    /// A record, primary key, op id or record count over its limit (`thoth_format::limits`).
    #[error("batch refused: {0}")]
    Refused(FormatError),
    #[error("batch of {bytes} record bytes exceeds the limit of {MAX_BATCH_BYTES}")]
    BatchBytesTooLarge { bytes: usize },
    #[error("BatchStart and BatchCommit are framing written by the log, not mutations")]
    NotAMutation,
    /// Every Batch needs an Op id, so a retry can be recognised.
    #[error("the op id is empty")]
    EmptyOpId,
    /// The Op id is remembered with different content.
    #[error("op id already used for a batch with different content")]
    OpIdConflict,
    /// The writer failed (a failed sync is fatal) or the Operation directory failed. The Batch
    /// may or may not be durable: reopen the Shard and retry with the same Op id.
    #[error("canonical log failed: {0}")]
    Failed(Arc<LogError>),
}

struct Paths {
    docs: PathBuf,
    active: PathBuf,
    segments: PathBuf,
}

impl Paths {
    fn new(root: &Path) -> Self {
        let docs = root.join("docs");
        Self {
            active: docs.join(active::ACTIVE_LOG),
            segments: docs.join("segments"),
            docs,
        }
    }
}

/// The sealed Packs. The writer takes the write side only while it renames a new active log in
/// and publishes the Pack, so a reader snapshotting under the read side sees a matching pair of
/// Pack list and active log.
struct View {
    packs: Vec<PackInfo>,
}

#[derive(Debug, Clone, Copy)]
struct Committed {
    /// Last committed Seq, or the active log's `first_seq - 1` before its first Batch.
    seq: u64,
    /// Bytes of the active log covered by committed Batches, header included.
    len: u64,
}

struct Shared {
    fs: Arc<dyn Fs>,
    paths: Paths,
    /// Frame reads fetch at least this many bytes.
    read_chunk: usize,
    view: RwLock<View>,
    /// Grows with each group commit; reset only while the writer holds `view`'s write side.
    committed: Mutex<Committed>,
    ops: ops::OpDirectory,
    clock: Arc<dyn Clock>,
}

impl Shared {
    fn view(&self) -> std::sync::RwLockReadGuard<'_, View> {
        self.view.read().unwrap_or_else(|p| p.into_inner())
    }

    fn committed(&self) -> Committed {
        *self.committed.lock().unwrap_or_else(|p| p.into_inner())
    }

    /// Visits every committed record with `seq >= from_seq`, in Seq order: the Packs, except
    /// those `skip_pack` names, then the committed prefix of the active log.
    fn replay(
        &self,
        from_seq: u64,
        skip_pack: impl Fn(&PackInfo) -> bool,
        mut visit: impl FnMut(&LogRecord),
    ) -> Result<(), LogError> {
        // Snapshot under the lock, read without it. An open handle keeps reading this active log
        // even if a seal renames a new one over it, and Packs are immutable.
        // shortcut: nothing pins the snapshot's Packs yet; once GC deletes Packs (ds2.3), replay
        // must hold a manifest Pin.
        let (packs, committed, active) = {
            let view = self.view();
            let committed = self.committed();
            let active = if committed.seq >= from_seq {
                Some(self.fs.open(&self.paths.active)?)
            } else {
                None
            };
            (view.packs.clone(), committed, active)
        };
        let mut filtered = |r: &LogRecord| {
            if r.seq >= from_seq {
                visit(r)
            }
        };
        for p in packs
            .iter()
            .filter(|p| p.last_seq >= from_seq && !skip_pack(p))
        {
            pack::read_pack(
                &*self.fs,
                &pack::pack_path(&self.paths.segments, p.pack_id),
                &mut filtered,
            )?;
        }
        if let Some(file) = active {
            active::scan(
                &*file,
                &self.paths.active,
                committed.len,
                self.read_chunk,
                &mut filtered,
            )?;
        }
        Ok(())
    }
}

/// A Batch encoded at the API boundary, before its Seqs are known.
struct Prepared {
    op_id: Vec<u8>,
    payload_hash: [u8; 32],
    /// Mutation frames encoded at Seq 0; the writer restamps them.
    frames: Vec<u8>,
    frame_lens: Vec<u32>,
}

/// Checks the batch limits and encodes the mutations. The payload hash is over the frames at
/// Seq 0, so it identifies the content independent of where it lands in the log.
fn prepare(op_id: Vec<u8>, mutations: Vec<RecordBody>) -> Result<Prepared, AppendError> {
    if op_id.is_empty() {
        return Err(AppendError::EmptyOpId);
    }
    if op_id.len() > MAX_OP_ID_BYTES {
        return Err(AppendError::Refused(FormatError::OpIdTooLarge {
            len: op_id.len(),
        }));
    }
    if mutations.len() > MAX_BATCH_RECORDS {
        return Err(AppendError::Refused(FormatError::BatchTooLarge {
            count: mutations.len(),
        }));
    }
    let mut bytes = 0;
    for m in &mutations {
        if let RecordBody::Put(p) = m {
            let len = p.record_bytes();
            if len > MAX_RECORD_BYTES {
                return Err(AppendError::Refused(FormatError::RecordTooLarge { len }));
            }
            bytes += len;
        }
    }
    if bytes > MAX_BATCH_BYTES {
        return Err(AppendError::BatchBytesTooLarge { bytes });
    }
    let mut frames = Vec::new();
    let mut frame_lens = Vec::with_capacity(mutations.len());
    for body in mutations {
        if matches!(body, RecordBody::BatchStart(_) | RecordBody::BatchCommit(_)) {
            return Err(AppendError::NotAMutation);
        }
        let before = frames.len();
        LogRecord { seq: 0, body }
            .encode(&mut frames)
            .map_err(AppendError::Refused)?;
        frame_lens.push((frames.len() - before) as u32);
    }
    Ok(Prepared {
        op_id,
        payload_hash: *blake3::hash(&frames).as_bytes(),
        frames,
        frame_lens,
    })
}

/// One open Shard's Canonical log. Dropping it stops the writer after the queued Batches.
pub struct Shard {
    shared: Arc<Shared>,
    tx: Option<mpsc::Sender<writer::Request>>,
    thread: Option<std::thread::JoinHandle<()>>,
    backlog: metrics::Budget,
    ingest: metrics::Budget,
}

impl Shard {
    /// Opens or creates the Shard at `root`: cleans up an interrupted seal, cuts an incomplete
    /// trailing Batch, refuses corruption, brings the Operation directory up to the committed
    /// prefix, then starts the writer. `config` must already be validated.
    ///
    /// Metric handles are created here, so a [`crate::telemetry::Telemetry`] scope around this
    /// call receives the writer's metrics too.
    pub fn open(
        fs: Arc<dyn Fs>,
        root: &Path,
        identity: ShardIdentity,
        config: EngineConfig,
        clock: Arc<dyn Clock>,
    ) -> Result<Self, LogError> {
        let paths = Paths::new(root);
        let read_chunk = config.pack.block_target_max_bytes as usize;
        fs.create_dir_all(&paths.segments)?;
        let base = FileHeader {
            tenant_id: identity.tenant_id,
            collection_id: identity.collection_id,
            origin_shard_id: identity.shard_id,
            pack_id: 1,
            first_seq: 1,
            block_codec: 0,
        };
        let has_active = active::prepare_dir(&*fs, &paths.docs)?;
        if !has_active {
            if pack::any_pack(&*fs, &paths.segments)? {
                return Err(LogError::Inconsistent {
                    path: paths.active.clone(),
                    reason: "Packs exist but the active log is missing".into(),
                });
            }
            active::create(&*fs, &paths.docs, &base)?;
        }
        let ops = ops::OpDirectory::open(&root.join("derived").join("directories"), &config)?;
        // Read before recovery may cut anything: a tail the directory saw acknowledged is damage,
        // not a torn write.
        let acknowledged = ops.applied_seq()?;
        // Nothing is modified until every check has passed.
        let scanned =
            active::scan_active(&*fs, &paths.active, &identity, read_chunk, acknowledged)?;
        let (packs, leftovers) =
            pack::open_packs(&*fs, &paths.segments, &identity, scanned.header())?;
        check_contiguous(&packs, scanned.header(), &paths)?;
        pack::remove_leftovers(&*fs, &paths.segments, &leftovers)?;
        let recovered = scanned.cut()?;

        let committed = Committed {
            seq: recovered.committed_seq,
            len: recovered.committed_len,
        };
        let shared = Arc::new(Shared {
            fs,
            paths,
            read_chunk,
            view: RwLock::new(View { packs }),
            committed: Mutex::new(committed),
            ops,
            clock,
        });
        ops::catch_up(&shared, config.log.op_directory_catch_up_batches as usize)?;

        let metrics = metrics::LogMetrics::new();
        let backlog = metrics::Budget::new(
            config.log.group_commit_max_backlog_batches.into(),
            metrics.backlog.clone(),
        );
        let ingest = metrics::Budget::new(config.memory.ingest_bytes, metrics.ingest_pool.clone());
        let (tx, rx) = mpsc::channel();
        let writer = writer::Writer::new(
            Arc::clone(&shared),
            recovered,
            config,
            metrics,
            [backlog.clone(), ingest.clone()],
        );
        let thread = std::thread::Builder::new()
            .name(format!("thoth-log-{}", identity.shard_id))
            .spawn(move || writer.run(rx))
            .map_err(FsError::Io)?;
        Ok(Self {
            shared,
            tx: Some(tx),
            thread: Some(thread),
            backlog,
            ingest,
        })
    }

    /// Appends one Batch and resolves once it is durable. A retry with the same Op id and the
    /// same content inside the retention window returns the recorded outcome without appending;
    /// a retry while the first attempt is in flight waits for it.
    ///
    /// Any record but the `BatchStart`/`BatchCommit` framing is accepted, including the engine's
    /// own Delete job records (`DeleteDocKeys`, `DeleteJobDone`): the delete worker (ds2.8)
    /// appends them through this same path. Gating client batches is the caller's job.
    pub async fn append_batch(
        &self,
        op_id: Vec<u8>,
        mutations: Vec<RecordBody>,
    ) -> Result<Ack, AppendError> {
        let prepared = prepare(op_id, mutations)?;
        // Bytes first: a Batch waiting for bytes holds no backlog unit, so the backlog counts only
        // Batches whose bytes are reserved (L10).
        let bytes = self.ingest.acquire(prepared.frames.len() as u64).await;
        let permits = (self.backlog.acquire(1).await, bytes);
        let now = self.shared.clock.now_ms();
        let rx = match self
            .shared
            .ops
            .admit(&prepared.op_id, prepared.payload_hash, now)?
        {
            ops::Admission::Recorded(ack) => return Ok(ack),
            ops::Admission::Wait(rx) => {
                drop(permits);
                self.backlog.report();
                self.ingest.report();
                rx
            }
            ops::Admission::Submit(rx) => {
                let op_id = prepared.op_id.clone();
                let request = writer::Request {
                    prepared,
                    _permits: permits,
                };
                let tx = self.tx.as_ref().expect("sender lives as long as the Shard");
                if tx.send(request).is_err() {
                    self.shared.ops.resolve(&op_id, &Err(writer_gone()));
                }
                rx
            }
        };
        rx.await.unwrap_or_else(|_| Err(writer_gone()))
    }

    /// Last committed Seq.
    pub fn committed_seq(&self) -> u64 {
        self.shared.committed().seq
    }

    /// Sealed Packs in Seq order, for the manifest.
    pub fn packs(&self) -> Vec<PackInfo> {
        self.shared.view().packs.clone()
    }

    /// Visits every committed record with `seq >= from_seq` in Seq order, for rebuilding derived
    /// state. It reads a snapshot taken when it starts, so it never holds up commits or seals.
    pub fn replay(&self, from_seq: u64, visit: impl FnMut(&LogRecord)) -> Result<(), LogError> {
        self.shared.replay(from_seq, |_| false, visit)
    }
}

fn writer_gone() -> AppendError {
    AppendError::Failed(Arc::new(LogError::WriterStopped(
        "the canonical log writer has stopped".into(),
    )))
}

impl Drop for Shard {
    fn drop(&mut self) {
        drop(self.tx.take());
        if let Some(thread) = self.thread.take() {
            let _ = thread.join();
        }
    }
}

/// Packs and the active log must cover one gapless Seq range from Seq 1, with pack_ids 1, 2, ...
///
/// shortcut: anchored at Seq 1 and pack_id 1 until the manifest (ds2.3) names the first retained
/// Pack; canonical compaction and GC then move the anchor.
fn check_contiguous(
    packs: &[PackInfo],
    active: &FileHeader,
    paths: &Paths,
) -> Result<(), LogError> {
    let mut next = 1;
    for (i, p) in packs.iter().enumerate() {
        if p.first_seq != next || p.pack_id != i as u64 + 1 {
            return Err(LogError::Inconsistent {
                path: pack::pack_path(&paths.segments, p.pack_id),
                reason: format!(
                    "Pack {} starts at Seq {} but Pack {} at Seq {next} was expected",
                    p.pack_id,
                    p.first_seq,
                    i + 1
                ),
            });
        }
        next = p.last_seq + 1;
    }
    let expected_pack = packs.len() as u64 + 1;
    if active.first_seq != next || active.pack_id != expected_pack {
        return Err(LogError::Inconsistent {
            path: paths.active.clone(),
            reason: format!(
                "active log is Pack {} from Seq {} but Pack {expected_pack} from Seq {next} was \
                 expected",
                active.pack_id, active.first_seq
            ),
        });
    }
    Ok(())
}

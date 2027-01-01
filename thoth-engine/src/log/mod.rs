//! The Canonical log of one Shard: a single serialized writer with backlog-driven group commit,
//! committed-prefix recovery, Op id dedupe through the Operation directory, and sealing of the
//! active log into Packs.
//!
//! Layout under the Shard directory:
//! - `docs/active.log`: `FileHeader | frame*`. Only whole Batches inside the synced prefix count.
//! - `docs/segments/doc-{pack_id:06}.pack` and `.dir`: Packs and their block directories. A seal
//!   renames the rotated log here with a footer appended; compaction writes blocked Packs.
//! - `derived/directories/`: the fjall database holding the Operation and PK directories
//!   (ADR-0004), when the Shard has an Engine of its own ([`Shard::open`]). Shards opened through
//!   one [`Engine`] share its Database instead.
use crate::clock::Clock;
use crate::config::EngineConfig;
use crate::fs::{Fs, FsError, FsFile};
use crate::manifest::{
    GcReport, Manifest, ManifestDelta, ManifestError, ManifestStore, Pin, ReplicaRole,
    ReplicaState, RetentionPin,
};
use serde::{Deserialize, Serialize};
use std::collections::HashSet;
use std::path::{Path, PathBuf};
use std::sync::mpsc;
use std::sync::{Arc, Mutex, RwLock, RwLockWriteGuard};
use std::time::{Duration, Instant};
use thoth_format::limits::{MAX_BATCH_BYTES, MAX_BATCH_RECORDS, MAX_OP_ID_BYTES, MAX_RECORD_BYTES};
use thoth_format::{
    validate_payload, EntryId, FileHeader, FormatError, LogRecord, PeekedFrame, RecordBody,
    RecordKind,
};
pub use thoth_format::{MembershipRecord, ReplicationCheckpoint};
use tokio::sync::OwnedSemaphorePermit;

mod active;
#[doc(hidden)]
pub mod cache;
mod compaction;
mod engine;
mod frames;
pub(crate) mod metrics;
mod ops;
pub(crate) mod pack;
pub(crate) mod pk;
mod prefix_crc;
pub(crate) mod read;
mod sealer;
mod shard_copy;
pub(crate) mod throttle;
pub(crate) mod view;
mod writer;

#[doc(hidden)]
pub use compaction::PoolHold;
pub use compaction::{CompactionOutcome, CompactionReport};
pub use engine::{Engine, Memtables, MEMTABLE_ENTRY_BYTES};
pub use metrics::names as metric_names;
pub use metrics::Share;
pub use pack::PackInfo;
pub(crate) use read::FieldRead;
pub use read::Revision;
pub use shard_copy::{importing, Directory, ShardExport, ShardImport};
pub use view::SearchView;

/// Who owns a Shard's files; every file header carries it and opening checks it.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct ShardIdentity {
    pub tenant_id: u64,
    pub collection_id: u128,
    pub shard_id: u32,
}

impl ShardIdentity {
    /// The fjall keyspace holding this Shard's `directory` ("ops" or "pk") in its Engine's
    /// Database: unique per identity, in fjall's documented name charset.
    #[doc(hidden)]
    pub fn keyspace_name(&self, directory: &str) -> String {
        // Persisted (manifest pk_root/ops_root, every Database): never derive it from `label`.
        format!(
            "{directory}.{}.{:x}.{}",
            self.tenant_id, self.collection_id, self.shard_id
        )
    }

    /// `{tenant}.{collection:x}.{shard}`: the `shard` label on the gauges each Shard reports on
    /// its own (`metric_names`), unique per identity.
    pub fn label(&self) -> String {
        format!(
            "{}.{:x}.{}",
            self.tenant_id, self.collection_id, self.shard_id
        )
    }
}

/// Outcome of a committed Batch: `first_seq` is its BatchStart, `last_seq` its BatchCommit.
/// Mutation `i` of the Batch has Seq `first_seq + 1 + i`; a Put's Seq is its DocKey's put_seq.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct Ack {
    pub first_seq: u64,
    pub last_seq: u64,
}

/// What [`Shard::append_batch_within`] came to: the Batch's [`Ack`], and whether this call
/// appended it. `deduped` when it did not: its Op id was committed before, or another call
/// with it was in flight and appended it, and the Ack is that Batch's.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct Appended {
    pub ack: Ack,
    pub deduped: bool,
}

/// What a client Batch took of its Shard's Ingest throttle ([`Shard::pass_throttle`]): given back
/// once dropped, unless the Batch is appended or proposed.
pub struct Passed {
    shared: Arc<Shared>,
    seqs: u64,
}

impl Passed {
    /// The Batch is appended, or proposed to its Replication group.
    pub fn spend(mut self) {
        self.seqs = 0;
    }
}

impl Drop for Passed {
    fn drop(&mut self) {
        if self.seqs > 0 {
            self.shared.throttle.give_back(self.seqs);
        }
    }
}

/// A Batch as its Shard's Primary Replica encodes it for the Replication group
/// ([`Shard::prepare_replicated`]): its Op id and its mutation frames at Seq 0, which every
/// Replica applies alike ([`Shard::apply_committed`]).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ReplicatedBatch {
    pub op_id: Vec<u8>,
    pub frames: Vec<u8>,
}

/// A committed entry of a Shard's Replication WAL that carries a Batch, with what makes every
/// Replica apply it alike: the time the Primary Replica proposed it at and the Op id retention
/// period it proposed it under.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CommittedBatch {
    pub entry: EntryId,
    pub proposed_at_ms: u64,
    pub op_id_retention_ms: u64,
    pub batch: ReplicatedBatch,
}

/// How far a Shard with a Replication group has applied its committed entries: the last entry
/// applied, the last Seq, and the replicated logical time Op id expiry reads (INVARIANTS.md RS1).
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct AppliedPosition {
    pub entry: Option<EntryId>,
    pub seq: u64,
    pub logical_time_ms: u64,
}

/// What a Shard with a Replication group's open established from its durable Replication
/// checkpoint and its Canonical log (INVARIANTS.md RS4).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Reopened {
    /// The durable Replication checkpoint's entry: the cut the open started from.
    pub cut: Option<EntryId>,
    /// The Applied position: the entry of the last Batch past the cut, or the cut's when none.
    pub position: Option<EntryId>,
    /// Whether the Membership, and the time Op ids are expired through, are known through
    /// `position`: no entry lies between it and `cut`, or the Replication WAL gave those there
    /// ([`Shard::recovered`]). Until then no manifest publishes the live Replication checkpoint,
    /// whose Membership may be older and which expires Op ids through the cut's time.
    pub membership_known: bool,
}

/// A Shard with a Replication group's live Replication checkpoint, which every manifest
/// published carries once its Membership is known, and what its open established.
pub(crate) struct Live {
    checkpoint: ReplicationCheckpoint,
    reopened: Reopened,
}

type Applied = Arc<Mutex<Option<Live>>>;

fn live(applied: &Applied) -> std::sync::MutexGuard<'_, Option<Live>> {
    applied.lock().unwrap_or_else(|p| p.into_inner())
}

/// Where one [`Shard::append_shipped_timed`] spent its time, for a caller that sums it.
#[derive(Debug, Clone, Copy, Default, PartialEq)]
pub struct ShipTimes {
    /// Checking that the records are whole Batches and encoding them again, hashes compared.
    pub checks: Duration,
    /// Queued for the writer, behind its maintenance between groups (a full log's seal).
    pub queued: Duration,
    /// Writing the frames to the active log, their Seqs and CRCs stamped.
    pub write: Duration,
    /// Its one sync.
    pub sync: Duration,
    /// Waiting for frozen PK memtables to flush (`Engine::wait_for_room`).
    pub room: Duration,
    /// Staging the Operation directory's entries.
    pub ops: Duration,
    /// Gathering and staging the PK directory's.
    pub pk: Duration,
    /// Committing the directories' one batch, and rotating memtables over budget.
    pub commit: Duration,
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
    /// An import into this Shard directory has not finished ([`ShardImport`]): what it wrote
    /// is not a Shard yet. An import begun there again starts over.
    #[error("{0}: an import into this directory has not finished")]
    Importing(PathBuf),
    #[error("operation directory: {0}")]
    OpDirectory(#[from] fjall::Error),
    #[error(transparent)]
    Manifest(#[from] ManifestError),
    /// The writer stopped (it panicked, or the Shard is closing).
    #[error("{0}")]
    WriterStopped(String),
    /// The writer panicked while it held this committed entry, applying it or a group with it
    /// (`Shard::apply_committed`, `Shard::apply_without_batch`): not its disk failing, so its
    /// Replica halts the Shard rather than stop its Node (INVARIANTS.md RS2). The writer then
    /// fails every later request, as after any panic.
    #[error("the canonical log writer panicked applying the entry")]
    WriterPanicked,
    /// Compaction inputs that are not listed, not seq-adjacent, or past `pk_directory_seq`.
    #[error("compaction refused: {0}")]
    CompactionRefused(String),
    /// The Engine already has a Shard of this identity open: two writers would share its
    /// directories.
    #[error("Shard {0:?} is already open in this engine")]
    AlreadyOpen(ShardIdentity),
    /// The Engine removed this identity's keyspaces (`remove_shard_keyspaces`,
    /// `retire_shard_keyspaces`): it is not opened again, a retired one only once an import has
    /// copied it anew, so its leftover files are not served next to empty directories.
    #[error("Shard {0:?} was dropped from this engine")]
    Dropped(ShardIdentity),
    /// [`Shard::ship_log`] cannot ship whole Batches from `seq`: it is not a Batch's first Seq,
    /// or compaction dropped records past it (CL9). A Replica that needs them is bootstrapped
    /// from files.
    #[error("the log cannot be shipped from Seq {seq}: {reason}")]
    NotShippable { seq: u64, reason: String },
    /// The Shard has a Replication group: it opens only with one
    /// ([`Engine::open_replicated_shard`]), so no Batch reaches it outside its group (RS1).
    #[error("Shard {0:?} has a Replication group: open it with one")]
    Replicated(ShardIdentity),
    /// The Shard holds Batches written without a Replication group: it is not opened with one.
    #[error("Shard {0:?} holds Batches written without a Replication group")]
    NotReplicated(ShardIdentity),
    /// A Shard with a Replication group whose Replication checkpoint and Canonical log do not
    /// establish one applied prefix: it does not serve, and names why; it never guesses a
    /// position (RS4). Its Replica does not start, so no Shard snapshot reaches it: it rejoins
    /// under a new Replica generation once its group can take it back (thoth-ng-5eyq.26).
    #[error("{path}: no consistent Applied position, the Replica does not serve: {reason}")]
    NoAppliedPosition { path: PathBuf, reason: String },
}

/// Why a Batch was not acknowledged.
#[derive(Debug, Clone, thiserror::Error)]
pub enum AppendError {
    /// A record, primary key, op id or record count over its limit (`thoth_format::limits`), or
    /// a vector value outside f16's finite range.
    #[error("batch refused: {0}")]
    Refused(FormatError),
    #[error("batch of {bytes} record bytes exceeds the limit of {MAX_BATCH_BYTES}")]
    BatchBytesTooLarge { bytes: usize },
    #[error("BatchStart and BatchCommit are framing written by the log, not mutations")]
    NotAMutation,
    /// An inline vector that a registered vector definition of its field refuses (ds2.9):
    /// its field twice in one Put, other rows or dimensions, or a value that is not finite.
    #[error("vector of field {field_id} refused: {reason}")]
    InvalidVector { field_id: u16, reason: String },
    /// Every Batch needs an Op id, so a retry can be recognised.
    #[error("the op id is empty")]
    EmptyOpId,
    /// The Op id is remembered with different content.
    #[error("op id already used for a batch with different content")]
    OpIdConflict,
    /// Op ids starting with [`RESERVED_OP_ID_PREFIX`] are the engine's own.
    #[error("op ids starting with the reserved prefix are the engine's")]
    ReservedOpId,
    /// `DeleteByFilter`, `DeleteDocKeys`, `DeleteJobDone` and `PrimaryTermMarker` are the
    /// engine's own records: a forged one could delete any DocKey or set any snapshot cut.
    #[error("Delete job records are the engine's, appended under its reserved Op ids")]
    EngineRecord,
    /// The writer failed (a failed sync is fatal) or the Operation directory failed. The Batch
    /// may or may not be durable: reopen the Shard and retry with the same Op id.
    #[error("canonical log failed: {0}")]
    Failed(Arc<LogError>),
    /// Only from [`Shard::append_batch_within`]: the Batch was still waiting for the Ingest
    /// throttle or an ingest budget when its bound passed. Nothing was appended.
    /// `retry_after` is the throttle's estimate of when it admits a Batch again, a lower
    /// bound, when the throttle held the Batch; `None` when a budget did.
    #[error("held by ingest backpressure past the bound")]
    Backpressure { retry_after: Option<Duration> },
    /// This Replica is not its Shard's Primary Replica (CL7). Nothing was appended: retry on
    /// the Primary Replica with the same Op id.
    #[error("this Replica is not its Shard's Primary Replica")]
    NotPrimaryReplica,
    /// The caller's Primary term is below this Replica's (CL5). Nothing was appended: retry
    /// under the current Primary term with the same Op id.
    #[error("Primary term {primary_term} is below this Replica's {current}")]
    StalePrimaryTerm { primary_term: u64, current: u64 },
    /// Only from [`Shard::append_shipped`]: the records are not whole Batches from this
    /// Replica's next Seq, `next_seq`, or this Replica is not a Secondary Replica (CL10).
    /// Nothing was appended: ship again from `next_seq`.
    #[error("shipped records refused at Seq {next_seq}: {reason}")]
    ShipRefused { next_seq: u64, reason: String },
    /// This Shard has a Replication group: it takes Batches only as its committed entries
    /// ([`Shard::apply_committed`]). Nothing was appended: send the Batch to its Primary Replica.
    #[error("this Shard takes Batches only through its Replication group")]
    Replicated,
    /// Only from [`Shard::apply_committed`]: this Shard was opened without a Replication group.
    #[error("this Shard has no Replication group")]
    NotReplicated,
    /// Only from [`Shard::apply_committed`]: the entry is at or below the last one applied, so
    /// it was applied before and is not applied again (RS1).
    #[error("entry {entry:?} is at or below the applied entry {applied:?}")]
    EntryApplied { entry: EntryId, applied: EntryId },
}

pub(crate) struct Paths {
    pub root: PathBuf,
    docs: PathBuf,
    active: PathBuf,
    /// A rotated active log until its background seal is published.
    sealing: PathBuf,
    pub segments: PathBuf,
}

impl Paths {
    fn new(root: &Path) -> Self {
        let docs = root.join("docs");
        Self {
            root: root.to_owned(),
            active: docs.join(active::ACTIVE_LOG),
            sealing: docs.join(active::SEALING_LOG),
            segments: docs.join("segments"),
            docs,
        }
    }
}

/// What readers resolve Seqs against: the committed manifest's Packs and a read handle on the
/// active log. A seal does its I/O first, then takes the write side only to swap both in, so a
/// reader holding the read side sees one consistent pair throughout.
struct View {
    /// Pins the manifest, so GC keeps every Pack a reader may resolve through it.
    pin: Pin,
    /// A rotated log whose Pack is not in the view's manifest yet: it holds the Seqs between
    /// the manifest's last Pack and the active log.
    sealing: Option<Arc<SealingLog>>,
    active: Arc<dyn FsFile>,
}

/// A rotated active log, read by `get` and replays until its background seal is published.
struct SealingLog {
    file: Arc<dyn FsFile>,
    /// Its last Seq, a BatchCommit's.
    last_seq: u64,
    /// Its length, every byte committed.
    len: u64,
    index: active::ActiveIndex,
}

#[derive(Debug, Clone, Copy)]
struct Committed {
    /// Last committed Seq, or the active log's `first_seq - 1` before its first Batch.
    seq: u64,
    /// Bytes of the active log covered by committed Batches, header included.
    len: u64,
}

pub(crate) struct Shared {
    pub fs: Arc<dyn Fs>,
    pub paths: Paths,
    /// Frame reads fetch at least this many bytes.
    pub read_chunk: usize,
    view: RwLock<View>,
    /// Grows with each group commit; reset only while the writer holds `view`'s write side.
    committed: Mutex<Committed>,
    /// Point-read start offsets in the committed active log; reset with the active log.
    active_index: Mutex<active::ActiveIndex>,
    index_stride: u64,
    ops: ops::OpDirectory,
    pub pk: pk::PkDirectory,
    /// The visibility worker's lagging PK directory (`visibility`).
    pub vis: fjall::Keyspace,
    /// The Seq `vis` is durably applied through: compaction keeps every Put past it, which
    /// the worker's recovery replays (VG3).
    pub(crate) vis_durable: std::sync::atomic::AtomicU64,
    /// The Seq `vis` is applied through, journaled but not yet synced (`sync_visibility`).
    pub(crate) vis_applied: std::sync::atomic::AtomicU64,
    /// Held across each visibility worker step, so a Shard's workers take turns.
    pub(crate) visibility_turn: Mutex<()>,
    /// On a Shard with a Replication group, the last Seq of the last engine Batch (a Delete
    /// job's record) it applied, or its committed Seq at open if none since
    /// ([`Shard::job_records_applied_through`]).
    job_records: std::sync::atomic::AtomicU64,
    /// Committed Seq minus `visibility_seq`, and minus the compaction horizon (per `shard`).
    visibility_lag: [::metrics::Gauge; 5],
    /// Rate limits client appends while the indexing lag is over the freshness target.
    pub(crate) throttle: throttle::Throttle,
    pub manifests: Arc<ManifestStore>,
    /// Leads this Shard's keys in the Engine's block and `.dir` caches.
    cache_tag: u64,
    pub(crate) clock: Arc<dyn Clock>,
    pub engine: Arc<engine::EngineInner>,
    /// One lock per vector Index definition, held across a Codebook install and the staging
    /// sweep at open, by every handle of this Shard.
    install_locks: Mutex<std::collections::HashMap<u64, Arc<Mutex<()>>>>,
    /// `Some` on a Shard with a Replication group: how far it has applied its committed
    /// entries, its live Replication checkpoint. Set at open, then moved by the writer alone,
    /// after each group it applies; read by every manifest publish (RS4).
    applied: Applied,
    /// Tests only: the writer panics as it answers the reply of this index in a group of
    /// committed entries ([`Shard::panic_answering_committed`]); `u64::MAX`, none.
    pub(crate) panic_answering: std::sync::atomic::AtomicU64,
}

impl Drop for Shared {
    /// The Shard's close already released its cache entries, but a compactor or Deriver
    /// holding this state may have read since: release whatever it cached too.
    fn drop(&mut self) {
        self.engine.caches.release(self.cache_tag);
    }
}

impl Shared {
    /// The Replica's role and Primary term, as the committed manifest records them.
    fn replica(&self) -> ReplicaState {
        self.manifests
            .current()
            .map(|m| m.replica)
            .unwrap_or_default()
    }

    /// `Some` on a Shard with a Replication group: how far it has applied its entries.
    pub(crate) fn applied(&self) -> Option<AppliedPosition> {
        live(&self.applied).as_ref().map(|l| AppliedPosition {
            entry: l.checkpoint.entry,
            seq: l.checkpoint.seq,
            logical_time_ms: l.checkpoint.logical_time_ms,
        })
    }

    /// `Some` on a Shard with a Replication group: its live Replication checkpoint.
    pub(crate) fn live_checkpoint(&self) -> Option<ReplicationCheckpoint> {
        live(&self.applied).as_ref().map(|l| l.checkpoint.clone())
    }

    /// The writer's: `checkpoint` is now how far the Shard has applied.
    pub(crate) fn set_live_checkpoint(&self, checkpoint: ReplicationCheckpoint) {
        if let Some(l) = live(&self.applied).as_mut() {
            l.checkpoint = checkpoint;
        }
    }

    /// The Replication checkpoint of the committed manifest: what a power cut now would reopen
    /// from. Sweeps, compaction of expired Batch metadata and a rebuild's skipped Packs remove
    /// only Op ids expired at it, never at the live one (RS4, `spec/recovery`); `None` without a
    /// group.
    pub(crate) fn durable_checkpoint(&self) -> Option<ReplicationCheckpoint> {
        let m = self.manifests.current()?;
        m.replication_checkpoint().ok().flatten()
    }

    /// The time through which a Shard with a Replication group may remove Op ids: its durable
    /// Replication checkpoint's, `None` until an entry expired one (RS4). Every later entry,
    /// whatever retention it carries, finds them expired too (RS1), so none needs one removed.
    pub(crate) fn durable_expiry(&self) -> Option<u64> {
        self.durable_checkpoint()?.op_ids_expired_through_ms
    }

    /// Refuses an append on a Replica that is not its Shard's Primary Replica (CL7), and on a
    /// Shard whose Batches come only from its Replication group (RS1).
    fn check_writes(&self) -> Result<(), AppendError> {
        if self.applied().is_some() {
            return Err(AppendError::Replicated);
        }
        match self.replica().role {
            ReplicaRole::PrimaryReplica => Ok(()),
            ReplicaRole::SecondaryReplica => Err(AppendError::NotPrimaryReplica),
        }
    }

    /// The Seq compaction may drop dead Puts through: the PK directory's durable runs name
    /// their successors, and the visibility worker has durably consumed them, so neither
    /// replays a dropped Put.
    pub(crate) fn compaction_horizon(&self) -> u64 {
        let vis = self.vis_durable.load(std::sync::atomic::Ordering::Acquire);
        self.pk.durable_seq().min(vis)
    }

    /// Whether Segments are derived from this Shard's Packs: a Deriver is attached, or one
    /// built Segments before. Compaction then keeps what the Deriver has yet to read (CC2).
    pub(crate) fn derived(&self, m: &Manifest) -> bool {
        self.throttle.derived() || !m.segments.is_empty()
    }

    /// Syncs the Engine's journal if `vis` was applied past its durable Seq, and moves that Seq
    /// up to what the sync covers. Compaction calls it before reading the horizon, so the
    /// visibility worker's steps never sync the journal every Shard's commits wait on (5bq).
    pub(crate) fn sync_visibility(&self) -> Result<(), LogError> {
        use std::sync::atomic::Ordering;
        // Acquire: pairs with the worker's Release after its batch commit.
        let applied = self.vis_applied.load(Ordering::Acquire);
        if applied > self.vis_durable.load(Ordering::Acquire) {
            self.engine.db.persist(fjall::PersistMode::SyncData)?;
            // Release: pairs with compaction's Acquire; it orders nothing else.
            self.vis_durable.fetch_max(applied, Ordering::Release);
        }
        Ok(())
    }

    /// Sets the visibility lag and retention pin gauges against `committed_seq`, and moves the
    /// ingest throttle: the writer's on each commit and maintenance tick, so they trail a
    /// worker's step by at most `log.maintenance_interval`.
    pub(crate) fn report_visibility(&self, committed_seq: u64) {
        let now = self.clock.now_ms();
        let active = self.committed().len.saturating_sub(FileHeader::LEN as u64);
        let (visibility_seq, frontier, settled, pending, pinned, bytes) = {
            let view = self.view();
            let m = view.pin.manifest();
            let visibility_seq = m.derived_checkpoints.visibility_seq;
            let frontier = visibility_seq.min(m.segment_coverage());
            // A submitted Delete job settles only once completed.
            let pending = &m.visibility.pending_jobs;
            let jobs = pending.iter().map(|j| j.command_seq - 1);
            let settled = jobs.fold(frontier, u64::min);
            let oldest = m.retention_pins.iter().map(|p| p.taken_at_ms).min();
            let held_back = (m.canonical_checkpoint()).saturating_sub(m.retained_seq());
            let pinned = oldest.map(|t| (now.saturating_sub(t), held_back));
            // The unsettled log in whole Packs, then the sealing and active logs past them.
            let unsettled = m.packs.partition_point(|p| p.last_seq <= settled);
            let packs: u64 = m.packs[unsettled..].iter().map(|p| p.bytes).sum();
            let sealing = view.sealing.as_ref().map_or(0, |s| s.len);
            let bytes = packs + sealing + active;
            (
                visibility_seq,
                frontier,
                settled,
                pending.len(),
                pinned,
                bytes,
            )
        };
        let [generation, horizon, jobs, pin_age, held_back] = &self.visibility_lag;
        generation.set(committed_seq.saturating_sub(visibility_seq) as f64);
        horizon.set(committed_seq.saturating_sub(self.compaction_horizon()) as f64);
        jobs.set(pending as f64);
        let (age_ms, seqs) = pinned.unwrap_or_default();
        pin_age.set(age_ms as f64 / 1000.0);
        held_back.set(seqs as f64);
        self.throttle
            .update(now, committed_seq, frontier, settled, bytes);
    }

    /// The Engine's Projection index cache and this Shard's tag in it.
    pub(crate) fn projection_cache(
        &self,
    ) -> (
        &cache::Lru<read::ProjectionKey, Box<read::ProjectionIndex>>,
        u64,
    ) {
        (&self.engine.caches.projections, self.cache_tag)
    }

    /// The Engine's caches and this Shard's tag in them.
    pub(crate) fn caches(&self) -> (Arc<read::Caches>, u64) {
        (Arc::clone(&self.engine.caches), self.cache_tag)
    }

    /// Deletes the files no live root reaches (`ManifestStore::gc`), then frees the resident
    /// IVF lists and closes the index file handles of files the committed manifest no longer
    /// names (P6): a merged-away or rebuilt Segment's lists leave the pool, and its handles
    /// close, with the GC that removes them, even one that failed part way.
    pub(crate) fn gc(&self) -> Result<GcReport, ManifestError> {
        let report = self.manifests.gc();
        if let Some(m) = self.manifests.current() {
            let live: std::collections::HashSet<&str> = m
                .segments
                .iter()
                .flat_map(|s| s.indexes.iter().flat_map(|i| i.files.iter()))
                .map(String::as_str)
                .collect();
            self.engine
                .caches
                .release_files(self.cache_tag, |f| live.contains(f));
        }
        report
    }

    /// The install lock of vector Index definition `definition_id` on this Shard.
    pub(crate) fn install_lock(&self, definition_id: u64) -> Arc<Mutex<()>> {
        let mut locks = self.install_locks.lock().unwrap_or_else(|p| p.into_inner());
        Arc::clone(locks.entry(definition_id).or_default())
    }

    fn view(&self) -> std::sync::RwLockReadGuard<'_, View> {
        self.view.read().unwrap_or_else(|p| p.into_inner())
    }

    /// Publishes `delta` and moves the readers' view onto the result. The view's pin only
    /// moves forward: a publisher that lost a race with a newer one (a seal, a Segment build)
    /// leaves the newer pin in place, so any thread may publish without racing a seal.
    pub(crate) fn publish(&self, delta: ManifestDelta) -> Result<Arc<Manifest>, LogError> {
        let new_generation = delta.visibility.is_some();
        let manifest = self.manifests.publish(delta)?;
        let pin = self.manifests.pin().expect("a manifest was just published");
        drop(self.advance_view(pin, None));
        if new_generation {
            // Drop the sets of runs the generation no longer lists (VG6, thoth-ng-cnny): views
            // pinned before hold theirs by Arc, or read the still-pinned file again.
            let live: std::collections::HashSet<u64> =
                manifest.visibility.files().map(|r| r.run_id).collect();
            let tag = self.cache_tag;
            (self.engine.caches.exclusions).retain(|k| k.0 != tag || live.contains(&k.1));
        }
        Ok(manifest)
    }

    /// Under the view's write lock (which holds no I/O): installs `pin` only if its manifest is
    /// newer than the view's, and `active` always. A pin not installed, or replaced, is
    /// dropped, which releases it for GC. The caller keeps the guard while it resets state that
    /// must change together with the active log.
    fn advance_view(
        &self,
        pin: Pin,
        active: Option<Arc<dyn FsFile>>,
    ) -> RwLockWriteGuard<'_, View> {
        let mut view = self.view.write().unwrap_or_else(|p| p.into_inner());
        if pin.manifest().manifest_id > view.pin.manifest().manifest_id {
            view.pin = pin;
        }
        if let Some(active) = active {
            view.active = active;
        }
        view
    }

    fn committed(&self) -> Committed {
        *self.committed.lock().unwrap_or_else(|p| p.into_inner())
    }

    pub(crate) fn committed_seq(&self) -> u64 {
        self.committed().seq
    }

    fn active_index(&self) -> std::sync::MutexGuard<'_, active::ActiveIndex> {
        self.active_index.lock().unwrap_or_else(|p| p.into_inner())
    }

    /// Visits every committed record with `from_seq <= seq <= through`, in Seq order: the
    /// Packs, except those `skip_pack` names, then the committed prefix of the active log. A
    /// Pack begun before `from_seq` is read from its `.dir`'s block at or before it, each log
    /// from its sparse frame index's entry at or before it, and each stops past `through`, so a
    /// step over a few records of a large Pack or log reads about those.
    pub(crate) fn replay(
        &self,
        from_seq: u64,
        through: u64,
        skip_pack: impl Fn(&PackInfo) -> bool,
        mut visit: impl FnMut(&LogRecord),
    ) -> Result<(), LogError> {
        self.replay_while(from_seq, through, skip_pack, |r| {
            visit(r);
            true
        })
    }

    /// [`Self::replay`] until `visit` returns false: a long scan can stop as soon as it has
    /// what it needs, or its caller is closing.
    pub(crate) fn replay_while(
        &self,
        from_seq: u64,
        through: u64,
        skip_pack: impl Fn(&PackInfo) -> bool,
        mut visit: impl FnMut(&LogRecord) -> bool,
    ) -> Result<(), LogError> {
        let mut more = true;
        self.replay_reads(from_seq, through, skip_pack, |read| {
            let mut filtered = |r: &LogRecord| {
                if (from_seq..=through).contains(&r.seq) {
                    more = visit(r);
                }
                more
            };
            match read {
                Read::Pack(path, offset) => {
                    pack::read_pack_while(&*self.fs, &path, offset, &mut filtered)?
                }
                Read::Log {
                    file,
                    path,
                    start,
                    end,
                    sealed,
                } => active::scan_from(file, path, start, end, self.read_chunk, through, |r| {
                    r.seq <= sealed || filtered(r)
                })?,
            }
            Ok(more)
        })
    }

    /// The committed frames from `from_seq` on, in Seq order, as stored and unparsed, until
    /// `visit` returns false: read where [`Self::replay_while`] reads the records, each checked
    /// by its block's CRC or by its own.
    pub(crate) fn replay_frames_while(
        &self,
        from_seq: u64,
        mut visit: impl FnMut(PeekedFrame<'_>) -> bool,
    ) -> Result<(), LogError> {
        let mut more = true;
        self.replay_reads(
            from_seq,
            u64::MAX,
            |_| false,
            |read| {
                let mut filtered = |f: PeekedFrame<'_>| {
                    if f.seq >= from_seq {
                        more = visit(f);
                    }
                    more
                };
                match read {
                    Read::Pack(path, offset) => {
                        pack::read_pack_frames(&*self.fs, &path, offset, &mut filtered)?
                    }
                    Read::Log {
                        file,
                        path,
                        start,
                        end,
                        sealed,
                    } => active::scan_frames_from(file, path, start, end, |f| {
                        f.seq <= sealed || filtered(f)
                    })?,
                }
                Ok(more)
            },
        )
    }

    /// Hands `read`, in Seq order, each place holding committed records with `from_seq <= seq
    /// <= through`, until it returns false: the Packs, except those `skip_pack` names, then the
    /// committed prefix of the sealing and active logs. A Pack begun before `from_seq` is read
    /// from its `.dir`'s block at or before it, each log from its sparse frame index's entry at
    /// or before it.
    fn replay_reads(
        &self,
        from_seq: u64,
        through: u64,
        skip_pack: impl Fn(&PackInfo) -> bool,
        mut read: impl FnMut(Read<'_>) -> Result<bool, LogError>,
    ) -> Result<(), LogError> {
        // Copy the view under the lock, read without it, so a long replay never holds up a seal.
        // The pin keeps the Packs from GC; the handle keeps reading this active log after a seal
        // renames a new one over it. Rotation swaps the index under the same lock, so each
        // offset belongs to the file it is read from.
        let header = FileHeader::LEN as u64;
        let (pin, sealing, active, committed, active_start) = {
            let view = self.view();
            let start = self.active_index().start_for(from_seq).unwrap_or(header);
            (
                view.pin.clone(),
                view.sealing.clone(),
                Arc::clone(&view.active),
                self.committed(),
                start,
            )
        };
        for p in pin
            .manifest()
            .packs
            .iter()
            .filter(|p| p.last_seq >= from_seq && p.first_seq <= through && !skip_pack(p))
        {
            let segments = &self.paths.segments;
            let offset = match p.first_seq < from_seq {
                true => pack::seq_offset(&*self.fs, segments, p.pack_id, from_seq)?,
                false => None,
            };
            if !read(Read::Pack(pack::pack_path(segments, p.pack_id), offset))? {
                return Ok(());
            }
        }
        // Between a seal's publish and its view swap, a newer pin may already list the Pack
        // while the old log still holds its records: read each Seq from one place.
        let mut sealed = pin.manifest().canonical_checkpoint();
        if let Some(s) = sealing.filter(|s| s.last_seq > sealed) {
            if s.last_seq >= from_seq && sealed < through {
                let log = Read::Log {
                    file: &*s.file,
                    path: &self.paths.sealing,
                    start: s.index.start_for(from_seq).unwrap_or(header),
                    end: s.len,
                    sealed,
                };
                if !read(log)? {
                    return Ok(());
                }
            }
            sealed = s.last_seq;
        }
        if committed.seq >= from_seq.max(sealed + 1) && sealed < through {
            read(Read::Log {
                file: &*active,
                path: &self.paths.active,
                start: active_start,
                end: committed.len,
                sealed,
            })?;
        }
        Ok(())
    }
}

/// A place [`Shared::replay_reads`] hands its reader.
enum Read<'a> {
    /// A Pack, from the block at the offset its `.dir` gives, or from its start.
    Pack(PathBuf, Option<u64>),
    /// A log's committed bytes from the frame at `start` to `end`, its Seqs through `sealed`
    /// read from elsewhere.
    Log {
        file: &'a dyn FsFile,
        path: &'a Path,
        start: u64,
        end: u64,
        sealed: u64,
    },
}

/// A Batch encoded at the API boundary, before its Seqs are known.
struct Prepared {
    op_id: Vec<u8>,
    payload_hash: [u8; 32],
    /// Mutation frames encoded at Seq 0; the writer restamps them.
    frames: Vec<u8>,
    frame_lens: Vec<u32>,
    /// PK directory writes, in mutation order: (mutation index, Primary key, is a Put).
    pk_writes: Vec<(usize, Vec<u8>, bool)>,
    /// The Delete job records of an engine Batch, in order (ds2.39).
    job_writes: Vec<pk::JobWrite>,
    /// A vector the registered definitions refuse (SC7). Decided after the Op id is admitted,
    /// so a retry of a Batch committed before a registration still gets its Ack.
    refused: Option<AppendError>,
    /// A shipped Batch's BatchStart Seq and commit time, which the writer keeps (CL10).
    shipped: Option<(u64, u64)>,
    /// The Primary term the caller appends under, which the writer checks (CL5).
    primary_term: Option<u64>,
    /// A Primary term marker's: the role the writer takes with it (CL7).
    promotes: Option<ReplicaState>,
    /// A committed entry's: its id and its commit time, the replicated logical time (RS1).
    entry: Option<(EntryId, u64)>,
}

/// Leads the Op ids of the Batches the engine appends itself (Delete jobs); client Batches
/// may not use it, so neither dedupes onto the other.
pub const RESERVED_OP_ID_PREFIX: &[u8] = b"\0thoth/";

/// Checks the batch limits and encodes the mutations. The payload hash is over the frames at
/// Seq 0, so it identifies the content independent of where it lands in the log.
fn prepare(
    op_id: Vec<u8>,
    mutations: Vec<RecordBody>,
    validate_payloads: bool,
    vector_rules: &[(u16, u32, std::ops::RangeInclusive<u32>)],
) -> Result<Prepared, AppendError> {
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
    // One CBOR map keyed by u16 field id (F8), so every committed payload projects. Checked
    // after the cheaper size limits, and without building values: memory stays bounded.
    for m in mutations.iter().filter(|_| validate_payloads) {
        if let RecordBody::Put(p) = m {
            validate_payload(&p.payload).map_err(AppendError::Refused)?;
        }
    }
    // A vector the field's registered definitions would skip is refused (SC7).
    let mut refused = None;
    'puts: for m in mutations.iter().filter(|_| !vector_rules.is_empty()) {
        if let RecordBody::Put(p) = m {
            for v in &p.vectors {
                for (_, dims, rows) in vector_rules.iter().filter(|(f, ..)| *f == v.field_id) {
                    let reason = if p
                        .vectors
                        .iter()
                        .filter(|w| w.field_id == v.field_id)
                        .count()
                        > 1
                    {
                        "the field twice in one Put".into()
                    } else if !rows.contains(&(v.rows() as u32)) {
                        format!("{} rows, not {}..={}", v.rows(), rows.start(), rows.end())
                    } else if v.dims() != *dims as usize {
                        format!("{} dimensions, not {dims}", v.dims())
                    } else if !v.is_finite() {
                        "a value that is not finite".into()
                    } else {
                        continue;
                    };
                    refused = Some(AppendError::InvalidVector {
                        field_id: v.field_id,
                        reason,
                    });
                    break 'puts;
                }
            }
        }
    }
    let mut frames = Vec::new();
    let mut frame_lens = Vec::with_capacity(mutations.len());
    let mut pk_writes = Vec::new();
    let mut job_writes = Vec::new();
    let engine = op_id.starts_with(RESERVED_OP_ID_PREFIX);
    for (i, body) in mutations.into_iter().enumerate() {
        match &body {
            RecordBody::BatchStart(_) | RecordBody::BatchCommit(_) => {
                return Err(AppendError::NotAMutation)
            }
            RecordBody::Put(p) => pk_writes.push((i, p.pk.clone(), true)),
            RecordBody::DeleteById { pk } => pk_writes.push((i, pk.clone(), false)),
            _ if !engine => return Err(AppendError::EngineRecord),
            _ => job_writes.extend(pk::JobWrite::of(&body)),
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
        pk_writes,
        job_writes,
        refused,
        shipped: None,
        primary_term: None,
        promotes: None,
        entry: None,
    })
}

/// Checks that `records` are whole Batches from Seq `next_seq` on, and encodes each as `prepare`
/// does, carrying its Seq and commit time. The payload hash must be the BatchStart's: the
/// mutations then encode to the frames shipped, so the writer writes those bytes (CL10).
fn prepare_shipped(records: Vec<LogRecord>, next_seq: u64) -> Result<Vec<Prepared>, AppendError> {
    let refuse = |reason: String| AppendError::ShipRefused { next_seq, reason };
    let (mut batches, mut seq) = (Vec::new(), next_seq);
    let mut records = records.into_iter();
    while let Some(first) = records.next() {
        let RecordBody::BatchStart(start) = first.body else {
            return Err(refuse(format!("Seq {} is not a BatchStart", first.seq)));
        };
        if first.seq != seq {
            return Err(refuse(format!(
                "a Batch at Seq {} where {seq} is next",
                first.seq
            )));
        }
        let mut mutations = Vec::new();
        let commit = loop {
            let next = seq + 1 + mutations.len() as u64;
            let Some(r) = records.next() else {
                return Err(refuse(format!("the Batch at Seq {seq} has no BatchCommit")));
            };
            if r.seq != next {
                return Err(refuse(format!("Seq {} where {next} is next", r.seq)));
            }
            match r.body {
                RecordBody::BatchCommit(c) => break c,
                RecordBody::BatchStart(_) => {
                    return Err(refuse(format!("Seq {next} nests a Batch")))
                }
                body => mutations.push(body),
            }
        };
        let n = mutations.len();
        if commit.op_id != start.op_id
            || commit.actual_count as usize != n
            || start.expected_count as usize != n
        {
            return Err(refuse(format!("the Batch at Seq {seq} is not whole")));
        }
        // Delete job records only under the engine's Op ids, as on the Primary Replica.
        let mut p =
            prepare(start.op_id, mutations, false, &[]).map_err(|e| refuse(e.to_string()))?;
        if p.payload_hash != start.payload_hash {
            return Err(refuse(format!(
                "the Batch at Seq {seq} fails its payload hash"
            )));
        }
        p.shipped = Some((seq, commit.committed_at_ms));
        seq += n as u64 + 2;
        batches.push(p);
    }
    Ok(batches)
}

/// One open Shard's Canonical log. Dropping it stops the writer after the queued Batches.
pub struct Shard {
    shared: Arc<Shared>,
    tx: Option<mpsc::Sender<writer::Message>>,
    thread: Option<std::thread::JoinHandle<()>>,
    /// Holds a sender to the writer, so it is dropped before the writer is joined.
    compactor: Option<Arc<compaction::Compactor>>,
    /// Stops the background compaction worker when dropped.
    compaction_stop: Option<mpsc::Sender<()>>,
    compaction_thread: Option<std::thread::JoinHandle<()>>,
    /// Stops the background visibility worker when dropped.
    visibility_stop: Option<mpsc::Sender<()>>,
    visibility_thread: Option<std::thread::JoinHandle<()>>,
    get_seconds: ::metrics::Histogram,
    /// Zeroed on close: a closed Shard reports nothing.
    /// This Shard's labeled gauges, the derived worker's included: its close zeroes them.
    shard_gauges: Vec<::metrics::Gauge>,
    /// Dropped after the writer joins (fields drop after `Drop::drop`), releasing the identity.
    _slot: engine::Slot,
}

impl Shard {
    /// Opens or creates the Shard at `root` in an [`Engine`] of its own, whose fjall Database
    /// lives at `root/derived/directories`: cleans up an interrupted seal, cuts an incomplete
    /// trailing Batch, refuses corruption, brings the Operation and PK directories up to the
    /// committed prefix, then starts the writer. `config` must already be validated.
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
        Engine::open(&root.join("derived").join("directories"), config)?
            .open_shard(fs, root, identity, clock)
    }

    /// `replicated`: the Shard has a Replication group, and takes Batches only as its committed
    /// entries ([`Shard::apply_committed`]). `generation`: its Replica generation, whose
    /// keyspaces it opens (0 but for a Shard snapshot's install).
    fn open_in(
        engine: Arc<engine::EngineInner>,
        fs: Arc<dyn Fs>,
        root: &Path,
        (identity, generation): (ShardIdentity, u64),
        clock: Arc<dyn Clock>,
        replicated: bool,
    ) -> Result<Self, LogError> {
        let config = engine.config.clone();
        let slot = engine.register((identity, generation))?;
        if shard_copy::importing(&*fs, root)? {
            return Err(LogError::Importing(root.to_owned()));
        }
        let paths = Paths::new(root);
        let read_chunk = config.pack.block_target_max_bytes as usize;
        // shortcut: the new `docs/` and `docs/segments/` are not dir-synced into their parents;
        // FaultFs counts directories durable at once, so no test shows the gap (ds2.5 review 11).
        fs.create_dir_all(&paths.segments)?;
        let base = FileHeader {
            tenant_id: identity.tenant_id,
            collection_id: identity.collection_id,
            origin_shard_id: identity.shard_id,
            pack_id: 1,
            first_seq: 1,
            // Every log is sealed in place, so its header names its Pack's layout from the start.
            block_codec: thoth_format::FRAMES_LAYOUT,
        };
        let logs = active::prepare_dir(&*fs, &paths.docs)?;
        if !logs.active {
            if pack::any_pack(&*fs, &paths.segments)? {
                return Err(LogError::Inconsistent {
                    path: paths.active.clone(),
                    reason: "Packs exist but the active log is missing".into(),
                });
            }
            active::create(&*fs, &paths.docs, &base)?;
        }
        let ops = ops::OpDirectory::new(&engine, slot.keyspaces.ops.clone());
        // Read before recovery may cut anything: a tail the directory saw acknowledged is damage,
        // not a torn write. The PK directory's applied Seq is written in the same fjall batches.
        let acknowledged = ops.applied_seq()?;
        let index_stride = config.pack.block_target_min_bytes;
        let metrics = metrics::LogMetrics::new(&identity);
        let mut shard_gauges = metrics.shard_gauges().to_vec();
        shard_gauges.extend(crate::derived::shard_gauges(&identity));
        let scanned = active::scan_active(
            &*fs,
            &paths.active,
            &identity,
            read_chunk,
            index_stride,
            acknowledged,
            &metrics.recovery_peak,
        )?;
        // A sealing log is a rotated active log: only committed Batches, followed by the active
        // log's. Its Pack may be written, published, or neither.
        let sealing = if logs.sealing {
            // Its scan is not the open's recovery work: the gauge stays the active log's.
            let peak = ::metrics::Gauge::noop();
            let s = active::scan_active(
                &*fs,
                &paths.sealing,
                &identity,
                read_chunk,
                index_stride,
                0,
                &peak,
            )?
            .whole()?;
            if s.header.pack_id >= scanned.header().pack_id {
                return Err(LogError::Inconsistent {
                    path: paths.sealing.clone(),
                    reason: format!(
                        "sealing log of Pack {} is not below the active log's {}",
                        s.header.pack_id,
                        scanned.header().pack_id
                    ),
                });
            }
            Some(s)
        } else {
            None
        };
        let (on_disk, leftovers) =
            pack::open_packs(&*fs, &paths.segments, &identity, scanned.header())?;
        let manifests = ManifestStore::open(Arc::clone(&fs), root, identity)?;
        // A Shard with a Replication group reopens from its durable Replication checkpoint, which
        // covers only synced Batches: one past the Canonical log's end, or one this build cannot
        // read, establishes no position (RS4).
        let cut = match manifests.current() {
            Some(m) if replicated && m.replicated => {
                let refuse = |reason| LogError::NoAppliedPosition {
                    path: root.to_owned(),
                    reason,
                };
                let cut = m.replication_checkpoint().map_err(refuse)?;
                let cut = cut.unwrap_or_else(crate::manifest::first_checkpoint);
                let end = scanned.recovered().committed_seq;
                if cut.seq > end {
                    return Err(refuse(format!(
                        "the Replication checkpoint of manifest {} covers Seq {}, past the \
                         Canonical log's end at Seq {end}",
                        m.manifest_id, cut.seq
                    )));
                }
                Some(cut)
            }
            _ => None,
        };
        // Every check passes before the log or the segments are modified. Publishing first is
        // safe: the manifest names only the committed prefix that the cut keeps.
        let manifest = reconcile(
            &manifests,
            on_disk,
            sealing.as_ref(),
            scanned.recovered(),
            &paths,
        )?;
        // A Shard with a Replication group opens only as one, and one is made only of a Shard
        // with no Batch yet, its mark published before anything is applied (RS1).
        let manifest = match (manifest.replicated, replicated) {
            (true, false) => return Err(LogError::Replicated(identity)),
            (false, true)
                if scanned.recovered().committed_seq > 0
                    || sealing.is_some()
                    || !manifest.packs.is_empty() =>
            {
                return Err(LogError::NotReplicated(identity))
            }
            (false, true) => manifests.publish(ManifestDelta {
                replicated: true,
                ..Default::default()
            })?,
            _ => manifest,
        };
        pack::remove_leftovers(&*fs, &paths.segments, &leftovers)?;
        // A sealing log whose Seqs the manifest's Packs already cover was published before the
        // crash, its removal lost; otherwise the writer's seal worker seals it again.
        let sealing = match sealing {
            Some(s) if manifest.canonical_checkpoint() >= s.committed_seq => {
                tracing::info!("removing a sealing log whose Pack is published");
                fs.remove(&paths.sealing)?;
                fs.sync_dir(&paths.docs)?;
                None
            }
            other => other,
        };
        let mut recovered = scanned.cut()?;
        let active: Arc<dyn FsFile> = Arc::from(fs.open(&paths.active)?);

        let pk = pk::PkDirectory::open(
            slot.keyspaces.pk.clone(),
            engine.path.clone(),
            manifest.derived_checkpoints.pk_directory_seq,
        )?;
        let committed = Committed {
            seq: recovered.committed_seq,
            len: recovered.committed_len,
        };
        let index = std::mem::replace(&mut recovered.index, active::ActiveIndex::new(index_stride));
        let pin = manifests.pin().expect("reconcile published a manifest");
        let (sealing_view, sealing) = match sealing {
            Some(mut s) => {
                let index = std::mem::replace(&mut s.index, active::ActiveIndex::new(index_stride));
                let view = SealingLog {
                    file: Arc::from(fs.open(&paths.sealing)?),
                    last_seq: s.committed_seq,
                    len: s.committed_len,
                    index,
                };
                (Some(Arc::new(view)), Some(s))
            }
            None => (None, None),
        };
        let vis_applied = crate::visibility::applied_at_open(&slot.keyspaces.vis)?;
        let job_records = committed.seq.into();
        let shared = Arc::new(Shared {
            fs,
            paths,
            read_chunk,
            view: RwLock::new(View {
                pin,
                sealing: sealing_view,
                active,
            }),
            committed: Mutex::new(committed),
            active_index: Mutex::new(index),
            index_stride,
            ops,
            pk,
            vis: slot.keyspaces.vis.clone(),
            // What `vis` reads back may sit unsynced in the journal (a killed process, or a
            // reopen in this one): it counts only once `sync_visibility` has synced it.
            vis_durable: 0.into(),
            vis_applied: vis_applied.into(),
            visibility_turn: Mutex::default(),
            job_records,
            visibility_lag: metrics.visibility_lag.clone(),
            throttle: throttle::Throttle::new(&config, &metrics, &engine.backlogged),
            manifests: Arc::new(manifests),
            cache_tag: slot.cache_tag,
            clock,
            engine: Arc::clone(&engine),
            install_locks: Mutex::default(),
            panic_answering: u64::MAX.into(),
            applied: Arc::default(),
        });
        // A Shard with a Replication group skips a Pack only if expired at its durable Replication
        // checkpoint, never by this Node's clock (RS4). A Shard installed from a Shard snapshot
        // opens at the snapshot's Replication checkpoint, which the import's Manifest keeps, so
        // its rebuild expires Op ids as the Replica that exported it did (RS6).
        let expiry = match &cut {
            Some(c) => c.op_ids_expired_through_ms,
            None if replicated => None,
            None => ops::expired_through(shared.clock.now_ms(), shared.ops.retention_ms()),
        };
        ops::catch_up(
            &shared,
            identity.shard_id,
            config.log.op_directory_catch_up_batches as usize,
            expiry,
        )?;
        if replicated {
            let cut = cut.unwrap_or_else(crate::manifest::first_checkpoint);
            let checkpoint = applied_at_open(&shared, &cut)?;
            let reopened = Reopened {
                cut: cut.entry,
                position: checkpoint.entry,
                membership_known: checkpoint.entry == cut.entry,
            };
            *live(&shared.applied) = Some(Live {
                checkpoint,
                reopened,
            });
            let applied = Arc::clone(&shared.applied);
            shared.manifests.publish_checkpoints(Box::new(move || {
                let l = live(&applied);
                let l = l.as_ref().filter(|l| l.reopened.membership_known)?;
                Some(l.checkpoint.encode())
            }));
        }
        // Not fatal: garbage left behind costs disk until the next run, which recomputes.
        if let Err(error) = shared.gc() {
            tracing::warn!(%error, "manifest GC on open failed");
        }

        let (tx, rx) = mpsc::channel();
        let compactor = Arc::new(compaction::Compactor::new(
            Arc::clone(&shared),
            tx.clone(),
            config.clone(),
            compaction::PoolHold::new(&engine.compaction),
        ));
        let (interval, nice) = (config.compaction.interval, config.cpu.background_nice);
        let visibility = (config.visibility.interval, config.clone());
        let writer = writer::Writer::new(
            Arc::clone(&shared),
            recovered,
            sealing,
            config,
            metrics,
            [engine.backlog.clone(), engine.ingest.clone()],
            compaction::PoolHold::new(&engine.compaction),
        )?;
        let thread = std::thread::Builder::new()
            .name(format!("thoth-log-{}", identity.shard_id))
            .spawn(move || writer.run(rx))
            .map_err(FsError::Io)?;
        let (compaction_stop, compaction_thread) = if interval.is_zero() {
            (None, None)
        } else {
            let (stop, stopped) = mpsc::channel::<()>();
            let compactor = Arc::clone(&compactor);
            let thread = std::thread::Builder::new()
                .name(format!("thoth-compaction-{}", identity.shard_id))
                .spawn(move || {
                    crate::cores::lower_priority(nice);
                    compaction::background(&compactor, &stopped, interval)
                })
                .map_err(FsError::Io)?;
            (Some(stop), Some(thread))
        };
        let (visibility_stop, visibility_thread) = if visibility.0.is_zero() {
            (None, None)
        } else {
            let (stop, stopped) = mpsc::channel::<()>();
            let handle = ShardHandle {
                shared: Arc::clone(&shared),
                tx: tx.clone(),
            };
            let failures = ::metrics::counter!(
                metric_names::VISIBILITY_FAILURES,
                "shard" => identity.label()
            );
            let thread = std::thread::Builder::new()
                .name(format!("thoth-visibility-{}", identity.shard_id))
                .spawn(move || {
                    crate::visibility::background(&handle, visibility.1, &stopped, &failures)
                })
                .map_err(FsError::Io)?;
            (Some(stop), Some(thread))
        };
        Ok(Self {
            shared,
            tx: Some(tx),
            thread: Some(thread),
            compactor: Some(compactor),
            compaction_stop,
            compaction_thread,
            visibility_stop,
            visibility_thread,
            get_seconds: ::metrics::histogram!(metric_names::GET_SECONDS),
            shard_gauges,
            _slot: slot,
        })
    }

    /// Appends one Batch and resolves once it is durable. A retry with the same Op id and the
    /// same content inside the retention window returns the recorded outcome without appending;
    /// a retry while the first attempt is in flight waits for it.
    ///
    /// Puts and DeleteByIds only: the framing is the log's, and Delete job records
    /// (`DeleteByFilter`, `DeleteDocKeys`, `DeleteJobDone`) are the engine's, appended under
    /// [`RESERVED_OP_ID_PREFIX`] (`submit_delete_job` and the visibility worker).
    pub async fn append_batch(
        &self,
        op_id: Vec<u8>,
        mutations: Vec<RecordBody>,
    ) -> Result<Ack, AppendError> {
        if op_id.starts_with(RESERVED_OP_ID_PREFIX) {
            return Err(AppendError::ReservedOpId);
        }
        self.shared.check_writes()?;
        let rules = self
            .shared
            .manifests
            .current()
            .map(|m| m.schema.vector_rules())
            .unwrap_or_default();
        self.append_prepared(prepare(op_id, mutations, true, &rules)?)
            .await
    }

    /// [`Shard::append_batch`] for the engine's own Batches: `name` follows
    /// [`RESERVED_OP_ID_PREFIX`] in the Op id.
    pub(crate) async fn append_engine_batch(
        &self,
        name: &str,
        mutations: Vec<RecordBody>,
    ) -> Result<Ack, AppendError> {
        self.handle().append_engine_batch(name, mutations).await
    }

    /// Whether the Operation directory remembers the engine's own Batch `name` (as
    /// [`Self::append_engine_batch`] names it) as committed and inside the retention window: by
    /// this Node's clock, or on a Shard with a Replication group, unless expired at its Applied
    /// position (RS1).
    pub(crate) fn engine_batch_recorded(&self, name: &str) -> Result<bool, LogError> {
        let op_id = [RESERVED_OP_ID_PREFIX, name.as_bytes()].concat();
        let shared = &self.shared;
        let through = match shared.live_checkpoint() {
            Some(c) => c.op_ids_expired_through_ms,
            None => ops::expired_through(shared.clock.now_ms(), shared.ops.retention_ms()),
        };
        Ok(shared.ops.lookup_at(&op_id, through)?.is_some())
    }

    /// The state and writer the visibility worker steps on.
    pub(crate) fn handle(&self) -> ShardHandle {
        ShardHandle {
            shared: Arc::clone(&self.shared),
            tx: self.tx.clone().expect("sender lives as long as the Shard"),
        }
    }

    /// [`Shard::append_batch`] without payload validation: writes what a Shard held before
    /// ingest validated payloads (ds2.25), so tests can cover such Puts.
    #[cfg(any(test, feature = "test-util"))]
    pub async fn append_batch_unvalidated(
        &self,
        op_id: Vec<u8>,
        mutations: Vec<RecordBody>,
    ) -> Result<Ack, AppendError> {
        self.append_prepared(prepare(op_id, mutations, false, &[])?)
            .await
    }

    /// Client Batches wait out the ingest throttle first, holding none of the Engine's budgets
    /// meanwhile. The engine's own (Delete job records) never do: the visibility worker
    /// appends them, and the lag waits on it.
    async fn append_prepared(&self, prepared: Prepared) -> Result<Ack, AppendError> {
        let tx = self.tx.as_ref().expect("sender lives as long as the Shard");
        // BatchStart, the mutations, BatchCommit.
        let seqs = prepared.frame_lens.len() as u64 + 2;
        self.shared.throttle.admit(seqs, &*self.shared.clock).await;
        append_prepared(&self.shared, tx, prepared).await
    }

    /// [`Shard::append_batch`] that gives up before the writer: the Batch waits at most `wait`
    /// in all on the Ingest throttle, the ingest bytes budget and the group-commit backlog, in
    /// that order. Still waiting then, it returns [`AppendError::Backpressure`]: nothing was
    /// appended, the Op id is not remembered, and no tokens or budget units stay held. With a
    /// `wait` of zero it is refused unless all three admit it at once. Once the Batch is
    /// handed to the writer this is `append_batch`: the bound no longer applies. Unlike
    /// `append_batch` it says whether this call appended the Batch ([`Appended::deduped`]).
    ///
    /// Needs a tokio runtime with a timer, which `append_batch` does not.
    pub async fn append_batch_within(
        &self,
        op_id: Vec<u8>,
        mutations: Vec<RecordBody>,
        wait: Duration,
    ) -> Result<Appended, AppendError> {
        self.append_within(None, op_id, mutations, wait).await
    }

    /// [`Self::append_batch_within`], the writer checking `primary_term` if given (CL5).
    async fn append_within(
        &self,
        primary_term: Option<u64>,
        op_id: Vec<u8>,
        mutations: Vec<RecordBody>,
        wait: Duration,
    ) -> Result<Appended, AppendError> {
        // As `append_batch` prepares it.
        if op_id.starts_with(RESERVED_OP_ID_PREFIX) {
            return Err(AppendError::ReservedOpId);
        }
        self.shared.check_writes()?;
        let rules = (self.shared.manifests.current())
            .map(|m| m.schema.vector_rules())
            .unwrap_or_default();
        let prepared = Prepared {
            primary_term,
            ..prepare(op_id, mutations, true, &rules)?
        };
        let tx = self.tx.as_ref().expect("sender lives as long as the Shard");
        let bytes = prepared.frames.len() as u64;
        let deadline = tokio::time::Instant::now() + wait;
        let passed = (self.pass_throttle(prepared.frame_lens.len(), deadline)).await?;
        let Some(permits) = budgets_within(&self.shared.engine, bytes, deadline).await else {
            return Err(AppendError::Backpressure { retry_after: None });
        };
        passed.spend();
        submit(&self.shared, tx, prepared, permits).await
    }

    /// Waits until `deadline` for the Ingest throttle to admit a client Batch of `mutations`
    /// mutations, at once unless throttled: [`AppendError::Backpressure`] past it, with the
    /// throttle's estimate of when to come back. A wait that is ready when first polled is not cut
    /// short, whatever the deadline. Dropped while it waits, it took nothing. For a Shard with a
    /// Replication group, whose Primary Replica waits for it before it proposes a write (L12).
    pub async fn pass_throttle(
        &self,
        mutations: usize,
        deadline: tokio::time::Instant,
    ) -> Result<Passed, AppendError> {
        let (throttle, clock) = (&self.shared.throttle, &*self.shared.clock);
        // BatchStart, the mutations, BatchCommit.
        let seqs = mutations as u64 + 2;
        let admitted = tokio::time::timeout_at(deadline, throttle.admit_taking(seqs, clock));
        let Ok(took) = admitted.await else {
            let retry_after = throttle.retry_after(clock.now_ms());
            return Err(AppendError::Backpressure { retry_after });
        };
        Ok(Passed {
            shared: Arc::clone(&self.shared),
            seqs: if took { seqs } else { 0 },
        })
    }

    /// Tests only: this Shard's Ingest throttle engages and admits no Batch while `shut`.
    #[doc(hidden)]
    pub fn shut_throttle(&self, shut: bool) {
        self.shared.throttle.shut(shut);
    }

    /// [`Shard::append_batch_within`] under the caller's Primary term: one below this
    /// Replica's is refused with [`AppendError::StalePrimaryTerm`], nothing appended (CL5). The
    /// writer checks it again, so a Batch held in backpressure across a new Primary term is
    /// refused too.
    pub async fn append_batch_under(
        &self,
        primary_term: u64,
        op_id: Vec<u8>,
        mutations: Vec<RecordBody>,
        wait: Duration,
    ) -> Result<Appended, AppendError> {
        let current = self.shared.replica().primary_term;
        if primary_term < current {
            return Err(AppendError::StalePrimaryTerm {
                primary_term,
                current,
            });
        }
        (self.append_within(Some(primary_term), op_id, mutations, wait)).await
    }

    /// Encodes a Batch for this Shard's Replication group, checked as [`Self::append_batch`]
    /// checks it: what its Primary Replica proposes at `proposed_at_ms` under
    /// `op_id_retention_ms`, and every Replica applies ([`Self::apply_committed`]).
    ///
    /// A vector the registered definitions refuse (SC7) comes back as a refusal beside the
    /// Batch, unless its Op id names a live Batch where the entry would be applied now
    /// ([`Self::op_id_ack`]): a retry of a Batch committed before that registration is proposed,
    /// and its apply answers it that Batch's Ack, or a conflict. This Replica may not have
    /// applied that Batch yet, a Primary Replica newly elected: the caller proposes nothing on
    /// the refusal until it has applied every entry committed and looked again. The apply
    /// decides, here as for every Op id: one it finds expired, past entries this Replica had
    /// not applied, is written anew, vector and all, as a Batch committed just before the
    /// registration is (SC7). The hash of the Batch's content comes last, for
    /// [`Self::applied_batch`].
    pub fn prepare_replicated(
        &self,
        op_id: Vec<u8>,
        mutations: Vec<RecordBody>,
        proposed_at_ms: u64,
        op_id_retention_ms: u64,
    ) -> Result<(ReplicatedBatch, Option<AppendError>, [u8; 32]), AppendError> {
        if op_id.starts_with(RESERVED_OP_ID_PREFIX) {
            return Err(AppendError::ReservedOpId);
        }
        let rules = (self.shared.manifests.current())
            .map(|m| m.schema.vector_rules())
            .unwrap_or_default();
        let prepared = prepare(op_id, mutations, true, &rules)?;
        let refused = match prepared.refused {
            Some(e) => {
                let ack = self.op_id_ack(&prepared.op_id, proposed_at_ms, op_id_retention_ms)?;
                ack.is_none().then_some(e)
            }
            None => None,
        };
        let batch = ReplicatedBatch {
            op_id: prepared.op_id,
            frames: prepared.frames,
        };
        Ok((batch, refused, prepared.payload_hash))
    }

    /// [`Self::prepare_replicated`] for the engine's own Batch `name` (a Delete job's command,
    /// chunk or completion), under [`RESERVED_OP_ID_PREFIX`], which client Batches may not take:
    /// what a Shard with a Replication group's Primary Replica proposes in place of the Batch a
    /// Shard without one appends itself (INVARIANTS.md RS11).
    pub fn prepare_engine_replicated(
        &self,
        name: &str,
        records: Vec<RecordBody>,
    ) -> Result<(ReplicatedBatch, [u8; 32]), AppendError> {
        let op_id = [RESERVED_OP_ID_PREFIX, name.as_bytes()].concat();
        let prepared = prepare(op_id, records, true, &[])?;
        let batch = ReplicatedBatch {
            op_id: prepared.op_id,
            frames: prepared.frames,
        };
        Ok((batch, prepared.payload_hash))
    }

    /// The Ack of the live Batch `op_id` names in this Replica's Operation directory, looked up
    /// as an entry proposed at `proposed_at_ms` under `op_id_retention_ms` would be applied now,
    /// past this Replica's Applied position (RS1); `None` if none is, or on a Shard without a
    /// Replication group. Writes nothing.
    pub fn op_id_ack(
        &self,
        op_id: &[u8],
        proposed_at_ms: u64,
        op_id_retention_ms: u64,
    ) -> Result<Option<Ack>, AppendError> {
        let record = self.live_record(op_id, proposed_at_ms, op_id_retention_ms)?;
        Ok(record.map(|r| r.ack))
    }

    /// [`Self::op_id_ack`], if that live Batch is of the content whose hash is `payload_hash`
    /// ([`Self::prepare_replicated`]): what the apply of the same Batch would answer, as it adds
    /// nothing. None for one of other content, which the apply refuses
    /// ([`AppendError::OpIdConflict`]).
    pub fn applied_batch(
        &self,
        (op_id, payload_hash): (&[u8], &[u8; 32]),
        proposed_at_ms: u64,
        op_id_retention_ms: u64,
    ) -> Result<Option<Ack>, AppendError> {
        let record = self.live_record(op_id, proposed_at_ms, op_id_retention_ms)?;
        let same = record.filter(|r| r.payload_hash == *payload_hash);
        Ok(same.map(|r| r.ack))
    }

    fn live_record(
        &self,
        op_id: &[u8],
        proposed_at_ms: u64,
        op_id_retention_ms: u64,
    ) -> Result<Option<ops::Record>, AppendError> {
        let Some(c) = self.shared.live_checkpoint() else {
            return Ok(None);
        };
        let at = proposed_at_ms.max(c.logical_time_ms);
        let through =
            (c.op_ids_expired_through_ms).max(ops::expired_through(at, op_id_retention_ms));
        let failed = |e| AppendError::Failed(Arc::new(LogError::OpDirectory(e)));
        self.shared.ops.lookup_at(op_id, through).map_err(failed)
    }

    /// `op_id`'s record in this Shard's Operation directory, expired or not: the Ack and commit
    /// time of the last Batch it names, until the sweep removes it. Writes nothing.
    pub fn op_id_record(&self, op_id: &[u8]) -> Result<Option<(Ack, u64)>, LogError> {
        let record = self.shared.ops.lookup_at(op_id, None)?;
        Ok(record.map(|r| (r.ack, r.committed_at)))
    }

    /// Applies a committed entry's Batch on a Shard with a Replication group, in the order of
    /// the group's history (INVARIANTS.md RS1). The writer decides its Op id at the replicated
    /// logical time, the higher of the entry's proposed time and the last entry's, never this
    /// Node's clock or configuration: live unless expired for this entry or an earlier one, each
    /// under the retention period it carries. A new Batch takes the next Seqs and that time as
    /// its commit time, a duplicate of a live one returns its outcome ([`Appended::deduped`])
    /// and takes no Seq, and the Op id with other content is [`AppendError::OpIdConflict`]. An entry at or below the last
    /// applied is [`AppendError::EntryApplied`]. Resolves once the Batch is durable and its
    /// directories are published.
    ///
    /// The entry reaches the writer before this returns, so successive calls are decided in
    /// call order whether or not each future is awaited before the next call. No ingest
    /// budget or throttle holds it: the entry is committed, and the group bounds what it has
    /// yet to apply. [`AppendError::NotReplicated`] on a Shard opened without a group. An
    /// entry whose Batch does not decode, or that [`prepare`] refuses, is refused before the
    /// writer and changes nothing, alike on every Replica: it is never applied, and the caller
    /// applies nothing after it.
    ///
    /// After a reopen the caller delivers every entry past [`Self::applied`]'s entry again, in
    /// order, those without a Batch included: the logical time they brought is restored only so.
    pub fn apply_committed(
        &self,
        committed: CommittedBatch,
    ) -> impl std::future::Future<Output = Result<Appended, AppendError>> + Send + 'static {
        let sent = (|| {
            if self.shared.applied().is_none() {
                return Err(AppendError::NotReplicated);
            }
            let CommittedBatch {
                entry,
                proposed_at_ms,
                op_id_retention_ms,
                batch,
            } = committed;
            let engine = batch.op_id.starts_with(RESERVED_OP_ID_PREFIX);
            let (mut records, mut at) = (Vec::new(), 0);
            while at < batch.frames.len() {
                let (record, len) =
                    LogRecord::decode(&batch.frames[at..]).map_err(AppendError::Refused)?;
                records.push(record.body);
                at += len;
            }
            let prepared = prepare(batch.op_id, records, false, &[])?;
            let batch = writer::EntryBatch {
                prepared,
                proposed_at_ms,
                retention_ms: op_id_retention_ms,
            };
            Ok((engine, self.send_apply(entry, Some(batch), None)?))
        })();
        let shared = Arc::clone(&self.shared);
        async move {
            let (engine, sent) = sent?;
            let answer = sent.await.unwrap_or_else(|_| Err(writer_gone()))?;
            let appended = answer.expect("an entry with a Batch is answered with it");
            if engine {
                // Before the apply answers, so a Read barrier waited out finds it.
                (shared.job_records)
                    .fetch_max(appended.ack.last_seq, std::sync::atomic::Ordering::Release);
            }
            Ok(appended)
        }
    }

    /// On a Shard with a Replication group, the last Seq of the last engine Batch, a Delete
    /// job's command, chunk or completion, it applied, or its committed Seq at open if it applied
    /// none since: once the Visibility generation consumed it, the committed manifest holds each
    /// Delete job's state as every entry applied by then left it, as only those Batches change
    /// one (INVARIANTS.md RS11).
    pub fn job_records_applied_through(&self) -> u64 {
        (self.shared.job_records).load(std::sync::atomic::Ordering::Acquire)
    }

    /// A share of `bytes` of the Engine's ingest bytes budget, which this Shard's Primary Replica
    /// holds a write's frames under from before it proposes it until its Replication WAL holds
    /// them. Waited for behind every Batch and share asked for before it, and the whole budget at
    /// most, so a Batch of any size gets one (L10).
    pub async fn ingest_share(&self, bytes: u64) -> Share {
        self.shared.engine.ingest.share(bytes).await
    }

    /// [`Self::ingest_share`] for entries this Shard's Replication group applies, from before it
    /// reads them until the Engine has answered them ([`Self::apply_committed`] takes none
    /// itself); or the Engine's one spare, whichever comes first, which lets one run of entries at
    /// a time load past a budget that others hold, in the order they asked.
    ///
    /// So entries are always applied: writes proposed hold shares until their Replica appends
    /// them, which may itself wait for it to apply (openraft appends nothing while 1,024 commands
    /// wait for its state machine, nor while a purge waits for a snapshot), and without the spare
    /// each would wait for the other. Whoever waits here must let go of the shares it holds
    /// meanwhile, as the Engine answers their entries, so the spare always comes back.
    pub async fn apply_share(&self, bytes: u64) -> Share {
        let engine = &self.shared.engine;
        tokio::select! {
            biased;
            share = engine.ingest.share(bytes) => share,
            spare = Arc::clone(&engine.spare).acquire_owned() => {
                Share(Some(spare.expect("never closed")), engine.ingest.clone())
            }
        }
    }

    /// Applies a committed entry that carries no Batch, a Membership change (`membership`, its
    /// encoding, which the Engine stores in the Replication checkpoint without reading it) or a
    /// blank entry, in the group's order with [`Self::apply_committed`]: the Applied position
    /// moves past it, and nothing is written. Resolves once the writer has taken it.
    pub fn apply_without_batch(
        &self,
        entry: EntryId,
        membership: Option<Vec<u8>>,
    ) -> impl std::future::Future<Output = Result<(), AppendError>> + Send + 'static {
        let sent = match self.shared.applied() {
            None => Err(AppendError::NotReplicated),
            Some(_) => self.send_apply(entry, None, membership),
        };
        async move {
            sent?.await.unwrap_or_else(|_| Err(writer_gone()))?;
            Ok(())
        }
    }

    fn send_apply(
        &self,
        entry: EntryId,
        batch: Option<writer::EntryBatch>,
        membership: Option<Vec<u8>>,
    ) -> Result<writer::Answer, AppendError> {
        let (reply, rx) = tokio::sync::oneshot::channel();
        let apply = writer::Apply {
            entry,
            batch,
            membership,
            reply,
        };
        let tx = self.tx.as_ref().expect("sender lives as long as the Shard");
        tx.send(writer::Message::Apply(Box::new(apply)))
            .map_err(|_| writer_gone())?;
        Ok(rx)
    }

    /// How far this Shard has applied its Replication group's committed entries; `None` on a Shard
    /// opened without a group. After a reopen, the entry and logical time of the last Batch past
    /// its durable Replication checkpoint, or the Replication checkpoint's own when there is none:
    /// the entries applied after it are to be delivered again ([`Self::apply_committed`],
    /// [`Self::apply_without_batch`]), and restore the logical time they brought (RS4).
    pub fn applied(&self) -> Option<AppliedPosition> {
        self.shared.applied()
    }

    /// The live Replication checkpoint of a Shard with a Replication group: its Applied
    /// position, Membership and the rest, which the next manifest published carries once the
    /// Membership is known ([`Reopened::membership_known`]).
    pub fn replication_checkpoint(&self) -> Option<ReplicationCheckpoint> {
        self.shared.live_checkpoint()
    }

    /// The Shard incarnation this Shard's Replica runs under from now on, which its live
    /// Replication checkpoint carries and the next manifest publishes. Set before its group
    /// applies anything here: the writer, which moves the live one, has nothing to apply yet.
    pub fn set_shard_incarnation(&self, incarnation: u64) {
        if let Some(l) = live(&self.shared.applied).as_mut() {
            l.checkpoint.shard_incarnation = incarnation;
        }
    }

    /// The Replication checkpoint of the committed manifest: what a power cut now reopens from,
    /// and the bound of the Replication WAL's purge (RS4).
    pub fn durable_checkpoint(&self) -> Option<ReplicationCheckpoint> {
        self.shared.durable_checkpoint()
    }

    /// What this Shard's open established, on a Shard with a Replication group.
    pub fn reopened(&self) -> Option<Reopened> {
        live(&self.shared.applied).as_ref().map(|l| l.reopened)
    }

    /// The Replication group's word, from its Replication WAL, on the entries between the open's
    /// cut and its Applied position ([`Self::reopened`]): `change`, the last Membership change
    /// among them, or none; and `batches`, the proposed time and Op id retention period of each
    /// that carries a Batch, in order, which no BatchCommit records. The Membership and the time
    /// Op ids are expired through are then known, and the next manifest publishes the live
    /// Replication checkpoint (RS4).
    pub fn recovered(&self, change: Option<MembershipRecord>, batches: &[(u64, u64)]) {
        // Nothing is published until this returns: the durable Replication checkpoint is the cut.
        let cut = self.shared.durable_checkpoint().unwrap_or_default();
        let mut l = live(&self.shared.applied);
        let Some(l) = l.as_mut() else { return };
        if let Some(change) = change.filter(|c| Some(c.entry) <= l.checkpoint.entry) {
            let newer = (l.checkpoint.membership.as_ref()).is_none_or(|m| m.entry < change.entry);
            if newer {
                l.checkpoint.membership = Some(change);
            }
        }
        let (mut at, mut through) = (cut.logical_time_ms, cut.op_ids_expired_through_ms);
        for &(proposed_at_ms, retention_ms) in batches {
            at = at.max(proposed_at_ms);
            through = through.max(ops::expired_through(at, retention_ms));
        }
        let c = &mut l.checkpoint;
        c.op_ids_expired_through_ms = c.op_ids_expired_through_ms.max(through);
        l.reopened.membership_known = true;
    }

    /// This Replica's role and its Shard's Primary term. A Shard never told them is the
    /// Primary Replica at Primary term 0.
    pub fn replica(&self) -> ReplicaState {
        self.shared.replica()
    }

    /// Makes this Replica `replica.role` under `replica.primary_term`, durably: the manifest
    /// keeps both across a restart. A Primary term below the current one is refused with
    /// [`AppendError::StalePrimaryTerm`] (CL1). The writer takes the change first, behind the
    /// Batches queued before it: it commits those, then as a Secondary Replica refuses every
    /// later one, and replies with its last committed Seq `L`, which this returns once the
    /// manifest is published. After a demotion every acknowledged Batch is at or below `L`, and
    /// nothing commits past it until the Replica is named the Primary Replica again (CL7).
    /// Becoming the Primary Replica under a higher Primary term first appends a Batch holding
    /// only its Primary term marker (clustering design 9.3), with which the writer takes the
    /// role. `AppendError::Failed` if that append, the writer or the manifest publish failed:
    /// calling again with the same state is safe.
    pub async fn set_replica(&self, replica: ReplicaState) -> Result<u64, AppendError> {
        // A Replication group elects its own Primary Replica (RS1).
        if self.shared.applied().is_some() {
            return Err(AppendError::Replicated);
        }
        let current = self.shared.replica();
        if replica.primary_term < current.primary_term {
            return Err(AppendError::StalePrimaryTerm {
                primary_term: replica.primary_term,
                current: current.primary_term,
            });
        }
        let tx = self.tx.as_ref().expect("sender lives as long as the Shard");
        if replica.role == ReplicaRole::PrimaryReplica
            && replica.primary_term > current.primary_term
        {
            // Before the publish: a crash between them leaves the marker under the old state,
            // and the call made again finds the marker's Op id committed and appends no other.
            let name = format!("primary-term-{}", replica.primary_term);
            let op_id = [RESERVED_OP_ID_PREFIX, name.as_bytes()].concat();
            let marker = RecordBody::PrimaryTermMarker {
                primary_term: replica.primary_term,
            };
            let prepared = Prepared {
                promotes: Some(replica),
                ..prepare(op_id, vec![marker], true, &[])?
            };
            append_prepared(&self.shared, tx, prepared).await?;
        }
        // Even when the manifest has it already: a change whose publish failed left the writer
        // ahead of the manifest.
        let (reply, rx) = tokio::sync::oneshot::channel();
        (tx.send(writer::Message::Replica { replica, reply })).map_err(|_| writer_gone())?;
        let last = rx.await.unwrap_or_else(|_| Err(writer_gone()))?;
        // A crash from here to the publish reopens under the manifest's state, with the log
        // ending at `last`: the writer committed nothing past it.
        let failed = |e: LogError| AppendError::Failed(Arc::new(e));
        (self.shared.fs.crash_point("replica.fenced")).map_err(|e| failed(e.into()))?;
        if replica != current {
            let delta = ManifestDelta {
                replica: Some(replica),
                ..Default::default()
            };
            self.shared.publish(delta).map_err(failed)?;
        }
        Ok(last)
    }

    /// [`Self::append_engine_batch`] that gives up before the writer, as
    /// [`Self::append_batch_within`] does on the ingest bytes budget and the group-commit
    /// backlog. The engine's own Batches never wait on the Ingest throttle.
    pub(crate) async fn append_engine_batch_within(
        &self,
        name: &str,
        mutations: Vec<RecordBody>,
        wait: Duration,
    ) -> Result<Ack, AppendError> {
        self.shared.check_writes()?;
        let op_id = [RESERVED_OP_ID_PREFIX, name.as_bytes()].concat();
        let prepared = prepare(op_id, mutations, true, &[])?;
        let tx = self.tx.as_ref().expect("sender lives as long as the Shard");
        let deadline = tokio::time::Instant::now() + wait;
        let bytes = prepared.frames.len() as u64;
        let Some(permits) = budgets_within(&self.shared.engine, bytes, deadline).await else {
            return Err(AppendError::Backpressure { retry_after: None });
        };
        let submitted = submit(&self.shared, tx, prepared, permits).await;
        submitted.map(|a| a.ack)
    }

    /// Counts a Deriver attached to this Shard while held: the throttle tracks the indexing
    /// lag only then (ADR-0007).
    pub(crate) fn attach_deriver(&self) -> throttle::Attached {
        self.shared.throttle.attach()
    }

    /// How many client Batches found no throttle tokens, and the clock time the last one did:
    /// one refused at the current time waits until the clock moves.
    #[cfg(any(test, feature = "test-util"))]
    pub fn throttle_refused(&self) -> (u64, u64) {
        self.shared.throttle.refused()
    }

    /// Last committed Seq.
    pub fn committed_seq(&self) -> u64 {
        self.shared.committed().seq
    }

    /// The Current revision of `pk`, or `None` if it was never written or is deleted. Reflects
    /// every acknowledged Batch: the PK directory applies a group before it is acknowledged,
    /// and a Delete job's `DeleteJobDone` retires its keys from it (ds2.39).
    pub fn get(&self, pk: &[u8]) -> Result<Option<Revision>, LogError> {
        let started = Instant::now();
        let revision = match self.shared.pk.get(pk)? {
            Some(doc_key) => Some(self.shared.read_revision(doc_key)?),
            None => None,
        };
        self.get_seconds.record(started.elapsed().as_secs_f64());
        Ok(revision)
    }

    /// Seq covered by the PK directory's durable runs (`pk_directory_seq`, ADR-0004).
    pub fn pk_directory_seq(&self) -> u64 {
        self.shared.pk.durable_seq()
    }

    /// Its Replica generation: 0 but for a Shard opened from a Shard snapshot's install.
    pub fn generation(&self) -> u64 {
        self._slot.generation
    }

    /// Runs `hook` once this Shard has closed and released its identity: its last handle dropped,
    /// its writer and workers stopped, so its generation can be removed
    /// ([`Engine::remove_generation`]). On the thread that drops it.
    pub fn on_close(&self, hook: impl FnOnce() + Send + 'static) {
        let mut hooks = self
            ._slot
            .on_close
            .lock()
            .unwrap_or_else(|p| p.into_inner());
        hooks.push(Box::new(hook));
    }

    /// Drops this Shard's entries from the Engine's read caches, so the next reads verify the
    /// files again. For tests that damage files under an open Shard.
    #[doc(hidden)]
    pub fn release_caches(&self) {
        self.shared.engine.caches.release(self.shared.cache_tag);
        let id = &self._slot.identity;
        (self.shared.engine.caches).release_codebooks(id.tenant_id, id.collection_id);
    }

    /// The committed manifest's Packs, in Seq order.
    pub fn packs(&self) -> Vec<PackInfo> {
        self.shared.view().pin.manifest().packs.clone()
    }

    /// Pins the committed manifest: GC keeps every file it references until the pin drops.
    pub fn pin(&self) -> Pin {
        self.shared
            .manifests
            .pin()
            .expect("an open Shard always has a committed manifest")
    }

    /// Takes `holder`'s durable retention pin on the committed manifest: GC keeps that manifest
    /// and every file it names, across restarts, until the pin is released (M5). A holder holds
    /// at most one; a second is a `Conflict`.
    pub fn take_retention_pin(&self, holder: &str) -> Result<RetentionPin, LogError> {
        let m = self.shared.publish(ManifestDelta {
            take_retention_pin: Some((holder.to_owned(), self.shared.clock.now_ms())),
            ..Default::default()
        })?;
        let pin = m.retention_pins.iter().find(|p| p.holder == holder);
        Ok(pin.expect("the publish took it").clone())
    }

    /// Releases `holder`'s retention pin, whether or not the holder is still there; one it
    /// does not hold is a `Conflict`. GC then reclaims what only that pin kept, once the
    /// manifest before the release is no longer the predecessor (M6).
    pub fn release_retention_pin(&self, holder: &str) -> Result<(), LogError> {
        self.shared.publish(ManifestDelta {
            release_retention_pins: vec![holder.to_owned()],
            ..Default::default()
        })?;
        Ok(())
    }

    /// Moves `holder`'s retention pin onto the committed manifest, its Seq raised to that
    /// manifest's last Packed Seq or `through`, whichever is lower, keeping the time it was
    /// first taken: the Replica it was taken for holds the log through `through` durably, so
    /// compaction need wait only for the log past it (CL9). The pin's `Some` once moved; `None`,
    /// publishing nothing, unless a Pack past its Seq ends at or below `through`: compaction
    /// takes whole Packs, so a rise inside one frees nothing, and a catch-up's every ask would
    /// wait on a manifest's syncs (thoth-ng-yyyx.87). A `Conflict` if `holder` holds none.
    pub fn follow_retention_pin(
        &self,
        holder: &str,
        through: u64,
    ) -> Result<Option<RetentionPin>, LogError> {
        if !self.retention_pin_rises(holder, through) {
            return Ok(None);
        }
        let m = self.shared.publish(ManifestDelta {
            follow_retention_pin: Some((holder.to_owned(), through)),
            ..Default::default()
        })?;
        let pin = m.retention_pins.iter().find(|p| p.holder == holder);
        Ok(Some(pin.expect("the publish moved it").clone()))
    }

    /// Whether [`Self::follow_retention_pin`] would publish for `holder` and `through` on the
    /// committed manifest: a Pack past `holder`'s pin ends at or below `through`, or it holds
    /// none. In memory, publishing nothing.
    pub fn retention_pin_rises(&self, holder: &str, through: u64) -> bool {
        let committed = self.pin();
        let m = committed.manifest();
        let held = m.retention_pins.iter().find(|p| p.holder == holder);
        let ended = (m.packs.iter().map(|p| p.last_seq)).filter(|&s| s <= through);
        held.is_none_or(|p| ended.max().is_some_and(|s| p.seq < s))
    }

    /// The committed manifest's retention pins.
    pub fn retention_pins(&self) -> Vec<RetentionPin> {
        self.shared.view().pin.manifest().retention_pins.clone()
    }

    /// Publishes `delta` and moves the readers' view onto the result, as canonical compaction
    /// and the derived worker do. Safe from any thread, concurrently with seals: the view's pin
    /// only moves forward (M3), so a publish racing a seal never pairs the seal's new active
    /// log with a manifest that lacks its Pack.
    #[doc(hidden)]
    pub fn publish(&self, delta: ManifestDelta) -> Result<Arc<Manifest>, LogError> {
        self.shared.publish(delta)
    }

    /// Waits until every background seal started before the call has published its Pack, and
    /// first starts the rotation that is due (a recovered log already past its seal size, or an
    /// aged one), so no seal is left to start behind the reply. For tests and tools; a failed
    /// seal fails the writer and is returned. Batches committed after the call may rotate again.
    #[doc(hidden)]
    pub fn settle_seals(&self) -> Result<(), LogError> {
        let (reply, rx) = mpsc::sync_channel(1);
        let tx = self.tx.as_ref().expect("sender lives as long as the Shard");
        let stopped = || LogError::WriterStopped("the canonical log writer has stopped".into());
        tx.send(writer::Message::Settle { reply })
            .map_err(|_| stopped())?;
        rx.recv().map_err(|_| stopped())?
    }

    pub(crate) fn shared(&self) -> &Arc<Shared> {
        &self.shared
    }

    /// run_ids of this Shard's visibility runs the Engine's exclusion cache holds.
    #[doc(hidden)]
    pub fn cached_exclusion_runs(&self) -> Vec<u64> {
        let (mut ids, tag) = (Vec::new(), self.shared.cache_tag);
        // A visit through retain, keeping everything: the Lru exposes no key iterator.
        (self.shared.engine.caches.exclusions).retain(|k| {
            if k.0 == tag {
                ids.push(k.1);
            }
            true
        });
        ids
    }

    /// Id of the manifest the readers' view pins.
    #[doc(hidden)]
    pub fn view_manifest_id(&self) -> u64 {
        self.shared.view().pin.manifest().manifest_id
    }

    /// Runs one canonical compaction if a trigger fires on Packs at or below `pk_directory_seq`
    /// (ADR-0005). The background worker calls this every `compaction.interval`.
    pub fn compact(&self) -> Result<CompactionOutcome, LogError> {
        self.compactor().compact()
    }

    /// Compacts exactly `pack_ids`, which must be listed, seq-adjacent and at or below
    /// `pk_directory_seq`; otherwise `LogError::CompactionRefused`.
    pub fn compact_packs(&self, pack_ids: &[u64]) -> Result<CompactionOutcome, LogError> {
        self.compactor().compact_packs(pack_ids)
    }

    /// Compacts the Projection chunk whose dead fraction is largest at or above
    /// `compaction.dead_fraction_trigger`, if any (CC9). The background worker calls this
    /// after [`Self::compact`].
    pub fn compact_projections(&self) -> Result<CompactionOutcome, crate::derived::DerivedError> {
        self.compactor().compact_projections()
    }

    /// Holds `bytes` of the Engine's compaction pool until dropped, as another Shard's seal
    /// would, so tests can make a run back off.
    #[doc(hidden)]
    pub fn hold_compaction_pool(&self, bytes: u64) -> PoolHold {
        let hold = PoolHold::new(&self.shared.engine.compaction);
        hold.set_seal(bytes);
        hold
    }

    /// Tests only: the writer panics as it answers the `index`th entry of a group of committed
    /// entries it applied, once those before it are answered, as a bug there would.
    #[doc(hidden)]
    pub fn panic_answering_committed(&self, index: u64) {
        (self.shared.panic_answering).store(index, std::sync::atomic::Ordering::Relaxed);
    }

    fn compactor(&self) -> &compaction::Compactor {
        self.compactor.as_ref().expect("lives as long as the Shard")
    }

    /// Flushes the PK directory's memtable and waits, so `pk_directory_seq` reaches the applied
    /// Seq. For tests and tools: in service, flushes happen at the memtable budget.
    #[doc(hidden)]
    pub fn flush_pk_directory(&self) -> Result<(), LogError> {
        self.shared.pk.flush()
    }

    /// Deletes files no live root reaches; also runs on open and every `manifest.gc_interval`.
    pub fn gc(&self) -> Result<GcReport, LogError> {
        Ok(self.shared.gc()?)
    }

    /// Visits every committed record with `seq >= from_seq` in Seq order, for rebuilding derived
    /// state. It reads a snapshot taken when it starts, so it never holds up commits or seals.
    ///
    /// Compacted Packs (INVARIANTS CC4) no longer hold every record: Dead revisions are gone, a
    /// DeleteById is gone once a merge included the oldest Pack, and a Batch may be missing
    /// mutations (its framing still describes the original) or be gone whole. Seqs therefore
    /// skip. Current revisions, Delete job records and live Batches' framing remain. Compaction
    /// drops nothing the engine's own consumers have yet to read (CC2): the PK directory's and
    /// the visibility worker's durable Seqs bound every drop, pending Delete jobs' cuts and,
    /// while Segments are derived, `segment_coverage` bound the drop of superseded Puts. A
    /// caller of this method holds nothing back: it sees what those consumers left.
    pub fn replay(&self, from_seq: u64, visit: impl FnMut(&LogRecord)) -> Result<(), LogError> {
        self.shared.replay(from_seq, u64::MAX, |_| false, visit)
    }

    /// The frames of the committed records from `from_seq`, a Batch's first Seq, on, as whole
    /// Batches for a Secondary Replica to append ([`Self::append_shipped`]): through the
    /// committed Seq, or through the first Batch at whose end the Puts' record bytes reach
    /// `max_bytes`. Empty past the committed Seq. [`LogError::NotShippable`] if `from_seq`
    /// starts no Batch or a Seq from it on is gone, dropped by compaction: a retention pin keeps
    /// every Seq past its own (CL9), so a Replica copied from the pinned manifest always finds
    /// them. It reads the Pack holding `from_seq` from the block its `.dir` places it in, so a
    /// catch-up's parts read each Pack about once, not from its start each time
    /// (thoth-ng-yyyx.81). The frames are the bytes stored, checked by their block's CRC or
    /// their own, neither decoded nor encoded again (thoth-ng-yyyx.88): a frame is a function
    /// of its record and Seq (L1), so they are the bytes the records would encode to.
    pub fn ship_frames(&self, from_seq: u64, max_bytes: u64) -> Result<Vec<u8>, LogError> {
        let end = self.committed_seq();
        let (mut frames, mut next, mut bytes, mut full) = (Vec::new(), from_seq, 0, false);
        let mut refused = None;
        self.shared.replay_frames_while(from_seq, |f| {
            if f.seq != next {
                refused = Some(format!("no record at Seq {next}"));
                return false;
            }
            if f.seq == from_seq && f.kind != RecordKind::BatchStart {
                refused = Some("it starts no Batch".into());
                return false;
            }
            bytes += f.record_bytes() as u64;
            full = f.kind == RecordKind::BatchCommit && bytes >= max_bytes;
            frames.extend_from_slice(f.bytes);
            next += 1;
            !full
        })?;
        // A compacted tail leaves no later record to show its gap.
        let last = next.saturating_sub(1);
        if refused.is_none() && !full && last < end {
            refused = Some(format!("no record at Seq {}", last + 1));
        }
        match refused {
            Some(reason) => Err(LogError::NotShippable {
                seq: from_seq,
                reason,
            }),
            None => Ok(frames),
        }
    }

    /// [`Self::ship_frames`] decoded, for a caller that appends them in the same process.
    pub fn ship_log(&self, from_seq: u64, max_bytes: u64) -> Result<Vec<LogRecord>, LogError> {
        let frames = self.ship_frames(from_seq, max_bytes)?;
        let (mut records, mut at) = (Vec::new(), 0);
        while at < frames.len() {
            let (r, len) =
                LogRecord::decode(&frames[at..]).map_err(|e| LogError::NotShippable {
                    seq: from_seq,
                    reason: format!("a frame does not decode: {e}"),
                })?;
            records.push(r);
            at += len;
        }
        Ok(records)
    }

    /// Appends whole Batches its Primary Replica shipped ([`Self::ship_frames`]) to this Secondary
    /// Replica's log, as they are: each record at the Seq it carries, the first at
    /// [`Self::committed_seq`] + 1, as one group under one sync, without Op id admission, the
    /// Ingest throttle or the ingest budgets. The Operation and PK directories take each Batch
    /// as the writer takes its own, its Op id with the commit time its BatchCommit carries, so
    /// lookups and their expiry answer as on the Primary Replica (CL10). Resolves once durable,
    /// with the committed Seq. [`AppendError::ShipRefused`] appends nothing.
    pub async fn append_shipped(&self, records: Vec<LogRecord>) -> Result<u64, AppendError> {
        Ok(self.append_shipped_timed(records).await?.0)
    }

    /// [`Self::append_shipped`], with where it spent its time.
    pub async fn append_shipped_timed(
        &self,
        records: Vec<LogRecord>,
    ) -> Result<(u64, ShipTimes), AppendError> {
        let next_seq = self.committed_seq() + 1;
        // The only writer of a Secondary Replica's log (CL7); a Primary Replica writes its own.
        if self.shared.replica().role != ReplicaRole::SecondaryReplica {
            let reason = "this Replica is not a Secondary Replica".into();
            return Err(AppendError::ShipRefused { next_seq, reason });
        }
        let started = Instant::now();
        let batches = prepare_shipped(records, next_seq)?;
        if batches.is_empty() {
            return Ok((next_seq - 1, ShipTimes::default()));
        }
        let sent = Instant::now();
        let (reply, rx) = tokio::sync::oneshot::channel();
        let tx = self.tx.as_ref().expect("sender lives as long as the Shard");
        tx.send(writer::Message::Ship { batches, reply })
            .map_err(|_| writer_gone())?;
        let (seq, mut t) = rx.await.unwrap_or_else(|_| Err(writer_gone()))?;
        t.checks = sent - started;
        let served = t.write + t.sync + t.room + t.ops + t.pk + t.commit;
        t.queued = sent.elapsed().saturating_sub(served);
        Ok((seq, t))
    }
}

/// The live Replication checkpoint of a Shard with a Replication group at open, from its durable
/// one, `cut` (RS4): the whole Batches after the cut's Seq, each a `BatchStart` right after the
/// last Batch's `BatchCommit`, and the entry and commit time of the last one's `BatchCommit`; the
/// cut's own entry and time when there is none. Its Membership is the cut's until the Replication
/// WAL gives the changes between the cut and that entry ([`Shard::recovered`]). Every Seq after the
/// cut must lie in a Batch whose `BatchCommit` names its entry: compaction drops a Batch's framing
/// only once a durable Replication checkpoint covers it, so a gap there establishes no position.
fn applied_at_open(
    shared: &Shared,
    cut: &ReplicationCheckpoint,
) -> Result<ReplicationCheckpoint, LogError> {
    let end = shared.committed().seq;
    // The cut's time Op ids are expired through stays until the group gives the entries past it
    // (`Shard::recovered`): a BatchCommit records no retention period.
    let mut at = cut.clone();
    at.seq = end;
    if end == cut.seq {
        return Ok(at);
    }
    // The first Seq not yet in a whole Batch, and the BatchStart that opened the Batch read.
    let (mut next, mut start) = (cut.seq + 1, None);
    let mut broken = None;
    shared.replay_while(
        cut.seq + 1,
        end,
        |_| false,
        |r| {
            match &r.body {
                RecordBody::BatchStart(s) if r.seq == next && start.is_none() => {
                    start = Some((r.seq, s.expected_count));
                }
                RecordBody::BatchCommit(c) => match (start.take(), c.entry) {
                    (Some((first, count)), Some(entry))
                        if r.seq == first + u64::from(count) + 1
                            && at.entry.is_none_or(|e| e.index < entry.index) =>
                    {
                        (at.entry, at.logical_time_ms) = (Some(entry), c.committed_at_ms);
                        next = r.seq + 1;
                    }
                    _ => broken = Some(r.seq),
                },
                _ if start.is_some() => {}
                _ => broken = Some(r.seq),
            }
            broken.is_none()
        },
    )?;
    if broken.is_some() || next != end + 1 {
        let path = shared.paths.root.clone();
        let reason = format!(
            "the Batch at Seq {next}, past the Replication checkpoint's Seq {}, has lost its \
             BatchStart or BatchCommit, or names no entry after the last: the Canonical log \
             establishes no Applied position past entry {:?}",
            cut.seq, at.entry
        );
        return Err(LogError::NoAppliedPosition { path, reason });
    }
    Ok(at)
}

/// Admits `prepared` against the Operation directory and hands it to the writer.
async fn append_prepared(
    shared: &Shared,
    tx: &mpsc::Sender<writer::Message>,
    prepared: Prepared,
) -> Result<Ack, AppendError> {
    // Bytes first: a Batch waiting for bytes holds no backlog unit, so the backlog counts only
    // Batches whose bytes are reserved (L10).
    // Both budgets are the Engine's, shared by its Shards, and fair: first come first served.
    let engine = &shared.engine;
    let bytes = engine.ingest.acquire(prepared.frames.len() as u64).await;
    let permits = (engine.backlog.acquire(1).await, bytes);
    submit(shared, tx, prepared, permits).await.map(|a| a.ack)
}

/// `bytes` of the ingest bytes budget then a backlog unit, as [`append_prepared`] takes them,
/// or `None` if `deadline` passes first; the dropped wait gives back the bytes it held. A wait
/// that is ready when first polled is not cut short, whatever the deadline.
async fn budgets_within(
    engine: &engine::EngineInner,
    bytes: u64,
    deadline: tokio::time::Instant,
) -> Option<(OwnedSemaphorePermit, OwnedSemaphorePermit)> {
    let budgets = async {
        let bytes = engine.ingest.acquire(bytes).await;
        (engine.backlog.acquire(1).await, bytes)
    };
    let permits = tokio::time::timeout_at(deadline, budgets).await.ok();
    if permits.is_none() {
        engine.ingest.report();
    }
    permits
}

/// [`append_prepared`] from where `prepared` holds its units of both budgets, `permits`.
async fn submit(
    shared: &Shared,
    tx: &mpsc::Sender<writer::Message>,
    prepared: Prepared,
    permits: (OwnedSemaphorePermit, OwnedSemaphorePermit),
) -> Result<Appended, AppendError> {
    let engine = &shared.engine;
    let now = shared.clock.now_ms();
    let (rx, deduped) = match shared
        .ops
        .admit(&prepared.op_id, prepared.payload_hash, now)?
    {
        ops::Admission::Recorded(ack) => return Ok(Appended { ack, deduped: true }),
        ops::Admission::Wait(rx) => {
            drop(permits);
            engine.backlog.report();
            engine.ingest.report();
            (rx, true)
        }
        ops::Admission::Submit(_) if prepared.refused.is_some() => {
            let refused = prepared.refused.expect("checked");
            shared.ops.resolve(&prepared.op_id, &Err(refused.clone()));
            return Err(refused);
        }
        ops::Admission::Submit(rx) => {
            let op_id = prepared.op_id.clone();
            let request = writer::Request {
                prepared,
                _permits: permits,
            };
            if tx.send(writer::Message::Batch(Box::new(request))).is_err() {
                shared.ops.resolve(&op_id, &Err(writer_gone()));
            }
            (rx, false)
        }
    };
    let outcome = rx.await.unwrap_or_else(|_| Err(writer_gone()));
    outcome.map(|ack| Appended { ack, deduped })
}

/// What the visibility worker needs of a Shard: its state, and its writer for the engine's own
/// Batches. Holding one keeps the writer running: the Shard joins the worker that holds it first.
#[derive(Clone)]
pub(crate) struct ShardHandle {
    pub(crate) shared: Arc<Shared>,
    tx: mpsc::Sender<writer::Message>,
}

impl ShardHandle {
    /// [`Shard::append_engine_batch`].
    pub(crate) async fn append_engine_batch(
        &self,
        name: &str,
        mutations: Vec<RecordBody>,
    ) -> Result<Ack, AppendError> {
        self.shared.check_writes()?;
        let op_id = [RESERVED_OP_ID_PREFIX, name.as_bytes()].concat();
        append_prepared(
            &self.shared,
            &self.tx,
            prepare(op_id, mutations, true, &[])?,
        )
        .await
    }
}

fn writer_gone() -> AppendError {
    AppendError::Failed(Arc::new(LogError::WriterStopped(
        "the canonical log writer has stopped".into(),
    )))
}

impl Drop for Shard {
    fn drop(&mut self) {
        // A compaction run under way stops at its next block, publishing nothing: a close
        // never waits for a whole run, which takes tens of seconds on a large Shard.
        if let Some(compactor) = &self.compactor {
            (compactor.closing).store(true, std::sync::atomic::Ordering::Relaxed);
        }
        // The visibility worker appends through the writer: it stops first.
        drop(self.visibility_stop.take());
        if let Some(thread) = self.visibility_thread.take() {
            let _ = thread.join();
        }
        drop(self.compaction_stop.take());
        if let Some(thread) = self.compaction_thread.take() {
            let _ = thread.join();
        }
        drop(self.compactor.take());
        drop(self.tx.take());
        if let Some(thread) = self.thread.take() {
            let _ = thread.join();
        }
        // Another Replica generation of the Shard open sets them now (INVARIANTS.md RS7).
        if !self._slot.others_open() {
            for gauge in &self.shard_gauges {
                gauge.set(0.0);
            }
        }
        // A Deriver may still hold the shared state: once this returns the Shard can be
        // reopened, so its old store must never publish or collect again.
        self.shared.manifests.close();
    }
}

/// Brings the manifest in line with the log, which is the authority, and returns it.
///
/// A seal publishes its Pack after the active log swap commits it, so Packs on disk at or above
/// the manifest's `active_pack_id` (and below the active log's, see L7) are adopted. Packs below
/// it that the manifest does not list are left to GC. Without a manifest every Pack on disk is
/// adopted. The manifest may never be ahead of the log.
fn reconcile(
    store: &ManifestStore,
    on_disk: Vec<PackInfo>,
    sealing: Option<&active::Recovered>,
    recovered: &active::Recovered,
    paths: &Paths,
) -> Result<Arc<Manifest>, LogError> {
    let header = &recovered.header;
    let current = store.current();
    let ahead = |reason: String| {
        Err(LogError::Inconsistent {
            path: paths.docs.clone(),
            reason,
        })
    };
    match &current {
        None => {}
        Some(m) => {
            if m.active_pack_id > header.pack_id
                || m.derived_checkpoints.committed_seq > recovered.committed_seq
            {
                return ahead(format!(
                    "manifest {} is ahead of the log (active Pack {}, committed Seq {})",
                    m.manifest_id, header.pack_id, recovered.committed_seq
                ));
            }
            for p in &m.packs {
                if !on_disk.contains(p) {
                    return ahead(format!(
                        "manifest {} lists Pack {} which is missing or differs on disk",
                        m.manifest_id, p.pack_id
                    ));
                }
            }
        }
    }
    // Unlisted Packs on disk that continue the listed Seq range exactly up to a log are the
    // output of a seal whose publish did not happen, or whose manifest the fallback lost (M4).
    let listed = current.as_ref().map_or(&[][..], |m| &m.packs[..]);
    let next = listed.last().map_or(1, |p| p.last_seq + 1);
    // The chain must end where a log starts: the sealing log's first Seq, or the active log's.
    let ends = [sealing.map(|s| s.header.first_seq), Some(header.first_seq)];
    let active_pack_id = current.as_ref().map_or(0, |m| m.active_pack_id);
    let adopt = adoption_chain(&on_disk, listed, next, &ends, active_pack_id).unwrap_or_default();
    // Check before publishing, so a refused open leaves no manifest behind.
    check_contiguous(&[listed, &adopt[..]].concat(), sealing, header, paths)?;
    let manifest = match current {
        Some(m) if adopt.is_empty() && m.active_pack_id == header.pack_id => m,
        _ => {
            if !adopt.is_empty() {
                tracing::info!(
                    packs = adopt.len(),
                    "adopting sealed Packs into the manifest"
                );
            }
            store.publish(ManifestDelta {
                add_packs: adopt,
                active_pack_id: Some(header.pack_id),
                committed_seq: Some(recovered.committed_seq),
                ..Default::default()
            })?
        }
    };
    Ok(manifest)
}

/// The unlisted Packs to adopt, in Seq order, from Seq `next` to one of `ends`, or `None` when
/// no chain gets there. A depth-first search: at each Seq the candidates are the unlisted Packs
/// starting there, ids at or above `active_pack_id` first (a seal's, whose publish was lost),
/// then lower ids (a seal Pack below a reservation's active id, or a compaction output on spare
/// ids, which may be one of several outputs only partly renamed into place). A candidate is
/// kept only if the chain through it reaches a log, so a partial output never strands open.
fn adoption_chain(
    on_disk: &[PackInfo],
    listed: &[PackInfo],
    next: u64,
    ends: &[Option<u64>],
    active_pack_id: u64,
) -> Option<Vec<PackInfo>> {
    let mut search = AdoptionSearch {
        on_disk,
        listed,
        ends,
        active_pack_id,
        dead_ends: HashSet::new(),
        calls: 0,
    };
    search.from(next)
}

/// [`adoption_chain`]'s depth-first search. A Seq from which no chain reaches a log is
/// remembered, so each Seq is searched once and the search is linear in the candidates.
struct AdoptionSearch<'a> {
    on_disk: &'a [PackInfo],
    listed: &'a [PackInfo],
    ends: &'a [Option<u64>],
    active_pack_id: u64,
    dead_ends: HashSet<u64>,
    calls: usize,
}

impl AdoptionSearch<'_> {
    fn from(&mut self, next: u64) -> Option<Vec<PackInfo>> {
        self.calls += 1;
        if self.dead_ends.contains(&next) {
            return None;
        }
        let mut candidates: Vec<&PackInfo> = self
            .on_disk
            .iter()
            .filter(|p| p.first_seq == next && !self.listed.iter().any(|l| l.pack_id == p.pack_id))
            .collect();
        candidates.sort_by_key(|p| (p.pack_id < self.active_pack_id, p.pack_id));
        for p in candidates {
            if let Some(mut rest) = self.from(p.last_seq + 1) {
                rest.insert(0, p.clone());
                return Some(rest);
            }
        }
        if self.ends.contains(&Some(next)) {
            return Some(Vec::new());
        }
        self.dead_ends.insert(next);
        None
    }
}

/// Packs, a sealing log their Packs do not cover yet, and the active log must cover one gapless
/// Seq range from Seq 1. Pack ids are not anchored: compaction replaces Packs with new ids over
/// the same Seq range.
fn check_contiguous(
    packs: &[PackInfo],
    sealing: Option<&active::Recovered>,
    active: &FileHeader,
    paths: &Paths,
) -> Result<(), LogError> {
    let mut next = 1;
    for p in packs {
        if p.first_seq != next {
            return Err(LogError::Inconsistent {
                path: pack::pack_path(&paths.segments, p.pack_id),
                reason: format!(
                    "Pack {} starts at Seq {} but {next} was expected",
                    p.pack_id, p.first_seq
                ),
            });
        }
        next = p.last_seq + 1;
    }
    if let Some(s) = sealing.filter(|s| s.committed_seq >= next) {
        if s.header.first_seq != next {
            return Err(LogError::Inconsistent {
                path: paths.sealing.clone(),
                reason: format!(
                    "sealing log starts at Seq {} but {next} was expected",
                    s.header.first_seq
                ),
            });
        }
        next = s.committed_seq + 1;
    }
    if active.first_seq != next {
        return Err(LogError::Inconsistent {
            path: paths.active.clone(),
            reason: format!(
                "active log starts at Seq {} but {next} was expected",
                active.first_seq
            ),
        });
    }
    Ok(())
}

#[cfg(test)]
mod adoption_tests {
    use super::*;

    fn pack(pack_id: u64, first_seq: u64, last_seq: u64) -> PackInfo {
        PackInfo {
            pack_id,
            first_seq,
            last_seq,
            min_put_seq: first_seq,
            max_put_seq: last_seq,
            record_count: last_seq - first_seq + 1,
            block_count: 1,
            bytes: 100,
            max_committed_at_ms: 0,
        }
    }

    fn ids(chain: Option<Vec<PackInfo>>) -> Option<Vec<u64>> {
        chain.map(|c| c.iter().map(|p| p.pack_id).collect())
    }

    const ACTIVE: u64 = 10;

    #[test]
    fn a_preferred_candidate_that_strands_the_chain_is_backtracked_out_of() {
        // Pack 12 (at or above the active id, tried first) is a partial output: nothing
        // continues it. The lower id 5 reaches the active log.
        let disk = [pack(12, 101, 150), pack(5, 101, 200)];
        let got = adoption_chain(&disk, &[], 101, &[None, Some(201)], ACTIVE);
        assert_eq!(ids(got), Some(vec![5]));
    }

    #[test]
    fn of_two_complete_chains_the_preferred_one_wins() {
        let disk = [pack(5, 101, 200), pack(12, 101, 150), pack(13, 151, 200)];
        let got = adoption_chain(&disk, &[], 101, &[None, Some(201)], ACTIVE);
        assert_eq!(ids(got), Some(vec![12, 13]));
    }

    #[test]
    fn without_a_chain_to_a_log_nothing_is_adopted() {
        let disk = [pack(12, 101, 150), pack(5, 101, 180)];
        assert_eq!(
            adoption_chain(&disk, &[], 101, &[None, Some(201)], ACTIVE),
            None
        );
        // No unlisted Pack at all, and the active log starts right there: nothing to adopt.
        assert_eq!(
            ids(adoption_chain(&[], &[], 101, &[None, Some(101)], ACTIVE)),
            Some(vec![])
        );
    }

    #[test]
    fn a_chain_may_end_where_the_sealing_log_starts_and_listed_packs_are_never_candidates() {
        let listed = [pack(3, 1, 100)];
        let disk = [pack(3, 1, 100), pack(4, 101, 150)];
        let got = adoption_chain(&disk, &listed, 101, &[Some(151), Some(301)], ACTIVE);
        assert_eq!(ids(got), Some(vec![4]));
        // A listed Pack is never a candidate, even where it would continue the chain.
        let listed = [pack(4, 101, 150)];
        let got = adoption_chain(&disk, &listed, 101, &[None, Some(151)], ACTIVE);
        assert_eq!(got, None, "listed Pack 4 is not adopted again");
    }

    #[test]
    fn many_candidates_meeting_at_a_dead_end_are_searched_once_each() {
        // 12 Seq points with two candidates each, all converging on a Seq with no way on:
        // 2^12 paths, each Seq searched once.
        let disk: Vec<PackInfo> = (0..12u64)
            .flat_map(|l| {
                [
                    pack(100 + 2 * l, 1 + 10 * l, 10 + 10 * l),
                    pack(101 + 2 * l, 1 + 10 * l, 10 + 10 * l),
                ]
            })
            .collect();
        let ends = [None, Some(10_000)];
        let mut search = AdoptionSearch {
            on_disk: &disk,
            listed: &[],
            ends: &ends,
            active_pack_id: ACTIVE,
            dead_ends: HashSet::new(),
            calls: 0,
        };
        assert_eq!(search.from(1), None);
        assert!(search.calls <= 2 * disk.len() + 1, "{} calls", search.calls);
    }
}

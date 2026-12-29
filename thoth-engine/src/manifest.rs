//! Manifests: the immutable per-Shard composition of canonical files and derived checkpoints
//! that readers pin.
//!
//! Layout under the Shard directory: `MANIFEST-{id:06}` files and `CURRENT`, which names the
//! committed one. A manifest file is `"THMF" | version u16 | reserved u16 | body_len u32 |
//! crc32c u32 | body`, the CRC over `body_len` and the CBOR body (ciborium, serde field names).
//!
//! Publication (one serialized publisher, [`ManifestStore::publish`]): apply a [`ManifestDelta`]
//! to the latest manifest (rebase), write and sync `MANIFEST-{id}`, sync the directory, stage and
//! sync `CURRENT.tmp`, rename it over `CURRENT`, sync the directory. A crash anywhere leaves the
//! old or the new manifest committed, never a torn one.
use crate::fs::{FileSum, Fs, FsError};
use crate::log::pack::parse_name;
use crate::log::{PackInfo, ShardIdentity};
use crate::schema::{Schema, SchemaChange};
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, OnceLock};
use thoth_format::{FormatError, ReplicationCheckpoint, REPLICATION_CHECKPOINT_VERSION};

/// The version of the rules a Replica of a Shard with a Replication group applies each entry by
/// (INVARIANTS.md RS1, RS4): the logical time; an Op id live for an entry only if committed after
/// the time through which Op ids are expired, the highest of each Batch entry's time less the
/// retention it carried, so one expired for an entry stays expired for every later one; and Op
/// ids removed only once expired at the durable Replication checkpoint. Version 1 judged each
/// entry under its own retention alone.
pub const REPLICATION_POLICY_VERSION: u32 = 2;

/// The Replication checkpoint of a Shard with nothing applied yet, under this build's rules: a
/// new Shard's, and the start of one whose manifest a build before Replication checkpoints wrote.
pub(crate) fn first_checkpoint() -> ReplicationCheckpoint {
    ReplicationCheckpoint {
        policy_version: REPLICATION_POLICY_VERSION,
        ..Default::default()
    }
}

const MAGIC: &[u8; 4] = b"THMF";
const VERSION: u16 = 1;
const HEADER_LEN: usize = 16;
const CURRENT: &str = "CURRENT";
const CURRENT_TMP: &str = "CURRENT.tmp";
/// Decoding untrusted CBOR: a manifest nests a handful of levels.
const CBOR_DEPTH: usize = 16;

#[derive(Debug, thiserror::Error)]
pub enum ManifestError {
    #[error(transparent)]
    Fs(#[from] FsError),
    /// No valid manifest can be loaded, or one belongs to another Shard.
    #[error("{path}: {reason}")]
    Corrupt { path: PathBuf, reason: String },
    /// A publish failed at or after renaming `CURRENT`, so which manifest is committed is in
    /// doubt: the store refuses every later publish and GC until it is reopened (S3, M2).
    #[error("a manifest publish is in doubt; reopen the Shard: {0}")]
    InDoubt(String),
    /// The Shard owning this store was closed; nothing was published or deleted.
    #[error("the Shard is closed")]
    Closed,
    /// A delta does not apply to the latest manifest; nothing was published.
    #[error("manifest delta conflicts with the latest manifest: {0}")]
    Conflict(String),
}

/// Where a fjall-backed directory lives, relative to the Shard directory.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct DirectoryRoot {
    pub path: String,
    pub keyspace: String,
}

/// One seq range of Projections, built from sealed Packs: every payload field that occurs in
/// its Puts has one file. Raw vectors have none: they are read from the Packs. A field without a file holds no value in the range.
/// Validity depends only on the Seq range, never on Pack ids, so canonical compaction leaves
/// it valid.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ProjectionChunk {
    pub first_seq: u64,
    pub last_seq: u64,
    /// Row offsets in the chunk's files are relative to it.
    pub first_put_seq: u64,
    pub fields: Vec<u16>,
    /// The build that wrote the files (its Segment id), part of their names: a rebuild of the
    /// same Seqs writes new files and never renames over ones an older manifest still
    /// references (principle 9). 0, in manifests written before it existed, names none.
    #[serde(default)]
    pub generation: u64,
}

/// Directories of derived files, relative to the Shard directory. GC sweeps exactly these.
pub const PROJECTIONS_DIR: &str = "derived/projections";
pub const ROWSETS_DIR: &str = "derived/rowsets";
pub const INDEXES_DIR: &str = "indexes";
pub const VISIBILITY_DIR: &str = "visibility";
const DERIVED_DIRS: [&str; 4] = [PROJECTIONS_DIR, ROWSETS_DIR, INDEXES_DIR, VISIBILITY_DIR];

/// One run of excluded put_seqs (a `PDST` file).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TombstoneRun {
    pub run_id: u64,
    pub count: u64,
    /// Smallest and largest put_seq, both 0 when empty.
    pub first: u64,
    pub last: u64,
}

impl TombstoneRun {
    pub fn path(&self) -> String {
        format!("{VISIBILITY_DIR}/run-{:06}.tsr", self.run_id)
    }
}

/// Exclusions as a consolidated base and the runs added since.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct TombstoneSet {
    pub base: Option<TombstoneRun>,
    pub runs: Vec<TombstoneRun>,
}

impl TombstoneSet {
    pub fn files(&self) -> impl Iterator<Item = &TombstoneRun> {
        self.base.iter().chain(&self.runs)
    }
}

/// A Delete job the visibility worker has seen the command of but not its `DeleteJobDone`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PendingJob {
    pub job_id: u64,
    pub snapshot_cut: u64,
    /// Seq of the `DeleteByFilter` command.
    pub command_seq: u64,
    pub predicate: Vec<u8>,
    pub schema: Vec<u8>,
    /// `DeleteDocKeys` chunks consumed so far, in order.
    pub chunks: u32,
    pub resolved: u64,
    /// BLAKE3 chained over the chunks' keys: `h(previous | keys)`.
    pub digest: Vec<u8>,
    /// Largest put_seq resolved so far: resolution resumes after it.
    pub last_put_seq: Option<u64>,
    /// The chunks' keys, not yet visible.
    pub runs: Vec<TombstoneRun>,
}

/// Revisions superseded by Puts the Segments did not cover yet: excluded only once they do,
/// so a key never drops out of search while its new Revision is unindexed.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct DeferredRun {
    /// A deferred run file: each Revision with the Seq of the Put that superseded it, which
    /// excludes it once `segment_coverage` reaches that Seq.
    pub run: TombstoneRun,
    /// The latest of those Seqs: from there on the whole run moves into `direct`.
    pub activate_at: u64,
}

/// A visibility generation: what search excludes. `direct` holds superseded and
/// deleted-by-id Revisions, `jobs` the keys of completed Delete jobs, and `deferred` runs
/// whose Revisions count once `segment_coverage` reaches the Put that superseded each.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct VisibilityState {
    pub generation: u64,
    pub direct: TombstoneSet,
    pub jobs: TombstoneSet,
    pub pending_jobs: Vec<PendingJob>,
    /// Every job that ran, so a command re-appended after the dedupe window runs no more.
    pub completed_jobs: Vec<u64>,
    #[serde(default)]
    pub deferred: Vec<DeferredRun>,
    /// The completed jobs that aborted, deleting nothing.
    #[serde(default)]
    pub aborted_jobs: Vec<u64>,
    /// Each completed job's final count and finish time, in completion order; a job completed
    /// under a manifest written before they were kept has none.
    #[serde(default)]
    pub finished_jobs: Vec<FinishedJob>,
}

/// A completed Delete job's outcome, from its `DeleteJobDone`. Encoded as a CBOR array, at
/// most 28 bytes, as every manifest carries every one (VG1).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(from = "(u64, u64, u64)", into = "(u64, u64, u64)")]
pub struct FinishedJob {
    pub job_id: u64,
    /// Its `resolved_count`, 0 if it aborted: the documents it deleted, each once, those
    /// whose Revision live at its cut matched (VG5).
    pub resolved: u64,
    /// `committed_at_ms` of the Batch holding its `DeleteJobDone`: the Shard writer's wall
    /// clock, read from the log, so a replay finds the same value. Not monotonic.
    pub finished_at_ms: u64,
}

impl From<(u64, u64, u64)> for FinishedJob {
    fn from((job_id, resolved, finished_at_ms): (u64, u64, u64)) -> Self {
        Self {
            job_id,
            resolved,
            finished_at_ms,
        }
    }
}

impl From<FinishedJob> for (u64, u64, u64) {
    fn from(j: FinishedJob) -> Self {
        (j.job_id, j.resolved, j.finished_at_ms)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum DeleteJobState {
    Pending,
    Completed,
    Aborted,
}

/// What a manifest knows of one Delete job ([`VisibilityState::delete_job`]).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct DeleteJobStatus {
    pub state: DeleteJobState,
    /// Documents deleted ([`FinishedJob::resolved`]): so far while pending, final once
    /// completed. `None` when aborted, or completed before manifests kept the count.
    pub resolved: Option<u64>,
    /// Once completed or aborted, unless that was before manifests kept the time.
    pub finished_at_ms: Option<u64>,
}

impl VisibilityState {
    /// How far `coverage` activates the deferred runs: past their latest killer, nothing
    /// more changes; 0 without deferred runs.
    pub fn deferred_horizon(&self, coverage: u64) -> u64 {
        let latest = self.deferred.iter().map(|d| d.activate_at).max();
        latest.map_or(0, |l| l.min(coverage))
    }

    /// Delete job `job_id`'s state, or `None` if the manifest does not know it: a job the
    /// visibility worker has not consumed yet is in no list
    /// ([`crate::visibility::delete_job_submitted`] finds it).
    pub fn delete_job(&self, job_id: u64) -> Option<DeleteJobStatus> {
        if let Some(j) = self.pending_jobs.iter().find(|j| j.job_id == job_id) {
            return Some(DeleteJobStatus {
                state: DeleteJobState::Pending,
                resolved: Some(j.resolved),
                finished_at_ms: None,
            });
        }
        if !self.completed_jobs.contains(&job_id) {
            return None;
        }
        let finished = self.finished_jobs.iter().find(|j| j.job_id == job_id);
        let aborted = self.aborted_jobs.contains(&job_id);
        Some(DeleteJobStatus {
            state: match aborted {
                true => DeleteJobState::Aborted,
                false => DeleteJobState::Completed,
            },
            resolved: finished.filter(|_| !aborted).map(|j| j.resolved),
            finished_at_ms: finished.map(|j| j.finished_at_ms),
        })
    }

    /// Every run file the generation references, pending jobs' included.
    pub fn files(&self) -> impl Iterator<Item = &TombstoneRun> {
        self.direct
            .files()
            .chain(self.jobs.files())
            .chain(self.pending_jobs.iter().flat_map(|j| &j.runs))
            .chain(self.deferred.iter().map(|d| &d.run))
    }
}

impl ProjectionChunk {
    pub fn field_path(&self, field: u16) -> String {
        format!("{PROJECTIONS_DIR}/f{field:05}-{}.col", self.name_suffix())
    }

    fn name_suffix(&self) -> String {
        match self.generation {
            0 => format!("{:020}-{:020}", self.first_seq, self.last_seq),
            g => format!("{:020}-{:020}-g{g:06}", self.first_seq, self.last_seq),
        }
    }

    pub(crate) fn files(&self) -> impl Iterator<Item = String> + '_ {
        self.fields.iter().map(|&f| self.field_path(f))
    }
}

/// A Rowset: the immutable ordinal -> DocKey map of one Segment, in `rowset-{id}.map`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RowsetInfo {
    pub rowset_id: u64,
    pub first_seq: u64,
    pub last_seq: u64,
    pub doc_keys: u64,
}

impl RowsetInfo {
    pub fn path(&self) -> String {
        rowset_path(self.rowset_id)
    }
}

pub fn rowset_path(rowset_id: u64) -> String {
    format!("{ROWSETS_DIR}/rowset-{rowset_id:06}.map")
}

/// One Index definition's files on one Segment.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SegmentIndex {
    pub definition_id: u64,
    /// Always the Segment's Rowset (the shared-rowset rule); publishing anything else is refused.
    pub rowset_id: u64,
    /// Paths relative to the Shard directory, under [`INDEXES_DIR`].
    pub files: Vec<String>,
}

/// The unit of index build and merge: its Rowset and every Index definition built over it.
/// A Segment's id is its Rowset's id.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SegmentInfo {
    pub segment_id: u64,
    pub rowset_id: u64,
    pub first_seq: u64,
    pub last_seq: u64,
    /// Size tier: 0 for a Segment built from a Pack, `t + 1` for a merge of tier `t`, the
    /// highest input tier for a merge of mixed tiers (over `segments.max_segments_per_shard`).
    pub tier: u32,
    pub indexes: Vec<SegmentIndex>,
}

/// One vector Index definition's Codebook version, in `indexes/cb-d{definition}-v{version}.cbk`.
/// The Codebook belongs to the Collection; each Shard keeps the copy its lists are built with.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CodebookInfo {
    pub definition_id: u64,
    pub field_id: u16,
    pub version: u64,
    /// The Codebook file's body CRC, which its lists also record: names its content.
    #[serde(default)]
    pub crc32c: u32,
    /// The file was lost (R8), or its definition left the schema (SC5): builds and searches
    /// have no Codebook, but the entry stays so its version remains the floor the next install
    /// must exceed (V1).
    #[serde(default)]
    pub lost: bool,
}

impl CodebookInfo {
    pub fn path(&self) -> String {
        format!(
            "{INDEXES_DIR}/cb-d{:06}-v{:06}.cbk",
            self.definition_id, self.version
        )
    }

    /// Whether `index` holds lists built against this Codebook.
    pub fn built(&self, index: &SegmentIndex) -> bool {
        let suffix = ivf_lists_suffix(self.version);
        index.definition_id == self.definition_id
            && index.files.iter().any(|f| f.ends_with(&suffix))
    }
}

/// The name suffix of IVF lists built against Codebook `version`: it names the Codebook they
/// need.
pub fn ivf_lists_suffix(version: u64) -> String {
    format!("-ivf-v{version:06}.lists")
}

/// Progress of derived state, each a Seq of the Canonical log.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct DerivedCheckpoints {
    /// Committed Seq when the manifest was published.
    pub committed_seq: u64,
    /// Seq covered by the PK directory's durable runs (ADR-0004).
    pub pk_directory_seq: u64,
    /// Per Projection field id; filled by ds2.5.
    pub projection_seq: Vec<(u32, u64)>,
    /// Per Index definition id; filled by the index beads.
    pub index_seq: Vec<(u64, u64)>,
    pub visibility_seq: u64,
}

/// A durable hold on a manifest, named by its holder (a Move's bootstrap): GC keeps that
/// manifest and every file it names, across restarts, until the pin is released (M5). The Shard
/// may release it without its holder.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RetentionPin {
    pub holder: String,
    pub manifest_id: u64,
    /// The pinned manifest's last Packed Seq, or a Seq below it once the pin follows the Replica
    /// it was taken for ([`ManifestDelta::follow_retention_pin`]): while the pin is held
    /// compaction takes no input past it, so the log past it ships as frames (CL9). 0 in a pin
    /// written before it, which holds every Pack back.
    #[serde(default)]
    pub seq: u64,
    /// The Shard's clock when it was taken, Unix milliseconds: its age is reported per Shard
    /// (clustering design section 8). 0 in a pin written before it.
    #[serde(default)]
    pub taken_at_ms: u64,
}

/// A Replica's part in its Shard (clustering design 9.1).
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
pub enum ReplicaRole {
    /// Accepts the Shard's writes, and its workers append their own records.
    #[default]
    PrimaryReplica,
    /// Copies the Primary Replica's log: refuses client appends, and its workers append
    /// nothing (CL7).
    SecondaryReplica,
}

/// A Replica's role and its Shard's Primary term, as it was last told them.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct ReplicaState {
    pub role: ReplicaRole,
    /// Only grows (CL1). Term 0 has no Primary term marker: the log's start is its own.
    pub primary_term: u64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Manifest {
    pub manifest_id: u64,
    pub tenant_id: u64,
    pub collection_id: u128,
    pub shard_id: u32,
    /// `pack_id` of the active log; every Pack id at or above it belongs to the seal protocol.
    pub active_pack_id: u64,
    /// Canonical Packs in Seq order, gapless. Location of a DocKey is a range lookup here.
    pub packs: Vec<PackInfo>,
    pub pk_root: DirectoryRoot,
    pub ops_root: DirectoryRoot,
    pub derived_checkpoints: DerivedCheckpoints,
    pub retention_pins: Vec<RetentionPin>,
    /// Projection chunks in Seq order, gapless from Seq 1 over sealed Seqs.
    #[serde(default)]
    pub projections: Vec<ProjectionChunk>,
    /// One per Segment.
    #[serde(default)]
    pub rowsets: Vec<RowsetInfo>,
    /// Segments in Seq order, gapless from Seq 1 over sealed Seqs.
    #[serde(default)]
    pub segments: Vec<SegmentInfo>,
    /// Each vector Index definition's installed (newest) Codebook, and every older one some
    /// Segment's lists were built against: those stay searchable until rebuilt (V4).
    #[serde(default)]
    pub codebooks: Vec<CodebookInfo>,
    /// The visibility generation search reads.
    #[serde(default)]
    pub visibility: VisibilityState,
    /// Active fields and Index definitions (ds2.9).
    #[serde(default)]
    pub schema: Schema,
    /// Absent from manifests written before it: the Primary Replica at Primary term 0.
    #[serde(default)]
    pub replica: ReplicaState,
    /// The Shard has a Replication group: it takes Batches only as the group's committed
    /// entries, and opens only as such (INVARIANTS.md RS1). Never cleared. Absent when false, so
    /// a Shard without a group encodes its manifest as before.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub replicated: bool,
    /// A Shard with a Replication group's Replication checkpoint, as `thoth_format` encodes it:
    /// how far the Replica had applied its Shard's history when this manifest was published
    /// (INVARIANTS.md RS4). Kept encoded, so a damaged or later one refuses the Shard's open by
    /// name ([`Self::replication_checkpoint`]), not the manifest. Absent without a group.
    #[serde(default, skip_serializing_if = "Option::is_none", with = "opt_bytes")]
    pub replication: Option<Vec<u8>>,
    /// The length and CRC32C of each of [`Self::files`], in its order, of a Shard with a
    /// Replication group, summed as each file was written: what a Replica sent a Shard snapshot
    /// checks the files it receives against (INVARIANTS.md RS6). `None` for a file whose sum is
    /// not known: a Pack adopted as the Shard opened, its seal's publish cut off, and a file
    /// listed before manifests recorded them. Absent without a group, so such a Shard encodes its
    /// manifest as before, and in a manifest written before it.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub sums: Vec<Option<FileSum>>,
}

/// The paths of Pack `pack_id`'s log and block directory, relative to the Shard directory.
pub fn pack_files(pack_id: u64) -> [String; 2] {
    ["pack", "dir"].map(|ext| format!("docs/segments/doc-{pack_id:06}.{ext}"))
}

/// CBOR byte strings for `Option<Vec<u8>>`, which serde would write as an array of numbers.
mod opt_bytes {
    use serde::de::{Deserializer, Error, Visitor};
    use serde::Serializer;
    use std::fmt;

    pub fn serialize<S: Serializer>(bytes: &Option<Vec<u8>>, s: S) -> Result<S::Ok, S::Error> {
        match bytes {
            Some(b) => s.serialize_bytes(b),
            None => s.serialize_none(),
        }
    }

    pub fn deserialize<'de, D: Deserializer<'de>>(d: D) -> Result<Option<Vec<u8>>, D::Error> {
        struct Bytes;
        impl Visitor<'_> for Bytes {
            type Value = Option<Vec<u8>>;
            fn expecting(&self, f: &mut fmt::Formatter) -> fmt::Result {
                f.write_str("bytes")
            }
            fn visit_bytes<E: Error>(self, v: &[u8]) -> Result<Self::Value, E> {
                Ok(Some(v.to_vec()))
            }
            fn visit_byte_buf<E: Error>(self, v: Vec<u8>) -> Result<Self::Value, E> {
                Ok(Some(v))
            }
            fn visit_none<E: Error>(self) -> Result<Self::Value, E> {
                Ok(None)
            }
            fn visit_unit<E: Error>(self) -> Result<Self::Value, E> {
                Ok(None)
            }
        }
        d.deserialize_any(Bytes)
    }
}

impl Manifest {
    pub(crate) fn empty(identity: ShardIdentity) -> Self {
        // The path is the one-Shard Engine's (`Shard::open`); an Engine's own may differ.
        let root = |directory: &str| DirectoryRoot {
            path: "derived/directories".into(),
            keyspace: identity.keyspace_name(directory),
        };
        Self {
            manifest_id: 0,
            tenant_id: identity.tenant_id,
            collection_id: identity.collection_id,
            shard_id: identity.shard_id,
            active_pack_id: 1,
            packs: Vec::new(),
            pk_root: root("pk"),
            ops_root: root("ops"),
            derived_checkpoints: DerivedCheckpoints::default(),
            retention_pins: Vec::new(),
            projections: Vec::new(),
            rowsets: Vec::new(),
            segments: Vec::new(),
            codebooks: Vec::new(),
            visibility: VisibilityState::default(),
            schema: Schema::default(),
            replica: ReplicaState::default(),
            replicated: false,
            replication: None,
            sums: Vec::new(),
        }
    }

    /// Its Replication checkpoint, `None` without one: a Shard without a Replication group, or
    /// one whose manifest a build before Replication checkpoints wrote; an error names a damaged
    /// one, or one of a version or rules this build does not know.
    pub fn replication_checkpoint(&self) -> Result<Option<ReplicationCheckpoint>, String> {
        let Some(bytes) = &self.replication else {
            return Ok(None);
        };
        let id = self.manifest_id;
        let c = ReplicationCheckpoint::decode(bytes).map_err(|e| match e {
            FormatError::UnsupportedVersion(v) if v < REPLICATION_CHECKPOINT_VERSION => format!(
                "the Replication checkpoint of manifest {id} is version {v}, from a build before \
                 this one, which this build does not read"
            ),
            e => format!("the Replication checkpoint of manifest {id} does not decode: {e}"),
        })?;
        if c.policy_version != REPLICATION_POLICY_VERSION {
            return Err(format!(
                "the Replication checkpoint of manifest {id} applies entries by policy version \
                 {}, not {REPLICATION_POLICY_VERSION}, this build's",
                c.policy_version
            ));
        }
        Ok(Some(c))
    }

    /// Last Seq whose Puts have `field` projected. A field no chunk has seen is absent from
    /// every projected Put, so it is covered as far as the chunks go.
    pub fn projection_coverage(&self, field: u16) -> u64 {
        let c = &self.derived_checkpoints.projection_seq;
        match c.iter().find(|(f, _)| *f == u32::from(field)) {
            Some(&(_, seq)) => seq,
            None => self.projections.last().map_or(0, |p| p.last_seq),
        }
    }

    /// Last Seq covered by Segments, 0 without any.
    pub fn segment_coverage(&self) -> u64 {
        self.segments.last().map_or(0, |s| s.last_seq)
    }

    /// Every file this manifest names, relative to the Shard directory: each Pack and its block
    /// directory, then [`Self::derived_files`]. Its own `MANIFEST-*` is not among them.
    ///
    /// Their order is part of the manifest's encoding: [`Self::sums`] gives each file's by its
    /// place here alone. Changing it, or adding a kind of file anywhere but last, gives the files
    /// of every manifest written before the sums of others.
    pub fn files(&self) -> impl Iterator<Item = String> + '_ {
        let packs = self.packs.iter().flat_map(|p| pack_files(p.pack_id));
        packs.chain(self.derived_files())
    }

    /// Each of [`Self::files`] with its length and CRC32C, if this manifest records them
    /// ([`Self::sums`]).
    pub fn file_sums(&self) -> impl Iterator<Item = (String, Option<FileSum>)> + '_ {
        let sums = self.sums.iter().copied().chain(std::iter::repeat(None));
        self.files().zip(sums)
    }

    /// Every derived file this manifest references, relative to the Shard directory, in an order
    /// that is part of its encoding ([`Self::files`]).
    pub fn derived_files(&self) -> impl Iterator<Item = String> + '_ {
        let projections = self.projections.iter().flat_map(ProjectionChunk::files);
        let rowsets = self.rowsets.iter().map(RowsetInfo::path);
        let indexes = self
            .segments
            .iter()
            .flat_map(|s| s.indexes.iter().flat_map(|i| i.files.iter().cloned()));
        let codebooks = self
            .codebooks
            .iter()
            .filter(|c| !c.lost)
            .map(CodebookInfo::path);
        let visibility = self.visibility.files().map(TombstoneRun::path);
        projections
            .chain(rowsets)
            .chain(indexes)
            .chain(codebooks)
            .chain(visibility)
    }

    /// The definition's installed (newest) Codebook, `None` if it has none or it was lost.
    pub fn codebook(&self, definition_id: u64) -> Option<&CodebookInfo> {
        self.codebooks
            .iter()
            .filter(|c| c.definition_id == definition_id)
            .max_by_key(|c| c.version)
            .filter(|c| !c.lost)
    }

    /// The Codebook `index`'s lists were built against, `None` without lists or if it was lost.
    pub fn codebook_of(&self, index: &SegmentIndex) -> Option<&CodebookInfo> {
        self.codebooks.iter().find(|c| !c.lost && c.built(index))
    }

    /// The version any next Codebook of the definition must exceed, a lost one's included.
    pub fn codebook_version_floor(&self, definition_id: u64) -> u64 {
        self.codebooks
            .iter()
            .filter(|c| c.definition_id == definition_id)
            .map(|c| c.version)
            .max()
            .unwrap_or(0)
    }

    /// Last Seq held by the Packs, 0 without any.
    pub fn canonical_checkpoint(&self) -> u64 {
        self.packs.last().map_or(0, |p| p.last_seq)
    }

    /// The last Seq compaction may rewrite while the retention pins are held (CL9).
    pub fn retained_seq(&self) -> u64 {
        self.retention_pins
            .iter()
            .map(|p| p.seq)
            .min()
            .unwrap_or(u64::MAX)
    }

    /// The Pack whose Seq range holds `seq`.
    pub fn pack_for(&self, seq: u64) -> Option<&PackInfo> {
        let i = self.packs.partition_point(|p| p.last_seq < seq);
        self.packs.get(i).filter(|p| p.first_seq <= seq)
    }

    /// Its `MANIFEST-{id}` file's bytes: the header, then the CBOR body. Public for the golden
    /// fixtures of a release (thoth-server's `compat.rs`).
    pub fn encode(&self) -> Vec<u8> {
        let mut body = Vec::new();
        ciborium::into_writer(self, &mut body).expect("a manifest always encodes");
        let len = (body.len() as u32).to_le_bytes();
        let crc = crc32c::crc32c_append(crc32c::crc32c(&len), &body);
        let mut out = Vec::with_capacity(HEADER_LEN + body.len());
        out.extend_from_slice(MAGIC);
        out.extend_from_slice(&VERSION.to_le_bytes());
        out.extend_from_slice(&[0, 0]);
        out.extend_from_slice(&len);
        out.extend_from_slice(&crc.to_le_bytes());
        out.extend_from_slice(&body);
        out
    }

    /// A `MANIFEST-{id}` file's manifest, its header and CRC verified.
    pub fn decode(buf: &[u8]) -> Result<Self, String> {
        if buf.len() < HEADER_LEN {
            return Err("shorter than the manifest header".into());
        }
        if &buf[..4] != MAGIC {
            return Err("bad magic".into());
        }
        if buf[4..6] != VERSION.to_le_bytes() || buf[6..8] != [0, 0] {
            return Err("unsupported version or reserved bits set".into());
        }
        let len = u32::from_le_bytes(buf[8..12].try_into().unwrap()) as usize;
        if buf.len() != HEADER_LEN + len {
            return Err(format!(
                "{} bytes where the header promises {len}",
                buf.len()
            ));
        }
        let crc = crc32c::crc32c_append(crc32c::crc32c(&buf[8..12]), &buf[HEADER_LEN..]);
        if crc.to_le_bytes() != buf[12..16] {
            return Err("CRC mismatch".into());
        }
        let m: Self =
            ciborium::de::from_reader_with_recursion_limit(&buf[HEADER_LEN..], CBOR_DEPTH)
                .map_err(|e| format!("CBOR: {e}"))?;
        let files = m.files().count();
        if !m.sums.is_empty() && m.sums.len() != files {
            return Err(format!(
                "it holds the sums of {} files, where it names {files}",
                m.sums.len()
            ));
        }
        Ok(m)
    }
}

/// A proposed edit, applied to whatever manifest is latest when it is published.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ManifestDelta {
    /// Pack ids that must be in the latest manifest; they leave it.
    pub remove_packs: Vec<u64>,
    /// Packs that join it; the result must still be gapless in Seq.
    pub add_packs: Vec<PackInfo>,
    /// Never goes back, and stays above every Pack id.
    pub active_pack_id: Option<u64>,
    /// Raises `active_pack_id` to at least this, keeping a higher one: for a background seal,
    /// which a compaction reservation may have overtaken (L7, CC3).
    pub min_active_pack_id: Option<u64>,
    /// Checkpoints only advance: a stale proposal keeps the newer value.
    pub committed_seq: Option<u64>,
    pub pk_directory_seq: Option<u64>,
    /// Projection chunks that must be listed; they leave before `add_projections` joins, so a
    /// compacted chunk replaces its input over the same Seqs.
    pub remove_projections: Vec<ProjectionChunk>,
    /// Projection chunks to append; the result stays gapless over sealed Seqs.
    pub add_projections: Vec<ProjectionChunk>,
    /// Per-field projection coverage; each only advances.
    pub projection_seq: Vec<(u32, u64)>,
    /// Segments (with their Rowsets) that must be listed; they leave, Rowsets included.
    pub remove_segments: Vec<u64>,
    pub add_rowsets: Vec<RowsetInfo>,
    pub add_segments: Vec<SegmentInfo>,
    /// Drops every Projection chunk, Segment and Rowset past this Seq, and clamps projection
    /// coverage to it, before anything is added. It must be a boundary of both lists. The one
    /// way coverage goes back: a repair after derived files went missing (J4).
    pub derived_rollback: Option<u64>,
    /// A rebuilt definition on a listed Segment: replaces that definition's entry there.
    pub replace_indexes: Vec<(u64, SegmentIndex)>,
    /// Codebooks to install; each must exceed every version of its definition and keep its
    /// field. An older one stays listed while some Segment's lists name it, then leaves.
    pub add_codebooks: Vec<CodebookInfo>,
    /// The next visibility generation, whole: its `generation` must be the latest's + 1.
    pub visibility: Option<VisibilityState>,
    /// Only advances.
    pub visibility_seq: Option<u64>,
    /// A holder that takes a retention pin on the latest manifest, at a clock time in Unix
    /// milliseconds; one it already holds is a `Conflict`.
    pub take_retention_pin: Option<(String, u64)>,
    /// Holders whose retention pins are released, before `take_retention_pin`; each must hold
    /// one, else `Conflict`.
    pub release_retention_pins: Vec<String>,
    /// A holder whose retention pin moves onto the latest manifest, keeping the time it was
    /// taken, its Seq raised to that manifest's last Packed Seq or the Seq given, whichever is
    /// lower, and never lowered: the Replica the pin was taken for holds the log through that
    /// Seq (CL9). One the holder does not hold is a `Conflict`.
    pub follow_retention_pin: Option<(String, u64)>,
    /// `(definition, version)` Codebooks whose file is lost (R8): marked lost if that is still
    /// the definition's version, so a newer install meanwhile is untouched. Applied before
    /// `add_codebooks`.
    pub lose_codebooks: Vec<(u64, u64)>,
    /// Schema edits, applied first, in order.
    pub schema: Vec<SchemaChange>,
    /// Dropped definitions whose entries leave every Segment: retired or purged ones
    /// ([`Manifest::dropped`]); refused for any other.
    pub remove_indexes: Vec<u64>,
    /// Retired definitions that leave the schema, their ids kept as tombstones, once no Segment
    /// carries them (after `remove_indexes`); one registered again, still carried or already
    /// purged is left as it is. Each one's newest Codebook stays, marked lost, as its version
    /// floor (V1, SC5).
    pub purge_definitions: Vec<u64>,
    /// Replaces the Replica's state; refused under a Primary term below the latest's (CL1).
    pub replica: Option<ReplicaState>,
    /// Marks the Shard as one with a Replication group, for good (RS1).
    pub replicated: bool,
    /// Replaces the encoded Replication checkpoint of a Shard with a Replication group that is
    /// not open, as tests do. An open Shard's publishes carry its live one instead, and a Shard
    /// snapshot's install the exporter's, in the Manifest it imports (RS6).
    pub replication: Option<Vec<u8>>,
    /// The length and CRC32C of each file it adds, by its path: kept for a Shard with a
    /// Replication group ([`Manifest::sums`]).
    pub sums: Vec<(String, FileSum)>,
}

impl ManifestDelta {
    fn apply(&self, base: &Manifest) -> Result<Manifest, ManifestError> {
        let conflict = |m: String| Err(ManifestError::Conflict(m));
        let mut m = base.clone();
        m.manifest_id += 1;
        for change in &self.schema {
            if let Err(e) = m.schema.apply(change) {
                return conflict(e);
            }
        }
        for id in &self.remove_packs {
            let Some(i) = m.packs.iter().position(|p| p.pack_id == *id) else {
                return conflict(format!("Pack {id} is not in manifest {}", base.manifest_id));
            };
            m.packs.remove(i);
        }
        for p in &self.add_packs {
            if m.packs.iter().any(|q| q.pack_id == p.pack_id) {
                return conflict(format!("Pack {} is already listed", p.pack_id));
            }
            m.packs.push(p.clone());
        }
        m.packs.sort_by_key(|p| p.first_seq);
        let mut next = m.packs.first().map_or(1, |p| p.first_seq);
        for p in &m.packs {
            if p.first_seq != next || p.last_seq < p.first_seq {
                return conflict(format!("Pack {} leaves a Seq gap or overlap", p.pack_id));
            }
            next = p.last_seq + 1;
        }
        if let Some(active) = self.active_pack_id {
            if active < m.active_pack_id {
                return conflict(format!("active Pack id {active} < {}", m.active_pack_id));
            }
            m.active_pack_id = active;
        }
        if let Some(at_least) = self.min_active_pack_id {
            m.active_pack_id = m.active_pack_id.max(at_least);
        }
        if m.packs.iter().any(|p| p.pack_id >= m.active_pack_id) {
            return conflict("a Pack id at or above the active log's".into());
        }
        for holder in &self.release_retention_pins {
            let Some(i) = m.retention_pins.iter().position(|p| p.holder == *holder) else {
                return conflict(format!("{holder} holds no retention pin"));
            };
            m.retention_pins.remove(i);
        }
        if let Some((holder, taken_at_ms)) = &self.take_retention_pin {
            if m.retention_pins.iter().any(|p| p.holder == *holder) {
                return conflict(format!("{holder} already holds a retention pin"));
            }
            if base.manifest_id == 0 {
                return conflict("no committed manifest to pin".into());
            }
            m.retention_pins.push(RetentionPin {
                holder: holder.clone(),
                manifest_id: base.manifest_id,
                seq: base.canonical_checkpoint(),
                taken_at_ms: *taken_at_ms,
            });
        }
        if let Some((holder, through)) = &self.follow_retention_pin {
            let Some(pin) = m.retention_pins.iter_mut().find(|p| p.holder == *holder) else {
                return conflict(format!("{holder} holds no retention pin"));
            };
            pin.manifest_id = base.manifest_id;
            pin.seq = pin.seq.max(base.canonical_checkpoint().min(*through));
        }
        let c = &mut m.derived_checkpoints;
        c.committed_seq = c.committed_seq.max(self.committed_seq.unwrap_or(0));
        c.pk_directory_seq = c.pk_directory_seq.max(self.pk_directory_seq.unwrap_or(0));
        c.visibility_seq = c.visibility_seq.max(self.visibility_seq.unwrap_or(0));
        if let Some(v) = &self.visibility {
            if v.generation != base.visibility.generation + 1 {
                return conflict(format!(
                    "visibility generation {} does not follow {}",
                    v.generation, base.visibility.generation
                ));
            }
            m.visibility = v.clone();
        }
        if let Some(to) = self.derived_rollback {
            // Before this delta's own coverage advances.
            for entry in &mut c.projection_seq {
                entry.1 = entry.1.min(to);
            }
        }
        for &(field, seq) in &self.projection_seq {
            match c.projection_seq.iter_mut().find(|(f, _)| *f == field) {
                Some(entry) => entry.1 = entry.1.max(seq),
                None => c.projection_seq.push((field, seq)),
            }
        }
        c.projection_seq.sort_unstable();
        if let Some(r) = self.replica {
            if r.primary_term < m.replica.primary_term {
                return conflict(format!(
                    "Primary term {} is below {}",
                    r.primary_term, m.replica.primary_term
                ));
            }
            m.replica = r;
        }
        if self.replicated && !m.replicated {
            m.replication = Some(first_checkpoint().encode());
        }
        m.replicated |= self.replicated;
        if let Some(c) = self.replication.as_ref().filter(|_| m.replicated) {
            m.replication = Some(c.clone());
        }
        self.apply_derived(base, &mut m)?;
        m.retire_replaced();
        if m.replicated {
            let known = base.file_sums().filter_map(|(f, sum)| Some((f, sum?)));
            let known: HashMap<_, _> = known.chain(self.sums.iter().cloned()).collect();
            m.sums = m.files().map(|f| known.get(&f).copied()).collect();
        }
        Ok(m)
    }

    fn apply_derived(&self, base: &Manifest, m: &mut Manifest) -> Result<(), ManifestError> {
        let conflict = |m: String| Err(ManifestError::Conflict(m));
        let sealed = m.canonical_checkpoint();
        if let Some(to) = self.derived_rollback {
            let splits = |first: u64, last: u64| first <= to && to < last;
            if m.segments.iter().any(|s| splits(s.first_seq, s.last_seq))
                || m.projections
                    .iter()
                    .any(|c| splits(c.first_seq, c.last_seq))
            {
                return conflict(format!("rollback to Seq {to} is not a derived boundary"));
            }
            m.segments.retain(|s| s.last_seq <= to);
            m.rowsets.retain(|r| r.last_seq <= to);
            m.projections.retain(|c| c.last_seq <= to);
        }
        for c in &self.remove_projections {
            let Some(i) = m.projections.iter().position(|p| p == c) else {
                return conflict(format!(
                    "Projection chunk {}..={} g{} is not in manifest {}",
                    c.first_seq, c.last_seq, c.generation, base.manifest_id
                ));
            };
            m.projections.remove(i);
        }
        m.projections.extend(self.add_projections.iter().cloned());
        m.projections.sort_by_key(|p| p.first_seq);
        let ranges = m.projections.iter().map(|p| (p.first_seq, p.last_seq));
        if let Err(e) = gapless(ranges, sealed) {
            return conflict(format!("Projection chunks: {e}"));
        }
        for id in &self.remove_segments {
            let Some(i) = m.segments.iter().position(|s| s.segment_id == *id) else {
                return conflict(format!(
                    "Segment {id} is not in manifest {}",
                    base.manifest_id
                ));
            };
            let gone = m.segments.remove(i);
            m.rowsets.retain(|r| r.rowset_id != gone.rowset_id);
        }
        for r in &self.add_rowsets {
            if m.rowsets.iter().any(|q| q.rowset_id == r.rowset_id) {
                return conflict(format!("Rowset {} is already listed", r.rowset_id));
            }
            m.rowsets.push(r.clone());
        }
        for s in &self.add_segments {
            if m.segments.iter().any(|q| q.segment_id == s.segment_id) {
                return conflict(format!("Segment {} is already listed", s.segment_id));
            }
            m.segments.push(s.clone());
        }
        for (segment_id, index) in &self.replace_indexes {
            let Some(s) = m.segments.iter_mut().find(|s| s.segment_id == *segment_id) else {
                return conflict(format!(
                    "Segment {segment_id} is not listed to rebuild an index on"
                ));
            };
            match s
                .indexes
                .iter_mut()
                .find(|i| i.definition_id == index.definition_id)
            {
                Some(i) => *i = index.clone(),
                None => s.indexes.push(index.clone()),
            }
        }
        for id in &self.remove_indexes {
            if !m.dropped(*id) {
                return conflict(format!("definition {id} is not dropped"));
            }
            for s in &mut m.segments {
                s.indexes.retain(|i| i.definition_id != *id);
            }
        }
        for id in &self.purge_definitions {
            let carried =
                (m.segments.iter().flat_map(|s| &s.indexes)).any(|i| i.definition_id == *id);
            if carried || m.schema.index(*id).is_none_or(|i| !i.retired) {
                continue;
            }
            m.schema.purge(*id);
            // The keep rule below leaves only the newest, as the floor; GC removes the files.
            for c in m.codebooks.iter_mut().filter(|c| c.definition_id == *id) {
                c.lost = true;
            }
        }
        for c in &mut m.codebooks {
            if self.lose_codebooks.contains(&(c.definition_id, c.version)) {
                c.lost = true;
            }
        }
        for c in &self.add_codebooks {
            // An install that raced the drop: the purge would leave its entry behind.
            if m.dropped(c.definition_id) {
                return conflict(format!("definition {} was dropped", c.definition_id));
            }
            let newest = m
                .codebooks
                .iter()
                .filter(|o| o.definition_id == c.definition_id)
                .max_by_key(|o| o.version);
            if let Some(o) = newest.filter(|o| o.version >= c.version || o.field_id != c.field_id) {
                return conflict(format!(
                    "Codebook {} v{} does not advance v{} of field {}",
                    c.definition_id, c.version, o.version, o.field_id
                ));
            }
            m.codebooks.push(c.clone());
        }
        // An older Codebook leaves once no Segment's lists were built against it.
        let keep: Vec<bool> = (m.codebooks.iter())
            .map(|c| {
                c.version == m.codebook_version_floor(c.definition_id)
                    || m.segments
                        .iter()
                        .flat_map(|s| &s.indexes)
                        .any(|i| c.built(i))
            })
            .collect();
        let mut keep = keep.into_iter();
        m.codebooks.retain(|_| keep.next().unwrap_or(true));
        m.segments.sort_by_key(|s| s.first_seq);
        m.rowsets.sort_by_key(|r| r.first_seq);
        if let Err(e) = gapless(m.segments.iter().map(|s| (s.first_seq, s.last_seq)), sealed) {
            return conflict(format!("Segments: {e}"));
        }
        if m.rowsets.len() != m.segments.len() {
            return conflict("every Rowset belongs to exactly one Segment".into());
        }
        for s in &m.segments {
            let Some(r) = m.rowsets.iter().find(|r| r.rowset_id == s.rowset_id) else {
                return conflict(format!("Segment {} without its Rowset", s.segment_id));
            };
            if (r.first_seq, r.last_seq) != (s.first_seq, s.last_seq) {
                return conflict(format!(
                    "Rowset {} spans other Seqs than its Segment",
                    r.rowset_id
                ));
            }
            if let Some(i) = s.indexes.iter().find(|i| i.rowset_id != s.rowset_id) {
                return conflict(format!(
                    "shared-rowset rule: definition {} on Segment {} uses Rowset {}, not {}",
                    i.definition_id, s.segment_id, i.rowset_id, s.rowset_id
                ));
            }
        }
        Ok(())
    }
}

/// Ranges in order, gapless from Seq 1, ending at or before `sealed`.
fn gapless(ranges: impl Iterator<Item = (u64, u64)>, sealed: u64) -> Result<(), String> {
    let mut next = 1;
    for (first, last) in ranges {
        if first != next || last < first {
            return Err(format!(
                "[{first}, {last}] leaves a gap or overlap at Seq {next}"
            ));
        }
        next = last + 1;
    }
    if next - 1 > sealed {
        return Err(format!(
            "reaches Seq {} beyond the sealed Seq {sealed}",
            next - 1
        ));
    }
    Ok(())
}

fn manifest_name(id: u64) -> String {
    format!("MANIFEST-{id:06}")
}

fn parse_manifest_name(name: &str) -> Option<u64> {
    let digits = name.strip_prefix("MANIFEST-")?;
    (!digits.is_empty() && digits.bytes().all(|b| b.is_ascii_digit()))
        .then(|| digits.parse().ok())
        .flatten()
}

#[derive(Default)]
struct Pins {
    /// manifest id -> (pin count, the pinned manifest).
    by_id: HashMap<u64, (usize, Arc<Manifest>)>,
    /// Pack id -> staging guards holding it.
    staged: BTreeMap<u64, usize>,
    /// Derived file (relative to the Shard directory) -> staging guards holding it.
    staged_files: BTreeMap<String, usize>,
}

/// A reader's hold on one manifest and every file it references. Dropping it releases the pin.
pub struct Pin {
    manifest: Arc<Manifest>,
    pins: Arc<Mutex<Pins>>,
}

impl Pin {
    pub fn manifest(&self) -> &Arc<Manifest> {
        &self.manifest
    }
}

impl Clone for Pin {
    fn clone(&self) -> Self {
        let id = self.manifest.manifest_id;
        lock(&self.pins)
            .by_id
            .get_mut(&id)
            .expect("a live Pin holds its count")
            .0 += 1;
        Self {
            manifest: Arc::clone(&self.manifest),
            pins: Arc::clone(&self.pins),
        }
    }
}

impl Drop for Pin {
    fn drop(&mut self) {
        let mut pins = lock(&self.pins);
        let id = self.manifest.manifest_id;
        if let Some((n, _)) = pins.by_id.get_mut(&id) {
            *n -= 1;
            if *n == 0 {
                pins.by_id.remove(&id);
            }
        }
    }
}

/// Keeps Pack files that are written but not yet published out of GC's reach.
pub struct Staged {
    ids: Vec<u64>,
    files: Vec<String>,
    pins: Arc<Mutex<Pins>>,
}

fn release<K: Ord>(map: &mut BTreeMap<K, usize>, key: &K) {
    if let Some(n) = map.get_mut(key) {
        *n -= 1;
        if *n == 0 {
            map.remove(key);
        }
    }
}

impl Drop for Staged {
    fn drop(&mut self) {
        let mut pins = lock(&self.pins);
        for id in &self.ids {
            release(&mut pins.staged, id);
        }
        for f in &self.files {
            release(&mut pins.staged_files, f);
        }
    }
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct GcReport {
    pub packs_removed: usize,
    pub manifests_removed: usize,
    /// Projection, Rowset and index files.
    pub derived_removed: usize,
}

struct Latest {
    current: Option<Arc<Manifest>>,
    /// The committed manifest before `current`: a GC root, so a damaged `current` always has a
    /// fallback whose files exist (M4).
    previous: Option<Arc<Manifest>>,
    next_id: u64,
    /// Set by a publish that failed at or after the `CURRENT` rename.
    in_doubt: Option<String>,
    /// Set when the owning Shard closes.
    closed: bool,
}

impl Latest {
    fn usable(&self) -> Result<(), ManifestError> {
        if self.closed {
            return Err(ManifestError::Closed);
        }
        match &self.in_doubt {
            Some(reason) => Err(ManifestError::InDoubt(reason.clone())),
            None => Ok(()),
        }
    }
}

pub struct ManifestStore {
    fs: Arc<dyn Fs>,
    root: PathBuf,
    segments: PathBuf,
    identity: ShardIdentity,
    /// The publisher: held across a whole publish or GC, so they are serialized. It keeps each
    /// delta applied to the latest manifest, ids and `CURRENT` swaps in one order, one
    /// `CURRENT.tmp` at a time, `in_doubt` and `closed` final (M2, M3), the Replication
    /// checkpoint read in publish order (RS4), and GC's roots unchanged until its last removal
    /// (M6). Readers never take it (`committed`). It is held across renames and syncs, so the
    /// writer, which applies entries, never runs GC: the seal worker does (thoth-ng-5eyq.74). The
    /// writer still takes it for a compaction reservation's publish (CC3, thoth-ng-5eyq.84).
    latest: Mutex<Latest>,
    /// `latest.current` for readers, replaced under `latest` once a publish committed: pins
    /// and reads never wait out a publish's syncs or a GC (thoth-ng-e5h).
    committed: Mutex<Option<Arc<Manifest>>>,
    pins: Arc<Mutex<Pins>>,
    /// `latest.closed`, read without waiting out a publish: the trainer polls it in k-means.
    closed: AtomicBool,
    /// A Shard with a Replication group's encoded live Replication checkpoint, which every
    /// publish carries once set: it is published with whatever publishes a manifest, and adds
    /// no sync of its own (RS4).
    checkpoint: OnceLock<CheckpointSource>,
}

/// What [`ManifestStore::publish_checkpoints`] reads at each publish: `None` keeps the latest
/// manifest's.
pub(crate) type CheckpointSource = Box<dyn Fn() -> Option<Vec<u8>> + Send + Sync>;

fn lock<T>(m: &Mutex<T>) -> MutexGuard<'_, T> {
    m.lock().unwrap_or_else(|p| p.into_inner())
}

fn is_not_found(e: &FsError) -> bool {
    matches!(e, FsError::Io(io) if io.kind() == std::io::ErrorKind::NotFound)
}

/// The committed manifest of Shard `identity` in the Shard directory `root`, read alone: its Shard
/// is not opened, here or elsewhere, and nothing is repaired, so a `CURRENT` that does not name one
/// that loads is an error. None without `CURRENT`, as for [`ManifestStore::open`].
pub fn read_committed(
    fs: Arc<dyn Fs>,
    root: &Path,
    identity: ShardIdentity,
) -> Result<Option<Manifest>, ManifestError> {
    let store = ManifestStore::over(fs, root, identity);
    let path = root.join(CURRENT);
    let named = match store.read_all(&path) {
        Err(e) if is_not_found(&e) => return Ok(None),
        named => ManifestStore::named(named?),
    };
    let loaded = named.ok_or_else(|| format!("{CURRENT} does not name a manifest"));
    match loaded.and_then(|id| store.load(id)) {
        Ok(m) => Ok(Some(m)),
        Err(reason) => Err(ManifestError::Corrupt { path, reason }),
    }
}

impl ManifestStore {
    /// The store of the Shard directory `root`, nothing read yet.
    fn over(fs: Arc<dyn Fs>, root: &Path, identity: ShardIdentity) -> Self {
        Self {
            fs,
            root: root.to_owned(),
            segments: root.join("docs").join("segments"),
            identity,
            latest: Mutex::new(Latest {
                current: None,
                previous: None,
                next_id: 1,
                in_doubt: None,
                closed: false,
            }),
            committed: Mutex::new(None),
            pins: Arc::default(),
            closed: AtomicBool::new(false),
            checkpoint: OnceLock::new(),
        }
    }

    /// The manifest id `CURRENT` names, holding `bytes`.
    fn named(bytes: Vec<u8>) -> Option<u64> {
        let s = String::from_utf8(bytes).ok()?;
        parse_manifest_name(s.strip_suffix('\n')?)
    }

    /// Loads the committed manifest, if any.
    ///
    /// Without `CURRENT` the Shard has none (a `MANIFEST-*` without it was never committed). If
    /// `CURRENT` is unreadable, or names a manifest that is missing, corrupt or of another
    /// Shard, the newest valid manifest below the named id (any id if none is named) whose Packs
    /// all exist is used, and `CURRENT` is repointed at it. No valid manifest is `Corrupt`.
    pub fn open(
        fs: Arc<dyn Fs>,
        root: &Path,
        identity: ShardIdentity,
    ) -> Result<Self, ManifestError> {
        let names = fs.list(root)?;
        if names.iter().any(|n| n == CURRENT_TMP) {
            fs.remove(&root.join(CURRENT_TMP))?;
            fs.sync_dir(root)?;
        }
        let ids: BTreeSet<u64> = names
            .iter()
            .filter_map(|n| parse_manifest_name(n))
            .collect();
        let store = Self::over(fs, root, identity);
        lock(&store.latest).next_id = ids.last().map_or(1, |id| id + 1);
        if names.iter().any(|n| n == CURRENT) {
            let current = store.load_current(&ids)?;
            let previous = ids
                .range(..current.manifest_id)
                .rev()
                .find_map(|&id| store.load(id).ok());
            let mut latest = lock(&store.latest);
            latest.current = Some(Arc::new(current));
            latest.previous = previous.map(Arc::new);
            *lock(&store.committed) = latest.current.clone();
        }
        Ok(store)
    }

    fn load_current(&self, ids: &BTreeSet<u64>) -> Result<Manifest, ManifestError> {
        let path = self.root.join(CURRENT);
        let named = self.read_all(&path).ok().and_then(Self::named);
        let first_err = match named.map(|id| self.load(id)) {
            Some(Ok(m)) => return Ok(m),
            Some(Err(e)) => e,
            None => format!("{CURRENT} does not name a manifest"),
        };
        let segments = self.fs.list(&self.segments)?;
        let below = named.unwrap_or(u64::MAX);
        for &id in ids.range(..below).rev() {
            let Ok(m) = self.load(id) else { continue };
            let present = |p: &PackInfo| {
                let named = |ext| segments.contains(&format!("doc-{:06}.{ext}", p.pack_id));
                named("pack") && named("dir")
            };
            if m.packs.iter().all(present) {
                tracing::warn!(
                    error = %first_err,
                    manifest_id = id,
                    "CURRENT is unusable; falling back to the newest valid manifest"
                );
                self.install_current(id)?;
                return Ok(m);
            }
        }
        Err(ManifestError::Corrupt {
            path,
            reason: format!("{first_err}, and no older valid manifest exists"),
        })
    }

    fn read_all(&self, path: &Path) -> Result<Vec<u8>, FsError> {
        let file = self.fs.open(path)?;
        let mut buf = vec![0u8; file.len() as usize];
        file.read_at(0, &mut buf)?;
        Ok(buf)
    }

    /// Reads, verifies and identity-checks `MANIFEST-{id}`.
    fn load(&self, id: u64) -> Result<Manifest, String> {
        let path = self.root.join(manifest_name(id));
        let buf = self
            .read_all(&path)
            .map_err(|e| format!("{}: {e}", path.display()))?;
        let m = Manifest::decode(&buf).map_err(|e| format!("{}: {e}", path.display()))?;
        let id_ok = m.manifest_id == id;
        let owner = (m.tenant_id, m.collection_id, m.shard_id);
        let me = (
            self.identity.tenant_id,
            self.identity.collection_id,
            self.identity.shard_id,
        );
        if !id_ok || owner != me {
            return Err(format!(
                "{}: names another manifest id or Shard",
                path.display()
            ));
        }
        Ok(m)
    }

    /// `MANIFEST-{id}`, which a retention pin names, read from its file: also after a restart,
    /// when no pin holds it in process.
    pub(crate) fn retained(&self, id: u64) -> Result<Manifest, ManifestError> {
        self.load(id).map_err(|reason| ManifestError::Corrupt {
            path: self.root.join(manifest_name(id)),
            reason: format!("retention-pinned manifest: {reason}"),
        })
    }

    /// Refuses every later publish and GC. Taken under the publisher lock, so it waits for one
    /// in progress.
    pub fn close(&self) {
        lock(&self.latest).closed = true;
        self.closed.store(true, Ordering::Release);
    }

    /// Whether the owning Shard closed: every publish and GC is refused.
    pub fn is_closed(&self) -> bool {
        self.closed.load(Ordering::Acquire)
    }

    /// The committed manifest; `None` before the first publish.
    pub fn current(&self) -> Option<Arc<Manifest>> {
        lock(&self.committed).clone()
    }

    /// Pins the committed manifest.
    pub fn pin(&self) -> Option<Pin> {
        // Held while the pin registers: GC, which sees `current` as a root, then sees the pin.
        let committed = lock(&self.committed);
        let manifest = committed.clone()?;
        let mut pins = lock(&self.pins);
        let entry = pins
            .by_id
            .entry(manifest.manifest_id)
            .or_insert_with(|| (0, Arc::clone(&manifest)));
        entry.0 += 1;
        Some(Pin {
            manifest,
            pins: Arc::clone(&self.pins),
        })
    }

    /// Marks Pack ids as being staged for publication: GC leaves their files alone.
    pub fn stage(&self, pack_ids: &[u64]) -> Staged {
        let mut pins = lock(&self.pins);
        for id in pack_ids {
            *pins.staged.entry(*id).or_default() += 1;
        }
        Staged {
            ids: pack_ids.to_vec(),
            files: Vec::new(),
            pins: Arc::clone(&self.pins),
        }
    }

    /// Marks derived files (paths relative to the Shard directory) as being staged for
    /// publication: GC leaves them alone until the guard drops.
    pub fn stage_files(&self, files: &[String]) -> Staged {
        let mut pins = lock(&self.pins);
        for f in files {
            *pins.staged_files.entry(f.clone()).or_default() += 1;
        }
        Staged {
            ids: Vec::new(),
            files: files.to_vec(),
            pins: Arc::clone(&self.pins),
        }
    }

    /// Applies `delta` to the latest manifest and commits the result durably.
    pub fn publish(&self, delta: ManifestDelta) -> Result<Arc<Manifest>, ManifestError> {
        self.publish_with(|base| delta.apply(base))
    }

    /// Commits `m` whole under the next manifest id, whatever is latest: a Move's import of
    /// another Replica's manifest (clustering design 8.1).
    pub(crate) fn install(&self, m: Manifest) -> Result<Arc<Manifest>, ManifestError> {
        self.publish_with(|_| Ok(m))
    }

    /// Every later publish of a manifest of a Shard with a Replication group carries the
    /// Replication checkpoint `source` gives then, or keeps the latest manifest's if it gives
    /// none. Set once.
    pub(crate) fn publish_checkpoints(&self, source: CheckpointSource) {
        let _ = self.checkpoint.set(source);
    }

    /// Commits `next` of the latest manifest durably, under the next manifest id.
    fn publish_with(
        &self,
        next: impl FnOnce(&Manifest) -> Result<Manifest, ManifestError>,
    ) -> Result<Arc<Manifest>, ManifestError> {
        let mut latest = lock(&self.latest);
        latest.usable()?;
        let base = latest
            .current
            .as_deref()
            .cloned()
            .unwrap_or_else(|| Manifest::empty(self.identity));
        let mut next = next(&base)?;
        if let Some(source) = self.checkpoint.get().filter(|_| next.replicated) {
            next.replication = source().or(next.replication);
        }
        next.manifest_id = latest.next_id;
        // The id is spent even if the publish fails, so a retry never meets a leftover file.
        latest.next_id += 1;
        let fs = &*self.fs;
        let path = self.root.join(manifest_name(next.manifest_id));
        let mut file = fs.create(&path)?;
        file.append(&next.encode())?;
        file.sync_data()?;
        drop(file);
        fs.crash_point("manifest.synced")?;
        fs.sync_dir(&self.root)?;
        fs.crash_point("manifest.dir_synced")?;
        if let Err(e) = self.install_current(next.manifest_id) {
            if let ManifestError::InDoubt(reason) = &e {
                latest.in_doubt = Some(reason.clone());
            }
            return Err(e);
        }
        let next = Arc::new(next);
        latest.previous = latest.current.replace(Arc::clone(&next));
        *lock(&self.committed) = Some(Arc::clone(&next));
        Ok(next)
    }

    fn install_current(&self, id: u64) -> Result<(), ManifestError> {
        let fs = &*self.fs;
        let tmp = self.root.join(CURRENT_TMP);
        // A failed earlier swap may have left one; it was never committed.
        match fs.remove(&tmp) {
            Err(e) if !is_not_found(&e) => return Err(e.into()),
            _ => {}
        }
        let mut file = fs.create(&tmp)?;
        file.append(format!("{}\n", manifest_name(id)).as_bytes())?;
        file.sync_data()?;
        drop(file);
        fs.crash_point("current.synced")?;
        // A rename that fails has no effect. Once it succeeded, a failure leaves the old or the
        // new manifest committed, and the store cannot tell which until it reopens.
        fs.rename(&tmp, &self.root.join(CURRENT))?;
        let after_rename = || -> Result<(), FsError> {
            fs.crash_point("current.renamed")?;
            fs.sync_dir(&self.root)?;
            fs.crash_point("current.dir_synced")
        };
        after_rename().map_err(|e| ManifestError::InDoubt(e.to_string()))
    }

    /// Deletes every Pack, block directory and manifest that no live root reaches. Live roots
    /// are the committed manifest and its predecessor, pinned and retention-pinned manifests
    /// and staged Pack ids; Pack ids at or above the active log's belong to the seal protocol and
    /// are never touched, nor are `.tmp` files. A crash part-way is safe: a rerun recomputes.
    pub fn gc(&self) -> Result<GcReport, ManifestError> {
        let latest = lock(&self.latest);
        // In doubt, the files of a manifest `CURRENT` may name are not known to be live.
        latest.usable()?;
        let Some(current) = latest.current.clone() else {
            return Ok(GcReport::default());
        };
        let mut roots: Vec<Arc<Manifest>> = vec![Arc::clone(&current)];
        roots.extend(latest.previous.clone());
        roots.extend(lock(&self.pins).by_id.values().map(|(_, m)| Arc::clone(m)));
        // Retention pins, the predecessor's too so it stays a whole fallback (M4), each read
        // from its file: one that cannot be read refuses the GC rather than lose its files.
        let retained: BTreeSet<u64> = [Some(&current), latest.previous.as_ref()]
            .into_iter()
            .flatten()
            .flat_map(|m| m.retention_pins.iter().map(|p| p.manifest_id))
            .collect();
        for id in retained {
            if roots.iter().all(|m| m.manifest_id != id) {
                roots.push(Arc::new(self.retained(id)?));
            }
        }
        let (mut live_packs, mut live_files) = (BTreeSet::new(), BTreeSet::new());
        // Staging is checked at each removal, not snapshotted here: a worker stages a file,
        // then writes and renames it into place while GC runs. A file GC lists was renamed
        // after its staging began, so a guard still held is seen; one dropped since then
        // belongs to a failed build, because publishing waits for GC (one publisher lock).
        let staged_pack = |id: u64| lock(&self.pins).staged.contains_key(&id);
        let staged_file = |rel: &str| lock(&self.pins).staged_files.contains_key(rel);
        let mut live_manifests = BTreeSet::new();
        for m in &roots {
            live_manifests.insert(m.manifest_id);
            live_packs.extend(m.packs.iter().map(|p| p.pack_id));
            live_files.extend(m.derived_files());
        }

        let fs = &*self.fs;
        let mut report = GcReport::default();
        let mut dead: BTreeMap<u64, Vec<String>> = BTreeMap::new();
        for name in fs.list(&self.segments)? {
            if let Some((id, _, false)) = parse_name(&name) {
                if id < current.active_pack_id && !live_packs.contains(&id) && !staged_pack(id) {
                    dead.entry(id).or_default().push(name);
                }
            }
        }
        // Every Pack goes, durably, before any of their .dirs: open refuses a Pack without one,
        // and ignores an orphan .dir, which the next GC removes. A power cut may keep any subset
        // of unsynced removals, so the directory sync between the two is what orders them.
        let files: Vec<String> = dead.into_values().flatten().collect();
        for pack in [true, false] {
            let mut removed = false;
            for name in files.iter().filter(|n| n.ends_with(".pack") == pack) {
                fs.remove(&self.segments.join(name))?;
                removed = true;
                report.packs_removed += pack as usize;
                fs.crash_point(if pack {
                    "gc.pack_removed"
                } else {
                    "gc.dir_removed"
                })?;
            }
            if removed || !pack {
                fs.sync_dir(&self.segments)?;
                fs.crash_point("gc.segments_synced")?;
            }
        }
        for dir in DERIVED_DIRS {
            let names = match fs.list(&self.root.join(dir)) {
                Err(e) if is_not_found(&e) => continue,
                other => other?,
            };
            let mut removed = false;
            for name in names.iter().filter(|n| !n.ends_with(".tmp")) {
                let rel = format!("{dir}/{name}");
                if !live_files.contains(&rel) && !staged_file(&rel) {
                    fs.remove(&self.root.join(&rel))?;
                    report.derived_removed += 1;
                    removed = true;
                    fs.crash_point("gc.derived_removed")?;
                }
            }
            if removed {
                fs.sync_dir(&self.root.join(dir))?;
                fs.crash_point("gc.derived_synced")?;
            }
        }
        for name in fs.list(&self.root)? {
            if let Some(id) = parse_manifest_name(&name) {
                if !live_manifests.contains(&id) {
                    match fs.remove(&self.root.join(&name)) {
                        Err(e) if !is_not_found(&e) => return Err(e.into()),
                        _ => {}
                    }
                    report.manifests_removed += 1;
                    fs.crash_point("gc.manifest_removed")?;
                }
            }
        }
        fs.sync_dir(&self.root)?;
        fs.crash_point("gc.root_synced")?;
        drop(latest);
        Ok(report)
    }
}

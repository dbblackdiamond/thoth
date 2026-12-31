//! Engine configuration. Every tuning threshold the engine uses lives here, loaded from YAML;
//! engine logic takes them from an [`EngineConfig`], never from literals.
use serde::{Deserialize, Serialize};
use std::time::Duration;
use thoth_format::limits;

pub mod byte_size;

const KIB: u64 = 1024;
const MIB: u64 = 1024 * KIB;
const GIB: u64 = 1024 * MIB;

/// Most bytes reading one block holds: its stored and raw bytes, each at most
/// `BLOCK_TARGET_MAX_BYTES`, because a larger block holds one raw frame that readers stream
/// (F11). The floor of every pool that reads blocks.
pub const BLOCK_READ_BYTES: u64 = 2 * limits::BLOCK_TARGET_MAX_BYTES as u64;

/// Most bytes one oversized record's read holds: its block, one raw frame (F11), header
/// included. A derived build reserves them from the index-build pool beside its worker share
/// while it holds the record, so the pool must hold a share plus this (thoth-ng-ds2.70).
pub const HELD_RECORD_BYTES: u64 = (limits::FRAME_HEADER_BYTES + limits::MAX_FRAME_BYTES) as u64;

#[derive(Debug, thiserror::Error)]
pub enum ConfigError {
    #[error("config does not parse: {0}")]
    Parse(String),
    #[error("invalid config value for {field}: {reason}")]
    Invalid { field: &'static str, reason: String },
}

#[derive(Debug, Clone, PartialEq, Default, Serialize, Deserialize)]
#[serde(deny_unknown_fields, default)]
pub struct EngineConfig {
    pub log: LogConfig,
    pub pack: PackConfig,
    pub pk_directory: PkDirectoryConfig,
    pub manifest: ManifestConfig,
    pub compaction: CompactionConfig,
    pub segments: SegmentConfig,
    pub cpu: CpuConfig,
    pub projection: ProjectionConfig,
    pub visibility: VisibilityConfig,
    pub vector: VectorConfig,
    pub search: SearchConfig,
    pub text_index: TextIndexConfig,
    pub memory: MemoryConfig,
}

/// Canonical log: group commit, sealing, retry dedupe.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields, default)]
pub struct LogConfig {
    /// Seal the active log into a Pack at this size...
    #[serde(deserialize_with = "byte_size::deserialize")]
    pub seal_size_bytes: u64,
    /// ...or at this age, whichever comes first.
    #[serde(with = "humantime_serde")]
    pub seal_age: Duration,
    /// Batches waiting for the next group fsync before ingest is backpressured.
    pub group_commit_max_backlog_batches: u32,
    /// How long an Op id is remembered for retry dedupe.
    #[serde(with = "humantime_serde")]
    pub op_id_retention: Duration,
    /// How often expired Op ids are swept from the Operation directory.
    #[serde(with = "humantime_serde")]
    pub op_id_sweep_interval: Duration,
    /// Expired Op ids deleted per sweep batch; a larger backlog continues on later writer ticks.
    pub op_id_sweep_batch_entries: u32,
    /// Replayed Batches recorded per Operation-directory write while catching up on open.
    pub op_directory_catch_up_batches: u32,
    /// How often an idle writer wakes to check the seal age and the sweep interval.
    #[serde(with = "humantime_serde")]
    pub maintenance_interval: Duration,
    /// Flush and compaction threads of the fjall Database holding every Shard's Operation and PK
    /// directories. From 2, fjall keeps its first thread for flushes, so a flush never queues
    /// behind fjall's own table merges (thoth-ng-lwy); that thread re-queues merge requests while
    /// another merges, a busy loop of up to one core during merges.
    pub op_directory_worker_threads: u32,
}

impl Default for LogConfig {
    fn default() -> Self {
        Self {
            seal_size_bytes: 256 * MIB,
            seal_age: Duration::from_secs(5),
            group_commit_max_backlog_batches: 1024,
            op_id_retention: Duration::from_secs(24 * 3600),
            op_id_sweep_interval: Duration::from_secs(60),
            op_id_sweep_batch_entries: 4096,
            op_directory_catch_up_batches: 1024,
            maintenance_interval: Duration::from_millis(100),
            op_directory_worker_threads: 2,
        }
    }
}

/// Pack blocks. Bounds are uncompressed bytes.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields, default)]
pub struct PackConfig {
    #[serde(deserialize_with = "byte_size::deserialize")]
    pub block_target_min_bytes: u64,
    #[serde(deserialize_with = "byte_size::deserialize")]
    pub block_target_max_bytes: u64,
    /// Codec for the blocks compaction writes; a block is stored raw whenever the codec does not
    /// shrink it. A seal compresses nothing: it keeps the log's frames in place (ADR-0008).
    pub block_codec: BlockCodec,
    /// zstd level, used when `block_codec` is zstd.
    pub zstd_level: i32,
    /// Pack read handles point reads keep open, over every Shard of the Engine: the read path's
    /// file-descriptor budget. Cached blocks and `.dir`s need no handle. The read path holds up
    /// to twice this many descriptors (index files have their own LRU of this size), so thoth
    /// needs soft and hard open-file limits of at least 20,000 at the default (thoth-ng-7f43).
    pub max_open_packs: u32,
}

/// Pack block compression. The value written to the Pack header is [`BlockCodec::id`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum BlockCodec {
    None,
    Lz4,
    Zstd,
}

impl BlockCodec {
    /// Codec id in the Pack header (INVARIANTS F11). Never renumber.
    pub const fn id(self) -> u8 {
        match self {
            BlockCodec::None => 0,
            BlockCodec::Lz4 => 1,
            BlockCodec::Zstd => 2,
        }
    }

    pub const fn from_id(id: u8) -> Option<Self> {
        match id {
            0 => Some(BlockCodec::None),
            1 => Some(BlockCodec::Lz4),
            2 => Some(BlockCodec::Zstd),
            _ => None,
        }
    }
}

impl Default for PackConfig {
    fn default() -> Self {
        Self {
            block_target_min_bytes: limits::BLOCK_TARGET_MIN_BYTES as u64,
            block_target_max_bytes: limits::BLOCK_TARGET_MAX_BYTES as u64,
            block_codec: BlockCodec::Lz4,
            zstd_level: 3,
            max_open_packs: 8192,
        }
    }
}

/// PK directory (ADR-0004): the memtable is the committed tail.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields, default)]
pub struct PkDirectoryConfig {
    /// Frozen memtables allowed to queue for flush before writes stall.
    pub memtable_queue_depth: u32,
    /// How often a stalled writer checks whether a flush made room.
    #[serde(with = "humantime_serde")]
    pub stall_poll_interval: Duration,
}

impl Default for PkDirectoryConfig {
    fn default() -> Self {
        Self {
            memtable_queue_depth: 2,
            stall_poll_interval: Duration::from_millis(1),
        }
    }
}

/// Manifest publication and garbage collection.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields, default)]
pub struct ManifestConfig {
    /// How often unreferenced Packs and manifests are deleted, besides on open.
    #[serde(with = "humantime_serde")]
    pub gc_interval: Duration,
}

impl Default for ManifestConfig {
    fn default() -> Self {
        Self {
            gc_interval: Duration::from_secs(30),
        }
    }
}

/// Canonical compaction triggers (ADR-0005).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields, default)]
pub struct CompactionConfig {
    /// Compact a Pack once this fraction of its Revisions is dead, and a Projection chunk once
    /// this fraction of its rows is (CC9).
    pub dead_fraction_trigger: f64,
    /// ...or once this many small, seq-adjacent Packs exist.
    pub small_pack_count_trigger: u32,
    /// A Pack at or below this size counts as small.
    #[serde(deserialize_with = "byte_size::deserialize")]
    pub small_pack_max_bytes: u64,
    /// How often the background worker checks the triggers; zero disables it, leaving
    /// `Shard::compact` to the caller.
    #[serde(with = "humantime_serde")]
    pub interval: Duration,
    /// Puts a dead-fraction estimate checks against the PK directory, read from blocks spread
    /// across the Pack.
    pub dead_sample_puts: u32,
    /// Runs a trigger skips Packs whose compaction failed or backed off, so other candidates
    /// get their turn.
    pub failed_input_skip_runs: u32,
    /// Merge runs of small seq-adjacent Projection chunks of one Segment (ds2.37); chunks past
    /// the dead-fraction trigger are rewritten either way.
    pub merge_projection_chunks: bool,
}

impl Default for CompactionConfig {
    fn default() -> Self {
        Self {
            dead_fraction_trigger: 0.5,
            small_pack_count_trigger: 8,
            small_pack_max_bytes: 64 * MIB,
            interval: Duration::from_secs(10),
            dead_sample_puts: 256,
            failed_input_skip_runs: 8,
            merge_projection_chunks: true,
        }
    }
}

/// Index Segments and their Rowsets.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields, default)]
pub struct SegmentConfig {
    /// Size-tiered merge: this many Segments of a tier merge into one.
    pub merge_fan_in: u32,
    /// Puts per Rowset: no merge exceeds it, and a Pack over it builds several Segments, split
    /// at Batch ends (a single Batch larger than it gets a Segment of its own).
    pub max_rowset_doc_keys: u64,
    /// Over this many Segments per Shard, the smallest run of any tiers merges when no run of
    /// one tier can (the output keeps its highest tier), so query fan-out comes back under it.
    /// When no two adjacent Segments fit `max_rowset_doc_keys`, a warning is logged and the
    /// Shard stays over it.
    pub max_segments_per_shard: u32,
    /// While builds or merges are pending, every this-many-th step rebuilds a stale Index
    /// definition instead, so a Codebook change is not starved by sustained ingest. A step
    /// building several Packs counts each. Stale vector lists go first at once unless the last
    /// rebuild failed: ANN searches scan a Segment without current lists exactly.
    pub refresh_every_steps: u32,
    /// Once a Shard has had nothing to build and nothing unsealed this long, its trailing
    /// tier-0 Segments merge into one, however few: a Shard otherwise keeps up to
    /// `merge_fan_in` - 1 per tier for good, and every Segment costs each search. Zero is off.
    #[serde(with = "humantime_serde")]
    pub quiet_merge_after: Duration,
}

impl Default for SegmentConfig {
    fn default() -> Self {
        Self {
            merge_fan_in: 8,
            max_rowset_doc_keys: limits::MAX_ROWSET_DOC_KEYS,
            max_segments_per_shard: 64,
            refresh_every_steps: 4,
            quiet_merge_after: Duration::from_secs(30),
        }
    }
}

/// The Engine's CPU split between building indexes and serving searches.
#[derive(Debug, Clone, PartialEq, Default, Serialize, Deserialize)]
#[serde(deny_unknown_fields, default)]
pub struct CpuConfig {
    /// Cores the two caps below default from. Zero is the machine's
    /// (`std::thread::available_parallelism`).
    pub cores: u32,
    /// Threads every Shard's derived worker together builds Segments on: each lagging Pack
    /// built at once, and each definition built on its own thread beside it. Zero is 50% of
    /// `cores`, at least one. A Shard's worker always builds on its own thread.
    pub max_indexing_cores: u32,
    /// Searches the Engine runs at once; more wait their turn. Zero is 50% of `cores`, rounded
    /// down, at least two: 2 on 4 cores, 6 on 12. With the indexing half it is overcommitted on
    /// purpose, beside the Shards' own threads, not a bound. It was 30%, at least one, until
    /// thoth-ng-bpwv: one turn held a 4-core Node to about 2.1-2.6 cores, and more turns answered
    /// 3.9x (4 cores) and 1.6x (12) the searches during ingest, with ingest within noise.
    pub max_searching_cores: u32,
    /// Rerank readers the Engine starts: threads every search shares its vector candidates'
    /// reads, its probed lists' scoring and its text clause's shares with, and a hybrid search
    /// one of its two clauses. They take no turn and sleep when idle, so more cost only
    /// oversubscription beside ingest. Zero is 70% of `cores`, at least one: 8 on 12 threads,
    /// where 8 readers instead of 3 cut vector p50 17-27% at 10M and 28% at 20M under ingest
    /// at the same CPU per search and no measurable ingest cost (thoth-ng-1n3k, thoth-ng-o1qu).
    pub rerank_readers: u32,
    /// Nice value, 0 to 19, of the threads that build in the background: each Shard's derived
    /// worker (and every merge, refresh, build, analysis and placing thread it starts, which
    /// inherit it), compaction thread and the Codebook trainer. On a saturated host searches,
    /// the rerank readers and the log threads, at the process's own priority, then preempt them
    /// (thoth-ng-o1qu.3); with idle cores it changes nothing. Linux only, where a thread's nice
    /// is its own. 0, the default, leaves them at the process's priority: on plexsrv nice 10
    /// cost 35% of ingest and 2.6x the indexing lag for no search-latency gain at equal index
    /// size (thoth-ng-o1qu.3).
    pub background_nice: u32,
}

impl CpuConfig {
    pub fn cores(&self) -> u32 {
        match self.cores {
            0 => std::thread::available_parallelism().map_or(1, |n| n.get() as u32),
            n => n,
        }
    }

    pub fn indexing_cores(&self) -> u32 {
        self.or_share(self.max_indexing_cores, 5, 1)
    }

    pub fn searching_cores(&self) -> u32 {
        self.or_share(self.max_searching_cores, 5, 2)
    }

    pub fn rerank_readers(&self) -> u32 {
        self.or_share(self.rerank_readers, 7, 1)
    }

    /// `cap`, or `tenths` of the cores, rounded down and at least `floor`, when it is zero
    /// (indexing 50% from thoth-ng-i2l's 3M A/B; searching 50%, at least 2, thoth-ng-bpwv).
    fn or_share(&self, cap: u32, tenths: u32, floor: u32) -> u32 {
        match cap {
            0 => (self.cores() * tenths / 10).max(floor),
            n => n,
        }
    }
}

/// The derived worker: Projections, Rowsets and Segments built from sealed Packs.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields, default)]
pub struct ProjectionConfig {
    /// A Projection chunk is written once its columns hold this many bytes. Encoding copies
    /// them, so twice this must fit one index-build worker's budget.
    #[serde(deserialize_with = "byte_size::deserialize")]
    pub chunk_bytes: u64,
    /// How often an idle worker looks for new sealed Packs and due merges.
    #[serde(with = "humantime_serde")]
    pub poll_interval: Duration,
    /// How long a worker waits when the index-build pool has no room, or after a failure.
    #[serde(with = "humantime_serde")]
    pub backoff_interval: Duration,
    /// Granule of the field Projection files written from now on: each stores a CRC32C of
    /// every this many bytes of its columns, and a positioned row read fetches and checks
    /// whole granules. Readers use each file's own granule, so changing it never affects
    /// files already written.
    #[serde(deserialize_with = "byte_size::deserialize")]
    pub read_granule_bytes: u32,
}

impl Default for ProjectionConfig {
    fn default() -> Self {
        Self {
            chunk_bytes: 16 * MIB,
            poll_interval: Duration::from_millis(100),
            backoff_interval: Duration::from_secs(1),
            read_granule_bytes: 4096,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields, default)]
pub struct VisibilityConfig {
    /// Consolidate Tombstone runs into the base once this many accumulate.
    pub consolidate_at_runs: u32,
    /// Committed records one visibility step consumes at most: bounds its working set.
    pub step_records: u32,
    /// DocKeys per `DeleteDocKeys` chunk a Delete job appends.
    pub delete_chunk_keys: u32,
    /// Put_seqs per block of a Tombstone run.
    pub run_block_keys: u32,
    /// How often the Shard's background visibility worker polls when idle, and waits after a
    /// failure; zero disables it, leaving `VisibilityWorker` to the caller. Without a worker,
    /// Snapshot search never excludes a delete or an upsert's predecessor, Delete jobs never
    /// resolve and compaction never drops anything.
    #[serde(with = "humantime_serde")]
    pub interval: Duration,
    /// How long a Delete job whose filter the indexes answer waits for the Segments to cover
    /// more of its Seqs before resolving the rest from the payloads: a lagging Deriver costs
    /// the job a wait, not a read of every unindexed Put. Zero reads them at once.
    #[serde(with = "humantime_serde")]
    pub index_wait: Duration,
    /// After an apply step that caught up with the log, the Shard's background worker lets
    /// this much more gather before the next, so a step's flushes serve more records (on
    /// macOS each is a full flush that holds up the log's commits). A delete or an upsert's
    /// predecessor leaves Snapshot search up to this much later, and a Put shows up to this
    /// much later. A quiet log with a Delete job pending does not wait: the job resolves next.
    /// Zero steps at once.
    #[serde(with = "humantime_serde")]
    pub apply_interval: Duration,
}

impl Default for VisibilityConfig {
    fn default() -> Self {
        Self {
            consolidate_at_runs: 8,
            step_records: 10_000,
            delete_chunk_keys: 10_000,
            run_block_keys: 1024,
            interval: Duration::from_millis(20),
            index_wait: Duration::from_secs(30),
            apply_interval: Duration::from_millis(250),
        }
    }
}

impl VisibilityConfig {
    /// What one visibility step or Delete job chunk holds at most: each record's Primary key
    /// and DocKeys in the step's overlay, and a chunk's keys with their Primary keys (ds2.39).
    pub fn working_bytes(&self) -> u64 {
        u64::from(self.step_records) * (limits::MAX_PK_BYTES as u64 + 64)
            + u64::from(self.delete_chunk_keys) * (limits::MAX_PK_BYTES as u64 + 64)
    }
}

/// IVF/PQ vector index (ADR 0012).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields, default)]
pub struct VectorConfig {
    /// The fewest coarse centroids a Codebook is trained with: the list count below
    /// (2 x `ivf_list_count`)² Rowset entries (256Ki at 256), counted over the Collection's
    /// Shards in the Engine. From there it doubles each time the Collection quadruples (the
    /// largest power of two at most the square root of the entries), up to `max_ivf_lists`
    /// (ADR-0011's C, [`crate::vector::scheduled_lists`]).
    pub ivf_list_count: u32,
    /// The most lists a Codebook is trained with, whatever the Collection's size: 2,048 lists at
    /// 10M recalled as 4,096 per code scanned, with the lower p99 (ADR-0011).
    pub max_ivf_lists: u32,
    /// Lists probed per query at top_k (the vector clause's window) up to 10, doubling per
    /// decade of top_k above: 2x at 100, 4x at 1,000, capped at the Codebook's lists
    /// (thoth-ng-iji2). 128 of 2,048 with rerank 32 recalled 0.983 at p99 17 ms on the real set
    /// at 10M, against 0.959 at 64 and 16 (thoth-ng-1yy).
    pub nprobe: u32,
    /// The widest probe any search starts with: the scaled `nprobe` and a request's own width
    /// alike (a request asking for more is refused by the Server); the Codebook's lists cap it
    /// too, and a filter may widen past it. 512, 4x `nprobe`, is the top_k-1,000 width: at 10M
    /// on plexsrv 512 took 14 ms for a top_k-10 search and 162 ms p99 under 12 at once, 1,024
    /// 25 ms and 281 ms (thoth-ng-iji2). At least `nprobe`, at most the format's list limit.
    pub max_nprobe: u32,
    /// Candidates reranked against raw vectors, as a multiple of top-k. PQ distances are
    /// coarser than SQ8's: at nprobe 128 the real set at 10M recalled 0.970 at 16 and 0.983
    /// at 32 (thoth-ng-1yy; 12 plateaus near 0.972, ADR-0011).
    pub rerank_factor: u32,
    /// A rerank (or MaxSim rescore) caches the frames it reads in the block cache only when
    /// its candidates' rows, estimated as their count times a row's bytes, are at most this
    /// fraction of `memory.block_cache_bytes`; a larger one reads them as an exact scan does,
    /// cached nowhere, still served by what is cached. At 1/16 of the default 192 MiB a rerank
    /// of 1024-dim rows caches up to 6,144 candidates (top_k 192 at rerank 32), where a top_k
    /// of 1,000 read 32,000 frames, ~80 MB, into the cache per search and flushed what text
    /// searches, gets and small reranks rely on (thoth-ng-8x1c). 0 caches none; above 1, more
    /// than the cache holds (every rerank cached, as before, at a large enough value).
    pub rerank_cache_fraction: f64,
    /// Vectors sampled from the Packs to train a Codebook; at least `ivf_list_count`. Each
    /// takes `dims + 8` bytes of the training's worker share (an 8-bit code per value). 8 to
    /// 16 per list recalled as well as 32 at matched codes scanned (thoth-ng-7oh); the
    /// default is 16 per list at the default cap.
    pub training_sample_vectors: u32,
    /// Lloyd iterations of k-means when training a Codebook (fewer once assignments settle).
    pub kmeans_iterations: u32,
    /// A filtered vector search compares the raw vectors of every match exactly when the
    /// filter matches at most this many DocKeys, instead of probing lists: one Put's frame
    /// read per match, on the rerank readers, cached nowhere. The count is per Shard.
    pub exact_filter_max_docs: u32,
    /// How often the Engine's trainer checks each Collection's vector definitions on its
    /// Shards: it converges their Codebook versions, then trains and installs one shared
    /// version when none is installed yet, one was lost, the list-count schedule wants more
    /// lists, or new vectors drifted (ADR 0015). Zero disables it, leaving training to the
    /// caller (`VectorIndex::maintain`, or `train` and `install`).
    #[serde(with = "humantime_serde")]
    pub trainer_interval: Duration,
    /// Retrain once new vectors' mean squared error, to their list's centroid or to their
    /// decoded code, exceeds the installed Codebook's held-out baseline by this ratio.
    pub drift_retrain_ratio: f64,
    /// New vectors a drift ratio rests on: none is reported below it, and the estimate halves
    /// its sums once it holds twice as many, so it follows the latest of them.
    pub drift_min_vectors: u32,
}

impl Default for VectorConfig {
    fn default() -> Self {
        Self {
            ivf_list_count: 256,
            max_ivf_lists: 2048,
            nprobe: 128,
            max_nprobe: 512,
            rerank_factor: 32,
            rerank_cache_fraction: 0.0625,
            // 32 MiB of 1024-dim samples: training fits one index-build worker's share.
            training_sample_vectors: 32768,
            kmeans_iterations: 10,
            exact_filter_max_docs: 4096,
            trainer_interval: Duration::from_secs(1),
            drift_retrain_ratio: 1.3,
            drift_min_vectors: 32768,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields, default)]
pub struct SearchConfig {
    /// Reciprocal rank fusion constant for hybrid queries.
    pub rrf_k: u32,
    /// Normal search freshness target for active index tails. A Shard whose indexing lag
    /// passes it has its appends rate limited to its derive rate (ADR-0007)...
    #[serde(with = "humantime_serde")]
    pub freshness_target: Duration,
    /// ...until the lag falls below this.
    #[serde(with = "humantime_serde")]
    pub freshness_resume: Duration,
}

impl Default for SearchConfig {
    fn default() -> Self {
        Self {
            rrf_k: 60,
            // Owner, 2026-11-10: 120 s let ingest burst past it and lag reach ~500 s (q6s).
            freshness_target: Duration::from_secs(30),
            freshness_resume: Duration::from_secs(10),
        }
    }
}

/// BM25 text indexes and filter indexes (ADR-0003): their file layout and query-time scoring.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields, default)]
pub struct TextIndexConfig {
    /// BM25 term-frequency saturation.
    pub bm25_k1: f64,
    /// BM25 length normalization, in [0, 1].
    pub bm25_b: f64,
    /// Postings per block: the unit of block-max WAND skipping and of a postings read.
    pub postings_block_docs: u32,
    /// A lexicon page closes once its encoded keys and entries reach this size; pages are what the
    /// lexicon cache holds.
    #[serde(deserialize_with = "byte_size::deserialize")]
    pub lexicon_page_bytes: u32,
    /// Entries per numeric docvalue block: the unit of a range read.
    pub numeric_block_entries: u32,
    /// Largest `top_k` a query may ask for.
    pub max_top_k: u32,
    /// Deepest filter tree a query may send: bounds evaluation's recursion.
    pub max_filter_depth: u32,
    /// Most leaves (`Eq`, `In`, `Range`) in one query's filter.
    pub max_filter_leaves: u32,
    /// A hybrid query's vector clause widens to at most this many times `top_k` candidates
    /// when exclusions or the filter leave fewer than `top_k`.
    pub vector_candidate_expansion: u32,
}

impl Default for TextIndexConfig {
    fn default() -> Self {
        Self {
            bm25_k1: 1.2,
            bm25_b: 0.75,
            postings_block_docs: 128,
            lexicon_page_bytes: 16 * KIB as u32,
            numeric_block_entries: 1024,
            max_top_k: 10_000,
            max_filter_depth: 64,
            max_filter_leaves: 1024,
            vector_candidate_expansion: 4,
        }
    }
}

/// Hard RAM budgets per pool; their sum must fit the engine budget.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields, default)]
pub struct MemoryConfig {
    #[serde(deserialize_with = "byte_size::deserialize")]
    pub engine_budget_bytes: u64,
    /// Ingest and batch compression buffers, including the group-commit backlog.
    #[serde(deserialize_with = "byte_size::deserialize")]
    pub ingest_bytes: u64,
    /// One PK directory memtable's heap; frozen ones in the flush queue count again each, and
    /// so do those fjall keeps after their flush until its next rotation: one more.
    #[serde(deserialize_with = "byte_size::deserialize")]
    pub memtable_bytes: u64,
    /// Operation directories: half for fjall's block cache, half for their active memtables'
    /// heap, all Shards' together. The pool is twice this: one frozen Operation memtable and
    /// one fjall keeps after its flush count that half again each (the valve does not count
    /// them, so `memtable_queue_depth` does not size them).
    #[serde(deserialize_with = "byte_size::deserialize")]
    pub op_cache_bytes: u64,
    /// Canonical block cache, one per Engine.
    #[serde(deserialize_with = "byte_size::deserialize")]
    pub block_cache_bytes: u64,
    /// Pack block directory cache, one per Engine.
    #[serde(deserialize_with = "byte_size::deserialize")]
    pub block_dir_cache_bytes: u64,
    /// Each Pack's decoded frame tables (F12), one entry per Pack, one cache per Engine,
    /// admitted only into free room (nothing is evicted for them): a hit saves rerank the table
    /// read, leaving one read per candidate. About 12 B per Put (P6).
    #[serde(deserialize_with = "byte_size::deserialize")]
    pub frame_table_cache_bytes: u64,
    /// Verified Projection indexes for positioned row reads, one cache per Engine.
    #[serde(deserialize_with = "byte_size::deserialize")]
    pub projection_cache_bytes: u64,
    /// BM25 lexicon and filter dictionary blocks.
    #[serde(deserialize_with = "byte_size::deserialize")]
    pub lexicon_cache_bytes: u64,
    /// Numeric filters' matches per Segment and predicate, kept only for evaluations that read
    /// many blocks (B7), one cache per Engine.
    #[serde(deserialize_with = "byte_size::deserialize")]
    pub filter_cache_bytes: u64,
    /// ANN routing, codebooks and candidate buffers.
    #[serde(deserialize_with = "byte_size::deserialize")]
    pub ann_cache_bytes: u64,
    /// Resident IVF lists (PQ codes and ordinals of whole Segments' lists files), one cache per
    /// Engine, admitted only into free room (nothing is evicted for them): a probe of a resident
    /// Segment reads no list from disk. About 84 B per entry with 1024-dim vectors (a 4-byte
    /// ordinal and 160 4-bit PQ codes, thoth-ng-o1qu.4; 68 B with the 8-bit codes before), dead
    /// revisions included, so about 7.9 GiB per 100M documents holds every list (ADR-0011).
    #[serde(deserialize_with = "byte_size::deserialize")]
    pub ann_resident_bytes: u64,
    /// Working memory of one index builder or backfill worker.
    #[serde(deserialize_with = "byte_size::deserialize")]
    pub index_build_worker_bytes: u64,
    pub index_build_workers: u32,
    /// The bound on one visibility step's working set: its records and a Delete job chunk's
    /// keys ([`VisibilityConfig::working_bytes`]), checked at start. Nothing reserves from it at
    /// run time: each Shard's visibility worker runs one step at a time, so N Shards may hold up
    /// to N times this while the budget counts it once (INVARIANTS.md VG3).
    #[serde(deserialize_with = "byte_size::deserialize")]
    pub delete_worker_bytes: u64,
    /// Global reservation for query candidates and filter operations.
    #[serde(deserialize_with = "byte_size::deserialize")]
    pub query_bytes: u64,
    /// Canonical, visibility and index compaction buffers.
    #[serde(deserialize_with = "byte_size::deserialize")]
    pub compaction_bytes: u64,
}

impl Default for MemoryConfig {
    fn default() -> Self {
        Self {
            engine_budget_bytes: GIB + 512 * MIB, // 1.5 GiB (owner, 2026-11-09); the pools sum to 1408 MiB
            ingest_bytes: 80 * MIB,
            memtable_bytes: 32 * MIB,
            op_cache_bytes: 8 * MIB,
            block_cache_bytes: 192 * MIB,
            block_dir_cache_bytes: 80 * MIB, // ~1.5 B per Put: ~55M Puts' Packs (c2h)
            frame_table_cache_bytes: 16 * MIB,
            projection_cache_bytes: 16 * MIB,
            lexicon_cache_bytes: 64 * MIB,
            filter_cache_bytes: 16 * MIB,
            ann_cache_bytes: 96 * MIB,
            ann_resident_bytes: 288 * MIB, // ~3.6M entries' lists at 84 B each (thoth-ng-d9ev, o1qu.4)
            index_build_worker_bytes: 80 * MIB,
            index_build_workers: 3, // owner, 2026-11-09 (j6d): a rebuild or trainer can hold one without halving the builds
            delete_worker_bytes: 32 * MIB,
            query_bytes: 64 * MIB,
            compaction_bytes: 80 * MIB,
        }
    }
}

/// The engine's hard-budgeted memory pools.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum Pool {
    Ingest,
    Memtable,
    OpCache,
    BlockCache,
    BlockDirCache,
    FrameTableCache,
    ProjectionCache,
    LexiconCache,
    FilterCache,
    AnnCache,
    AnnResident,
    IndexBuild,
    DeleteWorker,
    Query,
    Compaction,
}

impl Pool {
    pub const ALL: [Pool; 15] = [
        Pool::Ingest,
        Pool::Memtable,
        Pool::OpCache,
        Pool::BlockCache,
        Pool::BlockDirCache,
        Pool::FrameTableCache,
        Pool::ProjectionCache,
        Pool::LexiconCache,
        Pool::FilterCache,
        Pool::AnnCache,
        Pool::AnnResident,
        Pool::IndexBuild,
        Pool::DeleteWorker,
        Pool::Query,
        Pool::Compaction,
    ];

    /// Label value used in metrics.
    pub const fn name(self) -> &'static str {
        match self {
            Pool::Ingest => "ingest",
            Pool::Memtable => "memtable",
            Pool::OpCache => "op_cache",
            Pool::BlockCache => "block_cache",
            Pool::BlockDirCache => "block_dir_cache",
            Pool::FrameTableCache => "frame_table_cache",
            Pool::ProjectionCache => "projection_cache",
            Pool::LexiconCache => "lexicon_cache",
            Pool::FilterCache => "filter_cache",
            Pool::AnnCache => "ann_cache",
            Pool::AnnResident => "ann_resident",
            Pool::IndexBuild => "index_build",
            Pool::DeleteWorker => "delete_worker",
            Pool::Query => "query",
            Pool::Compaction => "compaction",
        }
    }

    /// The pool's whole budget: frozen and flushed-but-kept memtables and every index worker
    /// included.
    pub fn budget_bytes(self, config: &EngineConfig) -> u64 {
        let m = &config.memory;
        match self {
            Pool::Ingest => m.ingest_bytes,
            Pool::Memtable => m
                .memtable_bytes
                .saturating_mul(2 + config.pk_directory.memtable_queue_depth as u64),
            Pool::OpCache => m.op_cache_bytes.saturating_mul(2),
            Pool::BlockCache => m.block_cache_bytes,
            Pool::BlockDirCache => m.block_dir_cache_bytes,
            Pool::FrameTableCache => m.frame_table_cache_bytes,
            Pool::ProjectionCache => m.projection_cache_bytes,
            Pool::LexiconCache => m.lexicon_cache_bytes,
            Pool::FilterCache => m.filter_cache_bytes,
            Pool::AnnCache => m.ann_cache_bytes,
            Pool::AnnResident => m.ann_resident_bytes,
            Pool::IndexBuild => m
                .index_build_worker_bytes
                .saturating_mul(m.index_build_workers as u64),
            Pool::DeleteWorker => m.delete_worker_bytes,
            Pool::Query => m.query_bytes,
            Pool::Compaction => m.compaction_bytes,
        }
    }
}

fn require(
    ok: bool,
    field: &'static str,
    reason: impl FnOnce() -> String,
) -> Result<(), ConfigError> {
    if ok {
        Ok(())
    } else {
        Err(ConfigError::Invalid {
            field,
            reason: reason(),
        })
    }
}

fn positive(value: u64, field: &'static str) -> Result<(), ConfigError> {
    require(value > 0, field, || "must be greater than zero".into())
}

impl EngineConfig {
    /// Parses YAML (missing fields take defaults, unknown fields are errors) and validates.
    pub fn from_yaml(yaml: &str) -> Result<Self, ConfigError> {
        let config: Self = if yaml.trim().is_empty() {
            Self::default()
        } else {
            serde_yaml_ng::from_str(yaml).map_err(|e| ConfigError::Parse(e.to_string()))?
        };
        config.validate()?;
        Ok(config)
    }

    /// Sum of every pool at its budget.
    pub fn pool_total_bytes(&self) -> u64 {
        Pool::ALL
            .into_iter()
            .map(|p| p.budget_bytes(self))
            .fold(0, u64::saturating_add)
    }

    /// Least `memory.compaction_bytes`: a run's Pack builder buffers plus one block read.
    pub fn compaction_floor_bytes(&self) -> u64 {
        crate::log::pack::PackBuilder::working_bytes(&self.pack) + BLOCK_READ_BYTES
    }

    pub fn to_yaml(&self) -> String {
        serde_yaml_ng::to_string(self).expect("EngineConfig always serializes")
    }

    pub fn validate(&self) -> Result<(), ConfigError> {
        let (log, pack, mem) = (&self.log, &self.pack, &self.memory);

        // Search first: log.seal_age is checked against the freshness resume point.
        positive(self.search.rrf_k.into(), "search.rrf_k")?;
        require(
            !self.search.freshness_target.is_zero(),
            "search.freshness_target",
            || "must be greater than zero".into(),
        )?;

        positive(log.seal_size_bytes, "log.seal_size_bytes")?;
        require(
            log.seal_size_bytes >= pack.block_target_max_bytes,
            "log.seal_size_bytes",
            || "must hold at least one block of pack.block_target_max_bytes".into(),
        )?;
        require(!log.seal_age.is_zero(), "log.seal_age", || {
            "must be greater than zero".into()
        })?;
        // seal_age < freshness_resume < freshness_target.
        require(
            !self.search.freshness_resume.is_zero()
                && self.search.freshness_resume < self.search.freshness_target,
            "search.freshness_resume",
            || "must be greater than zero and below search.freshness_target".into(),
        )?;
        require(
            log.seal_age < self.search.freshness_resume,
            "log.seal_age",
            || {
                "must be below search.freshness_resume: Segments build only from sealed Packs, so the indexing lag cannot fall below log.seal_age and a throttled Shard would never resume".into()
            },
        )?;
        positive(
            log.group_commit_max_backlog_batches.into(),
            "log.group_commit_max_backlog_batches",
        )?;
        require(
            !log.op_id_retention.is_zero(),
            "log.op_id_retention",
            || "must be greater than zero".into(),
        )?;

        require(
            !log.op_id_sweep_interval.is_zero(),
            "log.op_id_sweep_interval",
            || "must be greater than zero".into(),
        )?;
        require(
            !log.maintenance_interval.is_zero() && log.maintenance_interval <= log.seal_age,
            "log.maintenance_interval",
            || "must be greater than zero and at most log.seal_age".into(),
        )?;
        positive(
            log.op_id_sweep_batch_entries.into(),
            "log.op_id_sweep_batch_entries",
        )?;
        positive(
            log.op_directory_catch_up_batches.into(),
            "log.op_directory_catch_up_batches",
        )?;
        positive(
            log.op_directory_worker_threads.into(),
            "log.op_directory_worker_threads",
        )?;

        positive(pack.block_target_min_bytes, "pack.block_target_min_bytes")?;
        positive(pack.max_open_packs.into(), "pack.max_open_packs")?;
        require(
            zstd::compression_level_range().contains(&pack.zstd_level),
            "pack.zstd_level",
            || format!("must be in {:?}", zstd::compression_level_range()),
        )?;
        require(
            pack.block_target_min_bytes <= pack.block_target_max_bytes,
            "pack.block_target_min_bytes",
            || "must not exceed pack.block_target_max_bytes".into(),
        )?;
        require(
            pack.block_target_max_bytes <= limits::BLOCK_TARGET_MAX_BYTES as u64,
            "pack.block_target_max_bytes",
            || {
                format!(
                    "must not exceed the format limit of {} bytes",
                    limits::BLOCK_TARGET_MAX_BYTES
                )
            },
        )?;

        positive(
            self.pk_directory.memtable_queue_depth.into(),
            "pk_directory.memtable_queue_depth",
        )?;
        require(
            !self.pk_directory.stall_poll_interval.is_zero(),
            "pk_directory.stall_poll_interval",
            || "must be greater than zero".into(),
        )?;

        require(
            !self.manifest.gc_interval.is_zero(),
            "manifest.gc_interval",
            || "must be greater than zero".into(),
        )?;

        let comp = &self.compaction;
        require(
            comp.dead_fraction_trigger > 0.0 && comp.dead_fraction_trigger <= 1.0,
            "compaction.dead_fraction_trigger",
            || "must be in (0, 1]".into(),
        )?;
        require(
            comp.small_pack_count_trigger >= 2,
            "compaction.small_pack_count_trigger",
            || "merging needs at least two Packs".into(),
        )?;
        positive(comp.small_pack_max_bytes, "compaction.small_pack_max_bytes")?;
        positive(comp.dead_sample_puts.into(), "compaction.dead_sample_puts")?;
        require(
            comp.small_pack_max_bytes <= log.seal_size_bytes,
            "compaction.small_pack_max_bytes",
            || "must not exceed log.seal_size_bytes".into(),
        )?;

        let seg = &self.segments;
        require(seg.merge_fan_in >= 2, "segments.merge_fan_in", || {
            "merging needs at least two Segments".into()
        })?;
        require(
            (1..=limits::MAX_ROWSET_DOC_KEYS).contains(&seg.max_rowset_doc_keys),
            "segments.max_rowset_doc_keys",
            || format!("must be in 1..={}", limits::MAX_ROWSET_DOC_KEYS),
        )?;
        require(
            seg.max_segments_per_shard >= seg.merge_fan_in,
            "segments.max_segments_per_shard",
            || "must be at least segments.merge_fan_in".into(),
        )?;

        positive(
            seg.refresh_every_steps.into(),
            "segments.refresh_every_steps",
        )?;
        let vis = &self.visibility;
        require(
            vis.consolidate_at_runs >= 2,
            "visibility.consolidate_at_runs",
            || "consolidating needs at least two runs".into(),
        )?;
        positive(vis.step_records.into(), "visibility.step_records")?;
        positive(vis.delete_chunk_keys.into(), "visibility.delete_chunk_keys")?;
        // A chunk is one Batch, which a Shard with a Replication group proposes whole against a
        // write budget of at least one maximal Batch (`memory.ingest_bytes`): one past it would
        // be refused every time and hold its job pending. Each key is a DocKey and a Primary
        // key; 64 KiB covers the Batch's other frames.
        require(
            u64::from(vis.delete_chunk_keys) * (limits::MAX_PK_BYTES as u64 + 64) + 64 * 1024
                <= limits::MAX_BATCH_BYTES as u64,
            "visibility.delete_chunk_keys",
            || {
                format!(
                    "a chunk of that many keys must fit one batch of {} bytes",
                    limits::MAX_BATCH_BYTES
                )
            },
        )?;
        require(
            (1..=limits::MAX_INDEX_BLOCK_ENTRIES).contains(&vis.run_block_keys),
            "visibility.run_block_keys",
            || format!("must be in 1..={}", limits::MAX_INDEX_BLOCK_ENTRIES),
        )?;

        let vec = &self.vector;
        positive(vec.ivf_list_count.into(), "vector.ivf_list_count")?;
        positive(vec.nprobe.into(), "vector.nprobe")?;
        require(vec.nprobe <= vec.ivf_list_count, "vector.nprobe", || {
            "must not exceed vector.ivf_list_count".into()
        })?;
        require(
            (vec.nprobe as usize..=limits::MAX_IVF_LISTS).contains(&(vec.max_nprobe as usize)),
            "vector.max_nprobe",
            || format!("must be in vector.nprobe..={}", limits::MAX_IVF_LISTS),
        )?;
        positive(vec.rerank_factor.into(), "vector.rerank_factor")?;
        require(
            vec.rerank_cache_fraction.is_finite() && vec.rerank_cache_fraction >= 0.0,
            "vector.rerank_cache_fraction",
            || "must be finite and at least 0".into(),
        )?;
        require(
            vec.ivf_list_count as usize <= limits::MAX_IVF_LISTS,
            "vector.ivf_list_count",
            || {
                format!(
                    "must not exceed the format limit of {}",
                    limits::MAX_IVF_LISTS
                )
            },
        )?;
        require(
            (vec.ivf_list_count as usize..=limits::MAX_IVF_LISTS)
                .contains(&(vec.max_ivf_lists as usize)),
            "vector.max_ivf_lists",
            || {
                format!(
                    "must be in vector.ivf_list_count..={}",
                    limits::MAX_IVF_LISTS
                )
            },
        )?;
        require(
            vec.training_sample_vectors >= vec.ivf_list_count,
            "vector.training_sample_vectors",
            || "must be at least vector.ivf_list_count".into(),
        )?;
        positive(vec.kmeans_iterations.into(), "vector.kmeans_iterations")?;
        require(
            vec.drift_retrain_ratio > 1.0,
            "vector.drift_retrain_ratio",
            || "must be above 1".into(),
        )?;
        positive(vec.drift_min_vectors.into(), "vector.drift_min_vectors")?;

        let text = &self.text_index;
        require(
            text.bm25_k1.is_finite() && text.bm25_k1 >= 0.0,
            "text_index.bm25_k1",
            || "must be finite and at least 0".into(),
        )?;
        require(
            (0.0..=1.0).contains(&text.bm25_b),
            "text_index.bm25_b",
            || "must be in [0, 1]".into(),
        )?;
        for (value, field) in [
            (text.postings_block_docs, "text_index.postings_block_docs"),
            (
                text.numeric_block_entries,
                "text_index.numeric_block_entries",
            ),
        ] {
            require(
                (1..=limits::MAX_INDEX_BLOCK_ENTRIES).contains(&value),
                field,
                || format!("must be in 1..={}", limits::MAX_INDEX_BLOCK_ENTRIES),
            )?;
        }
        positive(
            text.lexicon_page_bytes.into(),
            "text_index.lexicon_page_bytes",
        )?;
        positive(text.max_top_k.into(), "text_index.max_top_k")?;
        positive(text.max_filter_depth.into(), "text_index.max_filter_depth")?;
        positive(
            text.max_filter_leaves.into(),
            "text_index.max_filter_leaves",
        )?;
        positive(
            text.vector_candidate_expansion.into(),
            "text_index.vector_candidate_expansion",
        )?;

        positive(mem.engine_budget_bytes, "memory.engine_budget_bytes")?;
        for (value, field) in [
            (mem.ingest_bytes, "memory.ingest_bytes"),
            (mem.memtable_bytes, "memory.memtable_bytes"),
            (mem.op_cache_bytes, "memory.op_cache_bytes"),
            (mem.block_cache_bytes, "memory.block_cache_bytes"),
            (mem.block_dir_cache_bytes, "memory.block_dir_cache_bytes"),
            (
                mem.frame_table_cache_bytes,
                "memory.frame_table_cache_bytes",
            ),
            (mem.projection_cache_bytes, "memory.projection_cache_bytes"),
            (mem.lexicon_cache_bytes, "memory.lexicon_cache_bytes"),
            (mem.filter_cache_bytes, "memory.filter_cache_bytes"),
            (mem.ann_cache_bytes, "memory.ann_cache_bytes"),
            (mem.ann_resident_bytes, "memory.ann_resident_bytes"),
            (
                mem.index_build_worker_bytes,
                "memory.index_build_worker_bytes",
            ),
            (mem.index_build_workers.into(), "memory.index_build_workers"),
            (mem.delete_worker_bytes, "memory.delete_worker_bytes"),
            (mem.query_bytes, "memory.query_bytes"),
            (mem.compaction_bytes, "memory.compaction_bytes"),
        ] {
            positive(value, field)?;
        }
        require(
            self.visibility.working_bytes() <= mem.delete_worker_bytes,
            "visibility.step_records",
            || "a step's working set must fit memory.delete_worker_bytes".into(),
        )?;
        require(
            mem.ingest_bytes >= limits::MAX_BATCH_BYTES as u64,
            "memory.ingest_bytes",
            || {
                format!(
                    "must hold one maximal batch of {} bytes",
                    limits::MAX_BATCH_BYTES
                )
            },
        )?;
        // A block over the target max is one raw frame that readers stream (F11), so these
        // pools hold one block read, not a maximal record.
        for (value, floor, field) in [
            (
                mem.block_cache_bytes,
                BLOCK_READ_BYTES,
                "memory.block_cache_bytes",
            ),
            (
                mem.index_build_worker_bytes,
                BLOCK_READ_BYTES,
                "memory.index_build_worker_bytes",
            ),
            (
                mem.compaction_bytes,
                self.compaction_floor_bytes(),
                "memory.compaction_bytes",
            ),
        ] {
            require(value >= floor, field, || {
                format!("must hold the Pack builder's buffers (if any) and one block read: {floor} bytes")
            })?;
        }
        // A build waits for an oversized record's bytes with nothing held only beside its share
        // (INVARIANTS B2): the pool must fit both, or that wait never ends.
        require(
            Pool::IndexBuild.budget_bytes(self)
                >= mem
                    .index_build_worker_bytes
                    .saturating_add(HELD_RECORD_BYTES),
            "memory.index_build_workers",
            || {
                format!(
                    "the pool (memory.index_build_worker_bytes x memory.index_build_workers) \
                     must hold a worker share plus one oversized record of {HELD_RECORD_BYTES} bytes"
                )
            },
        )?;
        let proj = &self.projection;
        positive(proj.chunk_bytes, "projection.chunk_bytes")?;
        positive(
            proj.read_granule_bytes.into(),
            "projection.read_granule_bytes",
        )?;
        require(
            proj.chunk_bytes.saturating_mul(2) <= mem.index_build_worker_bytes,
            "projection.chunk_bytes",
            || "twice it must fit memory.index_build_worker_bytes".into(),
        )?;
        require(
            !proj.poll_interval.is_zero(),
            "projection.poll_interval",
            || "must be greater than zero".into(),
        )?;
        require(
            !proj.backoff_interval.is_zero(),
            "projection.backoff_interval",
            || "must be greater than zero".into(),
        )?;

        require(
            self.cpu.background_nice <= 19,
            "cpu.background_nice",
            || "must be 0 to 19".into(),
        )?;

        let total = self.pool_total_bytes();
        require(
            total <= mem.engine_budget_bytes,
            "memory.engine_budget_bytes",
            || format!("pools need {total} bytes, more than the budget"),
        )?;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::CpuConfig;

    #[test]
    fn the_core_caps_default_to_half_half_and_seven_tenths_of_the_cores_unless_set() {
        let caps = |cores, indexing, searching, readers| {
            let c = CpuConfig {
                cores,
                max_indexing_cores: indexing,
                max_searching_cores: searching,
                rerank_readers: readers,
                ..CpuConfig::default()
            };
            (c.indexing_cores(), c.searching_cores(), c.rerank_readers())
        };
        assert_eq!(caps(12, 0, 0, 0), (6, 6, 8));
        assert_eq!(caps(16, 0, 0, 0), (8, 8, 11));
        assert_eq!(caps(32, 0, 0, 0), (16, 16, 22));
        assert_eq!(caps(1, 0, 0, 0), (1, 2, 1));
        assert_eq!(
            caps(12, 3, 9, 0),
            (3, 9, 8),
            "readers apart from the searching cores"
        );
        assert_eq!(caps(12, 0, 0, 2), (6, 6, 2));
        let machine = CpuConfig::default();
        assert_eq!(
            machine.cores(),
            std::thread::available_parallelism().unwrap().get() as u32
        );
    }

    #[test]
    fn search_turns_default_to_half_the_cores_rounded_down_at_least_two_unless_set() {
        let turns = |cores, set| {
            CpuConfig {
                cores,
                max_searching_cores: set,
                ..CpuConfig::default()
            }
            .searching_cores()
        };
        let derived: Vec<u32> = [1, 2, 3, 4, 5, 8, 12, 16, 32]
            .into_iter()
            .map(|cores| turns(cores, 0))
            .collect();
        assert_eq!(derived, [2, 2, 2, 2, 2, 4, 6, 8, 16]);
        assert_eq!(
            turns(4, 1),
            1,
            "a value set is used as is, under the floor too"
        );
        assert_eq!(turns(12, 9), 9);
    }
}

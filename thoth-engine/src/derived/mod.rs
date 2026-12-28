//! Derived state built from sealed Packs, never the active log: eager Projections of every
//! field, and one Segment with its Rowset per sealed Pack (several, split at Batch ends, for
//! a Pack of more Puts than `segments.max_rowset_doc_keys`), merged size-tiered.
//!
//! A [`Deriver`] does one step at a time: drop retired definitions' entries from every
//! Segment and the definitions from the schema, or build the next sealed range not yet
//! covered (its Projection chunks, Rowset and Segment, running every [`SegmentIndexBuilder`]
//! over it), or merge `segments.merge_fan_in` adjacent Segments of one tier, or of any tiers
//! over `segments.max_segments_per_shard` (dropping what the visibility generation excludes,
//! and merging each definition's files where it can, else rebuilding it from the Packs), or
//! rebuild one definition a [`SegmentIndexBuilder::is_stale`] reports on one Segment, or
//! report idle. A Segment that lacks a definition is stale for it: rebuilding it there is the
//! definition's backfill, read from the Segment's Projections where the definition reads one
//! field.
//!
//! The builders are the ones it was handed, less those whose definition was dropped (retired,
//! or purged from the schema, its id kept as a tombstone), and one it makes for every other
//! definition of the schema ([`crate::schema`]), so a definition added online is built
//! without a restart. Each step reserves one index-build worker's share of the pool first and
//! backs off when the pool has no room. Its files are staged, synced and renamed into place,
//! then published in one [`ManifestDelta`] through [`Shard::publish`]. A crash at any point
//! leaves the old or the new manifest, and the next Deriver removes leftover staging.
//! [`DerivedWorker`] runs steps on a thread and can be paused.
//!
//! Validity depends only on Seq ranges and DocKeys, never on Pack ids: canonical compaction
//! replaces Packs over the same Seqs and leaves every derived file valid.
mod files;
mod index;
mod metrics;
mod warm;

pub use files::{DerivedFiles, RowsetReader};
pub use index::{
    intersect, BuildInput, IndexBuildError, IndexFile, IndexOutput, MergeInput, Remap,
    SegmentBuild, SegmentIndexBuild, SegmentIndexBuilder, SegmentMatches,
};
pub use metrics::names as metric_names;

use crate::config::{EngineConfig, Pool, HELD_RECORD_BYTES};
use crate::cores::Cores;
use crate::fs::FsError;
use crate::log::metrics::Budget;
use crate::log::pack::{pack_path, read_pack_holding};
use crate::log::{LogError, Shard, ShardIdentity, Shared};
use crate::manifest::{
    rowset_path, CodebookInfo, Manifest, ManifestDelta, ManifestError, Pin, ProjectionChunk,
    RowsetInfo, SegmentIndex, SegmentInfo, INDEXES_DIR, PROJECTIONS_DIR, ROWSETS_DIR,
};
use crate::telemetry::POOL_BYTES;
pub(crate) use files::Staging;
use std::collections::{BTreeMap, BTreeSet};
use std::panic::{catch_unwind, AssertUnwindSafe};
use std::path::PathBuf;
use std::sync::{Arc, Condvar, Mutex, Weak};
use std::thread::JoinHandle;
use thoth_format::{
    decode_payload, payload_shape, DocKey, FieldProjection, FileHeader, FileKind, FormatError,
    LogRecord, PayloadEncoding, Projected, Put, RecordBody, RowsetWriter,
};
use tokio::sync::OwnedSemaphorePermit;

#[derive(Debug, thiserror::Error)]
pub enum DerivedError {
    #[error(transparent)]
    Log(#[from] LogError),
    #[error(transparent)]
    Fs(#[from] FsError),
    #[error(transparent)]
    Manifest(#[from] ManifestError),
    #[error("{path}: {error}")]
    Corrupt { path: PathBuf, error: FormatError },
    /// A derived file could not be encoded: a builder bug.
    #[error("encoding a derived file: {0}")]
    Format(#[from] FormatError),
    #[error("index definition {definition_id}: {error}")]
    IndexBuild {
        definition_id: u64,
        error: IndexBuildError,
    },
    #[error("derived state: {0}")]
    Inconsistent(String),
    /// The index-build pool had no room for an oversized record's bytes beside the build's
    /// share within `projection.backoff_interval`: the next step reserves them with its share
    /// (INVARIANTS R5).
    #[error("no room in the index-build pool for an oversized record of {bytes} bytes")]
    NoRoomForRecord { bytes: u64 },
    /// The Shard was dropped.
    #[error("the Shard is closed")]
    Closed,
}

/// The index-build pool (`memory.index_build_worker_bytes` × `memory.index_build_workers`),
/// shared by every worker that builds derived state. Reported as `thoth_pool_bytes{pool=
/// index_build}`: the bytes workers reserved. An [`crate::log::Engine`] owns one for all its
/// Shards ([`Shard::index_build_pool`]).
#[derive(Clone)]
pub struct IndexBuildPool(Budget, Arc<std::sync::atomic::AtomicUsize>);

/// One of the pool's merges or refreshes beside the steps, counted until dropped.
struct Beside(Arc<std::sync::atomic::AtomicUsize>);

impl Drop for Beside {
    fn drop(&mut self) {
        self.0.fetch_sub(1, std::sync::atomic::Ordering::Relaxed);
    }
}

/// Bytes held from the [`IndexBuildPool`] until dropped.
pub struct Reservation {
    permit: Option<OwnedSemaphorePermit>,
    pool: Budget,
    bytes: u64,
}

impl Drop for Reservation {
    fn drop(&mut self) {
        drop(self.permit.take());
        self.pool.report();
    }
}

impl IndexBuildPool {
    /// A pool of its own, outside any Engine, for tests: production work takes the Engine's
    /// ([`Shard::index_build_pool`]), so every Shard shares one budget. Its gauge carries
    /// `owner="standalone"`, apart from the Engine pool's series. Metric handles bind to the
    /// recorder in scope.
    #[doc(hidden)]
    pub fn new(config: &EngineConfig) -> Self {
        Self::of(Budget::new(
            Pool::IndexBuild.budget_bytes(config),
            ::metrics::gauge!(POOL_BYTES, "pool" => Pool::IndexBuild.name(), "owner" => "standalone"),
        ))
    }

    pub(crate) fn of(budget: Budget) -> Self {
        Self(budget, Arc::default())
    }

    /// Reservations queued for room now (a training's or a backed-off worker's).
    #[doc(hidden)]
    pub fn waiting(&self) -> u64 {
        self.0.waiting()
    }

    /// A slot for a merge or refresh beside the steps if fewer than `max` hold one, whichever
    /// Shard runs them.
    fn take_beside(&self, max: usize) -> Option<Beside> {
        use std::sync::atomic::Ordering::Relaxed;
        // A CAS loop, not fetch_update: deprecated (renamed try_update) on newer rustc, which
        // the Mac's toolchain does not have yet.
        let mut n = self.1.load(Relaxed);
        while n < max {
            match self.1.compare_exchange_weak(n, n + 1, Relaxed, Relaxed) {
                Ok(_) => return Some(Beside(Arc::clone(&self.1))),
                Err(now) => n = now,
            }
        }
        None
    }

    /// Waits up to `timeout` for `bytes`, served in arrival order before any later
    /// `try_reserve`, so a worker that backed off is not starved by a busy one.
    /// Gives up early when `cancel` is notified.
    pub(crate) fn reserve_within(
        &self,
        bytes: u64,
        timeout: std::time::Duration,
        cancel: Option<&tokio::sync::Notify>,
    ) -> Option<Reservation> {
        let permit = self.0.acquire_within(bytes, timeout, cancel)?;
        Some(Reservation {
            permit: Some(permit),
            pool: self.0.clone(),
            bytes,
        })
    }

    /// Holds `bytes` if they are free now; never waits.
    pub fn try_reserve(&self, bytes: u64) -> Option<Reservation> {
        let permit = self.0.try_acquire(bytes)?;
        Some(Reservation {
            permit: Some(permit),
            pool: self.0.clone(),
            bytes,
        })
    }
}

/// What one [`Deriver::step`] did.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Step {
    /// Built Projection chunks, a Rowset and a Segment over one sealed range.
    Built { first_seq: u64, last_seq: u64 },
    /// Merged `inputs` Segments into `segment_id`, dropping `dropped` dead revisions.
    Merged {
        segment_id: u64,
        inputs: usize,
        dropped: u64,
    },
    /// Began merging `inputs` Segments into `segment_id` on a thread of its own, beside the
    /// steps that follow ([`DerivedWorker`]).
    Merging { segment_id: u64, inputs: usize },
    /// Began rebuilding one stale definition's entry on one Segment on a thread of its own,
    /// beside the steps that follow ([`DerivedWorker`]).
    Refreshing { segment_id: u64, definition_id: u64 },
    /// Rebuilt one stale definition's entry on one Segment, or built a missing one there.
    Refreshed { segment_id: u64, definition_id: u64 },
    /// Dropped these definitions' entries from every Segment, and the retired ones from the
    /// schema (SC5).
    Dropped { definitions: Vec<u64> },
    /// Nothing to build, merge or rebuild.
    Idle,
    /// The index-build pool had no room for a worker's share; nothing was done.
    BackedOff,
}

impl Shard {
    /// Its Engine's index-build pool, shared by every Shard of that Engine.
    pub fn index_build_pool(&self) -> IndexBuildPool {
        self.shared().engine.index_build.clone()
    }

    /// Reads the derived files this Shard's manifests reference.
    pub fn derived_files(&self) -> DerivedFiles {
        DerivedFiles::of(self.shared())
    }
}

impl DerivedFiles {
    pub(crate) fn of(shared: &Arc<Shared>) -> Self {
        Self {
            fs: Arc::clone(&shared.fs),
            root: shared.paths.root.clone(),
            read_chunk: shared.read_chunk,
            shared: Arc::downgrade(shared),
        }
    }
}

/// Builds and merges a Shard's derived state, one [`Deriver::step`] at a time. One Deriver per
/// Shard. It holds the Shard weakly: once the Shard is dropped, steps fail with `Closed`.
pub struct Deriver {
    shared: Weak<Shared>,
    files: DerivedFiles,
    config: EngineConfig,
    /// The builders it was handed.
    given: Vec<Arc<dyn SegmentIndexBuilder>>,
    /// The builders it made for the schema's other definitions, by definition id.
    made: BTreeMap<u64, Arc<dyn SegmentIndexBuilder>>,
    /// Shared by the text and filter builders it makes.
    build_metrics: Arc<crate::search::build::BuildMetrics>,
    /// Definitions whose builder could not be made, logged once each: skipped, so one bad
    /// definition never stops the others.
    unbuildable: BTreeSet<u64>,
    /// This step's builders: given and made, for the definitions not dropped.
    builders: Vec<Arc<dyn SegmentIndexBuilder>>,
    pool: IndexBuildPool,
    /// Next Rowset (and Segment) id; above every id in the manifest or on disk.
    next_id: u64,
    /// Steps since the last rebuild of a stale definition (`segments.refresh_every_steps`).
    since_refresh: u32,
    /// The last rebuild chosen failed: the next waits its turn (`since_refresh`).
    refresh_failed: bool,
    metrics: metrics::DerivedMetrics,
    /// Merges run on a thread of their own, so the next Packs build meanwhile ([`DerivedWorker`]);
    /// else a step merges inline.
    beside: bool,
    /// A merge or a refresh beside the steps; with `memory.index_build_workers` at 3 or more,
    /// a refresh and merges of distinct tiers at once ([`Self::busy`], [`Self::plan_merge`]).
    merging: Vec<Merging>,
    /// Bytes per batch fed to a build on a thread of its own, and batches queued per thread.
    fed: (usize, usize),
    /// Merges rebuild every definition from the Packs instead of merging its files.
    rebuild_merges: bool,
    /// Over `segments.max_segments_per_shard` with no run under the Rowset limit: logged once.
    stuck_over_cap: bool,
    /// Clock ms since which every step found the Shard quiet (nothing to build, nothing
    /// unsealed): once `segments.quiet_merge_after` ago, its tier-0 tail merges.
    quiet_since: Option<u64>,
    /// Worker shares the next build, merge and refresh ask for (by [`Work::kind`]): one more
    /// after one failed over its shares, up to the pool, and one again once one succeeds on
    /// every share asked for (thoth-ng-3uv, thoth-ng-ue6; [`Self::widen`]).
    wide: [u64; 3],
    /// Worker shares this step's builds split ([`Self::builder_memory`]): more on a wide retry.
    build_shares: u64,
    /// The next step reserves `HELD_RECORD_BYTES` with its share: a build found no room for an
    /// oversized record beside one ([`Self::hold_record`]).
    prepay: bool,
    /// This step's reservation holds `HELD_RECORD_BYTES` beside its share, which its one build
    /// thread's oversized records use, one at a time ([`Feed::flush`]).
    prepaid: bool,
    /// Has the Shard track its indexing lag for the ingest throttle (ADR-0007).
    _attached: Arc<crate::log::throttle::Attached>,
}

/// A merge or a refresh running beside the steps, and what they leave alone until it ends.
struct Merging {
    /// Its input Segments, which no refresh rebuilds: the merge removes them. A refresh's
    /// Segment, which no merge takes: the merge would remove it.
    inputs: Vec<u64>,
    /// The definitions it builds, which no step drops: the merge would publish them back.
    definitions: Vec<u64>,
    /// A refresh: once it succeeds, the next refresh of missing lists need not wait its turn.
    refresh: bool,
    /// A merge's input tier: another merge starts beside it only below that tier.
    tier: u32,
    /// Worker shares it holds ([`Deriver::widen`]).
    shares: u64,
    thread: Option<JoinHandle<Result<Step, DerivedError>>>,
}

impl Drop for Merging {
    fn drop(&mut self) {
        if let Some(t) = self.thread.take() {
            let _ = t.join();
        }
    }
}

/// A build thread's panic, re-raised on the step's thread.
type Panic = Box<dyn std::any::Any + Send>;

/// What one range's build came to: built, failed, or panicked.
type Outcome = Result<Result<Built, DerivedError>, Panic>;

/// A Segment's entry for a builder: their indexes in the manifest and the step's builders.
type Entry = (usize, usize);

/// A step's built Segments waiting for those before them, and the lowest failed range: its
/// error, or its build's panic.
struct Publishing {
    ready: BTreeMap<usize, Built>,
    published: usize,
    failed: Option<(usize, Result<DerivedError, Panic>)>,
}

impl Publishing {
    fn take(&mut self, i: usize, built: Outcome, stop: &std::sync::atomic::AtomicBool) {
        let failure = match built {
            Ok(Ok(b)) => {
                self.ready.insert(i, b);
                return;
            }
            Ok(Err(e)) => Ok(e),
            Err(panic) => Err(panic),
        };
        stop.store(true, std::sync::atomic::Ordering::Relaxed);
        if self.failed.as_ref().is_none_or(|(at, _)| i < *at) {
            self.failed = Some((i, failure));
        }
    }

    /// Publishes the built Segments that follow the published ones, up to a failed range.
    fn publish_ready(&mut self, d: &Deriver, shared: &Shared) -> Result<(), DerivedError> {
        while self
            .failed
            .as_ref()
            .is_none_or(|(at, _)| self.published < *at)
        {
            let Some(b) = self.ready.remove(&self.published) else {
                return Ok(());
            };
            d.publish_built(shared, b)?;
            self.published += 1;
        }
        Ok(())
    }
}

/// Sealed Packs a lagging step queues per build thread, so a thread that finishes early takes
/// another instead of idling until the step's slowest build ends.
const BUILDS_PER_THREAD: usize = 4;

const DERIVED_DIRS: [&str; 3] = [PROJECTIONS_DIR, ROWSETS_DIR, INDEXES_DIR];

impl Deriver {
    /// Removes staging an earlier run left behind and picks fresh ids. Metric handles bind to
    /// the recorder in scope here.
    pub fn new(
        shard: &Shard,
        pool: IndexBuildPool,
        builders: Vec<Arc<dyn SegmentIndexBuilder>>,
        config: EngineConfig,
    ) -> Result<Self, DerivedError> {
        // Pin before listing: a file published after the pin is merely unreferenced by it,
        // while one listed before a publish could look missing to a later pin.
        let m = shard.pin();
        let files = shard.derived_files();
        let fs = &*files.fs;
        let mut next_id = 1;
        let mut present = std::collections::HashSet::new();
        for rel in DERIVED_DIRS {
            let dir = files.root.join(rel);
            fs.create_dir_all(&dir)?;
            let names = fs.list(&dir)?;
            // A Codebook's staging is its index's: an install may be writing it under the
            // definition's install lock (the trainer converges a Shard just opened), and the
            // index removes the leftovers when it opens (ADR-0015).
            let codebook = |n: &str| n.starts_with("cb-d") && n.ends_with(".cbk.tmp");
            let staged: Vec<&String> = (names.iter())
                .filter(|n| n.ends_with(".tmp") && !codebook(n))
                .collect();
            for n in &staged {
                match fs.remove(&dir.join(n)) {
                    Err(FsError::Io(e)) if e.kind() == std::io::ErrorKind::NotFound => {}
                    other => other?,
                }
            }
            if !staged.is_empty() {
                fs.sync_dir(&dir)?;
            }
            present.extend(
                names
                    .iter()
                    .filter(|n| !n.ends_with(".tmp"))
                    .map(|n| format!("{rel}/{n}")),
            );
            for n in &names {
                if let Some(id) = n
                    .strip_prefix("rowset-")
                    .and_then(|r| r.split('.').next())
                    .and_then(|d| d.parse::<u64>().ok())
                {
                    next_id = next_id.max(id + 1);
                }
            }
        }
        // A new directory is durable only once its parent is synced. FaultFs counts directories
        // durable at once, so no test shows it, but a power cut could lose a new one.
        fs.sync_dir(&files.root.join("derived"))?;
        fs.sync_dir(&files.root)?;
        for r in &m.manifest().rowsets {
            next_id = next_id.max(r.rowset_id + 1);
        }
        let metrics = metrics::DerivedMetrics::new(&shard_label(m.manifest()));
        let (rollback, lost_codebooks) = repair(m.manifest(), |f| present.contains(f));
        if rollback.is_some() || !lost_codebooks.is_empty() {
            tracing::warn!(
                rollback_to = rollback,
                ?lost_codebooks,
                "derived files the manifest references are missing: rolling back to rebuild"
            );
            shard.publish(ManifestDelta {
                derived_rollback: rollback,
                lose_codebooks: lost_codebooks,
                ..Default::default()
            })?;
            metrics.rollbacks.increment(1);
        }
        let fed = (
            (FED_BATCH_BLOCKS * config.pack.block_target_max_bytes) as usize,
            FED_QUEUE,
        );
        Ok(Self {
            shared: Arc::downgrade(shard.shared()),
            files,
            config,
            given: builders,
            made: BTreeMap::new(),
            unbuildable: Default::default(),
            build_metrics: Arc::new(crate::search::build::BuildMetrics::new()),
            builders: Vec::new(),
            pool,
            next_id,
            since_refresh: 0,
            refresh_failed: false,
            fed,
            metrics,
            beside: false,
            merging: Vec::new(),
            rebuild_merges: false,
            stuck_over_cap: false,
            quiet_since: None,
            wide: [1; 3],
            build_shares: 1,
            prepay: false,
            prepaid: false,
            _attached: Arc::new(shard.attach_deriver()),
        })
    }

    /// A Deriver for one merge on a thread of its own: this step's builders, merging inline.
    fn for_merge(&self) -> Self {
        Self {
            shared: Weak::clone(&self.shared),
            files: self.files.clone(),
            config: self.config.clone(),
            given: Vec::new(),
            made: BTreeMap::new(),
            build_metrics: Arc::clone(&self.build_metrics),
            unbuildable: Default::default(),
            builders: self.builders.clone(),
            pool: self.pool.clone(),
            next_id: 0,
            since_refresh: 0,
            refresh_failed: false,
            metrics: self.metrics.clone(),
            beside: false,
            merging: Vec::new(),
            fed: self.fed,
            rebuild_merges: self.rebuild_merges,
            stuck_over_cap: false,
            quiet_since: None,
            wide: [1; 3],
            // As many as the step that starts it took (`widen`).
            build_shares: self.build_shares,
            prepay: false,
            // It holds the step's reservation.
            prepaid: self.prepaid,
            _attached: Arc::clone(&self._attached),
        }
    }

    /// Starts merging `run` on a thread of its own, which holds the reservation and beside slot
    /// `held`, the pin and an indexing core if one is free.
    fn start_merge(
        &mut self,
        shared: &Arc<Shared>,
        pin: Pin,
        run: std::ops::Range<usize>,
        held: (Reservation, Option<Beside>),
    ) -> Step {
        let id = self.take_id();
        let inputs: Vec<u64> = pin.manifest().segments[run.clone()]
            .iter()
            .map(|s| s.segment_id)
            .collect();
        let tier = (pin.manifest().segments[run.clone()].iter())
            .map(|s| s.tier)
            .max()
            .unwrap_or(0);
        let step = Step::Merging {
            segment_id: id,
            inputs: inputs.len(),
        };
        let wide = self.widen(Work::MERGE, true);
        let merger = self.for_merge();
        let shared = Arc::clone(shared);
        let thread = std::thread::Builder::new()
            .name("thoth-derived".into())
            .spawn(move || {
                let _held = (held, wide);
                let _own = shared.engine.indexing.try_take();
                merger.merge(&shared, pin.manifest(), run, id)
            })
            .expect("spawn a derived merge thread");
        self.merging.push(Merging {
            inputs,
            definitions: self.builders.iter().map(|b| b.definition_id()).collect(),
            refresh: false,
            tier,
            shares: self.build_shares,
            thread: Some(thread),
        });
        step
    }

    /// Starts refreshing builder `builder`'s entry on Segment `segment` on a thread of its own,
    /// as [`Self::start_merge`] starts a merge: the builds go on meanwhile, so a retrain's
    /// rebuild of every Segment's lists no longer stops them for its whole length (thoth-ng-oc5:
    /// indexing lag 117 -> 836 s through one at 4.9M docs).
    fn start_refresh(
        &mut self,
        shared: &Arc<Shared>,
        pin: Pin,
        segment: usize,
        builder: usize,
        held: (Reservation, Option<Beside>),
    ) -> Step {
        let segment_id = pin.manifest().segments[segment].segment_id;
        let definition_id = self.builders[builder].definition_id();
        let wide = self.widen(Work::REFRESH, true);
        let refresher = self.for_merge();
        let shared = Arc::clone(shared);
        let thread = std::thread::Builder::new()
            .name("thoth-derived".into())
            .spawn(move || {
                let _held = (held, wide);
                let _own = shared.engine.indexing.try_take();
                refresher.refresh(&shared, pin.manifest(), segment, builder)
            })
            .expect("spawn a derived refresh thread");
        self.merging.push(Merging {
            inputs: vec![segment_id],
            definitions: vec![definition_id],
            refresh: true,
            tier: 0,
            shares: self.build_shares,
            thread: Some(thread),
        });
        Step::Refreshing {
            segment_id,
            definition_id,
        }
    }

    /// Joins each merge or refresh in flight once it has ended, or waits for them if `wait`,
    /// and returns the first error or re-raises the first panic.
    fn reap(&mut self, wait: bool) -> Result<(), DerivedError> {
        let ended = |g: &Merging| wait || g.thread.as_ref().is_some_and(JoinHandle::is_finished);
        while let Some(i) = self.merging.iter().position(ended) {
            let mut g = self.merging.swap_remove(i);
            let Some(thread) = g.thread.take() else {
                continue;
            };
            match thread.join() {
                Ok(done) => {
                    let kind = if g.refresh {
                        Work::REFRESH
                    } else {
                        Work::MERGE
                    };
                    self.ended(kind, g.shares, &done);
                    done?;
                    // Cleared only once it succeeds, as inline.
                    self.refresh_failed &= !g.refresh;
                }
                Err(panic) => std::panic::resume_unwind(panic),
            }
        }
        Ok(())
    }

    /// Whether a refresh cannot start beside the steps: one merge or refresh at a time, or with
    /// three shares or more one refresh beside the merges ([`Self::plan_merge`]), so the steps
    /// keep one; with one slot a refresh of a big merged Segment held it for minutes and the
    /// Segments piled up behind it (thoth-ng-nfn: 152 at the end of a 10M ingest instead of 14).
    /// With three shares and the Shard `quiet` (every committed Seq sealed and built), refreshes
    /// run several at once, as many as the beside slots allow: one at a time, a retrain's
    /// rebuilds of big merged Segments (174-240 s each at 10M) ran back to back (thoth-ng-gz4).
    fn busy(&self, quiet: bool) -> bool {
        let both = self.config.memory.index_build_workers >= 3;
        (self.merging.iter()).any(|g| !both || (g.refresh && !quiet))
    }

    /// Feeds builds on threads of their own batches of `bytes` (one Put each at 0), `queue` of
    /// them queued per thread, in place of the sizes `builder_memory` counts: for tests that
    /// the hand-off never changes what a build writes.
    #[cfg(any(test, feature = "test-util"))]
    #[doc(hidden)]
    pub fn set_fed_batches(&mut self, bytes: usize, queue: usize) {
        self.fed = (bytes, queue);
    }

    /// The definitions it holds a builder it made for.
    #[cfg(any(test, feature = "test-util"))]
    #[doc(hidden)]
    pub fn made_definitions(&self) -> Vec<u64> {
        self.made.keys().copied().collect()
    }

    /// Merges rebuild every definition from the Packs, as a definition that cannot merge its
    /// files is rebuilt: for tests that a merge of files writes what a rebuild writes.
    #[cfg(any(test, feature = "test-util"))]
    #[doc(hidden)]
    pub fn set_rebuild_merges(&mut self, rebuild: bool) {
        self.rebuild_merges = rebuild;
    }

    /// Builds the next sealed range, or merges one tier, or reports idle or a backoff.
    pub fn step(&mut self) -> Result<Step, DerivedError> {
        self.step_with(None)
    }

    /// A step on `reservation` if given, else on one taken without waiting.
    fn step_with(&mut self, reservation: Option<Reservation>) -> Result<Step, DerivedError> {
        self.build_shares = 1;
        self.prepaid = false;
        let step = self.step_inner(reservation);
        step.map_err(|e| match e {
            DerivedError::Log(LogError::Manifest(ManifestError::Closed))
            | DerivedError::Manifest(ManifestError::Closed) => DerivedError::Closed,
            other => other,
        })
    }

    /// The Seq the Shard's Segments cover, 0 once it is closed.
    fn coverage(&self) -> u64 {
        (self.shared.upgrade())
            .and_then(|s| s.manifests.current())
            .map_or(0, |m| m.segment_coverage())
    }

    fn step_inner(&mut self, reservation: Option<Reservation>) -> Result<Step, DerivedError> {
        self.reap(false)?;
        let shared = self.shared.upgrade().ok_or(DerivedError::Closed)?;
        let pin = shared
            .manifests
            .pin()
            .expect("an open Shard has a manifest");
        let m = pin.manifest();
        let covered = m.segment_coverage();
        let projected = m.projections.last().map_or(0, |c| c.last_seq);
        let sealed = m.canonical_checkpoint();
        self.metrics.report(m);
        if projected != covered {
            return Err(DerivedError::Inconsistent(format!(
                "Projections cover Seq {projected} but Segments {covered}"
            )));
        }
        self.schedule(&shared, m);
        // Cheap and needs no worker's share: no file is written. Not while a merge or refresh
        // builds one: it would publish entries back, of a definition the schema may not name.
        let merging = |id: &u64| (self.merging.iter()).any(|g| g.definitions.contains(id));
        let carried: BTreeSet<u64> = (m.segments.iter().flat_map(|s| &s.indexes))
            .map(|i| i.definition_id)
            .filter(|id| !merging(id) && m.dropped(*id))
            .collect();
        let purged: Vec<u64> = (m.schema.indexes.iter())
            .filter(|i| i.retired && !merging(&i.definition_id))
            .map(|i| i.definition_id)
            .collect();
        if !carried.is_empty() || !purged.is_empty() {
            shared.publish(ManifestDelta {
                remove_indexes: carried.iter().copied().collect(),
                purge_definitions: purged.clone(),
                ..Default::default()
            })?;
            self.metrics
                .dropped_definitions
                .increment(carried.len() as u64);
            let mut definitions: Vec<u64> = carried.into_iter().chain(purged).collect();
            definitions.sort_unstable();
            definitions.dedup();
            return Ok(Step::Dropped { definitions });
        }
        let (stale, picked) = self.plan_refresh(m);
        self.metrics.stale.set(stale.len() as f64);
        // Engine-wide, the merges and refreshes beside the steps leave the builds a share (the
        // only one at one share): each Shard's worker may run two, and several Shards' took every
        // share. Taken now so two Shards cannot both take the last; dropped below unless used.
        let workers = self.config.memory.index_build_workers as usize;
        let slot = (self.beside)
            .then(|| self.pool.take_beside(workers.saturating_sub(1).max(1)))
            .flatten();
        let room = !self.beside || slot.is_some();
        // Under sustained ingest builds never run out: every `refresh_every_steps`-th step
        // rebuilds a stale entry first, so a Codebook change is not starved. ANN searches scan
        // a Segment without lists exactly, so missing lists go ahead of every build unless the
        // last rebuild failed. Lists of an older Codebook are still probed (V4): they wait.
        // Read from `picked`, so no merge starts beside a refresh while an entry lacks lists.
        let lists = (picked.first()).is_some_and(|&w| self.lacks_lists(m, w));
        // Nothing to build and nothing unsealed: no ingest for at least `log.seal_age`, so no
        // build is starved by refreshes holding the beside slots.
        let quiet = covered == sealed && shared.committed_seq() <= sealed;
        let now = shared.clock.now_ms();
        self.quiet_since = quiet.then(|| self.quiet_since.unwrap_or(now));
        let after = self.config.segments.quiet_merge_after.as_millis() as u64;
        let settled = after > 0 && self.quiet_since.is_some_and(|t| now >= t + after);
        // Missing lists are rebuilt inline (below), on no beside slot.
        let refresh = (picked.first())
            .map(|&(s, b)| Work::Refresh(s, b))
            .filter(|_| !self.busy(quiet) && (room || lists));
        let due = self.since_refresh + 1 >= self.config.segments.refresh_every_steps
            || (lists && !self.refresh_failed);
        // A merge beside the builds starts whenever one is due: waiting for the builds to run
        // out left every merge for after ingest, and the Segments a search fans out to grew
        // with N (thoth-ng-f4u: ~400 at 10M). Inline, a merge would stall the builds: it waits.
        // Not while an entry lacks lists: a merge of Segments still without vector lists made a
        // big one ANN searches scanned exactly until its refresh (f4u: vector p99 1.8 -> 10.8 s).
        let beside_merge = (self.beside && !lists && room)
            .then(|| self.plan_merge(m, settled))
            .flatten();
        // A merge over stale entries leaves fewer of them (vector lists of one older Codebook
        // concatenated into one stale entry, thoth-ng-ea8; of mixed ones rebuilt against the
        // latest), so it goes ahead of a due rebuild: under lag a rebuild was due at nearly
        // every step and a retrain's rebuilds outlasted the next, so a 10M soak merged nothing
        // until ingest ended (thoth-ng-5r2). Each such merge leaves fewer stale entries, so
        // none is starved.
        let merge_first =
            (beside_merge.as_ref()).is_some_and(|run| stale.iter().any(|(s, _)| run.contains(s)));
        let work = if due && refresh.is_some() && !merge_first {
            refresh
        } else if let Some(run) = beside_merge {
            Some(Work::Merge(run))
        } else if covered < sealed {
            let pack = m.pack_for(covered + 1).ok_or_else(|| {
                DerivedError::Inconsistent(format!("no Pack holds Seq {}", covered + 1))
            })?;
            Some(Work::Build(covered + 1, pack.last_seq))
        } else {
            (self.plan_merge(m, settled).filter(|_| room))
                .map(Work::Merge)
                .or(refresh)
        };
        let Some(work) = work else {
            return Ok(Step::Idle);
        };
        let slot = slot.filter(|_| match work {
            Work::Merge(_) => true,
            Work::Refresh(..) => !lists,
            Work::Build(..) => false,
        });
        let worker_bytes = self.config.memory.index_build_worker_bytes;
        let Some(reservation) = reservation.or_else(|| self.pool.try_reserve(self.step_bytes()))
        else {
            self.metrics.backoffs.increment(1);
            return Ok(Step::BackedOff);
        };
        // A worker's reservation may predate a `prepay` its reap set: it says what it holds.
        self.prepaid = reservation.bytes >= worker_bytes + HELD_RECORD_BYTES;
        self.prepay &= !self.prepaid;
        // Counted when chosen, so a refresh that keeps failing still leaves builds their turns.
        self.since_refresh = match work {
            Work::Refresh(..) => 0,
            _ => self.since_refresh.saturating_add(1),
        };
        let kind = work.kind();
        let step = match work {
            Work::Build(first, last) => {
                // Lagging: a thread per free indexing core and worker share, each building up
                // to BUILDS_PER_THREAD of the next sealed Packs in this step; one thread builds
                // one Pack, as there is no other to keep busy. The step's own thread builds
                // whether or not a core is free; each other gives its core and share back
                // between Packs once anyone queues on the pool (`build`).
                let _own = shared.engine.indexing.try_take();
                // After a build over its shares: one build on more (3uv).
                let wide = self.widen(Work::BUILD, false);
                let mut shares = Vec::new();
                let pool_waiting = self.pool.waiting();
                // Why no further thread was taken, for the `thoth::build_step` line below.
                let mut short = match () {
                    _ if !wide.is_empty() => "wide",
                    _ if self.prepaid => "prepaid",
                    _ => "core",
                };
                // Prepaid, one thread holds oversized records, on the step's reservation.
                while let Some(core) = (wide.is_empty() && !self.prepaid)
                    .then(|| shared.engine.indexing.try_take())
                    .flatten()
                {
                    let Some(share) = self.pool.try_reserve(worker_bytes) else {
                        short = "share";
                        break;
                    };
                    shares.push((core, share));
                }
                let mut ranges = vec![(first, self.build_end(&shared, m, first, last)?)];
                let queued = match shares.len() {
                    0 => 1,
                    n => (n + 1) * BUILDS_PER_THREAD,
                };
                while ranges.len() < queued {
                    let next = ranges.last().map_or(first, |r| r.1) + 1;
                    if next > sealed {
                        break;
                    }
                    let Some(pack) = m.pack_for(next) else {
                        break;
                    };
                    ranges.push((next, self.build_end(&shared, m, next, pack.last_seq)?));
                }
                // Fewer Packs than shares: the spare ones go back now.
                if shares.len() >= ranges.len() {
                    short = "packs";
                }
                shares.truncate(ranges.len() - 1);
                // Each Pack counts toward a stale definition's turn, as if built one a step.
                self.since_refresh = self.since_refresh.saturating_add(ranges.len() as u32 - 1);
                let (threads, fixed) = (shares.len() + 1, ranges.len());
                let beside_refresh = self.merging.iter().filter(|g| g.refresh).count();
                let beside_merge = self.merging.len() - beside_refresh;
                let started = std::time::Instant::now();
                let built = self.build(&shared, m, &ranges, shares);
                drop(wide);
                // One line per build step, off unless the `thoth::build_step` target is enabled
                // at debug (thoth-bench: THOTH_LOG=info,thoth::build_step=debug); `lagging` is
                // computed only then. Sealed Packs lagging > 1 on one thread, short of a share
                // with two beside, is thoth-ng-kyik's case.
                tracing::debug!(
                    target: "thoth::build_step",
                    shard = m.shard_id,
                    lagging = m.packs.len() - m.packs.partition_point(|p| p.last_seq <= covered),
                    threads,
                    fixed,
                    short,
                    beside_refresh,
                    beside_merge,
                    pool_waiting,
                    ms = started.elapsed().as_millis() as u64,
                    ok = built.is_ok(),
                );
                built
            }
            Work::Merge(run) if self.beside => {
                Ok(self.start_merge(&shared, pin.clone(), run, (reservation, slot)))
            }
            Work::Merge(run) => {
                let id = self.take_id();
                let _wide = self.widen(Work::MERGE, false);
                self.merge(&shared, m, run, id)
            }
            // Missing lists inline, ahead of the builds and on their cores: beside, each waited
            // out a whole lagging build step while searches scanned it exactly (thoth-ng-swv).
            Work::Refresh(segment, builder) if self.beside && !lists => {
                // Cleared once it is reaped having succeeded.
                self.refresh_failed = true;
                let held = (reservation, slot);
                Ok(self.start_refresh(&shared, pin.clone(), segment, builder, held))
            }
            Work::Refresh(segment, builder) => {
                // Missing lists on a thread per free indexing core and worker share, as lagging
                // builds: one at a time, each read its Packs on about one core (thoth-ng-ymv).
                let _own = shared.engine.indexing.try_take();
                // After a rebuild over its shares: one rebuild on more, as a build (3uv).
                let wide = self.widen(Work::REFRESH, false);
                let mut shares = Vec::new();
                while lists && wide.is_empty() && !self.prepaid && shares.len() + 1 < picked.len() {
                    let Some(core) = shared.engine.indexing.try_take() else {
                        break;
                    };
                    let Some(share) = self.pool.try_reserve(worker_bytes) else {
                        break;
                    };
                    shares.push((core, share));
                }
                // Cleared only once it succeeds: a panic counts as a failure too.
                self.refresh_failed = true;
                let (this, shared) = (&*self, &*shared);
                // Reports the first Segment's; returning early, the scope joins the others.
                let step = std::thread::scope(|scope| {
                    let others: Vec<_> = (picked[1..].iter().zip(shares))
                        .map(|(&(s, b), held)| {
                            std::thread::Builder::new()
                                .name("thoth-derived".into())
                                .spawn_scoped(scope, move || {
                                    let _held = held;
                                    this.refresh(shared, m, s, b)
                                })
                                .expect("spawn a derived refresh thread")
                        })
                        .collect();
                    let step = this.refresh(shared, m, segment, builder)?;
                    for t in others {
                        t.join().unwrap_or_else(|p| std::panic::resume_unwind(p))?;
                    }
                    Ok::<_, DerivedError>(step)
                });
                drop(wide);
                self.refresh_failed = step.is_err();
                step
            }
        };
        // A merge or refresh beside the steps ends once it is reaped.
        if !matches!(step, Ok(Step::Merging { .. } | Step::Refreshing { .. })) {
            self.ended(kind, self.build_shares, &step);
        }
        let step = step?;
        // Report what this step published.
        if let Some(m) = shared.manifests.current() {
            self.metrics.report(&m);
        }
        Ok(step)
    }

    /// This step's builders, in the schema's order after the given ones.
    fn schedule(&mut self, shared: &Arc<Shared>, m: &Manifest) {
        let retired = |id: u64| m.dropped(id);
        let mut builders: Vec<Arc<dyn SegmentIndexBuilder>> = self
            .given
            .iter()
            .filter(|b| !retired(b.definition_id()))
            .cloned()
            .collect();
        for i in m.schema.live() {
            // No first-stage index yet: nothing to build (ADR-0013).
            if matches!(
                i.definition.kind,
                crate::search::IndexKind::MultiVector { .. }
            ) {
                continue;
            }
            if builders
                .iter()
                .any(|b| b.definition_id() == i.definition_id)
            {
                continue;
            }
            let b = match self.made.get(&i.definition_id) {
                Some(b) => Arc::clone(b),
                None => match self.make(shared, m, i) {
                    Ok(b) => {
                        self.made.insert(i.definition_id, Arc::clone(&b));
                        b
                    }
                    Err(error) => {
                        if self.unbuildable.insert(i.definition_id) {
                            tracing::error!(
                                %error,
                                definition_id = i.definition_id,
                                "an Index definition cannot be built; drop it"
                            );
                        }
                        continue;
                    }
                },
            };
            builders.push(b);
        }
        self.made.retain(|id, _| !retired(*id));
        self.builders = builders;
    }

    fn make(
        &self,
        shared: &Arc<Shared>,
        m: &Manifest,
        i: &crate::schema::SchemaIndex,
    ) -> Result<Arc<dyn SegmentIndexBuilder>, DerivedError> {
        use crate::search::{Analyzer, IndexKind};
        let def = &i.definition;
        Ok(match def.kind {
            IndexKind::Vector { dims, metric } => {
                let v = crate::vector::VectorDefinition {
                    definition_id: i.definition_id,
                    field_id: def.field_id,
                    dims,
                    metric,
                };
                Arc::new(
                    crate::vector::VectorIndex::open_in(shared, v, &self.config)
                        .map_err(|e| DerivedError::Inconsistent(e.to_string()))?,
                )
            }
            IndexKind::MultiVector { .. } => {
                return Err(DerivedError::Inconsistent(format!(
                    "multi-vector definition {} has no builder",
                    i.definition_id
                )))
            }
            IndexKind::Text(ref a) => crate::search::build::builder(
                i.definition_id,
                def,
                Some(Arc::new(Analyzer::new(a))),
                self.header(m, 0),
                &self.config.text_index,
                &self.files,
                &self.build_metrics,
            ),
            IndexKind::Filter => crate::search::build::builder(
                i.definition_id,
                def,
                None,
                self.header(m, 0),
                &self.config.text_index,
                &self.files,
                &self.build_metrics,
            ),
        })
    }

    fn header(&self, m: &Manifest, first_seq: u64) -> FileHeader {
        FileHeader {
            tenant_id: m.tenant_id,
            collection_id: m.collection_id,
            origin_shard_id: m.shard_id,
            pack_id: 0,
            first_seq,
            block_codec: 0,
        }
    }

    fn staging(&self, shared: &Shared) -> Staging {
        Staging::new(
            Arc::clone(&self.files.fs),
            self.files.root.clone(),
            Arc::clone(&shared.manifests),
        )
    }

    /// The first run of `merge_fan_in` adjacent Segments of one tier whose Rowsets together
    /// fit `segments.max_rowset_doc_keys`; else, over `segments.max_segments_per_shard`, the
    /// run of any tiers holding the fewest doc keys that fits, `merge_fan_in` long or, if none
    /// is, the longest that is (at least two). `settled` (quiet for `segments.quiet_merge_after`)
    /// adds the trailing run of tier-0 Segments, however short, before that.
    fn plan_merge(&mut self, m: &Manifest, settled: bool) -> Option<std::ops::Range<usize>> {
        if self.config.memory.index_build_workers < 3 && !self.merging.is_empty() {
            return None;
        }
        // With three shares, a merge starts beside others only below each one's tier, so a long
        // top-tier merge no longer starves the small ones (thoth-ng-ds2.28: one 8-input merge
        // held the only merge slot 336 s at 18.3M and the Segments grew 18 -> 81) and no two
        // big merges run at once. The Engine's beside slots (R5) still cap them all.
        let below = (self.merging.iter().filter(|g| !g.refresh))
            .map(|g| g.tier)
            .min()
            .unwrap_or(u32::MAX);
        // Not over a Segment a merge or a refresh in flight holds: the merges' inputs stay
        // disjoint, and a merge would remove the Segment a refresh is rebuilding.
        let taken =
            |s: &SegmentInfo| (self.merging.iter()).any(|g| g.inputs.contains(&s.segment_id));
        let seg = &self.config.segments;
        let size = |r: &std::ops::Range<usize>| -> u64 {
            (m.segments[r.clone()].iter())
                .map(|s| {
                    (m.rowsets.iter())
                        .find(|r| r.rowset_id == s.rowset_id)
                        .map_or(0, |r| r.doc_keys)
                })
                .sum()
        };
        let fits = |r: &std::ops::Range<usize>| size(r) <= seg.max_rowset_doc_keys;
        let free = |r: &std::ops::Range<usize>| {
            (m.segments[r.clone()].iter()).all(|s| s.tier < below && !taken(s))
        };
        let one_tier = |r: &std::ops::Range<usize>| {
            (m.segments[r.clone()].iter()).all(|s| s.tier == m.segments[r.start].tier)
        };
        let runs = |n: usize| (0..(m.segments.len() + 1).saturating_sub(n)).map(move |i| i..i + n);
        let k = seg.merge_fan_in as usize;
        if let Some(run) = runs(k).find(|r| one_tier(r) && free(r) && fits(r)) {
            return Some(run);
        }
        // Quiet a while: the tier-0 tail merges into one tier-1 Segment, else each Shard keeps
        // up to `merge_fan_in` - 1 small ones a search probes (4 Shards at 4M: 5 Segments each,
        // 1 Shard 8, thoth-ng-egu3). Tier 0 only, so a burst after a pause rewrites its own few
        // Packs, not a tail of the higher tiers.
        let n = m.segments.len();
        let tail = n
            - (m.segments.iter().rev())
                .take_while(|s| s.tier == 0)
                .count();
        if let Some(run) = (tail..n.saturating_sub(1))
            .map(|i| i..n)
            .find(|r| settled && free(r) && fits(r))
        {
            return Some(run);
        }
        // Over the cap, searches fan out to too many Segments: merge the smallest run whatever
        // its tiers (mixed tiers, or runs of one tier over the Rowset limit, never merged).
        let over = m.segments.len() > seg.max_segments_per_shard as usize;
        let run = (2..=k)
            .rev()
            .filter(|_| over)
            .find_map(|n| runs(n).filter(|r| free(r) && fits(r)).min_by_key(size));
        // No two adjacent Segments fit: nothing will ever merge, whatever ends. Ingest and
        // builds go on over the cap.
        let stuck = over && !runs(2).any(|r| fits(&r));
        if stuck && !self.stuck_over_cap {
            tracing::warn!(
                segments = m.segments.len(),
                max_segments_per_shard = seg.max_segments_per_shard,
                max_rowset_doc_keys = seg.max_rowset_doc_keys,
                "Segments over the cap, and no two adjacent ones fit the Rowset limit"
            );
        }
        self.stuck_over_cap = stuck;
        run
    }

    /// The (Segment, definition) entries their builders report stale, and those to rebuild:
    /// every one lacking lists, else the first Segment's first stale definition. A merge's
    /// inputs wait for its output.
    fn plan_refresh(&self, m: &Manifest) -> (Vec<Entry>, Vec<Entry>) {
        let merging =
            |seg: &SegmentInfo| (self.merging.iter()).any(|g| g.inputs.contains(&seg.segment_id));
        let segments = m.segments.iter().enumerate();
        let stale: Vec<(usize, usize)> = segments
            .filter(|(_, seg)| !merging(seg))
            .flat_map(|(s, seg)| {
                self.builders
                    .iter()
                    .enumerate()
                    .filter_map(move |(b, builder)| {
                        let def = builder.definition_id();
                        builder
                            .is_stale(seg.indexes.iter().find(|i| i.definition_id == def))
                            .then_some((s, b))
                    })
            })
            .collect();
        // Missing lists first: ANN searches scan such a Segment exactly, but probe older lists
        // (thoth-ng-bfc: a retrain left them behind every entry of the older Codebook).
        let missing: Vec<(usize, usize)> = (stale.iter().copied())
            .filter(|&w| self.lacks_lists(m, w))
            .collect();
        let picked = match missing.is_empty() {
            true => stale.first().copied().into_iter().collect(),
            false => missing,
        };
        (stale, picked)
    }

    /// Whether builder `b`'s entry on Segment `s` is a vector definition's without lists of a
    /// listed Codebook.
    fn lacks_lists(&self, m: &Manifest, (s, b): (usize, usize)) -> bool {
        let id = self.builders[b].definition_id();
        matches!(self.builders[b].input(), BuildInput::Vector(_))
            && !m.segments[s]
                .indexes
                .iter()
                .any(|i| i.definition_id == id && m.codebook_of(i).is_some())
    }

    /// Visits every record of the sealed Seqs `[first, last]` in Seq order, each oversized one
    /// with the bytes it holds reserved from the pool ([`Self::hold_record`]): the visit keeps
    /// them for as long as anything holds the record.
    fn read_range(
        &self,
        shared: &Shared,
        m: &Manifest,
        first: u64,
        last: u64,
        mut visit: impl FnMut(LogRecord, Option<Reservation>) -> Result<(), DerivedError>,
    ) -> Result<(), DerivedError> {
        let failed = std::cell::RefCell::new(None);
        for p in m
            .packs
            .iter()
            .filter(|p| p.last_seq >= first && p.first_seq <= last)
        {
            let path = pack_path(&shared.paths.segments, p.pack_id);
            let hold = |bytes| match self.hold_record(bytes) {
                Ok(held) => Some(held),
                Err(e) => {
                    *failed.borrow_mut() = Some(e);
                    None
                }
            };
            read_pack_holding(&*shared.fs, &path, hold, |r, held| {
                if (first..=last).contains(&r.seq) {
                    *failed.borrow_mut() = visit(r, held.flatten()).err();
                }
                failed.borrow().is_none()
            })?;
            if let Some(e) = failed.take() {
                return Err(e);
            }
        }
        Ok(())
    }

    fn begin_builds(
        &self,
        builders: &[Arc<dyn SegmentIndexBuilder>],
        segment: &SegmentBuild,
    ) -> Result<Vec<Build>, DerivedError> {
        builders
            .iter()
            .map(|b| {
                let definition_id = b.definition_id();
                let build = b.begin(segment).map_err(|error| DerivedError::IndexBuild {
                    definition_id,
                    error,
                })?;
                Ok(Build {
                    definition_id,
                    build,
                })
            })
            .collect()
    }

    /// Finishes every definition's build and returns their entries for the Segment. Files are
    /// named `d{definition}-s{segment}`, then `-b{manifest}` for a backfill.
    fn finish_builds(
        &self,
        builds: Vec<Build>,
        staging: &mut Staging,
        segment: &SegmentBuild,
        backfill_of: Option<u64>,
    ) -> Result<Vec<SegmentIndex>, DerivedError> {
        let mut out = Vec::with_capacity(builds.len());
        for Build {
            definition_id,
            build,
        } in builds
        {
            let mut output = IndexOutput {
                staging: &mut *staging,
                prefix: prefix(definition_id, segment.segment_id, backfill_of),
                files: Vec::new(),
            };
            build
                .finish(&mut output)
                .map_err(|error| DerivedError::IndexBuild {
                    definition_id,
                    error,
                })?;
            out.push(SegmentIndex {
                definition_id,
                rowset_id: segment.rowset_id,
                files: output.files,
            });
        }
        debug_assert!(out.iter().all(|i| i.rowset_id == segment.rowset_id));
        self.files.fs.crash_point("segment.indexes_synced")?;
        Ok(out)
    }

    /// The worker's reservation less its own buffers: the Rowset write buffer, one block's
    /// compressed and raw copies (an oversized record is held once, reserved from the pool
    /// beside the share: [`Self::hold_record`], thoth-ng-ds2.70) and the batches fed to
    /// builds on threads of their own (`feed`), plus, building from a Pack, the Projection chunk
    /// and its encoding; split equally among the `builders` that run together.
    fn builder_memory(&self, projecting: bool, builders: usize) -> u64 {
        let c = &self.config;
        let own = (3 + FED_BATCHES * FED_BATCH_BLOCKS) * c.pack.block_target_max_bytes
            + if projecting {
                2 * c.projection.chunk_bytes
            } else {
                0
            };
        let shares = c
            .memory
            .index_build_worker_bytes
            .saturating_mul(self.build_shares);
        shares.saturating_sub(own) / builders.max(1) as u64
    }

    /// The further worker shares work of `kind` takes after one failed over its shares, up to
    /// one fewer than it asks for ([`Self::wide`]): each only while it is free and nothing
    /// queues on the pool, as a further build thread's, and `beside` the steps only while a
    /// whole share stays free for them (R5). Its builds split them all ([`Self::build_shares`]).
    fn widen(&mut self, kind: usize, beside: bool) -> Vec<Reservation> {
        let share = self.config.memory.index_build_worker_bytes;
        let mut held = Vec::new();
        while (held.len() as u64) + 1 < self.wide[kind] && self.pool.waiting() == 0 {
            let Some(r) = self.pool.try_reserve(share) else {
                break;
            };
            if beside && self.pool.try_reserve(share).is_none() {
                break;
            }
            held.push(r);
        }
        self.build_shares = 1 + held.len() as u64;
        held
    }

    /// Records how work of `kind` on `shares` worker shares ended. Over its shares, it fails
    /// the same way every retry (the shares and the work picked next are the same), so the next
    /// asks for one more, up to the pool; once one succeeds on every share asked for, one again.
    fn ended(&mut self, kind: usize, shares: u64, done: &Result<Step, DerivedError>) {
        let wide = &mut self.wide[kind];
        match done {
            Err(DerivedError::IndexBuild {
                error: IndexBuildError::OverBudget { .. },
                ..
            }) => {
                let pool = u64::from(self.config.memory.index_build_workers);
                *wide = (*wide).max(shares + 1).min(pool.max(1));
            }
            Ok(_) if shares >= *wide => *wide = 1,
            _ => {}
        }
        if let Err(DerivedError::NoRoomForRecord { .. }) = done {
            self.prepay = true;
        }
    }

    /// Bytes the next step reserves: a worker share, and `HELD_RECORD_BYTES` beside it after a
    /// build found no room for an oversized record ([`Self::hold_record`]).
    pub(crate) fn step_bytes(&self) -> u64 {
        let held = if self.prepay { HELD_RECORD_BYTES } else { 0 };
        self.config.memory.index_build_worker_bytes + held
    }

    /// Reserves an oversized record's `bytes` (F11) from the pool for as long as the build holds
    /// the record, beside the build's share, before it is read: at once if free, else waiting up
    /// to `projection.backoff_interval`. The wait holds the share, so it is bounded: past it, the
    /// step fails, drops its shares and the next reserves `HELD_RECORD_BYTES` with its share,
    /// waiting with nothing held (INVARIANTS R5). A prepaid step's record takes none: its
    /// reservation holds one, and its build holds one at a time.
    fn hold_record(&self, bytes: u64) -> Result<Option<Reservation>, DerivedError> {
        if self.prepaid {
            return Ok(None);
        }
        let backoff = self.config.projection.backoff_interval;
        (self.pool.try_reserve(bytes))
            .or_else(|| self.pool.reserve_within(bytes, backoff, None))
            .map(Some)
            .ok_or(DerivedError::NoRoomForRecord { bytes })
    }

    fn take_id(&mut self) -> u64 {
        let id = self.next_id;
        self.next_id += 1;
        id
    }

    /// Builds a Segment per range on the step's own thread and one thread per core and worker
    /// share in `shares`, every thread taking the next range as it finishes one, and publishes
    /// each in Seq order as soon as those before it are. A failed or panicking build stops new
    /// ones and publishes the ones before it; the step fails with its error or re-raises its
    /// panic. A one-thread step spawns nothing, so every build's metrics reach a caller's
    /// telemetry scope; the step's thread publishes between its builds.
    fn build(
        &mut self,
        shared: &Shared,
        m: &Manifest,
        ranges: &[(u64, u64)],
        shares: Vec<(crate::cores::Core, Reservation)>,
    ) -> Result<Step, DerivedError> {
        use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering::Relaxed};
        let ids: Vec<u64> = ranges.iter().map(|_| self.take_id()).collect();
        let this = &*self;
        let (next, stop) = (AtomicUsize::new(0), AtomicBool::new(false));
        // The next range's build, or `None` once stopped or none is left. Panics are caught, so
        // the step stops new builds and re-raises the build's own panic, not the scope's.
        let build_next = || -> Option<(usize, Outcome)> {
            if stop.load(Relaxed) {
                return None;
            }
            let i = next.fetch_add(1, Relaxed);
            let &(first, last) = ranges.get(i)?;
            let built = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                this.build_one(shared, m, ids[i], first, last)
            }));
            Some((i, built))
        };
        std::thread::scope(|scope| {
            let (tx, rx) = std::sync::mpsc::channel();
            for held in shares {
                let tx = tx.clone();
                std::thread::Builder::new()
                    .name("thoth-derived".into())
                    .spawn_scoped(scope, move || {
                        let _held = held;
                        while let Some(built) = build_next() {
                            // Between Packs its core and share go back to a queued training or
                            // Shard (thoth-ng-gz4: one waited out whole steps); the step's own
                            // thread builds the rest.
                            if tx.send(built).is_err() || this.pool.waiting() > 0 {
                                return;
                            }
                        }
                    })
                    .expect("spawn a derived build thread");
            }
            drop(tx);
            let mut p = Publishing {
                ready: BTreeMap::new(),
                published: 0,
                failed: None,
            };
            let mut own = true;
            loop {
                let built = if own { build_next() } else { None };
                own = built.is_some();
                let arrived = match built {
                    Some(b) => Some(b),
                    // Nothing left to build here: wait for the other threads.
                    None => rx.recv().ok(),
                };
                let Some((i, b)) = arrived else { break };
                p.take(i, b, &stop);
                while let Ok((i, b)) = rx.try_recv() {
                    p.take(i, b, &stop);
                }
                if let Err(e) = p.publish_ready(this, shared) {
                    stop.store(true, Relaxed);
                    return Err(e);
                }
            }
            match p.failed {
                Some((_, Ok(e))) => Err(e),
                Some((_, Err(panic))) => std::panic::resume_unwind(panic),
                None => Ok(Step::Built {
                    first_seq: ranges[0].0,
                    last_seq: ranges[ranges.len() - 1].1,
                }),
            }
        })
    }

    /// Where a Segment built from Seq `first` of a Pack ending at `last` ends: `last`, unless
    /// its Puts exceed `segments.max_rowset_doc_keys`; then the end of its last Batch that keeps
    /// them within it, or of its first Batch if none does (one Batch is at most
    /// `MAX_BATCH_RECORDS`). A Segment never ends inside a Batch, which a search would see
    /// half of.
    ///
    /// shortcut: each Segment of such a Pack scans it once more, whole; cache the ends if one
    /// ever matters (a Pack holds at most a few million Puts at the default sizes).
    fn build_end(
        &self,
        shared: &Shared,
        m: &Manifest,
        first: u64,
        last: u64,
    ) -> Result<u64, DerivedError> {
        let cap = self.config.segments.max_rowset_doc_keys;
        // Every record has its own Seq, so a range of at most `cap` Seqs holds at most `cap` Puts.
        if last - first < cap {
            return Ok(last);
        }
        let (mut puts, mut end) = (0u64, None);
        self.read_range(shared, m, first, last, |r, _| {
            match r.body {
                RecordBody::Put(_) => puts += 1,
                RecordBody::BatchCommit(_) if puts <= cap || end.is_none() => end = Some(r.seq),
                _ => {}
            }
            Ok(())
        })?;
        Ok(if puts <= cap {
            last
        } else {
            end.unwrap_or(last)
        })
    }

    /// One Segment's Rowset, Projections and indexes over `[first, last]`, staged.
    fn build_one(
        &self,
        shared: &Shared,
        m: &Manifest,
        id: u64,
        first: u64,
        last: u64,
    ) -> Result<Built, DerivedError> {
        let segment = SegmentBuild {
            segment_id: id,
            rowset_id: id,
            first_seq: first,
            last_seq: last,
            tier: 0,
            memory_bytes: self.builder_memory(true, self.builders.len()),
        };
        let mut staging = self.staging(shared);
        let mut rowset = RowsetFile::create(
            &mut staging,
            self.header(m, first),
            id,
            self.files.read_chunk,
        )?;
        let builds = self.begin_builds(&self.builders, &segment)?;
        let mut chunks = Vec::new();
        let mut chunk = Chunk::new(first, id);
        let origin = m.shard_id;
        let chunk_bytes = self.config.projection.chunk_bytes as usize;
        let started = std::time::Instant::now();
        let mut fed = started;
        let (builds, times) = Feed::run(&shared.engine.indexing, self.fed, builds, |feed| {
            let read = self.read_range(shared, m, first, last, |r, held| {
                let RecordBody::Put(put) = r.body else {
                    return Ok(());
                };
                let key = DocKey {
                    origin_shard_id: origin,
                    put_seq: r.seq,
                };
                let ordinal = rowset.push(key)?;
                // Projected first: the Feed takes the Put over (thoth-ng-ds2.70).
                // The chunk, the Put's decoding and its columns stay within `chunk_bytes`, so
                // the chunk and its encoding within twice that (thoth-ng-ds2.29). A Put too
                // large to project adds invalid rows only and writes no chunk, so a large
                // record is never held beside an encoding (thoth-ng-ds2.69).
                let room = chunk_bytes.saturating_sub(chunk.bytes);
                let cost = Chunk::cost(&put.payload, room);
                let project = cost <= chunk_bytes;
                if project && cost > room && chunk.first_put_seq.is_some() {
                    let full = std::mem::replace(&mut chunk, Chunk::new(r.seq, id));
                    chunks.push(full.write(self, &mut staging, r.seq - 1)?);
                }
                chunk.add(self, m, r.seq, &put, project)?;
                if project && chunk.bytes >= chunk_bytes {
                    let full = std::mem::replace(&mut chunk, Chunk::new(r.seq + 1, id));
                    chunks.push(full.write(self, &mut staging, r.seq)?);
                }
                feed.add(ordinal, key, put, held)
            });
            fed = std::time::Instant::now();
            read
        })?;
        let joined = std::time::Instant::now();
        if chunk.first_seq <= last {
            chunks.push(chunk.write(self, &mut staging, last)?);
        }
        let doc_keys = rowset.finish(last)?;
        let tailed = std::time::Instant::now();
        let indexes = self.finish_builds(builds, &mut staging, &segment, None)?;
        let ms = |d: std::time::Duration| d.as_millis() as u64;
        // One line per Pack build, off unless `thoth::build_step` is enabled at debug (as the
        // build-step line): the feed (reading, Projections, inline builds; `blocked` on a full
        // queue), the wait for the build threads (`starved`: the longest one waited for
        // batches), the last chunk and the Rowset (`tail`), the finishes on this thread.
        tracing::debug!(
            target: "thoth::build_step",
            segment = id,
            docs = doc_keys,
            threaded = times.threaded,
            feed_ms = ms(fed - started),
            blocked_ms = ms(times.blocked),
            starved_ms = ms(times.starved),
            join_ms = ms(joined - fed),
            tail_ms = ms(tailed - joined),
            finish_ms = ms(tailed.elapsed()),
            total_ms = ms(started.elapsed()),
            "pack build"
        );
        Ok(Built {
            staging,
            chunks,
            rowset: RowsetInfo {
                rowset_id: id,
                first_seq: first,
                last_seq: last,
                doc_keys,
            },
            segment: SegmentInfo {
                segment_id: id,
                rowset_id: id,
                first_seq: first,
                last_seq: last,
                tier: 0,
                indexes,
            },
        })
    }

    /// Commits a built Segment's files and publishes it. Projection coverage is read from the
    /// latest manifest, which a Segment published earlier in the same step may have moved.
    fn publish_built(&self, shared: &Shared, built: Built) -> Result<(), DerivedError> {
        let Built {
            mut staging,
            chunks,
            rowset,
            segment,
        } = built;
        staging.commit()?;
        let last = segment.last_seq;
        let m = shared
            .manifests
            .current()
            .expect("an open Shard has a manifest");
        let mut coverage: BTreeMap<u32, u64> = m
            .derived_checkpoints
            .projection_seq
            .iter()
            .map(|&(f, _)| (f, last))
            .collect();
        for c in &chunks {
            coverage.extend(c.fields.iter().map(|&f| (u32::from(f), last)));
        }
        shared.publish(ManifestDelta {
            add_projections: chunks,
            projection_seq: coverage.into_iter().collect(),
            add_rowsets: vec![rowset],
            add_segments: vec![segment],
            sums: staging.sums(),
            ..Default::default()
        })?;
        drop(staging);
        Ok(())
    }

    /// Merges adjacent Segments into one of the next tier (of their highest tier if they mix
    /// tiers): a new Rowset of the entries the pinned visibility generation does not exclude,
    /// and every definition's entry merged from its inputs' files, or rebuilt from the Packs
    /// over the new Rowset where it cannot be.
    fn merge(
        &self,
        shared: &Shared,
        m: &Manifest,
        run: std::ops::Range<usize>,
        id: u64,
    ) -> Result<Step, DerivedError> {
        let started = std::time::Instant::now();
        let inputs = &m.segments[run];
        let (first, last) = (inputs[0].first_seq, inputs[inputs.len() - 1].last_seq);
        let top = inputs.iter().map(|s| s.tier).max().unwrap_or(0);
        let cross_tier = inputs.iter().any(|s| s.tier != top);
        let segment = SegmentBuild {
            segment_id: id,
            rowset_id: id,
            first_seq: first,
            last_seq: last,
            tier: if cross_tier { top } else { top + 1 },
            memory_bytes: self.builder_memory(false, self.builders.len()),
        };
        let mut staging = self.staging(shared);
        let mut rowset = RowsetFile::create(
            &mut staging,
            self.header(m, first),
            id,
            self.files.read_chunk,
        )?;
        // A Revision the generation excludes is dead for good: deleted, or killed by a Put
        // inside the Segments (a deferred exclusion counts only once they cover its killer).
        // So every live key keeps a Revision in some Segment, and nothing excluded comes back.
        // One the generation has not caught up with yet stays; a later merge drops it.
        let v = &m.visibility;
        let excluded = crate::log::view::Exclusions::new(m, &[&v.direct, &v.jobs], &v.deferred)
            .within(shared, first, last)?;
        let mut readers = Vec::with_capacity(inputs.len());
        let mut remaps: Vec<Remap> = Vec::with_capacity(inputs.len());
        for s in inputs {
            let r = self.files.rowset(rowset_info(m, s)?)?;
            let mut remap = Remap::new(rowset.writer.count() as u32);
            r.for_each(self.files.read_chunk, |key| {
                let live = !excluded.contains(key.put_seq);
                remap.push(live);
                if live {
                    rowset.push(key)?;
                }
                Ok(())
            })?;
            readers.push(r);
            remaps.push(remap);
        }
        let dropped: u64 = remaps.iter().map(|r| u64::from(r.len() - r.live())).sum();
        let doc_keys = rowset.finish(last)?;
        let mut indexes = Vec::with_capacity(self.builders.len());
        let mut rebuild = Vec::new();
        for b in &self.builders {
            let definition_id = b.definition_id();
            let ins: Vec<MergeInput> = inputs
                .iter()
                .zip(&remaps)
                .map(|(s, remap)| MergeInput {
                    segment: s,
                    index: s.indexes.iter().find(|i| i.definition_id == definition_id),
                    remap,
                })
                .collect();
            let mut out = IndexOutput {
                staging: &mut staging,
                prefix: prefix(definition_id, id, None),
                files: Vec::new(),
            };
            let merged = !self.rebuild_merges
                && b.merge(&segment, &ins, &mut out)
                    .map_err(|error| DerivedError::IndexBuild {
                        definition_id,
                        error,
                    })?;
            if merged {
                indexes.push(SegmentIndex {
                    definition_id,
                    rowset_id: id,
                    files: out.files,
                });
            } else {
                rebuild.push(Arc::clone(b));
            }
        }
        if !rebuild.is_empty() {
            let builds = self.begin_builds(&rebuild, &segment)?;
            let mut merged = MergedKeys {
                inputs: readers.iter().zip(&remaps).collect(),
                at: 0,
                ordinal: 0,
            };
            // A Rowset entry no record matches is a dead Revision canonical compaction dropped,
            // given as a Put that holds nothing, as a rebuild gives it.
            let none = Put {
                pk: Vec::new(),
                vectors: Vec::new(),
                payload_encoding: PayloadEncoding::Cbor,
                payload: thoth_format::encode_payload(&[]),
            };
            let (builds, _) = Feed::run(&shared.engine.indexing, self.fed, builds, |feed| {
                let mut next = merged.next()?;
                self.read_range(shared, m, first, last, |r, held| {
                    let RecordBody::Put(put) = r.body else {
                        return Ok(());
                    };
                    let mut put = Some((put, held));
                    while let Some((o, key)) = next.filter(|(_, k)| k.put_seq <= r.seq) {
                        let given = (key.put_seq == r.seq).then(|| put.take()).flatten();
                        let (p, held) = given.unwrap_or_else(|| (none.clone(), None));
                        feed.add(o, key, p, held)?;
                        next = merged.next()?;
                    }
                    Ok(())
                })?;
                while let Some((o, key)) = next {
                    feed.add(o, key, none.clone(), None)?;
                    next = merged.next()?;
                }
                Ok(())
            })?;
            indexes.extend(self.finish_builds(builds, &mut staging, &segment, None)?);
            // In the builders' order, as a build lists them.
            indexes.sort_by_key(|i| {
                self.builders
                    .iter()
                    .position(|b| b.definition_id() == i.definition_id)
            });
        } else {
            self.files.fs.crash_point("segment.indexes_synced")?;
        }
        staging.commit()?;
        // Searches switch to the Segment at its publish: warm what they read first (g9mq).
        let warming = std::time::Instant::now();
        let rels: Vec<String> = std::iter::once(rowset_path(id))
            .chain(indexes.iter().flat_map(|i| i.files.iter().cloned()))
            .collect();
        let until = warming + warm::WARM_LIMIT;
        let warmed = warm::warm(&*self.files.fs, &self.files.root, &rels, until, true);
        let warm_seconds = warming.elapsed().as_secs_f64();
        let info = SegmentInfo {
            segment_id: id,
            rowset_id: id,
            first_seq: first,
            last_seq: last,
            tier: segment.tier,
            indexes,
        };
        // Then what fits in memory is loaded (the IVF lists), and the first reads of the rest
        // read again last, so the first searches find them cached (thoth-ng-o1qu.7).
        let loaded: Vec<&String> = (info.indexes.iter())
            .filter(|i| {
                (self.builders.iter())
                    .any(|b| b.definition_id() == i.definition_id && b.preload(&info, doc_keys))
            })
            .flat_map(|i| &i.files)
            .collect();
        let cold: Vec<String> = rels.into_iter().filter(|r| !loaded.contains(&r)).collect();
        let retouching = std::time::Instant::now();
        let until = retouching + warm::RETOUCH_LIMIT;
        let retouched = warm::warm(&*self.files.fs, &self.files.root, &cold, until, false);
        let retouch_seconds = retouching.elapsed().as_secs_f64();
        shared.publish(ManifestDelta {
            remove_segments: inputs.iter().map(|s| s.segment_id).collect(),
            add_rowsets: vec![RowsetInfo {
                rowset_id: id,
                first_seq: first,
                last_seq: last,
                doc_keys,
            }],
            add_segments: vec![info],
            sums: staging.sums(),
            ..Default::default()
        })?;
        drop(staging);
        self.metrics.merges.increment(1);
        self.metrics.dead_dropped.increment(dropped);
        tracing::info!(
            segment_id = id,
            inputs = inputs.len(),
            tier = segment.tier,
            cross_tier,
            doc_keys,
            dropped,
            seconds = started.elapsed().as_secs_f64(),
            warm_bytes = warmed.bytes,
            warm_seconds,
            warm_done = warmed.done,
            retouch_seconds,
            retouch_done = retouched.done,
            "merged Segments"
        );
        Ok(Step::Merged {
            segment_id: id,
            inputs: inputs.len(),
            dropped,
        })
    }

    /// Rebuilds one definition over one Segment's Rowset, as it stands, and publishes it in
    /// place of the definition's old entry there. The other definitions are untouched.
    fn refresh(
        &self,
        shared: &Shared,
        m: &Manifest,
        segment: usize,
        builder: usize,
    ) -> Result<Step, DerivedError> {
        let started = std::time::Instant::now();
        let s = &m.segments[segment];
        let info = rowset_info(m, s)?;
        let b = Arc::clone(&self.builders[builder]);
        let input = b.input();
        let build = SegmentBuild {
            segment_id: s.segment_id,
            rowset_id: s.rowset_id,
            first_seq: s.first_seq,
            last_seq: s.last_seq,
            tier: s.tier,
            // Its one builder runs alone.
            memory_bytes: self.builder_memory(matches!(input, BuildInput::Field(_)), 1),
        };
        let definition_id = b.definition_id();
        let mut one = Build {
            definition_id,
            build: b.begin(&build).map_err(|error| DerivedError::IndexBuild {
                definition_id,
                error,
            })?,
        };
        let mut staging = self.staging(shared);
        let rowset = self.files.rowset(info)?;
        if let BuildInput::Field(field) = input {
            self.read_projected(shared, m, s, &rowset, field, |o, key, put| {
                one.add(o, key, put)
            })?;
        } else {
            // A Rowset entry no record matches is a dead Revision canonical compaction
            // dropped (CC2): never visible, it is given as a Put that holds nothing.
            let dropped = Put {
                pk: Vec::new(),
                vectors: Vec::new(),
                payload_encoding: PayloadEncoding::Cbor,
                payload: thoth_format::encode_payload(&[]),
            };
            let mut next = 0u32;
            // The record's reservation is held until the visit ends: the build has added it.
            self.read_range(shared, m, s.first_seq, s.last_seq, |r, _held| {
                let RecordBody::Put(put) = &r.body else {
                    return Ok(());
                };
                while u64::from(next) < rowset.len() {
                    let key = rowset.doc_key(next)?;
                    if key.put_seq > r.seq {
                        break;
                    }
                    next += 1;
                    if key.put_seq == r.seq {
                        one.add(next - 1, key, put)?;
                        break;
                    }
                    one.add(next - 1, key, &dropped)?;
                }
                Ok(())
            })?;
            while u64::from(next) < rowset.len() {
                one.add(next, rowset.doc_key(next)?, &dropped)?;
                next += 1;
            }
        }
        let old = s.indexes.iter().find(|i| i.definition_id == definition_id);
        let backfill_of = old.is_none().then_some(m.manifest_id);
        let index = self
            .finish_builds(vec![one], &mut staging, &build, backfill_of)?
            .pop()
            .expect("one definition built");
        if old.is_some_and(|o| o.files.iter().any(|f| index.files.contains(f))) {
            return Err(DerivedError::Inconsistent(format!(
                "definition {definition_id} rebuilt Segment {} under a published file name",
                s.segment_id
            )));
        }
        staging.commit()?;
        shared.publish(ManifestDelta {
            replace_indexes: vec![(s.segment_id, index)],
            sums: staging.sums(),
            ..Default::default()
        })?;
        drop(staging);
        // Logged as merges are: a rebuild holds a worker share as long, and without this a soak
        // told a retrain's rebuilds from its merges only by their Pack reads (thoth-ng-ea8).
        tracing::info!(
            segment_id = s.segment_id,
            definition_id,
            doc_keys = info.doc_keys,
            seconds = started.elapsed().as_secs_f64(),
            "refreshed a Segment's definition"
        );
        Ok(Step::Refreshed {
            segment_id: s.segment_id,
            definition_id,
        })
    }
}

impl Deriver {
    /// Feeds every Rowset entry of `s` to `add`, with a Put that holds only the field `input`
    /// reads, taken from the Segment's field Projections. A Revision compaction dropped is fed as
    /// holding nothing, as the Pack path feeds it: it is looked for in the Packs only when the
    /// visibility generation excludes it, since compaction drops only what it excludes (a
    /// dropped one whose exclusion is still deferred is visible, and fed as projected). A
    /// compacted chunk (CC9) lacks only rows of Revisions the generation excludes, as a
    /// merge's Rowset does, so every live Seq still finds its row, and a dead one is fed as
    /// holding nothing, which no search shows. An invalid field row (J2) is fed its Put's
    /// payload whole, read from the Packs, as the Pack path feeds it: a key twice then holds
    /// nothing for every definition.
    fn read_projected(
        &self,
        shared: &Shared,
        m: &Manifest,
        s: &SegmentInfo,
        rowset: &RowsetReader,
        field: u16,
        mut add: impl FnMut(u32, DocKey, &Put) -> Result<(), DerivedError>,
    ) -> Result<(), DerivedError> {
        let chunks: Vec<&ProjectionChunk> = m
            .projections
            .iter()
            .filter(|c| c.first_seq >= s.first_seq && c.last_seq <= s.last_seq)
            .collect();
        let empty = thoth_format::encode_payload(&[]);
        let (mut at, mut loaded) = (0, None);
        let mut fields = None;
        let v = &m.visibility;
        let excluded = crate::log::view::Exclusions::new(m, &[&v.direct, &v.jobs], &v.deferred);
        for o in 0..rowset.len() as u32 {
            let key = rowset.doc_key(o)?;
            while chunks.get(at).is_some_and(|c| c.last_seq < key.put_seq) {
                at += 1;
            }
            let Some(chunk) = chunks.get(at).filter(|c| c.first_seq <= key.put_seq) else {
                return Err(DerivedError::Inconsistent(format!(
                    "no Projection chunk of Segment {} holds Seq {}",
                    s.segment_id, key.put_seq
                )));
            };
            if loaded != Some(at) {
                fields = self.files.field(chunk, field)?;
                loaded = Some(at);
            }
            let mut put = Put {
                pk: Vec::new(),
                vectors: Vec::new(),
                payload_encoding: PayloadEncoding::Cbor,
                payload: empty.clone(),
            };
            if excluded.contains(shared, key.put_seq)? && shared.read_put_in(m, key)?.is_none() {
                add(o, key, &put)?;
                continue;
            }
            match fields.as_ref().and_then(|p| p.get(key.put_seq)) {
                Some(Projected::Invalid) => {
                    if let Some(r) = shared.read_put_in(m, key)? {
                        put.payload = r.payload;
                    }
                }
                Some(row) => {
                    let v = row.to_cbor()?.expect("a valid row");
                    put.payload = thoth_format::encode_payload(&[(field, v)]);
                }
                None => {}
            }
            add(o, key, &put)?;
        }
        Ok(())
    }
}

/// What a Deriver repairs at start so that every file the manifest references exists:
/// Codebooks whose file is missing are marked lost, and derived state rolls back to just
/// before the first Segment whose Rowset or index files are missing, that holds a Projection
/// chunk with a missing file, or whose index files were built against a missing Codebook.
fn repair(m: &Manifest, exists: impl Fn(&str) -> bool) -> (Option<u64>, Vec<(u64, u64)>) {
    let lost: Vec<&CodebookInfo> = (m.codebooks.iter())
        .filter(|c| !c.lost && !exists(&c.path()))
        .collect();
    let segment_ok = |s: &SegmentInfo| {
        exists(&rowset_path(s.rowset_id))
            && s.indexes
                .iter()
                .all(|i| i.files.iter().all(|f| exists(f)) && !lost.iter().any(|c| c.built(i)))
            && m.projections
                .iter()
                .filter(|c| c.first_seq >= s.first_seq && c.last_seq <= s.last_seq)
                .all(|c| c.files().all(|f| exists(&f)))
    };
    let rollback = m
        .segments
        .iter()
        .find(|s| !segment_ok(s))
        .map(|s| s.first_seq - 1);
    let lost = lost.iter().map(|c| (c.definition_id, c.version)).collect();
    (rollback, lost)
}

/// A definition's file names on a Segment: `d{definition}-s{segment}`, then `-b{manifest}` for
/// a backfill.
fn prefix(definition_id: u64, segment_id: u64, backfill_of: Option<u64>) -> String {
    match backfill_of {
        None => format!("d{definition_id}-s{segment_id:06}"),
        // A definition dropped and registered again may still have its old files on the
        // Segment under a pin: never rename over them.
        Some(m) => format!("d{definition_id}-s{segment_id:06}-b{m:06}"),
    }
}

fn rowset_info<'m>(m: &'m Manifest, s: &SegmentInfo) -> Result<&'m RowsetInfo, DerivedError> {
    m.rowsets
        .iter()
        .find(|r| r.rowset_id == s.rowset_id)
        .ok_or_else(|| {
            DerivedError::Inconsistent(format!("Segment {} without its Rowset", s.segment_id))
        })
}

/// A merge's new Rowset entries in ordinal order, read back from its inputs' Rowsets.
struct MergedKeys<'a> {
    inputs: Vec<(&'a RowsetReader, &'a Remap)>,
    at: usize,
    ordinal: u32,
}

impl MergedKeys<'_> {
    fn next(&mut self) -> Result<Option<(u32, DocKey)>, DerivedError> {
        while let Some((r, remap)) = self.inputs.get(self.at) {
            let o = self.ordinal;
            if o >= remap.len() {
                (self.at, self.ordinal) = (self.at + 1, 0);
                continue;
            }
            self.ordinal += 1;
            if let Some(merged) = remap.get(o) {
                return Ok(Some((merged, r.doc_key(o)?)));
            }
        }
        Ok(None)
    }
}

/// The `shard` label of per-Shard gauges (`ShardIdentity::label`).
fn shard_label(m: &Manifest) -> String {
    ShardIdentity {
        tenant_id: m.tenant_id,
        collection_id: m.collection_id,
        shard_id: m.shard_id,
    }
    .label()
}

/// Handles on `identity`'s derived gauges, zeroed when its Shard closes.
pub(crate) fn shard_gauges(identity: &ShardIdentity) -> [::metrics::Gauge; 4] {
    metrics::shard_gauges(&identity.label())
}

enum Work {
    Build(u64, u64),
    Merge(std::ops::Range<usize>),
    /// Segment and builder positions.
    Refresh(usize, usize),
}

impl Work {
    const BUILD: usize = 0;
    const MERGE: usize = 1;
    const REFRESH: usize = 2;

    /// Its index in [`Deriver::wide`].
    fn kind(&self) -> usize {
        match self {
            Work::Build(..) => Self::BUILD,
            Work::Merge(_) => Self::MERGE,
            Work::Refresh(..) => Self::REFRESH,
        }
    }
}

/// A Segment built from Packs, its files staged and not yet published.
struct Built {
    staging: Staging,
    chunks: Vec<ProjectionChunk>,
    rowset: RowsetInfo,
    segment: SegmentInfo,
}

struct Build {
    definition_id: u64,
    build: Box<dyn SegmentIndexBuild>,
}

impl Build {
    fn add(&mut self, ordinal: u32, key: DocKey, put: &Put) -> Result<(), DerivedError> {
        let definition_id = self.definition_id;
        self.build
            .add(ordinal, key, put)
            .map_err(|error| DerivedError::IndexBuild {
                definition_id,
                error,
            })
    }
}

/// Puts batched for the builds on threads of their own, about `FED_BATCH_BLOCKS` blocks' worth
/// each.
type Batch = Arc<Fed>;

/// A batch's Puts, moved in, never cloned (thoth-ng-ds2.70). One that ends with an oversized
/// Put holds its reservation, and tells the reader once the last thread has dropped it.
struct Fed {
    puts: Vec<(u32, DocKey, Put)>,
    held: Option<Reservation>,
    done: Option<std::sync::mpsc::Sender<()>>,
}

impl Drop for Fed {
    fn drop(&mut self) {
        // The Puts and then their reservation go before the reader hears, so it never reads
        // the next oversized record beside this one.
        drop(std::mem::take(&mut self.puts));
        drop(self.held.take());
        if let Some(done) = self.done.take() {
            let _ = done.send(());
        }
    }
}

/// A fed batch's size in blocks, and how many batches queue for each build thread: enough
/// that the reading thread reads on through a text build's analysis pauses, and the build
/// builds on through the reader's chunk writes and page reads (thoth-ng-0q4: a queue of one
/// 256 KiB batch left each waiting on the other a third of the time).
const FED_BATCH_BLOCKS: u64 = 4;
const FED_QUEUE: usize = 4;

/// Batches alive at once while builds are fed on threads: one filling, and per thread
/// `FED_QUEUE` queued and one being built from, the same batches for every thread.
const FED_BATCHES: u64 = FED_QUEUE as u64 + 2;

/// A Put's bytes held in memory, as batches count them.
fn put_bytes(put: &Put) -> usize {
    put.pk.len() + put.record_bytes()
}

/// What a build thread hands back: its build, and how long it waited for batches.
type Threaded = Result<(Build, std::time::Duration), DerivedError>;

/// Hands a Segment's Puts to its builds: inline to some, batched to the threads of others.
struct Feed<'s, 'e> {
    scope: &'s std::thread::Scope<'s, 'e>,
    /// The Engine's indexing cores; `None` for a lone build, which builds inline, as a thread
    /// would leave the reading one only reading.
    cores: Option<Cores>,
    /// Highest `thread_rank` first.
    inline: Vec<(usize, Build)>,
    threads: Vec<std::sync::mpsc::SyncSender<Batch>>,
    joins: Vec<(usize, std::thread::ScopedJoinHandle<'s, Threaded>)>,
    batch: Vec<(u32, DocKey, Put)>,
    /// The reservation of the oversized Put that ends `batch`, if one does.
    held: Option<Reservation>,
    bytes: usize,
    /// A batch's bytes, and how many batches queue for each thread.
    fed: (usize, usize),
    times: FeedTimes,
}

/// Where a feed's time went, for the `thoth::build_step` Pack lines: the reading thread blocked
/// on a full queue (a build thread behind it), and the longest any build thread waited for a
/// batch (the reading thread behind it).
#[derive(Default)]
struct FeedTimes {
    blocked: std::time::Duration,
    starved: std::time::Duration,
    threaded: usize,
}

impl<'s, 'e> Feed<'s, 'e> {
    /// Runs `read`, which hands every Put to the [`Feed`], and returns the builds once each
    /// has had them all, in their order. Free indexing cores go to the builds that want a
    /// thread, the highest `thread_rank` first, each then running on a thread of its own; the
    /// others are fed inline on this one, so a cheap build leaves its core to the costly ones.
    /// One that found no core takes one between batches once a core is free, so an analysis
    /// thread holding it a moment does not leave it inline for the whole build (thoth-ng-mmc).
    /// A build that fails stops taking Puts, and its error is returned once `read` has run.
    fn run(
        cores: &Cores,
        fed: (usize, usize),
        builds: Vec<Build>,
        read: impl FnOnce(&mut Feed) -> Result<(), DerivedError>,
    ) -> Result<(Vec<Build>, FeedTimes), DerivedError> {
        let cores = (builds.len() > 1).then(|| cores.clone());
        let mut inline: Vec<(usize, Build)> = builds.into_iter().enumerate().collect();
        inline.sort_by_key(|(_, b)| std::cmp::Reverse(b.build.thread_rank()));
        std::thread::scope(|scope| {
            let mut feed = Feed {
                scope,
                cores,
                inline,
                threads: Vec::new(),
                joins: Vec::new(),
                batch: Vec::new(),
                held: None,
                bytes: 0,
                fed,
                times: FeedTimes::default(),
            };
            feed.take_cores();
            let read = read(&mut feed).and_then(|()| feed.flush());
            let inline = std::mem::take(&mut feed.inline);
            let joins = std::mem::take(&mut feed.joins);
            let mut times = std::mem::take(&mut feed.times);
            times.threaded = joins.len();
            drop(feed); // hangs up: the threads finish their last batch
            let mut built: Vec<(usize, Result<Build, DerivedError>)> =
                inline.into_iter().map(|(i, b)| (i, Ok(b))).collect();
            for (i, join) in joins {
                match join.join() {
                    Ok(b) => built.push((
                        i,
                        b.map(|(b, starved)| {
                            times.starved = times.starved.max(starved);
                            b
                        }),
                    )),
                    Err(panic) => std::panic::resume_unwind(panic),
                }
            }
            read?;
            built.sort_by_key(|&(i, _)| i);
            let built = built
                .into_iter()
                .map(|(_, b)| b)
                .collect::<Result<_, _>>()?;
            Ok((built, times))
        })
    }

    /// Moves the inline builds that want a thread onto threads of their own, the highest rank
    /// first, while indexing cores are free. Called between batches: a moved build has had
    /// every Put before the next batch inline.
    fn take_cores(&mut self) {
        let Some(cores) = &self.cores else { return };
        while self
            .inline
            .first()
            .is_some_and(|(_, b)| b.build.thread_rank() > 0)
        {
            let Some(core) = cores.try_take() else { return };
            let (i, mut b) = self.inline.remove(0);
            let (tx, rx) = std::sync::mpsc::sync_channel::<Batch>(self.fed.1);
            self.threads.push(tx);
            let join = std::thread::Builder::new()
                .name("thoth-derived".into())
                .spawn_scoped(self.scope, move || {
                    let _core = core;
                    let mut starved = std::time::Duration::ZERO;
                    loop {
                        let waited = std::time::Instant::now();
                        let Ok(batch) = rx.recv() else { break };
                        starved += waited.elapsed();
                        for (ordinal, key, put) in batch.puts.iter() {
                            b.add(*ordinal, *key, put)?;
                        }
                    }
                    Ok((b, starved))
                })
                .expect("spawn a derived build thread");
            self.joins.push((i, join));
        }
    }

    /// Hands `put` to every build, `held` its oversized record's reservation: kept until no
    /// build holds the Put, which goes to the threads in the batch it ends, and is waited for
    /// before the next is read, so the builds hold one oversized record at a time.
    fn add(
        &mut self,
        ordinal: u32,
        key: DocKey,
        put: Put,
        held: Option<Reservation>,
    ) -> Result<(), DerivedError> {
        for (_, b) in &mut self.inline {
            b.add(ordinal, key, &put)?;
        }
        self.bytes += put_bytes(&put);
        let oversized = held.is_some();
        if !self.threads.is_empty() {
            self.batch.push((ordinal, key, put));
            self.held = held;
        }
        if oversized || self.bytes >= self.fed.0 {
            self.flush()?;
            self.take_cores();
        }
        Ok(())
    }

    fn flush(&mut self) -> Result<(), DerivedError> {
        self.bytes = 0;
        if self.batch.is_empty() {
            return Ok(());
        }
        let held = self.held.take();
        let (done, wait) = match held {
            Some(_) => {
                let (tx, rx) = std::sync::mpsc::channel();
                (Some(tx), Some(rx))
            }
            None => (None, None),
        };
        let batch = Arc::new(Fed {
            puts: std::mem::take(&mut self.batch),
            held,
            done,
        });
        // A thread whose build failed has hung up; its error comes back when it is joined.
        let sending = std::time::Instant::now();
        self.threads
            .retain(|tx| tx.send(Arc::clone(&batch)).is_ok());
        self.times.blocked += sending.elapsed();
        drop(batch);
        if let Some(wait) = wait {
            // Every thread drops the batch once built from, or once its build failed.
            let _ = wait.recv();
        }
        Ok(())
    }
}

/// A Rowset map being streamed to its staging file through a bounded buffer.
struct RowsetFile {
    file: Box<dyn crate::fs::FsFile>,
    writer: RowsetWriter,
    buf: Vec<u8>,
    flush_at: usize,
    rowset_id: u64,
}

impl RowsetFile {
    fn create(
        staging: &mut Staging,
        header: FileHeader,
        rowset_id: u64,
        flush_at: usize,
    ) -> Result<Self, DerivedError> {
        let mut file = staging.create(&rowset_path(rowset_id))?;
        file.append(&header.encode(FileKind::Rowset))?;
        Ok(Self {
            file,
            writer: RowsetWriter::new(header.first_seq, header.origin_shard_id),
            buf: Vec::with_capacity(flush_at),
            flush_at,
            rowset_id,
        })
    }

    fn push(&mut self, key: DocKey) -> Result<u32, DerivedError> {
        let ordinal = self.writer.count() as u32;
        self.writer.push(key, &mut self.buf)?;
        if self.buf.len() >= self.flush_at {
            self.file.append(&self.buf)?;
            self.buf.clear();
        }
        Ok(ordinal)
    }

    /// Writes the footer and syncs; returns the entry count.
    fn finish(mut self, last_seq: u64) -> Result<u64, DerivedError> {
        self.buf
            .extend_from_slice(&self.writer.finish(self.rowset_id, last_seq)?);
        self.file.append(&self.buf)?;
        self.file.sync_data()?;
        Ok(self.writer.count())
    }
}

/// Heap bytes projecting one CBOR item may hold, at most: its decoded `Value` thrice (a growing
/// array's old buffer and its new one, twice the size), and its columns, a type byte, a 4-byte
/// end and 8 bytes of data or of a nested item's re-encoded head (at most 9). A text or byte
/// string costs 3 bytes more per byte: a read buffer, the `Value`, the column.
const ITEM_BYTES: usize = 3 * std::mem::size_of::<ciborium::Value>() + 14;

/// The Projections of one seq range being built in memory, up to `projection.chunk_bytes`.
struct Chunk {
    first_seq: u64,
    first_put_seq: Option<u64>,
    fields: BTreeMap<u16, FieldProjection>,
    /// Heap bytes of every column, tracked as fields grow.
    bytes: usize,
    /// The build's Segment id, in the files' names.
    generation: u64,
}

impl Chunk {
    fn new(first_seq: u64, generation: u64) -> Self {
        Self {
            first_seq,
            first_put_seq: None,
            fields: BTreeMap::new(),
            bytes: 0,
            generation,
        }
    }

    /// Heap bytes projecting `payload` may hold at once, at most: [`ITEM_BYTES`] a payload byte
    /// (each CBOR item takes one at least) while that fits `room`, else counted from its
    /// shape. A payload that is not a field map counts nothing: it projects nothing.
    fn cost(payload: &[u8], room: usize) -> usize {
        let bound = payload.len().saturating_mul(ITEM_BYTES);
        if bound <= room {
            return bound;
        }
        payload_shape(payload).map_or(0, |s| {
            (s.items as usize)
                .saturating_mul(ITEM_BYTES)
                .saturating_add(3 * s.string_bytes as usize)
        })
    }

    /// Adds the Put's rows; with `project` false, every field's row is invalid (J2), its payload
    /// too large to project within a chunk.
    fn add(
        &mut self,
        d: &Deriver,
        m: &Manifest,
        put_seq: u64,
        put: &Put,
        project: bool,
    ) -> Result<(), DerivedError> {
        let base = *self.first_put_seq.get_or_insert(put_seq);
        let header = d.header(m, self.first_seq);
        let mut by_field: BTreeMap<u16, Vec<ciborium::Value>> = BTreeMap::new();
        if !project {
            tracing::warn!(
                put_seq,
                bytes = put.payload.len(),
                "a payload too large to project: its fields' rows send readers to the record"
            );
            for f in payload_shape(&put.payload)?.fields {
                by_field.insert(f, Vec::new());
            }
        }
        // Ingest refuses a payload that is not one CBOR map keyed by field id (L9), but a Put
        // committed before it did (ds2.25) may hold one: it projects no field, and is counted.
        let entries = match project.then(|| decode_payload(&put.payload)) {
            Some(Ok(entries)) => entries,
            Some(Err(error)) => {
                tracing::warn!(%error, put_seq, "a committed payload is not a CBOR map: no field projected");
                d.metrics.invalid_payloads.increment(1);
                Vec::new()
            }
            None => Vec::new(),
        };
        for (f, v) in entries {
            by_field.entry(f).or_default().push(v);
        }
        for (f, values) in by_field {
            let p = self
                .fields
                .entry(f)
                .or_insert_with(|| FieldProjection::new(header, f, base));
            let before = p.heap_bytes();
            match &values[..] {
                [v] => p.push(put_seq, v)?,
                // A key twice in one map, or a payload not projected: no single value here.
                _ => p.push_invalid(put_seq)?,
            }
            self.bytes = (self.bytes + p.heap_bytes()).saturating_sub(before);
        }
        Ok(())
    }

    /// Encodes and stages every file of the chunk `[first_seq, last_seq]`.
    fn write(
        self,
        d: &Deriver,
        staging: &mut Staging,
        last_seq: u64,
    ) -> Result<ProjectionChunk, DerivedError> {
        let entry = ProjectionChunk {
            first_seq: self.first_seq,
            last_seq,
            first_put_seq: self.first_put_seq.unwrap_or(self.first_seq),
            fields: self.fields.keys().copied().collect(),
            generation: self.generation,
        };
        for (f, mut p) in self.fields {
            p.last_seq = last_seq;
            p.granule = d.config.projection.read_granule_bytes;
            staging.write_all(&entry.field_path(f), &p.encode()?)?;
        }
        d.files.fs.crash_point("projection.chunk_synced")?;
        Ok(entry)
    }
}

#[derive(Default)]
struct Control {
    paused: bool,
    stop: bool,
    /// A step, or a merge beside the steps, is running.
    busy: bool,
}

/// Failures alike in a row (same error, same Segment coverage) that flag a Shard stuck.
const STUCK_AFTER: u32 = 3;
/// A stuck worker waits twice as long after each failure, up to this many backoff intervals.
const STUCK_MAX_BACKOFFS: u32 = 64;

/// A worker's run of failed steps that failed alike: a build over its share fails the same way
/// every retry (the share and the next range are the same), so the Shard's indexing stalls
/// (thoth-ng-3uv).
#[derive(Default)]
struct Failures {
    last: Option<(u64, String)>,
    count: u32,
    flagged: bool,
}

impl Failures {
    /// Records a failure; returns the wait before the next step, and whether it just flagged
    /// the Shard stuck.
    fn failed(
        &mut self,
        key: (u64, String),
        backoff: std::time::Duration,
    ) -> (std::time::Duration, bool) {
        if self.last.as_ref() == Some(&key) {
            self.count = self.count.saturating_add(1);
        } else {
            (self.last, self.count) = (Some(key), 1);
        }
        let doublings = self.count.saturating_add(1).saturating_sub(STUCK_AFTER);
        let wait = backoff * (1 << doublings.min(STUCK_MAX_BACKOFFS.ilog2()));
        let newly = self.count == STUCK_AFTER;
        self.flagged |= newly;
        (wait, newly)
    }

    /// Ends the run; returns whether the Shard was flagged stuck.
    fn succeeded(&mut self) -> bool {
        let flagged = self.flagged;
        *self = Self::default();
        flagged
    }
}

/// Runs a [`Deriver`] on its own thread: steps back to back while there is work, polls every
/// `projection.poll_interval` when idle, and waits `projection.backoff_interval` after a
/// backoff or a failure. A merge runs on a thread of its own, beside the steps. Dropping it
/// stops the thread after the current step and merge. Drop it before its Shard.
pub struct DerivedWorker {
    control: Arc<(Mutex<Control>, Condvar)>,
    /// Ends a wait for a share early, so pause and drop return promptly.
    wake: Arc<tokio::sync::Notify>,
    thread: Option<JoinHandle<()>>,
}

fn lock(m: &Mutex<Control>) -> std::sync::MutexGuard<'_, Control> {
    m.lock().unwrap_or_else(|p| p.into_inner())
}

impl DerivedWorker {
    pub fn start(mut deriver: Deriver, config: &EngineConfig) -> Self {
        deriver.beside = true;
        let control: Arc<(Mutex<Control>, Condvar)> = Arc::default();
        let wake = Arc::new(tokio::sync::Notify::new());
        let w = Arc::clone(&wake);
        let (poll, backoff) = (
            config.projection.poll_interval,
            config.projection.backoff_interval,
        );
        let c = Arc::clone(&control);
        let nice = config.cpu.background_nice;
        let thread = std::thread::Builder::new()
            .name("thoth-derived".into())
            .spawn(move || {
                // Its merge, refresh, build, analysis and placing threads inherit it.
                crate::cores::lower_priority(nice);
                let (state, cv) = &*c;
                let mut wait = None;
                let mut panicked_before = false;
                let mut failures = Failures::default();
                // After a backoff the worker queues for its share instead of sleeping, so the
                // pool goes round in arrival order across Shards.
                let mut queue_for_share = false;
                loop {
                    let mut s = lock(state);
                    if let Some(d) = wait.take() {
                        s = cv.wait_timeout(s, d).unwrap_or_else(|p| p.into_inner()).0;
                    }
                    // A pause waits for the merge in flight: this thread joins it, not steps.
                    let join_merge = s.paused && !deriver.merging.is_empty();
                    while s.paused && !s.stop && !join_merge {
                        s = cv.wait(s).unwrap_or_else(|p| p.into_inner());
                    }
                    if s.stop {
                        return;
                    }
                    s.busy = true;
                    drop(s);
                    let reservation = if !join_merge && std::mem::take(&mut queue_for_share) {
                        // With an oversized record's bytes after a build found no room for them
                        // beside its share: both at once, nothing held meanwhile (R5).
                        let share = deriver.step_bytes();
                        match deriver.pool.reserve_within(share, backoff, Some(&w)) {
                            Some(r) => Some(r),
                            None => {
                                lock(state).busy = !deriver.merging.is_empty();
                                cv.notify_all();
                                queue_for_share = true;
                                continue;
                            }
                        }
                    } else {
                        None
                    };
                    // A panicking definition must not leave `busy` set (pause would hang) nor stop
                    // building for good: count it, back off and retry, as with any failure.
                    let step = catch_unwind(AssertUnwindSafe(|| {
                        if join_merge {
                            deriver.reap(true).map(|()| Step::Idle)
                        } else {
                            deriver.step_with(reservation)
                        }
                    }));
                    lock(state).busy = !deriver.merging.is_empty();
                    cv.notify_all();
                    let step = match step {
                        Ok(step) => step,
                        Err(panic) => {
                            deriver.metrics.panics.increment(1);
                            if !panicked_before {
                                let what = panic
                                    .downcast_ref::<&str>()
                                    .map(|s| s.to_string())
                                    .or_else(|| panic.downcast_ref::<String>().cloned())
                                    .unwrap_or_default();
                                tracing::error!(
                                    what,
                                    "a derived step panicked; retrying after backoff"
                                );
                                panicked_before = true;
                            }
                            wait = Some(backoff);
                            continue;
                        }
                    };
                    // A merge or refresh beside has not succeeded until it is reaped: starting
                    // one, or idling while one runs, leaves a run of its failures (ue6).
                    let done = match &step {
                        Ok(Step::BackedOff | Step::Merging { .. } | Step::Refreshing { .. }) => {
                            false
                        }
                        Ok(Step::Idle) => deriver.merging.is_empty(),
                        Ok(_) => true,
                        Err(_) => false,
                    };
                    if done && failures.succeeded() {
                        deriver.metrics.stuck.set(0.0);
                        tracing::info!("derived steps succeed again");
                    }
                    match step {
                        Ok(
                            Step::Built { .. }
                            | Step::Merged { .. }
                            | Step::Merging { .. }
                            | Step::Refreshing { .. }
                            | Step::Refreshed { .. }
                            | Step::Dropped { .. },
                        ) => {}
                        Ok(Step::Idle) => wait = Some(poll),
                        Ok(Step::BackedOff) => queue_for_share = true,
                        Err(DerivedError::Closed) => return,
                        Err(error) => {
                            let covered = deriver.coverage();
                            let (pause, newly) =
                                failures.failed((covered, error.to_string()), backoff);
                            if newly {
                                deriver.metrics.stuck.set(1.0);
                                tracing::error!(
                                    %error,
                                    first_seq = covered + 1,
                                    "derived steps keep failing the same way: the Shard's \
                                     indexing is stuck; retrying less often until one succeeds"
                                );
                            } else if failures.count < STUCK_AFTER {
                                tracing::warn!(
                                    %error,
                                    "derived step failed; retrying after backoff"
                                );
                            }
                            wait = Some(pause);
                        }
                    }
                }
            })
            .expect("spawning the derived worker");
        Self {
            control,
            wake,
            thread: Some(thread),
        }
    }

    /// Stops building after the step and merge in progress, which this waits for.
    pub fn pause(&self) {
        let (state, cv) = &*self.control;
        let mut s = lock(state);
        s.paused = true;
        // An idle worker wakes to join a merge in flight.
        cv.notify_all();
        // A wait for a share ends at once; a step in progress is waited for.
        self.wake.notify_one();
        while s.busy {
            s = cv.wait(s).unwrap_or_else(|p| p.into_inner());
        }
    }

    pub fn resume(&self) {
        let (state, cv) = &*self.control;
        lock(state).paused = false;
        cv.notify_all();
    }
}

impl Drop for DerivedWorker {
    fn drop(&mut self) {
        let (state, cv) = &*self.control;
        lock(state).stop = true;
        cv.notify_all();
        self.wake.notify_one();
        if let Some(t) = self.thread.take() {
            let _ = t.join();
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::thread::ThreadId;

    /// thoth-ng-3uv: the same failure `STUCK_AFTER` times in a row flags the Shard stuck once,
    /// not every retry, and doubles the wait from there up to its cap; a different failure
    /// starts over at the plain backoff, and a success clears the flag.
    #[test]
    fn failing_alike_flags_stuck_once_and_backs_off_harder_until_a_success() {
        let b = std::time::Duration::from_millis(10);
        let mut f = Failures::default();
        let over = || (5, "over budget".to_string());
        let mut flagged = Vec::new();
        let mut waits = Vec::new();
        for _ in 0..12 {
            let (wait, newly) = f.failed(over(), b);
            waits.push(wait.as_millis() as u64);
            flagged.push(newly);
        }
        let once: Vec<bool> = (1..=12).map(|n| n == STUCK_AFTER).collect();
        assert_eq!(flagged, once, "flagged once, at the {STUCK_AFTER}th");
        assert_eq!(
            waits,
            [10, 10, 20, 40, 80, 160, 320, 640, 640, 640, 640, 640]
        );
        // Transient: another failure starts a streak of its own at the plain backoff.
        assert_eq!(f.failed((6, "io".into()), b), (b, false));
        assert!(f.succeeded(), "still flagged until a step succeeds");
        assert!(!f.succeeded());
        assert_eq!(f.failed(over(), b), (b, false));
    }

    /// Records the thread each Put reached it on.
    struct Threads(u8, Arc<Mutex<Vec<ThreadId>>>);

    impl SegmentIndexBuild for Threads {
        fn add(&mut self, _: u32, _: DocKey, _: &Put) -> Result<(), IndexBuildError> {
            self.1.lock().unwrap().push(std::thread::current().id());
            Ok(())
        }
        fn thread_rank(&self) -> u8 {
            self.0
        }
        fn finish(self: Box<Self>, _: &mut IndexOutput<'_>) -> Result<(), IndexBuildError> {
            Ok(())
        }
    }

    /// thoth-ng-mmc: a build that found every core taken takes one between batches once it is
    /// free, and the higher rank goes first; every Put reaches each build once, in order.
    #[test]
    fn a_build_that_found_no_core_takes_one_once_freed_the_highest_rank_first() {
        let cores = Cores::new(1, "test");
        let mut held = cores.try_take();
        let seen: Vec<_> = (0..3).map(|_| Arc::default()).collect();
        let builds = [1, 2, 0]
            .into_iter()
            .zip(&seen)
            .enumerate()
            .map(|(i, (rank, seen))| Build {
                definition_id: i as u64,
                build: Box::new(Threads(rank, Arc::clone(seen))),
            })
            .collect();
        let put = Put {
            pk: vec![0; 10],
            vectors: Vec::new(),
            payload_encoding: PayloadEncoding::Cbor,
            payload: Vec::new(),
        };
        let key = DocKey {
            origin_shard_id: 0,
            put_seq: 1,
        };
        let (built, _) = Feed::run(&cores, (20, 1), builds, |feed| {
            for o in 0..10 {
                if o == 4 {
                    drop(held.take()); // the core comes back mid-build
                }
                feed.add(o, key, put.clone(), None)?;
            }
            Ok(())
        })
        .unwrap();
        let ids: Vec<u64> = built.iter().map(|b| b.definition_id).collect();
        assert_eq!(ids, [0, 1, 2], "builds come back in their order");
        let me = std::thread::current().id();
        let seen: Vec<Vec<ThreadId>> = seen.iter().map(|s| s.lock().unwrap().clone()).collect();
        assert!(seen.iter().all(|s| s.len() == 10), "{seen:?}");
        assert!(seen[0].iter().all(|t| *t == me), "rank 1 waits for rank 2");
        assert!(seen[2].iter().all(|t| *t == me), "rank 0 stays inline");
        // Batches of two Puts: the core freed before Put 4 is taken after it, with Put 5.
        assert!(seen[1][..6].iter().all(|t| *t == me), "{:?}", seen[1]);
        assert!(seen[1][6..].iter().all(|t| *t != me), "{:?}", seen[1]);
        assert_eq!(cores.try_take_up_to(2).len(), 1, "the core comes back");
    }
}

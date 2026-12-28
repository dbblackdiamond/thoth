//! IVF/PQ vector index: one [`VectorIndex`] per vector Index definition and Shard.
//!
//! A [`VectorDefinition`] names the vector field, its dimensions and its metric. A Codebook
//! (coarse centroids and PQ centroids, ADR 0012) is trained from a sample of the field's raw vectors
//! in the Segments' Puts ([`VectorIndex::train`]) and installed into each Shard of the Collection
//! ([`VectorIndex::install`]): written under `indexes/`, then published in the manifest's
//! `codebooks` with its CRC. Versions only advance. As a [`SegmentIndexBuilder`], the index
//! writes each Segment's IVF lists of `(ordinal, PQ code)` against the manifest's Codebook; a
//! Segment whose lists name an older version (or none) is stale, and the derived worker
//! rebuilds it; the manifest keeps an older Codebook listed until no Segment's lists need it.
//! [`VectorIndex::search`] probes the nearest lists of each Segment (`vector.nprobe` of them at
//! k <= 10, twice as many per decade of k above) by the Codebook
//! its lists were built against, searches Segments without lists exactly over their raw
//! vectors, drops candidates that are not the
//! current revision in the query's [`SearchView`] as it produces them, and reranks against the
//! raw vectors, read from their Packs.
mod build;
#[doc(hidden)]
pub mod kmeans;
mod search;
mod trainer;

pub(crate) use search::{probe, Prepared, Probe, VectorWork};
pub use search::{ResidentLists, VectorHits};
pub(crate) use trainer::Trainer;
pub use trainer::{Maintained, Reason, DRIFT};

use crate::config::EngineConfig;
use crate::derived::{
    BuildInput, DerivedError, DerivedFiles, IndexBuildError, IndexBuildPool, IndexOutput,
    MergeInput, RowsetReader, SegmentBuild, SegmentIndexBuild, SegmentIndexBuilder, Staging,
};
use crate::fs::FsError;
use crate::log::cache::HeapBytes;
use crate::log::pack::{pack_path, read_pack_holding};
use crate::log::read::Caches;
use crate::log::{LogError, SearchView, Shard, Shared};
use crate::manifest::{
    CodebookInfo, Manifest, ManifestDelta, ManifestError, ManifestStore, SegmentIndex, SegmentInfo,
    INDEXES_DIR,
};
use crate::search::IndexDefinition;
use std::borrow::Cow;
use std::collections::HashMap;
use std::path::PathBuf;
use std::sync::{Arc, Mutex, MutexGuard};
use thoth_format::limits::MAX_VECTOR_DIMS;
use thoth_format::{
    Codebook, DocKey, FileHeader, FormatError, InlineVector, Metric, Put, RecordBody,
};

/// Vectors builds and training left out: of other dimensions than the definition's, not
/// finite, or zero under cosine (counter, once per document per build). They are never ANN
/// candidates.
pub const SKIPPED: &str = "thoth_vector_skipped_total";
/// The same vectors met by exact comparisons at query time (counter, once per query that
/// meets one).
pub const QUERY_SKIPPED: &str = "thoth_vector_query_skipped_total";
/// Segments ANN searches compared exactly because they hold no lists of a listed Codebook
/// (counter, one per Segment per search).
pub const EXACT_SCANS: &str = "thoth_vector_exact_scans_total";
/// Codebooks read from disk because that version is not cached (counter).
pub const CODEBOOK_LOADS: &str = "thoth_vector_codebook_loads_total";

#[derive(Debug, thiserror::Error)]
pub enum VectorError {
    #[error(transparent)]
    Log(#[from] LogError),
    #[error(transparent)]
    Derived(#[from] DerivedError),
    #[error(transparent)]
    Fs(#[from] FsError),
    #[error("{path}: {error}")]
    Corrupt { path: PathBuf, error: FormatError },
    /// A Codebook could not be encoded or built: a trainer bug.
    #[error("building a Codebook: {0}")]
    Format(#[from] FormatError),
    #[error("bad vector query: {0}")]
    BadQuery(String),
    #[error("refused: {0}")]
    Refused(String),
    /// The index-build pool has no room for a training worker now.
    #[error("the index-build pool has no room to train")]
    BackedOff,
    /// The trainer waits this long after a failed training before sampling again.
    #[error("the trainer retries in {0:?}, after a failed training")]
    Waiting(std::time::Duration),
    /// Training stopped, as every Shard it trained for closed: nothing was installed, and it
    /// is no failure.
    #[error("training stopped: its Shards closed")]
    Stopped,
    #[error("training needs {needed} bytes, more than one index-build worker's {budget}")]
    TrainingOverBudget { needed: u64, budget: u64 },
    #[error("a Codebook of {bytes} bytes exceeds memory.ann_cache_bytes ({budget})")]
    CodebookOverBudget { bytes: u64, budget: u64 },
    #[error("{have} vectors sampled, {need} lists need at least as many")]
    NotEnoughVectors { have: u64, need: u64 },
    #[error("vector index: {0}")]
    Inconsistent(String),
}

fn corrupt(path: PathBuf, error: FormatError) -> VectorError {
    VectorError::Corrupt { path, error }
}

/// PQ subspaces of a trained Codebook (capped at its dims): 4-bit codes, so 80 bytes for 1024
/// dims, 6-7 dimensions per subspace (ADR 0012 as amended by thoth-ng-o1qu.4). On 10M Cohere
/// (2,048 lists, nprobe 128, rerank 12/16/32) 160 recall@10 0.971/0.977/0.987 against
/// 0.963/0.972/0.986 for the 64 8-bit subspaces before, and score ~4x faster in blocks of 32;
/// 128 (64 bytes, as before) fell to 0.957/0.968/0.983, 64 to 0.815/0.849/0.907, and 192
/// (96 bytes) reached 0.980/0.984/0.989.
pub const PQ_SUBQUANTIZERS: usize = 160;

fn lock<T>(m: &Mutex<T>) -> MutexGuard<'_, T> {
    m.lock().unwrap_or_else(|p| p.into_inner())
}

/// ADR-0011's C: the list count a Collection of `entries` Rowset entries (dead included,
/// summed over its Shards in the Engine: each probes the same lists of the one Codebook,
/// thoth-ng-s2ev.1) trains, the largest power of two at most the square root of the entries,
/// within `vector.ivf_list_count..=vector.max_ivf_lists`. So it doubles each time the
/// Collection quadruples (by default 256 below 256Ki entries, 512 from there, 1,024 at 1Mi,
/// 2,048 at 4Mi) and stops at the cap.
pub fn scheduled_lists(entries: u64, v: &crate::config::VectorConfig) -> u32 {
    let root = entries.isqrt();
    let pow2 = root.checked_ilog2().map_or(1, |l| 1u64 << l);
    pow2.clamp(v.ivf_list_count.into(), v.max_ivf_lists.into()) as u32
}

use crate::manifest::ivf_lists_suffix as lists_suffix;

/// What a vector Index definition indexes: one vector field, of fixed dimensions, by one
/// metric. Vectors of other dimensions are never indexed or returned.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct VectorDefinition {
    pub definition_id: u64,
    pub field_id: u16,
    pub dims: u32,
    pub metric: Metric,
}

impl VectorDefinition {
    /// Known by its definition hash, as the schema knows it ([`IndexDefinition::vector`]).
    pub fn new(field_id: u16, dims: u32, metric: Metric) -> Self {
        Self {
            definition_id: IndexDefinition::vector(field_id, dims, metric).definition_id(),
            field_id,
            dims,
            metric,
        }
    }
}

/// `field_id`'s vector of `dims` finite values in `put`, `None` if it has none: absent, there
/// twice (an invalid Projection row), not exactly one row, of other dims, or not finite. The
/// last three are counted. Widened from f16 into `row` (ADR-0013).
fn canonical_vector<'v>(
    vectors: &[InlineVector],
    def: &VectorDefinition,
    skipped: &'static str,
    row: &'v mut Vec<f32>,
) -> Option<Cow<'v, [f32]>> {
    canonical_or_skip(vectors, def, row).unwrap_or_else(|Skip| {
        metrics::counter!(skipped).increment(1);
        None
    })
}

/// A vector [`canonical_vector`] counts as skipped.
struct Skip;

/// As [`canonical_vector`], counting nothing: `Err` where it would count a skip, for a
/// caller off the thread whose metrics scope should count it.
fn canonical_or_skip<'v>(
    vectors: &[InlineVector],
    def: &VectorDefinition,
    row: &'v mut Vec<f32>,
) -> Result<Option<Cow<'v, [f32]>>, Skip> {
    let mut of_field = vectors.iter().filter(|v| v.field_id == def.field_id);
    let (Some(v), None) = (of_field.next(), of_field.next()) else {
        return Ok(None);
    };
    if v.rows() != 1 || v.dims() != def.dims as usize {
        return Err(Skip);
    }
    v.widen_row_into(0, row);
    let row: &'v [f32] = row;
    def.metric.prepare(row).map(Some).ok_or(Skip)
}

/// `field_id`'s rows in `put` as a build indexes them, each prepared by the metric: a Vector
/// definition's document is its one row ([`canonical_vector`]). A token-level index
/// (thoth-ng-nre.9) gives a document's rows here, each its own `(ordinal, row)` entry.
fn canonical_rows<'v>(
    vectors: &[InlineVector],
    def: &VectorDefinition,
    skipped: &'static str,
    row: &'v mut Vec<f32>,
) -> impl Iterator<Item = Cow<'v, [f32]>> {
    canonical_vector(vectors, def, skipped, row).into_iter()
}

pub(crate) struct Definition {
    def: VectorDefinition,
    files: DerivedFiles,
    store: Arc<ManifestStore>,
    /// Tenant, Collection and origin Shard of this Shard's files.
    shard_header: FileHeader,
    config: EngineConfig,
    /// The Engine's caches, whose Codebook cache holds the newest Codebook seen per
    /// definition (`memory.ann_cache_bytes`), and the Shard's tag in them.
    caches: Arc<Caches>,
    tag: u64,
    /// The Shard's install lock for this definition: every handle's installs, and the staging
    /// sweep at open, run one at a time, so each checks the version it publishes over.
    install: Arc<Mutex<()>>,
    /// Verified Rowsets of recent searches, by id (ids are never reused).
    rowsets: Mutex<HashMap<u64, Arc<RowsetReader>>>,
    /// The definition on the Collection's Shards of this Engine: its trainer turn, shared
    /// Codebook version and drift estimate (ADR 0015).
    group: Arc<trainer::Group>,
}

/// Rowset entries of `m`'s Segments, dead revisions included: what the list-count schedule
/// counts.
fn rowset_entries(m: &Manifest) -> u64 {
    m.rowsets.iter().map(|r| r.doc_keys).sum()
}

/// A Shard's weight in a sample: its Rowset `entries`, or before any Segment its sealed Packs'
/// records, which stand for its vectors.
fn sample_weight(m: &Manifest, entries: u64) -> u64 {
    match entries {
        0 => m.packs.iter().map(|p| p.record_count).sum(),
        e => e,
    }
}

/// Vectors a training draws for a sample of `capacity`: `capacity` for k-means, and an eighth
/// more held out of it to measure the Codebook's drift baselines on (ADR 0015).
pub fn sample_size(capacity: u32) -> [usize; 2] {
    [capacity as usize, capacity as usize / 8]
}

/// What a Shard holds of a vector definition, for a training across Nodes
/// ([`VectorIndex::held`]).
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct Held {
    /// Rowset entries, dead revisions included: what the list-count schedule counts.
    pub entries: u64,
    /// Its weight in a sample: its entries, or before any Segment its sealed Packs' records.
    pub weight: u64,
    /// The version any next Codebook of the definition must exceed, a lost one's included.
    pub floor: u64,
    /// Its Codebook at the floor is lost or unreadable: the Engine trainer's Lost reason.
    pub lost: bool,
    /// New vectors built against its Codebook on the Collection's Shards in this Engine
    /// drifted past `vector.drift_retrain_ratio`, and number a quarter of those Shards'
    /// entries: the Engine trainer's Drift reason.
    pub drifted: bool,
}

/// Rows of a [`Sample`] as plain data: every row's 8-bit codes, row-major, and each row's
/// `(min, step)`.
pub type RowCodes = (Vec<u8>, Vec<(f32, f32)>);

/// A training sample: rows k-means trains on, and rows held out of it. One Shard's comes from
/// [`VectorIndex::sample`]; [`VectorIndex::train_version`] trains on several.
pub struct Sample {
    train: kmeans::Rows,
    holdout: kmeans::Rows,
}

impl Sample {
    fn new(dims: usize) -> Self {
        Self {
            train: kmeans::Rows::new(dims),
            holdout: kmeans::Rows::new(dims),
        }
    }

    /// Rows to train on, and rows held out.
    pub fn rows(&self) -> [usize; 2] {
        [self.train.len(), self.holdout.len()]
    }

    /// The sample as plain data, for a message: its dims, then its rows to train on and its
    /// rows held out.
    pub fn into_parts(self) -> (usize, [RowCodes; 2]) {
        let dims = self.train.dims;
        (
            dims,
            [self.train, self.holdout].map(|r| (r.codes, r.ranges)),
        )
    }

    /// The sample of [`Self::into_parts`]'s parts; `None` unless each holds `dims` codes a row.
    pub fn from_parts(dims: usize, parts: [RowCodes; 2]) -> Option<Self> {
        let [train, holdout] = parts.map(|(codes, ranges)| {
            let whole = ranges.len().checked_mul(dims) == Some(codes.len());
            whole.then_some(kmeans::Rows {
                dims,
                codes,
                ranges,
            })
        });
        Some(Self {
            train: train?,
            holdout: holdout?,
        })
    }

    /// The rows still short of their `target`, training rows first.
    fn room(&mut self, target: [usize; 2]) -> Option<&mut kmeans::Rows> {
        if self.train.len() < target[0] {
            Some(&mut self.train)
        } else {
            (self.holdout.len() < target[1]).then_some(&mut self.holdout)
        }
    }
}

/// Squared L2 errors of prepared `v`, placed in `list` with `code`, to that list's centroid and
/// to the vector its code decodes to: what drift compares against the baselines (ADR 0015).
/// Summed in f64, so no finite vector makes them infinite.
fn errors(cb: &Codebook, v: &[f32], list: u32, code: &[u8]) -> [f64; 2] {
    let l2 = |u: &[f32]| -> f64 {
        (v.iter().zip(u))
            .map(|(a, b)| (f64::from(*a) - f64::from(*b)).powi(2))
            .sum()
    };
    [l2(cb.centroid(list)), l2(&cb.dequantize(code))]
}

impl HeapBytes for Codebook {
    fn heap_bytes(&self) -> u64 {
        Codebook::heap_bytes(self) as u64
    }
}

impl Definition {
    /// A version is the Collection's (ADR 0015): its Shards on this Engine share one entry,
    /// under a hash of the Collection ([`Self::held`] checks the owner, so a collision costs a
    /// read, never a wrong Codebook).
    fn key(&self, version: u64) -> (u64, u64, u64) {
        let h = &self.shard_header;
        let collection = crate::log::read::collection_key(h.tenant_id, h.collection_id);
        (collection, self.def.definition_id, version)
    }

    /// The cached Codebook of `version`, unless the cache evicted it. One of other dims or
    /// metric, cached through another handle of the same id, is not this definition's.
    fn held(&self, version: u64) -> Option<Arc<Codebook>> {
        let c = self.caches.codebooks.get(&self.key(version))?;
        let owner = |h: &FileHeader| (h.tenant_id, h.collection_id);
        let ours = owner(c.header()) == owner(&self.shard_header);
        (ours && (c.dims(), c.metric()) == (self.def.dims, self.def.metric)).then_some(c)
    }

    fn remember(&self, c: Arc<Codebook>) {
        self.caches.codebooks.put(self.key(c.version()), c);
    }

    /// The installed Codebook of the latest committed manifest, so an install through another
    /// handle reaches this one's builds.
    fn latest(&self) -> Result<Option<Arc<Codebook>>, VectorError> {
        let m = self.store.current();
        match m.as_ref().and_then(|m| m.codebook(self.def.definition_id)) {
            Some(info) => Ok(Some(self.codebook_for(info)?)),
            None => Ok(None),
        }
    }

    fn read(&self, rel: &str) -> Result<(PathBuf, Vec<u8>), VectorError> {
        let path = self.files.root.join(rel);
        let file = self.files.fs.open(&path)?;
        let (len, budget) = (file.len(), self.config.memory.ann_cache_bytes);
        if len > budget {
            return Err(VectorError::CodebookOverBudget { bytes: len, budget });
        }
        let mut buf = vec![0u8; len as usize];
        file.read_at(0, &mut buf)?;
        Ok((path, buf))
    }

    /// The Codebook `info` names: the held one if it is that content, else read from disk,
    /// checked against `info`, the Collection and the definition, and cached.
    fn codebook_for(&self, info: &CodebookInfo) -> Result<Arc<Codebook>, VectorError> {
        if let Some(c) = self.held(info.version).filter(|c| c.crc() == info.crc32c) {
            return Ok(c);
        }
        metrics::counter!(CODEBOOK_LOADS).increment(1);
        let (path, buf) = self.read(&info.path())?;
        let c = Codebook::decode(&buf).map_err(|e| corrupt(path.clone(), e))?;
        let owner = |h: &FileHeader| (h.tenant_id, h.collection_id);
        if (c.field_id(), c.version(), c.crc()) != (info.field_id, info.version, info.crc32c)
            || owner(c.header()) != owner(&self.shard_header)
            || (c.dims(), c.metric()) != (self.def.dims, self.def.metric)
        {
            return Err(corrupt(
                path,
                FormatError::Malformed("names another Codebook"),
            ));
        }
        let c = Arc::new(c);
        self.remember(Arc::clone(&c));
        Ok(c)
    }

    fn rowset(
        &self,
        m: &Manifest,
        segment_rowset: u64,
    ) -> Result<(Arc<RowsetReader>, u64), VectorError> {
        let info = m
            .rowsets
            .iter()
            .find(|r| r.rowset_id == segment_rowset)
            .ok_or_else(|| {
                VectorError::Inconsistent(format!("Rowset {segment_rowset} is not listed"))
            })?;
        let mut cache = lock(&self.rowsets);
        if let Some(r) = cache.get(&info.rowset_id) {
            return Ok((Arc::clone(r), info.doc_keys));
        }
        let r = Arc::new(self.files.rowset(info)?);
        cache.retain(|id, _| m.rowsets.iter().any(|r| r.rowset_id == *id));
        cache.insert(info.rowset_id, Arc::clone(&r));
        Ok((r, info.doc_keys))
    }

    /// One index-build worker's share for a training of `nlist` lists over `rows` sampled
    /// rows, waited for in line with the derived workers (FIFO), so queued builds cannot
    /// starve a training; refused before anything is reserved if it does not fit the share.
    fn reserve(
        &self,
        pool: &IndexBuildPool,
        nlist: usize,
        rows: usize,
    ) -> Result<crate::derived::Reservation, VectorError> {
        let budget = self.config.memory.index_build_worker_bytes;
        let dims = self.def.dims as usize;
        let threads = self.config.cpu.indexing_cores() as usize + 1;
        // A sample read caches nothing: each reading thread holds one frame at a time.
        let subq = PQ_SUBQUANTIZERS.min(dims);
        let needed = kmeans::training_bytes(rows, dims, nlist, dims.div_ceil(subq), threads);
        if needed > budget {
            return Err(VectorError::TrainingOverBudget { needed, budget });
        }
        let wait = self.config.projection.backoff_interval;
        pool.reserve_within(budget, wait, None)
            .ok_or(VectorError::BackedOff)
    }

    /// Adds up to `want[0]` of this Shard's usable vectors to `sample`'s training rows, then
    /// up to `want[1]` more to its held-out rows, drawn uniformly from `view`'s Segments'
    /// Rowset entries: the first usable vectors in a seeded uniform order of the entries, read
    /// in batches of what is still missing, each sorted by entry and read frame by frame, so it
    /// reads about `want` Puts, not every one. An entry whose Put is gone or whose vector is
    /// unusable is skipped and the next batch draws past it (resampling). The held-out rows
    /// continue the same order under a generator of their own, so the training rows, and `rng`
    /// after them, are what a sample without them gives. With no Segment yet, the first usable
    /// Puts of the sealed Packs in Seq order, so the first Codebook does not wait for the
    /// Deriver's first build, whose next step takes every share free and builds Segments
    /// without lists meanwhile (thoth-ng-bfc); an oversized one is read only once `pool`, the
    /// one the training's share is from, holds its read too.
    fn sample_into(
        &self,
        (shared, pool): (&Shared, &IndexBuildPool),
        view: &SearchView,
        want: [usize; 2],
        rng: &mut kmeans::Rng,
        sample: &mut Sample,
    ) -> Result<(), VectorError> {
        let m = view.manifest();
        let target = [sample.train.len() + want[0], sample.holdout.len() + want[1]];
        // Every Segment's Rowset entries, numbered in manifest order: `(end, Rowset)`.
        let mut rowsets = Vec::with_capacity(m.segments.len());
        let mut total = 0;
        for seg in &m.segments {
            let (rowset, doc_keys) = self.rowset(m, seg.rowset_id)?;
            total += doc_keys;
            rowsets.push((total, rowset));
        }
        let mut order = kmeans::Shuffle::new(total);
        // The one row widened to join the sample: vectors are held as f16 until then.
        let mut row = Vec::new();
        if total == 0 {
            let wait = self.config.projection.backoff_interval;
            for p in &m.packs {
                if sample.room(target).is_none() {
                    break;
                }
                let path = pack_path(&shared.paths.segments, p.pack_id);
                // An oversized record (F11) is read only once its bytes are reserved beside
                // the training's share, as a build reserves one (thoth-ng-qqr9).
                let mut no_room = false;
                let hold = |bytes| {
                    let held = (pool.try_reserve(bytes))
                        .or_else(|| pool.reserve_within(bytes, wait, None));
                    no_room = held.is_none();
                    held
                };
                read_pack_holding(&*shared.fs, &path, hold, |r, held| {
                    if let RecordBody::Put(put) = &r.body {
                        if let Some(rows) = sample.room(target) {
                            let def = &self.def;
                            if let Some(v) = canonical_vector(&put.vectors, def, SKIPPED, &mut row)
                            {
                                rows.push(&v);
                            }
                        }
                    }
                    drop((r, held));
                    true
                })?;
                if no_room {
                    return Err(VectorError::BackedOff);
                }
            }
        }
        let shard = u64::from(self.shard_header.origin_shard_id);
        let mut held_out = kmeans::Rng::new(!self.def.definition_id ^ shard.rotate_left(32));
        let phases = [
            (&mut sample.train, rng),
            (&mut sample.holdout, &mut held_out),
        ];
        for ((rows, rng), target) in phases.into_iter().zip(target) {
            while rows.len() < target && order.remaining() > 0 {
                let missing = (target - rows.len()) as u64;
                let mut batch: Vec<u64> = (0..missing.min(order.remaining()))
                    .filter_map(|_| order.draw(rng))
                    .collect();
                batch.sort_unstable();
                let mut keys = batch
                    .into_iter()
                    .map(|p| {
                        let s = rowsets.partition_point(|(end, _)| *end <= p);
                        let start = s.checked_sub(1).map_or(0, |s| rowsets[s].0);
                        rowsets[s].1.doc_key((p - start) as u32)
                    })
                    .collect::<Result<Vec<_>, _>>()?;
                // The readers return in any order: the rows' order is k-means' (V1), by key.
                keys.sort_unstable();
                // A few at a time: all 32,768 vectors at once held 134 MiB of f32 beside the
                // share, and the readers' freed buffers took the Engine past its 1 GiB cap
                // for seconds at each retrain (thoth-ng-j7v).
                for keys in keys.chunks(kmeans::READ_ROWS) {
                    // A Shard closed meanwhile: stop holding its state, so the Engine can close
                    // and its directory reopen.
                    if self.store.is_closed() {
                        return Err(VectorError::Log(LogError::Manifest(ManifestError::Closed)));
                    }
                    let field = self.def.field_id;
                    let read = view.read_samples(keys.to_vec(), field, move |key, put| {
                        let mut of_field = put.into_iter().flat_map(|p| p.vectors);
                        match (of_field.next(), of_field.next()) {
                            (Some(v), None) => (key, Some(v)),
                            _ => (key, None),
                        }
                    });
                    let mut read = read.into_iter().collect::<Result<Vec<_>, _>>()?;
                    read.sort_unstable_by_key(|(key, _)| *key);
                    for v in read.iter().filter_map(|(_, v)| v.as_ref()) {
                        let v = std::slice::from_ref(v);
                        if let Some(v) = canonical_vector(v, &self.def, SKIPPED, &mut row) {
                            rows.push(&v);
                        }
                    }
                }
            }
        }
        Ok(())
    }

    /// Codebook `version` of `nlist` coarse centroids and PQ centroids trained on `sample`'s
    /// training rows, k-means' assignment on this thread plus every core of `cores` free now,
    /// with the drift baselines measured on its held-out rows (none without any). Stops once
    /// `stop` returns true: it is called before each k-means round and every 1,024 rows a
    /// thread places.
    fn fit(
        &self,
        cores: &crate::cores::Cores,
        version: u64,
        nlist: usize,
        sample: Sample,
        rng: &mut kmeans::Rng,
        stop: &(dyn Fn() -> bool + Sync),
    ) -> Result<Codebook, VectorError> {
        let (rows, dims) = (&sample.train, self.def.dims as usize);
        let have = rows.len() as u64;
        if have < nlist as u64 {
            return Err(VectorError::NotEnoughVectors {
                have,
                need: nlist as u64,
            });
        }
        let max_threads = self.config.cpu.indexing_cores() as usize + 1;
        let held = cores.try_take_up_to(max_threads - 1);
        let (threads, iterations) = (held.len() + 1, self.config.vector.kmeans_iterations);
        let subq = PQ_SUBQUANTIZERS.min(dims);
        let centroids = kmeans::kmeans_until(rows, nlist, iterations, rng, threads, stop)
            .ok_or(VectorError::Stopped)?;
        let pq = kmeans::pq_until(rows, subq, iterations, rng, threads, stop)
            .ok_or(VectorError::Stopped)?;
        drop(held);
        let pq = thoth_format::Pq::new(dims, subq, pq).expect("1 <= m <= dims, 16 × dims");
        let header = FileHeader {
            origin_shard_id: 0,
            ..self.shard_header
        };
        let field = self.def.field_id;
        let cb = Codebook::new_pq(header, field, version, self.def.dims, centroids, pq)?
            .with_metric(self.def.metric);
        let held_out = &sample.holdout;
        if held_out.is_empty() {
            return Ok(cb);
        }
        let (mut sums, mut row, mut code) = ([0f64; 2], vec![0f32; dims], Vec::new());
        for i in 0..held_out.len() {
            if i % 1024 == 1023 && stop() {
                return Err(VectorError::Stopped);
            }
            held_out.row(i, &mut row);
            code.clear();
            cb.quantize(&row, &mut code);
            let e = errors(&cb, &row, cb.assign(&row), &code);
            sums = [sums[0] + e[0], sums[1] + e[1]];
        }
        // Means past f32's range are kept at its largest value: finite, as baselines must be.
        let mean = |s: f64| (s / held_out.len() as f64).min(f64::from(f32::MAX)) as f32;
        Ok(cb.with_baselines(mean(sums[0]), mean(sums[1]))?)
    }

    /// [`Self::fit`]'s Codebook as its file, and the file's BLAKE3 hash: what a Collection's
    /// Shards install ([`Self::install_version`]).
    fn train_version(
        &self,
        cores: &crate::cores::Cores,
        version: u64,
        nlist: usize,
        sample: Sample,
        rng: &mut kmeans::Rng,
        stop: &(dyn Fn() -> bool + Sync),
    ) -> Result<(Vec<u8>, [u8; 32]), VectorError> {
        let file = self
            .fit(cores, version, nlist, sample, rng, stop)?
            .encode()?;
        let hash = *blake3::hash(&file).as_bytes();
        Ok((file, hash))
    }

    /// Installs Codebook `version` from `file` in the Shard of `shared` ([`Self::install_in`]),
    /// refusing a file whose BLAKE3 hash is not `hash` or that holds another version.
    fn install_version(
        &self,
        shared: &Arc<Shared>,
        version: u64,
        hash: &[u8; 32],
        file: &[u8],
    ) -> Result<(), VectorError> {
        if blake3::hash(file).as_bytes() != hash {
            return Err(VectorError::Refused(format!(
                "the file of Codebook v{version} is not the one its hash names"
            )));
        }
        let codebook = Codebook::decode(file)
            .map_err(|e| VectorError::Refused(format!("the file of Codebook v{version}: {e}")))?;
        if codebook.version() != version {
            return Err(VectorError::Refused(format!(
                "the file of Codebook v{version} holds v{}",
                codebook.version()
            )));
        }
        self.install_in(shared, codebook)
    }

    /// Writes `codebook` into the Shard of `shared` and publishes it as this definition's
    /// Codebook ([`VectorIndex::install`]).
    fn install_in(&self, shared: &Arc<Shared>, codebook: Codebook) -> Result<(), VectorError> {
        let owner = |h: &FileHeader| (h.tenant_id, h.collection_id);
        if codebook.field_id() != self.def.field_id
            || owner(codebook.header()) != owner(&self.shard_header)
            || (codebook.dims(), codebook.metric()) != (self.def.dims, self.def.metric)
        {
            return Err(VectorError::Refused(
                "a Codebook of another field, Collection, dims or metric".into(),
            ));
        }
        let (bytes, budget) = (
            codebook.heap_bytes() as u64,
            self.config.memory.ann_cache_bytes,
        );
        if bytes > budget {
            return Err(VectorError::CodebookOverBudget { bytes, budget });
        }
        let info = CodebookInfo {
            definition_id: self.def.definition_id,
            field_id: self.def.field_id,
            version: codebook.version(),
            crc32c: codebook.crc(),
            lost: false,
        };
        let _serial = lock(&self.install);
        let current = self.store.current();
        if (current.as_ref()).is_some_and(|m| m.dropped(self.def.definition_id)) {
            return Err(VectorError::Refused(format!(
                "definition {} was dropped",
                self.def.definition_id
            )));
        }
        let installed = current
            .map(|m| m.codebook_version_floor(self.def.definition_id))
            .filter(|&v| v > 0);
        if installed.is_some_and(|v| v >= codebook.version()) {
            return Err(VectorError::Refused(format!(
                "Codebook v{} does not advance the installed v{}",
                codebook.version(),
                installed.unwrap_or(0)
            )));
        }
        let mut staging = Staging::new(
            Arc::clone(&self.files.fs),
            self.files.root.clone(),
            Arc::clone(&shared.manifests),
        );
        staging.write_all(&info.path(), &codebook.encode()?)?;
        self.files.fs.crash_point("codebook.synced")?;
        staging.commit()?;
        shared.publish(ManifestDelta {
            add_codebooks: vec![info],
            sums: staging.sums(),
            ..Default::default()
        })?;
        drop(staging);
        self.remember(Arc::new(codebook));
        Ok(())
    }
}

/// One vector Index definition on one Shard. Cheap to clone; register it with the Shard's
/// `Deriver` so Segments get lists.
#[derive(Clone)]
pub struct VectorIndex(Arc<Definition>);

impl VectorIndex {
    /// Loads the Codebook the Shard's manifest names for the definition, if any, and removes
    /// the definition's Codebook staging files an interrupted install left.
    pub fn open(
        shard: &Shard,
        def: VectorDefinition,
        config: &EngineConfig,
    ) -> Result<Self, VectorError> {
        Self::open_in(shard.shared(), def, config)
    }

    pub(crate) fn open_in(
        shared: &Arc<Shared>,
        def: VectorDefinition,
        config: &EngineConfig,
    ) -> Result<Self, VectorError> {
        if def.dims == 0 || def.dims as usize > MAX_VECTOR_DIMS {
            return Err(VectorError::Refused(format!(
                "{} dimensions; a definition has 1..={MAX_VECTOR_DIMS}",
                def.dims
            )));
        }
        let pin = shared
            .manifests
            .pin()
            .ok_or(VectorError::Log(LogError::Manifest(ManifestError::Closed)))?;
        let m = pin.manifest();
        let multi = m.schema.index(def.definition_id).is_some_and(|i| {
            matches!(
                i.definition.kind,
                crate::search::IndexKind::MultiVector { .. }
            )
        });
        if multi {
            return Err(VectorError::Refused(format!(
                "definition {} is multi-vector: no index serves it before the rescore stage",
                def.definition_id
            )));
        }
        let files = DerivedFiles::of(shared);
        let install = shared.install_lock(def.definition_id);
        let (caches, tag) = shared.caches();
        let sweep = lock(&install);
        let dir = files.root.join(INDEXES_DIR);
        files.fs.create_dir_all(&dir)?;
        let staged = format!("cb-d{:06}-", def.definition_id);
        for n in files.fs.list(&dir)? {
            if n.starts_with(&staged) && n.ends_with(".cbk.tmp") {
                files.fs.remove(&dir.join(n))?;
            }
        }
        drop(sweep);
        let group = shared.engine.trainer.group(
            (m.tenant_id, m.collection_id, def.definition_id),
            config.vector.trainer_interval,
            config.cpu.background_nice,
        );
        let d = Definition {
            def,
            files,
            store: Arc::clone(&shared.manifests),
            shard_header: FileHeader {
                tenant_id: m.tenant_id,
                collection_id: m.collection_id,
                origin_shard_id: m.shard_id,
                pack_id: 0,
                first_seq: 0,
                block_codec: 0,
            },
            config: config.clone(),
            caches,
            tag,
            install,
            rowsets: Mutex::default(),
            group: Arc::clone(&group),
        };
        if let Some(info) = m.codebook(def.definition_id) {
            match d.codebook_for(info) {
                Ok(_cached) => {}
                // Lost with its directory: the Deriver drops it from the manifest and rolls
                // back what was built against it (R8); a retrain installs a new one.
                Err(VectorError::Fs(crate::fs::FsError::Io(e)))
                    if e.kind() == std::io::ErrorKind::NotFound =>
                {
                    tracing::warn!(path = info.path(), "the manifest's Codebook is missing");
                }
                Err(e) => return Err(e),
            }
        }
        let d = Arc::new(d);
        group.join(&d);
        Ok(Self(d))
    }

    /// The newest Codebook of the latest manifest.
    pub fn codebook(&self) -> Result<Option<Arc<Codebook>>, VectorError> {
        self.0.latest()
    }

    /// Whether the installed Codebook has fewer lists than [`scheduled_lists`] wants for the
    /// Rowset entries of the Collection's open Shards in this Engine (their latest manifests),
    /// so a retrain is due (ADR-0011: a doubling per quadrupling): the Engine's trainer's
    /// Schedule reason ([`Self::maintain`]). `false` with no Codebook installed.
    pub fn retrain_due(&self) -> Result<bool, VectorError> {
        let d = &*self.0;
        let Some(m) = d.store.current() else {
            return Ok(false);
        };
        let Some(info) = m.codebook(d.def.definition_id) else {
            return Ok(false);
        };
        Ok(d.codebook_for(info)?.nlist() < scheduled_lists(d.group.entries(), &d.config.vector))
    }

    /// Trains the next Codebook version from this Shard alone, of the list count
    /// [`scheduled_lists`] gives the Rowset entries of the Collection's open Shards in this
    /// Engine (as [`Self::retrain_due`] and the trainer count them), from a uniform sample of
    /// up to `vector.training_sample_vectors` of the field's raw vectors of the definition's
    /// dims in the pinned manifest's Segments' Rowset entries, and an eighth more held out
    /// to measure its drift baselines on: entries are drawn first, then only
    /// their Puts are read, each frame alone where its block is not cached, and none cached; vectors of other
    /// dims and non-finite ones are left out and drawn past. With no Segment yet, the first
    /// usable Puts of the sealed Packs in Seq order instead. Holds one
    /// index-build worker's share while it runs, and runs k-means' assignment step on its own
    /// thread plus every indexing core free when k-means starts. The Engine's trainer trains
    /// one version from every Shard of the Collection instead ([`Self::maintain`]).
    pub fn train(&self, shard: &Shard, pool: &IndexBuildPool) -> Result<Codebook, VectorError> {
        let d = &*self.0;
        let nlist = scheduled_lists(d.group.entries(), &d.config.vector) as usize;
        let rows = sample_size(d.config.vector.training_sample_vectors);
        let _reservation = d.reserve(pool, nlist, rows[0] + rows[1])?;
        let view = shard.search_view();
        // Above a lost Codebook's version too: versions only advance (V1).
        let version = view.manifest().codebook_version_floor(d.def.definition_id) + 1;
        let mut rng = kmeans::Rng::new(d.def.definition_id ^ version.rotate_left(32));
        let mut sample = Sample::new(d.def.dims as usize);
        d.sample_into((shard.shared(), pool), &view, rows, &mut rng, &mut sample)?;
        // Its PK snapshot keeps every PK memtable flushed since in memory (fjall keeps each
        // version newer than the oldest snapshot): through k-means that was ~500 MB beyond
        // the 1 GiB cap at 20K docs/s (thoth-ng-j7v).
        drop(view);
        let cores = shard.shared().engine.indexing.clone();
        d.fit(&cores, version, nlist, sample, &mut rng, &|| {
            d.store.is_closed()
        })
    }

    /// Writes `codebook` into this Shard alone and publishes it as this definition's Codebook.
    /// Its version must exceed the installed one. Segments built against an older version turn
    /// stale, and the derived worker rebuilds their lists; searches probe them with the older
    /// Codebook meanwhile. The Engine's trainer installs one version in every Shard of the
    /// Collection instead ([`Self::maintain`]).
    pub fn install(&self, shard: &Shard, codebook: Codebook) -> Result<(), VectorError> {
        self.0.install_in(shard.shared(), codebook)
    }

    /// What this Shard holds of the definition in its latest manifest, for a training across
    /// Nodes: its entries for the list-count schedule, its weight in the sample, its version
    /// floor, which the trained version must exceed, and whether its Codebook was lost or
    /// drifted, as the Engine's trainer judges them ([`Self::maintain`]).
    pub fn held(&self) -> Held {
        let d = &*self.0;
        let Some(m) = d.store.current() else {
            return Held::default();
        };
        let entries = rowset_entries(&m);
        let floor = m.codebook_version_floor(d.def.definition_id);
        let installed = d.latest();
        let drifted = |cb: &Codebook| d.group.drifted(cb, d.group.entries(), &d.config.vector);
        Held {
            entries,
            weight: sample_weight(&m, entries),
            floor,
            lost: floor > 0 && !matches!(installed, Ok(Some(_))),
            drifted: matches!(&installed, Ok(Some(cb)) if drifted(cb)),
        }
    }

    /// This Shard's share of a sample for a training elsewhere ([`Self::train_version`]): up
    /// to `want[0]` usable vectors to train on, drawn as [`Self::train`] draws them in an order
    /// seeded by `seed`, then up to `want[1]` more held out. Each part is at most what one
    /// training draws: `vector.training_sample_vectors`, and an eighth of it held out. Its rows'
    /// bytes (`dims + 8` each) are held from the Shard's index-build pool while it is drawn,
    /// waited for in line as a training's share is (`BackedOff` without room, nothing drawn),
    /// unless a training of this Engine gathers it under the share it holds already
    /// ([`Self::train_version`]); the trainer holds the samples it gathers under its share.
    ///
    /// shortcut: the hold ends once the sample is drawn, before the Server encodes and sends
    /// it; hold it to the send if served samples show in memory under load.
    pub fn sample(
        &self,
        shard: &Shard,
        want: [usize; 2],
        seed: u64,
    ) -> Result<Sample, VectorError> {
        let d = &*self.0;
        let most = sample_size(d.config.vector.training_sample_vectors);
        let want = [want[0].min(most[0]), want[1].min(most[1])];
        let mut sample = Sample::new(d.def.dims as usize);
        let (pool, view) = (shard.index_build_pool(), shard.search_view());
        let _held = match d.group.gathering() {
            true => None,
            false => {
                let bytes = ((want[0] + want[1]) * (d.def.dims as usize + 8)) as u64;
                let wait = d.config.projection.backoff_interval;
                let held = pool.reserve_within(bytes, wait, None);
                Some(held.ok_or(VectorError::BackedOff)?)
            }
        };
        let mut rng = kmeans::Rng::new(seed);
        d.sample_into((shard.shared(), &pool), &view, want, &mut rng, &mut sample)?;
        Ok(sample)
    }

    /// Trains Codebook `version` from the samples `gather` returns, the Collection's Shards'
    /// ([`Self::sample`]), `rows` rows at most together, of the list count [`scheduled_lists`]
    /// gives `entries` (the Rowset entries of the Collection's Shards), k-means seeded by
    /// `seed`, and returns its file and the file's BLAKE3 hash for [`Self::install_version`]:
    /// it reads and writes no Shard. Holds one index-build worker's share from before `gather`
    /// runs to the end, as the Engine's trainer holds one through its sampling, so the samples
    /// gathered are in the pool's budget too (`BackedOff` without room, `gather` not run), and a
    /// sample this Engine's Shards draw for it meanwhile holds no more ([`Self::sample`]); stops
    /// once this Shard closes. A training that fails once it holds its share backs off as the
    /// Engine's trainer's does, in the same group, from the Engine's `vector.trainer_interval`
    /// (a Server's, which opens its handles with none): `Waiting` until its wait ends, `gather`
    /// not run.
    pub fn train_version(
        &self,
        version: u64,
        entries: u64,
        (rows, gather): (usize, impl FnOnce() -> Result<Vec<Sample>, VectorError>),
        seed: u64,
    ) -> Result<(Vec<u8>, [u8; 32]), VectorError> {
        let d = &*self.0;
        d.group.waiting()?;
        let shared = d.files.shared.upgrade().ok_or(VectorError::Stopped)?;
        let (pool, cores) = (&shared.engine.index_build, shared.engine.indexing.clone());
        let interval = shared.engine.config.vector.trainer_interval;
        let nlist = scheduled_lists(entries, &d.config.vector) as usize;
        let _reservation = d.reserve(pool, nlist, rows)?;
        // No Shard is held through the gathering and k-means (thoth-ng-4lg).
        drop(shared);
        let train = || {
            let mut sample = Sample::new(d.def.dims as usize);
            for s in d.group.gather(gather)? {
                if s.train.dims != sample.train.dims {
                    return Err(VectorError::Refused("a sample of other dims".into()));
                }
                sample.train.append(s.train);
                sample.holdout.append(s.holdout);
            }
            let mut rng = kmeans::Rng::new(seed);
            d.train_version(&cores, version, nlist, sample, &mut rng, &|| {
                d.store.is_closed()
            })
        };
        let trained = train();
        d.group.tried(&trained, interval);
        trained
    }

    /// Installs Codebook `version`, named from outside with its file's BLAKE3 `hash`, from
    /// `file` into this Shard as [`Self::install`] does, refusing a file whose hash differs or
    /// that holds another version.
    pub fn install_version(
        &self,
        shard: &Shard,
        version: u64,
        hash: &[u8; 32],
        file: &[u8],
    ) -> Result<(), VectorError> {
        self.0.install_version(shard.shared(), version, hash, file)
    }

    /// One pass of the Engine's trainer over this definition on the Collection's Shards of
    /// this Engine, as its background thread runs every `vector.trainer_interval` (ADR 0015):
    /// installs the newest Codebook any of them holds in those that hold an older one or none
    /// (convergence after a crash part-way through an install, or a Shard opened since); else,
    /// when a training is due ([`Reason`]), trains one version from a sample drawn across them
    /// and installs it in each.
    pub fn maintain(&self) -> Result<Maintained, VectorError> {
        self.0.group.maintain()
    }

    /// New vectors' mean errors over the installed Codebook's held-out baselines, the larger
    /// of coarse and code, as `thoth_vector_codebook_drift` reports it; `None` until
    /// `vector.drift_min_vectors` new vectors were built against that version.
    pub fn drift(&self) -> Option<f64> {
        let d = &*self.0;
        let cb = d.latest().ok()??;
        d.group.drift(&cb, &d.config.vector)
    }

    /// What the index indexes.
    pub fn definition(&self) -> VectorDefinition {
        self.0.def
    }

    /// The `k` nearest live Revisions to `query` in the Segments of `view`.
    pub fn search(
        &self,
        view: &SearchView,
        query: &[f32],
        k: usize,
    ) -> Result<VectorHits, VectorError> {
        search::search(
            &self.0,
            view,
            query,
            k,
            None,
            None,
            true,
            &mut VectorWork::default(),
        )
    }

    /// The `k` nearest live Revisions to `query` among a filter's matches: `filter` holds one
    /// bitmap of matching ordinals per Segment of the view's manifest, in its order (the
    /// filter indexes' output on the same Rowsets). A filter matching at most
    /// `vector.exact_filter_max_docs` DocKeys is answered exactly over them; a wider one probes
    /// lists with the filter applied, doubling the lists probed up to `expansion` times
    /// `vector.nprobe` (scaled to `k`) while fewer than `k` hits come back. Short of `k` with lists unprobed,
    /// the matches no probed list held, less those without a vector, are compared exactly
    /// when they fit the same threshold, else it reports `incomplete` (V7). Hybrid queries pass
    /// `text_index.vector_candidate_expansion`.
    pub fn search_filtered(
        &self,
        view: &SearchView,
        query: &[f32],
        k: usize,
        filter: &[roaring::RoaringBitmap],
        expansion: u32,
    ) -> Result<VectorHits, VectorError> {
        search::search(
            &self.0,
            view,
            query,
            k,
            None,
            Some((filter, expansion)),
            true,
            &mut VectorWork::default(),
        )
    }

    /// [`Self::search`], or [`Self::search_filtered`] given `(filter, expansion)`, with what it
    /// did in `work`; `nprobe` replaces the probe width `vector.nprobe` scales to `k`.
    /// Without `rerank`, the approximate candidates come back unreranked
    /// ([`VectorHits::candidates`]), for [`Self::rerank_counted`].
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn search_counted(
        &self,
        view: &SearchView,
        query: &[f32],
        k: usize,
        nprobe: Option<u32>,
        filter: Option<(&[roaring::RoaringBitmap], u32)>,
        rerank: bool,
        work: &mut VectorWork,
    ) -> Result<VectorHits, VectorError> {
        search::search(&self.0, view, query, k, nprobe, filter, rerank, work)
    }

    /// [`Self::search_counted`] up to its probe, for [`probe`] to probe with other Shards'
    /// searches of the same query, then [`Probe::finish`]; those searches pass the same
    /// `shared`. Under the caller's turn.
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn probe<'a>(
        &'a self,
        view: &'a SearchView,
        query: &'a [f32],
        k: usize,
        nprobe: Option<u32>,
        filter: Option<(&'a [roaring::RoaringBitmap], u32)>,
        rerank: bool,
        shared: &Prepared,
    ) -> Result<Probe<'a>, VectorError> {
        Probe::new(&self.0, view, query, k, nprobe, filter, rerank, shared)
    }

    /// The nearest `k` of `candidates`, approximate ones of unreranked searches through this
    /// `view`, reranked against their raw vectors, adding what it did to `work`.
    pub(crate) fn rerank_counted(
        &self,
        view: &SearchView,
        query: &[f32],
        k: usize,
        candidates: Vec<DocKey>,
        work: &mut VectorWork,
    ) -> Result<Vec<(DocKey, f32)>, VectorError> {
        search::rerank_candidates(&self.0, view, query, k, candidates, work)
    }
}

/// A build before any Codebook is installed: no lists, so the Segment is searched exactly.
struct NoCodebook;

impl SegmentIndexBuild for NoCodebook {
    fn add(&mut self, _: u32, _: DocKey, _: &Put) -> Result<(), IndexBuildError> {
        Ok(())
    }

    fn finish(self: Box<Self>, _: &mut IndexOutput<'_>) -> Result<(), IndexBuildError> {
        Ok(())
    }
}

impl SegmentIndexBuilder for VectorIndex {
    fn definition_id(&self) -> u64 {
        self.0.def.definition_id
    }

    fn input(&self) -> BuildInput {
        BuildInput::Vector(self.0.def.field_id)
    }

    fn begin(&self, segment: &SegmentBuild) -> Result<Box<dyn SegmentIndexBuild>, IndexBuildError> {
        let latest = self
            .0
            .latest()
            .map_err(|e| IndexBuildError::Failed(e.to_string()))?;
        // Only a new Segment's vectors are new to the Codebook: a refresh or a merge's rebuild
        // places old ones again, which the drift estimate leaves out (ADR 0015).
        let fresh = segment.tier == 0
            && (self.0.store.current()).is_some_and(|m| {
                m.segments
                    .iter()
                    .all(|s| s.segment_id != segment.segment_id)
            });
        Ok(match latest {
            Some(cb) => Box::new(build::IvfBuild::new(
                Arc::clone(&self.0),
                cb,
                segment,
                fresh,
            )),
            None => Box::new(NoCodebook),
        })
    }

    /// Concatenates the inputs' lists when every input holds lists of one Codebook, else leaves
    /// them to a rebuild against the latest (inputs of mixed versions, or one without lists).
    /// Lists of an older Codebook stay at it, so the merged entry is stale and a refresh
    /// rebuilds it (R7): rebuilding them here held a worker share for minutes and halved
    /// ingest's derive rate (thoth-ng-ea8). Before any Codebook a build writes nothing, and so
    /// does the merge.
    fn merge(
        &self,
        segment: &SegmentBuild,
        inputs: &[MergeInput<'_>],
        out: &mut IndexOutput<'_>,
    ) -> Result<bool, IndexBuildError> {
        let failed = |e: VectorError| IndexBuildError::Failed(e.to_string());
        if self.0.latest().map_err(failed)?.is_none() {
            return Ok(true);
        }
        let m = self.0.store.current();
        let lists: Option<Vec<_>> = (inputs.iter())
            .map(|i| {
                let index = i.index.filter(|x| x.files.len() == 1)?;
                Some((m.as_ref()?.codebook_of(index)?, index.files[0].as_str()))
            })
            .collect();
        let Some(lists) = lists else {
            return Ok(false);
        };
        let Some(&(info, _)) = lists.first() else {
            return Ok(false);
        };
        if lists.iter().any(|(c, _)| c.version != info.version) {
            return Ok(false);
        }
        let cb = self.0.codebook_for(info).map_err(failed)?;
        let lists: Vec<_> = (inputs.iter().zip(&lists))
            .map(|(i, &(_, f))| (i.segment, f, i.remap))
            .collect();
        build::merge(&self.0, &cb, segment, &lists, out)?;
        Ok(true)
    }

    /// The merged Segment's lists, resident if they fit beside its inputs' (thoth-ng-o1qu.7).
    fn preload(&self, segment: &SegmentInfo, doc_keys: u64) -> bool {
        search::preload(&self.0, segment, doc_keys)
    }

    /// Stale unless the entry's one file holds lists of the latest manifest's Codebook version.
    /// A Codebook that cannot be read now is not a reason to rebuild: the build would fail too.
    fn is_stale(&self, index: Option<&SegmentIndex>) -> bool {
        let cb = match self.0.latest() {
            Ok(Some(cb)) => cb,
            Ok(None) => return false,
            Err(error) => {
                tracing::warn!(%error, "reading the latest Codebook failed");
                return false;
            }
        };
        let suffix = lists_suffix(cb.version());
        !index.is_some_and(|i| matches!(&i.files[..], [f] if f.ends_with(&suffix)))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_schedule_doubles_the_lists_each_quadrupling_within_the_bounds() {
        let v = crate::config::VectorConfig::default();
        let at = |n: u64| scheduled_lists(n, &v);
        assert_eq!(
            [
                at(0),
                at(1),
                at(65_535),
                at(262_143),
                at(262_144),
                at(1 << 20),
                at(1 << 22)
            ],
            [256, 256, 256, 256, 512, 1024, 2048]
        );
        assert_eq!([at(16 << 20), at(100_000_000), at(u64::MAX)], [2048; 3]);
        let wide = crate::config::VectorConfig {
            max_ivf_lists: 4096,
            ..v.clone()
        };
        assert_eq!(scheduled_lists(16 << 20, &wide), 4096);
        for n in (0..50).map(|e| 1u64 << e) {
            assert!(at(n) <= 2048 && at(n) <= at(n * 2) && at(n).is_power_of_two());
        }
    }

    /// Stored vectors are f16, so f32 sums cannot overflow today; the errors are summed in
    /// f64 so a wider element type cannot turn a baseline infinite and fail every training.
    #[test]
    fn errors_of_huge_finite_vectors_stay_finite() {
        let header = FileHeader {
            tenant_id: 1,
            collection_id: 2,
            origin_shard_id: 0,
            pack_id: 0,
            first_seq: 0,
            block_codec: 0,
        };
        let cb = Codebook::new(header, 1, 1, 2, vec![0.0, 0.0], vec![0.0; 2], vec![1.0; 2]);
        let e = errors(&cb.unwrap(), &[3e38, -3e38], 0, &[0, 0]);
        assert!(e.iter().all(|e| e.is_finite() && *e > 1e77), "{e:?}");
    }

    #[test]
    fn a_vector_definition_reads_exactly_one_row() {
        let def = VectorDefinition::new(1, 2, Metric::L2);
        let single = [InlineVector::f32(1, vec![1.0, 2.0])];
        assert_eq!(
            canonical_vector(&single, &def, "t", &mut Vec::new()).as_deref(),
            Some(&[1.0, 2.0][..])
        );
        let two_rows = [InlineVector::f32_rows(1, 2, 2, vec![1.0, 2.0, 3.0, 4.0])];
        assert_eq!(
            canonical_vector(&two_rows, &def, "t", &mut Vec::new()),
            None
        );
    }

    #[test]
    fn a_definition_caches_each_codebook_version_on_its_own() {
        let dir = tempfile::tempdir().unwrap();
        let fs: Arc<dyn crate::fs::Fs> = Arc::new(crate::fs::RealFs);
        let header = FileHeader {
            tenant_id: 1,
            collection_id: 2,
            origin_shard_id: 0,
            pack_id: 0,
            first_seq: 0,
            block_codec: 0,
        };
        let cb = |version| {
            Arc::new(Codebook::new(header, 1, version, 1, vec![0.0], vec![0.0], vec![1.0]).unwrap())
        };
        let identity = crate::log::ShardIdentity {
            tenant_id: 1,
            collection_id: 2,
            shard_id: 3,
        };
        let d = Definition {
            def: VectorDefinition {
                definition_id: 1,
                field_id: 1,
                dims: 1,
                metric: Metric::L2,
            },
            files: DerivedFiles {
                fs: Arc::clone(&fs),
                root: dir.path().to_owned(),
                read_chunk: 4096,
                shared: std::sync::Weak::new(),
            },
            store: Arc::new(ManifestStore::open(fs, dir.path(), identity).unwrap()),
            shard_header: FileHeader {
                origin_shard_id: 3,
                ..header
            },
            config: EngineConfig::default(),
            caches: Arc::new(Caches::new(&EngineConfig::default())),
            tag: 0,
            install: Arc::default(),
            rowsets: Mutex::default(),
            group: Arc::new(crate::vector::trainer::Group::new(::metrics::Gauge::noop())),
        };
        d.remember(cb(2));
        d.remember(cb(1));
        assert_eq!(d.held(1).unwrap().version(), 1);
        assert_eq!(
            d.held(2).unwrap().version(),
            2,
            "versions are cached side by side"
        );
        assert!(d.held(3).is_none());
    }
}

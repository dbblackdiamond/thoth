//! IVF/SQ8 vector index: one [`VectorIndex`] per vector Index definition and Shard.
//!
//! A Codebook (coarse centroids and SQ8 parameters) is trained from a sample of the raw-vector
//! Projections ([`VectorIndex::train`]) and installed into each Shard of the Collection
//! ([`VectorIndex::install`]): written under `indexes/`, then published in the manifest's
//! `codebooks`. Versions only advance. As a [`SegmentIndexBuilder`], the index writes each
//! Segment's IVF lists of `(ordinal, SQ8 code)` against the installed Codebook; a Segment whose
//! lists name an older version (or none) is stale, and the derived worker rebuilds it.
//! [`VectorIndex::search`] probes the `nprobe` nearest lists of current Segments, searches the
//! others exactly over their raw vectors, drops candidates that are not the current revision as
//! it produces them, and reranks against the raw vectors.
mod build;
mod kmeans;
mod search;

pub use search::VectorHits;

use crate::config::{EngineConfig, Pool};
use crate::derived::{
    DerivedError, DerivedFiles, IndexBuildError, IndexBuildPool, IndexOutput, RowsetReader,
    SegmentBuild, SegmentIndexBuild, SegmentIndexBuilder, Staging,
};
use crate::fs::FsError;
use crate::log::{LogError, Shard};
use crate::manifest::{CodebookInfo, Manifest, ManifestDelta, SegmentIndex};
use crate::telemetry::POOL_BYTES;
use std::collections::HashMap;
use std::path::PathBuf;
use std::sync::{Arc, Mutex, MutexGuard};
use thoth_format::{Codebook, DocKey, FileHeader, FormatError, Put};

/// Vectors the IVF build skipped: other dimensions than the Codebook's, or not finite
/// (counter). They are never ANN candidates.
pub const SKIPPED: &str = "thoth_vector_skipped_total";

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
    /// A Codebook could not be encoded or built: a trainer bug or a degenerate sample.
    #[error("building a Codebook: {0}")]
    Format(#[from] FormatError),
    #[error("bad vector query: {0}")]
    BadQuery(String),
    #[error("refused: {0}")]
    Refused(String),
    /// The index-build pool has no room for a training worker now.
    #[error("the index-build pool has no room to train")]
    BackedOff,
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

fn lock<T>(m: &Mutex<T>) -> MutexGuard<'_, T> {
    m.lock().unwrap_or_else(|p| p.into_inner())
}

/// The lists file name's suffix for Codebook `version`; the version decides staleness.
fn lists_suffix(version: u64) -> String {
    format!("-ivf-v{version:06}.lists")
}

pub(crate) struct Definition {
    definition_id: u64,
    field_id: u16,
    files: DerivedFiles,
    /// Tenant, Collection and origin Shard of this Shard's files.
    shard_header: FileHeader,
    config: EngineConfig,
    /// The newest installed Codebook; builds use it.
    codebook: Mutex<Option<Arc<Codebook>>>,
    /// Verified Rowsets of recent searches, by id (ids are never reused).
    rowsets: Mutex<HashMap<u64, Arc<RowsetReader>>>,
    ann_bytes: metrics::Gauge,
}

impl Definition {
    fn current(&self) -> Option<Arc<Codebook>> {
        lock(&self.codebook).clone()
    }

    fn read(&self, rel: &str) -> Result<(PathBuf, Vec<u8>), VectorError> {
        let path = self.files.root.join(rel);
        let file = self.files.fs.open(&path)?;
        let mut buf = vec![0u8; file.len() as usize];
        file.read_at(0, &mut buf)?;
        Ok((path, buf))
    }

    /// The Codebook `info` names: the cached one if it is that version, else read from disk.
    fn codebook_for(&self, info: &CodebookInfo) -> Result<Arc<Codebook>, VectorError> {
        if let Some(c) = self.current().filter(|c| c.version == info.version) {
            return Ok(c);
        }
        let (path, buf) = self.read(&info.path())?;
        let c = Codebook::decode(&buf).map_err(|e| corrupt(path.clone(), e))?;
        let owner = |h: &FileHeader| (h.tenant_id, h.collection_id);
        if (c.field_id, c.version) != (info.field_id, info.version)
            || owner(&c.header) != owner(&self.shard_header)
        {
            return Err(corrupt(
                path,
                FormatError::Malformed("names another Codebook"),
            ));
        }
        Ok(Arc::new(c))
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
}

/// One vector Index definition on one Shard. Cheap to clone; register it with the Shard's
/// `Deriver` so Segments get lists.
#[derive(Clone)]
pub struct VectorIndex(Arc<Definition>);

impl VectorIndex {
    /// Loads the Codebook the Shard's manifest names for `definition_id`, if any.
    pub fn open(
        shard: &Shard,
        definition_id: u64,
        field_id: u16,
        config: &EngineConfig,
    ) -> Result<Self, VectorError> {
        let pin = shard.pin();
        let m = pin.manifest();
        let d = Definition {
            definition_id,
            field_id,
            files: shard.derived_files(),
            shard_header: FileHeader {
                tenant_id: m.tenant_id,
                collection_id: m.collection_id,
                origin_shard_id: m.shard_id,
                pack_id: 0,
                first_seq: 0,
                block_codec: 0,
            },
            config: config.clone(),
            codebook: Mutex::new(None),
            rowsets: Mutex::default(),
            ann_bytes: metrics::gauge!(POOL_BYTES, "pool" => Pool::AnnCache.name()),
        };
        if let Some(info) = m.codebook(definition_id) {
            let c = d.codebook_for(info)?;
            d.ann_bytes.set(c.heap_bytes() as f64);
            *lock(&d.codebook) = Some(c);
        }
        Ok(Self(Arc::new(d)))
    }

    /// The newest installed Codebook.
    pub fn codebook(&self) -> Option<Arc<Codebook>> {
        self.0.current()
    }

    /// Trains the next Codebook version from a uniform sample of up to
    /// `vector.training_sample_vectors` raw vectors of the pinned manifest's Projections, of the
    /// first chunk's dimensions. Holds one index-build worker's share while it runs.
    pub fn train(&self, shard: &Shard, pool: &IndexBuildPool) -> Result<Codebook, VectorError> {
        let d = &*self.0;
        let v = &d.config.vector;
        let budget = d.config.memory.index_build_worker_bytes;
        let Some(_reservation) = pool.try_reserve(budget) else {
            return Err(VectorError::BackedOff);
        };
        let pin = shard.pin();
        let m = pin.manifest();
        let version = m.codebook(d.definition_id).map_or(1, |c| c.version + 1);
        let mut rng = kmeans::Rng::new(d.definition_id ^ version.rotate_left(32));
        let (nlist, capacity) = (
            v.ivf_list_count as usize,
            v.training_sample_vectors as usize,
        );
        let mut sample: Option<kmeans::Reservoir> = None;
        let mut values = Vec::new();
        let chunks = m
            .projections
            .iter()
            .filter(|c| c.vector_fields.contains(&d.field_id));
        for chunk in chunks {
            let Some(p) = d.files.vectors(chunk, d.field_id)? else {
                continue;
            };
            let dims = p.dims() as usize;
            let r = match &mut sample {
                Some(r) => r,
                None if dims == 0 => continue,
                None => {
                    // The sample, k-means' working set, and one decoded chunk and its copy.
                    let needed = (capacity * dims * 4) as u64
                        + kmeans::kmeans_bytes(capacity, dims, nlist)
                        + 2 * d.config.projection.chunk_bytes;
                    if needed > budget {
                        return Err(VectorError::TrainingOverBudget { needed, budget });
                    }
                    sample.insert(kmeans::Reservoir {
                        dims,
                        capacity,
                        rows: Vec::with_capacity(capacity * dims),
                        seen: 0,
                    })
                }
            };
            if dims != r.dims {
                continue;
            }
            for (_, row) in p.rows() {
                values.clear();
                values.extend(
                    row.chunks_exact(4)
                        .map(|c| f32::from_le_bytes(c.try_into().unwrap())),
                );
                if values.iter().all(|x| x.is_finite()) {
                    r.offer(&values, &mut rng);
                }
            }
        }
        let have = sample
            .as_ref()
            .map_or(0, |r| (r.rows.len() / r.dims) as u64);
        let Some(r) = sample.filter(|_| have >= nlist as u64) else {
            return Err(VectorError::NotEnoughVectors {
                have,
                need: nlist as u64,
            });
        };
        let centroids = kmeans::kmeans(&r.rows, r.dims, nlist, v.kmeans_iterations, &mut rng);
        let (min, step) = kmeans::sq8_range(&r.rows, r.dims);
        let header = FileHeader {
            origin_shard_id: 0,
            ..d.shard_header
        };
        Ok(Codebook::new(
            header,
            d.field_id,
            version,
            r.dims as u32,
            centroids,
            min,
            step,
        )?)
    }

    /// Writes `codebook` into the Shard and publishes it as this definition's Codebook. Its
    /// version must exceed the installed one. Segments built against an older version turn
    /// stale, and the derived worker rebuilds their lists.
    pub fn install(&self, shard: &Shard, codebook: Codebook) -> Result<(), VectorError> {
        let d = &*self.0;
        let owner = |h: &FileHeader| (h.tenant_id, h.collection_id);
        if codebook.field_id != d.field_id || owner(&codebook.header) != owner(&d.shard_header) {
            return Err(VectorError::Refused(
                "a Codebook of another field or Collection".into(),
            ));
        }
        let (bytes, budget) = (
            codebook.heap_bytes() as u64,
            d.config.memory.ann_cache_bytes,
        );
        if bytes > budget {
            return Err(VectorError::CodebookOverBudget { bytes, budget });
        }
        let info = CodebookInfo {
            definition_id: d.definition_id,
            field_id: d.field_id,
            version: codebook.version,
        };
        // A crashed install may have left this staging file; nothing else writes the name.
        let tmp = d.files.root.join(format!("{}.tmp", info.path()));
        match d.files.fs.remove(&tmp) {
            Err(FsError::Io(e)) if e.kind() == std::io::ErrorKind::NotFound => {}
            other => other?,
        }
        let shared = shard.shared();
        let mut staging = Staging::new(
            Arc::clone(&d.files.fs),
            d.files.root.clone(),
            Arc::clone(&shared.manifests),
        );
        staging.write_all(&info.path(), &codebook.encode()?)?;
        d.files.fs.crash_point("codebook.synced")?;
        staging.commit()?;
        shared.publish(ManifestDelta {
            add_codebooks: vec![info],
            ..Default::default()
        })?;
        drop(staging);
        let mut current = lock(&d.codebook);
        // Two installs may finish out of order; the handle keeps the newer.
        if current
            .as_ref()
            .is_none_or(|c| c.version < codebook.version)
        {
            d.ann_bytes.set(bytes as f64);
            *current = Some(Arc::new(codebook));
        }
        Ok(())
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
        self.0.definition_id
    }

    fn begin(&self, segment: &SegmentBuild) -> Result<Box<dyn SegmentIndexBuild>, IndexBuildError> {
        Ok(match self.0.current() {
            Some(cb) => Box::new(build::IvfBuild::new(Arc::clone(&self.0), cb, segment)),
            None => Box::new(NoCodebook),
        })
    }

    /// Stale unless the entry's one file holds lists of the installed Codebook's version.
    fn is_stale(&self, index: Option<&SegmentIndex>) -> bool {
        let Some(cb) = self.0.current() else {
            return false;
        };
        let suffix = lists_suffix(cb.version);
        !index.is_some_and(|i| matches!(&i.files[..], [f] if f.ends_with(&suffix)))
    }
}

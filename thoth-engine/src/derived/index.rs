//! The hook Index definitions plug into: every Segment build and every merge runs every
//! registered [`SegmentIndexBuilder`] over the new Segment's Rowset, in lockstep, so every
//! definition on a Segment shares its ordinals (the shared-rowset rule).
use super::files::{DerivedFiles, Staging};
use super::metrics::names;
use super::DerivedError;
use crate::fs::{FsError, FsFile};
use crate::manifest::{SegmentIndex, INDEXES_DIR};
use roaring::RoaringBitmap;
use std::collections::BTreeSet;
use thoth_format::{DocKey, Put};

/// The Segment a build is for. A Segment's id is its Rowset's id.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SegmentBuild {
    pub segment_id: u64,
    pub rowset_id: u64,
    pub first_seq: u64,
    pub last_seq: u64,
    pub tier: u32,
    /// Working memory this definition's build may hold: its equal share of the part of the
    /// worker's index-build reservation that the worker's own buffers leave.
    pub memory_bytes: u64,
}

#[derive(Debug, thiserror::Error)]
pub enum IndexBuildError {
    #[error(transparent)]
    Fs(#[from] FsError),
    #[error("{0}")]
    Failed(String),
    /// The build needs more than its share of memory; it fails, and the step backs off.
    #[error("the build needs {needed} bytes of its {budget}-byte share")]
    OverBudget { needed: u64, budget: u64 },
}

/// What a definition's build reads of each Put.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum BuildInput {
    /// The whole canonical Put.
    Puts,
    /// Only this field of the payload: a rebuild over an existing Rowset reads its Projection.
    Field(u16),
    /// Only this field's inline vector: a rebuild reads its raw-vector Projection.
    Vector(u16),
}

/// One Index definition: builds its files over a Segment's Rowset.
pub trait SegmentIndexBuilder: Send + Sync {
    fn definition_id(&self) -> u64;
    /// What its builds read; [`BuildInput::Puts`] unless it says less.
    fn input(&self) -> BuildInput {
        BuildInput::Puts
    }
    /// Starts a build over `segment`, for a Segment built from a Pack or for a merge.
    fn begin(&self, segment: &SegmentBuild) -> Result<Box<dyn SegmentIndexBuild>, IndexBuildError>;
    /// Whether a Segment's entry for this definition (`None`: it has none) must be rebuilt,
    /// for instance because it was built against an older Codebook. The worker rebuilds stale
    /// entries once nothing is left to build or merge. A rebuild must write new file names.
    fn is_stale(&self, index: Option<&SegmentIndex>) -> bool {
        let _ = index;
        false
    }
}

/// One definition's build over one Segment.
pub trait SegmentIndexBuild: Send {
    /// Every Rowset entry, in ordinal order, with its canonical Put.
    fn add(&mut self, ordinal: u32, doc_key: DocKey, put: &Put) -> Result<(), IndexBuildError>;
    /// Whether its adds are worth an indexing core of their own beside the reading thread's.
    /// A build that says no is fed inline on the reading thread and holds no core.
    fn wants_thread(&self) -> bool {
        false
    }
    /// Writes the definition's files through `out`. A failure leaves the old Segments serving.
    fn finish(self: Box<Self>, out: &mut IndexOutput<'_>) -> Result<(), IndexBuildError>;
}

/// Where a definition writes its files: staged, synced, then published with the Segment.
pub struct IndexOutput<'a> {
    pub(crate) staging: &'a mut Staging,
    pub(crate) prefix: String,
    pub(crate) files: Vec<String>,
}

/// One file a definition streams through [`IndexOutput::create`].
pub struct IndexFile(Box<dyn FsFile>);

impl IndexFile {
    pub fn append(&mut self, bytes: &[u8]) -> Result<(), IndexBuildError> {
        Ok(self.0.append(bytes)?)
    }

    /// Syncs the file; it is published with the Segment.
    pub fn finish(self) -> Result<(), IndexBuildError> {
        Ok(self.0.sync_data()?)
    }
}

impl IndexOutput<'_> {
    /// Writes and syncs one file, named `{definition}-{segment}-{name}` under `indexes/`.
    /// Returns its path relative to the Shard directory.
    pub fn write(&mut self, name: &str, bytes: &[u8]) -> Result<String, IndexBuildError> {
        let (rel, mut file) = self.create(name)?;
        file.append(bytes)?;
        file.finish()?;
        Ok(rel)
    }

    /// Starts a file named as [`Self::write`] names it, for a definition that streams it
    /// rather than holding it whole. Returns its path relative to the Shard directory.
    pub fn create(&mut self, name: &str) -> Result<(String, IndexFile), IndexBuildError> {
        if name.is_empty() || name.contains('/') || name.ends_with(".tmp") {
            return Err(IndexBuildError::Failed(format!(
                "bad index file name {name:?}"
            )));
        }
        let rel = format!("{INDEXES_DIR}/{}-{name}", self.prefix);
        if self.files.contains(&rel) {
            return Err(IndexBuildError::Failed(format!("{rel} written twice")));
        }
        let file = self.staging.create(&rel).map_err(|e| match e {
            DerivedError::Fs(e) => IndexBuildError::Fs(e),
            other => IndexBuildError::Failed(other.to_string()),
        })?;
        self.files.push(rel.clone());
        Ok((rel, IndexFile(file)))
    }
}

/// One Index definition's matches on one Segment, as ordinals of a Rowset.
#[derive(Debug, Clone, PartialEq)]
pub struct SegmentMatches {
    pub rowset_id: u64,
    pub ordinals: RoaringBitmap,
}

/// Intersects two definitions' matches, in `a`'s Rowset. Under the shared-rowset rule both use
/// the Segment's Rowset and this is ordinal equality. Matches over different Rowsets take the
/// DocKey-join fallback, a correctness path only: it reads both Rowsets and is counted in
/// `thoth_rowset_join_fallbacks_total`, which tests assert stays 0 in normal operation.
pub fn intersect(
    files: &DerivedFiles,
    a: &SegmentMatches,
    b: &SegmentMatches,
) -> Result<SegmentMatches, DerivedError> {
    if a.rowset_id == b.rowset_id {
        return Ok(SegmentMatches {
            rowset_id: a.rowset_id,
            ordinals: &a.ordinals & &b.ordinals,
        });
    }
    metrics::counter!(names::ROWSET_JOIN_FALLBACKS).increment(1);
    let (ra, rb) = (
        files.open_rowset(a.rowset_id)?,
        files.open_rowset(b.rowset_id)?,
    );
    let keys: BTreeSet<DocKey> = b
        .ordinals
        .iter()
        .map(|o| rb.doc_key(o))
        .collect::<Result<_, _>>()?;
    let mut ordinals = RoaringBitmap::new();
    for o in &a.ordinals {
        if keys.contains(&ra.doc_key(o)?) {
            ordinals.insert(o);
        }
    }
    Ok(SegmentMatches {
        rowset_id: a.rowset_id,
        ordinals,
    })
}

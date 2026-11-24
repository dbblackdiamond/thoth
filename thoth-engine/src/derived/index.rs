//! The hook Index definitions plug into: every Segment build and every merge runs every
//! registered [`SegmentIndexBuilder`] over the new Segment's Rowset, in lockstep, so every
//! definition on a Segment shares its ordinals (the shared-rowset rule). A merge first asks
//! each definition to merge its inputs' files ([`SegmentIndexBuilder::merge`]) and rebuilds
//! from the Packs only those that cannot.
use super::files::{DerivedFiles, Staging};
use super::metrics::names;
use super::DerivedError;
use crate::fs::{FsError, FsFile};
use crate::manifest::{SegmentIndex, SegmentInfo, INDEXES_DIR};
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
    /// Only this field's inline vector: a rebuild reads the Puts from the Packs, as a build
    /// does (there is no raw-vector Projection).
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
    /// Writes the merged Segment's entry through `out` from its inputs' entries, without a
    /// Put, and returns true; or returns false having written nothing, and the merge rebuilds
    /// it from the Packs as a build does. The default always rebuilds.
    fn merge(
        &self,
        segment: &SegmentBuild,
        inputs: &[MergeInput<'_>],
        out: &mut IndexOutput<'_>,
    ) -> Result<bool, IndexBuildError> {
        let _ = (segment, inputs, out);
        Ok(false)
    }
    /// Just before merged Segment `segment` (its Rowset `doc_keys` long) is published: loads
    /// into memory what searches read of its entry, if the definition keeps such a copy and
    /// it fits; whether it did, so the warm-up's second read before the publish leaves its
    /// files out. A hint; the default loads nothing.
    fn preload(&self, segment: &SegmentInfo, doc_keys: u64) -> bool {
        let _ = (segment, doc_keys);
        false
    }
}

/// One input Segment of a merge, as a definition's [`SegmentIndexBuilder::merge`] sees it.
pub struct MergeInput<'a> {
    pub segment: &'a SegmentInfo,
    /// Its entry for the definition, `None` if it has none.
    pub index: Option<&'a SegmentIndex>,
    pub remap: &'a Remap,
}

/// Where a merge input's ordinals go in the merged Rowset: its live ones keep their order,
/// after the live ones of the inputs before it; its dead ones go nowhere. One bit per ordinal
/// and the live count before each 64 of them, so a lookup is a popcount.
#[derive(Debug, Default)]
pub struct Remap {
    base: u32,
    len: u32,
    live: u32,
    bits: Vec<u64>,
    before: Vec<u32>,
}

impl Remap {
    /// An input whose first live ordinal lands at `base` in the merged Rowset.
    pub(crate) fn new(base: u32) -> Self {
        Self {
            base,
            ..Self::default()
        }
    }

    /// Appends the input's next ordinal, live or dead.
    pub(crate) fn push(&mut self, live: bool) {
        let bit = self.len % 64;
        if bit == 0 {
            self.bits.push(0);
            self.before.push(self.live);
        }
        if live {
            *self.bits.last_mut().expect("pushed above") |= 1 << bit;
            self.live += 1;
        }
        self.len += 1;
    }

    /// The input's Rowset length: its ordinals are below it.
    pub fn len(&self) -> u32 {
        self.len
    }

    pub fn is_empty(&self) -> bool {
        self.len == 0
    }

    /// The input's live entries.
    pub fn live(&self) -> u32 {
        self.live
    }

    /// The merged ordinal of the input's `ordinal`, `None` if it is dead or beyond the input.
    #[inline]
    pub fn get(&self, ordinal: u32) -> Option<u32> {
        let (w, bit) = ((ordinal / 64) as usize, ordinal % 64);
        let word = *self.bits.get(w)?;
        (word >> bit & 1 == 1)
            .then(|| self.base + self.before[w] + (word & ((1u64 << bit) - 1)).count_ones())
    }
}

/// The indexing cores a build's adds took beside its own thread, summed over a Pack's builds
/// for its `thoth::build_step` line: what the text side got next to placing (thoth-ng-uhgc).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct CoresTaken {
    /// Text analysis batches, the workers they asked for and got, their chunks and the chunks
    /// analysed on those workers rather than on the build's own thread.
    pub analysis_batches: u64,
    pub analysis_asked: u64,
    pub analysis_got: u64,
    pub analysis_chunks: u64,
    pub analysis_worker_chunks: u64,
    /// Vector placing batches and the threads they ran on, the build's own included.
    pub place_calls: u64,
    pub place_threads: u64,
}

/// One definition's build over one Segment.
pub trait SegmentIndexBuild: Send {
    /// Every Rowset entry, in ordinal order, with its canonical Put.
    fn add(&mut self, ordinal: u32, doc_key: DocKey, put: &Put) -> Result<(), IndexBuildError>;
    /// How much its adds are worth an indexing core of their own beside the reading thread's:
    /// free cores go to the highest ranks first, so the costliest builds get them. A build of
    /// rank 0, the default, is fed inline on the reading thread and holds no core.
    fn thread_rank(&self) -> u8 {
        0
    }
    /// Adds the cores its adds took so far to `taken`; none by default.
    fn cores_taken(&self, _taken: &mut CoresTaken) {}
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

#[cfg(test)]
mod tests {
    use super::Remap;

    #[test]
    fn a_remap_sends_live_ordinals_after_the_base_in_order_and_dead_ones_nowhere() {
        let live = |o: u32| o % 3 != 1 && o != 64 && o != 127;
        let mut r = Remap::new(10);
        for o in 0..200 {
            r.push(live(o));
        }
        let mut next = 10;
        for o in 0..200 {
            let want = live(o).then(|| {
                next += 1;
                next - 1
            });
            assert_eq!(r.get(o), want, "ordinal {o}");
        }
        assert_eq!((r.len(), r.live()), (200, next - 10));
        assert_eq!(r.get(200), None);
    }
}

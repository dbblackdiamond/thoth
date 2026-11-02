//! The consistent view one search reads: a manifest pin, whose visibility generation decides
//! what is excluded, and a snapshot of the PK directory taken with it. Every liveness check of
//! a search, and of every clause of one hybrid query, goes through the same view, so a later
//! commit never changes its answer.
use super::cache::{self, allocated, HeapBytes};
use super::{LogError, Revision, Shard, Shared};
use crate::manifest::{Manifest, Pin};
use roaring::RoaringTreemap;
use std::sync::Arc;
use thoth_format::DocKey;

/// One Segment's excluded put_seqs under one visibility generation, built on first use, or
/// the note that they exceed the cache, so each key reads the runs instead.
pub(crate) enum Excluded {
    Set(RoaringTreemap),
    TooLarge,
}

/// What an exclusion entry's wide key adds to the cache's flat `ENTRY_BYTES`: 818 B per entry
/// by `size_of` (a unit test recomputes it) against 768.
pub(crate) const EXCLUSION_ENTRY_EXTRA: u64 = 64;

impl HeapBytes for Excluded {
    /// The set's bytes and [`EXCLUSION_ENTRY_EXTRA`].
    fn heap_bytes(&self) -> u64 {
        EXCLUSION_ENTRY_EXTRA
            + match self {
                Excluded::Set(s) => allocated(s.serialized_size()),
                Excluded::TooLarge => 0,
            }
    }
}

impl Shared {
    /// Whether `m`'s visibility generation excludes `put_seq` through `sets` and the deferred
    /// runs: through their put_seqs in `[lo, hi]`, cached under `segment` while they fit
    /// `memory.query_bytes`, else by reading the runs for this key alone.
    pub(crate) fn excludes(
        &self,
        m: &Manifest,
        sets: &[&crate::manifest::TombstoneSet],
        deferred: &[crate::manifest::DeferredRun],
        segment: Option<(u64, u64, u64)>,
        put_seq: u64,
    ) -> Result<bool, LogError> {
        let v = &m.visibility;
        let mut files = sets
            .iter()
            .flat_map(|s| s.files())
            .chain(deferred.iter().map(|d| &d.run));
        if files.all(|r| r.count == 0) {
            return Ok(false);
        }
        let coverage = m.segment_coverage();
        let runs = crate::visibility::Runs {
            fs: &*self.fs,
            root: &self.paths.root,
            header: crate::visibility::run_header(m),
        };
        let Some((segment_id, lo, hi)) = segment else {
            return runs.contains(sets, deferred, coverage, put_seq);
        };
        // A deferred Revision counts once coverage reaches its killer, so the subset changes
        // with coverage up to the latest killer.
        let key = (
            self.cache_tag,
            v.generation,
            segment_id,
            v.deferred_horizon(coverage),
        );
        let cache = &self.engine.caches.exclusions;
        let set = cache.get_or_load(&key, || {
            let set = Excluded::Set(runs.collect(sets, deferred, coverage, lo, hi)?);
            let fits = cache::Lru::<(u64, u64, u64, u64), Excluded>::charge(&set) <= cache.budget();
            Ok::<_, LogError>(if fits { set } else { Excluded::TooLarge })
        })?;
        match &*set {
            Excluded::Set(s) => Ok(s.contains(put_seq)),
            Excluded::TooLarge => runs.contains(sets, deferred, coverage, put_seq),
        }
    }
}

/// One search's pin and PK-directory snapshot. Holding it keeps the pinned files on disk and
/// the snapshot's directory versions in fjall, so keep it for one query only.
pub struct SearchView {
    shared: Arc<Shared>,
    pin: Pin,
    pk: fjall::Snapshot,
    /// Also exclude what the PK snapshot no longer names (`LatestExclusions`).
    latest: bool,
}

impl Shard {
    /// Pins the committed manifest and snapshots the PK directory with it. Exclusions are the
    /// pinned visibility generation's (`Snapshot`): a Revision killed by a mutation the
    /// visibility worker has not consumed yet still shows.
    pub fn search_view(&self) -> SearchView {
        self.view_of(false)
    }

    /// As [`Self::search_view`], and also excludes every Revision the PK snapshot no longer
    /// names (`LatestExclusions`): one Put read and one directory lookup per candidate.
    pub fn search_view_latest(&self) -> SearchView {
        self.view_of(true)
    }

    fn view_of(&self, latest: bool) -> SearchView {
        let pin = self.pin();
        SearchView {
            pk: self.shared.engine.db.snapshot(),
            shared: Arc::clone(&self.shared),
            pin,
            latest,
        }
    }
}

impl SearchView {
    pub fn pin(&self) -> &Pin {
        &self.pin
    }

    /// A search's turn on its Engine's cores (`cpu.max_searching_cores`), held until dropped.
    pub(crate) fn turn(&self) -> crate::cores::Turn {
        self.shared.engine.searching.turn()
    }

    /// Whether the view is of the Shard whose manifests `store` holds: the same Shard, not
    /// just the same identity.
    pub(crate) fn is_of(&self, store: &Arc<crate::manifest::ManifestStore>) -> bool {
        Arc::ptr_eq(&self.shared.manifests, store)
    }

    pub fn manifest(&self) -> &Arc<Manifest> {
        self.pin.manifest()
    }

    /// Whether `key` is visible in this view: not excluded by the pinned visibility
    /// generation and, for a `LatestExclusions` view, still its Primary key's Current revision
    /// in the PK snapshot (a Revision whose Put no pinned Pack holds was compacted away, so it
    /// is not).
    pub fn is_current(&self, key: DocKey) -> Result<bool, LogError> {
        if self.excluded(key)? {
            return Ok(false);
        }
        if !self.latest {
            return Ok(true);
        }
        let Some(revision) = self.shared.read_put_in(self.pin.manifest(), key)? else {
            return Ok(false);
        };
        Ok(self.shared.pk.get_at(&self.pk, &revision.pk)? == Some(key))
    }

    /// Whether the pinned generation excludes `key`: through the lazily built set of its
    /// Segment, or the runs themselves for a key no Segment holds.
    fn excluded(&self, key: DocKey) -> Result<bool, LogError> {
        let m = self.pin.manifest();
        let v = &m.visibility;
        let i = m.segments.partition_point(|s| s.last_seq < key.put_seq);
        let segment = m
            .segments
            .get(i)
            .filter(|s| s.first_seq <= key.put_seq)
            .map(|s| (s.segment_id, s.first_seq, s.last_seq));
        self.shared
            .excludes(m, &[&v.direct, &v.jobs], &v.deferred, segment, key.put_seq)
    }

    /// The Put at `key` through the pinned Packs, `None` if no pinned Pack holds it.
    pub(crate) fn read_put(&self, key: DocKey) -> Result<Option<Revision>, LogError> {
        self.shared.read_put_in(self.pin.manifest(), key)
    }
}

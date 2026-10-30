//! The consistent view one search reads: a manifest pin, whose visibility generation decides
//! what is excluded, and a snapshot of the PK directory taken with it. Every liveness check of
//! a search, and of every clause of one hybrid query, goes through the same view, so a later
//! commit never changes its answer.
use super::cache::{allocated, HeapBytes};
use super::{LogError, Revision, Shard, Shared};
use crate::manifest::{Manifest, Pin};
use roaring::RoaringTreemap;
use std::sync::Arc;
use thoth_format::DocKey;

/// One Segment's excluded put_seqs under one visibility generation, built on first use.
pub(crate) struct Excluded(RoaringTreemap);

impl HeapBytes for Excluded {
    fn heap_bytes(&self) -> u64 {
        allocated(self.0.serialized_size())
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
        let coverage = m.segment_coverage();
        let sets = [&v.direct, &v.jobs];
        let deferred = &v.deferred;
        let files = || {
            sets.iter()
                .flat_map(|s| s.files())
                .chain(deferred.iter().map(|d| &d.run))
        };
        if files().all(|r| r.count == 0) {
            return Ok(false);
        }
        let shared = &*self.shared;
        let (fs, root) = (&*shared.fs, &shared.paths.root);
        let i = m.segments.partition_point(|s| s.last_seq < key.put_seq);
        let Some(s) = m.segments.get(i).filter(|s| s.first_seq <= key.put_seq) else {
            for set in sets {
                if crate::visibility::contains(fs, root, set, key.put_seq)? {
                    return Ok(true);
                }
            }
            return crate::visibility::contains_deferred(fs, root, deferred, coverage, key.put_seq);
        };
        // A deferred Revision counts once coverage reaches its killer, so the subset changes
        // with coverage up to the latest killer.
        let cache_key = (v.generation, s.segment_id, v.deferred_horizon(coverage));
        let set = shared.visibility_cache.get_or_load(&cache_key, || {
            let mut out = crate::visibility::collect(fs, root, &sets, s.first_seq, s.last_seq)?;
            crate::visibility::collect_deferred(
                fs,
                root,
                deferred,
                coverage,
                s.first_seq,
                s.last_seq,
                &mut out,
            )?;
            Ok::<_, LogError>(Excluded(out))
        })?;
        Ok(set.0.contains(key.put_seq))
    }

    /// The Put at `key` through the pinned Packs, `None` if no pinned Pack holds it.
    pub(crate) fn read_put(&self, key: DocKey) -> Result<Option<Revision>, LogError> {
        self.shared.read_put_in(self.pin.manifest(), key)
    }
}

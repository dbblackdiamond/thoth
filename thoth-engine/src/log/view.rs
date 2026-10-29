//! The consistent view one search reads: a manifest pin and a snapshot of the PK directory
//! taken with it. Every liveness check of a search, and of every clause of one hybrid query,
//! goes through the same view, so a later commit never changes its answer.
use super::{LogError, Revision, Shard, Shared};
use crate::manifest::{Manifest, Pin};
use std::sync::Arc;
use thoth_format::DocKey;

/// One search's pin and PK-directory snapshot. Holding it keeps the pinned files on disk and
/// the snapshot's directory versions in fjall, so keep it for one query only.
pub struct SearchView {
    shared: Arc<Shared>,
    pin: Pin,
    pk: fjall::Snapshot,
}

impl Shard {
    /// Pins the committed manifest and snapshots the PK directory with it.
    pub fn search_view(&self) -> SearchView {
        let pin = self.pin();
        SearchView {
            pk: self.shared.engine.db.snapshot(),
            shared: Arc::clone(&self.shared),
            pin,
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

    /// Whether `key` is its Primary key's Current revision in this view. A Revision whose Put
    /// no pinned Pack holds was compacted away, so it is not.
    ///
    /// shortcut: reads the Put to learn its Primary key; visibility generations replace this
    /// (thoth-ng-ds2.8).
    pub fn is_current(&self, key: DocKey) -> Result<bool, LogError> {
        let Some(revision) = self.shared.read_put_in(self.pin.manifest(), key)? else {
            return Ok(false);
        };
        Ok(self.shared.pk.get_at(&self.pk, &revision.pk)? == Some(key))
    }

    /// The Put at `key` through the pinned Packs, `None` if no pinned Pack holds it.
    pub(crate) fn read_put(&self, key: DocKey) -> Result<Option<Revision>, LogError> {
        self.shared.read_put_in(self.pin.manifest(), key)
    }
}

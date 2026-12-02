//! Drop Collection, asynchronous. The call commits the state `dropping`, and from that commit
//! the Collection is not found for every call but get and list. On each Node placed on it, the
//! drop task then closes the Shards there, removes their keyspaces from the Engine's Database,
//! deletes the Collection's files and its field dictionary there, and reports it in a Catalog
//! change ([`Change::Dropped`]); the Collection leaves the Catalog with the last Node's report.
//! The task is driven by the catalog state and every step is idempotent, so a drop cut at any
//! step is finished by the reconcile at the Node's next start.
use super::{lock, ApiError, CollectionInfo, Coordinator};
use crate::catalog::{Catalog, CatalogError, Change, Collection, CollectionState, ShardRange};
use crate::host::ShardHost;
use std::ops::Deref;
use std::path::Path;
use std::sync::Arc;
use std::time::Duration;
use thoth_engine::fs::{Fs, FsError};
use thoth_engine::log::ShardIdentity;

impl Coordinator {
    /// Drops a Collection: returns once the state `dropping` is committed, and leaves the work
    /// to a background task. A get returns the Collection as `dropping` until the task's last
    /// commit, then not found.
    pub async fn drop_collection(
        self: &Arc<Self>,
        tenant: &str,
        name: &str,
    ) -> Result<CollectionInfo, ApiError> {
        let (this, tenant, name, span) = (
            Arc::clone(self),
            tenant.to_owned(),
            name.to_owned(),
            tracing::Span::current(),
        );
        // Syncs the catalog: blocking file work.
        let marked = span.clone();
        let dropping = tokio::task::spawn_blocking(move || {
            let dropping = marked.in_scope(|| this.mark_dropping(&tenant, &name))?;
            Ok::<_, ApiError>((this, dropping))
        });
        let (this, dropping) = dropping
            .await
            .map_err(|e| ApiError::Internal(e.to_string()))??;
        let info = this.info(&dropping).await;
        // Long on a large Collection: the call does not wait for it. Claimed once it starts, so a
        // task its runtime cancels first leaves the drop to the reconcile thread.
        let drop = move || {
            let drops = {
                let _change = lock(&this.changes);
                this.drops()
            };
            // Dropped, not shadowed: the task holds the Coordinator by a `Weak` from here on.
            let held = Arc::downgrade(&this);
            std::mem::drop(this);
            drops
                .iter()
                .for_each(|c| Self::finish_drop(|| held.upgrade(), c))
        };
        tokio::task::spawn_blocking(move || span.in_scope(drop));
        info
    }

    fn mark_dropping(&self, tenant: &str, name: &str) -> Result<Collection, ApiError> {
        let tenant_id = self.serving(tenant)?;
        let _change = lock(&self.changes);
        let catalog = self.catalog.snapshot();
        let mut dropping = (catalog.collection(tenant_id, name))
            .filter(|c| c.state == CollectionState::Active)
            .ok_or_else(|| ApiError::NotFound(format!("no Collection `{name}`")))?
            .clone();
        // The drop is committed by this write and cannot be cancelled from here on.
        dropping.version = self.commit(Change::Drop(dropping.id))?;
        dropping.state = CollectionState::Dropping;
        tracing::info!(collection = %dropping.name, collection_id = %dropping.id, version = dropping.version, "Collection dropping");
        Ok(dropping)
    }

    /// Whether `catalog` places Shard `s` on this Node, as a Move's destination too, which a drop
    /// must report as well. A Node alone in its Catalog holds every Shard.
    fn placed_here(&self, catalog: &Catalog, s: &ShardRange) -> bool {
        catalog.nodes.len() < 2 || s.placement.contains(&self.node_id())
    }

    /// Claims the drop task of each `dropping` Collection placed on this Node whose task has not
    /// started here since the start, for the caller to run at once ([`Coordinator::finish_drop`]):
    /// a claim never waits on a task that may not run. Run under `changes`, or at start, so no
    /// reconcile reading the Collection active opens its Shards meanwhile.
    pub(super) fn drops(&self) -> Vec<Collection> {
        let catalog = self.catalog.snapshot();
        let mut started = lock(&self.drops);
        let placed = |c: &&Collection| {
            c.state == CollectionState::Dropping
                && (c.shards.iter()).any(|s| self.placed_here(&catalog, s))
        };
        (catalog.collections.iter().filter(placed))
            .filter(|c| started.insert(c.id))
            .cloned()
            .collect()
    }

    /// The drop task on this Node, from wherever an earlier run stopped, run by the Coordinator
    /// `held` gives, asked again for each try at the report, which is sent until a Leader commits
    /// it: a task holding the Coordinator by a `Weak` keeps it only while it works, and ends once
    /// it is dropped, leaving the report to the next start. Another step that fails leaves the
    /// Collection `dropping` and this Node in its Placement, for the reconcile after the next
    /// change this Node applies, or at its next start.
    pub(super) fn finish_drop<C: Deref<Target = Self>>(
        held: impl Fn() -> Option<C>,
        c: &Collection,
    ) {
        let Some(this) = held() else { return };
        let steps = this.drop_steps(c);
        drop(this);
        match steps.and_then(|()| Self::report_dropped(&held, c)) {
            Ok(()) => {
                tracing::info!(collection = %c.name, collection_id = %c.id, "Collection dropped on this Node")
            }
            Err(cause) => {
                if let Some(this) = held() {
                    lock(&this.drops).remove(&c.id);
                }
                tracing::error!(collection = %c.name, collection_id = %c.id, cause, "the drop did not finish on this Node: the next change it applies, or its next start, resumes it")
            }
        }
    }

    /// Commits this Node's report that `c` is dropped here, sent again while no Leader commits
    /// it, as no later change may come to retry it; until the Coordinator `held` gives for a try
    /// is gone or stopping.
    fn report_dropped<C: Deref<Target = Self>>(
        held: &impl Fn() -> Option<C>,
        c: &Collection,
    ) -> Result<(), String> {
        let mut wait = Duration::from_millis(100);
        loop {
            let this = held().ok_or("the Server stopped before a Leader committed the report")?;
            let reported = {
                let _change = lock(&this.changes);
                let node = this.catalog.id();
                this.catalog.commit(Change::Dropped { id: c.id, node })
            };
            match reported {
                Err(CatalogError::Unavailable(why)) if this.stopping().is_none() => {
                    tracing::warn!(collection = %c.name, collection_id = %c.id, why, "the drop's report found no Leader: sent again")
                }
                reported => {
                    return (reported.map(drop)).map_err(|e| format!("committing the catalog: {e}"))
                }
            }
            drop(this);
            std::thread::sleep(wait);
            wait = (wait * 2).min(Duration::from_secs(5));
        }
    }

    /// Closes this Node's Shards of `c`, removes their keyspaces and deletes its files here.
    fn drop_steps(&self, c: &Collection) -> Result<(), String> {
        // A Move's bootstrap here holds its Shard's keyspaces until its next file, where it
        // finds the Collection dropping.
        while lock(&self.bootstraps)
            .values()
            .any(|r| r.collection == c.id)
        {
            if self.stopping().is_some() {
                return Err("the Server stops before a Move's bootstrap here ended".into());
            }
            std::thread::sleep(Duration::from_millis(10));
        }
        let host = lock(&self.hosts).remove(&c.id);
        for shard in host.map(|h| h.shards.clone()).into_iter().flatten() {
            self.close_shard(shard)?;
        }
        // Each Shard is closed, or was never opened by this process: a Shard of a `dropping`
        // Collection is not opened, so its drop mark is never met here.
        let catalog = self.catalog.snapshot();
        for range in c.shards.iter().filter(|s| self.placed_here(&catalog, s)) {
            let identity = ShardIdentity {
                tenant_id: c.tenant_id,
                collection_id: c.id.as_u128(),
                shard_id: range.shard_id,
            };
            let removed = self.engine.remove_shard_keyspaces(identity);
            removed
                .map_err(|e| format!("Shard {}: removing its keyspaces: {e}", range.shard_id))?;
            let crash = self.fs.crash_point("drop.keyspaces_removed");
            crash.map_err(|e| e.to_string())?;
        }
        let collections = self.server.data_dir.join("collections");
        // A Move's destination that copied nothing yet never made `collections/`.
        let synced = || match collections.exists() {
            true => self.fs.sync_dir(&collections),
            false => Ok(()),
        };
        let deleted =
            remove_tree(&*self.fs, &collections.join(c.id.to_string())).and_then(|()| synced());
        deleted.map_err(|e| format!("deleting its files: {e}"))
    }

    /// Drops `shard`, which closes it, once no call in flight holds it.
    pub(super) fn close_shard(&self, mut shard: Arc<ShardHost>) -> Result<(), String> {
        loop {
            match Arc::try_unwrap(shard) {
                Ok(host) => {
                    drop(host);
                    return Ok(());
                }
                Err(held) => shard = held,
            }
            if self.stopping().is_some() {
                return Err("the Server stops before a call in flight released a Shard".into());
            }
            std::thread::sleep(Duration::from_millis(10));
        }
    }
}

/// Removes `dir` and everything under it; gone already is fine. A directory's removals are
/// durable before the directory itself goes, so a cut never leaves a file to restore in a
/// directory that is gone.
pub(super) fn remove_tree(fs: &dyn Fs, dir: &Path) -> Result<(), FsError> {
    if !dir.exists() {
        return Ok(());
    }
    for name in fs.list(dir)? {
        let path = dir.join(name);
        match path.is_dir() {
            true => remove_tree(fs, &path)?,
            false => fs.remove(&path)?,
        }
    }
    fs.sync_dir(dir)?;
    // shortcut: `Fs` removes files, not directories, so the empty directory goes outside the
    // seam (a `FaultFs` does not model it); add `Fs::remove_dir` if a test needs to cut there.
    Ok(std::fs::remove_dir(dir)?)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::Config;
    use crate::coordinator::CollectionDecl;
    use serde_json::json;
    use std::time::Instant;
    use thoth_engine::fs::RealFs;

    fn open(dir: &Path) -> Arc<Coordinator> {
        let mut config = Config::default();
        config.server.data_dir = dir.to_owned();
        // The test calls the coordinator directly, so no key is ever presented.
        for (file, name) in [
            (&mut config.server.management_key_file, "management.keys"),
            (&mut config.server.document_key_file, "document.keys"),
        ] {
            *file = dir.join(name);
            std::fs::write(&*file, "").unwrap();
        }
        config.validate().unwrap();
        Arc::new(Coordinator::open(Arc::new(RealFs), &config).unwrap())
    }

    fn decl(name: &str) -> CollectionDecl {
        serde_json::from_value(json!({ "name": name, "fields": { "title": {} } })).unwrap()
    }

    #[test]
    fn a_dropping_collection_is_not_found_keeps_its_name_and_waits_for_calls_in_flight() {
        let dir = tempfile::tempdir().unwrap();
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        let c = open(dir.path());
        let notes = c.create("default", decl("notes")).unwrap();
        let at = ("default", "notes", "doc-1");
        let document = serde_json::from_value(json!({ "fields": { "title": "t" } })).unwrap();
        rt.block_on(c.put_document(at, None, document)).unwrap();
        // A call in flight holds the host until it ends.
        let in_flight = lock(&c.hosts).get(&notes.id).cloned().unwrap();

        let dropping = rt.block_on(c.drop_collection("default", "notes")).unwrap();
        assert_eq!(
            (dropping.state, dropping.version, dropping.id),
            (CollectionState::Dropping, 2, notes.id)
        );
        let not_found = |e: ApiError| matches!(e, ApiError::NotFound(_));
        assert!(not_found(
            rt.block_on(c.get_document(at, false)).unwrap_err()
        ));
        let alter = c.alter_collection("default", "notes", Default::default());
        assert!(not_found(rt.block_on(alter).unwrap_err()));
        let again = c.drop_collection("default", "notes");
        assert!(not_found(rt.block_on(again).unwrap_err()));
        assert_eq!(
            c.create("default", decl("notes")),
            Err(ApiError::CollectionDropping("notes".into()))
        );
        // The Tenant's limit is 1, and a dropping Collection does not count.
        assert!(c.create("default", decl("other")).is_ok());

        std::thread::sleep(Duration::from_millis(200));
        let got = rt.block_on(c.get_collection("default", "notes")).unwrap();
        assert_eq!(
            got.state,
            CollectionState::Dropping,
            "the call in flight holds it"
        );
        drop(in_flight);
        let started = Instant::now();
        while rt.block_on(c.get_collection("default", "notes")).is_ok() {
            assert!(started.elapsed() < Duration::from_secs(60), "the drop ends");
            std::thread::sleep(Duration::from_millis(20));
        }
        let files = dir.path().join("collections").join(notes.id.to_string());
        assert!(!files.exists());
        assert_eq!(c.catalog().version, 4);
    }
}

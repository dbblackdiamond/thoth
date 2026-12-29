//! Drop Collection, asynchronous. The call commits the state `dropping`, and from that commit
//! the Collection is not found for every call but get and list. On each Node placed on it, the
//! drop task then closes the Shards there, removes their keyspaces from the Engine's Database,
//! deletes the Collection's files and its field dictionary there, and reports it in a Catalog
//! change ([`Change::Dropped`]); the Collection leaves the Catalog with the last Node's report.
//! The task is driven by the catalog state and every step is idempotent, so a drop cut at any
//! step is finished by the reconcile at the Node's next start.
//!
//! A Node lost for good but still in the cluster never reports. The Leader reports for it once
//! the same check as a reset's tells it is lost ([`Coordinator::report_lost_drops`]), so the
//! drop ends and the Node can be removed. Should that Node return on its data directory, its
//! reconcile removes what it holds of a Collection its Catalog no longer places on it
//! ([`Coordinator::remove_dropped`]).
use super::{lock, ApiError, CollectionInfo, Coordinator};
use crate::catalog::{CatalogError, Change, Collection, CollectionState, ShardRange};
use crate::host::ShardHost;
use std::collections::{BTreeMap, BTreeSet};
use std::ops::Deref;
use std::path::Path;
use std::sync::{Arc, Weak};
use std::time::{Duration, Instant};
use thoth_engine::fs::{Fs, FsError};
use thoth_engine::log::ShardIdentity;
use uuid::Uuid;

/// How long a Shard's close waits for the calls in flight that hold it before it is warned of.
const CLOSE_SLOW: Duration = Duration::from_secs(5);

/// How long after a warning of [`CLOSE_SLOW`] the next comes.
const CLOSE_SLOW_AGAIN: Duration = Duration::from_secs(60);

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
        let until = Instant::now() + self.server.request_deadline * 9 / 10;
        // Syncs the catalog: blocking file work.
        let marked = span.clone();
        let dropping = tokio::task::spawn_blocking(move || {
            let dropping = marked.in_scope(|| this.mark_dropping(&tenant, &name, until))?;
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

    /// Commits the drop of Collection `name`, its waits for `changes` and its commit ending by
    /// `until`.
    fn mark_dropping(
        &self,
        tenant: &str,
        name: &str,
        until: Instant,
    ) -> Result<Collection, ApiError> {
        let tenant_id = self.serving(tenant)?;
        let _change = self.changes_by(until)?;
        let speaks = self.catalog.speaks_blocking();
        let catalog = self.catalog.snapshot();
        let mut dropping = (catalog.collection(tenant_id, name))
            .filter(|c| c.state == CollectionState::Active)
            .ok_or_else(|| super::route::unlisted(name, speaks))?
            .clone();
        // The drop is committed by this write and cannot be cancelled from here on. Refused, the
        // Collection is no longer active in the Leader's Catalog: an earlier drop committed, which
        // this Node has yet to apply, as when a client sends one again after it went unanswered.
        dropping.version = match self.commit_by(Change::Drop(dropping.id), until) {
            Err(CatalogError::Refused(_)) => {
                return Err(ApiError::NotFound(format!("no Collection `{name}`")))
            }
            committed => committed.map_err(super::catalog_error)?,
        };
        dropping.state = CollectionState::Dropping;
        tracing::info!(collection = %dropping.name, collection_id = %dropping.id, version = dropping.version, "Collection dropping");
        Ok(dropping)
    }

    /// Whether its Catalog places Shard `s` on this Node, as a Move's destination too, which a
    /// drop must report as well; this Node alone in its Catalog too ([`holds_primary`]).
    ///
    /// [`holds_primary`]: super::holds_primary
    fn placed_here(&self, s: &ShardRange) -> bool {
        s.placement.contains(&self.node_id())
    }

    /// Claims the drop task of each `dropping` Collection placed on this Node whose task has not
    /// started here since the start, for the caller to run at once ([`Coordinator::finish_drop`]):
    /// a claim never waits on a task that may not run. Run under `changes`, or at start, so no
    /// reconcile reading the Collection active opens its Shards meanwhile.
    pub(super) fn drops(&self) -> Vec<Collection> {
        let catalog = self.catalog.snapshot();
        let mut started = lock(&self.drops);
        let placed = |c: &&Collection| {
            c.state == CollectionState::Dropping && (c.shards.iter()).any(|s| self.placed_here(s))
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
    /// is gone or stopping. Made too once refused as the Collection left the Catalog: the Leader
    /// reported it for this Node while it was lost ([`Coordinator::report_lost_drops`]).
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
                this.commit_held(Change::Dropped { id: c.id, node })
            };
            match reported {
                Err(CatalogError::Unavailable(why)) if this.stopping().is_none() => {
                    tracing::warn!(collection = %c.name, collection_id = %c.id, why, "the drop's report found no Leader: sent again")
                }
                // The snapshot holds the change that refused it.
                Err(CatalogError::Refused(_))
                    if !this.catalog().collections.iter().any(|l| l.id == c.id) =>
                {
                    return Ok(())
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
        let placed = c.shards.iter().filter(|s| self.placed_here(s));
        self.remove_here((c.tenant_id, c.id), placed.map(|s| s.shard_id).collect())
    }

    /// Closes this Node's Shards of Collection `id` of Tenant `tenant_id`, removes the keyspaces
    /// of its Shards `shards` and deletes its files here.
    fn remove_here(
        &self,
        (tenant_id, id): (u64, Uuid),
        shards: BTreeSet<u32>,
    ) -> Result<(), String> {
        // A Move's bootstrap here holds its Shard's keyspaces until its next file, where it
        // finds the Collection dropping.
        while lock(&self.bootstraps).values().any(|r| r.collection == id) {
            if self.stopping().is_some() {
                return Err("the Server stops before a Move's bootstrap here ended".into());
            }
            std::thread::sleep(Duration::from_millis(10));
        }
        let host = lock(&self.hosts).remove(&id);
        for shard in host.map(|h| h.shards.clone()).into_iter().flatten() {
            self.close_shard(shard)?;
        }
        // Each Shard is closed, or was never opened by this process: a Shard of a `dropping`
        // Collection is not opened, so its drop mark is never met here.
        for shard_id in shards {
            let identity = ShardIdentity {
                tenant_id,
                collection_id: id.as_u128(),
                shard_id,
            };
            let removed = self.engine.remove_shard_keyspaces(identity);
            removed.map_err(|e| format!("Shard {shard_id}: removing its keyspaces: {e}"))?;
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
            remove_tree(&*self.fs, &collections.join(id.to_string())).and_then(|()| synced());
        deleted.map_err(|e| format!("deleting its files: {e}"))?;
        // Its Replicas' selection records last, so a drop cut short is still met as one.
        let replicas = self.server.data_dir.join("replicas");
        let deleted = remove_tree(&*self.fs, &replicas.join(id.to_string()));
        let deleted = deleted.and_then(|()| match replicas.exists() {
            true => self.fs.sync_dir(&replicas),
            false => Ok(()),
        });
        deleted.map_err(|e| format!("deleting its Replicas' selection records: {e}"))
    }

    /// One look, on the Leader: reports the drop of each `dropping` Collection for each Node
    /// still in the cluster placed on it that is lost, as a reset tells one
    /// ([`Coordinator::runs`]): counted down, and no connection reaches it or another Node
    /// answers at its address. Such a Node never reports, and would hold the Collection
    /// `dropping`, and itself in the cluster, for good. A Node that answers as itself, any
    /// status, or takes the connection runs, and its drop is waited for.
    pub(super) fn report_lost_drops(&self, rt: &tokio::runtime::Runtime) {
        let Some(down) = self.catalog.down_here() else {
            return;
        };
        let catalog = self.catalog.snapshot();
        let dropping: Vec<&Collection> = (catalog.collections.iter())
            .filter(|c| c.state == CollectionState::Dropping)
            .collect();
        // Each Node counted down, and one Shard it holds, for the ask.
        let mut placed = BTreeMap::new();
        for c in &dropping {
            for (at, s) in c.shards.iter().enumerate() {
                for node in s.placement.iter().filter(|n| down.contains(n)) {
                    placed.entry(*node).or_insert_with(|| c.identity(at));
                }
            }
        }
        for (node, identity) in placed {
            if rt
                .block_on(self.runs(&catalog, &down, node, identity))
                .is_some()
            {
                continue;
            }
            let held = |c: &&&Collection| c.shards.iter().any(|s| s.placement.contains(&node));
            for c in dropping.iter().filter(held) {
                let _change = lock(&self.changes);
                match self.commit_held(Change::Dropped { id: c.id, node }) {
                    Ok(_) => {
                        tracing::warn!(collection = %c.name, collection_id = %c.id, %node, "a lost Node's drop is reported for it: it removes its Replicas if it returns")
                    }
                    Err(e) => {
                        tracing::warn!(collection = %c.name, collection_id = %c.id, %node, error = ?e, "a lost Node's drop is not reported yet")
                    }
                }
            }
        }
    }

    /// What this Node holds, files or hosts, of each Collection its Catalog lists no more, or
    /// lists `dropping` placing none of its Shards here, but one whose drop or Move's bootstrap
    /// runs here: what a drop the Leader reported for this Node while it was lost left
    /// ([`Coordinator::report_lost_drops`]). Each by its Tenant's id and id, its Shards here,
    /// and whether one runs a Replication group. Only once it has caught up with the Catalog
    /// since its start ([`CatalogStore::caught_up`]): a Node started with no Leader may hold an
    /// older Catalog, which lacks a Collection it holds.
    ///
    /// [`CatalogStore::caught_up`]: crate::catalog::CatalogStore::caught_up
    fn dropped_here(&self) -> Vec<((u64, Uuid), BTreeSet<u32>, bool)> {
        let collections = self.server.data_dir.join("collections");
        let listed = self.fs.list(&collections).unwrap_or_default();
        let mut held: BTreeSet<Uuid> = listed.iter().filter_map(|n| n.parse().ok()).collect();
        held.extend(lock(&self.hosts).keys());
        if held.is_empty() || !self.catalog.caught_up() {
            return Vec::new();
        }
        // Read after what it holds: each was listed in this Catalog's past.
        let catalog = self.catalog.snapshot();
        let claimed = lock(&self.drops).clone();
        let running = |id: &Uuid| lock(&self.bootstraps).values().any(|r| r.collection == *id);
        let placed = |c: &Collection| {
            c.state == CollectionState::Active || c.shards.iter().any(|s| self.placed_here(s))
        };
        let mut dropped = Vec::new();
        for id in held {
            let c = catalog.collections.iter().find(|c| c.id == id);
            if c.is_some_and(placed) || claimed.contains(&id) || running(&id) {
                continue;
            }
            let hosted = lock(&self.hosts).get(&id).cloned();
            let hosted = hosted.iter().flat_map(|h| &h.shards);
            let replicated = hosted.clone().any(|s| s.replicated);
            let mut shards: BTreeSet<u32> = hosted.map(|s| s.identity.shard_id).collect();
            let files = (self.fs.list(&collections.join(id.to_string()))).unwrap_or_default();
            let on_disk = files
                .iter()
                .filter_map(|n| n.strip_prefix("shard-")?.parse().ok());
            shards.extend(on_disk.collect::<Vec<u32>>());
            // A Collection no longer listed is of the one Tenant a Node serves.
            let tenant_id = c.map_or(self.server.tenant.id, |c| c.tenant_id);
            dropped.push(((tenant_id, id), shards, replicated));
        }
        dropped
    }

    /// Removes, as a drop does, what this Node holds of each Collection dropped while it was
    /// lost ([`Self::dropped_here`]) on which no Replication group runs here: one that does is
    /// left to [`Self::remove_dropped_replicated`]. Under `changes`; a step that fails is taken
    /// up at the next reconcile.
    pub(super) fn remove_dropped(&self) {
        for (collection, shards, _) in self.dropped_here().into_iter().filter(|d| !d.2) {
            self.remove_lost(collection, shards);
        }
    }

    /// Starts, each on a thread of its own, the removal of what this Node holds of each
    /// Collection dropped while it was lost on which a Replication group runs here
    /// ([`Self::dropped_here`]): stopping a Replica waits on its disk, which neither `changes`,
    /// held by the caller, nor the reconcile may. Claimed in `drops` while it runs; a step that
    /// fails is taken up at the next reconcile.
    pub(super) fn remove_dropped_replicated(self: &Arc<Self>) {
        // Run even while a Shard here is not open, where the reconcile stops short: a Shard of
        // a Collection dropped is no reason to keep what the drop left.
        let dropped = self.dropped_here().into_iter().filter(|d| d.2);
        for (collection, shards, _) in dropped {
            if !lock(&self.drops).insert(collection.1) {
                continue;
            }
            /// Lets go of the claim in `drops`, the removal ended or not (a panic included).
            struct Claim(Weak<Coordinator>, Uuid);
            impl Drop for Claim {
                fn drop(&mut self) {
                    if let Some(this) = self.0.upgrade() {
                        lock(&this.drops).remove(&self.1);
                    }
                }
            }
            let claim = Claim(Arc::downgrade(self), collection.1);
            let remove = move || {
                if let Some(this) = claim.0.upgrade() {
                    this.remove_lost(collection, shards);
                }
                drop(claim);
            };
            let task = std::thread::Builder::new().name("thoth-drop".into());
            task.spawn(remove).expect("a thread for the drop task");
        }
    }

    /// Removes what this Node holds of Collection `id` of Tenant `tenant_id`, dropped while it
    /// was lost, its Shards `shards` ([`Self::remove_here`]).
    fn remove_lost(&self, (tenant_id, id): (u64, Uuid), shards: BTreeSet<u32>) {
        match self.remove_here((tenant_id, id), shards) {
            Ok(()) => {
                tracing::info!(collection_id = %id, "the Replicas here of a Collection dropped while this Node was lost are removed")
            }
            Err(cause) => {
                tracing::error!(collection_id = %id, cause, "the Replicas here of a Collection dropped while this Node was lost are not removed yet: the next reconcile resumes it")
            }
        }
    }

    /// Drops `shard`, which closes it, once no call in flight holds it: warned of once it waited
    /// [`CLOSE_SLOW`], then every [`CLOSE_SLOW_AGAIN`].
    pub(super) fn close_shard(&self, mut shard: Arc<ShardHost>) -> Result<(), String> {
        // Its Replica, for a replicated Shard, holds the Shard too: stopping it waits on its
        // disk, never under `changes` ([`Self::remove_dropped_replicated`]).
        self.groups.stop(shard.identity);
        let (began, mut warn_after) = (Instant::now(), CLOSE_SLOW);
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
            let waited = began.elapsed();
            if waited >= warn_after {
                warn_after = waited + CLOSE_SLOW_AGAIN;
                let (label, holders) = (shard.identity.label(), Arc::strong_count(&shard) - 1);
                let hosted = (lock(&self.hosts).values())
                    .any(|h| h.shards.iter().any(|s| Arc::ptr_eq(s, &shard)));
                tracing::warn!(shard = %label, holders, hosted, ?waited, "a Shard taken out here does not close yet: it waits for the calls in flight that hold it, or, `hosted`, for its Node's hosts, which should not hold it any more");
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
    use crate::coordinator::far;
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
        let notes = c.create("default", decl("notes"), far()).unwrap();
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
            c.create("default", decl("notes"), far()),
            Err(ApiError::CollectionDropping("notes".into()))
        );
        // The Tenant's limit is 1, and a dropping Collection does not count.
        assert!(c.create("default", decl("other"), far()).is_ok());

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

    /// thoth-ng-yyyx.91: a Node's drop task, run after the last report removed the Collection,
    /// as a Node that returns to a cluster whose Leader reported for it, reports it done and
    /// logs no error.
    #[test]
    fn a_drop_report_refused_as_the_collection_left_the_catalog_is_done() {
        let dir = tempfile::tempdir().unwrap();
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        let c = open(dir.path());
        c.create("default", decl("notes"), far()).unwrap();
        let notes = c.catalog().collection(1, "notes").unwrap().clone();
        rt.block_on(c.drop_collection("default", "notes")).unwrap();
        let started = Instant::now();
        while !c.catalog().collections.is_empty() {
            assert!(started.elapsed() < Duration::from_secs(60), "the drop ends");
            std::thread::sleep(Duration::from_millis(20));
        }

        let log = dir.path().join("log");
        let file = Arc::new(std::fs::File::create(&log).unwrap());
        let logs = crate::json_logs(file, crate::log_filter(None).unwrap());
        tracing::subscriber::with_default(logs, || {
            Coordinator::finish_drop(|| Some(Arc::clone(&c)), &notes)
        });
        let logged = std::fs::read_to_string(&log).unwrap();
        assert!(
            logged.contains("Collection dropped on this Node"),
            "{logged}"
        );
        assert!(!logged.contains("ERROR"), "{logged}");
    }

    /// thoth-ng-5eyq.98: a Shard's close that a call in flight holds up is warned of once it
    /// waited [`CLOSE_SLOW`], by its Shard and what holds it, and not again at each look.
    #[test]
    fn a_shard_whose_close_waits_is_warned_of_once() {
        let dir = tempfile::tempdir().unwrap();
        let c = open(dir.path());
        let notes = c.create("default", decl("notes"), far()).unwrap();
        let in_flight = lock(&c.hosts).remove(&notes.id).unwrap();
        let shard = Arc::clone(&in_flight.shards[0]);
        let log = dir.path().join("log");
        let file = Arc::new(std::fs::File::create(&log).unwrap());
        let logs = crate::json_logs(file, crate::log_filter(None).unwrap());
        let closing = std::thread::spawn(move || {
            tracing::subscriber::with_default(logs, || c.close_shard(shard))
        });
        std::thread::sleep(CLOSE_SLOW + Duration::from_secs(1));
        assert!(!closing.is_finished());
        drop(in_flight);
        closing.join().unwrap().unwrap();
        let logged = std::fs::read_to_string(&log).unwrap();
        let warned: Vec<&str> = (logged.lines()).filter(|l| l.contains("WARN")).collect();
        let label = format!("\"shard\":\"{}\"", notes.identity(0).label());
        assert_eq!(warned.len(), 1, "{logged}");
        assert!(warned[0].contains(&label), "{logged}");
        assert!(
            warned[0].contains("\"holders\":1,\"hosted\":false"),
            "{logged}"
        );
    }
}

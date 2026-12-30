//! A Move's bootstrap (clustering design section 8, step 2): the destination copies the Shard
//! from its source, then the Catalog records the copy and the destination opens its Replica.
//!
//! The destination asks the source for an export ([`ShardRequest::ExportShard`]). The source
//! moves the Move's retention pin onto its committed Manifest `M` and snapshots the `ops`, `pk`
//! and `vis` keyspaces (`Shard::export`), holds that copy for the destination, and offers every
//! file `M` names, each with its length and BLAKE3 hash ([`Offers`]). The destination imports it
//! (`Engine::import_shard`): it marks the Shard's directory, loads the keyspaces streamed through
//! the snapshot ([`ShardRequest::ExportPart`]), each part asked while the one before loads,
//! copies the files there, [`FILES_AT_ONCE`] at a time, each with its hash checked
//! ([`file_copy::fetch`]), a file that does not match copied again, and writes the Canonical
//! log's frames past `M`'s last Pack through its committed Seq `L`, streamed too, as its log.
//! What it reads from the source, the keyspaces' parts, the files' chunks and the frames, goes at
//! the Move's pace ([`Pace`], `server.move_bytes_per_second`), which its catch-up shares, so that
//! the source's searches keep near their usual latency (`thoth-ng-93ez`); the export's hash is
//! not paced.
//! Nothing of the keyspaces or the frames is written on the source, nor anywhere but in place on
//! the destination. Then one Catalog change ([`Change::MoveBootstrapped`]) moves the Move on to
//! its catch-up, and the destination's reconcile opens the Replica, a Secondary Replica no
//! request is routed to. The source keeps answering throughout, writes included, and nothing
//! waits on the destination. While the Move's releases refuse it ([`waits_for_release`]), the
//! source refuses the export and its parts, and the Move waits at its bootstrap, as at its
//! hand-over (`thoth-ng-yyyx.137`). A step that fails is begun again; a cut leaves a marked
//! directory, which the next import clears, or a whole one, which the restart records and opens.
//! A whole one is this Move's only if it names it ([`copy_of`]): the copy of another, aborted
//! while this Node was down, may be of before the Shard was reset, and is removed and the Shard
//! copied anew (thoth-ng-5eyq.108). The same thread then hands the Shard over (`hand_over.rs`).
//!
//! [`ShardRequest::ExportShard`]: crate::shard_service::ShardRequest::ExportShard
//! [`ShardRequest::ExportPart`]: crate::shard_service::ShardRequest::ExportPart
//! [`Offers`]: crate::file_copy::Offers
use super::hand_over::{listed_to, waits_for_release};
use super::route::locate;
use super::{lock, ApiError, Coordinator, MoveClaim};
use crate::catalog::{Catalog, Change, CollectionState, Move, MoveStep};
use crate::file_copy::{self, CopyError, Offered, Pace, ATTEMPTS, CALL_WAIT, RETRY_WAIT};
use crate::host::ShardHost;
use crate::shard_service::{ExportPart, ShardClient, ShardExported};
use futures_util::{stream, StreamExt, TryStreamExt};
use std::collections::{BTreeSet, VecDeque};
use std::path::{Component, Path, PathBuf};
use std::sync::{Arc, Weak};
use std::time::{Duration, Instant};
use thoth_engine::clock::{Clock, SystemClock};
use thoth_engine::fs::{Fs, FsError};
use thoth_engine::log::{importing, Directory, LogError, ShardExport, ShardIdentity};
use thoth_format::{peek_frame, LogRecord, RecordBody};
use tokio::task::JoinHandle;
use uuid::Uuid;

/// How long the destination waits for the source's export, which reads every file of the Shard.
const EXPORT_WAIT: Duration = Duration::from_secs(600);
/// Copies of one file that does not hash as expected before the attempt is begun again.
const COPIES: u32 = 3;
/// The files a Move's copy fetches at once, each with up to `CHUNKS_IN_FLIGHT` chunks asked:
/// about 40 MiB in flight or waiting to be written (`thoth-ng-b3eg`).
pub(super) const FILES_AT_ONCE: usize = 2;
/// The bytes of a part of a copy past which the source sends no more entries or Batches: a
/// file copy's chunk. Small in tests, so that theirs stream in many parts.
const PART_BYTES: usize = if cfg!(test) {
    256
} else {
    file_copy::CHUNK_BYTES
};

/// The name of the empty file that says whose copy a Shard's directory here holds: Move
/// `move_id`'s, listed by a Catalog that follows `recoveries` of the cluster, as the version that
/// names a Move may be given again after one. Durable before the import's marker goes, it stays as
/// long as the Replica.
fn copy_of(recoveries: u64, move_id: u64) -> String {
    format!("move-{recoveries}-{move_id}")
}

/// A Move's copy on its source, by the Move's id ([`Coordinator::export_shard`]): its files
/// offered under `move-{id}/`, and its keyspaces' snapshot until each is streamed to its end.
pub(super) struct Export {
    shard: ShardIdentity,
    manifest_id: u64,
    /// `None` once every keyspace has been streamed to its end: the snapshot keeps every version
    /// it reads, the other Shards' included.
    keyspaces: Option<ShardExport>,
    /// The keyspaces streamed to their end, by [`Directory`] in [`Directory::ALL`]'s order.
    ended: [bool; 3],
}

/// The names in `dir`; none if it does not exist.
fn names(fs: &dyn Fs, dir: &Path) -> Result<Vec<String>, FsError> {
    match fs.list(dir) {
        Err(FsError::Io(e)) if e.kind() == std::io::ErrorKind::NotFound => Ok(Vec::new()),
        listed => listed,
    }
}

impl Coordinator {
    /// Shard `identity` as the source of Move `move_id` holds it, and the holder of the Move's
    /// pin. Refused naming this Node's Catalog version unless it lists the Move from here at its
    /// bootstrap; [`ApiError::MoveRefused`] while the Move's releases refuse it
    /// ([`waits_for_release`]); and 503 until this Node's reconcile holds the Move's pin.
    fn source_of(
        &self,
        identity: ShardIdentity,
        move_id: u64,
    ) -> Result<(Arc<ShardHost>, String), ApiError> {
        let catalog = self.catalog.snapshot();
        let misrouted = || ApiError::Misrouted(catalog.version);
        let (c, at) = locate(&catalog, identity).ok_or_else(misrouted)?;
        let m = (c.shards[at].moving.as_ref()).filter(|m| {
            m.id == move_id && m.source == self.node_id() && m.step == MoveStep::Bootstrap
        });
        let m = m.ok_or_else(misrouted)?;
        if let Some(why) = waits_for_release(&catalog, m, self.release()) {
            return Err(ApiError::MoveRefused(why));
        }
        let holder = m.holder();
        let host = self.service.shard(identity)?;
        let held = (host.shard.retention_pins().iter()).any(|p| p.holder == holder);
        match held {
            true => Ok((host, holder)),
            false => Err(ApiError::ShardUnavailable),
        }
    }

    /// The source's copy of Shard `identity` for the destination of Move `move_id`
    /// ([`ShardExported`]), refused as [`Self::source_of`] refuses. Each export moves the Move's
    /// pin onto the Manifest of then and snapshots the keyspaces, held for the destination to
    /// stream ([`Self::export_part`]) in place of an earlier copy for the Move, and offers every
    /// file of that Manifest under `move-{move_id}/`, each hashed from the file. Blocking.
    pub(super) fn export_shard(
        &self,
        identity: ShardIdentity,
        move_id: u64,
    ) -> Result<ShardExported, ApiError> {
        let (host, holder) = self.source_of(identity, move_id)?;
        let failed = |e: String| {
            let what = format!("Shard {} of {}", identity.shard_id, identity.collection_id);
            ApiError::Internal(format!("exporting {what} for Move {move_id}: {e}"))
        };
        let (manifest, through) = {
            // The pin and the copy held move together: two exports for one Move do not cross.
            let mut exports = lock(&self.exports);
            let export = host
                .shard
                .export(&holder)
                .map_err(|e| failed(e.to_string()))?;
            let (manifest, through) = (export.manifest().clone(), export.through());
            let held = Export {
                shard: identity,
                manifest_id: manifest.manifest_id,
                keyspaces: Some(export),
                ended: [false; 3],
            };
            exports.insert(move_id, held);
            (manifest, through)
        };
        let id = Uuid::from_u128(identity.collection_id);
        let (root, offers) = (self.shard_root(id, identity.shard_id), &self.cluster.offers);
        let prefix = format!("move-{move_id}/");
        offers.withdraw_under(&prefix);
        let mut files = Vec::new();
        for path in manifest.files() {
            let at = root.join(&path);
            let hashed = hash_file(&*self.fs, &at);
            let (len, hash) = hashed.map_err(|e| failed(format!("reading `{path}`: {e}")))?;
            let name = format!("{prefix}{path}");
            offers.offer(&name, &at);
            files.push(Offered {
                name,
                path,
                len,
                hash,
            });
        }
        // A Move abandoned, or its Collection dropped, while the files were hashed may have had
        // its copy let go before they were offered ([`Self::unstage_exports`]): withdrawn here.
        if let Err(gone) = self.source_of(identity, move_id) {
            offers.withdraw_under(&prefix);
            lock(&self.exports).remove(&move_id);
            return Err(gone);
        }
        Ok(ShardExported {
            manifest,
            through,
            files,
        })
    }

    /// `part` of the copy of Move `move_id` at Manifest `manifest_id` ([`ExportPart`]), refused
    /// as [`Self::source_of`] refuses; entries also 503 once this Node holds no such copy. A
    /// keyspace streamed to its end is answered empty from then on, and the snapshot let go
    /// once all three are. Blocking.
    pub(super) fn export_part(
        &self,
        identity: ShardIdentity,
        (move_id, manifest_id): (u64, u64),
        part: ExportPart,
    ) -> Result<Vec<u8>, ApiError> {
        let (host, _) = self.source_of(identity, move_id)?;
        let failed =
            |e: String| ApiError::Internal(format!("a part of Move {move_id}'s copy: {e}"));
        let mut out = Vec::new();
        match part {
            ExportPart::Entries { directory, after } => {
                let mut exports = lock(&self.exports);
                let held = exports.get_mut(&move_id);
                let held = held.filter(|e| e.shard == identity && e.manifest_id == manifest_id);
                let held = held.ok_or(ApiError::ShardUnavailable)?;
                let d = directory as usize;
                if let Some(keyspaces) = held.keyspaces.as_ref().filter(|_| !held.ended[d]) {
                    for entry in keyspaces.scan(directory, after.as_deref()) {
                        let (key, value) = entry.map_err(|e| failed(e.to_string()))?;
                        for bytes in [key.as_ref(), value.as_ref()] {
                            // fjall holds a value under 4 GiB.
                            out.extend_from_slice(&(bytes.len() as u32).to_le_bytes());
                            out.extend_from_slice(bytes);
                        }
                        if out.len() >= PART_BYTES {
                            break;
                        }
                    }
                }
                if out.is_empty() {
                    held.ended[d] = true;
                    if held.ended == [true; 3] {
                        held.keyspaces = None;
                    }
                }
            }
            ExportPart::Frames { from, through } => {
                let shipped = host.shard.ship_frames(from, PART_BYTES as u64);
                out = shipped.map_err(|e| failed(e.to_string()))?;
                // Cut at the first frame past `through`, which ends a Batch.
                let mut at = 0;
                while let Some(f) = peek_frame(&out[at..]).filter(|f| f.seq <= through) {
                    at += f.bytes.len();
                }
                out.truncate(at);
            }
        }
        Ok(out)
    }

    /// Withdraws and lets go of each copy held here but those of the Moves `catalog` lists from
    /// here at their bootstrap: of a Move gone, done or dropped with its Collection.
    pub(super) fn unstage_exports(&self, catalog: &Catalog) {
        let here = self.node_id();
        let active = catalog.collections.iter();
        let active = active.filter(|c| c.state == CollectionState::Active);
        let shards = active.flat_map(|c| &c.shards);
        let listed: BTreeSet<u64> = (shards.filter_map(|s| s.moving.as_ref()))
            .filter(|m| m.source == here && m.step == MoveStep::Bootstrap)
            .map(|m| m.id)
            .collect();
        lock(&self.exports).retain(|move_id, _| {
            let kept = listed.contains(move_id);
            if !kept {
                self.cluster
                    .offers
                    .withdraw_under(&format!("move-{move_id}/"));
            }
            kept
        });
    }

    /// Claims each Move the Catalog lists to this Node that no task here runs, for the caller
    /// to run on a thread of its own ([`move_here`]): one at a time per Shard, so a Move begun
    /// again after an abort waits for the thread of the one before to stop writing there. Run
    /// under `changes`.
    pub(super) fn bootstraps(&self) -> Vec<(Uuid, u32, Move)> {
        let catalog = self.catalog.snapshot();
        let (here, mut running) = (self.node_id(), lock(&self.bootstraps));
        let mut claimed = Vec::new();
        for c in (catalog.collections.iter()).filter(|c| c.state == CollectionState::Active) {
            // A replicated Shard's Move copies nothing here: its group sends the destination a
            // Shard snapshot as to any Replica it adds.
            for s in c.shards.iter().filter(|s| !s.replicated()) {
                let m = s.moving.as_ref();
                let m = m.filter(|m| m.destination == here);
                let busy = |r: &MoveClaim| r.collection == c.id && r.shard == s.shard_id;
                if let Some(m) = m.filter(|_| !running.values().any(busy)) {
                    let claim = MoveClaim {
                        collection: c.id,
                        shard: s.shard_id,
                        progress: 0,
                        appended_at_ms: None,
                        waiting: None,
                        pace: Arc::new(Pace::new(self.server.move_bytes_per_second)),
                    };
                    running.insert(m.id, claim);
                    claimed.push((c.id, s.shard_id, m.clone()));
                }
            }
        }
        claimed
    }

    /// Runs each Move [`Self::bootstraps`] claims on a thread of its own. Run under `changes`.
    pub(super) fn run_moves(self: &Arc<Self>) {
        for (c, at, m) in self.bootstraps() {
            let this = Arc::downgrade(self);
            let task = std::thread::Builder::new().name("thoth-move".into());
            let task = task.spawn(move || move_here(this, c, at, m));
            task.expect("a thread for a Move");
        }
    }

    /// Records that Move `move_id` went on here: its export answered, a keyspace loaded, a file
    /// copied, a step taken, a look while its Replica, caught up, waits to lead. It waits for
    /// its Nodes' releases no more ([`Self::waits`]).
    pub(super) fn progressed(&self, move_id: u64) {
        if let Some(claim) = lock(&self.bootstraps).get_mut(&move_id) {
            claim.progress += 1;
            claim.waiting = None;
        }
    }

    /// Records that Move `move_id` waits here for its Nodes' releases, `why`, which the
    /// Placement listing gives as its `waiting` until it goes on: a look, raising its progress
    /// as each look of its hand-over does, so the Leader does not abandon it (`thoth-ng-yyyx.137`).
    pub(super) fn waits(&self, move_id: u64, why: &str) {
        if let Some(claim) = lock(&self.bootstraps).get_mut(&move_id) {
            claim.progress += 1;
            claim.waiting = Some(why.to_owned());
        }
    }

    /// Records that this Node appended a part of Move `move_id`'s log, or ended its copy, now
    /// ([`MoveClaim`]'s `appended_at_ms`).
    pub(super) fn appended(&self, move_id: u64) {
        if let Some(claim) = lock(&self.bootstraps).get_mut(&move_id) {
            claim.appended_at_ms = Some(SystemClock.now_ms());
        }
    }

    /// When this Node last appended a part of Move `move_id`'s log, or ended its copy, in ms
    /// since the Unix epoch, on its clock; since its start, until it does, the commit time the
    /// last Batch its Replica of `identity` holds carries, on the source's clock, which committed
    /// it before this Node appended it: the log keeps it across a restart, and a part appended
    /// writes nothing more for it. None while that Replica is not open, or holds no Batch.
    pub(super) async fn appended_at(
        self: &Arc<Self>,
        move_id: u64,
        identity: ShardIdentity,
    ) -> Option<u64> {
        let appended = (lock(&self.bootstraps).get(&move_id)).and_then(|c| c.appended_at_ms);
        if appended.is_some() {
            return appended;
        }
        let this = Arc::clone(self);
        let committed_at = tokio::task::spawn_blocking(move || {
            let replica = this.service.shard(identity).ok()?;
            let mut at = None;
            let last = |r: &LogRecord| {
                if let RecordBody::BatchCommit(c) = &r.body {
                    at = Some(c.committed_at_ms);
                }
            };
            let seq = replica.shard.committed_seq();
            replica.shard.replay(seq, last).ok()?;
            at
        });
        committed_at.await.ok().flatten()
    }

    /// The pace of what Move `move_id`, whose thread runs here, reads from its source.
    pub(super) fn pace(&self, move_id: u64) -> Arc<Pace> {
        let claims = lock(&self.bootstraps);
        claims
            .get(&move_id)
            .map_or_else(Arc::default, |c| Arc::clone(&c.pace))
    }

    /// Whether the Catalog lists Move `m` of Shard `shard` of the active Collection `id` at its
    /// bootstrap, to this Node.
    fn bootstrapping(&self, id: Uuid, shard: u32, m: &Move) -> bool {
        let catalog = self.catalog.snapshot();
        let listed = listed_to(&catalog, (id, shard, m.id), self.node_id());
        listed.is_some_and(|(_, _, step)| step == MoveStep::Bootstrap)
    }

    /// One attempt at Move `m`'s bootstrap of Shard `shard` of Collection `id` here: copies the
    /// Shard unless its directory holds a finished import of `m`'s ([`copy_of`]), then records it,
    /// unless the Move is no longer listed at its bootstrap. Why it waits, if the source refuses
    /// its export for the Move's releases.
    pub(super) fn bootstrap_once(
        &self,
        id: Uuid,
        shard: u32,
        m: &Move,
    ) -> Result<Option<String>, String> {
        // Before the Catalog is read: a recovery in between has the Shard copied again.
        let recoveries = self.catalog.recoveries();
        let copy = copy_of(recoveries, m.id);
        let catalog = self.catalog.snapshot();
        let listed = listed_to(&catalog, (id, shard, m.id), self.node_id());
        let Some((c, at, MoveStep::Bootstrap)) = listed else {
            return Ok(None);
        };
        let (fs, root, identity) = (&*self.fs, self.shard_root(id, shard), c.identity(at));
        // Only an import writes there while the Move is at its bootstrap, its marker first; a
        // Replica retired here before, whose removal was cut, left files and no marker.
        let held = names(fs, &root).map_err(|e| e.to_string())?;
        let retired = self.engine.retired(identity).map_err(|e| e.to_string())?;
        let unfinished = retired || importing(fs, &root).map_err(|e| e.to_string())?;
        if unfinished || !held.contains(&copy) {
            let others = !unfinished && !held.is_empty();
            if let Some(why) = self.copy_shard(&catalog, identity, &root, m, (&copy, others))? {
                return Ok(Some(why));
            }
            self.appended(m.id);
        }
        let _change = lock(&self.changes);
        // The copy may have taken long: the Move aborted meanwhile, or the Catalog recovered, and
        // the Move's id given to another. The caller looks again.
        //
        // shortcut: a recovery made between this look and the change's commit, 10 s at most, that
        // gives the id again to a Move of the Shard to this Node takes the change for that Move,
        // as nothing in it names the recovery it was proposed under; lift it with a change that
        // does, if recoveries come to be made by themselves (thoth-ng-5eyq.110)
        let catalog = self.catalog.snapshot();
        let listed = listed_to(&catalog, (id, shard, m.id), self.node_id());
        let listed = matches!(listed, Some((_, _, MoveStep::Bootstrap)));
        if !listed || self.catalog.recoveries() != recoveries {
            return Ok(None);
        }
        let change = Change::MoveBootstrapped {
            id,
            shard,
            move_id: m.id,
        };
        // Its reconcile opens the Replica, once the Catalog places it here.
        let recorded = self.move_on(change).map(|()| None);
        recorded.map_err(|e| format!("recording the copy: {e}"))
    }

    /// Removes what this Node holds of Shard `identity`, the copy of another Move than `m`, open
    /// still if that one was aborted and `m` begun between two reconciles. Whether it did: not
    /// once `m` is no longer listed here at its bootstrap.
    fn remove_others_copy(&self, identity: ShardIdentity, m: &Move) -> Result<bool, String> {
        let _change = lock(&self.changes);
        let (id, shard) = (Uuid::from_u128(identity.collection_id), identity.shard_id);
        let catalog = self.catalog.snapshot();
        let listed = listed_to(&catalog, (id, shard, m.id), self.node_id());
        let Some((c, _, MoveStep::Bootstrap)) = listed else {
            return Ok(false);
        };
        tracing::info!(collection = %c.name, collection_id = %id, shard, move_id = m.id, "the Shard's files here are not this Move's copy: removed, and the Shard copied anew");
        self.remove_replicas(c, &[shard]).map(|()| true)
    }

    /// Imports Shard `identity` at `root` from the export of Move `m`'s source, naming it `copy`;
    /// why it waits, copying nothing, if the source refuses the export for the Move's releases
    /// ([`waits_for_release`]). Where `root` holds the copy of `others`, whole, it is removed
    /// first, but only once the source answered, so holds the Shard; copying nothing either if the
    /// Move is no longer listed at its bootstrap by then, which the caller finds.
    fn copy_shard(
        &self,
        catalog: &Catalog,
        identity: ShardIdentity,
        root: &Path,
        m: &Move,
        (copy, others): (&str, bool),
    ) -> Result<Option<String>, String> {
        let source = source_address(catalog, m)?;
        let transport = Arc::clone(&self.transport);
        // A worker of its own, so that the next part of a keyspace is fetched while one loads.
        let rt = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(1)
            .enable_all()
            .build()
            .map_err(|e| e.to_string())?;
        let client = ShardClient::new(Arc::clone(&transport), &source);
        let started = Instant::now();
        let exported = rt.block_on(async {
            tokio::time::timeout(EXPORT_WAIT, client.export(identity, m.id)).await
        });
        let exported = exported.map_err(|_| format!("no export within {EXPORT_WAIT:?}"))?;
        if let Err(ApiError::MoveRefused(why)) = exported {
            return Ok(Some(why));
        }
        self.progressed(m.id);
        let ShardExported {
            manifest,
            through,
            files,
        } = exported.map_err(|e| format!("the source's export: {e}"))?;
        let exported = ShardIdentity {
            tenant_id: manifest.tenant_id,
            collection_id: manifest.collection_id,
            shard_id: manifest.shard_id,
        };
        if exported != identity {
            return Err("the source exported another Shard".into());
        }
        // Paths from another Node: each stays under the Shard's directory.
        let under = |p: &str| {
            let mut parts = Path::new(p).components();
            parts.all(|c| matches!(c, Component::Normal(_))) && !p.is_empty()
        };
        if let Some(f) = files.iter().find(|f| !under(&f.path)) {
            return Err(format!("the export names `{}`", f.path));
        }
        let pace = self.pace(m.id);
        let parts = Parts {
            rt: &rt,
            client,
            shard: identity,
            copy: (m.id, manifest.manifest_id),
            source: PathBuf::from(&source),
            pace: Arc::clone(&pace),
        };
        if others && !self.remove_others_copy(identity, m)? {
            return Ok(None);
        }
        let frames = (manifest.canonical_checkpoint() + 1, through);
        let fs = Arc::clone(&self.fs);
        let import = self
            .engine
            .import_shard(Arc::clone(&fs), root, manifest, through);
        let mut import = import.map_err(|e| e.to_string())?;
        // Before the marker goes.
        let named = fs.create(&root.join(copy)).map(drop);
        let named = named.and_then(|()| fs.sync_dir(root));
        named.map_err(|e| format!("naming the copy: {e}"))?;
        let exported = started.elapsed();
        for d in Directory::ALL {
            let loaded = import.load_directory(d, parts.entries(d));
            loaded.map_err(|e| e.to_string())?;
            self.progressed(m.id);
        }
        let loaded = started.elapsed();
        let id = Uuid::from_u128(identity.collection_id);
        let (fs, transport, source, pace) = (&fs, &*transport, &source, &*pace);
        let copies = stream::iter(&files).map(|f| async move {
            if !self.bootstrapping(id, identity.shard_id, m) || self.stopping().is_some() {
                return Err("the Move is no longer at its bootstrap here".to_string());
            }
            let to = root.join(&f.path);
            if let Some(dir) = to.parent() {
                fs.create_dir_all(dir).map_err(|e| e.to_string())?;
            }
            for copy in 1.. {
                let (file, to) = ((&f.hash, f.len), (&*to, CALL_WAIT, pace));
                match file_copy::fetch_within(fs, transport, source, &f.name, file, to).await {
                    Ok(()) => {
                        self.progressed(m.id);
                        break;
                    }
                    Err(CopyError::HashMismatch) if copy < COPIES => {
                        tracing::warn!(
                            file = f.path,
                            copy,
                            "a file of a Move does not hash as its source does: copied again"
                        );
                    }
                    Err(e) => return Err(format!("copying `{}`: {e}", f.path)),
                }
            }
            Ok(())
        });
        rt.block_on(copies.buffer_unordered(FILES_AT_ONCE).try_collect::<()>())?;
        let copied = started.elapsed();
        let finished = import.finish(parts.frames(frames.0, frames.1));
        finished.map_err(|e| e.to_string())?;
        tracing::info!(
            collection_id = %id,
            shard = identity.shard_id,
            move_id = m.id,
            files = files.len(),
            file_bytes = files.iter().map(|f| f.len).sum::<u64>(),
            exported_s = exported.as_secs_f64(),
            keyspaces_s = (loaded - exported).as_secs_f64(),
            files_s = (copied - loaded).as_secs_f64(),
            log_s = (started.elapsed() - copied).as_secs_f64(),
            "a Move's copy of a Shard is made here"
        );
        Ok(None)
    }
}

/// The parts of a Move's copy, the Move's id and its Manifest's, as the destination streams them
/// from the source ([`ExportPart`]).
struct Parts<'a> {
    rt: &'a tokio::runtime::Runtime,
    client: ShardClient,
    shard: ShardIdentity,
    copy: (u64, u64),
    /// The source's cluster address, which a failure names.
    source: PathBuf,
    /// The Move's pace, which each part takes once it is here.
    pace: Arc<Pace>,
}

impl Parts<'_> {
    fn failed(&self, reason: String) -> LogError {
        let path = self.source.clone();
        LogError::Inconsistent { path, reason }
    }

    /// `part`, asked on the runtime's worker, which goes on while the caller loads what it has;
    /// asked again while unanswered, refused, or not hashing as sent, as a file's chunk is
    /// ([`file_copy::fetch`]); its bytes taken from the pace once here, as their size is known
    /// only then. [`Self::get`] waits for it.
    fn ask(&self, part: ExportPart) -> JoinHandle<Result<Vec<u8>, String>> {
        let (client, shard, copy) = (self.client.clone(), self.shard, self.copy);
        let pace = Arc::clone(&self.pace);
        self.rt.spawn(async move {
            let (mut attempt, mut wait) = (1, RETRY_WAIT);
            loop {
                let call = client.export_part(shard, copy, part.clone());
                let failed = match tokio::time::timeout(CALL_WAIT, call).await {
                    Ok(Ok(bytes)) => {
                        pace.take(bytes.len() as u64).await;
                        return Ok(bytes);
                    }
                    Ok(Err(e)) => e.to_string(),
                    Err(_) => format!("no answer within {CALL_WAIT:?}"),
                };
                if attempt == ATTEMPTS {
                    return Err(format!("{part:?} of the copy: {failed}"));
                }
                client.while_gone().await;
                tokio::time::sleep(wait).await;
                (attempt, wait) = (attempt + 1, (wait * 2).min(Duration::from_secs(1)));
            }
        })
    }

    /// The part `asked` ([`Self::ask`]), once it is here.
    fn get(&self, asked: JoinHandle<Result<Vec<u8>, String>>) -> Result<Vec<u8>, LogError> {
        let got = self.rt.block_on(asked).map_err(|e| e.to_string());
        got.and_then(|part| part).map_err(|e| self.failed(e))
    }

    /// `directory`'s entries through the source's snapshot, in key order, each part asked
    /// while the one before is loaded.
    fn entries(
        &self,
        directory: Directory,
    ) -> impl Iterator<Item = Result<(Vec<u8>, Vec<u8>), LogError>> + '_ {
        let ask = move |after| self.ask(ExportPart::Entries { directory, after });
        let (mut next, mut ready) = (Some(ask(None)), VecDeque::new());
        std::iter::from_fn(move || {
            if ready.is_empty() {
                let got = self.get(next.take()?).and_then(|bytes| {
                    entries_of(&bytes).ok_or_else(|| self.failed("an entry cut short".into()))
                });
                ready = match got {
                    Ok(entries) => entries,
                    Err(e) => return Some(Err(e)),
                };
                // An empty part is the end: nothing past it is asked.
                next = (ready.back()).map(|(key, _): &(Vec<u8>, _)| ask(Some(key.clone())));
            }
            ready.pop_front().map(Ok)
        })
    }

    /// The Canonical log's frames from Seq `from` through `through`.
    fn frames(
        &self,
        from: u64,
        through: u64,
    ) -> impl Iterator<Item = Result<LogRecord, LogError>> + '_ {
        let (mut next, mut ready) = (from, VecDeque::new());
        std::iter::from_fn(move || {
            if ready.is_empty() && next <= through {
                let got = self.get(self.ask(ExportPart::Frames {
                    from: next,
                    through,
                }));
                ready = match got.and_then(|bytes| self.records(&bytes)) {
                    Ok(records) if !records.is_empty() => records,
                    Ok(_) => return Some(Err(self.failed(format!("no frame at Seq {next}")))),
                    Err(e) => return Some(Err(e)),
                };
                next = ready.back().map_or(next, |r: &LogRecord| r.seq + 1);
            }
            ready.pop_front().map(Ok)
        })
    }

    /// The frames one after the other in `bytes`.
    fn records(&self, mut bytes: &[u8]) -> Result<VecDeque<LogRecord>, LogError> {
        let mut records = VecDeque::new();
        while !bytes.is_empty() {
            let decoded = LogRecord::decode(bytes);
            let (r, len) = decoded.map_err(|e| self.failed(format!("a frame: {e}")))?;
            records.push_back(r);
            bytes = &bytes[len..];
        }
        Ok(records)
    }
}

/// The entries in `bytes`, each its key then its value, each after its length as 4 bytes
/// little-endian; `None` if one is cut short.
fn entries_of(mut bytes: &[u8]) -> Option<VecDeque<(Vec<u8>, Vec<u8>)>> {
    let next = |bytes: &mut &[u8]| {
        let (len, rest) = bytes.split_first_chunk::<4>()?;
        let (string, rest) = rest.split_at_checked(u32::from_le_bytes(*len) as usize)?;
        *bytes = rest;
        Some(string.to_vec())
    };
    let mut entries = VecDeque::new();
    while !bytes.is_empty() {
        entries.push_back((next(&mut bytes)?, next(&mut bytes)?));
    }
    Some(entries)
}

/// The cluster address of Move `m`'s source in `catalog`.
pub(super) fn source_address(catalog: &Catalog, m: &Move) -> Result<String, String> {
    let source = (catalog.nodes.get(&m.source)).and_then(|n| n.addr.cluster.clone());
    source.ok_or_else(|| format!("no address for the source, Node {}", m.source))
}

/// The destination's part of Move `m` of Shard `shard` of Collection `id`, on a thread of its
/// own, until nothing is left to do or the Node stops ([`Coordinator::move_once`]): the copy, the
/// hand-over and the retire; then its claim goes. An attempt that fails is made again after
/// 100 ms, doubled up to 5 s, as the source may not hold the Move yet or be out of reach; one
/// that finds the Replica here not open or unable to lead yet, after 100 ms, catching up at each,
/// and the reason it waits is logged once. Between attempts the thread does not hold the
/// Coordinator, so a Coordinator dropped meanwhile ends it. A Move the Catalog no longer lists
/// here, as one aborted, leaves what it wrote to the reconcile ([`Coordinator::retire`]), which
/// waits for the thread to stop; so the thread runs it once it stops, then the threads of the
/// Moves listed to this Node meanwhile.
pub(super) fn move_here(this: Weak<Coordinator>, id: Uuid, shard: u32, m: Move) {
    const FIRST_WAIT: Duration = Duration::from_millis(100);
    let (mut wait, mut waits) = (FIRST_WAIT, None);
    loop {
        let Some(this) = this.upgrade() else {
            return;
        };
        if this.stopping().is_some() {
            lock(&this.bootstraps).remove(&m.id);
            return;
        }
        let (slept, why) = match this.move_once(id, shard, &m) {
            Ok(None) => {
                let _change = lock(&this.changes);
                lock(&this.bootstraps).remove(&m.id);
                let catalog = this.catalog.snapshot();
                let c = (catalog.collections.iter()).find(|c| c.id == id);
                if let Some(c) = c.filter(|c| c.state == CollectionState::Active) {
                    this.retire(c);
                }
                this.run_moves();
                return;
            }
            Ok(Some(why)) => {
                if waits.as_ref() != Some(&why) {
                    tracing::info!(collection_id = %id, shard, move_id = m.id, why, "a Move waits");
                }
                (FIRST_WAIT, Some(why))
            }
            Err(cause) => {
                tracing::warn!(collection_id = %id, shard, move_id = m.id, cause, "a Move's step here failed: begun again");
                (wait, None)
            }
        };
        (wait, waits) = ((slept * 2).min(Duration::from_secs(5)), why);
        drop(this);
        std::thread::sleep(slept);
    }
}

/// The BLAKE3 hash of the file at `path`, and its length.
fn hash_file(fs: &dyn Fs, path: &Path) -> Result<(u64, [u8; 32]), FsError> {
    let file = fs.open(path)?;
    let (len, mut hasher, mut buf) = (file.len(), blake3::Hasher::new(), vec![0; 4 << 20]);
    let mut at = 0;
    while at < len {
        let n = (len - at).min(buf.len() as u64) as usize;
        file.read_at(at, &mut buf[..n])?;
        hasher.update(&buf[..n]);
        at += n as u64;
    }
    Ok((len, *hasher.finalize().as_bytes()))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::transport::{Answer, CallError, Transport};
    use std::future::Future;
    use std::pin::Pin;

    /// A source gone: a call to it fails at once, and it does not come back.
    struct Gone;

    impl Transport for Gone {
        fn call(&self, to: &str, _: Vec<u8>) -> Answer {
            Box::pin(std::future::ready(Err(CallError::Unreachable(to.into()))))
        }

        fn call_fresh(&self, to: &str, request: Vec<u8>, _: Duration) -> Answer {
            self.call(to, request)
        }

        fn while_gone(&self, _: &str) -> Pin<Box<dyn Future<Output = ()> + Send>> {
            Box::pin(tokio::time::sleep(Duration::from_secs(2)))
        }
    }

    /// thoth-ng-5eyq.107: a part of a Move's copy is asked of a source gone for as long as when each
    /// call to it waited for a connection, as the copy begun again loses all it had. It fails with
    /// the calls that fail at once not waited out, given up in 3 s.
    #[test]
    fn a_part_of_a_copy_waits_out_a_source_gone_between_its_tries() {
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_time()
            .start_paused(true)
            .build()
            .unwrap();
        let shard = ShardIdentity {
            tenant_id: 1,
            collection_id: 1,
            shard_id: 1,
        };
        let parts = Parts {
            rt: &rt,
            client: ShardClient::new(Arc::new(Gone), "source"),
            shard,
            copy: (1, 1),
            source: PathBuf::from("source"),
            pace: Arc::default(),
        };
        let now = || rt.block_on(async { tokio::time::Instant::now() });
        let asked = now();
        let part = ExportPart::Frames {
            from: 1,
            through: 1,
        };
        assert!(parts.get(parts.ask(part)).is_err());
        let took = (now() - asked).as_secs();
        assert!((16..19).contains(&took), "{took} s");
    }
}

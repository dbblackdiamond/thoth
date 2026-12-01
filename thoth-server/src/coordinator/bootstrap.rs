//! A Move's bootstrap (clustering design section 8, step 2): the destination copies the Shard
//! from its source, then the Catalog records the copy and the destination opens its Replica.
//!
//! The destination asks the source for an export ([`ShardRequest::ExportShard`]). The source
//! moves the Move's retention pin onto its committed Manifest `M` (`Shard::export`), writes the
//! `ops`, `pk` and `vis` keyspaces through one snapshot and the Canonical log's frames past `M`'s
//! last Pack through its committed Seq `L` as files of its own, and offers them with every file
//! `M` names, each with its length and BLAKE3 hash ([`Offers`]). The destination imports them
//! (`Engine::import_shard`): it marks the Shard's directory, copies each file there with its hash
//! checked ([`file_copy::fetch`]), a file that does not match copied again, loads the keyspaces
//! and writes the frames as its log. Then one Catalog change ([`Change::MoveBootstrapped`]) moves
//! the Move on to its catch-up, and the destination's reconcile opens the Replica, a Secondary
//! Replica no request is routed to. The source keeps answering throughout, and nothing waits on
//! the destination. A step that fails is begun again; a cut leaves a marked directory, which the
//! next import clears, or a whole one, which the restart records and opens.
//!
//! [`ShardRequest::ExportShard`]: crate::shard_service::ShardRequest::ExportShard
//! [`Offers`]: crate::file_copy::Offers
use super::dropping::remove_tree;
use super::route::locate;
use super::{lock, ApiError, Coordinator};
use crate::catalog::{Catalog, CatalogError, Change, CollectionState, Move, MoveStep, ShardRange};
use crate::file_copy::{self, CopyError, Offered};
use crate::shard_service::{ShardClient, ShardExported};
use std::path::{Component, Path};
use std::sync::{Arc, Weak};
use std::time::Duration;
use thoth_engine::fs::{Fs, FsError, FsFile};
use thoth_engine::log::{importing, Directory, LogError, Shard, ShardIdentity};
use thoth_engine::manifest::ReplicaRole;
use thoth_format::LogRecord;
use uuid::Uuid;

/// Under the Shard's directory on the destination, the keyspaces and frames an export copies.
const IMPORT: &str = "import";
/// How long the destination waits for the source's export, which reads every file of the Shard.
const EXPORT_WAIT: Duration = Duration::from_secs(600);
/// Copies of one file that does not hash as expected before the attempt is begun again.
const COPIES: u32 = 3;
/// What a dump is written and read by.
const BUFFER: usize = 1 << 20;

/// The name of `directory`'s dump.
fn dump_name(directory: Directory) -> &'static str {
    match directory {
        Directory::Operation => "ops",
        Directory::Pk => "pk",
        Directory::Visibility => "vis",
    }
}

/// The names in `dir`; none if it does not exist.
fn names(fs: &dyn Fs, dir: &Path) -> Result<Vec<String>, FsError> {
    match fs.list(dir) {
        Err(FsError::Io(e)) if e.kind() == std::io::ErrorKind::NotFound => Ok(Vec::new()),
        listed => listed,
    }
}

impl Coordinator {
    /// The source's copy of Shard `identity` for the destination of Move `move_id`, its files
    /// offered under `move-{move_id}/` ([`ShardExported`]). Refused naming this Node's Catalog
    /// version unless it lists the Move from here at its bootstrap, and 503 until this Node's
    /// reconcile holds the Shard frozen and pinned for it. Each export moves the Move's pin onto
    /// the Manifest of then and stages its keyspaces and frames anew, one at a time. Blocking.
    pub(super) fn export_shard(
        &self,
        identity: ShardIdentity,
        move_id: u64,
    ) -> Result<ShardExported, ApiError> {
        let catalog = self.catalog.snapshot();
        let misrouted = || ApiError::Misrouted(catalog.version);
        let (c, at) = locate(&catalog, identity).ok_or_else(misrouted)?;
        let s = &c.shards[at];
        let m = (s.moving.as_ref()).filter(|m| {
            m.id == move_id && m.source == self.node_id() && m.step == MoveStep::Bootstrap
        });
        let m = m.ok_or_else(misrouted)?;
        let host = self.service.shard(identity)?;
        let holder = m.holder();
        let held = host.shard.replica().role == ReplicaRole::SecondaryReplica
            && (host.shard.retention_pins().iter()).any(|p| p.holder == holder);
        if !held {
            return Err(ApiError::ShardUnavailable);
        }
        let _export = lock(&self.exports);
        let root = self.shard_root(c.id, s.shard_id);
        let staged = self.stage_export(&host.shard, &holder, &root, move_id);
        staged.map_err(|e| {
            let what = format!("Shard {} of {}", s.shard_id, c.id);
            ApiError::Internal(format!("exporting {what} for Move {move_id}: {e}"))
        })
    }

    /// Exports `shard`, whose directory is `root`, under `holder`'s pin, writes its keyspaces
    /// and frames under `root/export-{move_id}`, and offers them and every file of its Manifest.
    /// The dumps are not synced: what a Node offers lives as long as its process.
    fn stage_export(
        &self,
        shard: &Shard,
        holder: &str,
        root: &Path,
        move_id: u64,
    ) -> Result<ShardExported, String> {
        let (fs, offers) = (&*self.fs, &self.cluster.offers);
        let prefix = format!("move-{move_id}/");
        offers.withdraw_under(&prefix);
        let staged = root.join(format!("export-{move_id}"));
        remove_tree(fs, &staged).map_err(|e| e.to_string())?;
        fs.create_dir_all(&staged).map_err(|e| e.to_string())?;
        let export = shard.export(holder).map_err(|e| e.to_string())?;
        let (manifest, through) = (export.manifest().clone(), export.through());
        let mut files = Vec::new();
        let mut offer = |path: String, at: &Path, (len, hash)| {
            let name = format!("{prefix}{path}");
            offers.offer(&name, at);
            files.push(Offered {
                name,
                path,
                len,
                hash,
            });
        };
        for d in Directory::ALL {
            let at = staged.join(dump_name(d));
            let mut dump = Dump::create(fs, &at).map_err(|e| e.to_string())?;
            for entry in export.scan(d) {
                let (key, value) = entry.map_err(|e| e.to_string())?;
                dump.push(key.as_ref()).map_err(|e| e.to_string())?;
                dump.push(value.as_ref()).map_err(|e| e.to_string())?;
            }
            let dumped = dump.finish().map_err(|e| e.to_string())?;
            offer(format!("{IMPORT}/{}", dump_name(d)), &at, dumped);
        }
        // Its snapshot keeps every version it reads.
        drop(export);
        let at = staged.join("frames");
        let mut dump = Dump::create(fs, &at).map_err(|e| e.to_string())?;
        let (mut from, mut frame) = (manifest.canonical_checkpoint() + 1, Vec::new());
        while from <= through {
            let shipped = shard.ship_log(from, BUFFER as u64);
            let shipped = shipped.map_err(|e| e.to_string())?;
            let Some(last) = shipped.last().map(|r| r.seq) else {
                break;
            };
            for r in shipped.iter().filter(|r| r.seq <= through) {
                frame.clear();
                r.encode(&mut frame).map_err(|e| e.to_string())?;
                dump.push(&frame).map_err(|e| e.to_string())?;
            }
            from = last + 1;
        }
        let dumped = dump.finish().map_err(|e| e.to_string())?;
        offer(format!("{IMPORT}/frames"), &at, dumped);
        for path in manifest.files() {
            let at = root.join(&path);
            let hashed = hash_file(fs, &at).map_err(|e| format!("reading `{path}`: {e}"))?;
            offer(path, &at, hashed);
        }
        Ok(ShardExported {
            manifest,
            through,
            files,
        })
    }

    /// Withdraws and removes each export of Shard `s` of Collection `id` staged here, but the
    /// one of a Move the Catalog lists from here at its bootstrap.
    pub(super) fn unstage_exports(&self, id: Uuid, s: &ShardRange) -> Result<(), String> {
        let keep = (s.moving.as_ref())
            .filter(|m| m.source == self.node_id() && m.step == MoveStep::Bootstrap)
            .map(|m| m.id.to_string());
        let (root, offers) = (self.shard_root(id, s.shard_id), &self.cluster.offers);
        let staged = names(&*self.fs, &root).map_err(|e| e.to_string())?;
        for name in staged {
            let Some(move_id) = name.strip_prefix("export-") else {
                continue;
            };
            if keep.as_deref() != Some(move_id) {
                offers.withdraw_under(&format!("move-{move_id}/"));
                let removed = remove_tree(&*self.fs, &root.join(&name));
                removed.map_err(|e| format!("removing the export {name}: {e}"))?;
            }
        }
        Ok(())
    }

    /// Claims the bootstrap of each Move the Catalog lists to this Node at its bootstrap that no
    /// task here runs, for the caller to run on a thread of its own ([`bootstrap`]). Run under
    /// `changes`.
    pub(super) fn bootstraps(&self) -> Vec<(Uuid, u32, Move)> {
        let catalog = self.catalog.snapshot();
        let (here, mut running) = (self.node_id(), lock(&self.bootstraps));
        let mut claimed = Vec::new();
        for c in (catalog.collections.iter()).filter(|c| c.state == CollectionState::Active) {
            for s in &c.shards {
                let m = s.moving.as_ref();
                let m = m.filter(|m| m.destination == here && m.step == MoveStep::Bootstrap);
                if let Some(m) = m.filter(|m| !running.contains_key(&m.id)) {
                    running.insert(m.id, c.id);
                    claimed.push((c.id, s.shard_id, m.clone()));
                }
            }
        }
        claimed
    }

    /// Whether the Catalog lists Move `m` of Shard `shard` of the active Collection `id` at its
    /// bootstrap, to this Node.
    fn bootstrapping(&self, id: Uuid, shard: u32, m: &Move) -> bool {
        let catalog = self.catalog.snapshot();
        let c = catalog.collections.iter().find(|c| c.id == id);
        let c = c.filter(|c| c.state == CollectionState::Active);
        let s = c.and_then(|c| c.shards.iter().find(|s| s.shard_id == shard));
        s.and_then(|s| s.moving.as_ref()).is_some_and(|listed| {
            listed.id == m.id
                && listed.step == MoveStep::Bootstrap
                && listed.destination == self.node_id()
        })
    }

    /// One attempt at Move `m`'s bootstrap of Shard `shard` of Collection `id` here: copies the
    /// Shard unless its directory holds a finished import, then records it. Whether nothing is
    /// left to do: the copy recorded, or the Move no longer listed at its bootstrap.
    fn bootstrap_once(&self, id: Uuid, shard: u32, m: &Move) -> Result<bool, String> {
        if !self.bootstrapping(id, shard, m) {
            return Ok(true);
        }
        let catalog = self.catalog.snapshot();
        let c = catalog.collections.iter().find(|c| c.id == id);
        let at = c.and_then(|c| c.shards.iter().position(|s| s.shard_id == shard));
        let (Some(c), Some(at)) = (c, at) else {
            return Ok(true);
        };
        let (fs, root) = (&*self.fs, self.shard_root(id, shard));
        // Only an import writes there while the Move is at its bootstrap, its marker first.
        let held = names(fs, &root).map_err(|e| e.to_string())?;
        if held.is_empty() || importing(fs, &root).map_err(|e| e.to_string())? {
            self.copy_shard(&catalog, c.identity(at), &root, m)?;
        }
        remove_tree(fs, &root.join(IMPORT)).map_err(|e| e.to_string())?;
        let _change = lock(&self.changes);
        let change = Change::MoveBootstrapped {
            id,
            shard,
            move_id: m.id,
        };
        match self.catalog.commit(change) {
            // Refused: recorded already, or the Move is gone.
            Ok(_) | Err(CatalogError::Refused(_)) => {}
            Err(e) => return Err(format!("recording the copy: {e}")),
        }
        // Opens the Replica, once the Catalog places it here.
        self.reconcile_placed();
        Ok(true)
    }

    /// Imports Shard `identity` at `root` from the export of Move `m`'s source.
    fn copy_shard(
        &self,
        catalog: &Catalog,
        identity: ShardIdentity,
        root: &Path,
        m: &Move,
    ) -> Result<(), String> {
        let source = (catalog.nodes.get(&m.source)).and_then(|n| n.addr.cluster.clone());
        let source =
            source.ok_or_else(|| format!("no address for the source, Node {}", m.source))?;
        let transport = Arc::clone(&self.transport);
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .map_err(|e| e.to_string())?;
        let client = ShardClient::new(Arc::clone(&transport), &source);
        let exported = rt.block_on(async {
            tokio::time::timeout(EXPORT_WAIT, client.export(identity, m.id)).await
        });
        let exported = exported.map_err(|_| format!("no export within {EXPORT_WAIT:?}"))?;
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
        let fs = Arc::clone(&self.fs);
        let import = self
            .engine
            .import_shard(Arc::clone(&fs), root, manifest, through);
        let mut import = import.map_err(|e| e.to_string())?;
        let id = Uuid::from_u128(identity.collection_id);
        for f in &files {
            if !self.bootstrapping(id, identity.shard_id, m) || self.stopping().is_some() {
                return Err("the Move is no longer at its bootstrap here".into());
            }
            let to = root.join(&f.path);
            if let Some(dir) = to.parent() {
                fs.create_dir_all(dir).map_err(|e| e.to_string())?;
            }
            for copy in 1.. {
                let fetch =
                    file_copy::fetch(&fs, &*transport, &source, &f.name, (&f.hash, f.len), &to);
                match rt.block_on(fetch) {
                    Ok(()) => break,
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
        }
        let dumps = root.join(IMPORT);
        for d in Directory::ALL {
            let dump = Undump::open(&*fs, &dumps.join(dump_name(d)));
            let mut dump = dump.map_err(|e| e.to_string())?;
            let entries = std::iter::from_fn(move || match dump.next() {
                Ok(None) => None,
                Ok(Some(key)) => Some(match dump.next() {
                    Ok(Some(value)) => Ok((key, value)),
                    Ok(None) => Err(dump.bad("a key without its value".into())),
                    Err(e) => Err(e),
                }),
                Err(e) => Some(Err(e)),
            });
            import
                .load_directory(d, entries)
                .map_err(|e| e.to_string())?;
        }
        let dump = Undump::open(&*fs, &dumps.join("frames"));
        let mut dump = dump.map_err(|e| e.to_string())?;
        let frames = std::iter::from_fn(move || {
            let frame = dump.next().transpose()?;
            Some(frame.and_then(|f| {
                LogRecord::decode_owned(f).map_err(|e| dump.bad(format!("a frame: {e}")))
            }))
        });
        import.finish(frames).map_err(|e| e.to_string())
    }
}

/// The destination's bootstrap of Move `m` of Shard `shard` of Collection `id`, on a thread of
/// its own, until nothing is left to do or the Node stops ([`Coordinator::bootstrap_once`]); then
/// its claim goes. A failed attempt is begun again after 100 ms, doubled up to 5 s, as the
/// source may not hold the Move yet or be out of reach. Between attempts the thread does not
/// hold the Coordinator, so a Coordinator dropped meanwhile ends it.
pub(super) fn bootstrap(this: Weak<Coordinator>, id: Uuid, shard: u32, m: Move) {
    let mut wait = Duration::from_millis(100);
    loop {
        let Some(this) = this.upgrade() else {
            return;
        };
        let done = this.stopping().is_some()
            || this.bootstrap_once(id, shard, &m).unwrap_or_else(|cause| {
                tracing::warn!(collection_id = %id, shard, move_id = m.id, cause, "a Move's bootstrap here failed: begun again");
                false
            });
        if done {
            lock(&this.bootstraps).remove(&m.id);
            return;
        }
        drop(this);
        std::thread::sleep(wait);
        wait = (wait * 2).min(Duration::from_secs(5));
    }
}

/// The BLAKE3 hash of the file at `path`, and its length.
fn hash_file(fs: &dyn Fs, path: &Path) -> Result<(u64, [u8; 32]), FsError> {
    let file = fs.open(path)?;
    let (len, mut hasher, mut buf) = (file.len(), blake3::Hasher::new(), vec![0; 4 * BUFFER]);
    let mut at = 0;
    while at < len {
        let n = (len - at).min(buf.len() as u64) as usize;
        file.read_at(at, &mut buf[..n])?;
        hasher.update(&buf[..n]);
        at += n as u64;
    }
    Ok((len, *hasher.finalize().as_bytes()))
}

/// A file of byte strings, each after its length as 4 bytes little-endian, hashed as written.
struct Dump {
    file: Box<dyn FsFile>,
    buf: Vec<u8>,
    hasher: blake3::Hasher,
    len: u64,
}

impl Dump {
    fn create(fs: &dyn Fs, path: &Path) -> Result<Self, FsError> {
        Ok(Self {
            file: fs.create(path)?,
            buf: Vec::with_capacity(2 * BUFFER),
            hasher: blake3::Hasher::new(),
            len: 0,
        })
    }

    fn push(&mut self, bytes: &[u8]) -> Result<(), FsError> {
        let len = u32::try_from(bytes.len());
        let len = len.map_err(|_| FsError::Io(std::io::Error::other("4 GiB or more")))?;
        self.buf.extend_from_slice(&len.to_le_bytes());
        self.buf.extend_from_slice(bytes);
        if self.buf.len() >= BUFFER {
            self.flush()?;
        }
        Ok(())
    }

    fn flush(&mut self) -> Result<(), FsError> {
        self.file.append(&self.buf)?;
        self.hasher.update(&self.buf);
        self.len += self.buf.len() as u64;
        self.buf.clear();
        Ok(())
    }

    /// Its length and hash, all written.
    fn finish(mut self) -> Result<(u64, [u8; 32]), FsError> {
        self.flush()?;
        Ok((self.len, *self.hasher.finalize().as_bytes()))
    }
}

/// A [`Dump`] read back, one byte string at a time.
struct Undump {
    path: std::path::PathBuf,
    file: Box<dyn FsFile>,
    /// The file's bytes read so far, from `at` - `buf.len()`, the next at `pos`.
    at: u64,
    buf: Vec<u8>,
    pos: usize,
}

impl Undump {
    fn open(fs: &dyn Fs, path: &Path) -> Result<Self, FsError> {
        Ok(Self {
            path: path.to_owned(),
            file: fs.open(path)?,
            at: 0,
            buf: Vec::new(),
            pos: 0,
        })
    }

    fn bad(&self, reason: String) -> LogError {
        let path = self.path.clone();
        LogError::Inconsistent { path, reason }
    }

    /// The next byte string; `None` at the end.
    fn next(&mut self) -> Result<Option<Vec<u8>>, LogError> {
        if self.pos == self.buf.len() && self.at == self.file.len() {
            return Ok(None);
        }
        let len = <[u8; 4]>::try_from(self.take(4)?).expect("4 bytes");
        let len = u32::from_le_bytes(len) as usize;
        Ok(Some(self.take(len)?.to_vec()))
    }

    fn take(&mut self, n: usize) -> Result<&[u8], LogError> {
        while self.buf.len() - self.pos < n {
            if self.at == self.file.len() {
                return Err(self.bad("it ends inside a byte string".into()));
            }
            self.buf.drain(..self.pos);
            self.pos = 0;
            let more = (self.file.len() - self.at).min(BUFFER.max(n) as u64) as usize;
            let start = self.buf.len();
            self.buf.resize(start + more, 0);
            let read = self.file.read_at(self.at, &mut self.buf[start..]);
            read.map_err(|e| self.bad(e.to_string()))?;
            self.at += more as u64;
        }
        self.pos += n;
        Ok(&self.buf[self.pos - n..self.pos])
    }
}

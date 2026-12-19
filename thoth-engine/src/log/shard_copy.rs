//! A Move's bootstrap copy of a Shard (docs/design/clustering-design.md section 8.1): the export that
//! lines the source's `ops`, `pk` and `vis` keyspaces up with a pinned Manifest, and the import
//! that loads them, the Manifest and the log frames past it into another Engine, where they
//! open as the same Shard.
use super::engine::{EngineInner, Keyspaces, Slot};
use super::{active, LogError, Shard, ShardIdentity};
use crate::fs::{Fs, FsError};
use crate::manifest::{Manifest, ManifestDelta, ManifestStore, ReplicaRole};
use fjall::{Keyspace, PersistMode, Readable};
use serde::{Deserialize, Serialize};
use std::collections::BTreeSet;
use std::ops::Bound;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use thoth_format::{FileHeader, LogRecord};

/// In a Shard directory while an import fills it: open refuses it, and an import begun there
/// again starts over.
const IMPORTING: &str = "IMPORTING";

/// Each directory's applied Seq, little-endian, written in the batches it covers (P2, L6, VG3).
const APPLIED: &[u8] = b"m";

/// The active log is written in appends of about this many bytes.
const LOG_CHUNK: usize = 1 << 20;

/// A Shard's directory keyspaces, which a Move copies rather than rebuilds (design section 2).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum Directory {
    /// The Operation directory, keyspace `ops`.
    Operation,
    /// The PK directory, keyspace `pk`.
    Pk,
    /// The visibility worker's lagging PK directory, keyspace `vis`.
    Visibility,
}

impl Directory {
    pub const ALL: [Self; 3] = [Self::Operation, Self::Pk, Self::Visibility];
}

impl Keyspaces {
    fn of(&self, directory: Directory) -> &Keyspace {
        match directory {
            Directory::Operation => &self.ops,
            Directory::Pk => &self.pk,
            Directory::Visibility => &self.vis,
        }
    }
}

/// File names in `dir`; none if it does not exist.
fn names(fs: &dyn Fs, dir: &Path) -> Result<Vec<String>, FsError> {
    match fs.list(dir) {
        Err(FsError::Io(e)) if e.kind() == std::io::ErrorKind::NotFound => Ok(Vec::new()),
        listed => listed,
    }
}

/// Whether an import into `root` has not finished ([`ShardImport`]).
pub fn importing(fs: &dyn Fs, root: &Path) -> Result<bool, LogError> {
    Ok(names(fs, root)?.iter().any(|n| n == IMPORTING))
}

/// [`super::Engine::abandon_import`]. The marker goes last: a crash before leaves the import
/// marked, to clear again.
pub(crate) fn abandon(
    engine: Arc<EngineInner>,
    fs: Arc<dyn Fs>,
    root: &Path,
    at: (ShardIdentity, u64),
) -> Result<(), LogError> {
    let names = names(&*fs, root)?;
    if !names.iter().any(|n| n == IMPORTING) {
        return Ok(());
    }
    // Claimed with its keyspaces cleared, then let go for the open.
    drop(engine.claim(at, true)?);
    for name in names.iter().filter(|n| *n != IMPORTING) {
        remove_files(&*fs, &root.join(name))?;
    }
    fs.sync_dir(root)?;
    fs.remove(&root.join(IMPORTING))?;
    fs.sync_dir(root)?;
    Ok(())
}

/// [`super::Engine::reject_import`]: marked again first, so a crash anywhere leaves an import
/// that did not finish, to clear again.
pub(crate) fn reject(
    engine: Arc<EngineInner>,
    fs: Arc<dyn Fs>,
    root: &Path,
    at: (ShardIdentity, u64),
) -> Result<(), LogError> {
    drop(fs.create(&root.join(IMPORTING))?);
    fs.sync_dir(root)?;
    abandon(engine, fs, root, at)
}

/// Removes `path`, a file, or every file under it, keeping the directories, which the next
/// import fills again.
fn remove_files(fs: &dyn Fs, path: &Path) -> Result<(), FsError> {
    if !path.is_dir() {
        return fs.remove(path);
    }
    for name in names(fs, path)? {
        remove_files(fs, &path.join(name))?;
    }
    fs.sync_dir(path)
}

/// A Shard as a Move's bootstrap copies it ([`Shard::export`]): the pinned Manifest `M`, the
/// committed Seq `L`, and the directory keyspaces through one snapshot of the Database. It holds
/// that snapshot, so fjall keeps every version it reads: drop it once the copy is made.
pub struct ShardExport {
    manifest: Manifest,
    through: u64,
    snapshot: fjall::Snapshot,
    keyspaces: Keyspaces,
}

impl ShardExport {
    /// `M`, which the retention pin holds: the destination copies its [`Manifest::files`], and
    /// [`super::Engine::import_shard`] takes it.
    pub fn manifest(&self) -> &Manifest {
        &self.manifest
    }

    /// `L`: the destination's log is `M`'s Packs, then the frames from
    /// `M.canonical_checkpoint() + 1` through this Seq.
    pub fn through(&self) -> u64 {
        self.through
    }

    /// The `directory` keyspace's entries through the snapshot past the key `after` (none:
    /// from its first), in key order, read as they are consumed: a scan cut off goes on from
    /// the last key it read.
    pub fn scan(
        &self,
        directory: Directory,
        after: Option<&[u8]>,
    ) -> impl Iterator<Item = Result<(impl AsRef<[u8]>, impl AsRef<[u8]>), LogError>> + '_ {
        let from = after.map_or(Bound::Unbounded, Bound::Excluded);
        (self.snapshot)
            .range::<&[u8], _>(self.keyspaces.of(directory), (from, Bound::Unbounded))
            .map(|g| g.into_inner().map_err(LogError::from))
    }

    /// The directory's applied Seq through the snapshot; `None` if malformed.
    fn applied(&self, directory: Directory) -> Result<Option<u64>, LogError> {
        let value = self.snapshot.get(self.keyspaces.of(directory), APPLIED)?;
        Ok(value.map_or(Some(0), |v| applied_seq(&v)))
    }
}

fn applied_seq(value: &[u8]) -> Option<u64> {
    <[u8; 8]>::try_from(value).ok().map(u64::from_le_bytes)
}

impl Shard {
    /// The copy a Move's bootstrap makes of this Shard, taken while it keeps accepting writes
    /// (design section 8.1): under the visibility turn, `holder`'s retention pin on the
    /// committed Manifest `M`, one snapshot of the Database and the committed Seq `L`. The turn
    /// waits out at most one visibility step, and holds no I/O but the pin's publish; the scans
    /// read the snapshot after it.
    ///
    /// The pin keeps `M`'s files, across restarts, until [`Self::release_retention_pin`] of
    /// `holder`, which the caller makes once the copy is done or given up. A holder pinning
    /// already has its pin moved onto `M` in the same manifest publish, keeping the time it was
    /// first taken: a Move's source holds its pin from the Move's start, and each export for it
    /// copies the Manifest of then. Refused if `vis` through the snapshot is applied past `M`'s
    /// `visibility_seq`, the copy's visibility worker could not start (VG3); a pin this call
    /// took is then released, one it moved is kept.
    pub fn export(&self, holder: &str) -> Result<ShardExport, LogError> {
        let (held, pin, snapshot, through) = {
            let _turn = (self.shared.visibility_turn.lock()).unwrap_or_else(|p| p.into_inner());
            let held = self
                .retention_pins()
                .into_iter()
                .find(|p| p.holder == holder);
            let now = self.shared.clock.now_ms();
            let m = self.shared.publish(ManifestDelta {
                release_retention_pins: held.iter().map(|p| p.holder.clone()).collect(),
                take_retention_pin: Some((
                    holder.to_owned(),
                    held.as_ref().map_or(now, |p| p.taken_at_ms),
                )),
                ..Default::default()
            })?;
            let pin = m.retention_pins.iter().find(|p| p.holder == holder);
            let pin = pin.expect("the publish took it").clone();
            (
                held.is_some(),
                pin,
                self.shared.engine.db.snapshot(),
                self.committed_seq(),
            )
        };
        let export = (|| {
            let export = ShardExport {
                manifest: self.shared.manifests.retained(pin.manifest_id)?,
                through,
                snapshot,
                keyspaces: self._slot.keyspaces.clone(),
            };
            let vis = export.applied(Directory::Visibility)?;
            let visibility_seq = export.manifest.derived_checkpoints.visibility_seq;
            if vis.is_none_or(|vis| vis > visibility_seq) {
                return Err(LogError::Inconsistent {
                    path: self.shared.engine.path.clone(),
                    reason: format!(
                        "vis is applied through Seq {vis:?}, past the pinned manifest {}'s \
                         visibility_seq {visibility_seq}",
                        pin.manifest_id
                    ),
                });
            }
            Ok(export)
        })();
        if export.is_err() && !held {
            // Not fatal: a pin left behind is released by its holder's name later.
            let _ = self.release_retention_pin(holder);
        }
        export
    }
}

/// A Move's import of a Shard into an Engine that does not hold it, begun by
/// [`super::Engine::import_shard`]: load every [`Directory`], copy `M`'s [`Manifest::files`]
/// under the Shard directory, then [`Self::finish`] with the log frames, then open the Shard.
///
/// Until `finish` returns, the Shard directory holds a marker: opening it is refused with
/// [`LogError::Importing`], and an import begun there again clears what this one left. So a
/// crash at any step leaves nothing that opens as a Shard. The Replica made is a Secondary
/// Replica under the source's Primary term (CL1); [`Shard::set_replica`] makes it the Primary
/// Replica under a higher one.
pub struct ShardImport {
    /// Claims the identity in the Engine until the import ends: it cannot be opened meanwhile.
    slot: Slot,
    fs: Arc<dyn Fs>,
    root: PathBuf,
    manifest: Manifest,
    through: u64,
    loaded: [bool; 3],
}

impl ShardImport {
    /// Marks `root`, which must hold no Shard, an import that did not finish, or what the removal
    /// of a Replica retired from `engine` left, and claims `manifest`'s Shard in `engine`, in
    /// Replica generation `generation`, with empty keyspaces created with a Shard's options,
    /// lifting the retired mark.
    pub(crate) fn begin(
        engine: Arc<EngineInner>,
        fs: Arc<dyn Fs>,
        root: &Path,
        (manifest, through): (Manifest, u64),
        generation: u64,
    ) -> Result<Self, LogError> {
        let refuse = |path: &Path, reason: String| LogError::Inconsistent {
            path: path.to_owned(),
            reason,
        };
        let committed = manifest.derived_checkpoints.committed_seq;
        if committed > through {
            // Its open would find the manifest ahead of the log (M4).
            return Err(refuse(
                root,
                format!("manifest committed through Seq {committed}, past the log's {through}"),
            ));
        }
        let identity = ShardIdentity {
            tenant_id: manifest.tenant_id,
            collection_id: manifest.collection_id,
            shard_id: manifest.shard_id,
        };
        let names = names(&*fs, root)?;
        let marked = names.iter().any(|n| n == IMPORTING);
        // A Replica retired here left its files if its removal was cut: an unfinished import's.
        let retired = engine.retired(identity)?;
        // Every Shard opened once has `docs`; a one-Shard Engine's Database may sit beside it.
        if !marked && !retired && names.iter().any(|n| n == "docs" || n == "CURRENT") {
            return Err(refuse(root, "a Shard is already here".into()));
        }
        // An unfinished import's keyspaces are removed, and a retired Replica's; any others are
        // not this import's.
        let slot = engine.claim((identity, generation), marked || retired)?;
        if !marked {
            for d in Directory::ALL {
                let ks = slot.keyspaces.of(d);
                if !ks.is_empty()? {
                    let reason = format!("keyspace {:?} is not empty", ks.name());
                    return Err(refuse(&engine.path, reason));
                }
            }
            fs.create_dir_all(root)?;
            drop(fs.create(&root.join(IMPORTING))?);
            fs.sync_dir(root)?;
            fs.crash_point("import.marked")?;
        }
        if retired {
            // The marker refuses an open from here on, in the mark's place.
            engine.unretire(identity)?;
        }
        if marked || retired {
            // And what it left, whatever Manifest it was copied for, partial copies included.
            for name in names.iter().filter(|n| *n != IMPORTING) {
                remove_files(&*fs, &root.join(name))?;
            }
            fs.sync_dir(root)?;
        }
        Ok(Self {
            slot,
            fs,
            root: root.to_owned(),
            manifest,
            through,
            loaded: [false; 3],
        })
    }

    /// Bulk-loads `directory` from `entries`, a [`ShardExport::scan`] of it, then syncs the
    /// Database. Keys must strictly ascend; the applied Seq may not pass `L` (`vis`: `M`'s
    /// `visibility_seq`), or the copy would be ahead of what it opens with (L6, VG3).
    pub fn load_directory<K: AsRef<[u8]>, V: AsRef<[u8]>>(
        &mut self,
        directory: Directory,
        entries: impl IntoIterator<Item = Result<(K, V), LogError>>,
    ) -> Result<(), LogError> {
        let ks = self.slot.keyspaces.of(directory);
        let refuse = |reason: String| LogError::Inconsistent {
            path: self.slot.engine.path.clone(),
            reason: format!("importing keyspace {:?}: {reason}", ks.name()),
        };
        if !ks.is_empty()? {
            return Err(refuse("it is not empty".into()));
        }
        let bound = match directory {
            Directory::Visibility => self.manifest.derived_checkpoints.visibility_seq,
            _ => self.through,
        };
        let mut ingestion = ks.start_ingestion()?;
        let mut last: Option<K> = None;
        for entry in entries {
            let (key, value) = entry?;
            let (k, v) = (key.as_ref(), value.as_ref());
            // fjall panics on a key out of order.
            if last.as_ref().is_some_and(|l| k <= l.as_ref()) {
                return Err(refuse("keys out of order".into()));
            }
            if k == APPLIED && applied_seq(v).is_none_or(|seq| seq > bound) {
                return Err(refuse(format!("applied past Seq {bound}")));
            }
            ingestion.write(k, v)?;
            last = Some(key);
        }
        ingestion.finish()?;
        // The tables are synced; the keyspace's creation is in the journal, persisted by hand.
        self.slot.engine.db.persist(PersistMode::SyncAll)?;
        self.fs.crash_point("import.directory_loaded")?;
        self.loaded[directory as usize] = true;
        Ok(())
    }

    /// Writes `frames`, the log from `M`'s last Pack + 1 through `L`, as the active log, syncs
    /// `M`'s files (copied by the caller), commits `M` as this Replica's manifest and removes
    /// the marker: the Shard opens from here. Every directory must be loaded.
    pub fn finish(
        self,
        frames: impl IntoIterator<Item = Result<LogRecord, LogError>>,
    ) -> Result<(), LogError> {
        let refuse = |reason: String| LogError::Inconsistent {
            path: self.root.clone(),
            reason,
        };
        if let Some(d) = Directory::ALL
            .into_iter()
            .find(|&d| !self.loaded[d as usize])
        {
            return Err(refuse(format!("the {d:?} directory was not imported")));
        }
        let (fs, m) = (&*self.fs, &self.manifest);
        let docs = self.root.join("docs");
        fs.create_dir_all(&docs)?;
        // Removes a staged log an earlier attempt left.
        active::prepare_dir(fs, &docs)?;
        let header = FileHeader {
            tenant_id: m.tenant_id,
            collection_id: m.collection_id,
            origin_shard_id: m.shard_id,
            pack_id: m.active_pack_id,
            first_seq: m.canonical_checkpoint() + 1,
            block_codec: thoth_format::FRAMES_LAYOUT,
        };
        let mut log = active::stage(fs, &docs, &header)?;
        let (mut next, mut buf) = (header.first_seq, Vec::new());
        for r in frames {
            let r = r?;
            if r.seq != next || r.seq > self.through {
                let reason = format!("frame at Seq {} where {next} was expected", r.seq);
                return Err(refuse(reason));
            }
            (r.encode(&mut buf)).map_err(|e| refuse(format!("frame at Seq {}: {e}", r.seq)))?;
            if buf.len() >= LOG_CHUNK {
                log.append(&buf)?;
                buf.clear();
            }
            next += 1;
        }
        if next != self.through + 1 {
            let reason = format!("the frames end at Seq {}, not {}", next - 1, self.through);
            return Err(refuse(reason));
        }
        log.append(&buf)?;
        log.sync_data()?;
        drop(log);
        active::install(fs, &docs)?;
        active::finish(fs, &docs)?;
        // Durable before the manifest names them. shortcut: new subdirectories are not synced
        // into their parents, as at open (`Shard::open_in`).
        let mut dirs = BTreeSet::new();
        for rel in m.files() {
            let path = self.root.join(rel);
            fs.open(&path)?.sync_all()?;
            dirs.extend(path.parent().map(Path::to_owned));
        }
        for dir in &dirs {
            fs.sync_dir(dir)?;
        }
        fs.crash_point("import.files_synced")?;
        let mut m = self.manifest.clone();
        // The source's pins name the source's manifests.
        m.retention_pins.clear();
        m.replica.role = ReplicaRole::SecondaryReplica;
        ManifestStore::open(Arc::clone(&self.fs), &self.root, self.slot.identity)?.install(m)?;
        fs.remove(&self.root.join(IMPORTING))?;
        fs.sync_dir(&self.root)?;
        fs.crash_point("import.unmarked")?;
        Ok(())
    }
}

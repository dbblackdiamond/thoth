//! Manifests: the immutable per-Shard composition of canonical files and derived checkpoints
//! that readers pin.
//!
//! Layout under the Shard directory: `MANIFEST-{id:06}` files and `CURRENT`, which names the
//! committed one. A manifest file is `"THMF" | version u16 | reserved u16 | body_len u32 |
//! crc32c u32 | body`, the CRC over `body_len` and the CBOR body (ciborium, serde field names).
//!
//! Publication (one serialized publisher, [`ManifestStore::publish`]): apply a [`ManifestDelta`]
//! to the latest manifest (rebase), write and sync `MANIFEST-{id}`, sync the directory, stage and
//! sync `CURRENT.tmp`, rename it over `CURRENT`, sync the directory. A crash anywhere leaves the
//! old or the new manifest committed, never a torn one.
use crate::fs::{Fs, FsError};
use crate::log::pack::parse_name;
use crate::log::{PackInfo, ShardIdentity};
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex, MutexGuard};

const MAGIC: &[u8; 4] = b"THMF";
const VERSION: u16 = 1;
const HEADER_LEN: usize = 16;
const CURRENT: &str = "CURRENT";
const CURRENT_TMP: &str = "CURRENT.tmp";
/// Decoding untrusted CBOR: a manifest nests a handful of levels.
const CBOR_DEPTH: usize = 16;

#[derive(Debug, thiserror::Error)]
pub enum ManifestError {
    #[error(transparent)]
    Fs(#[from] FsError),
    /// No valid manifest can be loaded, or one belongs to another Shard.
    #[error("{path}: {reason}")]
    Corrupt { path: PathBuf, reason: String },
    /// A delta does not apply to the latest manifest; nothing was published.
    #[error("manifest delta conflicts with the latest manifest: {0}")]
    Conflict(String),
}

/// Where a fjall-backed directory lives, relative to the Shard directory.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct DirectoryRoot {
    pub path: String,
    pub keyspace: String,
}

/// Progress of derived state, each a Seq of the Canonical log.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct DerivedCheckpoints {
    /// Committed Seq when the manifest was published.
    pub committed_seq: u64,
    /// Seq covered by the PK directory's durable runs (ADR-0004).
    pub pk_directory_seq: u64,
    /// Per Projection field id; filled by ds2.5.
    pub projection_seq: Vec<(u32, u64)>,
    /// Per Index definition id; filled by the index beads.
    pub index_seq: Vec<(u64, u64)>,
    pub visibility_seq: u64,
}

/// A durable hold on an older manifest (a replica bootstrap, a Delete job). Kept in the format
/// so the bead that first sets one (ds2.8) does not change it; nothing sets one yet, and GC
/// does not read them.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RetentionPin {
    pub holder: String,
    pub manifest_id: u64,
}

/// Per-Pack counts that drive canonical compaction's dead-fraction trigger. Not in the Pack
/// footer: Puts are counted when the Pack is written, Dead revisions as they die.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct PackStats {
    pub puts: u64,
    /// Puts the PK directory no longer names: superseded or deleted by id. An estimate: deaths
    /// after the last publish are lost on a crash, and compaction outputs start at 0.
    pub dead_puts: u64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Manifest {
    pub manifest_id: u64,
    pub tenant_id: u64,
    pub collection_id: u128,
    pub shard_id: u32,
    /// `pack_id` of the active log; every Pack id at or above it belongs to the seal protocol.
    pub active_pack_id: u64,
    /// Canonical Packs in Seq order, gapless. Location of a DocKey is a range lookup here.
    pub packs: Vec<PackInfo>,
    pub pk_root: DirectoryRoot,
    pub ops_root: DirectoryRoot,
    pub derived_checkpoints: DerivedCheckpoints,
    pub retention_pins: Vec<RetentionPin>,
    /// By Pack id, for listed Packs only. Manifests written before ds2.4 lack it.
    #[serde(default)]
    pub pack_stats: BTreeMap<u64, PackStats>,
}

impl Manifest {
    fn empty(identity: ShardIdentity) -> Self {
        // The path is the one-Shard Engine's (`Shard::open`); an Engine's own may differ.
        let root = |directory: &str| DirectoryRoot {
            path: "derived/directories".into(),
            keyspace: identity.keyspace_name(directory),
        };
        Self {
            manifest_id: 0,
            tenant_id: identity.tenant_id,
            collection_id: identity.collection_id,
            shard_id: identity.shard_id,
            active_pack_id: 1,
            packs: Vec::new(),
            pk_root: root("pk"),
            ops_root: root("ops"),
            derived_checkpoints: DerivedCheckpoints::default(),
            retention_pins: Vec::new(),
            pack_stats: BTreeMap::new(),
        }
    }

    /// Last Seq held by the Packs, 0 without any.
    pub fn canonical_checkpoint(&self) -> u64 {
        self.packs.last().map_or(0, |p| p.last_seq)
    }

    /// The Pack whose Seq range holds `seq`.
    pub fn pack_for(&self, seq: u64) -> Option<&PackInfo> {
        let i = self.packs.partition_point(|p| p.last_seq < seq);
        self.packs.get(i).filter(|p| p.first_seq <= seq)
    }

    fn encode(&self) -> Vec<u8> {
        let mut body = Vec::new();
        ciborium::into_writer(self, &mut body).expect("a manifest always encodes");
        let len = (body.len() as u32).to_le_bytes();
        let crc = crc32c::crc32c_append(crc32c::crc32c(&len), &body);
        let mut out = Vec::with_capacity(HEADER_LEN + body.len());
        out.extend_from_slice(MAGIC);
        out.extend_from_slice(&VERSION.to_le_bytes());
        out.extend_from_slice(&[0, 0]);
        out.extend_from_slice(&len);
        out.extend_from_slice(&crc.to_le_bytes());
        out.extend_from_slice(&body);
        out
    }

    fn decode(buf: &[u8]) -> Result<Self, String> {
        if buf.len() < HEADER_LEN {
            return Err("shorter than the manifest header".into());
        }
        if &buf[..4] != MAGIC {
            return Err("bad magic".into());
        }
        if buf[4..6] != VERSION.to_le_bytes() || buf[6..8] != [0, 0] {
            return Err("unsupported version or reserved bits set".into());
        }
        let len = u32::from_le_bytes(buf[8..12].try_into().unwrap()) as usize;
        if buf.len() != HEADER_LEN + len {
            return Err(format!(
                "{} bytes where the header promises {len}",
                buf.len()
            ));
        }
        let crc = crc32c::crc32c_append(crc32c::crc32c(&buf[8..12]), &buf[HEADER_LEN..]);
        if crc.to_le_bytes() != buf[12..16] {
            return Err("CRC mismatch".into());
        }
        ciborium::de::from_reader_with_recursion_limit(&buf[HEADER_LEN..], CBOR_DEPTH)
            .map_err(|e| format!("CBOR: {e}"))
    }
}

/// A proposed edit, applied to whatever manifest is latest when it is published.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ManifestDelta {
    /// Pack ids that must be in the latest manifest; they leave it.
    pub remove_packs: Vec<u64>,
    /// Packs that join it; the result must still be gapless in Seq.
    pub add_packs: Vec<PackInfo>,
    /// Never goes back, and stays above every Pack id.
    pub active_pack_id: Option<u64>,
    /// Checkpoints only advance: a stale proposal keeps the newer value.
    pub committed_seq: Option<u64>,
    pub pk_directory_seq: Option<u64>,
    /// Pack statistics to set, merged over the latest manifest's; entries of Packs not listed
    /// afterwards are dropped. A merge, so a seal's snapshot that predates a compaction never
    /// erases the outputs' entries.
    pub pack_stats: Option<BTreeMap<u64, PackStats>>,
}

impl ManifestDelta {
    fn apply(&self, base: &Manifest) -> Result<Manifest, ManifestError> {
        let conflict = |m: String| Err(ManifestError::Conflict(m));
        let mut m = base.clone();
        m.manifest_id += 1;
        for id in &self.remove_packs {
            let Some(i) = m.packs.iter().position(|p| p.pack_id == *id) else {
                return conflict(format!("Pack {id} is not in manifest {}", base.manifest_id));
            };
            m.packs.remove(i);
        }
        for p in &self.add_packs {
            if m.packs.iter().any(|q| q.pack_id == p.pack_id) {
                return conflict(format!("Pack {} is already listed", p.pack_id));
            }
            m.packs.push(p.clone());
        }
        m.packs.sort_by_key(|p| p.first_seq);
        let mut next = m.packs.first().map_or(1, |p| p.first_seq);
        for p in &m.packs {
            if p.first_seq != next || p.last_seq < p.first_seq {
                return conflict(format!("Pack {} leaves a Seq gap or overlap", p.pack_id));
            }
            next = p.last_seq + 1;
        }
        if let Some(active) = self.active_pack_id {
            if active < m.active_pack_id {
                return conflict(format!("active Pack id {active} < {}", m.active_pack_id));
            }
            m.active_pack_id = active;
        }
        if m.packs.iter().any(|p| p.pack_id >= m.active_pack_id) {
            return conflict("a Pack id at or above the active log's".into());
        }
        if let Some(stats) = &self.pack_stats {
            m.pack_stats.extend(stats.iter().map(|(id, s)| (*id, *s)));
        }
        let listed: BTreeSet<u64> = m.packs.iter().map(|p| p.pack_id).collect();
        m.pack_stats.retain(|id, _| listed.contains(id));
        let c = &mut m.derived_checkpoints;
        c.committed_seq = c.committed_seq.max(self.committed_seq.unwrap_or(0));
        c.pk_directory_seq = c.pk_directory_seq.max(self.pk_directory_seq.unwrap_or(0));
        Ok(m)
    }
}

fn manifest_name(id: u64) -> String {
    format!("MANIFEST-{id:06}")
}

fn parse_manifest_name(name: &str) -> Option<u64> {
    let digits = name.strip_prefix("MANIFEST-")?;
    (!digits.is_empty() && digits.bytes().all(|b| b.is_ascii_digit()))
        .then(|| digits.parse().ok())
        .flatten()
}

#[derive(Default)]
struct Pins {
    /// manifest id -> (pin count, the pinned manifest).
    by_id: HashMap<u64, (usize, Arc<Manifest>)>,
    /// Pack id -> staging guards holding it.
    staged: BTreeMap<u64, usize>,
}

/// A reader's hold on one manifest and every file it references. Dropping it releases the pin.
pub struct Pin {
    manifest: Arc<Manifest>,
    pins: Arc<Mutex<Pins>>,
}

impl Pin {
    pub fn manifest(&self) -> &Arc<Manifest> {
        &self.manifest
    }
}

impl Clone for Pin {
    fn clone(&self) -> Self {
        let id = self.manifest.manifest_id;
        lock(&self.pins)
            .by_id
            .get_mut(&id)
            .expect("a live Pin holds its count")
            .0 += 1;
        Self {
            manifest: Arc::clone(&self.manifest),
            pins: Arc::clone(&self.pins),
        }
    }
}

impl Drop for Pin {
    fn drop(&mut self) {
        let mut pins = lock(&self.pins);
        let id = self.manifest.manifest_id;
        if let Some((n, _)) = pins.by_id.get_mut(&id) {
            *n -= 1;
            if *n == 0 {
                pins.by_id.remove(&id);
            }
        }
    }
}

/// Keeps Pack files that are written but not yet published out of GC's reach.
pub struct Staged {
    ids: Vec<u64>,
    pins: Arc<Mutex<Pins>>,
}

impl Drop for Staged {
    fn drop(&mut self) {
        let mut pins = lock(&self.pins);
        for id in &self.ids {
            if let Some(n) = pins.staged.get_mut(id) {
                *n -= 1;
                if *n == 0 {
                    pins.staged.remove(id);
                }
            }
        }
    }
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct GcReport {
    pub packs_removed: usize,
    pub manifests_removed: usize,
}

struct Latest {
    current: Option<Arc<Manifest>>,
    /// The committed manifest before `current`: a GC root, so a damaged `current` always has a
    /// fallback whose files exist (M4).
    previous: Option<Arc<Manifest>>,
    next_id: u64,
}

pub struct ManifestStore {
    fs: Arc<dyn Fs>,
    root: PathBuf,
    segments: PathBuf,
    identity: ShardIdentity,
    /// The publisher: held across a whole publish or GC, so they are serialized.
    latest: Mutex<Latest>,
    pins: Arc<Mutex<Pins>>,
}

fn lock<T>(m: &Mutex<T>) -> MutexGuard<'_, T> {
    m.lock().unwrap_or_else(|p| p.into_inner())
}

fn is_not_found(e: &FsError) -> bool {
    matches!(e, FsError::Io(io) if io.kind() == std::io::ErrorKind::NotFound)
}

impl ManifestStore {
    /// Loads the committed manifest, if any.
    ///
    /// Without `CURRENT` the Shard has none (a `MANIFEST-*` without it was never committed). If
    /// `CURRENT` is unreadable, or names a manifest that is missing, corrupt or of another
    /// Shard, the newest valid manifest below the named id (any id if none is named) whose Packs
    /// all exist is used, and `CURRENT` is repointed at it. No valid manifest is `Corrupt`.
    pub fn open(
        fs: Arc<dyn Fs>,
        root: &Path,
        identity: ShardIdentity,
    ) -> Result<Self, ManifestError> {
        let names = fs.list(root)?;
        if names.iter().any(|n| n == CURRENT_TMP) {
            fs.remove(&root.join(CURRENT_TMP))?;
            fs.sync_dir(root)?;
        }
        let ids: BTreeSet<u64> = names
            .iter()
            .filter_map(|n| parse_manifest_name(n))
            .collect();
        let store = Self {
            fs,
            root: root.to_owned(),
            segments: root.join("docs").join("segments"),
            identity,
            latest: Mutex::new(Latest {
                current: None,
                previous: None,
                next_id: ids.last().map_or(1, |id| id + 1),
            }),
            pins: Arc::default(),
        };
        if names.iter().any(|n| n == CURRENT) {
            let current = store.load_current(&ids)?;
            let previous = ids
                .range(..current.manifest_id)
                .rev()
                .find_map(|&id| store.load(id).ok());
            let mut latest = lock(&store.latest);
            latest.current = Some(Arc::new(current));
            latest.previous = previous.map(Arc::new);
        }
        Ok(store)
    }

    fn load_current(&self, ids: &BTreeSet<u64>) -> Result<Manifest, ManifestError> {
        let path = self.root.join(CURRENT);
        let named = self.read_all(&path).ok().and_then(|b| {
            let s = String::from_utf8(b).ok()?;
            parse_manifest_name(s.strip_suffix('\n')?)
        });
        let first_err = match named.map(|id| self.load(id)) {
            Some(Ok(m)) => return Ok(m),
            Some(Err(e)) => e,
            None => format!("{CURRENT} does not name a manifest"),
        };
        let segments = self.fs.list(&self.segments)?;
        let below = named.unwrap_or(u64::MAX);
        for &id in ids.range(..below).rev() {
            let Ok(m) = self.load(id) else { continue };
            let present = |p: &PackInfo| {
                let named = |ext| segments.contains(&format!("doc-{:06}.{ext}", p.pack_id));
                named("pack") && named("dir")
            };
            if m.packs.iter().all(present) {
                tracing::warn!(
                    error = %first_err,
                    manifest_id = id,
                    "CURRENT is unusable; falling back to the newest valid manifest"
                );
                self.install_current(id)?;
                return Ok(m);
            }
        }
        Err(ManifestError::Corrupt {
            path,
            reason: format!("{first_err}, and no older valid manifest exists"),
        })
    }

    fn read_all(&self, path: &Path) -> Result<Vec<u8>, FsError> {
        let file = self.fs.open(path)?;
        let mut buf = vec![0u8; file.len() as usize];
        file.read_at(0, &mut buf)?;
        Ok(buf)
    }

    /// Reads, verifies and identity-checks `MANIFEST-{id}`.
    fn load(&self, id: u64) -> Result<Manifest, String> {
        let path = self.root.join(manifest_name(id));
        let buf = self
            .read_all(&path)
            .map_err(|e| format!("{}: {e}", path.display()))?;
        let m = Manifest::decode(&buf).map_err(|e| format!("{}: {e}", path.display()))?;
        let id_ok = m.manifest_id == id;
        let owner = (m.tenant_id, m.collection_id, m.shard_id);
        let me = (
            self.identity.tenant_id,
            self.identity.collection_id,
            self.identity.shard_id,
        );
        if !id_ok || owner != me {
            return Err(format!(
                "{}: names another manifest id or Shard",
                path.display()
            ));
        }
        Ok(m)
    }

    /// The committed manifest; `None` before the first publish.
    pub fn current(&self) -> Option<Arc<Manifest>> {
        lock(&self.latest).current.clone()
    }

    /// Pins the committed manifest.
    pub fn pin(&self) -> Option<Pin> {
        let latest = lock(&self.latest);
        let manifest = latest.current.clone()?;
        let mut pins = lock(&self.pins);
        let entry = pins
            .by_id
            .entry(manifest.manifest_id)
            .or_insert_with(|| (0, Arc::clone(&manifest)));
        entry.0 += 1;
        Some(Pin {
            manifest,
            pins: Arc::clone(&self.pins),
        })
    }

    /// Marks Pack ids as being staged for publication: GC leaves their files alone.
    pub fn stage(&self, pack_ids: &[u64]) -> Staged {
        let mut pins = lock(&self.pins);
        for id in pack_ids {
            *pins.staged.entry(*id).or_default() += 1;
        }
        Staged {
            ids: pack_ids.to_vec(),
            pins: Arc::clone(&self.pins),
        }
    }

    /// Applies `delta` to the latest manifest and commits the result durably.
    pub fn publish(&self, delta: ManifestDelta) -> Result<Arc<Manifest>, ManifestError> {
        let mut latest = lock(&self.latest);
        let base = latest
            .current
            .as_deref()
            .cloned()
            .unwrap_or_else(|| Manifest::empty(self.identity));
        let mut next = delta.apply(&base)?;
        next.manifest_id = latest.next_id;
        // The id is spent even if the publish fails, so a retry never meets a leftover file.
        latest.next_id += 1;
        let fs = &*self.fs;
        let path = self.root.join(manifest_name(next.manifest_id));
        let mut file = fs.create(&path)?;
        file.append(&next.encode())?;
        file.sync_data()?;
        drop(file);
        fs.crash_point("manifest.synced")?;
        fs.sync_dir(&self.root)?;
        fs.crash_point("manifest.dir_synced")?;
        self.install_current(next.manifest_id)?;
        let next = Arc::new(next);
        latest.previous = latest.current.replace(Arc::clone(&next));
        Ok(next)
    }

    fn install_current(&self, id: u64) -> Result<(), ManifestError> {
        let fs = &*self.fs;
        let tmp = self.root.join(CURRENT_TMP);
        // A failed earlier swap may have left one; it was never committed.
        match fs.remove(&tmp) {
            Err(e) if !is_not_found(&e) => return Err(e.into()),
            _ => {}
        }
        let mut file = fs.create(&tmp)?;
        file.append(format!("{}\n", manifest_name(id)).as_bytes())?;
        file.sync_data()?;
        drop(file);
        fs.crash_point("current.synced")?;
        fs.rename(&tmp, &self.root.join(CURRENT))?;
        fs.crash_point("current.renamed")?;
        fs.sync_dir(&self.root)?;
        fs.crash_point("current.dir_synced")?;
        Ok(())
    }

    /// Deletes every Pack, block directory and manifest that no live root reaches. Live roots
    /// are the committed manifest and its predecessor, pinned manifests and staged Pack ids; Pack ids at or above the active log's belong to the seal protocol and
    /// are never touched, nor are `.tmp` files. A crash part-way is safe: a rerun recomputes.
    pub fn gc(&self) -> Result<GcReport, ManifestError> {
        let latest = lock(&self.latest);
        let Some(current) = latest.current.clone() else {
            return Ok(GcReport::default());
        };
        let mut roots: Vec<Arc<Manifest>> = vec![Arc::clone(&current)];
        roots.extend(latest.previous.clone());
        let mut live_packs: BTreeSet<u64> = {
            let pins = lock(&self.pins);
            roots.extend(pins.by_id.values().map(|(_, m)| Arc::clone(m)));
            pins.staged.keys().copied().collect()
        };
        // shortcut: `retention_pins` has no producer yet (ds2.8 Delete jobs, ds2.9 backfills);
        // the one that adds them also makes them GC roots here.
        let mut live_manifests = BTreeSet::new();
        for m in &roots {
            live_manifests.insert(m.manifest_id);
            live_packs.extend(m.packs.iter().map(|p| p.pack_id));
        }

        let fs = &*self.fs;
        let mut report = GcReport::default();
        let mut dead: BTreeMap<u64, Vec<String>> = BTreeMap::new();
        for name in fs.list(&self.segments)? {
            if let Some((id, _, false)) = parse_name(&name) {
                if id < current.active_pack_id && !live_packs.contains(&id) {
                    dead.entry(id).or_default().push(name);
                }
            }
        }
        // Every Pack goes, durably, before any of their .dirs: open refuses a Pack without one,
        // and ignores an orphan .dir, which the next GC removes. A power cut may keep any subset
        // of unsynced removals, so the directory sync between the two is what orders them.
        let files: Vec<String> = dead.into_values().flatten().collect();
        for pack in [true, false] {
            let mut removed = false;
            for name in files.iter().filter(|n| n.ends_with(".pack") == pack) {
                fs.remove(&self.segments.join(name))?;
                removed = true;
                report.packs_removed += pack as usize;
                fs.crash_point(if pack {
                    "gc.pack_removed"
                } else {
                    "gc.dir_removed"
                })?;
            }
            if removed || !pack {
                fs.sync_dir(&self.segments)?;
                fs.crash_point("gc.segments_synced")?;
            }
        }
        for name in fs.list(&self.root)? {
            if let Some(id) = parse_manifest_name(&name) {
                if !live_manifests.contains(&id) {
                    match fs.remove(&self.root.join(&name)) {
                        Err(e) if !is_not_found(&e) => return Err(e.into()),
                        _ => {}
                    }
                    report.manifests_removed += 1;
                    fs.crash_point("gc.manifest_removed")?;
                }
            }
        }
        fs.sync_dir(&self.root)?;
        fs.crash_point("gc.root_synced")?;
        drop(latest);
        Ok(report)
    }
}

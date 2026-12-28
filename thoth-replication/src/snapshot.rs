//! Shard snapshots (replication design, section 9, "Snapshots and recovery"): what brings a
//! Replica that its group's Replication WAL no longer holds the beginning of up to an Applied
//! position, from which it applies the rest.
//!
//! A Shard snapshot is captured on the Primary Replica's state machine between two applies
//! (`StateMachine::get_current_snapshot`): the Shard's export (`Shard::export`), whose retention
//! pin keeps its Manifest's files until the snapshot is dropped, at the live Replication
//! checkpoint, which the export's Manifest holds as it stands (it is the durable one of the
//! copy). It is sent as a run of records ([`ShardSnapshot::records`]), each sent whole:
//!
//! ```text
//! len      u32 LE  the bytes that follow this 8-byte head
//! crc      u32 LE  CRC32C of `len`'s 4 bytes, then of the `len` bytes that follow
//! kind     u8      HEAD, DIRECTORY, FILE, DATA, FRAMES or END
//! payload          HEAD: CBOR (version, snapshot meta, the Manifest encoded, its last Seq L);
//!                  DIRECTORY: the directory's number, then (u32 LE length, key, u32 LE
//!                  length, value) for each of its entries in key order; FILE: the file's
//!                  length, u64 LE, then its path under the Shard directory; DATA: the file's
//!                  next bytes; FRAMES: whole log frames, from the Manifest's last Packed Seq on
//!                  through L; END: the number of records before it, u64 LE
//! ```
//!
//! in the order HEAD, every directory in [`Directory::ALL`]'s order, each file with its data, the
//! frames, END. The Replica receiving it checks each record and stages it in a file outside its
//! Shard directory ([`Receiver`]): a record damaged, past [`MAX_RECORD`] or out of place, a head
//! whose last Seq is not its Replication checkpoint's, a file the Manifest does not name, one of
//! another length than its record or the Manifest says, one missing, or a transfer that stops
//! before END is refused there, and openraft sends the snapshot again.
//!
//! Once END came, the receiving end imports the staged snapshot into a new Replica generation
//! beside the one its Replica serves (`Engine::import_generation`, under `gen-<g>` of the Shard
//! directory, on keyspaces of its own), opens it and checks it is at the snapshot's Replication
//! checkpoint: all of it before openraft is handed the snapshot, so a failure there, its disk
//! full among them, is a transfer refused, which openraft sends again, and the generation the
//! Replica serves is untouched (INVARIANTS.md RS7). The state machine's install then only
//! selects the new generation in the Replica's durable selection record, outside the Shard
//! directory, and serves from it. A generation not selected, the one switched from or an import
//! never installed, is removed once its last handle goes (`Shard::on_close`), or as the Replica
//! opens next.
use crate::group::{Publish, Published, Types};
use openraft::type_config::alias::SnapshotMetaOf;
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::io;
use std::path::{Component, Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, PoisonError};
use std::time::{Duration, Instant};
use thoth_engine::clock::Clock;
use thoth_engine::fs::{Fs, FsError, FsFile};
use thoth_engine::log::{
    Directory, Engine, LogError, Reopened, ReplicationCheckpoint, Shard, ShardExport, ShardIdentity,
};
use thoth_engine::manifest::Manifest;
use thoth_format::limits::MAX_FRAME_BYTES;
use thoth_format::LogRecord;

/// The format version of a transfer.
const VERSION: u32 = 1;
const HEAD: u8 = 1;
const DIRECTORY: u8 = 2;
const FILE: u8 = 3;
const DATA: u8 = 4;
const FRAMES: u8 = 5;
const END: u8 = 6;
/// A record's `len` and `crc`.
const RECORD_HEAD: usize = 8;
/// A DIRECTORY, DATA or FRAMES record carries about this many bytes.
const CHUNK: usize = 1 << 20;
/// The longest record taken, its head included: a FRAMES record holds frames up to [`CHUNK`]
/// and one more, which may be the largest frame, a Batch's whole; every other record is about
/// [`CHUNK`]. A length past it is refused before anything is read or allocated for it.
pub const MAX_RECORD: usize = MAX_FRAME_BYTES + 2 * CHUNK;

/// The holder of a Shard snapshot's retention pin is named with this and a number: a Replica
/// opened releases every such pin its Shard holds, which a Replica stopped or cut off power in a
/// transfer left (RS6).
pub const PIN_HOLDER: &str = "shard-snapshot-";

fn invalid(what: impl Into<String>) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, what.into())
}

fn io(e: FsError) -> io::Error {
    match e {
        FsError::Io(e) => e,
        e => io::Error::other(e),
    }
}

fn log(e: LogError) -> io::Error {
    io::Error::other(e)
}

/// Where a Replica keeps its Shard in its Node, and what opens it there: each Replica generation
/// of it, the record of which one is selected, and where a Shard snapshot is staged.
#[derive(Clone)]
pub struct Placement {
    pub engine: Engine,
    pub fs: Arc<dyn Fs>,
    /// The Shard directory: Replica generation 0's, and under it each later one's, `gen-<g>`.
    /// Its Replication WAL, if it lies here, is `wal`, which no generation's removal touches.
    pub root: PathBuf,
    pub identity: ShardIdentity,
    /// The clock the Shard reads.
    pub clock: Arc<dyn Clock>,
    /// The file a Shard snapshot received is staged in, outside `root`.
    pub staging: PathBuf,
    /// The Replica's durable selection record, outside `root`, so it outlives the Shard
    /// directory: the generation its Replica serves, written before its Raft first starts, so
    /// one that finds it ran here (RS7).
    pub record: PathBuf,
}

/// Whether `path` is gone, or is removed now.
fn remove_if_there(fs: &dyn Fs, path: &Path) -> io::Result<()> {
    match fs.remove(path) {
        Err(FsError::Io(e)) if e.kind() == io::ErrorKind::NotFound => Ok(()),
        removed => removed.map_err(io),
    }
}

/// The names in `dir`; none if it is not there.
fn names(fs: &dyn Fs, dir: &Path) -> io::Result<Vec<String>> {
    match fs.list(dir) {
        Err(FsError::Io(e)) if e.kind() == io::ErrorKind::NotFound => Ok(Vec::new()),
        listed => listed.map_err(io),
    }
}

/// Removes `path`, a file or a directory and everything under it, each directory synced once
/// emptied, then removed: `Fs` removes files only, so the directories go outside it, once
/// nothing under them can come back.
fn remove_tree(fs: &dyn Fs, path: &Path) -> io::Result<()> {
    if !path.is_dir() {
        return remove_if_there(fs, path);
    }
    for name in names(fs, path)? {
        remove_tree(fs, &path.join(name))?;
    }
    fs.sync_dir(path).map_err(io)?;
    match std::fs::remove_dir(path) {
        Err(e) if e.kind() != io::ErrorKind::NotFound => Err(e),
        _ => Ok(()),
    }
}

/// What a Node keeps free beside the bytes of a Shard snapshot it stages or imports, past an
/// eighth of them.
const ROOM_MARGIN: u64 = 64 << 20;

/// Whether the filesystem holding `at` has room for `bytes` of a Shard snapshot, an eighth more
/// and [`ROOM_MARGIN`]: refused otherwise, as a transfer refused, which openraft sends again, so
/// a near-full disk defers the install rather than fill. The Engine's database is shared by
/// every Shard of the Node and stops taking writes for good at a write it has no room for
/// (fjall poisons it): what this leaves is a disk that fills meanwhile.
fn room(fs: &dyn Fs, at: &Path, bytes: u64) -> io::Result<()> {
    let need = bytes + bytes / 8 + ROOM_MARGIN;
    let free = fs.available(at).map_err(io)?;
    if free < need {
        return Err(io::Error::new(
            io::ErrorKind::StorageFull,
            format!(
                "{free} bytes free at {}, where a Shard snapshot of {bytes} bytes needs {need}: \
                 refused until there is room",
                at.display()
            ),
        ));
    }
    Ok(())
}

/// A selection record's bytes: the generation, u64 LE, then the CRC32C of those 8 bytes.
const RECORD_BYTES: usize = 12;

impl Placement {
    /// The directory of Replica generation `generation`.
    pub fn root_of(&self, generation: u64) -> PathBuf {
        match generation {
            0 => self.root.clone(),
            g => self.root.join(format!("gen-{g}")),
        }
    }

    /// The generation the durable selection record names; `None` where there is none: the
    /// Replica never started here. A record that does not read is refused, naming it, as its
    /// Replica's state lost ([`crate::state_lost`]).
    pub fn selected(&self) -> io::Result<Option<u64>> {
        let file = match self.fs.open(&self.record) {
            Err(FsError::Io(e)) if e.kind() == io::ErrorKind::NotFound => return Ok(None),
            file => file.map_err(io)?,
        };
        let mut bytes = vec![0; file.len() as usize];
        file.read_at(0, &mut bytes).map_err(io)?;
        let damaged = || {
            crate::lost(format!(
                "{}: damaged, {} bytes where a selection record is {RECORD_BYTES} with its checksum",
                self.record.display(),
                bytes.len()
            ))
        };
        let (body, crc) = (bytes.split_at_checked(8)).ok_or_else(damaged)?;
        if bytes.len() != RECORD_BYTES || crc != crc32c::crc32c(body).to_le_bytes() {
            return Err(damaged());
        }
        Ok(Some(u64::from_le_bytes(body.try_into().expect("8 bytes"))))
    }

    /// Selects generation `generation`, durably: the record written whole beside, synced,
    /// renamed over the last one, its directory synced, and its directories up to two above, made
    /// at the first selection. A power cut leaves the last record or this one.
    pub fn select(&self, generation: u64) -> io::Result<()> {
        let fs = &*self.fs;
        let dir = self.record.parent().expect("a record in a directory");
        fs.create_dir_all(dir).map_err(io)?;
        let tmp = self.record.with_extension("tmp");
        remove_if_there(fs, &tmp)?;
        let body = generation.to_le_bytes();
        let mut file = fs.create(&tmp).map_err(io)?;
        file.append(&body).map_err(io)?;
        file.append(&crc32c::crc32c(&body).to_le_bytes())
            .map_err(io)?;
        file.sync_data().map_err(io)?;
        drop(file);
        fs.crash_point("selection.synced").map_err(io)?;
        fs.rename(&tmp, &self.record).map_err(io)?;
        fs.crash_point("selection.renamed").map_err(io)?;
        for dir in dir.ancestors().take(3) {
            fs.sync_dir(dir).map_err(io)?;
        }
        fs.crash_point("selection.dir_synced").map_err(io)
    }

    /// Why its Replica must not start here, if its durable selection record says it ran here
    /// while its Replication WAL at `wal` holds no segment: lost, the Shard directory with it or
    /// not, while the Node was down, and with it what the Replica voted and acknowledged. Such a
    /// Replica never votes or initializes a group again from nothing (RS7). Run before the
    /// Replication WAL opens, which starts an empty one.
    pub fn lost(&self, wal: &Path) -> io::Result<Option<String>> {
        let Some(selected) = self.selected()? else {
            return Ok(None);
        };
        if names(&*self.fs, wal)?
            .iter()
            .any(|n| n.ends_with(".segment"))
        {
            return Ok(None);
        }
        Ok(Some(format!(
            "its Replication WAL is missing ({}), where its selection record ({}) says its \
             Replica ran here, serving Replica generation {selected}: it does not start, as it \
             may have voted or acknowledged entries it no longer holds",
            wal.display(),
            self.record.display()
        )))
    }

    /// The generation its Replica opens in: the one its selection record names; without one,
    /// the one generation held here, as after a record lost over a Shard that ran, whose
    /// Replication WAL holds what its Replica voted (RS7), or generation 0 where none is. `None`
    /// where several are held and no record says which one its Replica served.
    pub fn to_open(&self) -> io::Result<Option<u64>> {
        if let Some(selected) = self.selected()? {
            return Ok(Some(selected));
        }
        let held = self.held()?;
        Ok(match held.len() {
            0 => Some(0),
            1 => held.first().copied(),
            _ => None,
        })
    }

    /// The selected generation's Shard, opened with a Replication group, if its directory holds
    /// one committed: not an import that did not finish there. `None` otherwise, for a Replica
    /// that holds no Shard.
    pub fn open_if_held(&self) -> io::Result<Option<Shard>> {
        let generation = self.selected()?.unwrap_or(0);
        let (fs, root) = (Arc::clone(&self.fs), self.root_of(generation));
        let committed = names(&*fs, &root)?.iter().any(|n| n == "CURRENT");
        if !committed || thoth_engine::log::importing(&*fs, &root).map_err(log)? {
            return Ok(None);
        }
        let (at, clock) = ((self.identity, generation), Arc::clone(&self.clock));
        let shard = (self.engine).open_replica_generation(fs, &root, at, clock);
        shard.map(Some).map_err(log)
    }

    /// A file of its own to stage a transfer in, beside `staging`: transfers to one Replica do
    /// not share one.
    pub(crate) fn staged(&self) -> PathBuf {
        static TRANSFERS: AtomicU64 = AtomicU64::new(0);
        let n = TRANSFERS.fetch_add(1, Ordering::Relaxed);
        let mut name = self.staging.clone().into_os_string();
        name.push(format!(".{n}"));
        name.into()
    }

    /// Removes what transfers left staged: one cut short, or the Replica stopped in it.
    pub(crate) fn clear_staging(&self) -> io::Result<()> {
        let fs = &*self.fs;
        let (Some(dir), Some(name)) = (self.staging.parent(), self.staging.file_name()) else {
            return Ok(());
        };
        let name = name.to_string_lossy();
        let dotted = format!("{name}.");
        for n in names(fs, dir)? {
            if *n == *name || n.starts_with(&dotted) {
                remove_if_there(fs, &dir.join(n))?;
            }
        }
        Ok(())
    }

    /// Opens generation `generation`'s Shard with a Replication group, empty, where none is.
    pub(crate) fn open_empty(&self, generation: u64) -> io::Result<Shard> {
        let (fs, root) = (Arc::clone(&self.fs), self.root_of(generation));
        let (at, clock) = ((self.identity, generation), Arc::clone(&self.clock));
        (self.engine.open_replica_generation(fs, &root, at, clock)).map_err(log)
    }

    /// Removes generation `generation`, which is not the selected one: its keyspaces, then its
    /// files, generation 0's every name in the Shard directory but `wal` and the later
    /// generations'. `false`, removing nothing, while it is open.
    pub(crate) fn remove_generation(&self, generation: u64) -> io::Result<bool> {
        match self.engine.remove_generation(self.identity, generation) {
            Err(LogError::AlreadyOpen(_)) => return Ok(false),
            removed => removed.map_err(log)?,
        }
        let fs = &*self.fs;
        // Its keyspaces gone, its files left: the next open removes them (`clean`).
        fs.crash_point("generation.keyspaces_removed").map_err(io)?;
        if generation > 0 {
            remove_tree(fs, &self.root_of(generation))?;
        } else {
            let names = names(fs, &self.root)?;
            for name in names
                .iter()
                .filter(|n| *n != "wal" && !n.starts_with("gen-"))
            {
                remove_tree(fs, &self.root.join(name))?;
            }
        }
        if self.root.is_dir() {
            fs.sync_dir(&self.root).map_err(io)?;
        }
        Ok(true)
    }

    /// The generations held here, by their directories and the Engine's keyspaces.
    pub fn held(&self) -> io::Result<BTreeSet<u64>> {
        let mut held: BTreeSet<u64> = self.engine.generations(self.identity).into_iter().collect();
        for name in names(&*self.fs, &self.root)? {
            match name.strip_prefix("gen-").and_then(|g| g.parse().ok()) {
                Some(g) => held.insert(g),
                None => name != "wal" && held.insert(0),
            };
        }
        Ok(held)
    }

    /// Removes every generation held here but `selected`, but those open, which go as they
    /// close: what a power cut or a stop left of an import never selected, or of the
    /// generation switched from. The generations still held.
    pub(crate) fn clean(&self, selected: u64) -> io::Result<BTreeSet<u64>> {
        for generation in self.held()?.into_iter().filter(|g| *g != selected) {
            self.remove_generation(generation)?;
        }
        self.held()
    }

    /// Its Shard's lock in this process, which every Placement of it shares: a Replica's open,
    /// an import into a generation of it and a generation's removal each hold it in turn. It
    /// counts the Replica's opens, so an import runs only for the Replica opened last.
    pub(crate) fn lock(&self) -> Arc<Mutex<u64>> {
        type Locks = BTreeMap<PathBuf, std::sync::Weak<Mutex<u64>>>;
        static LOCKS: Mutex<Locks> = Mutex::new(BTreeMap::new());
        let mut locks = LOCKS.lock().unwrap_or_else(PoisonError::into_inner);
        locks.retain(|_, lock| lock.strong_count() > 0);
        if let Some(lock) = locks.get(&self.record).and_then(std::sync::Weak::upgrade) {
            return lock;
        }
        let lock = Arc::default();
        locks.insert(self.record.clone(), Arc::downgrade(&lock));
        lock
    }
}

/// Holds `lock`.
pub(crate) fn hold(lock: &Mutex<u64>) -> std::sync::MutexGuard<'_, u64> {
    lock.lock().unwrap_or_else(PoisonError::into_inner)
}

/// A Replica's generations as it runs (RS7): the one its durable selection record names, one it
/// is selecting, kept whatever its record's outcome until the Replica opens next, and the number
/// the next import takes; its Shard's lock ([`Placement::lock`]), with the count of opens it was
/// opened at; whether every wait on a disk blocks the thread (`Syncer::blocking`); and whether
/// the Replica stopped, past which an import into it gives up at its next record.
#[derive(Debug)]
pub(crate) struct Generations {
    pub selected: AtomicU64,
    pub selecting: AtomicU64,
    pub next: AtomicU64,
    pub lock: Arc<Mutex<u64>>,
    pub opened: u64,
    pub blocking: bool,
    pub stopped: Arc<AtomicBool>,
}

impl Generations {
    /// Of a Replica opened as the `opened`th, selecting `selected`, with `held` on disk.
    pub fn of(
        (lock, opened): (Arc<Mutex<u64>>, u64),
        selected: u64,
        held: &BTreeSet<u64>,
        blocking: bool,
    ) -> Self {
        let last = held.last().copied().unwrap_or(0).max(selected);
        Self {
            selected: AtomicU64::new(selected),
            selecting: AtomicU64::new(selected),
            next: AtomicU64::new(last + 1),
            lock,
            opened,
            blocking,
            stopped: Arc::default(),
        }
    }

    fn kept(&self, generation: u64) -> bool {
        let at = |a: &AtomicU64| a.load(Ordering::SeqCst) == generation;
        at(&self.selected) || at(&self.selecting)
    }
}

/// Has `shard`, generation `generation` of `placement`, removed once it closes unless
/// `generations` keeps it: the generation switched from, once its last reader, builder, transfer
/// and database handle went, and an import never installed (RS7). Off the runtime's threads,
/// whichever drops its last handle: the removal waits for the Shard's lock, which an import holds
/// throughout, and syncs directories. Not once the Replica opened again: its open removed it, or
/// removes it at the next.
pub(crate) fn release_on_close(
    shard: &Shard,
    placement: &Arc<Placement>,
    generations: &Arc<Generations>,
) {
    let generation = shard.generation();
    let (placement, generations) = (Arc::clone(placement), Arc::clone(generations));
    shard.on_close(move || {
        if generations.kept(generation) {
            return;
        }
        off_runtime(generations.blocking, move || {
            let opens = hold(&generations.lock);
            if *opens != generations.opened {
                return;
            }
            // Not fatal: what is left is removed as the Replica opens next.
            match placement.remove_generation(generation) {
                Ok(_) => tracing::info!(generation, "Replica generation released"),
                Err(error) => {
                    tracing::warn!(%error, generation, "Replica generation not released")
                }
            }
        });
    });
}

/// Runs `f`, which waits on a disk, a lock or a thread, off the runtime's threads, whichever
/// thread drops what holds it; inline off any runtime, or where every wait on a disk blocks the
/// thread (`Syncer::blocking`), a seed's harness on one.
fn off_runtime(blocking: bool, f: impl FnOnce() + Send + 'static) {
    match tokio::runtime::Handle::try_current() {
        Ok(runtime) if !blocking => drop(runtime.spawn_blocking(f)),
        _ => f(),
    }
}

/// One record of `kind` holding `payload`.
fn record(kind: u8, payload: &[u8]) -> Vec<u8> {
    let len = 1 + payload.len() as u32;
    let mut out = Vec::with_capacity(RECORD_HEAD + len as usize);
    out.extend_from_slice(&len.to_le_bytes());
    out.extend_from_slice(&[0; 4]);
    out.push(kind);
    out.extend_from_slice(payload);
    let crc = crc32c::crc32c_append(crc32c::crc32c(&len.to_le_bytes()), &out[RECORD_HEAD..]);
    out[4..RECORD_HEAD].copy_from_slice(&crc.to_le_bytes());
    out
}

/// A record of `len` bytes after its head is refused past [`MAX_RECORD`].
fn within_max(len: usize) -> io::Result<()> {
    if RECORD_HEAD + len > MAX_RECORD {
        return Err(invalid(format!(
            "a record of {len} bytes, past the largest a transfer holds, {MAX_RECORD}"
        )));
    }
    Ok(())
}

/// The kind and payload of the record `bytes` holds whole, with a valid checksum.
fn parse(bytes: &[u8]) -> io::Result<(u8, &[u8])> {
    within_max(bytes.len().saturating_sub(RECORD_HEAD))?;
    let head = bytes
        .get(..RECORD_HEAD)
        .ok_or_else(|| invalid("a record shorter than its head"))?;
    let len = u32::from_le_bytes(head[..4].try_into().unwrap()) as usize;
    let crc = u32::from_le_bytes(head[4..].try_into().unwrap());
    let body = &bytes[RECORD_HEAD..];
    if body.len() != len || len == 0 {
        return Err(invalid(format!(
            "a record of {} bytes where its head says {len}",
            body.len()
        )));
    }
    if crc32c::crc32c_append(crc32c::crc32c(&head[..4]), body) != crc {
        return Err(invalid("a record fails its checksum"));
    }
    Ok((body[0], &body[1..]))
}

/// What a transfer starts with.
#[derive(Serialize, Deserialize)]
struct Head {
    version: u32,
    meta: SnapshotMetaOf<Types>,
    #[serde(with = "crate::group::bytes")]
    manifest: Vec<u8>,
    through: u64,
}

fn u64_at(bytes: &[u8], at: usize) -> Option<u64> {
    Some(u64::from_le_bytes(bytes.get(at..at + 8)?.try_into().ok()?))
}

/// A HEAD record's, checked: of this format's version, its Manifest's Replication checkpoint at
/// its meta's entry and at its own last Seq, where the copy's log ends, so a copy opens at the
/// checkpoint (RS6). Where a transfer's checks begin: from another Node, nothing is trusted.
fn check_head(payload: &[u8]) -> io::Result<(Head, Manifest)> {
    let head: Head = ciborium::from_reader(payload)
        .map_err(|e| invalid(format!("HEAD does not decode: {e}")))?;
    if head.version != VERSION {
        return Err(invalid(format!(
            "a Shard snapshot of format version {}, which this build cannot read",
            head.version
        )));
    }
    let manifest = Manifest::decode(&head.manifest).map_err(invalid)?;
    let checkpoint = manifest.replication_checkpoint().map_err(invalid)?;
    let at = checkpoint.as_ref().map(|c| (c.entry, c.seq));
    let entry = head.meta.last_log_id.map(|l| crate::group::entry_id(&l));
    if entry.is_none() || at != Some((entry, head.through)) {
        return Err(invalid(format!(
            "a Shard snapshot at entry {entry:?}, its log through Seq {}, whose Manifest holds \
             the Replication checkpoint at {at:?}",
            head.through
        )));
    }
    Ok((head, manifest))
}

/// The files a transfer's Manifest names, each to come once and whole: of the length its FILE
/// record says, which for a Pack's log must be the one the Manifest records (RS6).
///
/// shortcut: the Manifest records the length of a Pack's log alone, and the CRC of a Codebook
/// alone, which the Engine checks as it loads one; every other file is taken at the length its
/// FILE record says, each record's CRC32C checked, as a Move's bootstrap takes them (MV1).
/// Record each file's length and CRC in the Manifest, a change to its encoding in
/// `thoth-format` with its compatibility fixtures, with the hardening (thoth-ng-5eyq.26).
struct Files {
    /// Those not come yet, with the length the Manifest records, if it does.
    left: BTreeMap<String, Option<u64>>,
    /// The one coming: its path, its length and its bytes come so far.
    current: Option<(String, u64, u64)>,
}

impl Files {
    fn of(m: &Manifest) -> Self {
        let mut left: BTreeMap<String, Option<u64>> = m.files().map(|f| (f, None)).collect();
        for p in &m.packs {
            // As `Manifest::files` names a Pack's log.
            let log = format!("docs/segments/doc-{:06}.pack", p.pack_id);
            if let Some(len) = left.get_mut(&log) {
                *len = Some(p.bytes);
            }
        }
        Self {
            left,
            current: None,
        }
    }

    /// A FILE record's: `rel` comes, `len` bytes, once the one before came whole.
    fn begin(&mut self, rel: &str, len: u64) -> io::Result<()> {
        self.ended()?;
        // From another Node: only a file the Manifest names, under the Shard directory.
        let under = Path::new(rel)
            .components()
            .all(|c| matches!(c, Component::Normal(_)));
        let Some(want) = self.left.remove(rel).filter(|_| under) else {
            return Err(invalid(format!(
                "a file {rel:?} the Manifest does not name, or that came already"
            )));
        };
        if want.is_some_and(|w| w != len) {
            return Err(invalid(format!(
                "{rel}: {len} bytes, where the Manifest records {want:?}"
            )));
        }
        self.current = Some((rel.to_owned(), len, 0));
        Ok(())
    }

    /// A DATA record's `n` bytes, of the file coming.
    fn data(&mut self, n: u64) -> io::Result<()> {
        let Some((rel, len, came)) = &mut self.current else {
            return Err(invalid("a DATA record outside a file"));
        };
        *came += n;
        if *came > *len {
            return Err(invalid(format!("{rel}: more bytes than its {len}")));
        }
        Ok(())
    }

    /// The file coming, if any, came whole.
    fn ended(&mut self) -> io::Result<()> {
        match self.current.take() {
            Some((rel, len, came)) if came != len => {
                Err(invalid(format!("{rel}: {came} bytes of its {len}")))
            }
            _ => Ok(()),
        }
    }

    /// Every file came whole.
    fn all(&mut self) -> io::Result<()> {
        self.ended()?;
        match self.left.keys().next() {
            Some(rel) => Err(invalid(format!("the Manifest's file {rel} never came"))),
            None => Ok(()),
        }
    }
}

/// A FILE record's length and path.
fn file_of(payload: &[u8]) -> io::Result<(u64, &str)> {
    let len = u64_at(payload, 0).ok_or_else(|| invalid("a FILE record without a length"))?;
    let rel =
        std::str::from_utf8(&payload[8..]).map_err(|_| invalid("a file's path is not UTF-8"))?;
    Ok((len, rel))
}

/// A Shard snapshot's data, as openraft carries it from the Replica that captured it to the one
/// that installs it.
pub struct ShardSnapshot(Inner);

enum Inner {
    /// What a snapshot build gives openraft, which keeps only its meta: the durable Replication
    /// checkpoint covers it.
    Built,
    /// Captured on this Replica.
    Captured(Box<Captured>),
    /// Received whole and checked, imported into a Replica generation of its own and opened
    /// there at its Replication checkpoint, with its Node's handles over it made: what the state
    /// machine's install selects.
    Imported(Arc<Shard>, Prepared),
}

/// The entries of the Shard snapshots a Replica captured and has not dropped, by their pins'
/// holders: while one is in transfer, its Replica's snapshot builds wait rather than let openraft
/// purge past it (RS5), or the Replica installing it would be behind the purge again.
#[derive(Default)]
pub(crate) struct Transfers(Mutex<BTreeMap<String, u64>>);

impl Transfers {
    fn lock(&self) -> std::sync::MutexGuard<'_, BTreeMap<String, u64>> {
        self.0.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// The entry of the oldest one.
    pub(crate) fn oldest(&self) -> Option<u64> {
        self.lock().values().min().copied()
    }
}

/// A Shard's export, under a retention pin released once it is dropped (RS6), and counted in its
/// Replica's [`Transfers`] until then.
struct Captured {
    shard: Arc<Shard>,
    holder: String,
    export: ShardExport,
    fs: Arc<dyn Fs>,
    root: PathBuf,
    head: Vec<u8>,
    transfers: Arc<Transfers>,
    /// Every wait on a disk blocks the thread (`Syncer::blocking`).
    blocking: bool,
    /// The capture's time: the export's, its manifest published.
    took: Duration,
}

impl Drop for Captured {
    fn drop(&mut self) {
        self.transfers.lock().remove(&self.holder);
        let (shard, holder) = (Arc::clone(&self.shard), std::mem::take(&mut self.holder));
        let release = move || {
            // Not fatal: a pin left behind is released when the Replica opens next.
            if let Err(error) = shard.release_retention_pin(&holder) {
                tracing::warn!(%error, holder, "Shard snapshot: its pin not released");
            }
        };
        // It publishes a manifest and syncs it.
        off_runtime(self.blocking, release);
    }
}

/// A Node's handles over a Replica generation imported, made before it is selected, waiting to
/// be put in place once it is ([`crate::group::Published`]); dropped off the runtime if never,
/// as they stop threads of their own.
struct Prepared {
    publish: Option<Publish>,
    blocking: bool,
}

impl Drop for Prepared {
    fn drop(&mut self) {
        if let Some(publish) = self.publish.take() {
            off_runtime(self.blocking, move || drop(publish));
        }
    }
}

static NEXT_HOLDER: AtomicU64 = AtomicU64::new(0);

impl ShardSnapshot {
    pub(crate) fn built() -> Self {
        Self(Inner::Built)
    }

    /// Captures `shard`, a Replica's at `placement`, whose live Replication checkpoint `meta`
    /// describes: its export, under a retention pin of a holder of its own, counted in
    /// `transfers` until it is dropped. The export's Manifest must hold that checkpoint, at its
    /// last Seq: no apply is in flight.
    pub(crate) fn capture(
        shard: Arc<Shard>,
        placement: &Placement,
        meta: SnapshotMetaOf<Types>,
        transfers: &Arc<Transfers>,
        blocking: bool,
    ) -> io::Result<Self> {
        let started = Instant::now();
        let holder = format!(
            "{PIN_HOLDER}{}",
            NEXT_HOLDER.fetch_add(1, Ordering::Relaxed)
        );
        let entry = meta.last_log_id.map_or(0, |l| l.index);
        transfers.lock().insert(holder.clone(), entry);
        let export = match shard.export(&holder) {
            Ok(export) => export,
            Err(e) => {
                transfers.lock().remove(&holder);
                return Err(log(e));
            }
        };
        // Its files are its Replica generation's (RS7).
        let root = placement.root_of(shard.generation());
        let mut captured = Captured {
            shard,
            holder,
            export,
            fs: Arc::clone(&placement.fs),
            root,
            head: Vec::new(),
            transfers: Arc::clone(transfers),
            blocking,
            took: Duration::ZERO,
        };
        let m = captured.export.manifest();
        let checkpoint = m.replication_checkpoint().map_err(invalid)?;
        let at = checkpoint.as_ref().map(|c| (c.entry, c.seq));
        let want = meta.last_log_id.map(|l| crate::group::entry_id(&l));
        if at != Some((want, captured.export.through())) {
            return Err(io::Error::other(format!(
                "a Shard snapshot at entry {want:?}, Seq {}, whose Manifest holds the \
                 Replication checkpoint at {at:?}",
                captured.export.through()
            )));
        }
        let head = Head {
            version: VERSION,
            meta,
            manifest: m.encode(),
            through: captured.export.through(),
        };
        let mut bytes = Vec::new();
        ciborium::into_writer(&head, &mut bytes).map_err(io::Error::other)?;
        captured.head = record(HEAD, &bytes);
        captured.took = started.elapsed();
        Ok(Self(Inner::Captured(Box::new(captured))))
    }

    /// How long the capture of a snapshot captured here took: its export, the manifest that pins
    /// it published.
    pub fn capture_time(&self) -> Option<Duration> {
        match &self.0 {
            Inner::Captured(c) => Some(c.took),
            _ => None,
        }
    }

    /// The records a transfer sends, each whole, in order, read as they are taken: a snapshot
    /// captured on this Replica only.
    pub fn records(&self) -> io::Result<Records<'_>> {
        let Inner::Captured(c) = &self.0 else {
            return Err(io::Error::other(
                "only a Shard snapshot captured here is sent",
            ));
        };
        Ok(Records {
            c,
            stage: Stage::Head,
            count: 0,
        })
    }

    /// The Replication checkpoint of a snapshot captured here, which its Manifest holds.
    pub fn checkpoint(&self) -> Option<ReplicationCheckpoint> {
        match &self.0 {
            Inner::Captured(c) => c.export.manifest().replication_checkpoint().ok().flatten(),
            _ => None,
        }
    }

    /// The retention pin's holder of a snapshot captured here.
    pub fn holder(&self) -> Option<&str> {
        match &self.0 {
            Inner::Captured(c) => Some(&c.holder),
            _ => None,
        }
    }

    /// The Shard of a snapshot received and imported, open in its Replica generation.
    pub(crate) fn imported(&self) -> io::Result<&Arc<Shard>> {
        match &self.0 {
            Inner::Imported(shard, _) => Ok(shard),
            _ => Err(io::Error::other(
                "a Shard snapshot not received is not installed",
            )),
        }
    }

    /// What puts its Node's handles over the generation imported in place, once.
    pub(crate) fn publish(&mut self) -> Option<Publish> {
        match &mut self.0 {
            Inner::Imported(_, prepared) => prepared.publish.take(),
            _ => None,
        }
    }
}

/// A transfer's records ([`ShardSnapshot::records`]).
pub struct Records<'a> {
    c: &'a Captured,
    stage: Stage,
    /// Those taken.
    count: u64,
}

enum Stage {
    Head,
    /// The directory of that number in [`Directory::ALL`], past the key last sent.
    Directory(usize, Option<Vec<u8>>),
    /// The files left, last first, and the one being sent with the bytes sent of it.
    Files(Vec<String>, Option<(Box<dyn FsFile>, u64)>),
    /// The next Seq to send.
    Frames(u64),
    End,
    Done,
}

impl Records<'_> {
    fn step(&mut self) -> io::Result<Option<Vec<u8>>> {
        let (export, through) = (&self.c.export, self.c.export.through());
        loop {
            match &mut self.stage {
                Stage::Head => {
                    self.stage = Stage::Directory(0, None);
                    return Ok(Some(self.c.head.clone()));
                }
                Stage::Directory(i, after) => {
                    let Some(&directory) = Directory::ALL.get(*i) else {
                        let mut files: Vec<String> = export.manifest().files().collect();
                        files.reverse();
                        self.stage = Stage::Files(files, None);
                        continue;
                    };
                    let (mut payload, mut last) = (vec![*i as u8], None);
                    for kv in export.scan(directory, after.as_deref()) {
                        let (k, v) = kv.map_err(log)?;
                        let (k, v) = (k.as_ref(), v.as_ref());
                        payload.extend_from_slice(&(k.len() as u32).to_le_bytes());
                        payload.extend_from_slice(k);
                        payload.extend_from_slice(&(v.len() as u32).to_le_bytes());
                        payload.extend_from_slice(v);
                        last = Some(k.to_vec());
                        if payload.len() >= CHUNK {
                            break;
                        }
                    }
                    match last {
                        None => self.stage = Stage::Directory(*i + 1, None),
                        Some(k) => {
                            *after = Some(k);
                            return Ok(Some(record(DIRECTORY, &payload)));
                        }
                    }
                }
                Stage::Files(files, current) => {
                    if let Some((file, at)) = current {
                        let left = file.len() - *at;
                        if left > 0 {
                            let mut data = vec![0; left.min(CHUNK as u64) as usize];
                            file.read_at(*at, &mut data).map_err(io)?;
                            *at += data.len() as u64;
                            return Ok(Some(record(DATA, &data)));
                        }
                        *current = None;
                    }
                    let Some(rel) = files.pop() else {
                        let from = export.manifest().canonical_checkpoint() + 1;
                        self.stage = Stage::Frames(from);
                        continue;
                    };
                    let file = self.c.fs.open(&self.c.root.join(&rel)).map_err(io)?;
                    let mut payload = file.len().to_le_bytes().to_vec();
                    payload.extend_from_slice(rel.as_bytes());
                    *current = Some((file, 0));
                    return Ok(Some(record(FILE, &payload)));
                }
                Stage::Frames(next) => {
                    if *next > through {
                        self.stage = Stage::End;
                        continue;
                    }
                    let frames = (self.c.shard.ship_frames(*next, CHUNK as u64)).map_err(log)?;
                    let mut at = 0;
                    while at < frames.len() {
                        let (r, len) = LogRecord::decode(&frames[at..]).map_err(invalid_frame)?;
                        if r.seq > through {
                            break;
                        }
                        (*next, at) = (r.seq + 1, at + len);
                    }
                    if at == 0 {
                        return Err(io::Error::other(format!(
                            "no frame at Seq {next} of the Shard snapshot's, through {through}"
                        )));
                    }
                    return Ok(Some(record(FRAMES, &frames[..at])));
                }
                Stage::End => {
                    self.stage = Stage::Done;
                    return Ok(Some(record(END, &self.count.to_le_bytes())));
                }
                Stage::Done => return Ok(None),
            }
        }
    }
}

fn invalid_frame(e: impl std::fmt::Display) -> io::Error {
    invalid(format!("a frame does not decode: {e}"))
}

impl Iterator for Records<'_> {
    type Item = io::Result<Vec<u8>>;

    fn next(&mut self) -> Option<Self::Item> {
        let next = self.step();
        match &next {
            Ok(Some(_)) => self.count += 1,
            Ok(None) => {}
            // No record after one that failed.
            Err(_) => self.stage = Stage::Done,
        }
        next.transpose()
    }
}

/// The receiving end of a transfer: it checks each record as it comes and stages it in a file,
/// then imports it into a new Replica generation once END came ([`Self::finish`]).
///
/// shortcut: the whole snapshot is staged before it is imported, so the receiver's disk holds
/// the Shard's bytes twice meanwhile, beside the generation its Replica serves; stream the
/// records into the import, which takes a whole staged file (`Engine::import_generation`), with
/// the hardening (thoth-ng-5eyq.26).
pub struct Receiver {
    staged: StagedFile,
    file: Box<dyn FsFile>,
    meta: Option<SnapshotMetaOf<Types>>,
    count: u64,
    ended: bool,
    /// The Manifest's, once HEAD came.
    files: Option<Files>,
    /// The Replica it imports into, while it runs: a transfer holds no Engine.
    target: Option<WeakTarget>,
}

/// A [`Target`] that keeps neither its Placement nor its generations alive.
type WeakTarget = (
    std::sync::Weak<Placement>,
    std::sync::Weak<Generations>,
    bool,
    Option<Published>,
);

/// The Replica a transfer is imported into: where it keeps its generations, which it runs,
/// whether every wait on a disk blocks the thread (`Syncer::blocking`), and what its Node puts
/// over a generation it installs.
#[derive(Clone)]
pub(crate) struct Target {
    pub placement: Arc<Placement>,
    pub generations: Arc<Generations>,
    pub blocking: bool,
    pub published: Option<Published>,
}

impl Receiver {
    /// Stages a transfer at `path`, in place of any earlier one.
    pub fn create(fs: Arc<dyn Fs>, path: &Path) -> io::Result<Self> {
        remove_if_there(&*fs, path)?;
        if let Some(dir) = path.parent() {
            fs.create_dir_all(dir).map_err(io)?;
        }
        let file = fs.create(path).map_err(io)?;
        Ok(Self {
            staged: StagedFile {
                fs,
                path: path.to_owned(),
            },
            file,
            meta: None,
            count: 0,
            ended: false,
            files: None,
            target: None,
        })
    }

    /// Imports into `target` once whole, if it still runs then.
    pub(crate) fn into_replica(mut self, target: &Target) -> Self {
        let (placement, generations) = (&target.placement, &target.generations);
        let weak = (Arc::downgrade(placement), Arc::downgrade(generations));
        self.target = Some((weak.0, weak.1, target.blocking, target.published.clone()));
        self
    }

    /// Takes the transfer's next record, sent whole. Refused if it is damaged, past
    /// [`MAX_RECORD`] or out of place: HEAD first and once, checked ([`check_head`]), then each
    /// file the Manifest names once and whole, at the length its record and the Manifest say,
    /// every one before the frames, and END last, counting those before it. A staging disk
    /// that runs out refuses it too.
    pub fn receive(&mut self, bytes: &[u8]) -> io::Result<()> {
        let (kind, payload) = parse(bytes)?;
        let first = self.count == 0;
        // Staged here, then imported beside: twice what comes, before it comes.
        let (fs, at) = (
            &*self.staged.fs,
            self.staged.path.parent().unwrap_or(Path::new("/")),
        );
        match kind {
            _ if self.ended => return Err(invalid("a record past END")),
            HEAD if first => {
                let (head, manifest) = check_head(payload)?;
                room(
                    fs,
                    at,
                    2 * manifest.packs.iter().map(|p| p.bytes).sum::<u64>(),
                )?;
                self.files = Some(Files::of(&manifest));
                self.meta = Some(head.meta);
            }
            _ if first => return Err(invalid(format!("a record of kind {kind} before HEAD"))),
            DIRECTORY => {}
            FILE => {
                let (len, rel) = file_of(payload)?;
                room(fs, at, 2 * len)?;
                self.files().begin(rel, len)?;
            }
            DATA => self.files().data(payload.len() as u64)?,
            FRAMES => self.files().all()?,
            END => {
                self.files().all()?;
                if u64_at(payload, 0) != Some(self.count) {
                    return Err(invalid(format!(
                        "END counts {:?} records before it, where {} came",
                        u64_at(payload, 0),
                        self.count
                    )));
                }
                self.ended = true;
            }
            _ => return Err(invalid(format!("a record of kind {kind}"))),
        }
        self.file.append(bytes).map_err(io)?;
        self.count += 1;
        Ok(())
    }

    /// The Manifest's files: set once HEAD came, before any other record is taken.
    fn files(&mut self) -> &mut Files {
        self.files.as_mut().expect("HEAD came first")
    }

    /// The snapshot received, imported into a new Replica generation of the receiving Replica
    /// and opened there at its Replication checkpoint ([`import`]), its Node's handles over it
    /// made ([`Published`]), for openraft to install; refused if the transfer stopped before END,
    /// if the import fails, its disk full among them, or if the handles cannot be made: the
    /// generation is removed, and the Replica serves the one it served, with openraft to send
    /// the snapshot again (RS7). The staged file goes either way.
    pub async fn finish(self) -> io::Result<(SnapshotMetaOf<Types>, ShardSnapshot)> {
        let Self {
            staged,
            file,
            meta,
            count,
            ended,
            target,
            ..
        } = self;
        let bytes = file.len();
        drop(file);
        let (Some(meta), true) = (meta, ended) else {
            return Err(invalid(format!(
                "the transfer stopped after {count} records, before END"
            )));
        };
        let (placement, generations, blocking, published) =
            target.ok_or_else(|| io::Error::other("no Replica to import into"))?;
        let (placement, generations) = (placement.upgrade(), generations.upgrade());
        let (Some(placement), Some(generations)) = (placement, generations) else {
            return Err(io::Error::other("the receiving Replica stopped"));
        };
        let target = Target {
            placement,
            generations,
            blocking,
            published,
        };
        let at = meta.clone();
        let imported = crate::group::on_disk(blocking, move || {
            let (generations, placement) = (&target.generations, &target.placement);
            let opens = hold(&generations.lock);
            let imported = match *opens == generations.opened {
                true => room(&*placement.fs, &placement.root, bytes)
                    .and_then(|()| import(&target, &*staged.fs, &staged.path, &at)),
                false => Err(io::Error::other("the receiving Replica started again")),
            };
            drop(opens);
            // Imported, or to be sent again: what was staged is not read again.
            drop(staged);
            let shard = imported?;
            // Made before the generation is selected, so one not made refuses the transfer; the
            // Shard dropped with it removes the generation (`release_on_close`).
            let publish = match &target.published {
                Some(made) => Some(made(&shard).inspect_err(|e| {
                    tracing::warn!(error = %e, generation = shard.generation(), "Shard snapshot: its Node's handles over its import not made, the Replica serves the generation it served");
                })?),
                None => None,
            };
            io::Result::Ok((shard, Prepared { publish, blocking }))
        });
        let (shard, prepared) = imported.await?;
        Ok((meta, ShardSnapshot(Inner::Imported(shard, prepared))))
    }
}

/// The file a transfer is staged in, removed once the transfer is imported, refused or dropped.
struct StagedFile {
    fs: Arc<dyn Fs>,
    path: PathBuf,
}

impl Drop for StagedFile {
    fn drop(&mut self) {
        let _ = remove_if_there(&*self.fs, &self.path);
    }
}

/// A staged transfer, read back record by record, each checked again, until its receiving
/// Replica stops: its Node's planned stop does not wait an import out (thoth-ng-5eyq.68).
struct Staged {
    file: Box<dyn FsFile>,
    at: u64,
    peeked: Option<(u8, Vec<u8>)>,
    count: u64,
    stopped: Arc<AtomicBool>,
}

impl Staged {
    fn next(&mut self) -> io::Result<Option<(u8, Vec<u8>)>> {
        if self.stopped.load(Ordering::SeqCst) {
            return Err(io::Error::other("the receiving Replica stopped"));
        }
        if let Some(peeked) = self.peeked.take() {
            return Ok(Some(peeked));
        }
        if self.at == self.file.len() {
            return Ok(None);
        }
        let mut head = [0; RECORD_HEAD];
        self.file.read_at(self.at, &mut head).map_err(io)?;
        let len = u32::from_le_bytes(head[..4].try_into().unwrap()) as usize;
        within_max(len)?;
        let mut bytes = vec![0; RECORD_HEAD + len];
        self.file.read_at(self.at, &mut bytes).map_err(io)?;
        let (kind, payload) = parse(&bytes)?;
        let payload = payload.to_vec();
        self.at += bytes.len() as u64;
        self.count += 1;
        Ok(Some((kind, payload)))
    }

    fn peek(&mut self) -> io::Result<Option<&(u8, Vec<u8>)>> {
        if self.peeked.is_none() {
            self.peeked = self.next()?;
        }
        Ok(self.peeked.as_ref())
    }

    /// The next record, which must be of `kind`.
    fn expect(&mut self, kind: u8) -> io::Result<Vec<u8>> {
        match self.next()? {
            Some((k, payload)) if k == kind => Ok(payload),
            other => Err(invalid(format!(
                "a record of kind {:?} where one of kind {kind} comes",
                other.map(|o| o.0)
            ))),
        }
    }
}

/// The entries of the records of directory `i`, those that come next: the first error ends them.
fn entries(
    staged: &mut Staged,
    i: u8,
) -> impl Iterator<Item = Result<(Vec<u8>, Vec<u8>), LogError>> + '_ {
    let mut held: VecDeque<(Vec<u8>, Vec<u8>)> = VecDeque::new();
    let mut failed = false;
    std::iter::from_fn(move || loop {
        if failed {
            return None;
        }
        if let Some(kv) = held.pop_front() {
            return Some(Ok(kv));
        }
        let next = staged
            .peek()
            .map(|p| p.is_some_and(|(k, p)| *k == DIRECTORY && p.first() == Some(&i)));
        match next {
            Ok(true) => {}
            Ok(false) => return None,
            Err(e) => {
                failed = true;
                return Some(Err(refused(e)));
            }
        }
        let payload = match staged.next() {
            Ok(Some((_, payload))) => payload,
            Ok(None) => return None,
            Err(e) => {
                failed = true;
                return Some(Err(refused(e)));
            }
        };
        match split_entries(&payload[1..]) {
            Some(kvs) => held.extend(kvs),
            None => {
                failed = true;
                return Some(Err(refused(invalid(
                    "a DIRECTORY record's entries do not parse",
                ))));
            }
        }
    })
}

fn split_entries(mut bytes: &[u8]) -> Option<Vec<(Vec<u8>, Vec<u8>)>> {
    let mut out = Vec::new();
    let take = |bytes: &mut &[u8]| -> Option<Vec<u8>> {
        let len = u32::from_le_bytes(bytes.get(..4)?.try_into().ok()?) as usize;
        let value = bytes.get(4..4 + len)?.to_vec();
        *bytes = &bytes[4 + len..];
        Some(value)
    };
    while !bytes.is_empty() {
        let k = take(&mut bytes)?;
        out.push((k, take(&mut bytes)?));
    }
    Some(out)
}

fn refused(e: io::Error) -> LogError {
    LogError::Inconsistent {
        path: PathBuf::from("a Shard snapshot"),
        reason: e.to_string(),
    }
}

/// The log records of the FRAMES records that come next, then END, checked: it must count every
/// record before it, and be the last.
fn frames(staged: &mut Staged) -> impl Iterator<Item = Result<LogRecord, LogError>> + '_ {
    let (mut held, mut done) = (VecDeque::new(), false);
    std::iter::from_fn(move || loop {
        if let Some(r) = held.pop_front() {
            return Some(Ok(r));
        }
        if done {
            return None;
        }
        let next = match staged.next() {
            Ok(Some(next)) => next,
            Ok(None) => {
                done = true;
                return Some(Err(refused(invalid("the Shard snapshot ends before END"))));
            }
            Err(e) => {
                done = true;
                return Some(Err(refused(e)));
            }
        };
        match next {
            (FRAMES, payload) => {
                let mut at = 0;
                while at < payload.len() {
                    match LogRecord::decode(&payload[at..]) {
                        Ok((r, len)) => (held.push_back(r), at += len),
                        Err(e) => {
                            done = true;
                            return Some(Err(refused(invalid_frame(e))));
                        }
                    };
                }
            }
            (END, payload) => {
                done = true;
                let before = staged.count - 1;
                if u64_at(&payload, 0) != Some(before) || !matches!(staged.peek(), Ok(None)) {
                    let what = format!("END is not the last of {before} records");
                    return Some(Err(refused(invalid(what))));
                }
            }
            (kind, _) => {
                done = true;
                let what = format!("a record of kind {kind} among the frames");
                return Some(Err(refused(invalid(what))));
            }
        }
    })
}

/// Imports the Shard snapshot staged at `path`, as `meta` describes it, into a new Replica
/// generation of `target` beside the one it serves, and opens it there, its removal once it
/// closes unselected arranged ([`release_on_close`]). Anything that fails removes the
/// generation (RS7).
fn import(
    target: &Target,
    staged_fs: &dyn Fs,
    path: &Path,
    meta: &SnapshotMetaOf<Types>,
) -> io::Result<Arc<Shard>> {
    let (placement, generations) = (&target.placement, &target.generations);
    let generation = generations.next.fetch_add(1, Ordering::SeqCst);
    let staged = (path, Arc::clone(&generations.stopped));
    match import_into(placement, generation, staged_fs, staged, meta) {
        Ok(shard) => {
            let shard = Arc::new(shard);
            release_on_close(&shard, placement, generations);
            Ok(shard)
        }
        Err(e) => {
            tracing::warn!(error = %e, generation, "Shard snapshot: its import is refused, the Replica serves the generation it served");
            if let Err(error) = placement.remove_generation(generation) {
                tracing::warn!(%error, generation, "Shard snapshot: a refused import not removed");
            }
            Err(e)
        }
    }
}

/// Imports the Shard snapshot staged at `path` into generation `generation` of `placement`, its
/// directory and keyspaces its own, as the snapshot `meta` describes, and opens it: the
/// Manifest's Replication checkpoint, at `meta`'s entry, is its durable one, so a reopen starts
/// there and expires Op ids as the Replica that captured it did (RS4, RS6). The staged records
/// are checked again as they were received, and the Shard opened must be at that checkpoint, its
/// Applied position its entry with nothing to recover: anything amiss refuses it, and so does
/// the Replica's stop (`stopped`), at the next record read.
fn import_into(
    placement: &Placement,
    generation: u64,
    staged_fs: &dyn Fs,
    (path, stopped): (&Path, Arc<AtomicBool>),
    meta: &SnapshotMetaOf<Types>,
) -> io::Result<Shard> {
    let file = staged_fs.open(path).map_err(io)?;
    let mut staged = Staged {
        file,
        at: 0,
        peeked: None,
        count: 0,
        stopped,
    };
    let (head, manifest) = check_head(&staged.expect(HEAD)?)?;
    if &head.meta != meta {
        return Err(invalid(format!(
            "a Shard snapshot at {:?}, not the one openraft installs, at {:?}",
            head.meta.last_log_id, meta.last_log_id
        )));
    }
    let identity = ShardIdentity {
        tenant_id: manifest.tenant_id,
        collection_id: manifest.collection_id,
        shard_id: manifest.shard_id,
    };
    if identity != placement.identity {
        return Err(invalid(format!(
            "a Shard snapshot of {identity:?}, installed for {:?}",
            placement.identity
        )));
    }
    // Checked by `check_head`: the checkpoint's entry is the meta's, its Seq the log's last.
    let entry = meta.last_log_id.map(|l| crate::group::entry_id(&l));
    let mut files = Files::of(&manifest);
    let (fs, root) = (&placement.fs, &placement.root_of(generation));
    let mut import = (placement.engine)
        .import_generation(Arc::clone(fs), root, manifest, head.through, generation)
        .map_err(log)?;
    for (i, &directory) in Directory::ALL.iter().enumerate() {
        import
            .load_directory(directory, entries(&mut staged, i as u8))
            .map_err(log)?;
    }
    while staged.peek()?.is_some_and(|(k, _)| *k == FILE) {
        let payload = staged.expect(FILE)?;
        let (len, rel) = file_of(&payload)?;
        files.begin(rel, len)?;
        let path = root.join(rel);
        if let Some(dir) = path.parent() {
            fs.create_dir_all(dir).map_err(io)?;
        }
        let mut file = fs.create(&path).map_err(io)?;
        let mut left = len;
        while left > 0 {
            let data = staged.expect(DATA)?;
            files.data(data.len() as u64)?;
            file.append(&data).map_err(io)?;
            left -= data.len() as u64;
        }
    }
    files.all()?;
    import.finish(frames(&mut staged)).map_err(log)?;
    // Past its last record read, the Replica's stop no longer refuses the import: should the
    // Raft's install select the generation before its control channel closes, the Replica
    // serves it from its next open, a whole generation its selection record names (RS7).
    let (at, clock) = (
        (placement.identity, generation),
        Arc::clone(&placement.clock),
    );
    let shard = (placement.engine)
        .open_replica_generation(Arc::clone(fs), root, at, clock)
        .map_err(log)?;
    let at = Reopened {
        cut: entry,
        position: entry,
        membership_known: true,
    };
    let opened = (
        shard.reopened(),
        shard.replication_checkpoint().map(|c| c.seq),
    );
    if opened != (Some(at), Some(head.through)) {
        return Err(invalid(format!(
            "a Shard snapshot at {at:?}, Seq {}, whose import opened at {opened:?}",
            head.through
        )));
    }
    Ok(shard)
}

/// Releases every Shard snapshot's retention pin `shard` holds: those a Replica stopped or cut
/// off power in a transfer left (RS6).
pub(crate) fn release_pins(shard: &Shard) -> io::Result<()> {
    for pin in shard.retention_pins() {
        if pin.holder.starts_with(PIN_HOLDER) {
            shard.release_retention_pin(&pin.holder).map_err(log)?;
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A record damaged anywhere fails its checksum; one cut short or with bytes past it fails
    /// its length.
    #[test]
    fn a_record_damaged_cut_short_or_run_on_is_refused() {
        let r = record(DATA, b"some bytes of a file");
        assert_eq!(parse(&r).unwrap(), (DATA, &b"some bytes of a file"[..]));
        for i in 0..r.len() {
            let mut damaged = r.clone();
            damaged[i] ^= 0x10;
            assert!(parse(&damaged).is_err(), "byte {i} damaged");
        }
        assert!(parse(&r[..r.len() - 1]).is_err());
        assert!(parse(&[&r[..], b"x"].concat()).is_err());
    }

    /// A record past the largest a transfer holds is refused by name, as it is received and as a
    /// staged one is read back, before anything is allocated for the length its head claims.
    #[test]
    fn a_record_past_the_largest_is_refused_before_it_is_read() {
        let fs: Arc<dyn Fs> = Arc::new(thoth_engine::fs::RealFs);
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("staged");
        let mut receiver = Receiver::create(Arc::clone(&fs), &path).unwrap();
        let long = record(DATA, &vec![7; MAX_RECORD]);
        let refused = receiver.receive(&long).unwrap_err().to_string();
        assert!(refused.contains("past the largest"), "{refused}");
        // A staged record whose head claims more than the file holds, and than the largest.
        let path = dir.path().join("forged");
        let mut file = fs.create(&path).unwrap();
        let claimed = (MAX_RECORD as u32).to_le_bytes();
        file.append(&[&claimed[..], &[0; 4], &[DATA]].concat())
            .unwrap();
        let mut staged = Staged {
            file: fs.open(&path).unwrap(),
            at: 0,
            peeked: None,
            count: 0,
            stopped: Arc::default(),
        };
        let refused = staged.next().unwrap_err().to_string();
        assert!(refused.contains("past the largest"), "{refused}");
    }

    /// A Replica generation whose last handle drops on a runtime's thread, while an import holds
    /// its Shard's lock, is removed off that thread: the drop returns at once, and the
    /// generation goes once the lock is released (RS7).
    #[test]
    fn a_generation_whose_last_handle_drops_on_the_runtime_is_removed_off_it() {
        let dir = tempfile::tempdir().unwrap();
        let config = thoth_engine::config::EngineConfig::default();
        let identity = ShardIdentity {
            tenant_id: 1,
            collection_id: 2,
            shard_id: 0,
        };
        let placement = Arc::new(Placement {
            engine: Engine::open(&dir.path().join("directories"), config).unwrap(),
            fs: Arc::new(thoth_engine::fs::RealFs),
            root: dir.path().join("shard"),
            identity,
            clock: Arc::new(thoth_engine::clock::SystemClock),
            staging: dir.path().join("snapshot.staged"),
            record: dir.path().join("replicas").join("shard"),
        });
        let held = BTreeSet::from([0]);
        let generations = Generations::of((placement.lock(), 0), 0, &held, false);
        let generations = Arc::new(generations);
        let shard = Arc::new(placement.open_empty(1).unwrap());
        release_on_close(&shard, &placement, &generations);
        assert!(placement.held().unwrap().contains(&1));
        let runtime = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(1)
            .build()
            .unwrap();
        let importing = hold(&generations.lock);
        let (tx, rx) = std::sync::mpsc::channel();
        runtime.spawn(async move {
            drop(shard);
            let _ = tx.send(());
        });
        let dropped = rx.recv_timeout(Duration::from_secs(5));
        // Released before the check, or a runtime thread held on it would never stop.
        drop(importing);
        assert!(dropped.is_ok(), "the drop waited for the Shard's lock");
        let removed = Instant::now();
        while placement.held().unwrap().contains(&1) {
            assert!(
                removed.elapsed() < Duration::from_secs(10),
                "generation 1 kept"
            );
            std::thread::sleep(Duration::from_millis(10));
        }
    }

    /// A Shard snapshot's transfer as 0.0.4 sends it, a record of each kind, golden in that
    /// release's fixtures: written the same from its values, and taken whole by a receiving end,
    /// its HEAD's Manifest at the meta's entry and the last Seq, each file the Manifest names
    /// come at its length, and END counting the records before it.
    #[test]
    fn a_0_0_4_shard_snapshot_transfer_is_received_and_written_the_same() {
        use openraft::type_config::alias::LogIdOf;
        use openraft::{EmptyNode, Membership, StoredMembership};
        use thoth_engine::log::PackInfo;
        use thoth_engine::manifest::{
            DerivedCheckpoints, DirectoryRoot, ReplicaState, RetentionPin, VisibilityState,
            REPLICATION_POLICY_VERSION,
        };
        use thoth_format::{BatchCommit, BatchStart, EntryId, MembershipRecord, RecordBody};
        let log_id = |term, index| LogIdOf::<Types>::new_term_index(term, index);
        // Data Replicas 1 to 3, and a Search-only Replica.
        let nodes = BTreeMap::from([1, 2, 3, 4].map(|n| (n, EmptyNode {})));
        let membership = Membership::new(vec![BTreeSet::from([1, 2, 3])], nodes).unwrap();
        let mut encoded = Vec::new();
        ciborium::into_writer(&membership, &mut encoded).unwrap();
        let checkpoint = ReplicationCheckpoint {
            shard_incarnation: 0,
            entry: Some(EntryId {
                primary_term: 2,
                index: 9,
            }),
            seq: 6,
            logical_time_ms: 1_700_000_000_000,
            op_ids_expired_through_ms: None,
            policy_version: REPLICATION_POLICY_VERSION,
            membership: Some(MembershipRecord {
                entry: EntryId {
                    primary_term: 1,
                    index: 2,
                },
                encoded,
            }),
        };
        let identity = ShardIdentity {
            tenant_id: 1,
            collection_id: 2,
            shard_id: 1,
        };
        let root = |directory: &str| DirectoryRoot {
            path: "derived/directories".into(),
            keyspace: identity.keyspace_name(directory),
        };
        // One Pack, Seqs 1 to 3; the Batch of Seqs 4 to 6 is in the log, its frames sent.
        let manifest = Manifest {
            manifest_id: 4,
            tenant_id: identity.tenant_id,
            collection_id: identity.collection_id,
            shard_id: identity.shard_id,
            active_pack_id: 2,
            packs: vec![PackInfo {
                pack_id: 1,
                first_seq: 1,
                last_seq: 3,
                min_put_seq: 2,
                max_put_seq: 2,
                record_count: 3,
                block_count: 1,
                bytes: 16,
                max_committed_at_ms: 1_700_000_000_000,
            }],
            pk_root: root("pk"),
            ops_root: root("ops"),
            derived_checkpoints: DerivedCheckpoints {
                committed_seq: 6,
                ..Default::default()
            },
            retention_pins: vec![RetentionPin {
                holder: format!("{PIN_HOLDER}0"),
                manifest_id: 4,
                seq: 6,
                taken_at_ms: 1_700_000_000_000,
            }],
            projections: Vec::new(),
            rowsets: Vec::new(),
            segments: Vec::new(),
            codebooks: Vec::new(),
            visibility: VisibilityState::default(),
            schema: thoth_engine::schema::Schema::default(),
            replica: ReplicaState::default(),
            replicated: true,
            replication: Some(checkpoint.encode()),
            sums: [&[0xaa; 16][..], &[0xbb; 8]]
                .map(|f| Some((f.len() as u64, crc32c::crc32c(f))))
                .into(),
        };
        let meta = SnapshotMetaOf::<Types> {
            last_log_id: Some(log_id(2, 9)),
            last_membership: StoredMembership::new(Some(log_id(1, 2)), membership),
        };
        let head = Head {
            version: VERSION,
            meta: meta.clone(),
            manifest: manifest.encode(),
            through: 6,
        };
        let mut head_payload = Vec::new();
        ciborium::into_writer(&head, &mut head_payload).unwrap();
        // A directory's number in `Directory::ALL`, then each entry's length, key, length, value.
        let directory = |n: u8, (key, value): (&[u8], &[u8])| {
            let len = |b: &[u8]| (b.len() as u32).to_le_bytes();
            record(
                DIRECTORY,
                &[&[n], &len(key)[..], key, &len(value), value].concat(),
            )
        };
        let file =
            |len: u64, rel: &str| record(FILE, &[&len.to_le_bytes()[..], rel.as_bytes()].concat());
        let commit = BatchCommit {
            op_id: b"op-2".to_vec(),
            actual_count: 1,
            batch_crc32c: 0xdead_beef,
            committed_at_ms: 1_700_000_000_000,
            entry: checkpoint.entry,
        };
        let bodies = [
            RecordBody::BatchStart(BatchStart {
                op_id: b"op-2".to_vec(),
                expected_count: 1,
                payload_hash: [7; 32],
            }),
            RecordBody::DeleteById {
                pk: b"doc-1".to_vec(),
            },
            RecordBody::BatchCommit(commit),
        ];
        let mut frames = Vec::new();
        for (seq, body) in (4..).zip(bodies) {
            LogRecord { seq, body }.encode(&mut frames).unwrap();
        }
        let records = [
            record(HEAD, &head_payload),
            directory(0, (b"op-2", b"an Operation directory entry")),
            directory(1, (b"doc-1", b"a PK directory entry")),
            directory(2, (b"vis", b"a Visibility directory entry")),
            file(16, "docs/segments/doc-000001.pack"),
            record(DATA, &[0xaa; 16]),
            file(8, "docs/segments/doc-000001.dir"),
            record(DATA, &[0xbb; 8]),
            record(FRAMES, &frames),
            record(END, &9u64.to_le_bytes()),
        ];
        let fixture = crate::golden_0_0_4("shard-snapshot", &records.concat());
        let bytes = std::fs::read(fixture).unwrap();
        let fs: Arc<dyn Fs> = Arc::new(thoth_engine::fs::RealFs);
        let dir = tempfile::tempdir().unwrap();
        let mut receiver = Receiver::create(fs, &dir.path().join("staged")).unwrap();
        let mut at = 0;
        while at < bytes.len() {
            let len =
                RECORD_HEAD + u32::from_le_bytes(bytes[at..at + 4].try_into().unwrap()) as usize;
            receiver.receive(&bytes[at..at + len]).unwrap();
            at += len;
        }
        assert!(receiver.ended, "END taken");
        let (kind, payload) = parse(&records[0]).unwrap();
        let (read, read_manifest) = check_head(payload).unwrap();
        assert_eq!((kind, read.version, read.through), (HEAD, VERSION, 6));
        assert_eq!((read.meta, read_manifest), (meta, manifest));
    }

    /// A Replica's selection record as 0.0.4 writes it, golden in that release's fixtures: the
    /// generation, u64 LE, and the CRC32C of those 8 bytes, written the same by a selection and
    /// read back as that generation.
    #[test]
    fn a_0_0_4_selection_record_reads_and_is_written_the_same() {
        let dir = tempfile::tempdir().unwrap();
        let config = thoth_engine::config::EngineConfig::default();
        let placement = Placement {
            engine: Engine::open(&dir.path().join("directories"), config).unwrap(),
            fs: Arc::new(thoth_engine::fs::RealFs),
            root: dir.path().join("shard"),
            identity: ShardIdentity {
                tenant_id: 1,
                collection_id: 2,
                shard_id: 1,
            },
            clock: Arc::new(thoth_engine::clock::SystemClock),
            staging: dir.path().join("snapshot.staged"),
            record: dir.path().join("replicas").join("shard-1"),
        };
        placement.select(3).unwrap();
        let written = std::fs::read(&placement.record).unwrap();
        let generation = 3u64.to_le_bytes();
        let crc = crc32c::crc32c(&generation).to_le_bytes();
        assert_eq!(written, [&generation[..], &crc].concat());
        let fixture = crate::golden_0_0_4("replicas/shard-1", &written);
        std::fs::copy(fixture, &placement.record).unwrap();
        assert_eq!(placement.selected().unwrap(), Some(3));
    }
}

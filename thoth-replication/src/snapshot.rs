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
//! frames, END. The Replica receiving it checks each record as it comes ([`Receiver`]): a record
//! damaged, past [`MAX_RECORD`] or out of place, a head whose last Seq is not its Replication
//! checkpoint's, a file the Manifest does not name, one of another length or CRC32C than its
//! record or the Manifest says, one missing, or a transfer that stops before END is refused
//! there, and openraft sends the snapshot again.
//!
//! From HEAD on, the receiving end imports each record as it comes into a new Replica generation
//! beside the one its Replica serves (`Engine::import_generation`, under `gen-<g>` of the Shard
//! directory, on keyspaces of its own), so its disk holds the Shard once more, not twice. Once
//! END came it syncs what is left, commits the Manifest, opens the generation and checks it is at
//! the snapshot's Replication checkpoint: all of it before openraft is handed the snapshot, so a
//! failure there, its disk full among them, is a transfer refused, which openraft sends again,
//! and the generation the Replica serves is untouched (INVARIANTS.md RS7). The state machine's
//! install then only selects the new generation in the Replica's durable selection record,
//! outside the Shard directory, and serves from it. A generation not selected is removed: an
//! import refused or given up by the import itself, the one switched from and an import never
//! installed once its last handle goes (`Shard::on_close`), and any left as the Replica opens
//! next.
use crate::group::{NodeId, Publish, Published, Types};
use openraft::type_config::alias::SnapshotMetaOf;
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::io;
use std::path::{Component, Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{mpsc, Arc, Mutex, PoisonError};
use std::thread::JoinHandle;
use std::time::{Duration, Instant};
use thoth_engine::clock::Clock;
use thoth_engine::fs::{FileSum, Fs, FsError, FsFile};
use thoth_engine::log::{
    Directory, Engine, LogError, Reopened, ReplicationCheckpoint, Shard, ShardExport, ShardIdentity,
};
use thoth_engine::manifest::{pack_files, read_committed, Manifest};
use thoth_format::limits::MAX_FRAME_BYTES;
use thoth_format::LogRecord;
use tokio::sync::watch;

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
/// of it, and the record of which one is selected.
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

/// What a Node keeps free beside the bytes of a Shard snapshot it imports, past an eighth of
/// them.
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

    /// The Replication checkpoint in the committed manifest of the Shard its Replica would open
    /// ([`Self::to_open`]), read alone, the Shard not opened: how far a reopen finds it applied, at
    /// least. `None` where it holds no Shard.
    pub fn checkpoint(&self) -> io::Result<Option<ReplicationCheckpoint>> {
        let Some(generation) = self.to_open()? else {
            return Ok(None);
        };
        let (fs, root) = (Arc::clone(&self.fs), self.root_of(generation));
        let committed = names(&*fs, &root)?.iter().any(|n| n == "CURRENT");
        if !committed || thoth_engine::log::importing(&*fs, &root).map_err(log)? {
            return Ok(None);
        }
        let manifest = read_committed(fs, &root, self.identity).map_err(io::Error::other)?;
        let checkpoint = manifest.map(|m| m.replication_checkpoint()).transpose();
        Ok(checkpoint.map_err(io::Error::other)?.flatten())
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

    /// Its Shard's lock in this process, which every Placement of it shares: a Replica's open, a
    /// generation's removal, and an import as it begins its generation and as it opens what it
    /// imported each hold it in turn; not the import in between, which its transfer's records
    /// pace. It counts the Replica's opens, so an import begins, opens and is removed only for
    /// the Replica opened last ([`Generations::locked`]).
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

    /// `f` under the Shard's lock; refused once the Replica opened again since: that open found
    /// what an import still writes claimed in the Engine and left it, numbering its own imports
    /// past it, and its next removes it ([`Placement::clean`]).
    fn locked<T>(&self, f: impl FnOnce() -> io::Result<T>) -> io::Result<T> {
        let opens = hold(&self.lock);
        match *opens == self.opened {
            true => f(),
            false => Err(io::Error::other("the receiving Replica started again")),
        }
    }

    /// Has the durable selection record of `placement` name `generation`, imported whole; refused
    /// once the Replica opened again: what opened since may be of another Shard incarnation
    /// (RS12), and never has the record changed under it.
    pub(crate) fn select(&self, placement: &Placement, generation: u64) -> io::Result<()> {
        self.locked(|| {
            self.selecting.store(generation, Ordering::SeqCst);
            placement.select(generation)
        })
    }

    fn kept(&self, generation: u64) -> bool {
        let at = |a: &AtomicU64| a.load(Ordering::SeqCst) == generation;
        at(&self.selected) || at(&self.selecting)
    }
}

/// Has `shard`, generation `generation` of `placement`, removed once it closes unless
/// `generations` keeps it: the generation switched from, once its last reader, builder, transfer
/// and database handle went, and an import never installed (RS7). Off the runtime's threads,
/// whichever drops its last handle: the removal waits for the Shard's lock and syncs directories.
/// Not once the Replica opened again: its open removed it, or removes it at the next.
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
/// record says, and of the length and CRC32C the Manifest records (RS6). Checked by the sender as
/// it reads them, so a file its own disk damaged is told of there, and by the receiver as they
/// come.
struct Files {
    /// Those not come yet, with the length and the CRC32C the Manifest records, if it does.
    left: BTreeMap<String, (Option<u64>, Option<u32>)>,
    current: Option<Coming>,
}

/// The file coming: its path, its length, its CRC32C if the Manifest records it, and the length
/// and CRC32C of what came so far.
struct Coming {
    rel: String,
    len: u64,
    crc: Option<u32>,
    came: FileSum,
}

impl Files {
    fn of(m: &Manifest) -> Self {
        // One without its sum in the Manifest (`Manifest::sums`) is taken at the length its FILE
        // record says, a Pack's log at the length its Manifest gives it: its records' own CRC32Cs
        // still hold.
        let recorded = |sum: Option<FileSum>| (sum.map(|s| s.0), sum.map(|s| s.1));
        let mut left: BTreeMap<_, _> = m.file_sums().map(|(f, sum)| (f, recorded(sum))).collect();
        for p in &m.packs {
            let [log, _] = pack_files(p.pack_id);
            if let Some((len, _)) = left.get_mut(&log) {
                len.get_or_insert(p.bytes);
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
        let Some((want, crc)) = self.left.remove(rel).filter(|_| under) else {
            return Err(invalid(format!(
                "a file {rel:?} the Manifest does not name, or that came already"
            )));
        };
        if want.is_some_and(|w| w != len) {
            return Err(invalid(format!(
                "{rel}: {len} bytes, where the Manifest records {want:?}"
            )));
        }
        let rel = rel.to_owned();
        let came = (0, 0);
        self.current = Some(Coming {
            rel,
            len,
            crc,
            came,
        });
        Ok(())
    }

    /// A DATA record's bytes, `data`, of the file coming.
    fn data(&mut self, data: &[u8]) -> io::Result<()> {
        let Some(Coming { rel, len, came, .. }) = &mut self.current else {
            return Err(invalid("a DATA record outside a file"));
        };
        let crc = crc32c::crc32c_append(came.1, data);
        *came = (came.0 + data.len() as u64, crc);
        if came.0 > *len {
            return Err(invalid(format!("{rel}: more bytes than its {len}")));
        }
        Ok(())
    }

    /// The file coming, if any, came whole, as the Manifest records it.
    fn ended(&mut self) -> io::Result<()> {
        let Some(Coming {
            rel,
            len,
            crc,
            came,
        }) = self.current.take()
        else {
            return Ok(());
        };
        if came.0 != len {
            return Err(invalid(format!("{rel}: {} bytes of its {len}", came.0)));
        }
        match crc {
            Some(crc) if crc != came.1 => Err(invalid(format!(
                "{rel}: its bytes sum to CRC32C {:08x}, where the Manifest records {crc:08x}",
                came.1
            ))),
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
    Captured(Arc<Captured>),
    /// Received whole and checked, imported into a Replica generation of its own and opened
    /// there at its Replication checkpoint, with its Node's handles over it made: what the state
    /// machine's install selects.
    Imported(Arc<Shard>, Prepared),
}

/// The Shard snapshots a Replica captured and has neither dropped nor given up, by their pins'
/// holders: while one is in transfer, its Replica's snapshot builds wait rather than let openraft
/// purge past it (RS5), or the Replica installing it would be behind the purge again.
#[derive(Default)]
pub(crate) struct Transfers(Mutex<BTreeMap<String, Sending>>);

/// The entry a Shard snapshot in transfer is of, and where its sender is told to give it up
/// ([`ShardSnapshot::given_up`]); and how far it is, once its turn came.
struct Sending {
    entry: u64,
    given_up: watch::Sender<bool>,
    under_way: Option<(Progress, Arc<AtomicU64>)>,
}

/// A Shard snapshot being sent to Replica `to` ([`Replica::sending`](crate::group::Replica::sending)).
#[derive(Debug, Clone, Copy)]
pub struct Progress {
    pub to: NodeId,
    pub began: Instant,
    pub entry: u64,
    /// The bytes of its files ([`ShardSnapshot::file_bytes`]), and those of the chunks answered.
    pub files: u64,
    pub sent: u64,
}

impl Transfers {
    fn lock(&self) -> std::sync::MutexGuard<'_, BTreeMap<String, Sending>> {
        self.0.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// The entry of the oldest one: no purge passes it.
    pub(crate) fn oldest(&self) -> Option<u64> {
        self.lock().values().map(|s| s.entry).min()
    }

    /// Those whose turn came.
    pub(crate) fn under_way(&self) -> Vec<Progress> {
        let sending = self.lock();
        let under_way = sending.values().filter_map(|s| s.under_way.as_ref());
        let now = |(p, sent): &(Progress, Arc<AtomicU64>)| Progress {
            sent: sent.load(Ordering::Relaxed),
            ..*p
        };
        under_way.map(now).collect()
    }

    /// Gives up those of an entry before `through`, for a purge through it: none holds it back from
    /// now on.
    pub(crate) fn give_up(&self, through: u64) {
        self.lock().retain(|_, s| {
            let kept = s.entry >= through;
            if !kept {
                s.given_up.send_replace(true);
            }
            kept
        });
    }

    /// Whether openraft may purge through entry `through`, as after a build or a cut
    /// ([`Replica::cut_log`](crate::group::Replica::cut_log)): no snapshot is of one before.
    pub(crate) fn allow(&self, through: u64) -> bool {
        self.oldest().is_none_or(|entry| through <= entry)
    }
}

/// A Shard's export, under a retention pin released once it is dropped (RS6), and counted in its
/// Replica's [`Transfers`] until then.
struct Captured {
    shard: Arc<Shard>,
    identity: ShardIdentity,
    holder: String,
    export: ShardExport,
    fs: Arc<dyn Fs>,
    root: PathBuf,
    head: Vec<u8>,
    transfers: Arc<Transfers>,
    given_up: watch::Receiver<bool>,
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
        let (give_up, given_up) = watch::channel(false);
        let sending = Sending {
            entry: meta.last_log_id.map_or(0, |l| l.index),
            given_up: give_up,
            under_way: None,
        };
        transfers.lock().insert(holder.clone(), sending);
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
            identity: placement.identity,
            holder,
            export,
            fs: Arc::clone(&placement.fs),
            root,
            head: Vec::new(),
            transfers: Arc::clone(transfers),
            given_up,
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
        Ok(Self(Inner::Captured(Arc::new(captured))))
    }

    /// How long the capture of a snapshot captured here took: its export, the manifest that pins
    /// it published.
    pub fn capture_time(&self) -> Option<Duration> {
        match &self.0 {
            Inner::Captured(c) => Some(c.took),
            _ => None,
        }
    }

    /// The records a transfer sends, each whole, in order, read as they are taken, from whichever
    /// thread: a snapshot captured on this Replica only, held until they are dropped too.
    pub fn records(&self) -> io::Result<Records> {
        let Inner::Captured(c) = &self.0 else {
            return Err(io::Error::other(
                "only a Shard snapshot captured here is sent",
            ));
        };
        Ok(Records {
            c: Arc::clone(c),
            stage: Stage::Head,
            count: 0,
        })
    }

    /// Returns once its sender is to give it up, as it kept its Replica's Replication WAL from a cut
    /// ([`Replica::give_up_transfers`](crate::group::Replica::give_up_transfers)): never for one
    /// dropped first.
    pub fn given_up(&self) -> impl std::future::Future<Output = ()> + Send + 'static {
        let given_up = match &self.0 {
            Inner::Captured(c) => Some(c.given_up.clone()),
            _ => None,
        };
        async move {
            if let Some(mut given_up) = given_up {
                if given_up.wait_for(|g| *g).await.is_ok() {
                    return;
                }
            }
            std::future::pending().await
        }
    }

    /// Counts a snapshot captured here among those being sent, to Replica `to`, from now on: where its
    /// sender adds the bytes of the chunks answered.
    pub fn sends(&self, to: NodeId) -> Arc<AtomicU64> {
        let sent = Arc::<AtomicU64>::default();
        if let Inner::Captured(c) = &self.0 {
            let progress = Progress {
                to,
                began: Instant::now(),
                entry: 0,
                files: self.file_bytes(),
                sent: 0,
            };
            if let Some(s) = c.transfers.lock().get_mut(&c.holder) {
                let entry = s.entry;
                s.under_way = Some((Progress { entry, ..progress }, Arc::clone(&sent)));
            }
        }
        sent
    }

    /// The bytes of the files a snapshot captured here sends, as its Manifest records them: most of
    /// what it sends, its directories and its last frames beside them.
    pub fn file_bytes(&self) -> u64 {
        let Inner::Captured(c) = &self.0 else {
            return 0;
        };
        let files = Files::of(c.export.manifest());
        files.left.values().filter_map(|(len, _)| *len).sum()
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
pub struct Records {
    c: Arc<Captured>,
    stage: Stage,
    /// Those taken.
    count: u64,
}

enum Stage {
    Head,
    /// The directory of that number in [`Directory::ALL`], past the key last sent.
    Directory(usize, Option<Vec<u8>>),
    /// The files left, last first; those of the Manifest, checked as they are read; and the one
    /// being sent, by its path, with the bytes sent of it.
    Files(Vec<String>, Files, Option<(String, Box<dyn FsFile>, u64)>),
    /// The next Seq to send.
    Frames(u64),
    End,
    Done,
}

impl Records {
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
                        self.stage = Stage::Files(files, Files::of(export.manifest()), None);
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
                Stage::Files(files, checks, current) => {
                    let unread = |rel: &str, e| {
                        let e = io(e);
                        io::Error::new(e.kind(), format!("{rel}: {e}"))
                    };
                    if let Some((rel, file, at)) = current {
                        let left = file.len() - *at;
                        if left > 0 {
                            let mut data = vec![0; left.min(CHUNK as u64) as usize];
                            file.read_at(*at, &mut data).map_err(|e| unread(rel, e))?;
                            checks.data(&data)?;
                            *at += data.len() as u64;
                            return Ok(Some(record(DATA, &data)));
                        }
                        *current = None;
                    }
                    let Some(rel) = files.pop() else {
                        checks.all()?;
                        let from = export.manifest().canonical_checkpoint() + 1;
                        self.stage = Stage::Frames(from);
                        continue;
                    };
                    let file = self.c.fs.open(&self.c.root.join(&rel));
                    let file = file.map_err(|e| unread(&rel, e))?;
                    checks.begin(&rel, file.len())?;
                    let mut payload = file.len().to_le_bytes().to_vec();
                    payload.extend_from_slice(rel.as_bytes());
                    *current = Some((rel, file, 0));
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

impl Iterator for Records {
    type Item = io::Result<Vec<u8>>;

    /// An error names the Shard here that could not be read, and its file if one is damaged.
    fn next(&mut self) -> Option<Self::Item> {
        let next = self.step().map_err(|e| {
            let shard = self.c.identity.label();
            io::Error::new(e.kind(), format!("Shard {shard}, read on its sender: {e}"))
        });
        match &next {
            Ok(Some(_)) => self.count += 1,
            Ok(None) => {}
            // No record after one that failed.
            Err(_) => self.stage = Stage::Done,
        }
        next.transpose()
    }
}

/// What a transfer's records are checked against as each comes: from another Node, nothing is
/// trusted.
#[derive(Default)]
struct Checks {
    /// The records taken.
    count: u64,
    ended: bool,
    /// HEAD's, once it came.
    meta: Option<SnapshotMetaOf<Types>>,
    /// The files of HEAD's Manifest.
    files: Option<Files>,
}

/// A record taken, checked.
enum Taken<'a> {
    Head(Box<(Head, Manifest)>),
    /// Of that kind, with its payload.
    Record(u8, &'a [u8]),
}

impl Checks {
    /// Takes the transfer's next record, sent whole. Refused if it is damaged, past
    /// [`MAX_RECORD`] or out of place: HEAD first and once, checked ([`check_head`]), then each
    /// file the Manifest names once and whole, as its record and the Manifest say, every one
    /// before the frames, and END last, counting those before it.
    fn take<'a>(&mut self, bytes: &'a [u8]) -> io::Result<Taken<'a>> {
        let (kind, payload) = parse(bytes)?;
        let mut taken = Taken::Record(kind, payload);
        let place = |kind: u8, why: &str| invalid(format!("a record of kind {kind}{why}"));
        match (&mut self.files, kind) {
            _ if self.ended => return Err(invalid("a record past END")),
            (None, HEAD) => {
                let (head, manifest) = check_head(payload)?;
                self.files = Some(Files::of(&manifest));
                self.meta = Some(head.meta.clone());
                taken = Taken::Head(Box::new((head, manifest)));
            }
            (None, kind) => return Err(place(kind, " before HEAD")),
            (Some(_), DIRECTORY) => {}
            (Some(files), FILE) => {
                let (len, rel) = file_of(payload)?;
                files.begin(rel, len)?;
            }
            (Some(files), DATA) => files.data(payload)?,
            (Some(files), FRAMES) => files.all()?,
            (Some(files), END) => {
                files.all()?;
                if u64_at(payload, 0) != Some(self.count) {
                    return Err(invalid(format!(
                        "END counts {:?} records before it, where {} came",
                        u64_at(payload, 0),
                        self.count
                    )));
                }
                self.ended = true;
            }
            (Some(_), kind) => return Err(place(kind, "")),
        }
        self.count += 1;
        Ok(taken)
    }
}

/// The receiving end of a transfer: it checks each record as it comes ([`Checks`]) and hands it
/// to its import into a new Replica generation ([`Import`]), begun as HEAD came, so the
/// receiver's disk holds the Shard once, beside the generation its Replica serves. Dropped before
/// [`Self::finish`], or refused, its import gives up and removes that generation.
pub struct Receiver {
    checks: Checks,
    /// The Replica it imports into, held only once HEAD came: until then a transfer holds no
    /// Engine.
    target: WeakTarget,
    import: Option<Import>,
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
    /// Of a transfer to the Replica `target`, which it imports into if it still runs then.
    pub(crate) fn of(target: &Target) -> Self {
        let (placement, generations) = (&target.placement, &target.generations);
        let weak = (Arc::downgrade(placement), Arc::downgrade(generations));
        Self {
            checks: Checks::default(),
            target: (weak.0, weak.1, target.blocking, target.published.clone()),
            import: None,
        }
    }

    /// Takes the transfer's next record, sent whole: checked ([`Checks::take`]), then written by
    /// the import, which it waits for, so blocking. Refused where either refuses it, a disk short
    /// of room among them, and the transfer is over then. END ends the import only in
    /// [`Self::finish`].
    pub fn receive(&mut self, bytes: &[u8]) -> io::Result<()> {
        match self.checks.take(bytes)? {
            Taken::Head(taken) => {
                let (head, manifest) = *taken;
                let (placement, generations, blocking, published) = &self.target;
                let (Some(placement), Some(generations)) =
                    (placement.upgrade(), generations.upgrade())
                else {
                    return Err(io::Error::other(STOPPED));
                };
                let target = Target {
                    placement,
                    generations,
                    blocking: *blocking,
                    published: published.clone(),
                };
                self.import = Some(Import::begin(target, head, manifest)?);
                Ok(())
            }
            Taken::Record(END, _) => Ok(()),
            Taken::Record(kind, payload) => match &mut self.import {
                Some(import) => import.give(kind, payload.to_vec()),
                None => Err(io::Error::other("its import did not begin")),
            },
        }
    }

    /// The snapshot received, imported into a new Replica generation of the receiving Replica
    /// and opened there at its Replication checkpoint ([`import`]), its Node's handles over it
    /// made ([`Published`]), for openraft to install; refused if the transfer stopped before END,
    /// if the import fails, its disk full among them, or if the handles cannot be made: the
    /// generation is removed, and the Replica serves the one it served, with openraft to send
    /// the snapshot again (RS7).
    pub async fn finish(mut self) -> io::Result<(SnapshotMetaOf<Types>, ShardSnapshot)> {
        let (meta, import) = (self.checks.meta.take(), self.import.take());
        let (Some(meta), Some(import), true) = (meta, import, self.checks.ended) else {
            return Err(invalid(format!(
                "the transfer stopped after {} records, before END",
                self.checks.count
            )));
        };
        let (shard, prepared) = import.finish().await?;
        Ok((meta, ShardSnapshot(Inner::Imported(shard, prepared))))
    }

    /// Gives the transfer up: its import, if it began, ends and removes its generation on the
    /// thread returned, for a caller that needs nothing left of it to wait for.
    pub fn give_up(mut self) -> Option<JoinHandle<()>> {
        let mut import = self.import.take()?;
        import.records = None;
        import.thread.take()
    }
}

/// Why an import into a Replica no longer running gives up.
const STOPPED: &str = "the receiving Replica stopped";

/// A Replica generation imported, open, and its Node's handles over it.
type Imported = (Arc<Shard>, Prepared);

/// A transfer's import ([`import`]), on a thread of its own, as fjall's bulk load of a keyspace
/// borrows it from its first entry to its last. It takes one record at a time and is waited for
/// until it asks for the next, so a record taken is written, one it refuses is refused as it
/// comes, and only one of the two threads runs at once: a seed's harness stays repeatable.
struct Import {
    /// Each record's kind and payload. Closed before END, the import gives up.
    records: Option<mpsc::Sender<(u8, Vec<u8>)>>,
    /// Told each time the import asks for a record, the one before written; closed as it ends.
    asked: mpsc::Receiver<()>,
    ended: tokio::sync::oneshot::Receiver<io::Result<Imported>>,
    thread: Option<JoinHandle<()>>,
    /// Every wait on a disk blocks the thread (`Syncer::blocking`).
    blocking: bool,
}

impl Import {
    /// Begins the import of the snapshot `head` describes, of `manifest`, into `target`: returns
    /// once its generation is begun, or why it is refused.
    fn begin(target: Target, head: Head, manifest: Manifest) -> io::Result<Self> {
        let ((records, coming), (asks, asked)) = (mpsc::channel(), mpsc::channel());
        let (end, ended) = tokio::sync::oneshot::channel();
        let blocking = target.blocking;
        // The clock a seed's harness gives its Shards reads the time of the runtime it is on.
        let runtime = tokio::runtime::Handle::try_current();
        let runtime = runtime.ok().filter(|_| blocking);
        let run = move || {
            let _on = runtime.as_ref().map(|r| r.enter());
            let mut stream = Stream {
                records: coming,
                asks,
                peeked: None,
                placement: Arc::clone(&target.placement),
                stopped: Arc::clone(&target.generations.stopped),
            };
            let imported = import(&target, &head, manifest, &mut stream);
            drop((stream, target));
            // Not waited for any more: dropped here, which removes its generation.
            let _ = end.send(imported);
        };
        let thread = std::thread::Builder::new().name("thoth-import".into());
        let mut import = Self {
            records: Some(records),
            asked,
            ended,
            thread: Some(thread.spawn(run)?),
            blocking,
        };
        import.written()?;
        Ok(import)
    }

    /// Hands the import its next record, and returns once it wrote it.
    fn give(&mut self, kind: u8, payload: Vec<u8>) -> io::Result<()> {
        if let Some(records) = &self.records {
            // Refused already, it takes none: told below.
            let _ = records.send((kind, payload));
        }
        self.written()
    }

    /// Waits until the import asks for its next record, or ended: refused, why.
    fn written(&mut self) -> io::Result<()> {
        if self.asked.recv().is_ok() {
            return Ok(());
        }
        if let Some(thread) = self.thread.take() {
            let _ = thread.join();
        }
        Err(match self.ended.try_recv() {
            Ok(Err(e)) => e,
            _ => io::Error::other("its import ended before END"),
        })
    }

    /// Gives the import END; what it made, once it ended.
    async fn finish(mut self) -> io::Result<Imported> {
        if let Some(records) = self.records.take() {
            let _ = records.send((END, Vec::new()));
        }
        self.join_if_blocking();
        let ended = (&mut self.ended).await;
        ended.unwrap_or_else(|_| Err(io::Error::other("its import panicked")))
    }

    fn join_if_blocking(&mut self) {
        let blocking = self.blocking;
        if let Some(thread) = self.thread.take_if(|_| blocking) {
            let _ = thread.join();
        }
    }
}

impl Drop for Import {
    /// Gives the import up, unless it ended: it ends at the record it asks for, once what it
    /// writes is written, and removes its generation, on its own thread, which nothing waits for
    /// but a seed's harness. A process gone first leaves the generation marked as an import that
    /// did not finish, which the Replica's next open removes ([`Placement::clean`]), and so does an
    /// import that panics.
    fn drop(&mut self) {
        self.records = None;
        self.join_if_blocking();
    }
}

/// A transfer's records as its import takes them, each as it comes and once its disk has room for
/// it, until the transfer is given up or its receiving Replica stops: its Node's planned stop
/// does not wait an import out (thoth-ng-5eyq.68).
struct Stream {
    records: mpsc::Receiver<(u8, Vec<u8>)>,
    asks: mpsc::Sender<()>,
    peeked: Option<(u8, Vec<u8>)>,
    placement: Arc<Placement>,
    stopped: Arc<AtomicBool>,
}

impl Stream {
    fn next(&mut self) -> io::Result<(u8, Vec<u8>)> {
        if let Some(peeked) = self.peeked.take() {
            return Ok(peeked);
        }
        let _ = self.asks.send(());
        let next = self.records.recv();
        if self.stopped.load(Ordering::SeqCst) {
            return Err(io::Error::other(STOPPED));
        }
        let (kind, payload) =
            next.map_err(|_| io::Error::other("the transfer was given up before END"))?;
        let bytes = match kind {
            FILE => file_of(&payload)?.0,
            _ => payload.len() as u64,
        };
        room(&*self.placement.fs, &self.placement.root, bytes)?;
        Ok((kind, payload))
    }

    fn peek(&mut self) -> io::Result<&(u8, Vec<u8>)> {
        let next = self.next()?;
        Ok(self.peeked.insert(next))
    }

    /// The next record's payload, which must be of `kind`.
    fn expect(&mut self, kind: u8) -> io::Result<Vec<u8>> {
        match self.next()? {
            (k, payload) if k == kind => Ok(payload),
            (k, _) => Err(invalid(format!(
                "a record of kind {k} where one of kind {kind} comes"
            ))),
        }
    }
}

/// The entries of the records of directory `i`, those that come next: the first error ends them.
fn entries(
    stream: &mut Stream,
    i: u8,
) -> impl Iterator<Item = Result<(Vec<u8>, Vec<u8>), LogError>> + '_ {
    let (mut held, mut done) = (VecDeque::new(), false);
    std::iter::from_fn(move || loop {
        if let Some(kv) = held.pop_front() {
            return Some(Ok(kv));
        }
        if done {
            return None;
        }
        let ours = |(k, p): &(u8, Vec<u8>)| *k == DIRECTORY && p.first() == Some(&i);
        let next = match stream.peek().map(ours) {
            Ok(false) => return None,
            Ok(true) => stream.next(),
            Err(e) => Err(e),
        };
        let bad = || invalid("a DIRECTORY record's entries do not parse");
        match next.and_then(|(_, p)| split_entries(&p[1..]).ok_or_else(bad)) {
            Ok(kvs) => held.extend(kvs),
            Err(e) => {
                done = true;
                return Some(Err(refused(e)));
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

/// The log records of the FRAMES records that come next, through END: the first error ends them.
fn frames(stream: &mut Stream) -> impl Iterator<Item = Result<LogRecord, LogError>> + '_ {
    let (mut held, mut done) = (VecDeque::new(), false);
    std::iter::from_fn(move || loop {
        if let Some(r) = held.pop_front() {
            return Some(Ok(r));
        }
        if done {
            return None;
        }
        let next = stream.next().and_then(|(kind, payload)| match kind {
            FRAMES => {
                let mut at = 0;
                while at < payload.len() {
                    let (r, len) = LogRecord::decode(&payload[at..]).map_err(invalid_frame)?;
                    held.push_back(r);
                    at += len;
                }
                Ok(false)
            }
            END => Ok(true),
            kind => Err(invalid(format!("a record of kind {kind} among the frames"))),
        });
        match next {
            Ok(end) => done = end,
            Err(e) => {
                done = true;
                return Some(Err(refused(e)));
            }
        }
    })
}

/// Imports the Shard snapshot whose records come from `stream`, as `head` describes it, of
/// `manifest`, into a new Replica generation of `target` beside the one it serves, opens it there,
/// its removal once it closes unselected arranged ([`release_on_close`]), and has its Node's
/// handles over it made: before the generation is selected, so one not made refuses the transfer.
/// Anything that fails removes the generation (RS7).
fn import(
    target: &Target,
    head: &Head,
    manifest: Manifest,
    stream: &mut Stream,
) -> io::Result<Imported> {
    let (placement, generations) = (&target.placement, &target.generations);
    let generation = generations.next.fetch_add(1, Ordering::SeqCst);
    let shard = match import_into((placement, generations), generation, head, manifest, stream) {
        Ok(shard) => Arc::new(shard),
        Err(e) => {
            tracing::warn!(error = %e, generation, "Shard snapshot: its import is refused, the Replica serves the generation it served");
            if let Err(error) = generations.locked(|| placement.remove_generation(generation)) {
                tracing::warn!(%error, generation, "Shard snapshot: a refused import not removed");
            }
            return Err(e);
        }
    };
    release_on_close(&shard, placement, generations);
    let publish = match &target.published {
        Some(made) => Some(made(&shard).inspect_err(|e| {
            tracing::warn!(error = %e, generation, "Shard snapshot: its Node's handles over its import not made, the Replica serves the generation it served");
        })?),
        None => None,
    };
    let blocking = target.blocking;
    Ok((shard, Prepared { publish, blocking }))
}

/// A file imported is synced each time this much of it was written, and at its end: a slow disk is
/// waited for as the records come, by a few seconds at a time, not for the whole Shard at END.
const SYNC_EVERY: u64 = 8 << 20;

/// Imports the Shard snapshot whose records come from `stream` into generation `generation` of
/// `placement`, its directory and keyspaces its own, as `head` describes it, and opens it: the
/// Manifest's Replication checkpoint, at the meta's entry, is its durable one, so a reopen starts
/// there and expires Op ids as the Replica that captured it did (RS4, RS6). The Shard opened must
/// be at that checkpoint, its Applied position its entry with nothing to recover: anything amiss
/// refuses it, and so do a disk short of room, the Replica's stop at the next record, and its
/// opening again since, which removed or will remove what is here (`Generations::locked`).
fn import_into(
    (placement, generations): (&Placement, &Generations),
    generation: u64,
    head: &Head,
    manifest: Manifest,
    stream: &mut Stream,
) -> io::Result<Shard> {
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
    let (fs, root) = (&placement.fs, &placement.root_of(generation));
    // All of its files the Manifest gives a length, before any comes.
    let lens = Files::of(&manifest).left.into_values();
    room(
        &**fs,
        &placement.root,
        lens.filter_map(|(len, _)| len).sum(),
    )?;
    let mut import = generations.locked(|| {
        (placement.engine)
            .import_generation(Arc::clone(fs), root, manifest, head.through, generation)
            .map_err(log)
    })?;
    for (i, &directory) in Directory::ALL.iter().enumerate() {
        import
            .load_directory(directory, entries(stream, i as u8))
            .map_err(log)?;
    }
    while stream.peek()?.0 == FILE {
        let payload = stream.expect(FILE)?;
        // Checked as it was received: a name under the Shard directory, its bytes as they come.
        let (len, rel) = file_of(&payload)?;
        let path = root.join(rel);
        if let Some(dir) = path.parent() {
            fs.create_dir_all(dir).map_err(io)?;
        }
        let mut file = fs.create(&path).map_err(io)?;
        let mut synced = 0;
        while file.len() < len {
            file.append(&stream.expect(DATA)?).map_err(io)?;
            if file.len() - synced >= SYNC_EVERY || file.len() == len {
                file.sync_data().map_err(io)?;
                synced = file.len();
            }
        }
    }
    import.finish(frames(stream)).map_err(log)?;
    // Past its last record read, the Replica's stop no longer refuses the import: should the
    // Raft's install select the generation before its control channel closes, the Replica
    // serves it from its next open, a whole generation its selection record names (RS7).
    let shard = generations.locked(|| {
        let at = (placement.identity, generation);
        let clock = Arc::clone(&placement.clock);
        (placement.engine)
            .open_replica_generation(Arc::clone(fs), root, at, clock)
            .map_err(log)
    })?;
    // Checked by `check_head`: the checkpoint's entry is the meta's, its Seq the log's last.
    let entry = (head.meta.last_log_id).map(|l| crate::group::entry_id(&l));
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

    /// A record past the largest a transfer holds is refused by name as it is received, before it
    /// is read.
    #[test]
    fn a_record_past_the_largest_is_refused_before_it_is_read() {
        let long = record(DATA, &vec![7; MAX_RECORD]);
        let refused = Checks::default().take(&long).err().unwrap().to_string();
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
        let mut checks = Checks::default();
        let mut at = 0;
        while at < bytes.len() {
            let len =
                RECORD_HEAD + u32::from_le_bytes(bytes[at..at + 4].try_into().unwrap()) as usize;
            checks.take(&bytes[at..at + len]).unwrap();
            at += len;
        }
        assert!(checks.ended, "END taken");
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
    /// An install that ends late, its Replica stopped and opened again since, as after its disk
    /// held it past the stop's wait, selects nothing: the record names what the Replica opened,
    /// which may be of a later Shard incarnation (RS12, thoth-ng-5eyq.26.10).
    #[test]
    fn an_install_of_a_replica_opened_again_since_selects_nothing() {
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
            record: dir.path().join("replicas").join("shard-1"),
        };
        let generations = Generations::of((placement.lock(), 0), 0, &BTreeSet::new(), false);
        generations.select(&placement, 1).unwrap();
        assert_eq!(placement.selected().unwrap(), Some(1));
        // As `Replica::open` counts itself.
        *hold(&placement.lock()) += 1;
        generations.select(&placement, 2).unwrap_err();
        assert_eq!(placement.selected().unwrap(), Some(1));
        assert!(!generations.kept(2), "goes as it closes");
    }
}

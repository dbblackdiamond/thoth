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
//! before END is refused there, and openraft sends the snapshot again. The state machine then
//! installs the staged snapshot into its empty Shard directory (`Engine::import_shard`): until
//! the import finishes, the directory holds a marker that refuses an open, so nothing is served
//! from a snapshot installed in part.
use crate::group::Types;
use openraft::type_config::alias::SnapshotMetaOf;
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, VecDeque};
use std::io;
use std::path::{Component, Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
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

/// Where a Replica keeps its Shard in its Node, and what opens it there: a Shard snapshot is
/// installed into it, and a Replica without a Shard yet opens one there.
#[derive(Clone)]
pub struct Placement {
    pub engine: Engine,
    pub fs: Arc<dyn Fs>,
    /// The Shard directory.
    pub root: PathBuf,
    pub identity: ShardIdentity,
    /// The clock the Shard reads.
    pub clock: Arc<dyn Clock>,
    /// The file a Shard snapshot received is staged in, outside `root`.
    pub staging: PathBuf,
}

/// Whether `path` is gone, or is removed now.
fn remove_if_there(fs: &dyn Fs, path: &Path) -> io::Result<()> {
    match fs.remove(path) {
        Err(FsError::Io(e)) if e.kind() == io::ErrorKind::NotFound => Ok(()),
        removed => removed.map_err(io),
    }
}

impl Placement {
    /// Its Shard, opened with a Replication group, if its directory holds one committed: not an
    /// import that did not finish there. `None` otherwise, for a Replica that holds no Shard.
    pub fn open_if_held(&self) -> io::Result<Option<Shard>> {
        let (fs, root) = (Arc::clone(&self.fs), &self.root);
        let names = match fs.list(root) {
            Err(FsError::Io(e)) if e.kind() == io::ErrorKind::NotFound => Vec::new(),
            listed => listed.map_err(io)?,
        };
        let committed = names.iter().any(|n| n == "CURRENT");
        if !committed || thoth_engine::log::importing(&*fs, root).map_err(log)? {
            return Ok(None);
        }
        let clock = Arc::clone(&self.clock);
        let shard = (self.engine).open_replicated_shard(fs, root, self.identity, clock);
        shard.map(Some).map_err(log)
    }

    /// Removes what a transfer left staged: one cut short, or the Replica stopped in it.
    pub(crate) fn clear_staging(&self) -> io::Result<()> {
        remove_if_there(&*self.fs, &self.staging)
    }

    /// Opens a Shard with a Replication group, empty, where none is: what a transfer staged and
    /// an import that did not finish there are cleared first.
    pub(crate) fn open_empty(&self) -> io::Result<Shard> {
        self.clear_staging()?;
        let (fs, root) = (Arc::clone(&self.fs), &self.root);
        if thoth_engine::log::importing(&*fs, root).map_err(log)? {
            (self
                .engine
                .abandon_import(Arc::clone(&fs), root, self.identity, 0))
            .map_err(log)?;
        }
        let clock = Arc::clone(&self.clock);
        (self
            .engine
            .open_replicated_shard(fs, root, self.identity, clock))
        .map_err(log)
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
/// Record each file's length and CRC in the Manifest once Shard snapshots cross Nodes on the
/// Node transport (thoth-ng-5eyq.10).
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
    /// Received whole and checked, staged in a file.
    Received { fs: Arc<dyn Fs>, path: PathBuf },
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
        // It publishes a manifest and syncs it: off the runtime's threads, whichever task drops
        // it, but where every wait on a disk blocks the thread, a seed's harness on one.
        match tokio::runtime::Handle::try_current() {
            Ok(runtime) if !self.blocking => drop(runtime.spawn_blocking(release)),
            _ => release(),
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
        let mut captured = Captured {
            shard,
            holder,
            export,
            fs: Arc::clone(&placement.fs),
            root: placement.root.clone(),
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

    /// Where a snapshot received is staged.
    pub(crate) fn staged(&self) -> io::Result<(Arc<dyn Fs>, PathBuf)> {
        match &self.0 {
            Inner::Received { fs, path } => Ok((Arc::clone(fs), path.clone())),
            _ => Err(io::Error::other(
                "a Shard snapshot not received is not installed",
            )),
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
/// and gives the snapshot to install once END came ([`Self::finish`]).
///
/// shortcut: the whole snapshot is staged before it is installed, so the receiver's disk holds
/// the Shard's bytes twice meanwhile; stream the records into the import once transfers cross
/// Nodes on the Node transport (thoth-ng-5eyq.10).
pub struct Receiver {
    fs: Arc<dyn Fs>,
    path: PathBuf,
    file: Box<dyn FsFile>,
    meta: Option<SnapshotMetaOf<Types>>,
    count: u64,
    ended: bool,
    /// The Manifest's, once HEAD came.
    files: Option<Files>,
    /// Whether the receiving Replica takes a snapshot of HEAD's meta.
    admit: Option<Admit>,
}

/// Whether a Replica takes a Shard snapshot of a meta: refused with why.
pub(crate) type Admit = Box<dyn Fn(&SnapshotMetaOf<Types>) -> io::Result<()> + Send + Sync>;

impl Receiver {
    /// Stages a transfer at `path`, in place of any earlier one.
    pub fn create(fs: Arc<dyn Fs>, path: &Path) -> io::Result<Self> {
        remove_if_there(&*fs, path)?;
        if let Some(dir) = path.parent() {
            fs.create_dir_all(dir).map_err(io)?;
        }
        let file = fs.create(path).map_err(io)?;
        Ok(Self {
            fs,
            path: path.to_owned(),
            file,
            meta: None,
            count: 0,
            ended: false,
            files: None,
            admit: None,
        })
    }

    /// Refuses a transfer at its HEAD unless `admit` takes its meta.
    pub(crate) fn admitting(mut self, admit: Admit) -> Self {
        self.admit = Some(admit);
        self
    }

    /// Takes the transfer's next record, sent whole. Refused if it is damaged, past
    /// [`MAX_RECORD`] or out of place: HEAD first and once, checked ([`check_head`]) and admitted
    /// by the receiving Replica, then each file the Manifest names once and whole, at the length
    /// its record and the Manifest say, every one before the frames, and END last, counting those
    /// before it.
    pub fn receive(&mut self, bytes: &[u8]) -> io::Result<()> {
        let (kind, payload) = parse(bytes)?;
        let first = self.count == 0;
        match kind {
            _ if self.ended => return Err(invalid("a record past END")),
            HEAD if first => {
                let (head, manifest) = check_head(payload)?;
                if let Some(admit) = &self.admit {
                    admit(&head.meta)?;
                }
                self.files = Some(Files::of(&manifest));
                self.meta = Some(head.meta);
            }
            _ if first => return Err(invalid(format!("a record of kind {kind} before HEAD"))),
            DIRECTORY => {}
            FILE => {
                let (len, rel) = file_of(payload)?;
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

    /// The snapshot received, staged, to install; refused if the transfer stopped before END, or
    /// if the receiving Replica no longer takes it: it may have started applying entries
    /// meanwhile.
    pub fn finish(self) -> io::Result<(SnapshotMetaOf<Types>, ShardSnapshot)> {
        if let (Some(admit), Some(meta)) = (&self.admit, &self.meta) {
            admit(meta)?;
        }
        match (self.meta, self.ended) {
            (Some(meta), true) => Ok((
                meta,
                ShardSnapshot(Inner::Received {
                    fs: self.fs,
                    path: self.path,
                }),
            )),
            _ => Err(invalid(format!(
                "the transfer stopped after {} records, before END",
                self.count
            ))),
        }
    }
}

/// A staged transfer, read back record by record, each checked again.
struct Staged {
    file: Box<dyn FsFile>,
    at: u64,
    peeked: Option<(u8, Vec<u8>)>,
    count: u64,
}

impl Staged {
    fn next(&mut self) -> io::Result<Option<(u8, Vec<u8>)>> {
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

/// Installs the Shard snapshot staged at `path` into `placement`'s Shard directory, which must
/// hold no Shard, as the snapshot `meta` describes, and opens it: the Manifest's Replication
/// checkpoint, at `meta`'s entry, is its durable one, so a reopen starts there and expires Op
/// ids as the Replica that captured it did (RS4, RS6). The staged records are checked again as
/// they were received, and the Shard opened must be at that checkpoint, its Applied position
/// its entry with nothing to recover: anything amiss refuses it, the directory keeping the
/// import's marker, or cleared once the import finished (`Engine::reject_import`), so nothing
/// opens from it.
pub(crate) fn install(
    placement: &Placement,
    staged_fs: &dyn Fs,
    path: &Path,
    meta: &SnapshotMetaOf<Types>,
) -> io::Result<Shard> {
    let file = staged_fs.open(path).map_err(io)?;
    let mut staged = Staged {
        file,
        at: 0,
        peeked: None,
        count: 0,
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
    let (fs, root) = (&placement.fs, &placement.root);
    let mut import = (placement.engine)
        .import_shard(Arc::clone(fs), root, manifest, head.through)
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
    let clock = Arc::clone(&placement.clock);
    let shard = (placement.engine)
        .open_replicated_shard(Arc::clone(fs), root, placement.identity, clock)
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
        drop(shard);
        (placement.engine)
            .reject_import(Arc::clone(fs), root, placement.identity, 0)
            .map_err(log)?;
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
        };
        let refused = staged.next().unwrap_err().to_string();
        assert!(refused.contains("past the largest"), "{refused}");
    }
}

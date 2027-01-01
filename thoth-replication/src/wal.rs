//! The Replication WAL: one Replica's log of the entries its Replication group proposes, as
//! openraft's [`RaftLogStorage`] and [`RaftLogReader`] ([`LogStore`]). Not the Catalog's log
//! (`thoth-server/src/raft.rs`), which is rewritten whole at each change: here records are
//! appended to segment files, and one sync covers every append written before it. All I/O goes
//! through the Engine's [`Fs`], so `FaultFs` can cut the power at any write or sync.
//!
//! # On disk
//!
//! A Replication group's directory holds its segments, `{n:020}.segment`, numbered from 1
//! without a gap (a purge removes the oldest). A segment is a run of records:
//!
//! ```text
//! len      u32 LE  the bytes that follow this 8-byte head
//! crc      u32 LE  CRC32C of `len`'s 4 bytes, then of the `len` bytes that follow
//! version  u8      the record's format version, 1
//! kind     u8      BEGIN, VOTE, ENTRY, TRUNCATE or PURGE
//! body     CBOR    BEGIN: (n, vote, purged log id); VOTE: the vote; ENTRY: the entry;
//!                  TRUNCATE: the log id kept last; PURGE: the log id purged through
//! ```
//!
//! # Replay
//!
//! A reopen replays the records in order, segment after segment:
//!
//! 1. A segment starts with BEGIN, and holds no other: its number, and the vote and purged log
//!    id the log held when the segment was created. Replay starts from the first segment's
//!    BEGIN; every later one must equal what replay has reached, or the segment does not follow
//!    the one before it.
//! 2. VOTE sets the vote: the last replayed is the last saved.
//! 3. ENTRY at index i drops every entry at or after i, then holds the entry: a later record at
//!    an index supersedes everything from that index on. i lies above the purged log id and at
//!    most one past the last entry held (or the purged log id, when none is); anything else is a
//!    hole, refused. A log that holds no entry and has purged none starts at any index, as
//!    openraft allows.
//! 4. TRUNCATE(k) drops every entry after k. PURGE(p) drops every entry through p and makes p
//!    the purged log id.
//! 5. A purge removes whole segments, so when the first segment is not segment 1, a purge was
//!    replayed by the end, and the first entry replayed may lie further on than rule 3 allows.
//!    The entries before it, back to the purged log id, were held by the segments removed: they
//!    count as held, and later records truncate, supersede and purge them like any other, but by
//!    the end the purged log id must cover those that are still held. Segments are removed only
//!    once a purge is durable, and only those whose entries all lie at or below it.
//!
//! So whatever prefix of its records a power cut leaves, replay gives the log as it stood once
//! that prefix was written: one consistent log, never a superseded suffix mixed with its
//! replacement.
//!
//! Where a record is torn or fails its checksum, the log ends there if that is the tail of the
//! last segment: no whole record with a valid checksum starts anywhere after it. The reopen
//! cuts the file there; a last segment left with nothing is given its BEGIN again. Anywhere else
//! it is corruption and the reopen fails, since a record past it may hold an entry whose flush
//! was reported. A record of another format version fails the reopen too: a later release wrote
//! it. A torn or corrupt last record is indistinguishable from one never written whole, so it is
//! dropped even if its flush was reported. A filesystem may persist a later page of an unsynced
//! tail and leave an earlier one zeroed: replay then finds a whole record past the damage and
//! refuses the log, though nothing past the damage was acknowledged (to be lifted in hardening).
//!
//! # Durability
//!
//! - `append` writes its records and returns. Its [`IOFlushed`] fires once a sync of the
//!   segment that began after the write has succeeded: the [`Syncer`]'s, shared by every write
//!   made before it began.
//! - `save_vote`, `truncate_after` and `purge` write their record and return once such a sync
//!   covers it, and with it every write before.
//! - Only the last segment can end torn: a full segment is synced before the next one holds a
//!   byte, and the directory is synced so the next one's name is durable before an entry in it
//!   is acknowledged.
//! - A purge removes the segments, never the last, whose entries all lie at or below the purged
//!   log id: oldest first, the directory synced after each, so the segments left are numbered
//!   without a gap. The BEGIN of the first one left holds the vote and purged log id that the
//!   removed ones held, and every later change is a record after it.
//! - After a failed write or sync, the store refuses every later write and every write waiting
//!   for a sync reports the error: a failed sync may have dropped the bytes it was to make
//!   durable (`FsError::SyncPoisoned`). A reopen recovers what is durable.
//! - A reopen syncs the last segment and the directory before it returns: a process that crashed
//!   may have left writes in the page cache that were never synced, and openraft takes every
//!   entry a reopen returns as durable.
//! - [`LogStore::durable`] waits until the entry the store holds at an index is durable: every
//!   entry it holds up to that index was covered by a successful sync and none of them was
//!   superseded or truncated since. openraft may hand the state machine a committed entry before
//!   this Replica's own sync of it; the state machine waits here first (INVARIANTS.md RS2).
use crate::syncer::{Flush, Syncer};
use futures_util::Stream;
use openraft::entry::RaftEntry;
use openraft::storage::{IOFlushed, LogState, RaftLogStorage};
use openraft::type_config::alias::{LogIdOf, VoteOf};
use openraft::type_config::TypeConfigExt;
use openraft::{OptionalSend, RaftLogReader, RaftTypeConfig};
use serde::de::DeserializeOwned;
use serde::Serialize;
use std::collections::{BTreeMap, VecDeque};
use std::fmt::Debug;
use std::io;
use std::ops::{Bound, RangeBounds};
use std::panic::{self, AssertUnwindSafe};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, OnceLock, PoisonError};
use thoth_engine::fs::{Fs, FsError, FsFile};
use tokio::sync::watch;

/// The size past which a segment takes no more records and the next one starts, unless its store is
/// given a smaller one ([`LogStore::set_segment_bytes`]).
pub const SEGMENT_BYTES: u64 = 64 << 20;

/// The entries read at once for a message to another Replica
/// ([`RaftLogReader::limited_get_log_entries`]) or to be applied ([`LogStore::load`]), in bytes,
/// but for one entry larger alone. openraft counts entries (`max_payload_entries`): 64 Batches of
/// 1,000 documents were more than another Node reads in one message and than a message's deadline
/// leaves time for, so a Data Replica behind by as many was sent the same again and again and never
/// caught up (thoth-ng-5eyq.128).
const RUN_BYTES: u64 = 1 << 20;

/// The format version of every record written.
const FORMAT_VERSION: u8 = 1;
const BEGIN: u8 = 1;
const VOTE: u8 = 2;
const ENTRY: u8 = 3;
const TRUNCATE: u8 = 4;
const PURGE: u8 = 5;
/// A record's `len` and `crc`.
const HEAD: usize = 8;
const SUFFIX: &str = ".segment";

fn lock<T>(m: &Mutex<T>) -> MutexGuard<'_, T> {
    m.lock().unwrap_or_else(PoisonError::into_inner)
}

fn io(e: FsError) -> io::Error {
    match e {
        FsError::Io(e) => e,
        e => io::Error::other(e),
    }
}

/// Damage in the Replication WAL: its Replica's state is lost ([`crate::state_lost`]).
fn invalid(what: String) -> io::Error {
    crate::lost(what)
}

/// One record of `kind` holding `body`.
fn record(kind: u8, body: &impl Serialize) -> io::Result<Vec<u8>> {
    let mut bytes = Vec::new();
    encode(&mut bytes, kind, body)?;
    Ok(bytes)
}

/// Appends one record of `kind` holding `body` to `bytes`.
fn encode(bytes: &mut Vec<u8>, kind: u8, body: &impl Serialize) -> io::Result<()> {
    let at = bytes.len();
    bytes.extend_from_slice(&[0; HEAD]);
    bytes.extend_from_slice(&[FORMAT_VERSION, kind]);
    ciborium::into_writer(body, &mut *bytes).map_err(io::Error::other)?;
    let len = u32::try_from(bytes.len() - at - HEAD)
        .map_err(|_| io::Error::new(io::ErrorKind::InvalidInput, "a record of 4 GiB or more"))?;
    bytes[at..at + 4].copy_from_slice(&len.to_le_bytes());
    let crc = crc32c::crc32c_append(crc32c::crc32c(&len.to_le_bytes()), &bytes[at + HEAD..]);
    bytes[at + 4..at + HEAD].copy_from_slice(&crc.to_le_bytes());
    Ok(())
}

/// The record at `at` in `bytes` if one starts there whole, with a valid checksum: its version,
/// kind and body, and where the next one starts.
fn frame(bytes: &[u8], at: usize) -> Option<(u8, u8, &[u8], usize)> {
    let head = bytes.get(at..at.checked_add(HEAD)?)?;
    let len = u32::from_le_bytes(head[..4].try_into().ok()?);
    let crc = u32::from_le_bytes(head[4..].try_into().ok()?);
    let end = (at + HEAD).checked_add(len as usize)?;
    let rest = bytes.get(at + HEAD..end).filter(|rest| rest.len() >= 2)?;
    let valid = crc32c::crc32c_append(crc32c::crc32c(&head[..4]), rest) == crc;
    valid.then(|| (rest[0], rest[1], &rest[2..], end))
}

fn decode<T: DeserializeOwned>(body: &[u8]) -> Result<T, String> {
    ciborium::from_reader(body).map_err(|e| format!("undecodable: {e}"))
}

fn segment_path(dir: &Path, n: u64) -> PathBuf {
    dir.join(format!("{n:020}{SUFFIX}"))
}

/// The numbers of the segments in `dir`, in order, which must run without a gap.
fn segments(fs: &dyn Fs, dir: &Path) -> io::Result<Vec<u64>> {
    let mut numbers = Vec::new();
    // Sorted by name, so by number: the names are zero-padded.
    for name in fs.list(dir).map_err(io)? {
        let Some(n) = name.strip_suffix(SUFFIX) else {
            continue;
        };
        let n = (n.len() == 20).then(|| n.parse().ok()).flatten();
        numbers.push(n.ok_or_else(|| invalid(format!("{name}: not a segment's name")))?);
    }
    if let Some(pair) = numbers.windows(2).find(|pair| pair[1] != pair[0] + 1) {
        let what = format!(
            "{}: segments {} and {}, but none between",
            dir.display(),
            pair[0],
            pair[1]
        );
        return Err(invalid(what));
    }
    Ok(numbers)
}

fn read(fs: &dyn Fs, path: &Path) -> io::Result<Vec<u8>> {
    let file = fs.open(path).map_err(io)?;
    let mut bytes = vec![0; file.len() as usize];
    file.read_at(0, &mut bytes).map_err(io)?;
    Ok(bytes)
}

/// Where the record of an entry the log holds lies: its segment, offset and length; the entry's log
/// id; and its Membership, if it changes the group's ([`RaftLogReader::entries_stream`]). The entry
/// itself is read back from there ([`LogStore::try_get_log_entries`]), so the store holds in memory
/// only this much of each entry it keeps.
#[derive(Clone)]
struct Loc<C: RaftTypeConfig> {
    n: u64,
    at: u64,
    len: usize,
    log_id: LogIdOf<C>,
    membership: Option<Box<C::Membership>>,
}

impl<C: RaftTypeConfig> Loc<C> {
    fn new(n: u64, at: u64, len: usize, entry: &C::Entry) -> Self {
        let (log_id, membership) = (entry.log_id(), entry.get_membership().map(Box::new));
        Loc {
            n,
            at,
            len,
            log_id,
            membership,
        }
    }
}

/// The log as the records written so far have made it: what the store serves, and what a reopen
/// replays.
struct Log<C: RaftTypeConfig> {
    vote: Option<VoteOf<C>>,
    purged: Option<LogIdOf<C>>,
    entries: BTreeMap<u64, Loc<C>>,
}

impl<C: RaftTypeConfig> Default for Log<C> {
    fn default() -> Self {
        Self {
            vote: None,
            purged: None,
            entries: BTreeMap::new(),
        }
    }
}

impl<C: RaftTypeConfig> Log<C> {
    /// The index after the last entry held, or after the purged log id when none is; `None`
    /// for a log that holds no entry and has purged none, which starts at any index.
    fn next(&self) -> Option<u64> {
        match self.entries.last_key_value() {
            Some((index, _)) => Some(index + 1),
            None => self.purged.as_ref().map(|p| p.index() + 1),
        }
    }

    fn last(&self) -> Option<LogIdOf<C>> {
        let last = self.entries.values().next_back().map(|e| e.log_id.clone());
        last.or_else(|| self.purged.clone())
    }

    /// Whether an entry at `index` may come where the log takes one at `next` (rule 3).
    fn admits(&self, index: u64, next: Option<u64>) -> io::Result<()> {
        let purged = self.purged.as_ref().map(|p| p.index());
        if next.is_some_and(|next| index > next) || purged.is_some_and(|p| index <= p) {
            let what = format!(
                "an entry at {index}, where the log takes one above {purged:?} up to {next:?}"
            );
            return Err(invalid(what));
        }
        Ok(())
    }

    /// Holds the entry at `loc` in place of every entry at or after its index.
    fn hold(&mut self, loc: Loc<C>) {
        let index = loc.log_id.index();
        drop(self.entries.split_off(&index));
        self.entries.insert(index, loc);
    }

    fn truncate_after(&mut self, last: Option<&LogIdOf<C>>) {
        drop(self.entries.split_off(&last.map_or(0, |l| l.index() + 1)));
    }

    fn purge(&mut self, through: LogIdOf<C>) {
        self.entries = self.entries.split_off(&(through.index() + 1));
        self.purged = Some(through);
    }
}

/// A reopen's replay of the segments ([module docs](self)).
struct Replay<C: RaftTypeConfig> {
    log: Log<C>,
    /// Whether the first segment is not segment 1, as a purge left it (rule 5).
    removed: bool,
    /// Whether an entry has been replayed.
    entered: bool,
    /// The last of the entries held only by segments a purge removed (rule 5): those between
    /// the purged log id and the first entry replayed, until a purge covers them or a
    /// truncation or a later entry drops them.
    missing: Option<u64>,
}

/// What replaying one segment found.
struct Scanned {
    /// Where its last whole record ends.
    end: usize,
    /// Where its BEGIN ends.
    begin_end: usize,
    /// The highest entry index in it.
    max: Option<u64>,
}

impl<C: RaftTypeConfig> Replay<C> {
    /// Replays segment `n` from its `bytes`. A torn tail ends the log if this is the `last`
    /// segment; `first` if it is the first.
    fn segment(
        &mut self,
        n: u64,
        bytes: &[u8],
        first: bool,
        last: bool,
    ) -> Result<Scanned, String> {
        let mut scanned = Scanned {
            end: 0,
            begin_end: 0,
            max: None,
        };
        let mut at = 0;
        while at < bytes.len() {
            let Some((version, kind, body, end)) = frame(bytes, at) else {
                let broken = format!("no whole record with a valid checksum at byte {at}");
                if !last {
                    return Err(broken);
                }
                // shortcut: a whole record past the damage refuses the log even where the damage
                // lies in an unsynced tail whose later page the filesystem persisted, so that log
                // never opens again; keep a durable synced-through offset (in the next BEGIN, say)
                // and refuse only damage at or before it, in hardening (thoth-ng-5eyq.27).
                if let Some(next) = (at + 1..bytes.len()).find(|&o| frame(bytes, o).is_some()) {
                    return Err(format!("{broken}, before the one at byte {next}"));
                }
                break;
            };
            if version != FORMAT_VERSION {
                return Err(format!(
                    "the record at byte {at} is of format version {version}, which a later \
                     release wrote and this one cannot read"
                ));
            }
            if (kind == BEGIN) != (at == 0) {
                return Err(format!(
                    "a record of kind {kind} at byte {at}: a segment holds one BEGIN, first"
                ));
            }
            let loc = (n, at as u64, end - at);
            let index = (self.record(loc, kind, body, first))
                .map_err(|e| format!("the record at byte {at}: {e}"))?;
            scanned.max = scanned.max.max(index);
            if at == 0 {
                scanned.begin_end = end;
            }
            (at, scanned.end) = (end, end);
        }
        // A last segment cut to nothing was being created: it gets its BEGIN again. A first one
        // also is the store's first, or its BEGIN held the log's start.
        if scanned.end == 0 && !(last && (!first || n == 1)) {
            return Err("no BEGIN".to_owned());
        }
        Ok(scanned)
    }

    /// Replays one record, which lies in segment `n` at `at` for `len` bytes; the index of the
    /// entry it holds, if any.
    fn record(
        &mut self,
        (n, at, len): (u64, u64, usize),
        kind: u8,
        body: &[u8],
        first: bool,
    ) -> Result<Option<u64>, String> {
        let log = &mut self.log;
        match kind {
            BEGIN => {
                type Begin<C> = (u64, Option<VoteOf<C>>, Option<LogIdOf<C>>);
                let (of, vote, purged) = decode::<Begin<C>>(body)?;
                if of != n {
                    return Err(format!("the BEGIN of segment {of}"));
                }
                if first {
                    (log.vote, log.purged) = (vote, purged);
                } else if (&vote, &purged) != (&log.vote, &log.purged) {
                    return Err(format!(
                        "its BEGIN holds vote {vote:?} and purged log id {purged:?}, where the \
                         segment before ends with {:?} and {:?}",
                        log.vote, log.purged
                    ));
                }
            }
            VOTE => log.vote = Some(decode(body)?),
            ENTRY => {
                let entry: C::Entry = decode(body)?;
                let index = entry.index();
                let next = match self.missing {
                    Some(missing) if log.entries.is_empty() => Some(missing + 1),
                    _ => log.next(),
                };
                if self.removed && !self.entered && index > next.unwrap_or(0) {
                    self.missing = Some(index - 1);
                } else {
                    log.admits(index, next).map_err(|e| e.to_string())?;
                    self.keep_missing_through(index.checked_sub(1));
                }
                self.entered = true;
                self.log.hold(Loc::new(n, at, len, &entry));
                return Ok(Some(index));
            }
            TRUNCATE => {
                let last = decode::<Option<LogIdOf<C>>>(body)?;
                log.truncate_after(last.as_ref());
                self.keep_missing_through(last.map(|l| l.index()));
            }
            PURGE => {
                log.purge(decode(body)?);
                self.keep_missing_through(Some(u64::MAX));
            }
            kind => return Err(format!("a record of unknown kind {kind}")),
        }
        Ok(None)
    }

    /// Drops the missing entries after `last`, and those the purged log id covers.
    fn keep_missing_through(&mut self, last: Option<u64>) {
        let purged = self.log.purged.as_ref().map(|p| p.index());
        let missing = self
            .missing
            .zip(last)
            .map(|(missing, last)| missing.min(last));
        self.missing = missing.filter(|&missing| Some(missing) > purged);
    }

    fn finish(self) -> io::Result<Log<C>> {
        let purged = self.log.purged.as_ref().map(|p| p.index());
        if self.removed && purged.is_none() {
            let what = "segment 1 is gone, but nothing was purged";
            return Err(invalid(what.to_owned()));
        }
        match self.missing {
            Some(missing) => Err(invalid(format!(
                "entries {} to {missing} were held by segments now gone, but the log is purged \
                 only through {purged:?}",
                purged.map_or(0, |p| p + 1)
            ))),
            None => Ok(self.log),
        }
    }
}

/// One Replica's Replication WAL for its Replication group: openraft's log store, and its log
/// reader as a clone. Every store of a process is synced by one [`Syncer`]. It holds in memory
/// only where each entry it keeps lies, and reads the entries back from their segments.
pub struct LogStore<C: RaftTypeConfig> {
    shared: Arc<Shared<C>>,
}

impl<C: RaftTypeConfig> Clone for LogStore<C> {
    fn clone(&self) -> Self {
        Self {
            shared: Arc::clone(&self.shared),
        }
    }
}

struct Shared<C: RaftTypeConfig> {
    fs: Arc<dyn Fs>,
    dir: PathBuf,
    segment_bytes: AtomicU64,
    syncer: Syncer,
    state: Mutex<State<C>>,
    /// Held across every sync of this store's segments, so no sync runs beside one that fails:
    /// Linux reports a writeback error to only one of two syncs racing on a file. Taken after
    /// `state` when both are held.
    syncing: Mutex<()>,
    /// Held across a removal of purged segments, so two never interleave: segments go oldest
    /// first, without a gap.
    removing: Mutex<()>,
    /// Set by a failed write or sync, or a Syncer that cannot take the store, after which every
    /// write is refused.
    poisoned: AtomicBool,
    /// The index through which the entries held are durable, and whether the store is poisoned
    /// ([`LogStore::durable`]). Lowered when an entry it covers is superseded or truncated, and
    /// raised by a sync; both under `state`. tokio's watch, whose wakes no seed orders
    /// (ADR-0016): a wait on it only ever sleeps behind a Syncer's threads, which no seeded
    /// harness runs, as under `Syncer::blocking` every entry is durable before it is applied.
    durable: watch::Sender<(Option<u64>, bool)>,
    /// The highest index a purge may reach, `None` for none ([`LogStore::hold_purge_to`]);
    /// unset, any.
    bound: OnceLock<PurgeBound>,
    /// A purge asked for past the bound, done once the bound reaches it.
    deferred: Mutex<Option<LogIdOf<C>>>,
}

/// What [`LogStore::hold_purge_to`] reads at each purge.
pub type PurgeBound = Box<dyn Fn() -> Option<u64> + Send + Sync>;

struct State<C: RaftTypeConfig> {
    log: Log<C>,
    /// The segments before the active one, oldest first.
    sealed: VecDeque<Sealed>,
    /// The index the log is durably purged through: segments are removed only up to it.
    removable: Option<u64>,
    active: Active,
    /// The callbacks of the writes the next sync covers, in write order.
    pending: Vec<IOFlushed<C>>,
    /// Whether this store is queued on its Syncer, or being synced by it.
    queued: bool,
    /// The lowest durable bound an entry superseded or truncated since the running sync began
    /// has set: that sync makes durable no entry above it. `None` if none was.
    cap: Option<Option<u64>>,
}

impl<C: RaftTypeConfig> State<C> {
    fn bytes(&self) -> u64 {
        self.sealed.iter().map(|s| s.bytes).sum::<u64>() + self.active.file.len()
    }
}

/// A segment before the active one.
struct Sealed {
    n: u64,
    bytes: u64,
    /// The highest entry index in it.
    max: Option<u64>,
    /// Entries are read back through it.
    file: Arc<dyn FsFile>,
}

/// The segment records are appended to.
struct Active {
    n: u64,
    file: Box<dyn FsFile>,
    /// A second handle on the file, which the Syncer syncs while `file` appends.
    sync: Arc<dyn FsFile>,
    /// The highest entry index in it.
    max: Option<u64>,
    /// Where its BEGIN ends: a segment that holds no more is never sealed.
    begin_end: u64,
}

impl Active {
    /// Segment `n` of `dir`, created holding its BEGIN, which says `log` is where it starts.
    fn create<C: RaftTypeConfig>(
        fs: &dyn Fs,
        dir: &Path,
        n: u64,
        log: &Log<C>,
    ) -> Result<Self, FsError> {
        let path = segment_path(dir, n);
        let begin = record(BEGIN, &(n, &log.vote, &log.purged))?;
        let mut file = fs.create(&path)?;
        file.append(&begin)?;
        Ok(Self {
            n,
            file,
            sync: Arc::from(fs.open(&path)?),
            max: None,
            begin_end: begin.len() as u64,
        })
    }

    /// The last segment, `n`, replayed as `scanned`, cut after its last whole record and given
    /// its BEGIN again if none survived, which says `log` is where it starts.
    fn reopen<C: RaftTypeConfig>(
        fs: &dyn Fs,
        dir: &Path,
        (n, scanned, len): (u64, Scanned, usize),
        log: &Log<C>,
    ) -> Result<Self, FsError> {
        let path = segment_path(dir, n);
        let mut file = fs.open_append(&path)?;
        let mut begin_end = scanned.begin_end as u64;
        if scanned.end < len {
            let (at, dropped) = (scanned.end, len - scanned.end);
            tracing::warn!(segment = %path.display(), at, dropped, "Replication WAL: torn tail cut");
            file.set_len(scanned.end as u64)?;
        }
        if scanned.end == 0 {
            let begin = record(BEGIN, &(n, &log.vote, &log.purged))?;
            file.append(&begin)?;
            begin_end = begin.len() as u64;
        }
        Ok(Self {
            n,
            file,
            sync: Arc::from(fs.open(&path)?),
            max: scanned.max,
            begin_end,
        })
    }
}

impl<C: RaftTypeConfig> LogStore<C>
where
    C::Entry: Clone,
{
    /// Opens the Replication WAL in `dir`, created empty if it holds none: replays it, cuts a
    /// torn tail off its last segment and makes what it holds durable. A segment takes records
    /// until they would take it past `segment_bytes` ([`SEGMENT_BYTES`]). `syncer` syncs it.
    pub fn open(
        fs: Arc<dyn Fs>,
        dir: &Path,
        syncer: &Syncer,
        segment_bytes: u64,
    ) -> io::Result<Self> {
        fs.create_dir_all(dir).map_err(io)?;
        let numbers = segments(&*fs, dir)?;
        let mut replay = Replay::<C> {
            log: Log::default(),
            removed: numbers.first().is_some_and(|&n| n != 1),
            entered: false,
            missing: None,
        };
        let (mut sealed, mut last) = (VecDeque::new(), None);
        for (i, &n) in numbers.iter().enumerate() {
            let path = segment_path(dir, n);
            let bytes = read(&*fs, &path)?;
            let is_last = i + 1 == numbers.len();
            let scanned = (replay.segment(n, &bytes, i == 0, is_last))
                .map_err(|e| invalid(format!("{}: {e}", path.display())))?;
            if is_last {
                last = Some((n, scanned, bytes.len()));
            } else {
                let file = Arc::from(fs.open(&path).map_err(io)?);
                sealed.push_back(Sealed {
                    n,
                    bytes: bytes.len() as u64,
                    max: scanned.max,
                    file,
                });
            }
        }
        let log = replay.finish()?;
        let active = match last {
            None => Active::create(&*fs, dir, 1, &log),
            Some(last) => Active::reopen(&*fs, dir, last, &log),
        };
        let active = active.map_err(io)?;
        (active.sync.sync_data()).map_err(io)?;
        fs.sync_dir(dir).map_err(io)?;
        // Replayed and synced above, so durable.
        let durable = watch::Sender::new((log.last().map(|l| l.index()), false));
        let shared = Shared {
            fs,
            dir: dir.to_owned(),
            segment_bytes: AtomicU64::new(segment_bytes),
            syncer: syncer.clone(),
            state: Mutex::new(State {
                removable: log.purged.as_ref().map(|p| p.index()),
                log,
                sealed,
                active,
                pending: Vec::new(),
                queued: false,
                cap: None,
            }),
            syncing: Mutex::new(()),
            removing: Mutex::new(()),
            poisoned: AtomicBool::new(false),
            durable,
            bound: OnceLock::new(),
            deferred: Mutex::new(None),
        };
        // Those a crash during a purge left.
        shared.remove_purged()?;
        Ok(Self {
            shared: Arc::new(shared),
        })
    }

    /// Writes `bytes`, one record, applies it to the log with `apply`, and returns once a sync
    /// covers it.
    async fn write_durably(
        &self,
        bytes: Vec<u8>,
        apply: impl FnOnce(&mut State<C>) + OptionalSend,
    ) -> io::Result<()> {
        let (tx, rx) = C::oneshot();
        let inline = {
            let mut s = self.shared.state();
            self.shared.write(&mut s, &bytes, None)?;
            apply(&mut s);
            s.pending.push(IOFlushed::signal(tx));
            Shared::enqueue(&self.shared, &mut s)?
        };
        if inline {
            Arc::clone(&self.shared).flush();
        }
        (rx.await).map_err(|_| io::Error::other("the Replication WAL's Syncer stopped"))?
    }

    /// Every later purge reaches at most the index `bound` gives then, none while it gives
    /// `None`: a Replica's Replication WAL keeps every entry after its durable Replication
    /// checkpoint, which a reopen needs (RS4). The rest of a purge waits for the bound to move
    /// ([`Self::purge_deferred`]). Set once.
    pub fn hold_purge_to(&self, bound: PurgeBound) {
        let _ = self.shared.bound.set(bound);
    }

    /// Purges as far as the bound now allows towards the furthest purge asked for.
    pub async fn purge_deferred(&self) -> io::Result<()> {
        let Some(target) = lock(&self.shared.deferred).clone() else {
            return Ok(());
        };
        let bound = self.shared.bound.get().map_or(Some(u64::MAX), |b| b());
        let through = match bound >= Some(target.index()) {
            true => Some(target.clone()),
            false => {
                let s = self.shared.state();
                bound.and_then(|b| s.log.entries.get(&b).map(|e| e.log_id.clone()))
            }
        };
        let Some(through) = through else {
            return Ok(());
        };
        if through.index() == target.index() {
            let mut deferred = lock(&self.shared.deferred);
            if deferred
                .as_ref()
                .is_some_and(|d| d.index() <= target.index())
            {
                *deferred = None;
            }
        }
        // A purge whose sync failed holds in memory: a retry must not find it done.
        self.shared.check()?;
        let index = through.index();
        let purged = self.shared.state().log.purged.as_ref().map(|p| p.index());
        if purged < Some(index) {
            let bytes = record(PURGE, &through)?;
            (self.write_durably(bytes, |s| s.log.purge(through.clone()))).await?;
            let mut s = self.shared.state();
            s.removable = s.removable.max(Some(index));
        }
        self.shared.remove_purged()
    }

    /// The bytes of its segments on the disk.
    pub fn bytes(&self) -> u64 {
        self.shared.state().bytes()
    }

    /// The entries it holds, each some 130 bytes of memory ([`Loc`], in a `BTreeMap` half full as
    /// one filled in order is).
    pub fn entries(&self) -> u64 {
        self.shared.state().log.entries.len() as u64
    }

    /// The entry to purge through to hold the last `most` alone; `None` if it holds no more.
    pub fn entry_point(&self, most: u64) -> Option<u64> {
        let s = self.shared.state();
        let (first, last) = (
            s.log.entries.first_key_value(),
            s.log.entries.last_key_value(),
        );
        let through = last?.0.checked_sub(most)?;
        (through >= *first?.0).then_some(through)
    }

    /// From now on a segment takes records until they would take it past `bytes`, the active one
    /// too: one past it already is sealed at the next record. Those sealed stay as they are.
    pub fn set_segment_bytes(&self, bytes: u64) {
        self.shared.segment_bytes.store(bytes, Ordering::Relaxed);
    }

    /// The entry to purge through, `upto` at the furthest, to leave its segments `level` bytes at
    /// most, or as few as it may while it leaves `least`; `None` if that removes none. Always the
    /// last entry of a segment, as a purge gives back whole segments only.
    pub fn purge_point(&self, level: u64, least: u64, upto: u64) -> Option<u64> {
        let s = self.shared.state();
        let (mut left, mut point) = (s.bytes(), None);
        for segment in &s.sealed {
            if left <= level || left - segment.bytes < least || segment.max > Some(upto) {
                break;
            }
            left -= segment.bytes;
            point = point.max(segment.max);
        }
        point
    }

    /// The first entries held in `start..end`, adjacent, that make [`RUN_BYTES`] at most, or the
    /// first alone if larger: how many, and their bytes.
    pub(crate) fn run(&self, start: u64, end: u64) -> (u64, u64) {
        let s = self.shared.state();
        let (mut entries, mut bytes) = (0, 0);
        for (_, loc) in s.log.entries.range(start..end) {
            let len = loc.len as u64;
            if entries > 0 && bytes + len > RUN_BYTES {
                break;
            }
            (entries, bytes) = (entries + 1, bytes + len);
        }
        (entries, bytes)
    }

    /// The entries `ids` names, adjacent, whole, for the state machine handed them blank
    /// ([`RaftLogReader::entries_stream`]). An error, as for a damaged one, where this log holds
    /// another at one's index, or none: it was committed, and is never passed over.
    pub async fn load(&self, ids: &[LogIdOf<C>]) -> io::Result<Vec<C::Entry>> {
        let Some((first, last)) = ids.first().zip(ids.last()) else {
            return Ok(Vec::new());
        };
        let range = first.index()..=last.index();
        let entries = self.clone().try_get_log_entries(range).await?;
        let held = |i: usize| entries.get(i).map(|e| e.log_id());
        match (0..ids.len()).find(|&i| held(i).as_ref() != Some(&ids[i])) {
            None => Ok(entries),
            Some(i) => Err(invalid(format!(
                "committed entry {} is not held, but {:?} where it was",
                ids[i],
                held(i)
            ))),
        }
    }

    /// Whether every wait on this store's disk blocks the thread ([`Syncer::blocking`]).
    pub fn blocking(&self) -> bool {
        self.shared.syncer.is_inline()
    }

    /// Returns once the entry this store holds at `index` is durable: a sync covered every entry
    /// it holds up to `index`, and none of them was superseded or truncated since. An error once
    /// a write or sync of this store has failed and `index` is not durable: it never will be
    /// until a reopen.
    pub async fn durable(&self, index: u64) -> io::Result<()> {
        let mut rx = self.shared.durable.subscribe();
        let reached = rx.wait_for(|&(through, failed)| failed || through >= Some(index));
        let (through, _) = *reached
            .await
            .map_err(|_| io::Error::other("the store is gone"))?;
        if through < Some(index) {
            return Err(io::Error::other(format!(
                "entry {index} of the Replication WAL is not durable, and a write or sync of it \
                 failed: it takes no more writes until reopened"
            )));
        }
        Ok(())
    }
}

impl<C: RaftTypeConfig> Shared<C> {
    fn state(&self) -> MutexGuard<'_, State<C>> {
        lock(&self.state)
    }

    fn poison(&self, e: FsError) -> io::Error {
        self.set_poisoned();
        io(e)
    }

    fn set_poisoned(&self) {
        // Release: pairs with the Acquire loads in `check` and `sync`.
        self.poisoned.store(true, Ordering::Release);
        self.durable.send_modify(|(_, failed)| *failed = true);
    }

    /// The entries held above `through` are no longer those a sync made durable: they were
    /// superseded or truncated.
    fn lower_durable(&self, s: &mut State<C>, through: Option<u64>) {
        s.cap = Some(s.cap.map_or(through, |cap| cap.min(through)));
        self.durable.send_if_modified(|(durable, _)| {
            let lowered = through < *durable;
            *durable = (*durable).min(through);
            lowered
        });
    }

    /// An error once a write or sync has failed: what the log holds in memory may then be ahead
    /// of what is durable, so it takes no more writes, and no purge removes a segment.
    fn check(&self) -> io::Result<()> {
        if self.poisoned.load(Ordering::Acquire) {
            return Err(io::Error::other(
                "an earlier write or sync of this Replication WAL failed: it takes no more \
                 writes until reopened",
            ));
        }
        Ok(())
    }

    /// Syncs `file`, one of this store's segments.
    fn sync(&self, file: &dyn FsFile) -> Result<(), FsError> {
        let _alone = lock(&self.syncing);
        if self.poisoned.load(Ordering::Acquire) {
            return Err(FsError::SyncPoisoned);
        }
        file.sync_data().inspect_err(|_| self.set_poisoned())
    }

    /// Appends `bytes`, whole records holding entries up to `max`, to the active segment, sealed
    /// first if they would take it past its size; the segment and offset they went to.
    fn write(&self, s: &mut State<C>, bytes: &[u8], max: Option<u64>) -> io::Result<(u64, u64)> {
        self.check()?;
        let len = s.active.file.len();
        let full = self.segment_bytes.load(Ordering::Relaxed);
        if len > s.active.begin_end && len + bytes.len() as u64 > full {
            self.seal(s).map_err(|e| self.poison(e))?;
        }
        let at = s.active.file.len();
        s.active.file.append(bytes).map_err(|e| self.poison(e))?;
        s.active.max = s.active.max.max(max);
        Ok((s.active.n, at))
    }

    /// Seals the active segment and starts the next.
    ///
    /// shortcut: its two syncs block the calling task, once a segment; hand them to the Syncer
    /// if they stall a runtime shared by many Replication groups.
    fn seal(&self, s: &mut State<C>) -> Result<(), FsError> {
        // Only the last segment may end torn: this one is durable before the next holds a byte.
        self.sync(&*s.active.sync)?;
        let next = Active::create(&*self.fs, &self.dir, s.active.n + 1, &s.log)?;
        // The new name is durable before an entry in it is acknowledged.
        self.fs.sync_dir(&self.dir)?;
        let sealed = std::mem::replace(&mut s.active, next);
        s.sealed.push_back(Sealed {
            n: sealed.n,
            bytes: sealed.file.len(),
            max: sealed.max,
            file: sealed.sync,
        });
        Ok(())
    }

    /// Queues this store on its Syncer, unless it is already. A Syncer that cannot take it
    /// fails every write waiting, and the store takes no more: none could become durable.
    /// `true` if the Syncer is inline: the caller then flushes the store itself, once it has
    /// released `s`.
    fn enqueue(this: &Arc<Self>, s: &mut State<C>) -> io::Result<bool> {
        if s.queued {
            return Ok(false);
        }
        if this.syncer.is_inline() {
            s.queued = true;
            return Ok(true);
        }
        if let Err(e) = this.syncer.queue(Arc::clone(this) as Arc<dyn Flush>) {
            this.set_poisoned();
            for callback in s.pending.drain(..) {
                callback.io_completed(Err(io::Error::new(e.kind(), e.to_string())));
            }
            return Err(e);
        }
        s.queued = true;
        Ok(false)
    }

    /// Removes the sealed segments whose entries are all purged, oldest first.
    ///
    /// shortcut: the removals and their directory syncs block the calling task; hand them to
    /// the Syncer if they stall a runtime shared by many Replication groups.
    fn remove_purged(&self) -> io::Result<()> {
        let _alone = lock(&self.removing);
        self.check()?;
        let gone = {
            let mut s = self.state();
            let purged = s.removable;
            let mut gone = Vec::new();
            while let Some(&Sealed { n, max, .. }) = s.sealed.front() {
                // Not before a purge, even a segment of no entry: replay takes a first segment
                // other than segment 1 for a purge's work (rule 5).
                if purged.is_none() || max > purged {
                    break;
                }
                s.sealed.pop_front();
                gone.push(n);
            }
            gone
        };
        for n in gone {
            // Each removal is durable before the next: the segments left run without a gap.
            let path = segment_path(&self.dir, n);
            let removed = self
                .fs
                .remove(&path)
                .and_then(|()| self.fs.sync_dir(&self.dir));
            removed.map_err(|e| self.poison(e))?;
        }
        Ok(())
    }
}

impl<C: RaftTypeConfig> Shared<C> {
    /// Syncs the active segment and reports it to the writes waiting, taken into `written`.
    fn sync_waiting(&self, written: &mut VecDeque<IOFlushed<C>>) {
        let (file, through) = {
            let mut s = self.state();
            written.extend(s.pending.drain(..));
            s.cap = None;
            (Arc::clone(&s.active.sync), s.log.last().map(|l| l.index()))
        };
        let synced = self.sync(&*file).map_err(io);
        match &synced {
            Err(e) => {
                let dir = self.dir.display();
                tracing::error!(%dir, error = %e, "Replication WAL: sync failed, no more writes taken");
            }
            // Before the writes are told, so a state machine handed their entries finds them
            // durable.
            Ok(()) => {
                let s = self.state();
                let through = s.cap.map_or(through, |cap| cap.min(through));
                self.durable.send_modify(|(durable, _)| *durable = through);
            }
        }
        while let Some(callback) = written.pop_front() {
            let result = synced
                .as_ref()
                .map_err(|e| io::Error::new(e.kind(), e.to_string()));
            callback.io_completed(result.copied());
        }
    }
}

impl<C: RaftTypeConfig> Flush for Shared<C> {
    fn flush(self: Arc<Self>) {
        let mut written = VecDeque::new();
        let synced = panic::catch_unwind(AssertUnwindSafe(|| self.sync_waiting(&mut written)));
        if synced.is_err() {
            // A panic is a failed sync: every write waiting is told, and the store takes no more.
            self.set_poisoned();
            written.extend(self.state().pending.drain(..));
            for callback in written {
                callback.io_completed(Err(io::Error::other(
                    "a sync of the Replication WAL panicked",
                )));
            }
        }
        let mut s = self.state();
        s.queued = false;
        // Written during the sync: back in the queue, behind the other stores. On failure it
        // has told every write waiting.
        let inline = !s.pending.is_empty() && Shared::enqueue(&self, &mut s).unwrap_or(false);
        drop(s);
        if inline {
            self.flush();
        }
    }
}

impl<C: RaftTypeConfig> RaftLogReader<C> for LogStore<C>
where
    C::Entry: Clone,
{
    /// Reads the entries held in `range` back from their segments, one read for each run of
    /// adjacent records.
    async fn try_get_log_entries<RB: RangeBounds<u64> + Clone + Debug + OptionalSend>(
        &mut self,
        range: RB,
    ) -> io::Result<Vec<C::Entry>> {
        // No segment is removed under the reads; a record, once written, never changes.
        let _alone = lock(&self.shared.removing);
        let (locs, active, sealed) = {
            let s = self.shared.state();
            let locs: Vec<Loc<C>> = s.log.entries.range(range).map(|(_, l)| l.clone()).collect();
            let first = locs.first().map_or(u64::MAX, |l| l.n);
            let sealed: Vec<(u64, Arc<dyn FsFile>)> = (s.sealed.iter())
                .filter(|seg| seg.n >= first)
                .map(|seg| (seg.n, Arc::clone(&seg.file)))
                .collect();
            (locs, (s.active.n, Arc::clone(&s.active.sync)), sealed)
        };
        let file = |n: u64| match n == active.0 {
            true => Ok(&active.1),
            false => (sealed.iter().find(|(m, _)| *m == n).map(|(_, f)| f))
                .ok_or_else(|| invalid(format!("an entry held in segment {n}, which is gone"))),
        };
        let mut entries = Vec::with_capacity(locs.len());
        let mut runs = locs.as_slice();
        while let Some(first) = runs.first() {
            let mut end = 1;
            while (runs.get(end)).is_some_and(|l| {
                let before = &runs[end - 1];
                l.n == first.n && l.at == before.at + before.len as u64
            }) {
                end += 1;
            }
            let (run, rest) = runs.split_at(end);
            let last = &run[end - 1];
            let mut bytes = vec![0; (last.at - first.at) as usize + last.len];
            file(first.n)?.read_at(first.at, &mut bytes).map_err(io)?;
            for loc in run {
                let at = (loc.at - first.at) as usize;
                let entry = match frame(&bytes, at) {
                    Some((FORMAT_VERSION, ENTRY, body, _)) => decode::<C::Entry>(body).ok(),
                    _ => None,
                };
                let entry = entry.filter(|e| e.log_id() == loc.log_id).ok_or_else(|| {
                    let n = loc.n;
                    invalid(format!(
                        "segment {n} holds no entry {} at byte {}",
                        loc.log_id, loc.at
                    ))
                })?;
                entries.push(entry);
            }
            runs = rest;
        }
        Ok(entries)
    }

    /// What openraft sends a Replica in one message, its only caller, of the entries held in
    /// `start..end`: a run of them ([`LogStore::run`]). The next message starts after them.
    async fn limited_get_log_entries(&mut self, start: u64, end: u64) -> io::Result<Vec<C::Entry>> {
        let (entries, _) = self.run(start, end);
        self.try_get_log_entries(start..start + entries).await
    }

    /// The entries held in `range`, blank but for a Membership: nothing read from a disk. Its only
    /// caller, openraft's state machine worker, gathers a whole range in memory before it applies
    /// the first of it, up to 1,024 entries and as many again behind, whatever their size. It reads
    /// of them their log ids and, for the answer to who changed it, the Membership, without which a
    /// change panics; and its state machine, a Replica's, loads each itself as it applies it
    /// ([`LogStore::load`]).
    ///
    /// An error, as for one that cannot be loaded, in place of entries of the range that it holds
    /// none of before one it does hold: openraft would count them applied. Those it lacks past the
    /// last it holds are only missing here, as openraft's storage suite asks: the state machine
    /// refuses the entry after them.
    async fn entries_stream<RB>(
        &mut self,
        range: RB,
    ) -> impl Stream<Item = io::Result<C::Entry>> + OptionalSend
    where
        RB: RangeBounds<u64> + Clone + Debug + OptionalSend,
    {
        let mut next = match range.start_bound() {
            Bound::Included(&first) => Some(first),
            Bound::Excluded(&before) => Some(before + 1),
            Bound::Unbounded => None,
        };
        let s = self.shared.state();
        let blank = |(&index, l): (&u64, &Loc<C>)| {
            if let Some(missing) = next.replace(index + 1).filter(|&n| n != index) {
                let why = format!("entries {missing} to {} to apply are not held", index - 1);
                return Err(invalid(why));
            }
            Ok(match l.membership.as_deref() {
                Some(m) => C::Entry::new_membership(l.log_id.clone(), m.clone()),
                None => C::Entry::new_blank(l.log_id.clone()),
            })
        };
        let blanks: Vec<_> = s.log.entries.range(range).map(blank).collect();
        futures_util::stream::iter(blanks)
    }

    async fn read_vote(&mut self) -> io::Result<Option<VoteOf<C>>> {
        Ok(self.shared.state().log.vote.clone())
    }
}

impl<C: RaftTypeConfig> RaftLogStorage<C> for LogStore<C>
where
    C::Entry: Clone,
{
    type LogReader = Self;

    async fn get_log_state(&mut self) -> io::Result<LogState<C>> {
        let s = self.shared.state();
        Ok(LogState {
            last_purged_log_id: s.log.purged.clone(),
            last_log_id: s.log.last(),
        })
    }

    async fn get_log_reader(&mut self) -> Self {
        self.clone()
    }

    async fn save_vote(&mut self, vote: &VoteOf<C>) -> io::Result<()> {
        let bytes = record(VOTE, vote)?;
        (self.write_durably(bytes, |s| s.log.vote = Some(vote.clone()))).await
    }

    async fn append<I>(&mut self, entries: I, callback: IOFlushed<C>) -> io::Result<()>
    where
        I: IntoIterator<Item = C::Entry> + OptionalSend,
        I::IntoIter: OptionalSend,
    {
        let entries: Vec<C::Entry> = entries.into_iter().collect();
        let (mut bytes, mut starts) = (Vec::new(), Vec::with_capacity(entries.len()));
        for entry in &entries {
            starts.push(bytes.len());
            encode(&mut bytes, ENTRY, entry)?;
        }
        starts.push(bytes.len());
        let inline = {
            let mut s = self.shared.state();
            let mut next = s.log.next();
            for entry in &entries {
                s.log.admits(entry.index(), next)?;
                next = Some(entry.index() + 1);
            }
            let max = entries.last().map(|e| e.index());
            let (n, at) = self.shared.write(&mut s, &bytes, max)?;
            // The entries held from the first index on are superseded.
            if let Some(first) = entries.first().map(|e| e.index()) {
                if s.log.next() > Some(first) {
                    self.shared.lower_durable(&mut s, first.checked_sub(1));
                }
            }
            for (i, entry) in entries.iter().enumerate() {
                let (at, len) = (at + starts[i] as u64, starts[i + 1] - starts[i]);
                s.log.hold(Loc::new(n, at, len, entry));
            }
            s.pending.push(callback);
            Shared::enqueue(&self.shared, &mut s)?
        };
        if inline {
            Arc::clone(&self.shared).flush();
        }
        Ok(())
    }

    async fn truncate_after(&mut self, last: Option<LogIdOf<C>>) -> io::Result<()> {
        // A truncation whose sync failed holds in memory: a retry must not find it done.
        self.shared.check()?;
        let from = last.as_ref().map_or(0, |l| l.index() + 1);
        let held = self
            .shared
            .state()
            .log
            .entries
            .range(from..)
            .next()
            .is_some();
        if !held {
            return Ok(());
        }
        let bytes = record(TRUNCATE, &last)?;
        let shared = &self.shared;
        let truncate = |s: &mut State<C>| {
            s.log.truncate_after(last.as_ref());
            shared.lower_durable(s, last.as_ref().map(|l| l.index()));
        };
        self.write_durably(bytes, truncate).await
    }

    /// Purges through `through`, or as far as [`LogStore::hold_purge_to`]'s bound allows, the
    /// rest once it moves.
    async fn purge(&mut self, through: LogIdOf<C>) -> io::Result<()> {
        {
            let mut deferred = lock(&self.shared.deferred);
            if deferred
                .as_ref()
                .is_none_or(|d| d.index() < through.index())
            {
                *deferred = Some(through);
            }
        }
        self.purge_deferred().await
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use futures_util::FutureExt;
    use openraft::type_config::alias::EntryOf;
    use thoth_engine::fs::RealFs;

    openraft::declare_raft_types!(
        Types: D = String, R = (), AsyncRuntime = openraft_rt_tokio::TokioRuntime,
    );

    /// A Replication WAL whose segments do not replay is its Replica's state lost, which its
    /// Node rebuilds; one its disk does not read is not, nor an error of the OS (thoth-ng-5eyq.26.8).
    #[test]
    fn a_damaged_replication_wal_is_a_state_lost_and_a_disk_s_failure_is_not() {
        let open = |dir: &Path| {
            let (fs, syncer) = (Arc::new(RealFs), Syncer::blocking());
            LogStore::<Types>::open(fs, dir, &syncer, SEGMENT_BYTES).map(drop)
        };
        let dir = tempfile::TempDir::new().unwrap();
        open(dir.path()).unwrap();
        let segment = segment_path(dir.path(), 1);
        let mut bytes = std::fs::read(&segment).unwrap();
        // Damage in a segment not the last, which no torn tail explains.
        std::fs::write(segment_path(dir.path(), 2), &bytes).unwrap();
        bytes[0] ^= 0xff;
        std::fs::write(&segment, &bytes).unwrap();
        let damaged = open(dir.path()).unwrap_err();
        assert!(crate::state_lost(&damaged), "{damaged}");
        assert!(damaged.to_string().contains("byte 0"), "{damaged}");
        let gap = tempfile::TempDir::new().unwrap();
        std::fs::copy(&segment, segment_path(gap.path(), 1)).unwrap();
        std::fs::copy(&segment, segment_path(gap.path(), 3)).unwrap();
        let gap = open(gap.path()).unwrap_err();
        assert!(crate::state_lost(&gap), "{gap}");
        assert!(!crate::state_lost(&io::Error::from_raw_os_error(5)));
        let unreadable = io(FsError::Injected {
            op: thoth_engine::fs::OpKind::ReadAt,
            nth: 1,
        });
        assert!(!crate::state_lost(&unreadable), "{unreadable}");
    }

    /// A write the Syncer cannot take is answered with the error at once, not left waiting for
    /// a sync that never comes, and the store takes no more.
    #[test]
    fn a_write_the_syncer_cannot_take_is_answered_and_the_store_takes_no_more() {
        let dir = tempfile::TempDir::new().unwrap();
        let (fs, syncer) = (Arc::new(RealFs), Syncer::stopped());
        let mut store = LogStore::<Types>::open(fs, dir.path(), &syncer, SEGMENT_BYTES).unwrap();
        let entry = |index| {
            let leader = openraft::impls::leader_id_adv::LeaderId {
                term: 1,
                node_id: 0,
            };
            EntryOf::<Types>::new_normal(openraft::LogId::new(leader, index), String::new())
        };
        let (tx, rx) = Types::oneshot();
        let appended = store.append([entry(0)], IOFlushed::signal(tx));
        assert!(appended.now_or_never().unwrap().is_err());
        let answer = rx.now_or_never().expect("the write is answered at once");
        assert!(matches!(answer, Ok(Err(_))), "{answer:?}");
        let (tx, _rx) = Types::oneshot();
        let appended = store.append([entry(1)], IOFlushed::signal(tx));
        assert!(
            appended.now_or_never().unwrap().is_err(),
            "a later write is taken"
        );
    }

    /// A Replication WAL segment of a Shard's Replication group as 0.0.4 writes it, a record of
    /// each kind in it, golden in that release's fixtures: written the same from its values, and
    /// replayed to the log they make, an entry superseded after a truncation and one purged.
    #[test]
    fn a_0_0_4_replication_wal_segment_replays_and_is_written_the_same() {
        use crate::group::{Proposal, Types as G};
        use openraft::{EmptyNode, EntryPayload, Membership};
        use std::collections::BTreeSet;
        let log_id = |term, index| LogIdOf::<G>::new_term_index(term, index);
        let entry = |term, index, payload| EntryOf::<G> {
            log_id: log_id(term, index),
            payload,
        };
        let batch = |op_id: &[u8]| {
            let mut frames = Vec::new();
            let pk = b"doc-1".to_vec();
            let delete = thoth_format::RecordBody::DeleteById { pk };
            let frame = thoth_format::LogRecord {
                seq: 0,
                body: delete,
            };
            frame.encode(&mut frames).unwrap();
            EntryPayload::Normal(Proposal {
                op_id: op_id.to_vec(),
                frames,
                proposed_at_ms: 1_700_000_000_000,
                op_id_retention_ms: 3_600_000,
            })
        };
        // Data Replicas 1 to 3, and a Search-only Replica.
        let nodes = BTreeMap::from([1, 2, 3, 4].map(|n| (n, EmptyNode {})));
        let membership = Membership::new(vec![BTreeSet::from([1, 2, 3])], nodes).unwrap();
        let (begun, vote) = (
            VoteOf::<G>::new_committed(1, 1),
            VoteOf::<G>::new_committed(2, 2),
        );
        let records = [
            record(BEGIN, &(1u64, Some(begun), None::<LogIdOf<G>>)),
            record(ENTRY, &entry(1, 1, EntryPayload::Blank)),
            record(
                ENTRY,
                &entry(1, 2, EntryPayload::Membership(membership.clone())),
            ),
            record(ENTRY, &entry(1, 3, batch(b"op-1"))),
            record(ENTRY, &entry(1, 4, batch(b"op-2"))),
            record(VOTE, &vote),
            record(TRUNCATE, &Some(log_id(1, 3))),
            record(ENTRY, &entry(2, 4, batch(b"op-3"))),
            record(PURGE, &log_id(1, 1)),
        ];
        let bytes: Vec<u8> = records.into_iter().flat_map(Result::unwrap).collect();
        let fixture = crate::golden_0_0_4("wal/00000000000000000001.segment", &bytes);
        let dir = tempfile::TempDir::new().unwrap();
        std::fs::copy(&fixture, segment_path(dir.path(), 1)).unwrap();
        let (fs, syncer) = (Arc::new(RealFs), Syncer::blocking());
        let mut store = LogStore::<G>::open(fs, dir.path(), &syncer, SEGMENT_BYTES).unwrap();
        let state = store.get_log_state().now_or_never().unwrap().unwrap();
        assert_eq!(state.last_purged_log_id, Some(log_id(1, 1)));
        assert_eq!(state.last_log_id, Some(log_id(2, 4)));
        assert_eq!(
            store.read_vote().now_or_never().unwrap().unwrap(),
            Some(vote)
        );
        let held = store.try_get_log_entries(0..).now_or_never().unwrap();
        let want = [
            entry(1, 2, EntryPayload::Membership(membership)),
            entry(1, 3, batch(b"op-1")),
            entry(2, 4, batch(b"op-3")),
        ];
        assert_eq!(held.unwrap(), want);
    }
}

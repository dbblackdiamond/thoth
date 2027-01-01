//! The Catalog's Raft group (ADR-0016, clustering design section 5.2): `openraft`, with its log
//! and snapshots written through the engine's [`Fs`] and its messages carried by the
//! [`Transport`]. An entry is one Catalog [`Change`], and the state machine is the [`Catalog`]
//! it is applied to. A Node asks to join the group with a [`Join`], which any Node passes to the
//! Leader (clustering design section 13), and a Node that is not the Leader [`propose`]s its
//! changes to it. A Node asks another for the Catalog version it has [`reconciled`] to.
//!
//! A run replays from its seed (`tests/raft_replay.rs`): openraft draws its election timeouts
//! from [`Runtime`]'s seed, reads the time from tokio's clock and wakes its tasks in a fixed
//! order, so on one thread in paused time every Node created inside one seed's scope makes the
//! same choices at the same instants. The runtime is `thoth_replication`'s, which every Shard's
//! Replication group runs on too.
pub use thoth_replication::Runtime;

use crate::catalog::{
    Catalog, Change, Collection, CollectionState, Level, NodeAddr, NodeRecord, NodeState, Outcome,
    RELEASE,
};
use crate::transport::{self, Handler, Transport};
use futures_util::stream::{FuturesUnordered, StreamExt, TryStreamExt};
use openraft::async_runtime::WatchReceiver;
use openraft::errors::{
    ClientWriteError, Fatal, ForwardReason, ForwardToLeader, PreconditionFailed, RPCError,
    RaftError, ReplicationClosed, StreamingError, Unreachable,
};
use openraft::metrics::WaitError;
use openraft::network::RPCOption;
use openraft::raft::{
    AppendEntriesRequest, AppendResult, SnapshotResponse, StreamAppendResult, VoteRequest,
    VoteResponse, WriteOption, WriteResponse,
};
use openraft::storage::{EntryResponder, IOFlushed, LogState, RaftStateMachine, Snapshot};
use openraft::type_config::alias::{
    EntryOf, LogIdOf, MembershipOf, SnapshotMetaOf, SnapshotOf, StoredMembershipOf, VoteOf,
};
use openraft::{
    ChangeMembers, EntryPayload, Instant, LogIdOptionExt, OptionalSend, Precondition,
    RaftLogReader, RaftMetrics, RaftNetworkFactory, RaftNetworkV2, RaftSnapshotBuilder,
    StoredMembership,
};
use serde::de::DeserializeOwned;
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, BTreeSet};
use std::fmt::{Debug, Display};
use std::future::Future;
use std::io;
use std::ops::RangeBounds;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::mpsc::SyncSender;
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::Duration;
use thoth_engine::fs::{Fs, FsError, FsFile};
use tokio::sync::watch;
use uuid::Uuid;

openraft::declare_raft_types!(
    /// The Catalog's Raft types: an entry is a Catalog change and its response what applying it
    /// came to; a Node is known by its id and reached at its addresses.
    pub Types:
        D = Change,
        R = Outcome,
        NodeId = NodeId,
        Node = NodeAddr,
        AsyncRuntime = Runtime,
);

pub type Raft = openraft::Raft<Types, StateMachine>;
/// A Node's id, its UUIDv7 as a number (`Uuid::as_u128`).
pub type NodeId = u128;
pub(crate) type LogId = LogIdOf<Types>;
type Vote = VoteOf<Types>;
type Entry = EntryOf<Types>;

pub(crate) const LOG: &str = "raft-log";
pub(crate) const SNAPSHOT: &str = "raft-snapshot";
pub(crate) const COMMITTED: &str = "raft-committed";

fn lock<T>(m: &Mutex<T>) -> MutexGuard<'_, T> {
    m.lock().unwrap_or_else(|p| p.into_inner())
}

fn io(e: FsError) -> io::Error {
    match e {
        FsError::Io(e) => e,
        e => io::Error::other(e),
    }
}

fn cbor(value: &impl Serialize) -> Vec<u8> {
    let mut bytes = Vec::new();
    ciborium::into_writer(value, &mut bytes).expect("CBOR into a Vec does not fail");
    bytes
}

/// Writes `value` as `dir/name`: its CRC-32C then its CBOR ([`write_whole`]).
pub(crate) fn save(
    fs: &dyn Fs,
    dir: &Path,
    (name, point): (&str, &str),
    value: &impl Serialize,
) -> Result<(), FsError> {
    let body = cbor(value);
    let crc = crc32c::crc32c(&body).to_le_bytes();
    write_whole(fs, dir, (name, point), &[&crc, &body])
}

/// Writes `parts` one after the other as `dir/name`, to a `.tmp`, synced, renamed into place,
/// directory synced, with the crash points `{point}.synced`, `.renamed` and `.dir_synced` after
/// each step. A crash leaves the old file or the new one.
pub(crate) fn write_whole(
    fs: &dyn Fs,
    dir: &Path,
    (name, point): (&str, &str),
    parts: &[&[u8]],
) -> Result<(), FsError> {
    let (path, tmp) = (dir.join(name), dir.join(format!("{name}.tmp")));
    written(fs, &tmp, parts)?.sync_data()?;
    fs.crash_point(&format!("{point}.synced"))?;
    fs.rename(&tmp, &path)?;
    fs.crash_point(&format!("{point}.renamed"))?;
    fs.sync_dir(dir)?;
    fs.crash_point(&format!("{point}.dir_synced"))
}

/// A file made at `tmp` of `parts` one after the other, not synced.
fn written(fs: &dyn Fs, tmp: &Path, parts: &[&[u8]]) -> Result<Box<dyn FsFile>, FsError> {
    let mut file = match fs.create(tmp) {
        // A crash before its rename left one.
        Err(FsError::Io(e)) if e.kind() == io::ErrorKind::AlreadyExists => {
            fs.remove(tmp)?;
            fs.create(tmp)?
        }
        file => file?,
    };
    for part in parts {
        file.append(part)?;
    }
    Ok(file)
}

/// [`save`], syncing nothing: a process that stops leaves the file of before or the new one,
/// and a power cut may leave either, or one that does not read.
fn save_unsynced(
    fs: &dyn Fs,
    dir: &Path,
    name: &str,
    value: &impl Serialize,
) -> Result<(), FsError> {
    let body = cbor(value);
    let crc = crc32c::crc32c(&body).to_le_bytes();
    let tmp = dir.join(format!("{name}.tmp"));
    drop(written(fs, &tmp, &[&crc, &body])?);
    fs.rename(&tmp, &dir.join(name))
}

/// What [`save`] wrote as `dir/name`, or `None` if it never did.
pub(crate) fn load<T: DeserializeOwned>(
    fs: &dyn Fs,
    dir: &Path,
    name: &str,
) -> io::Result<Option<T>> {
    let file = match fs.open(&dir.join(name)) {
        Err(FsError::Io(e)) if e.kind() == io::ErrorKind::NotFound => return Ok(None),
        file => file.map_err(io)?,
    };
    let mut bytes = vec![0; file.len() as usize];
    file.read_at(0, &mut bytes).map_err(io)?;
    let corrupt = || io::Error::new(io::ErrorKind::InvalidData, format!("{name}: corrupt"));
    let (crc, body) = bytes.split_at_checked(4).ok_or_else(corrupt)?;
    if crc != crc32c::crc32c(body).to_le_bytes() {
        return Err(corrupt());
    }
    ciborium::from_reader(body).map(Some).map_err(|e| {
        if !later(&e) {
            return io::Error::other(e);
        }
        // A log names the first entry it cannot read.
        #[derive(Deserialize)]
        struct Entries {
            entries: BTreeMap<u64, ciborium::Value>,
        }
        let entries = ciborium::from_reader::<Entries, _>(body).ok();
        let index = entries.and_then(|l| unreadable(l.entries.values()));
        let what = index.map_or(name.to_owned(), |i| format!("{name} entry {i}"));
        io::Error::new(io::ErrorKind::InvalidData, written_later(&what))
    })
}

/// Whether `e`, an error decoding what a Node holds or is sent, is a variant this release does
/// not know, as a later release writes (clustering design section 13.5); not a corrupt one.
fn later(e: &impl Display) -> bool {
    // serde's own words for it, whatever the format.
    e.to_string().contains("unknown variant")
}

/// The index of the first of `entries` that holds a variant this release does not know.
fn unreadable<'a>(entries: impl IntoIterator<Item = &'a ciborium::Value>) -> Option<u64> {
    #[derive(Deserialize)]
    struct Indexed {
        log_id: LogId,
    }
    let mut entries = entries.into_iter();
    let entry = entries.find(|e| e.deserialized::<Entry>().is_err_and(|e| later(&e)))?;
    Some(entry.deserialized::<Indexed>().ok()?.log_id.index())
}

/// Why this Node cannot go on with `what`, which a later release wrote: one it does not start
/// on, or stops on while running ([`cannot_follow`]).
fn written_later(what: &str) -> String {
    format!(
        "{what} was written by a release later than {RELEASE}, which cannot read it: start this \
         Node on that release again (going back is restoring the data directory copied before \
         the upgrade)"
    )
}

/// One Node's Raft log: in memory, and written whole to `raft-log` at each change. A Catalog
/// change is committed by this write: its crash points are `catalog.*`, as the catalog files'
/// before it.
///
/// shortcut: each change rewrites the whole log, which snapshots keep short (openraft purges
/// what a snapshot holds), synced twice on the Raft core's one thread: twice an append-only
/// file's median, its length nearly free (`measure_the_log_append`). Kept, rather than an
/// append-only file or the write off that thread (thoth-ng-yyyx.49, clustering design section
/// 15): the Catalog changes on events, and its timings follow a follower's three writes in a
/// row, of which an append-only file shortens only the last. Revisit if the Catalog comes to
/// change on a timer, or its write outgrows the budget of `catalog::config`.
#[derive(Clone)]
pub struct LogStore {
    fs: Arc<dyn Fs>,
    dir: PathBuf,
    log: Arc<Mutex<Log>>,
}

#[derive(Default, Serialize, Deserialize)]
pub(crate) struct Log {
    pub(crate) vote: Option<Vote>,
    pub(crate) purged: Option<LogId>,
    pub(crate) entries: BTreeMap<u64, Entry>,
    /// The last entry known committed as the log was written, so perhaps not the last this Node
    /// applied: that one is in `raft-committed`, which a power cut may lose. None, and not
    /// written, before the first, and in a log of a release before 0.0.4.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) committed: Option<LogId>,
}

impl LogStore {
    pub fn open(fs: Arc<dyn Fs>, dir: &Path) -> io::Result<Self> {
        fs.create_dir_all(dir).map_err(io)?;
        let log = load(&*fs, dir, LOG)?.unwrap_or_default();
        Ok(Self {
            fs,
            dir: dir.to_owned(),
            log: Arc::new(Mutex::new(log)),
        })
    }

    /// Changes the log, then makes it durable.
    fn change(&self, change: impl FnOnce(&mut Log)) -> io::Result<()> {
        let mut log = lock(&self.log);
        change(&mut log);
        save(&*self.fs, &self.dir, (LOG, "catalog"), &*log).map_err(io)
    }
}

impl RaftLogReader<Types> for LogStore {
    async fn try_get_log_entries<RB: RangeBounds<u64> + Clone + Debug + OptionalSend>(
        &mut self,
        range: RB,
    ) -> io::Result<Vec<Entry>> {
        Ok(lock(&self.log)
            .entries
            .range(range)
            .map(|(_, e)| e.clone())
            .collect())
    }

    async fn read_vote(&mut self) -> io::Result<Option<Vote>> {
        Ok(lock(&self.log).vote)
    }
}

impl openraft::storage::RaftLogStorage<Types> for LogStore {
    type LogReader = Self;

    async fn get_log_state(&mut self) -> io::Result<LogState<Types>> {
        let log = lock(&self.log);
        let last = log.entries.values().next_back().map(|e| e.log_id);
        Ok(LogState {
            last_purged_log_id: log.purged,
            last_log_id: last.or(log.purged),
        })
    }

    async fn get_log_reader(&mut self) -> Self {
        self.clone()
    }

    async fn save_vote(&mut self, vote: &Vote) -> io::Result<()> {
        self.change(|log| log.vote = Some(*vote))
    }

    /// Before each batch of entries is applied. To `raft-committed`, which a process that stops
    /// leaves as it is, synced by nothing: a second durable write per change would put four in a
    /// row on this thread before a follower answers, past the budget of `catalog::config`, and a
    /// position behind, or lost, only leaves this Node to start on an older Catalog. After a power
    /// cut the log's own copy, carried by its next write, is behind by the changes since at most.
    /// So a failure is no reason to stop.
    async fn save_committed(&mut self, committed: Option<LogId>) -> io::Result<()> {
        let mut log = lock(&self.log);
        log.committed = committed;
        if let Err(error) = save_unsynced(&*self.fs, &self.dir, COMMITTED, &committed) {
            tracing::warn!(%error, "the Catalog's committed position is not saved: restarted now with no Leader, this Node would start on an older Catalog");
        }
        Ok(())
    }

    /// The later of the two copies, each only if the log holds that very entry, by term, Leader
    /// and index. One of another history, as of the cluster of one this Node was before it joined,
    /// or of a data directory of before a conversion, would have openraft apply entries that were
    /// never committed, or refuse to start for want of them; one the log purged since is in the
    /// snapshot. A file that does not read, as a power cut may leave it, counts as none.
    async fn read_committed(&mut self) -> io::Result<Option<LogId>> {
        let saved = load::<Option<LogId>>(&*self.fs, &self.dir, COMMITTED);
        let saved = saved.unwrap_or_else(|error| {
            tracing::warn!(%error, "the Catalog's committed position does not read: the log's own is taken");
            None
        });
        let log = lock(&self.log);
        let held = |c: &LogId| log.entries.get(&c.index()).is_some_and(|e| e.log_id == *c);
        Ok(saved.flatten().filter(held).max(log.committed.filter(held)))
    }

    async fn append<I>(&mut self, entries: I, callback: IOFlushed<Types>) -> io::Result<()>
    where
        I: IntoIterator<Item = Entry> + OptionalSend,
        I::IntoIter: OptionalSend,
    {
        let entries = entries.into_iter().map(|e| (e.log_id.index(), e));
        self.change(|log| log.entries.extend(entries))?;
        callback.io_completed(Ok(()));
        Ok(())
    }

    async fn truncate_after(&mut self, last: Option<LogId>) -> io::Result<()> {
        let from = last.map_or(0, |id| id.index() + 1);
        self.change(|log| drop(log.entries.split_off(&from)))
    }

    async fn purge(&mut self, upto: LogId) -> io::Result<()> {
        self.change(|log| {
            log.purged = Some(upto);
            log.entries = log.entries.split_off(&(upto.index() + 1));
        })
    }
}

/// The state machine's state, and its snapshot: the Catalog, and the last entry applied to it.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Applied {
    pub last: Option<LogId>,
    pub membership: StoredMembershipOf<Types>,
    pub catalog: Arc<Catalog>,
}

impl Applied {
    /// Applies `entry`, the next of the log.
    fn apply(&mut self, entry: Entry) -> Outcome {
        self.last = Some(entry.log_id);
        let catalog = Arc::make_mut(&mut self.catalog);
        match entry.payload {
            EntryPayload::Blank => Ok(catalog.version),
            EntryPayload::Normal(change) => catalog.apply(change),
            // Raft's own entry: the Nodes follow it. One that changes them is a Catalog change,
            // so that a version is one Catalog on every Node; the first records the Node that
            // started the cluster, and does not count, and places the Collections of a Server of
            // before, which that Node holds. A Node votes in any config of a joint membership, so
            // a promotion's joint entry is its one version, and the entry that ends the joint
            // membership changes nothing. A Node keeps its state, which is the Catalog's (a
            // draining mark), and one that leaves the membership is recorded `removed`; a drop
            // that only Nodes leaving held back is finished, as their report would. A Node of
            // 0.0.3 or later that records its own new address or release at version 0, so alone
            // and holding nothing else, makes no version either: an upgrade before its join ran
            // leaves it at 0, by which `deploy/kubernetes/cluster/join.sh` tells a new Server.
            EntryPayload::Membership(m) => {
                let voters: BTreeSet<NodeId> = m.voter_ids().collect();
                let next = catalog.version + u64::from(!catalog.nodes.is_empty());
                let record = |(id, addr): (&NodeId, &NodeAddr)| {
                    let (addr, voter) = (addr.clone(), voters.contains(id));
                    let uuid = Uuid::from_u128(*id);
                    let known = catalog.nodes.get(&uuid);
                    let state = known.map_or(NodeState::Active, |n| n.state);
                    let joined = known.map_or(next, |n| n.joined);
                    (
                        uuid,
                        NodeRecord {
                            addr,
                            state,
                            voter,
                            joined,
                        },
                    )
                };
                let nodes: BTreeMap<Uuid, NodeRecord> = m.nodes().map(record).collect();
                let first = catalog.nodes.is_empty();
                // Alone, the Node writes its own record, at its own release: a record v0.0.2
                // wrote still counts, as on the Nodes of v0.0.2 that replayed it.
                let ruled = |n: &NodeRecord| n.addr.release.as_deref().and_then(Level::of);
                let alone = catalog.version == 0
                    && catalog.nodes.keys().eq(nodes.keys())
                    && nodes.values().all(|n| ruled(n) >= Some(Level::FIRST));
                if !first && !alone && catalog.nodes != nodes {
                    catalog.version += 1;
                }
                let left = catalog.nodes.keys().filter(|id| !nodes.contains_key(id));
                let left: Vec<Uuid> = left.copied().collect();
                let leaving = !left.is_empty();
                catalog.removed.extend(left);
                catalog.nodes = nodes;
                // Nodes leaving change the Nodes, so this is in the version counted above.
                if leaving {
                    catalog.take_out_dropped();
                    // Its timing no longer holds back the others' (`Catalog::timing`).
                    let kept = &catalog.nodes;
                    catalog
                        .heartbeats_in_use
                        .retain(|id, _| kept.contains_key(id));
                }
                if first {
                    catalog.place_unplaced();
                }
                let version = catalog.version;
                self.membership = StoredMembership::new(Some(entry.log_id), m);
                Ok(version)
            }
        }
    }

    fn snapshot(self) -> SnapshotOf<Types, Applied> {
        let meta = SnapshotMetaOf::<Types> {
            last_log_id: self.last,
            last_membership: self.membership.clone(),
        };
        Snapshot {
            meta,
            snapshot: self,
        }
    }
}

/// The Catalog, applied from the log. Its state is in memory only: a restart takes it back to
/// its snapshot in `raft-snapshot`, and openraft applies the log again from there, through the
/// committed position the log saved ([`LogStore`]). A data directory converted from catalog files
/// starts from a snapshot of none of the log (`Applied::last` is `None`).
pub struct StateMachine {
    /// What this Node has applied; shared, so the Catalog's readers see it.
    pub applied: Arc<Mutex<Applied>>,
    /// Told after each batch of entries applied and each snapshot installed, when set. A full
    /// channel already holds a notice its reader has not taken: one is enough.
    pub changed: Option<SyncSender<()>>,
    /// The Catalog version its Node has reconciled to, when set: a snapshot that takes the
    /// Catalog back takes it back too.
    pub reconciled: Option<watch::Sender<u64>>,
    snapshots: Arc<Snapshots>,
}

/// The newest snapshot written, so a slow build never writes an older one over it.
struct Snapshots {
    fs: Arc<dyn Fs>,
    dir: PathBuf,
    newest: Mutex<Option<Applied>>,
}

impl Snapshots {
    /// Writes `state` as the snapshot unless a newer one is written already; returns the newest.
    fn save(&self, state: Applied) -> io::Result<SnapshotOf<Types, Applied>> {
        let mut newest = lock(&self.newest);
        if newest.as_ref().is_none_or(|n| n.last < state.last) {
            save(&*self.fs, &self.dir, (SNAPSHOT, "snapshot"), &state).map_err(io)?;
            *newest = Some(state);
        }
        Ok(newest.clone().expect("written above or newer").snapshot())
    }
}

impl StateMachine {
    fn notify(&self) {
        if let Some(changed) = &self.changed {
            let _ = changed.try_send(());
        }
    }

    pub fn open(fs: Arc<dyn Fs>, dir: &Path) -> io::Result<Self> {
        fs.create_dir_all(dir).map_err(io)?;
        let newest: Option<Applied> = load(&*fs, dir, SNAPSHOT)?;
        Ok(Self {
            applied: Arc::new(Mutex::new(newest.clone().unwrap_or_default())),
            changed: None,
            reconciled: None,
            snapshots: Arc::new(Snapshots {
                fs,
                dir: dir.to_owned(),
                newest: Mutex::new(newest),
            }),
        })
    }
}

/// A copy of the state as it was when openraft asked for a snapshot.
pub struct SnapshotBuilder(Applied, Arc<Snapshots>);

impl RaftSnapshotBuilder<Types> for SnapshotBuilder {
    type SnapshotData = Applied;

    async fn build_snapshot(&mut self) -> io::Result<SnapshotOf<Types, Applied>> {
        self.1.save(self.0.clone())
    }
}

impl RaftStateMachine<Types> for StateMachine {
    type SnapshotData = Applied;
    type SnapshotBuilder = SnapshotBuilder;

    async fn applied_state(&mut self) -> io::Result<(Option<LogId>, StoredMembershipOf<Types>)> {
        let applied = lock(&self.applied);
        Ok((applied.last, applied.membership.clone()))
    }

    async fn apply<S>(&mut self, mut entries: S) -> io::Result<()>
    where
        S: futures_util::Stream<Item = io::Result<EntryResponder<Types>>> + Unpin + OptionalSend,
    {
        while let Some((entry, responder)) = entries.try_next().await? {
            let outcome = lock(&self.applied).apply(entry);
            if let Some(responder) = responder {
                responder.send(outcome);
            }
        }
        crate::catalog::publish(&lock(&self.applied).catalog);
        self.notify();
        Ok(())
    }

    async fn get_snapshot_builder(&mut self) -> SnapshotBuilder {
        SnapshotBuilder(lock(&self.applied).clone(), Arc::clone(&self.snapshots))
    }

    async fn install_snapshot(
        &mut self,
        _meta: &SnapshotMetaOf<Types>,
        snapshot: Applied,
    ) -> io::Result<()> {
        self.snapshots.save(snapshot.clone())?;
        crate::catalog::publish(&snapshot.catalog);
        // A recovered Node's Catalog may lack changes this one applied: its Node reconciled the
        // Catalog that holds them only up to the version they share. Before the Catalog shows.
        let version = snapshot.catalog.version;
        if let Some(reconciled) = &self.reconciled {
            reconciled.send_if_modified(|v| {
                let back = *v > version;
                if back {
                    *v = version;
                }
                back
            });
        }
        *lock(&self.applied) = snapshot;
        self.notify();
        Ok(())
    }

    async fn get_current_snapshot(&mut self) -> io::Result<Option<SnapshotOf<Types, Applied>>> {
        Ok(lock(&self.snapshots.newest).clone().map(Applied::snapshot))
    }
}

/// How many low bits of a term and of a log index belong to one recovery of the cluster
/// (clustering design section 13): its terms and log indexes are below `1 << 40` until its first
/// recovery, and from `k << 40` on after its `k`th. A recovery's first term and index are above
/// any the cluster used before, so the other Nodes follow the recovered Node by openraft's own
/// rules, and every Node refuses what is sent under an earlier recovery's term
/// ([`of_this_recovery`]).
const RECOVERY_SHIFT: u32 = 40;

/// The count of recoveries the cluster had when it used `term`.
pub(crate) fn recoveries(term: u64) -> u64 {
    term >> RECOVERY_SHIFT
}

/// What a Node holds in its data directory `dir` while its Raft group is stopped: its snapshot
/// with every entry of its log applied past it, committed or not, as the group applies them once
/// it leads; and the highest term it used.
pub(crate) fn held(fs: &dyn Fs, dir: &Path) -> io::Result<(Applied, u64)> {
    let log: Log = load(fs, dir, LOG)?.unwrap_or_default();
    let applied = past(load(fs, dir, SNAPSHOT)?.unwrap_or_default(), &log);
    let voted = log.vote.map(|v| v.leader_id.term);
    let term = voted.max(applied.last.map(|l| l.leader_id.term));
    Ok((applied, term.unwrap_or_default()))
}

/// `applied` with every entry of `log` past it applied, committed or not.
fn past(mut applied: Applied, log: &Log) -> Applied {
    let from = applied.last.next_index();
    for entry in log.entries.range(from..).map(|(_, e)| e.clone()) {
        // A refused change is applied as the group applies it: as nothing.
        let _ = applied.apply(entry);
    }
    applied
}

/// Where the last entry a Node holds, `last`, stands among those of the cluster's Nodes: of a
/// later recovery first, as each starts its terms above the one before; then, within one recovery,
/// as openraft orders two logs: of the later Leader, by its term, then by its Node id, as one term
/// may have two; then at the higher index. The higher holds every entry committed that the other
/// holds (clustering design section 13.1). A version does not tell: a Leader cut off counts up
/// changes no majority took, past those it lacks (thoth-ng-5eyq.97).
pub(crate) fn order(last: LogId) -> (u64, LogId) {
    (recoveries(last.leader_id.term), last)
}

/// The recovery count and the Catalog version of `held` ([`held`]).
pub(crate) fn lineage(held: &Applied) -> (u64, u64) {
    let term = held.last.map_or(0, |l| l.leader_id.term);
    (recoveries(term), held.catalog.version)
}

/// The state a recovery makes of `held`, which used terms up to `term` ([`held`]): this Node,
/// `id`, the only voter, the Nodes of `lost` out of the membership and every other Node in it
/// as a non-voter. The membership entry that records it is applied under the next recovery's
/// first term and log index, as written by `id` leading then.
pub(crate) fn recovery(held: &Applied, term: u64, id: NodeId, lost: &BTreeSet<NodeId>) -> Applied {
    let start = (recoveries(term) + 1) << RECOVERY_SHIFT;
    let nodes: BTreeMap<NodeId, NodeAddr> = (held.membership.membership().nodes())
        .filter(|(n, _)| !lost.contains(n))
        .map(|(n, addr)| (*n, addr.clone()))
        .collect();
    let membership = MembershipOf::<Types>::new(vec![BTreeSet::from([id])], nodes);
    let membership = membership.expect("the recovered Node is a member");
    let leader = Vote::new_committed(start, id).leader_id;
    let entry = Entry {
        log_id: LogId::new(leader, start),
        payload: EntryPayload::Membership(membership),
    };
    let mut recovered = held.clone();
    let _ = recovered.apply(entry);
    recovered
}

/// Writes the first state of `recovered` ([`recovery`]) to the stopped Raft group of `dir`: the
/// committed vote of the Leader that records it. A cut before it is durable changes nothing; once
/// it is, the group of before is under a vote of the next recovery, whose sender no Node of
/// before follows.
pub(crate) fn write_recovery_vote(fs: &dyn Fs, dir: &Path, recovered: &Applied) -> io::Result<()> {
    let leader = recovered.last.expect("a recovery's log id").leader_id;
    let mut log: Log = load(fs, dir, LOG)?.unwrap_or_default();
    log.vote = Some(Vote::new_committed(leader.term, leader.node_id));
    save(fs, dir, (LOG, "catalog"), &log).map_err(io)
}

/// Writes the rest of `recovered` to the stopped Raft group of `dir`, its vote durable
/// ([`write_recovery_vote`]): the snapshot. Once it is durable the group starts on it, and
/// openraft purges the log beneath it, every entry of which is below its index.
pub(crate) fn write_recovery(fs: &dyn Fs, dir: &Path, recovered: &Applied) -> io::Result<()> {
    save(fs, dir, (SNAPSHOT, "snapshot"), recovered).map_err(io)
}

/// How long a Node listens for a Leader before it takes the cluster to have none, when it
/// recovers the cluster or is asked to promise a recovery. A Leader sends to every Node several
/// times a second.
const LEADER_WAIT: Duration = Duration::from_secs(1);

/// Refused, saying why, while `raft` leads or hears from a Leader within [`LEADER_WAIT`]. A
/// Leader whose voters are lost steps down ([`step_down`]).
pub(crate) async fn no_leader(raft: &Raft) -> Result<(), String> {
    let m = raft.metrics().borrow_watched().clone();
    if m.current_leader == Some(m.id) {
        return Err(format!(
            "this Node is the Leader: once no quorum of its voters has answered it for \
             {QUORUM_LOST_AFTER:?}, it stops leading within an election timeout, and the call \
             can be made again"
        ));
    }
    let before = m.last_leader_contact;
    let heard = move |m: &RaftMetrics<Types>| {
        let contact = m.last_leader_contact;
        m.current_leader == Some(m.id) || (contact.is_some() && contact != before)
    };
    let wait = raft.wait(Some(LEADER_WAIT));
    match wait.metrics(heard, "a Leader").await {
        Ok(m) => Err(format!(
            "this Node hears from a Leader, Node {}: the cluster needs no recovery",
            m.current_leader
                .map_or_else(String::new, |l| Uuid::from_u128(l).to_string())
        )),
        Err(_) => Ok(()),
    }
}

/// A Node's answer to a recovery's [`Message::Promise`].
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Promised {
    /// The Node that answers: another than the one asked holds its cluster address now.
    pub node: NodeId,
    /// The vote it holds as it answers.
    pub vote: Vote,
    /// Why it refuses; `None` when it promised, or would.
    pub refused: Option<String>,
    /// The [`lineage`] of what it holds, read as the recovering Node reads its own: its Catalog
    /// with every entry of its log applied. `(0, 0)` from a Node of a release before it, which
    /// does not report it.
    #[serde(default)]
    pub held: (u64, u64),
    /// The last entry it holds, by which the recovering Node tells the later Catalog ([`order`]).
    /// None from a Node of a release before 0.0.4, told by `held`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last: Option<LogId>,
}

/// How long a Node holds a recovery's ask for its promise while openraft refuses the vote for
/// the lease of the Leader it last heard from: the lease is the election timeout's max, 3 s
/// (`catalog::config`), from that Leader's last message or the Node's start.
const LEASE_WAIT: Duration = Duration::from_secs(3);

/// Asks the Node `node`, at the cluster address `to`, to promise the recovery whose state
/// `recovered` is ([`recovery`]): to hold a durable vote for its Node at its term. With `keep`
/// false, only whether it would, writing nothing. Over a connection made for the ask
/// ([`Transport::call_fresh`]): `Err` unreachable when none is made within [`ASK_WAIT`], and
/// unanswered when no answer comes within [`ASK_WAIT`] once one is; `Ok(Err)` when what answers
/// there does not read the ask, as a Node of an earlier release, which does not know it.
pub async fn ask_promise(
    transport: &dyn Transport,
    to: &str,
    node: NodeId,
    recovered: &Applied,
    keep: bool,
) -> Result<Result<Promised, String>, transport::CallError> {
    let last = recovered.last.expect("a recovery's log id");
    let vote = Vote::new(last.leader_id.term, last.leader_id.node_id);
    let ask = VoteRequest::new(vote, Some(last));
    let message = cbor(&Message::Promise {
        to: node,
        ask,
        keep,
    });
    let answer = transport.call_fresh(to, message, ASK_WAIT).await?;
    let read = ciborium::from_reader::<Result<Promised, String>, _>(answer.as_slice());
    Ok(read.unwrap_or_else(|e| Err(e.to_string())))
}

/// This Node's answer to a recovery's ask for its promise, `ask` naming the recovering Node and
/// its term (clustering design section 13). Refused while it leads or hears from a Leader, while
/// it is in no cluster yet (its join under way), when it is the only voter of its Catalog, as
/// after a recovery it made, when its membership does not list the recovering Node (removed, or
/// named lost by a recovery), while its Raft group is stopped, as while it makes one, and, with
/// `keep`, when it holds a vote at that term or later for another Node. With `keep`, promised
/// once openraft holds its vote for the recovering Node at that term durable, through its own
/// log storage: openraft then refuses any other Leader at that term or below. One ask at a time,
/// through `promising`, so it promises one Node a term: openraft orders one term's votes by node
/// id (`leader_id_adv`), and would grant a second. Each answer reports what it holds, from
/// `applied` and `log`, which the recovering Node checks.
async fn promise(
    raft: &Raft,
    (log, applied): (&LogStore, &Mutex<Applied>),
    promising: &tokio::sync::Mutex<()>,
    to: NodeId,
    ask: VoteRequest<Types>,
    keep: bool,
) -> Promised {
    let me = raft.metrics().borrow_watched().id;
    let holds = || {
        let applied = lock(applied).clone();
        past(applied, &lock(&log.log))
    };
    let answer = |vote: Vote, refused: Option<String>| {
        let holds = holds();
        Promised {
            node: me,
            vote,
            refused,
            held: lineage(&holds),
            last: holds.last,
        }
    };
    let refused = |why: String| answer(raft.metrics().borrow_watched().vote, Some(why));
    if to != me {
        let (me, to) = (Uuid::from_u128(me), Uuid::from_u128(to));
        return refused(format!("this is Node {me}, not Node {to}"));
    }
    if let Err(why) = no_leader(raft).await {
        return refused(why);
    }
    // The membership its log holds: a Node without a Leader applies its log only once one
    // tells it what is committed.
    let membership = raft.metrics().borrow_watched().membership_config.clone();
    if membership.get_node(&me).is_none() {
        return refused("this Node is in no cluster yet: its join is under way".into());
    }
    if membership.voter_ids().eq([me]) {
        return refused(
            "this Node is the only voter of its Catalog, as after a recovery it made: it leads"
                .into(),
        );
    }
    // A lost Node returned on its data directory would recover the Catalog of before.
    let from = ask.vote.leader_id.node_id;
    if membership.get_node(&from).is_none() {
        return refused(format!(
            "Node {} is not in this Node's cluster: it was removed, or named lost by a recovery",
            Uuid::from_u128(from)
        ));
    }
    let _one = promising.lock().await;
    let asked = ask.vote.leader_id;
    let deadline = tokio::time::Instant::now() + LEASE_WAIT;
    loop {
        let stopped = |e: &dyn Display| {
            refused(format!(
                "its Raft group is stopped, as while it makes a recovery itself: {e}"
            ))
        };
        let held = match raft.with_raft_state(|s| *s.vote_ref()).await {
            Ok(held) => held,
            Err(e) => return stopped(&e),
        };
        if !keep {
            return answer(held, None);
        }
        let held_id = held.leader_id;
        if held_id.term >= asked.term && held_id != asked {
            return refused(format!(
                "it holds a vote at term {} (of recovery {}) for Node {}",
                held_id.term,
                recoveries(held_id.term),
                Uuid::from_u128(held_id.node_id)
            ));
        }
        let voted = match raft.vote(ask.clone()).await {
            Ok(voted) => voted,
            Err(e) => return stopped(&e),
        };
        if voted.vote_granted {
            return answer(voted.vote, None);
        }
        if tokio::time::Instant::now() >= deadline {
            return refused(format!(
                "openraft did not grant the vote within {LEASE_WAIT:?}: the lease of the Leader \
                 it last heard from held"
            ));
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
}

/// A Raft message, as the transport carries it: CBOR, as every message between Nodes.
#[derive(Serialize, Deserialize)]
pub(crate) enum Message {
    /// Raft's own messages, each after the id of the Node it is for, which the Node at that
    /// address refuses unless it is that Node ([`for_this_node`]).
    Append(NodeId, AppendEntriesRequest<Types>),
    Vote(NodeId, VoteRequest<Types>),
    PreVote(NodeId, VoteRequest<Types>),
    /// Boxed: it carries the whole Catalog.
    Snapshot(NodeId, Box<(Vote, SnapshotMetaOf<Types>, Applied)>),
    Join(Join),
    /// A Catalog change, from the Node `from`, which is not the Leader; a raise of the cluster
    /// level is the Leader's own ([`write`]). Each message that asks the Leader to change
    /// something names its sender, which it refuses unless a member ([`of_a_member`]).
    Change {
        from: NodeId,
        change: Change,
    },
    /// To the Leader, from the Node `from`: take a vote away.
    Unseat {
        from: NodeId,
        unseat: Unseat,
    },
    /// To the Leader, from the Node `from`: take the Node `node` out of the cluster, `lost` for
    /// good or not. A Leader of an earlier release takes it as not lost, and refuses it.
    Remove {
        from: NodeId,
        node: NodeId,
        #[serde(default, skip_serializing_if = "std::ops::Not::not")]
        lost: bool,
    },
    /// To the Leader: the Nodes it counts down.
    Down,
    /// Asks for the Catalog version the Node has reconciled to, once it reaches this one or
    /// [`REPORT_WAIT`] passes.
    Reconciled(u64),
    /// To the Node `to`, from a Node that recovers the cluster: promise the recovery whose
    /// Node, term and log id `ask` names ([`promise`]); with `keep` false, only say whether it
    /// would.
    Promise {
        to: NodeId,
        ask: VoteRequest<Types>,
        keep: bool,
    },
    /// Asks what the Node's Catalog says of Collection `name` of Tenant `tenant_id`
    /// ([`Listed`]), from a Node that does not speak for the Catalog ([`speaks`]) and follows
    /// `recoveries` recoveries of it. Answered from that Catalog alone, never asked on. Since
    /// 0.0.4: a Node of an earlier release answers an error, as any message it does not know.
    Collection {
        recoveries: u64,
        tenant_id: u64,
        name: String,
    },
}

/// A Node's answer to a [`Message::Collection`].
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub(crate) struct Listed {
    /// Whether it speaks for the Catalog ([`speaks`]): a Collection it does not list is none.
    pub speaks: bool,
    /// Its Catalog, as far as a request reads one: the Collection asked for alone, if listed, the
    /// Nodes, the cluster level and the groups' timings. `None`: it cannot say, as it neither speaks
    /// for the Catalog nor lists the Collection active.
    pub catalog: Option<Catalog>,
}

/// A Node's side of the Raft group's messages: it reaches the other Nodes at their cluster
/// address.
pub struct Network(pub Arc<dyn Transport>);

impl RaftNetworkFactory<Types> for Network {
    type Network = ToNode;

    async fn new_client(&mut self, target: NodeId, node: &NodeAddr) -> ToNode {
        ToNode {
            transport: Arc::clone(&self.0),
            to: node.cluster.clone().unwrap_or_default(),
            id: target,
        }
    }
}

/// The messages to one Node, `id`, at its cluster address `to`. An answer that does not come
/// back within the deadline openraft gives (`RPCOption::soft_ttl`), longer by the message's size
/// ([`transport::deadline`]), or that is an error, makes the Node unreachable to openraft, which
/// then backs off: openraft waits on a call for as long as it runs, so a Node that never answers
/// would otherwise hold its replication for good.
pub struct ToNode {
    transport: Arc<dyn Transport>,
    to: String,
    id: NodeId,
}

impl ToNode {
    async fn call<T: DeserializeOwned>(
        &self,
        message: &Message,
        option: &RPCOption,
    ) -> Result<T, Unreachable<Types>> {
        let unreachable = |e: &dyn Display| Unreachable::from_string(e);
        let message = cbor(message);
        let ttl = transport::deadline(option.soft_ttl(), message.len());
        let answer = transport::call_paced(&*self.transport, &self.to, message);
        let answer = tokio::time::timeout(ttl, answer).await;
        let late = |_| unreachable(&format!("no answer from `{}` within {ttl:?}", self.to));
        let answer = answer.map_err(late)?;
        let answer = answer.map_err(|e: transport::CallError| unreachable(&e))?;
        let answer: Result<T, String> =
            ciborium::from_reader(answer.as_slice()).map_err(|e| unreachable(&e))?;
        answer.map_err(|e| unreachable(&e))
    }
}

impl RaftNetworkV2<Types> for ToNode {
    type SnapshotData = Applied;

    async fn append_entries(
        &mut self,
        rpc: AppendEntriesRequest<Types>,
        option: RPCOption,
    ) -> Result<AppendResult<Types>, RPCError<Types>> {
        // No conflict hint on the wire: the Leader finds the matching entry by search.
        let message = Message::Append(self.id, rpc);
        let appended: StreamAppendResult<Types> = self.call(&message, &option).await?;
        Ok(appended.map_err(Into::into))
    }

    async fn vote(
        &mut self,
        rpc: VoteRequest<Types>,
        option: RPCOption,
    ) -> Result<VoteResponse<Types>, RPCError<Types>> {
        Ok(self.call(&Message::Vote(self.id, rpc), &option).await?)
    }

    async fn pre_vote(
        &mut self,
        rpc: VoteRequest<Types>,
        option: RPCOption,
    ) -> Result<VoteResponse<Types>, RPCError<Types>> {
        Ok(self.call(&Message::PreVote(self.id, rpc), &option).await?)
    }

    async fn full_snapshot(
        &mut self,
        vote: Vote,
        snapshot: SnapshotOf<Types, Applied>,
        _cancel: impl Future<Output = ReplicationClosed> + OptionalSend + 'static,
        option: RPCOption,
    ) -> Result<SnapshotResponse<Types>, StreamingError<Types>> {
        let snapshot = Box::new((vote, snapshot.meta, snapshot.snapshot));
        let message = Message::Snapshot(self.id, snapshot);
        Ok(self.call(&message, &option).await?)
    }
}

/// A Node's request to join the cluster, sent to any Node of it, which passes it to the Leader;
/// from a member, to be reached at `addr` now ([`join`]). It carries no key: the network refuses
/// the call unless both Nodes hold the same cluster key.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Join {
    pub id: NodeId,
    pub addr: NodeAddr,
    /// Asks to be added; without it, only whether the cluster would add it.
    pub add: bool,
    /// Passed on by a Node that is not the Leader, so not passed on again.
    #[serde(default)]
    pub forwarded: bool,
}

/// The cluster's answer to a [`Join`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum JoinAnswer {
    /// The Node is a member of the cluster.
    Member,
    /// The cluster would add it: the answer to a `Join` that does not ask to be added.
    Welcome,
    /// The cluster refuses it, and would again.
    Refused(String),
    /// Not now: the Node named is not reached, no Leader is known, or the membership is changing.
    Retry(String),
}

/// How long a [`Join`] waits for its answer: adding a Node is one Catalog change. A recovery's
/// ask for a promise waits as long for its connection, then as long again for its answer, and so
/// does a promotion's ask of a Move's source (`coordinator::aborts`).
pub(crate) const ASK_WAIT: std::time::Duration = std::time::Duration::from_secs(10);

/// Sends `join` to the Node at the cluster address `to`.
pub async fn ask(transport: &dyn Transport, to: &str, join: &Join) -> JoinAnswer {
    let call = transport.call(to, cbor(&Message::Join(join.clone())));
    let answer = match tokio::time::timeout(ASK_WAIT, call).await {
        Ok(Ok(answer)) => answer,
        Ok(Err(transport::CallError::Refused(_))) => {
            return JoinAnswer::Refused("the two Nodes do not hold the same cluster key".into())
        }
        Ok(Err(e)) => return JoinAnswer::Retry(e.to_string()),
        Err(_) => return JoinAnswer::Retry(format!("no answer from `{to}` within {ASK_WAIT:?}")),
    };
    match ciborium::from_reader::<Result<JoinAnswer, String>, _>(answer.as_slice()) {
        Ok(Ok(answer)) => answer,
        Ok(Err(e)) => JoinAnswer::Retry(e),
        Err(e) => JoinAnswer::Retry(e.to_string()),
    }
}

/// Proposes `change`, from the Node `from`, to the Node at the cluster address `to`, the Leader
/// as the caller knows it: the index of the log entry it committed, and what applying it came
/// to. Refused unless that Node is the Leader and `from` a member; not passed on.
pub async fn propose(
    transport: &dyn Transport,
    to: &str,
    from: NodeId,
    change: &Change,
) -> Result<(u64, Outcome), String> {
    let change = change.clone();
    let message = cbor(&Message::Change { from, change });
    let answer = transport
        .call(to, message)
        .await
        .map_err(|e| e.to_string())?;
    let answer = ciborium::from_reader::<Result<(u64, Outcome), String>, _>(answer.as_slice());
    answer.map_err(|e| e.to_string())?
}

/// How long a Node holds a [`reconciled`] call for the version it asks for.
const REPORT_WAIT: Duration = Duration::from_secs(1);

/// The Catalog version the Node at the cluster address `to` has reconciled to: once it reaches
/// `version`, or [`REPORT_WAIT`] passes.
pub async fn reconciled(transport: &dyn Transport, to: &str, version: u64) -> Result<u64, String> {
    let message = cbor(&Message::Reconciled(version));
    let answer = (transport.call(to, message).await).map_err(|e| e.to_string())?;
    let answer = ciborium::from_reader::<Result<u64, String>, _>(answer.as_slice());
    answer.map_err(|e| e.to_string())?
}

/// How long the Nodes asked what they list of a Collection ([`Message::Collection`]) are waited
/// for.
const LISTED_WITHIN: Duration = Duration::from_secs(1);

/// The Catalog to serve a request naming the Collection that `ask`, a [`Message::Collection`],
/// asks the Nodes at the cluster addresses `to` for, all at once: the first that comes of a Node
/// that speaks for the Catalog ([`speaks`]) and lists it active. Without one within
/// [`LISTED_WITHIN`], or once each answered, the latest of a Node that speaks for the Catalog and
/// does not: not the first, as a Node speaks for up to a heartbeat after a change its Leader has
/// yet to tell it of, a create answered since among them. Without one either, the latest of those
/// that list it active, if later than `held`, the asking Node's version: the Shards refuse a
/// Collection dropped since that one.
pub(crate) async fn listed(
    transport: &dyn Transport,
    to: &[String],
    ask: &Message,
    held: u64,
) -> Option<Catalog> {
    let ask = cbor(ask);
    let mut answers: FuturesUnordered<_> =
        (to.iter().map(|to| transport.call(to, ask.clone()))).collect();
    let (mut none, mut behind): (Option<Catalog>, Option<Catalog>) = (None, None);
    let told = async {
        while let Some(answer) = answers.next().await {
            let answer = answer.ok().and_then(|a| {
                ciborium::from_reader::<Result<Listed, String>, _>(a.as_slice())
                    .ok()?
                    .ok()
            });
            let Some(Listed {
                speaks,
                catalog: Some(catalog),
            }) = answer
            else {
                continue;
            };
            let active = |c: &Collection| c.state == CollectionState::Active;
            let latest = match (speaks, catalog.collections.iter().any(active)) {
                (true, true) => return Some(catalog),
                (true, false) => &mut none,
                (false, _) if catalog.version > held => &mut behind,
                (false, _) => continue,
            };
            if latest.as_ref().is_none_or(|l| catalog.version > l.version) {
                *latest = Some(catalog);
            }
        }
        None
    };
    let told = tokio::time::timeout(LISTED_WITHIN, told).await;
    told.ok().flatten().or(none).or(behind)
}

/// What a Node serves to the others: their Raft messages, answered by `raft`, their Catalog
/// changes, and their [`Join`]s, passed on to the Leader through `transport`, each answered
/// against the Catalog `applied` holds, a recovery's ask for a promise against it and `log`
/// too, the Catalog version it has reconciled to, from `reconciled`, and what it lists of a
/// Collection, `caught_up` telling whether it has caught up since its start. Each arrives through
/// the network, which refused it unless it held this Node's cluster key. An append from its
/// Leader that this release cannot read is told to `stop` ([`cannot_follow`]).
pub fn handler(
    raft: Raft,
    transport: Arc<dyn Transport>,
    log: LogStore,
    applied: Arc<Mutex<Applied>>,
    caught_up: Arc<AtomicBool>,
    reconciled: watch::Receiver<u64>,
    stop: Arc<dyn Fn(String) + Send + Sync>,
) -> Handler {
    let promising = Arc::new(tokio::sync::Mutex::new(()));
    Arc::new(move |request: Vec<u8>| {
        let (raft, transport, log) = (raft.clone(), Arc::clone(&transport), log.clone());
        let (applied, reconciled) = (Arc::clone(&applied), reconciled.clone());
        let (promising, stop) = (Arc::clone(&promising), Arc::clone(&stop));
        let caught_up = Arc::clone(&caught_up);
        Box::pin(async move {
            let message = match ciborium::from_reader::<Message, _>(request.as_slice()) {
                Ok(message) => message,
                Err(e) => {
                    if let Some(why) = cannot_follow(&raft, &request) {
                        stop(why);
                    }
                    return cbor(&Err::<(), _>(e.to_string()));
                }
            };
            serve(
                &raft,
                &*transport,
                &log,
                (&applied, &caught_up),
                &promising,
                reconciled,
                message,
            )
            .await
        })
    })
}

/// Why this Node cannot follow its Raft group any more, if `request`, which it cannot read, is an
/// append for it from the Leader it follows, in that Leader's term, holding an entry of a variant
/// this release does not know, as a later release writes: its log stops before that entry, and
/// its Catalog with it, a raise of the cluster level above its release included (clustering
/// design section 13.5). So is such a snapshot, whose Catalog holds one, as a Node gets once its
/// Leader purged the entries it lacks. Anything else it cannot read gets an error and stops
/// nothing, as it may come from outside the group: from a Node lost or removed, of another term,
/// or sent for another Node at this one's address ([`of_this_recovery`], [`for_this_node`]).
fn cannot_follow(raft: &Raft, request: &[u8]) -> Option<String> {
    #[derive(Deserialize)]
    enum Read {
        Append(NodeId, Appended),
        Snapshot(NodeId, (Vote, ciborium::Value, ciborium::Value)),
    }
    #[derive(Deserialize)]
    struct Appended {
        vote: Vote,
        entries: Vec<ciborium::Value>,
    }
    let (to, vote, what) = match ciborium::from_reader(request).ok()? {
        Read::Append(to, append) => {
            let index = unreadable(&append.entries);
            (to, append.vote, index.map(|i| format!("{LOG} entry {i}")))
        }
        // A snapshot has no entry index to name.
        Read::Snapshot(to, (vote, _, applied)) => {
            let unknown = applied.deserialized::<Applied>().is_err_and(|e| later(&e));
            let what = unknown.then(|| "the Leader's snapshot".to_owned());
            (to, vote, what)
        }
    };
    let metrics = raft.metrics();
    let m = metrics.borrow_watched();
    let followed = to == m.id && m.vote.is_committed() && vote == m.vote;
    Some(written_later(&what.filter(|_| followed)?))
}

/// The answer to `join`: a member already, or added as a non-voter by the Leader, this Node or
/// the one it passes `join` on to through `transport`. A member that asks to be added at other
/// addresses than those recorded, as after a restart on a new port, is recorded at them instead:
/// one membership change (`SetNodes`), so one Catalog change. Refused, a new Node's first ask
/// included, at a cluster address another Node holds, which must leave the cluster first; and
/// for a Node that left it, as `applied` records it (clustering design section 13): it comes
/// back only on an empty data directory, as a new Node.
pub(crate) async fn join(
    raft: &Raft,
    transport: &dyn Transport,
    applied: &Mutex<Applied>,
    join: Join,
) -> JoinAnswer {
    let m = raft.metrics().borrow_watched().clone();
    if let Err(e) = m.running_state {
        return JoinAnswer::Retry(e.to_string());
    }
    let id = Uuid::from_u128(join.id);
    let (catalog, last) = {
        let applied = lock(applied);
        (Arc::clone(&applied.catalog), applied.last)
    };
    if catalog.removed.contains(&id) {
        return JoinAnswer::Refused(format!(
            "Node {id} was removed from the cluster: it joins again only on an empty data \
             directory, as a new Node"
        ));
    }
    if let Some(why) = catalog.refuses_release(id, join.addr.release.as_deref()) {
        tracing::warn!(
            why,
            "a Node of a release earlier than the cluster level is refused"
        );
        return JoinAnswer::Refused(why);
    }
    // Committed: a membership a Leader appended may be lost with it.
    let membership = m.committed_membership_config;
    let recorded = membership.get_node(&join.id);
    if recorded.is_some_and(|r| *r == join.addr || !join.add) {
        return JoinAnswer::Member;
    }
    if membership.voter_ids().next().is_none() {
        return JoinAnswer::Retry("the Node named is not in a cluster yet".into());
    }
    // openraft dials a Node at the address its membership holds: two Nodes there would be one
    // process, its answers counted for both.
    let to = join.addr.cluster.as_ref();
    let held = |(id, a): &(&NodeId, &NodeAddr)| **id != join.id && a.cluster.as_ref() == to;
    if let Some((held, _)) = membership.nodes().find(held) {
        let held = Uuid::from_u128(*held);
        return JoinAnswer::Refused(format!(
            "Node {held} holds that cluster address: remove it from the cluster first"
        ));
    }
    if !join.add {
        return JoinAnswer::Welcome;
    }
    // Proposed only while the log ends at the entry `catalog` was read at: a raise of the
    // cluster level appended since, not applied yet, might refuse the Node's release.
    let read = Precondition::LastLogId { last_log_id: last };
    let nodes = BTreeMap::from([(join.id, join.addr.clone())]);
    // Without waiting for the Node to catch up: it waits itself, and a Leader waiting on a
    // Node that went down would never answer.
    let done = match recorded {
        // As `add_learner`, which takes no precondition.
        None => {
            let add = ChangeMembers::AddNodes(nodes);
            raft.change_membership_if(add, true, [read]).await
        }
        Some(_) => {
            let unchanged = Precondition::LastMembershipLogId {
                last_membership_log_id: *membership.log_id(),
            };
            let set = ChangeMembers::SetNodes(nodes);
            raft.change_membership_if(set, false, [unchanged, read])
                .await
        }
    };
    let e = match done {
        Ok(_) => return JoinAnswer::Member,
        Err(e) => e,
    };
    match e.forward_to_leader().and_then(leader_at) {
        Some(to) if !join.forwarded => {
            let forwarded = Join {
                forwarded: true,
                ..join
            };
            ask(transport, to, &forwarded).await
        }
        _ => JoinAnswer::Retry(e.to_string()),
    }
}

/// The cluster address of the Leader that `forward`, openraft's refusal of a call this Node
/// cannot take, names: none while this Node hands its leadership over ([`step_down`]), as
/// openraft then names the voter it hands it to, which has not taken it and, the network not
/// carrying the hand-over, does not.
pub(crate) fn leader_at(forward: &ForwardToLeader<Types>) -> Option<&str> {
    match forward.reason {
        ForwardReason::LeadershipTransfer => None,
        _ => forward.leader_node.as_ref()?.cluster.as_deref(),
    }
}

/// The voters in join order (clustering design section 13): while this Node is the Leader,
/// each time its metrics change it seats the voters its applied Catalog says
/// ([`Catalog::voters`]): it promotes the first joined Nodes while there are fewer than the
/// voter count allows, and takes the seats of the voters that joined most recently, never its
/// own, while there are more. It ends a joint membership a Leader before it left first. So the
/// Leader that adds a Node, or applies a voter count, seats the voters once that is applied,
/// and if it stops in between, the next Leader does. A change is proposed only while the
/// membership is the one the Catalog was read from. The Leader raises the cluster level the
/// same way ([`raise_level`]): once a Node's release is recorded, and when it comes to lead;
/// unless `raises` is false (`server.raise_cluster_level: manual`), which leaves it to an
/// operator. Runs until the group stops.
pub async fn seat_voters(raft: Raft, applied: Arc<Mutex<Applied>>, raises: bool) {
    let mut metrics = raft.metrics();
    loop {
        let leader = {
            let m = metrics.borrow_watched();
            (m.current_leader == Some(m.id)).then_some(m.id)
        };
        if let Some(leader) = leader {
            seat(&raft, leader, &applied).await;
            if raises {
                raise_level(&raft, &applied).await;
            }
        }
        if metrics.changed().await.is_err() {
            return;
        }
    }
}

/// One step of [`seat_voters`] on the Leader: it raises the cluster level once its applied
/// Catalog says one is due ([`Catalog::level_due`]): every Node records a release at or above
/// it, the Leader's own included, so every Node reads the change, which is new in the release
/// that adds the level (clustering design section 13.5). Proposed only while the log ends at
/// the entry that Catalog was read at ([`write_at`]). Whether it is still due is checked again
/// when the change is applied, alike on every Node. A step that fails, as one that finds the
/// log moved on, is tried again at the next change of the metrics: the entry it found, applied.
async fn raise_level(raft: &Raft, applied: &Mutex<Applied>) {
    let (level, last) = {
        let applied = lock(applied);
        (applied.catalog.level_due(RELEASE), applied.last)
    };
    // A Catalog read at no entry holds no Node, so has no level due.
    let (Some(level), Some(last)) = (level, last) else {
        return;
    };
    match write_at(raft, Change::RaiseLevel { level }, last).await {
        Ok(written) => match written.response {
            Ok(_) => tracing::info!(%level, "the cluster level is raised"),
            Err(why) => tracing::debug!(why, "the cluster level is not raised"),
        },
        Err(e) => tracing::debug!(error = %e, "the cluster level is not raised yet"),
    }
}

/// Proposes `change` only while the log ends at `last`, the entry the Catalog it was decided on
/// was read at, as a join is ([`join`]): a raise of the cluster level must not follow a join
/// appended since and not applied yet, which may record a Node of an earlier release, then sent
/// a change it cannot read. A log that moved on fails it with
/// [`ClientWriteError::PreconditionFailed`], appending nothing.
async fn write_at(
    raft: &Raft,
    change: Change,
    last: LogId,
) -> Result<WriteResponse<Types>, WriteError> {
    let fatal = |e: Fatal<Types>| -> WriteError { Box::new(RaftError::Fatal(e)) };
    let option = WriteOption::expect_last_log_id(last);
    let mut written = (raft.client_write_many([change], option).await).map_err(fatal)?;
    let written = written.try_next().await.map_err(fatal)?;
    let written = written.ok_or_else(|| fatal(Fatal::Stopped))?;
    written.map_err(|e| Box::new(RaftError::APIError(e)))
}

/// openraft's error for a write, boxed, as it is large.
pub(crate) type WriteError = Box<RaftError<Types, ClientWriteError<Types>>>;

/// The raise of the cluster level an operator asks of this Node, as the Leader
/// (`POST /cluster/level`): to the level due as its applied Catalog reads it at the release it
/// runs ([`Catalog::level_to_raise`]), whichever Node was asked and whatever level it read, so
/// never above the Leader's release; proposed as the Leader's own raise is ([`write_at`]), and
/// while the log has moved on, asked again once the Catalog reads it. The index of the entry
/// the answer stands at, and what it came to: the raise applied, or, none being due, the
/// Catalog as read, or its refusal naming a Node of an earlier release.
async fn raise(raft: &Raft, applied: &Mutex<Applied>) -> Result<(u64, Outcome), WriteError> {
    loop {
        let (catalog, last) = {
            let applied = lock(applied);
            (Arc::clone(&applied.catalog), applied.last)
        };
        let at = last.index().unwrap_or_default();
        let level = match catalog.level_to_raise(RELEASE) {
            Ok(level) => level,
            Err(why) => return Ok((at, Err(why))),
        };
        // A Catalog read at no entry holds no Node, so has no level due.
        let (Some(level), Some(last)) = (level, last) else {
            return Ok((at, Ok(catalog.version)));
        };
        let e = match write_at(raft, Change::RaiseLevel { level }, last).await {
            Ok(written) => return Ok((written.log_id.index(), written.response)),
            Err(e) => e,
        };
        let RaftError::APIError(ClientWriteError::PreconditionFailed(
            PreconditionFailed::LastLogIdMismatch { actual, .. },
        )) = &*e
        else {
            return Err(e);
        };
        // As long as a commit waits: the Node asked waits no longer.
        let wait = raft.wait(Some(crate::catalog::WAIT));
        let read = wait.applied_index_at_least(actual.index(), "the log applied");
        if read.await.is_err() {
            return Err(e);
        }
    }
}

/// Writes `change` on this Node, if it leads: the index of its entry and what applying it came
/// to. A raise of the cluster level is the Leader's own ([`raise`]), whatever level the Node
/// that asked for it read.
pub(crate) async fn write(
    raft: &Raft,
    applied: &Mutex<Applied>,
    change: Change,
) -> Result<(u64, Outcome), WriteError> {
    if let Change::RaiseLevel { .. } = change {
        return raise(raft, applied).await;
    }
    let written = raft.client_write(change).await?;
    Ok((written.log_id.index(), written.data))
}

/// One step of [`seat_voters`] on the Leader `leader`. A step that fails is tried again at the
/// next change of the metrics, as the change it waited for (an entry applied, a Leader's first
/// entry committed) makes one. A voter it leaves out, as a joint membership of an [`Unseat`]'s
/// does, stays a Node, a non-voter, as the cluster never removes one.
async fn seat(raft: &Raft, leader: NodeId, applied: &Mutex<Applied>) {
    let (voters, membership) = {
        let applied = lock(applied);
        let voters = applied.catalog.voters(Uuid::from_u128(leader));
        let voters: BTreeSet<NodeId> = voters.iter().map(Uuid::as_u128).collect();
        (voters, applied.membership.clone())
    };
    let voters = match membership.membership().get_joint_config().as_slice() {
        [] => return,
        [seated] if voters.is_empty() || voters == *seated => return,
        [_] => voters,
        // Ended to the config it was going to.
        [.., last] => last.clone(),
    };
    let unchanged = Precondition::LastMembershipLogId {
        last_membership_log_id: *membership.log_id(),
    };
    let change = ChangeMembers::ReplaceAllVoters(voters.clone());
    match raft.change_membership_if(change, true, [unchanged]).await {
        Ok(_) => tracing::info!(?voters, "the voters are seated"),
        Err(e) => tracing::debug!(error = %e, "the voters are not seated yet"),
    }
}

/// Waits, until `by` if given, until this Node has caught up with the Catalog since its Raft
/// group started: the Leader it follows, or itself, committed an entry of its own term, so every
/// entry committed before that term's too, and this Node applied it. So its Catalog holds all it
/// held before it restarted, which a Catalog applied from its last snapshot may not, nor one
/// whose Leader is heard and whose entries are still to come.
///
/// openraft's own wait first: it covers what this Node's log held, which a message its Leader
/// sent before the restart, read after it, does not.
pub(crate) async fn catch_up(
    raft: &Raft,
    by: Option<tokio::time::Instant>,
) -> Result<RaftMetrics<Types>, WaitError> {
    let left = || by.map(|by| by.saturating_duration_since(tokio::time::Instant::now()));
    raft.wait_for_recovery(left()).await?;
    raft.wait(left()).metrics(caught_up, "caught up").await
}

/// Whether the Node whose metrics are `m` applied an entry committed by the very Leader it follows.
fn caught_up(m: &RaftMetrics<Types>) -> bool {
    let told = m.cluster_committed.as_ref();
    told.is_some_and(|c| c.leader_id == m.vote.leader_id) && m.last_applied.as_ref() >= told
}

/// How long a Node that hears a Leader waits to have applied what that Leader told it is committed,
/// before it takes itself not to speak for the Catalog ([`speaks`]): several writes of its disk at
/// the slowest measured ([`DOWN_AFTER`]), and within [`LISTED_WITHIN`], which it is asked in.
const APPLIED_WITHIN: Duration = Duration::from_millis(500);

/// Whether the Node of `raft` speaks for the Catalog: a Collection its Catalog does not list is
/// none (thoth-ng-5eyq.95). It does once it has caught up since its start (`since`, [`catch_up`])
/// and while it hears a Leader ([`hears`]), having applied all that Leader told it is committed.
/// That last is waited for, [`APPLIED_WITHIN`] at most: each change is told a moment before it is
/// applied, on every Node at about the same time, and on a Node alone too.
pub(crate) async fn speaks(raft: &Raft, since: bool) -> bool {
    if !since || !hears(&raft.metrics().borrow_watched()) {
        return false;
    }
    let applied = raft.wait(Some(APPLIED_WITHIN));
    let applied = applied.metrics(caught_up, "what its Leader told it");
    applied.await.is_ok_and(|m| hears(&m))
}

/// Whether the Node whose metrics are `m` hears a Leader: by a message within [`DOWN_AFTER`], or as
/// it leads and a quorum of its voters answered it within that, itself its only voter included.
/// openraft names the Leader last followed for as long as no other is elected, so `current_leader`
/// says nothing of a Node cut off since.
fn hears(m: &RaftMetrics<Types>) -> bool {
    let leads = m.current_leader == Some(m.id);
    let alone = (m.membership_config.membership().voter_ids()).all(|v| v == m.id);
    let heard = match leads {
        true => m.last_quorum_acked.as_ref(),
        false => m.last_leader_contact.as_ref(),
    };
    let heard = heard.is_some_and(|at| at.elapsed() <= DOWN_AFTER);
    heard || (leads && alone)
}

/// How long a Leader goes without an answer from a quorum of its voters before it steps down
/// ([`step_down`]). Over twice the longest silence a Leader that has its quorum sees: its own
/// write, then a follower's three in a row before it answers (`catalog::config`), 4.6 s at the
/// slowest write measured, 1.15 s while gigabytes are written back; and over three times the
/// longest election timeout, past which a follower that heard nothing campaigns already.
pub const QUORUM_LOST_AFTER: Duration = Duration::from_secs(10);

/// Steps this Node down once it has led for [`QUORUM_LOST_AFTER`] without an answer from a
/// quorum of its voters (clustering design section 5.2). openraft 0.10 never does: such a Leader
/// commits nothing, yet leads until it restarts, sending heartbeats to the Nodes it still
/// reaches, so that neither it nor they take the cluster to have no Leader and a recovery is
/// refused on each ([`no_leader`]), as on the survivor that led when the other voters were lost
/// for good. It hands its leadership to another voter, openraft's one way for a Leader to stop:
/// from then on it sends no heartbeat and takes no change, answering that no Leader is known
/// ([`leader_at`]), and, as no Node acts on a hand-over
/// (the network does not carry it), it campaigns at the next term once an election timeout has
/// passed, leading again only once a quorum votes for it. A Leader that is the only voter is a
/// quorum alone, and never steps down. Runs until the group stops.
pub async fn step_down(raft: Raft) {
    let mut metrics = raft.metrics();
    // The term this Node leads under, since when, and whether it handed it over: openraft
    // reports no quorum's answer before the first.
    let mut led: Option<(u64, tokio::time::Instant, bool)> = None;
    loop {
        let to = {
            let m = metrics.borrow_watched();
            let mut voters = m.membership_config.membership().voter_ids();
            let other = voters.find(|v| *v != m.id);
            match other.filter(|_| m.current_leader == Some(m.id)) {
                None => {
                    led = None;
                    None
                }
                Some(to) => {
                    if led.is_none_or(|(term, ..)| term != m.current_term) {
                        led = Some((m.current_term, tokio::time::Instant::now(), false));
                    }
                    let (_, since, handed) = led.as_mut().expect("set above");
                    let acked = m.last_quorum_acked.as_ref();
                    let quiet = acked.map_or_else(|| since.elapsed(), |at| at.elapsed());
                    let due = !*handed && quiet > QUORUM_LOST_AFTER;
                    *handed |= due;
                    due.then_some(to)
                }
            }
        };
        if let Some(to) = to {
            tracing::warn!(
                after = ?QUORUM_LOST_AFTER,
                "no quorum of the voters answers this Leader: it steps down"
            );
            if raft.trigger().transfer_leader(to).await.is_err() {
                return;
            }
        }
        // A heartbeat: a Leader that hears from no one may see its metrics change no more.
        let changed = tokio::time::timeout(Duration::from_millis(500), metrics.changed()).await;
        if let Ok(Err(_)) = changed {
            return;
        }
    }
}

/// A Node the Leader has had no answer from for this long is down (clustering design section
/// 13): six heartbeats. A Node's answers are held back by its own writes, three in a row at
/// most, 280 ms at the slowest measured under a test suite (`catalog::config`). It is the
/// Leader's view, in its memory only.
pub const DOWN_AFTER: Duration = Duration::from_secs(3);

/// A Node that lacks more of the Leader's log than this is far behind, and takes no seat: as
/// many changes as the Leader keeps between snapshots (`catalog::config`), past which what it
/// lacks may be purged, so that only the whole Catalog would catch it up. The log written whole
/// at this length costs about a millisecond more than at one entry: the syncs cost the rest.
pub const FAR_BEHIND: u64 = 100;

/// A Node as the Leader sees it, from openraft's progress of each Node: when the Node last
/// acknowledged a heartbeat or an append, and the last entry of the Leader's log it holds.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Seen {
    pub voter: bool,
    /// No answer from it for [`DOWN_AFTER`], or none since this Leader was elected. Never the
    /// Leader itself.
    pub down: bool,
    /// How many entries of the Leader's log it lacks.
    pub behind: u64,
}

/// Each Node of the membership as the Leader whose metrics `m` are sees it; `None` unless `m`
/// is a Leader's.
pub fn seen(m: &RaftMetrics<Types>) -> Option<BTreeMap<NodeId, Seen>> {
    let (heartbeat, replication) = (m.heartbeat.as_ref()?, m.replication.as_ref()?);
    let membership = m.membership_config.membership();
    let voters: BTreeSet<NodeId> = membership.voter_ids().collect();
    let held = |log: Option<&LogId>| log.map_or(0, |l| l.index() + 1);
    let last = m.last_log_index.map_or(0, |i| i + 1);
    let seen = |id: &NodeId| {
        let acked = heartbeat.get(id).and_then(Option::as_ref);
        let down = *id != m.id && acked.is_none_or(|at| at.elapsed() > DOWN_AFTER);
        let behind = last.saturating_sub(held(replication.get(id).and_then(Option::as_ref)));
        let voter = voters.contains(id);
        Seen {
            voter,
            down,
            behind,
        }
    };
    Some(membership.nodes().map(|(id, _)| (*id, seen(id))).collect())
}

/// The Node that takes the seat of a voter that loses its vote: `named`, if it may, or else the
/// Node that is up with the most recent Catalog, the lowest id breaking ties. A Node may if it
/// does not vote, is not down and is not far behind. A function of what the Leader sees and
/// nothing else, so the same state gives the same choice.
pub fn successor(seen: &BTreeMap<NodeId, Seen>, named: Option<NodeId>) -> Result<NodeId, String> {
    let unfit = |s: &Seen| {
        if s.voter {
            Some("votes already".to_owned())
        } else if s.down {
            Some(format!("is down: no answer for {DOWN_AFTER:?}"))
        } else if s.behind > FAR_BEHIND {
            let behind = s.behind;
            Some(format!(
                "is far behind: it lacks {behind} Catalog changes, more than {FAR_BEHIND}"
            ))
        } else {
            None
        }
    };
    let Some(id) = named else {
        let fit = seen.iter().filter(|(_, s)| unfit(s).is_none());
        let first = fit.min_by_key(|(id, s)| (s.behind, **id));
        return first
            .map(|(id, _)| *id)
            .ok_or_else(|| "no Node that is up and not far behind can take the seat".into());
    };
    let named = Uuid::from_u128(id);
    match seen.get(&id).map(unfit) {
        None => Err(format!("Node {named} is not in the cluster")),
        Some(Some(why)) => Err(format!("Node {named} {why}")),
        Some(None) => Ok(id),
    }
}

/// A request to the Leader: take the vote from `node`, and give its seat to `successor`, or to
/// the Node [`successor`] chooses.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Unseat {
    pub node: NodeId,
    #[serde(default)]
    pub successor: Option<NodeId>,
}

/// The Leader's answer to an [`Unseat`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum Seated {
    /// The seat is this Node's now; `None` when no seat was filled: the Node named did not vote,
    /// or is out of the cluster.
    To(Option<NodeId>),
    /// Refused, and would be again.
    Refused(String),
    /// Not now: this Node does not lead, or the voters are changing.
    Retry(String),
}

/// Takes the vote from a Node, on the Leader, or with `remove` takes the Node out of the
/// cluster. One membership change, proposed only while the membership is the one the successor
/// was chosen from: its joint entry seats the successor, the entry after it takes the vote away,
/// or the Node out, each a Catalog version. Without `remove` the Node stays a Node, a non-voter.
/// A Leader cut between the two leaves the joint membership, which the next Leader's
/// [`seat_voters`] ends, keeping the Node as a non-voter. Refused for the Leader, which keeps
/// its seat, and when asked by `from` that is not a member ([`of_a_member`]).
///
/// A removal is refused unless the Catalog `applied` holds, read with the membership, marks the
/// Node draining and no Placement names it ([`Catalog::removable`]): a create applied after the
/// mark places nothing on it, so none can before the Node is out. One `lost` for good may hold
/// Replicas its Shards go on without ([`Catalog::removable_lost`]). A voter's seat is filled only
/// when the Nodes left are due as many voters as stay; otherwise its vote just goes. A Node
/// removed already succeeds at once.
async fn unseat(
    raft: &Raft,
    applied: &Mutex<Applied>,
    from: NodeId,
    Unseat { node, successor }: Unseat,
    (remove, lost): (bool, bool),
) -> Seated {
    let m = raft.metrics().borrow_watched().clone();
    let Some(seen) = self::seen(&m) else {
        return Seated::Retry("this Node does not lead".into());
    };
    if let Err(why) = of_a_member(&m, from) {
        return Seated::Refused(why);
    }
    let membership = &m.membership_config;
    let configs = membership.membership().get_joint_config();
    let (catalog, read) = {
        let applied = lock(applied);
        (Arc::clone(&applied.catalog), *applied.membership.log_id())
    };
    if configs.len() > 1 || (remove && read != *membership.log_id()) {
        return Seated::Retry("the voters are changing".into());
    }
    let named = Uuid::from_u128(node);
    let voter = match seen.get(&node) {
        None if remove && catalog.removed.contains(&named) => return Seated::To(None),
        None => return Seated::Refused(format!("Node {named} is not in the cluster")),
        Some(s) if !s.voter && !remove => return Seated::To(None),
        _ if node == m.id => {
            let then = match remove {
                true => ": stop it, and remove it once another Node leads",
                false => "",
            };
            return Seated::Refused(format!("Node {named} leads: it keeps its seat{then}"));
        }
        Some(s) => s.voter,
    };
    let removable = match (remove, lost) {
        (false, _) => Ok(()),
        (true, false) => catalog.removable(named),
        (true, true) => {
            let down = seen.iter().filter(|(_, s)| s.down);
            catalog.removable_lost(named, &down.map(|(id, _)| Uuid::from_u128(*id)).collect())
        }
    };
    if let Err(why) = removable {
        return Seated::Refused(why);
    }
    let due = !remove || {
        let mut left = (*catalog).clone();
        left.nodes.remove(&named);
        left.seats() > left.nodes.values().filter(|n| n.voter).count()
    };
    let mut voters = configs[0].clone();
    voters.remove(&node);
    let mut to = None;
    if voter && due {
        match self::successor(&seen, successor) {
            Ok(id) => to = voters.insert(id).then_some(id),
            Err(why) => return Seated::Refused(why),
        }
    }
    let change = match voter {
        true => ChangeMembers::ReplaceAllVoters(voters),
        false => ChangeMembers::RemoveNodes(BTreeSet::from([node])),
    };
    let unchanged = Precondition::LastMembershipLogId {
        last_membership_log_id: *membership.log_id(),
    };
    match raft
        .change_membership_if(change, !remove, [unchanged])
        .await
    {
        Ok(_) => {
            let successor = to.map(Uuid::from_u128);
            match remove {
                true => tracing::info!(node = %named, ?successor, lost, "a Node left the cluster"),
                false => tracing::info!(node = %named, ?successor, "a voter's seat changed hands"),
            }
            Seated::To(to)
        }
        Err(e) => Seated::Retry(e.to_string()),
    }
}

/// The Nodes this Node counts down, if it leads.
pub fn down(raft: &Raft) -> Option<BTreeSet<NodeId>> {
    let seen = seen(&raft.metrics().borrow_watched())?;
    Some(
        seen.into_iter()
            .filter(|(_, s)| s.down)
            .map(|(id, _)| id)
            .collect(),
    )
}

/// Sends `message` to the Leader `raft` knows of, itself included, through `transport`, and
/// waits `wait` at most for its answer.
async fn to_leader<T: DeserializeOwned>(
    raft: &Raft,
    transport: &dyn Transport,
    message: &Message,
    wait: Duration,
) -> Result<T, String> {
    let to = {
        let metrics = raft.metrics();
        let m = metrics.borrow_watched();
        let leader = m.current_leader.as_ref();
        let leader = leader.and_then(|id| m.membership_config.membership().get_node(id));
        leader.and_then(|n| n.cluster.clone())
    };
    let to = to.ok_or("no Leader is known")?;
    let answer = tokio::time::timeout(wait, transport.call(&to, cbor(message))).await;
    let answer = answer.map_err(|_| format!("no answer from the Leader within {wait:?}"))?;
    let answer = answer.map_err(|e| e.to_string())?;
    ciborium::from_reader::<Result<T, String>, _>(answer.as_slice()).map_err(|e| e.to_string())?
}

/// Asks the Leader for an [`Unseat`], waiting as long as a join (one membership change);
/// `Retry` when it does not answer.
pub async fn ask_unseat(raft: &Raft, transport: &dyn Transport, unseat: Unseat) -> Seated {
    let from = raft.metrics().borrow_watched().id;
    let message = Message::Unseat { from, unseat };
    let answer = to_leader(raft, transport, &message, ASK_WAIT).await;
    answer.unwrap_or_else(Seated::Retry)
}

/// Asks the Leader to take the Node `node` out of the cluster, `lost` for good or not, as
/// [`ask_unseat`].
pub async fn ask_remove(
    raft: &Raft,
    transport: &dyn Transport,
    (node, lost): (NodeId, bool),
) -> Seated {
    let from = raft.metrics().borrow_watched().id;
    let message = Message::Remove { from, node, lost };
    let answer = to_leader(raft, transport, &message, ASK_WAIT).await;
    answer.unwrap_or_else(Seated::Retry)
}

/// Refuses what the Node `from` asks of the Leader whose metrics are `m` unless its membership
/// lists `from`: a Node removed, restarted on its data directory, still knows the Leader and
/// would pass it its changes (clustering design section 13). A Node in the Catalog's `removed`
/// is never listed again.
fn of_a_member(m: &RaftMetrics<Types>, from: NodeId) -> Result<(), String> {
    match m.membership_config.membership().get_node(&from) {
        Some(_) => Ok(()),
        None => Err(format!(
            "Node {} is not in the cluster: the Leader takes no change from it",
            Uuid::from_u128(from)
        )),
    }
}

/// The Nodes the Leader counts down, asked of it; `None` when it does not answer within a
/// second, so that the Node listing never waits long on a Leader cut off. The Leader answers
/// from memory once its one Catalog thread is out of its writes: three in a row at most, 280 ms
/// at the slowest measured under a test suite, not a write-back of gigabytes.
pub async fn ask_down(raft: &Raft, transport: &dyn Transport) -> Option<BTreeSet<NodeId>> {
    let wait = Duration::from_secs(1);
    to_leader(raft, transport, &Message::Down, wait).await.ok()
}

/// Refuses a Raft message to a Node whose term is `mine` that was sent under an earlier
/// recovery's term: by a Node lost for good, or one that has not followed the recovered Node yet,
/// which must not draw this one back to the Catalog of before. Refuses too one that carries a log
/// id of an earlier recovery than its term's, by its index: its sender took a later recovery's
/// vote without its snapshot, and must neither lead nor be elected on the log of before.
fn of_this_recovery(message: &Message, mine: u64) -> Result<(), &'static str> {
    let (vote, ids) = match message {
        Message::Append(_, rpc) => {
            let first = rpc.entries.first().map(|e| e.log_id);
            (&rpc.vote, [rpc.prev_log_id, first])
        }
        Message::Vote(_, rpc) | Message::PreVote(_, rpc) => (&rpc.vote, [rpc.last_log_id, None]),
        Message::Snapshot(_, message) => (&message.0, [message.1.last_log_id, None]),
        // Not Raft's: answered as the Node's own state stands.
        Message::Join(_)
        | Message::Change { .. }
        | Message::Unseat { .. }
        | Message::Remove { .. }
        | Message::Down
        | Message::Reconciled(_)
        | Message::Promise { .. }
        | Message::Collection { .. } => return Ok(()),
    };
    let sent = recoveries(vote.leader_id.term);
    if sent < recoveries(mine) {
        return Err("sent under a term of before the cluster's last recovery");
    }
    if ids.iter().flatten().any(|id| recoveries(id.index()) < sent) {
        return Err("a log of before the cluster's last recovery, under a term of after it");
    }
    Ok(())
}

/// Refuses a Raft message for another Node than `me`: the sender's membership holds that Node
/// at this one's cluster address, as when a Server on an empty volume takes the stable name of
/// a Node still listed, and that Node's log is not this one's.
fn for_this_node(message: &Message, me: NodeId) -> Result<(), String> {
    let to = match message {
        Message::Append(to, _)
        | Message::Vote(to, _)
        | Message::PreVote(to, _)
        | Message::Snapshot(to, _) => *to,
        _ => return Ok(()),
    };
    match to == me {
        true => Ok(()),
        false => Err(format!(
            "this is Node {}, not Node {}: they share a cluster address",
            Uuid::from_u128(me),
            Uuid::from_u128(to)
        )),
    }
}

async fn serve(
    raft: &Raft,
    transport: &dyn Transport,
    log: &LogStore,
    (applied, caught_up): (&Mutex<Applied>, &AtomicBool),
    promising: &tokio::sync::Mutex<()>,
    mut reconciled: watch::Receiver<u64>,
    message: Message,
) -> Vec<u8> {
    fn answer<T: Serialize>(answer: Result<T, impl Display>) -> Vec<u8> {
        cbor(&answer.map_err(|e| e.to_string()))
    }
    let (me, term) = {
        let metrics = raft.metrics();
        let m = metrics.borrow_watched();
        (m.id, m.current_term)
    };
    if let Err(why) = for_this_node(&message, me) {
        return answer::<()>(Err(why));
    }
    if let Err(why) = of_this_recovery(&message, term) {
        return answer::<()>(Err(why));
    }
    match message {
        Message::Append(_, rpc) => answer(
            (raft.append_entries(rpc).await)
                .map(|r| -> StreamAppendResult<Types> { r.map_err(Into::into) }),
        ),
        Message::Vote(_, rpc) => answer(raft.vote(rpc).await),
        Message::PreVote(_, rpc) => answer(raft.pre_vote(rpc).await),
        Message::Snapshot(_, message) => {
            let (vote, meta, snapshot) = *message;
            answer(
                raft.install_full_snapshot(vote, Snapshot { meta, snapshot })
                    .await,
            )
        }
        Message::Join(message) => answer(Ok::<_, String>(
            join(raft, transport, applied, message).await,
        )),
        Message::Change { from, change } => {
            if let Err(why) = of_a_member(&raft.metrics().borrow_watched(), from) {
                return answer::<()>(Err(why));
            }
            answer(write(raft, applied, change).await)
        }
        Message::Unseat { from, unseat: u } => answer(Ok::<_, String>(
            unseat(raft, applied, from, u, (false, false)).await,
        )),
        Message::Remove { from, node, lost } => {
            let remove = Unseat {
                node,
                successor: None,
            };
            answer(Ok::<_, String>(
                unseat(raft, applied, from, remove, (true, lost)).await,
            ))
        }
        Message::Down => answer(down(raft).ok_or("this Node does not lead")),
        Message::Reconciled(version) => {
            let reached = reconciled.wait_for(|v| *v >= version);
            let _ = tokio::time::timeout(REPORT_WAIT, reached).await;
            answer(Ok::<_, String>(*reconciled.borrow()))
        }
        Message::Promise { to, ask, keep } => {
            let promised = promise(raft, (log, applied), promising, to, ask, keep).await;
            answer(Ok::<_, String>(promised))
        }
        Message::Collection {
            recoveries: followed,
            tenant_id,
            name,
        } => {
            // Before the Catalog it vouches for. A Node that has yet to follow a recovery the
            // one asking follows is of the cluster of before: it cannot say.
            let speaks = speaks(raft, caught_up.load(Ordering::SeqCst)).await;
            let same = recoveries(term) >= followed;
            let held = Arc::clone(&lock(applied).catalog);
            let listed = held.collection(tenant_id, &name).cloned();
            let active = (listed.as_ref()).is_some_and(|c| c.state == CollectionState::Active);
            let catalog = (same && (speaks || active)).then(|| Catalog {
                version: held.version,
                nodes: held.nodes.clone(),
                level: held.level,
                replication_heartbeat_ms: held.replication_heartbeat_ms,
                heartbeats_in_use: held.heartbeats_in_use.clone(),
                collections: listed.into_iter().collect(),
                ..Default::default()
            });
            answer(Ok::<_, String>(Listed {
                speaks: speaks && same,
                catalog,
            }))
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use openraft::type_config::alias::{EntryPayloadOf, InstantOf};
    use std::pin::Pin;

    /// thoth-ng-5eyq.107: a Raft message to a Node gone, each call to which fails at once, fails when
    /// it did as the call waited for a connection: at its own deadline, or after 2 s where that is
    /// sooner. So openraft, which sends the next 200 ms after, sends no more of them.
    #[tokio::test(start_paused = true)]
    async fn a_raft_message_to_a_node_gone_fails_no_sooner_than_when_it_waited_for_it() {
        let node = ToNode {
            transport: Arc::new(transport::Gone),
            to: "gone".into(),
            id: 2,
        };
        for ms in [500, 1_500, 20_000] {
            let option = RPCOption::new(Duration::from_millis(ms));
            let asked = tokio::time::Instant::now();
            assert!(node.call::<()>(&Message::Down, &option).await.is_err());
            let waited = option.soft_ttl().min(Duration::from_secs(2));
            assert_eq!(asked.elapsed(), waited, "{ms}");
        }
    }

    /// thoth-ng-5eyq.128: a Raft message waits for its answer as long as openraft's deadline says and
    /// as its bytes take at 4 MiB a second: 16 s more for the most a Batch holds, and for one that
    /// carries next to nothing no longer, so that a Node that answers none holds its replication no
    /// longer than it did.
    #[tokio::test(start_paused = true)]
    async fn a_raft_message_waits_for_its_answer_longer_by_its_size() {
        let network = transport::InMemoryNetwork::new(0, Default::default());
        network.serve("mute", Arc::new(|_| Box::pin(std::future::pending())));
        let node = ToNode {
            transport: network.transport("here"),
            to: "mute".into(),
            id: 2,
        };
        let option = RPCOption::new(Duration::from_millis(500));
        for (mib, longer) in [(0, 0), (1, 250), (64, 16_000)] {
            let (id, names) = (Uuid::nil(), vec!["x".repeat(mib << 20)]);
            let change = Change::FieldDictionary { id, names };
            let message = Message::Change { from: 1, change };
            let asked = tokio::time::Instant::now();
            assert!(node.call::<()>(&message, &option).await.is_err());
            let waited = asked.elapsed().as_millis();
            assert_eq!(waited, 375 + longer, "{mib} MiB");
        }
    }

    #[test]
    fn a_snapshot_that_takes_the_catalog_back_takes_the_reconciled_version_back() {
        let dir = tempfile::tempdir().unwrap();
        let mut state = StateMachine::open(Arc::new(thoth_engine::fs::RealFs), dir.path()).unwrap();
        let reconciled = watch::Sender::new(7);
        state.reconciled = Some(reconciled.clone());
        let at = |version| Applied {
            catalog: Arc::new(Catalog {
                version,
                ..Default::default()
            }),
            ..Default::default()
        };
        let rt = tokio::runtime::Builder::new_current_thread()
            .build()
            .unwrap();
        let meta = SnapshotMetaOf::<Types>::default();
        rt.block_on(state.install_snapshot(&meta, at(9))).unwrap();
        assert_eq!(*reconciled.borrow(), 7, "ahead: reconciled to 7 still");
        rt.block_on(state.install_snapshot(&meta, at(5))).unwrap();
        assert_eq!(
            *reconciled.borrow(),
            5,
            "back: reconciled to the version both hold"
        );
    }

    #[test]
    fn a_seat_goes_to_the_named_node_if_it_may_or_to_the_most_recent_up_node_lowest_id_first() {
        let node = |voter, down, behind| Seen {
            voter,
            down,
            behind,
        };
        // 1 votes; 2 is down; 3 is far behind; 4 and 6 lack one change, 5 two.
        let mut seen = BTreeMap::from([
            (1, node(true, false, 0)),
            (2, node(false, true, 0)),
            (3, node(false, false, FAR_BEHIND + 1)),
            (4, node(false, false, 1)),
            (5, node(false, false, 2)),
            (6, node(false, false, 1)),
        ]);
        assert_eq!(successor(&seen, None), Ok(4));
        assert_eq!(successor(&seen, Some(5)), Ok(5));
        for (named, why) in [
            (1, "votes already"),
            (2, "is down"),
            (3, "is far behind"),
            (7, "not in the cluster"),
        ] {
            let refused = successor(&seen, Some(named)).unwrap_err();
            assert!(refused.contains(why), "{refused}");
        }
        // At the limit a Node is not far behind; with no Node fit, the seat is not filled.
        seen.insert(3, node(false, false, FAR_BEHIND));
        assert_eq!(successor(&seen, Some(3)), Ok(3));
        seen.retain(|id, _| *id <= 2);
        assert!(successor(&seen, None).is_err());
    }

    fn log_id(term: u64, index: u64) -> LogId {
        LogId::new(Vote::new_committed(term, 1).leader_id, index)
    }

    #[test]
    fn a_membership_keeps_each_node_s_draining_mark_and_records_the_nodes_that_left() {
        let membership = |ids: &[NodeId]| {
            let nodes: BTreeMap<NodeId, NodeAddr> =
                ids.iter().map(|id| (*id, NodeAddr::default())).collect();
            let m = MembershipOf::<Types>::new(vec![BTreeSet::from([1])], nodes).unwrap();
            EntryPayload::Membership(m)
        };
        let mut applied = Applied::default();
        for (index, payload) in [
            membership(&[1, 2, 3]),
            EntryPayload::Normal(Change::Drain {
                node: Uuid::from_u128(2),
                draining: true,
            }),
            membership(&[1, 2]),
        ]
        .into_iter()
        .enumerate()
        {
            let log_id = log_id(1, index as u64);
            applied.apply(Entry { log_id, payload }).unwrap();
        }
        let catalog = &applied.catalog;
        let states: Vec<NodeState> = catalog.nodes.values().map(|n| n.state).collect();
        assert_eq!(states, [NodeState::Active, NodeState::Draining]);
        assert_eq!(catalog.removed, BTreeSet::from([Uuid::from_u128(3)]));
        // The first entry does not count; the mark and the Node leaving do.
        assert_eq!(catalog.version, 2);
    }

    /// A Node leaving the cluster takes its Replication groups' timing out of the Catalog with
    /// it, in the same entry, so it holds back no other Node's.
    #[test]
    fn a_node_that_leaves_takes_its_timing_in_use_with_it() {
        let membership = |ids: &[NodeId]| {
            let nodes: BTreeMap<NodeId, NodeAddr> =
                ids.iter().map(|id| (*id, NodeAddr::default())).collect();
            let m = MembershipOf::<Types>::new(vec![BTreeSet::from([1])], nodes).unwrap();
            EntryPayload::Membership(m)
        };
        let mut applied = Applied::default();
        let entry = |index, payload| Entry {
            log_id: log_id(1, index),
            payload,
        };
        applied.apply(entry(0, membership(&[1, 2, 3]))).unwrap();
        for id in [2, 3] {
            let timing = crate::catalog::Timing::of(1_000 * id as u64);
            Arc::make_mut(&mut applied.catalog)
                .heartbeats_in_use
                .insert(Uuid::from_u128(id), timing);
        }
        applied.apply(entry(1, membership(&[1, 2]))).unwrap();
        let kept: Vec<Uuid> = applied.catalog.heartbeats_in_use.keys().copied().collect();
        assert_eq!(kept, [Uuid::from_u128(2)]);
    }

    /// A Collection `name` of `shards` Shards, as its create carries it.
    fn collection(name: &str, shards: u32) -> crate::catalog::Collection {
        crate::catalog::Collection {
            tenant_id: 1,
            name: name.into(),
            id: Uuid::now_v7(),
            state: crate::catalog::CollectionState::Active,
            shards: crate::catalog::shard_ranges(shards),
            fields: BTreeMap::new(),
            dropped_fields: BTreeSet::new(),
            field_ids: None,
            active: Vec::new(),
            reported: Default::default(),
            codebooks: Default::default(),
            version: 0,
            data_replicas: 1,
            search_replicas: None,
            activation_replicas: None,
        }
    }

    fn creating(c: &crate::catalog::Collection) -> Change {
        Change::Create {
            collection: c.clone(),
            max_collections: u32::MAX,
        }
    }

    /// The membership of Nodes 1, 2 and 3, the three voting.
    fn three() -> EntryPayloadOf<Types> {
        let nodes: BTreeMap<NodeId, NodeAddr> =
            (1..=3).map(|id| (id, NodeAddr::default())).collect();
        let m = MembershipOf::<Types>::new(vec![BTreeSet::from([1, 2, 3])], nodes).unwrap();
        EntryPayload::Membership(m)
    }

    /// What applying `log` from its start makes, each entry under term 1.
    fn applied(log: &[EntryPayloadOf<Types>]) -> Applied {
        let mut applied = Applied::default();
        for (index, payload) in log.iter().cloned().enumerate() {
            let log_id = log_id(1, index as u64);
            applied.apply(Entry { log_id, payload }).unwrap();
        }
        applied
    }

    /// thoth-ng-5eyq.97: of two last entries, the one a majority may have taken past the other's
    /// is after it, whatever their indexes: of a later recovery, of a later term, or of one term's
    /// later Leader, which the Leaders of one term are told apart by.
    #[test]
    fn the_last_entries_of_two_nodes_are_ordered_by_recovery_then_leader_then_index() {
        let at = |term, node, index| LogId::new(Vote::new_committed(term, node).leader_id, index);
        let first = 1 << RECOVERY_SHIFT;
        let ordered = [
            at(3, 2, 200),
            at(4, 1, 190),
            at(4, 1, 191),
            at(4, 2, 12),
            at(first, 1, first),
            at(first + 1, 1, first + 1),
        ];
        assert!(ordered.windows(2).all(|w| order(w[0]) < order(w[1])));
    }

    #[test]
    fn a_drop_held_back_only_by_a_node_a_recovery_takes_out_finishes_with_the_recovery() {
        use crate::catalog::CollectionState;
        let ids: Vec<Uuid> = (1..=3).map(Uuid::from_u128).collect();
        let a = collection("a", 3);
        let dropped = |node| EntryPayload::Normal(Change::Dropped { id: a.id, node });
        // Three Shards, one on each Node. Nodes 1 and 2 report the drop; 3, down, does not.
        let log = [
            three(),
            EntryPayload::Normal(creating(&a)),
            EntryPayload::Normal(Change::Drop(a.id)),
            dropped(ids[0]),
            dropped(ids[1]),
        ];
        let before = applied(&log);
        let c = before.catalog.collection(1, "a").unwrap();
        let placed: Vec<&BTreeSet<Uuid>> = c.shards.iter().map(|s| &s.placement).collect();
        let none = BTreeSet::new();
        assert_eq!(placed, [&none, &none, &BTreeSet::from([ids[2]])]);
        assert_eq!(c.state, CollectionState::Dropping);
        // Node 3 is lost for good with the voter 2: the recovery's membership finishes the drop,
        // in the one version it counts, and the name is free again.
        let lost = BTreeSet::from([2, 3]);
        let recovered = recovery(&before, 1, 1, &lost);
        assert_eq!(recovered.catalog.collections, []);
        assert_eq!(recovered.catalog.version, before.catalog.version + 1);
        let mut catalog = (*recovered.catalog).clone();
        assert!(catalog.apply(creating(&collection("a", 3))).is_ok());
        // Every Node applying the same log reaches the same Catalog.
        assert_eq!(recovery(&applied(&log), 1, 1, &lost), recovered);
    }

    #[test]
    fn a_drop_no_node_of_the_cluster_is_placed_on_finishes_as_it_is_applied() {
        use crate::catalog::CollectionState;
        // b's one Shard on Node 1, c's two on Nodes 2 and 3.
        let (b, c) = (collection("b", 1), collection("c", 2));
        let log = [
            three(),
            EntryPayload::Normal(creating(&b)),
            EntryPayload::Normal(creating(&c)),
        ];
        // Nodes 1 and 2 are lost for good: no Node left is placed on b, which has no Node to
        // report its drop. Applied, the drop finishes at once, in its own version.
        let recovered = recovery(&applied(&log), 1, 3, &BTreeSet::from([1, 2]));
        let mut catalog = (*recovered.catalog).clone();
        let version = catalog.version + 1;
        assert_eq!(catalog.apply(Change::Drop(b.id)), Ok(version));
        assert_eq!(catalog.collection(1, "b"), None);
        assert_eq!(catalog.version, version);
        assert!(catalog.apply(creating(&collection("b", 1))).is_ok());
        // Node 3, left, is placed on c: its drop waits for its report.
        catalog.apply(Change::Drop(c.id)).unwrap();
        let held = catalog.collection(1, "c").unwrap();
        assert_eq!(held.state, CollectionState::Dropping);
    }

    /// A Leader heard is not enough, nor an older commit it tells first, all of it applied, as its
    /// first append after a restart may: only an entry of its own, applied, says that this Node
    /// lacks nothing committed before it led. One term may have two Leaders, told apart by their
    /// Node ids (thoth-ng-5eyq.104).
    #[test]
    fn a_node_has_caught_up_once_it_applied_an_entry_of_the_leader_it_follows() {
        let has = |told: Option<LogId>, applied: Option<LogId>| {
            let mut m = RaftMetrics::<Types>::new_initial(3);
            m.vote = Vote::new_committed(5, 1);
            (m.cluster_committed, m.last_applied) = (told, applied);
            caught_up(&m)
        };
        let (older, own) = (log_id(4, 10), log_id(5, 12));
        let other = LogId::new(Vote::new_committed(5, 2).leader_id, 12);
        assert!(!has(None, Some(older)), "heard");
        assert!(!has(Some(older), Some(older)), "an older commit");
        assert!(!has(Some(other), Some(other)), "the term's other Leader's");
        assert!(!has(Some(own), Some(older)), "not applied yet");
        assert!(has(Some(own), Some(own)));
    }

    /// A Node hears a Leader by its messages, not by the name of the one it last followed, which
    /// openraft keeps of one cut off, nor as a Leader no quorum answers. The only voter needs no
    /// answer (thoth-ng-5eyq.95).
    #[test]
    fn a_node_cut_off_from_the_leader_it_last_followed_hears_none() {
        let ago = |secs| {
            let now = <InstantOf<Types> as openraft::Instant>::now();
            Some((now - Duration::from_secs(secs)).into())
        };
        let metrics = |id: NodeId, voters: &[NodeId]| {
            let mut m = RaftMetrics::<Types>::new_initial(id);
            m.vote = Vote::new_committed(5, 1);
            m.current_leader = Some(1);
            let nodes: BTreeMap<_, _> = (1..4).map(|n| (n, NodeAddr::default())).collect();
            let voters = vec![voters.iter().copied().collect()];
            let membership = MembershipOf::<Types>::new(voters, nodes).unwrap();
            m.membership_config = Arc::new(StoredMembershipOf::<Types>::new(None, membership));
            m
        };
        let follows = |contact| {
            let mut m = metrics(3, &[1, 2, 3]);
            m.last_leader_contact = contact;
            m
        };
        assert!(hears(&follows(ago(1))));
        assert!(!hears(&follows(ago(5))), "cut off since");
        assert!(!hears(&follows(None)), "not heard since its vote");
        let leads = |voters: &[NodeId], acked| {
            let mut m = metrics(1, voters);
            m.last_quorum_acked = acked;
            m
        };
        assert!(hears(&leads(&[1, 2, 3], ago(1))));
        assert!(!hears(&leads(&[1, 2, 3], ago(5))), "no quorum");
        assert!(!hears(&leads(&[1, 2, 3], None)), "no quorum yet");
        assert!(hears(&leads(&[1], None)), "the only voter");
    }

    /// Of the Nodes asked for a Collection, one that speaks for the Catalog and lists it has the
    /// last word, though another, behind itself, listed it before, or one that speaks for the
    /// Catalog too answered before that it does not, as one its Leader has yet to tell of the
    /// create does. Without one, once each answered or a second passed, one that speaks for the
    /// Catalog says that there is none; else the latest Catalog that lists it serves, if later than
    /// the asking Node's. One that answers an error, as a Node of an earlier release does, or none
    /// says nothing (thoth-ng-5eyq.95).
    #[test]
    fn of_the_nodes_asked_for_a_collection_one_that_speaks_for_the_catalog_has_the_last_word() {
        /// By address, how late each Node answers what; a Node not listed is not reached.
        struct Asked(BTreeMap<&'static str, (u64, Result<Listed, String>)>);
        impl Transport for Asked {
            fn call(&self, to: &str, _: Vec<u8>) -> transport::Answer {
                let (to, answer) = (to.to_owned(), self.0.get(to).cloned());
                Box::pin(async move {
                    let (late, answer) = answer.ok_or(transport::CallError::Unreachable(to))?;
                    tokio::time::sleep(Duration::from_millis(late)).await;
                    Ok(cbor(&answer))
                })
            }
            fn call_fresh(&self, _: &str, _: Vec<u8>, _: Duration) -> transport::Answer {
                unreachable!()
            }
            fn while_gone(&self, _: &str) -> Pin<Box<dyn Future<Output = ()> + Send>> {
                unreachable!()
            }
        }
        // Its Catalog, listing the Collection active, dropping or not at all.
        let says = |speaks, version, state: Option<CollectionState>| {
            let listed = state.map(|state| Collection {
                state,
                ..collection("notes", 1)
            });
            let catalog = Catalog {
                version,
                collections: listed.into_iter().collect(),
                ..Default::default()
            };
            Ok(Listed {
                speaks,
                catalog: Some(catalog),
            })
        };
        let lists = |speaks| move |version| says(speaks, version, Some(CollectionState::Active));
        let (behind, speaks) = (lists(false), lists(true));
        let none = |version| says(true, version, None);
        let dropping = |version| says(true, version, Some(CollectionState::Dropping));
        let unsaid = Ok(Listed {
            speaks: false,
            catalog: None,
        });
        let earlier = Err("unknown variant `Collection`".to_owned());
        let told = |nodes: &[(u64, Result<Listed, String>)], held| {
            let names = ["a", "b", "c", "d"];
            let to = names.map(str::to_owned);
            let asked = Asked(names.into_iter().zip(nodes.iter().cloned()).collect());
            let rt = tokio::runtime::Builder::new_current_thread()
                .enable_time()
                .start_paused(true)
                .build()
                .unwrap();
            let ask = Message::Collection {
                recoveries: 0,
                tenant_id: 1,
                name: "notes".into(),
            };
            rt.block_on(async {
                let began = tokio::time::Instant::now();
                let told = listed(&asked, &to, &ask, held).await;
                let told = told.map(|c| (c.version, c.collections.first().map(|c| c.state)));
                (told, began.elapsed().as_millis() / 100)
            })
        };
        let (hung, slow) = (10_000, 500);
        let active = |version| Some((version, Some(CollectionState::Active)));
        for before in [behind(9), none(11), dropping(11)] {
            let nodes = [(0, before), (slow, speaks(12)), (hung, none(12))];
            assert_eq!(told(&nodes, 8), (active(12), 5));
        }
        // Taken back by a recovery: its word all the same.
        assert_eq!(
            told(&[(0, behind(9)), (slow, speaks(7))], 8),
            (active(7), 5)
        );
        // The latest of those that speak and do not list it, though one behind does.
        let nodes = [(0, none(11)), (slow, dropping(12)), (0, behind(9))];
        let is_dropping = Some((12, Some(CollectionState::Dropping)));
        assert_eq!(told(&nodes, 8), (is_dropping, 5));
        let nodes = [(0, none(11)), (hung, speaks(12))];
        assert_eq!(told(&nodes, 8), (Some((11, None)), 10), "a second at most");
        let none_speaks = [(0, behind(11)), (0, behind(9)), (0, earlier.clone())];
        assert_eq!(told(&none_speaks, 8), (active(11), 0));
        assert_eq!(told(&none_speaks, 11), (None, 0), "no later than its own");
        let nodes = [(0, behind(9)), (hung, speaks(12))];
        assert_eq!(told(&nodes, 8), (active(9), 10));
        assert_eq!(told(&[(0, unsaid), (0, earlier)], 8), (None, 0));
        assert_eq!(told(&[], 8), (None, 0), "none reached");
    }

    /// The committed position a start applies the log up to is an entry the log holds, the later of
    /// its file's and the log's own copy. A file that does not read, as a power cut may leave it,
    /// counts as none and stops no start; nor does a position past the log's end, of another
    /// history at an index the log holds, or purged since, as each is in a file left behind by a
    /// log it is not of (thoth-ng-5eyq.101).
    #[test]
    fn the_committed_position_read_is_an_entry_the_log_holds_and_a_file_that_does_not_read_is_none()
    {
        use openraft::storage::RaftLogStorage;
        use thoth_engine::fs::RealFs;
        let dir = tempfile::tempdir().unwrap();
        let rt = tokio::runtime::Builder::new_current_thread().build();
        let rt = rt.unwrap();
        let open = || LogStore::open(Arc::new(RealFs), dir.path()).unwrap();
        let read = || rt.block_on(open().read_committed()).unwrap();
        let entries = |log: &mut Log, range: std::ops::Range<u64>| {
            log.entries.extend(range.map(|index| {
                let (log_id, payload) = (log_id(1, index), EntryPayload::Blank);
                (index, Entry { log_id, payload })
            }));
        };
        assert_eq!(read(), None);
        let mut store = open();
        store.change(|log| entries(log, 0..5)).unwrap();
        rt.block_on(store.save_committed(Some(log_id(1, 2))))
            .unwrap();
        // The log's next write carries it.
        store.change(|log| entries(log, 5..6)).unwrap();
        rt.block_on(store.save_committed(Some(log_id(1, 4))))
            .unwrap();
        assert_eq!(read(), Some(log_id(1, 4)));
        let (file, own) = (dir.path().join(COMMITTED), Some(log_id(1, 2)));
        let whole = std::fs::read(&file).unwrap();
        for torn in [0, 3, whole.len() - 1] {
            std::fs::write(&file, &whole[..torn]).unwrap();
            assert_eq!(read(), own, "{torn} bytes of it");
        }
        std::fs::write(&file, vec![0; whole.len()]).unwrap();
        assert_eq!(read(), own, "its length alone");
        for other in [log_id(1, 6), log_id(2, 4), log_id(1 << RECOVERY_SHIFT, 4)] {
            save_unsynced(&RealFs, dir.path(), COMMITTED, &Some(other)).unwrap();
            assert_eq!(read(), own, "{other}");
        }
        std::fs::remove_file(&file).unwrap();
        assert_eq!(read(), own);
        rt.block_on(store.purge(log_id(1, 4))).unwrap();
        assert_eq!(read(), None, "purged");
    }

    /// The Catalog's append as a follower makes it, the whole `raft-log` written and synced at
    /// each, at log lengths up to past the snapshot interval; beside it, the committed position
    /// written before each change is applied, not synced, and one entry appended to an open file
    /// and synced, what an append-only log would cost. Each Change creates a Collection
    /// of 16 Shards, 4 text fields under the default analyzer, a vector and 4 filters. Run in
    /// release, on the disk under test:
    /// `THOTH_RAFT_LOG_DIR=/path cargo test --release -p thoth-server --lib measure_the_log_append -- --ignored --nocapture`
    #[test]
    #[ignore]
    fn measure_the_log_append() {
        use crate::catalog::{
            shard_ranges, Collection, CollectionState, FieldDecl, Metric, VectorDecl,
        };
        use std::time::Instant;
        use thoth_engine::fs::RealFs;
        let rounds: usize = std::env::var("THOTH_RAFT_ROUNDS").map_or(200, |v| v.parse().unwrap());
        let root = std::env::var("THOTH_RAFT_LOG_DIR")
            .map_or_else(|_| std::env::temp_dir(), PathBuf::from);
        let dir = tempfile::tempdir_in(root).unwrap();
        let text = FieldDecl {
            text: Some(Default::default()),
            ..FieldDecl::default()
        };
        let mut fields: BTreeMap<String, FieldDecl> = (0..4)
            .map(|i| (format!("text_{i}"), text.clone()))
            .collect();
        for i in 0..4 {
            let filter = FieldDecl {
                filter: true,
                ..FieldDecl::default()
            };
            fields.insert(format!("filter_{i}"), filter);
        }
        let vector = FieldDecl {
            vector: Some(VectorDecl {
                dims: 768,
                metric: Metric::Cosine,
            }),
            ..FieldDecl::default()
        };
        fields.insert("embedding".into(), vector);
        let entry = |index: u64| Entry {
            log_id: log_id(1, index),
            payload: EntryPayload::Normal(Change::Create {
                collection: Collection {
                    tenant_id: 1,
                    name: format!("collection-{index}"),
                    id: Uuid::now_v7(),
                    state: CollectionState::Active,
                    shards: shard_ranges(16),
                    fields: fields.clone(),
                    dropped_fields: BTreeSet::new(),
                    field_ids: None,
                    active: Vec::new(),
                    reported: Default::default(),
                    codebooks: Default::default(),
                    version: 0,
                    data_replicas: 1,
                    search_replicas: None,
                    activation_replicas: None,
                },
                max_collections: u32::MAX,
            }),
        };
        let ms = |d: Duration| d.as_secs_f64() * 1e3;
        let report = |what: &str, mut took: Vec<Duration>| {
            took.sort_unstable();
            let at = |q: f64| ms(took[((took.len() - 1) as f64 * q) as usize]);
            eprintln!(
                "{what}: p50 {:.2} ms, p90 {:.2}, p99 {:.2}, max {:.2} ({} rounds)",
                at(0.5),
                at(0.9),
                at(0.99),
                ms(*took.last().unwrap()),
                took.len()
            );
        };
        for entries in [1, 10, 50, 100, 200] {
            let log = Log {
                vote: Some(Vote::new_committed(1, 1)),
                purged: None,
                entries: (0..entries).map(|i| (i, entry(i))).collect(),
                committed: None,
            };
            let bytes = cbor(&log).len();
            let mut took = Vec::with_capacity(rounds);
            for _ in 0..rounds {
                let t = Instant::now();
                save(&RealFs, dir.path(), (LOG, "catalog"), &log).unwrap();
                took.push(t.elapsed());
            }
            let encode = Instant::now();
            for _ in 0..rounds {
                crc32c::crc32c(&cbor(&log));
            }
            let encode = ms(encode.elapsed()) / rounds as f64;
            report(
                &format!("{entries} entries, {bytes} bytes, encode {encode:.2} ms; written whole"),
                took,
            );
        }
        let mut took = Vec::with_capacity(rounds);
        for i in 0..rounds {
            let t = Instant::now();
            save_unsynced(&RealFs, dir.path(), COMMITTED, &Some(log_id(1, i as u64))).unwrap();
            took.push(t.elapsed());
        }
        report("the committed position written", took);
        let one = cbor(&entry(0));
        let mut file = RealFs.create(&dir.path().join("append-only")).unwrap();
        let mut took = Vec::with_capacity(rounds);
        for _ in 0..rounds {
            let t = Instant::now();
            file.append(&one).unwrap();
            file.sync_data().unwrap();
            took.push(t.elapsed());
        }
        report(&format!("one entry of {} bytes appended", one.len()), took);
    }

    /// From Node 1, to Node 2.
    fn append(term: u64, prev: Option<LogId>) -> Message {
        let rpc = AppendEntriesRequest {
            vote: Vote::new_committed(term, 1),
            prev_log_id: prev,
            entries: Vec::new(),
            leader_commit: None,
        };
        Message::Append(2, rpc)
    }

    fn vote(term: u64, last: Option<LogId>) -> Message {
        Message::Vote(2, VoteRequest::new(Vote::new(term, 1), last))
    }

    #[test]
    fn a_node_refuses_a_raft_message_for_another_node_at_its_address() {
        assert!(for_this_node(&append(1, None), 2).is_ok());
        assert!(for_this_node(&vote(1, None), 3).is_err());
        assert!(for_this_node(&append(1, None), 3).is_err());
        assert!(for_this_node(&Message::Down, 3).is_ok());
    }

    #[test]
    fn a_node_refuses_what_is_sent_under_an_earlier_recovery_or_on_a_log_of_before_it() {
        let first = 1 << RECOVERY_SHIFT;
        let (recovered, before) = (Some(log_id(first, first)), Some(log_id(9, 30)));
        // Before any recovery, and within one.
        assert!(of_this_recovery(&append(9, before), 9).is_ok());
        assert!(of_this_recovery(&append(first + 2, recovered), first + 2).is_ok());
        assert!(of_this_recovery(&vote(first + 3, recovered), first + 1).is_ok());
        // From the recovered Node to a Node of before, which follows it.
        assert!(of_this_recovery(&append(first + 1, recovered), 9).is_ok());
        // From a Node of before to a recovered one.
        assert!(of_this_recovery(&append(9, before), first + 1).is_err());
        assert!(of_this_recovery(&vote(10, before), first + 1).is_err());
        // A later recovery's term on a log of before, to any Node.
        assert!(of_this_recovery(&vote(first + 2, before), 9).is_err());
        let blank = Some(log_id(first + 2, 31));
        assert!(of_this_recovery(&append(first + 2, blank), 9).is_err());
    }
}

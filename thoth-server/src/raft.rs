//! The Catalog's Raft group (ADR-0016, clustering design section 5.2): `openraft`, with its log
//! and snapshots written through the engine's [`Fs`] and its messages carried by the
//! [`Transport`]. The state machine is a stand-in that keeps the entries it applies, until the
//! Catalog itself is applied from the log (thoth-ng-yyyx.7).
//!
//! A run replays from its seed (`tests/raft_replay.rs`): openraft draws its election timeouts
//! from [`Runtime`]'s seed, reads the time from tokio's clock and wakes its tasks in a fixed
//! order, so on one thread in paused time every Node created inside one seed's scope makes the
//! same choices at the same instants.
mod runtime;

pub use runtime::Runtime;

use crate::transport::{self, Handler, Transport};
use futures_util::TryStreamExt;
use openraft::errors::{RPCError, ReplicationClosed, StreamingError, Unreachable};
use openraft::network::RPCOption;
use openraft::raft::{
    AppendEntriesRequest, AppendResult, SnapshotResponse, StreamAppendResult, VoteRequest,
    VoteResponse,
};
use openraft::storage::{EntryResponder, IOFlushed, LogState, RaftStateMachine, Snapshot};
use openraft::type_config::alias::{
    EntryOf, LogIdOf, SnapshotMetaOf, SnapshotOf, StoredMembershipOf, VoteOf,
};
use openraft::{
    EntryPayload, OptionalSend, RaftLogReader, RaftNetworkFactory, RaftNetworkV2,
    RaftSnapshotBuilder, StoredMembership,
};
use serde::de::DeserializeOwned;
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
use std::fmt::{Debug, Display};
use std::future::Future;
use std::io;
use std::ops::RangeBounds;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex, MutexGuard};
use thoth_engine::fs::{Fs, FsError};

openraft::declare_raft_types!(
    /// The Catalog's Raft types. A Node is known by its number; an entry of the stand-in state
    /// machine is a `u64`.
    pub Types:
        D = u64,
        R = (),
        Node = (),
        AsyncRuntime = Runtime,
);

pub type Raft = openraft::Raft<Types, StateMachine>;
pub type NodeId = u64;
type LogId = LogIdOf<Types>;
type Vote = VoteOf<Types>;
type Entry = EntryOf<Types>;

const LOG: &str = "raft-log";
const SNAPSHOT: &str = "raft-snapshot";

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

/// Writes `value` as `dir/name` the way the catalog writes its versions: its CRC-32C then its
/// CBOR, to a `.tmp`, synced, renamed into place, directory synced. A crash leaves the old
/// file or the new one.
fn save(fs: &dyn Fs, dir: &Path, name: &str, value: &impl Serialize) -> Result<(), FsError> {
    let body = cbor(value);
    let (path, tmp) = (dir.join(name), dir.join(format!("{name}.tmp")));
    // A crash before the rename may have left one.
    match fs.remove(&tmp) {
        Err(FsError::Io(e)) if e.kind() == io::ErrorKind::NotFound => {}
        r => r?,
    }
    let mut file = fs.create(&tmp)?;
    file.append(&crc32c::crc32c(&body).to_le_bytes())?;
    file.append(&body)?;
    file.sync_data()?;
    drop(file);
    fs.rename(&tmp, &path)?;
    fs.sync_dir(dir)
}

/// What [`save`] wrote as `dir/name`, or `None` if it never did.
fn load<T: DeserializeOwned>(fs: &dyn Fs, dir: &Path, name: &str) -> io::Result<Option<T>> {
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
    ciborium::from_reader(body)
        .map(Some)
        .map_err(io::Error::other)
}

/// One Node's Raft log: in memory, and written whole to `raft-log` at each change.
///
/// shortcut: each change rewrites the whole log, which snapshots keep short (openraft purges
/// what a snapshot holds); an append-only file once the Catalog's change rate calls for one.
#[derive(Clone)]
pub struct LogStore {
    fs: Arc<dyn Fs>,
    dir: PathBuf,
    log: Arc<Mutex<Log>>,
}

#[derive(Default, Serialize, Deserialize)]
struct Log {
    vote: Option<Vote>,
    purged: Option<LogId>,
    entries: BTreeMap<u64, Entry>,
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
        save(&*self.fs, &self.dir, LOG, &*log).map_err(io)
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

/// The stand-in state machine's state, and its snapshot: the entries applied, in log order.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Applied {
    pub last: Option<LogId>,
    pub membership: StoredMembershipOf<Types>,
    pub entries: Vec<u64>,
}

impl Applied {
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

/// The stand-in for the Catalog. Its state is in memory only: a restart takes it back to its
/// snapshot in `raft-snapshot`, and openraft applies the log again from there.
pub struct StateMachine {
    /// What this Node has applied; shared, so a test can read it.
    pub applied: Arc<Mutex<Applied>>,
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
            save(&*self.fs, &self.dir, SNAPSHOT, &state).map_err(io)?;
            *newest = Some(state);
        }
        Ok(newest.clone().expect("written above or newer").snapshot())
    }
}

impl StateMachine {
    pub fn open(fs: Arc<dyn Fs>, dir: &Path) -> io::Result<Self> {
        fs.create_dir_all(dir).map_err(io)?;
        let newest: Option<Applied> = load(&*fs, dir, SNAPSHOT)?;
        Ok(Self {
            applied: Arc::new(Mutex::new(newest.clone().unwrap_or_default())),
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
            {
                let mut applied = lock(&self.applied);
                applied.last = Some(entry.log_id);
                match entry.payload {
                    EntryPayload::Blank => {}
                    EntryPayload::Normal(value) => applied.entries.push(value),
                    EntryPayload::Membership(m) => {
                        applied.membership = StoredMembership::new(Some(entry.log_id), m)
                    }
                }
            }
            if let Some(responder) = responder {
                responder.send(());
            }
        }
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
        *lock(&self.applied) = snapshot;
        Ok(())
    }

    async fn get_current_snapshot(&mut self) -> io::Result<Option<SnapshotOf<Types, Applied>>> {
        Ok(lock(&self.snapshots.newest).clone().map(Applied::snapshot))
    }
}

/// A Raft message, as the transport carries it: CBOR, as every message between Nodes.
#[derive(Serialize, Deserialize)]
enum Message {
    Append(AppendEntriesRequest<Types>),
    Vote(VoteRequest<Types>),
    PreVote(VoteRequest<Types>),
    Snapshot(Vote, SnapshotMetaOf<Types>, Applied),
}

/// A Node's side of the Raft group's messages: it reaches the other Nodes by their number.
pub struct Network(pub Arc<dyn Transport>);

impl RaftNetworkFactory<Types> for Network {
    type Network = ToNode;

    async fn new_client(&mut self, target: NodeId, _node: &()) -> ToNode {
        ToNode {
            transport: Arc::clone(&self.0),
            to: target.to_string(),
        }
    }
}

/// The messages to one Node. An answer that does not come back, or that is an error, makes the
/// Node unreachable to openraft, which then backs off.
///
/// shortcut: `RPCOption`'s deadlines are not enforced, because the in-memory transport answers
/// or fails at once; the HTTP/2 transport must enforce them.
pub struct ToNode {
    transport: Arc<dyn Transport>,
    to: String,
}

impl ToNode {
    async fn call<T: DeserializeOwned>(&self, message: &Message) -> Result<T, Unreachable<Types>> {
        let unreachable = |e: &dyn Display| Unreachable::from_string(e);
        let answer = self.transport.call(&self.to, cbor(message)).await;
        let answer = answer.map_err(|e: transport::Unreachable| unreachable(&e))?;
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
        _option: RPCOption,
    ) -> Result<AppendResult<Types>, RPCError<Types>> {
        // No conflict hint on the wire: the Leader finds the matching entry by search.
        let appended: StreamAppendResult<Types> = self.call(&Message::Append(rpc)).await?;
        Ok(appended.map_err(Into::into))
    }

    async fn vote(
        &mut self,
        rpc: VoteRequest<Types>,
        _option: RPCOption,
    ) -> Result<VoteResponse<Types>, RPCError<Types>> {
        Ok(self.call(&Message::Vote(rpc)).await?)
    }

    async fn pre_vote(
        &mut self,
        rpc: VoteRequest<Types>,
        _option: RPCOption,
    ) -> Result<VoteResponse<Types>, RPCError<Types>> {
        Ok(self.call(&Message::PreVote(rpc)).await?)
    }

    async fn full_snapshot(
        &mut self,
        vote: Vote,
        snapshot: SnapshotOf<Types, Applied>,
        _cancel: impl Future<Output = ReplicationClosed> + OptionalSend + 'static,
        _option: RPCOption,
    ) -> Result<SnapshotResponse<Types>, StreamingError<Types>> {
        let message = Message::Snapshot(vote, snapshot.meta, snapshot.snapshot);
        Ok(self.call(&message).await?)
    }
}

/// What a Node serves to the others' [`ToNode`]: their Raft messages, answered by `raft`.
pub fn handler(raft: Raft) -> Handler {
    Arc::new(move |request: Vec<u8>| {
        let raft = raft.clone();
        Box::pin(async move { serve(&raft, &request).await })
    })
}

async fn serve(raft: &Raft, request: &[u8]) -> Vec<u8> {
    fn answer<T: Serialize>(answer: Result<T, impl Display>) -> Vec<u8> {
        cbor(&answer.map_err(|e| e.to_string()))
    }
    let message = match ciborium::from_reader::<Message, _>(request) {
        Ok(message) => message,
        Err(e) => return answer::<()>(Err(e)),
    };
    match message {
        Message::Append(rpc) => answer(
            (raft.append_entries(rpc).await)
                .map(|r| -> StreamAppendResult<Types> { r.map_err(Into::into) }),
        ),
        Message::Vote(rpc) => answer(raft.vote(rpc).await),
        Message::PreVote(rpc) => answer(raft.pre_vote(rpc).await),
        Message::Snapshot(vote, meta, snapshot) => answer(
            raft.install_full_snapshot(vote, Snapshot { meta, snapshot })
                .await,
        ),
    }
}

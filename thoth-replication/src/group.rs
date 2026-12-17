//! A Shard's Replication group (replication design, sections 4 and 9): openraft, each Replica's
//! Replication WAL ([`LogStore`]), and a [`StateMachine`] that hands the committed entries, in
//! their order, to the Replica's Engine Shard (`Shard::apply_committed`, INVARIANTS.md RS1).
//!
//! A write ([`Replica::write`]) is checked and encoded once, on the Primary Replica
//! (`Shard::prepare_replicated`), proposed with the time and Op id retention every Replica
//! applies it under, committed once a majority of the Data Replicas hold it durably in their
//! Replication WAL, and answered, with its Seq range, once the Primary Replica's Engine has
//! applied it: its Canonical group commit and directory publication done. Every other Replica
//! applies it on its own. Nothing reaches an Engine before its group committed it, so an entry
//! only an old Primary Replica's WAL held is truncated without ever reaching its Engine
//! (INVARIANTS.md RS2).
//!
//! Every Replication group of a process runs on the one seeded [`Runtime`], each Raft under its
//! own seed, and its Replication WAL is synced by the process's one [`crate::Syncer`]: a group adds
//! no thread.
use crate::wal::LogStore;
use crate::Runtime;
use futures_util::{FutureExt, Stream, TryStreamExt};
use openraft::errors::{ClientWriteError, RaftError};
use openraft::network::NetSnapshot;
use openraft::storage::{ApplyResponder, EntryResponder, RaftStateMachine};
use openraft::type_config::alias::{LogIdOf, SnapshotMetaOf, SnapshotOf, StoredMembershipOf};
use openraft::{
    EmptyNode, EntryPayload, OptionalSend, RaftLogReader, RaftNetworkFactory, RaftSnapshotBuilder,
    SnapshotPolicy, StoredMembership,
};
use serde::{Deserialize, Serialize};
use std::collections::VecDeque;
use std::future::Future;
use std::io;
use std::pin::{pin, Pin};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::task::{Context, Poll, Wake};
use std::time::{Duration, Instant};
use thoth_engine::clock::Clock;
use thoth_engine::config::EngineConfig;
use thoth_engine::log::{Ack, AppendError, Appended, CommittedBatch, ReplicatedBatch, Shard};
use thoth_format::{EntryId, RecordBody};
use tokio::sync::{OwnedSemaphorePermit, Semaphore};

openraft::declare_raft_types!(
    /// A Shard's Replication group's Raft types: an entry carries one Batch as its Primary
    /// Replica proposed it, and its response is what applying it came to. A Primary term is
    /// the Raft term, and at most one Primary Replica is elected in each (`leader_id_std`), so
    /// an entry is named by its Primary term and index alone, as its `BatchCommit` records it.
    pub Types:
        D = Proposal,
        R = Response,
        NodeId = NodeId,
        Node = EmptyNode,
        LeaderId = openraft::impls::leader_id_std::LeaderId<u64, NodeId>,
        AsyncRuntime = Runtime,
);

pub type Raft = openraft::Raft<Types, StateMachine>;
/// A Replica's id in its Replication group: its Node's id, as the Catalog's group names Nodes.
pub type NodeId = u128;
type LogId = LogIdOf<Types>;

/// The Raft configuration of a Shard's Replication group: a heartbeat every second and an
/// election timeout of 3 to 4 s (design section 11, from spike thoth-ng-5eyq.20), and no Shard
/// snapshot.
///
/// shortcut: no Shard snapshot, so the Replication WAL is never purged and a Replica is caught
/// up from it alone; snapshots and the purge come with thoth-ng-5eyq.8.
pub fn config() -> Arc<openraft::Config> {
    let config = openraft::Config {
        cluster_name: "shard".to_owned(),
        heartbeat_interval: 1_000,
        election_timeout_min: 3_000,
        election_timeout_max: 4_000,
        snapshot_policy: SnapshotPolicy::Never,
        ..Default::default()
    };
    Arc::new(config.validate().expect("a valid Raft configuration"))
}

/// A Batch as its Shard's Primary Replica proposes it: checked and encoded once
/// (`Shard::prepare_replicated`), with the time it was proposed at and the Op id retention
/// period it is proposed under, which every Replica applies it with (RS1).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Proposal {
    #[serde(with = "bytes")]
    pub op_id: Vec<u8>,
    /// The Batch's mutation frames at Seq 0.
    #[serde(with = "bytes")]
    pub frames: Vec<u8>,
    pub proposed_at_ms: u64,
    pub op_id_retention_ms: u64,
}

impl std::fmt::Display for Proposal {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "a Batch of {} frame bytes under Op id {:?}, proposed at {} ms",
            self.frames.len(),
            String::from_utf8_lossy(&self.op_id),
            self.proposed_at_ms
        )
    }
}

/// What applying a committed entry came to on one Replica.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Response {
    pub outcome: Outcome,
    /// From handing the entry to this Replica's Engine to its answer: the Canonical group
    /// commit and the directories' publication. Zero for an entry without a Batch.
    pub canonical_commit: Duration,
}

/// What applying a committed entry came to: the same on every Replica (RS1).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum Outcome {
    /// The entry's Batch, at its Seq range; `deduped` if an earlier entry under its Op id
    /// wrote it, inside retention.
    Batch {
        first_seq: u64,
        last_seq: u64,
        deduped: bool,
    },
    /// The Op id was used inside retention for a Batch of other content: nothing written.
    OpIdConflict,
    /// A blank entry or a Membership change: no Batch.
    NoBatch,
}

/// CBOR byte strings for `Vec<u8>`, which serde would write as an array of numbers.
mod bytes {
    use serde::de::{Deserializer, Error, SeqAccess, Visitor};
    use serde::Serializer;
    use std::fmt;

    pub fn serialize<S: Serializer>(bytes: &[u8], s: S) -> Result<S::Ok, S::Error> {
        s.serialize_bytes(bytes)
    }

    pub fn deserialize<'de, D: Deserializer<'de>>(d: D) -> Result<Vec<u8>, D::Error> {
        struct Bytes;
        impl<'de> Visitor<'de> for Bytes {
            type Value = Vec<u8>;
            fn expecting(&self, f: &mut fmt::Formatter) -> fmt::Result {
                f.write_str("bytes")
            }
            fn visit_bytes<E: Error>(self, v: &[u8]) -> Result<Vec<u8>, E> {
                Ok(v.to_vec())
            }
            fn visit_byte_buf<E: Error>(self, v: Vec<u8>) -> Result<Vec<u8>, E> {
                Ok(v)
            }
            fn visit_seq<A: SeqAccess<'de>>(self, mut seq: A) -> Result<Vec<u8>, A::Error> {
                let mut out = Vec::new();
                while let Some(b) = seq.next_element()? {
                    out.push(b);
                }
                Ok(out)
            }
        }
        d.deserialize_byte_buf(Bytes)
    }
}

/// How much of its Shard's writes a Replica holds in flight, in entries and in frame bytes
/// (design section 9, Backpressure, control 1). On the Primary Replica, a write reserves its
/// share before it is proposed and holds it until it is answered: past the budget it is refused
/// at once ([`WriteError::Backpressure`]). On every Replica, the state machine hands its Engine
/// at most this much at a time: the entries committed and not yet applied wait in the
/// Replication WAL, not in memory.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Budget {
    pub entries: u32,
    pub bytes: u64,
}

impl Budget {
    /// The bounds the Engine puts on a Shard's ingest on `main`: its group-commit backlog and its
    /// ingest bytes.
    ///
    /// shortcut: each Replication group holds a budget of its own, where on `main` a Node's
    /// Shards share one; share the Engine's once a Node runs many groups under load (stage 5,
    /// thoth-ng-5eyq.15 measures it).
    pub fn of(config: &EngineConfig) -> Self {
        Self {
            entries: config.log.group_commit_max_backlog_batches,
            bytes: config.memory.ingest_bytes,
        }
    }
}

/// What a Replica of a Shard's Replication group is opened with, beside its Shard and its
/// Replication WAL.
pub struct Options {
    /// [`config`]'s, but in a test.
    pub raft: Arc<openraft::Config>,
    /// The seed openraft draws this Replica's election timeouts from: each Replica its own, or
    /// every group elects the same Node (design section 11).
    pub seed: u64,
    pub budget: Budget,
    /// The Op id retention period this Replica proposes Batches under (the Engine's
    /// `log.op_id_retention`).
    pub op_id_retention: Duration,
    /// The clock a proposed Batch's time is read from.
    pub clock: Arc<dyn Clock>,
}

/// A write that the Shard's Replication group committed and its Primary Replica applied.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Written {
    pub appended: Appended,
    /// From the proposal to the Primary Replica's state machine taking the committed entry: the
    /// Replication WAL's commit on a majority of Data Replicas, and its wait to be applied.
    pub wal_commit: Duration,
    /// The Primary Replica's Engine applying it: its Canonical group commit and directory
    /// publication.
    pub canonical_commit: Duration,
}

/// Why a write was not acknowledged.
#[derive(Debug, Clone)]
pub enum WriteError {
    /// Refused before it was proposed (`Shard::prepare_replicated`), or its Op id was used
    /// for other content (`AppendError::OpIdConflict`, decided alike on every Replica).
    Refused(AppendError),
    /// Past the Shard's ingest [`Budget`]: nothing was proposed. Retry later, as
    /// `AppendError::Backpressure` (HTTP 429).
    Backpressure,
    /// This Replica is not its Shard's Primary Replica: nothing was proposed. Send it to
    /// `leader`, if known.
    NotPrimaryReplica { leader: Option<NodeId> },
    /// Proposed, but this Replica stopped being the Primary Replica before it applied it: it
    /// may have committed or may still commit. Retry under the same Op id through the new
    /// Primary Replica, which answers the original Seq range if it did.
    Unknown { leader: Option<NodeId> },
    /// The Replication group stopped on this Replica: an entry failed to apply, its storage
    /// failed, or it was shut down.
    Stopped(String),
}

impl std::fmt::Display for WriteError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Refused(e) => write!(f, "{e}"),
            Self::Backpressure => f.write_str("past the Shard's ingest budget"),
            Self::NotPrimaryReplica { leader } => {
                write!(f, "not the Shard's Primary Replica; it is {leader:?}")
            }
            Self::Unknown { leader } => write!(
                f,
                "no longer the Primary Replica ({leader:?} is): the write may have committed"
            ),
            Self::Stopped(why) => write!(f, "the Replication group stopped: {why}"),
        }
    }
}

impl std::error::Error for WriteError {}

/// The entries a state machine has handed its Engine and not yet seen answered, and their
/// frame bytes.
#[derive(Debug, Default)]
struct Applying {
    entries: AtomicU64,
    bytes: AtomicU64,
}

/// One Replica of a Shard's Replication group: its Raft, its Engine Shard, and the ingest
/// budget its writes reserve while it is the Primary Replica.
pub struct Replica {
    raft: Raft,
    shard: Arc<Shard>,
    entries: Arc<Semaphore>,
    bytes: Arc<Semaphore>,
    op_id_retention_ms: u64,
    clock: Arc<dyn Clock>,
    applying: Arc<Applying>,
}

impl Replica {
    /// Starts the Replica `id` of `shard`'s Replication group, its Shard opened with a group
    /// (`Engine::open_replicated_shard`) and its Replication WAL `wal`, its messages carried by
    /// `network`. A new group is then initialized on one of its Replicas
    /// (`Raft::initialize`).
    pub async fn open<N>(
        id: NodeId,
        shard: Arc<Shard>,
        wal: LogStore<Types>,
        network: N,
        options: Options,
    ) -> io::Result<Self>
    where
        N: RaftNetworkFactory<Types>,
        N::Network: NetSnapshot<Types, SnapshotData = ()>,
    {
        let Options {
            raft: config,
            seed,
            budget,
            op_id_retention,
            clock,
        } = options;
        let applying = Arc::<Applying>::default();
        let machine = StateMachine {
            shard: Arc::clone(&shard),
            blocking: wal.blocking(),
            wal: wal.clone(),
            budget,
            applying: Arc::clone(&applying),
        };
        let raft = Raft::new(id, config, network, wal, machine);
        let raft = Runtime::scope(seed, raft).await.map_err(io::Error::other)?;
        let bytes = budget.bytes.min(Semaphore::MAX_PERMITS as u64) as usize;
        Ok(Self {
            raft,
            shard,
            entries: Arc::new(Semaphore::new(budget.entries as usize)),
            bytes: Arc::new(Semaphore::new(bytes)),
            op_id_retention_ms: op_id_retention.as_millis() as u64,
            clock,
            applying,
        })
    }

    pub fn raft(&self) -> &Raft {
        &self.raft
    }

    pub fn shard(&self) -> &Arc<Shard> {
        &self.shard
    }

    /// The entries this Replica's state machine has handed its Engine and not yet seen
    /// answered, and their frame bytes: at most its [`Budget`].
    pub fn applying(&self) -> (u64, u64) {
        let a = &self.applying;
        (
            a.entries.load(Ordering::Relaxed),
            a.bytes.load(Ordering::Relaxed),
        )
    }

    /// Writes one Batch through this Replica, which must be the Shard's Primary Replica, and
    /// answers once the group committed it and this Replica's Engine applied it. A retry under
    /// the same Op id and content, through whichever Replica is then the Primary Replica,
    /// answers the original Seq range, deduplicated, as long as the Op id is inside retention.
    ///
    /// shortcut: a Primary Replica cut off from its group answers its pending writes only once
    /// it hears of a later Primary term (openraft 0.10 leads on, as INVARIANTS.md RG3 says of
    /// the Catalog's group), so until then only the caller's timeout ends the wait, the write's
    /// outcome unknown; step down as the Catalog's group does once writes are routed to groups
    /// between Nodes (thoth-ng-5eyq.6).
    pub async fn write(
        &self,
        op_id: Vec<u8>,
        mutations: Vec<RecordBody>,
    ) -> Result<Written, WriteError> {
        let ReplicatedBatch { op_id, frames } =
            (self.shard.prepare_replicated(op_id, mutations)).map_err(WriteError::Refused)?;
        let _reserved = self.reserve(frames.len())?;
        let started = Instant::now();
        let proposal = Proposal {
            op_id,
            frames,
            proposed_at_ms: self.clock.now_ms(),
            op_id_retention_ms: self.op_id_retention_ms,
        };
        let response = match self.raft.client_write(proposal).await {
            Ok(written) => written.data,
            Err(RaftError::APIError(ClientWriteError::ForwardToLeader(f))) => {
                return Err(WriteError::NotPrimaryReplica {
                    leader: f.leader_id,
                })
            }
            Err(RaftError::APIError(ClientWriteError::LogEntryDiscarded(f))) => {
                return Err(WriteError::Unknown {
                    leader: f.leader_id,
                })
            }
            Err(e) => return Err(WriteError::Stopped(e.to_string())),
        };
        let canonical_commit = response.canonical_commit;
        let wal_commit = started.elapsed().saturating_sub(canonical_commit);
        match response.outcome {
            Outcome::Batch {
                first_seq,
                last_seq,
                deduped,
            } => Ok(Written {
                appended: Appended {
                    ack: Ack {
                        first_seq,
                        last_seq,
                    },
                    deduped,
                },
                wal_commit,
                canonical_commit,
            }),
            Outcome::OpIdConflict => Err(WriteError::Refused(AppendError::OpIdConflict)),
            Outcome::NoBatch => unreachable!("a proposal's entry carries a Batch"),
        }
    }

    /// One entry and `bytes` of the ingest budget, or [`WriteError::Backpressure`].
    fn reserve(&self, bytes: usize) -> Result<[OwnedSemaphorePermit; 2], WriteError> {
        let entry = Arc::clone(&self.entries).try_acquire_owned();
        let bytes = u32::try_from(bytes).map_err(|_| WriteError::Backpressure)?;
        let bytes = Arc::clone(&self.bytes).try_acquire_many_owned(bytes);
        match (entry, bytes) {
            (Ok(entry), Ok(bytes)) => Ok([entry, bytes]),
            _ => Err(WriteError::Backpressure),
        }
    }

    /// Stops this Replica's Raft; its state machine, and with it its hold on the Shard, goes
    /// once its task ends.
    pub async fn shutdown(&self) {
        let _ = self.raft.shutdown().await;
    }
}

fn entry_id(log_id: &LogId) -> EntryId {
    EntryId {
        primary_term: log_id.leader_id.term,
        index: log_id.index,
    }
}

/// A Replica's state machine: its Engine Shard, which applies every committed entry that
/// carries a Batch in the group's order (RS1, RS2).
pub struct StateMachine {
    shard: Arc<Shard>,
    wal: LogStore<Types>,
    budget: Budget,
    /// Every wait on a disk blocks the thread, as the Replication WAL's Syncer does
    /// (`Syncer::blocking`): a harness on one thread in paused time.
    blocking: bool,
    applying: Arc<Applying>,
}

type Answer = Pin<Box<dyn Future<Output = Result<Appended, AppendError>> + Send>>;

/// A committed entry handed to the Engine, or one without a Batch, waiting for its answer.
struct InFlight {
    entry: LogId,
    answer: Option<Answer>,
    responder: Option<ApplyResponder<Types>>,
    bytes: u64,
    sent: Instant,
}

/// The entries one `apply` has in flight, oldest first, and their frame bytes.
#[derive(Default)]
struct Flight {
    entries: VecDeque<InFlight>,
    bytes: u64,
}

impl StateMachine {
    /// Waits for `future`: blocking the thread when every wait on a disk does.
    async fn wait<F: Future>(&self, future: F) -> F::Output {
        match self.blocking {
            true => block_on(future),
            false => future.await,
        }
    }

    /// Answers the oldest entry in flight once its Engine has: an error if it failed to apply,
    /// which stops the group's application on this Replica (RS2).
    async fn finish(&self, flight: &mut Flight) -> io::Result<()> {
        let Some(InFlight {
            entry,
            answer,
            responder,
            bytes,
            sent,
        }) = flight.entries.pop_front()
        else {
            return Ok(());
        };
        flight.bytes -= bytes;
        let outcome = match answer {
            None => Outcome::NoBatch,
            Some(answer) => {
                let answer = self.wait(answer).await;
                self.applying.entries.fetch_sub(1, Ordering::Relaxed);
                self.applying.bytes.fetch_sub(bytes, Ordering::Relaxed);
                match answer {
                    Ok(Appended { ack, deduped }) => Outcome::Batch {
                        first_seq: ack.first_seq,
                        last_seq: ack.last_seq,
                        deduped,
                    },
                    Err(e) if conflict(&e) => Outcome::OpIdConflict,
                    Err(e) => return Err(failed(&entry, &e)),
                }
            }
        };
        if let Some(responder) = responder {
            let canonical_commit = match outcome {
                Outcome::NoBatch => Duration::ZERO,
                _ => sent.elapsed(),
            };
            responder.send(Response {
                outcome,
                canonical_commit,
            });
        }
        Ok(())
    }

    /// The last Membership change the Replication WAL holds at or before `applied`, which the
    /// Shard reports applied: openraft reads every later one from the WAL itself.
    ///
    /// shortcut: read back from the Replication WAL, which keeps every entry while nothing
    /// purges it; the Replication checkpoint records the Membership (thoth-ng-5eyq.5).
    async fn membership_at(
        &mut self,
        applied: Option<&LogId>,
    ) -> io::Result<StoredMembershipOf<Types>> {
        let Some(applied) = applied else {
            return Ok(StoredMembership::default());
        };
        let mut end = applied.index + 1;
        while end > 0 {
            let start = end.saturating_sub(64);
            let entries = self.wal.try_get_log_entries(start..end).await?;
            for entry in entries.iter().rev() {
                if let EntryPayload::Membership(m) = &entry.payload {
                    return Ok(StoredMembership::new(Some(entry.log_id), m.clone()));
                }
            }
            end = start;
        }
        Ok(StoredMembership::default())
    }
}

fn conflict(e: &AppendError) -> bool {
    matches!(e, AppendError::OpIdConflict)
}

fn failed(entry: &LogId, e: &AppendError) -> io::Error {
    let what = format!("committed entry {entry} failed to apply, and no later one is: {e}");
    tracing::error!(%entry, error = %e, "Replication group: a committed entry failed to apply");
    io::Error::other(what)
}

/// Runs `future` to its end on this thread.
fn block_on<F: Future>(future: F) -> F::Output {
    struct Unpark(std::thread::Thread);
    impl Wake for Unpark {
        fn wake(self: Arc<Self>) {
            self.0.unpark();
        }
    }
    let waker = Arc::new(Unpark(std::thread::current())).into();
    let mut cx = Context::from_waker(&waker);
    let mut future = pin!(future);
    loop {
        if let Poll::Ready(output) = future.as_mut().poll(&mut cx) {
            return output;
        }
        std::thread::park();
    }
}

/// No Shard snapshot yet (thoth-ng-5eyq.8): building one is refused.
pub struct NoSnapshot;

const NO_SNAPSHOT: &str = "Shard snapshots are not built yet (thoth-ng-5eyq.8)";

impl RaftSnapshotBuilder<Types> for NoSnapshot {
    type SnapshotData = ();

    async fn build_snapshot(&mut self) -> io::Result<SnapshotOf<Types, ()>> {
        Err(io::Error::other(NO_SNAPSHOT))
    }
}

impl RaftStateMachine<Types> for StateMachine {
    type SnapshotData = ();
    type SnapshotBuilder = NoSnapshot;

    /// The Shard's own Applied position, never one this state machine keeps: after a reopen,
    /// the entry of its last Batch, so openraft delivers again every entry after it, those
    /// without a Batch, duplicates and conflicts included, and they restore the logical time
    /// they brought (RS1). The Membership is the last change the Replication WAL holds up to it.
    async fn applied_state(&mut self) -> io::Result<(Option<LogId>, StoredMembershipOf<Types>)> {
        let applied = self
            .shard
            .applied()
            .ok_or_else(|| io::Error::other("the Shard was opened without a Replication group"))?;
        let applied = applied
            .entry
            .map(|e| LogId::new_term_index(e.primary_term, e.index));
        let membership = self.membership_at(applied.as_ref()).await?;
        Ok((applied, membership))
    }

    /// Hands each committed entry that carries a Batch to the Engine in order, each once this
    /// Replica's Replication WAL holds it durably, as many at a time as the [`Budget`] allows,
    /// and answers each in order once the Engine has. An entry that fails to apply is the
    /// error: no later entry is handed to the Engine, and openraft stops the group on this
    /// Replica (RS2).
    async fn apply<S>(&mut self, mut entries: S) -> io::Result<()>
    where
        S: Stream<Item = io::Result<EntryResponder<Types>>> + Unpin + OptionalSend,
    {
        let mut flight = Flight::default();
        loop {
            // The next entry if one is ready; otherwise the oldest answer first.
            let next = match flight.entries.is_empty() {
                true => Some(entries.try_next().await?),
                false => entries.try_next().now_or_never().transpose()?,
            };
            let Some(next) = next else {
                self.finish(&mut flight).await?;
                continue;
            };
            let Some((entry, responder)) = next else {
                break;
            };
            let bytes = match &entry.payload {
                EntryPayload::Normal(p) => p.frames.len() as u64,
                _ => 0,
            };
            let budget = self.budget;
            while !flight.entries.is_empty()
                && (flight.entries.len() >= budget.entries.max(1) as usize
                    || flight.bytes + bytes > budget.bytes)
            {
                self.finish(&mut flight).await?;
            }
            // Only what this Replica's own Replication WAL holds durably (RS2, spec/recovery).
            self.wait(self.wal.durable(entry.log_id.index)).await?;
            let log_id = entry.log_id;
            let answer = match entry.payload {
                EntryPayload::Normal(p) => {
                    let committed = CommittedBatch {
                        entry: entry_id(&log_id),
                        proposed_at_ms: p.proposed_at_ms,
                        op_id_retention_ms: p.op_id_retention_ms,
                        batch: ReplicatedBatch {
                            op_id: p.op_id,
                            frames: p.frames,
                        },
                    };
                    let mut answer: Answer = Box::pin(self.shard.apply_committed(committed));
                    // Refused at once, before the writer: no later entry may reach it either.
                    if let Some(answered) = (&mut answer).now_or_never() {
                        if let Some(e) = answered.as_ref().err().filter(|e| !conflict(e)) {
                            while !flight.entries.is_empty() {
                                self.finish(&mut flight).await?;
                            }
                            return Err(failed(&log_id, e));
                        }
                        answer = Box::pin(std::future::ready(answered));
                    }
                    self.applying.entries.fetch_add(1, Ordering::Relaxed);
                    self.applying.bytes.fetch_add(bytes, Ordering::Relaxed);
                    Some(answer)
                }
                EntryPayload::Blank | EntryPayload::Membership(_) => None,
            };
            flight.bytes += bytes;
            flight.entries.push_back(InFlight {
                entry: log_id,
                answer,
                responder,
                bytes,
                sent: Instant::now(),
            });
        }
        while !flight.entries.is_empty() {
            self.finish(&mut flight).await?;
        }
        Ok(())
    }

    async fn get_snapshot_builder(&mut self) -> NoSnapshot {
        NoSnapshot
    }

    async fn install_snapshot(
        &mut self,
        _meta: &SnapshotMetaOf<Types>,
        _snapshot: (),
    ) -> io::Result<()> {
        Err(io::Error::other(NO_SNAPSHOT))
    }

    async fn get_current_snapshot(&mut self) -> io::Result<Option<SnapshotOf<Types, ()>>> {
        Ok(None)
    }
}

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
//! A get ([`Replica::get`]) is answered by the Primary Replica under a Read barrier of its own,
//! confirmed by a majority after the get arrived, once its Engine published the state through it
//! (INVARIANTS.md RS3).
//!
//! Every Replication group of a process runs on the one seeded [`Runtime`], each Raft under its
//! own seed, and its Replication WAL is synced by the process's one [`crate::Syncer`]: a group adds
//! no thread.
//!
//! A Replica whose group's Replication WAL no longer holds what it lacks is sent a Shard snapshot
//! ([`crate::snapshot`]), imported as it arrives into a new Replica generation beside the one it
//! serves, which its state machine's install selects (INVARIANTS.md RS6, RS7).
use crate::freshness::Freshness;
use crate::snapshot::{self, Generations, Placement, ShardSnapshot, Target};
use crate::wal::LogStore;
use crate::Runtime;
use futures_util::future::{select, Either};
use futures_util::stream::FuturesOrdered;
use futures_util::{FutureExt, Stream, StreamExt, TryStreamExt};
use openraft::async_runtime::WatchReceiver;
use openraft::entry::RaftEntry;
use openraft::errors::{ClientWriteError, LinearizableReadError, RaftError};
use openraft::network::NetSnapshot;
use openraft::raft::responder::Responder;
use openraft::storage::{
    ApplyResponder, EntryResponder, RaftLogStorage, RaftLogStorageExt, RaftStateMachine,
};
use openraft::type_config::alias::{
    EntryOf, LogIdOf, MembershipOf, SnapshotMetaOf, SnapshotOf, StoredMembershipOf, VoteOf,
};
use openraft::{
    EmptyNode, EntryPayload, LinearizerOption, OptionalSend, RaftLogReader, RaftMetrics,
    RaftNetworkFactory, RaftSnapshotBuilder, ReadPolicy, SnapshotPolicy, StoredMembership,
};
use serde::{Deserialize, Serialize};
use std::collections::{BTreeSet, HashMap, VecDeque};
use std::future::{poll_fn, Future};
use std::io;
use std::panic::AssertUnwindSafe;
use std::pin::{pin, Pin};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, OnceLock, PoisonError, RwLock};
use std::task::{Context, Poll, Wake};
use std::time::{Duration, Instant};
use thoth_engine::clock::Clock;
use thoth_engine::config::EngineConfig;
use thoth_engine::fs::FsError;
use thoth_engine::log::{
    Ack, AppendError, Appended, CommittedBatch, LogError, MembershipRecord, Passed, Reopened,
    ReplicatedBatch, ReplicationCheckpoint, Revision, Shard, Share,
};
use thoth_format::{EntryId, RecordBody};
use tokio::sync::{oneshot, OwnedSemaphorePermit, Semaphore};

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
        Responder<T> = Reserved<T>,
);

pub type Raft = openraft::Raft<Types, StateMachine>;
/// A Replica's id in its Replication group: its Node's id, as the Catalog's group names Nodes.
pub type NodeId = u128;
type LogId = LogIdOf<Types>;

/// How many low bits of a Primary term belong to one Shard incarnation (INVARIANTS.md RS12): a
/// group's terms are below `1 << 40` until it first starts anew, and from `k << 40` on under its
/// Shard incarnation `k`, as a recovery of the Catalog has it (`raft::RECOVERY_SHIFT` in
/// `thoth-server`). So every term and entry of a Shard incarnation is above any of an earlier one,
/// and a Replica's durable vote says the one it last ran under.
pub const INCARNATION_SHIFT: u32 = 40;

/// The Shard incarnation Primary term `term` belongs to.
pub fn incarnation_of(term: u64) -> u64 {
    term >> INCARNATION_SHIFT
}

/// Primary term `term`, counted from its Shard incarnation's first.
pub fn term_within(term: u64) -> u64 {
    term & ((1 << INCARNATION_SHIFT) - 1)
}

/// The Shard incarnation a Replica holds, its Replication WAL `wal` and its Shard `shard`, if it
/// has one: the higher of its durable vote's ([`incarnation_of`]) and its Replication
/// checkpoint's. Any Replica votes under a Shard incarnation before it holds an entry of it.
pub async fn held_incarnation(wal: &mut LogStore<Types>, shard: Option<&Shard>) -> io::Result<u64> {
    let voted = (wal.read_vote().await?).map_or(0, |v| incarnation_of(v.leader_id.term));
    let recorded = shard.and_then(Shard::replication_checkpoint);
    Ok(voted.max(recorded.map_or(0, |c| c.shard_incarnation)))
}

/// What a Replica holds of its Shard for good, whether it runs or not ([`Replica::held`],
/// [`held`]).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct HeldState {
    pub shard_incarnation: u64,
    /// The last entry it holds: its Replication WAL's last, or, past it as after an install cut
    /// before its purge, its durable Replication checkpoint's. `None` where it holds none.
    pub last: Option<EntryId>,
    /// The Data Replicas that the last Membership it holds names, committed or not, each half of a
    /// joint one: a majority of each elects and commits. None where it holds no Membership.
    pub data_replicas: Vec<BTreeSet<NodeId>>,
}

/// What a Replica that does not run holds, its Replication WAL `wal` and its durable Replication
/// checkpoint `checkpoint`, if it has a Shard ([`Placement::checkpoint`]).
pub async fn held(
    wal: &mut LogStore<Types>,
    checkpoint: Option<&ReplicationCheckpoint>,
) -> io::Result<HeldState> {
    let voted = held_incarnation(wal, None).await?;
    let logged = wal
        .get_log_state()
        .await?
        .last_log_id
        .as_ref()
        .map(entry_id);
    let applied = checkpoint.and_then(|c| c.entry);
    let recorded = checkpoint.and_then(|c| c.membership.as_ref());
    let mut membership = recorded
        .map(|m| decode_membership(&m.encoded))
        .transpose()?;
    // The last one past the checkpoint, which holds the one before it.
    let after = applied.map_or(0, |e| e.index + 1);
    for index in (after..=logged.map_or(0, |e| e.index)).rev() {
        let entry = wal.try_get_log_entries(index..=index).await?.pop();
        if let Some(EntryPayload::Membership(m)) = entry.map(|e| e.payload) {
            membership = Some(m);
            break;
        }
    }
    Ok(HeldState {
        shard_incarnation: voted.max(checkpoint.map_or(0, |c| c.shard_incarnation)),
        last: logged.max(applied),
        data_replicas: membership.map_or_else(Vec::new, |m| m.get_joint_config().clone()),
    })
}

/// How a Replica opens under a Shard incarnation above the one it holds (INVARIANTS.md RS12), as
/// its Node's Catalog says.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum Start {
    /// As any Replica of its group: it holds no entry yet, or its state, of an earlier Shard
    /// incarnation, is lost here ([`crate::state_lost`]).
    #[default]
    Member,
    /// As its group's only Data Replica, which starts the group anew from the state it holds:
    /// refused, its state lost, where it holds none.
    Survivor,
    /// As its group's only Data Replica, which starts the group anew from nothing: refused where
    /// it holds an entry, which its Node was to remove first.
    Empty,
}

/// The entries of its Replication WAL each Replica keeps before its last snapshot ([`config`]),
/// its Node's budgets allowing ([`Replica::log_cut`]): what a Replica may miss and still catch up
/// from it, some 20 s of a Shard's 5,000 writes a second.
pub const ENTRIES_KEPT: u64 = 100_000;

/// The bytes of its Replication WAL each Replica keeps whatever its Node's budget
/// ([`Replica::log_cut`]).
pub const LOG_BYTES_KEPT: u64 = 8 << 20;

/// The entries it keeps whatever its Node's bound on them ([`Replica::log_cut`]): as many as its
/// policy lets by between two snapshots ([`config`]), which a cut is to be behind.
pub const LEAST_ENTRIES: u64 = 1_000;

/// How long a cut waits for the snapshot it purges behind ([`Replica::cut_log`]): one longer is
/// cut at a later pass.
const CUT_BUILT_WITHIN: Duration = Duration::from_secs(5);

/// The Raft configuration of a Shard's Replication group: a heartbeat every second and an
/// election timeout of 3 to 4 s (design section 11, from spike thoth-ng-5eyq.20).
///
/// Every 1,000 entries committed, a Replica builds a snapshot: it publishes a manifest, which
/// makes its live Replication checkpoint durable (a Shard snapshot's data is captured only for a
/// Replica that needs one, [`StateMachine::get_current_snapshot`]). openraft then purges its
/// Replication WAL through the [`ENTRIES_KEPT`]th entry before that checkpoint, never past the
/// durable one ([`LogStore::hold_purge_to`]), nor while that would pass a Shard snapshot it sends
/// ([`StateMachine::try_create_snapshot_builder`]): a Replica's Replication WAL holds as many
/// entries and some 1,000 more at most, however rarely its Engine seals, and a Replica as far
/// behind, a Data Replica stopped meanwhile among them, catches up from it, not from a Shard
/// snapshot (RS5). Every Replica keeps as many, as any may be the next Primary Replica, which knows how
/// far behind the others are only once elected. A Replica further behind is sent a Shard
/// snapshot, installed over its state as a new Replica generation (RS7). One that is gone,
/// stopped, cut off or its answers lost, holds back no purge: openraft puts one off only while it
/// may read the log for a Replica, until a message to it fails. Its Primary Replica then holds
/// past those only what its group writes until the Replica's Node is found not to answer whether
/// it takes a Shard snapshot, which is dropped then: 10 s at most in a Server.
///
/// Counted in entries, each up to a Batch's frames on the disk and some 130 bytes of memory
/// ([`LogStore::entries`]): its Node cuts it to one budget of bytes and one of entries for all its
/// Replicas ([`Replica::cut_log`]). Past the retention it grows in two cases, and to that budget
/// only: for a Replica that answers but is slower than its group's writes, which openraft may read
/// the log for all along, until it is refused entries the cut purges ([`LogStore::cut`]); and while
/// a Shard snapshot is in transfer ([`StateMachine::try_create_snapshot_builder`]), until it is
/// given up ([`Replica::give_up_transfers`]).
pub fn config() -> Arc<openraft::Config> {
    let config = openraft::Config {
        cluster_name: "shard".to_owned(),
        heartbeat_interval: 1_000,
        election_timeout_min: 3_000,
        election_timeout_max: 4_000,
        snapshot_policy: SnapshotPolicy::LogsSinceLast(1_000),
        max_in_snapshot_log_to_keep: ENTRIES_KEPT,
        // A message carries at most 64 Batches, not openraft's 300, and about 1 MiB of them, or
        // one larger alone (`LogStore::limited_get_log_entries`): what a lagging Data Replica
        // takes per AppendEntries, in memory and in one commit advance, stays a few Batches'
        // worth (openraft still merges adjacent commit advances into one apply).
        max_payload_entries: 64,
        // A Data Replica cut off past its election timeout asks first (Pre-Vote), refused while
        // the others hear from the Primary Replica, so healed it rejoins instead of deposing it.
        enable_pre_vote: Some(true),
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
    /// On the Primary Replica that proposes it, and nowhere else.
    #[serde(skip)]
    pub held: InMemory,
}

/// A proposal's share of the Engine's ingest bytes (L10), held for as long as its frames are in
/// memory: until the entry is written to its Replica's Replication WAL and dropped, which needs no
/// other Replica, so a group without a majority holds none of what its Node's others need.
#[derive(Clone, Default)]
pub struct InMemory(Option<Arc<Share>>);

impl std::fmt::Debug for InMemory {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "InMemory({})", self.0.is_some())
    }
}

/// No part of what is proposed.
impl PartialEq for InMemory {
    fn eq(&self, _: &Self) -> bool {
        true
    }
}

impl Eq for InMemory {}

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
pub(crate) mod bytes {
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
/// (design section 9, Backpressure, control 1). On the Primary Replica, each write reserves its
/// share before it is proposed, and its entry holds it until openraft answers the entry or drops
/// it, whatever became of the write's caller ([`Reserved`]): past the budget a write waits, then is
/// refused ([`WriteError::Backpressure`]), so the entries proposed and not yet answered stay within
/// it. On every Replica, the state machine hands its Engine at most this much at a time.
///
/// What a group holds of them in memory is bounded by the Engine's ingest bytes, one budget for a
/// Node's groups: until its Primary Replica wrote each to its Replication WAL ([`InMemory`]), and
/// again as a Replica applies it ([`StateMachine::hand_over`]). The Replication WAL holds in memory
/// only where each entry it keeps lies (`LogStore`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Budget {
    pub entries: u32,
    pub bytes: u64,
}

impl Budget {
    /// The bounds the Engine puts on a Shard's ingest on `main`: its group-commit backlog and its
    /// ingest bytes. A group's alone: one without a majority fills it and holds back no other.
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
    /// The clock its Confirmations are aged on (`freshness::BootClock`, but in a test).
    pub freshness_clock: Arc<dyn Clock>,
    /// What its Node puts over each Replica generation the Replica installs, if anything.
    pub published: Option<Published>,
    /// The Shard incarnation its Node's Catalog names, and how it opens if it holds a lower one.
    /// One that holds a higher runs under its own ([`Replica::shard_incarnation`]).
    pub shard_incarnation: u64,
    pub start: Start,
}

/// What a Replica's Node puts over each Replica generation its Replica imports, given its Shard:
/// its own live handles (a Server's `ShardHost`), made at the transport before the generation is
/// selected, so handles that cannot be made refuse the transfer, the generation served kept; and
/// the [`Publish`] that puts them in place once the generation is selected, so none reads the
/// generation switched from but a request that held it already (RS7). On the import's thread, off
/// any runtime.
pub type Published = Arc<dyn Fn(&Arc<Shard>) -> io::Result<Publish> + Send + Sync>;

/// Puts a Node's handles over a Replica generation in place of those over the generation
/// switched from ([`Published`]): it cannot fail. Run on a blocking thread, before the install
/// is answered.
pub type Publish = Box<dyn FnOnce() + Send>;

/// A write that the Shard's Replication group committed and its Primary Replica applied.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Written {
    pub appended: Appended,
    /// The write's own entry: proposed under its Primary term by the Replica that answers it.
    /// A deduplicated write's entry is not the one that wrote its Batch. None for a write sent
    /// again that its Replica had applied already: nothing was proposed ([`Replica::write`]).
    pub entry: Option<EntryId>,
    /// The rest of the write's time from its proposal: the Replication WAL's commit on a
    /// majority of Data Replicas, its wait behind the entries applied before it, and its answer's
    /// way back.
    pub wal_commit: Duration,
    /// From handing the entry to the Primary Replica's Engine to the Engine's answer: its
    /// Canonical group commit and directory publication.
    pub canonical_commit: Duration,
}

/// Why a write was not acknowledged.
#[derive(Debug, Clone)]
pub enum WriteError {
    /// Refused before it was proposed (`Shard::prepare_replicated`).
    Refused(AppendError),
    /// Committed at `entry`, where its Op id named other content inside retention: refused alike
    /// on every Replica, and no Batch written (`AppendError::OpIdConflict`).
    OpIdConflict { entry: EntryId },
    /// Held back by the Shard's Ingest throttle, its ingest [`Budget`] or its Node's ingest bytes
    /// for as long as the write could wait: nothing was proposed. Retry later, after `retry_after`
    /// where the throttle has an estimate, as `AppendError::Backpressure` (HTTP 429).
    Backpressure { retry_after: Option<Duration> },
    /// The Batch's frames alone are past the Shard's ingest budget in bytes: it is never taken,
    /// so a retry fails alike. Nothing was proposed.
    TooLarge { bytes: u64, budget: u64 },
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
            Self::OpIdConflict { entry } => write!(
                f,
                "its Op id names other content inside retention, decided at entry {entry:?}"
            ),
            Self::Backpressure { .. } => f.write_str("held back by the Shard's ingest limits"),
            Self::TooLarge { bytes, budget } => write!(
                f,
                "a Batch of {bytes} frame bytes is past the Shard's ingest budget of {budget} \
                 bytes: it is never taken"
            ),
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

/// Why a get was not answered. Nothing was read; every refusal but [`GetError::Stopped`] and
/// [`GetError::Read`] is retryable: the client sends the get again, under a deadline of its own,
/// through the Primary Replica named if one is.
#[derive(Debug)]
pub enum GetError {
    /// This Replica is not its Shard's Primary Replica, or is handing the role over: send the
    /// get to `leader`, if known, never this Replica.
    NotPrimaryReplica { leader: Option<NodeId> },
    /// No majority of the Data Replicas confirmed this Replica Primary Replica in a round that
    /// started after the get arrived, within its deadline: it is cut off from them, or deposed
    /// without having heard of it. A Primary Replica past openraft's `leader_lease`, which
    /// refuses writes, is not refused a get for that alone: a majority answering a round after
    /// the get arrived answers it.
    NoReadBarrier,
    /// The Read barrier was confirmed, but this Replica's Engine had not published the PK and
    /// document state through it by the deadline, which has passed: send the get again, under a
    /// new deadline.
    Behind,
    /// The Replication group stopped on this Replica.
    Stopped(String),
    /// The Engine failed to read.
    Read(thoth_engine::log::LogError),
}

impl std::fmt::Display for GetError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::NotPrimaryReplica { leader } => {
                write!(f, "not the Shard's Primary Replica; it is {leader:?}")
            }
            Self::NoReadBarrier => {
                f.write_str("no majority confirmed a Read barrier within the deadline")
            }
            Self::Behind => f.write_str("not applied through the Read barrier within the deadline"),
            Self::Stopped(why) => write!(f, "the Replication group stopped: {why}"),
            Self::Read(e) => write!(f, "{e}"),
        }
    }
}

impl std::error::Error for GetError {}

/// Why a hand-over of the Primary Replica's role did not complete ([`Replica::hand_over`]).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum HandOverError {
    /// This Replica is not its Shard's Primary Replica: nothing was handed over.
    NotPrimaryReplica,
    /// The Data Replica did not acknowledge a heartbeat sent after the call, in time: down, cut
    /// off or slow. Nothing was handed over; another Data Replica may take it.
    Unheard,
    /// Handed over, and the Data Replica did not take the role in time: the group elects, and
    /// this Replica may lead again.
    NotTaken,
    /// The Replication group stopped on this Replica.
    Stopped(String),
}

impl std::fmt::Display for HandOverError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::NotPrimaryReplica => f.write_str("not the Shard's Primary Replica"),
            Self::Unheard => f.write_str("the Data Replica did not answer a heartbeat in time"),
            Self::NotTaken => f.write_str("the Data Replica did not take the role in time"),
            Self::Stopped(why) => write!(f, "the Replication group stopped: {why}"),
        }
    }
}

impl std::error::Error for HandOverError {}

/// Why a change of the Data Replicas was not made ([`Replica::change_data_replicas`]).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum MembershipError {
    /// This Replica is not its Shard's Primary Replica: nothing was proposed. Propose it through
    /// `leader`, if known.
    NotPrimaryReplica { leader: Option<NodeId> },
    /// The change takes this Replica out of the Data Replicas, so it handed the Primary Replica's
    /// role to `to`, a Data Replica that stays: the change has not been proposed; propose it at
    /// `to`.
    HandedOver { to: NodeId },
    /// The change takes this Replica out of the Data Replicas, and no Data Replica that stays
    /// took the role ([`Replica::hand_over`], the last one tried's refusal): nothing was proposed.
    HandOver(HandOverError),
    /// Refused, by openraft or as no Data Replica stays, or not committed in time, when it may
    /// still commit: look at the committed Membership again.
    Failed(String),
}

impl std::fmt::Display for MembershipError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::NotPrimaryReplica { leader } => {
                write!(f, "not the Shard's Primary Replica; it is {leader:?}")
            }
            Self::HandedOver { to } => write!(
                f,
                "the Primary Replica's role handed to {to}: propose the change there"
            ),
            Self::HandOver(e) => write!(f, "the Primary Replica's role not handed over: {e}"),
            Self::Failed(why) => write!(f, "the Data Replicas not changed: {why}"),
        }
    }
}

impl std::error::Error for MembershipError {}

/// The entries a state machine has handed its Engine and not yet seen answered, and their
/// frame bytes.
#[derive(Debug, Default)]
struct Applying {
    entries: AtomicU64,
    bytes: AtomicU64,
    /// Why the Replica's group stopped, if not on its storage ([`Replica::halted`]).
    halted: OnceLock<String>,
    /// Why its state is lost, if its reopen found it so ([`crate::state_lost`]).
    lost: OnceLock<String>,
    /// Tests only: the Op id whose Batch panics as it is handed over ([`Replica::panic_applying`]).
    panic_on: OnceLock<Vec<u8>>,
}

impl Applying {
    /// The error that stops this Replica's application at committed entry `entry`, which its
    /// Engine failed to apply for `e` (RS2); a refusal of the entry itself, one its Engine
    /// decides from the entry alone, or its writer panicking on it, not its storage failing, is
    /// kept ([`Replica::halted`]).
    fn failed(&self, entry: &LogId, e: &AppendError) -> io::Error {
        let what = format!("committed entry {entry} failed to apply, and no later one is: {e}");
        tracing::error!(%entry, error = %e, "Replication group: a committed entry failed to apply");
        let halts = matches!(
            e,
            AppendError::Refused(_)
                | AppendError::BatchBytesTooLarge { .. }
                | AppendError::NotAMutation
                | AppendError::InvalidVector { .. }
                | AppendError::EmptyOpId
                | AppendError::ReservedOpId
                | AppendError::EngineRecord
        ) || matches!(e, AppendError::Failed(f) if matches!(**f, LogError::WriterPanicked));
        if halts {
            let _ = self.halted.set(format!("entry {entry}: {e}"));
        }
        io::Error::other(what)
    }

    /// The error that stops this Replica's application on `panic`, raised while it applied
    /// committed entries, its Engine's synchronous part and its own checks included: halted, as
    /// on a refusal ([`Self::failed`]), never taken for its storage. One that repeats on an entry
    /// repeats on every Replica applying it, and stopping their Nodes would stop every Shard they
    /// hold; a Node restart applies the entry again, so a panic that does not repeat clears.
    fn panicked(&self, panic: Box<dyn std::any::Any + Send>) -> io::Error {
        let what = (panic.downcast_ref::<&str>().map(|s| s.to_string()))
            .or_else(|| panic.downcast_ref::<String>().cloned())
            .unwrap_or_default();
        tracing::error!(panic = %what, "Replication group: a panic applying committed entries");
        let what = format!("a panic applying committed entries, and no later one is: {what}");
        let _ = self.halted.set(what.clone());
        io::Error::other(what)
    }
}

/// A Replica's Engine Shard, once it has one: a Replica brought up from a Shard snapshot has none
/// until the snapshot is installed. Each install puts a new Replica generation's in its place
/// (RS7): a caller holds the one it took for as long as it reads.
type Slot = Arc<Held>;

#[derive(Default)]
struct Held(RwLock<Option<Arc<Shard>>>);

impl Held {
    fn get(&self) -> Option<Arc<Shard>> {
        self.0
            .read()
            .unwrap_or_else(PoisonError::into_inner)
            .clone()
    }

    /// Puts `shard` in place of the one held, returned.
    fn set(&self, shard: Arc<Shard>) -> Option<Arc<Shard>> {
        let mut held = self.0.write().unwrap_or_else(PoisonError::into_inner);
        held.replace(shard)
    }
}

/// One Replica of a Shard's Replication group: its Raft, its Engine Shard, and the ingest
/// budget its writes reserve while it is the Primary Replica.
pub struct Replica {
    id: NodeId,
    raft: Raft,
    shard: Slot,
    /// Its Replication WAL's Syncer blocks (`Syncer::blocking`): one thread in paused time.
    blocking: bool,
    budget: Budget,
    entries: Arc<Semaphore>,
    bytes: Arc<Semaphore>,
    op_id_retention_ms: u64,
    clock: Arc<dyn Clock>,
    applying: Arc<Applying>,
    /// The Primary term this Replica last stepped down in ([`Self::step_down`]), which its metrics
    /// go on saying it leads: its pending writes are answered then, and one sent again after.
    stepped_down: tokio::sync::watch::Sender<Option<u64>>,
    proposing: Arc<Proposing>,
    /// Where a Shard snapshot sent to it is imported.
    target: Target,
    /// Its Confirmations since its start, for searches (design section 6).
    freshness: Freshness,
    shard_incarnation: u64,
    /// Read only, for what it holds ([`Self::held`], [`Self::log_bytes`]), but for the size of its
    /// segments: its Raft writes it.
    wal: LogStore<Types>,
    pace: Arc<Pace>,
    /// Its state machine's: the Shard snapshots in transfer that hold its purge.
    transfers: Arc<snapshot::Transfers>,
}

/// How long a Primary Replica goes without an answer from a majority of its Data Replicas before
/// it steps down ([`Replica::step_down`]): by the rationale of the Catalog's margin
/// (`QUORUM_LOST_AFTER` in `thoth-server`), three times the longest election timeout
/// ([`config`], 4 s), past which a Data Replica that heard nothing stands for election already,
/// and well above the slowest write measured (1.15 s). The smallest margin that meets it: a
/// write pending on a Primary Replica cut off holds its caller this long before it is sent to
/// another under its Op id (replication design section 11, "Losing a quorum").
pub const QUORUM_LOST_AFTER: Duration = Duration::from_secs(12);

impl Replica {
    /// Starts the Replica `id` of a Shard's Replication group kept at `placement`: its Shard
    /// opened there with a group, in the Replica generation its durable selection record names
    /// (`Placement::open_selected`), or `None` where that generation's directory holds none, or
    /// an import that did not finish; its Replication WAL `wal`; its messages carried by
    /// `network`. A new group is then initialized on one of its Replicas (`Raft::initialize`).
    /// A Replica without a Shard installs a Shard snapshot, or opens one empty at the first
    /// entry it applies.
    ///
    /// Its selection record is written before its Raft starts, naming the generation of the
    /// Shard given, where there is none: a Replica that finds one ran here, and may have voted
    /// (RS7). Every generation but the selected one is removed first: what an install that did
    /// not finish, or the generation it switched from, left. Refused if the Shard given is not
    /// the selected generation's. Its Shard incarnation is settled, and its group started anew if
    /// it is to be, before its Raft starts ([`StateMachine::enter_incarnation`]).
    pub async fn open<N>(
        id: NodeId,
        shard: Option<Arc<Shard>>,
        placement: Placement,
        wal: LogStore<Types>,
        network: N,
        options: Options,
    ) -> io::Result<Self>
    where
        N: RaftNetworkFactory<Types>,
        N::Network: NetSnapshot<Types, SnapshotData = ShardSnapshot>,
    {
        let Options {
            raft: config,
            seed,
            budget,
            op_id_retention,
            clock,
            freshness_clock,
            published,
            shard_incarnation,
            start,
        } = options;
        let applying = Arc::<Applying>::default();
        let blocking = wal.blocking();
        let placement = Arc::new(placement);
        let slot = Slot::default();
        let (keep, p) = (config.max_in_snapshot_log_to_keep, Arc::clone(&placement));
        // The selection record written if this is the Replica's first start here; every
        // generation not selected removed; and without a Shard given, the one the selected
        // generation's directory holds, if an import finished there: all off the runtime.
        let given = shard.as_ref().map(|s| s.generation());
        let lock = placement.lock();
        let l = Arc::clone(&lock);
        let opened = on_disk(blocking, move || {
            let mut opens = snapshot::hold(&l);
            *opens += 1;
            let selected = match p.selected()? {
                Some(selected) => selected,
                None => {
                    let first = given.unwrap_or(0);
                    p.select(first)?;
                    first
                }
            };
            if given.is_some_and(|g| g != selected) {
                return Err(crate::lost(format!(
                    "the Shard given is Replica generation {given:?}, where its selection record \
                     names generation {selected}"
                )));
            }
            let kept = p.clean(selected)?;
            let held = match given {
                Some(_) => None,
                None => p.open_if_held()?,
            };
            io::Result::Ok((*opens, selected, kept, held))
        });
        let (opens, selected, kept, held) = opened.await?;
        let generations = Generations::of((lock, opens), selected, &kept, blocking);
        let generations = Arc::new(generations);
        if let Some(shard) = shard.or_else(|| held.map(Arc::new)) {
            snapshot::release_pins(&shard)?;
            snapshot::release_on_close(&shard, &placement, &generations);
            let _ = slot.set(shard);
        }
        let target = Target {
            placement: Arc::clone(&placement),
            generations,
            blocking,
            published,
        };
        // Purged only through what a power cut reopens from (RS4, spec/recovery): without a
        // Shard, not at all.
        let durable = Arc::downgrade(&slot);
        wal.hold_purge_to(Box::new(move || {
            let checkpoint = durable.upgrade()?.get()?.durable_checkpoint()?;
            checkpoint.entry.map(|e| e.index)
        }));
        let serving = Arc::new(AtomicBool::new(false));
        let transfers = Arc::<snapshot::Transfers>::default();
        let mut machine = StateMachine {
            shard: Arc::clone(&slot),
            target: target.clone(),
            serving: Arc::clone(&serving),
            blocking,
            wal: wal.clone(),
            budget,
            applying: Arc::clone(&applying),
            order: Mutex::default(),
            transfers: Arc::clone(&transfers),
            keep,
            shard_incarnation: 0,
        };
        let entered = machine.enter_incarnation(id, shard_incarnation, start);
        let shard_incarnation = entered.await?;
        let raft = Raft::new(id, config, network, wal.clone(), machine);
        // openraft keeps only the text of what its storage failed for: a state lost is told from
        // the record its state machine kept of it, or the Replication WAL, whose first entry held and
        // those around each change of leader openraft reads as it starts, in segments the open may
        // have known by their indexes alone.
        let raft = Runtime::scope(seed, raft).await.map_err(|e| {
            let lost = applying.lost.get().map(String::as_str);
            match lost.or_else(|| wal.damage()) {
                Some(why) => crate::lost(why.to_owned()),
                None => io::Error::other(e),
            }
        })?;
        serving.store(true, Ordering::Release);
        let bytes = budget.bytes.min(Semaphore::MAX_PERMITS as u64) as usize;
        Ok(Self {
            id,
            raft,
            shard: slot,
            blocking,
            budget,
            entries: Arc::new(Semaphore::new(budget.entries as usize)),
            bytes: Arc::new(Semaphore::new(bytes)),
            op_id_retention_ms: op_id_retention.as_millis() as u64,
            clock,
            applying,
            stepped_down: tokio::sync::watch::Sender::new(None),
            proposing: Arc::default(),
            target,
            freshness: Freshness::new(freshness_clock),
            shard_incarnation,
            wal,
            pace: Arc::default(),
            transfers,
        })
    }

    /// The bytes its Replication WAL takes on the disk.
    pub fn log_bytes(&self) -> u64 {
        self.wal.bytes()
    }

    /// The entries its Replication WAL holds ([`LogStore::entries`]).
    pub fn log_entries(&self) -> u64 {
        self.wal.entries()
    }

    /// The size of the segments its Replication WAL writes from now on
    /// ([`LogStore::set_segment_bytes`]): a cut gives back whole ones only.
    pub fn set_segment_bytes(&self, bytes: u64) {
        self.wal.set_segment_bytes(bytes);
    }

    /// The entry [`Self::cut_log`] may purge through to leave its Replication WAL `bytes`, never
    /// fewer than [`LOG_BYTES_KEPT`], and `entries`, never fewer than [`LEAST_ENTRIES`], or as near
    /// as it may: not past an entry applied here, nor, while a Shard snapshot in transfer holds the
    /// purge, past it or the last snapshot built, as the next one may wait for the transfer. `None`
    /// where that gives nothing back, or the last cut purges as far.
    pub fn log_cut(&self, bytes: u64, entries: u64) -> Option<u64> {
        let (applied, built) = {
            let m = self.raft.metrics();
            let m = m.borrow_watched();
            (m.last_applied?.index, m.snapshot.map_or(0, |s| s.index))
        };
        let upto = match self.transfers.oldest() {
            Some(sent) => sent.min(built),
            None => applied,
        };
        let through = self.cut_point(bytes, entries, upto);
        through.filter(|&through| through > self.wal.cut().load(Ordering::Relaxed))
    }

    /// The entry to purge through to leave its Replication WAL `bytes` and `entries`, or the least it
    /// keeps of each, `upto` at the furthest.
    fn cut_point(&self, bytes: u64, entries: u64, upto: u64) -> Option<u64> {
        let bytes = self.wal.purge_point(bytes, LOG_BYTES_KEPT, upto);
        let entries = self.wal.entry_point(entries.max(LEAST_ENTRIES));
        bytes.max(entries.map(|e| e.min(upto)))
    }

    /// The Shard snapshots it sends, their turn come.
    pub fn sending(&self) -> Vec<snapshot::Progress> {
        self.transfers.under_way()
    }

    /// What its Replication WAL holds that no cut may take while a Shard snapshot of entry `entry` is
    /// in transfer ([`Self::log_cut`]).
    pub fn kept_since(&self, entry: u64) -> Writes {
        let built = self.raft.metrics().borrow_watched().snapshot;
        let through = entry.min(built.map_or(0, |s| s.index));
        self.wal.after(through).into()
    }

    /// Holds the writes proposed here to `rate` a second, or to none any more: while it sends a Shard
    /// snapshot that they would outrun, by its Node's disk ([`Self::give_up_transfers`]).
    pub fn slow_writes(&self, rate: Option<Writes>) {
        self.pace.set(rate);
    }

    /// The rate its writes are held to ([`Self::slow_writes`]): for tests.
    #[doc(hidden)]
    pub fn slowed(&self) -> Option<Writes> {
        self.pace.state().rate
    }

    /// What its Replication WAL took since it opened, and whether a write waited for
    /// [`Self::slow_writes`] since this was last asked.
    pub fn written(&self) -> (Writes, bool) {
        (self.wal.written().into(), self.pace.waited())
    }

    /// Gives up the Shard snapshots in transfer without which its Replication WAL could be cut to
    /// `bytes` and `entries` ([`Self::log_cut`]), its share of its Node's budgets: each sender then
    /// sends no more of it ([`ShardSnapshot::given_up`]), and openraft sends another later. Else the
    /// log would grow for as long as the transfer lasts (RS5).
    pub fn give_up_transfers(&self, bytes: u64, entries: u64) {
        let applied = self.raft.metrics().borrow_watched().last_applied;
        let wanted = applied.and_then(|a| self.cut_point(bytes, entries, a.index));
        self.transfers.give_up(wanted.unwrap_or(0));
    }

    /// Purges its Replication WAL through entry `through` ([`Self::log_cut`]), past the entries kept
    /// for a Replica behind ([`ENTRIES_KEPT`]): one further behind is sent a Shard snapshot. Behind
    /// the last snapshot built, or one it has built, which publishes a manifest: so never past the
    /// durable Replication checkpoint (RS4), nor past a Shard snapshot in transfer (RS5). openraft
    /// does it once it reads the log for no other Replica, as one that lacks entries before `through`
    /// is refused them from then on ([`LogStore::cut`]). Nothing where no snapshot came within
    /// [`CUT_BUILT_WITHIN`], or the Replica stops.
    pub async fn cut_log(&self, through: u64) {
        let built = |m: &RaftMetrics<Types>| m.snapshot.is_some_and(|s| s.index >= through);
        let covered = built(&self.raft.metrics().borrow_watched());
        if !covered {
            if self.raft.trigger().snapshot().await.is_err() {
                return;
            }
            let wait = self.raft.wait(Some(CUT_BUILT_WITHIN));
            if wait
                .metrics(built, "a snapshot to cut behind")
                .await
                .is_err()
            {
                return;
            }
        }
        // A Shard snapshot captured since is at an entry applied, so past it.
        if self.transfers.allow(through) && self.raft.trigger().purge_log(through).await.is_ok() {
            self.wal.cut().store(through, Ordering::Relaxed);
        }
    }

    /// The Shard incarnation it runs under: its Node's Catalog's as it opened, or the one it
    /// held, if higher. It answers no message sent under another (INVARIANTS.md RS12).
    pub fn shard_incarnation(&self) -> u64 {
        self.shard_incarnation
    }

    /// What it holds for good, halted or stopped too: returns once every entry its Replication WAL
    /// took is durable, one that a power cut would drop never told held; an error where a write or
    /// a sync of it failed before that. Read from its Replication WAL and its Shard, not from its
    /// Raft, which counts a Shard snapshot before it is installed.
    pub async fn held(&self) -> io::Result<HeldState> {
        let log = self.wal.clone().get_log_state().await?;
        // A purge leaves no entry to wait for.
        if let Some(last) = log
            .last_log_id
            .filter(|l| log.last_purged_log_id < Some(*l))
        {
            self.wal.durable(last.index).await?;
        }
        let shard = self.shard.get();
        let applied = shard.and_then(|s| s.durable_checkpoint()?.entry);
        let metrics = self.raft.metrics().borrow_watched().clone();
        let membership = metrics.membership_config.membership();
        Ok(HeldState {
            shard_incarnation: self.shard_incarnation,
            last: log.last_log_id.as_ref().map(entry_id).max(applied),
            data_replicas: membership.get_joint_config().clone(),
        })
    }

    /// Takes a Shard snapshot sent to this Replica, record by record, each imported as it comes
    /// into a new Replica generation, opened once whole ([`snapshot::Receiver::finish`]), for its
    /// Raft's `install_full_snapshot`, which selects it: over the Shard it holds, if any (RS7).
    /// Refused if this Replica stops meanwhile.
    pub fn receive_snapshot(&self) -> snapshot::Receiver {
        snapshot::Receiver::of(&self.target)
    }

    /// Steps this Replica down once it has led for `after` ([`QUORUM_LOST_AFTER`]) without an
    /// answer from a majority of its Data Replicas, as the Catalog's Leader does (INVARIANTS.md
    /// RG3, `thoth-server`'s `raft::step_down`): openraft 0.10 never does, and such a Primary
    /// Replica, its lease run out, refuses new writes yet leaves the ones it proposed waiting
    /// until it hears of a later Primary term. It hands the role to another Data Replica,
    /// openraft's one way to stop leading: from then on it takes no write and confirms no Read
    /// barrier, and its pending writes are answered [`WriteError::Unknown`] at once
    /// ([`Self::write`]); once an election timeout passes it asks the others (Pre-Vote), leading
    /// again only once a majority votes for it. A Primary Replica that is its group's only Data
    /// Replica never steps down. It also steps down at once, its pending writes answered alike,
    /// once a committed Membership change took it out of the Data Replicas, where openraft (0.10.2)
    /// lets it lead on as a Search-only Replica (thoth-ng-5eyq.29, [`Self::change_data_replicas`]).
    /// Runs until the group stops; spawn it beside the Replica.
    pub fn step_down(&self, after: Duration) -> impl Future<Output = ()> + Send + 'static {
        let (raft, stepped_down) = (self.raft.clone(), self.stepped_down.clone());
        async move {
            let mut metrics = raft.metrics();
            // The term this Replica leads under, since when, and whether it stepped down in it:
            // openraft reports no majority's answer before the first.
            let mut led: Option<(u64, tokio::time::Instant, bool)> = None;
            loop {
                let to = {
                    let m = metrics.borrow_watched();
                    let other = furthest_first(&m, |v| *v != m.id).first().copied();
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
                            let quiet = acked.map_or_else(
                                || since.elapsed(),
                                |at| openraft::Instant::elapsed(&**at),
                            );
                            // Once the change that took it out commits, as openraft's own step
                            // down of a Primary Replica taken out of the Membership waits for.
                            //
                            // shortcut: left leading so only by a change not handed over first (a
                            // Primary Replica that stays losing the role mid-change), it hands the
                            // role to the Data Replica furthest along without `hand_over`'s
                            // heartbeat, which one just restarted refuses (thoth-ng-5eyq.30), and
                            // tries no other: the group elects an election timeout later; use
                            // `hand_over` here if thoth-ng-5eyq.26.7's removals meet it.
                            let committed = m.committed_membership_config.log_id();
                            let removed = outside(&m) && m.membership_config.log_id() == committed;
                            let due = !*handed && (removed || quiet > after);
                            *handed |= due;
                            due.then_some(to)
                        }
                    }
                };
                if let Some(to) = to {
                    tracing::warn!(?after, "this Primary Replica is no Data Replica, or no majority of the Data Replicas answers it: it steps down");
                    if raft.trigger().transfer_leader(to).await.is_err() {
                        return;
                    }
                    stepped_down.send_replace(led.map(|(term, ..)| term));
                }
                // A heartbeat: a Primary Replica that hears from no one sees its metrics change
                // no more.
                let changed =
                    tokio::time::timeout(Duration::from_millis(1_000), metrics.changed()).await;
                if let Ok(Err(_)) = changed {
                    return;
                }
            }
        }
    }

    /// Hands this Replica's role of Primary Replica to the Data Replica `to`, and returns once
    /// this Replica hears that `to` took it, within `within`. The one way to hand the role over
    /// on purpose (a planned stop, a Data Replica removed): [`Self::step_down`] alone, cut off
    /// from a majority, hands it to whichever answers.
    ///
    /// openraft (0.10.2) starts a restarted Raft with no flushed log id, and a target refuses
    /// the hand-over until an AppendEntries flushes one, while the Primary Replica sends no
    /// heartbeat once it hands over (thoth-ng-5eyq.30): so `to` first acknowledges a heartbeat
    /// sent after this call, whose answer comes once it flushed through the heartbeat's entry.
    pub async fn hand_over(&self, to: NodeId, within: Duration) -> Result<(), HandOverError> {
        let deadline = tokio::time::Instant::now() + within;
        let left = || deadline.saturating_duration_since(tokio::time::Instant::now());
        let m = self.raft.metrics().borrow_watched().clone();
        if m.current_leader != Some(self.id) {
            return Err(HandOverError::NotPrimaryReplica);
        }
        let stopped = |e: openraft::errors::Fatal<Types>| HandOverError::Stopped(e.to_string());
        let asked = tokio::time::Instant::now();
        // Every wait within `within`: a trigger waits while openraft's API channel is full.
        let triggered = tokio::time::timeout(left(), self.raft.trigger().heartbeat()).await;
        triggered
            .map_err(|_| HandOverError::Unheard)?
            .map_err(stopped)?;
        // Sent at `asked` or later: openraft records an acknowledged heartbeat's sending time.
        let heard = |m: &RaftMetrics<Types>| {
            let since = asked.elapsed();
            let acked = m.heartbeat.as_ref().and_then(|h| *h.get(&to)?);
            acked.is_some_and(|at| openraft::Instant::elapsed(&*at) <= since)
        };
        let wait = self.raft.wait(Some(left()));
        (wait.metrics(heard, "a heartbeat acknowledged").await)
            .map_err(|_| HandOverError::Unheard)?;
        let trigger = self.raft.trigger();
        let triggered = tokio::time::timeout(left(), trigger.transfer_leader(to)).await;
        triggered
            .map_err(|_| HandOverError::NotTaken)?
            .map_err(stopped)?;
        let term = m.current_term;
        let taken = |m: &RaftMetrics<Types>| m.current_leader == Some(to) && m.current_term > term;
        let wait = self.raft.wait(Some(left()));
        (wait.metrics(taken, "the role taken").await).map_err(|_| HandOverError::NotTaken)?;
        Ok(())
    }

    /// Makes `voters` its group's Data Replicas through this Replica, which must be the Primary
    /// Replica, and returns once the change committed, within `within`. A Data Replica taken out
    /// stays a Search-only Replica if `retain`, and leaves the group otherwise; each one added
    /// must be a Search-only Replica already (replication design section 9, "Intent in the
    /// Catalog, Membership in the Replication group").
    ///
    /// A change that takes this Replica out is not proposed here: it first hands the role to a
    /// Data Replica that stays ([`Self::hand_over`]), trying each, the furthest along its
    /// Replication WAL first, the next if one does not take it, each within its share of what is
    /// left of `within`; then answers [`MembershipError::HandedOver`], for the change to be
    /// proposed there. So no Search-only Replica is left leading (thoth-ng-5eyq.29), and the group
    /// holds no election for it. If none takes it, nothing is proposed. A change that keeps none of
    /// the Data Replicas, as one replacing a group's only Data Replica, is refused
    /// [`MembershipError::Failed`]: add the replacement as a Data Replica first.
    pub async fn change_data_replicas(
        &self,
        voters: BTreeSet<NodeId>,
        retain: bool,
        within: Duration,
    ) -> Result<(), MembershipError> {
        let m = self.raft.metrics().borrow_watched().clone();
        if m.current_leader != Some(self.id) {
            let leader = elsewhere(self.id, m.current_leader);
            return Err(MembershipError::NotPrimaryReplica { leader });
        }
        if !voters.contains(&self.id) {
            let stay = furthest_first(&m, |v| voters.contains(v));
            let deadline = tokio::time::Instant::now() + within;
            let mut refused = MembershipError::Failed("no Data Replica stays".into());
            for (i, &to) in stay.iter().enumerate() {
                // Its share, so one that is down leaves the next its turn.
                let left = deadline.saturating_duration_since(tokio::time::Instant::now());
                match self.hand_over(to, left / (stay.len() - i) as u32).await {
                    Ok(()) => return Err(MembershipError::HandedOver { to }),
                    Err(e @ (HandOverError::Unheard | HandOverError::NotTaken)) => {
                        refused = MembershipError::HandOver(e)
                    }
                    Err(e) => return Err(MembershipError::HandOver(e)),
                }
            }
            return Err(refused);
        }
        let changed = self.raft.change_membership(voters, retain);
        match tokio::time::timeout(within, changed).await {
            Ok(Ok(_)) => Ok(()),
            Ok(Err(RaftError::APIError(ClientWriteError::ForwardToLeader(f)))) => {
                let leader = elsewhere(self.id, f.leader_id);
                Err(MembershipError::NotPrimaryReplica { leader })
            }
            Ok(Err(e)) => Err(MembershipError::Failed(e.to_string())),
            Err(_) => Err(MembershipError::Failed("not committed in time".into())),
        }
    }

    pub fn raft(&self) -> &Raft {
        &self.raft
    }

    /// Its Confirmations, held since its start (design section 6; INVARIANTS.md RS9).
    pub fn freshness(&self) -> &Freshness {
        &self.freshness
    }

    /// Its Engine Shard, the selected Replica generation's; `None` until a Replica opened
    /// without one installs a Shard snapshot or applies its first entry. An install puts
    /// another in its place (RS7): what reads one Shard holds the one it took.
    pub fn shard(&self) -> Option<Arc<Shard>> {
        self.shard.get()
    }

    /// Its Shard: a Replica without one is no Primary Replica.
    fn the_shard(&self) -> Result<Arc<Shard>, WriteError> {
        let primary = || self.raft.metrics().borrow_watched().current_leader;
        (self.shard.get()).ok_or_else(|| WriteError::NotPrimaryReplica {
            leader: elsewhere(self.id, primary()),
        })
    }

    /// Why this Replica's group stopped, if its storage did not stop it: its Engine refused a
    /// committed entry for the entry itself, or it panicked applying committed entries, in its
    /// state machine or its Engine's writer (RS2); or a Shard snapshot's capture, build or install
    /// failed a check, not on its disk (RS6). Within one release no entry [`Self::write`] proposes
    /// is refused so, as every check runs before it proposes; an entry a Replica of another
    /// release decodes or limits otherwise may be. Held in memory only: a Node restart applies
    /// the entry again.
    pub fn halted(&self) -> Option<&str> {
        self.applying.halted.get().map(String::as_str)
    }

    /// Tests only: this Replica's state machine panics as it hands its Engine the committed
    /// Batch of Op id `op_id`, as an Engine bug would, until the Replica is dropped.
    #[doc(hidden)]
    pub fn panic_applying(&self, op_id: &[u8]) {
        let _ = self.applying.panic_on.set(op_id.to_vec());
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
    /// answers the original Seq range, deduplicated, as long as the Op id is inside retention; where
    /// it would have to wait, as below, from the one this Replica applied, or has to apply, as it
    /// adds nothing.
    ///
    /// Waits `wait` at most in all, on the Shard's Ingest throttle, the group's [`Budget`] and the
    /// Node's ingest bytes in that order ([`Self::admit`]), then is refused
    /// [`WriteError::Backpressure`], nothing proposed: no bound holds once it is. It holds nothing
    /// while it waits for the throttle, and ends its wait at once, refused
    /// [`WriteError::NotPrimaryReplica`], once this Replica leads no more.
    ///
    /// A Primary Replica cut off from its group answers its pending writes
    /// [`WriteError::Unknown`] once it steps down ([`Self::step_down`]), or once it hears of a
    /// later Primary term, whichever comes first.
    pub async fn write(
        &self,
        op_id: Vec<u8>,
        mutations: Vec<RecordBody>,
        wait: Duration,
    ) -> Result<Written, WriteError> {
        let (proposed_at_ms, op_id_retention_ms) = (self.clock.now_ms(), self.op_id_retention_ms);
        if outside(&self.raft.metrics().borrow_watched()) {
            return Err(WriteError::NotPrimaryReplica { leader: None });
        }
        let (shard, client) = (self.the_shard()?, Some(mutations.len()));
        let prepared =
            shard.prepare_replicated(op_id, mutations, proposed_at_ms, op_id_retention_ms);
        let (batch, refused, hash) = prepared.map_err(WriteError::Refused)?;
        if let Some(refused) = refused {
            // A Primary Replica newly elected may not have applied the Batch a retry names yet:
            // it looks again once applied through every entry committed, as a get waits (SC7).
            self.barrier(None).await.map_err(not_read)?;
            let ack = shard.op_id_ack(&batch.op_id, proposed_at_ms, op_id_retention_ms);
            if ack.map_err(WriteError::Refused)?.is_none() {
                return Err(WriteError::Refused(refused));
            }
        }
        self.commit(&shard, batch, hash, client, Some(wait)).await
    }

    /// [`Self::write`] for the Engine's own Batch `name`, a Delete job's command, chunk or
    /// completion ([`Shard::prepare_engine_replicated`]), which only the Shard's Primary Replica
    /// proposes (design section 9, "Background mutations"; INVARIANTS.md RS11): committed under
    /// its name, so the same Batch proposed again, by this Primary Replica or a later one, is
    /// deduplicated, and one of other content under the name is refused
    /// [`WriteError::OpIdConflict`], each applied by every Replica alike in log order. Never held
    /// back by the Ingest throttle, whose lag waits on it (L12), but by the two budgets, for
    /// `wait` at most if given.
    pub async fn write_engine(
        &self,
        name: &str,
        records: Vec<RecordBody>,
        wait: Option<Duration>,
    ) -> Result<Written, WriteError> {
        if outside(&self.raft.metrics().borrow_watched()) {
            return Err(WriteError::NotPrimaryReplica { leader: None });
        }
        let shard = self.the_shard()?;
        let prepared = shard.prepare_engine_replicated(name, records);
        let (batch, hash) = prepared.map_err(WriteError::Refused)?;
        self.commit(&shard, batch, hash, None, wait).await
    }

    /// Proposes `batch`, of content hash `payload_hash`, once admitted within `wait`, the Ingest
    /// throttle among what it waits on for a `client`'s, of so many mutations; or answers it from
    /// the same Batch sent before ([`Self::write`]).
    async fn commit(
        &self,
        shard: &Shard,
        batch: ReplicatedBatch,
        payload_hash: [u8; 32],
        client: Option<usize>,
        wait: Option<Duration>,
    ) -> Result<Written, WriteError> {
        self.first_answer().await;
        let named = (&batch.op_id[..], &payload_hash);
        let deadline = wait.map(|w| tokio::time::Instant::now() + w);
        loop {
            // Admitted at once, as most are, it is proposed whatever the metrics say, for openraft to
            // decide, and one sent before for its apply to find: looked for only before a wait, as
            // that reads the Operation directory.
            let admitted = self.admit(shard, client, &batch, deadline).now_or_never();
            let admitted = match admitted {
                Some(Ok(admitted)) => admitted,
                Some(Err(e @ WriteError::TooLarge { .. })) => return Err(e),
                _ => {
                    if let Some(written) = self.sent_before(shard, named).await? {
                        return Ok(written);
                    }
                    let admitted = pin!(self.admit(shard, client, &batch, deadline));
                    match select(admitted, pin!(self.moved_on())).await {
                        // For its router to send on, where its lease ran out as it waited.
                        Either::Left((Err(held @ WriteError::Backpressure { .. }), _)) => {
                            return Err(self.takes_none().unwrap_or(held))
                        }
                        Either::Left((admitted, _)) => admitted?,
                        Either::Right((Some(refused), _)) => return Err(refused),
                        Either::Right((None, _)) => continue,
                    }
                }
            };
            // The same Batch is proposed already: answered from it, holding nothing meanwhile.
            let Ok(claim) = self.proposing.claim(named) else {
                drop(admitted);
                match self.sent_before(shard, named).await? {
                    Some(written) => return Ok(written),
                    None => continue,
                }
            };
            return self.propose(batch, admitted, claim).await;
        }
    }

    /// The answer to the Batch of Op id and content hash `named` from the same one this Replica
    /// applied, or proposed and applies now, if any. An applied one is answered only as a get reads
    /// it, past a Read barrier: a Primary Replica cut off from its group for good, as one whose
    /// group started anew without it (RS12), speaks for none of its history, and its outcome is
    /// unknown here. So it is of one openraft dropped, as the role changed, or still holds once
    /// this Replica stepped down, this write's with it. None for one that committed and was not
    /// applied, as its Op id names other content.
    async fn sent_before(
        &self,
        shard: &Shard,
        named: (&[u8], &[u8; 32]),
    ) -> Result<Option<Written>, WriteError> {
        loop {
            // Looked for first: openraft answers an entry only once it is applied.
            let proposed = self.proposing.answered(named);
            let applied = shard.applied_batch(named, self.clock.now_ms(), self.op_id_retention_ms);
            if let Some(ack) = applied.map_err(WriteError::Refused)? {
                let confirmed = self.barrier(Some(SENT_BEFORE_WITHIN)).await;
                confirmed.map_err(|e| match not_read(e) {
                    WriteError::NotPrimaryReplica { leader } => WriteError::Unknown { leader },
                    e => e,
                })?;
                return Ok(Some(Written {
                    appended: Appended { ack, deduped: true },
                    entry: None,
                    wal_commit: Duration::ZERO,
                    canonical_commit: Duration::ZERO,
                }));
            }
            let Some(mut proposed) = proposed else {
                return Ok(None);
            };
            let term = self.raft.metrics().borrow_watched().current_term;
            let mut stepped_down = self.stepped_down.subscribe();
            let stepped_down = pin!(stepped_down.wait_for(|t| *t >= Some(term)));
            if let Either::Right(_) = select(pin!(proposed.changed()), stepped_down).await {
                return Err(WriteError::Unknown { leader: None });
            }
            if !*proposed.borrow() {
                return Err(self.unanswered());
            }
        }
    }

    /// Waits until `deadline`, if any, for what `batch` needs before it is proposed, in this order: its
    /// turn, where writes are slowed ([`Pace`]); its Seqs of the Ingest throttle, for a `client`'s Batch of so many
    /// mutations (L12); one entry and its bytes of the group's [`Budget`], given back once openraft
    /// answers it; its bytes of the Engine's, given back once it is in the Replication WAL (L10).
    /// Each is served in the order asked. Refused [`WriteError::Backpressure`] past `deadline`, or
    /// [`WriteError::TooLarge`] if its frames alone are past the group's budget; all is given back then,
    /// and where the wait is dropped.
    async fn admit(
        &self,
        shard: &Shard,
        client: Option<usize>,
        batch: &ReplicatedBatch,
        deadline: Option<tokio::time::Instant>,
    ) -> Result<Admitted, WriteError> {
        let bytes = batch.frames.len();
        let too_large = WriteError::TooLarge {
            bytes: bytes as u64,
            budget: self.budget.bytes,
        };
        let units = (u32::try_from(bytes).ok())
            .filter(|&b| u64::from(b) <= self.budget.bytes)
            .ok_or(too_large)?;
        let record = RECORD_BYTES + batch.op_id.len() + bytes;
        let place = self.pace.take(record, deadline).await;
        let place = place.map_err(|retry_after| WriteError::Backpressure { retry_after })?;
        let passed = match (client, deadline) {
            (Some(mutations), Some(deadline)) => {
                let passed = shard.pass_throttle(mutations, deadline).await;
                Some(passed.map_err(|e| match e {
                    AppendError::Backpressure { retry_after } => {
                        WriteError::Backpressure { retry_after }
                    }
                    e => WriteError::Refused(e),
                })?)
            }
            _ => None,
        };
        let budgets = async {
            let entry = Arc::clone(&self.entries).acquire_owned().await;
            let bytes_ = Arc::clone(&self.bytes).acquire_many_owned(units).await;
            let share = shard.ingest_share(bytes as u64).await;
            let never = "the semaphores are never closed";
            ([entry.expect(never), bytes_.expect(never)], share)
        };
        // A wait that is ready when first polled is not cut short, whatever the deadline.
        let (budget, share) = match deadline {
            None => budgets.await,
            Some(deadline) => (tokio::time::timeout_at(deadline, budgets).await)
                .map_err(|_| WriteError::Backpressure { retry_after: None })?,
        };
        Ok(Admitted {
            place,
            passed,
            budget,
            share,
        })
    }

    /// Why this Replica takes no write as the Primary Replica now, if so, by what openraft refuses
    /// one proposed for: it does not lead, or as no Data Replica; or its lease ran out, no majority
    /// of the Data Replicas having answered it for as long, where they may have elected another: so
    /// it did before this Replica stepped down ([`Self::step_down`]), which its metrics do not say.
    fn takes_none(&self) -> Option<WriteError> {
        let metrics = self.raft.metrics();
        let m = metrics.borrow_watched();
        let leads = m.running_state.is_ok() && m.current_leader == Some(self.id) && !outside(&m);
        let lease = Duration::from_millis(self.raft.config().election_timeout_max);
        let acked = m.last_quorum_acked.as_ref();
        let leased = acked.is_some_and(|at| openraft::Instant::elapsed(&**at) < lease)
            || furthest_first(&m, |v| *v != self.id).is_empty();
        let leader = elsewhere(self.id, m.current_leader);
        (!leads || !leased).then_some(WriteError::NotPrimaryReplica { leader })
    }

    /// Ends once this Replica takes no write as the Primary Replica any more, its Node stopping
    /// among them, with the refusal of a write that waits: at once where it takes none already; or,
    /// with none, once it applied an entry of its own Primary term, if it had not as this began:
    /// every entry its log held of an earlier Primary Replica's is applied then, where a write sent
    /// again may be.
    async fn moved_on(&self) -> Option<WriteError> {
        let (mut metrics, mut stepped_down) = (self.raft.metrics(), self.stepped_down.subscribe());
        let own = |m: &RaftMetrics<Types>| {
            let applied = m.last_applied.as_ref().map(|l| l.leader_id.term);
            applied == Some(m.current_term)
        };
        let applied = own(&metrics.borrow_watched());
        loop {
            if let Some(refused) = self.takes_none() {
                return Some(refused);
            }
            if !applied && own(&metrics.borrow_watched()) {
                return None;
            }
            let (changed, stepped_down) = (pin!(metrics.changed()), pin!(stepped_down.changed()));
            if let Either::Left((Err(_), _)) = select(changed, stepped_down).await {
                return Some(WriteError::NotPrimaryReplica { leader: None });
            }
        }
    }

    /// Proposes `batch` to the group, `admitted`, and answers once committed and applied here
    /// ([`Self::write`]): no refusal of it says that nothing was proposed but openraft's own.
    async fn propose(
        &self,
        batch: ReplicatedBatch,
        admitted: Admitted,
        claim: Option<Claim>,
    ) -> Result<Written, WriteError> {
        let Admitted {
            place,
            passed,
            budget,
            share,
        } = admitted;
        let started = Instant::now();
        let proposal = Proposal {
            op_id: batch.op_id,
            frames: batch.frames,
            proposed_at_ms: self.clock.now_ms(),
            op_id_retention_ms: self.op_id_retention_ms,
            held: InMemory(Some(Arc::new(share))),
        };
        if let Some(place) = place {
            place.spend();
        }
        if let Some(passed) = passed {
            passed.spend();
        }
        let (tx, answer) = oneshot::channel();
        let responder = Reserved {
            _budget: budget,
            claim,
            tx,
        };
        let mut stepped_down = self.stepped_down.subscribe();
        (self.raft.client_write_ff(proposal, Some(responder)).await)
            .map_err(|e| WriteError::Stopped(e.to_string()))?;
        // Its entry stays with openraft, holding its budget, and may still commit.
        let answer = match select(answer, pin!(stepped_down.changed())).await {
            Either::Left((answer, _)) => answer,
            Either::Right(_) => return Err(WriteError::Unknown { leader: None }),
        };
        let (response, entry) = match answer {
            Ok(Ok(written)) => (written.data, entry_id(&written.log_id)),
            Ok(Err(ClientWriteError::ForwardToLeader(f))) => {
                return Err(WriteError::NotPrimaryReplica {
                    leader: elsewhere(self.id, f.leader_id),
                })
            }
            Ok(Err(ClientWriteError::LogEntryDiscarded(f))) => {
                return Err(WriteError::Unknown {
                    leader: elsewhere(self.id, f.leader_id),
                })
            }
            Ok(Err(e)) => return Err(WriteError::Stopped(e.to_string())),
            Err(_) => return Err(self.unanswered()),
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
                entry: Some(entry),
                wal_commit,
                canonical_commit,
            }),
            Outcome::OpIdConflict => Err(WriteError::OpIdConflict { entry }),
            Outcome::NoBatch => unreachable!("a proposal's entry carries a Batch"),
        }
    }

    /// Waits, a heartbeat at most, for a majority of the Data Replicas to answer this Replica
    /// once in the Primary term it leads, if none has yet (openraft's `last_quorum_acked`):
    /// until then openraft holds a Primary Replica just elected without a lease and refuses its
    /// writes naming no Primary Replica, as it does one cut off, and the routing Node would move
    /// off it (thoth-ng-5eyq.62). One whose majority answered before and stopped is not waited
    /// for; one that no majority answers within the heartbeat is refused so, as cut off.
    async fn first_answer(&self) {
        let id = self.id;
        let unanswered = move |m: &RaftMetrics<Types>| {
            m.current_leader == Some(id) && m.last_quorum_acked.is_none()
        };
        if !unanswered(&self.raft.metrics().borrow_watched()) {
            return;
        }
        let beat = Duration::from_millis(self.raft.config().heartbeat_interval);
        let wait = self.raft.wait(Some(beat));
        // Unanswered by then, the write goes on and openraft refuses it.
        let _ = (wait.metrics(move |m| !unanswered(m), "a majority's first answer")).await;
    }

    /// Reads `pk`'s Current revision through this Replica, which must be the Shard's Primary
    /// Replica, under a Read barrier of the get's own (design section 4, "Exact gets";
    /// INVARIANTS.md RS3): openraft's `ReadPolicy::ReadIndex`, never `ReadPolicy::LeaseRead`,
    /// confirms this Replica Primary Replica with a majority of the Data Replicas in a round
    /// started after the get arrived, at a position no earlier than every entry committed then
    /// nor than this Primary term's first entry; the get then waits for this Replica's Applied
    /// position to reach it, which openraft counts only once `apply` returned, so once the
    /// Engine published the PK and document state through it ([`StateMachine::apply`]), and
    /// reads. So it reads every write acknowledged before it was sent, through whichever Primary
    /// Replica, and nothing uncommitted. Gets that arrive before a round starts share it; one
    /// that arrives later waits for the next (openraft coalesces the rounds to each Data
    /// Replica). Answered or refused within `within`, but for the read itself, which no deadline
    /// cuts short.
    pub async fn get(&self, pk: &[u8], within: Duration) -> Result<Option<Revision>, GetError> {
        self.barrier(Some(within)).await?;
        self.read(pk).await
    }

    /// [`Self::barrier`] within `within`, for what reads this Replica's Engine other than a get,
    /// a Delete job's state: refused as a get is.
    pub async fn read_barrier(&self, within: Duration) -> Result<(), GetError> {
        self.barrier(Some(within)).await
    }

    /// What a Primary Replica waits for before it resumes proposals of its own, a Delete job's
    /// next Batch (INVARIANTS.md RS11): a Read barrier ([`Self::read_barrier`]), then its Engine
    /// applied through the last entry its log held once the barrier was confirmed, which every
    /// proposal it made in this Primary term before the call precedes, one whose answer was lost
    /// ([`WriteError::Unknown`]) among them. Answers the Primary term and the Seq its Engine
    /// applied through then: no proposal of this term made before the call commits past it.
    /// Within `within`, refused as a get is, and [`GetError::NotPrimaryReplica`] if this Replica
    /// no longer leads in that term by then.
    pub async fn settle(&self, within: Duration) -> Result<(u64, u64), GetError> {
        let deadline = tokio::time::Instant::now() + within;
        self.barrier(Some(within)).await?;
        let id = self.id;
        // From the Raft core's own state, which the metrics may lag: the term it leads in and
        // the last entry its log holds, so every proposal before the call.
        let state = self.raft.with_raft_state(move |st| {
            let leader = *st.vote_ref().leader_id();
            let led = st.server_state == openraft::ServerState::Leader && leader.voted_for == id;
            (led, leader.term, st.log_ids.last().map(|l| l.index))
        });
        let (term, last) = match tokio::time::timeout_at(deadline, state).await {
            Ok(Ok((true, term, last))) => (term, last),
            Ok(Ok((false, ..))) => {
                let leader = self.raft.metrics().borrow_watched().current_leader;
                return Err(GetError::NotPrimaryReplica {
                    leader: elsewhere(id, leader),
                });
            }
            Ok(Err(e)) => return Err(GetError::Stopped(e.to_string())),
            Err(_) => return Err(GetError::Behind),
        };
        let led =
            move |m: &RaftMetrics<Types>| m.current_leader == Some(id) && m.current_term == term;
        let applied = move |m: &RaftMetrics<Types>| m.last_applied.map(|l| l.index) >= last;
        let left = deadline.saturating_duration_since(tokio::time::Instant::now());
        let wait = self.raft.wait(Some(left));
        // The metrics may lag the core's term: only a later one ends the wait early.
        let done = move |m: &RaftMetrics<Types>| m.current_term > term || (led(m) && applied(m));
        let settled = wait.metrics(done, "its own log applied");
        match settled.await {
            Ok(m) if led(&m) => {}
            Ok(m) => {
                return Err(GetError::NotPrimaryReplica {
                    leader: elsewhere(id, m.current_leader),
                })
            }
            Err(openraft::metrics::WaitError::Timeout(..)) => return Err(GetError::Behind),
            Err(e) => return Err(GetError::Stopped(e.to_string())),
        }
        let shard = self.shard.get().ok_or(GetError::Behind)?;
        Ok((term, shard.applied().map_or(0, |a| a.seq)))
    }

    /// Waits for a Read barrier of this call's own, then for this Replica's Engine to have
    /// applied through it ([`Self::get`]): every entry committed when the call arrived. Within
    /// `within`, or for as long as the caller waits.
    async fn barrier(&self, within: Option<Duration>) -> Result<(), GetError> {
        let deadline = within.map(|w| tokio::time::Instant::now() + w);
        let option = LinearizerOption::from(ReadPolicy::ReadIndex);
        let linearizer = self.linearizer(deadline, option).await?;
        let left = deadline.map(|d| d.saturating_duration_since(tokio::time::Instant::now()));
        match linearizer.try_await_ready(&self.raft, left).await {
            Ok(Ok(_)) => Ok(()),
            Ok(Err(_)) => Err(GetError::Behind),
            Err(e) => Err(GetError::Stopped(e.to_string())),
        }
    }

    /// A Read barrier of this call's own, confirmed by a majority of the Data Replicas in a round
    /// started after the call arrived ([`Self::get`]), by `deadline` if one is given, as `option`
    /// asks for that round.
    async fn linearizer(
        &self,
        deadline: Option<tokio::time::Instant>,
        mut option: LinearizerOption,
    ) -> Result<openraft::raft::linearizable_read::Linearizer<Types>, GetError> {
        if outside(&self.raft.metrics().borrow_watched()) {
            return Err(GetError::NotPrimaryReplica { leader: None });
        }
        if let Some(deadline) = deadline {
            let within = deadline.saturating_duration_since(tokio::time::Instant::now());
            option = option.with_wait_timeout(within);
        }
        let barrier = self.raft.get_read_linearizer(option);
        let barrier = match deadline {
            Some(deadline) => tokio::time::timeout_at(deadline, barrier).await,
            None => Ok(barrier.await),
        };
        match barrier {
            Ok(Ok(linearizer)) => Ok(linearizer),
            Ok(Err(RaftError::APIError(LinearizableReadError::ForwardToLeader(f)))) => {
                Err(GetError::NotPrimaryReplica {
                    leader: elsewhere(self.id, f.leader_id),
                })
            }
            Ok(Err(RaftError::APIError(LinearizableReadError::QuorumNotEnough(_)))) | Err(_) => {
                Err(GetError::NoReadBarrier)
            }
            Ok(Err(RaftError::Fatal(e))) => Err(GetError::Stopped(e.to_string())),
        }
    }

    /// The Primary Replica's answer to a probe for a Confirmation (design section 6, step 2;
    /// INVARIANTS.md RS9), from itself or another Replica: the read position of a Read barrier of
    /// the probe's own, confirmed as a get's is ([`Self::get`]) by a majority's answers to a round
    /// sent after the probe arrived, so a probe that arrives while a round is in flight waits for
    /// the next, and the position, `max(no-op, commit)`, is no earlier than every entry committed
    /// when it arrived. Unlike a get's, the round is no heartbeat sent for it: the probe rides the
    /// next the Primary Replica sends anyway, at its heartbeat interval, or an append, so a probe
    /// adds no Replication message. Answered only once this Replica knows the
    /// position committed (`spec/freshness`, `probe_before_noop`): a get waits for its Replica to
    /// apply through the read position, the no-op included, so it never reads before the no-op
    /// commits; a probe waits for no apply, so without this wait the Primary Replica would give
    /// out a position not committed yet. No Engine is waited on: the Replica that asked applies
    /// through the position itself before it maps it to a Seq. Refused as a get is, within
    /// `within`.
    pub async fn confirm(&self, within: Duration) -> Result<EntryId, GetError> {
        let deadline = tokio::time::Instant::now() + within;
        // A round sent after the probe arrived (no acknowledgement of before reused), but none
        // sent for it.
        let option = LinearizerOption::new(Some(Duration::ZERO), false);
        let linearizer = self.linearizer(Some(deadline), option).await?;
        let read = *linearizer.read_log_id().log_id();
        let left = deadline.saturating_duration_since(tokio::time::Instant::now());
        // Committed in its own log, the Primary Replica's included, through it or through an
        // entry of a later term, which took its place.
        let settled = |m: &RaftMetrics<Types>| m.local_committed.as_ref() >= Some(&read);
        let wait = self.raft.wait(Some(left));
        match wait
            .metrics(settled, "a probe's read position committed")
            .await
        {
            // An entry of its own term committed at or past it: its no-op too, which precedes.
            Ok(m) if m.local_committed.map(|c| c.leader_id.term) == Some(read.leader_id.term) => {
                Ok(entry_id(&read))
            }
            Ok(m) => Err(GetError::NotPrimaryReplica {
                leader: elsewhere(self.id, m.current_leader),
            }),
            Err(openraft::metrics::WaitError::Timeout(..)) => Err(GetError::NoReadBarrier),
            Err(e) => Err(GetError::Stopped(e.to_string())),
        }
    }

    /// Looks `pk` up in the Engine, which reads files: on a blocking thread, as the server's
    /// gets do (`Coordinator::get_document`), so a slow disk holds no runtime thread; inline
    /// under `Syncer::blocking`, where the state machine blocks its one thread too and a seed
    /// replays only if nothing leaves it.
    async fn read(&self, pk: &[u8]) -> Result<Option<Revision>, GetError> {
        let shard = self.shard.get().ok_or(GetError::Behind)?;
        if self.blocking {
            return shard.get(pk).map_err(GetError::Read);
        }
        let pk = pk.to_vec();
        let read = tokio::task::spawn_blocking(move || shard.get(&pk)).await;
        let read = read.unwrap_or_else(|e| std::panic::resume_unwind(e.into_panic()));
        read.map_err(GetError::Read)
    }

    /// Why openraft dropped a write's entry unanswered: the group stopped on this Replica, or it
    /// was shut down, and the entry may have committed.
    fn unanswered(&self) -> WriteError {
        let metrics = self.raft.metrics().borrow_watched().clone();
        match metrics.running_state {
            Err(e) => WriteError::Stopped(e.to_string()),
            Ok(()) => WriteError::Unknown {
                leader: elsewhere(self.id, metrics.current_leader),
            },
        }
    }

    /// Whether its stop began ([`Self::shutdown`]), as it does before it is opened again.
    pub fn stopping(&self) -> bool {
        self.target.generations.stopped.load(Ordering::SeqCst)
    }

    /// Whether its state machine's task ended, which goes on past its Raft's stop
    /// ([`Self::shutdown`]) with a Shard snapshot it installs: only this Replica holds its Shard
    /// then, the one installed if any.
    pub fn let_go(&self) -> bool {
        Arc::strong_count(&self.shard) == 1
    }

    /// Stops this Replica's Raft; its state machine, and with it its hold on the Shard, goes
    /// once its task ends ([`Self::let_go`]). A Shard snapshot it imports gives up at its next
    /// record, and the generation it imported into is removed (RS7): it is sent again once the
    /// Replica runs.
    pub async fn shutdown(&self) {
        (self.target.generations.stopped).store(true, Ordering::SeqCst);
        let _ = self.raft.shutdown().await;
    }
}

/// What a write's entry is answered through ([`Replica::write`]). It holds the write's share of
/// the ingest budget until openraft answers the entry or drops it, so a write whose caller gave
/// up still counts against the budget while its entry may commit.
pub struct Reserved<T> {
    _budget: [OwnedSemaphorePermit; 2],
    claim: Option<Claim>,
    tx: oneshot::Sender<T>,
}

/// What a write took before it is proposed ([`Replica::admit`]): nothing is proposed without.
struct Admitted {
    place: Option<Place>,
    passed: Option<Passed>,
    budget: [OwnedSemaphorePermit; 2],
    share: Share,
}

/// An amount of writes, as a Replication WAL holds them.
#[derive(Debug, Clone, Copy, Default, PartialEq)]
pub struct Writes {
    pub bytes: f64,
    pub entries: f64,
}

impl From<(u64, u64)> for Writes {
    fn from((bytes, entries): (u64, u64)) -> Self {
        Self {
            bytes: bytes as f64,
            entries: entries as f64,
        }
    }
}

/// What a Batch's record in the Replication WAL takes beside its Op id and frames, within some 13
/// bytes: its head, its log id, its times and its fields' names.
const RECORD_BYTES: usize = 125;

/// How late a write that waited for its turn may be, and those after it go at once to make up for
/// it: a timer is a millisecond or two late, more on a busy machine, where a small write's turn may
/// be far shorter. So it is all that a Shard idle for a while may burst by, too.
const CREDIT: Duration = Duration::from_millis(10);

/// Holds a Primary Replica's writes to a rate ([`Replica::slow_writes`]): one goes once what those
/// before it added is worked off at that rate, in the order they asked.
#[derive(Default)]
struct Pace {
    state: Mutex<PaceState>,
    /// Of the write that waits: the others wait for it, so that a turn wakes one of them, not each.
    turn: tokio::sync::Mutex<()>,
    /// Wakes that one to look again.
    again: tokio::sync::Notify,
}

#[derive(Default)]
struct PaceState {
    /// What they may add a second, if they are held.
    rate: Option<Writes>,
    /// What those that went added and is not worked off as of `at`; less than nothing by
    /// [`CREDIT`]'s worth at the most.
    owed: Writes,
    at: Option<tokio::time::Instant>,
    /// Whether one waited ([`Pace::waited`]).
    waited: bool,
}

impl PaceState {
    /// How long until the next write may go; none where they are not held.
    fn wait(&mut self) -> Option<Duration> {
        let now = tokio::time::Instant::now();
        let passed = (self.at.replace(now)).map_or(0.0, |at| (now - at).as_secs_f64());
        let Some(rate) = self.rate else {
            self.owed = Writes::default();
            return None;
        };
        let left = |owed: f64, rate: f64| (owed - rate * passed).max(-rate * CREDIT.as_secs_f64());
        self.owed = Writes {
            bytes: left(self.owed.bytes, rate.bytes),
            entries: left(self.owed.entries, rate.entries),
        };
        let longest = (self.owed.bytes / rate.bytes).max(self.owed.entries / rate.entries);
        Some(Duration::from_secs_f64(longest.max(0.0)))
    }
}

impl Pace {
    fn state(&self) -> MutexGuard<'_, PaceState> {
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
    }

    fn set(&self, rate: Option<Writes>) {
        let mut state = self.state();
        if state.rate != rate {
            // Until now, what was owed was worked off at the old one.
            state.wait();
            state.rate = rate;
            self.again.notify_one();
        }
    }

    /// Whether a write waited since this was last asked: one that waits still looks again, and so
    /// says it again.
    fn waited(&self) -> bool {
        let waited = std::mem::take(&mut self.state().waited);
        if waited {
            self.again.notify_one();
        }
        waited
    }

    /// The place of a write that adds `bytes`, waited for until `deadline`, if any; past it, how long
    /// until the next may go. None, and nothing but this look, where writes are not held.
    async fn take(
        self: &Arc<Self>,
        bytes: usize,
        deadline: Option<tokio::time::Instant>,
    ) -> Result<Option<Place>, Option<Duration>> {
        if self.state().rate.is_none() {
            return Ok(None);
        }
        let took = Writes {
            bytes: bytes as f64,
            entries: 1.0,
        };
        let turn = async {
            let _turn = self.turn.lock().await;
            loop {
                let wait = {
                    let mut state = self.state();
                    let wait = state.wait()?;
                    if wait.is_zero() {
                        state.owed.bytes += took.bytes;
                        state.owed.entries += took.entries;
                        return Some(took);
                    }
                    state.waited = true;
                    wait
                };
                let _ = tokio::time::timeout(wait, self.again.notified()).await;
            }
        };
        let took = match deadline {
            None => turn.await,
            Some(deadline) => {
                (tokio::time::timeout_at(deadline, turn).await).map_err(|_| self.state().wait())?
            }
        };
        Ok(took.map(|took| Place {
            pace: Arc::clone(self),
            took: Some(took),
        }))
    }
}

/// What a write took of its Primary Replica's [`Pace`]: given back once dropped, unless it is
/// proposed.
struct Place {
    pace: Arc<Pace>,
    took: Option<Writes>,
}

impl Place {
    fn spend(mut self) {
        self.took = None;
    }
}

impl Drop for Place {
    fn drop(&mut self) {
        if let Some(took) = self.took {
            let mut state = self.pace.state();
            state.owed.bytes -= took.bytes;
            state.owed.entries -= took.entries;
            self.pace.again.notify_one();
        }
    }
}

/// The writes a Replica proposed that openraft has not answered, by Op id, each with the hash of
/// its content: the same one sent again waits for its answer, and proposes nothing
/// ([`Replica::sent_before`]).
#[derive(Default)]
struct Proposing(Mutex<Proposals>);

type Proposals = HashMap<Vec<u8>, ([u8; 32], Resolved)>;

/// Told once openraft answered a write's entry or dropped it, as its sender goes: whether it
/// committed, and so was applied first.
type Resolved = tokio::sync::watch::Receiver<bool>;

impl Proposing {
    fn lock(&self) -> MutexGuard<'_, Proposals> {
        self.0.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Of the Batch `named`, if it is proposed here.
    fn answered(&self, (op_id, hash): (&[u8], &[u8; 32])) -> Option<Resolved> {
        let proposing = self.lock();
        let (of, answered) = proposing.get(op_id)?;
        (of == hash).then(|| answered.clone())
    }

    /// The Batch `named` as the one proposed under its Op id, until the claim is dropped; refused
    /// where the same one is. None for one of other content than the one proposed, which its apply
    /// refuses.
    fn claim(
        self: &Arc<Self>,
        (op_id, hash): (&[u8], &[u8; 32]),
    ) -> Result<Option<Claim>, Proposed> {
        let mut proposing = self.lock();
        if let Some((of, _)) = proposing.get(op_id) {
            return if of == hash { Err(Proposed) } else { Ok(None) };
        }
        let (committed, answered) = tokio::sync::watch::channel(false);
        proposing.insert(op_id.to_vec(), (*hash, answered));
        Ok(Some(Claim {
            of: Arc::clone(self),
            op_id: op_id.to_vec(),
            committed,
        }))
    }
}

/// The same Batch is proposed already.
struct Proposed;

/// A write's place among those [`Proposing`].
struct Claim {
    of: Arc<Proposing>,
    op_id: Vec<u8>,
    /// Dropped after the claim is out of the map, which wakes those that wait for its answer.
    committed: tokio::sync::watch::Sender<bool>,
}

impl Drop for Claim {
    fn drop(&mut self) {
        self.of.lock().remove(&self.op_id);
    }
}

/// How long a write sent again waits for a majority to confirm the Primary Replica that applied it
/// before, as a get does in a Server.
const SENT_BEFORE_WITHIN: Duration = Duration::from_secs(2);

/// Why a Read barrier a write waited for before it was proposed refuses it.
fn not_read(e: GetError) -> WriteError {
    match e {
        GetError::NotPrimaryReplica { leader } => WriteError::NotPrimaryReplica { leader },
        GetError::Stopped(why) => WriteError::Stopped(why),
        _ => WriteError::NotPrimaryReplica { leader: None },
    }
}

impl<T: OptionalSend + 'static> Responder<Types, T> for Reserved<T> {
    /// Kept for those that wait for its answer, which wakes them, once it is applied.
    fn on_commit(&mut self, _: LogId) {
        if let Some(claim) = &self.claim {
            claim.committed.send_if_modified(|committed| {
                *committed = true;
                false
            });
        }
    }

    fn on_complete(self, result: T) {
        let _ = self.tx.send(result);
    }
}

/// The Primary Replica a refusal names, never the Replica `id` refusing: openraft names its
/// committed vote's node, which may be this one after it stopped leading (`Raft::as_leader`),
/// and a client sent back here would loop.
fn elsewhere(id: NodeId, leader: Option<NodeId>) -> Option<NodeId> {
    leader.filter(|&l| l != id)
}

/// Whether the Replica whose metrics are `m` leads its group without being one of its Data
/// Replicas: openraft (0.10.2) lets a Primary Replica that a Membership change takes out of them
/// lead on as a Search-only Replica (thoth-ng-5eyq.29), which answers no write, get or probe as
/// the Primary Replica, refused from the moment the change is in its log, and steps down once it
/// commits ([`Replica::step_down`]).
fn outside(m: &RaftMetrics<Types>) -> bool {
    let mut voters = m.membership_config.membership().voter_ids();
    m.current_leader == Some(m.id) && !voters.any(|v| v == m.id)
}

/// The Data Replicas of the Membership in the Primary Replica's metrics `m` that `keep` keeps,
/// the furthest along its Replication WAL first (openraft's matched log ids; the lowest id
/// first among those alike, as all are right after an election, before any answered).
fn furthest_first(m: &RaftMetrics<Types>, keep: impl Fn(&NodeId) -> bool) -> Vec<NodeId> {
    let matched = |to: &NodeId| {
        let replication = m.replication.as_ref();
        replication.and_then(|r| r.get(to).cloned().flatten())
    };
    let voters = m.membership_config.membership().voter_ids();
    let mut voters: Vec<NodeId> = voters.filter(|v| keep(v)).collect();
    voters.sort_by_key(|to| std::cmp::Reverse(matched(to)));
    voters
}

/// The Replication WAL position of `log_id`.
pub fn entry_id(log_id: &LogId) -> EntryId {
    EntryId {
        primary_term: log_id.leader_id.term,
        index: log_id.index,
    }
}

fn log_id(entry: EntryId) -> LogId {
    LogId::new_term_index(entry.primary_term, entry.index)
}

/// A Membership as the Replication checkpoint keeps it, which the Engine stores unread.
fn encode_membership(m: &MembershipOf<Types>) -> io::Result<Vec<u8>> {
    let mut bytes = Vec::new();
    ciborium::into_writer(m, &mut bytes).map_err(io::Error::other)?;
    Ok(bytes)
}

fn decode_membership(bytes: &[u8]) -> io::Result<MembershipOf<Types>> {
    ciborium::from_reader(bytes).map_err(|e| {
        io::Error::other(format!(
            "the Replication checkpoint's Membership does not decode: {e}"
        ))
    })
}

/// A Replica that does not serve: its Shard's open and its Replication WAL establish no one
/// Applied position (RS4). Its state is lost ([`crate::state_lost`]).
fn unrecoverable(why: String) -> io::Error {
    tracing::error!(%why, "Replication group: the Replica does not serve");
    crate::lost(format!(
        "no consistent Applied position, the Replica does not serve: {why}"
    ))
}

/// A Replica's state machine: its Engine Shard, which applies every committed entry that
/// carries a Batch in the group's order (RS1, RS2), and where it keeps it.
pub struct StateMachine {
    shard: Slot,
    /// Where its Replica generations are kept, which it runs, and what its Node puts over one.
    target: Target,
    /// Set once openraft has started: it asks for the current snapshot twice as it starts, where
    /// none is captured.
    serving: Arc<AtomicBool>,
    wal: LogStore<Types>,
    budget: Budget,
    /// Every wait on a disk blocks the thread, as the Replication WAL's Syncer does
    /// (`Syncer::blocking`): a harness on one thread in paused time.
    blocking: bool,
    applying: Arc<Applying>,
    order: Mutex<Order>,
    /// The Shard snapshots it captured that are in transfer.
    transfers: Arc<snapshot::Transfers>,
    /// openraft's `max_in_snapshot_log_to_keep`: it purges through as many entries before each
    /// snapshot it builds.
    keep: u64,
    /// The Shard incarnation its Replica runs under, which its Replication checkpoint carries.
    shard_incarnation: u64,
}

/// How far a state machine has handed entries to its Engine and seen Batches answered, checked as
/// it applies (RS2): each entry the one right after the last, so in order, none twice and none
/// skipped ([`Self::hand`]), and, in a debug build, each new Batch's Seqs right after the last
/// Batch's, without a gap.
#[derive(Debug, Default)]
struct Order {
    /// The last entry handed over; at startup, the Shard's Applied position's.
    entry: Option<LogId>,
    /// The last Seq a new Batch was answered with; at startup, the Shard's.
    seq: u64,
}

impl Order {
    /// Takes `entry` as handed over. An error, as for one damaged, where it is not the one after
    /// the last: openraft counts the entries between them applied.
    fn hand(&mut self, entry: &LogId) -> io::Result<()> {
        let after = |last: &LogId| {
            entry.index == last.index + 1 && entry.leader_id.term >= last.leader_id.term
        };
        if let Some(last) = self.entry.filter(|last| !after(last)) {
            return Err(crate::lost(format!(
                "entry {entry} handed over after {last}: out of order, twice, or one skipped"
            )));
        }
        self.entry = Some(*entry);
        Ok(())
    }
}

/// The Engine's answer to an entry handed to it: its Batch's, `None` for one without.
type Answer = Pin<Box<dyn Future<Output = Result<Option<Appended>, AppendError>> + Send>>;

/// A committed entry handed to the Engine.
struct InFlight {
    entry: LogId,
    responder: Option<ApplyResponder<Types>>,
    bytes: u64,
    /// Of the Engine's ingest bytes, with the entries it was loaded with.
    _share: Option<Arc<Share>>,
    sent: Instant,
}

/// An entry in flight with its Engine's answer, and when the answer came.
type Answered = (InFlight, Result<Option<Appended>, AppendError>, Instant);

/// The entries one `apply` has handed over, answered in their order, and their frame bytes. What
/// it still holds when it is dropped, an `apply` cut short, leaves `applying`.
struct Flight {
    answers: FuturesOrdered<Pin<Box<dyn Future<Output = Answered> + Send>>>,
    batches: u64,
    bytes: u64,
    applying: Arc<Applying>,
}

impl Flight {
    fn new(applying: Arc<Applying>) -> Self {
        Self {
            answers: FuturesOrdered::new(),
            batches: 0,
            bytes: 0,
            applying,
        }
    }

    fn push(&mut self, entry: InFlight, answer: Answer) {
        let bytes = entry.bytes;
        (self.batches, self.bytes) = (self.batches + 1, self.bytes + bytes);
        self.applying.entries.fetch_add(1, Ordering::Relaxed);
        self.applying.bytes.fetch_add(bytes, Ordering::Relaxed);
        self.answers.push_back(Box::pin(async move {
            let answered = answer.await;
            (entry, answered, Instant::now())
        }));
    }

    /// Takes an answered Batch out of the counts.
    fn answered(&mut self, bytes: u64) {
        (self.batches, self.bytes) = (self.batches - 1, self.bytes - bytes);
        self.applying.entries.fetch_sub(1, Ordering::Relaxed);
        self.applying.bytes.fetch_sub(bytes, Ordering::Relaxed);
    }
}

impl Drop for Flight {
    fn drop(&mut self) {
        self.applying
            .entries
            .fetch_sub(self.batches, Ordering::Relaxed);
        self.applying.bytes.fetch_sub(self.bytes, Ordering::Relaxed);
    }
}

impl StateMachine {
    /// Has the indexes of its Replication WAL that are due written, on a thread of the runtime's
    /// blocking pool: nothing waits for them but this Replica's stop, before its files may go. It
    /// waits until its slot is let go of, whatever Shard an install put there meanwhile
    /// ([`Replica::let_go`]), and its Shard.
    fn index_log(&self) {
        if !self.wal.index_due() {
            return;
        }
        let held = (Arc::clone(&self.shard), self.shard.get());
        let wal = self.wal.clone();
        let write = move || {
            wal.write_indexes();
            drop(held);
        };
        match self.blocking {
            true => write(),
            false => drop(tokio::task::spawn_blocking(write)),
        }
    }

    fn order(&self) -> MutexGuard<'_, Order> {
        self.order.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Takes a Batch answered at Seqs `first..=last`: in a debug build, a new one must start
    /// right after the last, and a deduplicated one lie at or before it.
    fn answered_at(&self, first: u64, last: u64, deduped: bool) {
        if !cfg!(debug_assertions) {
            return;
        }
        let mut order = self.order();
        let after = order.seq;
        match deduped {
            true => debug_assert!(
                first <= last && last <= after,
                "a deduplicated Batch at Seqs {first} to {last}, past Seq {after}, the last written"
            ),
            false => {
                debug_assert!(
                    first == after + 1 && first <= last,
                    "a new Batch at Seqs {first} to {last} after Seq {after}: a gap or Seqs twice"
                );
                order.seq = last;
            }
        }
    }

    /// Waits for `future`: blocking the thread when every wait on a disk does.
    async fn wait<F: Future>(&self, future: F) -> F::Output {
        match self.blocking {
            true => block_on(future),
            false => future.await,
        }
    }

    /// `e`, which stops this Replica's group at a Shard snapshot's `what`: kept as why it
    /// halted ([`Replica::halted`]) unless its storage failed ([`storage_failed`]).
    fn snapshot_failed(&self, what: &str, e: io::Error) -> io::Error {
        halt(&self.applying, what, e)
    }

    /// Answers `answered`'s entry: an error if it failed to apply, which stops the group's
    /// application on this Replica (RS2).
    fn answer(&self, flight: &mut Flight, answered: Answered) -> io::Result<()> {
        let (entry, answer, at) = answered;
        flight.answered(entry.bytes);
        let outcome = match answer {
            Ok(None) => Outcome::NoBatch,
            Ok(Some(Appended { ack, deduped })) => {
                self.answered_at(ack.first_seq, ack.last_seq, deduped);
                Outcome::Batch {
                    first_seq: ack.first_seq,
                    last_seq: ack.last_seq,
                    deduped,
                }
            }
            Err(e) if conflict(&e) => Outcome::OpIdConflict,
            Err(e) => return Err(self.applying.failed(&entry.entry, &e)),
        };
        if let Some(responder) = entry.responder {
            responder.send(Response {
                outcome,
                canonical_commit: at.saturating_duration_since(entry.sent),
            });
        }
        Ok(())
    }

    /// Answers the oldest entry in flight once its Engine has; `false` if none is in flight.
    async fn answer_oldest(&self, flight: &mut Flight) -> io::Result<bool> {
        match self.wait(flight.answers.next()).await {
            Some(answered) => self.answer(flight, answered).map(|()| true),
            None => Ok(false),
        }
    }

    /// Answers the entries in flight whose Engine has answered, oldest first.
    fn answer_ready(&self, flight: &mut Flight) -> io::Result<()> {
        while let Some(Some(answered)) = flight.answers.next().now_or_never() {
            self.answer(flight, answered)?;
        }
        Ok(())
    }

    /// Waits for `future`, answering meanwhile each entry in flight as its Engine answers it, which
    /// lets go of what it holds.
    async fn answering<F: Future>(&self, flight: &mut Flight, future: F) -> io::Result<F::Output> {
        self.answer_ready(flight)?;
        let mut future = pin!(future);
        loop {
            let next = poll_fn(|cx| {
                if let Poll::Ready(output) = future.as_mut().poll(cx) {
                    return Poll::Ready(Either::Left(output));
                }
                match flight.answers.poll_next_unpin(cx) {
                    Poll::Ready(Some(answered)) => Poll::Ready(Either::Right(answered)),
                    _ => Poll::Pending,
                }
            });
            match self.wait(next).await {
                Either::Left(output) => return Ok(output),
                Either::Right(answered) => self.answer(flight, answered)?,
            }
        }
    }

    /// Hands each committed entry of `entries` to the Engine, in order, once this Replica's
    /// Replication WAL holds it durably and the [`Budget`] has room: its Batch, or its
    /// Membership change, or nothing, so its Replication checkpoint moves past it (RS4); and
    /// answers the entries in flight as their Engine does. An error on the first entry that
    /// fails, or that cannot be read or made durable: none after it is handed over.
    ///
    /// openraft gives `entries` blank but for a Membership, gathered whole before this runs
    /// ([`LogStore`]'s `entries_stream`). Each is loaded from the Replication WAL here, about
    /// 1 MiB of them at a time, under a share of the Engine's ingest bytes that each holds until
    /// it is answered, one budget for the Shards of a Node; or under the Engine's spare, where
    /// writes proposed and not appended yet hold the budget (`Shard::apply_share`), which may
    /// themselves wait for this. No wait for either lasts for ever: it holds no other but those of
    /// entries handed over, which the Engine answers without one, and lets go of them meanwhile
    /// ([`Self::answering`]); so does every other group's.
    async fn hand_over<S>(
        &self,
        shard: &Shard,
        entries: &mut S,
        flight: &mut Flight,
    ) -> io::Result<()>
    where
        S: Stream<Item = io::Result<EntryResponder<Types>>> + Unpin + OptionalSend,
    {
        let mut blank: VecDeque<_> = entries.try_collect().await?;
        let (mut loaded, mut share) = (VecDeque::new(), None);
        while let Some((next, responder)) = blank.pop_front() {
            if loaded.is_empty() {
                let index = next.log_id.index;
                let (run, bytes) = self.wal.run(index, index + 1 + blank.len() as u64);
                // The last run's is its entries' alone now: none is held here while one is waited
                // for.
                share = None;
                let waited = self.answering(flight, shard.apply_share(bytes)).await?;
                share.replace(Arc::new(waited));
                let loading = self.target.placement.fs.crash_point("apply.loading");
                loading.map_err(io::Error::other)?;
                let after = blank.iter().map(|(e, _)| e.log_id);
                let ids = std::iter::once(next.log_id).chain(after);
                let ids: Vec<LogId> = ids.take(run.max(1) as usize).collect();
                loaded.extend(self.wal.load(&ids).await?);
            }
            let entry = loaded.pop_front().expect("one at least was loaded");
            let bytes = match &entry.payload {
                EntryPayload::Normal(p) => p.frames.len() as u64,
                _ => 0,
            };
            let budget = self.budget;
            while flight.answers.len() >= budget.entries.max(1) as usize
                || (!flight.answers.is_empty() && flight.bytes + bytes > budget.bytes)
            {
                self.answer_oldest(flight).await?;
            }
            // Only what this Replica's own Replication WAL holds durably (RS2, spec/recovery).
            (self.answering(flight, self.wal.durable(entry.log_id.index))).await??;
            let log_id = entry.log_id;
            self.order().hand(&log_id)?;
            let id = entry_id(&log_id);
            let mut answer: Answer = match entry.payload {
                EntryPayload::Normal(p) => {
                    if self.applying.panic_on.get() == Some(&p.op_id) {
                        panic!("injected: a panic handing over entry {log_id}");
                    }
                    let committed = CommittedBatch {
                        entry: id,
                        proposed_at_ms: p.proposed_at_ms,
                        op_id_retention_ms: p.op_id_retention_ms,
                        batch: ReplicatedBatch {
                            op_id: p.op_id,
                            frames: p.frames,
                        },
                    };
                    Box::pin(shard.apply_committed(committed).map(|r| r.map(Some)))
                }
                EntryPayload::Membership(m) => {
                    let m = Some(encode_membership(&m)?);
                    Box::pin(shard.apply_without_batch(id, m).map(|r| r.map(|()| None)))
                }
                EntryPayload::Blank => Box::pin(
                    shard
                        .apply_without_batch(id, None)
                        .map(|r| r.map(|()| None)),
                ),
            };
            let answer = match (&mut answer).now_or_never() {
                // Refused at once, before the writer: no later entry may reach it.
                Some(Err(e)) if !conflict(&e) => return Err(self.applying.failed(&log_id, &e)),
                // Answered already: a future that ended is not polled again.
                Some(answered) => Box::pin(std::future::ready(answered)) as Answer,
                None => answer,
            };
            let entry = InFlight {
                entry: log_id,
                responder,
                bytes,
                _share: share.clone(),
                sent: Instant::now(),
            };
            flight.push(entry, answer);
        }
        Ok(())
    }

    /// [`Self::hand_over`], then answers every entry handed over, past a failure too: the Engine
    /// applied or refused each. The first error, if any.
    async fn apply_all<S>(&self, entries: &mut S) -> io::Result<()>
    where
        S: Stream<Item = io::Result<EntryResponder<Types>>> + Unpin + OptionalSend,
    {
        let shard = self.shard_or_open().await?;
        let mut flight = Flight::new(Arc::clone(&self.applying));
        let handed = self.hand_over(&shard, entries, &mut flight).await;
        let mut answered = Ok(());
        loop {
            match self.answer_oldest(&mut flight).await {
                Ok(true) => {}
                Ok(false) => break,
                Err(e) => answered = answered.and(Err(e)),
            }
        }
        handed.and(answered)
    }

    /// The last Membership change among the entries between the open's cut, its durable
    /// Replication checkpoint, and its Applied position, the last Batch after it (RS4), and the
    /// proposed time and Op id retention of each that carries a Batch (RS1): from the Replication
    /// WAL, which must hold every one, or the Replica does not serve. Never a gap passed over:
    /// openraft would purge one at startup. Read one entry at a time, so a reopen holds one
    /// Batch's frames in memory at most, however many lie past the cut (RS5).
    async fn changes_since_cut(&mut self, r: Reopened) -> io::Result<Recovered> {
        let Some(position) = r.position else {
            return Ok((None, Vec::new()));
        };
        let from = r.cut.map_or(0, |c| c.index + 1);
        let (mut change, mut batches) = (None, Vec::new());
        for index in from..=position.index {
            let entry = self.wal.try_get_log_entries(index..=index).await?.pop();
            let last = index == position.index;
            let Some(e) = entry.filter(|e| !last || entry_id(&e.log_id) == position) else {
                return Err(unrecoverable(format!(
                    "the Replication WAL lacks entry {index} of those between the Replication \
                     checkpoint's entry {:?} and the Applied position {position:?}, which the \
                     Canonical log's last BatchCommit names",
                    r.cut
                )));
            };
            match e.payload {
                EntryPayload::Membership(m) => {
                    let encoded = encode_membership(&m)?;
                    let entry = entry_id(&e.log_id);
                    change = Some(MembershipRecord { entry, encoded });
                }
                EntryPayload::Normal(p) => batches.push((p.proposed_at_ms, p.op_id_retention_ms)),
                EntryPayload::Blank => {}
            }
        }
        Ok((change, batches))
    }
}

impl StateMachine {
    /// Its Shard; one opened empty where none is, for a Replica opened without one that is
    /// sent entries from the start of its group's log rather than a Shard snapshot.
    async fn shard_or_open(&self) -> io::Result<Arc<Shard>> {
        if let Some(shard) = self.shard.get() {
            return Ok(shard);
        }
        let (placement, generations) = (&self.target.placement, &self.target.generations);
        let (p, selected) = (
            Arc::clone(placement),
            generations.selected.load(Ordering::SeqCst),
        );
        let shard = Arc::new(on_disk(self.blocking, move || p.open_empty(selected)).await?);
        shard.set_shard_incarnation(self.shard_incarnation);
        snapshot::release_on_close(&shard, placement, generations);
        let _ = self.shard.set(Arc::clone(&shard));
        Ok(shard)
    }

    /// The live Replication checkpoint of its Shard as a snapshot's meta: its entry and
    /// Membership. `None` without a Shard, or before its first Membership.
    fn meta(&self) -> io::Result<Option<(Arc<Shard>, SnapshotMetaOf<Types>)>> {
        let Some(shard) = self.shard.get() else {
            return Ok(None);
        };
        let Some(checkpoint) = shard.replication_checkpoint() else {
            return Ok(None);
        };
        Ok(meta_of(&checkpoint)?.map(|meta| (shard, meta)))
    }
}

/// A snapshot's meta at Replication checkpoint `c`: `None` before its first Membership.
fn meta_of(c: &ReplicationCheckpoint) -> io::Result<Option<SnapshotMetaOf<Types>>> {
    let (Some(entry), Some(m)) = (c.entry, &c.membership) else {
        return Ok(None);
    };
    let membership = decode_membership(&m.encoded)?;
    Ok(Some(SnapshotMetaOf::<Types> {
        last_log_id: Some(log_id(entry)),
        last_membership: StoredMembership::new(Some(log_id(m.entry)), membership),
    }))
}

/// Runs `f`, which waits on a disk: on a blocking thread, or inline when every wait on a disk
/// blocks the thread (`Syncer::blocking`).
pub(crate) async fn on_disk<T: Send + 'static>(
    blocking: bool,
    f: impl FnOnce() -> T + Send + 'static,
) -> T {
    if blocking {
        return f();
    }
    match tokio::task::spawn_blocking(f).await {
        Ok(ran) => ran,
        Err(e) if e.is_panic() => std::panic::resume_unwind(e.into_panic()),
        // Cancelled, `f` never run, only as the runtime shuts down: its tasks go with it, this one
        // too, where it panicked as a Node stopped while a Replica waited on a disk.
        Err(_) => std::future::pending().await,
    }
}

/// What the Replication WAL gives a reopened Shard (`Shard::recovered`).
type Recovered = (Option<MembershipRecord>, Vec<(u64, u64)>);

fn conflict(e: &AppendError) -> bool {
    matches!(e, AppendError::OpIdConflict)
}

/// `e`, which stops a Replica's group at a Shard snapshot's `what`, kept in `applying` as why
/// it halted unless its storage failed.
fn halt(applying: &Applying, what: &str, e: io::Error) -> io::Error {
    if !storage_failed(&e) {
        let _ = applying.halted.set(format!("{what}: {e}"));
    }
    e
}

/// Whether `e` comes from a disk, down its causes: an OS error, a filesystem's, or the Engine's
/// storage, corrupt or its writer stopped. Not a check that refused (a transfer that does not
/// verify, a checkpoint that does not agree, a Shard dropped meanwhile).
fn storage_failed(e: &io::Error) -> bool {
    use thoth_engine::manifest::ManifestError;
    let manifest = |m: &ManifestError| {
        matches!(
            m,
            ManifestError::Fs(_) | ManifestError::Corrupt { .. } | ManifestError::InDoubt(_)
        )
    };
    let mut at: Option<&(dyn std::error::Error + 'static)> = Some(e);
    while let Some(error) = at {
        if let Some(io) = error.downcast_ref::<io::Error>() {
            if io.raw_os_error().is_some() {
                return true;
            }
            // An `io::Error`'s `source` skips the error it wraps.
            at = io
                .get_ref()
                .map(|e| e as &(dyn std::error::Error + 'static));
            continue;
        }
        // Their transparent variants pass `source` on past what they wrap: matched here.
        let storage = match error.downcast_ref::<LogError>() {
            Some(LogError::Manifest(m)) => manifest(m),
            Some(l) => matches!(
                l,
                LogError::Fs(_)
                    | LogError::Corrupt { .. }
                    | LogError::WriterStopped(_)
                    | LogError::OpDirectory(_)
            ),
            None => error.downcast_ref::<ManifestError>().is_some_and(manifest),
        };
        if storage || error.is::<FsError>() {
            return true;
        }
        at = error.source();
    }
    false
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

/// A snapshot build: the live Replication checkpoint when it was asked for, made durable
/// (RS5). openraft keeps only the meta, and purges its Replication WAL up to it.
pub struct Checkpointer {
    at: Option<(Arc<Shard>, SnapshotMetaOf<Types>)>,
    blocking: bool,
    applying: Arc<Applying>,
}

impl RaftSnapshotBuilder<Types> for Checkpointer {
    type SnapshotData = ShardSnapshot;

    /// Publishes a manifest, which holds the live Replication checkpoint, unless the durable
    /// one already covers the build's.
    async fn build_snapshot(&mut self) -> io::Result<SnapshotOf<Types, ShardSnapshot>> {
        let failed = |e| halt(&self.applying, "building a Shard snapshot", e);
        let (shard, meta) = self.at.clone().ok_or_else(|| {
            failed(io::Error::other(
                "no Shard, or no Membership applied yet: no snapshot to build",
            ))
        })?;
        let at = meta.last_log_id.map(|l| l.index);
        let durable = shard
            .durable_checkpoint()
            .and_then(|c| c.entry.map(|e| e.index));
        if durable < at {
            let publish = move || shard.publish(Default::default()).map(drop);
            let published = on_disk(self.blocking, publish).await;
            published.map_err(|e| failed(io::Error::other(e)))?;
        }
        Ok(SnapshotOf::<Types, ShardSnapshot> {
            meta,
            snapshot: ShardSnapshot::built(),
        })
    }
}

impl StateMachine {
    /// The Shard's own Applied position and Membership, its live Replication checkpoint's, never
    /// what this state machine keeps (RS4): after a reopen, the entry of the last Batch past its
    /// durable Replication checkpoint, or the Replication checkpoint's own when there is none, so
    /// openraft delivers again every entry after it, those without a Batch, duplicates and
    /// conflicts included, and they restore the logical time they brought (RS1). The Membership is
    /// the Replication checkpoint's, replaced by the last change the Replication WAL holds up to
    /// that entry; openraft reads the later ones from the Replication WAL itself.
    ///
    /// Without a Shard, none: its Replication WAL is then purged of nothing.
    async fn reopened_state(&mut self) -> io::Result<(Option<LogId>, StoredMembershipOf<Types>)> {
        let purged = self.wal.get_log_state().await?.last_purged_log_id;
        let Some(shard) = self.shard.get() else {
            if let Some(p) = purged {
                return Err(unrecoverable(format!(
                    "the Replication WAL is purged through entry {}, and the Replica holds no \
                     Shard",
                    p.index
                )));
            }
            return Ok((None, StoredMembership::default()));
        };
        let unreplicated = || io::Error::other("the Shard was opened without a Replication group");
        let reopened = shard.reopened().ok_or_else(unreplicated)?;
        // Purged past the cut, the Replication WAL may lack an entry the reopen needs, and the
        // Membership changes after it: refused at the cut too (spec/recovery, `walLo <= c`). A
        // Replica brought up from a Shard snapshot has its Replication WAL purged through the
        // cut, the snapshot's (RS6).
        if let Some(p) = purged.filter(|p| reopened.cut.is_none_or(|c| p.index > c.index)) {
            return Err(unrecoverable(format!(
                "the Replication WAL is purged through entry {}, past the Replication \
                 checkpoint's entry {:?} the Shard reopened from",
                p.index, reopened.cut
            )));
        }
        if !reopened.membership_known {
            let (change, batches) = self.changes_since_cut(reopened).await?;
            shard.recovered(change, &batches);
        }
        let checkpoint = (shard.replication_checkpoint()).ok_or_else(unreplicated)?;
        let applied = checkpoint.entry.map(log_id);
        *self.order() = Order {
            entry: applied,
            seq: checkpoint.seq,
        };
        let membership = match checkpoint.membership {
            None => StoredMembership::default(),
            Some(m) => {
                let membership = decode_membership(&m.encoded)?;
                StoredMembership::new(Some(log_id(m.entry)), membership)
            }
        };
        Ok((applied, membership))
    }

    /// Settles the Shard incarnation Replica `id` runs under, before its Raft starts, and starts
    /// its group anew there if this Replica is to (INVARIANTS.md RS12): `named`, its Node's
    /// Catalog's, `start` saying how it opens there if it holds a lower one; or the one it holds,
    /// if higher ([`held_incarnation`]), as after a restart on a Catalog of before the change.
    ///
    /// openraft has no call that changes a Membership without a Primary Replica, so a group that
    /// starts anew is written as a Primary Replica of it would leave it, through the log store's
    /// own calls: this Replica's committed vote for itself at the Shard incarnation's first term,
    /// then, after the last entry it holds, a Membership entry of itself alone. openraft then
    /// starts as after any restart of a Primary Replica: it elects itself at the next term, alone
    /// a majority of its last Membership, and its first entry commits every one before it, those
    /// never committed among them.
    ///
    /// A cut before the vote leaves the Replica as it was, and one after the entry a group that
    /// started. A cut between leaves a committed vote for itself and no entry of that Shard
    /// incarnation, which nothing else does, as a Primary Replica is elected only holding one:
    /// the next open writes the entry, whatever its Catalog says by then, so the Replica never
    /// leads alone under the Shard incarnation of before.
    async fn enter_incarnation(&mut self, id: NodeId, named: u64, start: Start) -> io::Result<u64> {
        // RS4's checks, before anything is written; its Membership is known from here.
        let (applied, _) = self.applied_state().await?;
        let logged = self.wal.get_log_state().await?.last_log_id;
        let vote = self.wal.read_vote().await?;
        let last = logged.max(applied);
        let held = held_incarnation(&mut self.wal, self.shard.get().as_deref()).await?;
        self.shard_incarnation = named.max(held);
        // The term of the Membership entry still to write.
        let first = match (named > held, start, last) {
            (false, ..) => {
                let entered = last.map_or(0, |l| incarnation_of(l.leader_id.term));
                let own = vote.filter(|v| v.is_committed() && v.leader_id.voted_for == id);
                let term = own.map(|v| v.leader_id.term);
                term.filter(|t| entered < incarnation_of(*t))
            }
            (true, Start::Member, None) => None,
            (true, Start::Member, Some(last)) => {
                return Err(crate::lost(format!(
                    "its state, through entry {last}, is of Shard incarnation {held}, and its \
                     group started anew under {named}"
                )))
            }
            (true, Start::Survivor, None) => {
                return Err(crate::lost(format!(
                    "its group starts anew under Shard incarnation {named} from the state it \
                     holds, and it holds no entry"
                )))
            }
            (true, Start::Empty, Some(last)) => {
                return Err(io::Error::other(format!(
                    "its group starts anew under Shard incarnation {named} from nothing, and it \
                     holds entries through {last}"
                )))
            }
            (true, Start::Survivor, Some(_)) | (true, Start::Empty, None) => {
                let term = named << INCARNATION_SHIFT;
                let vote = VoteOf::<Types>::new_committed(term, id);
                self.wal.save_vote(&vote).await?;
                self.crash_point("anew.voted")?;
                Some(term)
            }
        };
        if let Some(term) = first {
            // After an install cut before its purge, the Applied position is past the Replication
            // WAL's last entry: purged through first, as openraft does as it starts.
            if let Some(applied) = applied.filter(|a| logged < Some(*a)) {
                self.wal.purge(applied).await?;
            }
            let at = LogId::new_term_index(term, last.map_or(0, |l| l.index + 1));
            let alone = BTreeSet::from([id]);
            let alone = MembershipOf::<Types>::new(vec![alone.clone()], alone);
            let entry = EntryOf::<Types>::new_membership(at, alone.map_err(io::Error::other)?);
            let appended = self.wal.blocking_append([entry]).await;
            appended.map_err(io::Error::other)?;
            self.crash_point("anew.appended")?;
            tracing::warn!(
                shard_incarnation = self.shard_incarnation,
                ?last,
                "Replication group: started anew from this Replica alone"
            );
        }
        if let Some(shard) = self.shard.get() {
            shard.set_shard_incarnation(self.shard_incarnation);
        }
        Ok(self.shard_incarnation)
    }

    fn crash_point(&self, name: &str) -> io::Result<()> {
        let passed = self.target.placement.fs.crash_point(name);
        passed.map_err(io::Error::other)
    }
}

impl RaftStateMachine<Types> for StateMachine {
    type SnapshotData = ShardSnapshot;
    type SnapshotBuilder = Checkpointer;

    /// [`StateMachine::reopened_state`]; one that finds its state lost is recorded, for its open
    /// to tell ([`Replica::open`]).
    async fn applied_state(&mut self) -> io::Result<(Option<LogId>, StoredMembershipOf<Types>)> {
        let applied = self.reopened_state().await;
        if let Err(e) = &applied {
            if crate::state_lost(e) {
                let _ = self.applying.lost.set(e.to_string());
            }
        }
        applied
    }

    /// Hands each committed entry that carries a Batch to the Engine in order, each once this
    /// Replica's Replication WAL holds it durably, as many at a time as the [`Budget`] allows,
    /// and answers each in order as soon as the Engine has. An entry that fails to apply is the
    /// error: no later entry is handed to the Engine, those handed before it are answered, and
    /// openraft stops the group on this Replica (RS2).
    ///
    /// Returns only once the Engine has answered every entry handed over, each after publishing
    /// its PK and document state (`Shard::apply_committed`): openraft counts the range applied
    /// only then, and a get's wait for its Read barrier ([`Replica::get`], RS3) ends no sooner.
    ///
    /// A panic while it applies halts this Replica as a refusal does ([`Applying::panicked`]).
    async fn apply<S>(&mut self, mut entries: S) -> io::Result<()>
    where
        S: Stream<Item = io::Result<EntryResponder<Types>>> + Unpin + OptionalSend,
    {
        // Unwind safe as nothing of this state machine is used past a panic: openraft stops the
        // group on the error and drops it; the entries handed over and their counts go with the
        // `Flight` unwound.
        let applied = match self.blocking {
            // This task blocks its thread and never yields, so it never takes tokio's
            // cooperative budget, which only a yield refills: a poll past it would wait for
            // that yield, for ever.
            true => {
                let all = tokio::task::coop::unconstrained(self.apply_all(&mut entries));
                AssertUnwindSafe(all).catch_unwind().await
            }
            false => {
                AssertUnwindSafe(self.apply_all(&mut entries))
                    .catch_unwind()
                    .await
            }
        };
        applied.unwrap_or_else(|panic| Err(self.applying.panicked(panic)))?;
        // A purge held back for the durable Replication checkpoint, if one now covers more.
        self.wal.purge_deferred().await?;
        self.index_log();
        Ok(())
    }

    /// At the live Replication checkpoint, between two applies.
    async fn get_snapshot_builder(&mut self) -> Checkpointer {
        Checkpointer {
            at: self.meta().ok().flatten(),
            blocking: self.blocking,
            applying: Arc::clone(&self.applying),
        }
    }

    /// [`Self::get_snapshot_builder`], unless openraft would then purge past a Shard snapshot
    /// in transfer, through `keep` entries before the build's: the Replica installing it would
    /// be behind the purge again (RS5). The build waits for openraft's next try, as many entries
    /// later as its policy says. The Replication WAL grows meanwhile, to its share of its Node's
    /// budgets: the transfer is given up then ([`Replica::give_up_transfers`]).
    async fn try_create_snapshot_builder(&mut self, _force: bool) -> Option<Checkpointer> {
        let builder = self.get_snapshot_builder().await;
        let at = builder.at.as_ref().and_then(|(_, m)| m.last_log_id);
        let purge = at.map_or(0, |l| l.index).saturating_sub(self.keep);
        self.transfers.allow(purge).then_some(builder)
    }

    /// Installs a Shard snapshot received, which the receiving end imported into a new Replica
    /// generation and opened at the snapshot's Replication checkpoint, its Node's handles over
    /// it made ([`crate::snapshot::Receiver::finish`]), in place of the generation the Replica
    /// serves (RS7): its durable selection record names the new generation, the Replica then
    /// serves from it, and its Node's handles over it are put in place ([`Publish`]), which
    /// cannot fail; the generation switched from is removed once its last handle goes. The
    /// Replication WAL is then purged through the snapshot's entry, the Shard's durable
    /// Replication checkpoint (RS6). Returns only with the Shard served at the snapshot's entry
    /// and Membership, which openraft then takes as applied. A record that does not write fails
    /// on a disk, which stops the Node: it reopens on the generation its record names.
    async fn install_snapshot(
        &mut self,
        meta: &SnapshotMetaOf<Types>,
        mut snapshot: ShardSnapshot,
    ) -> io::Result<()> {
        let failed = |e| self.snapshot_failed("installing a Shard snapshot", e);
        let shard = Arc::clone(snapshot.imported().map_err(failed)?);
        let checkpoint = (shard.replication_checkpoint())
            .ok_or_else(|| failed(io::Error::other("an import opened without a group")))?;
        if meta_of(&checkpoint).map_err(failed)?.as_ref() != Some(meta) {
            return Err(failed(io::Error::other(format!(
                "a Shard snapshot at {meta:?}, whose import opened at {checkpoint:?}"
            ))));
        }
        let (generations, generation) = (&self.target.generations, shard.generation());
        let (g, placement) = (Arc::clone(generations), Arc::clone(&self.target.placement));
        let selected = on_disk(self.blocking, move || g.select(&placement, generation)).await;
        selected.map_err(failed)?;
        generations.selected.store(generation, Ordering::SeqCst);
        *self.order() = Order {
            entry: checkpoint.entry.map(log_id),
            seq: checkpoint.seq,
        };
        let switched = self.shard.set(Arc::clone(&shard));
        if let Some(publish) = snapshot.publish() {
            on_disk(self.blocking, publish).await;
        }
        let published = self.target.placement.fs.crash_point("install.published");
        published.map_err(|e| failed(io::Error::other(e)))?;
        let from = switched.map(|s| s.generation());
        tracing::info!(generation, ?from, entry = ?meta.last_log_id, "Shard snapshot installed: the Replica serves a new Replica generation");
        // openraft asked for the purge through the snapshot first: held until now.
        self.wal.purge_deferred().await
    }

    /// A Shard snapshot of this Replica at its live Replication checkpoint, captured between two
    /// applies, so its Shard's export is at that checkpoint ([`ShardSnapshot::capture`]); `None`
    /// as openraft starts, or without a Shard or a Membership. Its retention pin keeps the files
    /// it names until it is dropped.
    async fn get_current_snapshot(
        &mut self,
    ) -> io::Result<Option<SnapshotOf<Types, ShardSnapshot>>> {
        if !self.serving.load(Ordering::Acquire) {
            return Ok(None);
        }
        let Some((shard, meta)) = self.meta()? else {
            return Ok(None);
        };
        let (placement, at) = (Arc::clone(&self.target.placement), meta.clone());
        let (transfers, blocking) = (Arc::clone(&self.transfers), self.blocking);
        // An export copies the manifest committed before the one that pins it (`Shard::export`):
        // the entries applied since the last, a Membership change among them, are published
        // first, so it is at `meta`, no apply being in flight.
        let capture = move || {
            let durable = shard.durable_checkpoint().and_then(|c| c.entry);
            if durable.map(log_id) != at.last_log_id {
                (shard.publish(Default::default())).map_err(io::Error::other)?;
            }
            ShardSnapshot::capture(shard, &placement, at, &transfers, blocking)
        };
        let captured = on_disk(self.blocking, capture).await;
        let snapshot =
            captured.map_err(|e| self.snapshot_failed("capturing a Shard snapshot", e))?;
        Ok(Some(SnapshotOf::<Types, ShardSnapshot> { meta, snapshot }))
    }
}

#[cfg(test)]
mod tests {
    use super::elsewhere;

    /// thoth-ng-5eyq.26.19: an entry its Engine's writer panicked on halts the Replica, as one
    /// its Engine refuses does, where one its writer stopped on, as on a disk, does not; and a
    /// panic raised applying halts it too. Fails without `WriterPanicked` among the halts.
    #[test]
    fn a_writer_panicking_on_an_entry_halts_the_replica_and_a_writer_stopped_does_not() {
        use super::{AppendError, Applying, LogError, LogId};
        use std::sync::Arc;
        let entry = LogId::new_term_index(1, 3);
        let stopped = AppendError::Failed(Arc::new(LogError::WriterStopped("its sync".into())));
        let applying = Applying::default();
        applying.failed(&entry, &stopped);
        assert_eq!(applying.halted.get(), None, "its disk");
        let panicked = AppendError::Failed(Arc::new(LogError::WriterPanicked));
        applying.failed(&entry, &panicked);
        let halted = applying.halted.get().expect("halted");
        assert!(halted.contains("entry 1.3"), "{halted}");
        let applying = Applying::default();
        applying.panicked(Box::new("an Engine bug"));
        let halted = applying.halted.get().expect("halted");
        assert!(halted.contains("an Engine bug"), "{halted}");
    }

    /// An entry is refused, whatever the build, unless it is the one after the last handed over:
    /// openraft counts those skipped applied (thoth-ng-5eyq.26.4).
    #[test]
    fn an_entry_that_is_not_the_one_after_the_last_is_refused() {
        use super::{LogId, Order};
        let mut order = Order::default();
        for (term, index, taken) in [
            (1, 5, true),
            (1, 7, false),
            (1, 5, false),
            (0, 6, false),
            (2, 6, true),
            (2, 7, true),
        ] {
            let handed = order.hand(&LogId::new_term_index(term, index));
            assert_eq!(handed.is_ok(), taken, "{term}.{index}: {handed:?}");
        }
    }

    /// A Shard snapshot's capture, build or install that fails on a disk stops its Replica's
    /// Node, so whether it did is read down the error's causes; one a check refused halts the
    /// Replica alone (`Replica::halted`).
    #[test]
    fn a_snapshot_failure_counts_as_a_storage_failure_only_from_a_disk() {
        use super::{storage_failed, LogError};
        use std::io;
        use thoth_engine::fs::{FsError, OpKind};
        use thoth_engine::manifest::ManifestError;
        let injected = || FsError::Injected {
            op: OpKind::SyncData,
            nth: 1,
        };
        let from_disk = [
            io::Error::from_raw_os_error(5),
            io::Error::other(injected()),
            io::Error::other(LogError::Fs(injected())),
            io::Error::other(LogError::Fs(FsError::Io(io::Error::from_raw_os_error(28)))),
            io::Error::other(LogError::WriterStopped("its sync failed".into())),
            io::Error::other(LogError::Manifest(ManifestError::Fs(injected()))),
        ];
        for e in &from_disk {
            assert!(storage_failed(e), "{e}");
        }
        let shard = thoth_engine::log::ShardIdentity {
            tenant_id: 1,
            collection_id: 2,
            shard_id: 1,
        };
        let refused = [
            io::Error::other(LogError::Dropped(shard)),
            io::Error::new(io::ErrorKind::InvalidData, "a frame does not decode"),
            io::Error::other("a Shard snapshot at entry 7 whose Manifest holds another"),
            io::Error::other("no Shard, or no Membership applied yet: no snapshot to build"),
        ];
        for e in &refused {
            assert!(!storage_failed(e), "{e}");
        }
    }

    /// A refusal sends the client to the Primary Replica it names, so it never names the Replica
    /// refusing (RS3).
    #[test]
    fn a_refusal_never_sends_a_client_back_to_the_replica_that_refused() {
        assert_eq!(elsewhere(2, Some(2)), None);
        assert_eq!(elsewhere(2, Some(3)), Some(3));
        assert_eq!(elsewhere(2, None), None);
    }

    /// A wait on a disk that its runtime, shutting down, cancels goes with the runtime's other
    /// tasks: it never panics, as it did as a Node stopped while a Replica waited on a disk.
    #[test]
    fn a_wait_on_a_disk_cancelled_as_its_runtime_shuts_down_does_not_panic() {
        use std::future::Future;
        let runtime = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(1)
            .build()
            .expect("a runtime");
        let handle = runtime.handle().clone();
        runtime.shutdown_background();
        let _entered = handle.enter();
        let mut waiting = std::pin::pin!(super::on_disk(false, || ()));
        let mut cx = std::task::Context::from_waker(std::task::Waker::noop());
        assert!(waiting.as_mut().poll(&mut cx).is_pending());
    }
}

//! The Replication groups of the replicated Shards a Node holds (replication design sections 2,
//! 9 and 11; thoth-ng-5eyq.6): each Shard placed here as a Data Replica runs its Replica, its
//! Replication WAL in the Shard's directory (`wal`), on a runtime of this Node's groups, apart
//! from the reconcile and every Catalog change, which never wait on a group's quorum or disk.
//! The Catalog asks for the group's Data Replicas; the group alone elects its Primary Replica.
//!
//! The Node transport carries each group's Raft messages to the Replica they are for, by Shard
//! and Node id: `append_entries`, `vote`, `pre_vote` (a Data Replica cut off past its election
//! timeout asks first, so healed it rejoins without deposing the Primary Replica),
//! `transfer_leader` (a planned hand-over, and a step-down, cost no election timeout), and a
//! Shard snapshot, in chunks, to a Replica behind the retained Replication WAL, which installs
//! it over its state as a new Replica generation (INVARIANTS.md RS7). A Search-only Replica
//! runs here too, under its Replica incarnation, which the Primary Replica adds to its group
//! and takes out as the Catalog asks (INVARIANTS.md RS8).
//!
//! Each Replica asks its Primary Replica for a Confirmation at an interval, a probe of its own
//! over the same transport ([`probe`]), and answers an unflagged search only under one recent
//! enough that its view covers ([`Groups::fresh`]; design section 6, INVARIANTS.md RS9). A search
//! of a replicated Shard goes to any of its Replicas ([`Groups::search_copy`]).
use crate::catalog::{
    Catalog, CatalogError, CatalogStore, Change, Collection, Level, MoveStep, NodeState,
    ShardRange, Timing, REPLICATED,
};
use crate::config::ServerConfig;
use crate::coordinator::{ApiError, NotOpen};
use crate::host::ShardHost;
use crate::log_budget::{self, LogBudget, SNAPSHOTS_GIVEN_UP};
use crate::shard_ops::Clauses;
use crate::transport::{call_paced, deadline, Handler, Transport};
use openraft::async_runtime::WatchReceiver;
use openraft::errors::{
    LinearizableReadError, RPCError, RaftError, ReplicationClosed, StreamingError, Unreachable,
};
use openraft::network::RPCOption;
use openraft::raft::{
    AppendEntriesRequest, AppendResult, SnapshotResponse, StreamAppendResult,
    TransferLeaderRequest, TransferLeaderResponse, VoteRequest, VoteResponse,
};
use openraft::type_config::alias::{SnapshotOf, VoteOf};
use openraft::ReadPolicy;
use openraft::{
    EmptyNode, EntryPayload, LinearizerOption, OptionalSend, RaftNetworkFactory, RaftNetworkV2,
};
use serde::de::DeserializeOwned;
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::fmt::Display;
use std::future::Future;
use std::hash::BuildHasher;
use std::path::{Path, PathBuf};
use std::pin::pin;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, OnceLock, Weak};
use std::time::{Duration, Instant};
use thoth_engine::clock::{Clock, SystemClock};
use thoth_engine::config::EngineConfig;
use thoth_engine::fs::Fs;
use thoth_engine::log::{AppendError, Shard, ShardIdentity};
use thoth_engine::search::{IndexDefinition, IndexKind};
use thoth_format::EntryId;
use thoth_replication::freshness::{BootClock, ProbeId, Stale};
use thoth_replication::group::{
    self, Budget, GetError, HandOverError, HeldState, MembershipError, NodeId, Options, Published,
    Replica, Start, Types, WriteError, Written,
};
use thoth_replication::snapshot::{self, Placement, ShardSnapshot};
use thoth_replication::{LogStore, Syncer, SEGMENT_BYTES};
use uuid::Uuid;

/// A Raft message of a Shard's Replication group, as the network between Nodes carries it: a
/// variant of its own, so that no other message a Node serves (a shard op, the Catalog's Raft,
/// a join, a file read) decodes as one. A Node of an earlier release would answer it as a
/// message it does not know, so none is sent below [`Level::REPLICATION`] ([`address_of`]).
#[derive(Serialize, Deserialize)]
pub(crate) enum GroupCall {
    /// For the Replica on Node `to` of Shard `shard`'s group.
    ShardGroup {
        shard: ShardIdentity,
        to: NodeId,
        message: GroupMessage,
        /// The Shard incarnation it is sent under: answered only by a Replica that runs under it
        /// ([`Groups::running_replica`], INVARIANTS.md RS12). 0, and not written, before the
        /// Shard's group first starts anew.
        #[serde(default, skip_serializing_if = "is_zero")]
        shard_incarnation: u64,
    },
}

fn is_zero(n: &u64) -> bool {
    *n == 0
}

#[derive(Serialize, Deserialize)]
pub(crate) enum GroupMessage {
    Append(AppendEntriesRequest<Types>),
    Vote(VoteRequest<Types>),
    PreVote(VoteRequest<Types>),
    TransferLeader(TransferLeaderRequest<Types>),
    /// Asks a Replica's Node whether it takes Shard snapshot transfer `transfer` now, under the
    /// sender's vote: it takes a few at a time ([`Groups::takes_snapshot`]). Answered with a
    /// [`Turn`]; no chunk is taken before.
    TakesSnapshot {
        transfer: u64,
        vote: VoteOf<Types>,
    },
    /// The `n`th chunk of Shard snapshot transfer `transfer`: whole records, one after another, as
    /// a CBOR byte string; sent under the sender's vote, and again while it is not answered.
    /// Answered with an [`Imported`], once the receiver wrote it.
    SnapshotChunk {
        transfer: u64,
        n: u64,
        records: ciborium::Value,
        vote: VoteOf<Types>,
    },
    /// The end of transfer `transfer`, every chunk sent: the receiving Replica opens what it
    /// imported and its Raft installs it, under the sender's vote. Sent again while it is not
    /// answered. Answered with an [`Imported`] of its Raft's answer.
    SnapshotEnd {
        transfer: u64,
        vote: VoteOf<Types>,
    },
    /// Asks a Data Replica for the ids of every Replica its group's committed or effective
    /// Membership holds, answered only past a Read barrier of its own, as a get's
    /// (INVARIANTS.md RS3): it confirmed it is the Primary Replica with a majority in a round
    /// started after the ask, and applied through every entry committed then, so a Replica its
    /// group added back since is listed. For a Node whose Replica the Catalog no longer places,
    /// before it reclaims its state ([`Groups::out_of_membership`]).
    Membership,
    /// A Replica's probe `id` for a Confirmation, answered by the Primary Replica it is sent to
    /// with a [`ProbeAnswer`] (design section 6), with its Node and its readiness then, which
    /// the Primary Replica's Node keeps as a hint ([`Hints`]; thoth-ng-5eyq.26.3).
    Probe {
        id: ProbeId,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        ready: Option<(Uuid, Ready)>,
    },
    /// Asks a Data Replica, before its Primary Replica hands it the role as its Node stops
    /// ([`leave`]), whether it takes it: refused once its own Node began its planned stop
    /// ([`Groups::refuses_hand_over`]), and where it does not run (thoth-ng-5eyq.26.14).
    TakesRole,
}

impl GroupMessage {
    /// The Data Replica, by its Node's id, under whose vote a message that may move the Raft it
    /// reaches is sent; none for one that only asks.
    fn sender(&self) -> Option<NodeId> {
        let vote = match self {
            GroupMessage::Append(rpc) => &rpc.vote,
            GroupMessage::Vote(rpc) | GroupMessage::PreVote(rpc) => &rpc.vote,
            GroupMessage::TransferLeader(rpc) => rpc.from_leader(),
            GroupMessage::TakesSnapshot { vote, .. }
            | GroupMessage::SnapshotChunk { vote, .. }
            | GroupMessage::SnapshotEnd { vote, .. } => vote,
            GroupMessage::Membership | GroupMessage::Probe { .. } | GroupMessage::TakesRole => {
                return None
            }
        };
        Some(vote.leader_id.voted_for)
    }
}

/// The answer to a chunk or the end of a Shard snapshot, inside the `Result<_, String>` every
/// group message is answered with. The two layers say different things:
///
/// - outside, `Err`: not taken here, as no such Replica runs on the Node, it stops, or its transfer
///   is another; nothing says that the next transfer fares so;
/// - inside, `Err`: the receiving Replica's import refused it, short of room or failing a check:
///   the transfer is over, and the next is likely to be refused alike, so it waits longer each time
///   ([`ToReplica::failed`]); `Ok`: imported, or installed.
pub(crate) type Imported<T> = Result<T, String>;

/// The answer to a [`GroupMessage::TakesSnapshot`].
#[derive(Debug, PartialEq, Serialize, Deserialize)]
pub(crate) enum Turn {
    /// The transfer is begun, its first chunk waited for up to [`SNAPSHOT_IDLE`].
    Yours,
    /// Not yet, `ahead` others going first: to be asked again after `again_ms`.
    Wait { ahead: u64, again_ms: u64 },
}

/// The answer to a [`GroupMessage::Probe`].
#[derive(Serialize, Deserialize)]
pub(crate) enum ProbeAnswer {
    /// The probe's id, echoed, and the read position: an entry's Primary term and index; with
    /// the hints the Primary Replica's Node holds of the Shard's Replicas ([`Hints::of`]).
    Confirmed {
        id: ProbeId,
        term: u64,
        index: u64,
        #[serde(default, skip_serializing_if = "Vec::is_empty")]
        hints: Vec<Hint>,
    },
    /// Not the Primary Replica, naming the one it knows, if any; or no Read barrier in time; or
    /// a probe of the same Replica still in flight here. With the hints its Node holds once it
    /// tried, so a Replica still reached, a Primary Replica that lost its majority among them,
    /// keeps its hint recent while no probe is confirmed ([`Groups::most_covering`]).
    Refused {
        primary: Option<NodeId>,
        #[serde(default, skip_serializing_if = "Vec::is_empty")]
        hints: Vec<Hint>,
    },
}

/// `replica`'s answer to probe `id` (`Replica::confirm`).
async fn confirmed(replica: &Replica, id: ProbeId) -> ProbeAnswer {
    match replica.confirm(probe_within(replica)).await {
        Ok(at) => ProbeAnswer::Confirmed {
            id,
            term: at.primary_term,
            index: at.index,
            hints: Vec::new(),
        },
        Err(GetError::NotPrimaryReplica { leader }) => ProbeAnswer::refused(leader),
        Err(_) => ProbeAnswer::refused(None),
    }
}

impl ProbeAnswer {
    /// Refused, naming `primary` if any, no hints set yet.
    fn refused(primary: Option<NodeId>) -> Self {
        let hints = Vec::new();
        Self::Refused { primary, hints }
    }
}

/// A Replica's readiness for searches as its Node saw it at a probe tick, a hint to the Nodes
/// that route to it (thoth-ng-5eyq.26.3): the Replica still checks each search itself
/// ([`Groups::fresh`], [`eligible`]).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Ready {
    /// Its Replica generation (INVARIANTS.md RS7).
    pub generation: u64,
    /// The Seq it applied.
    pub applied: u64,
    /// The Seq its published view covers: the lower of its Segments' and its Visibility's.
    pub covered: u64,
    /// The age, in milliseconds, of the youngest Confirmation of its generation that view covers,
    /// however old; none since its start.
    pub confirmed: Option<u64>,
    /// The text and filter definitions it holds and has not built yet.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub building: Vec<u64>,
    /// The Codebook version it holds of each vector definition that has one.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub codebooks: Vec<(u64, u64)>,
}

impl Ready {
    /// `replica`'s, over `shard`.
    fn of(replica: &Replica, shard: &Shard) -> Self {
        let (applied, generation) = (shard.applied(), shard.generation());
        let pin = shard.pin();
        let m = pin.manifest();
        let covered = m
            .segment_coverage()
            .min(m.derived_checkpoints.visibility_seq);
        let confirmed = (replica.freshness()).covered_age(applied, generation, covered);
        let text = |i: &&thoth_engine::schema::SchemaIndex| {
            matches!(i.definition.kind, IndexKind::Text(_) | IndexKind::Filter)
        };
        Self {
            generation,
            applied: applied.map_or(0, |a| a.seq),
            covered,
            confirmed: confirmed.map(|a| a.as_millis() as u64),
            building: (m.schema.live().filter(text))
                .filter(|i| !m.covers(i.definition_id))
                .map(|i| i.definition_id)
                .collect(),
            codebooks: (m.schema.live())
                .filter_map(|i| Some((i.definition_id, m.codebook(i.definition_id)?.version)))
                .collect(),
        }
    }

    /// Whether this Replica likely answers a search of `c` that reads `(vector, reads)`: under a
    /// Confirmation younger than `within` when hinted, unless the search may be answered stale
    /// (`within` `None`), every text and filter definition the search reads built, and the
    /// Codebook version `c` names for the vector definition held, or the one before it, as
    /// [`eligible`] has it. The Confirmation's age is not run on by the hint's: the Replica keeps
    /// probing, so one near the bound when hinted is likely replaced since, and one that is not
    /// is refused and passed over as before.
    fn serves(&self, within: Option<Duration>, c: &Collection, (vector, reads): Read<'_>) -> bool {
        let fresh = within.is_none_or(|within| {
            (self.confirmed).is_some_and(|ms| Duration::from_millis(ms) < within)
        });
        let built = reads.iter().all(|d| !self.building.contains(d));
        let vectors = |d: &&IndexDefinition| {
            Some(d.field_id) == vector
                && matches!(
                    d.kind,
                    IndexKind::Vector { .. } | IndexKind::MultiVector { .. }
                )
        };
        let codebook = (c.active.iter().filter(vectors)).all(|d| {
            let definition = d.definition_id();
            let Some(named) = c.codebooks.get(&definition).map(|n| n.version) else {
                return true;
            };
            let held = self.codebooks.iter().find(|(d, _)| *d == definition);
            held.is_some_and(|(_, v)| v + 1 >= named)
        });
        fresh && built && codebook
    }
}

/// What a search reads, as a route judges a readiness hint for it ([`Ready::serves`]): its
/// vector field, if any, and the text and filter definitions of its Collection its clauses read.
pub(crate) type Read<'a> = (Option<u16>, &'a [u64]);

/// A hint of a Replica's readiness as one Node passes it to another: the Replica's Node, the
/// hint's age in milliseconds as it is sent, and what it says.
pub type Hint = (Uuid, u64, Ready);

/// The readiness hints a Node holds of each Replica of the replicated Shards it hears of, by
/// Shard and Replica's Node (thoth-ng-5eyq.26.3): its own Replica's, set at each probe tick; on a
/// Primary Replica's Node, each Replica's that probes it; and those a probe's answer, or a
/// search's (to a Node holding no Replica of the Shard), carries. Each with when it was taken,
/// on this Node's clock: one a probe carried, when it came, so younger than it is by that
/// probe's one-way latency; one passed on, aged from when it was asked for, not from when it
/// came. A newer hint replaces an older; [`Groups::prune`] forgets a Shard the Catalog no longer
/// holds.
#[derive(Default)]
pub(crate) struct Hints(Mutex<HashMap<ShardIdentity, ShardHints>>);

/// A Shard's readiness hints, by Replica's Node: each with when it was taken.
type ShardHints = BTreeMap<Uuid, (Instant, Ready)>;

impl Hints {
    /// Node `node`'s Replica of `identity` was `ready` at `taken`.
    pub(crate) fn heard(&self, identity: ShardIdentity, node: Uuid, taken: Instant, ready: Ready) {
        let mut hints = lock(&self.0);
        let of = hints.entry(identity).or_default();
        if of.get(&node).is_none_or(|(at, _)| *at < taken) {
            of.insert(node, (taken, ready));
        }
    }

    /// Each of `hints`, as another Node sent them, asked for at `asked`.
    pub(crate) fn heard_all(&self, identity: ShardIdentity, asked: Instant, hints: Vec<Hint>) {
        for (node, age, ready) in hints {
            if let Some(taken) = asked.checked_sub(Duration::from_millis(age)) {
                self.heard(identity, node, taken, ready);
            }
        }
    }

    /// The hints held of `identity`'s Replicas, aged now.
    pub(crate) fn of(&self, identity: ShardIdentity) -> Vec<Hint> {
        let hints = lock(&self.0);
        let of = hints.get(&identity).into_iter().flatten();
        let aged = |(node, (taken, ready)): (&Uuid, &(Instant, Ready))| {
            (*node, taken.elapsed().as_millis() as u64, ready.clone())
        };
        of.map(aged).collect()
    }

    /// `f` of the hints held of `identity`'s Replicas, under one lock and copying none: a route
    /// reads them for every search.
    fn read<T>(&self, identity: ShardIdentity, f: impl FnOnce(&ShardHints) -> T) -> T {
        let hints = lock(&self.0);
        match hints.get(&identity) {
            Some(of) => f(of),
            None => f(&ShardHints::new()),
        }
    }
}

/// The records a chunk of a Shard snapshot transfer carries, at least: about a chunk of the
/// snapshot's own files, so one chunk in memory on each side at a time.
const SNAPSHOT_CHUNK_BYTES: usize = 1 << 20;

/// How long a chunk of a Shard snapshot, or its end, waits for its answer before it is sent
/// again ([`ToReplica::send`]).
const SNAPSHOT_ANSWER_WITHIN: Duration = Duration::from_secs(10);

/// How long after a chunk or an end that was not answered it is sent again, and an unreachable
/// Replica the Shard snapshot: openraft's own backoff.
const SNAPSHOT_AGAIN_AFTER: Duration = Duration::from_millis(200);

/// How long a Shard snapshot refused waits at most before it is sent again, however long it took
/// ([`ToReplica::failed`]): its group is one Replica short meanwhile, and what refused it, a disk
/// short of room above all, may be put right minutes later.
const SNAPSHOT_REFUSED_AT_MOST: Duration = Duration::from_secs(600);

/// How many Shard snapshots a Node takes at once ([`Groups::takes_snapshot`]), whichever Nodes
/// send them: a Node back with many Shards behind the retained Replication WAL would else be sent
/// one for each at once, every sender holding its purge until the last ends (RS5). On plexsrv, a
/// Node back with 40 Shards of 80 MB had the last whole after 87 s with 8, 115 s with 4, and 92 s
/// with no limit, the others writing least meanwhile.
///
/// Those that come slowly ([`Incoming::slow`]) count for none, up to twice as many in all: they
/// leave its disk and its network idle, and a large Shard over a slow link would keep the others
/// waiting for days.
const TAKEN_AT_ONCE: usize = 8;

/// How long after an ask for a turn a Shard waiting for one asks again, one more in
/// [`TURN_EACH`] later for each Shard going first and [`TURN_AT_MOST`] at most: about when its turn
/// comes where each transfer is short, so 1,000 Shards ask fewer than 120 times a second in all.
fn turn_again(ahead: usize) -> Duration {
    (SNAPSHOT_AGAIN_AFTER + TURN_EACH * u32::try_from(ahead).unwrap_or(u32::MAX)).min(TURN_AT_MOST)
}
const TURN_EACH: Duration = Duration::from_millis(50);
const TURN_AT_MOST: Duration = Duration::from_secs(30);

/// How long after a Shard waiting for its turn was to ask again it keeps its place: past an ask
/// not answered within [`SNAPSHOT_ANSWER_WITHIN`]. Its sender stopped or cut off, it holds back no
/// other for longer.
const TURN_ASKED_WITHIN: Duration = Duration::from_secs(15);

/// How long the sender of a Shard snapshot waits at most before it asks again a Node that does not
/// answer, as one gone, or that refuses: twice as long each time from [`SNAPSHOT_AGAIN_AFTER`].
const TURN_UNANSWERED_AT_MOST: Duration = Duration::from_secs(5);

/// How long a chunk of a Shard snapshot is sent for, again while it is not answered, before its
/// sender gives the transfer up; and how long a transfer to a Replica here waits to hear of its
/// sender, for its first chunk too, before it gives back its turn and what it imported is dropped
/// ([`Groups::prune`]). A receiver cut off, or whose disk holds a write, for less costs the
/// transfer nothing it sent.
///
/// shortcut: past it, or once the receiving Replica starts again, the group's Primary Replica
/// changes or openraft pauses a transfer whose Primary Replica lost its quorum, the next transfer
/// starts over from its first chunk; take again the files the receiver holds, by their length and
/// CRC32C. And a capture that takes longer, its turn come, loses the turn, and its Shard goes behind
/// those that wait, each time: keep the turn of a sender that says it captures
/// (thoth-ng-5eyq.26.24).
const SNAPSHOT_IDLE: Duration = Duration::from_secs(60);

/// How long a Shard snapshot's end is sent for, again while it is not answered: what its import
/// has left, the active log's sync, its files' again, the open of what it imported, its Node's
/// host over it, and its install. None of it grows with the Shard's bytes, each file imported and
/// synced as it came (`thoth_replication::snapshot`), only with how many files hold them: 20 KB
/// written and read there for a Shard of 4 MB in 91 files, 33 KB for one of 21 MB in 151. openraft
/// cancels it sooner if the transfer is no longer wanted.
const SNAPSHOT_END_WITHIN: Duration = Duration::from_secs(600);

fn cbor(message: &impl Serialize) -> Vec<u8> {
    let mut out = Vec::new();
    ciborium::into_writer(message, &mut out).expect("a message encodes");
    out
}

/// What a Node serves: each group's Raft messages, answered by the Replica of the Shard and
/// Node they name among the groups `find` gives (an error once it holds none, or under another
/// Shard incarnation: the caller takes the Replica to be unreachable), and every other request
/// through `rest`.
pub(crate) fn handler<F>(find: F, rest: Handler) -> Handler
where
    F: Fn() -> Result<Arc<Groups>, String> + Send + Sync + 'static,
{
    let find = Arc::new(find);
    Arc::new(move |request: Vec<u8>| {
        let Ok(GroupCall::ShardGroup {
            shard,
            to,
            message,
            shard_incarnation: under,
        }) = ciborium::from_reader::<GroupCall, _>(&request[..])
        else {
            return rest(request);
        };
        let groups = find();
        Box::pin(async move {
            fn answer<T: Serialize>(answer: Result<T, impl Display>) -> Vec<u8> {
                cbor(&answer.map_err(|e| e.to_string()))
            }
            let found = groups.and_then(|g| Ok((g.running_replica(shard, to, under)?, g)));
            let (replica, groups) = match found {
                Ok(found) => found,
                Err(why) => return answer::<()>(Err(why)),
            };
            if let Some(from) = message.sender().filter(|from| groups.left(shard, *from)) {
                let from = Uuid::from_u128(from);
                let why = format!("Node {from} left the cluster and Shard {}", shard.label());
                // It sends again at each heartbeat.
                if lock(&groups.shut_out).entry(from).or_default().failed() {
                    tracing::warn!(node = %from, shard = %shard.label(), "a Replication group's message is refused: its sender left the cluster, named lost or removed, and is no Data Replica of the Shard; it runs on its data directory of before, and joins again only once that is emptied, as a new Node");
                }
                return answer::<()>(Err(why));
            }
            let raft = replica.raft().clone();
            match message {
                // These wait on this Node's disk, whose stop lets go of both.
                GroupMessage::Append(rpc) => {
                    drop((groups, replica));
                    answer(
                        (raft.append_entries(rpc).await)
                            .map(|r| -> StreamAppendResult<Types> { r.map_err(Into::into) }),
                    )
                }
                GroupMessage::Vote(rpc) => {
                    drop((groups, replica));
                    answer(raft.vote(rpc).await)
                }
                GroupMessage::PreVote(rpc) => {
                    drop((groups, replica));
                    answer(raft.pre_vote(rpc).await)
                }
                GroupMessage::TransferLeader(rpc) => {
                    // Even one its Node answered `TakesRole` to before its stop began: only the
                    // message naming it, so the others still drop their lease for the target.
                    let leaving = (*rpc.to_node_id() == to).then(|| groups.refuses_hand_over());
                    drop((groups, replica));
                    match leaving.flatten() {
                        Some(why) => answer::<TransferLeaderResponse<Types>>(Err(why)),
                        None => answer(raft.handle_transfer_leader(rpc).await),
                    }
                }
                GroupMessage::TakesRole => answer(groups.refuses_hand_over().map_or(Ok(()), Err)),
                GroupMessage::TakesSnapshot { transfer, vote } => {
                    answer(groups.takes_snapshot(shard, &replica, transfer, vote))
                }
                GroupMessage::SnapshotChunk {
                    transfer,
                    n,
                    records,
                    vote: _,
                } => {
                    let bytes = records.as_bytes().map_or(0, Vec::len);
                    let taking = groups.taking(shard, &replica, transfer, bytes);
                    // Its Node's stop lets go of both while it waits on a disk.
                    drop((groups, replica));
                    answer(match taking {
                        Ok(taking) => taking.chunk(n, records).await,
                        Err(why) => Err(why),
                    })
                }
                GroupMessage::SnapshotEnd { transfer, vote } => {
                    let taking = groups.taking(shard, &replica, transfer, 0);
                    drop((groups, replica));
                    answer(match taking {
                        Ok(taking) => taking.end(shard, raft, vote).await,
                        Err(why) => Err(why),
                    })
                }
                GroupMessage::Membership => {
                    // Not a lease read: a Primary Replica new in its term, or deposed and not
                    // told, could answer from a committed Membership of before a Replica's
                    // return, which its Node would take for leave to delete what it holds.
                    let barrier = replica.read_barrier(LEADING_WAIT).await;
                    let held = |()| {
                        let m = replica.raft().metrics().borrow_watched().clone();
                        let committed = m.committed_membership_config.membership().nodes();
                        let effective = m.membership_config.membership().nodes();
                        let held = committed.chain(effective).map(|(id, _)| *id);
                        held.collect::<BTreeSet<NodeId>>()
                            .into_iter()
                            .collect::<Vec<_>>()
                    };
                    answer(barrier.map(held).map_err(|e| e.to_string()))
                }
                GroupMessage::Probe { id, ready } => {
                    if let Some((node, ready)) = ready {
                        groups.hints.heard(shard, node, Instant::now(), ready);
                    }
                    // One probe in flight here per Replica asking (its start's number) and Shard:
                    // a later one is refused, as each Replica waits for its probe's answer before
                    // the next, so the Primary Replica holds a bounded number of pending reads.
                    let refused = ProbeAnswer::refused(None);
                    let Some(probing) = Probing::of(&groups.probing, (shard, id.start)) else {
                        return answer(Ok::<_, String>(refused));
                    };
                    // On this Node's runtime, not the asking Node's, which runs this future: this
                    // Node's stop ends the wait and lets go of its Replica, its Shard and its
                    // Engine, which the asking Node would hold until the wait ended.
                    let Some(running) = groups.running.get() else {
                        return answer(Ok::<_, String>(refused));
                    };
                    let hints = Arc::clone(&groups.hints);
                    let served = running.runtime.spawn(async move {
                        let _probing = probing;
                        let mut answer = confirmed(&replica, id).await;
                        // Aged as it is answered, after the Read barrier.
                        match &mut answer {
                            ProbeAnswer::Confirmed { hints: sent, .. }
                            | ProbeAnswer::Refused { hints: sent, .. } => *sent = hints.of(shard),
                        }
                        answer
                    });
                    drop(groups);
                    answer(Ok::<_, String>(served.await.unwrap_or(refused)))
                }
            }
        })
    })
}

/// A Shard snapshot in transfer to a Replica here, begun as its turn came: its number, the Replica
/// it is for, when it began and the bytes of its chunks since, when its sender was last heard, by
/// an ask, a chunk or its end, one sent again too, and how far it is.
struct Incoming {
    transfer: u64,
    replica: Weak<Replica>,
    began: Instant,
    bytes: u64,
    heard: Instant,
    state: Arc<tokio::sync::Mutex<Transfer>>,
}

/// A Shard whose Replica here waits for its turn to be sent a Shard snapshot
/// ([`Groups::takes_snapshot`]).
struct Waiting {
    /// Its place, the lowest first: Data Replicas, one being added in place of another among them,
    /// before Search-only Replicas, then by when it first asked.
    place: (bool, Instant),
    /// Until when it keeps it, unless it asks again.
    until: Instant,
    /// The transfer to it before is still being taken, and has its turn until then: no other Shard
    /// waits for this one.
    blocked: bool,
}

/// How far a Shard snapshot in transfer to a Replica here is. The one message of it being taken
/// holds it, on a thread or a task of its own, until its disk is done with it, whatever became of
/// the message's sender and of the future that served it: a message sent again waits for that,
/// then is answered as the first was.
enum Transfer {
    /// The chunk it takes next, and its receiving end.
    Next(u64, Box<snapshot::Receiver>),
    /// Its end came and was answered so.
    Installed(SnapshotResponse<Types>),
    /// Not installed, and answered so.
    Over(NotInstalled),
    /// Given up here: the import on its way out, if one began.
    GivenUp(Option<std::thread::JoinHandle<()>>),
}

impl Incoming {
    /// Whether its sender gave it up by `now`, and nothing of it is left ([`Self::given_up`]), so
    /// that the next import of its Shard finds it until then: not heard for [`SNAPSHOT_IDLE`], while
    /// nothing of it is being taken, as a write its disk holds or its install may last longer.
    fn idle(&self, now: Instant) -> bool {
        now.saturating_duration_since(self.heard) >= SNAPSHOT_IDLE && self.given_up()
    }

    /// Whether it still has its turn: neither over nor given up, by its sender neither.
    fn under_way(&self, now: Instant) -> bool {
        let silent = now.saturating_duration_since(self.heard);
        (self.state.try_lock()).map_or(true, |state| {
            matches!(*state, Transfer::Next(..)) && silent < SNAPSHOT_IDLE
        })
    }

    /// Whether it came slower than 1 MiB a second on average since it began, a minute ago or longer:
    /// from a slow sender or link, or to a disk that holds a write. One that came fast, then stalls
    /// or is being installed, is not until its average is as low.
    fn slow(&self, now: Instant) -> bool {
        let took = now.saturating_duration_since(self.began).as_secs();
        took >= 60 && self.bytes < took << 20
    }

    /// Gives the transfer up, waiting for nothing: its import ends and removes its generation by
    /// itself. One a message is being taken of is not, but as its Replica stopped. Whether nothing
    /// of it is left.
    fn given_up(&self) -> bool {
        let Ok(mut state) = self.state.try_lock() else {
            return false;
        };
        state.give_up();
        !matches!(&*state, Transfer::GivenUp(Some(import)) if !import.is_finished())
    }

    /// Gives the transfer up, and waits until what of it was being taken is, and its import ended
    /// and removed its generation.
    async fn ended(&self) {
        while !self.given_up() {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    }
}

impl Transfer {
    fn give_up(&mut self) {
        if matches!(self, Self::Next(..)) {
            if let Self::Next(_, receiver) = std::mem::replace(self, Self::GivenUp(None)) {
                *self = Self::GivenUp(receiver.give_up());
            }
        }
    }
}

/// What a message of a transfer given up here is answered.
const GIVEN_UP: &str = "the transfer was given up here";

/// What a chunk or the end of a Shard snapshot in transfer to a Replica here is taken with
/// ([`Groups::taking`]).
struct Taking {
    replica: Weak<Replica>,
    /// The runtime of its Node's groups, which its import runs on: over the in-memory transport
    /// this future runs on the sender's, whose end would wait for this Node's disk.
    on: tokio::runtime::Handle,
    state: Arc<tokio::sync::Mutex<Transfer>>,
}

impl Taking {
    /// Its import into `replica` refused it, for `why`: lasting, unless the Replica stops, its
    /// import given up so.
    fn refused(replica: &Weak<Replica>, why: String) -> NotInstalled {
        let lasting = replica.upgrade().is_some_and(|r| !r.stopping());
        NotInstalled { why, lasting }
    }

    /// Takes the transfer's chunk `n`, `records`: each record checked and imported as it comes
    /// (`snapshot::Receiver`), off the runtime. It must be the next, or one taken already, sent
    /// again as its answer was lost. A chunk refused ends its transfer.
    async fn chunk(self, n: u64, records: ciborium::Value) -> Result<Imported<()>, String> {
        let ciborium::Value::Bytes(records) = records else {
            return Err(format!("chunk {n} is not a byte string"));
        };
        let mut state = self.state.lock_owned().await;
        match &*state {
            Transfer::Next(next, _) if *next == n => {}
            Transfer::Next(next, _) if *next < n => {
                return Err(format!("chunk {n}, where chunk {next} comes next"))
            }
            Transfer::Next(..) | Transfer::Installed(_) => return Ok(Ok(())),
            Transfer::Over(why) => return why.clone().answer(),
            Transfer::GivenUp(_) => return Err(GIVEN_UP.to_owned()),
        }
        let replica = self.replica;
        let take = move || {
            let panicked = NotInstalled {
                why: format!("taking chunk {n} panicked"),
                lasting: true,
            };
            let before = std::mem::replace(&mut *state, Transfer::Over(panicked));
            let Transfer::Next(_, mut receiver) = before else {
                return Err("not its turn".to_owned());
            };
            if let Err(e) = receive(&mut receiver, &records) {
                // Its generation removed first: the next transfer needs the room.
                let _ = receiver.give_up().map(std::thread::JoinHandle::join);
                let refused = Self::refused(&replica, format!("chunk {n}: {e}"));
                *state = Transfer::Over(refused.clone());
                return refused.answer();
            }
            *state = Transfer::Next(n + 1, receiver);
            Ok(Ok(()))
        };
        let taken = self.on.spawn_blocking(take).await;
        taken.unwrap_or_else(|e| Err(e.to_string()))
    }

    /// Ends the transfer to the Replica of Shard `shard` whose Raft is `raft`, every chunk taken:
    /// what it imported is opened as a new Replica generation and checked
    /// (`snapshot::Receiver::finish`), then installed by `raft` under `vote`, which selects it
    /// (INVARIANTS.md RS7). A failed import, its disk full among them, refuses the transfer, the
    /// generation the Replica serves untouched. On its Node's groups' runtime: it goes on whatever
    /// becomes of this future, and one sent again is answered as it ended.
    async fn end(
        self,
        shard: ShardIdentity,
        raft: group::Raft,
        vote: VoteOf<Types>,
    ) -> Result<Imported<SnapshotResponse<Types>>, String> {
        let mut state = self.state.lock_owned().await;
        match &*state {
            Transfer::Next(..) => {}
            Transfer::Installed(answer) => return Ok(Ok(answer.clone())),
            Transfer::Over(why) => return why.clone().answer(),
            Transfer::GivenUp(_) => return Err(GIVEN_UP.to_owned()),
        }
        let replica = self.replica;
        let ended = self.on.spawn(async move {
            let cut = NotInstalled {
                why: "its end was cut short".to_owned(),
                lasting: false,
            };
            let before = std::mem::replace(&mut *state, Transfer::Over(cut));
            let Transfer::Next(_, receiver) = before else {
                return Err("not its turn".to_owned());
            };
            let installed = async {
                let (meta, snapshot) = receiver.finish().await.map_err(|e| {
                    tracing::warn!(shard = %shard.label(), error = %e, "a Shard snapshot not imported: the Replica serves the Replica generation it served");
                    Self::refused(&replica, format!("its import: {e}"))
                })?;
                let snapshot = SnapshotOf::<Types, ShardSnapshot> { meta, snapshot };
                let installed = raft.install_full_snapshot(vote, snapshot).await;
                // Its Raft stopped: one under a vote behind its own is answered that vote.
                installed.map_err(|e| NotInstalled {
                    why: format!("its install: {e}"),
                    lasting: false,
                })
            };
            match installed.await {
                Ok(answer) => {
                    *state = Transfer::Installed(answer.clone());
                    Ok(Ok(answer))
                }
                Err(why) => {
                    *state = Transfer::Over(why.clone());
                    why.answer()
                }
            }
        });
        ended.await.unwrap_or_else(|e| Err(e.to_string()))
    }
}

/// Has `receiver` take a chunk's `records`, whole, one after another.
fn receive(receiver: &mut snapshot::Receiver, records: &[u8]) -> std::io::Result<()> {
    let mut rest = records;
    while !rest.is_empty() {
        let len = rest
            .get(..4)
            .map(|l| u32::from_le_bytes(l.try_into().expect("4")));
        let end = len.map(|l| 8 + l as usize).filter(|&end| end <= rest.len());
        let end = end.ok_or_else(|| std::io::Error::other("a record cut short"))?;
        receiver.receive(&rest[..end])?;
        rest = &rest[end..];
    }
    Ok(())
}

/// A Replica's side of its group's messages: it reaches the other Data Replicas at the cluster
/// address this Node's Catalog records for their Node, read at each message, so a Node that
/// restarts elsewhere is reached there; a Shard snapshot it sends goes in chunks of about
/// `chunk_bytes`.
struct Network {
    shard: ShardIdentity,
    transport: Arc<dyn Transport>,
    catalog: Weak<CatalogStore>,
    chunk_bytes: usize,
    /// The Shard incarnation its messages are sent under: its Replica's.
    shard_incarnation: u64,
    /// Its Replica's Replication WAL's ([`LogStore::cut`]).
    cut: Arc<AtomicU64>,
}

impl Network {
    /// The messages to the Replica on Node `target`.
    fn to(&self, target: NodeId) -> ToReplica {
        ToReplica {
            shard: self.shard,
            to: target,
            transport: Arc::clone(&self.transport),
            catalog: self.catalog.clone(),
            chunk_bytes: self.chunk_bytes,
            refusals: Backoff::default(),
            wait: Arc::new(Mutex::new(SNAPSHOT_AGAIN_AFTER)),
            transfer: None,
            shard_incarnation: self.shard_incarnation,
            cut: Arc::clone(&self.cut),
        }
    }
}

impl RaftNetworkFactory<Types> for Network {
    type Network = ToReplica;

    async fn new_client(&mut self, target: NodeId, _node: &EmptyNode) -> ToReplica {
        self.to(target)
    }
}

/// The messages to the Replica on Node `to`. An answer that does not come back within the
/// deadline openraft gives (`RPCOption::soft_ttl`), longer by the entries a message carries
/// ([`deadline`]), or that is an error, makes the Replica unreachable to openraft, as for the
/// Catalog's group (`raft::ToNode`).
struct ToReplica {
    shard: ShardIdentity,
    to: NodeId,
    transport: Arc<dyn Transport>,
    catalog: Weak<CatalogStore>,
    chunk_bytes: usize,
    /// The Shard snapshots that failed in a way that lasts ([`NotInstalled::lasting`]).
    refusals: Backoff,
    /// How long after the last message that failed openraft sends the next ([`Self::backoff`]).
    wait: Arc<Mutex<Duration>>,
    /// The transfer whose turn is asked for, or came while its Shard snapshot is captured
    /// ([`Self::turn`]).
    transfer: Option<u64>,
    shard_incarnation: u64,
    cut: Arc<AtomicU64>,
}

/// Why a Shard snapshot was not installed.
#[derive(Clone)]
struct NotInstalled {
    why: String,
    /// The next is likely to fail alike: the receiving Replica's import refused it, short of room
    /// or failing a check, or its sender could not read it whole or gave it up for its own disk. Not
    /// one whose Replica stops, or whose transfer was replaced.
    lasting: bool,
}

impl NotInstalled {
    /// As its receiver answers it ([`Imported`]).
    fn answer<T>(self) -> Result<Imported<T>, String> {
        match self.lasting {
            true => Ok(Err(self.why)),
            false => Err(self.why),
        }
    }
}

impl ToReplica {
    async fn call<T: DeserializeOwned>(
        &self,
        message: GroupMessage,
        option: &RPCOption,
    ) -> Result<T, Unreachable<Types>> {
        self.call_within(message, option.soft_ttl()).await
    }

    /// [`Self::call`], answered within `ttl`.
    async fn call_within<T: DeserializeOwned>(
        &self,
        message: GroupMessage,
        ttl: Duration,
    ) -> Result<T, Unreachable<Types>> {
        let answer = self.ask(message, ttl).await?;
        answer.map_err(Unreachable::from_string)
    }

    /// What the Node of the Replica answers `message` within `ttl`, a refusal among its answers;
    /// `Err` where none came.
    async fn ask<T: DeserializeOwned>(
        &self,
        message: GroupMessage,
        ttl: Duration,
    ) -> Result<Result<T, String>, Unreachable<Types>> {
        let unreachable = |e: &dyn Display| Unreachable::from_string(e);
        let address = (self.catalog.upgrade())
            .ok_or_else(|| format!("no Catalog to reach Replica {}", Uuid::from_u128(self.to)))
            .and_then(|store| address_of(&store.snapshot(), self.shard, self.to));
        let address = address.map_err(|e| unreachable(&e))?;
        let call = GroupCall::ShardGroup {
            shard: self.shard,
            to: self.to,
            message,
            shard_incarnation: self.shard_incarnation,
        };
        let answer = call_paced(&*self.transport, &address, cbor(&call));
        let answer = tokio::time::timeout(ttl, answer).await;
        let late = |_| unreachable(&format!("no answer from `{address}` within {ttl:?}"));
        let answer = answer.map_err(late)?;
        let answer = answer.map_err(|e| unreachable(&e))?;
        ciborium::from_reader(answer.as_slice()).map_err(|e| unreachable(&e))
    }

    /// Sends a chunk or the end of a Shard snapshot, as `message` makes it, until it is answered:
    /// again where no answer came within [`SNAPSHOT_ANSWER_WITHIN`], `within` in all, as the
    /// receiver answers one it has as it did, or waits for its disk to be done with it
    /// ([`Transfer`]). So neither a message lost nor a disk that held a write costs the transfer.
    async fn send<T: DeserializeOwned>(
        &self,
        message: impl Fn() -> GroupMessage,
        within: Duration,
    ) -> Result<T, NotInstalled> {
        let by = Instant::now() + within;
        loop {
            let left = by.saturating_duration_since(Instant::now());
            let ttl = SNAPSHOT_ANSWER_WITHIN.min(left);
            let (why, lasting) = match self.ask::<Imported<T>>(message(), ttl).await {
                Ok(Ok(Ok(taken))) => return Ok(taken),
                Ok(Ok(Err(why))) => (why, true),
                Ok(Err(why)) => (why, false),
                Err(_) if Instant::now() + SNAPSHOT_AGAIN_AFTER < by => {
                    tokio::time::sleep(SNAPSHOT_AGAIN_AFTER).await;
                    continue;
                }
                Err(e) => (format!("sent for {within:?}: {e}"), false),
            };
            return Err(NotInstalled { why, lasting });
        }
    }

    /// Waits until the Node of the Replica takes transfer `transfer` ([`Groups::takes_snapshot`]):
    /// `snapshot`, if it does at the first ask. Else it is dropped there, before the wait, and with
    /// it its retention pin and its hold on this Replica's purge (RS5), so a wait holds nothing and
    /// is a task asleep; and none is returned once it does, for openraft to capture another. So too
    /// where no answer comes, as from a Node gone, however long it is.
    async fn turn(
        &self,
        transfer: u64,
        vote: VoteOf<Types>,
        snapshot: SnapshotOf<Types, ShardSnapshot>,
    ) -> Option<SnapshotOf<Types, ShardSnapshot>> {
        let mut snapshot = Some(snapshot);
        let mut unanswered = SNAPSHOT_AGAIN_AFTER;
        loop {
            let ask = GroupMessage::TakesSnapshot { transfer, vote };
            let answer = self.ask::<Turn>(ask, SNAPSHOT_ANSWER_WITHIN).await;
            let (why, again) = match answer.unwrap_or_else(|e| Err(e.to_string())) {
                Ok(Turn::Yours) => return snapshot,
                Ok(Turn::Wait { ahead, again_ms }) => {
                    unanswered = SNAPSHOT_AGAIN_AFTER;
                    let again = Duration::from_millis(again_ms);
                    (format!("{ahead} to go first"), again)
                }
                Err(why) => {
                    let again = unanswered;
                    unanswered = (again * 2).min(TURN_UNANSWERED_AT_MOST);
                    (why, again)
                }
            };
            if snapshot.take().is_some() {
                let (shard, node) = (self.shard.label(), Uuid::from_u128(self.to));
                tracing::info!(%shard, %node, why, "a Shard snapshot waits until the Node takes it, dropped meanwhile");
            }
            tokio::time::sleep(again).await;
        }
    }

    /// Sends Shard snapshot `snapshot` as transfer `transfer`, whose turn it is: its chunks, one in
    /// flight, then its end, each again while it is not answered ([`Self::send`]); the bytes of those
    /// answered added to `sent`.
    async fn send_whole(
        &self,
        transfer: u64,
        vote: VoteOf<Types>,
        snapshot: ShardSnapshot,
        sent: &AtomicU64,
    ) -> Result<SnapshotResponse<Types>, NotInstalled> {
        // The snapshot, its retention pin and its hold on this Replica's purge with it (RS5),
        // is let go of once the transfer ends, its end answered, or is given up: let go of
        // once read, the purge passed it while the receiver imported and installed it, which
        // left that Replica behind the purge again, and sent another.
        let chunk_bytes = self.chunk_bytes;
        let unread = |n: u64, e: &dyn Display| NotInstalled {
            why: format!("reading its chunk {n}: {e}"),
            lasting: true,
        };
        // Each chunk is read off the runtime, one ahead of the one sent, on a thread held no
        // longer than that: held while the receiver is waited for, those of the transfers to a
        // Node gone were all the runtime has, and no Shard here was captured or, waiting for
        // that, applied anything, for a minute at a time (thoth-ng-5eyq.125).
        let read = |mut records: snapshot::Records| {
            tokio::task::spawn_blocking(move || (next_chunk(&mut records, chunk_bytes), records))
        };
        let mut n = 0;
        let mut next = read(snapshot.records().map_err(|e| unread(n, &e))?);
        loop {
            let (chunk, rest) = next.await.map_err(|e| unread(n, &e))?;
            let Some(records) = chunk.map_err(|e| unread(n, &e))? else {
                break;
            };
            next = read(rest);
            let message = || GroupMessage::SnapshotChunk {
                transfer,
                n,
                records: ciborium::Value::Bytes(records.clone()),
                vote,
            };
            let () = self.send(message, SNAPSHOT_IDLE).await?;
            sent.fetch_add(records.len() as u64, Ordering::Relaxed);
            n += 1;
        }
        let message = || GroupMessage::SnapshotEnd { transfer, vote };
        self.send(message, SNAPSHOT_END_WITHIN).await
    }

    /// A Shard snapshot, begun `took` ago, was not installed: openraft sends the next after
    /// [`SNAPSHOT_AGAIN_AFTER`] where why is not `lasting`, as a Node that starts again or a link
    /// cut is back at any moment; after a longer wait each time where it is ([`Backoff`]), as a
    /// disk short of room or a file damaged on this one fails the next alike, and no shorter than
    /// the transfer that failed took, up to [`SNAPSHOT_REFUSED_AT_MOST`], so those no longer than
    /// that take half the time at most. Whether to warn of it.
    fn failed(&mut self, lasting: bool, took: Duration) -> bool {
        let warn = lasting && self.refusals.failed();
        *lock(&self.wait) = match lasting {
            true => self.refusals.wait().max(took.min(SNAPSHOT_REFUSED_AT_MOST)),
            false => SNAPSHOT_AGAIN_AFTER,
        };
        warn
    }
}

impl RaftNetworkV2<Types> for ToReplica {
    type SnapshotData = ShardSnapshot;

    async fn append_entries(
        &mut self,
        rpc: AppendEntriesRequest<Types>,
        option: RPCOption,
    ) -> Result<AppendResult<Types>, RPCError<Types>> {
        // openraft puts a purge off while a Replica is sent entries before it, for as long as one
        // slower than its group's writes lasts: refused once, it is sent a Shard snapshot.
        let (after, cut) = (rpc.prev_log_id.map_or(0, |l| l.index), &self.cut);
        if !rpc.entries.is_empty() && after < cut.load(Ordering::Relaxed) {
            let why = "it lacks entries past its Shard's share of this Node's budget for the Replication WALs: it is sent a Shard snapshot";
            return Err(Unreachable::<Types>::from_string(why).into());
        }
        let frames = rpc.entries.iter().map(|e| match &e.payload {
            EntryPayload::Normal(proposal) => proposal.frames.len(),
            _ => 0,
        });
        let ttl = deadline(option.soft_ttl(), frames.sum());
        // No conflict hint on the wire, as for the Catalog's group: the Primary Replica finds the
        // matching entry by search.
        let appended: StreamAppendResult<Types> =
            self.call_within(GroupMessage::Append(rpc), ttl).await?;
        Ok(appended.map_err(Into::into))
    }

    async fn vote(
        &mut self,
        rpc: VoteRequest<Types>,
        option: RPCOption,
    ) -> Result<VoteResponse<Types>, RPCError<Types>> {
        Ok(self.call(GroupMessage::Vote(rpc), &option).await?)
    }

    /// Carried, where openraft's default grants every Pre-Vote, which turns it off
    /// (thoth-ng-5eyq.32).
    async fn pre_vote(
        &mut self,
        rpc: VoteRequest<Types>,
        option: RPCOption,
    ) -> Result<VoteResponse<Types>, RPCError<Types>> {
        Ok(self.call(GroupMessage::PreVote(rpc), &option).await?)
    }

    /// Carried, where openraft's default drops it: a planned hand-over and a step-down then
    /// cost no election timeout.
    async fn transfer_leader(
        &mut self,
        rpc: TransferLeaderRequest<Types>,
        option: RPCOption,
    ) -> Result<TransferLeaderResponse<Types>, RPCError<Types>> {
        Ok(self
            .call(GroupMessage::TransferLeader(rpc), &option)
            .await?)
    }

    /// Sends a Shard snapshot to a Replica behind the retained Replication WAL, a Data Replica
    /// or a Search-only Replica its Primary Replica just added, at its Replica incarnation's
    /// Node (INVARIANTS.md RS8), once that Node takes it ([`Self::turn`]): its records read off the
    /// runtime, in chunks of about
    /// [`SNAPSHOT_CHUNK_BYTES`], one in flight, each imported on the receiver into a new Replica
    /// generation as it comes; then its end, which the receiver opens and installs
    /// (INVARIANTS.md RS7). Each is sent again while it is not answered ([`Self::send`]).
    /// Unreachable at the first refused, or not answered in time, and given up as soon as
    /// openraft no longer wants it: openraft sends it again, after [`Self::backoff`].
    async fn full_snapshot(
        &mut self,
        vote: VoteOf<Types>,
        snapshot: SnapshotOf<Types, ShardSnapshot>,
        cancel: impl Future<Output = ReplicationClosed> + OptionalSend + 'static,
        _option: RPCOption,
    ) -> Result<SnapshotResponse<Types>, StreamingError<Types>> {
        let transfer = *self.transfer.get_or_insert_with(seed);
        let mut cancel = pin!(cancel);
        let snapshot = tokio::select! {
            snapshot = self.turn(transfer, vote, snapshot) => snapshot,
            closed = &mut cancel => return Err(StreamingError::Closed(closed)),
        };
        let Some(snapshot) = snapshot else {
            // No failure: openraft captures the next at once, well within the time its turn is
            // kept ([`SNAPSHOT_IDLE`]).
            *lock(&self.wait) = Duration::ZERO;
            let why = "its turn came: another is captured";
            return Err(Unreachable::<Types>::from_string(why).into());
        };
        self.transfer = None;
        let (shard, node) = (self.shard.label(), Uuid::from_u128(self.to));
        tracing::info!(%shard, %node, "a Shard snapshot's transfer begins");
        let (began, done) = (Instant::now(), snapshot.snapshot.sends(self.to));
        let (files, given_up) = (snapshot.snapshot.file_bytes(), snapshot.snapshot.given_up());
        let sent = tokio::select! {
            sent = self.send_whole(transfer, vote, snapshot.snapshot, &done) => sent,
            closed = cancel => return Err(StreamingError::Closed(closed)),
            () = given_up => {
                // Its end, early: refused there as cut short, which gives back its place at once.
                let end = || GroupMessage::SnapshotEnd { transfer, vote };
                let ended = self.send(end, SNAPSHOT_ANSWER_WITHIN).await;
                ended.map_err(|_| {
                    metrics::counter!(SNAPSHOTS_GIVEN_UP).increment(1);
                    let (sent, took) = (done.load(Ordering::Relaxed), began.elapsed().as_secs_f64());
                    let why = format!(
                        "given up, as its Shard's Replication WAL took its share of this Node's budget for them first (server.replication_log_bytes): some {} MB of it left to send, at {:.1} MB/s",
                        files.saturating_sub(sent) / 1_000_000,
                        sent as f64 / 1e6 / took
                    );
                    NotInstalled { why, lasting: true }
                })
            }
        };
        let NotInstalled { why, lasting } = match sent {
            Ok(installed) => return Ok(installed),
            Err(e) => e,
        };
        let warn = self.failed(lasting, began.elapsed());
        let wait = *lock(&self.wait);
        let why = format!("a Shard snapshot to Node {node}: {why}");
        match warn {
            true => {
                tracing::warn!(%shard, why, ?wait, "Shard snapshot not installed, and the next may fare alike: sent again after a longer wait each time")
            }
            false => tracing::info!(%shard, why, ?wait, "Shard snapshot not installed yet"),
        }
        Err(Unreachable::<Types>::from_string(why).into())
    }

    /// The wait before each next message to a Replica one could not be sent to: openraft asks
    /// this once a first one failed, then takes its next at each failure, whatever each was, until
    /// a message is answered; so each is read as it is taken ([`Self::failed`]).
    fn backoff(&self) -> Option<openraft::network::Backoff> {
        let wait = Arc::clone(&self.wait);
        let waits = std::iter::repeat_with(move || *lock(&wait));
        Some(openraft::network::Backoff::new(waits))
    }
}

/// The next chunk of a transfer: whole ones of `records`, at least `chunk_bytes` of them but for
/// the last; none once all are taken. Blocking: it reads the snapshot's files.
fn next_chunk(
    records: &mut snapshot::Records,
    chunk_bytes: usize,
) -> std::io::Result<Option<Vec<u8>>> {
    let mut out = Vec::new();
    while out.len() < chunk_bytes {
        match records.next() {
            Some(record) => out.extend_from_slice(&record?),
            None => break,
        }
    }
    Ok((!out.is_empty()).then_some(out))
}

/// Where the Replica `to` of Shard `shard`'s group is reached: the cluster address `catalog`
/// records for its Node. Refused below [`Level::REPLICATION`], where a Node of an earlier release
/// may be sent a [`GroupCall`] it does not read.
fn address_of(catalog: &Catalog, shard: ShardIdentity, to: NodeId) -> Result<String, String> {
    if let Some(why) = catalog.refuses_below_level(Level::REPLICATION, REPLICATED) {
        return Err(why);
    }
    let node = node_of(catalog, shard, to);
    let address = node.and_then(|n| catalog.nodes.get(&n)?.addr.cluster.clone());
    address.ok_or_else(|| format!("no cluster address for Replica {}", Uuid::from_u128(to)))
}

/// The Node of the Replica whose id in Shard `shard`'s group is `id`: a Data Replica's id is its
/// Node's, a Search-only Replica's its Replica incarnation, which `catalog` places on its Node.
/// None for an incarnation `catalog` no longer places: rebuilt or removed since.
fn node_of(catalog: &Catalog, shard: ShardIdentity, id: NodeId) -> Option<Uuid> {
    let node = Uuid::from_u128(id);
    if catalog.nodes.contains_key(&node) {
        return Some(node);
    }
    let (c, at) = crate::coordinator::locate(catalog, shard)?;
    let mut search_only = c.shards[at].search_only_replicas.iter();
    search_only.find(|(_, r)| **r == node).map(|(n, _)| *n)
}

/// The Data Replica of `voters` that initializes Shard `identity`'s group, and so is its first
/// Primary Replica: the others hold no group until it reaches them, and stand for no election.
/// Shard by Shard in turn from one the Collection's id picks, so the first Primary Replicas of a
/// Collection, and of Collections of one Shard, are spread over their Nodes. One alone, so that
/// a Node that lost its data never starts a second history of the Shard (replication design
/// section 9, "Lossy recovery under a new Shard incarnation").
///
/// Only the group of the create: one that starts anew under a later Shard incarnation is started
/// by the Replica its Catalog names alone (INVARIANTS.md RS12), and initialized by none.
///
/// shortcut: a group whose initializing Node is down at the create does not form until it
/// returns, and never if it is lost for good, not even drained, as no Primary Replica then
/// replaces its Data Replica; and the pick is made from the Data Replicas the Catalog lists as
/// a Replica starts, so after a replacement it can be a later Data Replica, not the one that
/// initialized the group, whose Replica, started with none of its state left, initializes it
/// again as the first pick's would;
/// let another Data Replica initialize it once the Catalog can say that no history of the Shard
/// exists yet, and record that one exists once it does (thoth-ng-5eyq.26).
fn initializes(identity: ShardIdentity, voters: &BTreeSet<Uuid>) -> Option<Uuid> {
    let turn = (identity.collection_id as u64).wrapping_add(identity.shard_id.into());
    let n = voters.len().max(1) as u64;
    voters.iter().nth((turn % n) as usize).copied()
}

/// A Raft's seed in the seeded runtime: its own, or every group elects the same Node after a
/// loss (replication design section 11).
fn seed() -> u64 {
    std::hash::RandomState::new().hash_one(0u8)
}

/// What a Replica that had a Replication WAL as its Node started has still to do before its group
/// can do without another Data Replica ([`Groups::returning`]).
#[derive(Debug, Clone, Copy, PartialEq)]
enum Returning {
    /// To read it back.
    Reading,
    /// To catch up with its group, since it ran.
    Behind(Instant),
    /// Nothing, or nothing its Node waits for.
    Done,
}

/// How long after the last of its Replicas read back its Replication WAL a Node waits at most for
/// them to catch up before it is ready: a group whose majority is lost, or that writes faster than
/// a Replica catches up, would else keep it from its clients for good.
const CATCH_UP_WITHIN: Duration = Duration::from_secs(300);

/// The Replication WALs a Node's starts open at once. An open reads the last segment whole, and each
/// without an index (`LogStore::write_indexes`), up to [`SEGMENT_BYTES`], so these take 256 MiB at
/// most, and the entry each decodes, beside what the logs then hold in memory, where a Node that
/// opened every Shard's at once held one segment of each (thoth-ng-5eyq.26.4). Few cost a start
/// little: one log of large Batches read alone took all a disk of 1 GB/s gives (plexsrv).
const OPENING: usize = 4;

/// A Replica of this Node, by its Shard.
enum Member {
    /// For the start numbered so, over its Shard: deciding its group's timing, or waiting for
    /// another Replica's open to, then, under its Shard's gate, waiting its turn to open its
    /// Replication WAL ([`OPENING`]), then opening it and its Raft, holding its Shard only from
    /// there ([`Groups::start`]), under its id in its group and the Shard incarnation its Catalog
    /// names.
    Starting(u64, Weak<Shard>, NodeId, u64),
    Running(Arc<Replica>),
    /// Did not open, logged with why then.
    Failed,
    /// Did not open, as its state is lost here, why: its Node rebuilds it
    /// (`coordinator::search_only`).
    Lost(String),
}

/// What runs the groups, made at the first group's start, so a Node of no replicated Shard
/// runs no thread for them.
struct Running {
    runtime: tokio::runtime::Runtime,
    syncer: Syncer,
}

/// The Replication groups of this Node's replicated Shards ([`Groups::start`]), and where this
/// Node sends each replicated Shard's ops ([`Groups::route`]).
pub struct Groups {
    node: Uuid,
    /// Each Raft's tasks, its step-down and its start run on its runtime, never on the
    /// reconcile thread or under the Coordinator's `changes`.
    running: OnceLock<Running>,
    fs: Arc<dyn Fs>,
    transport: Arc<dyn Transport>,
    catalog: Weak<CatalogStore>,
    budget: Budget,
    op_id_retention: Duration,
    members: Arc<Mutex<HashMap<ShardIdentity, Member>>>,
    /// The Coordinator's Shards not open: a Replica that does not start is listed there.
    not_open: Arc<Mutex<Vec<NotOpen>>>,
    /// What wakes the look at this Node's Replicas once one does not open as its state is lost
    /// ([`Self::on_lost`]): a `Weak`, so it ends with the Coordinator holding it.
    lost_wake: Arc<Mutex<Option<std::sync::Weak<std::sync::mpsc::SyncSender<()>>>>>,
    /// The Shards whose Replica here is rebuilt as its state is lost, and why, from the look that
    /// tells it lost to the end of its rebuild's task (`coordinator::search_only`).
    pub(crate) rebuilding: Mutex<HashMap<ShardIdentity, String>>,
    /// The hand-overs of this Node's planned stop, once begun ([`Self::leave_all`]).
    leaving: Mutex<Option<tokio::task::JoinHandle<Vec<Option<bool>>>>>,
    /// Whether this Node's planned stop began, from then on: it takes no hand-over
    /// ([`Self::refuses_hand_over`]).
    left: AtomicBool,
    /// Where each Replica's watch tells of its group stopped by its storage or a panic
    /// ([`watch`]), and the end the Coordinator takes once ([`Self::failures`]).
    failures: std::sync::mpsc::Sender<(ShardIdentity, String)>,
    failed: Mutex<Option<std::sync::mpsc::Receiver<(ShardIdentity, String)>>>,
    /// Tests only: Replicas started from now on run no watch ([`Self::hold_watch`]).
    unwatched: AtomicBool,
    /// The Primary Replicas held here as the planned stop began, and those handed over.
    handed_over: OnceLock<(usize, usize)>,
    /// Numbers each start, so that an open a stop overtook knows it.
    starts: AtomicU64,
    /// Each Shard's open and stop, one at a time: an open waits for the open and the stop
    /// before it to end, so two Replicas never hold one Replication WAL. Kept while the Shard's
    /// Collection is active or a Replica of it is here ([`Self::prune`]).
    gates: Mutex<HashMap<ShardIdentity, Arc<tokio::sync::Mutex<()>>>>,
    /// A start's turn to open its Replication WAL, [`OPENING`] at once.
    opening: Arc<tokio::sync::Semaphore>,
    /// Told once a stop took its Replica out of `members`: a start waiting its turn looks whether
    /// it is its own.
    overtaken: Arc<tokio::sync::Notify>,
    /// What the Replica of each Shard started here since this Node's start has still to do
    /// ([`Self::returning`]).
    returning: Arc<Mutex<HashMap<ShardIdentity, Returning>>>,
    /// The Shard snapshot in transfer to each Replica here, one per Shard: a transfer's turn
    /// replaces the one before it.
    incoming: Mutex<HashMap<ShardIdentity, Incoming>>,
    /// The Shards whose Replica here waits for its turn, locked after `incoming`. Neither is held
    /// across a wait on a disk.
    waiting: Mutex<HashMap<ShardIdentity, Waiting>>,
    /// [`TAKEN_AT_ONCE`], or a test's.
    taken_at_once: usize,
    /// Each group's openraft configuration before its timing: `group::config`, or a test's.
    raft: Arc<openraft::Config>,
    /// This Node's `server.replication_heartbeat`.
    file: Duration,
    /// The timing every group of this Node runs with, decided as the first opens ([`Timed`]).
    timed: Arc<Timed>,
    /// The bytes a chunk of a Shard snapshot sent from here carries, at least:
    /// [`SNAPSHOT_CHUNK_BYTES`], or a test's.
    chunk_bytes: usize,
    /// What its Replication WALs may take on its disk ([`Self::within`]).
    log_budget: Option<LogBudget>,
    /// The Node each replicated Shard's next op goes to, and the Raft term it was heard at: its
    /// Primary Replica as last heard of.
    routes: Mutex<HashMap<ShardIdentity, (u64, Uuid)>>,
    /// What a search of a replicated Shard is held to ([`Self::fresh`]).
    freshness: FreshnessRule,
    /// The Replicas a search round refused lately, by Shard and Node and the vector field the
    /// search read, if any: until when the next searches go to another
    /// ([`Self::search_copy`]), and whether it was not reached ([`Self::unreached`]).
    search_avoided: Mutex<HashMap<Avoided, (Instant, bool)>>,
    /// Which of the messages refused here of Nodes that left the cluster ([`Self::left`]) to warn
    /// of, by Node: one per [`WARN_EVERY`] at most.
    shut_out: Mutex<HashMap<Uuid, Backoff>>,
    /// The probes served here in flight, by Shard and the number of the Replica asking
    /// ([`Probing`]).
    probing: Arc<Mutex<HashSet<(ShardIdentity, u64)>>>,
    /// What each Replica of the replicated Shards this Node hears of last said of its readiness.
    pub(crate) hints: Arc<Hints>,
    /// The Shards whose Replica here has a report of the definitions it holds Active in flight,
    /// and how long each waits after one failed ([`Self::report_indexes`]).
    reporting: Arc<Mutex<Reporting>>,
    /// The Engine's configuration, which each Replica's Delete job resolver works under
    /// ([`resolve_jobs`]), as the Shard's own Visibility worker does.
    engine: EngineConfig,
}

/// At most this many reports of the definitions a Replica holds Active in flight on a Node, each
/// holding one of the blocking pool's threads up to its Catalog commit's 30 s.
const REPORTS_IN_FLIGHT: usize = 4;

/// The Shards whose Replica on this Node has a report in flight ([`Groups::report_indexes`]), at
/// most [`REPORTS_IN_FLIGHT`], and the wait after each Shard's last failed one.
#[derive(Default)]
struct Reporting {
    in_flight: HashSet<ShardIdentity>,
    // shortcut: a Shard whose report failed and that is reported no more (its Collection dropped,
    // its Replica moved) keeps its entry, a few bytes, until the Node restarts; drop it with the
    // Shard's Replica (thoth-ng-5eyq.26).
    backoff: HashMap<ShardIdentity, Backoff>,
}

/// A Shard's report in flight: taken out of those in flight once dropped, so also when its task
/// panics or is cancelled.
struct InFlight {
    reporting: Arc<Mutex<Reporting>>,
    identity: ShardIdentity,
}

impl InFlight {
    /// Shard `identity`'s report let in flight, unless one is, [`REPORTS_IN_FLIGHT`] are, or its
    /// last failed and the wait after it is not over.
    fn start(reporting: &Arc<Mutex<Reporting>>, identity: ShardIdentity) -> Option<Self> {
        let mut r = lock(reporting);
        let waits = r.backoff.get(&identity).is_some_and(|b| !b.due());
        if waits || r.in_flight.len() >= REPORTS_IN_FLIGHT || !r.in_flight.insert(identity) {
            return None;
        }
        let reporting = Arc::clone(reporting);
        Some(Self {
            reporting,
            identity,
        })
    }

    /// Records how it ended: after a failure the next waits ([`Backoff`]); whether to warn.
    fn ended(&self, ok: bool) -> bool {
        let mut r = lock(&self.reporting);
        if ok {
            r.backoff.remove(&self.identity);
            return false;
        }
        r.backoff.entry(self.identity).or_default().failed()
    }
}

impl Drop for InFlight {
    fn drop(&mut self) {
        lock(&self.reporting).in_flight.remove(&self.identity);
    }
}

/// The timing every group of a Node runs with, and the configuration it makes, decided as the
/// first opens, from the Catalog then ([`Groups::decision`]); and held while one Replica's open
/// decides it, so the others take that decision rather than make their own.
#[derive(Default)]
struct Timed {
    decided: OnceLock<(Timing, Arc<openraft::Config>)>,
    deciding: Mutex<()>,
}

/// A Replica a search round refused ([`Groups::avoid`]): its Shard, its Node, and the vector field
/// the search read, if any.
type Avoided = (ShardIdentity, Uuid, Option<u16>);

/// What a search of a replicated Shard is held to, as its Node's configuration sets it (design
/// section 6; INVARIANTS.md RS9): the Freshness bound, the probe interval and the clock margin,
/// and the clock Confirmations are aged on.
#[derive(Clone)]
pub(crate) struct FreshnessRule {
    pub bound: Duration,
    pub interval: Duration,
    pub margin: Duration,
    pub clock: Arc<dyn Clock>,
}

impl FreshnessRule {
    pub(crate) fn of(server: &ServerConfig) -> Self {
        let ahead = server.freshness_clock_offset;
        let clock: Arc<dyn Clock> = match ahead.is_zero() {
            true => Arc::new(BootClock),
            false => Arc::new(Ahead(ahead)),
        };
        Self {
            bound: server.search_freshness_bound,
            interval: server.search_probe_interval,
            margin: server.search_clock_margin,
            clock,
        }
    }
}

/// [`BootClock`], this far ahead: tests only (`ServerConfig::freshness_clock_offset`).
struct Ahead(Duration);

impl Clock for Ahead {
    fn now_ms(&self) -> u64 {
        BootClock.now_ms() + self.0.as_millis() as u64
    }
}

/// The age of a Replica's youngest Confirmation, in seconds, by Shard, growing past the
/// Freshness bound while no probe succeeds, as a Replica keeps its last ones for a stale answer
/// to report (INVARIANTS.md RS10): `+Inf` only while it holds none, as since its start.
pub const CONFIRMATION_AGE: &str = "thoth_replication_confirmation_age_seconds";
/// The entries a Replica knows committed and has not applied yet, by Shard.
pub const COMMITTED_APPLIED_LAG: &str = "thoth_replication_committed_applied_entries";
/// The Seqs a Replica applied that its Segments do not cover yet, by Shard.
pub const APPLIED_INDEXED_LAG: &str = "thoth_replication_applied_indexed_seqs";
/// The Seqs a Replica applied that its Visibility generation does not cover yet, by Shard.
pub const APPLIED_VISIBLE_LAG: &str = "thoth_replication_applied_visible_seqs";
/// The searches a Replica refused as not fresh enough (INVARIANTS.md RS9), by Shard.
pub const SEARCHES_REFUSED: &str = "thoth_replication_searches_refused_total";

fn labels(identity: ShardIdentity) -> [(&'static str, String); 2] {
    let collection = Uuid::from_u128(identity.collection_id).to_string();
    [("collection", collection), ("shard", identity.label())]
}

/// How long a probe waits for its Read barrier on `replica`, its Primary Replica, and a
/// Confirmation counts as new: a get's wait, [`GET_WITHIN`], or two heartbeat intervals if longer,
/// as the probe rides the Primary Replica's next heartbeat (`server.replication_heartbeat`,
/// [`Groups::beating`]). Of the longer interval while a change of it rolls out, which the election
/// timeouts are reckoned from ([`Timing`]), as the Primary Replica's Node may still run it.
fn probe_within(replica: &Replica) -> Duration {
    let interval = replica.raft().config().election_timeout_min / 3;
    GET_WITHIN.max(Duration::from_millis(2 * interval))
}

/// Asks Shard `network.shard`'s Primary Replica for a Confirmation for `replica`, this Node's
/// Replica of it, every `rule.interval` until the Replica stops (design section 6, step 1): the
/// Replica itself if it knows itself the Primary Replica, else the one it knows, over the Node
/// transport. Each Confirmation is kept, aged from its asking, and mapped to a Seq once the
/// Replica applied through it; the metrics of the Replica's freshness are set at each.
///
/// Every Replica probes, searched lately or not, each Shard on its own: a Replica not probed
/// holds no Confirmation, so the first search to reach it after a quiet spell would wait for a
/// probe or be passed over as not fresh. The cost, measured on one host of 4 Nodes at 500
/// Shards a Node and a 1 s heartbeat (`docs/performance/replication-measures.md` section 9):
/// probing every 1 s rather than every 5 s took a Data Replica's Node 3.0 to 4.3 points more of
/// a core (55.69 to 56.70 % against 52.41 to 52.66 %) and the host's loopback 606 KB/s more
/// (1,614.8 against 1,008.6), about 500 bytes for each probe and its answer, as 3 of each
/// Shard's 4 Replicas probe over the transport.
///
/// Each tick also keeps the Replica's readiness as a hint in `hints`, under this Node `node`,
/// and sends it with the probe; the Primary Replica's answer brings back the hints its Node
/// holds of the Shard's Replicas (thoth-ng-5eyq.26.3). Measured the same way against the build
/// before them (`hints-cost.sh`, the same section): no CPU or context switches the runs tell
/// apart from the host's drift, and the loopback 476 KB/s more (2,117.2 against 1,640.9, 29 %),
/// about 320 bytes for each probe and its answer.
///
/// And it tells in `returning` once the Replica has caught up with its group, or halted
/// ([`Groups::returning`]).
async fn probe(
    replica: Weak<Replica>,
    network: Network,
    rule: FreshnessRule,
    (node, hints): (Uuid, Arc<Hints>),
    returning: Arc<Mutex<HashMap<ShardIdentity, Returning>>>,
) {
    let gauges = Gauges::of(network.shard);
    let Gauges {
        age,
        committed_applied,
        applied_indexed,
        applied_visible,
    } = &gauges;
    // The first probe at a moment drawn within the interval, so that the Replicas of a Node
    // that starts do not all probe at once.
    let first = rule.interval.mul_f64((seed() % 1_000) as f64 / 1_000.0);
    let mut every = tokio::time::interval_at(tokio::time::Instant::now() + first, rule.interval);
    every.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    let done = || {
        if let Some(r @ Returning::Behind(_)) = lock(&returning).get_mut(&network.shard) {
            *r = Returning::Done;
        }
    };
    loop {
        every.tick().await;
        // Held only across its own Read barrier: a Replica stopped lets go of its Shard.
        let (id, generation, primary, own, ready) = {
            let Some(replica) = replica.upgrade() else {
                return;
            };
            let m = replica.raft().metrics().borrow_watched().clone();
            if m.running_state.is_err() {
                // Not one stopped to be reopened.
                if replica.halted().is_some() {
                    done();
                }
                return;
            }
            let shard = replica.shard();
            let generation = shard.as_ref().map_or(0, |s| s.generation());
            let ready = shard.map(|s| Ready::of(&replica, &s));
            if let Some(ready) = &ready {
                hints.heard(network.shard, node, Instant::now(), ready.clone());
            }
            (
                replica.freshness().ask(),
                generation,
                m.current_leader,
                m.id,
                ready,
            )
        };
        let Some(waits) = replica.upgrade().map(|r| probe_within(&r)) else {
            return;
        };
        let position = match primary {
            Some(primary) if primary == own => match replica.upgrade() {
                Some(replica) => replica.confirm(waits).await.ok(),
                None => return,
            },
            Some(primary) => {
                let ready = ready.map(|r| (node, r));
                let asked = GroupMessage::Probe { id, ready };
                let within = waits + Duration::from_millis(500);
                let sent = Instant::now();
                match network.to(primary).call_within(asked, within).await {
                    Ok(ProbeAnswer::Confirmed {
                        id: echoed,
                        term,
                        index,
                        hints: heard,
                    }) if echoed == id => {
                        hints.heard_all(network.shard, sent, heard);
                        Some(EntryId {
                            primary_term: term,
                            index,
                        })
                    }
                    Ok(ProbeAnswer::Refused { hints: heard, .. }) => {
                        hints.heard_all(network.shard, sent, heard);
                        None
                    }
                    _ => None,
                }
            }
            None => None,
        };
        let Some(replica) = replica.upgrade() else {
            return;
        };
        if let Some(position) = position {
            let within = rule.bound.saturating_sub(rule.margin);
            if replica
                .freshness()
                .answered(id, position, generation, within)
            {
                // Mapped as soon as applied through, to the Seq of a prefix little past it.
                let through = |m: &openraft::RaftMetrics<Types>| {
                    m.last_applied.as_ref().map(group::entry_id) >= Some(position)
                };
                let wait = replica.raft().wait(Some(rule.interval));
                let _ = wait
                    .metrics(through, "applied through a Confirmation")
                    .await;
            }
        }
        let Some(shard) = replica.shard() else {
            continue;
        };
        let applied = shard.applied();
        let (freshness, generation) = (replica.freshness(), shard.generation());
        freshness.map(applied, generation);
        // Whatever its view covers: its group needs what it applied.
        if (freshness.check(applied, generation, u64::MAX, waits)).is_ok() {
            done();
        }
        let committed =
            (replica.raft().metrics().borrow_watched().local_committed).map_or(0, |c| c.index);
        let (applied_index, applied_seq) = applied
            .map(|a| (a.entry.map_or(0, |e| e.index), a.seq))
            .unwrap_or_default();
        let pin = shard.pin();
        let m = pin.manifest();
        let (indexed, visible) = (m.segment_coverage(), m.derived_checkpoints.visibility_seq);
        let held = replica.freshness().age();
        age.set(held.map_or(f64::INFINITY, |a| a.as_secs_f64()));
        committed_applied.set(committed.saturating_sub(applied_index) as f64);
        applied_indexed.set(applied_seq.saturating_sub(indexed) as f64);
        applied_visible.set(applied_seq.saturating_sub(visible) as f64);
    }
}

/// The metrics of a Replica's freshness, set by its probe task, and reset when that ends, as its
/// Replica stopped: no Confirmation held (`+Inf`), and no lag.
struct Gauges {
    age: metrics::Gauge,
    committed_applied: metrics::Gauge,
    applied_indexed: metrics::Gauge,
    applied_visible: metrics::Gauge,
}

impl Gauges {
    fn of(identity: ShardIdentity) -> Self {
        let labels = labels(identity);
        Self {
            age: metrics::gauge!(CONFIRMATION_AGE, &labels),
            committed_applied: metrics::gauge!(COMMITTED_APPLIED_LAG, &labels),
            applied_indexed: metrics::gauge!(APPLIED_INDEXED_LAG, &labels),
            applied_visible: metrics::gauge!(APPLIED_VISIBLE_LAG, &labels),
        }
    }
}

impl Drop for Gauges {
    fn drop(&mut self) {
        self.age.set(f64::INFINITY);
        for lag in [
            &self.committed_applied,
            &self.applied_indexed,
            &self.applied_visible,
        ] {
            lag.set(0.0);
        }
    }
}

/// A probe served here for the Replica numbered `.1` of Shard `.0` ([`GroupMessage::Probe`]),
/// among those in flight `.0`, until it is answered or its Node stops.
struct Probing(
    Arc<Mutex<HashSet<(ShardIdentity, u64)>>>,
    (ShardIdentity, u64),
);

impl Probing {
    /// The one probe in flight here for `of`, unless one is already.
    fn of(
        probing: &Arc<Mutex<HashSet<(ShardIdentity, u64)>>>,
        of: (ShardIdentity, u64),
    ) -> Option<Self> {
        // Made only once the lock is let go, and only if inserted: dropped, it locks again.
        let inserted = lock(probing).insert(of);
        inserted.then(|| Self(Arc::clone(probing), of))
    }
}

impl Drop for Probing {
    fn drop(&mut self) {
        lock(&self.0).remove(&self.1);
    }
}

fn lock<T>(m: &Mutex<T>) -> MutexGuard<'_, T> {
    m.lock().unwrap_or_else(|p| p.into_inner())
}

/// Lists Shard `identity` in `list`, the Shards not open, for `why`, and whether as its state is
/// lost here, its Collection named as `catalog` holds it: its Replica did not start.
fn not_open(
    list: &Mutex<Vec<NotOpen>>,
    catalog: &Weak<CatalogStore>,
    identity: ShardIdentity,
    (why, lost): (String, bool),
) {
    crate::host::shard_open_gauge(identity).set(0.0);
    let catalog = catalog.upgrade().map(|c| c.snapshot());
    let located = catalog
        .as_deref()
        .and_then(|c| crate::coordinator::locate(c, identity));
    lock(list).push(NotOpen {
        collection: located.map(|(c, _)| c.name.clone()).unwrap_or_default(),
        collection_id: Uuid::from_u128(identity.collection_id),
        shard: identity.shard_id,
        cause: why,
        lost,
    });
}

/// The Replication WAL directory of the replicated Shard kept at `placement`, made, and made
/// durable, before its Engine Shard first opens there (`docs`): so one whose Replica lost its
/// state while its Node was down ([`lost_state`]), and with it what it voted and acknowledged,
/// does not start, never voting or initializing a group again from nothing: refused, saying
/// why. Its Node rebuilds such a Replica where its group takes it back (`ShardRange::rebuilds`,
/// `coordinator::search_only`), and opens nothing of it meanwhile; one its group cannot take back
/// is listed not open. A Replica that ran before selection records were written has none, and is
/// told lost only by its `docs` or its keyspaces: no migration on this prototype branch.
pub(crate) fn wal_dir(fs: &dyn Fs, placement: &Placement) -> Result<PathBuf, String> {
    if let Some(why) = lost_state(fs, placement)? {
        return Err(why);
    }
    let (root, wal) = (&placement.root, placement.root.join("wal"));
    if listed(fs, root)?.iter().any(|n| n == "wal") {
        return Ok(wal);
    }
    let made = (fs.create_dir_all(&wal)).and_then(|()| {
        // Each directory made, durable in its parent, up to `collections`.
        root.ancestors()
            .take(3)
            .try_for_each(|dir| fs.sync_dir(dir))
    });
    made.map_err(|e| format!("making its Replication WAL: {e}"))?;
    Ok(wal)
}

/// The names in the Shard directory `root`; none if it is not there.
fn listed(fs: &dyn Fs, root: &Path) -> Result<Vec<String>, String> {
    match fs.list(root) {
        Ok(names) => Ok(names),
        Err(thoth_engine::fs::FsError::Io(e)) if e.kind() == std::io::ErrorKind::NotFound => {
            Ok(Vec::new())
        }
        Err(e) => Err(format!("listing its Shard's directory: {e}")),
    }
}

/// Whether this Node `node`'s Replica of Shard `identity`, its state lost, is rebuilt, as its
/// Catalog `catalog` places it ([`ShardRange::rebuilds`]).
fn takes_back(catalog: &Weak<CatalogStore>, identity: ShardIdentity, node: Uuid) -> bool {
    let Some(store) = catalog.upgrade() else {
        return false;
    };
    let catalog = store.snapshot();
    crate::coordinator::locate(&catalog, identity)
        .is_some_and(|(c, at)| c.shards[at].rebuilds(node))
}

/// Why the Replica kept at `placement` lost its state while its Node was down, if it did, as
/// what its Node holds of it says before it opens (INVARIANTS.md RS7):
///
/// - its selection record says it ran here, and its Replication WAL holds no segment
///   (`Placement::lost`);
/// - its Engine Shard opened here, as its `docs` or its keyspaces in its Node's store show,
///   and its Replication WAL is gone;
/// - its Node's store holds no keyspaces of the Replica generation its selection record names,
///   or marks them retired: the store lost, or a removal of its state cut short (a Node that
///   finds its store lost writes the record each Replica placed lacks, `Coordinator::start`);
/// - its selection record does not read, or there is none and it holds several generations, so
///   which one it served is unknown.
///
/// Such a Replica is rebuilt, never opened (`coordinator::search_only`). One whose files say
/// none of this, as one whose selection record alone was lost, opens in the one generation it
/// holds (`Placement::to_open`): its Replication WAL holds what it voted. `Err` where its files do
/// not read.
pub(crate) fn lost_state(fs: &dyn Fs, placement: &Placement) -> Result<Option<String>, String> {
    let reading = |e: std::io::Error| format!("reading its selection record: {e}");
    let selected = match placement.selected() {
        Err(e) if thoth_replication::state_lost(&e) => {
            return Ok(Some(format!("its selection record: {e}")))
        }
        selected => selected.map_err(reading)?,
    };
    let (root, wal) = (&placement.root, placement.root.join("wal"));
    if let Some(why) = placement.lost(&wal).map_err(reading)? {
        return Ok(Some(why));
    }
    let held = listed(fs, root)?;
    let (engine, identity) = (&placement.engine, placement.identity);
    let keyspaces = engine.generations(identity);
    let opened = held.iter().any(|n| n == "docs") || !keyspaces.is_empty();
    if opened && !held.iter().any(|n| n == "wal") {
        return Ok(Some(format!(
            "its Replication WAL is missing ({}), where its Engine Shard opened here: it may have \
             voted or acknowledged entries it no longer holds",
            wal.display()
        )));
    }
    let retired = engine.retired(identity);
    if retired.map_err(|e| format!("reading its Node's store: {e}"))? {
        return Ok(Some(
            "its Node's store marks its keyspaces retired: a removal of its state was cut short"
                .into(),
        ));
    }
    let record = placement.record.display();
    match selected {
        Some(g) if !keyspaces.contains(&g) => Ok(Some(format!(
            "its selection record ({record}) names Replica generation {g}, of which its Node's \
             store holds no keyspaces"
        ))),
        None if placement.to_open().map_err(reading)?.is_none() => Ok(Some(format!(
            "it has no selection record ({record}) and holds Replica generations {:?}: which \
             one it served is unknown",
            placement.held().unwrap_or_default()
        ))),
        _ => Ok(None),
    }
}

/// How long a search's check that a Replica is its Shard's Primary Replica waits for a majority
/// to confirm it once its lease has run out ([`leading`]).
const LEADING_WAIT: Duration = Duration::from_secs(1);

/// How long a get waits for its Read barrier and for its Replica to apply through it, before it
/// is refused for the routing Node to try another Data Replica ([`Replica::get`]).
pub(crate) const GET_WITHIN: Duration = Duration::from_secs(2);

/// `config` with a heartbeat every `timing.heartbeat_ms`, and an election timeout of three to
/// four times `timing.election_ms`, as [`group::config`]'s 3 to 4 s at its 1 s heartbeat.
/// openraft's leader lease, its longest election timeout, follows; so do the step-down margin
/// ([`quorum_lost_after`]) and a probe's wait ([`probe_within`]). Pre-Vote and the rest stay as
/// they are. The timing is the Catalog's heartbeat, 1 s by default (owner, 2026-12-22), or two
/// while a change of it rolls out ([`Catalog::timing`]).
fn beat(config: &openraft::Config, timing: Timing) -> Arc<openraft::Config> {
    let config = openraft::Config {
        heartbeat_interval: timing.heartbeat_ms,
        election_timeout_min: timing.election_ms.saturating_mul(3),
        election_timeout_max: timing.election_ms.saturating_mul(4),
        ..config.clone()
    };
    Arc::new(config.validate().expect("a valid heartbeat"))
}

/// [`beat`], as the first group starts: warns that this Node's own setting, `file`
/// milliseconds, is not the Catalog's heartbeat `set`, which the groups run with.
fn beating_at(
    config: &openraft::Config,
    set: Option<u64>,
    file: u64,
    timing: Timing,
) -> Arc<openraft::Config> {
    if let Some(set) = set.filter(|set| *set != file) {
        tracing::warn!(
            file_ms = file,
            catalog_ms = set,
            "server.replication_heartbeat is not the Catalog's: the Replication groups run with the Catalog's"
        );
    }
    tracing::info!(
        heartbeat_ms = timing.heartbeat_ms,
        election_ms = timing.election_ms,
        "the Replication groups' timing"
    );
    beat(config, timing)
}

/// How long the Node `decide`s on its timing through the Catalog before it falls back on one
/// it has committed: past a Catalog election (1.5 to 3 s) with room, as the Catalog Leader's
/// stop in a rolling restart calls one, where 2 s left a Node restarted under load on the
/// widened timing (thoth-ng-5eyq.83). Its Replicas' opens wait for it, on the groups' runtime;
/// no create, drop or alter does (thoth-ng-5eyq.79).
///
/// shortcut: a Node cut off from the Catalog past this falls back on the widened timing and
/// keeps it until it restarts, as openraft fixes a group's timing at `Raft::new`; move it to the
/// committed timing once that lands, restarting its groups, if a lowered heartbeat must take
/// effect without a restart (thoth-ng-5eyq.83)
const DECIDE_WITHIN: Duration = Duration::from_secs(10);

/// The timing the Node `node`, whose own setting is `file` milliseconds, starts its groups
/// with (replication design section 11). Its own setting where the Catalog (`snapshot`)
/// records no heartbeat, as before. Else the timing [`Catalog::timing`] gives, once committed
/// ([`Change::HeartbeatInUse`]): the Catalog checks it safe with every other Node's committed
/// one, so that no Node runs a timing the others did not reckon with, whatever a report lags;
/// refused, the Node reckons again from the Catalog that refused it. Not committed within
/// `within`, as with no Catalog Leader, the Node runs its timing committed before widened by
/// the one it proposed, which may still commit ([`Timing::hull`]): safe with whatever the
/// others commit against either. One that committed none yet asks on: a group here waits for
/// it. Each ask waits a second at most, so that `overtaken` is seen soon; one that commits late
/// is found in the Catalog at the next. `None` once `overtaken`, as the start that asks is
/// stopped, or with no Catalog, as the Node stops: it decides nothing then.
///
/// shortcut: a proposal that commits after the Node restarted, unseen by its Catalog then, is
/// not reckoned with if that start falls back too; persist the proposals not known committed,
/// if a cut-off Node restarting twice needs it (thoth-ng-5eyq.26).
pub(crate) fn decide(
    node: Uuid,
    file: u64,
    within: Duration,
    snapshot: impl Fn() -> Option<Arc<Catalog>>,
    commit: impl Fn(Change, Duration) -> Result<u64, CatalogError>,
    overtaken: impl Fn() -> bool,
) -> Option<Timing> {
    let mut until = Instant::now() + within;
    let mut refused = None;
    loop {
        // No Catalog: the Node stops, as a stop of the start would.
        let catalog = snapshot().filter(|_| !overtaken())?;
        let proposed = catalog.timing(node, file);
        let reports = catalog.at_least(Level::HEARTBEAT) && catalog.nodes.contains_key(&node);
        if catalog.replication_heartbeat_ms.is_none() || !reports {
            return Some(proposed);
        }
        let own = catalog.heartbeats_in_use.get(&node).copied();
        if own == Some(proposed) {
            return Some(proposed);
        }
        // Refused again as the Catalog stands: no race, so asking again changes nothing.
        let failed = refused == Some(proposed) || {
            let left = until.saturating_duration_since(Instant::now());
            let change = Change::HeartbeatInUse {
                node,
                timing: proposed,
            };
            // A second at a time, so a stop overtakes it soon; one that lands late is found in
            // the Catalog then.
            let attempt = left.clamp(Duration::from_millis(100), Duration::from_secs(1));
            match commit(change, attempt) {
                Ok(_) => return Some(proposed),
                Err(CatalogError::Refused(_)) => {
                    refused = Some(proposed);
                    continue;
                }
                Err(_) => Instant::now() >= until,
            }
        };
        if failed {
            if let Some(own) = own {
                return Some(own.hull(proposed));
            }
            tracing::warn!("no Catalog Leader committed this Node's Replication groups' timing yet: its first group waits for it");
            (until, refused) = (Instant::now() + within, None);
        }
        std::thread::sleep(Duration::from_millis(50));
    }
}

/// How long a Primary Replica of a group configured `config` goes without an answer from a
/// majority before it steps down: three times its longest election timeout,
/// [`group::QUORUM_LOST_AFTER`] at the 1 s heartbeat (replication design section 11, "Losing a
/// quorum").
fn quorum_lost_after(config: &openraft::Config) -> Duration {
    Duration::from_millis(3 * config.election_timeout_max)
}

impl Groups {
    /// The groups of the Node `node`, reaching the others through `transport` at the addresses
    /// its Catalog `catalog` records, their files through `fs`, their ingest budget and Op id
    /// retention from `config`; a Replica that does not start is listed in `not_open`.
    pub fn new(
        node: Uuid,
        fs: Arc<dyn Fs>,
        transport: Arc<dyn Transport>,
        catalog: Weak<CatalogStore>,
        config: &EngineConfig,
        not_open: Arc<Mutex<Vec<NotOpen>>>,
    ) -> Self {
        let (failures, failed) = std::sync::mpsc::channel();
        Self {
            node,
            running: OnceLock::new(),
            left: AtomicBool::new(false),
            failures,
            failed: Mutex::new(Some(failed)),
            unwatched: AtomicBool::new(false),
            fs,
            transport,
            catalog,
            budget: Budget::of(config),
            op_id_retention: config.log.op_id_retention,
            members: Arc::default(),
            not_open,
            lost_wake: Arc::default(),
            rebuilding: Mutex::default(),
            leaving: Mutex::default(),
            handed_over: OnceLock::new(),
            starts: AtomicU64::new(0),
            gates: Mutex::default(),
            opening: Arc::new(tokio::sync::Semaphore::new(OPENING)),
            overtaken: Arc::default(),
            returning: Arc::default(),
            incoming: Mutex::default(),
            waiting: Mutex::default(),
            taken_at_once: TAKEN_AT_ONCE,
            raft: group::config(),
            file: ServerConfig::default().replication_heartbeat,
            timed: Arc::default(),
            chunk_bytes: SNAPSHOT_CHUNK_BYTES,
            log_budget: None,
            routes: Mutex::default(),
            freshness: FreshnessRule::of(&ServerConfig::default()),
            search_avoided: Mutex::default(),
            shut_out: Mutex::default(),
            probing: Arc::default(),
            hints: Arc::default(),
            reporting: Arc::default(),
            engine: config.clone(),
        }
    }

    /// Its searches held to `rule`, where they are held to the default configuration's.
    pub(crate) fn fresh_by(mut self, rule: FreshnessRule) -> Self {
        self.freshness = rule;
        self
    }

    /// Its Shard snapshots go in chunks of `chunk_bytes`, where they go in chunks of
    /// [`SNAPSHOT_CHUNK_BYTES`]: tests only, so a small Shard's snapshot goes in many.
    pub(crate) fn chunked(mut self, chunk_bytes: Option<usize>) -> Self {
        self.chunk_bytes = chunk_bytes.unwrap_or(self.chunk_bytes);
        self
    }

    /// It takes `taken` Shard snapshots at once, where it takes [`TAKEN_AT_ONCE`]: tests only, so
    /// that few Shards make some wait.
    pub(crate) fn taking_at_once(mut self, taken: Option<usize>) -> Self {
        self.taken_at_once = taken.unwrap_or(self.taken_at_once);
        self
    }

    /// Its Replication WALs are kept within `budget` ([`log_budget::keep`]), where they keep what
    /// `group::config` says.
    pub(crate) fn within(mut self, budget: LogBudget) -> Self {
        self.log_budget = Some(budget);
        self
    }

    /// Its groups snapshot every `every` entries, the `keep` before each kept, where
    /// `group::config` keeps `group::ENTRIES_KEPT`: tests only, so a Replica falls behind the retained
    /// Replication WAL in a few hundred writes.
    pub(crate) fn retaining(mut self, retention: Option<(u64, u64)>) -> Self {
        if let Some((every, keep)) = retention {
            let mut config = (*self.raft).clone();
            config.snapshot_policy = openraft::SnapshotPolicy::LogsSinceLast(every);
            config.max_in_snapshot_log_to_keep = keep;
            self.raft = Arc::new(config.validate().expect("a valid retention"));
        }
        self
    }

    /// Its Node's own setting is `heartbeat` (`server.replication_heartbeat`), where it is the
    /// default's, 1 s: its groups run with it only while the Catalog records no heartbeat
    /// ([`Self::config`]).
    pub(crate) fn beating(mut self, heartbeat: Duration) -> Self {
        self.file = heartbeat;
        self
    }

    /// Tests only: [`Self::decision`], made now. Blocking.
    #[cfg(test)]
    pub(crate) fn decided(&self) -> Arc<openraft::Config> {
        (self.decision())(&|| false).expect("a decision nothing overtakes")
    }

    /// Tests only: this Node's Replica of Shard `identity` is starting, so it names no Primary
    /// Replica yet ([`Self::replica`]).
    #[cfg(test)]
    pub(crate) fn starting(&self, identity: ShardIdentity) {
        // Start 0 over no Shard; under id 0, which no Replica's id in its group is.
        let (start, id) = (0, 0);
        lock(&self.members).insert(identity, Member::Starting(start, Weak::new(), id, 0));
    }

    /// The configuration every group of this Node runs with, [`beat`] at the timing [`decide`]
    /// gives as the first opens, kept until the Node restarts, as openraft takes it at
    /// `Raft::new`: `None` once `overtaken`, the open's start stopped, deciding nothing then.
    /// One decides at a time; the others take its decision. Only a Replica's open decides it,
    /// on the groups' runtime, never the reconcile thread or under the Coordinator's `changes`,
    /// as a Node that committed no timing waits for a Catalog Leader (thoth-ng-5eyq.79); a
    /// search's or a route's wait reads [`Self::config`]. Blocking.
    fn decision(
        &self,
    ) -> impl FnOnce(&dyn Fn() -> bool) -> Option<Arc<openraft::Config>> + Send + 'static {
        let (node, file) = (self.node, self.file.as_millis() as u64);
        let (catalog, raft) = (self.catalog.clone(), Arc::clone(&self.raft));
        let timed = Arc::clone(&self.timed);
        move |overtaken| {
            // Behind another's decision, as stoppable as its own.
            let _one = loop {
                if let Some((_, config)) = timed.decided.get() {
                    return Some(Arc::clone(config));
                }
                if overtaken() {
                    return None;
                }
                match timed.deciding.try_lock() {
                    Ok(one) => break one,
                    Err(std::sync::TryLockError::Poisoned(one)) => break one.into_inner(),
                    Err(std::sync::TryLockError::WouldBlock) => {
                        std::thread::sleep(Duration::from_millis(50))
                    }
                }
            };
            if let Some((_, config)) = timed.decided.get() {
                return Some(Arc::clone(config));
            }
            let snapshot = || catalog.upgrade().map(|c| c.snapshot());
            let commit = |change, within| match catalog.upgrade() {
                Some(store) => store.commit_within(change, within),
                None => Err(CatalogError::Unavailable("the Node stops".into())),
            };
            let timing = decide(node, file, DECIDE_WITHIN, snapshot, commit, overtaken)?;
            let set = snapshot().and_then(|c| c.replication_heartbeat_ms);
            let decided = (timing, beating_at(&raft, set, file, timing));
            Some(Arc::clone(&timed.decided.get_or_init(|| decided).1))
        }
    }

    /// The configuration this Node's groups run with once one started ([`Self::decision`]);
    /// before, the one [`Catalog::timing`] gives now, decided by nothing.
    pub(crate) fn config(&self) -> Arc<openraft::Config> {
        if let Some((_, config)) = self.timed.decided.get() {
            return Arc::clone(config);
        }
        let catalog = self.catalog.upgrade().map(|c| c.snapshot());
        let file = self.file.as_millis() as u64;
        let timing = catalog.map_or(Timing::of(file), |c| c.timing(self.node, file));
        beat(&self.raft, timing)
    }

    /// The timing this Node's groups run with, once one started ([`Self::decision`]): a Node of
    /// one-copy Collections only has none, so its Catalog changes as before.
    pub(crate) fn timing(&self) -> Option<Timing> {
        self.timed.decided.get().map(|(timing, _)| *timing)
    }

    /// Whether a Replica here starts with no timing decided yet: [`Self::timing`] may come after
    /// the reconcile that started it.
    pub(crate) fn deciding(&self) -> bool {
        let starting = |m: &Member| matches!(m, Member::Starting(..));
        self.timing().is_none() && lock(&self.members).values().any(starting)
    }

    /// The Shards whose Replica here had a Replication WAL as this Node started and its group
    /// cannot yet count on, so that another Data Replica stopped now would hold up its writes:
    ///
    /// - those with it still to read back: until a Replica has, whole, about 1 s a GB from a fast
    ///   disk, it acknowledges nothing and does not vote (thoth-ng-5eyq.130);
    /// - then those of Data Replicas behind their group, which a majority without the other waits
    ///   for (thoth-ng-5eyq.134): until one applied through a Confirmation asked for no longer ago
    ///   than a probe may take ([`probe_within`]), and for [`CATCH_UP_WITHIN`] at most, warned of
    ///   once. Not one its Primary Replica has a Shard snapshot for, as a Node is ready while a
    ///   Replica of its is rebuilt, nor one that halted, as it is then too.
    ///
    /// One new here is in neither, nor one that ran and is reopened, as when promoted in place:
    /// neither makes a Node that was ready unready.
    pub(crate) fn returning(&self) -> (HashSet<ShardIdentity>, HashSet<ShardIdentity>) {
        let mut returning = lock(&self.returning);
        let reading = |r: &Returning| *r == Returning::Reading;
        let since = |r: &Returning| match r {
            Returning::Behind(since) => Some(*since),
            _ => None,
        };
        let last = returning.values().filter_map(since).max();
        let late = last.is_some_and(|last| last.elapsed() >= CATCH_UP_WITHIN);
        if late && !returning.values().any(reading) {
            let mut behind = Vec::new();
            for (identity, r) in returning.iter_mut().filter(|(_, r)| since(r).is_some()) {
                behind.push(identity.label());
                *r = Returning::Done;
            }
            let (count, shards) = (behind.len(), behind[..behind.len().min(10)].join(", "));
            tracing::warn!(count, shards, within = ?CATCH_UP_WITHIN, "this Node's Replicas of these Shards, the first 10 named, have not caught up with their groups: it is ready without them, and a Node stopped next may hold up their writes");
        }
        let of = |is: &dyn Fn(&Returning) -> bool| {
            let those = returning.iter().filter(|(_, r)| is(r));
            those.map(|(identity, _)| *identity).collect()
        };
        (of(&reading), of(&|r| since(r).is_some()))
    }

    /// This Node's id, its Replicas' id in their groups.
    pub(crate) fn node(&self) -> Uuid {
        self.node
    }

    /// The messages of this Node's Replica of Shard `shard` to the others of its group, under
    /// Shard incarnation `shard_incarnation`.
    fn network(&self, shard: ShardIdentity, shard_incarnation: u64) -> Network {
        Network {
            shard,
            transport: Arc::clone(&self.transport),
            catalog: self.catalog.clone(),
            chunk_bytes: self.chunk_bytes,
            shard_incarnation,
            cut: Arc::default(),
        }
    }

    /// Whether this Node is at [`Level::REPLICATION`] or above, where a planned stop asks each
    /// Data Replica whether it takes the role before handing it over ([`leave`]).
    fn at_replication_level(&self) -> bool {
        (self.catalog.upgrade()).is_some_and(|c| c.snapshot().at_least(Level::REPLICATION))
    }

    /// Why this Node takes no hand-over of a Primary Replica's role, once its planned stop began
    /// ([`Self::leave_all`]): so two Nodes stopping at once never hand the role to each other
    /// (thoth-ng-5eyq.26.14). Below [`Level::REPLICATION`] it takes one as before.
    fn refuses_hand_over(&self) -> Option<String> {
        let leaving = self.left.load(Ordering::SeqCst) && self.at_replication_level();
        leaving.then(|| format!("Node {} is leaving: it takes no hand-over", self.node))
    }

    /// The end of the channel each Replica's watch tells of its group stopped by its storage or
    /// a panic ([`watch`]), for the Coordinator to stop the Node: once, `None` after.
    pub(crate) fn failures(&self) -> Option<std::sync::mpsc::Receiver<(ShardIdentity, String)>> {
        lock(&self.failed).take()
    }

    /// Tests only: the Replicas started from now on run no watch ([`watch`]), so only a call
    /// finds a group failed ([`Self::failed_here`]).
    #[doc(hidden)]
    pub fn hold_watch(&self) {
        self.unwatched.store(true, Ordering::SeqCst);
    }

    /// The runtime and syncer of the groups, made at the first call.
    fn running(&self) -> std::io::Result<&Running> {
        if let Some(running) = self.running.get() {
            return Ok(running);
        }
        let runtime = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .thread_name("thoth-replication")
            .enable_all()
            .build()?;
        // A Replica whose disk holds its sync holds one thread: the others sync the other groups.
        let syncer = Syncer::new(4)?;
        if let Some(budget) = self.log_budget.clone() {
            let (fs, members) = (Arc::clone(&self.fs), Arc::downgrade(&self.members));
            let replicas = move || members.upgrade().map(|m| running_in(&m));
            runtime.spawn(log_budget::keep(budget, fs, self.catalog.clone(), replicas));
        }
        // Only the reconcile starts groups, one at a time: no other start makes one meanwhile.
        let _ = self.running.set(Running { runtime, syncer });
        Ok(self.running.get().expect("set above"))
    }

    /// Starts this Node's Replica of the replicated Shard `identity`, `id` in its group (this
    /// Node's id for a Data Replica, its Replica incarnation for a Search-only Replica), open as
    /// `shard`, kept at `placement`, its Replication WAL in `wal`, in the group of the Data
    /// Replicas on `voters`, `published` called with each Replica generation it installs, unless
    /// it runs or is starting already. Returns at once: the Replica opens on the groups'
    /// runtime, its group's timing decided there first ([`Self::decision`]), and the group is
    /// initialized there with `voters` if this Node is the one of them
    /// that [`initializes`] it and the Replica holds no group yet; a Search-only Replica never
    /// initializes one, and waits for its Primary Replica to add it ([`keep_membership`]). A
    /// Replica that does not open is logged and listed among the Shards not open, so its Node is
    /// not ready and serves no call until it is restarted, as for a Shard that did not open; it
    /// refuses its Shard's ops from other Nodes, which ask the next Data Replica. One that does
    /// not open as its state is lost (`thoth_replication::state_lost`: its Replication WAL or its
    /// selection record damaged, or no Applied position), not as its disk failed, is not listed
    /// where its group takes it back (`ShardRange::rebuilds`): its Node rebuilds it, waking the
    /// look at its Replicas ([`Self::on_lost`]), and stays ready meanwhile.
    ///
    /// Under the Shard incarnation `under` names, its Catalog's, opening as it says where the
    /// Replica holds a lower one ([`Start`], INVARIANTS.md RS12): one named to start its group
    /// anew does so as it opens, and no group of a later Shard incarnation than the first is
    /// initialized. One that holds a higher runs under its own, whatever its Catalog says.
    #[allow(clippy::too_many_arguments)]
    pub fn start(
        &self,
        identity: ShardIdentity,
        id: NodeId,
        shard: Arc<Shard>,
        placement: Placement,
        wal: PathBuf,
        voters: &BTreeSet<Uuid>,
        published: Published,
        under: (u64, Start),
    ) {
        let start = self.starts.fetch_add(1, Ordering::Relaxed);
        // Its directory is there for a new Replica too, made before its Shard opened, and empty.
        let held = std::fs::read_dir(&wal).is_ok_and(|mut files| files.next().is_some());
        // Of the first start here alone: one that overtakes it has as much to read.
        let first = match held {
            true => Returning::Reading,
            false => Returning::Done,
        };
        lock(&self.returning).entry(identity).or_insert(first);
        {
            let mut members = lock(&self.members);
            if matches!(
                members.get(&identity),
                Some(Member::Starting(..) | Member::Running(_))
            ) {
                return;
            }
            members.insert(
                identity,
                Member::Starting(start, Arc::downgrade(&shard), id, under.0),
            );
        }
        let running = match self.running() {
            Ok(running) => running,
            Err(e) => {
                let why = format!("its runtime did not start: {e}");
                tracing::error!(shard = %identity.label(), why, "the Replica of a replicated Shard did not start");
                lock(&self.members).insert(identity, Member::Failed);
                // Listed first, so its Node is at no moment ready between the two.
                not_open(&self.not_open, &self.catalog, identity, (why, false));
                lock(&self.returning).insert(identity, Returning::Done);
                return;
            }
        };
        let initialize = under.0 == 0
            && id == self.node.as_u128()
            && initializes(identity, voters) == Some(self.node);
        let voters: BTreeSet<NodeId> = voters.iter().map(Uuid::as_u128).collect();
        let (fs, syncer) = (Arc::clone(&self.fs), running.syncer.clone());
        let mut network = self.network(identity, under.0);
        let options = Options {
            // Decided as it opens.
            raft: Arc::clone(&self.raft),
            seed: seed(),
            budget: self.budget,
            op_id_retention: self.op_id_retention,
            clock: Arc::new(SystemClock),
            freshness_clock: Arc::clone(&self.freshness.clock),
            published: Some(published),
            shard_incarnation: under.0,
            start: under.1,
        };
        let mut prober = self.network(identity, under.0);
        let failures = (!self.unwatched.load(Ordering::SeqCst)).then(|| self.failures.clone());
        let (rule, node, hints) = (self.freshness.clone(), self.node, Arc::clone(&self.hints));
        let (members, gate) = (Arc::clone(&self.members), self.gate(identity));
        let (opening, stops) = (Arc::clone(&self.opening), Arc::clone(&self.overtaken));
        let returning = Arc::clone(&self.returning);
        let (listed, catalog) = (Arc::clone(&self.not_open), self.catalog.clone());
        let (kept, decision, timed) = (
            self.catalog.clone(),
            self.decision(),
            Arc::clone(&self.timed),
        );
        let engine = self.engine.clone();
        // Not held before its gate: a stop overtaking the start lets it go at once.
        let shard = Arc::downgrade(&shard);
        // Why it did not open, and whether as its state is lost.
        let other = |e: String| (e, false);
        let lost = |what: &str, e: std::io::Error| {
            (format!("{what}{e}"), thoth_replication::state_lost(&e))
        };
        let open = move |raft, turn| async move {
            let closed = || other("its Shard closed before it opened".into());
            let shard = shard.upgrade().ok_or_else(closed)?;
            let opened = tokio::task::spawn_blocking(move || {
                // Given back as the read ends, whatever it comes to and whoever still waits for it.
                let _turn = turn;
                LogStore::open(fs, &wal, &syncer, SEGMENT_BYTES)
            });
            let wal = opened.await.map_err(|e| other(e.to_string()))?;
            let mut wal = wal.map_err(|e| lost("its Replication WAL: ", e))?;
            let held = group::held_incarnation(&mut wal, Some(&shard)).await;
            let held = held.map_err(|e| lost("its Replication WAL: ", e))?;
            network.shard_incarnation = held.max(under.0);
            network.cut = Arc::clone(wal.cut());
            let options = Options { raft, ..options };
            let replica = Replica::open(id, Some(shard), placement, wal, network, options).await;
            let replica = replica.map_err(|e| lost("", e))?;
            let raft = replica.raft();
            let held = raft
                .is_initialized()
                .await
                .map_err(|e| other(e.to_string()))?;
            if initialize && !held {
                let initialized = raft.initialize(voters).await;
                initialized.map_err(|e| other(format!("initializing its group: {e}")))?;
            }
            tokio::spawn(replica.step_down(quorum_lost_after(raft.config())));
            Ok::<_, (String, bool)>(replica)
        };
        let lost_wake = Arc::clone(&self.lost_wake);
        running.runtime.spawn(async move {
            let current = move |members: &HashMap<ShardIdentity, Member>| {
                matches!(members.get(&identity), Some(Member::Starting(s, ..)) if *s == start)
            };
            // Its timing first, out of its gate, so a stop does not wait for the Catalog: it
            // overtakes the decision, which decides nothing then.
            let watched = Arc::clone(&members);
            let overtaken = move || !current(&lock(&watched));
            let decided = match timed.decided.get() {
                Some((_, raft)) => Ok(Some(Arc::clone(raft))),
                None => tokio::task::spawn_blocking(move || decision(&overtaken)).await,
            };
            let raft = match decided {
                Ok(Some(raft)) => Ok(raft),
                Ok(None) => return,
                Err(e) => Err((format!("deciding its timing: {e}"), false)),
            };
            // Held until its Replica runs, or, overtaken by a stop, has stopped.
            let _one = gate.lock_owned().await;
            // The last thing waited for: a turn held while it waited for its gate, a stuck stop
            // would keep from every other Shard.
            let mut turn = pin!(opening.acquire_owned());
            let turn = loop {
                // Before the look, so it misses no stop after it.
                let stop = stops.notified();
                // Stopped before it opened: it does not, and lets go of its gate, which its stop
                // waits for, now, not once every start before it had its turn.
                if !current(&lock(&members)) {
                    return;
                }
                tokio::select! {
                    turn = &mut turn => break turn.expect("never closed"),
                    () = stop => {}
                }
            };
            let opened = match raft {
                Ok(raft) => open(raft, turn).await,
                Err(why) => Err(why),
            };
            let stopped = {
                let mut members = lock(&members);
                // Stopped while it opened, and perhaps started again since: it stops at once.
                if !current(&members) {
                    opened.ok()
                } else {
                    let member = match opened {
                        Ok(replica) => {
                            tracing::info!(shard = %identity.label(), "the Replica of a replicated Shard runs");
                            let replica = Arc::new(replica);
                            let weak = Arc::downgrade(&replica);
                            prober.shard_incarnation = replica.shard_incarnation();
                            let behind = Arc::clone(&returning);
                            tokio::spawn(probe(weak, prober, rule, (node, hints), behind));
                            let raft = replica.raft().clone();
                            let held = Arc::downgrade(&replica);
                            tokio::spawn(keep_membership(raft, held, identity, kept));
                            let held = Arc::downgrade(&replica);
                            tokio::spawn(resolve_jobs(held, identity, engine));
                            // By a `Weak`: a Replica started again, or stopped while its stop was
                            // cut short, is let go of, and its watch then tells nothing.
                            if let Some(failures) = failures {
                                tokio::spawn(watch(Arc::downgrade(&replica), identity, failures));
                            }
                            Member::Running(replica)
                        }
                        Err((why, true)) if takes_back(&catalog, identity, node) => {
                            tracing::error!(shard = %identity.label(), why, "the Replica of a replicated Shard did not start: its state is lost here, and it is rebuilt");
                            // Read now: the look may have begun since the start.
                            let wake = lock(&lost_wake).as_ref().and_then(std::sync::Weak::upgrade);
                            if let Some(wake) = wake {
                                let _ = wake.try_send(());
                            }
                            Member::Lost(why)
                        }
                        Err((why, lost)) => {
                            tracing::error!(shard = %identity.label(), why, "the Replica of a replicated Shard did not start");
                            not_open(&listed, &catalog, identity, (why, lost));
                            Member::Failed
                        }
                    };
                    // It runs, or is listed as not open or rebuilt. A majority needs no Search-only
                    // Replica.
                    let counts = matches!(member, Member::Running(_)) && id == node.as_u128();
                    if let Some(r) = lock(&returning).get_mut(&identity) {
                        *r = match (counts, *r) {
                            (true, Returning::Reading) => Returning::Behind(Instant::now()),
                            (true, as_it_was) => as_it_was,
                            (false, _) => Returning::Done,
                        };
                    }
                    members.insert(identity, member);
                    None
                }
            };
            if let Some(replica) = stopped {
                replica.shutdown().await;
            }
        });
    }

    /// The running Replica of Shard `identity` here, or why there is none, as a refusal the
    /// routing Node takes up: one starting has no Primary Replica to name yet.
    pub(crate) fn replica(&self, identity: ShardIdentity) -> Result<Arc<Replica>, ApiError> {
        match lock(&self.members).get(&identity) {
            Some(Member::Running(replica)) => Ok(Arc::clone(replica)),
            Some(Member::Starting(..)) => Err(ApiError::NotPrimaryReplica {
                shard: identity,
                from: self.node,
                leader: None,
                term: 0,
                unproposed: true,
            }),
            // Unavailable here, as one not reached: the routing Node asks the next Data
            // Replica. One that did not open is listed among the Shards not open, or rebuilt
            // ([`Self::start`]).
            Some(Member::Failed | Member::Lost(_)) | None => Err(ApiError::ShardUnavailable),
        }
    }

    /// The id in its group of this Node's Replica of Shard `identity`, running or starting, and
    /// the Shard incarnation it runs under: none for one that is neither. A Replica whose Catalog
    /// gives it another id, a Search-only Replica promoted in place, or names a later Shard
    /// incarnation, is reopened so (`coordinator::search_only`).
    pub(crate) fn member(&self, identity: ShardIdentity) -> Option<(NodeId, u64)> {
        match lock(&self.members).get(&identity)? {
            Member::Running(replica) => {
                let id = replica.raft().metrics().borrow_watched().id;
                Some((id, replica.shard_incarnation()))
            }
            Member::Starting(_, _, id, under) => Some((*id, *under)),
            Member::Failed | Member::Lost(_) => None,
        }
    }

    /// Why this Node's Replica of Shard `identity` did not open, if it did not as its state is
    /// lost here ([`Self::start`]): its Node rebuilds it.
    pub(crate) fn lost(&self, identity: ShardIdentity) -> Option<String> {
        match lock(&self.members).get(&identity)? {
            Member::Lost(why) => Some(why.clone()),
            _ => None,
        }
    }

    /// Has a Replica that does not open as its state is lost wake the look at this Node's
    /// Replicas through `wake`, from now on ([`Self::start`]).
    pub(crate) fn on_lost(&self, wake: std::sync::Weak<std::sync::mpsc::SyncSender<()>>) {
        *lock(&self.lost_wake) = Some(wake);
    }

    /// This Node's running Replica of Shard `identity`, for a message to the Replica `to`: its
    /// id in the group, its Node's for a Data Replica, its Replica incarnation for a Search-only
    /// Replica. A message for another Node, or for an incarnation this Node no longer runs, is
    /// refused: such a Replica is fenced, and its Primary Replica takes it for unreachable. So is
    /// one sent under another Shard incarnation than the Replica's, `under`: the group of before
    /// an operator started it anew, and the one after, never hear each other (INVARIANTS.md RS12).
    fn running_replica(
        &self,
        identity: ShardIdentity,
        to: NodeId,
        under: u64,
    ) -> Result<Arc<Replica>, String> {
        let running = match lock(&self.members).get(&identity) {
            Some(Member::Running(replica)) => Some(Arc::clone(replica)),
            _ => None,
        };
        match running {
            Some(replica) if replica.raft().metrics().borrow_watched().id == to => {
                match replica.shard_incarnation() {
                    held if held == under => Ok(replica),
                    held => Err(format!(
                        "Replica {} of Shard {} runs under Shard incarnation {held}, not {under}",
                        Uuid::from_u128(to),
                        identity.label()
                    )),
                }
            }
            _ => Err(format!(
                "no Replica {} of Shard {} runs on Node {}",
                Uuid::from_u128(to),
                identity.label(),
                self.node
            )),
        }
    }

    /// Whether the Catalog records that `node` left the cluster, removed or named lost by a
    /// recovery, and names it no Data Replica of Shard `shard`. Nothing it sends under its vote is
    /// taken: that recovery may have taken the Catalog back past a start anew of its group, whose
    /// Shard incarnation a later start then took again, so nothing else tells its messages from
    /// those of the group of now, whose entries they would undo (INVARIANTS.md RS12,
    /// thoth-ng-5eyq.97). One the Catalog still names is of the group until replaced, and may hold
    /// what the others lack; one it does not know, this Node may be behind.
    fn left(&self, shard: ShardIdentity, node: NodeId) -> bool {
        let Some(catalog) = self.catalog.upgrade().map(|c| c.snapshot()) else {
            return false;
        };
        let node = Uuid::from_u128(node);
        // First: asked of every message, and almost never so.
        catalog.removed.contains(&node)
            && !crate::coordinator::locate(&catalog, shard)
                .is_some_and(|(c, at)| c.shards[at].data_replicas.contains(&node))
    }

    /// Whether this Node takes Shard snapshot transfer `transfer` to `replica`, its Replica of Shard
    /// `shard`, asked under `vote`, now: it is begun then, unless that vote is behind the Replica's
    /// own, as a sender that is no longer its Primary Replica imports nothing. It takes
    /// [`TAKEN_AT_ONCE`], twice as many with those that come slowly; the others wait, each in
    /// its place ([`Waiting::place`]), which a Shard keeps as its Primary Replica changes.
    ///
    /// Any other transfer to the Shard is given up, its sender having begun this one or lost its
    /// role. This one waits until nothing of that one is left, as the disk holds one import of a
    /// Shard at a time: where it holds a write for good, the sender so captures no other meanwhile.
    fn takes_snapshot(
        &self,
        shard: ShardIdentity,
        replica: &Arc<Replica>,
        transfer: u64,
        vote: VoteOf<Types>,
    ) -> Result<Turn, String> {
        let (own, id) = {
            let m = replica.raft().metrics();
            let m = m.borrow_watched();
            (m.vote, m.id)
        };
        if vote < own {
            return Err(format!(
                "transfer {transfer} under vote {vote}, behind this Replica's {own}"
            ));
        }
        let now = Instant::now();
        let mut incoming = lock(&self.incoming);
        let mut waiting = lock(&self.waiting);
        // Its stop takes it out of the members, then forgets both: none begins or waits after.
        match lock(&self.members).get(&shard) {
            Some(Member::Running(running)) if Arc::ptr_eq(running, replica) => {}
            _ => return Err("the receiving Replica stopped".to_owned()),
        }
        lock(&self.returning).insert(shard, Returning::Done);
        let mut blocked = false;
        if let Some(before) = incoming.get_mut(&shard) {
            if before.transfer == transfer && before.under_way(now) {
                before.heard = now;
                return Ok(Turn::Yours);
            }
            blocked = !before.given_up();
        }
        waiting.retain(|_, w| now < w.until);
        let first_asked = (id != self.node.as_u128(), now);
        let place = waiting.get(&shard).map_or(first_asked, |w| w.place);
        let ahead = (waiting.values().filter(|w| !w.blocked && w.place < place)).count();
        let under_way = incoming.values().filter(|i| i.under_way(now));
        let (slow, fast): (Vec<_>, Vec<_>) = under_way.partition(|i| i.slow(now));
        let free = (self.taken_at_once.saturating_sub(fast.len()))
            .min((2 * self.taken_at_once).saturating_sub(fast.len() + slow.len()));
        if blocked || ahead >= free {
            let again = turn_again(ahead);
            let until = now + again + TURN_ASKED_WITHIN;
            let waits = Waiting {
                place,
                until,
                blocked,
            };
            waiting.insert(shard, waits);
            return Ok(Turn::Wait {
                ahead: ahead as u64,
                again_ms: again.as_millis() as u64,
            });
        }
        waiting.remove(&shard);
        let begun = Transfer::Next(0, Box::new(replica.receive_snapshot()));
        let begun = Incoming {
            transfer,
            replica: Arc::downgrade(replica),
            began: now,
            bytes: 0,
            heard: now,
            state: Arc::new(tokio::sync::Mutex::new(begun)),
        };
        incoming.insert(shard, begun);
        Ok(Turn::Yours)
    }

    /// What a chunk of `bytes`, or the end, of Shard snapshot transfer `transfer` to `replica`, this
    /// Node's Replica of Shard `shard`, is taken with. It must be of the transfer begun
    /// ([`Self::takes_snapshot`]), to this Replica: one started again meanwhile lost what it
    /// imported.
    fn taking(
        &self,
        shard: ShardIdentity,
        replica: &Arc<Replica>,
        transfer: u64,
        bytes: usize,
    ) -> Result<Taking, String> {
        let running = self.running.get().ok_or("no group runs here")?;
        let mut incoming = lock(&self.incoming);
        let ours = |i: &&mut Incoming| {
            i.transfer == transfer && std::ptr::eq(i.replica.as_ptr(), Arc::as_ptr(replica))
        };
        let Some(i) = incoming.get_mut(&shard).filter(ours) else {
            return Err(format!("transfer {transfer}, not begun here"));
        };
        i.heard = Instant::now();
        i.bytes += bytes as u64;
        Ok(Taking {
            replica: Arc::downgrade(replica),
            on: running.runtime.handle().clone(),
            state: Arc::clone(&i.state),
        })
    }

    /// The Node the next op of replicated Shard `identity`, of the Data Replicas `replicas`,
    /// goes to: the Primary Replica its own Replica knows at a later Raft term than the route
    /// last heard of ([`Self::refused`]), else that route, else the one its own Replica knows,
    /// else its own Replica, else the lowest Data Replica (replication design section 9). So a
    /// route to a Primary Replica deposed, as one hung, is left once this Node's Replica hears
    /// of the next (thoth-ng-5eyq.55). A hint only: the Replica there checks it is the Primary
    /// Replica, by its lease or a Read barrier, never by openraft's metrics (thoth-ng-5eyq.28).
    /// With the latest Raft term at which this Node knows a Primary Replica: its Replica's, if
    /// it names one, or the route's.
    pub(crate) fn route(&self, identity: ShardIdentity, replicas: &BTreeSet<Uuid>) -> (Uuid, u64) {
        self.route_by(identity, replicas, self.known(identity))
    }

    /// [`Self::route`], this Node's Replica at term `term` naming `known` Primary Replica.
    fn route_by(
        &self,
        identity: ShardIdentity,
        replicas: &BTreeSet<Uuid>,
        (term, known): (u64, Option<Uuid>),
    ) -> (Uuid, u64) {
        let heard = lock(&self.routes).get(&identity).copied();
        let later = known.filter(|_| heard.is_none_or(|(at, _)| term > at));
        let to = [later, heard.map(|(_, node)| node), known, Some(self.node)]
            .into_iter()
            .flatten()
            .find(|n| replicas.contains(n))
            .or_else(|| replicas.first().copied())
            .unwrap_or(self.node);
        let named = known.map_or(0, |_| term);
        (to, heard.map_or(0, |(at, _)| at).max(named))
    }

    /// Whether a call of an op of replicated Shard `identity` to `to`, sent `waited` ago with the
    /// route at term `sent` ([`Self::route`]), is given up (thoth-ng-5eyq.55): at once once the
    /// route goes to a Primary Replica of a later term, as when this Node's Replica hears of the
    /// next; after a heartbeat once this Node's Replica names another Primary Replica at a term
    /// no earlier than the route's, as `to` then is not one, and a Data Replica that is not
    /// refuses at once: so a route moved on from a Primary Replica that did not serve, onto one
    /// hung, holds no op to the attempt's end. Another op's refusal at the same term, moving
    /// the route, gives up no call. A Node holding no running Replica of the Shard, which hears
    /// of no Primary Replica but by a refusal, gives up a call once it waited an election
    /// timeout, the longest, so the next Data Replica it asks names the next Primary Replica
    /// once elected (thoth-ng-5eyq.26.3: before, a call to one hung waited out the attempt);
    /// only while `elect`, which this clears, so once an op: a Primary Replica slow, not lost, is
    /// not sent the op again each election timeout. Counted from the end of the time `held` that a
    /// write may wait there for its ingest limits, which a Primary Replica that runs spends too.
    pub(crate) fn given_up(
        &self,
        identity: ShardIdentity,
        replicas: &BTreeSet<Uuid>,
        (to, sent): (Uuid, u64),
        (waited, held): (Duration, Duration),
        elect: &mut bool,
    ) -> bool {
        let known = self.known(identity);
        self.given_up_by(identity, replicas, (to, sent), (waited, held), known, elect)
    }

    /// [`Self::given_up`], this Node's Replica at term `known.0` naming `known.1` Primary Replica.
    fn given_up_by(
        &self,
        identity: ShardIdentity,
        replicas: &BTreeSet<Uuid>,
        (to, sent): (Uuid, u64),
        (waited, held): (Duration, Duration),
        known: (u64, Option<Uuid>),
        elect: &mut bool,
    ) -> bool {
        let (now, seen) = self.route_by(identity, replicas, known);
        let other = known.1.is_some_and(|k| k != to) && known.0 >= sent;
        let config = self.config();
        let heartbeat = Duration::from_millis(config.heartbeat_interval);
        let election = Duration::from_millis(config.election_timeout_max);
        if (seen > sent && now != to) || (other && waited >= heartbeat) {
            return true;
        }
        let timed_out = *elect && known == (0, None) && waited >= election + held;
        *elect &= !timed_out;
        timed_out
    }

    /// The Raft term of this Node's Replica of `identity` and the Primary Replica it knows, by
    /// openraft's metrics: `(0, None)` with none running here, or its Raft stopped.
    fn known(&self, identity: ShardIdentity) -> (u64, Option<Uuid>) {
        let Ok(replica) = self.replica(identity) else {
            return (0, None);
        };
        known_by(&replica.raft().metrics().borrow_watched())
    }

    /// This Node's running Replica of `identity` by openraft's metrics, a hint only: its id in
    /// the group, its Raft term and whether it leads at that term.
    pub(crate) fn standing(&self, identity: ShardIdentity) -> Option<(Uuid, u64, bool)> {
        let replica = self.replica(identity).ok()?;
        let metrics = replica.raft().metrics();
        let m = metrics.borrow_watched();
        let leads = m.current_leader == Some(m.id);
        Some((Uuid::from_u128(m.id), m.current_term, leads))
    }

    /// Proposes `change`, this Node's Replica of `identity` reporting the definitions it holds
    /// `Active` ([`Change::ShardIndexesActive`]), on the groups' runtime, so neither a lease read
    /// nor a Catalog commit waits on the reconcile thread: one per Shard in flight and
    /// [`REPORTS_IN_FLIGHT`] per Node, and after one failed, none until the wait after it is over
    /// ([`InFlight`]). With `primary_term`, it claims to be the Primary Replica at that Raft term,
    /// so only once its lease confirms it is ([`leading`]) and its metrics still show it leading
    /// at that term; dropped otherwise, for the reconcile's next look to make again.
    pub(crate) fn report_indexes(
        &self,
        identity: ShardIdentity,
        primary_term: Option<u64>,
        change: Change,
    ) {
        let (Ok(running), Ok(replica)) = (self.running(), self.replica(identity)) else {
            return;
        };
        let Some(flight) = InFlight::start(&self.reporting, identity) else {
            return;
        };
        let (catalog, node) = (self.catalog.clone(), self.node);
        running.runtime.spawn(async move {
            let leads = |term| {
                let metrics = replica.raft().metrics();
                let m = metrics.borrow_watched();
                m.current_term == term && m.current_leader == Some(m.id)
            };
            let confirmed = match primary_term {
                None => true,
                Some(term) => leading(&replica, identity, node).await.is_ok() && leads(term),
            };
            drop(replica);
            let Some(store) = catalog.upgrade() else {
                return;
            };
            let reported = match confirmed {
                true => report(store, change).await,
                false => Err("its lease did not confirm it the Primary Replica".into()),
            };
            if let (true, Err(why)) = (flight.ended(reported.is_ok()), reported) {
                tracing::warn!(shard = %identity.label(), why, "the definitions this Replica holds Active are not reported yet");
            }
        });
    }

    /// How old a readiness hint may be and still steer a route ([`Hints`]): two probe intervals
    /// and two probe waits ([`probe_within`]), 6 s at the defaults. A hint takes that long at
    /// most to reach a Node holding a Replica while a majority confirms the probes: the
    /// Replica's tick, the next probe of that Node to the Primary Replica and its Read barrier,
    /// then held until the answer to its probe after. An older one is unknown, and the route is
    /// as without it, but a stale round's, taken once the majority may be lost
    /// ([`Self::most_covering`]).
    pub fn hints_within(&self) -> Duration {
        2 * (self.freshness.interval + self.probe_wait())
    }

    /// How long a probe of this Node's waits at most ([`probe_within`]).
    fn probe_wait(&self) -> Duration {
        GET_WITHIN.max(Duration::from_millis(2 * self.config().heartbeat_interval))
    }

    /// The readiness hints this Node holds of replicated Shard `identity`'s Replicas, aged now.
    pub fn readiness(&self, identity: ShardIdentity) -> Vec<Hint> {
        self.hints.of(identity)
    }

    /// Of replicated Shard `identity`'s Replicas `replicas`, those a hint no older than
    /// [`Self::hints_within`] says will not answer a search of `c` that reads `read`, unflagged,
    /// or flagged if it may be answered `stale` ([`Ready::serves`]). Never this Node's own:
    /// asking it costs no call, and its own answer tells more than its hint, a failed Shard among
    /// it, which stops this Node (`Coordinator::failed`).
    fn unready(
        &self,
        identity: ShardIdentity,
        replicas: &BTreeSet<Uuid>,
        (c, read, stale): (&Collection, Read<'_>, bool),
    ) -> BTreeSet<Uuid> {
        let (hinted, rule, now) = (self.hints_within(), &self.freshness, Instant::now());
        let within = (!stale).then(|| rule.bound.saturating_sub(rule.margin));
        self.hints.read(identity, |hints| {
            let unready = |node: &&Uuid| {
                hints.get(*node).is_some_and(|(taken, ready)| {
                    now.saturating_duration_since(*taken) <= hinted
                        && !ready.serves(within, c, read)
                })
            };
            let others = replicas.iter().filter(|n| **n != self.node);
            others.filter(unready).copied().collect()
        })
    }

    /// Of replicated Shard `identity`'s Replicas `replicas`, the one whose last hint says its
    /// view covers the most Seqs: where a search asked stale goes first (INVARIANTS.md RS10).
    /// One whose hint is no older than [`Self::hints_within`] and a probe's wait, 8 s at the
    /// defaults, before any whose is, as a Replica heard of no more, lost or cut off with the
    /// majority, likely does not answer; then this Node's among those covering as much. The wait
    /// more as, the majority lost, the Primary Replica left refuses a probe only once it waited
    /// so, and the hints its answer brings are aged from the probe's asking (thoth-ng-5eyq.100:
    /// before, its own passed for old though it answered every probe, and this Node's Replica
    /// was asked first, however far behind). Seqs are stamped alike on every Replica as it
    /// applies, so they compare across Replicas and generations; a Replica restarted or
    /// installed again since its hint may cover less. None with no hint.
    pub(crate) fn most_covering(
        &self,
        identity: ShardIdentity,
        replicas: &BTreeSet<Uuid>,
    ) -> Option<Uuid> {
        // shortcut: once the Primary Replica cut off from its majority steps down, no Replica
        // knows one to probe, every hint but this Node's own goes stale and a stale round goes to
        // this Node's Replica first; carry hints by another path if stale searches during a long
        // lost majority need the most covering Replica (thoth-ng-5eyq.26).
        let (hinted, now) = (self.hints_within() + self.probe_wait(), Instant::now());
        self.hints.read(identity, |hints| {
            let rank = |(node, (taken, ready)): &(&Uuid, &(Instant, Ready))| {
                let recent = now.saturating_duration_since(*taken) <= hinted;
                (recent, ready.covered, **node == self.node)
            };
            (hints.iter().filter(|(node, _)| replicas.contains(node)))
                .max_by_key(rank)
                .map(|(node, _)| *node)
        })
    }

    /// `nodes`, Nodes of Replicas of replicated Shard `identity`, the one a hint no older than
    /// [`Self::hints_within`] says applied most first, each unhinted after the hinted, in the
    /// order given among those alike.
    pub(crate) fn most_applied(
        &self,
        identity: ShardIdentity,
        nodes: impl Iterator<Item = Uuid>,
    ) -> Vec<Uuid> {
        let (hinted, now) = (self.hints_within(), Instant::now());
        let mut nodes: Vec<Uuid> = nodes.collect();
        self.hints.read(identity, |hints| {
            let applied = |node: &Uuid| {
                let (taken, ready) = hints.get(node)?;
                (now.saturating_duration_since(*taken) <= hinted).then_some(ready.applied)
            };
            nodes.sort_by_key(|n| std::cmp::Reverse(applied(n)));
        });
        nodes
    }

    /// The Node a search round of replicated Shard `identity` goes to, of its Replicas `replicas`
    /// (design section 6): `named`, the one a pagination token names, else this Node's, else
    /// the one `turn` falls on, so that searches spread over them; one refused lately for a
    /// search like this one, which reads `read`, its vector field if any ([`Self::avoid`]), is
    /// passed over while another is not, and so is one a hint says will not answer a search of
    /// `c` that reads `read`, which may be answered `stale` ([`Self::unready`],
    /// thoth-ng-5eyq.26.3: before, a Replica was known not to answer only once it refused a
    /// search), but `named`: a hint trails its Replica by a probe's round or more, and the pages
    /// of one Replica walk one ranking, so it is asked until it refuses. One that refused lately
    /// is not passed over by a round that may be answered `stale`: it refused to answer fresh, or
    /// its caller leaves it out of `replicas` (thoth-ng-5eyq.100: before, `named` was, as this
    /// Node's own, which refused first, was no more). Reads no In-sync set.
    pub(crate) fn search_copy(
        &self,
        identity: ShardIdentity,
        replicas: &BTreeSet<Uuid>,
        named: Option<Uuid>,
        turn: u64,
        (c, read, stale): (&Collection, Read<'_>, bool),
    ) -> Uuid {
        let avoided = match stale {
            true => BTreeSet::new(),
            false => self.avoided(identity, replicas, read.0),
        };
        let mut open: Vec<Uuid> = match replicas.len() == avoided.len() {
            true => replicas.iter().copied().collect(),
            false => replicas.difference(&avoided).copied().collect(),
        };
        let mut unready = self.unready(identity, replicas, (c, read, stale));
        unready.retain(|n| Some(*n) != named);
        if open.iter().any(|n| !unready.contains(n)) {
            open.retain(|n| !unready.contains(n));
        }
        let chosen = [named, Some(self.node)].into_iter().flatten();
        let turned = open
            .get((turn % open.len().max(1) as u64) as usize)
            .copied();
        (chosen.chain(turned))
            .find(|n| open.contains(n))
            .unwrap_or(self.node)
    }

    /// Of replicated Shard `identity`'s Replicas `replicas`, those refused lately for a search
    /// reading vector field `vector`, if any ([`Self::avoid`]).
    pub fn avoided(
        &self,
        identity: ShardIdentity,
        replicas: &BTreeSet<Uuid>,
        vector: Option<u16>,
    ) -> BTreeSet<Uuid> {
        let now = Instant::now();
        let mut avoided = lock(&self.search_avoided);
        avoided.retain(|_, (until, _)| *until > now);
        let refused = |n: Uuid, read| avoided.contains_key(&(identity, n, read));
        (replicas.iter().copied())
            .filter(|n| refused(*n, None) || (vector.is_some() && refused(*n, vector)))
            .collect()
    }

    /// Of replicated Shard `identity`'s Replicas `replicas`, those passed over as not reached
    /// ([`Self::avoid`]), whatever a search reads: a search leaves them out as it turns to asking
    /// stale, where it asks those that refused (thoth-ng-5eyq.103). After a pause it asks each.
    pub(crate) fn unreached(
        &self,
        identity: ShardIdentity,
        replicas: &BTreeSet<Uuid>,
    ) -> BTreeSet<Uuid> {
        let now = Instant::now();
        let avoided = lock(&self.search_avoided);
        let gone = |n: &Uuid| {
            let of = avoided.get(&(identity, *n, None));
            of.is_some_and(|(until, unreached)| *unreached && *until > now)
        };
        replicas.iter().copied().filter(gone).collect()
    }

    /// Node `from`'s Replica of replicated Shard `identity` refused a search round, or was not
    /// `reached`, `None` where that is not known: the next searches go to another for a probe
    /// interval, the soonest it may hold a new Confirmation. Scoped to the refusal's cause: every
    /// search, `vector` `None`, for a Replica not reached or not serving; else only the searches
    /// reading vector field `vector`, if any, as the one refused: a Replica that holds no Codebook
    /// for that field still answers the others. One passed over as not reached stays so until its
    /// interval ends or it answers.
    pub(crate) fn avoid(
        &self,
        identity: ShardIdentity,
        from: Uuid,
        vector: Option<u16>,
        reached: Option<bool>,
    ) {
        let (now, mut avoided) = (Instant::now(), lock(&self.search_avoided));
        let mark = avoided.get_mut(&(identity, from, None));
        match (mark.filter(|(until, gone)| *gone && *until > now), reached) {
            (Some(_), None) => return,
            (Some((_, gone)), Some(true)) => *gone = false,
            _ => {}
        }
        let until = now + self.freshness.interval;
        avoided.insert((identity, from, vector), (until, reached == Some(false)));
    }

    /// Whether `replica`, this Node's Replica of a replicated Shard, hosted as `host`, may answer
    /// an unflagged search through a view covering `view` (design section 6, step 4;
    /// INVARIANTS.md RS9): under a Confirmation asked for within the Freshness bound less the
    /// clock margin, on its own clock, of its Replica generation, whose position it has applied
    /// through, mapped then to a Seq that both the view's Segments and its Visibility generation
    /// cover. The Confirmation's age in milliseconds, unflagged; or refused as not eligible,
    /// saying why, and counted, for the routing Node to ask another Replica. With `stale` (a
    /// search allowing stale results, its Shard none of whose Replicas answered it fresh), a view
    /// that does not qualify answers flagged `failover` instead (INVARIANTS.md RS10), with the
    /// age of the youngest Confirmation it covers, however old, if any ([`Freshness::covered_age`]):
    /// only freshness is waived, every check before the round still holds. The age and whether
    /// the answer is flagged.
    ///
    /// [`Freshness::covered_age`]: thoth_replication::freshness::Freshness::covered_age
    pub(crate) fn fresh(
        &self,
        replica: &Replica,
        host: &ShardHost,
        view: &thoth_engine::search::Freshness,
        stale: bool,
    ) -> Result<(Option<u64>, bool), ApiError> {
        let ms = |a: Duration| a.as_millis() as u64;
        let covered = view.indexed_seq.min(view.visibility_seq);
        match self.check(replica, host, covered) {
            Ok(age) => Ok((Some(ms(age)), false)),
            // A Replica that applied no entry, as one awaiting its Shard snapshot, has no
            // committed view to answer from, stale or not.
            Err(_) if stale && (host.shard.applied()).is_some_and(|a| a.entry.is_some()) => {
                let (shard, freshness) = (&host.shard, replica.freshness());
                let age = freshness.covered_age(shard.applied(), shard.generation(), covered);
                Ok((age.map(ms), true))
            }
            Err(why) => Err(self.not_fresh(host, why)),
        }
    }

    /// Whether `replica`, as [`Self::fresh`] has it, holds a Confirmation within the bound at
    /// all, of its Replica generation: checked before its search's round, so that a Replica that
    /// holds none (restarted, or cut off from its Primary Replica) refuses without the work of a
    /// round, a vector rerank among it. What its view covers is checked after ([`Self::fresh`]).
    pub(crate) fn holds_confirmation(
        &self,
        replica: &Replica,
        host: &ShardHost,
    ) -> Result<(), ApiError> {
        match self.check(replica, host, u64::MAX) {
            Err(why @ Stale::None) => Err(self.not_fresh(host, why)),
            _ => Ok(()),
        }
    }

    /// [`Self::fresh`] for a view covering Seq `covered`.
    fn check(&self, replica: &Replica, host: &ShardHost, covered: u64) -> Result<Duration, Stale> {
        let rule = &self.freshness;
        let within = rule.bound.saturating_sub(rule.margin);
        let shard = &host.shard;
        (replica.freshness()).check(shard.applied(), shard.generation(), covered, within)
    }

    /// A search refused by this Node's Replica of `host`'s Shard as not fresh enough, for `why`:
    /// counted, for the routing Node to ask another Replica.
    fn not_fresh(&self, host: &ShardHost, why: Stale) -> ApiError {
        metrics::counter!(SEARCHES_REFUSED, &labels(host.identity)).increment(1);
        ApiError::NotEligible {
            shard: host.identity,
            from: self.node,
            why: format!(
                "it may not answer within the Freshness bound of {:?}: {why}",
                self.freshness.bound
            ),
        }
    }

    /// Node `from` refused an op of replicated Shard `identity` at Raft term `term`, naming
    /// `leader` as its Primary Replica, or none (it does not know one, did not answer, or holds
    /// no Replica that serves): the next op goes to `leader` if it is one of the Data Replicas
    /// `replicas` and `term` is no earlier than the route's, so that a refusal answered late
    /// never takes the route back to an earlier Primary Replica; else to the Data Replica after
    /// `from`, in id order, unless another op's refusal moved the route already. That move
    /// outranks this Node's Replica naming `from` Primary Replica, until it names one of a
    /// later term ([`Self::route`]); this Node's own Replica, whose lease lapsed, among them.
    pub(crate) fn refused(
        &self,
        identity: ShardIdentity,
        replicas: &BTreeSet<Uuid>,
        refusal: (Uuid, u64),
        leader: Option<Uuid>,
    ) {
        self.refused_by(identity, replicas, refusal, leader, self.known(identity))
    }

    /// [`Self::refused`], this Node's Replica at term `known.0` naming `known.1` Primary Replica.
    fn refused_by(
        &self,
        identity: ShardIdentity,
        replicas: &BTreeSet<Uuid>,
        (from, term): (Uuid, u64),
        leader: Option<Uuid>,
        known: (u64, Option<Uuid>),
    ) {
        let mut routes = lock(&self.routes);
        let heard = routes.get(&identity).copied();
        if let Some(leader) = leader.filter(|l| replicas.contains(l)) {
            if heard.is_none_or(|(at, _)| term >= at) {
                routes.insert(identity, (term, leader));
                return;
            }
            // Of an earlier term, as from a Replica cut off since: nothing to follow, but it is
            // not the Primary Replica either, so a route to it moves on.
        }
        if heard.is_some_and(|(_, node)| node != from) {
            return;
        }
        let after = replicas.range(from..).filter(|n| **n != from);
        if let Some(next) = after.chain(replicas).find(|n| **n != from) {
            // At the term this Node's Replica names `from` at, if it does: the move outranks
            // that Replica's view until it names a Primary Replica of a later term.
            let named = match known {
                (term, Some(l)) if l == from => term,
                _ => 0,
            };
            routes.insert(identity, (heard.map_or(0, |(at, _)| at).max(named), *next));
        }
    }

    /// Forgets the routes and readiness hints of the Shards whose Collection `catalog` holds
    /// active no more, a dropped Collection's, and whether their Replicas had a log to read, and
    /// the hints of Replicas it no longer places; and their gates once no Replica of them is here, starting or
    /// stopping: such a Shard never starts again, as a replicated Collection is only created,
    /// then dropped. Gives up each Shard snapshot in transfer here whose sender gave it up, its
    /// import ending and removing its generation by itself ([`Incoming::idle`]). Run at each
    /// reconcile.
    pub(crate) fn prune(&self, catalog: &Catalog) {
        lock(&self.incoming).retain(|_, i| !i.idle(Instant::now()));
        let held = |identity: &ShardIdentity| crate::coordinator::locate(catalog, *identity);
        lock(&self.routes).retain(|identity, _| held(identity).is_some());
        lock(&self.returning).retain(|identity, r| match held(identity) {
            Some((c, at)) => {
                // Placed elsewhere since, its Replica stopped as it was read back: kept, so one
                // placed here again makes no Node that was ready unready.
                if !c.shards[at].placement.contains(&self.node) {
                    *r = Returning::Done;
                }
                true
            }
            None => false,
        });
        lock(&self.hints.0).retain(|identity, of| match held(identity) {
            Some((c, at)) => {
                let replicas = c.shards[at].replicas();
                of.retain(|node, _| replicas.contains(node));
                true
            }
            None => false,
        });
        let members = lock(&self.members);
        lock(&self.gates).retain(|identity, gate| {
            held(identity).is_some()
                || members.contains_key(identity)
                || Arc::strong_count(gate) > 1
        });
    }

    /// Whether a Primary Replica of Shard `identity`, asked on each Node of `data_replicas` in
    /// turn, confirms past a Read barrier that its group's committed and effective Membership
    /// hold no Replica but those of `kept` ([`GroupMessage::Membership`]), asked under Shard
    /// incarnation `under`, the Catalog's: why not otherwise, as no Data Replica confirmed it, or
    /// one holds another. For a Node whose Replica the Catalog
    /// no longer places, before it reclaims its state
    /// (replication design section 9, "A Replica removed while cut off"). Blocking, for a thread of
    /// its own: it waits on other Nodes, never on the reconcile or under `changes`.
    pub(crate) fn out_of_membership(
        &self,
        identity: ShardIdentity,
        data_replicas: &BTreeSet<Uuid>,
        kept: &BTreeSet<NodeId>,
        under: u64,
    ) -> Result<(), String> {
        let running = self.running().map_err(|e| e.to_string())?;
        let network = self.network(identity, under);
        running.runtime.block_on(async {
            let mut why = Vec::new();
            for node in data_replicas {
                let to = network.to(node.as_u128());
                let asked = to.call_within::<Vec<NodeId>>(GroupMessage::Membership, LEADING_WAIT * 2);
                match asked.await {
                    Ok(held) => match (held.iter()).find(|id| !kept.contains(id)) {
                        None => return Ok(()),
                        Some(other) => why.push(format!(
                            "the Primary Replica on Node {node} holds Replica {} in its group's Membership",
                            Uuid::from_u128(*other)
                        )),
                    },
                    Err(e) => why.push(format!("Node {node}: {e}")),
                }
            }
            Err(why.join("; "))
        })
    }

    /// The Shard incarnation that the Replication WAL of this Node's Replica of Shard `identity`,
    /// kept at `placement`, holds, where that Replica does not run ([`Self::stopped_wal`]).
    pub(crate) fn incarnation_on_disk(
        &self,
        identity: ShardIdentity,
        placement: &Placement,
    ) -> std::io::Result<Option<u64>> {
        self.stopped_wal(identity, placement, async |mut wal| {
            group::held_incarnation(&mut wal, None).await
        })
    }

    /// What this Node's Replica of Shard `identity`, kept at `placement`, holds, where it does not
    /// run ([`Self::stopped_wal`]).
    pub(crate) fn held(
        &self,
        identity: ShardIdentity,
        placement: &Placement,
    ) -> std::io::Result<Option<HeldState>> {
        self.stopped_wal(identity, placement, async |mut wal| {
            group::held(&mut wal, placement.checkpoint()?.as_ref()).await
        })
    }

    /// What `read` reads of the Replication WAL of this Node's Replica of Shard `identity`, kept at
    /// `placement`, where that Replica does not run: none without a Replication WAL. An error of a
    /// state lost ([`thoth_replication::state_lost`]) for one damaged, or where its Replica runs or
    /// opens. Under the Shard's gate, so no open here overlaps it. Blocking.
    fn stopped_wal<T>(
        &self,
        identity: ShardIdentity,
        placement: &Placement,
        read: impl AsyncFnOnce(LogStore<Types>) -> std::io::Result<T>,
    ) -> std::io::Result<Option<T>> {
        let running = self.running()?;
        let wal = placement.root.join("wal");
        let names = listed(&*self.fs, &wal).map_err(std::io::Error::other)?;
        if !names.iter().any(|n| n.ends_with(".segment")) {
            return Ok(None);
        }
        let gate = self.gate(identity);
        running.runtime.block_on(async {
            // Bounded, as an open held on its disk holds the gate: its caller asks again.
            let one = tokio::time::timeout(MEMBERSHIP_WITHIN, gate.lock()).await;
            let _one = one.map_err(std::io::Error::other)?;
            if self.member(identity).is_some() {
                return Err(std::io::Error::other("its Replica opens here"));
            }
            let fs = Arc::clone(&self.fs);
            let wal = LogStore::<Types>::open(fs, &wal, &running.syncer, SEGMENT_BYTES)?;
            read(wal).await.map(Some)
        })
    }

    /// The gate of Shard `identity`'s opens and stops ([`Self::gates`]).
    fn gate(&self, identity: ShardIdentity) -> Arc<tokio::sync::Mutex<()>> {
        Arc::clone(lock(&self.gates).entry(identity).or_default())
    }

    /// Stops this Node's Replica of Shard `identity`, if any, one starting included, and
    /// returns once it no longer holds its Shard. Blocking: waits for its Raft to stop, which
    /// waits on its storage. A start waiting its turn to open ends at once; an open under way ends
    /// first, under the Shard's gate, and finding its start overtaken stops its Replica itself; a
    /// start after this one opens only once this stop has passed the gate, so no two opens of one
    /// Replication WAL overlap: the gate stays, one per Shard, as long as a start may follow. It
    /// waits [`LET_GO_WITHIN`] at most for its Shard to be let go once its Raft stopped.
    pub fn stop(&self, identity: ShardIdentity) {
        self.stop_by(identity, None);
    }

    /// [`Self::stop`], by `by` if given, the planned stop's bound: past it, its Raft may still be
    /// stopping, or its start still opening, which then stops it, and its Shard still held, by
    /// an entry its Engine applies or a call in flight, which closes it once it ends; it stops
    /// all the same. A Shard snapshot it imports gives up at its next record and removes its
    /// generation by itself. A planned stop does not wait for it, as its disk may hold it: what
    /// the process's end leaves of it, marked an import that did not finish, the Replica's next
    /// open removes (INVARIANTS.md RS7). Another stop, whose caller may remove the Replica's
    /// state next, waits [`LET_GO_WITHIN`] at most.
    fn stop_by(&self, identity: ShardIdentity, by: Option<Instant>) {
        // Before its transfer and its place among those waiting for one, as either is only a
        // Replica's among the members ([`Self::takes_snapshot`]).
        let member = lock(&self.members).remove(&identity);
        self.overtaken.notify_waiters();
        lock(&self.waiting).remove(&identity);
        let transfer = match by {
            None => lock(&self.incoming).remove(&identity),
            Some(_) => {
                // Kept until the groups' drop, which a process's end does not wait for either.
                if let Some(transfer) = lock(&self.incoming).get(&identity) {
                    transfer.given_up();
                }
                None
            }
        };
        let (replica, shard) = match member {
            Some(Member::Running(r)) => {
                let shard = r.shard().as_ref().map_or_else(Weak::new, Arc::downgrade);
                (Some(Arc::clone(&r)), shard)
            }
            Some(Member::Starting(_, shard, ..)) => (None, shard),
            Some(Member::Failed | Member::Lost(_)) | None => (None, Weak::new()),
        };
        let Some(running) = self.running.get() else {
            return;
        };
        let gate = self.gate(identity);
        let began = Instant::now();
        let stopping = async {
            let _one = gate.lock().await;
            if let Some(replica) = &replica {
                replica.shutdown().await;
            }
            if let Some(transfer) = &transfer {
                let ended = tokio::time::timeout(LET_GO_WITHIN, transfer.ended());
                if ended.await.is_err() {
                    tracing::warn!(shard = %identity.label(), "a Shard snapshot's import into a stopped Replica waits on its disk: it ends by itself, or the Replica's next open removes what it leaves");
                }
            }
        };
        // Waiting on a runtime may not happen on an async thread: on a thread of its own.
        let stopped = std::thread::scope(|s| {
            let stopped = s.spawn(|| {
                running.runtime.block_on(async {
                    match by {
                        Some(by) => (tokio::time::timeout_at(by.into(), stopping).await).is_ok(),
                        None => {
                            stopping.await;
                            true
                        }
                    }
                })
            });
            stopped
                .join()
                .unwrap_or_else(|p| std::panic::resume_unwind(p))
        });
        let (reopens, by) = (
            by.is_none(),
            by.unwrap_or_else(|| Instant::now() + LET_GO_WITHIN),
        );
        // A Shard snapshot it installs goes on past its Raft's stop: ended, and the Replica
        // generation it put in place closed, by this last handle, before the caller opens the
        // Replica again or removes its state. A planned stop does neither, and its Shard's last
        // handle is its host's: no close runs here.
        while reopens && replica.as_ref().is_some_and(|r| !r.let_go()) && Instant::now() < by {
            std::thread::sleep(Duration::from_millis(10));
        }
        drop(replica);
        let took = began.elapsed();
        if !stopped {
            tracing::warn!(shard = %identity.label(), ?took, "a Replica's Replication group did not stop within the planned stop's bound: its start, or what its Raft was doing, holds it; it stops all the same");
        } else if took > Duration::from_secs(5) {
            tracing::warn!(shard = %identity.label(), ?took, "a Replica's Replication group was slow to stop: its start, or what its Raft was doing, held it");
        }
        // Its state machine's task lets go of the Shard soon after the Raft stops.
        while Weak::strong_count(&shard) > 1 && Instant::now() < by {
            std::thread::sleep(Duration::from_millis(10));
        }
        let held = Weak::strong_count(&shard);
        if held > 1 {
            let waited = began.elapsed();
            tracing::warn!(shard = %identity.label(), held, ?waited, "a stopped Replica's Shard was not let go in time, held by an entry its Engine applies, waiting on its disk, or by a call in flight, which closes it once it ends: it stops all the same");
        }
    }

    /// Begins this Node's planned stop, once: each Replica here stops standing for election,
    /// and each Primary Replica here hands its role to another Data Replica ([`leave`]), all at
    /// once on the groups' runtime, so no group waits out an election timeout. Returns at once:
    /// called as the Node stops serving, the hand-overs run while its calls in flight drain.
    /// From then on this Node takes no hand-over itself ([`Self::refuses_hand_over`]).
    pub fn leave_all(&self) {
        self.left.store(true, Ordering::SeqCst);
        let Some(running) = self.running.get() else {
            return;
        };
        let mut leaving = lock(&self.leaving);
        if leaving.is_none() {
            // A Replica still `Starting` runs no group yet, so holds no role to hand over; one
            // that starts meanwhile stops with the rest, its group electing.
            let replicas = self.running_replicas().into_iter();
            let by = tokio::time::Instant::now() + LEAVE_WITHIN;
            // Below 0.0.4 no Data Replica is asked, as a Node of an earlier release reads no
            // `TakesRole`: each is handed the role as before.
            let ask = self.at_replication_level();
            let leave = |(i, r): (_, Arc<Replica>)| {
                let asking = ask.then(|| self.network(i, r.shard_incarnation()));
                leave(i, r, by, asking)
            };
            let all = futures_util::future::join_all(replicas.map(leave));
            *leaving = Some(running.runtime.spawn(all));
        }
    }

    /// Waits for the hand-overs of the planned stop ([`Self::leave_all`]), begun now if not yet,
    /// to end: within [`LEAVE_WITHIN`] of their start, past which each Replica stops all the
    /// same and its group elects, and by `by`, the planned stop's bound. Blocking.
    pub fn hand_over_by(&self, by: Instant) {
        self.leave_all();
        let leaving = lock(&self.leaving).take();
        if let (Some(running), Some(leaving)) = (self.running.get(), leaving) {
            // Each `leave` ends by its bound; this one stands for them all, should one not. The
            // last Node of a full shutdown, the others gone or leaving, is refused by each at its
            // ask, so it waits out no hand-over (thoth-ng-5eyq.26.14).
            let until = by.min(Instant::now() + LEAVE_WITHIN + Duration::from_secs(1));
            let bounded = async { tokio::time::timeout_at(until.into(), leaving).await };
            // Waiting on a runtime may not happen on an async thread: on a thread of its own.
            let left = std::thread::scope(|s| s.spawn(|| running.runtime.block_on(bounded)).join());
            let left = left.ok().and_then(|l| l.ok()?.ok()).unwrap_or_default();
            let led = left.iter().flatten().count();
            let handed = left.iter().flatten().filter(|h| **h).count();
            tracing::info!(
                led,
                handed,
                "a planned stop handed over the Primary Replicas here"
            );
            let _ = self.handed_over.set((led, handed));
        }
    }

    /// Stops every Replica here ([`Self::stop`]), by `by`, the planned stop's bound, once its
    /// hand-overs ended ([`Self::hand_over_by`]), then calls `stopped` with its Shard on the
    /// same thread, so the Shard's close begins as soon as its own Replica let go of it, not
    /// once the slowest did (thoth-ng-5eyq.68). The Replicas stop together, on 16 threads at
    /// most, each taking the next Replica once it stopped one (`coordinator::on_workers`,
    /// thoth-ng-5eyq.26.13), so a planned stop waits on the slowest one's storage, not on the
    /// sum of theirs (thoth-ng-5eyq.52). Blocking.
    ///
    /// shortcut: a Replica queued behind 16 held on a stalled disk does not begin its stop
    /// within the planned stop's bound, nor its Shard's close; lift it with stops that a stalled
    /// disk does not hold up (thoth-ng-5eyq.26.22)
    pub fn stop_all(&self, by: Instant, stopped: &(dyn Fn(ShardIdentity) + Sync)) {
        let identities: Vec<_> = lock(&self.members).keys().copied().collect();
        crate::coordinator::on_workers(identities, |identity| {
            self.stop_by(identity, Some(by));
            stopped(identity);
        });
    }

    /// Why this Node's Replica of Shard `identity` halted, if it did ([`Replica::halted`]): not
    /// on its storage, so a call that then fails on its Engine, as on a writer a panic applying an
    /// entry failed for good, stops no Node (`Coordinator::failed`, INVARIANTS.md RS2).
    pub(crate) fn halted(&self, identity: ShardIdentity) -> Option<String> {
        self.replica(identity).ok()?.halted().map(str::to_owned)
    }

    /// Whether this Node's Replica of Shard `identity` runs a group stopped by its storage or a
    /// panic ([`failure`]): its Shard failed here. A request may find it before the Replica's
    /// watch does ([`watch`]).
    pub(crate) fn failed_here(&self, identity: ShardIdentity) -> bool {
        match lock(&self.members).get(&identity) {
            Some(Member::Running(replica)) => failure(replica).is_some(),
            _ => false,
        }
    }

    /// Once a planned stop's hand-overs ended ([`Self::hand_over_by`]): the Primary Replicas held
    /// here as they began, and those handed to another Data Replica. What tests read.
    #[doc(hidden)]
    pub fn handed_over(&self) -> Option<(usize, usize)> {
        self.handed_over.get().copied()
    }

    /// The Replicas running here, by Shard: what tests and measures read.
    #[doc(hidden)]
    pub fn running_replicas(&self) -> Vec<(ShardIdentity, Arc<Replica>)> {
        running_in(&self.members)
    }
}

/// The Replicas of `members` that run, by Shard.
fn running_in(
    members: &Mutex<HashMap<ShardIdentity, Member>>,
) -> Vec<(ShardIdentity, Arc<Replica>)> {
    let members = lock(members);
    let running = members.iter().filter_map(|(identity, m)| match m {
        Member::Running(replica) => Some((*identity, Arc::clone(replica))),
        _ => None,
    });
    running.collect()
}

impl Drop for Groups {
    /// Stops every Replica, so nothing writes to the data directory once this returns, but what
    /// its disk holds for longer than [`LET_GO_WITHIN`] once their Rafts stopped: a Shard
    /// snapshot's import, or another task of the groups' runtime, as a Replica generation's
    /// removal.
    fn drop(&mut self) {
        let Some(Running { runtime, syncer }) = self.running.take() else {
            return;
        };
        let replicas: Vec<_> = lock(&self.members)
            .drain()
            .filter_map(|(_, m)| match m {
                Member::Running(replica) => Some(replica),
                _ => None,
            })
            .collect();
        self.overtaken.notify_waiters();
        let transfers = std::mem::take(&mut *lock(&self.incoming));
        // Neither waiting on a runtime nor dropping one may happen on an async thread: on a
        // thread of its own.
        let stopped = std::thread::spawn(move || {
            let by = runtime.block_on(async {
                for replica in &replicas {
                    replica.shutdown().await;
                }
                let by = Instant::now() + LET_GO_WITHIN;
                for transfer in transfers.values() {
                    let _ = tokio::time::timeout_at(by.into(), transfer.ended()).await;
                }
                by
            });
            drop(replicas);
            // Dropped, it would wait without bound for a task its disk holds.
            runtime.shutdown_timeout(by.saturating_duration_since(Instant::now()));
            drop(syncer);
        });
        let _ = stopped.join();
    }
}

/// How long a Replica stopped outside a planned stop, its Collection dropped or its Search-only
/// Replica no longer placed, waits for its Shard to be let go once its Raft stopped
/// ([`Groups::stop`]), on a thread of its own, before it stops all the same. A planned stop
/// waits to its own bound instead ([`Groups::stop_all`]).
const LET_GO_WITHIN: Duration = Duration::from_secs(30);

/// How long a planned stop waits for each Data Replica it hands a Primary Replica's role to
/// ([`leave`]). Taking the role is up to five Replication WAL syncs one after the other, each
/// waited on by its Replica's Raft: the target's of its log through the Primary Replica's last
/// entry and of its vote, a Data Replica's of its grant, the target's of its vote once
/// granted, then this Replica's of that vote, when it hears the role taken; no Engine apply.
/// On a loaded disk each waits for the flush under way and then its own, hundreds of ms: under
/// 1 s on a quiet machine, up to 4.0 s seen on a 16-core Mac at load 10 to 15, where 2 s gave
/// up 13 of 101 hand-overs (thoth-ng-5eyq.75).
const HAND_OVER_WITHIN: Duration = Duration::from_secs(5);

/// How long a planned stop waits for its hand-overs in all ([`Groups::hand_over_by`]): one
/// Data Replica that does not answer, then the next, each for [`HAND_OVER_WITHIN`]. With the
/// second [`Groups::hand_over_by`] adds, 11 s of the close's 20 s (`coordinator::CLOSE_WITHIN`),
/// so the Replicas' stops and the Shards' closes have 9 s at least.
const LEAVE_WITHIN: Duration = Duration::from_secs(10);

/// How long a planned stop waits for a Data Replica's answer to whether it takes the role
/// ([`GroupMessage::TakesRole`]) before it tries the next: an answer from memory, so one not
/// back by then is from a Node gone, hung, or too loaded to take the role in time.
const TAKES_ROLE_WITHIN: Duration = Duration::from_secs(1);

/// Takes `replica`, of Shard `identity`, out of its group's elections, as its Node stops, and
/// if it is the Primary Replica hands its role to another Data Replica, the most caught up
/// first, the next if one does not answer in time ([`Replica::hand_over`]). Within
/// [`HAND_OVER_WITHIN`] for each, and by `by` for all; a hand-over that does not complete is
/// logged, and the Replica stops all the same. Through `asking`, at [`Level::REPLICATION`] and
/// above, each is first asked whether it takes the role, within [`TAKES_ROLE_WITHIN`] and by
/// `by`, and passed over at once unless it does: one whose Node is leaving too, gone or hung
/// (thoth-ng-5eyq.26.14). Whether it handed the role over, if it held it.
async fn leave(
    identity: ShardIdentity,
    replica: Arc<Replica>,
    by: tokio::time::Instant,
    asking: Option<Network>,
) -> Option<bool> {
    let raft = replica.raft();
    // Taken back, the role would cost its group an election once this Replica stops.
    raft.runtime_config().elect(false);
    let m = raft.metrics().borrow_watched().clone();
    if m.current_leader != Some(m.id) {
        return None;
    }
    let matched = |to: &NodeId| {
        let replication = m.replication.as_ref();
        replication.and_then(|r| r.get(to).cloned().flatten())
    };
    let voters = m.membership_config.membership().voter_ids();
    let mut others: Vec<NodeId> = voters.filter(|v| *v != m.id).collect();
    others.sort_by_key(|to| std::cmp::Reverse(matched(to)));
    let left = || by.saturating_duration_since(tokio::time::Instant::now());
    for to in others {
        // shortcut: a target that starts leaving after its answer refuses the hand-over, waited
        // out to `within`, try the next at once once a refusal is told from a slow take
        // (thoth-ng-5eyq.78)
        if let Some(asking) = &asking {
            let within = TAKES_ROLE_WITHIN.min(left());
            if let Err(e) = (asking.to(to))
                .call_within::<()>(GroupMessage::TakesRole, within)
                .await
            {
                let to = Uuid::from_u128(to);
                tracing::info!(shard = %identity.label(), %to, error = %e, "a Data Replica takes no hand-over, leaving too or not reached: the next is tried");
                continue;
            }
        }
        match replica.hand_over(to, HAND_OVER_WITHIN.min(left())).await {
            Ok(()) => {
                let to = Uuid::from_u128(to);
                tracing::info!(shard = %identity.label(), %to, "the Primary Replica here is handed over: this Node stops");
                return Some(true);
            }
            Err(HandOverError::Unheard) => continue,
            Err(e) => {
                tracing::warn!(shard = %identity.label(), error = %e, "the Primary Replica here was not handed over: this Node stops all the same, and its group elects");
                return Some(false);
            }
        }
    }
    tracing::warn!(shard = %identity.label(), "no Data Replica took the hand-over of the Primary Replica here, none answering or each leaving too: this Node stops all the same, and its group elects");
    Some(false)
}

/// [`Groups::known`] by a Replica's metrics `m`. Its Raft stopped, however: halted
/// (`Replica::halted`), failed, or shut down as its Node stops or its Collection is dropped, it
/// knows none, as a Node holding no Replica: its metrics stay as they were, naming itself if it
/// led, which would hold the route on it (thoth-ng-5eyq.26.19). It feeds routing only.
fn known_by(m: &openraft::RaftMetrics<Types>) -> (u64, Option<Uuid>) {
    if m.running_state.is_err() {
        return (0, None);
    }
    (m.current_term, m.current_leader.map(Uuid::from_u128))
}

/// Why `replica`'s group stopped, if by its storage (its Replication WAL or its Engine) or a
/// panic of its Raft: not shut down, as its Node stops or its Collection is dropped, nor halted
/// at an entry its Engine refuses or panics applying, or a Shard snapshot a check refuses
/// ([`Replica::halted`]), which stop no Node ([`stopped`]). A panic not tied to applying an entry
/// counts as its storage does: the group does not run again on this Replica until its Node
/// restarts, whatever stopped it.
fn failure(replica: &Replica) -> Option<String> {
    let state = (replica.raft().metrics().borrow_watched().running_state).clone();
    match state {
        Err(fatal) if fatal != openraft::errors::Fatal::Stopped && replica.halted().is_none() => {
            Some(format!("its Replication group stopped: {fatal}"))
        }
        _ => None,
    }
}

/// Watches `replica`'s group, Shard `identity`'s, until it stops: stopped by its storage or a
/// panic ([`failure`]), it tells `failures`, and the Coordinator stops the Node as on a Shard of
/// one copy that failed (`Coordinator::failed`), with no call to find it: else a Data Replica
/// failing in the background leaves its Shard on the others unseen (thoth-ng-5eyq.26.14).
async fn watch(
    replica: Weak<Replica>,
    identity: ShardIdentity,
    failures: std::sync::mpsc::Sender<(ShardIdentity, String)>,
) {
    let Some(mut metrics) = replica.upgrade().map(|r| r.raft().metrics()) else {
        return;
    };
    // A change sent as the Raft ends is still seen once its sender is gone.
    while metrics.borrow_watched().running_state.is_ok() {
        if metrics.changed().await.is_err() {
            return;
        }
    }
    let Some(replica) = replica.upgrade() else {
        return;
    };
    // Halted, it was told so before its group stopped: logged here, where no call finds it.
    if let Some(halted) = replica.halted() {
        tracing::error!(shard = %identity.label(), halted, "a Replica's group halted, not on its storage: its Shard is unavailable here, and its Node serves on");
        return;
    }
    let Some(why) = failure(&replica) else {
        return;
    };
    tracing::error!(shard = %identity.label(), why, "a Replica's group stopped on its storage or a panic, with no call to find it: its Node stops");
    let _ = failures.send((identity, why));
}

/// How long a Primary Replica waits for the Search-only Replica it added last to take the entry
/// that added it, from a Shard snapshot and the Replication WAL, before it adds the next all the
/// same ([`keep_membership`]): one bootstrap at a time, so adding several costs the group one
/// transfer at a time (replication design section 9, "Backpressure"), and one that does not come
/// up holds the others back no longer than this.
const BOOTSTRAP_PACE: Duration = Duration::from_secs(60);

/// How far behind the Primary Replica's last entry the Replica replacing a Data Replica may be
/// when [`membership_step`] makes it a Data Replica, beside holding the entry of the Membership's
/// last change: so it is near the head as it starts to count toward a quorum, not one entry past
/// a change made long ago. A number of entries, not a time or a share of the log, so it does not
/// grow with either: four of the batches the Replication transport sends (`max_payload_entries`,
/// 64), as a Replica that keeps pace with steady writes is behind by the batch in flight and the
/// entries appended while it travels; only a group appending more than three batches in one
/// round trip, which its Replica could not keep pace with, holds it back.
const CAUGHT_UP_WITHIN: u64 = 256;

/// How long a membership change [`keep_membership`] proposes waits for its commit before the
/// Primary Replica looks again.
pub(crate) const MEMBERSHIP_WITHIN: Duration = Duration::from_secs(10);

/// How long a step tried again after a failure waits the first time ([`Backoff`]).
const RETRY_FIRST: Duration = Duration::from_millis(500);

/// The longest a step tried again after failures waits ([`Backoff`]).
const RETRY_CAP: Duration = Duration::from_secs(15);

/// The least time between two warnings of a step that keeps failing ([`Backoff`]).
const WARN_EVERY: Duration = Duration::from_secs(60);

/// How a step tried until it succeeds waits after each failure: [`RETRY_FIRST`], then twice as
/// long each time, up to [`RETRY_CAP`]; and which of its failures are worth a warning: the first,
/// then one per [`WARN_EVERY`] at most. For the Search-only Replicas' membership changes
/// ([`keep_membership`]), their Nodes' rebuilds and reclaims (`coordinator::search_only`) and the
/// Shard snapshots refused ([`ToReplica::failed`]).
#[derive(Default)]
pub(crate) struct Backoff {
    failures: u32,
    retry_at: Option<Instant>,
    warned: Option<Instant>,
}

impl Backoff {
    /// Records a failure: whether to warn of it.
    pub(crate) fn failed(&mut self) -> bool {
        let now = Instant::now();
        self.failures = self.failures.saturating_add(1);
        self.retry_at = Some(now + self.wait());
        let warn = self.warned.is_none_or(|at| now - at >= WARN_EVERY);
        if warn {
            self.warned = Some(now);
        }
        warn
    }

    /// How long to wait after the failures recorded before the next try.
    pub(crate) fn wait(&self) -> Duration {
        let doublings = self.failures.saturating_sub(1).min(16);
        RETRY_FIRST.saturating_mul(1 << doublings).min(RETRY_CAP)
    }

    /// Whether the wait after the last failure is over.
    fn due(&self) -> bool {
        self.retry_at.is_none_or(|at| Instant::now() >= at)
    }
}

/// What a Primary Replica does next to bring its group's Membership to what its Catalog asks
/// ([`membership_step`]).
#[derive(Debug, PartialEq, Eq)]
enum Step {
    /// Takes these Search-only Replicas out of the Membership.
    Remove(BTreeSet<NodeId>),
    /// Reports to the Catalog that the Search-only Replica of this incarnation, on this Node,
    /// draining, out of the cluster or the source of its Move, is out of the committed Membership
    /// (`Change::SearchOnlyRemoved`).
    Report(Uuid, Uuid),
    /// Has the Catalog record that the Move of this id, of a Data Replica, is handed over, its
    /// destination caught up: it only finishes from then on (`Change::MoveHandedOver`).
    HandOver(u64),
    /// Has the Catalog abandon the Move of this id, before its hand-over, as its destination
    /// drains or left the cluster (`Change::AbortMove`).
    Abandon(u64),
    /// Has the Catalog place a Search-only Replica anew, the Shard holding fewer on Nodes not
    /// draining than asked and a Node being free (`Change::SearchOnlyPlaced`).
    Place,
    /// Has the Catalog place a Data Replica on a Node free that is not down, the group having
    /// started anew with fewer than its Collection asks (`Change::DataReplicaPlaced`).
    PlaceData,
    /// Adds this Search-only Replica (`Raft::add_learner`): a Search-only Replica the Catalog
    /// places, or the Replica of a Node replacing a Data Replica, under its Node's id.
    Add(NodeId),
    /// Has the Catalog choose a Node to replace the Data Replica on this Node, which drains or
    /// left the cluster, in place of the second if any (`Change::ReplaceDataReplica`).
    Replace(Uuid, Option<Uuid>),
    /// Makes these the Data Replicas, in one change (`Replica::change_data_replicas`): the one
    /// replacing a Data Replica in place of it, or beside the others where it was taken out
    /// first.
    Promote(BTreeSet<NodeId>),
    /// Takes the Data Replica on this Node out of the Data Replicas, the others staying, as it
    /// lost its state there (`Change::DataReplicaLost`): proposed only once the Catalog, read past
    /// a barrier of its own ([`CatalogStore::read_fresh`]), asks it still, as a Catalog behind
    /// could list it lost while its group took it back since, and nothing would add it again.
    TakeOut(Uuid),
    /// Reports to the Catalog that the Data Replica on the first Node is out of the committed
    /// Membership, the second's in its place (`Change::DataReplicaReplaced`): the same Node for
    /// one lost and rebuilt, a Data Replica again.
    Replaced(Uuid, Uuid),
    /// Nothing: the Catalog replaces the Data Replica on the first Node by the second's, and the
    /// committed Membership holds neither, nor any Data Replica the Catalog does not list, though
    /// as many Data Replicas as the Catalog's, which only removing one first and adding another
    /// beside them rules out. Warned of.
    Disagree(Uuid, Uuid),
}

impl Step {
    /// Whether it is proposed only once a lease read confirms the role and the metrics read
    /// after ask it still ([`confirmed_step`]): a Catalog change a deposed Primary Replica's
    /// metrics could ask past what its successor did, as choosing a Node the group no longer
    /// needs, or recording a Move handed over, past which it only finishes, before the group's
    /// own destination caught up; an abandon too, though the Catalog alone asks it and refuses
    /// it once handed over. A Placement anew is checked when applied, a report follows the
    /// committed Membership, and a change of the Membership is refused to one that does not lead.
    ///
    /// A Data Replica lost and rebuilt reported a Data Replica again is so too: metrics from
    /// before it was taken out show it one already.
    fn confirmed_first(&self) -> bool {
        match self {
            Step::Replace(..) | Step::HandOver(_) | Step::Abandon(_) => true,
            Step::Replaced(x, y) => x == y,
            _ => false,
        }
    }
}

/// What [`membership_step`] reads of Shard `s`'s Search-only Replicas, its Collection asking
/// `want`: `want`, and whether a Node is `free` for one, asked only of a Shard short of one or
/// holding one on a Node not `active`, as it reads every Placement in the Catalog.
fn room(
    want: usize,
    s: &ShardRange,
    active: impl Fn(&Uuid) -> bool,
    free: impl FnOnce() -> bool,
) -> (usize, bool) {
    let held = &s.search_only_replicas;
    let short = held.len() < want || held.keys().any(|n| !active(n));
    (want, want > 0 && short && free())
}

/// The next change a Primary Replica whose openraft metrics are `m` makes to bring its group's
/// Membership to what its Catalog asks of Shard `s`, the Nodes not `active` draining or out of
/// the cluster, its Collection asking `want` Search-only Replicas per Shard and a Node being
/// `free` to hold one ([`Catalog::search_only_free`]), one at a time, the one before committed
/// (replication design section 9, "Intent in the Catalog, Membership in the Replication group"):
///
/// 0. It has the Catalog abandon a Move before its hand-over whose destination drains or left
///    the cluster.
/// 1. It takes out each Search-only Replica the Catalog does not place, one of an incarnation no
///    longer placed, rebuilt since or promoted in place, or one replacing a Data Replica no
///    longer; and each leaving, on a Node not active or the source of its Move, unless it serves
///    in place of one not serving yet: placed and catching up, or to be placed, a Node being
///    free. Where none is free it goes first, placed anew once one is. Then it reports each
///    leaving taken out, for the Catalog to stop placing it, which ends a Search-only Replica's
///    Move.
/// 2. It replaces a Data Replica as `s.replacements` lists it, never removing it first: once the
///    Node replacing it is placed, so holds no state of the Shard or holds a Search-only Replica
///    of it promoted in place, it adds that Node's Replica as a Search-only Replica; once that
///    one holds the entry of the last change of the Membership and is within
///    [`CAUGHT_UP_WITHIN`] of the last entry, one change makes it a Data Replica in place of the
///    other, which leaves the group; once that commits, it reports it. A Data Replica lost on its
///    own Node, listed as replacing itself (`Change::DataReplicaLost`), is the exception: it is
///    taken out first, as one lost costs the group no tolerance, then, its Node placing it again
///    once it reclaimed what was left of its state, added and caught up as any replacing Node's,
///    one change makes it a Data Replica again beside the others, and once that commits it is
///    reported so. A group short of a Data Replica so gets the Node replacing it beside the
///    others too, never in place of one. The replacement of a
///    Move is first recorded handed over, once caught up so: from then on it only finishes. A
///    replacing Node that drains or leaves the cluster first is replaced in turn: proposed
///    again, naming it, the Catalog chooses another, or abandoned, a Move before its hand-over.
///    Where the group replaced that Data Replica already by one the Catalog does not list, as
///    after a recovery of the Catalog lost the changes that chose and reported it, the Node the
///    Catalog lists replaces that one instead, never added beside it as a fourth.
/// 3. It adds the first Search-only Replica placed and missing.
/// 4. It has the Catalog replace a Data Replica whose Node drains or left the cluster, while none
///    is being replaced or moved.
/// 5. It has the Catalog place a Search-only Replica anew, the Shard holding fewer than `want`
///    on Nodes active and not the source of a Move, a Node being free, while none is being
///    replaced or moved.
///
/// An add waits while a Search-only Replica it holds has not taken the entry that added the
/// last, up to [`BOOTSTRAP_PACE`] after `added`, when it added the last or became the Primary
/// Replica. The change of the Data Replicas goes through `Replica::change_data_replicas`, which
/// hands the Primary Replica's role over first where it takes this Replica out
/// (thoth-ng-5eyq.29).
///
/// shortcut: a replacing Node, or the destination of a Move, that is down, but neither draining
/// nor out of the cluster, holds its replacement or Move until it returns, as nothing tells it
/// from one slow to catch up; an operator drains it, and another is chosen, or cancels the Move
/// before its hand-over; choose another once it misses a bound (thoth-ng-5eyq.26.21). So too a
/// Search-only Replica's Move whose destination is down, neither draining nor out of the cluster,
/// holds back the Placement anew and the replacement of a lost Data Replica of its Shard until it
/// is cancelled; and a drain that places a Search-only Replica first waits on the Node chosen
/// for it while that Node is down but neither draining nor out of the cluster, the leaving one
/// kept meanwhile.
fn membership_step(
    m: &openraft::RaftMetrics<Types>,
    s: &ShardRange,
    active: impl Fn(&Uuid) -> bool,
    (want, free): (usize, bool),
    added: Instant,
) -> Option<Step> {
    let stored = &m.membership_config;
    if stored.log_id() != m.committed_membership_config.log_id() {
        return None;
    }
    let pending = (s.moving.as_ref()).filter(|mv| mv.step != MoveStep::HandedOver);
    if let Some(mv) = pending.filter(|mv| !active(&mv.destination)) {
        return Some(Step::Abandon(mv.id));
    }
    let placed = &s.search_only_replicas;
    let voters: BTreeSet<NodeId> = stored.membership().voter_ids().collect();
    let held: BTreeSet<NodeId> = stored.membership().non_write_voter_ids().collect();
    let entry = stored.log_id().as_ref().map(|l| l.index);
    let matched = |to: &NodeId| {
        let replication = m.replication.as_ref();
        replication.and_then(|r| r.get(to).cloned().flatten().map(|l| l.index))
    };
    let caught_up = |to: &NodeId| {
        let at = matched(to);
        at >= entry && at.map(|i| i.saturating_add(CAUGHT_UP_WITHIN)) >= m.last_log_index
    };
    // A Search-only Replica's Move: its source leaves once its destination serves.
    let source = (s.moving.as_ref()).filter(|mv| placed.contains_key(&mv.source));
    let leaving = |n: &Uuid| !active(n) || source.is_some_and(|mv| mv.source == *n);
    let staying: BTreeSet<NodeId> = (placed.iter())
        .filter(|(n, _)| !leaving(n))
        .map(|(_, r)| r.as_u128())
        .collect();
    let serving = (staying.iter()).filter(|r| held.contains(r) && caught_up(r));
    let keep = serving.count() < want && (staying.len() >= want || free);
    // The Replica replacing a Data Replica, once its Node holds no state of the Shard.
    let replacing = (s.replacements.iter().next())
        .map(|(x, y)| (*x, *y))
        .filter(|(_, y)| s.placement.contains(y) && active(y));
    let kept = |n: &Uuid, r: NodeId| !leaving(n) || (keep && held.contains(&r));
    let wanted: BTreeSet<NodeId> = (placed.iter())
        .map(|(n, r)| (n, r.as_u128()))
        .filter(|(n, r)| kept(n, *r))
        .map(|(_, r)| r)
        .chain(replacing.map(|(_, y)| y.as_u128()))
        .collect();
    let stale: BTreeSet<NodeId> = held.difference(&wanted).copied().collect();
    if !stale.is_empty() {
        return Some(Step::Remove(stale));
    }
    let mut gone = (placed.iter()).filter(|(n, r)| leaving(n) && !held.contains(&r.as_u128()));
    if let Some((node, replica)) = gone.next() {
        return Some(Step::Report(*node, *replica));
    }
    if let Some((&x, &y)) = s.replacements.iter().next() {
        let (xi, yi) = (x.as_u128(), y.as_u128());
        // A Data Replica lost on its Node: out first, then a Data Replica again once rebuilt.
        if x == y && voters.contains(&xi) {
            return Some(match s.placement.contains(&x) {
                false => Step::TakeOut(x),
                true => Step::Replaced(x, y),
            });
        }
        // The Data Replica Y takes the place of: X, or one the Catalog does not list.
        let unlisted = |v: &&NodeId| !s.data_replicas.contains(&Uuid::from_u128(**v));
        let out = match voters.contains(&xi) {
            true => Some(xi),
            false => voters.iter().filter(unlisted).find(|v| **v != yi).copied(),
        };
        let promoted = |out: NodeId| {
            voters
                .iter()
                .copied()
                .filter(|v| *v != out)
                .chain([yi])
                .collect()
        };
        // A Move's, not handed over yet: recorded so first, past which it only finishes.
        let moving = pending.filter(|mv| mv.source == x && mv.destination == y);
        // Short of a Data Replica, one lost taken out first: Y comes beside the others.
        let short = voters.len() < s.data_replicas.len();
        match (voters.contains(&yi), out) {
            (true, Some(out)) if out == xi => return Some(Step::Promote(promoted(out))),
            (true, _) => return Some(Step::Replaced(x, y)),
            // Never a Data Replica: the Catalog chooses another, then it is taken out.
            (false, _) if !active(&y) => return Some(Step::Replace(x, Some(y))),
            (false, None) if !short => return Some(Step::Disagree(x, y)),
            (false, out) if held.contains(&yi) && caught_up(&yi) => {
                let beside = || voters.iter().copied().chain([yi]).collect();
                return Some(match moving {
                    Some(mv) => Step::HandOver(mv.id),
                    None => Step::Promote(out.map_or_else(beside, promoted)),
                });
            }
            _ => {}
        }
    }
    let bootstrapping = held.iter().any(|r| matched(r) < entry);
    if !bootstrapping || added.elapsed() >= BOOTSTRAP_PACE {
        // The Replica replacing a Data Replica first.
        let replacing = replacing
            .map(|(_, y)| y.as_u128())
            .filter(|y| !held.contains(y));
        let mut missing = replacing
            .into_iter()
            .chain(wanted.difference(&held).copied());
        if let Some(missing) = missing.next() {
            return Some(Step::Add(missing));
        }
    }
    let quiet = s.replacements.is_empty() && s.moving.is_none();
    let leaving = s.data_replicas.iter().find(|n| !active(n));
    if let Some(x) = leaving.filter(|_| quiet) {
        return Some(Step::Replace(*x, None));
    }
    (quiet && free && staying.len() < want).then_some(Step::Place)
}

/// `step`, a Catalog change [`membership_step`] asked of this Replica at metrics read before:
/// itself once a majority confirmed its role (`confirmed`) and `look` at the metrics read after
/// (`fresh`) asks it still; none otherwise. A Primary Replica deposed and not told yet holds
/// metrics older than its successor's changes, as one making the Node replacing a Data Replica
/// a Data Replica: proposed from them, the replacement again would have the Catalog choose
/// another, which the group no longer needs. Confirmed, its log holds every change committed
/// before (openraft's leader completeness), so its metrics after show it.
fn confirmed_step(
    step: Step,
    confirmed: bool,
    fresh: &openraft::RaftMetrics<Types>,
    look: impl Fn(&openraft::RaftMetrics<Types>) -> Option<Step>,
) -> Option<Step> {
    let leads = fresh.current_leader == Some(fresh.id);
    (confirmed && leads && look(fresh).as_ref() == Some(&step)).then_some(step)
}

/// [`membership_step`] for Shard `identity` as `catalog` places it, its Replica's metrics `m`,
/// running under Shard incarnation `under`; none by a Catalog that names another: a Replica never
/// follows one that names a lower, as a recovery of the Catalog that lost a start anew leaves, and
/// reopens under a later one (INVARIANTS.md RS12). A Shard whose group started anew is given the
/// Data Replicas its Collection asks, one at a time, before any other Replica is placed or
/// replaced.
///
/// shortcut: from one Data Replica to three the group passes through two, both of which it needs
/// for every commit, for as long as the third takes to catch up; add both before one change makes
/// them Data Replicas, if that wait matters at the sizes run (thoth-ng-5eyq.26.27)
fn step_of(
    catalog: &Catalog,
    (identity, under): (ShardIdentity, u64),
    m: &openraft::RaftMetrics<Types>,
    since: Instant,
) -> Option<Step> {
    let (c, at) = crate::coordinator::locate(catalog, identity)?;
    let s = &c.shards[at];
    if s.shard_incarnation != under {
        return None;
    }
    let active = |n: &Uuid| catalog.nodes.get(n).map(|r| r.state) == Some(NodeState::Active);
    let free = || catalog.search_only_free(s).is_some();
    let room = room(c.search_only_wanted(), s, active, free);
    let step = membership_step(m, s, active, room, since);
    let committed = m.membership_config.log_id() == m.committed_membership_config.log_id();
    let quiet = committed && s.replacements.is_empty() && s.moving.is_none();
    let after = matches!(step, None | Some(Step::Place | Step::Replace(..)));
    let short = s.data_replicas.len() < c.data_replicas as usize;
    match quiet && after && short && free() {
        true => Some(Step::PlaceData),
        false => step,
    }
}

/// `store`'s Catalog read past a barrier of its own ([`CatalogStore::read_fresh`]), off the
/// groups' runtime.
async fn read_fresh(store: &Arc<CatalogStore>) -> Result<Arc<Catalog>, String> {
    let store = Arc::clone(store);
    let read = tokio::task::spawn_blocking(move || store.read_fresh(MEMBERSHIP_WITHIN)).await;
    let read = read.map_err(|e| format!("the read did not run: {e}"))?;
    read.map_err(|e| e.to_string())
}

/// Has the Catalog `store` place one more Data Replica of Shard `identity`
/// ([`Step::PlaceData`]) on the Node returned, free and not down as the Catalog's Leader counts
/// it: the Nodes just lost are in the cluster still, and hold the fewest Replicas. Why not, if not.
async fn place_data(store: Arc<CatalogStore>, identity: ShardIdentity) -> Result<Uuid, String> {
    let asked = Arc::clone(&store);
    let down = tokio::task::spawn_blocking(move || asked.down()).await;
    let down = down.map_err(|e| format!("the ask did not run: {e}"))?;
    let down = down.ok_or("no Leader of the Catalog says which Nodes are down")?;
    let catalog = store.snapshot();
    let located = crate::coordinator::locate(&catalog, identity);
    let (c, at) = located.ok_or("its Collection is dropped")?;
    let node = catalog.data_replica_free(&c.shards[at], &down);
    let node = node.ok_or("no Node that is up and not draining is free of the Shard")?;
    let (id, shard) = (c.id, identity.shard_id);
    let placed = report(store, Change::DataReplicaPlaced { id, shard, node }).await;
    placed.map(|()| node)
}

/// Proposes `change` through `store`, the Catalog, off the groups' runtime: why not if it was
/// not committed. Refused below [`Level::REPLICATION`], as its apply refuses it too: proposed
/// again once the level is raised.
async fn report(store: Arc<CatalogStore>, change: Change) -> Result<(), String> {
    if let Some(why) = (store.snapshot()).refuses_below_level(Level::REPLICATION, REPLICATED) {
        return Err(why);
    }
    // Returns once applied here, so the next look reads it.
    let committed = tokio::task::spawn_blocking(move || store.commit(change)).await;
    match committed {
        Ok(Ok(_)) => Ok(()),
        Ok(Err(e)) => Err(e.to_string()),
        Err(e) => Err(format!("the commit did not run: {e}")),
    }
}

/// Brings the Membership of Shard `identity`'s group, whose Raft is `raft` and Replica
/// `replica`, to what its Node's Catalog `catalog` asks, while this Replica is the Primary
/// Replica ([`membership_step`]): at each change of its metrics, and, while it leads, every half
/// second for a Catalog change; a Replica that does not lead waits for its metrics alone. Each
/// change runs on the groups' runtime and waits for its commit there, never on the reconcile or
/// under the Coordinator's `changes`; a report to the Catalog commits off it. A change that
/// fails is tried again after a longer wait each time ([`Backoff`]). A change of the Data
/// Replicas that takes this Replica out hands the Primary Replica's role over and proposes
/// nothing: the next Primary Replica's look proposes it. No Replica's log may revert: one whose
/// state is lost is rebuilt under an id out of the committed Membership first, a Search-only
/// Replica's under a new Replica incarnation, a Data Replica's under its Node's id once taken out
/// (`lost_state`), so openraft's record of what a member holds never runs past what it does.
/// Runs until the group stops; spawned beside each Replica.
async fn keep_membership(
    raft: group::Raft,
    replica: Weak<Replica>,
    identity: ShardIdentity,
    catalog: Weak<CatalogStore>,
) {
    let mut metrics = raft.metrics();
    let mut added = None;
    let mut backoff = Backoff::default();
    let Some(under) = replica.upgrade().map(|r| r.shard_incarnation()) else {
        return;
    };
    loop {
        let changed = match added {
            Some(_) => tokio::time::timeout(Duration::from_millis(500), metrics.changed()).await,
            None => Ok(metrics.changed().await),
        };
        if let Ok(Err(_)) = changed {
            return;
        }
        let m = metrics.borrow_watched().clone();
        if m.current_leader != Some(m.id) {
            (added, backoff) = (None, Backoff::default());
            continue;
        }
        let Some(store) = catalog.upgrade() else {
            return;
        };
        if !backoff.due() {
            continue;
        }
        let since = *added.get_or_insert_with(Instant::now);
        let catalog = store.snapshot();
        let look = |catalog: &Catalog, m: &_| step_of(catalog, (identity, under), m, since);
        let step = look(&catalog, &m);
        // A Catalog change read from metrics a Primary Replica deposed and not told yet may
        // hold: proposed only once its role is confirmed and its metrics after ask it still.
        let mut unread = None;
        let step = match step {
            // Taken out once the Catalog read past a barrier asks it still: one behind could
            // list it lost while its group took it back since.
            Some(Step::TakeOut(x)) => match read_fresh(&store).await {
                Ok(fresh) => {
                    let m = metrics.borrow_watched().clone();
                    match look(&fresh, &m) {
                        Some(Step::TakeOut(again)) if again == x => {
                            let voters = m.membership_config.membership().voter_ids();
                            Some(Step::Promote(
                                voters.filter(|v| *v != x.as_u128()).collect(),
                            ))
                        }
                        _ => None,
                    }
                }
                Err(e) => {
                    unread = Some(format!("a Data Replica lost on its Node is not taken out yet: its Catalog is not read past a barrier: {e}"));
                    None
                }
            },
            Some(step) if step.confirmed_first() => {
                let Some(r) = replica.upgrade() else {
                    return;
                };
                let confirmed = leading(&r, identity, Uuid::from_u128(m.id)).await.is_ok();
                drop(r);
                let fresh = metrics.borrow_watched().clone();
                // None: looked at again at the next change of its metrics or half a second on.
                confirmed_step(step, confirmed, &fresh, |m| look(&catalog, m))
            }
            step => step,
        };
        let (shard, stepped) = (identity.label(), step.is_some());
        let (id, shard_id) = (Uuid::from_u128(identity.collection_id), identity.shard_id);
        let failed = match step {
            None => None,
            Some(Step::Remove(out)) => {
                let members = openraft::ChangeMembers::RemoveNodes(out.clone());
                let changed = raft.change_membership(members, false);
                match tokio::time::timeout(MEMBERSHIP_WITHIN, changed).await {
                    Ok(Ok(_)) => {
                        let out: Vec<Uuid> = out.into_iter().map(Uuid::from_u128).collect();
                        tracing::info!(%shard, ?out, "Search-only Replicas taken out of the Replication group");
                        None
                    }
                    Ok(Err(e)) => Some(format!("Search-only Replicas not taken out yet: {e}")),
                    Err(_) => {
                        Some("Search-only Replicas not taken out yet: no commit in time".into())
                    }
                }
            }
            Some(Step::Add(to)) => {
                let changed = raft.add_learner(to, EmptyNode {}, false);
                match tokio::time::timeout(MEMBERSHIP_WITHIN, changed).await {
                    Ok(Ok(_)) => {
                        added = Some(Instant::now());
                        let to = Uuid::from_u128(to);
                        tracing::info!(%shard, %to, "a Search-only Replica added to the Replication group");
                        None
                    }
                    Ok(Err(e)) => Some(format!("a Search-only Replica not added yet: {e}")),
                    Err(_) => Some("a Search-only Replica not added yet: no commit in time".into()),
                }
            }
            Some(Step::Report(node, replica)) => {
                let change = Change::SearchOnlyRemoved {
                    id,
                    shard: shard_id,
                    node,
                    replica,
                };
                match report(store, change).await {
                    Ok(()) => {
                        tracing::info!(%shard, %node, "a Search-only Replica leaving its Node is out of its Replication group: the Catalog places it no more");
                        None
                    }
                    Err(e) => Some(format!("the removal of a Search-only Replica leaving its Node is not recorded yet: {e}")),
                }
            }
            Some(Step::HandOver(move_id)) => {
                let change = Change::MoveHandedOver {
                    id,
                    shard: shard_id,
                    move_id,
                };
                match report(store, change).await {
                    Ok(()) => {
                        tracing::info!(%shard, move_id, "the destination of a Move caught up: the Move is handed over, and only finishes");
                        None
                    }
                    Err(e) => Some(format!("a Move's hand-over is not recorded yet: {e}")),
                }
            }
            Some(Step::Abandon(move_id)) => {
                let change = Change::AbortMove {
                    id,
                    shard: shard_id,
                    move_id,
                };
                match report(store, change).await {
                    Ok(()) => {
                        tracing::warn!(%shard, move_id, "the destination of a Move drains or left the cluster before its hand-over: the Move is abandoned");
                        None
                    }
                    Err(e) => Some(format!("the abandon of a Move is not recorded yet: {e}")),
                }
            }
            Some(Step::Place) => {
                let change = Change::SearchOnlyPlaced { id, shard: shard_id };
                match report(store, change).await {
                    Ok(()) => {
                        tracing::info!(%shard, "a Search-only Replica is placed anew, the Shard holding fewer than its Collection asks");
                        None
                    }
                    Err(e) => Some(format!("no Search-only Replica is placed anew yet: {e}")),
                }
            }
            Some(Step::PlaceData) => match place_data(store, identity).await {
                Ok(node) => {
                    tracing::info!(%shard, %node, "a Data Replica is placed, the Replication group started anew with fewer than its Collection asks");
                    None
                }
                Err(e) => Some(format!("no Data Replica is placed yet, the Replication group started anew with fewer than its Collection asks: {e}")),
            },
            Some(Step::Replace(node, supersedes)) => {
                let change = Change::ReplaceDataReplica {
                    id,
                    shard: shard_id,
                    node,
                    supersedes,
                };
                match report(store, change).await {
                    Ok(()) => {
                        tracing::info!(%shard, %node, "the Data Replica of a Node draining or out of the cluster is to be replaced");
                        None
                    }
                    Err(e) => Some(format!("no Node is chosen yet to replace a Data Replica on a Node draining or out of the cluster: {e}")),
                }
            }
            Some(Step::Promote(voters)) => match replica.upgrade() {
                None => return,
                Some(replica) => {
                    let changed = replica.change_data_replicas(voters, false, MEMBERSHIP_WITHIN);
                    match changed.await {
                        Ok(()) => {
                            tracing::info!(%shard, "a Data Replica replaced in the Replication group's Membership");
                            None
                        }
                        Err(MembershipError::HandedOver { to }) => {
                            let to = Uuid::from_u128(to);
                            tracing::info!(%shard, %to, "the Primary Replica here, a Data Replica replaced, handed its role over");
                            None
                        }
                        // Another leads: it makes the change.
                        Err(MembershipError::NotPrimaryReplica { .. }) => None,
                        Err(e) => Some(format!("a Data Replica not replaced yet: {e}")),
                    }
                }
            },
            Some(Step::Replaced(node, by)) => {
                let change = Change::DataReplicaReplaced {
                    id,
                    shard: shard_id,
                    node,
                    by,
                };
                match report(store, change).await {
                    Ok(()) => {
                        tracing::info!(%shard, %node, %by, "a Data Replica is out of its Replication group, another in its place: the Catalog names it no more");
                        None
                    }
                    Err(e) => Some(format!(
                        "the replacement of a Data Replica is not recorded yet: {e}"
                    )),
                }
            }
            Some(Step::Disagree(node, by)) => Some(format!("the Catalog lists Node {by} as replacing the Data Replica on Node {node}, and the committed Membership holds neither as a Data Replica: nothing proposed")),
            // Made a Promote above, or nothing.
            Some(Step::TakeOut(_)) => None,
        };
        match failed.or(unread) {
            None if stepped => backoff = Backoff::default(),
            None => {}
            Some(why) if backoff.failed() => {
                tracing::warn!(%shard, why, "the Replication group's Membership is not brought to its Catalog's yet");
            }
            Some(_) => {}
        }
    }
}

/// How often a Replica's Delete job resolver looks for a job to resolve while it has none: in
/// memory only, whether the Replica leads and its Shard's committed manifest lists a pending
/// job ([`resolve_jobs`]).
const JOBS_IDLE: Duration = Duration::from_secs(1);

/// A Primary Replica's progress through its Shard's Delete jobs in one Primary term
/// ([`resolve_jobs`]; INVARIANTS.md RS11).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct Session {
    /// The Primary term it resolves in.
    term: u64,
    /// The Seq this Replica's Engine applied through once it applied every entry its log held
    /// as the session began (`Replica::settle`): no proposal of the term made before the
    /// session, one whose answer was lost among them, commits past it.
    from: u64,
    /// The last Seq of the session's last Batch committed, 0 before one.
    last: u64,
}

impl Session {
    /// The Seq the Visibility generation has consumed before the session's next Batch is
    /// computed, so that it is computed from every job record committed before it: those of the
    /// session's last Batch and of every proposal before the session.
    fn consumed(&self) -> u64 {
        self.from.max(self.last)
    }

    /// The session after its Batch's `outcome`: on past the Batch once committed, deduplicated
    /// or not (a deduplicated one answers its first commit's Seq, maybe below `last`, which
    /// never goes back); on as it was when nothing was proposed; ended otherwise, as a Batch
    /// whose outcome is unknown may still commit past where it would read on, and a refused one
    /// took another's place: the next session begins from this Replica's log.
    fn after(self, outcome: &Result<Written, WriteError>) -> Option<Session> {
        match outcome {
            Ok(written) => Some(Session {
                last: self.last.max(written.appended.ack.last_seq),
                ..self
            }),
            Err(
                WriteError::Backpressure { .. }
                | WriteError::Refused(_)
                | WriteError::TooLarge { .. },
            ) => Some(self),
            Err(
                WriteError::OpIdConflict { .. }
                | WriteError::NotPrimaryReplica { .. }
                | WriteError::Unknown { .. }
                | WriteError::Stopped(_),
            ) => None,
        }
    }
}

/// Node's Replica `replica` of Shard `identity` resolves the Shard's Delete jobs while it is
/// its Primary Replica (replication design section 9, "Background mutations"; INVARIANTS.md
/// RS11): it computes from its Engine's Shard each Batch a Shard without a group appends itself,
/// a chunk of the DocKeys a job resolved at its cut, the job's completion or its abort
/// (`VisibilityWorker::next_job_batch`), and proposes it to the group under its name, so every
/// Replica applies it alike and a later Primary Replica resumes from the progress the group
/// committed. Each Primary term begins a [`Session`] once this Replica applied its own log
/// (`Replica::settle`); a Batch is computed only once the Visibility generation consumed all the
/// session proposed or found, so from every chunk committed before it, and the same Batch
/// proposed again, by a retry or a later Primary Replica, is deduplicated by its name, while one
/// of other content is refused and writes nothing. Idle, it reads memory only, every
/// [`JOBS_IDLE`]: the Replica's metrics and, leading, the Shard's committed manifest. Ends once
/// the Replica is let go of.
async fn resolve_jobs(replica: Weak<Replica>, identity: ShardIdentity, config: EngineConfig) {
    let busy = config.visibility.interval.max(Duration::from_millis(10));
    let (mut session, mut worker) = (None, None);
    let mut backoff = Backoff::default();
    loop {
        let turn = {
            let Some(r) = replica.upgrade() else {
                return;
            };
            resolve_next(&r, &config, busy, &mut session, &mut worker).await
        };
        let pause = match turn {
            Ok(pause) => {
                backoff = Backoff::default();
                pause
            }
            Err(why) => {
                (session, worker) = (None, None);
                if backoff.failed() {
                    tracing::warn!(shard = %identity.label(), why, "a Delete job's next Batch was not proposed: tried again later");
                }
                backoff.wait()
            }
        };
        tokio::time::sleep(pause).await;
    }
}

/// One turn of [`resolve_jobs`]: how long until the next, or why it failed.
async fn resolve_next(
    r: &Arc<Replica>,
    config: &EngineConfig,
    busy: Duration,
    session: &mut Option<Session>,
    worker: &mut Option<(Arc<Shard>, thoth_engine::visibility::VisibilityWorker)>,
) -> Result<Duration, String> {
    use thoth_engine::visibility::{self, VisibilityError, VisibilityWorker};
    let (id, term) = {
        let metrics = r.raft().metrics();
        let m = metrics.borrow_watched();
        // Stopped, as when halted, its metrics may still name it: it resolves nothing.
        let leads = m.running_state.is_ok() && m.current_leader == Some(m.id);
        (m.id, leads.then_some(m.current_term))
    };
    let shard = term.and_then(|_| r.shard());
    let (Some(term), Some(shard)) = (term, shard.filter(|s| visibility::delete_jobs_pending(s)))
    else {
        (*session, *worker) = (None, None);
        return Ok(JOBS_IDLE);
    };
    let s = match session.filter(|s| s.term == term) {
        Some(s) => s,
        // Not settled within its wait, or no longer leading: looked at again.
        None => match r.settle(GET_WITHIN).await {
            Ok((term, from)) => *session.insert(Session {
                term,
                from,
                last: 0,
            }),
            Err(_) => {
                *session = None;
                return Ok(busy);
            }
        },
    };
    if worker
        .as_ref()
        .is_none_or(|(held, _)| !Arc::ptr_eq(held, &shard))
    {
        let (opened, config) = (Arc::clone(&shard), config.clone());
        let opened =
            tokio::task::spawn_blocking(move || VisibilityWorker::for_jobs(&opened, config));
        let opened = opened.await.map_err(|e| e.to_string())?;
        *worker = Some((Arc::clone(&shard), opened.map_err(|e| e.to_string())?));
    }
    let (held, mut w) = worker.take().expect("set above");
    let (consumed, of) = (s.consumed(), Arc::clone(r));
    let computed = tokio::task::spawn_blocking(move || {
        // Deposed, or its Shard another Replica generation's: stops at once.
        let stopped = || {
            let m = of.raft().metrics();
            let led = (m.borrow_watched().current_leader == Some(id))
                && m.borrow_watched().current_term == term;
            !led || !of.shard().is_some_and(|s| Arc::ptr_eq(&s, &held))
        };
        let batch = w.next_job_batch(&held, consumed, &stopped);
        (held, w, batch)
    });
    let (held, w, batch) = computed.await.map_err(|e| e.to_string())?;
    let batch = match batch {
        Ok(batch) => batch,
        Err(VisibilityError::Interrupted) => return Ok(busy),
        Err(e) => return Err(e.to_string()),
    };
    *worker = Some((held, w));
    let Some((name, records)) = batch else {
        return Ok(busy);
    };
    // In its turn for the budgets, however long, so ingest that keeps them full does not hold the
    // job back; until this Replica leads no more.
    let outcome = r.write_engine(&name, records, None).await;
    *session = s.after(&outcome);
    match outcome {
        Ok(_) => Ok(Duration::ZERO),
        // Its next session decides.
        Err(
            WriteError::NotPrimaryReplica { .. }
            | WriteError::Unknown { .. }
            | WriteError::OpIdConflict { .. },
        ) => Ok(busy),
        Err(e) => Err(format!("{name}: {e}")),
    }
}

/// Whether `replica`, Node `here`'s Replica of Shard `identity`, is its Primary Replica, as its
/// leader lease says, never as openraft's metrics do (thoth-ng-5eyq.28): a lease run out is
/// confirmed by a majority within [`LEADING_WAIT`]. Refused otherwise, naming the Primary
/// Replica this Replica knows, if any.
pub(crate) async fn leading(
    replica: &Replica,
    identity: ShardIdentity,
    here: Uuid,
) -> Result<(), ApiError> {
    let option = LinearizerOption::from(ReadPolicy::LeaseRead).with_wait_timeout(LEADING_WAIT);
    match replica.raft().get_read_linearizer(option).await {
        Ok(_) => Ok(()),
        Err(RaftError::APIError(LinearizableReadError::ForwardToLeader(f))) => {
            let leader = f.leader_id.filter(|l| *l != here.as_u128());
            Err(not_primary(replica, identity, here, leader))
        }
        Err(RaftError::APIError(_)) => Err(not_primary(replica, identity, here, None)),
        Err(RaftError::Fatal(e)) => Err(stopped(replica, identity, e)),
    }
}

/// Whether `replica`, of Shard `identity`, runs its group: refused as [`stopped`] says otherwise.
pub(crate) fn running(replica: &Replica, identity: ShardIdentity) -> Result<(), ApiError> {
    let state = (replica.raft().metrics().borrow_watched().running_state).clone();
    state.map_err(|fatal| stopped(replica, identity, fatal))
}

/// Whether `host`, this Node's host of a replicated Shard, is over the Replica generation its
/// Replica `replica` serves: refused otherwise, as unavailable here, for the routing Node to
/// ask the next Data Replica, while this Node puts its host over a generation the Replica just
/// installed (INVARIANTS.md RS7). A search that took the host before reads it whole.
pub(crate) fn hosted(host: &ShardHost, replica: &Replica) -> Result<(), ApiError> {
    match replica.shard() {
        Some(shard) if Arc::ptr_eq(&shard, &host.shard) => Ok(()),
        _ => Err(ApiError::ShardUnavailable),
    }
}

/// Whether `shard`, Node `here`'s Replica of a replicated Shard of `c`, is eligible for a search
/// of `clauses`: it holds the Codebook version `c` names for the vector definition the vector
/// clause reads, the one before it, so a retrain does not stop vector searches while each Node
/// installs the next version, as on a Collection of one copy, or a later one. A Replica that
/// opened, or was installed, after the Catalog named a version holds none until its Node
/// installs it (`coordinator::codebooks`), and one that lost its Codebook holds none either
/// (replication design section 9, "Codebooks"). Refused otherwise, saying so, for the routing
/// Node to ask the next Replica, or a partial search to leave the Shard out (RT2). `c` is
/// as Node `here`'s Catalog has it, which may lag the routing Node's, as RT2 tolerates.
pub(crate) fn eligible(
    shard: &ShardHost,
    c: &Collection,
    clauses: &Clauses,
    here: Uuid,
) -> Result<(), ApiError> {
    let Some(index) = (clauses.vector.as_ref()).and_then(|(field, ..)| shard.vector(*field)) else {
        return Ok(());
    };
    let definition = index.definition().definition_id;
    let Some(named) = c.codebooks.get(&definition).map(|n| n.version) else {
        return Ok(());
    };
    let held = (index.codebook().ok().flatten()).map_or(0, |cb| cb.version());
    let why = match held {
        0 => format!("it holds no Codebook of vector definition {definition}, of which the Catalog names v{named}"),
        _ if held + 1 >= named => return Ok(()),
        _ => format!("it holds Codebook v{held} of vector definition {definition}, two or more behind v{named}, which the Catalog names"),
    };
    Err(ApiError::NotEligible {
        shard: shard.identity,
        from: here,
        why,
    })
}

/// A refusal of an op of Shard `identity` by `replica`, Node `here`'s, which is not its Shard's
/// Primary Replica: it names `leader`, the one it knows, and its Raft term.
pub(crate) fn not_primary(
    replica: &Replica,
    identity: ShardIdentity,
    here: Uuid,
    leader: Option<NodeId>,
) -> ApiError {
    let term = replica.raft().metrics().borrow_watched().current_term;
    ApiError::NotPrimaryReplica {
        shard: identity,
        from: here,
        leader: leader.map(Uuid::from_u128),
        term,
        unproposed: false,
    }
}

/// `replica`, of Shard `identity`, whose group stopped, for `why`: shut down, as its Node stops
/// or its Collection is dropped here, it is unavailable, and the routing Node asks the next Data
/// Replica, as when it halted other than on its storage (`Replica::halted`), a panic applying an
/// entry included; stopped by its storage (its Replication WAL or its Engine) or another panic
/// ([`failure`]), its Shard failed, which stops its Node as on a Shard of one copy
/// (`Coordinator::failed`), and the group elects among the other Data Replicas. A Replica behind
/// its group's purge does not stop: it is sent a Shard snapshot, which it installs over its state
/// (INVARIANTS.md RS7).
pub(crate) fn stopped(replica: &Replica, identity: ShardIdentity, why: impl Display) -> ApiError {
    if let Some(failed) = failure(replica) {
        return ApiError::ShardFailed(failed);
    }
    match replica.halted() {
        // Halted, not by its storage: an entry its Engine refuses or panics applying (RS2), or a
        // Shard snapshot a check refused (RS6). The entry, not this Node, is at fault, and every
        // Replica of its release halts on it alike; stopping their Nodes would stop the cluster
        // for one Shard (INVARIANTS RS2).
        Some(halted) => {
            crate::host::shard_open_gauge(identity).set(0.0);
            tracing::error!(shard = %identity.label(), halted, "the Replica halted, not on its storage: its Shard is unavailable here");
        }
        None => {
            tracing::warn!(shard = %identity.label(), %why, "the Replication group stopped on this Replica");
        }
    }
    ApiError::ShardUnavailable
}

/// A write's refusal by `replica`, Node `here`'s Replica of Shard `identity`, as the routing
/// Node takes it: one this Replica did not take as the Primary Replica, or whose outcome it
/// does not know, names the Primary Replica it knows, to send it to under the same Op id.
pub(crate) fn write_error(
    replica: &Replica,
    (identity, here): (ShardIdentity, Uuid),
    e: WriteError,
) -> ApiError {
    match e {
        WriteError::Refused(e) => crate::shard_ops::append_error(e),
        WriteError::OpIdConflict { .. } => ApiError::OpIdConflict,
        WriteError::Backpressure { retry_after } => {
            crate::shard_ops::append_error(AppendError::Backpressure { retry_after })
        }
        e @ WriteError::TooLarge { .. } => ApiError::TooLarge(e.to_string()),
        WriteError::NotPrimaryReplica { leader } => {
            let mut refused = not_primary(replica, identity, here, leader);
            if let ApiError::NotPrimaryReplica { unproposed, .. } = &mut refused {
                *unproposed = true;
            }
            refused
        }
        WriteError::Unknown { leader } => not_primary(replica, identity, here, leader),
        WriteError::Stopped(why) => stopped(replica, identity, why),
    }
}

/// What a read of a replicated Shard's Delete jobs (a job's state, the list, the pending ones)
/// through `replica`, Node `here`'s Replica of Shard `identity`, waits for before it reads the
/// hosted Shard's manifest (INVARIANTS.md RS11): a Read barrier, as a get's, so it answers as
/// the Primary Replica, then, for [`GET_WITHIN`] in all, its Visibility generation consumed
/// every Delete job record applied by then, which the manifest's job states come from
/// (`Shard::job_records_applied_through`), so not the writes after the last of them. So a job's
/// state reads no lower than one any Primary Replica answered before. Refused as a get is, and
/// as a get not applied in time is, to be asked again, while the Visibility generation is
/// behind at the end of the wait.
pub(crate) async fn jobs_read(
    replica: &Replica,
    here: (ShardIdentity, Uuid),
) -> Result<(), ApiError> {
    const POLL: Duration = Duration::from_millis(10);
    let deadline = tokio::time::Instant::now() + GET_WITHIN;
    let barrier = replica.read_barrier(GET_WITHIN).await;
    barrier.map_err(|e| get_error(replica, here, e))?;
    // None: not hosted, which the read refuses next ([`hosted`]).
    let Some(shard) = replica.shard() else {
        return Ok(());
    };
    let applied = shard.applied().map_or(0, |a| a.seq);
    let through = applied.min(shard.job_records_applied_through());
    let consumed = || shard.pin().manifest().derived_checkpoints.visibility_seq;
    while consumed() < through {
        if tokio::time::Instant::now() >= deadline {
            return Err(get_error(replica, here, GetError::Behind));
        }
        tokio::time::sleep(POLL).await;
    }
    Ok(())
}

/// A get's refusal by `replica`, Node `here`'s Replica of Shard `identity`, as the routing Node
/// takes it: a Primary Replica not applied through its Read barrier in time names itself, to be
/// asked again; one that could not confirm it is the Primary Replica names none.
pub(crate) fn get_error(
    replica: &Replica,
    (identity, here): (ShardIdentity, Uuid),
    e: GetError,
) -> ApiError {
    match e {
        GetError::NotPrimaryReplica { leader } => not_primary(replica, identity, here, leader),
        GetError::NoReadBarrier => not_primary(replica, identity, here, None),
        GetError::Behind => not_primary(replica, identity, here, Some(here.as_u128())),
        GetError::Stopped(why) => stopped(replica, identity, why),
        GetError::Read(e) => crate::shard_ops::read_error(e),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::BTreeMap;
    use thoth_engine::fs::{FsError, FsFile, RealFs};
    use thoth_engine::log::Engine;

    /// A Delete job's resolver goes on past each Batch committed, holds where nothing was
    /// proposed, and begins again from its Replica's log after an outcome it does not know or
    /// that took another's place, so a Batch whose answer was lost never commits past where it
    /// reads on (INVARIANTS.md RS11).
    #[test]
    fn a_job_resolver_s_session_goes_on_past_what_committed_and_ends_at_what_it_does_not_know() {
        let s = Session {
            term: 3,
            from: 40,
            last: 0,
        };
        assert_eq!(s.consumed(), 40);
        let written = |last_seq| {
            Ok(Written {
                appended: thoth_engine::log::Appended {
                    ack: thoth_engine::log::Ack {
                        first_seq: last_seq,
                        last_seq,
                    },
                    deduped: false,
                },
                entry: Some(EntryId {
                    primary_term: 3,
                    index: 9,
                }),
                wal_commit: Duration::ZERO,
                canonical_commit: Duration::ZERO,
            })
        };
        let on = s.after(&written(57)).expect("goes on");
        assert_eq!((on.term, on.last, on.consumed()), (3, 57, 57));
        // Deduplicated against a Batch committed earlier, its Ack the earlier one's: no lower.
        let deduped = on.after(&written(12)).expect("goes on");
        assert_eq!((deduped.last, deduped.consumed()), (57, 57));
        let nothing_proposed = [
            WriteError::Backpressure { retry_after: None },
            WriteError::Refused(thoth_engine::log::AppendError::EmptyOpId),
            WriteError::TooLarge {
                bytes: 9,
                budget: 1,
            },
        ];
        for e in nothing_proposed {
            assert_eq!(on.after(&Err(e)), Some(on));
        }
        let unknown_or_refused = [
            WriteError::Unknown { leader: None },
            WriteError::NotPrimaryReplica { leader: Some(2) },
            WriteError::OpIdConflict {
                entry: EntryId {
                    primary_term: 3,
                    index: 10,
                },
            },
            WriteError::Stopped("shut down".into()),
        ];
        for e in unknown_or_refused {
            let why = e.to_string();
            assert_eq!(on.after(&Err(e)), None, "{why}");
        }
    }

    /// `server.replication_heartbeat` at its default, 1 s, builds `group::config` as it is, and
    /// the step-down margin stays 12 s; at 5 s, the election timeout, the margin and the lease
    /// follow, and Pre-Vote stays on. A timing of two values, as a change rolls out, beats at
    /// the first and reckons the election timeouts, the lease and the margin from the second.
    #[test]
    fn the_default_heartbeat_builds_the_groups_configuration_unchanged() {
        let default = crate::config::ServerConfig::default().replication_heartbeat;
        let beaten = beat(&group::config(), Timing::of(default.as_millis() as u64));
        assert_eq!(format!("{beaten:?}"), format!("{:?}", group::config()));
        assert_eq!(quorum_lost_after(&beaten), group::QUORUM_LOST_AFTER);
        let timings = |c: &openraft::Config| {
            let ms = (c.heartbeat_interval, c.election_timeout_min);
            (ms, c.election_timeout_max)
        };
        let five = beat(&group::config(), Timing::of(5_000));
        assert_eq!(timings(&five), ((5_000, 15_000), 20_000));
        assert_eq!(quorum_lost_after(&five), Duration::from_secs(60));
        assert_eq!(five.enable_pre_vote, Some(true));
        assert_eq!(
            five.max_payload_entries,
            group::config().max_payload_entries
        );
        let rolling = Timing {
            heartbeat_ms: 1_000,
            election_ms: 5_000,
        };
        let rolling = beat(&group::config(), rolling);
        assert_eq!(timings(&rolling), ((1_000, 15_000), 20_000));
        assert_eq!(quorum_lost_after(&rolling), Duration::from_secs(60));
    }

    /// A Node whose own setting is not the Catalog's heartbeat builds its groups from the
    /// Catalog's, and warns that its setting is not used; one whose Catalog records none, from
    /// its own, as before, with no warning.
    #[test]
    fn a_node_whose_setting_is_not_the_catalog_s_heartbeat_runs_the_catalog_s_and_warns() {
        let dir = tempfile::tempdir().unwrap();
        let log = dir.path().join("log");
        let file = Arc::new(std::fs::File::create(&log).unwrap());
        let logs = crate::json_logs(file, crate::log_filter(None).unwrap());
        let node = Uuid::from_u128(1);
        let catalog = Catalog {
            replication_heartbeat_ms: Some(200),
            ..Catalog::default()
        };
        // Below the level that lets it commit a timing, it runs what the Catalog gives.
        let started = |catalog: &Catalog| {
            let snapshot = || Some(Arc::new(catalog.clone()));
            let timing = decide(
                node,
                1_000,
                MOMENT,
                snapshot,
                |_, _| unreachable!(),
                || false,
            );
            let timing = timing.unwrap();
            let set = catalog.replication_heartbeat_ms;
            (timing, beating_at(&group::config(), set, 1_000, timing))
        };
        let (timing, config) = tracing::subscriber::with_default(logs, || started(&catalog));
        assert_eq!(timing, Timing::of(200));
        assert_eq!(config.heartbeat_interval, 200);
        let logged = std::fs::read_to_string(&log).unwrap();
        let warned = "server.replication_heartbeat is not the Catalog's";
        assert_eq!(logged.matches(warned).count(), 1, "{logged}");
        assert!(logged.contains("\"catalog_ms\":200"), "{logged}");
        // A Catalog of before: the Node's own, unwarned.
        let log = dir.path().join("before");
        let file = Arc::new(std::fs::File::create(&log).unwrap());
        let logs = crate::json_logs(file, crate::log_filter(None).unwrap());
        let (timing, _) = tracing::subscriber::with_default(logs, || started(&Catalog::default()));
        assert_eq!(timing, Timing::of(1_000));
        let logged = std::fs::read_to_string(&log).unwrap();
        assert!(!logged.contains(warned), "{logged}");
    }

    const MOMENT: Duration = Duration::from_millis(100);

    /// Nodes 1 to 3 at the cluster level that records timings, the Catalog's heartbeat `set`,
    /// each running `all`.
    fn rolled(set: u64, all: Timing) -> Mutex<Catalog> {
        let nodes: Vec<Uuid> = (1..=3).map(Uuid::from_u128).collect();
        let record = crate::catalog::NodeRecord {
            addr: crate::catalog::NodeAddr::default(),
            state: crate::catalog::NodeState::Active,
            voter: true,
            joined: 0,
        };
        Mutex::new(Catalog {
            version: 10,
            level: Some(Level::HEARTBEAT),
            nodes: nodes.iter().map(|id| (*id, record.clone())).collect(),
            replication_heartbeat_ms: Some(set),
            heartbeats_in_use: nodes.iter().map(|id| (*id, all)).collect(),
            ..Catalog::default()
        })
    }

    /// [`decide`] for Node `node`, set to 1 s, through `catalog` as its Leader commits.
    fn decided_on(catalog: &Mutex<Catalog>, node: u128) -> Timing {
        let snapshot = || Some(Arc::new(lock(catalog).clone()));
        let commit = |change, _| {
            let mut held = lock(catalog);
            let mut next = held.clone();
            let version = next.apply(change).map_err(CatalogError::Refused)?;
            *held = next;
            Ok(version)
        };
        decide(
            Uuid::from_u128(node),
            1_000,
            MOMENT,
            snapshot,
            commit,
            || false,
        )
        .unwrap()
    }

    /// Finding 1 of the review: a Node runs the timing it proposed only once the Catalog
    /// committed it, checked against every other's, so two changes of the heartbeat in a row
    /// never leave two Nodes on timings one of which elects between the other's heartbeats.
    /// The Catalog refuses a timing not safe with another Node's.
    #[test]
    fn two_changes_of_the_heartbeat_in_a_row_leave_no_two_nodes_on_timings_unsafe_together() {
        let rolled_out = Timing {
            heartbeat_ms: 1_000,
            election_ms: 5_000,
        };
        // 1 s to 5 s rolled out once: every Node runs the pair.
        let catalog = rolled(5_000, rolled_out);
        // Node 1 restarts: every other Node's pair fits 5 s, so it runs 5 s alone, committed.
        let first = decided_on(&catalog, 1);
        assert_eq!(first, Timing::of(5_000));
        // The operator sets 1 s again; Node 2 restarts, and reckons with Node 1's 5 s.
        lock(&catalog)
            .apply(Change::ReplicationHeartbeat { ms: 1_000 })
            .unwrap();
        let second = decided_on(&catalog, 2);
        assert!(second.safe_with(first), "{second:?} beside {first:?}");
        assert_eq!(second, rolled_out);
        let in_use = |node| lock(&catalog).heartbeats_in_use[&Uuid::from_u128(node)];
        assert_eq!((in_use(1), in_use(2)), (first, second));
        // What is not safe with a timing committed is refused, changing nothing.
        let alone = Change::HeartbeatInUse {
            node: Uuid::from_u128(3),
            timing: Timing::of(1_000),
        };
        let refused = lock(&catalog).clone().apply(alone).unwrap_err();
        assert!(refused.contains("is not safe with Node"), "{refused}");
    }

    /// A Node no Catalog Leader answers runs its committed timing widened by the one it
    /// proposed, which may commit still; refused as the Catalog stands, the same at once. One
    /// that committed none asks until a Leader commits it.
    #[test]
    fn a_node_the_catalog_does_not_answer_runs_its_committed_timing_widened_by_its_proposal() {
        let catalog = rolled(1_000, Timing::of(1_000));
        lock(&catalog)
            .apply(Change::ReplicationHeartbeat { ms: 5_000 })
            .unwrap();
        let held = Arc::new(lock(&catalog).clone());
        let unanswered = |_, _| Err(CatalogError::Unavailable("no Leader".into()));
        let node = Uuid::from_u128(1);
        let widened = Timing {
            heartbeat_ms: 1_000,
            election_ms: 5_000,
        };
        let snapshot = || Some(Arc::clone(&held));
        assert_eq!(
            decide(node, 1_000, MOMENT, snapshot, unanswered, || false),
            Some(widened)
        );
        let refusing = |_, _| Err(CatalogError::Refused("no".into()));
        let at_once = Instant::now();
        assert_eq!(
            decide(
                node,
                1_000,
                Duration::from_secs(60),
                snapshot,
                refusing,
                || false
            ),
            Some(widened)
        );
        assert!(at_once.elapsed() < Duration::from_secs(5));
        // None committed: it asks on until one commits it.
        let mut none = (*held).clone();
        none.heartbeats_in_use.remove(&node);
        let asked = AtomicU64::new(0);
        let later = |_, _| match asked.fetch_add(1, Ordering::Relaxed) {
            0..=4 => Err(CatalogError::Unavailable("no Leader".into())),
            _ => Ok(11),
        };
        let none = Arc::new(none);
        let timing = decide(
            node,
            1_000,
            MOMENT,
            || Some(Arc::clone(&none)),
            later,
            || false,
        );
        assert_eq!(timing, Some(widened), "the pair, as the others run 1 s");
        assert_eq!(asked.load(Ordering::Relaxed), 6);
    }

    /// thoth-ng-5eyq.79: a Node that committed no timing, asking on while no Catalog Leader
    /// answers, decides nothing once the start that asks is stopped, whatever its window.
    #[test]
    fn a_node_that_committed_no_timing_decides_nothing_once_its_start_is_stopped() {
        let node = Uuid::from_u128(1);
        let mut none = lock(&rolled(1_000, Timing::of(1_000))).clone();
        none.heartbeats_in_use.remove(&node);
        let none = Arc::new(none);
        let unanswered = |_, _| Err(CatalogError::Unavailable("no Leader is known".into()));
        let stopped = Instant::now() + Duration::from_millis(300);
        let overtaken = || Instant::now() >= stopped;
        let snapshot = || Some(Arc::clone(&none));
        let within = Duration::from_secs(60);
        assert_eq!(
            decide(node, 1_000, within, snapshot, unanswered, overtaken),
            None
        );
        assert!(stopped.elapsed() < Duration::from_secs(1));
    }

    /// thoth-ng-5eyq.79: each ask of the Catalog waits a second at most, so a decision whose
    /// commit hangs, as on a Catalog Leader that takes the entry and does not answer, ends soon
    /// once its start is stopped, or its groups dropped as the Node stops, not past the whole
    /// of `DECIDE_WITHIN` one ask could wait.
    #[test]
    fn a_decision_whose_commit_hangs_ends_soon_once_its_start_is_stopped() {
        let node = Uuid::from_u128(1);
        let mut none = lock(&rolled(1_000, Timing::of(1_000))).clone();
        none.heartbeats_in_use.remove(&node);
        let none = Arc::new(none);
        let hung = |_, within| {
            std::thread::sleep(within);
            Err(CatalogError::Unavailable("not answered".into()))
        };
        let stopped = Instant::now() + Duration::from_millis(300);
        let overtaken = || Instant::now() >= stopped;
        let snapshot = || Some(Arc::clone(&none));
        let decided = decide(node, 1_000, DECIDE_WITHIN, snapshot, hung, overtaken);
        assert_eq!(decided, None);
        assert!(
            stopped.elapsed() < Duration::from_secs(2),
            "{:?}",
            stopped.elapsed()
        );
    }

    /// thoth-ng-5eyq.79: a Replica whose start waits behind another Replica's decision of the
    /// timing, which a Node that committed none makes as long as no Catalog Leader answers, is
    /// stopped at once: it leaves no member and lets its Shard go, where its stop waited
    /// `LET_GO_WITHIN` with its Shard open, while a drop removed its files.
    #[test]
    fn a_replica_waiting_behind_another_s_decision_stops_at_once_and_lets_its_shard_go() {
        let dir = tempfile::tempdir().unwrap();
        let fs: Arc<dyn Fs> = Arc::new(thoth_engine::fs::RealFs);
        let network = crate::transport::InMemoryNetwork::new(1, Default::default());
        let n = Uuid::from_u128;
        let groups = Groups::new(
            n(2),
            Arc::clone(&fs),
            network.transport("2"),
            Weak::new(),
            &EngineConfig::default(),
            Arc::default(),
        );
        let directories = dir.path().join("directories");
        let engine = thoth_engine::log::Engine::open(&directories, EngineConfig::default());
        let engine = engine.unwrap();
        let identity = ShardIdentity {
            tenant_id: 1,
            collection_id: 2,
            shard_id: 1,
        };
        let root = dir.path().join("collections/c/shard-1");
        let clock = Arc::new(SystemClock);
        let shard = engine.open_shard(Arc::clone(&fs), &root, identity, clock.clone());
        let shard = Arc::new(shard.unwrap());
        let placement = Placement {
            engine,
            fs,
            root: root.clone(),
            identity,
            clock,
            record: dir.path().join("replicas/c/shard-1"),
        };
        // Another Replica's open decides, as long as no Catalog Leader answers.
        let deciding = lock(&groups.timed.deciding);
        let published: Published = Arc::new(|_| unreachable!("no Replica opens"));
        let (wal, voters) = (root.join("wal"), BTreeSet::from([n(2)]));
        let start = (identity, 2, Arc::clone(&shard), placement, wal);
        let under = (0, Start::Member);
        groups.start(
            start.0, start.1, start.2, start.3, start.4, &voters, published, under,
        );
        std::thread::sleep(Duration::from_millis(300));
        let began = Instant::now();
        groups.stop(identity);
        assert!(
            began.elapsed() < Duration::from_secs(5),
            "{:?}",
            began.elapsed()
        );
        assert!(!lock(&groups.members).contains_key(&identity));
        assert_eq!(Arc::strong_count(&shard), 1);
        drop(deciding);
    }

    /// thoth-ng-5eyq.83: a Node whose timing commits only after a Catalog election, 3 s, as the
    /// Catalog Leader's stop in a rolling restart calls one, runs the timing committed, not its
    /// committed one widened, which it fell back on at 2 s and kept until its next restart.
    #[test]
    fn a_timing_committed_after_a_catalog_election_is_the_one_run() {
        // 1 s lowered to 100 ms, Node 3 restarted last: Node 1, restarted again, runs 100 ms alone.
        let widened = Timing {
            heartbeat_ms: 100,
            election_ms: 1_000,
        };
        let catalog = rolled(100, widened);
        lock(&catalog)
            .heartbeats_in_use
            .insert(Uuid::from_u128(3), Timing::of(100));
        let elected = Instant::now() + Duration::from_secs(3);
        let commit = |change, _| {
            if Instant::now() < elected {
                return Err(CatalogError::Unavailable("no Leader is known".into()));
            }
            let mut held = lock(&catalog);
            let version = held.apply(change).map_err(CatalogError::Refused)?;
            Ok(version)
        };
        let snapshot = || Some(Arc::new(lock(&catalog).clone()));
        let node = Uuid::from_u128(1);
        let decided = decide(node, 1_000, DECIDE_WITHIN, snapshot, commit, || false);
        assert_eq!(decided, Some(Timing::of(100)));
        assert_eq!(lock(&catalog).heartbeats_in_use[&node], Timing::of(100));
    }

    /// A step that keeps failing waits twice as long after each failure, up to [`RETRY_CAP`],
    /// and is warned of at its first failure only, within [`WARN_EVERY`]; it is due again only
    /// once its wait is over.
    #[test]
    fn a_step_that_keeps_failing_waits_longer_each_time_and_is_warned_of_once() {
        let mut backoff = Backoff::default();
        assert!(backoff.due());
        let (mut waits, mut warned) = (Vec::new(), Vec::new());
        for _ in 0..8 {
            warned.push(backoff.failed());
            waits.push(backoff.wait().as_millis());
        }
        assert_eq!(
            waits,
            [500, 1_000, 2_000, 4_000, 8_000, 15_000, 15_000, 15_000]
        );
        assert_eq!(
            warned,
            [true, false, false, false, false, false, false, false]
        );
        assert!(!backoff.due());
    }

    /// thoth-ng-5eyq.26.5: openraft asks a Replica's backoff once a first Shard snapshot to it
    /// failed and takes each later wait from it while they fail, whatever each fails by. One the
    /// Replica's import refused is waited for longer each time, and no shorter than it took, up to
    /// [`SNAPSHOT_REFUSED_AT_MOST`]; one not answered for openraft's moment, whichever came first.
    #[test]
    fn a_shard_snapshot_refused_is_sent_again_later_each_time_and_one_not_answered_at_once_whichever_came_first(
    ) {
        let groups = groups_of(Uuid::from_u128(1));
        let to = || groups.network(shard_of(1), 0).to(2);
        let (quick, ms) = (Duration::from_millis(1), Duration::from_millis);
        // Refused first.
        let mut replica = to();
        assert!(replica.failed(true, quick), "warned of");
        let mut waits = replica.backoff().unwrap();
        assert_eq!(waits.next(), Some(ms(500)));
        assert!(!replica.failed(false, quick));
        assert_eq!(waits.next(), Some(SNAPSHOT_AGAIN_AFTER));
        assert!(!replica.failed(true, quick), "warned of again at once");
        assert_eq!(waits.next(), Some(ms(1_000)));
        // Not answered first.
        let mut replica = to();
        assert!(!replica.failed(false, quick));
        let mut waits = replica.backoff().unwrap();
        assert_eq!(waits.next(), Some(SNAPSHOT_AGAIN_AFTER));
        assert_eq!(waits.next(), Some(SNAPSHOT_AGAIN_AFTER));
        assert!(replica.failed(true, quick));
        assert_eq!(waits.next(), Some(ms(500)));
        replica.failed(true, ms(40_000));
        assert_eq!(waits.next(), Some(ms(40_000)), "shorter than it took");
        replica.failed(true, Duration::from_secs(3 * 3_600));
        assert_eq!(waits.next(), Some(SNAPSHOT_REFUSED_AT_MOST), "hours more");
        replica.failed(false, quick);
        assert_eq!(waits.next(), Some(SNAPSHOT_AGAIN_AFTER));
    }

    /// An Engine under `dir`.
    fn engine_in(dir: &Path) -> Engine {
        Engine::open(&dir.join("directories"), EngineConfig::default()).unwrap()
    }

    /// Starts the Replica of Shard `shard_id` under `dir`, the only one of its group, on `groups`,
    /// whose timing is decided. Its Shard, as its host holds it until the Replica does.
    fn start_one(groups: &Groups, engine: &Engine, dir: &Path, shard_id: u32) -> Arc<Shard> {
        start_as(groups, engine, dir, shard_id, groups.node.as_u128())
    }

    /// [`start_one`], its Replica under `id`: a Search-only Replica's where not its Node's.
    fn start_as(
        groups: &Groups,
        engine: &Engine,
        dir: &Path,
        shard_id: u32,
        id: NodeId,
    ) -> Arc<Shard> {
        let (fs, identity): (Arc<dyn Fs>, _) = (Arc::new(RealFs), shard_of(shard_id));
        let root = dir.join(format!("collections/c/shard-{shard_id}"));
        let clock = Arc::new(SystemClock);
        let open = engine.open_replicated_shard(Arc::clone(&fs), &root, identity, clock.clone());
        let shard = Arc::new(open.unwrap());
        let placement = Placement {
            engine: engine.clone(),
            fs,
            root: root.clone(),
            identity,
            clock,
            record: dir.join(format!("replicas/c/shard-{shard_id}")),
        };
        let published: Published = Arc::new(|_| unreachable!("nothing is installed"));
        groups.start(
            identity,
            id,
            Arc::clone(&shard),
            placement,
            root.join("wal"),
            &BTreeSet::from([groups.node]),
            published,
            (0, Start::Member),
        );
        shard
    }

    fn until(what: &str, is: impl Fn() -> bool) {
        let began = Instant::now();
        while !is() {
            assert!(began.elapsed() < Duration::from_secs(30), "{what}");
            std::thread::sleep(Duration::from_millis(10));
        }
    }

    /// The groups of a Node alone, their timing decided, no Replica started yet.
    fn timed_groups() -> Groups {
        let groups = groups_of(Uuid::from_u128(2));
        let decided = (Timing::of(1_000), group::config());
        assert!(groups.timed.decided.set(decided).is_ok());
        groups
    }

    /// The groups of a Node alone, its one Replica, of Shard 1, running as the Primary Replica.
    fn one_replica(dir: &Path) -> (Groups, Arc<Replica>) {
        let groups = timed_groups();
        let _host = start_one(&groups, &engine_in(dir), dir, 1);
        until("it runs", || !groups.running_replicas().is_empty());
        let (_, replica) = groups.running_replicas().pop().unwrap();
        (groups, replica)
    }

    /// Files on the disk, but that each open of a Replication WAL waits, as it lists its segments,
    /// while `held`; then it fails, or panics, for each of `fail` left.
    struct HeldOpens {
        held: AtomicBool,
        fail: AtomicU64,
        /// Those waiting now, and the most that did at once.
        now: Mutex<(Vec<PathBuf>, usize)>,
    }

    impl HeldOpens {
        /// The groups of a Node alone over it, no Replica started yet.
        fn groups() -> (Arc<Self>, Groups) {
            let fs = Arc::new(Self {
                held: AtomicBool::new(true),
                fail: AtomicU64::new(0),
                now: Mutex::default(),
            });
            let mut groups = groups_of(Uuid::from_u128(2));
            groups.fs = Arc::clone(&fs) as Arc<dyn Fs>;
            let decided = (Timing::of(1_000), group::config());
            assert!(groups.timed.decided.set(decided).is_ok());
            (fs, groups)
        }

        /// Of the Shards `of`, those whose start does not open yet, once [`OPENING`] do.
        fn waiting(&self, of: std::ops::RangeInclusive<u32>) -> Vec<u32> {
            until("as many open as may", || lock(&self.now).0.len() >= OPENING);
            std::thread::sleep(Duration::from_millis(300));
            let now = lock(&self.now).0.clone();
            let opens = |s: &u32| now.iter().any(|d| d.ends_with(format!("shard-{s}/wal")));
            of.filter(|s| !opens(s)).collect()
        }
    }

    impl Fs for HeldOpens {
        fn list(&self, dir: &Path) -> Result<Vec<String>, FsError> {
            if dir.ends_with("wal") {
                let waiting = {
                    let mut now = lock(&self.now);
                    now.0.push(dir.to_owned());
                    now.1 = now.1.max(now.0.len());
                    move || lock(&self.now).0.retain(|d| d != dir)
                };
                while self.held.load(Ordering::SeqCst) {
                    std::thread::sleep(Duration::from_millis(5));
                }
                waiting();
                let left = (self.fail)
                    .try_update(Ordering::SeqCst, Ordering::SeqCst, |n| n.checked_sub(1));
                match left {
                    Ok(n) if n % 2 == 0 => return Err(std::io::Error::other("injected").into()),
                    Ok(_) => panic!("injected: a panic opening a Replication WAL"),
                    Err(_) => {}
                }
            }
            RealFs.list(dir)
        }
        fn create(&self, path: &Path) -> Result<Box<dyn FsFile>, FsError> {
            RealFs.create(path)
        }
        fn open(&self, path: &Path) -> Result<Box<dyn FsFile>, FsError> {
            RealFs.open(path)
        }
        fn open_append(&self, path: &Path) -> Result<Box<dyn FsFile>, FsError> {
            RealFs.open_append(path)
        }
        fn rename(&self, from: &Path, to: &Path) -> Result<(), FsError> {
            RealFs.rename(from, to)
        }
        fn remove(&self, path: &Path) -> Result<(), FsError> {
            RealFs.remove(path)
        }
        fn create_dir_all(&self, path: &Path) -> Result<(), FsError> {
            RealFs.create_dir_all(path)
        }
        fn sync_dir(&self, dir: &Path) -> Result<(), FsError> {
            RealFs.sync_dir(dir)
        }
    }

    /// thoth-ng-5eyq.26.4: a Node opens [`OPENING`] Replication WALs at once, each read whole a
    /// segment at a time, however many Shards it starts; and a turn is given back by an open that
    /// fails or panics, so the Shards after it open. Fails with no turn waited for, all nine at
    /// once, and with one kept by an open that fails, where no other opens.
    #[test]
    fn a_node_opens_four_replication_wals_at_once_whatever_becomes_of_them() {
        let dir = tempfile::tempdir().unwrap();
        let (fs, groups) = HeldOpens::groups();
        let engine = engine_in(dir.path());
        let start = |s| start_one(&groups, &engine, dir.path(), s);
        let _hosts: Vec<_> = (1..=9).map(start).collect();
        assert_eq!(fs.waiting(1..=9).len(), 9 - OPENING);
        fs.fail.store(OPENING as u64, Ordering::SeqCst);
        fs.held.store(false, Ordering::SeqCst);
        let failed = |m: &&Member| matches!(m, Member::Failed);
        let failed = || lock(&groups.members).values().filter(failed).count();
        until("those that failed known, those after them running", || {
            (failed(), groups.running_replicas().len()) == (OPENING, 9 - OPENING)
        });
        assert_eq!(lock(&fs.now).1, OPENING, "at once");
    }

    /// thoth-ng-5eyq.26.4: a start that waits its turn to open its Replication WAL holds its
    /// Shard's gate, which its stop waits for: the stop ends the wait and returns while every open
    /// before it is still held, and the Shard is let go of; another start waiting keeps its place.
    /// Fails with the turn waited for whatever stops it: the stop waits behind them all.
    #[test]
    fn a_start_waiting_its_turn_to_open_is_let_go_of_at_once_by_its_stop() {
        let dir = tempfile::tempdir().unwrap();
        let (fs, groups) = HeldOpens::groups();
        let engine = engine_in(dir.path());
        let start = |s| start_one(&groups, &engine, dir.path(), s);
        let hosts: Vec<_> = (1..=6).map(start).collect();
        let waiting = fs.waiting(1..=6);
        assert_eq!(waiting.len(), 2);
        let (told, stopped) = std::sync::mpsc::channel();
        std::thread::scope(|s| {
            s.spawn(|| {
                groups.stop(shard_of(waiting[0]));
                told.send(()).unwrap();
            });
            let stopped = stopped.recv_timeout(Duration::from_secs(30));
            let held = lock(&fs.now).0.len();
            // Before the assertions, or the stop never ends where they fail.
            fs.held.store(false, Ordering::SeqCst);
            assert!(stopped.is_ok(), "the stop waits behind the opens held");
            assert_eq!(held, OPENING);
        });
        assert_eq!(Arc::strong_count(&hosts[waiting[0] as usize - 1]), 1);
        until("the others run", || groups.running_replicas().len() == 5);
        assert!(groups.replica(shard_of(waiting[1])).is_ok());
    }

    /// thoth-ng-5eyq.130: a Replica that had a Replication WAL to read back as its Node started is
    /// named until it runs, its start overtaken by another meanwhile too; one new here never is, nor
    /// one that ran and is reopened. Fails with one named only while it starts, or whenever it does.
    #[test]
    fn a_replica_is_named_from_its_node_s_start_until_it_first_read_its_log_back() {
        let dir = tempfile::tempdir().unwrap();
        let engine = engine_in(dir.path());
        let named = |groups: &Groups| groups.returning().0 == HashSet::from([shard_of(1)]);
        {
            let (fs, groups) = HeldOpens::groups();
            let _host = start_one(&groups, &engine, dir.path(), 1);
            assert!(groups.returning().0.is_empty(), "new");
            fs.held.store(false, Ordering::SeqCst);
            until("it runs", || groups.running_replicas().len() == 1);
            groups.stop(shard_of(1));
        }
        let (fs, groups) = HeldOpens::groups();
        let reopened = start_one(&groups, &engine, dir.path(), 1);
        assert!(named(&groups));
        until("it opens", || lock(&fs.now).0.len() == 1);
        std::thread::scope(|s| {
            let stop = s.spawn(|| groups.stop(shard_of(1)));
            until("out of the members", || lock(&groups.members).is_empty());
            let still = named(&groups);
            // Before the assertion, or the stop never ends where it fails.
            fs.held.store(false, Ordering::SeqCst);
            stop.join().unwrap();
            assert!(still, "stopped to be reopened");
        });
        assert!(named(&groups));
        drop(reopened);
        fs.held.store(true, Ordering::SeqCst);
        let again = start_one(&groups, &engine, dir.path(), 1);
        assert!(named(&groups));
        fs.held.store(false, Ordering::SeqCst);
        until("it runs", || groups.running_replicas().len() == 1);
        until("named no more", || groups.returning().0.is_empty());
        groups.stop(shard_of(1));
        drop(again);
        fs.held.store(true, Ordering::SeqCst);
        let _host = start_one(&groups, &engine, dir.path(), 1);
        assert!(groups.returning().0.is_empty(), "it ran before");
        fs.held.store(false, Ordering::SeqCst);
        until("it runs", || groups.running_replicas().len() == 1);
    }

    /// thoth-ng-5eyq.134: a Node waits for its Replicas to catch up with their groups for
    /// [`CATCH_UP_WITHIN`] after the last of them read back its Replication WAL, then for none, and
    /// says once which. Fails with no bound, or one counted from each.
    #[test]
    fn replicas_that_do_not_catch_up_are_waited_for_five_minutes_and_warned_of_once() {
        let groups = groups_of(Uuid::from_u128(2));
        let set = |s, r| {
            lock(&groups.returning).insert(shard_of(s), r);
        };
        let ago = |by: Duration| Returning::Behind(Instant::now() - by);
        let dir = tempfile::tempdir().unwrap();
        let log = dir.path().join("log");
        let file = Arc::new(std::fs::File::create(&log).unwrap());
        let logs = crate::json_logs(file, crate::log_filter(None).unwrap());
        let _logs = tracing::subscriber::set_default(logs);
        set(1, ago(CATCH_UP_WITHIN * 2));
        set(2, Returning::Reading);
        let (one, two) = (shard_of(1), shard_of(2));
        assert_eq!(groups.returning(), ([two].into(), [one].into()));
        set(2, ago(CATCH_UP_WITHIN - Duration::from_secs(30)));
        assert_eq!(groups.returning(), ([].into(), [one, two].into()));
        set(2, ago(CATCH_UP_WITHIN));
        for _ in 0..2 {
            assert_eq!(groups.returning(), ([].into(), [].into()));
        }
        let log = std::fs::read_to_string(&log).unwrap();
        assert_eq!(log.matches("\"WARN\"").count(), 1, "{log}");
        assert!(log.contains(&one.label()) && log.contains(&two.label()));
        // Placed elsewhere as it was read back, one is waited for no more, by the bound either.
        set(1, ago(CATCH_UP_WITHIN));
        set(2, Returning::Reading);
        let placed = |shard_id, on| {
            let mut s = shard(on, &BTreeMap::new(), None);
            s.shard_id = shard_id;
            s
        };
        let mut c = collection(Vec::new());
        c.shards = vec![placed(1, [1, 2, 3]), placed(2, [1, 3, 4])];
        let catalog = Catalog {
            collections: vec![c],
            ..Default::default()
        };
        assert_eq!(groups.returning(), ([two].into(), [one].into()));
        groups.prune(&catalog);
        assert_eq!(groups.returning(), ([].into(), [].into()));
        assert_eq!(lock(&groups.returning).len(), 2);
    }

    /// thoth-ng-5eyq.26.4: starts that wait for their Shards' gates, each held by a stop that does
    /// not end, as on a stalled disk, keep no turn to open: another Shard opens meanwhile. Fails
    /// with the turn taken before the gate: as many as there are turns, and no other ever opens.
    #[test]
    fn starts_waiting_for_a_stuck_stop_keep_no_other_shard_from_opening() {
        let dir = tempfile::tempdir().unwrap();
        let (fs, groups) = HeldOpens::groups();
        fs.held.store(false, Ordering::SeqCst);
        let engine = engine_in(dir.path());
        let start = |s| start_one(&groups, &engine, dir.path(), s);
        let stuck = 1..=OPENING as u32;
        let gates = stuck
            .clone()
            .map(|s| groups.gate(shard_of(s)).try_lock_owned());
        let gates: Vec<_> = gates.map(Result::unwrap).collect();
        let mut hosts: Vec<_> = stuck.map(start).collect();
        std::thread::sleep(Duration::from_millis(300));
        let other = OPENING as u32 + 1;
        hosts.push(start(other));
        until("the other runs", || groups.replica(shard_of(other)).is_ok());
        assert_eq!(groups.running_replicas().len(), 1);
        drop(gates);
        until("all run", || groups.running_replicas().len() == hosts.len());
    }

    /// thoth-ng-5eyq.26.5: a chunk of a Shard snapshot sent again is answered as it was, one out
    /// of order refused, and a transfer another's turn replaced takes no more. A transfer
    /// is given up as idle once its sender was not heard for [`SNAPSHOT_IDLE`]: a chunk sent
    /// again is heard, and one whose chunk or end is being taken is not idle, however long its
    /// disk holds it. None begins to a Replica stopped, under a vote behind the Replica's, or by a
    /// chunk whose turn was not asked for.
    #[test]
    fn a_shard_snapshot_s_chunk_sent_again_is_answered_and_keeps_its_transfer_and_none_is_idle_while_taken(
    ) {
        let dir = tempfile::tempdir().unwrap();
        let (groups, replica) = one_replica(dir.path());
        let identity = shard_of(1);
        // The Replica's own, never behind it.
        let vote = || replica.raft().metrics().borrow_watched().vote;
        let runtime = tokio::runtime::Runtime::new().unwrap();
        let none = || ciborium::Value::Bytes(Vec::new());
        let ask = |transfer, vote| groups.takes_snapshot(identity, &replica, transfer, vote);
        let chunk = |transfer, n: u64| {
            let taking = groups.taking(identity, &replica, transfer, 0)?;
            runtime.block_on(taking.chunk(n, none()))
        };
        let refused = |answer: Result<Imported<()>, String>, why: &str| {
            let said = answer.unwrap_err();
            assert!(said.contains(why), "{said}");
        };
        refused(chunk(7, 0), "not begun here");
        until("it stood for election", || vote().leader_id.term > 0);
        let stale = ask(7, VoteOf::<Types>::new(0, 9)).unwrap_err();
        assert!(stale.contains("behind this Replica's"), "{stale}");
        refused(chunk(7, 0), "not begun here");
        assert_eq!(ask(7, vote()), Ok(Turn::Yours));
        assert_eq!(chunk(7, 0), Ok(Ok(())));
        assert_eq!(chunk(7, 1), Ok(Ok(())));
        assert_eq!(chunk(7, 1), Ok(Ok(())), "sent again");
        assert_eq!(chunk(7, 0), Ok(Ok(())), "its first sent again");
        refused(chunk(7, 3), "where chunk 2 comes next");
        // Not heard for as long as an idle one.
        let silence = || {
            let long_ago = Instant::now().checked_sub(SNAPSHOT_IDLE).unwrap();
            lock(&groups.incoming).get_mut(&identity).unwrap().heard = long_ago;
        };
        let catalog = Catalog::default();
        silence();
        assert_eq!(chunk(7, 1), Ok(Ok(())), "heard again");
        groups.prune(&catalog);
        assert_eq!(chunk(7, 2), Ok(Ok(())), "kept, as it was heard");
        let state = Arc::clone(&lock(&groups.incoming)[&identity].state);
        let being_taken = state.try_lock().unwrap();
        silence();
        groups.prune(&catalog);
        drop(being_taken);
        assert_eq!(chunk(7, 3), Ok(Ok(())), "kept, as a chunk was being taken");
        silence();
        groups.prune(&catalog);
        refused(chunk(7, 4), "not begun here");
        assert_eq!(ask(8, vote()), Ok(Turn::Yours));
        assert_eq!(chunk(8, 0), Ok(Ok(())));
        assert_eq!(ask(9, vote()), Ok(Turn::Yours));
        refused(chunk(8, 1), "not begun here");
        assert_eq!(chunk(9, 0), Ok(Ok(())));
        // Given up, and its import not done removing what it wrote: the next one must find it.
        let (done, removing) = std::sync::mpsc::channel::<()>();
        let import = std::thread::spawn(move || {
            let _ = removing.recv();
        });
        let state = Arc::clone(&lock(&groups.incoming)[&identity].state);
        *state.try_lock().unwrap() = Transfer::GivenUp(Some(import));
        silence();
        groups.prune(&catalog);
        assert!(matches!(ask(10, vote()), Ok(Turn::Wait { .. })));
        drop(done);
        until("it is forgotten", || {
            groups.prune(&catalog);
            lock(&groups.incoming).is_empty()
        });
        groups.stop(identity);
        assert_eq!(
            ask(10, vote()),
            Err("the receiving Replica stopped".to_owned())
        );
        refused(chunk(9, 1), "not begun here");
    }

    /// thoth-ng-5eyq.125: a Shard snapshot's transfer to a Replica that does not answer holds no
    /// blocking thread of its Node's groups meanwhile: on a runtime of one, another's work runs.
    /// Fails with the thread that reads the chunks waiting for each to be taken.
    #[test]
    fn a_shard_snapshot_s_transfer_not_answered_holds_no_blocking_thread() {
        let dir = tempfile::tempdir().unwrap();
        let (groups, replica) = one_replica(dir.path());
        let delete = thoth_format::RecordBody::DeleteById { pk: b"pk".to_vec() };
        let runtime = tokio::runtime::Builder::new_current_thread()
            .max_blocking_threads(1)
            .enable_all()
            .build()
            .unwrap();
        runtime.block_on(async {
            let leads = |m: &openraft::RaftMetrics<Types>| m.current_leader == Some(m.id);
            let wait = replica.raft().wait(Some(Duration::from_secs(30)));
            wait.metrics(leads, "the Primary Replica").await.unwrap();
            let written = replica.write(b"op".to_vec(), vec![delete], Duration::ZERO);
            written.await.unwrap();
            let snapshot = replica.raft().get_snapshot().await.unwrap().unwrap();
            assert!(snapshot.snapshot.records().unwrap().count() > 3, "chunks");
            // Its Node has no Catalog to find the other's address by: no message is answered.
            let mut network = groups.network(shard_of(1), 0);
            network.chunk_bytes = 1;
            let to = network.to(9);
            let vote = replica.raft().metrics().borrow_watched().vote;
            let bytes = AtomicU64::new(0);
            let sent = to.send_whole(7, vote, snapshot.snapshot, &bytes);
            let others = async {
                // Past what is read ahead.
                tokio::time::sleep(Duration::from_millis(500)).await;
                let ran = tokio::task::spawn_blocking(|| ());
                tokio::time::timeout(Duration::from_secs(10), ran).await
            };
            tokio::select! {
                _ = sent => panic!("given up before {SNAPSHOT_IDLE:?}"),
                ran = others => ran.expect("a blocking thread free").unwrap(),
            }
        });
    }

    /// thoth-ng-5eyq.126: an append, a vote or a role handed over being answered, which waits on its
    /// Node's disk, holds neither the Node's groups nor its Replica: over the in-memory transport it runs on its
    /// sender's runtime, so a Node stopped meanwhile would keep its Engine open past its stop, and
    /// could not start again on its data. Fails with either held until the answer.
    #[test]
    fn a_message_being_answered_holds_none_of_its_node_s_groups() {
        let dir = tempfile::tempdir().unwrap();
        let (groups, replica) = one_replica(dir.path());
        drop(replica);
        let groups = Arc::new(groups);
        let held = Arc::downgrade(&groups);
        let found = Weak::clone(&held);
        let rest: Handler = Arc::new(|_| unreachable!("a group's message"));
        let handler = handler(move || found.upgrade().ok_or("gone".to_owned()), rest);
        let call = |message| {
            handler(cbor(&GroupCall::ShardGroup {
                shard: shard_of(1),
                to: 2,
                message,
                shard_incarnation: 0,
            }))
        };
        // Another Node's, elected since.
        let append = AppendEntriesRequest {
            vote: VoteOf::<Types>::new_committed(1_000, 9),
            prev_log_id: None,
            entries: Vec::new(),
            leader_commit: None,
        };
        // Of an entry not held here, or it is answered as soon as the vote is on the disk.
        let unheld = openraft::type_config::alias::LogIdOf::<Types>::new_term_index(1_000, 1_000);
        let handed = TransferLeaderRequest::new(append.vote, 2, Some(unheld));
        let stands = || VoteRequest::new(VoteOf::<Types>::new(1_001, 9), None);
        let messages = [
            GroupMessage::Append(append),
            GroupMessage::Vote(stands()),
            GroupMessage::PreVote(stands()),
            GroupMessage::TransferLeader(handed),
        ];
        let runtime = tokio::runtime::Runtime::new().unwrap();
        for message in messages {
            let mut answer = call(message);
            let pending = async { futures_util::poll!(&mut answer).is_pending() };
            assert!(runtime.block_on(pending), "answered at once");
            assert_eq!(held.strong_count(), 1);
            // The groups' own, and this one; its probe's too, for as long as one takes.
            until("its Replica let go of", || {
                Arc::strong_count(&groups.running_replicas()[0].1) == 2
            });
        }
    }

    /// thoth-ng-5eyq.26.5: a Shard snapshot its import refuses while its Replica runs is answered
    /// as a lasting refusal, sent again too; one refused as the Replica stops is not, as the next
    /// goes to the one opened again. Fails with every refusal of an import taken for lasting.
    #[test]
    fn a_shard_snapshot_refused_as_its_replica_stops_is_not_refused_lastingly() {
        let dir = tempfile::tempdir().unwrap();
        let (groups, replica) = one_replica(dir.path());
        let vote = || replica.raft().metrics().borrow_watched().vote;
        let runtime = tokio::runtime::Runtime::new().unwrap();
        let chunk = |transfer, n: u64, records: &[u8]| {
            if n == 0 {
                groups.takes_snapshot(shard_of(1), &replica, transfer, vote())?;
            }
            let taking = groups.taking(shard_of(1), &replica, transfer, 0)?;
            runtime.block_on(taking.chunk(n, ciborium::Value::Bytes(records.to_vec())))
        };
        let damaged = [0; 3];
        let why = "chunk 1: a record cut short".to_owned();
        assert_eq!(chunk(7, 0, &[]), Ok(Ok(())));
        assert_eq!(chunk(7, 1, &damaged), Ok(Err(why.clone())));
        assert_eq!(chunk(7, 1, &damaged), Ok(Err(why.clone())), "sent again");
        assert_eq!(chunk(8, 0, &[]), Ok(Ok(())));
        runtime.block_on(replica.shutdown());
        assert_eq!(chunk(8, 1, &damaged), Err(why.clone()));
        assert_eq!(chunk(8, 1, &damaged), Err(why), "sent again");
    }

    /// A Node that answers each ask for a turn as scripted, and takes every chunk and end; the
    /// messages it was sent, by kind and transfer, and how many Shard snapshots of `shard`, their
    /// sender's, were held then.
    struct Scripted {
        turns: Mutex<std::collections::VecDeque<Turn>>,
        sent: Mutex<Vec<(&'static str, u64)>>,
        held: Mutex<Vec<usize>>,
        shard: Arc<Shard>,
    }

    impl Transport for Scripted {
        fn call(&self, _: &str, request: Vec<u8>) -> crate::transport::Answer {
            let call = ciborium::from_reader::<GroupCall, _>(&request[..]).unwrap();
            let GroupCall::ShardGroup { message, .. } = call;
            let taken = Ok::<Imported<()>, String>(Ok(()));
            let (kind, transfer, answer) = match message {
                GroupMessage::TakesSnapshot { transfer, .. } => {
                    let turn = lock(&self.turns).pop_front().expect("one ask more");
                    ("ask", transfer, cbor(&Ok::<_, String>(turn)))
                }
                GroupMessage::SnapshotChunk { transfer, .. } => ("chunk", transfer, cbor(&taken)),
                GroupMessage::SnapshotEnd { transfer, vote } => {
                    let installed = SnapshotResponse::<Types>::new(vote);
                    let installed = Ok::<Imported<_>, String>(Ok(installed));
                    ("end", transfer, cbor(&installed))
                }
                _ => unreachable!("no other message"),
            };
            lock(&self.sent).push((kind, transfer));
            lock(&self.held).push(self.shard.retention_pins().len());
            Box::pin(async move { Ok(answer) })
        }
        fn call_fresh(&self, _: &str, _: Vec<u8>, _: Duration) -> crate::transport::Answer {
            unreachable!("no message of a group goes so")
        }
        fn while_gone(&self, _: &str) -> std::pin::Pin<Box<dyn Future<Output = ()> + Send>> {
            Box::pin(async {})
        }
    }

    /// thoth-ng-5eyq.126: the sender of a Shard snapshot told to wait for its turn drops it, its pin
    /// and its hold on the purge with it, and has openraft capture another once its turn comes, with
    /// no wait before it, however long the one after its last failure: its turn is kept for
    /// [`SNAPSHOT_IDLE`] only. The same transfer then goes, and the next asks under a number of its
    /// own. It tells once that it waits, once as each transfer begins, and warns of nothing, as it
    /// is no failure. Fails with the snapshot kept while it waits, and with the wait left as the
    /// failure set it, ten minutes.
    #[test]
    fn a_sender_told_to_wait_holds_no_shard_snapshot_and_has_one_captured_at_once_as_its_turn_comes(
    ) {
        let dir = tempfile::tempdir().unwrap();
        let (_groups, replica) = one_replica(dir.path());
        let addr = crate::catalog::NodeAddr {
            release: Some(Level::REPLICATION.to_string()),
            ..Default::default()
        };
        let cluster = crate::catalog::Cluster::default();
        let (fs, at) = (Arc::new(RealFs), dir.path().join("catalog"));
        let store = Arc::new(CatalogStore::open(fs, &at, addr, cluster).unwrap());
        let node = store.id().as_u128();
        let reached = || address_of(&store.snapshot(), shard_of(1), node).is_ok();
        until("its address, at the level of Replication", reached);
        let there = Arc::new(Scripted {
            turns: Mutex::default(),
            sent: Mutex::default(),
            held: Mutex::default(),
            shard: replica.shard().unwrap(),
        });
        let network = Network {
            shard: shard_of(1),
            transport: Arc::clone(&there) as Arc<dyn Transport>,
            catalog: Arc::downgrade(&store),
            chunk_bytes: SNAPSHOT_CHUNK_BYTES,
            shard_incarnation: 0,
            cut: Arc::default(),
        };
        // Long enough for a pin to be released.
        let (ahead, again_ms) = (2, 1_000);
        let wait = || Turn::Wait { ahead, again_ms };
        lock(&there.turns).extend([wait(), wait(), Turn::Yours, Turn::Yours, Turn::Yours]);
        let runtime = tokio::runtime::Runtime::new().unwrap();
        let mut to = network.to(node);
        let mut waits = to.backoff().unwrap();
        to.failed(true, Duration::from_secs(3 * 3_600));
        assert_eq!(waits.next(), Some(SNAPSHOT_REFUSED_AT_MOST));
        let mut send = || {
            runtime.block_on(async {
                let leads = |m: &openraft::RaftMetrics<Types>| m.current_leader == Some(m.id);
                let wait = replica.raft().wait(Some(Duration::from_secs(30)));
                wait.metrics(leads, "the Primary Replica").await.unwrap();
                let snapshot = replica.raft().get_snapshot().await.unwrap().unwrap();
                let vote = replica.raft().metrics().borrow_watched().vote;
                let option = RPCOption::new(Duration::from_secs(1));
                let sent = to.full_snapshot(vote, snapshot, std::future::pending(), option);
                sent.await.is_ok()
            })
        };
        let log = dir.path().join("log");
        let file = Arc::new(std::fs::File::create(&log).unwrap());
        let logs = crate::json_logs(file, crate::log_filter(None).unwrap());
        let _logs = tracing::subscriber::set_default(logs);
        assert!(!send(), "told to wait: another is to be captured");
        assert_eq!(waits.next(), Some(Duration::ZERO));
        let asked = std::mem::take(&mut *lock(&there.sent));
        let transfer = asked[0].1;
        assert_eq!(asked, [("ask", transfer); 3]);
        let held = std::mem::take(&mut *lock(&there.held));
        assert_eq!((held[0], held[2]), (1, 0), "while it waits");
        assert!(send(), "its turn came");
        let sent = std::mem::take(&mut *lock(&there.sent));
        assert_eq!(sent.first(), Some(&("ask", transfer)));
        assert_eq!(sent.last(), Some(&("end", transfer)));
        assert!(sent.len() > 2, "{sent:?}");
        assert!(send());
        assert_ne!(lock(&there.sent)[0].1, transfer, "the next transfer");
        let log = std::fs::read_to_string(&log).unwrap();
        let ours = |l: &&str| l.contains("\"thoth_server::groups\"");
        let told = |what: &str| {
            log.lines()
                .filter(ours)
                .filter(|l| l.contains(what))
                .count()
        };
        let (waits, begins) = (
            "a Shard snapshot waits",
            "a Shard snapshot's transfer begins",
        );
        assert_eq!((told(waits), told(begins), told("")), (1, 2, 3), "{log}");
        assert!(!log.contains("\"WARN\""), "{log}");
    }

    /// thoth-ng-5eyq.26.4: a sender that gives its transfer up sends its end at once, which the
    /// Node refuses as cut short: its place goes to the Shard that waits, where a sender no longer
    /// heard kept it for a minute.
    #[test]
    fn a_transfer_ended_early_by_its_sender_gives_its_place_to_the_next_shard_at_once() {
        let dir = tempfile::tempdir().unwrap();
        let groups = timed_groups().taking_at_once(Some(1));
        let engine = engine_in(dir.path());
        let id = groups.node.as_u128();
        let hosts: Vec<_> = (1..=2)
            .map(|s| start_as(&groups, &engine, dir.path(), s, id))
            .collect();
        until("they run", || groups.running_replicas().len() == 2);
        drop(hosts);
        let replicas: HashMap<_, _> = groups.running_replicas().into_iter().collect();
        let vote = |s| {
            let m = replicas[&shard_of(s)].raft().metrics();
            let vote = m.borrow_watched().vote;
            vote
        };
        let ask = |s| groups.takes_snapshot(shard_of(s), &replicas[&shard_of(s)], 1, vote(s));
        assert_eq!(ask(1), Ok(Turn::Yours));
        assert!(matches!(ask(2), Ok(Turn::Wait { .. })));
        let (shard, replica) = (shard_of(1), &replicas[&shard_of(1)]);
        let taking = groups.taking(shard, replica, 1, 0).unwrap();
        let end = taking.end(shard, replica.raft().clone(), vote(1));
        let ended = tokio::runtime::Runtime::new().unwrap().block_on(end);
        let why = ended.unwrap().unwrap_err();
        assert!(why.contains("before END"), "{why}");
        assert_eq!(ask(2), Ok(Turn::Yours));
    }

    /// thoth-ng-5eyq.26.4: a Replica that lacks entries the last cut purges is refused them here,
    /// so that openraft lets go of the log and sends it a Shard snapshot; never a heartbeat, or it
    /// would stand for election, nor the entries after the cut.
    #[test]
    fn a_replica_is_refused_entries_before_the_cut_and_no_heartbeat() {
        let groups = groups_of(Uuid::from_u128(1));
        let network = groups.network(shard_of(1), 0);
        network.cut.store(10, Ordering::Relaxed);
        let runtime = tokio::runtime::Runtime::new().unwrap();
        let refused = |after: u64, entries: u64| {
            let id =
                |index| openraft::type_config::alias::LogIdOf::<Types>::new_term_index(1, index);
            let blank = |i| openraft::entry::RaftEntry::new_blank(id(after + i));
            let rpc = AppendEntriesRequest::<Types> {
                vote: VoteOf::<Types>::new_committed(1, 1),
                prev_log_id: Some(id(after)),
                entries: (1..=entries).map(blank).collect(),
                leader_commit: None,
            };
            let option = RPCOption::new(Duration::from_secs(1));
            let sent = runtime.block_on(network.to(9).append_entries(rpc, option));
            // Sent, it is not answered either: there is no Catalog here to find its Node by.
            sent.unwrap_err().to_string().contains("share")
        };
        assert!(refused(9, 1));
        assert!(!refused(9, 0), "a heartbeat");
        assert!(!refused(10, 1), "after the cut");
    }

    /// thoth-ng-5eyq.126: a Node that takes four Shard snapshots at once takes no more, whichever
    /// Nodes send them, the others waiting in their place: a Data Replica's before a Search-only
    /// Replica's, then whichever asked first. A turn is given back once its transfer is refused, its
    /// Replica stops, its sender is not heard for [`SNAPSHOT_IDLE`], its first chunk not either, or
    /// asks for another; one a message is being taken of keeps it, and its Shard waits until that
    /// is done. One that waits is forgotten at once as its Replica stops, and once it does not ask
    /// again. Those that come slowly keep no other waiting, up to eight at once.
    #[test]
    fn a_node_takes_four_shard_snapshots_at_once_in_their_order_and_each_turn_is_given_back() {
        let dir = tempfile::tempdir().unwrap();
        let groups = timed_groups().taking_at_once(Some(4));
        let engine = engine_in(dir.path());
        // Shard 5's is a Search-only Replica.
        let id = |s| match s {
            5 => 99,
            _ => groups.node.as_u128(),
        };
        let start = |s| start_as(&groups, &engine, dir.path(), s, id(s));
        let hosts: Vec<_> = (1..=12).map(start).collect();
        until("they run", || groups.running_replicas().len() == 12);
        // Or a stop waits for them.
        drop(hosts);
        let replicas: HashMap<_, _> = groups.running_replicas().into_iter().collect();
        let ask = |s: u32, transfer| {
            let replica = &replicas[&shard_of(s)];
            let vote = replica.raft().metrics().borrow_watched().vote;
            groups.takes_snapshot(shard_of(s), replica, transfer, vote)
        };
        let yours = |s, transfer| assert_eq!(ask(s, transfer), Ok(Turn::Yours), "Shard {s}");
        let waits = |s, transfer, ahead: u64| {
            let again_ms = turn_again(ahead as usize).as_millis() as u64;
            let wait = Turn::Wait { ahead, again_ms };
            assert_eq!(ask(s, transfer), Ok(wait), "Shard {s}");
        };
        let ago = |secs| Instant::now() - Duration::from_secs(secs);
        let silent = |s| lock(&groups.incoming).get_mut(&shard_of(s)).unwrap().heard = ago(60);
        let began = |s, at, bytes| {
            let mut incoming = lock(&groups.incoming);
            let i = incoming.get_mut(&shard_of(s)).unwrap();
            (i.began, i.bytes) = (at, bytes);
        };
        (1..=4).for_each(|s| yours(s, 1));
        yours(1, 1);
        waits(5, 1, 0);
        waits(6, 1, 0);
        waits(7, 1, 1);
        waits(5, 1, 2);
        // Shard 1's is refused.
        let damaged = ciborium::Value::Bytes(vec![0; 3]);
        let taking = groups.taking(shard_of(1), &replicas[&shard_of(1)], 1, 3);
        let runtime = tokio::runtime::Runtime::new().unwrap();
        let refused = runtime.block_on(taking.unwrap().chunk(0, damaged));
        assert!(matches!(refused, Ok(Err(_))), "{refused:?}");
        waits(7, 1, 1);
        yours(6, 1);
        waits(7, 1, 0);
        // Shard 2's Replica stops.
        groups.stop(shard_of(2));
        yours(7, 1);
        waits(5, 1, 0);
        // The senders of Shards 7, no chunk of it sent, and 3 are not heard.
        silent(7);
        yours(8, 1);
        waits(5, 1, 0);
        silent(3);
        yours(5, 1);
        // Shard 4's sender asks for another, behind those that wait.
        waits(9, 1, 0);
        waits(4, 2, 1);
        yours(9, 1);
        waits(4, 2, 0);
        waits(10, 1, 1);
        lock(&groups.waiting).get_mut(&shard_of(4)).unwrap().until = ago(0);
        waits(10, 1, 0);
        waits(11, 1, 1);
        groups.stop(shard_of(10));
        assert!(!lock(&groups.waiting).contains_key(&shard_of(10)));
        waits(11, 1, 0);
        // A chunk of Shard 6's is being taken, however long.
        let state = Arc::clone(&lock(&groups.incoming)[&shard_of(6)].state);
        let being_taken = state.try_lock().unwrap();
        silent(6);
        waits(11, 1, 0);
        silent(8);
        waits(6, 2, 1);
        yours(11, 1);
        // It has one turn, not the next one free too.
        silent(9);
        yours(12, 1);
        silent(12);
        yours(9, 2);
        drop(being_taken);
        yours(6, 2);
        // Four under way, Shards 5, 6, 9 and 11, for two minutes: as fast as 1 MiB a second, ...
        let under_way = [5, 6, 9, 11];
        let all = |of: [u32; 4], bytes| of.iter().for_each(|s| began(*s, ago(120), bytes));
        all(under_way, 121 << 20);
        waits(12, 1, 0);
        // ... then slower.
        all(under_way, 119 << 20);
        for s in [12, 3, 4, 7] {
            yours(s, 3);
        }
        waits(8, 3, 0);
        all([12, 3, 4, 7], 0);
        waits(8, 3, 0);
        groups.stop(shard_of(5));
        yours(8, 3);
    }

    /// thoth-ng-5eyq.126: however many Shards wait for their turn on a Node, they ask it fewer than
    /// 120 times a second in all, and the first of them within 0.2 s.
    #[test]
    fn a_thousand_shards_waiting_for_their_turn_ask_fewer_than_120_times_a_second() {
        assert_eq!(turn_again(0), SNAPSHOT_AGAIN_AFTER);
        let asks = |ahead| 1.0 / turn_again(ahead).as_secs_f64();
        for (shards, most) in [(40, 51.0), (400, 96.0), (1_000, 120.0)] {
            let rate: f64 = (0..shards).map(asks).sum();
            println!("{shards} Shards: {rate:.0} asks a second");
            assert!(rate < most, "{shards} Shards: {rate}");
        }
    }

    /// thoth-ng-5eyq.26.11: a Node has one report of a Replica's definitions in flight per Shard
    /// and [`REPORTS_IN_FLIGHT`] in all; a Shard's next waits after one failed, warned of once;
    /// one whose task panics is out of flight all the same.
    #[test]
    fn a_node_s_reports_of_definitions_active_are_bounded_wait_after_a_failure_and_end_with_a_panic(
    ) {
        let reporting = Arc::new(Mutex::new(Reporting::default()));
        let start = |shard| InFlight::start(&reporting, shard_of(shard));
        let flights: Vec<InFlight> = (1..=REPORTS_IN_FLIGHT as u32).filter_map(start).collect();
        assert_eq!(flights.len(), REPORTS_IN_FLIGHT);
        assert!(start(1).is_none(), "one per Shard");
        assert!(start(99).is_none(), "{REPORTS_IN_FLIGHT} per Node");
        let mut flights = flights.into_iter();
        let first = flights.next().unwrap();
        assert!(first.ended(false), "warned of");
        drop(first);
        assert!(start(1).is_none(), "its wait not over");
        let next = start(99).unwrap();
        assert!(!next.ended(true));
        drop(next);
        // Its wait over: one more failure is not warned of again within a minute.
        lock(&reporting)
            .backoff
            .get_mut(&shard_of(1))
            .unwrap()
            .retry_at = None;
        let again = start(1).unwrap();
        assert!(!again.ended(false));
        drop(again);
        let second = flights.next().unwrap();
        let panicked = std::thread::spawn(move || {
            let _held = second;
            panic!("a report's task panics");
        });
        assert!(panicked.join().is_err());
        assert!(start(2).is_some(), "out of flight after its panic");
    }

    /// The Primary Replica brings its group's Membership to the Search-only Replicas its Catalog
    /// places one change at a time, each once the one before committed: it takes out first what
    /// the Catalog does not place (an incarnation rebuilt since, a draining Node's), then reports
    /// a draining Node's taken out, then adds the next missing, once each it holds took the entry
    /// that added the last, or [`BOOTSTRAP_PACE`] after it added the last. It never names a Data
    /// Replica.
    #[test]
    fn the_primary_replica_adds_takes_out_and_reports_search_only_replicas_one_at_a_time() {
        let n = Uuid::from_u128;
        let placed = BTreeMap::from([(n(4), n(40)), (n(5), n(50))]);
        let none = |_: &Uuid| false;
        let (now, long_ago) = (Instant::now(), Instant::now() - BOOTSTRAP_PACE);
        let step = |m, placed: &BTreeMap<Uuid, Uuid>, draining: &dyn Fn(&Uuid) -> bool, added| {
            let s = shard([1, 2, 3], placed, None);
            membership_step(&m, &s, |n: &Uuid| !draining(n), (2, false), added)
        };
        let metrics = |so: &[u128], at: (u64, u64), matched: &[(u128, u64)]| {
            metrics(&[1, 2, 3], so, at, matched)
        };
        // None held: the first placed is added.
        assert_eq!(
            step(metrics(&[], (1, 1), &[]), &placed, &none, now),
            Some(Step::Add(40))
        );
        // Its add not committed yet: nothing.
        assert_eq!(step(metrics(&[40], (2, 1), &[]), &placed, &none, now), None);
        // Committed, its Replica not at that entry yet: the next waits, up to the pace.
        let bootstrapping = metrics(&[40], (2, 2), &[(2, 2), (3, 2), (40, 1)]);
        assert_eq!(step(bootstrapping.clone(), &placed, &none, now), None);
        assert_eq!(
            step(bootstrapping, &placed, &none, long_ago),
            Some(Step::Add(50))
        );
        let caught_up = metrics(&[40], (2, 2), &[(2, 2), (40, 2)]);
        assert_eq!(step(caught_up, &placed, &none, now), Some(Step::Add(50)));
        // Each held: nothing.
        assert_eq!(
            step(metrics(&[40, 50], (3, 3), &[]), &placed, &none, now),
            None
        );
        // An incarnation rebuilt since, and a draining Node's, are taken out together.
        let rebuilt = BTreeMap::from([(n(4), n(41)), (n(5), n(50))]);
        let draining = |node: &Uuid| *node == n(5);
        let m = metrics(&[40, 50], (3, 3), &[]);
        let out = step(m, &rebuilt, &draining, now);
        assert_eq!(out, Some(Step::Remove(BTreeSet::from([40, 50]))));
        // Taken out: the draining Node's is reported, then the rebuilt one added.
        let out = step(metrics(&[], (4, 4), &[]), &rebuilt, &draining, now);
        assert_eq!(out, Some(Step::Report(n(5), n(50))));
        let only = BTreeMap::from([(n(4), n(41))]);
        let out = step(metrics(&[], (4, 4), &[]), &only, &draining, now);
        assert_eq!(out, Some(Step::Add(41)));
    }

    /// The openraft metrics of the Primary Replica, Node 1, of a group whose Data Replicas are
    /// `voters` and Search-only Replicas `search_only`, its Membership stored at entry `stored`
    /// and committed at `committed`, each Replica at the entry `matched` says.
    fn metrics(
        voters: &[u128],
        search_only: &[u128],
        (stored, committed): (u64, u64),
        matched: &[(u128, u64)],
    ) -> openraft::RaftMetrics<Types> {
        use openraft::type_config::alias::LogIdOf;
        use openraft::{Membership, StoredMembership};
        let at = |i: u64| Some(LogIdOf::<Types>::new_term_index(1, i));
        let mut m = openraft::RaftMetrics::<Types>::new_initial(1);
        let nodes: BTreeMap<NodeId, EmptyNode> = (voters.iter().chain(search_only))
            .map(|n| (*n, EmptyNode {}))
            .collect();
        let voters = BTreeSet::from_iter(voters.iter().copied());
        let membership = Membership::new(vec![voters], nodes).unwrap();
        let held = |i| Arc::new(StoredMembership::new(at(i), membership.clone()));
        m.membership_config = held(stored);
        m.committed_membership_config = held(committed);
        m.current_leader = Some(1);
        let replicated = (matched.iter()).map(|(n, i)| (*n, at(*i)));
        m.replication = Some(replicated.collect());
        m
    }

    /// A replicated Shard whose Data Replicas are on the Nodes `data`, beside the Search-only
    /// Replicas `placed`, and which replaces, if any, the Data Replica on the first Node of
    /// `replacing` by the second, placed if the third says so.
    fn shard(
        data: [u128; 3],
        placed: &BTreeMap<Uuid, Uuid>,
        replacing: Option<(u128, u128, bool)>,
    ) -> ShardRange {
        let data: BTreeSet<Uuid> = data.into_iter().map(Uuid::from_u128).collect();
        let mut placement: BTreeSet<Uuid> = data.iter().chain(placed.keys()).copied().collect();
        let mut replacements = BTreeMap::new();
        if let Some((x, y, empty)) = replacing {
            replacements.insert(Uuid::from_u128(x), Uuid::from_u128(y));
            if empty {
                placement.insert(Uuid::from_u128(y));
            }
        }
        ShardRange {
            shard_id: 1,
            hash_start: 0,
            hash_end: u64::MAX,
            placement,
            primary_replica: None,
            primary_term: 0,
            in_sync: BTreeSet::new(),
            moving: None,
            reset: None,
            data_replicas: data,
            search_only_replicas: placed.clone(),
            replacements,
            indexed: BTreeMap::new(),
            reported_primary: None,
            shard_incarnation: 0,
            started_from: None,
        }
    }

    /// The Data Replica on Node 3, draining, is replaced by Node 4, never taken out first: the
    /// Catalog chooses Node 4; once Node 4 holds no state of the Shard (placed), its Replica is
    /// added as a Search-only Replica; once it holds the entry that added it, one change makes it
    /// a Data Replica in place of Node 3's, which leaves the group; then it is reported. Nothing
    /// while the Membership's last change is not committed, nothing while Node 4 is not placed,
    /// and Node 4 is not taken out as a Search-only Replica the Catalog does not place. Added
    /// before a Search-only Replica placed and missing.
    #[test]
    fn the_primary_replica_replaces_a_data_replica_adding_its_replacement_first_and_reports_it_once_out(
    ) {
        let n = Uuid::from_u128;
        let none = BTreeMap::new();
        let active = |node: &Uuid| *node != n(3);
        let now = Instant::now();
        let step = |m, s: &ShardRange| {
            membership_step(&m, s, active, (s.search_only_replicas.len(), false), now)
        };
        let alone = shard([1, 2, 3], &none, None);
        let full = metrics(&[1, 2, 3], &[], (1, 1), &[(2, 1), (3, 1)]);
        assert_eq!(step(full.clone(), &alone), Some(Step::Replace(n(3), None)));
        // Not committed: nothing.
        let pending = metrics(&[1, 2, 3], &[], (2, 1), &[]);
        assert_eq!(step(pending, &alone), None);
        // Chosen, not placed yet: its Node first reclaims any state of the Shard it holds.
        let chosen = shard([1, 2, 3], &none, Some((3, 4, false)));
        assert_eq!(step(full.clone(), &chosen), None);
        // Placed: added, as a Search-only Replica, before any Search-only Replica missing.
        let placed = shard(
            [1, 2, 3],
            &BTreeMap::from([(n(5), n(50))]),
            Some((3, 4, true)),
        );
        assert_eq!(step(full.clone(), &placed), Some(Step::Add(4)));
        let empty = shard([1, 2, 3], &none, Some((3, 4, true)));
        assert_eq!(step(full, &empty), Some(Step::Add(4)));
        // Added, behind: nothing, and it is not taken out.
        let behind = metrics(&[1, 2, 3], &[4], (2, 2), &[(2, 2), (3, 2), (4, 1)]);
        assert_eq!(step(behind, &empty), None);
        // At the entry that added it: one change makes it a Data Replica in place of Node 3's.
        let caught_up = metrics(&[1, 2, 3], &[4], (2, 2), &[(2, 2), (4, 2)]);
        let promoted = Some(Step::Promote(BTreeSet::from([1, 2, 4])));
        assert_eq!(step(caught_up, &empty), promoted);
        // Its joint configuration not committed: nothing; committed: reported.
        let joint = metrics(&[1, 2, 4], &[], (3, 2), &[]);
        assert_eq!(step(joint, &empty), None);
        let replaced = metrics(&[1, 2, 4], &[], (4, 4), &[]);
        assert_eq!(step(replaced, &empty), Some(Step::Replaced(n(3), n(4))));
        // A Data Replica and the one replacing it both voting: Node 3's still goes.
        let both = metrics(&[1, 2, 3, 4], &[], (4, 4), &[]);
        let out = Some(Step::Promote(BTreeSet::from([1, 2, 4])));
        assert_eq!(step(both, &empty), out);
        // Reported: nothing more.
        let after = shard([1, 2, 4], &none, None);
        assert_eq!(step(metrics(&[1, 2, 4], &[], (4, 4), &[]), &after), None);
        // A Node out of the cluster is replaced as a draining one is.
        let out_of_cluster = |node: &Uuid| *node != n(2);
        let s = shard([1, 2, 3], &none, None);
        let m = metrics(&[1, 2, 3], &[], (1, 1), &[]);
        let out = membership_step(&m, &s, out_of_cluster, (0, false), now);
        assert_eq!(out, Some(Step::Replace(n(2), None)));
    }

    /// A Node replacing a Data Replica that drains or leaves the cluster before it is made a Data
    /// Replica is replaced in turn: taken out of the Membership if it was added, and proposed
    /// again, so the Catalog chooses another. One that is a Data Replica already stays, and the
    /// replacement is reported.
    #[test]
    fn a_node_replacing_a_data_replica_that_drains_before_its_promotion_is_taken_out_and_replaced()
    {
        let n = Uuid::from_u128;
        let none = BTreeMap::new();
        let now = Instant::now();
        let lost = |node: &Uuid| *node == n(3) || *node == n(4);
        let step = |m, s: &ShardRange| membership_step(&m, s, |n: &Uuid| !lost(n), (0, false), now);
        // Added: taken out, then chosen again.
        let added = shard([1, 2, 3], &none, Some((3, 4, true)));
        let m = metrics(&[1, 2, 3], &[4], (2, 2), &[(4, 2)]);
        assert_eq!(step(m, &added), Some(Step::Remove(BTreeSet::from([4]))));
        let m = metrics(&[1, 2, 3], &[], (3, 3), &[]);
        let again = Some(Step::Replace(n(3), Some(n(4))));
        assert_eq!(step(m.clone(), &added), again);
        // Not placed yet: chosen again at once.
        let chosen = shard([1, 2, 3], &none, Some((3, 4, false)));
        assert_eq!(step(m, &chosen), again);
        // A Data Replica already: the replacement is reported, and Node 4 replaced after it.
        let m = metrics(&[1, 2, 4], &[], (4, 4), &[]);
        assert_eq!(step(m, &added), Some(Step::Replaced(n(3), n(4))));
    }

    /// The Replica replacing a Data Replica is made one only near the Primary Replica's last
    /// entry: holding the entry that added it is not enough while it is more than
    /// [`CAUGHT_UP_WITHIN`] entries behind the last.
    #[test]
    fn the_replica_replacing_a_data_replica_is_made_one_only_near_the_last_entry() {
        let n = Uuid::from_u128;
        let now = Instant::now();
        let step =
            |m, s: &ShardRange| membership_step(&m, s, |v: &Uuid| *v != n(3), (0, false), now);
        let empty = shard([1, 2, 3], &BTreeMap::new(), Some((3, 4, true)));
        let mut m = metrics(&[1, 2, 3], &[4], (2, 2), &[(2, 400), (4, 2)]);
        m.last_log_index = Some(2 + CAUGHT_UP_WITHIN + 1);
        assert_eq!(step(m.clone(), &empty), None);
        m.last_log_index = Some(2 + CAUGHT_UP_WITHIN);
        let promoted = Some(Step::Promote(BTreeSet::from([1, 2, 4])));
        assert_eq!(step(m, &empty), promoted);
    }

    /// A Catalog that replaces a Data Replica by a Node while the group replaced it already by
    /// another, which the Catalog does not list, as after a recovery of the Catalog lost the
    /// changes that chose and reported it: the Node listed replaces that one, never made a Data
    /// Replica beside it, and is reported once it has; proposed again if it drains first. A
    /// group holding fewer Data Replicas than listed, as after one lost was taken out first,
    /// gets the Node listed beside the others (thoth-ng-5eyq.26.8).
    #[test]
    fn a_replacement_the_group_made_already_by_a_node_the_catalog_does_not_list_replaces_that_one()
    {
        let n = Uuid::from_u128;
        let none = BTreeMap::new();
        let now = Instant::now();
        // Node 4 replaced Node 3's Data Replica; the Catalog lists Node 5.
        let listed = shard([1, 2, 3], &none, Some((3, 5, true)));
        let lost = |v: &Uuid| *v == n(3);
        let step = |m, s: &ShardRange| membership_step(&m, s, |v: &Uuid| !lost(v), (0, false), now);
        let m = metrics(&[1, 2, 4], &[5], (5, 5), &[(2, 5), (4, 5), (5, 5)]);
        assert_eq!(
            step(m, &listed),
            Some(Step::Promote(BTreeSet::from([1, 2, 5])))
        );
        let m = metrics(&[1, 2, 5], &[], (7, 7), &[]);
        assert_eq!(step(m, &listed), Some(Step::Replaced(n(3), n(5))));
        // Node 5 drains before: proposed again, naming it.
        let lost = |v: &Uuid| [3, 5].map(n).contains(v);
        let m = metrics(&[1, 2, 4], &[], (6, 6), &[]);
        let out = membership_step(&m, &listed, |v: &Uuid| !lost(v), (0, false), now);
        assert_eq!(out, Some(Step::Replace(n(3), Some(n(5)))));
        // Fewer Data Replicas than listed: Node 5 comes beside the others.
        let m = metrics(&[1, 2], &[5], (6, 6), &[(5, 6)]);
        let beside = Some(Step::Promote(BTreeSet::from([1, 2, 5])));
        assert_eq!(step(m, &listed), beside);
        // As many as listed, neither Node 3 nor Node 5 among them: nothing.
        let m = metrics(&[1, 2, 4], &[5], (6, 6), &[(5, 6)]);
        let unlisted = shard([1, 2, 4], &none, Some((3, 5, true)));
        assert_eq!(step(m, &unlisted), Some(Step::Disagree(n(3), n(5))));
    }

    /// thoth-ng-5eyq.26.8: a Data Replica lost on its own Node, listed as replacing itself, is
    /// taken out of the Membership first, as one lost costs the group no tolerance: no change
    /// needs more than the two others to commit. Nothing while its Node does not place it again;
    /// then it is added, made a Data Replica again beside the others once caught up, and reported
    /// so by a confirmed Primary Replica only. Its Node draining first, the Catalog chooses
    /// another, which comes beside the others.
    #[test]
    fn a_data_replica_lost_on_its_node_is_taken_out_first_then_added_back_and_reported() {
        let n = Uuid::from_u128;
        let none = BTreeMap::new();
        let now = Instant::now();
        let step = |m, s: &ShardRange| membership_step(&m, s, |_: &Uuid| true, (0, false), now);
        let mut lost = shard([1, 2, 3], &none, Some((3, 3, false)));
        lost.placement.remove(&n(3));
        let full = metrics(&[1, 2, 3], &[], (1, 1), &[(2, 1)]);
        assert_eq!(step(full, &lost), Some(Step::TakeOut(n(3))));
        // Out: nothing, neither a disagreement nor an add, while its Node is not placed again.
        let out = metrics(&[1, 2], &[], (3, 3), &[(2, 3)]);
        assert_eq!(step(out.clone(), &lost), None);
        let placed = shard([1, 2, 3], &none, Some((3, 3, true)));
        assert_eq!(step(out, &placed), Some(Step::Add(3)));
        let behind = metrics(&[1, 2], &[3], (4, 4), &[(2, 4), (3, 1)]);
        assert_eq!(step(behind, &placed), None);
        let caught_up = metrics(&[1, 2], &[3], (4, 4), &[(2, 4), (3, 4)]);
        let back = Some(Step::Promote(BTreeSet::from([1, 2, 3])));
        assert_eq!(step(caught_up, &placed), back);
        let joint = metrics(&[1, 2, 3], &[], (5, 4), &[]);
        assert_eq!(step(joint, &placed), None);
        let replaced = step(metrics(&[1, 2, 3], &[], (6, 6), &[]), &placed);
        assert_eq!(replaced, Some(Step::Replaced(n(3), n(3))));
        assert!(replaced.is_some_and(|r| r.confirmed_first()));
        assert!(!Step::Replaced(n(3), n(4)).confirmed_first());
        // Its Node drains: out first all the same, then the Catalog chooses another.
        let draining = |v: &Uuid| *v != n(3);
        let m = metrics(&[1, 2, 3], &[], (1, 1), &[]);
        let out = membership_step(&m, &lost, draining, (0, false), now);
        assert_eq!(out, Some(Step::TakeOut(n(3))));
        let m = metrics(&[1, 2], &[], (3, 3), &[]);
        let again = membership_step(&m, &lost, draining, (0, false), now);
        assert_eq!(again, Some(Step::Replace(n(3), Some(n(3)))));
        let mut chosen = shard([1, 2, 3], &none, Some((3, 4, true)));
        chosen.placement.remove(&n(3));
        let m = metrics(&[1, 2], &[4], (5, 5), &[(2, 5), (4, 5)]);
        let beside = membership_step(&m, &chosen, draining, (0, false), now);
        assert_eq!(beside, Some(Step::Promote(BTreeSet::from([1, 2, 4]))));
    }

    /// A replacement is proposed only once a majority confirmed the Primary Replica's role and its
    /// metrics read after still ask it: one deposed and not told yet, its metrics from before its
    /// successor made the replacing Node a Data Replica, proposes nothing, which proposed would
    /// have the Catalog choose another Node the group no longer needs.
    #[test]
    fn a_replacement_is_proposed_only_by_a_confirmed_primary_replica_whose_metrics_after_ask_it() {
        let n = Uuid::from_u128;
        let now = Instant::now();
        let lost = |v: &Uuid| [3, 4].map(n).contains(v);
        let chosen = shard([1, 2, 3], &BTreeMap::new(), Some((3, 4, true)));
        let look = |m: &openraft::RaftMetrics<Types>| {
            membership_step(m, &chosen, |v: &Uuid| !lost(v), (0, false), now)
        };
        let replace = || Step::Replace(n(3), Some(n(4)));
        // Read before: Node 4, not a Data Replica, drains.
        let before = metrics(&[1, 2, 3], &[], (3, 3), &[]);
        assert_eq!(look(&before), Some(replace()));
        let after = metrics(&[1, 2, 4], &[], (5, 5), &[]);
        assert_eq!(confirmed_step(replace(), true, &after, look), None);
        assert_eq!(confirmed_step(replace(), false, &before, look), None);
        let mut deposed = before.clone();
        deposed.current_leader = Some(2);
        assert_eq!(confirmed_step(replace(), true, &deposed, look), None);
        let out = confirmed_step(replace(), true, &before, look);
        assert_eq!(out, Some(replace()));
    }

    /// thoth-ng-5eyq.26.7: a Move's hand-over and its abandon are proposed, as a replacement is,
    /// only once the role is confirmed and the metrics read after ask them still: one deposed and
    /// not told yet, its metrics showing the destination caught up, records no hand-over, past
    /// which the Move only finishes. A Placement anew, a report and a change of the Membership
    /// are not confirmed first.
    #[test]
    fn a_move_s_hand_over_and_abandon_are_proposed_only_by_a_confirmed_primary_replica() {
        let n = Uuid::from_u128;
        let confirmed = [
            Step::Replace(n(3), None),
            Step::HandOver(7),
            Step::Abandon(7),
        ];
        for step in confirmed {
            assert!(step.confirmed_first(), "{step:?}");
        }
        let unconfirmed = [
            Step::Remove(BTreeSet::from([40])),
            Step::Report(n(4), n(40)),
            Step::Place,
            Step::Add(4),
            Step::Promote(BTreeSet::from([2, 3, 4])),
            Step::Replaced(n(1), n(4)),
            Step::Disagree(n(1), n(4)),
        ];
        for step in unconfirmed {
            assert!(!step.confirmed_first(), "{step:?}");
        }
        let now = Instant::now();
        let s = moving(
            shard([1, 2, 3], &BTreeMap::new(), Some((1, 4, true))),
            1,
            4,
            MoveStep::CatchUp,
        );
        let look = |m: &_| membership_step(m, &s, |_: &Uuid| true, (0, false), now);
        let caught_up = metrics(&[1, 2, 3], &[4], (2, 2), &[(2, 2), (4, 2)]);
        assert_eq!(look(&caught_up), Some(Step::HandOver(7)));
        let mut deposed = caught_up.clone();
        deposed.current_leader = Some(2);
        assert_eq!(
            confirmed_step(Step::HandOver(7), true, &deposed, look),
            None
        );
        assert_eq!(
            confirmed_step(Step::HandOver(7), false, &caught_up, look),
            None
        );
        let handed = confirmed_step(Step::HandOver(7), true, &caught_up, look);
        assert_eq!(handed, Some(Step::HandOver(7)));
    }

    /// thoth-ng-5eyq.26.7: whether a Node is free for a Search-only Replica, which reads every
    /// Placement in the Catalog, is asked only of a Shard short of one or holding one on a Node
    /// not active, never at each look at a Shard holding what its Collection asks.
    #[test]
    fn a_node_free_for_a_search_only_replica_is_looked_for_only_where_one_is_wanted() {
        let n = Uuid::from_u128;
        let all = |_: &Uuid| true;
        let held = shard([1, 2, 3], &BTreeMap::from([(n(4), n(40))]), None);
        let unasked = || -> bool { panic!("a Node free looked for") };
        assert_eq!(room(1, &held, all, unasked), (1, false));
        assert_eq!(room(0, &held, |v: &Uuid| *v != n(4), unasked), (0, false));
        let none = shard([1, 2, 3], &BTreeMap::new(), None);
        assert_eq!(room(0, &none, all, unasked), (0, false));
        assert_eq!(room(1, &none, all, || true), (1, true));
        assert_eq!(room(1, &held, |v: &Uuid| *v != n(4), || true), (1, true));
        assert_eq!(room(1, &held, |v: &Uuid| *v != n(4), || false), (1, false));
    }

    /// [`shard`], listing Move 7 from Node `source` to Node `destination` at `step`.
    fn moving(mut s: ShardRange, source: u128, destination: u128, step: MoveStep) -> ShardRange {
        s.moving = Some(crate::catalog::Move {
            id: 7,
            source: Uuid::from_u128(source),
            destination: Uuid::from_u128(destination),
            step,
        });
        s
    }

    /// thoth-ng-5eyq.26.7: the Data Replica a Move replaces is replaced as a drained one is, but
    /// its destination, caught up, is first recorded handed over, and made a Data Replica only
    /// then; a destination that drains before is abandoned, after replaced in turn.
    #[test]
    fn a_move_s_destination_is_handed_over_once_caught_up_and_made_a_data_replica_only_then() {
        let n = Uuid::from_u128;
        let now = Instant::now();
        let all = |_: &Uuid| true;
        let placed = shard([1, 2, 3], &BTreeMap::new(), Some((1, 4, true)));
        let at = |step| moving(placed.clone(), 1, 4, step);
        let caught_up = metrics(&[1, 2, 3], &[4], (2, 2), &[(2, 2), (4, 2)]);
        let behind = metrics(&[1, 2, 3], &[4], (2, 2), &[(2, 2), (4, 1)]);
        let step = |m: &_, s: &ShardRange, active: &dyn Fn(&Uuid) -> bool| {
            membership_step(m, s, active, (0, false), now)
        };
        let catch_up = at(MoveStep::CatchUp);
        assert_eq!(step(&behind, &catch_up, &all), None);
        let handed = Some(Step::HandOver(7));
        assert_eq!(step(&caught_up, &catch_up, &all), handed);
        let handed_over = at(MoveStep::HandedOver);
        let promoted = Some(Step::Promote(BTreeSet::from([2, 3, 4])));
        assert_eq!(step(&caught_up, &handed_over, &all), promoted);
        // Its destination drains: abandoned before its hand-over, at its bootstrap too ...
        let drains = |v: &Uuid| *v != n(4);
        assert_eq!(step(&caught_up, &catch_up, &drains), Some(Step::Abandon(7)));
        let unplaced = moving(
            shard([1, 2, 3], &BTreeMap::new(), Some((1, 4, false))),
            1,
            4,
            MoveStep::Bootstrap,
        );
        let none = metrics(&[1, 2, 3], &[], (1, 1), &[]);
        assert_eq!(step(&none, &unplaced, &drains), Some(Step::Abandon(7)));
        // ... after it, taken out, then replaced by another the Catalog chooses.
        let out = Some(Step::Remove(BTreeSet::from([4])));
        assert_eq!(step(&caught_up, &handed_over, &drains), out);
        let again = Some(Step::Replace(n(1), Some(n(4))));
        assert_eq!(step(&none, &handed_over, &drains), again);
    }

    /// thoth-ng-5eyq.26.7: a Search-only Replica promoted in place, its Node the destination of a
    /// Move of a Data Replica, leaves the Membership under its Replica incarnation before it is
    /// added under its Node's id, never in it under both.
    #[test]
    fn a_search_only_replica_promoted_in_place_leaves_under_its_incarnation_before_its_node_s_id_is_added(
    ) {
        let now = Instant::now();
        let all = |_: &Uuid| true;
        let s = moving(
            shard([1, 2, 3], &BTreeMap::new(), Some((1, 4, true))),
            1,
            4,
            MoveStep::CatchUp,
        );
        for free in [false, true] {
            let step = |m: &_| membership_step(m, &s, all, (1, free), now);
            let old = metrics(&[1, 2, 3], &[40], (2, 2), &[(2, 2), (40, 2)]);
            assert_eq!(step(&old), Some(Step::Remove(BTreeSet::from([40]))));
            assert_eq!(
                step(&metrics(&[1, 2, 3], &[], (3, 3), &[])),
                Some(Step::Add(4))
            );
            let caught_up = metrics(&[1, 2, 3], &[4], (4, 4), &[(4, 4)]);
            assert_eq!(step(&caught_up), Some(Step::HandOver(7)));
        }
    }

    /// thoth-ng-5eyq.26.7: a Search-only Replica's Move adds its destination, then takes its
    /// source out once the destination serves, then reports it; abandoned if its destination
    /// drains first.
    #[test]
    fn a_search_only_replica_s_move_takes_its_source_out_once_its_destination_serves() {
        let n = Uuid::from_u128;
        let now = Instant::now();
        let all = |_: &Uuid| true;
        let placed = BTreeMap::from([(n(4), n(40)), (n(5), n(50))]);
        let s = moving(shard([1, 2, 3], &placed, None), 4, 5, MoveStep::CatchUp);
        let step =
            |m: &_, active: &dyn Fn(&Uuid) -> bool| membership_step(m, &s, active, (1, false), now);
        let source = metrics(&[1, 2, 3], &[40], (2, 2), &[(40, 2)]);
        assert_eq!(step(&source, &all), Some(Step::Add(50)));
        let behind = metrics(&[1, 2, 3], &[40, 50], (3, 3), &[(40, 3), (50, 1)]);
        assert_eq!(step(&behind, &all), None);
        let serving = metrics(&[1, 2, 3], &[40, 50], (3, 3), &[(40, 3), (50, 3)]);
        let out = Some(Step::Remove(BTreeSet::from([40])));
        assert_eq!(step(&serving, &all), out);
        let taken_out = metrics(&[1, 2, 3], &[50], (4, 4), &[(50, 4)]);
        assert_eq!(step(&taken_out, &all), Some(Step::Report(n(4), n(40))));
        let drains = |v: &Uuid| *v != n(5);
        assert_eq!(step(&behind, &drains), Some(Step::Abandon(7)));
    }

    /// thoth-ng-5eyq.26.7: the Search-only Replica of a Node draining or out of the cluster (not
    /// active, alike) is kept while another is placed anew, on a Node free, and catches up; taken
    /// out first where none is free, and placed anew once one is. Nothing is placed while a
    /// Replica is replaced or moved, nor while the Shard holds what its Collection asks.
    #[test]
    fn a_leaving_node_s_search_only_replica_is_placed_anew_first_where_a_node_is_free() {
        let n = Uuid::from_u128;
        let now = Instant::now();
        let leaving = BTreeMap::from([(n(4), n(40))]);
        let s = shard([1, 2, 3], &leaving, None);
        let held = metrics(&[1, 2, 3], &[40], (2, 2), &[(40, 2)]);
        let draining = |v: &Uuid| *v != n(4);
        let step = |m: &_, s: &ShardRange, free| membership_step(m, s, draining, (1, free), now);
        assert_eq!(step(&held, &s, true), Some(Step::Place));
        let out = Some(Step::Remove(BTreeSet::from([40])));
        assert_eq!(step(&held, &s, false), out);
        let none = metrics(&[1, 2, 3], &[], (3, 3), &[]);
        assert_eq!(step(&none, &s, false), Some(Step::Report(n(4), n(40))));
        // Placed anew on Node 5: added, then Node 4's taken out once Node 5's serves.
        let placed = shard(
            [1, 2, 3],
            &BTreeMap::from([(n(4), n(40)), (n(5), n(50))]),
            None,
        );
        assert_eq!(step(&held, &placed, false), Some(Step::Add(50)));
        let behind = metrics(&[1, 2, 3], &[40, 50], (3, 3), &[(40, 3), (50, 1)]);
        assert_eq!(step(&behind, &placed, false), None);
        let serving = metrics(&[1, 2, 3], &[40, 50], (3, 3), &[(40, 3), (50, 3)]);
        assert_eq!(step(&serving, &placed, false), out);
        // Removed first, none free then: placed anew once one is, never while a Replica is
        // replaced or moved, nor once the Shard holds what its Collection asks.
        let removed = shard([1, 2, 3], &BTreeMap::new(), None);
        assert_eq!(step(&none, &removed, false), None);
        assert_eq!(step(&none, &removed, true), Some(Step::Place));
        let replacing = shard([1, 2, 3], &BTreeMap::new(), Some((1, 5, false)));
        assert_eq!(step(&none, &replacing, true), None);
        let moved = moving(removed.clone(), 1, 5, MoveStep::Bootstrap);
        assert_eq!(step(&none, &moved, true), None);
        let full = membership_step(&none, &removed, draining, (0, true), now);
        assert_eq!(full, None);
    }

    /// thoth-ng-5eyq.26.10: the Primary Replica of a group started anew has the Data Replicas its
    /// Collection asks placed first, before a Search-only Replica and before its own Data Replica
    /// on a draining Node is replaced, one at a time, each change committed; and it follows no
    /// Catalog that names another Shard incarnation than its own.
    #[test]
    fn the_primary_replica_of_a_group_started_anew_has_its_data_replicas_placed_first() {
        let n = Uuid::from_u128;
        let record = |state| crate::catalog::NodeRecord {
            addr: Default::default(),
            state,
            voter: true,
            joined: 0,
        };
        let mut c = collection(Vec::new());
        c.search_replicas = Some(4);
        let mut s = shard([1, 1, 1], &BTreeMap::new(), None);
        s.shard_incarnation = 2;
        c.shards = vec![s];
        let mut catalog = Catalog {
            nodes: (1..=5).map(|i| (n(i), record(NodeState::Active))).collect(),
            collections: vec![c],
            ..Default::default()
        };
        let (identity, now) = (shard_of(1), Instant::now());
        let step = |catalog: &Catalog, m: &_, under| step_of(catalog, (identity, under), m, now);
        let alone = metrics(&[1], &[], (3, 3), &[]);
        assert_eq!(step(&catalog, &alone, 2), Some(Step::PlaceData));
        assert_eq!(step(&catalog, &alone, 1), None, "of a Catalog ahead");
        assert_eq!(step(&catalog, &alone, 3), None, "of a Catalog behind");
        assert_eq!(step(&catalog, &metrics(&[1], &[], (4, 3), &[]), 2), None);
        catalog.nodes.insert(n(1), record(NodeState::Draining));
        assert_eq!(step(&catalog, &alone, 2), Some(Step::PlaceData));
        catalog.nodes.insert(n(1), record(NodeState::Active));
        // One placed: added, made a Data Replica and reported as one lost and rebuilt is.
        let s = &mut catalog.collections[0].shards[0];
        s.data_replicas.insert(n(2));
        s.replacements.insert(n(2), n(2));
        assert_eq!(step(&catalog, &alone, 2), None);
        catalog.collections[0].shards[0].placement.insert(n(2));
        assert_eq!(step(&catalog, &alone, 2), Some(Step::Add(2)));
        let caught_up = metrics(&[1], &[2], (5, 5), &[(2, 5)]);
        let both = BTreeSet::from([1, 2]);
        assert_eq!(step(&catalog, &caught_up, 2), Some(Step::Promote(both)));
        let made = metrics(&[1, 2], &[], (6, 6), &[(2, 6)]);
        assert_eq!(step(&catalog, &made, 2), Some(Step::Replaced(n(2), n(2))));
        // The Data Replicas there, the Search-only Replica.
        let s = &mut catalog.collections[0].shards[0];
        s.replacements.clear();
        assert_eq!(step(&catalog, &made, 2), Some(Step::PlaceData));
        let s = &mut catalog.collections[0].shards[0];
        s.data_replicas.insert(n(3));
        s.placement.insert(n(3));
        let three = metrics(&[1, 2, 3], &[], (8, 8), &[(2, 8), (3, 8)]);
        assert_eq!(step(&catalog, &three, 2), Some(Step::Place));
    }

    /// A Replication WAL's directory is looked for through the Node's `Fs`, as every other file
    /// is: made on a Shard's first open, kept after, refused once gone beside the Engine's files,
    /// and a Shard directory that does not list is refused, not taken for a new one. Once the
    /// Replica's selection record says it ran here, a Replication WAL gone, or left without a
    /// segment, is refused, the Shard directory gone with it or not (INVARIANTS.md RS7). So too,
    /// as a state lost (thoth-ng-5eyq.26.8), one whose keyspaces outlived its Replication WAL, one
    /// whose selection record names a generation its Node's store holds no keyspaces of, one whose
    /// record is damaged, and one with no record and several generations; never one whose record
    /// alone is lost, which opens in the one generation it holds.
    #[test]
    fn a_replication_wal_directory_is_looked_for_through_the_node_s_fs() {
        use thoth_engine::fs::{FaultFs, OpKind, RealFs};
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path().join("collections/c/shard-1");
        let fs = Arc::new(FaultFs::new(Arc::new(RealFs)));
        let engine = thoth_engine::log::Engine::open(&dir.path().join("directories"), {
            EngineConfig::default()
        })
        .unwrap();
        let placement = Placement {
            engine,
            fs: Arc::clone(&fs) as Arc<dyn Fs>,
            root: root.clone(),
            identity: ShardIdentity {
                tenant_id: 1,
                collection_id: 2,
                shard_id: 1,
            },
            clock: Arc::new(SystemClock),
            record: dir.path().join("replicas/c/shard-1"),
        };
        assert_eq!(wal_dir(&*fs, &placement), Ok(root.join("wal")));
        assert_eq!(wal_dir(&*fs, &placement), Ok(root.join("wal")));
        std::fs::create_dir(root.join("docs")).unwrap();
        std::fs::remove_dir(root.join("wal")).unwrap();
        let missing = wal_dir(&*fs, &placement).unwrap_err();
        assert!(missing.contains("Replication WAL is missing"), "{missing}");
        std::fs::create_dir(root.join("wal")).unwrap();
        fs.fail_at(OpKind::List, fs.op_count(OpKind::List) + 1);
        let unlisted = wal_dir(&*fs, &placement).unwrap_err();
        assert!(unlisted.contains("listing"), "{unlisted}");
        // The Replica ran here: its Engine Shard opened, its Replication WAL holds a segment.
        std::fs::remove_dir(root.join("docs")).unwrap();
        let (at, clock) = ((placement.identity, 0), Arc::new(SystemClock));
        let opened = Arc::clone(&fs) as Arc<dyn Fs>;
        let shard = (placement.engine).open_replica_generation(opened, &root, at, clock);
        drop(shard.unwrap());
        let segment = root.join("wal").join(format!("{:020}.segment", 1));
        std::fs::write(&segment, b"BEGIN").unwrap();
        // Its selection record alone lost: not lost, it opens in the generation it holds.
        assert_eq!(wal_dir(&*fs, &placement), Ok(root.join("wal")));
        assert_eq!(placement.to_open().unwrap(), Some(0));
        std::fs::create_dir(root.join("gen-1")).unwrap();
        let unknown = wal_dir(&*fs, &placement).unwrap_err();
        assert!(
            unknown.contains("which one it served is unknown"),
            "{unknown}"
        );
        std::fs::remove_dir(root.join("gen-1")).unwrap();
        let record = |bytes: &[u8]| {
            std::fs::create_dir_all(placement.record.parent().unwrap()).unwrap();
            std::fs::write(&placement.record, bytes).unwrap();
        };
        let selecting = |g: u64| {
            let body = g.to_le_bytes();
            [&body[..], &crc32c::crc32c(&body).to_le_bytes()].concat()
        };
        record(&selecting(0));
        assert_eq!(wal_dir(&*fs, &placement), Ok(root.join("wal")));
        record(&selecting(1));
        let no_keyspaces = wal_dir(&*fs, &placement).unwrap_err();
        assert!(
            no_keyspaces.contains("holds no keyspaces"),
            "{no_keyspaces}"
        );
        record(&selecting(0)[..5]);
        let damaged = wal_dir(&*fs, &placement).unwrap_err();
        assert!(damaged.contains("damaged"), "{damaged}");
        record(&selecting(0));
        std::fs::remove_file(&segment).unwrap();
        let emptied = wal_dir(&*fs, &placement).unwrap_err();
        assert!(emptied.contains("selection record"), "{emptied}");
        std::fs::remove_dir_all(&root).unwrap();
        let lost = wal_dir(&*fs, &placement).unwrap_err();
        assert!(lost.contains("selection record"), "{lost}");
        assert!(
            !root.exists(),
            "a Shard directory made for a Replica that lost it"
        );
        // Its keyspaces outlive its Replication WAL, its record gone too.
        std::fs::remove_file(&placement.record).unwrap();
        let kept = wal_dir(&*fs, &placement).unwrap_err();
        assert!(kept.contains("Replication WAL is missing"), "{kept}");
        assert!(!root.exists());
    }

    /// Each Shard's group is initialized by one of its Data Replicas, Shard by Shard in turn, and
    /// each Raft takes a seed of its own.
    #[test]
    fn groups_are_initialized_on_their_data_replicas_in_turn_and_each_raft_takes_its_own_seed() {
        let n = Uuid::from_u128;
        let voters = BTreeSet::from([n(4), n(2), n(9)]);
        let shard = |collection_id, shard_id| ShardIdentity {
            tenant_id: 1,
            collection_id,
            shard_id,
        };
        let first: Vec<_> = (0..4).map(|s| initializes(shard(7, s), &voters)).collect();
        assert_eq!(first, [n(4), n(9), n(2), n(4)].map(Some));
        let one: Vec<_> = (0..3).map(|c| initializes(shard(c, 0), &voters)).collect();
        assert_eq!(one, [n(2), n(4), n(9)].map(Some));
        assert_eq!(initializes(shard(7, 1), &BTreeSet::new()), None);
        let seeds: BTreeSet<u64> = (0..100).map(|_| seed()).collect();
        assert_eq!(seeds.len(), 100);
    }

    /// A Replica refused for a search reading a vector field is passed over by the searches
    /// reading that field only, as one that holds no Codebook of it answers the others; one not
    /// reached or not serving, by every search.
    #[test]
    fn a_search_refused_for_a_vector_field_steers_only_the_searches_reading_it() {
        let n = Uuid::from_u128;
        let network = crate::transport::InMemoryNetwork::new(1, Default::default());
        let groups = Groups::new(
            n(2),
            Arc::new(thoth_engine::fs::RealFs),
            network.transport("2"),
            Weak::new(),
            &EngineConfig::default(),
            Arc::default(),
        );
        let identity = ShardIdentity {
            tenant_id: 1,
            collection_id: 7,
            shard_id: 0,
        };
        let replicas = BTreeSet::from([n(1), n(2), n(3)]);
        groups.avoid(identity, n(2), Some(4), Some(true));
        assert_eq!(groups.avoided(identity, &replicas, None), BTreeSet::new());
        assert_eq!(
            groups.avoided(identity, &replicas, Some(5)),
            BTreeSet::new()
        );
        let field_4 = groups.avoided(identity, &replicas, Some(4));
        assert_eq!(field_4, BTreeSet::from([n(2)]));
        let c = collection(Vec::new());
        let copy =
            |vector| groups.search_copy(identity, &replicas, None, 0, (&c, (vector, &[]), false));
        assert_eq!(copy(None), n(2));
        assert_ne!(copy(Some(4)), n(2));
        // Not fresh, for a search reading no vector field, is told from not reached.
        groups.avoid(identity, n(1), None, Some(true));
        groups.avoid(identity, n(3), None, Some(false));
        let gone = || groups.unreached(identity, &replicas);
        assert_eq!(gone(), BTreeSet::from([n(3)]));
        lock(&groups.search_avoided).remove(&(identity, n(1), None));
        assert_eq!(
            groups.avoided(identity, &replicas, None),
            BTreeSet::from([n(3)])
        );
        assert_eq!(
            groups.avoided(identity, &replicas, Some(4)),
            BTreeSet::from([n(2), n(3)])
        );
        // thoth-ng-5eyq.103: a call cut before it told keeps it so, to the same end; an answer,
        // to a search reading a vector field here, ends it.
        let mark = || lock(&groups.search_avoided)[&(identity, n(3), None)];
        let before = mark();
        groups.avoid(identity, n(3), None, None);
        assert_eq!((mark(), gone()), (before, BTreeSet::from([n(3)])));
        groups.avoid(identity, n(3), Some(4), Some(true));
        assert_eq!(gone(), BTreeSet::new());
        groups.avoid(identity, n(1), None, None);
        assert_eq!(gone(), BTreeSet::new(), "nor is one cut told not reached");
    }

    /// A replicated Shard's op goes to the Primary Replica last named, else this Node's own
    /// Data Replica, else the lowest; a refusal naming none moves it to the next Data Replica,
    /// once for all the ops it refused together, and one naming a Data Replica moves it there.
    #[test]
    fn a_refusal_moves_the_route_to_the_primary_replica_named_or_the_next_data_replica() {
        let n = Uuid::from_u128;
        let network = crate::transport::InMemoryNetwork::new(1, Default::default());
        let groups = Groups::new(
            n(2),
            Arc::new(thoth_engine::fs::RealFs),
            network.transport("2"),
            Weak::new(),
            &EngineConfig::default(),
            Arc::default(),
        );
        let identity = ShardIdentity {
            tenant_id: 1,
            collection_id: 7,
            shard_id: 0,
        };
        let replicas = BTreeSet::from([n(1), n(2), n(3)]);
        assert_eq!(groups.route(identity, &replicas).0, n(2), "its own Replica");
        let elsewhere = BTreeSet::from([n(3), n(4), n(5)]);
        assert_eq!(groups.route(identity, &elsewhere).0, n(3), "the lowest");
        groups.refused(identity, &replicas, (n(2), 0), None);
        assert_eq!(groups.route(identity, &replicas).0, n(3));
        // Another op refused by Node 2 before the first's refusal moved the route.
        groups.refused(identity, &replicas, (n(2), 0), None);
        assert_eq!(groups.route(identity, &replicas).0, n(3));
        groups.refused(identity, &replicas, (n(3), 0), None);
        assert_eq!(
            groups.route(identity, &replicas).0,
            n(1),
            "round to the lowest"
        );
        // A refusal by Node 2 answered late, the route moved past it since: it stays.
        groups.refused(identity, &replicas, (n(2), 0), None);
        assert_eq!(groups.route(identity, &replicas).0, n(1));
        groups.refused(identity, &replicas, (n(1), 4), Some(n(3)));
        assert_eq!(groups.route(identity, &replicas).0, n(3));
        // A Primary Replica of a later term, then one of an earlier term named late.
        groups.refused(identity, &replicas, (n(3), 5), Some(n(2)));
        assert_eq!(groups.route(identity, &replicas).0, n(2));
        groups.refused(identity, &replicas, (n(1), 4), Some(n(3)));
        assert_eq!(groups.route(identity, &replicas).0, n(2), "an earlier term");
        // So named by the one the route goes to, cut off since that term: the route moves on.
        groups.refused(identity, &replicas, (n(2), 4), Some(n(1)));
        assert_eq!(groups.route(identity, &replicas), (n(3), 5), "off Node 2");
        groups.refused(identity, &replicas, (n(3), 5), Some(n(2)));
        groups.refused(identity, &replicas, (n(2), 5), Some(n(9)));
        assert_eq!(
            groups.route(identity, &replicas).0,
            n(3),
            "no Data Replica named"
        );
        // Its Collection dropped: the route is forgotten, and its gate once no Replica holds it.
        let gate = groups.gate(identity);
        groups.prune(&Catalog::default());
        assert!(lock(&groups.routes).is_empty());
        assert_eq!(lock(&groups.gates).len(), 1, "a stop or an open holds it");
        drop(gate);
        groups.prune(&Catalog::default());
        assert!(lock(&groups.gates).is_empty());
    }

    /// thoth-ng-5eyq.55: the route moved off a Data Replica that did not serve outranks this
    /// Node's Replica naming that one Primary Replica, until it names one of a later term; one
    /// moved during an election, the Replica naming none, gives way to the Primary Replica it
    /// then names. The term `route` returns rises only as a Primary Replica of a later term is
    /// known, not as another op's refusal moves the route.
    #[test]
    fn a_route_moved_off_a_data_replica_outranks_this_node_s_replica_naming_it_until_a_later_term()
    {
        let n = Uuid::from_u128;
        let network = crate::transport::InMemoryNetwork::new(1, Default::default());
        let groups = Groups::new(
            n(2),
            Arc::new(thoth_engine::fs::RealFs),
            network.transport("2"),
            Weak::new(),
            &EngineConfig::default(),
            Arc::default(),
        );
        let identity = ShardIdentity {
            tenant_id: 1,
            collection_id: 7,
            shard_id: 0,
        };
        let replicas = BTreeSet::from([n(1), n(2), n(3)]);
        let route = |known| groups.route_by(identity, &replicas, known);
        let refused = |from, known| groups.refused_by(identity, &replicas, (from, 0), None, known);
        // Its own Replica, the Primary Replica at term 4, refuses naming none (its lease lapsed):
        // the route moves on, and stays off it while it names itself at term 4.
        let itself = (4, Some(n(2)));
        assert_eq!(route(itself), (n(2), 4));
        refused(n(2), itself);
        assert_eq!(route(itself), (n(3), 4), "off itself");
        // Node 3, which it names at term 4, not reached: the route moves on again.
        let three = (4, Some(n(3)));
        refused(n(3), three);
        assert_eq!(route(three), (n(1), 4), "off Node 3");
        // A Primary Replica of term 5 named: it goes there, at the later term.
        assert_eq!(route((5, Some(n(3)))), (n(3), 5));
        // During term 5's election, naming none: moved off Node 1 at the route's term, so the
        // Primary Replica of term 5, once named, outranks the move.
        refused(n(1), (5, None));
        assert_eq!(route((5, None)), (n(2), 4));
        assert_eq!(route((5, Some(n(3)))), (n(3), 5));
    }

    /// thoth-ng-5eyq.55: a call is given up at once once a Primary Replica of a later term is
    /// known, after a heartbeat once this Node's Replica names another at a term no earlier than
    /// the route's, and never as another op's refusal moves the route at the same term, nor
    /// while this Node's Replica names the one called or is behind the route.
    #[test]
    fn a_call_is_given_up_once_another_primary_replica_is_known_and_not_as_another_op_moves_the_route(
    ) {
        let n = Uuid::from_u128;
        let network = crate::transport::InMemoryNetwork::new(1, Default::default());
        let groups = Groups::new(
            n(2),
            Arc::new(thoth_engine::fs::RealFs),
            network.transport("2"),
            Weak::new(),
            &EngineConfig::default(),
            Arc::default(),
        );
        let identity = ShardIdentity {
            tenant_id: 1,
            collection_id: 7,
            shard_id: 0,
        };
        let replicas = BTreeSet::from([n(1), n(2), n(3)]);
        let (now, beat) = (Duration::ZERO, Duration::from_secs(1));
        let given_up = |call, waited, known| {
            groups.given_up_by(identity, &replicas, call, (waited, now), known, &mut true)
        };
        // Sent to Node 1, the Primary Replica of term 4 this Node's Replica names: held, however
        // long, until it names Node 3 at term 5.
        let one = (4, Some(n(1)));
        assert!(!given_up((n(1), 4), beat * 30, one));
        assert!(!given_up((n(1), 4), beat * 30, (5, None)), "an election");
        assert!(
            given_up((n(1), 4), now, (5, Some(n(3)))),
            "a later term, at once"
        );
        // A refusal named Node 1 Primary Replica of term 4; Node 1's refusal of another op moves
        // the route on, and gives up no call to it, this Node's Replica naming it or none here.
        groups.refused_by(identity, &replicas, (n(3), 4), Some(n(1)), (0, None));
        groups.refused_by(identity, &replicas, (n(1), 4), None, (0, None));
        assert_eq!(groups.route_by(identity, &replicas, (0, None)), (n(2), 4));
        assert!(!given_up((n(1), 4), beat, (0, None)));
        assert!(!given_up((n(1), 4), beat * 30, one));
        // From no route heard of, its own Replica, the Primary Replica of term 4, refused naming
        // none: the route moves on to Node 3, which, not that Primary Replica, is passed over
        // once silent a heartbeat.
        lock(&groups.routes).clear();
        let itself = (4, Some(n(2)));
        groups.refused_by(identity, &replicas, (n(2), 4), None, itself);
        assert_eq!(groups.route_by(identity, &replicas, itself), (n(3), 4));
        assert!(!given_up((n(3), 4), beat / 2, itself));
        assert!(given_up((n(3), 4), beat, itself));
        // Nor with this Node's Replica behind the route, which a refusal took to term 6.
        groups.refused_by(identity, &replicas, (n(1), 6), Some(n(3)), itself);
        assert!(!given_up((n(3), 6), beat * 30, itself));
        assert!(!given_up((n(3), 6), beat, (0, None)), "no Replica here");
    }

    /// thoth-ng-5eyq.26.19: this Node's Replica halted, its Raft stopped, names no Primary
    /// Replica, though its metrics still name it at the term it led; so a route moved off it
    /// before, at term 0, as by a call given up, holds, and is not taken back to it each op, the
    /// halted Replica's refusals then moving nothing. Fails without the stopped check in
    /// `known_by`: the route goes to the halted Replica.
    #[test]
    fn a_node_whose_replica_halted_routes_as_one_holding_none() {
        let n = Uuid::from_u128;
        let network = crate::transport::InMemoryNetwork::new(1, Default::default());
        let groups = Groups::new(
            n(2),
            Arc::new(thoth_engine::fs::RealFs),
            network.transport("2"),
            Weak::new(),
            &EngineConfig::default(),
            Arc::default(),
        );
        let identity = ShardIdentity {
            tenant_id: 1,
            collection_id: 7,
            shard_id: 0,
        };
        let replicas = BTreeSet::from([n(1), n(2), n(3)]);
        let mut m = openraft::RaftMetrics::<Types>::new_initial(2);
        (m.current_term, m.current_leader) = (1, Some(2));
        assert_eq!(known_by(&m), (1, Some(n(2))), "leading");
        // Shut down, as its Node stops or its Collection is dropped: it names none.
        m.running_state = Err(openraft::errors::Fatal::Stopped);
        assert_eq!(known_by(&m), (0, None), "shut down");
        // Halted, it stopped on a storage error; any way it stopped is alike here.
        m.running_state = Err(openraft::errors::Fatal::Panicked);
        let halted = known_by(&m);
        lock(&groups.routes).insert(identity, (0, n(3)));
        assert_eq!(groups.route_by(identity, &replicas, halted), (n(3), 0));
        // Node 3 names the Primary Replica of term 2: it goes there.
        groups.refused_by(identity, &replicas, (n(3), 2), Some(n(1)), halted);
        assert_eq!(groups.route_by(identity, &replicas, halted), (n(1), 2));
    }

    /// thoth-ng-5eyq.26.3: a Node holding no Replica of the Shard, which hears of the next
    /// Primary Replica only from a refusal, gives up a call once it waited the longest election
    /// timeout (4 heartbeats here), and the route moves to the next Data Replica; a Node whose
    /// Replica names the one called, or none during an election, still holds it. Once an op:
    /// the next call is held to the attempt's end, so a Primary Replica slow, not lost, is not
    /// sent the op again each election timeout. A write's is counted from the end of the wait it
    /// may spend there for its ingest limits (thoth-ng-5eyq.129): fails without, one held back by
    /// its Primary Replica taken for one unanswered.
    #[test]
    fn a_node_holding_no_replica_gives_up_a_call_once_it_waited_an_election_timeout() {
        let n = Uuid::from_u128;
        let groups = groups_of(n(5));
        let identity = shard_of(0);
        let replicas = BTreeSet::from([n(1), n(2), n(3)]);
        let mut elect = true;
        let mut given_up_past = |held, call, waited, known| {
            groups.given_up_by(identity, &replicas, call, (waited, held), known, &mut elect)
        };
        let election = Duration::from_millis(groups.config().election_timeout_max);
        assert_eq!(election, Duration::from_secs(4));
        assert_eq!(groups.route_by(identity, &replicas, (0, None)), (n(1), 0));
        let held = Duration::from_secs(1);
        assert!(!given_up_past(held, (n(1), 0), election, (0, None)));
        let mut given_up = |call, waited, known| given_up_past(Duration::ZERO, call, waited, known);
        let waited = election - Duration::from_millis(1);
        assert!(!given_up((n(1), 0), waited, (0, None)));
        assert!(!given_up((n(1), 0), election * 30, (4, Some(n(1)))));
        assert!(!given_up((n(1), 0), election * 30, (5, None)));
        assert!(given_up((n(1), 0), election, (0, None)));
        // As `Coordinator::on_group` does with a call given up: the next Data Replica, whose
        // call is not given up so.
        groups.refused_by(identity, &replicas, (n(1), 0), None, (0, None));
        assert_eq!(groups.route_by(identity, &replicas, (0, None)).0, n(2));
        assert!(!given_up((n(2), 0), election * 30, (0, None)), "once an op");
    }

    /// The groups of Node `node`, alone, without a Catalog.
    fn groups_of(node: Uuid) -> Groups {
        let network = crate::transport::InMemoryNetwork::new(1, Default::default());
        let fs = Arc::new(thoth_engine::fs::RealFs);
        let not_open = Arc::default();
        let config = EngineConfig::default();
        Groups::new(
            node,
            fs,
            network.transport("2"),
            Weak::new(),
            &config,
            not_open,
        )
    }

    /// Shard `shard_id` of Collection 7.
    fn shard_of(shard_id: u32) -> ShardIdentity {
        ShardIdentity {
            tenant_id: 1,
            collection_id: 7,
            shard_id,
        }
    }

    /// A replicated Collection of the definitions `active`.
    fn collection(active: Vec<IndexDefinition>) -> Collection {
        Collection {
            tenant_id: 1,
            name: "hinted".into(),
            id: Uuid::from_u128(7),
            state: crate::catalog::CollectionState::Active,
            shards: Vec::new(),
            fields: BTreeMap::new(),
            dropped_fields: BTreeSet::new(),
            field_ids: None,
            active,
            reported: BTreeMap::new(),
            codebooks: BTreeMap::new(),
            version: 1,
            data_replicas: 3,
            search_replicas: None,
            activation_replicas: None,
        }
    }

    /// A Replica's readiness: a Confirmation `confirmed` ms old, if any, its view covering Seq
    /// `covered`, having applied Seq `applied`.
    fn ready(confirmed: Option<u64>, covered: u64, applied: u64) -> Ready {
        Ready {
            generation: 0,
            applied,
            covered,
            confirmed,
            building: Vec::new(),
            codebooks: Vec::new(),
        }
    }

    /// thoth-ng-5eyq.26.3: a search passes over a Replica a hint no older than the stated
    /// staleness says will not answer it, as one holding no Confirmation within the bound when
    /// hinted, one building a definition the search reads (only for those searches), or one
    /// without the Codebook version named for the vector field the search reads (only for those
    /// searches), while another may; one within the bound when hinted is asked, though past it
    /// by now at the hint's age; a hint older than the staleness is unknown, and all hinted
    /// unready are asked as before. The Replica the turn falls on is passed over each time, but
    /// for want of a Confirmation by a search that may be answered stale.
    #[test]
    fn a_search_passes_over_a_replica_hinted_not_to_answer_it_while_another_may() {
        let n = Uuid::from_u128;
        let groups = groups_of(n(9));
        let identity = shard_of(0);
        let replicas = BTreeSet::from([n(1), n(2), n(3)]);
        let text = IndexDefinition {
            field_id: 1,
            kind: IndexKind::Text(Default::default()),
        };
        let vector = IndexDefinition {
            field_id: 4,
            kind: IndexKind::Vector {
                dims: 4,
                metric: thoth_format::Metric::Cosine,
            },
        };
        let mut c = collection(vec![text.clone(), vector.clone()]);
        let named = crate::catalog::CodebookVersion {
            version: 3,
            hash: [0; 32],
            bytes: 1,
            node: n(1),
        };
        c.codebooks.insert(vector.definition_id(), named);
        // Each search reads the text definition. Turn 1 falls on Node 2.
        let reads = [text.definition_id()];
        let read = |field| (field, &reads[..]);
        let asked = |field, stale| {
            groups.search_copy(identity, &replicas, None, 1, (&c, read(field), stale))
        };
        let copy = |field| asked(field, false);
        assert_eq!(copy(None), n(2));
        let now = Instant::now();
        let held = vec![(vector.definition_id(), 3)];
        let good = Ready {
            codebooks: held.clone(),
            ..ready(Some(100), 10, 10)
        };
        for node in [1, 3] {
            groups.hints.heard(identity, n(node), now, good.clone());
        }
        let within = groups.freshness.bound - groups.freshness.margin;
        let cases = [
            ("no Confirmation", ready(None, 10, 10), None),
            (
                "its Confirmation past the bound when hinted",
                ready(Some(within.as_millis() as u64), 10, 10),
                None,
            ),
            (
                "building",
                Ready {
                    building: vec![text.definition_id()],
                    ..good.clone()
                },
                None,
            ),
            (
                "no Codebook",
                Ready {
                    codebooks: Vec::new(),
                    ..good.clone()
                },
                Some(4),
            ),
            (
                "two behind",
                Ready {
                    codebooks: vec![(vector.definition_id(), 1)],
                    ..good.clone()
                },
                Some(4),
            ),
        ];
        for (case, hinted, field) in cases {
            let unconfirmed = hinted.confirmed.is_none_or(|ms| ms > 100);
            groups.hints.heard(identity, n(2), Instant::now(), hinted);
            assert_ne!(copy(field), n(2), "{case}");
            // Named by a page's token, it is asked all the same, until it refuses.
            let (named, read) = (Some(n(2)), read(field));
            let paged = groups.search_copy(identity, &replicas, named, 1, (&c, read, false));
            assert_eq!(paged, n(2), "{case}, named");
            // A search that may be answered stale asks it all the same, if only for want of a
            // Confirmation, as a Replica answers one stale under none.
            assert_eq!(asked(field, true) == n(2), unconfirmed, "{case}, stale");
            groups.hints.0.lock().unwrap().clear();
            for node in [1, 3] {
                groups
                    .hints
                    .heard(identity, n(node), Instant::now(), good.clone());
            }
        }
        // Building the text definition, it still answers the searches that do not read it.
        let building = Ready {
            building: vec![text.definition_id()],
            ..good.clone()
        };
        groups.hints.heard(identity, n(2), Instant::now(), building);
        let unread = (&c, (None, &[][..]), false);
        assert_eq!(
            groups.search_copy(identity, &replicas, None, 1, unread),
            n(2)
        );
        // Without the Codebook, it still answers the searches reading no vector field; one
        // version behind, the vector ones too.
        groups
            .hints
            .heard(identity, n(2), Instant::now(), ready(Some(100), 10, 10));
        assert_eq!(copy(None), n(2));
        let behind = Ready {
            codebooks: vec![(vector.definition_id(), 2)],
            ..good.clone()
        };
        groups.hints.heard(identity, n(2), Instant::now(), behind);
        assert_eq!(copy(Some(4)), n(2));
        // This Node's own Replica is asked whatever its hint says: it is asked without a call,
        // and its answer may be its Shard failed, which stops its Node.
        let own = groups_of(n(2));
        let unready = ready(None, 10, 10);
        own.hints.heard(identity, n(2), Instant::now(), unready);
        let at_own = own.search_copy(identity, &replicas, None, 0, (&c, read(None), false));
        assert_eq!(at_own, n(2));
        // Under a Confirmation within the bound when hinted, though past it by now: it likely
        // holds a newer one, as it keeps probing.
        let near = ready(Some(within.as_millis() as u64 - 100), 10, 10);
        groups.hints.0.lock().unwrap().clear();
        let second_ago = Instant::now() - Duration::from_secs(1);
        groups.hints.heard(identity, n(2), second_ago, near);
        assert_eq!(copy(None), n(2));
        // Older than the staleness: unknown.
        let old = now - groups.hints_within() - Duration::from_millis(1);
        groups.hints.0.lock().unwrap().clear();
        groups.hints.heard(identity, n(2), old, ready(None, 10, 10));
        assert_eq!(copy(None), n(2));
        // Every Replica hinted unready: as without hints.
        for node in [1, 2, 3] {
            groups
                .hints
                .heard(identity, n(node), Instant::now(), ready(None, 10, 10));
        }
        assert_eq!(copy(None), n(2));
    }

    /// thoth-ng-5eyq.26.3: a search asked stale goes first to the Replica whose last hint says
    /// its view covers the most, one whose hint is no older than the stated staleness before any
    /// whose is (a Replica heard of no more, as the Primary Replica of before lost with the
    /// majority, likely does not answer), then this Node's among those covering as much; a
    /// Replica not among those asked is not chosen, and none is without a hint.
    #[test]
    fn a_stale_search_goes_to_the_replica_whose_view_covers_most() {
        let n = Uuid::from_u128;
        let groups = groups_of(n(2));
        let identity = shard_of(0);
        let replicas = BTreeSet::from([n(1), n(2), n(3)]);
        let most = |asked: &BTreeSet<Uuid>| groups.most_covering(identity, asked);
        assert_eq!(most(&replicas), None);
        let old = Instant::now() - Duration::from_secs(600);
        groups.hints.heard(identity, n(1), old, ready(None, 40, 40));
        groups.hints.heard(identity, n(2), old, ready(None, 20, 40));
        groups.hints.heard(identity, n(3), old, ready(None, 30, 40));
        assert_eq!(most(&replicas), Some(n(1)));
        let asked = BTreeSet::from([n(2), n(3)]);
        assert_eq!(most(&asked), Some(n(3)));
        let now = Instant::now();
        groups.hints.heard(identity, n(3), now, ready(None, 10, 40));
        assert_eq!(most(&replicas), Some(n(3)), "a recent hint first");
        groups.hints.heard(identity, n(2), now, ready(None, 10, 40));
        assert_eq!(most(&replicas), Some(n(2)), "its own");
        // The Primary Replica's as old as it grows while a lost majority leaves each probe to its
        // whole wait, then older (thoth-ng-5eyq.100).
        let oldest = groups.hints_within() + GET_WITHIN;
        assert_eq!(oldest, Duration::from_secs(8), "at the defaults");
        for (age, first) in [
            (oldest - Duration::from_millis(500), n(1)),
            (oldest + Duration::from_millis(1), n(2)),
        ] {
            groups.hints.0.lock().unwrap().clear();
            let (now, taken) = (Instant::now(), Instant::now() - age);
            groups
                .hints
                .heard(identity, n(1), taken, ready(None, 40, 40));
            groups.hints.heard(identity, n(2), now, ready(None, 20, 40));
            assert_eq!(most(&replicas), Some(first), "{age:?}");
        }
    }

    /// thoth-ng-5eyq.100: a round that may be answered stale goes to the Replica named, as the one
    /// whose view covers most, though it refused to answer fresh a moment ago, where this Node's
    /// own, which refused before it, is passed over no more; a round answered fresh goes to this
    /// Node's.
    #[test]
    fn a_stale_round_goes_to_a_replica_that_refused_to_answer_fresh_a_moment_ago() {
        let n = Uuid::from_u128;
        let groups = groups_of(n(2));
        let (identity, c) = (shard_of(0), collection(Vec::new()));
        let replicas = BTreeSet::from([n(1), n(2), n(3)]);
        groups.avoid(identity, n(1), None, Some(true));
        let to = |stale| {
            let read = (&c, (None, &[][..]), stale);
            groups.search_copy(identity, &replicas, Some(n(1)), 0, read)
        };
        assert_eq!((to(true), to(false)), (n(1), n(2)));
    }

    /// thoth-ng-5eyq.26.3: the stated staleness of a readiness hint is 6 s at the defaults: two
    /// probe intervals of 1 s and two probe waits of 2 s.
    #[test]
    fn a_hint_is_stale_after_six_seconds_at_the_defaults() {
        let groups = groups_of(Uuid::from_u128(2));
        assert_eq!(groups.freshness.interval, Duration::from_secs(1));
        assert_eq!(groups.hints_within(), Duration::from_secs(6));
    }

    /// thoth-ng-5eyq.26.3: Replicas in order of the Seq a hint no older than the stated staleness
    /// says each applied, most first, those without one after, in the order given among those
    /// alike; a hint replaced only by a newer one.
    #[test]
    fn replicas_go_most_applied_first_as_hinted() {
        let n = Uuid::from_u128;
        let groups = groups_of(n(2));
        let identity = shard_of(0);
        let order = |nodes: [u128; 4]| groups.most_applied(identity, nodes.into_iter().map(n));
        assert_eq!(order([2, 1, 3, 4]), [n(2), n(1), n(3), n(4)]);
        let now = Instant::now();
        groups.hints.heard(identity, n(2), now, ready(None, 0, 10));
        groups.hints.heard(identity, n(3), now, ready(None, 0, 30));
        groups.hints.heard(identity, n(4), now, ready(None, 0, 10));
        assert_eq!(order([2, 1, 3, 4]), [n(3), n(2), n(4), n(1)]);
        // An older hint does not replace a newer one; one older than the staleness is unknown.
        groups.hints.heard(
            identity,
            n(4),
            now - Duration::from_secs(1),
            ready(None, 0, 50),
        );
        assert_eq!(order([2, 1, 3, 4]), [n(3), n(2), n(4), n(1)]);
        let old = now - groups.hints_within() - Duration::from_millis(1);
        groups.hints.0.lock().unwrap().clear();
        groups.hints.heard(identity, n(3), old, ready(None, 0, 30));
        assert_eq!(order([2, 1, 3, 4]), [n(2), n(1), n(3), n(4)]);
    }

    /// thoth-ng-5eyq.26.3: a hint passed on is aged from when it was asked for, not from when
    /// it came, and the Shard's hints are forgotten once the Catalog drops it.
    #[test]
    fn a_hint_passed_on_is_aged_from_its_asking_and_forgotten_with_its_shard() {
        let n = Uuid::from_u128;
        let groups = groups_of(n(2));
        let identity = shard_of(0);
        let asked = Instant::now() - Duration::from_secs(2);
        groups
            .hints
            .heard_all(identity, asked, vec![(n(1), 500, ready(Some(5), 1, 1))]);
        let [(node, age, _)] = &groups.hints.of(identity)[..] else {
            panic!("one hint");
        };
        assert_eq!(*node, n(1));
        assert!(*age >= 2_500, "{age} ms");
        groups.prune(&Catalog::default());
        assert!(groups.hints.of(identity).is_empty());
    }

    /// thoth-ng-5eyq.26.1: no Replication group's message is sent below the level of the release
    /// that adds them: the Replica is unreachable, which openraft tries again.
    #[test]
    fn no_replication_group_message_is_sent_below_the_replication_level() {
        let node = Uuid::from_u128(2);
        let record = crate::catalog::NodeRecord {
            addr: crate::catalog::NodeAddr {
                cluster: Some("node-2:7400".into()),
                release: Some("0.0.4".into()),
                ..Default::default()
            },
            state: crate::catalog::NodeState::Active,
            voter: true,
            joined: 0,
        };
        let mut catalog = Catalog {
            nodes: BTreeMap::from([(node, record)]),
            level: Some(Level(0, 0, 3)),
            ..Default::default()
        };
        let shard = ShardIdentity {
            tenant_id: 1,
            collection_id: 7,
            shard_id: 1,
        };
        let refused = address_of(&catalog, shard, node.as_u128()).unwrap_err();
        assert!(
            refused.starts_with("the cluster level is 0.0.3"),
            "{refused}"
        );
        catalog.level = Some(Level::REPLICATION);
        let address = address_of(&catalog, shard, node.as_u128());
        assert_eq!(address.as_deref(), Ok("node-2:7400"));
    }
}

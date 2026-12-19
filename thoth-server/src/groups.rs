//! The Replication groups of the replicated Shards a Node holds (replication design sections 2,
//! 9 and 11; thoth-ng-5eyq.6): each Shard placed here as a Data Replica runs its Replica, its
//! Replication WAL in the Shard's directory (`wal`), on a runtime of this Node's groups, apart
//! from the reconcile and every Catalog change, which never wait on a group's quorum or disk.
//! The Catalog asks for the group's Data Replicas; the group alone elects its Primary Replica.
//!
//! The Node transport carries each group's Raft messages to the Replica they are for, by Shard
//! and Node id: `append_entries`, `vote`, `pre_vote` (a Data Replica cut off past its election
//! timeout asks first, so healed it rejoins without deposing the Primary Replica) and
//! `transfer_leader` (a planned hand-over, and a step-down, cost no election timeout).
use crate::catalog::{Catalog, CatalogStore, Collection};
use crate::coordinator::{ApiError, NotOpen};
use crate::host::ShardHost;
use crate::shard_ops::Clauses;
use crate::transport::{Handler, Transport};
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
use openraft::{EmptyNode, LinearizerOption, OptionalSend, RaftNetworkFactory, RaftNetworkV2};
use serde::de::DeserializeOwned;
use serde::{Deserialize, Serialize};
use std::collections::{BTreeSet, HashMap};
use std::fmt::Display;
use std::future::Future;
use std::hash::BuildHasher;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, OnceLock, Weak};
use std::time::{Duration, Instant};
use thoth_engine::clock::SystemClock;
use thoth_engine::config::EngineConfig;
use thoth_engine::fs::Fs;
use thoth_engine::log::{Shard, ShardIdentity};
use thoth_replication::group::{
    self, Budget, GetError, HandOverError, NodeId, Options, Raft, Replica, Types, WriteError,
    QUORUM_LOST_AFTER,
};
use thoth_replication::snapshot::{Placement, ShardSnapshot};
use thoth_replication::{LogStore, Syncer, SEGMENT_BYTES};
use uuid::Uuid;

/// A Raft message of a Shard's Replication group, as the network between Nodes carries it: a
/// variant of its own, so that no other message a Node serves (a shard op, the Catalog's Raft,
/// a join, a file read) decodes as one.
///
/// shortcut: a Node of an earlier release answers it as a message it does not know; send it
/// only at the cluster level of the release that adds it ([`crate::catalog::Catalog::at_least`])
/// once the hardening bead names it (thoth-ng-5eyq.26).
#[derive(Serialize, Deserialize)]
pub(crate) enum GroupCall {
    /// For the Replica on Node `to` of Shard `shard`'s group.
    ShardGroup {
        shard: ShardIdentity,
        to: NodeId,
        message: GroupMessage,
    },
}

#[derive(Serialize, Deserialize)]
pub(crate) enum GroupMessage {
    Append(AppendEntriesRequest<Types>),
    Vote(VoteRequest<Types>),
    PreVote(VoteRequest<Types>),
    TransferLeader(TransferLeaderRequest<Types>),
}

fn cbor(message: &impl Serialize) -> Vec<u8> {
    let mut out = Vec::new();
    ciborium::into_writer(message, &mut out).expect("a message encodes");
    out
}

/// What a Node serves: each group's Raft messages, answered by the Raft `find` gives for the
/// Shard and Node they name (an error once it holds none: the caller takes the Replica to be
/// unreachable), and every other request through `rest`.
pub(crate) fn handler<F>(find: F, rest: Handler) -> Handler
where
    F: Fn(ShardIdentity, NodeId) -> Result<Raft, String> + Send + Sync + 'static,
{
    let find = Arc::new(find);
    Arc::new(move |request: Vec<u8>| {
        let Ok(GroupCall::ShardGroup { shard, to, message }) =
            ciborium::from_reader::<GroupCall, _>(&request[..])
        else {
            return rest(request);
        };
        let raft = find(shard, to);
        Box::pin(async move {
            fn answer<T: Serialize>(answer: Result<T, impl Display>) -> Vec<u8> {
                cbor(&answer.map_err(|e| e.to_string()))
            }
            let raft = match raft {
                Ok(raft) => raft,
                Err(why) => return answer::<()>(Err(why)),
            };
            match message {
                GroupMessage::Append(rpc) => answer(
                    (raft.append_entries(rpc).await)
                        .map(|r| -> StreamAppendResult<Types> { r.map_err(Into::into) }),
                ),
                GroupMessage::Vote(rpc) => answer(raft.vote(rpc).await),
                GroupMessage::PreVote(rpc) => answer(raft.pre_vote(rpc).await),
                GroupMessage::TransferLeader(rpc) => answer(raft.handle_transfer_leader(rpc).await),
            }
        })
    })
}

/// A Replica's side of its group's messages: it reaches the other Data Replicas at the cluster
/// address this Node's Catalog records for their Node, read at each message, so a Node that
/// restarts elsewhere is reached there.
struct Network {
    shard: ShardIdentity,
    transport: Arc<dyn Transport>,
    catalog: Weak<CatalogStore>,
}

impl RaftNetworkFactory<Types> for Network {
    type Network = ToReplica;

    async fn new_client(&mut self, target: NodeId, _node: &EmptyNode) -> ToReplica {
        ToReplica {
            shard: self.shard,
            to: target,
            transport: Arc::clone(&self.transport),
            catalog: self.catalog.clone(),
        }
    }
}

/// The messages to the Replica on Node `to`. An answer that does not come back within the
/// deadline openraft gives (`RPCOption::soft_ttl`), or that is an error, makes the Replica
/// unreachable to openraft, as for the Catalog's group (`raft::ToNode`).
struct ToReplica {
    shard: ShardIdentity,
    to: NodeId,
    transport: Arc<dyn Transport>,
    catalog: Weak<CatalogStore>,
}

impl ToReplica {
    async fn call<T: DeserializeOwned>(
        &self,
        message: GroupMessage,
        option: &RPCOption,
    ) -> Result<T, Unreachable<Types>> {
        let unreachable = |e: &dyn Display| Unreachable::from_string(e);
        let node = Uuid::from_u128(self.to);
        let address = (self.catalog.upgrade())
            .and_then(|store| store.snapshot().nodes.get(&node)?.addr.cluster.clone())
            .ok_or_else(|| unreachable(&format!("no cluster address for Node {node}")))?;
        let call = GroupCall::ShardGroup {
            shard: self.shard,
            to: self.to,
            message,
        };
        let ttl = option.soft_ttl();
        let answer = tokio::time::timeout(ttl, self.transport.call(&address, cbor(&call))).await;
        let late = |_| unreachable(&format!("no answer from `{address}` within {ttl:?}"));
        let answer = answer.map_err(late)?;
        let answer = answer.map_err(|e| unreachable(&e))?;
        let answer: Result<T, String> =
            ciborium::from_reader(answer.as_slice()).map_err(|e| unreachable(&e))?;
        answer.map_err(|e| unreachable(&e))
    }
}

impl RaftNetworkV2<Types> for ToReplica {
    type SnapshotData = ShardSnapshot;

    async fn append_entries(
        &mut self,
        rpc: AppendEntriesRequest<Types>,
        option: RPCOption,
    ) -> Result<AppendResult<Types>, RPCError<Types>> {
        // No conflict hint on the wire, as for the Catalog's group: the Primary Replica finds the
        // matching entry by search.
        let appended: StreamAppendResult<Types> =
            self.call(GroupMessage::Append(rpc), &option).await?;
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

    /// shortcut: no Shard snapshot crosses the Node transport, so a Data Replica further behind
    /// than the Replication WAL's retention (`group::config`) does not catch up; carry it with
    /// Search-only Replicas, which copy one (thoth-ng-5eyq.10).
    async fn full_snapshot(
        &mut self,
        _vote: VoteOf<Types>,
        _snapshot: SnapshotOf<Types, ShardSnapshot>,
        _cancel: impl Future<Output = ReplicationClosed> + OptionalSend + 'static,
        _option: RPCOption,
    ) -> Result<SnapshotResponse<Types>, StreamingError<Types>> {
        let why = "no Shard snapshot crosses the Node transport yet";
        Err(Unreachable::<Types>::from_string(why).into())
    }
}

/// The Data Replica of `voters` that initializes Shard `identity`'s group, and so is its first
/// Primary Replica: the others hold no group until it reaches them, and stand for no election.
/// Shard by Shard in turn from one the Collection's id picks, so the first Primary Replicas of a
/// Collection, and of Collections of one Shard, are spread over their Nodes. One alone, so that
/// a Node that lost its data never starts a second history of the Shard (replication design
/// section 9, "Lossy recovery under a new Shard incarnation").
///
/// shortcut: a group whose initializing Node is down at the create does not form until it
/// returns, and never if it is lost for good; let another Data Replica initialize it once the
/// Catalog can say that no history of the Shard exists yet (thoth-ng-5eyq.26).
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

/// A Replica of this Node, by its Shard.
enum Member {
    /// Opening its Replication WAL and Raft, for the start numbered so, over its Shard.
    Starting(u64, Weak<Shard>),
    Running(Arc<Replica>),
    /// Did not open, logged with why then.
    Failed,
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
    /// The hand-overs of this Node's planned stop, once begun ([`Self::leave_all`]).
    leaving: Mutex<Option<tokio::task::JoinHandle<Vec<Option<bool>>>>>,
    /// The Primary Replicas held here as the planned stop began, and those handed over.
    handed_over: OnceLock<(usize, usize)>,
    /// Numbers each start, so that an open a stop overtook knows it.
    starts: AtomicU64,
    /// Each Shard's open and stop, one at a time: an open waits for the open and the stop
    /// before it to end, so two Replicas never hold one Replication WAL. Kept while the Shard's
    /// Collection is active or a Replica of it is here ([`Self::prune`]).
    gates: Mutex<HashMap<ShardIdentity, Arc<tokio::sync::Mutex<()>>>>,
    /// The Node each replicated Shard's next op goes to, and the Raft term it was heard at: its
    /// Primary Replica as last heard of.
    routes: Mutex<HashMap<ShardIdentity, (u64, Uuid)>>,
}

fn lock<T>(m: &Mutex<T>) -> MutexGuard<'_, T> {
    m.lock().unwrap_or_else(|p| p.into_inner())
}

/// Lists Shard `identity` in `list`, the Shards not open, for `why`, its Collection named as
/// `catalog` holds it: its Replica did not start.
fn not_open(
    list: &Mutex<Vec<NotOpen>>,
    catalog: &Weak<CatalogStore>,
    identity: ShardIdentity,
    why: String,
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
    });
}

/// The Replication WAL directory of the replicated Shard whose directory is `root`, made, and
/// made durable, before its Engine Shard first opens there (`docs`): so one whose Engine Shard
/// opened before and whose Replication WAL is gone lost it, while the Node was down, and with
/// it what its Replica voted and acknowledged. Such a Replica does not start, never voting or
/// initializing a group again from nothing: refused, saying why.
pub(crate) fn wal_dir(fs: &dyn Fs, root: &Path) -> Result<PathBuf, String> {
    let wal = root.join("wal");
    let held = match fs.list(root) {
        Ok(names) => names,
        Err(thoth_engine::fs::FsError::Io(e)) if e.kind() == std::io::ErrorKind::NotFound => {
            Vec::new()
        }
        Err(e) => return Err(format!("listing its Shard's directory: {e}")),
    };
    // shortcut: a Shard directory lost whole, or a `wal/` emptied with nothing applied, starts
    // its Replica empty, though it may have voted; a durable record that the Replica ran here
    // refuses it, lifted by thoth-ng-5eyq.9's durable selection record.
    if held.iter().any(|n| n == "wal") {
        return Ok(wal);
    }
    if held.iter().any(|n| n == "docs") {
        return Err(format!(
            "its Replication WAL is missing ({}): its Replica does not start, as it may have \
             voted or acknowledged entries it no longer holds",
            wal.display()
        ));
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

/// How long a search's check that a Replica is its Shard's Primary Replica waits for a majority
/// to confirm it once its lease has run out ([`leading`]).
const LEADING_WAIT: Duration = Duration::from_secs(1);

/// How long a get waits for its Read barrier and for its Replica to apply through it, before it
/// is refused for the routing Node to try another Data Replica ([`Replica::get`]).
pub(crate) const GET_WITHIN: Duration = Duration::from_secs(2);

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
        Self {
            node,
            running: OnceLock::new(),
            fs,
            transport,
            catalog,
            budget: Budget::of(config),
            op_id_retention: config.log.op_id_retention,
            members: Arc::default(),
            not_open,
            leaving: Mutex::default(),
            handed_over: OnceLock::new(),
            starts: AtomicU64::new(0),
            gates: Mutex::default(),
            routes: Mutex::default(),
        }
    }

    /// This Node's id, its Replicas' id in their groups.
    pub(crate) fn node(&self) -> Uuid {
        self.node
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
        // Only the reconcile starts groups, one at a time: no other start makes one meanwhile.
        let _ = self.running.set(Running { runtime, syncer });
        Ok(self.running.get().expect("set above"))
    }

    /// Starts this Node's Replica of the replicated Shard `identity`, open as `shard`, kept at
    /// `placement`, its Replication WAL in `wal`, in the group of the Data Replicas on `voters`,
    /// unless it runs or is starting already. Returns at once: the Replica opens on the groups'
    /// runtime, and the group is initialized there with `voters` if this Node is the one of them
    /// that [`initializes`] it and the Replica holds no group yet. A Replica that does not open
    /// is logged and listed among the Shards not open, so its Node is not ready and serves no
    /// call until it is restarted, as for a Shard that did not open; it refuses its Shard's ops
    /// from other Nodes, which ask the next Data Replica.
    pub fn start(
        &self,
        identity: ShardIdentity,
        shard: Arc<Shard>,
        placement: Placement,
        wal: PathBuf,
        voters: &BTreeSet<Uuid>,
    ) {
        let start = self.starts.fetch_add(1, Ordering::Relaxed);
        {
            let mut members = lock(&self.members);
            if matches!(
                members.get(&identity),
                Some(Member::Starting(..) | Member::Running(_))
            ) {
                return;
            }
            members.insert(identity, Member::Starting(start, Arc::downgrade(&shard)));
        }
        let running = match self.running() {
            Ok(running) => running,
            Err(e) => {
                let why = format!("its runtime did not start: {e}");
                tracing::error!(shard = %identity.label(), why, "the Replica of a replicated Shard did not start");
                lock(&self.members).insert(identity, Member::Failed);
                not_open(&self.not_open, &self.catalog, identity, why);
                return;
            }
        };
        let id = self.node.as_u128();
        let initialize = initializes(identity, voters) == Some(self.node);
        let voters: BTreeSet<NodeId> = voters.iter().map(Uuid::as_u128).collect();
        let (fs, syncer) = (Arc::clone(&self.fs), running.syncer.clone());
        let network = Network {
            shard: identity,
            transport: Arc::clone(&self.transport),
            catalog: self.catalog.clone(),
        };
        let options = Options {
            raft: group::config(),
            seed: seed(),
            budget: self.budget,
            op_id_retention: self.op_id_retention,
            clock: Arc::new(SystemClock),
        };
        let (members, gate) = (Arc::clone(&self.members), self.gate(identity));
        let (listed, catalog) = (Arc::clone(&self.not_open), self.catalog.clone());
        let open = async move {
            let opened = tokio::task::spawn_blocking(move || {
                LogStore::open(fs, &wal, &syncer, SEGMENT_BYTES)
            });
            let wal = opened.await.map_err(|e| e.to_string())?;
            let wal = wal.map_err(|e| format!("its Replication WAL: {e}"))?;
            let replica = Replica::open(id, Some(shard), placement, wal, network, options).await;
            let replica = replica.map_err(|e| e.to_string())?;
            let raft = replica.raft();
            let held = raft.is_initialized().await.map_err(|e| e.to_string())?;
            if initialize && !held {
                let initialized = raft.initialize(voters).await;
                initialized.map_err(|e| format!("initializing its group: {e}"))?;
            }
            tokio::spawn(replica.step_down(QUORUM_LOST_AFTER));
            Ok::<_, String>(replica)
        };
        running.runtime.spawn(async move {
            // Held until its Replica runs, or, overtaken by a stop, has stopped.
            let _one = gate.lock_owned().await;
            let current = |members: &HashMap<ShardIdentity, Member>| {
                matches!(members.get(&identity), Some(Member::Starting(s, _)) if *s == start)
            };
            // Stopped before it opened: it does not.
            if !current(&lock(&members)) {
                return;
            }
            let opened = open.await;
            let stopped = {
                let mut members = lock(&members);
                // Stopped while it opened, and perhaps started again since: it stops at once.
                if !current(&members) {
                    opened.ok()
                } else {
                    let member = match opened {
                        Ok(replica) => {
                            tracing::info!(shard = %identity.label(), "the Replica of a replicated Shard runs");
                            Member::Running(Arc::new(replica))
                        }
                        Err(why) => {
                            tracing::error!(shard = %identity.label(), why, "the Replica of a replicated Shard did not start");
                            not_open(&listed, &catalog, identity, why);
                            Member::Failed
                        }
                    };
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
            }),
            // Unavailable here, as one not reached: the routing Node asks the next Data
            // Replica. One that did not open is listed among the Shards not open ([`Self::start`]).
            Some(Member::Failed) | None => Err(ApiError::ShardUnavailable),
        }
    }

    /// The Raft of this Node's Replica of Shard `identity`, for a message to Node `to`.
    pub(crate) fn raft(&self, identity: ShardIdentity, to: NodeId) -> Result<Raft, String> {
        if to != self.node.as_u128() {
            let to = Uuid::from_u128(to);
            return Err(format!(
                "this is Node {}, not Node {to}: a message for another Node",
                self.node
            ));
        }
        match lock(&self.members).get(&identity) {
            Some(Member::Running(replica)) => Ok(replica.raft().clone()),
            _ => Err(format!(
                "no Replica of Shard {} runs on Node {}",
                identity.label(),
                self.node
            )),
        }
    }

    /// The Node the next op of replicated Shard `identity`, of the Data Replicas `replicas`,
    /// goes to: the Primary Replica this Node last heard of, else the one its own Replica
    /// knows, else its own Replica, else the lowest Data Replica (replication design section
    /// 9). A hint only: the Replica there checks it is the Primary Replica, by its lease or a
    /// Read barrier, never by openraft's metrics (thoth-ng-5eyq.28).
    pub(crate) fn route(&self, identity: ShardIdentity, replicas: &BTreeSet<Uuid>) -> Uuid {
        let heard = lock(&self.routes).get(&identity).map(|(_, node)| *node);
        let known = (self.replica(identity).ok())
            .and_then(|r| r.raft().metrics().borrow_watched().current_leader)
            .map(Uuid::from_u128);
        [heard, known, Some(self.node)]
            .into_iter()
            .flatten()
            .find(|n| replicas.contains(n))
            .or_else(|| replicas.first().copied())
            .unwrap_or(self.node)
    }

    /// Node `from` refused an op of replicated Shard `identity` at Raft term `term`, naming
    /// `leader` as its Primary Replica, or none (it does not know one, did not answer, or holds
    /// no Replica that serves): the next op goes to `leader` if it is one of the Data Replicas
    /// `replicas` and `term` is no earlier than the route's, so that a refusal answered late
    /// never takes the route back to an earlier Primary Replica; else to the Data Replica after
    /// `from`, in id order, unless another op's refusal moved the route already.
    pub(crate) fn refused(
        &self,
        identity: ShardIdentity,
        replicas: &BTreeSet<Uuid>,
        (from, term): (Uuid, u64),
        leader: Option<Uuid>,
    ) {
        let mut routes = lock(&self.routes);
        let heard = routes.get(&identity).copied();
        if let Some(leader) = leader.filter(|l| replicas.contains(l)) {
            if heard.is_none_or(|(at, _)| term >= at) {
                routes.insert(identity, (term, leader));
            }
            return;
        }
        if heard.is_some_and(|(_, node)| node != from) {
            return;
        }
        let after = replicas.range(from..).filter(|n| **n != from);
        if let Some(next) = after.chain(replicas).find(|n| **n != from) {
            // No later term heard of: the route's stays.
            routes.insert(identity, (heard.map_or(0, |(at, _)| at), *next));
        }
    }

    /// Forgets the routes of the Shards whose Collection `catalog` holds active no more: a
    /// dropped Collection's; and their gates once no Replica of them is here, starting or
    /// stopping: such a Shard never starts again, as a replicated Collection is only created,
    /// then dropped. Run at each reconcile.
    pub(crate) fn prune(&self, catalog: &Catalog) {
        let held = |identity: &ShardIdentity| crate::coordinator::locate(catalog, *identity);
        lock(&self.routes).retain(|identity, _| held(identity).is_some());
        let members = lock(&self.members);
        lock(&self.gates).retain(|identity, gate| {
            held(identity).is_some()
                || members.contains_key(identity)
                || Arc::strong_count(gate) > 1
        });
    }

    /// The gate of Shard `identity`'s opens and stops ([`Self::gates`]).
    fn gate(&self, identity: ShardIdentity) -> Arc<tokio::sync::Mutex<()>> {
        Arc::clone(lock(&self.gates).entry(identity).or_default())
    }

    /// Stops this Node's Replica of Shard `identity`, if any, one starting included, and
    /// returns once it no longer holds its Shard. Blocking: waits for its Raft to stop, which
    /// waits on its storage. An open under way ends first, under the Shard's gate, and finding
    /// its start overtaken stops its Replica itself; a start after this one opens only once
    /// this stop has passed the gate, so no two opens of one Replication WAL overlap: the gate
    /// stays, one per Shard, as long as a start may follow.
    pub fn stop(&self, identity: ShardIdentity) {
        let member = lock(&self.members).remove(&identity);
        let (replica, shard) = match member {
            Some(Member::Running(r)) => {
                let shard = r.shard().map_or_else(Weak::new, Arc::downgrade);
                (Some(Arc::clone(&r)), shard)
            }
            Some(Member::Starting(_, shard)) => (None, shard),
            Some(Member::Failed) | None => (None, Weak::new()),
        };
        let Some(running) = self.running.get() else {
            return;
        };
        let gate = self.gate(identity);
        // Waiting on a runtime may not happen on an async thread: on a thread of its own.
        std::thread::scope(|s| {
            s.spawn(|| {
                running.runtime.block_on(async {
                    let _one = gate.lock().await;
                    if let Some(replica) = &replica {
                        replica.shutdown().await;
                    }
                })
            });
        });
        drop(replica);
        // Its state machine's task lets go of the Shard soon after the Raft stops.
        let start = Instant::now();
        while Weak::strong_count(&shard) > 1 && start.elapsed() < Duration::from_secs(30) {
            std::thread::sleep(Duration::from_millis(10));
        }
    }

    /// Begins this Node's planned stop, once: each Replica here stops standing for election,
    /// and each Primary Replica here hands its role to another Data Replica ([`leave`]), all at
    /// once on the groups' runtime, so no group waits out an election timeout. Returns at once:
    /// called as the Node stops serving, the hand-overs run while its calls in flight drain.
    pub fn leave_all(&self) {
        let Some(running) = self.running.get() else {
            return;
        };
        let mut leaving = lock(&self.leaving);
        if leaving.is_none() {
            // A Replica still `Starting` runs no group yet, so holds no role to hand over; one
            // that starts meanwhile stops with the rest, its group electing.
            let replicas = self.running_replicas().into_iter();
            let by = tokio::time::Instant::now() + LEAVE_WITHIN;
            let all = futures_util::future::join_all(replicas.map(|(i, r)| leave(i, r, by)));
            *leaving = Some(running.runtime.spawn(all));
        }
    }

    /// Stops every Replica here ([`Self::stop`]) once the hand-overs of the planned stop
    /// ([`Self::leave_all`]), begun now if not yet, ended: within [`LEAVE_WITHIN`] of their
    /// start, past which each Replica stops all the same and its group elects. Blocking.
    pub fn stop_all(&self) {
        self.leave_all();
        let leaving = lock(&self.leaving).take();
        if let (Some(running), Some(leaving)) = (self.running.get(), leaving) {
            // Each `leave` ends by its bound; this one stands for them all, should one not.
            // shortcut: the last Node of a full shutdown, no Data Replica left to answer, waits
            // out the hand-over bound, lifted once a shutdown of the whole cluster is known as
            // one and skips the hand-overs (thoth-ng-5eyq.26)
            let bounded = async {
                tokio::time::timeout(LEAVE_WITHIN + Duration::from_secs(1), leaving).await
            };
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
        let identities: Vec<_> = lock(&self.members).keys().copied().collect();
        for identity in identities {
            self.stop(identity);
        }
    }

    /// Whether this Node's Replica of Shard `identity` runs a group stopped by its storage or a
    /// panic ([`stopped`]): its Shard failed here.
    pub(crate) fn failed_here(&self, identity: ShardIdentity) -> bool {
        // shortcut: only a request finds a Shard failed, so a Data Replica whose Replication WAL
        // fails in the background is noticed by none and its Shard runs on two Data Replicas
        // unseen, lifted once the Node watches each Replica's group and stops itself
        // (thoth-ng-5eyq.26)
        let replica = match lock(&self.members).get(&identity) {
            Some(Member::Running(replica)) => Arc::clone(replica),
            _ => return false,
        };
        let state = replica
            .raft()
            .metrics()
            .borrow_watched()
            .running_state
            .clone();
        let failed = matches!(state, Err(fatal) if fatal != openraft::errors::Fatal::Stopped);
        failed && replica.halted().is_none()
    }

    /// Once a planned stop's hand-overs ended ([`Self::stop_all`]): the Primary Replicas held
    /// here as they began, and those handed to another Data Replica. What tests read.
    #[doc(hidden)]
    pub fn handed_over(&self) -> Option<(usize, usize)> {
        self.handed_over.get().copied()
    }

    /// The Replicas running here, by Shard: what tests and measures read.
    #[doc(hidden)]
    pub fn running_replicas(&self) -> Vec<(ShardIdentity, Arc<Replica>)> {
        let members = lock(&self.members);
        let running = members.iter().filter_map(|(identity, m)| match m {
            Member::Running(replica) => Some((*identity, Arc::clone(replica))),
            _ => None,
        });
        running.collect()
    }
}

impl Drop for Groups {
    /// Stops every Replica, so nothing writes to the data directory once this returns.
    fn drop(&mut self) {
        let Some(running) = self.running.take() else {
            return;
        };
        let replicas: Vec<_> = lock(&self.members)
            .drain()
            .filter_map(|(_, m)| match m {
                Member::Running(replica) => Some(replica),
                _ => None,
            })
            .collect();
        // Neither waiting on a runtime nor dropping one may happen on an async thread: on a
        // thread of its own.
        let stopped = std::thread::spawn(move || {
            running.runtime.block_on(async {
                for replica in &replicas {
                    replica.shutdown().await;
                }
            });
            drop(replicas);
            drop(running);
        });
        let _ = stopped.join();
    }
}

/// How long a planned stop waits for each Data Replica it hands a Primary Replica's role to
/// ([`leave`]): two heartbeat intervals, where a healthy hand-over takes a few round trips.
const HAND_OVER_WITHIN: Duration = Duration::from_secs(2);

/// How long a planned stop waits for its hand-overs in all ([`Groups::stop_all`]): one
/// Data Replica that does not answer, then the next.
const LEAVE_WITHIN: Duration = Duration::from_secs(5);

/// Takes `replica`, of Shard `identity`, out of its group's elections, as its Node stops, and
/// if it is the Primary Replica hands its role to another Data Replica, the most caught up
/// first, the next if one does not answer in time ([`Replica::hand_over`]). Within
/// [`HAND_OVER_WITHIN`] for each, and by `by` for all; a hand-over that does not complete is
/// logged, and the Replica stops all the same. Whether it handed the role over, if it held it.
async fn leave(
    identity: ShardIdentity,
    replica: Arc<Replica>,
    by: tokio::time::Instant,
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
    // shortcut: two Nodes stopping at once can hand the Primary Replica to a Node that is also
    // leaving, lifted once a leaving Node tells the others, which then take no hand-over
    // (thoth-ng-5eyq.26)
    for to in others {
        let within =
            HAND_OVER_WITHIN.min(by.saturating_duration_since(tokio::time::Instant::now()));
        match replica.hand_over(to, within).await {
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
    tracing::warn!(shard = %identity.label(), "no Data Replica answered the hand-over of the Primary Replica here: this Node stops all the same, and its group elects");
    Some(false)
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

/// Whether `shard`, Node `here`'s Replica of a replicated Shard of `c`, is eligible for a search
/// of `clauses`: it holds the Codebook version `c` names for the vector definition the vector
/// clause reads, the one before it, so a retrain does not stop vector searches while each Node
/// installs the next version, as on a Collection of one copy, or a later one. A Replica that
/// opened, or was installed, after the Catalog named a version holds none until its Node
/// installs it (`coordinator::codebooks`), and one that lost its Codebook holds none either
/// (replication design section 9, "Codebooks"). Refused otherwise, saying so, for the routing
/// Node to ask the next Data Replica, or a partial search to leave the Shard out (RT2). `c` is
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
    }
}

/// `replica`, of Shard `identity`, whose group stopped, for `why`: shut down, as its Node stops
/// or its Collection is dropped here, it is unavailable, and the routing Node asks the next Data
/// Replica, as when it halted other than on its storage (`Replica::halted`); stopped by its
/// storage (its Replication WAL or its Engine) or a panic, its Shard failed, which stops its
/// Node as on a Shard of one copy (`Coordinator::failed`), and the group elects among the other
/// Data Replicas. A Replica behind its group's purge runs on, refusing: unavailable.
pub(crate) fn stopped(replica: &Replica, identity: ShardIdentity, why: impl Display) -> ApiError {
    let state = replica
        .raft()
        .metrics()
        .borrow_watched()
        .running_state
        .clone();
    match state {
        Ok(()) | Err(openraft::errors::Fatal::Stopped) => {
            tracing::warn!(shard = %identity.label(), %why, "the Replication group stopped on this Replica");
            ApiError::ShardUnavailable
        }
        // Halted, not by its storage (`Replica::halted`): an entry its Engine refuses (RS2), or a
        // Shard snapshot a check refused (RS6). The entry, not this Node, is at fault, and every
        // Replica of its release halts on it alike; stopping their Nodes would stop the cluster
        // for one Shard (INVARIANTS RS2).
        Err(_) if replica.halted().is_some() => {
            let halted = replica.halted().unwrap_or_default();
            crate::host::shard_open_gauge(identity).set(0.0);
            tracing::error!(shard = %identity.label(), halted, "the Replica halted, not on its storage: its Shard is unavailable here");
            ApiError::ShardUnavailable
        }
        Err(fatal) => ApiError::ShardFailed(format!("its Replication group stopped: {fatal}")),
    }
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
        // shortcut: refused at once, where `main` waits the ingest wait for its budget; wait as
        // it does once a Node's groups share the Engine's budget (thoth-ng-5eyq.15).
        WriteError::Backpressure => ApiError::Backpressure {
            retry_after_secs: 1,
        },
        e @ WriteError::TooLarge { .. } => ApiError::TooLarge(e.to_string()),
        WriteError::NotPrimaryReplica { leader } | WriteError::Unknown { leader } => {
            not_primary(replica, identity, here, leader)
        }
        WriteError::Stopped(why) => stopped(replica, identity, why),
    }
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

    /// A Replication WAL's directory is looked for through the Node's `Fs`, as every other file
    /// is: made on a Shard's first open, kept after, refused once gone beside the Engine's files,
    /// and a Shard directory that does not list is refused, not taken for a new one.
    #[test]
    fn a_replication_wal_directory_is_looked_for_through_the_node_s_fs() {
        use thoth_engine::fs::{FaultFs, OpKind, RealFs};
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path().join("collections/c/shard-1");
        let fs = FaultFs::new(Arc::new(RealFs));
        assert_eq!(wal_dir(&fs, &root), Ok(root.join("wal")));
        assert_eq!(wal_dir(&fs, &root), Ok(root.join("wal")));
        std::fs::create_dir(root.join("docs")).unwrap();
        std::fs::remove_dir(root.join("wal")).unwrap();
        let missing = wal_dir(&fs, &root).unwrap_err();
        assert!(missing.contains("Replication WAL is missing"), "{missing}");
        std::fs::create_dir(root.join("wal")).unwrap();
        fs.fail_at(OpKind::List, fs.op_count(OpKind::List) + 1);
        let unlisted = wal_dir(&fs, &root).unwrap_err();
        assert!(unlisted.contains("listing"), "{unlisted}");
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
        assert_eq!(groups.route(identity, &replicas), n(2), "its own Replica");
        let elsewhere = BTreeSet::from([n(3), n(4), n(5)]);
        assert_eq!(groups.route(identity, &elsewhere), n(3), "the lowest");
        groups.refused(identity, &replicas, (n(2), 0), None);
        assert_eq!(groups.route(identity, &replicas), n(3));
        // Another op refused by Node 2 before the first's refusal moved the route.
        groups.refused(identity, &replicas, (n(2), 0), None);
        assert_eq!(groups.route(identity, &replicas), n(3));
        groups.refused(identity, &replicas, (n(3), 0), None);
        assert_eq!(
            groups.route(identity, &replicas),
            n(1),
            "round to the lowest"
        );
        // A refusal by Node 2 answered late, the route moved past it since: it stays.
        groups.refused(identity, &replicas, (n(2), 0), None);
        assert_eq!(groups.route(identity, &replicas), n(1));
        groups.refused(identity, &replicas, (n(1), 4), Some(n(3)));
        assert_eq!(groups.route(identity, &replicas), n(3));
        // A Primary Replica of a later term, then one of an earlier term named late.
        groups.refused(identity, &replicas, (n(3), 5), Some(n(2)));
        assert_eq!(groups.route(identity, &replicas), n(2));
        groups.refused(identity, &replicas, (n(1), 4), Some(n(3)));
        assert_eq!(groups.route(identity, &replicas), n(2), "an earlier term");
        groups.refused(identity, &replicas, (n(2), 5), Some(n(9)));
        assert_eq!(
            groups.route(identity, &replicas),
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
}

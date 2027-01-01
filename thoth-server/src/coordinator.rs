//! The coordinator: the part of a request's handling that is not local to one Shard. Each call
//! is a plain async function that takes and returns plain structs, so the HTTP handlers stay
//! thin and another transport can call the same functions.
use crate::catalog::{
    shard_ranges, valid_name, Catalog, CatalogError, CatalogStore, Change, Cluster, Collection,
    CollectionState, FieldDecl, Level, NodeAddr, NodeState, Recovery, ShardRange, StartedFrom,
    HEARTBEAT, MAX_HEARTBEAT_MS, REPLICATED, VOTER_COUNTS,
};
use crate::codec::{check_pk, Codec, Document, DocumentIn};
use crate::config::{Config, ServerConfig};
use crate::groups::{FreshnessRule, Groups};
use crate::host::{CollectionHost, ShardHost};
use crate::log_budget::LogBudget;
use crate::shard_ops;
use crate::shard_service::{ShardClient, ShardRequest, ShardService};
use crate::stats::ApiStats;
use crate::transport::{Faults, InMemoryNetwork};
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::mpsc::RecvTimeoutError;
use std::sync::{Arc, Mutex, OnceLock};
use std::time::{Duration, Instant};
use thoth_engine::config::EngineConfig;
use thoth_engine::fields::FieldDictionaryStore;
use thoth_engine::fs::Fs;
use thoth_engine::log::{
    Ack, Engine, LogError, Revision, Shard, ShardIdentity, RESERVED_OP_ID_PREFIX,
};
use thoth_engine::schema::IndexState;
use thoth_engine::search::IndexDefinition;
use thoth_format::limits::{
    MAX_ACTIVE_FIELDS, MAX_BATCH_BYTES, MAX_FIELD_NAME_BYTES, MAX_OP_ID_BYTES, MAX_VECTOR_DIMS,
    MAX_VECTOR_ROWS,
};
use thoth_format::RecordBody;
use thoth_replication::group::{Publish, Published, Start};
use thoth_replication::snapshot::Placement;
use tokio::sync::watch;
use tracing::Instrument;
use uuid::Uuid;

mod aborts;
mod alter;
mod bootstrap;
mod catch_up;
mod codebooks;
mod delete_jobs;
mod dropping;
mod hand_over;
mod moves;
mod recover_shard;
mod reset;
mod route;
mod search;
mod search_only;
pub use aborts::Promotion;
pub use alter::CollectionAlter;
pub use delete_jobs::{DeleteJob, DeleteJobIn};
pub use reset::Reset;
use route::To;
pub(crate) use route::{fenced, holds_in_sync, holds_primary, locate};
pub use search::{SearchRequest, SearchResults};

/// 1 for a Shard that is open and hosted, 0 for one that is not.
pub const SHARD_OPEN: &str = "thoth_api_shard_open";
/// Searches in flight (gauge).
pub const SEARCHES_IN_FLIGHT: &str = "thoth_api_searches_in_flight";
/// The search cap in force (gauge): [`Coordinator::search_cap`].
pub const MAX_SEARCHES_IN_FLIGHT: &str = "thoth_api_max_searches_in_flight";
/// Tests only: the names of the Coordinator and of the Node holding its Shards on the
/// in-memory network of `server.shard_ops_through_transport`.
#[doc(hidden)]
pub const IN_MEMORY_NODES: [&str; 2] = ["coordinator", "node"];
/// How often the reconcile thread looks at the Replicas building a definition not active for
/// its Collection yet, to report it once built ([`Coordinator::follow`]).
const REPORT_EVERY: Duration = Duration::from_millis(200);
/// How long a Catalog change made under `changes` waits at most for a Catalog Leader to commit it
/// and this Node to apply it ([`Coordinator::commit_held`]), not the Catalog's 30 s: a third of
/// the default request deadline, past a Catalog election (1.5 to 3 s) with room, so a change sent
/// through this Node behind it is answered within its deadline, 503 if its own commit is late
/// (thoth-ng-5eyq.69). A change a request makes waits for `changes` and for its commit no later
/// than nine tenths of the request's deadline either ([`Coordinator::changes_by`],
/// [`Coordinator::commit_by`]), so one queued behind others made here is answered 503 within its
/// deadline, not 504 at it (thoth-ng-5eyq.26.13).
const CHANGE_WAIT: Duration = Duration::from_secs(10);
/// The least time left before its deadline for which a change a request makes is proposed
/// ([`Coordinator::commit_by`]): a commit polled once at its deadline's edge could be made and
/// answered 503 all the same, and a drop sent again after it then answers 404.
const COMMIT_AT_LEAST: Duration = Duration::from_millis(100);
/// How long a planned stop's close waits at most, from its start ([`Coordinator::close`],
/// thoth-ng-5eyq.68): for its replicated Shards' hand-overs (`groups::LEAVE_WITHIN` and a second
/// at most, 11 s, thoth-ng-5eyq.75), then their Replicas' stops and their Shards' closes, each
/// Shard's begun as soon as its own Replica let go of it and a close worker is free, in the 9 s
/// left at least; then for its Shards of one copy and its Moves' pin publishes, given
/// [`LAST_AT_LEAST`] at least (thoth-ng-5eyq.26.13). 20 s by the owner's decision of 2026-12-25,
/// where it was 10 s. The runtime's end waits no later than this bound either, given
/// `END_AT_LEAST` at least ([`crate::Server::run`]): with Kubernetes' 5 s `preStop` hook and the
/// 30 s request deadline, 5 + 30 + 20 + 1 + 2 = 58 s of the default 60 s grace period.
pub const CLOSE_WITHIN: Duration = Duration::from_secs(20);
/// The least time a planned stop's close gives its Shards of one copy and its Moves' pin
/// publishes once its replicated Shards' part ended, at or past [`CLOSE_WITHIN`] too, so a close
/// whose replicated part ran to its bound does not cut ones that would end at once.
const LAST_AT_LEAST: Duration = Duration::from_secs(1);
/// How many threads a planned stop stops its Replicas on, and closes its replicated Shards on,
/// at most, each apart ([`on_workers`], [`close_workers`]; thoth-ng-5eyq.26.13): a thread for
/// each, as before, could reach a pod's thread limit on a Node of many Shards, where a spawn
/// fails and panics. A stop or a close mostly waits on its disk, for the last syncs of a
/// Replication WAL or of a writer, so 16 wait on it together, about a disk's queue.
pub(crate) const STOP_WORKERS: usize = 16;

/// Adds `amount` to a gauge for as long as it lives, so a call the deadline cancels gives it
/// back too.
pub(crate) struct Held(metrics::Gauge, f64);

impl Held {
    pub(crate) fn new(gauge: metrics::Gauge, amount: f64) -> Self {
        gauge.increment(amount);
        Self(gauge, amount)
    }
}

impl Drop for Held {
    fn drop(&mut self) {
        self.0.decrement(self.1);
    }
}

/// A create Collection request.
#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CollectionDecl {
    pub name: String,
    #[serde(default = "one")]
    pub shards: u32,
    #[serde(default)]
    pub fields: BTreeMap<String, FieldDecl>,
    /// The Data Replicas of each Shard: above 1, each Shard runs a Replication group of that
    /// many on distinct Nodes (thoth-ng-5eyq.6).
    #[serde(default = "one")]
    pub data_replicas: u32,
    /// The Replicas of each Shard, its Data Replicas included: above them, each Shard's
    /// Replication group holds Search-only Replicas on as many other Nodes (thoth-ng-5eyq.10).
    /// As many as its Data Replicas when not given.
    #[serde(default)]
    pub search_replicas: Option<u32>,
    /// For a replicated Collection, how many of each Shard's Replicas, its Primary Replica among
    /// them, hold a new definition `Active` before it serves (thoth-ng-5eyq.26.11): 1 to its
    /// Replicas per Shard; a majority of its Data Replicas when not given.
    #[serde(default)]
    pub activation_replicas: Option<u32>,
}

fn one() -> u32 {
    1
}

/// A Collection as the API returns it.
#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct CollectionInfo {
    pub name: String,
    pub id: Uuid,
    pub state: CollectionState,
    pub shards: u32,
    /// The catalog version that last changed it.
    pub version: u64,
    pub fields: BTreeMap<String, FieldInfo>,
    /// Not written for 1, so a Collection of one Replica per Shard reads as before.
    #[serde(skip_serializing_if = "is_one")]
    pub data_replicas: u32,
    /// Not written when the Shards hold no Search-only Replica, so such a Collection reads as
    /// before.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub search_replicas: Option<u32>,
    /// A replicated Collection's, set or its default; not written for a Collection of one Data
    /// Replica per Shard, which reads as before.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub activation_replicas: Option<u32>,
}

fn is_one(n: &u32) -> bool {
    *n == 1
}

#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct FieldInfo {
    #[serde(flatten)]
    pub decl: FieldDecl,
    /// The least advanced state of the field's definitions among the Shards; absent for a
    /// field that is stored, not indexed.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub index_state: Option<&'static str>,
}

/// Where a put or a delete landed: its Shard, and its Seq there. A put's is its DocKey.
#[derive(Debug, Clone, Copy, PartialEq, Serialize)]
pub struct Written {
    pub shard: u32,
    pub seq: u64,
}

/// One Shard's part of a batch: how many documents it holds and what its Batch came to.
#[derive(Debug, Clone, PartialEq)]
pub struct ShardPart {
    pub shard: u32,
    pub documents: usize,
    pub outcome: Result<Ack, ApiError>,
}

/// The Op id of a write: the client's, or a new one, with which a retry is a new Batch. One
/// the engine would refuse is refused here, before any Shard is touched.
fn client_op_id(op_id: Option<Vec<u8>>) -> Result<Vec<u8>, ApiError> {
    let Some(op_id) = op_id else {
        return Ok(Uuid::now_v7().as_bytes().to_vec());
    };
    if op_id.is_empty() || op_id.len() > MAX_OP_ID_BYTES || op_id.starts_with(RESERVED_OP_ID_PREFIX)
    {
        return Err(ApiError::Refused(format!(
            "an Op id is 1 to {MAX_OP_ID_BYTES} bytes and does not start with the engine's prefix"
        )));
    }
    Ok(op_id)
}

/// A Shard that is not open, and why.
#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct NotOpen {
    pub collection: String,
    pub collection_id: Uuid,
    pub shard: u32,
    pub cause: String,
    /// Whether it did not open for what its files hold, its state lost or its Engine refusing it,
    /// not as its disk failed: it does not open at its Node's next start either.
    #[serde(skip)]
    pub lost: bool,
}

/// Which calls a key is accepted on.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum KeyClass {
    /// Accepted on every call; required to create, alter or drop a Collection.
    Management,
    /// Accepted on every call except creating, altering and dropping a Collection.
    Document,
}

/// Why the Server stops serving.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Stop {
    /// SIGTERM: a clean stop.
    Terminated,
    /// A Shard failed at run time and must be reopened, which the Server does not do in place.
    ShardFailed,
    /// The Node cannot follow its Catalog any more, and why: its Leader sends it an entry or a
    /// snapshot its release cannot read ([`CatalogStore::cannot_follow`]).
    CannotFollow(String),
    /// The Node applied a cluster level above the release it runs, why
    /// ([`crate::catalog::Catalog::refuses_release`]): it stops as its start would refuse it.
    ReleaseRefused(String),
}

/// A call's refusal; the HTTP layer maps each to its status and code. A shard op's crosses
/// between Nodes (`shard_service`).
#[derive(Debug, Clone, PartialEq, thiserror::Error, Serialize, Deserialize)]
pub enum ApiError {
    #[error("{0}")]
    InvalidRequest(String),
    #[error("{0}")]
    NotFound(String),
    /// The path exists; the method is not served on it.
    #[error("method not allowed on this path; the Allow header lists those it serves")]
    MethodNotAllowed,
    #[error("Collection `{0}` exists with another declaration")]
    CollectionExists(String),
    #[error("Collection `{0}` is being dropped; its name is free once the drop finishes")]
    CollectionDropping(String),
    #[error("the Tenant holds its limit of {0} Collections")]
    CollectionLimit(u32),
    #[error("field `{0}` was dropped, and a dropped field's name cannot be declared again")]
    FieldDropped(String),
    #[error(
        "field `{0}`: a vector definition cannot be added, changed or removed; declare a new field"
    )]
    VectorFixed(String),
    /// The engine refused the Batch.
    #[error("{0}")]
    Refused(String),
    #[error("the Op id was already used for other content")]
    OpIdConflict,
    #[error("{0}")]
    TooLarge(String),
    /// A write waited on the Ingest throttle or an ingest budget for the whole ingest wait.
    /// Nothing was appended.
    #[error("ingest is held back; retry in {retry_after_secs} s with the same Op id")]
    Backpressure { retry_after_secs: u64 },
    #[error("the Server holds its budget of request bytes; retry shortly")]
    Overloaded,
    #[error("the Collection holds its limit of {0} pending Delete jobs; retry once one finishes")]
    PendingJobs(usize),
    /// A search names a field without the definition its clause reads.
    #[error("{0}")]
    NotIndexed(String),
    /// A search reads a definition some Shard is still building.
    #[error("{0}")]
    IndexNotReady(String),
    #[error("too many searches in flight, or waiting for a Replica to answer")]
    TooManySearches,
    #[error("a Shard is not open or has failed")]
    ShardUnavailable,
    /// A Shard failed at run time; the cause is logged, not sent.
    #[error("a Shard is not open or has failed")]
    ShardFailed(String),
    /// No answer came back from the Node a search's round went to: not reached, or not within the
    /// round's bound, where a Node that answers says why it cannot, as `ShardUnavailable`
    /// (thoth-ng-5eyq.103). Within the search alone, `ShardUnavailable` outside it
    /// ([`Self::or_unavailable`]), and never sent between Nodes: written as it all the same.
    #[serde(rename = "ShardUnavailable", skip_deserializing)]
    #[error("a Shard is not open or has failed")]
    NotReached,
    /// A shard op sent to a Node that does not hold the Replica it is for at the Primary term it
    /// carries, refused there; the Node's Catalog version (clustering design section 6.1).
    #[error("this Node does not hold the Shard's Replica as the call takes it; its Catalog is at version {0}")]
    Misrouted(u64),
    /// A write, a get or a Delete job's op refused on every route this Node's Catalog gave it
    /// for the ingest wait, or, while a Move hands its Shard over, until nine tenths of the
    /// request deadline (clustering design section 6.1). Answered where the call is
    /// coordinated, never sent between Nodes.
    #[error("no Replica serves the Shard's writes and gets as this Node's Catalog routes them now, as during a Move's hand-over; retry shortly, a write with the same Op id")]
    NoPrimaryReplica,
    /// An op of replicated Shard `shard` refused by Node `from`'s Replica, which is not the
    /// Primary Replica its Replication group elected, has not confirmed it is, or stopped being
    /// it before a write's outcome was known (retried under the same Op id, the write is
    /// deduplicated): it names `leader`, the Primary Replica it knows, itself when it is but has
    /// not applied far enough yet, and its Raft term. The routing Node keeps that as its hint and
    /// sends the op there (replication design section 9). Sent between Nodes only at
    /// [`Level::REPLICATION`]: below it, as `Misrouted`, which a Node of an earlier release reads
    /// (`shard_service::for_level`).
    #[error("Node {from}'s Replica of Shard {} is not its Primary Replica; the one it knows is {leader:?}, at Raft term {term}", shard.label())]
    NotPrimaryReplica {
        shard: thoth_engine::log::ShardIdentity,
        from: Uuid,
        leader: Option<Uuid>,
        term: u64,
        /// It says that the write it refuses was not proposed: without it, it may have been, and
        /// may commit still, as one whose Primary Replica changed before it answered.
        #[serde(default, skip_serializing_if = "std::ops::Not::not")]
        unproposed: bool,
    },
    /// A search's round on replicated Shard `shard` refused by Node `from`'s Replica, which is
    /// not eligible for it, and says `why`: it holds no Confirmation recent enough that its view
    /// covers (replication design section 6; INVARIANTS.md RS9), or it does not hold the Codebook
    /// version the Catalog names for the vector definition the search reads (section 9,
    /// "Codebooks"; thoth-ng-5eyq.19). The routing Node asks another Replica. Sent between Nodes
    /// only at [`Level::REPLICATION`]: below it, as `ShardUnavailable`
    /// (`shard_service::for_level`).
    #[error("Node {from}'s Replica of Shard {} is not eligible for this search: {why}", shard.label())]
    NotEligible {
        shard: thoth_engine::log::ShardIdentity,
        from: Uuid,
        why: String,
    },
    /// A page of a search with `allow_partial` whose Shards answering differ from those its
    /// pagination token's page was ranked over (clustering design section 6.2). Answered where
    /// the search is coordinated, never sent between Nodes.
    #[error("the Shards answering this search differ from those its pagination token's page was ranked over; search again from the first page")]
    CoverageChanged,
    #[error("no valid key: send `Authorization: Bearer <key>`")]
    Unauthenticated,
    #[error("this call needs a management key")]
    Forbidden,
    /// A join refused, which would be again.
    #[error("{0}")]
    JoinRefused(String),
    /// The cluster did not answer a join: the Node named is not reached, or has no Leader.
    #[error("{0}")]
    ClusterUnavailable(String),
    /// Taking a vote away is refused, and would be again.
    #[error("{0}")]
    SeatRefused(String),
    /// Removing a Node is refused: it leads, is not draining, or a Placement names it.
    #[error("{0}")]
    RemoveRefused(String),
    /// A Move not started: its destination is draining or holds the Shard, or the Shard is
    /// moving already.
    #[error("{0}")]
    MoveRefused(String),
    /// The recovery call refused; nothing changed.
    #[error("{0}")]
    RecoveryRefused(String),
    /// A Shard not reset: a Node holding it may run, a Move of it is listed, or the Node named
    /// is draining or down; nothing changed.
    #[error("{0}")]
    ResetRefused(String),
    /// An operator's raise of the cluster level refused: a Node records an earlier release, or
    /// none; or a call the cluster level does not allow yet (the Replication groups' heartbeat, a
    /// create of a replicated Collection); nothing changed. New in 0.0.3: answered where the
    /// call is made, never sent to another Node, which a Node of v0.0.2 could not read
    /// (clustering design 13.5).
    #[error("{0}")]
    LevelRefused(String),
    #[error(
        "the request deadline passed; a write's outcome is unknown: retry it with the same Op id"
    )]
    Deadline,
    /// The cause is logged, not sent.
    #[error("internal error")]
    Internal(String),
}

impl ApiError {
    /// `self`, a Node not reached taken as an unavailable Shard (clustering design 6.1).
    pub(crate) fn or_unavailable(self) -> Self {
        match self {
            Self::NotReached => Self::ShardUnavailable,
            e => e,
        }
    }
}

#[derive(Debug, thiserror::Error)]
pub enum StartError {
    #[error("opening the Engine: {0}")]
    Engine(#[from] LogError),
    #[error("loading the catalog: {0}")]
    Catalog(#[from] CatalogError),
    #[error("reading the keys: {0}")]
    Keys(String),
}

/// A Move to this Node whose thread runs here: its Shard, one Move's thread at a time, and its
/// progress, which the Leader asks for to tell a stalled Move (`coordinator::aborts`).
struct MoveClaim {
    collection: Uuid,
    shard: u32,
    /// Raised at each file the copy finishes and each step the Move takes here.
    progress: u64,
    /// This Node's clock, in ms since the Unix epoch, when it last appended a part of the
    /// source's log, or ended the copy: none until then, since its start included.
    appended_at_ms: Option<u64>,
    /// Why the Move waits here for its Nodes' releases, as its source refused it last or this
    /// Node's own record says (clustering design section 13.5); none once it goes on.
    waiting: Option<String>,
    /// What the Move reads from its source, paced (`server.move_bytes_per_second`), its bytes
    /// counted as progress too.
    pace: Arc<crate::file_copy::Pace>,
}

pub struct Coordinator {
    server: ServerConfig,
    engine_config: EngineConfig,
    fs: Arc<dyn Fs>,
    engine: Engine,
    catalog: Arc<CatalogStore>,
    /// The cluster the Node was opened on: its network, and the files it offers the other Nodes
    /// (`Cluster::offers`).
    cluster: Cluster,
    /// This Node's side of `cluster`'s network, from its cluster address: the calls it makes to
    /// the other Nodes, as a file copy.
    transport: Arc<dyn crate::transport::Transport>,
    /// Shared with the shard service. A Collection is hosted on a Node that holds a Replica of
    /// one of its Shards, over those Replicas.
    hosts: Arc<Mutex<HashMap<Uuid, Arc<CollectionHost>>>>,
    /// The shard ops of this Node's Shards, as other Nodes call them.
    service: Arc<ShardService>,
    /// The Replication groups of this Node's replicated Shards, shared with the shard service.
    groups: Arc<Groups>,
    /// Tests only (`server.shard_ops_through_transport`): the shard ops go to this Server's own
    /// Shards through an in-memory network, rather than being called.
    remote: Option<(ShardClient, Arc<InMemoryNetwork>)>,
    /// Shared with the groups, which list a Replica that does not start.
    not_open: Arc<Mutex<Vec<NotOpen>>>,
    /// Held across each reconcile, and across each Catalog change this Node makes, from the
    /// check against its Catalog through the commit to the reconcile after it, so that on this
    /// Node: no two reconciles open, retire or start the same Replica at once, and the version it
    /// reports reconciled is one every Replica here was brought to; a change is committed before
    /// another made here is checked, as an alter carries the Collection's whole fields, and a
    /// Replica's role changes (a hand-over's fence, its promotion only while the Move is listed
    /// at its catch-up) never meet a reconcile; a change is reconciled here before it is
    /// answered; a drop's task is claimed only once no reconcile that read the Collection active
    /// is opening its Shards; a Replica is taken out of its host while no reconcile that began
    /// from that host puts it back (`Coordinator::take_out`); and no create runs while a join or a
    /// recovery replaces the Catalog. A change made under it waits [`CHANGE_WAIT`] at most for its
    /// commit, but a join's, and a change a request makes waits for it and its commit until nine
    /// tenths of the request's deadline at most ([`Coordinator::changes_by`]); the reconcile's
    /// reports commit out of it,
    /// each made from a Catalog this Node reconciled to ([`Coordinator::report_placed`],
    /// thoth-ng-5eyq.69), and so does the field dictionary of a
    /// Collection of before ([`Coordinator::record_dictionaries`]); a Node's first group's timing
    /// is decided as its Replica opens, on the groups' runtime (`groups::decide`,
    /// thoth-ng-5eyq.79). So no alter answered is lost to another made here, but one answered
    /// 503 whose commit lands late may be: the alter after it is checked against the Catalog
    /// without it, and carries the Collection's whole fields as they stood there.
    changes: Mutex<()>,
    /// Whether this Node had caught up with the Catalog since its start
    /// ([`CatalogStore::caught_up`]) before the last reconcile read it. Taken up only there,
    /// under `changes` ([`Coordinator::reconcile_placed`]), so that what is removed under
    /// `changes` goes by a Catalog read since, never by one read just before the Node caught up.
    caught_up: AtomicBool,
    /// The `dropping` Collections whose drop task started on this Node since its start: each
    /// runs once per start ([`Coordinator::drops`]).
    drops: Mutex<BTreeSet<Uuid>>,
    /// By Collection of before whose Replicas here wait for the Catalog to record its field
    /// dictionary, the names of its local copy, to record out of `changes`
    /// ([`Coordinator::record_dictionaries`]).
    dictionaries: Mutex<BTreeMap<Uuid, Vec<String>>>,
    /// The Shards whose Search-only Replica here is rebuilt or reclaimed by a thread of its own
    /// ([`Coordinator::search_only_upkeep`]).
    search_only: Mutex<HashSet<ShardIdentity>>,
    /// The Shards whose Replica here is being closed or its state removed by a thread of its
    /// own, to reopen under another id or reclaimed: the reconcile opens none of them, that
    /// thread does once it is done, if placed here (`Coordinator::closing`).
    closing: Mutex<HashSet<ShardIdentity>>,
    /// Wakes the thread that looks at this Node's Search-only Replicas, once it runs
    /// ([`Coordinator::search_only_upkeep`]).
    search_only_wake: Mutex<Option<Arc<std::sync::mpsc::SyncSender<()>>>>,
    /// Wakes the Codebook thread, once it runs ([`Coordinator::follow`]).
    codebooks: Mutex<Option<std::sync::mpsc::SyncSender<()>>>,
    /// The Moves to this Node whose thread runs here, by id ([`Coordinator::bootstraps`]).
    bootstraps: Mutex<BTreeMap<u64, MoveClaim>>,
    /// The copy of each Move from this Node whose destination streams its keyspaces, by the
    /// Move's id: the latest export for it, until its `vis` is streamed or the Move leaves its
    /// bootstrap ([`Coordinator::export_part`]). Held across an export's pin and snapshot.
    exports: Mutex<BTreeMap<u64, bootstrap::Export>>,
    /// Each Move from this Node whose pin a publish follows off its asks' path, by id: the
    /// newest Seq its destination named held that the publish has yet to follow
    /// ([`Coordinator::follow_pin`]).
    pins: Mutex<BTreeMap<u64, u64>>,
    /// By Tenant and name, the ask of the other Nodes for a Collection this Node does not list,
    /// while a request here waits for one ([`Coordinator::resolve`]).
    asks: Mutex<HashMap<(u64, String), std::sync::Weak<route::Ask>>>,
    /// Each configured key's hash, with its class.
    keys: Vec<(blake3::Hash, KeyClass)>,
    /// Set once the Server stops serving; readiness fails from then on.
    stop: watch::Sender<Option<Stop>>,
    /// The places held in the search cap, [`Coordinator::search_cap`]: without a cap a burst
    /// parks a blocking thread per waiting search and Shard.
    searches: AtomicUsize,
    /// Told each time a place in the search cap is given back, for a round waiting for one.
    search_freed: tokio::sync::Notify,
    /// The searches that paused for a replicated Shard's Replica to answer them and are not
    /// answered yet, capped at `max_searches_waiting` ([`Coordinator::search`]).
    searches_waiting: AtomicUsize,
    /// `searches_per_search_turn` x the Engine's search turns: the default search cap's
    /// places for each Node of the cluster.
    searches_per_node: usize,
    /// The uptime, and the documents acknowledged and the searches answered since the start.
    stats: Arc<ApiStats>,
}

/// The keys of both files, one per line; blank lines are skipped. A key in both files is a
/// management key.
fn read_keys(s: &ServerConfig) -> Result<Vec<(blake3::Hash, KeyClass)>, StartError> {
    let mut keys = Vec::new();
    for (path, class) in [
        (&s.document_key_file, KeyClass::Document),
        (&s.management_key_file, KeyClass::Management),
    ] {
        let text = std::fs::read_to_string(path)
            .map_err(|e| StartError::Keys(format!("{}: {e}", path.display())))?;
        let lines = text.lines().map(str::trim).filter(|k| !k.is_empty());
        keys.extend(lines.map(|k| (blake3::hash(k.as_bytes()), class)));
    }
    Ok(keys)
}

/// The cluster key, the file's one line, when the file is set.
pub fn read_cluster_key(s: &ServerConfig) -> Result<Option<String>, StartError> {
    let path = &s.cluster_key_file;
    if path.as_os_str().is_empty() {
        return Ok(None);
    }
    let text = std::fs::read_to_string(path)
        .map_err(|e| StartError::Keys(format!("{}: {e}", path.display())))?;
    match text.trim() {
        "" => Err(StartError::Keys(format!("{}: no key", path.display()))),
        key => Ok(Some(key.to_owned())),
    }
}

/// The hash of the key an `Authorization: Bearer <key>` header sends, if it is one.
pub(crate) fn bearer(authorization: Option<&[u8]>) -> Option<blake3::Hash> {
    authorization
        .and_then(|a| std::str::from_utf8(a).ok())
        .and_then(|a| a.split_once(' '))
        .filter(|(scheme, _)| scheme.eq_ignore_ascii_case("bearer"))
        .map(|(_, key)| blake3::hash(key.trim().as_bytes()))
}

/// Hosts `host` as Collection `id`'s, keeping for each Shard the host there over a later
/// Replica generation than `host`'s: one its Replica installed meanwhile (INVARIANTS.md RS7).
fn put_host(hosts: &Mutex<HashMap<Uuid, Arc<CollectionHost>>>, id: Uuid, mut host: CollectionHost) {
    replace_host(hosts, id, |current| {
        for s in host.shards.iter_mut() {
            let later = |c: &&Arc<ShardHost>| {
                c.identity == s.identity && c.shard.generation() > s.shard.generation()
            };
            if let Some(later) = current.and_then(|c| c.shards.iter().find(later)) {
                s.superseded();
                *s = Arc::clone(later);
            }
        }
        Some(Arc::new(host))
    });
}

/// Drops each host passed to the function returned, a replicated Shard's at a planned stop
/// ([`Coordinator::close`]), on one of [`STOP_WORKERS`] threads at most, one started for each
/// host until there are that many, each taking the next once it dropped one, and sends its
/// identity on `closed` once the drop returned: its Shard closed, its writer drained, unless
/// another holder closes it later. A panic in a drop is logged, and sent all the same. The
/// threads end once the function is dropped and they dropped every host passed, or with the
/// process: nothing waits for them, so a Shard still closing past the planned stop's bound, or
/// queued behind those, is cut short by the process's end, and reopens from its Replication WAL
/// (INVARIANTS.md RS4).
///
/// shortcut: a Shard queued behind 16 held on a stalled disk does not begin its close within the
/// planned stop's bound; lift it with closes that a stalled disk does not hold up
/// (thoth-ng-5eyq.26.22)
fn close_workers<T: Send + 'static>(
    closed: std::sync::mpsc::Sender<ShardIdentity>,
) -> impl Fn(ShardIdentity, T) + Sync {
    let (hosts, queue) = std::sync::mpsc::channel::<(ShardIdentity, T)>();
    let (queue, started) = (Arc::new(Mutex::new(queue)), AtomicUsize::new(0));
    move |identity, host| {
        let _ = hosts.send((identity, host));
        if started.fetch_add(1, std::sync::atomic::Ordering::Relaxed) >= STOP_WORKERS {
            return;
        }
        let (queue, closed) = (Arc::clone(&queue), closed.clone());
        let worker = move || loop {
            let Ok((identity, host)) = lock(&queue).recv() else {
                return;
            };
            let dropped = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| drop(host)));
            if let Err(panic) = dropped {
                let what = (panic.downcast_ref::<&str>().map(|s| s.to_string()))
                    .or_else(|| panic.downcast_ref::<String>().cloned())
                    .unwrap_or_default();
                tracing::error!(shard = %identity.label(), what, "a replicated Shard's close panicked as its Node stopped");
            }
            let _ = closed.send(identity);
        };
        let thread = std::thread::Builder::new().name("thoth-close".into());
        thread
            .spawn(worker)
            .expect("a thread to close replicated Shards on");
    }
}

/// Runs `work` on each of `items` on [`STOP_WORKERS`] threads at most, each taking the next item
/// once it is done with one, so one slow to finish holds up only its own thread; returns once
/// every item is done. A planned stop's Replicas' stops ([`Groups::stop_all`]).
pub(crate) fn on_workers<T: Send>(items: Vec<T>, work: impl Fn(T) + Sync) {
    let workers = STOP_WORKERS.min(items.len());
    let items = Mutex::new(items.into_iter());
    std::thread::scope(|s| {
        for _ in 0..workers {
            s.spawn(|| loop {
                let Some(item) = lock(&items).next() else {
                    return;
                };
                work(item);
            });
        }
    });
}

/// Puts the host `make` makes from Collection `id`'s current one, if it makes one, in its place
/// under `hosts`'s lock; the host replaced drops once the lock is released, as its last drop
/// stops its Shards' workers, which may be building (`DerivedWorker`), and no request waits on
/// that for a host.
fn replace_host<H>(
    hosts: &Mutex<HashMap<Uuid, H>>,
    id: Uuid,
    make: impl FnOnce(Option<&H>) -> Option<H>,
) {
    let mut held = lock(hosts);
    let Some(host) = make(held.get(&id)) else {
        return;
    };
    let replaced = held.insert(id, host);
    drop(held);
    drop(replaced);
}

/// The file in a Node's data directory that says its store of keyspaces was found lost, until a
/// start wrote the selection record each Replica placed there lacked ([`store_lost`]).
const STORE_LOST: &str = "store-lost";

/// Whether this Node, which ran in `dir` (its id kept there), lost its store of keyspaces: found
/// gone now, or so at a start cut short before it wrote the selection record each Replica placed
/// here lacked (`Coordinator::store_lost`). Found gone, it is marked so durably first
/// ([`STORE_LOST`]), as the Engine's open makes the store anew, after which nothing tells it.
/// A store emptied but left in place is not told so here: each Replica's own check tells it
/// lost from its selection record and the keyspaces its Node holds (`groups::lost_state`).
///
/// shortcut: a store emptied in place, a Replica's Shard directory and selection record lost
/// with it, is not told lost: that Replica opens empty under the id it ran under; lift by
/// recording the store's own identity beside the Node id (thoth-ng-5eyq.26.23)
fn store_lost(fs: &dyn Fs, dir: &std::path::Path) -> Result<bool, thoth_engine::fs::FsError> {
    let held = match fs.list(dir) {
        Ok(names) => names,
        Err(thoth_engine::fs::FsError::Io(e)) if e.kind() == std::io::ErrorKind::NotFound => {
            Vec::new()
        }
        Err(e) => return Err(e),
    };
    if held.iter().any(|n| n == STORE_LOST) {
        return Ok(true);
    }
    let lost = held.iter().any(|n| n == "node-id") && !held.iter().any(|n| n == "directories");
    if lost {
        let marked = fs.create(&dir.join(STORE_LOST))?;
        marked.sync_data()?;
        drop(marked);
        fs.sync_dir(dir)?;
    }
    Ok(lost)
}

/// Tests only: the deadline of a change a test makes, which `changes` and its commit are free
/// long before.
#[cfg(test)]
fn far() -> Instant {
    Instant::now() + Duration::from_secs(60)
}

fn lock<T>(m: &Mutex<T>) -> std::sync::MutexGuard<'_, T> {
    m.lock().unwrap_or_else(|p| p.into_inner())
}

/// Whether a Shard this Node's `retired` mark reads so of may be one it gave up. One whose mark
/// does not read may: the mark is read again as the Shard opens, and if it reads then, a Shard
/// given up opens empty.
fn may_be_retired<E>(retired: Result<bool, E>) -> bool {
    retired.unwrap_or(true)
}

/// The answer to a Catalog change that failed: unavailable without a quorum, internal else.
fn catalog_error(e: CatalogError) -> ApiError {
    match e {
        CatalogError::Unavailable(why) => ApiError::ClusterUnavailable(why),
        e => ApiError::Internal(format!("committing the catalog: {e}")),
    }
}

impl CollectionDecl {
    fn validate(&self, max_shards: u32) -> Result<(), ApiError> {
        let refuse = |why: String| Err(ApiError::InvalidRequest(why));
        if !valid_name(&self.name) {
            return refuse(
                "a Collection name is 1 to 63 lowercase letters, digits, `-` or `_`".into(),
            );
        }
        if !(1..=max_shards).contains(&self.shards) {
            return refuse(format!("`shards` must be 1 to {max_shards}"));
        }
        if self.data_replicas == 0 {
            return refuse("`data_replicas` is at least 1".into());
        }
        Self::validate_fields(&self.fields)
    }

    /// The rules for a Collection's declared fields, at creation and after an alter.
    fn validate_fields(fields: &BTreeMap<String, FieldDecl>) -> Result<(), ApiError> {
        let refuse = |why: String| Err(ApiError::InvalidRequest(why));
        if fields.len() > MAX_ACTIVE_FIELDS {
            return refuse(format!("more than {MAX_ACTIVE_FIELDS} fields"));
        }
        for (name, decl) in fields {
            if name.is_empty() || name.len() > MAX_FIELD_NAME_BYTES || name.starts_with('_') {
                return refuse(format!(
                    "field `{name}`: a field name is 1 to {MAX_FIELD_NAME_BYTES} bytes and does not start with `_`"
                ));
            }
            let dims = match (decl.vector, decl.multi_vector) {
                (None, None) => continue,
                (Some(v), None) => v.dims,
                (None, Some(m)) => m.dims,
                (Some(_), Some(_)) => {
                    return refuse(format!(
                        "field `{name}`: a field is a vector or a multi-vector, not both"
                    ))
                }
            };
            if decl.text.is_some() || decl.filter {
                return refuse(format!(
                    "field `{name}`: a vector field carries no text or filter definition"
                ));
            }
            if dims == 0 || dims as usize > MAX_VECTOR_DIMS {
                return refuse(format!(
                    "field `{name}`: `dims` must be 1 to {MAX_VECTOR_DIMS}"
                ));
            }
            // The engine's Schema refuses other counts: refused here, before any Shard is.
            let rows = decl.multi_vector.map_or(1, |m| m.max_vectors);
            if rows == 0 || rows as usize > MAX_VECTOR_ROWS {
                return refuse(format!(
                    "field `{name}`: `max_vectors` must be 1 to {MAX_VECTOR_ROWS}"
                ));
            }
        }
        Ok(())
    }
}

impl Coordinator {
    /// Start: opens the Engine, loads the catalog and reconciles every Collection the Catalog
    /// places on this Node. A Shard that cannot open does not fail the start: it is reported by
    /// [`Coordinator::not_open`] and no Collection is served. The Node is alone on an in-memory
    /// network, a cluster of one for good; the Server opens it on the cluster listener
    /// ([`Coordinator::open_in`]). Blocking.
    pub fn open(fs: Arc<dyn Fs>, config: &Config) -> Result<Self, StartError> {
        let network = InMemoryNetwork::new(0, Faults::default());
        let key = read_cluster_key(&config.server)?.map(|key| blake3::hash(key.as_bytes()));
        let cluster = Cluster {
            network: network.keyed(key),
            key,
            offers: Arc::default(),
        };
        Self::start(fs, config, cluster, None)
    }

    /// [`Coordinator::open_in`], the Node on `network` with the other Nodes there, each reached
    /// at its id: a cluster in one process. Blocking.
    pub fn open_on(
        fs: Arc<dyn Fs>,
        config: &Config,
        network: Arc<InMemoryNetwork>,
    ) -> Result<Arc<Self>, StartError> {
        let key = read_cluster_key(&config.server)?.map(|key| blake3::hash(key.as_bytes()));
        let cluster = Cluster {
            network: network.keyed(key),
            key,
            offers: Arc::default(),
        };
        Self::open_in(fs, config, cluster, None)
    }

    /// [`Coordinator::open`], the Node on `cluster`, reached at the cluster address `address`,
    /// or at its id when there is none, where it serves the other Nodes' shard ops once open;
    /// then, after each change the Node applies, it reconciles what the Catalog places on it
    /// ([`Coordinator::follow`]). Blocking.
    pub fn open_in(
        fs: Arc<dyn Fs>,
        config: &Config,
        cluster: Cluster,
        address: Option<String>,
    ) -> Result<Arc<Self>, StartError> {
        let this = Arc::new(OnceLock::new());
        let network = Arc::new(route::ShardOps {
            network: cluster.network,
            coordinator: Arc::clone(&this),
        });
        let cluster = Cluster { network, ..cluster };
        let coordinator = Arc::new(Self::start(fs, config, cluster, address)?);
        let _ = this.set(Arc::downgrade(&coordinator));
        coordinator.follow();
        Ok(coordinator)
    }

    fn start(
        fs: Arc<dyn Fs>,
        config: &Config,
        cluster: Cluster,
        address: Option<String>,
    ) -> Result<Self, StartError> {
        let stats = Arc::new(ApiStats::new());
        thoth_engine::telemetry::record_pool_budgets(&config.engine);
        let keys = read_keys(&config.server)?;
        let dir = &config.server.data_dir;
        // Before the Engine makes the store anew: a start cut short after tells it lost again.
        let store_lost = store_lost(&*fs, dir).map_err(LogError::from)?;
        let engine = Engine::open(&dir.join("directories"), config.engine.clone())?;
        let addr = NodeAddr {
            api: Some(config.server.api_bind),
            api_address: Some(config.server.api_address.clone()).filter(|a| !a.is_empty()),
            cluster: address.clone(),
            release: Some(
                config
                    .server
                    .release
                    .as_deref()
                    .unwrap_or(crate::catalog::RELEASE)
                    .into(),
            ),
        };
        let kept = cluster.clone();
        let raise = config.server.raise_cluster_level;
        let catalog = CatalogStore::open_raising(Arc::clone(&fs), dir, addr, cluster, raise)?;
        let catalog = Arc::new(catalog);
        // A Node starting its cluster records its heartbeat, before any change, as its level:
        // from then on its setting is only a new cluster's (replication design section 11).
        let held = catalog.snapshot();
        let new = held.version == 0 && held.replication_heartbeat_ms.is_none();
        if new && held.at_least(Level::HEARTBEAT) {
            let ms = config.server.replication_heartbeat.as_millis() as u64;
            if let Err(e) = catalog.commit(Change::ReplicationHeartbeat { ms }) {
                tracing::warn!(error = %e, "the Replication groups' heartbeat is not recorded: each Node runs its own");
            }
        }
        // Its cluster address, or its id when it has none, as its Catalog records it.
        let own = address.unwrap_or_else(|| catalog.id().to_string());
        let transport = kept.network.transport(&own);
        let turns = config.engine.cpu.searching_cores();
        let searches_per_node = (config.server.searches_per_search_turn * turns) as usize;
        let hosts = Arc::<Mutex<_>>::default();
        let not_open = Arc::<Mutex<_>>::default();
        let groups = Groups::new(
            catalog.id(),
            Arc::clone(&fs),
            Arc::clone(&transport),
            Arc::downgrade(&catalog),
            &config.engine,
            Arc::clone(&not_open),
        );
        let groups = groups.beating(config.server.replication_heartbeat);
        let groups = groups.retaining(config.server.replication_retention);
        let groups = groups.chunked(config.server.snapshot_chunk_bytes);
        let groups = groups.taking_at_once(config.server.snapshots_at_once);
        let groups = groups.within(LogBudget {
            set: config.server.replication_log_bytes,
            dir: dir.clone(),
            slowing: config.server.slowing.unwrap_or(crate::slowing::ALLOWANCE),
        });
        let groups = Arc::new(groups.fresh_by(FreshnessRule::of(&config.server)));
        let service = Arc::new(ShardService {
            hosts: Arc::clone(&hosts),
            engine: engine.clone(),
            config: config.engine.clone(),
            catalog: Arc::downgrade(&catalog),
            groups: Arc::clone(&groups),
        });
        let remote = config.server.shard_ops_through_transport.then(|| {
            // Each message held up to a millisecond, so concurrent ones reorder.
            let faults = Faults {
                drop: 0.0,
                max_delay: Duration::from_millis(1),
            };
            let network = InMemoryNetwork::new(1, faults);
            let [coordinator, node] = IN_MEMORY_NODES;
            network.serve(node, Arc::clone(&service).handler());
            let client = ShardClient::new(network.transport(coordinator), node);
            (client, network)
        });
        let caught_up = AtomicBool::new(catalog.caught_up());
        let coordinator = Self {
            searches: AtomicUsize::new(0),
            search_freed: tokio::sync::Notify::new(),
            searches_waiting: AtomicUsize::new(0),
            searches_per_node,
            server: config.server.clone(),
            engine_config: config.engine.clone(),
            fs,
            engine,
            catalog,
            cluster: kept,
            transport,
            hosts,
            service,
            groups,
            remote,
            not_open,
            changes: Mutex::default(),
            caught_up,
            drops: Mutex::default(),
            dictionaries: Mutex::default(),
            search_only: Mutex::default(),
            closing: Mutex::default(),
            search_only_wake: Mutex::default(),
            codebooks: Mutex::default(),
            bootstraps: Mutex::default(),
            exports: Mutex::default(),
            pins: Mutex::default(),
            asks: Mutex::default(),
            keys,
            stop: watch::Sender::new(None),
            stats,
        };
        // Every Collection: one no longer placed here may have left a Replica to remove.
        let catalog = coordinator.catalog.snapshot();
        if store_lost {
            tracing::error!(
                "this Node's store of keyspaces is lost: each of its Replicas is rebuilt"
            );
            if coordinator.store_lost(&catalog) {
                let marked = dir.join(STORE_LOST);
                let unmarked =
                    (coordinator.fs.remove(&marked)).and_then(|()| coordinator.fs.sync_dir(dir));
                unmarked.map_err(LogError::from)?;
            }
        }
        for collection in &catalog.collections {
            coordinator.reconcile(collection);
        }
        // shortcut: at start a drop left unfinished runs before the Server serves; move it to
        // a background task if a large one delays starts.
        for dropping in coordinator.drops() {
            Self::finish_drop(|| Some(&coordinator), &dropping);
        }
        coordinator.reconciled(catalog.version);
        coordinator.search_cap();
        // A Node alone leads its Catalog: it reports what its Replicas hold Active now. In a
        // cluster the reconcile thread does, once it runs ([`Coordinator::follow`]).
        if catalog.nodes.len() < 2 {
            let _ = coordinator.reconcile_reported(None);
        }
        Ok(coordinator)
    }

    /// The directory of Shard `shard` of Collection `id` on this Node.
    fn shard_root(&self, id: Uuid, shard: u32) -> std::path::PathBuf {
        let collections = self.server.data_dir.join("collections");
        collections
            .join(id.to_string())
            .join(format!("shard-{shard}"))
    }

    /// Fails each Shard whose Replica's group here stopped on its storage or a panic, as each
    /// Replica's watch tells (`groups::watch`), as a call that found it would
    /// ([`Coordinator::failed`]): the Node stops, so a Data Replica failing in the background is
    /// not left unseen (thoth-ng-5eyq.26.14). A Shard of a Collection its Catalog lists as
    /// dropping is let be, as its drop stops the Replica and removes its files; one its Catalog
    /// does not list as active otherwise still stops the Node, as its group did fail, though it
    /// names no Shard not open. On a thread of its own, holding the Coordinator only while it
    /// fails one, until the groups are dropped; a failure told before it runs waits.
    fn watch_failures(self: &Arc<Self>) {
        let Some(failures) = self.groups.failures() else {
            return;
        };
        let this = Arc::downgrade(self);
        let watch = move || {
            while let Ok((identity, why)) = failures.recv() {
                let Some(this) = this.upgrade() else { return };
                let catalog = this.catalog.snapshot();
                let dropping = |c: &Collection| {
                    c.id.as_u128() == identity.collection_id && c.state == CollectionState::Dropping
                };
                match locate(&catalog, identity) {
                    Some((c, at)) => {
                        this.failed(c, at, ApiError::ShardFailed(why));
                    }
                    None if catalog.collections.iter().any(dropping) => {}
                    None => {
                        tracing::error!(shard = %identity.label(), why, "a Replica's group failed, of a Collection this Node's Catalog does not list as active: the Server stops");
                        this.stop(Stop::ShardFailed);
                    }
                }
            }
        };
        let thread = std::thread::Builder::new().name("thoth-group-failures".into());
        thread
            .spawn(watch)
            .expect("a thread for the groups' failures");
    }

    /// Reconciles what the Catalog places on this Node after each change it applies, on a
    /// thread of its own, until the Coordinator is dropped or stops
    /// ([`Coordinator::reconcile_placed`]), and starts the drop task of each `dropping`
    /// Collection placed here, the removal of each replicated one dropped while this Node was
    /// lost, and the bootstrap of each Move to this Node, each on a thread of its own
    /// ([`Coordinator::drops`], [`Coordinator::remove_dropped_replicated`],
    /// [`Coordinator::bootstraps`]); and while a
    /// definition its Replicas are building is not active for its Collection, every
    /// [`REPORT_EVERY`] too, to report it once built. It starts the Codebook thread too, which
    /// it wakes after each change applied (`coordinator::codebooks`). It stops the Server once
    /// the Node cannot follow its Catalog ([`CatalogStore::cannot_follow`]), and once a Replica's
    /// group here stops on its storage or a panic ([`Coordinator::watch_failures`]). A Server
    /// whose Node is alone for good ([`Coordinator::open`]) starts it once in an `Arc`.
    pub fn follow(self: &Arc<Self>) {
        let Some(applied) = self.catalog.watch_applied() else {
            return;
        };
        self.start_codebooks();
        self.watch_stalls();
        self.watch_failures();
        let this = Arc::downgrade(self);
        // Holds the Coordinator only while it reconciles, not while a change made here holds
        // `changes`, so a Coordinator dropped meanwhile is dropped by its owner.
        let follow = move || {
            // A first look soon after the start, which in a cluster reports nothing.
            let mut building = true;
            loop {
                let woken = match building {
                    true => applied.recv_timeout(REPORT_EVERY),
                    false => applied.recv().map_err(|_| RecvTimeoutError::Disconnected),
                };
                if woken == Err(RecvTimeoutError::Disconnected) {
                    return;
                }
                loop {
                    let reconciled = {
                        let Some(this) = this.upgrade() else { return };
                        if this.stopping().is_some() {
                            return;
                        }
                        if let Some(why) = this.catalog.cannot_follow() {
                            tracing::error!(
                                why,
                                "the Node cannot follow its Catalog: the Server stops"
                            );
                            this.stop(Stop::CannotFollow(why));
                            return;
                        }
                        // The check of its start (`CatalogStore::open`), on each Catalog it applies:
                        // a stale record of its release let the level rise above it.
                        let catalog = this.catalog();
                        let release = Some(this.release());
                        if let Some(why) = catalog.refuses_release(this.node_id(), release) {
                            tracing::error!(
                                why,
                                "the Node runs a release below the cluster level: the Server stops"
                            );
                            this.stop(Stop::ReleaseRefused(why));
                            return;
                        }
                        let change = match this.changes.try_lock() {
                            Ok(change) => Some(change),
                            Err(std::sync::TryLockError::Poisoned(p)) => Some(p.into_inner()),
                            Err(std::sync::TryLockError::WouldBlock) => None,
                        };
                        let reconciled = change.is_some();
                        if let Some(change) = change {
                            this.search_cap();
                            this.reconcile_placed();
                            if woken.is_ok() {
                                this.wake_codebooks();
                            }
                            for dropping in this.drops() {
                                let this = Arc::downgrade(&this);
                                let task = std::thread::Builder::new().name("thoth-drop".into());
                                let finish =
                                    move || Self::finish_drop(|| this.upgrade(), &dropping);
                                let task = task.spawn(finish);
                                task.expect("a thread for the drop task");
                            }
                            this.remove_dropped_replicated();
                            this.search_only_upkeep();
                            this.run_moves();
                            drop(change);
                            building = this.report_placed();
                        }
                        reconciled
                    };
                    if reconciled {
                        break;
                    }
                    std::thread::sleep(Duration::from_millis(10));
                }
            }
        };
        let thread = std::thread::Builder::new().name("thoth-reconcile".into());
        thread.spawn(follow).expect("a thread for the reconcile");
    }

    /// Reports that this Node reconciled to `version`, while every Shard is open: a Node with a
    /// Shard not open reports no further version until it is restarted. The Replicas of a
    /// Collection of before waiting for the Catalog to record its field dictionary are not
    /// opened yet, and not counted ([`Coordinator::waiting`]): they open at the reconcile of the
    /// version that records it, which is what a Move from here waits for
    /// ([`Coordinator::start_move`]); an alter answered meanwhile finds no Replica of it here on
    /// the Schema of before, as each opens on the Catalog's.
    fn reconciled(&self, version: u64) {
        if lock(&self.not_open).is_empty() {
            self.catalog.report_reconciled(version);
        }
    }

    /// Brings what this Node's applied Catalog places on it into line: each active Collection
    /// changed since the version this Node last reconciled to, then reports that Catalog's
    /// version, again while the Catalog changed meanwhile. A `dropping` Collection is left to its
    /// drop task ([`Coordinator::drops`]), and what this Node holds of one dropped while it was
    /// lost is removed ([`Coordinator::remove_dropped`]), on a thread of its own if a Replication
    /// group runs on it ([`Coordinator::remove_dropped_replicated`]). A Move's copy held here for
    /// no Move listed is let go ([`Coordinator::unstage_exports`]). Idempotent; run under
    /// `changes` after each change this Node makes and each one it applies, and once it has
    /// caught up with the Catalog, after a start that met no Leader: every Collection is looked
    /// at again then, whichever Shard is not open, for what was put off ([`Coordinator::retire`],
    /// [`Coordinator::held_back`], [`align`](crate::host::align)) and for the Shards that did not
    /// open on the older Catalog ([`Coordinator::judge_anew`]). Its reports to the Catalog are
    /// made after it, out of `changes` ([`Coordinator::report_placed`]).
    fn reconcile_placed(&self) {
        loop {
            // Before the Catalog is read.
            let anew = !self.caught_up.load(Ordering::SeqCst) && self.catalog.caught_up();
            let mut judged = Vec::new();
            if anew {
                self.caught_up.store(true, Ordering::SeqCst);
                self.catalog.report_reconciled(0);
                judged = self.judge_anew();
            }
            let (catalog, since) = (self.catalog.snapshot(), self.catalog.reconciled());
            self.unstage_exports(&catalog);
            self.groups.prune(&catalog);
            // A Shard of a Collection no longer Active is not to open: its drop removes it.
            // Listed at a start on an older Catalog, or before the drop.
            let active = |id| {
                (catalog.collections.iter())
                    .any(|c| c.id == id && c.state == CollectionState::Active)
            };
            lock(&self.not_open).retain(|n| active(n.collection_id));
            if !anew && !lock(&self.not_open).is_empty() {
                return;
            }
            if since < catalog.version {
                let changed = (catalog.collections.iter())
                    .filter(|c| c.state == CollectionState::Active && c.version > since);
                for c in changed {
                    self.reconcile(c);
                }
                for (id, shard) in judged {
                    self.open_again(id, shard);
                }
                self.reconciled(catalog.version);
            }
            self.remove_dropped();
            if self.catalog.snapshot().version == catalog.version {
                return;
            }
        }
    }

    /// Makes this Node's reports to the Catalog while every Shard here is open, from the Catalog
    /// it applied once it reconciled to it: the definitions its Replicas hold Active
    /// ([`Coordinator::report`]), its groups' timing ([`Coordinator::report_timing`]) and the
    /// field dictionaries of its Collections of before ([`Coordinator::record_dictionaries`]).
    /// Out of `changes`: a report's commit waits up to the Catalog's 30 s, the last of it for
    /// this Node to apply the entry, which a Node held behind its Catalog Leader waits for, and a
    /// change sent through this Node must not wait behind it (thoth-ng-5eyq.69). None from a
    /// Catalog newer than the one reconciled, which may place here a Replica not open yet, as a
    /// Move's destination: the Catalog does not check that every Replica here holds a definition
    /// Active, which a report built from the Replicas open would then claim; the reconcile of
    /// that Catalog reports. Whether to report again: a definition here is still building, a
    /// timing is still being decided, or a report did not commit.
    ///
    /// shortcut: the reconcile thread waits for each report's commit, up to the Catalog's 30 s,
    /// before it reconciles what applied meanwhile; lift it with reports made on a thread of
    /// their own (thoth-ng-5eyq.80)
    fn report_placed(&self) -> bool {
        let catalog = self.catalog.snapshot();
        if !lock(&self.not_open).is_empty() || catalog.version > self.catalog.reconciled() {
            return false;
        }
        self.report(&catalog) | self.report_timing() | self.record_dictionaries()
    }

    /// [`Coordinator::reconcile_placed`] under `changes`, then [`Coordinator::report_placed`] out
    /// of it, again while the Catalog changed meanwhile: the reconcile thread's look, for a caller
    /// that returns once its Replicas' reports are made, as an alter on a Node alone activates
    /// what its Replicas hold Active already. Whether a definition here is still building. For a
    /// request, `changes` is waited for until `until` at most ([`Coordinator::changes_by`]).
    ///
    /// shortcut: a caller waits for the reports' commits, up to the Catalog's 30 s each, so an
    /// alter may still be answered at its deadline, 504, and goes round again for as long as the
    /// Catalog keeps changing;
    /// lift it with reports made on a thread of their own (thoth-ng-5eyq.80)
    fn reconcile_reported(&self, until: Option<Instant>) -> Result<bool, ApiError> {
        loop {
            let version = {
                let _change = match until {
                    Some(until) => self.changes_by(until)?,
                    None => lock(&self.changes),
                };
                self.reconcile_placed();
                self.catalog.snapshot().version
            };
            let building = self.report_placed();
            if self.catalog.snapshot().version == version {
                return Ok(building);
            }
        }
    }

    /// Reports to the Catalog, per Collection placed here, the declared definitions not active
    /// for it yet that every Replica this Node holds has `Active` ([`Change::IndexesActive`]),
    /// once each: the Catalog activates one when every Node holding a Replica has (clustering
    /// design section 7.2). Whether some such definition is not `Active` on every Replica here
    /// yet, or its report did not commit: it is to be looked at again.
    fn report(&self, catalog: &Catalog) -> bool {
        let me = self.catalog.id();
        let mut building = false;
        for c in (catalog.collections.iter()).filter(|c| c.state == CollectionState::Active) {
            let Some(ids) = c.declared_ids() else {
                continue;
            };
            let pending: Vec<u64> = (c.definitions(&ids).iter())
                .filter(|d| !c.active.contains(d))
                .map(IndexDefinition::definition_id)
                .collect();
            let host = lock(&self.hosts).get(&c.id).cloned();
            let Some(host) = host.filter(|h| !pending.is_empty() && !h.shards.is_empty()) else {
                continue;
            };
            if c.shards.iter().any(ShardRange::replicated) {
                self.report_replicas(c, &host, &pending);
                // Looked at again while any is pending: a Primary Replica newly elected here,
                // or a Replica generation installed since, reports again.
                building = true;
                continue;
            }
            // Placed here and not hosted, as one held back ([`Coordinator::held_back`]): it built
            // none, and the Catalog counts the Node's report for every Shard here.
            let hosted =
                |s: &ShardRange| (host.shards.iter()).any(|h| h.identity.shard_id == s.shard_id);
            if c.shards.iter().any(|s| s.hosted_on(me) && !hosted(s)) {
                building = true;
                continue;
            }
            let states: Vec<_> = host
                .shards
                .iter()
                .map(|s| shard_ops::index_states(s))
                .collect();
            let everywhere = |id: &u64| {
                let active = |s: &Vec<(u64, IndexState)>| s.contains(&(*id, IndexState::Active));
                states.iter().all(active)
            };
            let built: BTreeSet<u64> = pending.iter().copied().filter(everywhere).collect();
            building |= built.len() < pending.len();
            let reported = c.reported.get(&me);
            if built
                .iter()
                .all(|id| reported.is_some_and(|r| r.contains(id)))
            {
                continue;
            }
            let change = Change::IndexesActive {
                id: c.id,
                node: me,
                definitions: built,
            };
            if let Err(e) = self.commit(change) {
                tracing::warn!(collection = %c.name, collection_id = %c.id, error = ?e, "the definitions this Node holds Active are not reported yet");
                building = true;
            }
        }
        building
    }

    /// Reports to the Catalog, for each Replica here of replicated Collection `c`, hosted as
    /// `host`, the definitions of `pending` it holds `Active` ([`Change::ShardIndexesActive`])
    /// where the Catalog's record of it falls short: a later Replica generation, a definition it
    /// does not list, or, while this Replica leads by its metrics, a Raft term later than the
    /// Primary Replica's the Catalog records. Each report is made off this thread, a claim to be
    /// the Primary Replica only once its lease confirms it (`Groups::report_indexes`).
    ///
    /// shortcut: the Catalog may activate a definition from the report of a Primary Replica
    /// deposed since, until its successor reports, and count a Replica's report of a Replica
    /// generation it replaced since, until it reports the new one, each within a look of this
    /// thread and a commit; searches still pass over a Replica that has not built a definition
    /// they read (RS9); recheck them at activation if serving capacity right after it must be
    /// exact (thoth-ng-5eyq.26)
    fn report_replicas(&self, c: &Collection, host: &CollectionHost, pending: &[u64]) {
        for shard in &host.shards {
            let identity = shard.identity;
            let Some(s) = c.shards.iter().find(|s| s.shard_id == identity.shard_id) else {
                continue;
            };
            let Some((replica, term, leads)) = self.groups.standing(identity) else {
                continue;
            };
            // A Node replacing a Data Replica reports once it is one.
            if !s.replica_ids().contains(&replica) {
                continue;
            }
            let states = shard_ops::index_states(shard);
            let built: BTreeSet<u64> = (pending.iter().copied())
                .filter(|id| states.contains(&(*id, IndexState::Active)))
                .collect();
            let generation = shard.shard.generation();
            let later = s.reported_primary.is_none_or(|(t, _)| term > t);
            let primary_term =
                (leads && later && s.data_replicas.contains(&replica)).then_some(term);
            let new = match s.indexed.get(&replica) {
                Some((g, held)) => *g < generation || (*g == generation && !built.is_subset(held)),
                None => !built.is_empty(),
            };
            if !new && primary_term.is_none() {
                continue;
            }
            let change = Change::ShardIndexesActive {
                id: c.id,
                shard: s.shard_id,
                replica,
                generation,
                primary_term,
                definitions: built,
            };
            self.groups.report_indexes(identity, primary_term, change);
        }
    }

    /// Reports to the Catalog the timing this Node's Replication groups run with where the
    /// Catalog records another ([`Change::HeartbeatInUse`]): a Node commits it before its first
    /// group starts (`groups::decide`), so only one that fell back on a timing widened from its
    /// committed one, or started its groups below [`Level::HEARTBEAT`], has one to report.
    /// Whether its report did not reach a Catalog Leader, or its first group's open still
    /// decides its timing, after the reconcile that started it (thoth-ng-5eyq.79): it is to be
    /// looked at again. One refused is not: it would be again. The Catalog is read after the
    /// timing, so it holds the timing `groups::decide` committed for it: that one is not made
    /// again (thoth-ng-5eyq.71).
    fn report_timing(&self) -> bool {
        // Before the timing: one decided in between is looked at again, not missed.
        let deciding = self.groups.deciding();
        let (node, timing) = (self.catalog.id(), self.groups.timing());
        let catalog = self.catalog.snapshot();
        let Some(timing) = timing.filter(|_| catalog.at_least(Level::HEARTBEAT)) else {
            return deciding;
        };
        if catalog.heartbeats_in_use.get(&node) == Some(&timing) {
            return false;
        }
        let reported = self.catalog.commit(Change::HeartbeatInUse { node, timing });
        if let Err(e) = &reported {
            tracing::warn!(error = %e, "the Replication groups' timing is not reported");
        }
        matches!(reported, Err(e) if !matches!(e, CatalogError::Refused(_)))
    }

    /// Waits until every other Node `c` is placed on has reported a Catalog version that holds
    /// it, so holds its Replicas open and their Schema changed, until `until`. The change is in
    /// the Catalog either way: a Node that does not report in time is answered 503, and the
    /// same call sent again waits again. `(done, ready, call)` name the call in the answer:
    /// `("created", "open", "create")` or `("altered", "changed", "alter")`.
    fn placed_open(
        &self,
        c: &Collection,
        until: Instant,
        (done, ready, call): (&str, &str, &str),
    ) -> Result<(), ApiError> {
        let catalog = self.catalog.snapshot();
        let nodes: BTreeSet<Uuid> = (c.shards.iter().flat_map(|s| s.placement.iter()))
            .filter(|n| catalog.nodes.len() > 1 && catalog.nodes.contains_key(n))
            .copied()
            .collect();
        let late = self.catalog.unreconciled(nodes, c.version, until);
        if late.is_empty() {
            return Ok(());
        }
        let late: Vec<String> = late.iter().map(Uuid::to_string).collect();
        Err(ApiError::ClusterUnavailable(format!(
            "Collection `{}` is {done} (Catalog version {}), and its Replicas on Node {} are not {ready} yet; the same {call}, sent again, returns once they are",
            c.name,
            c.version,
            late.join(", ")
        )))
    }

    /// Joins the cluster of the Node at the cluster address `address`, and returns once this
    /// Node holds the cluster's Catalog (clustering design section 13). It holds no Replica of
    /// the cluster's Collections. Refused if this Node holds a Collection, or the two Nodes do
    /// not hold the same cluster key.
    pub async fn join(self: &Arc<Self>, address: String) -> Result<(), ApiError> {
        let this = Arc::clone(self);
        let joined = tokio::task::spawn_blocking(move || {
            // No create while the Catalog is replaced.
            let _change = lock(&this.changes);
            this.catalog.join(&address)
        });
        let joined = joined
            .await
            .map_err(|e| ApiError::Internal(e.to_string()))?;
        joined.map_err(|e| match e {
            CatalogError::JoinRefused(why) => ApiError::JoinRefused(why),
            CatalogError::Unavailable(why) => ApiError::ClusterUnavailable(why),
            e => ApiError::Internal(format!("joining: {e}")),
        })
    }

    /// Takes the vote from the Node `node`, and the cluster gives its seat to `successor` or by
    /// its rule ([`CatalogStore::unseat`]). 404 for a Node this Node's Catalog does not list.
    pub async fn unseat(
        self: &Arc<Self>,
        node: Uuid,
        successor: Option<Uuid>,
    ) -> Result<(), ApiError> {
        if !self.catalog().nodes.contains_key(&node) {
            return Err(ApiError::NotFound(format!("no Node {node} in the cluster")));
        }
        let this = Arc::clone(self);
        let unseated = tokio::task::spawn_blocking(move || this.catalog.unseat(node, successor));
        let unseated = unseated
            .await
            .map_err(|e| ApiError::Internal(e.to_string()))?;
        unseated.map_err(|e| match e {
            CatalogError::SeatRefused(why) => ApiError::SeatRefused(why),
            CatalogError::Unavailable(why) => ApiError::ClusterUnavailable(why),
            e => ApiError::Internal(format!("taking a vote away: {e}")),
        })
    }

    /// Sets the cluster's voter count to 1, 3 or 5 ([`CatalogStore::set_voter_count`]); any other
    /// is refused as invalid.
    pub async fn set_voter_count(self: &Arc<Self>, count: usize) -> Result<(), ApiError> {
        if !VOTER_COUNTS.contains(&count) {
            let why = format!("`voter_count` is 1, 3 or 5, not {count}");
            return Err(ApiError::InvalidRequest(why));
        }
        let this = Arc::clone(self);
        let set = tokio::task::spawn_blocking(move || this.catalog.set_voter_count(count));
        let set = set.await.map_err(|e| ApiError::Internal(e.to_string()))?;
        set.map_err(|e| match e {
            CatalogError::Unavailable(why) => ApiError::ClusterUnavailable(why),
            e => ApiError::Internal(format!("setting the voter count: {e}")),
        })
    }

    /// Raises the cluster level to the level due ([`CatalogStore::raise_level`]); a Node of an
    /// earlier release, or none, refuses it as `LevelRefused`.
    pub async fn raise_level(self: &Arc<Self>) -> Result<(), ApiError> {
        let this = Arc::clone(self);
        let raised = tokio::task::spawn_blocking(move || this.catalog.raise_level());
        let raised = raised
            .await
            .map_err(|e| ApiError::Internal(e.to_string()))?;
        raised.map_err(|e| match e {
            CatalogError::Refused(why) => ApiError::LevelRefused(why),
            CatalogError::Unavailable(why) => ApiError::ClusterUnavailable(why),
            e => ApiError::Internal(format!("raising the cluster level: {e}")),
        })
    }

    /// Sets the heartbeat of every Shard's Replication group to `ms` milliseconds, one Catalog
    /// change committed through the Catalog Leader ([`Change::ReplicationHeartbeat`]), which each
    /// Node takes up at its next restart; refused as invalid outside 1 ms to 60 s, and as
    /// `LevelRefused` below [`Level::HEARTBEAT`].
    pub async fn set_replication_heartbeat(self: &Arc<Self>, ms: u64) -> Result<(), ApiError> {
        if !(1..=MAX_HEARTBEAT_MS).contains(&ms) {
            let why = format!("`replication_heartbeat_ms` is 1 to {MAX_HEARTBEAT_MS}, not {ms}");
            return Err(ApiError::InvalidRequest(why));
        }
        if let Some(why) = self
            .catalog()
            .refuses_below_level(Level::HEARTBEAT, HEARTBEAT)
        {
            return Err(ApiError::LevelRefused(why));
        }
        let this = Arc::clone(self);
        let change = Change::ReplicationHeartbeat { ms };
        let set = tokio::task::spawn_blocking(move || this.catalog.commit(change));
        let set = set.await.map_err(|e| ApiError::Internal(e.to_string()))?;
        set.map(drop).map_err(|e| match e {
            CatalogError::Refused(why) => ApiError::LevelRefused(why),
            e => catalog_error(e),
        })
    }

    /// Marks the Node `node` draining, so that no create places a Shard on it, or takes the mark
    /// away; a Node in that state already changes nothing (clustering design section 13), as
    /// every change committed before the call left it, not as this Node last heard
    /// (thoth-ng-5eyq.106). 404 for a Node the cluster does not list.
    pub async fn drain(self: &Arc<Self>, node: Uuid, draining: bool) -> Result<(), ApiError> {
        let this = Arc::clone(self);
        let drained = tokio::task::spawn_blocking(move || {
            let (start, wait) = (Instant::now(), crate::catalog::WAIT);
            let catalog = this.catalog.read_fresh(wait)?;
            let marked = (catalog.nodes.get(&node)).map(|n| n.state == NodeState::Draining);
            if marked == Some(draining) {
                return Ok(catalog.version);
            }
            let left = wait.saturating_sub(start.elapsed());
            (this.catalog).commit_within(Change::Drain { node, draining }, left)
        });
        let drained = drained
            .await
            .map_err(|e| ApiError::Internal(e.to_string()))?;
        drained.map(drop).map_err(|e| match e {
            // No such Node, or one removed.
            CatalogError::Refused(why) => ApiError::NotFound(why),
            CatalogError::Unavailable(why) => ApiError::ClusterUnavailable(why),
            e => ApiError::Internal(format!("marking a Node draining: {e}")),
        })
    }

    /// Takes the Node `node` out of the cluster ([`CatalogStore::remove`]). A Node removed
    /// already succeeds at once; 404 for one this Node's Catalog does not list. One an operator
    /// says is `lost` for good leaves holding Replicas its Shards go on without, once no
    /// connection reaches it, as a reset tells a lost Node ([`Coordinator::runs`]): cut off from
    /// the Leader alone, it may still be a Shard's Primary Replica (thoth-ng-5eyq.102).
    pub async fn remove(self: &Arc<Self>, node: Uuid, lost: bool) -> Result<(), ApiError> {
        let catalog = self.catalog();
        if catalog.removed.contains(&node) {
            return Ok(());
        }
        if !catalog.nodes.contains_key(&node) {
            return Err(ApiError::NotFound(format!("no Node {node} in the cluster")));
        }
        if lost {
            let down = self.down().await;
            let down =
                down.ok_or_else(|| ApiError::ClusterUnavailable("no Leader answers".into()))?;
            // Whichever Shard it is asked of, held there or not, a Node answers with its id.
            let any = ShardIdentity {
                tenant_id: 0,
                collection_id: 0,
                shard_id: 0,
            };
            if let Some(why) = self.runs(&catalog, &down, node, any).await {
                return Err(ApiError::RemoveRefused(format!(
                    "Node {node} is not lost: it {why}"
                )));
            }
        }
        let this = Arc::clone(self);
        let removed = tokio::task::spawn_blocking(move || this.catalog.remove(node, lost));
        let removed = removed
            .await
            .map_err(|e| ApiError::Internal(e.to_string()))?;
        removed.map_err(|e| match e {
            CatalogError::RemoveRefused(why) => ApiError::RemoveRefused(why),
            CatalogError::Unavailable(why) => ApiError::ClusterUnavailable(why),
            e => ApiError::Internal(format!("removing a Node: {e}")),
        })
    }

    /// The Nodes the Leader has had no answer from, asked of it; `None` when no Leader answers.
    pub async fn down(self: &Arc<Self>) -> Option<BTreeSet<Uuid>> {
        let this = Arc::clone(self);
        let down = tokio::task::spawn_blocking(move || this.catalog.down()).await;
        down.ok().flatten()
    }

    /// How many voters this Node has had no answer from if it leads; 0 if it does not.
    pub fn voters_down(&self) -> usize {
        let (catalog, down) = (self.catalog(), self.catalog.down_here().unwrap_or_default());
        let voter = |id: &&Uuid| catalog.nodes.get(id).is_some_and(|n| n.voter);
        down.iter().filter(voter).count()
    }

    /// Makes this Node the only voter of its cluster, when the voters lost for good leave no
    /// majority: the Nodes `lost` leave it, and every other Node follows this one (clustering
    /// design section 13). Unless `confirm`, only reports what it would make, the Catalog
    /// version this Node holds included.
    pub async fn recover(
        self: &Arc<Self>,
        lost: BTreeSet<Uuid>,
        confirm: bool,
    ) -> Result<Recovery, ApiError> {
        let this = Arc::clone(self);
        let recovered = tokio::task::spawn_blocking(move || {
            // No create while the Catalog is replaced.
            let _change = lock(&this.changes);
            this.catalog.make_only_voter(&lost, confirm)
        });
        let recovered = (recovered.await).map_err(|e| ApiError::Internal(e.to_string()))?;
        recovered.map_err(|e| match e {
            CatalogError::RecoveryRefused(why) => ApiError::RecoveryRefused(why),
            e => ApiError::Internal(format!("recovering: {e}")),
        })
    }

    /// The Shards that are not open. While there is one the Server is not ready and every call
    /// is refused.
    pub fn not_open(&self) -> Vec<NotOpen> {
        lock(&self.not_open).clone()
    }

    pub fn catalog(&self) -> Arc<Catalog> {
        self.catalog.snapshot()
    }

    /// This Node's id.
    pub fn node_id(&self) -> Uuid {
        self.catalog.id()
    }

    /// Tests and measures only: the Replication groups of this Node's replicated Shards.
    #[doc(hidden)]
    pub fn groups(&self) -> &Groups {
        &self.groups
    }

    /// Tests only: the in-memory network of `server.shard_ops_through_transport`.
    #[doc(hidden)]
    pub fn in_memory_network(&self) -> Option<&Arc<InMemoryNetwork>> {
        self.remote.as_ref().map(|(_, network)| network)
    }

    /// Tests only: the Replicas of Collection `id` this Node holds open.
    #[doc(hidden)]
    pub fn replicas(&self, id: Uuid) -> Vec<Arc<ShardHost>> {
        let hosts = lock(&self.hosts);
        hosts.get(&id).map(|h| h.shards.clone()).unwrap_or_default()
    }

    /// The shard ops' client, when they go through the transport.
    fn remote(&self) -> Option<&ShardClient> {
        self.remote.as_ref().map(|(client, _)| client)
    }

    /// The uptime, the documents ingested, the searches answered and their rates: the body of
    /// `GET /stats`.
    pub fn stats(&self) -> crate::stats::Stats {
        self.stats.stats()
    }

    /// The class of the key sent as `authorization`, an `Authorization: Bearer <key>` header.
    /// Hashes compare in constant time, and every configured key is compared.
    pub fn authenticate(&self, authorization: Option<&[u8]>) -> Result<KeyClass, ApiError> {
        let key = bearer(authorization).ok_or(ApiError::Unauthenticated)?;
        let mut class = None;
        for (hash, c) in &self.keys {
            if *hash == key {
                class = Some(*c);
            }
        }
        class.ok_or(ApiError::Unauthenticated)
    }

    /// The Tenant resolver: whether `key` may act for the Tenant named `tenant`. v1: every
    /// configured key may act for the one configured Tenant.
    pub fn may_act_for(&self, _key: KeyClass, tenant: &str) -> bool {
        tenant == self.server.tenant.name
    }

    /// Stops serving: readiness fails from now on and [`Coordinator::stopped`] resolves; each
    /// Primary Replica here is handed to another Data Replica meanwhile ([`Groups::leave_all`]).
    pub fn stop(&self, why: Stop) {
        self.groups.leave_all();
        // A failure outranks a clean stop: the exit status must say what failed.
        self.stop.send_modify(|stop| {
            if matches!(stop, None | Some(Stop::Terminated)) {
                *stop = Some(why);
            }
        });
    }

    /// Why the Server stops, once it does.
    pub fn stopping(&self) -> Option<Stop> {
        self.stop.borrow().clone()
    }

    /// Resolves once [`Coordinator::stop`] is called.
    pub async fn stopped(&self) {
        let mut stop = self.stop.subscribe();
        let _ = stop.wait_for(Option::is_some).await;
    }

    /// Drops every host, so each Shard's writer drains its queue. A call still in flight keeps
    /// its host until it ends; a Move's pin publish under way is waited for, and no other starts
    /// (`catch_up.rs`). The replicated Shards' part (thoth-ng-5eyq.68): their hand-overs, their
    /// Replicas' stops and their Shards' closes are cut at [`CLOSE_WITHIN`]
    /// from the close's start. Each replicated Shard closes on one of [`STOP_WORKERS`] close
    /// workers ([`close_workers`]) as soon as its own Replica let go of it, so one held costs
    /// only its worker; one still closing past the bound, or queued behind those, is left to the
    /// workers, and cut short there by the process's end it reopens from its Replication WAL
    /// (INVARIANTS.md RS4). The Shards of one copy then drain, and the Moves' pin publishes end,
    /// by the same bound or [`LAST_AT_LEAST`] from then, whichever is later (thoth-ng-5eyq.26.13):
    /// one cut short there by the process's end reopens at its Canonical log's committed prefix
    /// (L2, L4), a write it drops never acknowledged, and a pin keeps its last publish (CL9).
    /// Blocking.
    pub fn close(&self) {
        let by = Instant::now() + CLOSE_WITHIN;
        self.groups.hand_over_by(by);
        // The replicated Shards' hosts, out of the hosts once the hand-overs ended: each Shard
        // closes once its Replica, which holds it too, let go of it.
        let replicated = || -> HashMap<_, _> {
            let taken: Vec<_> = {
                let mut hosts = lock(&self.hosts);
                let ids: Vec<Uuid> = (hosts.iter())
                    .filter(|(_, h)| h.shards.iter().any(|s| s.replicated))
                    .map(|(id, _)| *id)
                    .collect();
                ids.iter().filter_map(|id| hosts.remove(id)).collect()
            };
            // Held by what this returns too, so no Shard closes here.
            (taken.iter().flat_map(|h| h.shards.iter()))
                .map(|s| (s.identity, Arc::clone(s)))
                .collect()
        };
        let shards = replicated();
        let mut closing: Vec<_> = shards.keys().copied().collect();
        let (shards, (tx, closed)) = (Mutex::new(shards), std::sync::mpsc::channel());
        let workers = close_workers(tx);
        let close = |identity| {
            if let Some(shard) = lock(&shards).remove(&identity) {
                workers(identity, shard);
            }
        };
        self.groups.stop_all(by, &close);
        // Those whose Replica did not run here, then any host over a generation a Replica
        // installed meanwhile.
        closing.iter().for_each(|i| close(*i));
        for (identity, shard) in replicated() {
            closing.push(identity);
            workers(identity, shard);
        }
        // The workers end once they closed what was passed.
        drop(workers);
        let local = std::mem::take(&mut *lock(&self.hosts));
        let (ended, local_end) = std::sync::mpsc::channel::<()>();
        let local = std::thread::spawn(move || {
            // Dropped once the hosts are, a panic too.
            let _ended = ended;
            drop(local);
        });
        while !closing.is_empty() {
            let Ok(identity) = closed.recv_timeout(by.saturating_duration_since(Instant::now()))
            else {
                let shards: Vec<_> = closing.iter().map(ShardIdentity::label).collect();
                // Left to the close workers, which the process's end stops.
                tracing::warn!(?shards, "replicated Shards here still close, their writers draining, past the planned stop's bound: it stops all the same, and each reopens from its Replication WAL");
                break;
            };
            if let Some(at) = closing.iter().position(|i| *i == identity) {
                closing.swap_remove(at);
            }
        }
        // The Shards of one copy and the pin publishes by the same bound, or `LAST_AT_LEAST` from
        // now: one cut short by the process's end reopens at its Canonical log's committed prefix
        // (INVARIANTS.md L2, L4), and a pin keeps its last publish (CL9).
        let end = by.max(Instant::now() + LAST_AT_LEAST);
        let left = end.saturating_duration_since(Instant::now());
        if let Err(RecvTimeoutError::Timeout) = local_end.recv_timeout(left) {
            tracing::warn!("Shards of one copy here still close, their writers draining, past the planned stop's bound: it stops all the same, and each reopens at its Canonical log's committed prefix");
        } else {
            local
                .join()
                .unwrap_or_else(|p| std::panic::resume_unwind(p));
        }
        while !lock(&self.pins).is_empty() {
            if Instant::now() >= end {
                tracing::warn!("a Move's pin publish here is still under way past the planned stop's bound: it stops all the same, and the pin keeps its last publish");
                break;
            }
            std::thread::sleep(Duration::from_millis(1));
        }
    }

    /// A shard op's error, passed through. A Shard that failed must be reopened, which the
    /// Server does not do in place: it fails readiness, logs the cause and stops, and exits
    /// non-zero so that its supervisor restarts it.
    fn failed(&self, c: &Collection, at: usize, e: ApiError) -> ApiError {
        if let ApiError::ShardFailed(cause) = &e {
            let shard = c.shards[at].shard_id;
            // Its Replica here halted (INVARIANTS.md RS2): a call failing on its Engine since,
            // whose writer a panic applying an entry failed for good, finds the halt, not a disk.
            // Unavailable here, as `groups::stopped` answers: no Node stops for one Shard.
            if let Some(halted) = self.groups.halted(c.identity(at)) {
                tracing::error!(collection = %c.name, collection_id = %c.id, shard, cause, halted, "a call failed on a halted Replica: its Shard is unavailable here, and the Server serves on");
                return ApiError::ShardUnavailable;
            }
            tracing::error!(collection = %c.name, collection_id = %c.id, shard, cause, "the Shard failed: the Server stops");
            self.list_not_open(c, shard, cause.clone(), false);
            if let Ok(shard) = self.service.shard(c.identity(at)) {
                shard.not_open();
            }
            self.stop(Stop::ShardFailed);
        }
        e
    }

    /// Lists Shard `shard` of `c` as not open, for `cause`, `lost` if as its state is lost here;
    /// once, the first cause kept.
    fn list_not_open(&self, c: &Collection, shard: u32, cause: String, lost: bool) {
        let mut listed = lock(&self.not_open);
        if !(listed.iter()).any(|n| n.collection_id == c.id && n.shard == shard) {
            listed.push(NotOpen {
                collection: c.name.clone(),
                collection_id: c.id,
                shard,
                cause,
                lost,
            });
        }
    }

    /// Takes out of the Shards not open those this Node listed on a Catalog it had yet to catch up
    /// with, for the reconcile that follows, on the one it caught up with, to judge anew: it
    /// removes one placed here no more, and opens or brings into line any other, or lists it
    /// again. Not a replicated Shard held here, whose group may not have started, which no
    /// reconcile starts again; nor any as the Node stops, for one that failed. Those taken out, by
    /// their Collection's id and their own, for [`Coordinator::open_again`].
    fn judge_anew(&self) -> Vec<(Uuid, u32)> {
        if self.stopping().is_some() {
            return Vec::new();
        }
        let hosts = lock(&self.hosts).clone();
        let kept = |n: &NotOpen| {
            let shards = hosts.get(&n.collection_id).map(|h| &h.shards);
            let held = shards.and_then(|s| s.iter().find(|s| s.identity.shard_id == n.shard));
            held.is_some_and(|s| s.replicated)
        };
        let mut listed = lock(&self.not_open);
        let (kept, judged): (Vec<_>, Vec<_>) = listed.drain(..).partition(kept);
        *listed = kept;
        judged.iter().map(|n| (n.collection_id, n.shard)).collect()
    }

    /// Sets the series of Shard `shard` of Collection `id` to 1 if it is held here and not listed
    /// not open again: one held since before it was listed was at 0 since.
    fn open_again(&self, id: Uuid, shard: u32) {
        let listed = |n: &NotOpen| (n.collection_id, n.shard) == (id, shard);
        if lock(&self.not_open).iter().any(listed) {
            return;
        }
        let host = lock(&self.hosts).get(&id).cloned();
        let shards = host.iter().flat_map(|h| &h.shards);
        for held in shards.filter(|s| s.identity.shard_id == shard) {
            held.host();
        }
    }

    /// The `server:` settings, for the limits the HTTP layer applies.
    pub fn settings(&self) -> &ServerConfig {
        &self.server
    }

    /// The release this Node runs, as it records it at its start: `thoth-server`'s version
    /// ([`crate::catalog::RELEASE`]), or the one a test opens it as (`server.release`).
    fn release(&self) -> &str {
        (self.server.release.as_deref()).unwrap_or(crate::catalog::RELEASE)
    }

    /// Brings one Collection into line with its catalog entry: writes its field dictionary's
    /// local copy from the catalog ([`Coordinator::local_dictionary`]), then opens and hosts
    /// each Shard the Catalog places on this Node, which registers the declared definitions its
    /// Schema lacks, drops the ones no longer declared and orphans the dropped fields. A
    /// Collection with no Shard here is left alone. A `dropping` Collection's Shards are not
    /// opened: its drop task removes them ([`Coordinator::drops`]). Then holds each hosted Shard
    /// as the Moves the Catalog lists ask ([`Coordinator::hold_moves`]). Idempotent; runs for every
    /// Collection at start and after each catalog change. First it removes the Replicas here of
    /// the Shards whose Placement no longer names this Node ([`Coordinator::retire`]).
    fn reconcile(&self, c: &Collection) {
        if c.state == CollectionState::Dropping {
            return;
        }
        self.retire(c);
        self.open_placed(c);
        self.hold_moves(c);
    }

    /// Realigns the Shards hosted here, then opens and hosts beside them each one the Catalog
    /// places here that is not hosted yet ([`ShardRange::hosted_on`]): a Move's destination's
    /// once the Catalog records its copy. A Node alone in its Catalog opens no other
    /// ([`holds_primary`]).
    fn open_placed(&self, c: &Collection) {
        let hosted = lock(&self.hosts).get(&c.id).cloned();
        if let Some(host) = hosted {
            self.realign(c, &host);
        }
        let hosted = lock(&self.hosts).get(&c.id).cloned();
        let catalog = self.catalog.snapshot();
        let open = |s: &ShardRange| {
            (hosted.iter().flat_map(|h| &h.shards)).any(|h| h.identity.shard_id == s.shard_id)
        };
        // A Replica here that lost its state is rebuilt where its group takes it back, not
        // opened (`coordinator::search_only`); else it is refused as it opens (`groups::wal_dir`).
        let lost = |at: usize, s: &ShardRange| {
            let placement = || self.placement(c.id, s.shard_id, c.identity(at));
            s.replicated()
                && s.rebuilds(self.node_id())
                && matches!(
                    crate::groups::lost_state(&*self.fs, &placement()),
                    Ok(Some(_))
                )
        };
        let closing = |at: usize| lock(&self.closing).contains(&c.identity(at));
        let placed: Vec<_> = (c.shards.iter().enumerate())
            .filter(|(at, s)| s.hosted_on(self.node_id()) && !open(s) && !lost(*at, s))
            .filter(|(at, _)| !closing(*at) && !self.held_back(c, *at))
            .collect();
        if placed.is_empty() {
            return;
        }
        let collections = self.server.data_dir.join("collections");
        let dir = collections.join(c.id.to_string());
        // Only the Node holding the local copy records a Collection of before's (J5), out of
        // `changes` ([`Coordinator::record_dictionaries`]); every Node opens its Replicas once the
        // Catalog holds it, which changes the Collection.
        let held = || (self.fs.list(&collections).unwrap_or_default()).contains(&c.id.to_string());
        if c.field_ids.is_none() && catalog.nodes.len() > 1 && !held() {
            tracing::info!(collection = %c.name, collection_id = %c.id, "the Collection's Replicas here wait for the Node holding its field dictionary to record it");
            return;
        }
        let fields = match &hosted {
            Some(host) => Ok(Arc::clone(&host.fields)),
            None => FieldDictionaryStore::open(
                Arc::clone(&self.fs),
                &dir.join("fields"),
                c.tenant_id,
                c.id.as_u128(),
            )
            .map(Arc::new)
            .map_err(|e| format!("field dictionary: {e}")),
        };
        if let (None, Ok(local)) = (&c.field_ids, &fields) {
            lock(&self.dictionaries).insert(c.id, local.names());
            tracing::info!(collection = %c.name, collection_id = %c.id, "the Collection's Replicas here wait for the Catalog to record its field dictionary");
            return;
        }
        let fields =
            fields.and_then(|fields| (self.local_dictionary(c, &fields)).map(|ids| (fields, ids)));
        let mut shards = hosted.map(|h| h.shards.clone()).unwrap_or_default();
        let caught_up = self.caught_up.load(Ordering::SeqCst);
        let mut starts = Vec::new();
        for (at, range) in placed {
            let identity = c.identity(at);
            let placement = self.placement(c.id, range.shard_id, identity);
            let at_disk = |cause: String| (cause, false);
            let opened = match &fields {
                Err(cause) => Err(at_disk(cause.clone())),
                Ok((_, ids)) => {
                    (self.make_way(c, range, identity).map_err(at_disk)).and_then(|()| {
                        // A replicated Shard opens in the Replica generation its selection record
                        // names, or the one it holds, unless its Replica lost what it voted
                        // (INVARIANTS.md RS7).
                        let generation = match range.replicated() {
                            false => 0,
                            true => {
                                // Not taken back by its group, or it was not opened here (above).
                                let wal = crate::groups::wal_dir(&*self.fs, &placement);
                                wal.map_err(|why| {
                                    let lost = crate::groups::lost_state(&*self.fs, &placement);
                                    (why, matches!(lost, Ok(Some(_))))
                                })?;
                                let selected = placement.to_open();
                                selected
                                    .map_err(|e| at_disk(format!("its selection record: {e}")))?
                            }
                            .unwrap_or(0),
                        };
                        ShardHost::open(
                            &self.engine,
                            &self.engine_config,
                            Arc::clone(&self.fs),
                            &placement.root_of(generation),
                            (identity, range.replicated(), generation),
                            (ids, c.definitions(ids), &c.active, caught_up),
                        )
                    })
                }
            };
            match opened {
                Ok(host) => {
                    if range.replicated() {
                        let (shard, wal) = (Arc::clone(&host.shard), placement.root.join("wal"));
                        // A Data Replica rejoining as a new member, its state lost here, never
                        // initializes a group (INVARIANTS.md RS7).
                        let here = self.node_id();
                        let rejoins = range.replacements.get(&here) == Some(&here);
                        let voters = match rejoins {
                            true => BTreeSet::new(),
                            false => range.data_replicas.clone(),
                        };
                        // A Search-only Replica's id in its group is its Replica incarnation.
                        let id = range.search_only_replicas.get(&here).unwrap_or(&here);
                        // Which of the two only the Catalog's record says (INVARIANTS.md RS12).
                        let start = match range.starts_anew(here) {
                            Some(StartedFrom::Survivor { .. }) => Start::Survivor,
                            Some(StartedFrom::Nothing { .. }) => Start::Empty,
                            None => Start::Member,
                        };
                        let under = (range.shard_incarnation, start);
                        starts.push((identity, id.as_u128(), shard, placement, wal, voters, under));
                    }
                    shards.push(Arc::new(host))
                }
                // shortcut: an Engine Shard refused for no consistent Applied position (its
                // Canonical log's own, `LogError::NoAppliedPosition`) is listed not open, not
                // rebuilt as a Replica whose state is lost, lift with the rebuild's follow-ups
                // (thoth-ng-5eyq.26.23).
                Err((cause, lost)) => {
                    crate::host::shard_open_gauge(identity).set(0.0);
                    tracing::error!(collection = %c.name, collection_id = %c.id, shard = range.shard_id, cause, "the Shard did not open");
                    self.list_not_open(c, range.shard_id, cause, lost);
                }
            }
        }
        if let Ok((fields, ids)) = fields {
            let codec = Arc::new(Codec::new(&c.fields, &ids));
            let host = CollectionHost {
                fields,
                codec,
                shards,
            };
            put_host(&self.hosts, c.id, host);
        }
        // Started once hosted, so a Replica generation one installs finds its host to replace;
        // each opens on the groups' runtime: the reconcile waits on no group.
        for (identity, id, shard, placement, wal, voters, under) in starts {
            let published = self.publisher(c.id, identity);
            let groups = &self.groups;
            groups.start(
                identity, id, shard, placement, wal, &voters, published, under,
            );
        }
    }

    /// Whether Shard `at` of `c`, of one copy, which the Catalog places here, waits to open until
    /// this Node has caught up with the Catalog since its start: it retired that Shard before
    /// ([`Coordinator::retire`]), so its Catalog is of before a Move took the Shard away, where a
    /// Shard opened empty would acknowledge writes and lose them, or of after a reset gave it
    /// back ([`Coordinator::make_way`]), and nothing here tells which. Its calls answer 503 here
    /// meanwhile, as those of any Shard not hosted, and the Node is not ready
    /// ([`Coordinator::waiting`]); the other Shards here serve (thoth-ng-5eyq.104).
    fn held_back(&self, c: &Collection, at: usize) -> bool {
        !self.caught_up.load(Ordering::SeqCst)
            && !c.shards[at].replicated()
            && may_be_retired(self.engine.retired(c.identity(at)))
    }

    /// Where this Node keeps its Replica of Shard `identity` of Collection `id`: its Shard
    /// directory, and outside it, under `replicas`, the Replica's durable selection record,
    /// which outlives the Shard directory (INVARIANTS.md RS7).
    fn placement(&self, id: Uuid, shard: u32, identity: ShardIdentity) -> Placement {
        let root = self.shard_root(id, shard);
        let replicas = self.server.data_dir.join("replicas").join(id.to_string());
        Placement {
            engine: self.engine.clone(),
            fs: Arc::clone(&self.fs),
            record: replicas.join(format!("shard-{shard}")),
            root,
            identity,
            clock: Arc::new(thoth_engine::clock::SystemClock),
        }
    }

    /// What this Node does once its Replica of Shard `identity` of Collection `id` serves a new
    /// Replica generation, a Shard snapshot installed: hosts it, over a host built as the Catalog
    /// has the Collection then, in place of the host over the generation switched from
    /// (INVARIANTS.md RS7). A search holding the old host reads it to its end; any later one
    /// reads the new.
    fn publisher(&self, id: Uuid, identity: ShardIdentity) -> Published {
        let (hosts, catalog) = (Arc::clone(&self.hosts), Arc::downgrade(&self.catalog));
        let config = self.engine_config.clone();
        Arc::new(move |shard: &Arc<Shard>| -> std::io::Result<Publish> {
            let stopped = || std::io::Error::other("the Node stopped");
            let store = catalog.upgrade().ok_or_else(stopped)?;
            // Before the Catalog is read.
            let caught_up = store.caught_up();
            let catalog = store.snapshot();
            let Some(c) = catalog.collections.iter().find(|c| c.id == id) else {
                return Ok(Box::new(|| ()));
            };
            let ids = (c.declared_ids())
                .ok_or_else(|| std::io::Error::other("a declared field without an id"))?;
            let schema = (&ids[..], c.definitions(&ids), &c.active[..], caught_up);
            let host = ShardHost::over(Arc::clone(shard), &config, (identity, true), schema);
            let host = Arc::new(host.map_err(std::io::Error::other)?);
            let (hosts, generation) = (Arc::clone(&hosts), shard.generation());
            Ok(Box::new(move || {
                // Nothing to host once its Collection is dropped, or its Shard taken out, its
                // Replica stopping: hosted, it would look open and never reopen
                // (thoth-ng-5eyq.98). `host` then drops out of the lock.
                let mut hosted = false;
                replace_host(&hosts, id, |current| {
                    let current = current?;
                    let mut shards = current.shards.clone();
                    let s = shards.iter_mut().find(|s| s.identity == identity)?;
                    host.host();
                    s.superseded();
                    *s = Arc::clone(&host);
                    hosted = true;
                    Some(Arc::new(CollectionHost {
                        fields: Arc::clone(&current.fields),
                        codec: Arc::clone(&current.codec),
                        shards,
                    }))
                });
                if hosted {
                    tracing::info!(shard = %identity.label(), generation, "the Shard is hosted over the Replica generation its Replica installed");
                }
            }))
        })
    }

    /// Writes the local copy of `c`'s field dictionary from the catalog's and returns the ids of
    /// the declared fields. The copy assigns no id. A Collection created before the catalog held
    /// field dictionaries first records the copy's names there ([`Coordinator::record_dictionaries`]):
    /// until that commit the copy is their only record and is left as it is, so a cut on either
    /// side of it is finished by the reconcile at the next start.
    ///
    /// A copy that holds every name of the catalog's and more is left as it is while this Node
    /// has not caught up with the Catalog since its start ([`CatalogStore::caught_up`]): the
    /// Catalog lacks the last alters, and the Shards serve meanwhile. Refused once it has: a
    /// recovery took those alters back for good, and the Catalog would give a next field the id
    /// under which documents here hold another's values (thoth-ng-5eyq.101). No recovery known
    /// leaves a Node so, as it holds the alter's entry, later than the recovering Node's (INVARIANTS.md
    /// J5 says what does, and the way on).
    fn local_dictionary(
        &self,
        c: &Collection,
        local: &FieldDictionaryStore,
    ) -> Result<Vec<u16>, String> {
        // A Collection of before's copy, its only record, is left as it is.
        let ids = c
            .declared_ids()
            .ok_or("the catalog gives a declared field no id")?;
        let names = c.field_names();
        let ahead = local.names().starts_with(&names);
        if !ahead || self.caught_up.load(Ordering::SeqCst) {
            (local.extend(&names)).map_err(|e| format!("field dictionary: {e}"))?;
        }
        Ok(ids)
    }

    /// Records in the Catalog the field dictionary of each Collection of before whose Replicas
    /// here wait for it, as this Node's local copy names it ([`Coordinator::open_placed`],
    /// [`Change::FieldDictionary`]): its Replicas open at the reconcile of that change. Out of
    /// `changes`, as a report is, so no change sent through this Node waits for a Catalog Leader
    /// behind it (thoth-ng-5eyq.79). One the Catalog holds recorded already, or no longer
    /// Active, is not asked: its reconcile takes it from there. Whether one did not reach a
    /// Catalog Leader: it, and those after it, which would wait as long, are asked again. One
    /// that fails otherwise, refused included, while the Catalog still holds the Collection
    /// Active and unrecorded, lists its Replicas here among the Shards not open, as a Shard
    /// that did not open: the Node is not ready until it restarts.
    fn record_dictionaries(&self) -> bool {
        let waiting: Vec<_> = lock(&self.dictionaries).clone().into_iter().collect();
        let unrecorded = |id| {
            let catalog = self.catalog.snapshot();
            let c = (catalog.collections.iter()).find(|c| c.id == id);
            c.filter(|c| c.state == CollectionState::Active && c.field_ids.is_none())
                .cloned()
        };
        for (id, names) in waiting {
            let committed = match unrecorded(id) {
                Some(_) => self.catalog.commit(Change::FieldDictionary { id, names }),
                None => Ok(self.catalog.snapshot().version),
            };
            match committed {
                Err(CatalogError::Unavailable(e)) => {
                    tracing::warn!(collection_id = %id, error = e, "the catalog does not record the Collection's field dictionary yet: asked again");
                    return true;
                }
                Ok(version) => {
                    tracing::info!(collection_id = %id, version, "the catalog records the Collection's field dictionary")
                }
                Err(e) => {
                    let cause = format!("recording the field dictionary: {e}");
                    if let Some(c) = unrecorded(id) {
                        let placed = (c.shards.iter().enumerate())
                            .filter(|(_, s)| s.hosted_on(self.node_id()));
                        for (at, s) in placed {
                            crate::host::shard_open_gauge(c.identity(at)).set(0.0);
                            tracing::error!(collection = %c.name, collection_id = %id, shard = s.shard_id, cause, "the Shard did not open");
                            lock(&self.not_open).push(NotOpen {
                                collection: c.name.clone(),
                                collection_id: id,
                                shard: s.shard_id,
                                cause: cause.clone(),
                                lost: false,
                            });
                        }
                    }
                }
            }
            lock(&self.dictionaries).remove(&id);
        }
        false
    }

    /// What this Node waits for before it is ready, besides its Shards not open: the
    /// Replication groups' timing its first Replica's open decides ([`Groups::deciding`]), the
    /// field dictionary of each Collection of before whose Replicas here wait for the
    /// Catalog to record it ([`Coordinator::record_dictionaries`]), by name (thoth-ng-5eyq.79),
    /// each Shard it holds back until it has caught up with the Catalog
    /// ([`Coordinator::held_back`]), and its Replicas still reading back their Replication WALs,
    /// then behind their groups ([`Groups::returning`]), each as how many and the first: a rolling
    /// restart that went on before would leave their Shards without a majority, or with one that
    /// acknowledges nothing until they caught up (thoth-ng-5eyq.130, thoth-ng-5eyq.134).
    pub fn waiting(&self) -> Vec<String> {
        let timing = (self.groups.deciding()).then(|| "the Replication groups' timing".into());
        let catalog = self.catalog.snapshot();
        let dictionaries = lock(&self.dictionaries);
        let named = (catalog.collections.iter())
            .filter(|c| dictionaries.contains_key(&c.id))
            .map(|c| format!("Collection `{}`'s field dictionary", c.name));
        let active = (catalog.collections.iter()).filter(|c| c.state == CollectionState::Active);
        let shards = active.flat_map(|c| (0..c.shards.len()).map(move |at| (c, at)));
        let (reading, behind) = self.groups.returning();
        let first_of = |of: HashSet<ShardIdentity>, what: &str| {
            let mut of = (shards.clone())
                .filter(|(c, at)| c.shards[*at].placement.contains(&self.node_id()))
                .filter(|(c, at)| of.contains(&c.identity(*at)));
            let (c, at) = of.next()?;
            let (shard, name, more) = (c.shards[at].shard_id, &c.name, of.count());
            let count = 1 + more;
            Some(format!(
                "{count} {what}, that of Shard {shard} of Collection `{name}` first"
            ))
        };
        let reading = first_of(reading, "Replication WALs to read back");
        let behind = first_of(behind, "Replicas to catch up with their groups");
        let held_back = (shards.clone())
            .filter(|(c, at)| c.shards[*at].hosted_on(self.node_id()) && self.held_back(c, *at))
            .map(|(c, at)| {
                format!(
                    "Shard {} of Collection `{}`, which this Node gave up before, until it has caught up with the Catalog",
                    c.shards[at].shard_id, c.name
                )
            });
        let waiting = (timing.into_iter().chain(reading).chain(behind)).chain(named);
        waiting.chain(held_back).collect()
    }

    /// Commits a Catalog change; returns the version it made.
    fn commit(&self, change: Change) -> Result<u64, ApiError> {
        self.catalog.commit(change).map_err(catalog_error)
    }

    /// Commits a Catalog change made under `changes`, waiting [`CHANGE_WAIT`] at most; returns
    /// the version it made. Late, it is [`CatalogError::Unavailable`] and may still commit, as
    /// a commit that fails may.
    fn commit_held(&self, change: Change) -> Result<u64, CatalogError> {
        self.catalog.commit_within(change, CHANGE_WAIT)
    }

    /// [`Coordinator::commit_held`] for a change a request makes, waiting no later than `until`,
    /// nine tenths of its deadline, either. With less than [`COMMIT_AT_LEAST`] left, unavailable
    /// with nothing proposed, so a create, an alter or a drop answered 503 this close to its
    /// deadline was not made.
    fn commit_by(&self, change: Change, until: Instant) -> Result<u64, CatalogError> {
        let left = until.saturating_duration_since(Instant::now());
        if left < COMMIT_AT_LEAST {
            return Err(CatalogError::Unavailable(
                "too near its deadline to propose; nothing was proposed".into(),
            ));
        }
        self.catalog.commit_within(change, CHANGE_WAIT.min(left))
    }

    /// Brings this Node's Catalog past every change committed before the call
    /// ([`CatalogStore::read_fresh`]), waiting as [`Coordinator::commit_by`] does, for a create or
    /// an alter: each may be answered from it with nothing committed, that the Collection exists or
    /// that nothing changes, which a drop or an alter this Node has yet to apply may have undone
    /// (thoth-ng-5eyq.106).
    fn read_fresh_by(&self, until: Instant) -> Result<(), ApiError> {
        let left = until.saturating_duration_since(Instant::now());
        let read = self.catalog.read_fresh(CHANGE_WAIT.min(left));
        read.map(drop).map_err(catalog_error)
    }

    /// `changes`, for a change a request makes, waited for until `until`, nine tenths of its
    /// deadline: past it, [`ApiError::ClusterUnavailable`], as a commit too late is answered,
    /// so a change queued behind others made here is answered within its deadline, not at it
    /// (thoth-ng-5eyq.26.13). Taken before its commit, as a create's, an alter's or a drop's,
    /// it was not proposed; an alter's second take, after its commit, says so in its own
    /// answer. Tried every 10 ms, as the reconcile thread does: a waiter is not served in its
    /// turn, and the deadline bounds how long one is passed over.
    fn changes_by(&self, until: Instant) -> Result<std::sync::MutexGuard<'_, ()>, ApiError> {
        loop {
            match self.changes.try_lock() {
                Ok(change) => return Ok(change),
                Err(std::sync::TryLockError::Poisoned(p)) => return Ok(p.into_inner()),
                Err(std::sync::TryLockError::WouldBlock) if Instant::now() >= until => {
                    return Err(ApiError::ClusterUnavailable(
                        "the changes made through this Node before this one, or its reconcile, still hold it at its deadline; nothing was proposed: send it again".into(),
                    ))
                }
                Err(std::sync::TryLockError::WouldBlock) => {
                    std::thread::sleep(Duration::from_millis(10))
                }
            }
        }
    }

    /// Collection `id` as this Node's Catalog holds it.
    fn applied_collection(&self, id: Uuid) -> Result<Collection, ApiError> {
        let catalog = self.catalog.snapshot();
        let c = catalog.collections.iter().find(|c| c.id == id);
        c.cloned()
            .ok_or_else(|| ApiError::Internal(format!("Collection {id} left the catalog")))
    }

    /// The Tenant's id, once the Server serves and `tenant` is the Tenant it serves.
    fn serving(&self, tenant: &str) -> Result<u64, ApiError> {
        if !lock(&self.not_open).is_empty() {
            return Err(ApiError::ShardUnavailable);
        }
        if tenant != self.server.tenant.name {
            return Err(ApiError::NotFound(format!("no Tenant `{tenant}`")));
        }
        Ok(self.server.tenant.id)
    }

    async fn info(&self, c: &Collection) -> Result<CollectionInfo, ApiError> {
        let host = lock(&self.hosts).get(&c.id).cloned();
        let mut states = Vec::new();
        for shard in host.iter().flat_map(|h| h.shards.iter()) {
            states.push(match self.remote() {
                // The drop task its commit starts can take the Shard out of the hosts before
                // the drop answers: the service no longer finds it, held here and still open.
                // A Shard still hosted is out of reach, and stays unavailable.
                Some(remote) => match remote.index_states(shard.identity).await {
                    Err(ApiError::ShardUnavailable)
                        if self.service.shard(shard.identity).is_err() =>
                    {
                        shard_ops::index_states(shard)
                    }
                    states => states?,
                },
                None => shard_ops::index_states(shard),
            });
        }
        let field = |(name, decl): (&String, &FieldDecl)| {
            let index_state = host
                .as_ref()
                .and_then(|h| h.index_state(name, decl, &states, &c.active));
            let decl = decl.clone();
            (name.clone(), FieldInfo { decl, index_state })
        };
        Ok(CollectionInfo {
            name: c.name.clone(),
            id: c.id,
            state: c.state,
            shards: c.shards.len() as u32,
            version: c.version,
            fields: c.fields.iter().map(field).collect(),
            data_replicas: c.data_replicas,
            search_replicas: c.search_replicas,
            activation_replicas: (c.data_replicas > 1).then(|| c.activation_count()),
        })
    }

    /// Creates a Collection and returns once the catalog change is committed and its Shards
    /// are open and hosted, each on the Node the Catalog places it on; the other Nodes are
    /// waited for until nine tenths of the request deadline have passed
    /// ([`Coordinator::placed_open`]). A name that exists with the same declaration returns the
    /// existing Collection, once its Shards are.
    pub async fn create_collection(
        self: &Arc<Self>,
        tenant: &str,
        decl: CollectionDecl,
    ) -> Result<CollectionInfo, ApiError> {
        let start = Instant::now();
        let until = start + self.server.request_deadline * 9 / 10;
        let (this, tenant, span) = (
            Arc::clone(self),
            tenant.to_owned(),
            tracing::Span::current(),
        );
        // Syncs the catalog and opens Shards: blocking file work.
        let created = tokio::task::spawn_blocking(move || {
            span.in_scope(|| {
                let created = this.create(&tenant, decl, until)?;
                let created_open = ("created", "open", "create");
                this.placed_open(&created, until, created_open)
                    .map(|()| created)
            })
        });
        let created = created
            .await
            .map_err(|e| ApiError::Internal(e.to_string()))??;
        if created.data_replicas > 1 {
            self.led(&created, start).await?;
        }
        self.info(&created).await
    }

    /// Returns once each Shard of the replicated Collection `c` has a Primary Replica, which
    /// answered a get through a Read barrier of its own, so the first write after it is
    /// answered; refused as a create whose Replicas are not open yet once nine tenths of the
    /// request deadline from `start` have passed.
    async fn led(&self, c: &Collection, start: Instant) -> Result<(), ApiError> {
        let catalog = self.catalog.snapshot();
        let gets = (0..c.shards.len()).map(|at| {
            let request = ShardRequest::Get {
                shard: c.identity(at),
                primary_term: 0,
                pk: Vec::new(),
            };
            self.on_group(&catalog, (c, at), request, start)
        });
        let answers = futures_util::future::join_all(gets).await;
        let late: Vec<String> = (answers.iter().zip(&c.shards))
            .filter(|(answer, _)| answer.is_err())
            .map(|(_, s)| s.shard_id.to_string())
            .collect();
        if late.is_empty() {
            return Ok(());
        }
        Err(ApiError::ClusterUnavailable(format!(
            "Collection `{}` is created (Catalog version {}), and the Replication group of its Shard {} has no Primary Replica yet; the same create, sent again, returns once each has",
            c.name,
            c.version,
            late.join(", ")
        )))
    }

    /// The Collection created, or the existing one of the same declaration; its change waits for
    /// `changes` and its commit until `until` at most.
    fn create(
        &self,
        tenant: &str,
        decl: CollectionDecl,
        until: Instant,
    ) -> Result<Collection, ApiError> {
        let tenant_id = self.serving(tenant)?;
        decl.validate(self.server.max_shards_per_collection)?;
        // Before a create of the same name is compared, so a setting refused is never answered
        // by the Collection that exists.
        let (search_replicas, activation) = (decl.search_replicas, decl.activation_replicas);
        let refused =
            Catalog::refuses_activation_replicas(decl.data_replicas, search_replicas, activation);
        if let Some(why) = refused {
            return Err(ApiError::InvalidRequest(why));
        }
        self.read_fresh_by(until)?;
        let _change = self.changes_by(until)?;
        if let Some(existing) = self.existing(tenant_id, &decl)? {
            // Its Replicas here may wait for this Node's reconcile of a change another made.
            self.reconcile_placed();
            self.serving(tenant)?;
            return Ok(existing);
        }
        // Applying the create refuses it too, whatever this Catalog says.
        let catalog = self.catalog();
        let nodes = &catalog.nodes;
        if !nodes.is_empty() && nodes.values().all(|n| n.state == NodeState::Draining) {
            let why = "every Node is draining: no Node can hold a Shard".into();
            return Err(ApiError::ClusterUnavailable(why));
        }
        if let Some(why) = catalog.refuses_replicated(decl.data_replicas, search_replicas) {
            return Err(ApiError::LevelRefused(why));
        }
        if let Some(why) = catalog.refuses_data_replicas(decl.data_replicas) {
            return Err(ApiError::InvalidRequest(why));
        }
        if let Some(why) = catalog.refuses_search_replicas(decl.data_replicas, search_replicas) {
            return Err(ApiError::InvalidRequest(why));
        }
        let id = Uuid::now_v7();
        let collection = Collection {
            tenant_id,
            name: decl.name.clone(),
            id,
            state: CollectionState::Active,
            shards: shard_ranges(decl.shards),
            fields: decl.fields.clone(),
            dropped_fields: Default::default(),
            // Applying the change assigns the field ids.
            field_ids: Some(BTreeMap::new()),
            active: Vec::new(),
            reported: Default::default(),
            codebooks: Default::default(),
            version: 0,
            data_replicas: decl.data_replicas,
            search_replicas: search_replicas.filter(|s| *s != decl.data_replicas),
            activation_replicas: activation,
        };
        let change = Change::Create {
            collection,
            max_collections: self.server.max_collections_per_tenant,
        };
        // The change is committed by its write to the Catalog's log, which places its Shards;
        // the reconcile after it, here and on each Node placed, is finished at the next start
        // if the process stops first. Applying it checks the name and the limit again: a create
        // on another Node may have come first, and this Node holds it once refused.
        if let Err(e) = self.commit_by(change, until).map_err(catalog_error) {
            let existing = self.existing(tenant_id, &decl)?.ok_or(e)?;
            self.reconcile_placed();
            self.serving(tenant)?;
            return Ok(existing);
        }
        let collection = self.applied_collection(id)?;
        self.reconcile_placed();
        self.serving(tenant)?;
        tracing::info!(collection = %collection.name, collection_id = %collection.id, shards = decl.shards, version = collection.version, "Collection created");
        Ok(collection)
    }

    /// The Tenant's Collection of `decl`'s name and declaration, as this Node's Catalog holds
    /// it; refused if the name is taken by another declaration or a drop, or if the Tenant
    /// holds its limit of Collections.
    fn existing(
        &self,
        tenant_id: u64,
        decl: &CollectionDecl,
    ) -> Result<Option<Collection>, ApiError> {
        let catalog = self.catalog.snapshot();
        if let Some(existing) = catalog.collection(tenant_id, &decl.name) {
            if existing.state == CollectionState::Dropping {
                return Err(ApiError::CollectionDropping(decl.name.clone()));
            }
            let search = |given: Option<u32>, data: u32| given.unwrap_or(data);
            let same = existing.shards.len() == decl.shards as usize
                && existing.fields == decl.fields
                && existing.data_replicas == decl.data_replicas
                && search(existing.search_replicas, existing.data_replicas)
                    == search(decl.search_replicas, decl.data_replicas)
                && existing.activation_count()
                    == (decl.activation_replicas).unwrap_or(decl.data_replicas / 2 + 1);
            return match same {
                true => Ok(Some(existing.clone())),
                false => Err(ApiError::CollectionExists(decl.name.clone())),
            };
        }
        let limit = self.server.max_collections_per_tenant;
        let held = (catalog.collections.iter())
            .filter(|c| c.tenant_id == tenant_id && c.state == CollectionState::Active)
            .count();
        if held >= limit as usize {
            return Err(ApiError::CollectionLimit(limit));
        }
        Ok(None)
    }

    pub async fn get_collection(
        &self,
        tenant: &str,
        name: &str,
    ) -> Result<CollectionInfo, ApiError> {
        let tenant_id = self.serving(tenant)?;
        // Where no Node can say, what this one lists: a Collection dropping.
        let (catalog, unsaid) = match self.resolve(tenant, name).await {
            Ok(catalog) => (catalog, None),
            Err(e) => (self.catalog.snapshot(), Some(e)),
        };
        match catalog.collection(tenant_id, name) {
            Some(c) => self.info(c).await,
            None => Err(unsaid.unwrap_or_else(|| route::unlisted(name, true))),
        }
    }

    pub async fn list_collections(&self, tenant: &str) -> Result<Vec<CollectionInfo>, ApiError> {
        let tenant_id = self.serving(tenant)?;
        let catalog = self.catalog.snapshot();
        let mut listed = Vec::new();
        for c in catalog
            .collections
            .iter()
            .filter(|c| c.tenant_id == tenant_id)
        {
            listed.push(self.info(c).await?);
        }
        Ok(listed)
    }

    /// The active Collection `name` of `tenant` in `catalog`, the one its request runs on
    /// ([`Coordinator::resolve`]), once the Server serves.
    fn active<'a>(
        &self,
        catalog: &'a Catalog,
        tenant: &str,
        name: &str,
    ) -> Result<&'a Collection, ApiError> {
        let tenant_id = self.serving(tenant)?;
        (catalog.collection(tenant_id, name))
            .filter(|c| c.state == CollectionState::Active)
            .ok_or_else(|| ApiError::NotFound(format!("no Collection `{name}`")))
    }

    /// Appends one mutation of `pk` as its own Batch, on the Shard that owns the key, at its
    /// Primary Replica.
    async fn write(
        &self,
        (tenant, collection, pk): (&str, &str, &str),
        op_id: Option<Vec<u8>>,
        mutation: impl FnOnce(&Codec) -> Result<RecordBody, ApiError>,
    ) -> Result<Written, ApiError> {
        let catalog = self.resolve(tenant, collection).await?;
        let collection = self.active(&catalog, tenant, collection)?;
        let at = collection.shard_of(pk.as_bytes());
        let codec = self.codec(collection)?;
        let mutation = self.judged(collection, &codec, mutation(&codec)).await?;
        let puts = matches!(mutation, RecordBody::Put(_)) as usize;
        let (op_id, wait) = (client_op_id(op_id)?, self.server.ingest_wait);
        // shortcut: a request dropped between the hand-off and the Ack leaves its Put
        // uncounted, and its retry appends nothing; spawn the append if that ever matters.
        let mutations = vec![mutation];
        let appended = self.append(&catalog, (collection, at), op_id, mutations, wait);
        let appended = appended.await?;
        if !appended.deduped {
            self.stats.record_ingest(puts);
        }
        Ok(Written {
            shard: collection.shards[at].shard_id,
            seq: appended.ack.first_seq + 1,
        })
    }

    /// Stores `document` under `pk`: a new Revision that supersedes the Current revision.
    /// Returns once it is in the Committed prefix.
    pub async fn put_document(
        &self,
        at: (&str, &str, &str),
        op_id: Option<Vec<u8>>,
        document: DocumentIn,
    ) -> Result<Written, ApiError> {
        let put = |codec: &Codec| Ok(RecordBody::Put(codec.put(at.2, document)?));
        self.write(at, op_id, put).await
    }

    /// Deletes the document of `pk`. Succeeds whether or not the key existed.
    pub async fn delete_document(
        &self,
        at: (&str, &str, &str),
        op_id: Option<Vec<u8>>,
    ) -> Result<Written, ApiError> {
        let delete = |_: &Codec| {
            check_pk(at.2)?;
            let pk = at.2.as_bytes().to_vec();
            Ok(RecordBody::DeleteById { pk })
        };
        self.write(at, op_id, delete).await
    }

    /// Stores the documents of a batch request's JSON `body`
    /// (`{"documents": [{"pk", "fields", "vectors"}]}`): one Batch per Shard the request
    /// touches, each atomic, all under the request's Op id. Everything that can be refused
    /// from the request alone is refused here, before any Shard is touched. After that the
    /// answer is each part's outcome, in Shard order: the request succeeded only if every
    /// part committed, and a retry with the same Op id appends the parts that did not.
    ///
    /// shortcut: the body is decoded on the caller's worker thread, tens of milliseconds at
    /// 16 MiB; move it under `spawn_blocking` if ingest measurements show it starves others.
    pub async fn put_documents(
        self: &Arc<Self>,
        (tenant, collection): (&str, &str),
        op_id: Option<Vec<u8>>,
        body: &[u8],
    ) -> Result<Vec<ShardPart>, ApiError> {
        let catalog = self.resolve(tenant, collection).await?;
        let collection = self.active(&catalog, tenant, collection)?;
        let codec = self.codec(collection)?;
        let (op_id, wait) = (client_op_id(op_id)?, self.server.ingest_wait);
        let puts = codec.batch(body, self.server.max_batch_documents);
        let puts = self.judged(collection, &codec, puts).await?;
        // Split by Shard, keeping the request's order within each.
        let mut parts = vec![(0, Vec::new()); collection.shards.len()];
        for put in puts {
            let (bytes, part) = &mut parts[collection.shard_of(&put.pk)];
            *bytes += put.record_bytes();
            part.push(RecordBody::Put(put));
        }
        if let Some((bytes, _)) = parts.iter().find(|(bytes, _)| *bytes > MAX_BATCH_BYTES) {
            return Err(ApiError::TooLarge(format!(
                "{bytes} encoded bytes for one Shard, over the limit of {MAX_BATCH_BYTES}"
            )));
        }
        // The parts are appended together, each at its Shard's Primary Replica; one that is
        // with its writer commits even if the client has gone, and its documents are counted
        // then: those of a part this request appended, not of one its Op id had already
        // committed.
        let c = Arc::new(collection.clone());
        let appends: Vec<_> = (parts.into_iter().enumerate())
            .filter(|(_, (_, part))| !part.is_empty())
            .map(|(at, (_, part))| {
                let (this, catalog, c) = (Arc::clone(self), Arc::clone(&catalog), Arc::clone(&c));
                let (op_id, documents) = (op_id.clone(), part.len());
                let append = async move {
                    let appended = this.append(&catalog, (&c, at), op_id, part, wait).await?;
                    if !appended.deduped {
                        this.stats.record_ingest(documents);
                    }
                    Ok(appended.ack)
                };
                (at, documents, tokio::spawn(append.in_current_span()))
            })
            .collect();
        let mut outcomes = Vec::with_capacity(appends.len());
        for (at, documents, append) in appends {
            let outcome = append.await;
            let outcome = outcome.unwrap_or_else(|e| Err(ApiError::Internal(e.to_string())));
            outcomes.push(ShardPart {
                shard: collection.shards[at].shard_id,
                documents,
                outcome,
            });
        }
        Ok(outcomes)
    }

    /// The Current revision of `pk`, with its vectors when asked, from the Primary Replica of
    /// its Shard. Reflects every acknowledged write of the key.
    pub async fn get_document(
        &self,
        (tenant, collection, pk): (&str, &str, &str),
        vectors: bool,
    ) -> Result<Document, ApiError> {
        let (start, catalog) = (Instant::now(), self.resolve(tenant, collection).await?);
        let collection = self.active(&catalog, tenant, collection)?;
        let at = collection.shard_of(pk.as_bytes());
        let (codec, key) = (self.codec(collection)?, pk.as_bytes().to_vec());
        let document = |r: Revision| codec.document(&r, vectors);
        let identity = collection.identity(at);
        if collection.shards[at].replicated() {
            let request = ShardRequest::Get {
                shard: identity,
                primary_term: 0,
                pk: key,
            };
            let revision = self.on_group(&catalog, (collection, at), request, start);
            let document = revision.await?.revision()?.map(document).transpose()?;
            return document.ok_or_else(|| ApiError::NotFound(format!("no document `{pk}`")));
        }
        let (to, primary_term) = self.primary(&catalog, collection, at)?;
        let document = match (to, self.remote()) {
            // Reads files and decodes a payload: blocking.
            (To::Here(shard), None) if !fenced(&shard, primary_term) => {
                let codec = Arc::clone(&codec);
                let read = tokio::task::spawn_blocking(move || {
                    let revision = shard_ops::get(&shard, &key)?;
                    revision.map(|r| codec.document(&r, vectors)).transpose()
                });
                let read = read.await.map_err(|e| ApiError::Internal(e.to_string()))?;
                read.map_err(|e| self.failed(collection, at, e))
            }
            (to, _) => {
                let request = ShardRequest::Get {
                    shard: identity,
                    primary_term,
                    pk: key,
                };
                let revision = self.served(&catalog, (collection, at), to, request, start);
                let revision = revision.await?;
                revision.revision()?.map(document).transpose()
            }
        };
        document?.ok_or_else(|| ApiError::NotFound(format!("no document `{pk}`")))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// thoth-ng-5eyq.104: a Shard whose retired mark does not read is held back as one given up.
    #[test]
    fn a_shard_whose_retired_mark_does_not_read_may_be_one_given_up() {
        assert!(may_be_retired(Err("a read error")));
        assert!(may_be_retired::<()>(Ok(true)) && !may_be_retired::<()>(Ok(false)));
    }

    /// A host that records, as it drops, whether the hosts' lock was free then.
    struct Host {
        hosts: std::sync::Weak<Mutex<HashMap<Uuid, Host>>>,
        dropped_unlocked: Arc<AtomicBool>,
    }

    impl Drop for Host {
        fn drop(&mut self) {
            if let Some(hosts) = self.hosts.upgrade() {
                let free = hosts.try_lock().is_ok();
                self.dropped_unlocked.store(free, Ordering::SeqCst);
            }
        }
    }

    /// The host a new one replaces drops once the hosts' lock is released: its last drop stops
    /// its Shards' workers, which may be building, and no request waits on that for a host.
    #[test]
    fn a_host_replaced_drops_once_the_hosts_lock_is_released() {
        let hosts = Arc::new(Mutex::new(HashMap::new()));
        let (id, unlocked) = (Uuid::from_u128(1), Arc::new(AtomicBool::new(false)));
        let host = || Host {
            hosts: Arc::downgrade(&hosts),
            dropped_unlocked: Arc::clone(&unlocked),
        };
        replace_host(&hosts, id, |_| Some(host()));
        replace_host(&hosts, id, |current| current.map(|_| host()));
        assert!(unlocked.load(Ordering::SeqCst));
    }

    /// What a pool's work ran on: the threads, and the most pieces under way at once.
    #[derive(Default)]
    struct Counted {
        under_way: AtomicUsize,
        most: AtomicUsize,
        threads: Mutex<HashSet<std::thread::ThreadId>>,
    }

    impl Counted {
        /// Counts a piece of work, which takes `took`.
        fn work(&self, took: Duration) {
            let now = self.under_way.fetch_add(1, Ordering::SeqCst) + 1;
            self.most.fetch_max(now, Ordering::SeqCst);
            lock(&self.threads).insert(std::thread::current().id());
            std::thread::sleep(took);
            self.under_way.fetch_sub(1, Ordering::SeqCst);
        }

        /// The threads the work ran on, and the most pieces under way at once.
        fn counts(&self) -> (usize, usize) {
            (lock(&self.threads).len(), self.most.load(Ordering::SeqCst))
        }
    }

    /// A replicated Shard's host whose close is counted: held while `held` is set, as on a
    /// stalled disk, and panicking if `panics`.
    struct Closing {
        counted: Arc<Counted>,
        held: Option<Arc<AtomicBool>>,
        panics: bool,
    }

    impl Drop for Closing {
        fn drop(&mut self) {
            while (self.held.as_ref()).is_some_and(|h| h.load(Ordering::SeqCst)) {
                std::thread::sleep(Duration::from_millis(5));
            }
            self.counted.work(Duration::from_millis(20));
            if self.panics {
                panic!("injected: a replicated Shard's close panics");
            }
        }
    }

    fn identity(shard_id: u32) -> ShardIdentity {
        ShardIdentity {
            tenant_id: 1,
            collection_id: 1,
            shard_id,
        }
    }

    /// thoth-ng-5eyq.26.13: a planned stop closes its replicated Shards on 16 threads at most,
    /// however many there are, and sends each identity back once, one whose close panics too;
    /// one held, as on a stalled disk, holds up neither the stop nor the other closes. Fails with
    /// a thread for each Shard.
    #[test]
    fn a_planned_stop_closes_its_replicated_shards_on_a_bounded_number_of_threads() {
        let (counted, held) = (
            Arc::new(Counted::default()),
            Arc::new(AtomicBool::new(true)),
        );
        let host = |held: Option<&Arc<AtomicBool>>, panics| Closing {
            counted: Arc::clone(&counted),
            held: held.cloned(),
            panics,
        };
        let (tx, closed) = std::sync::mpsc::channel();
        let workers = close_workers(tx);
        workers(identity(0), host(Some(&held), false));
        let n = 2 * STOP_WORKERS as u32 + 1;
        for shard_id in 1..=n {
            workers(identity(shard_id), host(None, shard_id == 1));
        }
        drop(workers);
        let mut seen = BTreeSet::new();
        for _ in 1..=n {
            let identity = closed.recv_timeout(Duration::from_secs(60)).unwrap();
            assert!(seen.insert(identity.shard_id), "{identity:?} sent twice");
        }
        assert_eq!(seen, (1..=n).collect());
        held.store(false, Ordering::SeqCst);
        let last = closed.recv_timeout(Duration::from_secs(60));
        assert_eq!(last.unwrap(), identity(0));
        let (threads, most) = counted.counts();
        assert!(
            threads <= STOP_WORKERS && most <= STOP_WORKERS,
            "{threads} threads, {most} closes at once"
        );
    }

    /// thoth-ng-5eyq.26.13: a planned stop stops its Replicas on 16 threads at most, however
    /// many there are, and one slow to stop holds up only its own thread, never the stops behind
    /// it (thoth-ng-5eyq.52). Fails with a thread for each Replica.
    #[test]
    fn a_planned_stop_stops_its_replicas_on_a_bounded_number_of_threads_one_slow_holding_up_no_other(
    ) {
        let counted = Counted::default();
        let (slow, fast) = (Mutex::new(None), Mutex::new(Vec::new()));
        let n = 2 * STOP_WORKERS + 1;
        on_workers((0..n).collect(), |i| match i {
            0 => {
                counted.work(Duration::from_secs(1));
                *lock(&slow) = Some(Instant::now());
            }
            _ => {
                counted.work(Duration::from_millis(20));
                lock(&fast).push(Instant::now());
            }
        });
        let slow = slow.into_inner().unwrap().expect("the slow one stopped");
        let fast = fast.into_inner().unwrap();
        assert_eq!(fast.len(), n - 1);
        let behind = fast.iter().filter(|at| **at > slow).count();
        assert_eq!(behind, 0, "stops ended after the slow one");
        let (threads, most) = counted.counts();
        assert!(
            threads <= STOP_WORKERS && most <= STOP_WORKERS,
            "{threads} threads, {most} stops at once"
        );
    }

    /// A Server alone whose request deadline is `deadline`, made without a reconcile thread.
    fn alone(dir: &std::path::Path, deadline: Duration) -> Arc<Coordinator> {
        let mut config = Config::default();
        config.server.data_dir = dir.to_owned();
        config.server.request_deadline = deadline;
        // The test calls the coordinator directly, so no key is ever presented.
        for (file, name) in [
            (&mut config.server.management_key_file, "management.keys"),
            (&mut config.server.document_key_file, "document.keys"),
        ] {
            *file = dir.join(name);
            std::fs::write(&*file, "").unwrap();
        }
        config.validate().unwrap();
        let fs = Arc::new(thoth_engine::fs::RealFs);
        Arc::new(Coordinator::open(fs, &config).unwrap())
    }

    fn from<T: serde::de::DeserializeOwned>(value: serde_json::Value) -> T {
        serde_json::from_value(value).unwrap()
    }

    /// thoth-ng-5eyq.26.13: a create, an alter and a drop sent through a Node while `changes`
    /// is held past their deadline, as behind other changes made there whose commits are late,
    /// are each answered 503 within it, and none is made once `changes` is free, where each
    /// waited for `changes` past its deadline, answered 504, and was made after. Fails with a
    /// wait for `changes` the deadline does not bound.
    #[test]
    fn a_change_queued_behind_others_past_its_deadline_is_answered_503_within_it_and_not_made() {
        let dir = tempfile::tempdir().unwrap();
        let deadline = Duration::from_secs(2);
        let c = alone(dir.path(), deadline);
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        let notes = from(serde_json::json!({ "name": "notes" }));
        rt.block_on(c.create_collection("default", notes)).unwrap();
        let version = c.catalog().version;
        let held = lock(&c.changes);
        let (sent, answers) = std::sync::mpsc::channel();
        for what in ["create", "alter", "drop"] {
            let (c, sent) = (Arc::clone(&c), sent.clone());
            std::thread::spawn(move || {
                let rt = tokio::runtime::Builder::new_current_thread()
                    .enable_all()
                    .build()
                    .unwrap();
                let start = Instant::now();
                let answer = rt.block_on(async {
                    match what {
                        "create" => {
                            let decl = from(serde_json::json!({ "name": "other" }));
                            c.create_collection("default", decl).await.map(drop)
                        }
                        "alter" => {
                            let body = serde_json::json!({ "body": { "text": {} } });
                            let alter = from(serde_json::json!({ "put_fields": body }));
                            c.alter_collection("default", "notes", alter)
                                .await
                                .map(drop)
                        }
                        _ => c.drop_collection("default", "notes").await.map(drop),
                    }
                });
                let _ = sent.send((what, answer, start.elapsed()));
            });
        }
        for _ in 0..3 {
            let answered = answers.recv_timeout(deadline + Duration::from_secs(3));
            let (what, answer, took) = answered.expect("a change answered within its deadline");
            assert!(
                matches!(answer, Err(ApiError::ClusterUnavailable(_))),
                "{what}: {answer:?}"
            );
            assert!(took < deadline + Duration::from_secs(1), "{what}: {took:?}");
        }
        drop(held);
        let catalog = c.catalog();
        assert_eq!(catalog.version, version);
        assert!(catalog.collection(1, "other").is_none());
        let notes = catalog.collection(1, "notes").unwrap();
        assert_eq!(notes.state, CollectionState::Active);
        assert!(!notes.fields.contains_key("body"));
    }

    /// thoth-ng-5eyq.26.13: a change that takes `changes` too near its deadline to commit is
    /// answered 503 with nothing proposed, where its commit was polled once and could be made
    /// all the same. Fails with the commit proposed whatever the time left.
    #[test]
    fn a_change_too_near_its_deadline_to_commit_is_answered_503_and_not_made() {
        let dir = tempfile::tempdir().unwrap();
        let c = alone(dir.path(), Duration::from_secs(2));
        let version = c.catalog().version;
        let near = Instant::now() + COMMIT_AT_LEAST / 2;
        let created = c.create(
            "default",
            from(serde_json::json!({ "name": "notes" })),
            near,
        );
        assert!(
            matches!(created, Err(ApiError::ClusterUnavailable(_))),
            "{created:?}"
        );
        assert_eq!(c.catalog().version, version);
        assert!(c.catalog().collection(1, "notes").is_none());
    }
}

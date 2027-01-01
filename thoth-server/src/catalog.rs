//! The catalog: the versioned record of the cluster's Nodes and of which Collections exist,
//! with their ids, state, Shards, hash ranges and Placement, declared fields, field dictionary
//! and Index definitions.
//!
//! Every change is one entry of the Catalog's Raft log (`raft.rs`, clustering design section
//! 5.2), checked when it is applied, and the Catalog version is the count of changes applied.
//! A Server is a Node, which starts as a cluster of one whose only voter it is, and may then
//! join another Node's cluster (`join.rs`). Requests read the applied Catalog, an in-memory
//! snapshot; a change is committed by its write to the log, and returns once applied. Each Node
//! reconciles what the Catalog places on it after the changes it applies
//! ([`CatalogStore::watch_applied`]), and reports the version it reconciled to, which the other
//! Nodes ask for ([`CatalogStore::unreconciled`]).
//!
//! The data directory holds the Node's id (`node-id`), the Raft log (`raft-log`) and its
//! snapshot (`raft-snapshot`), and while a join is under way its mark (`join`), each written
//! whole through the engine's [`Fs`]: to a `.tmp`, synced, renamed into place, directory
//! synced; and how far that log is committed (`raft-committed`), renamed into place too but
//! synced by nothing. A data directory of before, whose catalog was `catalog-{version:06}`
//! files, is converted at its first start ([`convert`]). When no majority of voters can return,
//! a recovery makes one surviving Node the only voter (`recover.rs`).
pub(crate) mod join;
mod recover;

pub use recover::{Recovery, Unavailable};

use crate::config::RaiseClusterLevel;
use crate::file_copy::{self, Offers};
use crate::raft::{self, Applied, LogStore, Network, Raft, Runtime, StateMachine};
use crate::transport::{self, Faults, InMemoryNetwork};
use openraft::async_runtime::WatchReceiver;
use openraft::SnapshotPolicy;
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, BTreeSet};
use std::fmt::Display;
use std::future::Future;
use std::hash::{BuildHasher, RandomState};
use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::mpsc::{sync_channel, Receiver, SyncSender};
use std::sync::{Arc, Mutex, OnceLock};
use std::time::{Duration, Instant};
use thoth_engine::fs::{Fs, FsError};
use thoth_engine::log::ShardIdentity;
use thoth_engine::search::{AnalyzerConfig, IndexDefinition, IndexKind};
use thoth_format::limits::MAX_FIELD_IDS;
use thoth_replication::group::INCARNATION_SHIFT;
use uuid::Uuid;

/// The version of the catalog the Server serves (gauge).
pub const CATALOG_VERSION: &str = "thoth_catalog_version";
/// Collections in the state `dropping` (gauge).
pub const COLLECTIONS_DROPPING: &str = "thoth_collections_dropping";
/// The voters the Leader has had no answer from ([`raft::DOWN_AFTER`]), on the Leader; 0 on
/// every other Node (gauge).
pub const VOTERS_DOWN: &str = "thoth_cluster_voters_down";

/// Sets the gauges read from the catalog the Server serves.
pub(crate) fn publish(catalog: &Catalog) {
    metrics::gauge!(CATALOG_VERSION).set(catalog.version as f64);
    let dropping = (catalog.collections.iter()).filter(|c| c.state == CollectionState::Dropping);
    metrics::gauge!(COLLECTIONS_DROPPING).set(dropping.count() as f64);
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Catalog {
    /// The count of changes applied.
    pub version: u64,
    /// The cluster's Nodes, by id. A catalog file of before has none: its Node is recorded when
    /// the converted directory's Raft group is initialized.
    #[serde(default)]
    pub nodes: BTreeMap<Uuid, NodeRecord>,
    /// How many Nodes vote at most: 1, 3 or 5 (clustering design section 13).
    #[serde(default = "voter_count")]
    pub voter_count: usize,
    /// The Nodes that left the cluster, by id: removed, or lost for good. Each is refused if it
    /// asks to join again; it comes back only on an empty data directory, as a new Node.
    #[serde(default)]
    pub removed: BTreeSet<Uuid>,
    /// The pairs of releases between whose Nodes a Move is allowed, each in sorted order, so a
    /// pair is unordered ([`Change::AllowMovesBetween`]): a later release allows a pair once it
    /// knows its Moves with the other release are safe. Empty, Nodes of different releases
    /// never move a Shard between them (clustering design section 13.5).
    #[serde(default)]
    pub moves_between: BTreeSet<[String; 2]>,
    /// The cluster level: the earliest release every Node runs, as the Nodes recorded theirs
    /// when the Leader last raised it ([`Change::RaiseLevel`]). Never lowered. `None` until
    /// every Node runs a release that has one ([`Level::FIRST`]), as in a Catalog of v0.0.2,
    /// which holds none. Read through [`Catalog::at_least`] before anything an earlier release
    /// cannot read is proposed, set or sent (clustering design section 13.5).
    #[serde(default)]
    pub level: Option<Level>,
    /// The heartbeat of every Shard's Replication group, in milliseconds (1 to 60,000), which
    /// each Node builds its groups from ([`Catalog::timing`]): recorded by the Node that starts
    /// the cluster, from its `server.replication_heartbeat`, and changed by an operator
    /// ([`Change::ReplicationHeartbeat`]). `None` in a Catalog of before, or of a cluster started
    /// below [`Level::HEARTBEAT`]: each Node then runs its own setting. Not written while `None`,
    /// so such a Catalog encodes as before.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub replication_heartbeat_ms: Option<u64>,
    /// By Node, the timing its Replication groups run with, as it committed it before the first
    /// started ([`Change::HeartbeatInUse`]), every two safe together ([`Timing::safe_with`]): a
    /// Node keeps it until it restarts, and takes it out as it leaves the cluster. Not written
    /// while empty.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub heartbeats_in_use: BTreeMap<Uuid, Timing>,
    pub collections: Vec<Collection>,
}

/// The timing of a Node's Replication groups, in milliseconds: their heartbeat, and the value
/// their election timeouts (3 to 4 times it), openraft's lease (4 times) and the step-down margin
/// (12 times) are reckoned from. The Catalog's value for both, once a change of it is taken up
/// on every Node; the shorter and the longer of two while one rolls out ([`Catalog::timing`]).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct Timing {
    pub heartbeat_ms: u64,
    pub election_ms: u64,
}

impl Timing {
    /// `ms` for both.
    pub fn of(ms: u64) -> Self {
        Self {
            heartbeat_ms: ms,
            election_ms: ms,
        }
    }

    /// Whether a Node running this timing and one running `other` never miss each other's
    /// heartbeats: each beats no slower than the value the other's election timeouts are
    /// reckoned from (a third of its shortest), so no Replica of either elects needlessly.
    pub fn safe_with(self, other: Timing) -> bool {
        self.heartbeat_ms <= other.election_ms && other.heartbeat_ms <= self.election_ms
    }

    /// The shorter heartbeat and the longer election value of the two: safe with whatever is
    /// safe with either.
    pub fn hull(self, other: Timing) -> Timing {
        Timing {
            heartbeat_ms: self.heartbeat_ms.min(other.heartbeat_ms),
            election_ms: self.election_ms.max(other.election_ms),
        }
    }
}

/// The longest heartbeat a Replication group may have, in milliseconds, as
/// `server.replication_heartbeat`'s; the shortest is 1.
pub const MAX_HEARTBEAT_MS: u64 = 60_000;

/// A release as the cluster level orders it: its `major.minor.patch`, and nothing after. So
/// `0.0.3-dev` and `0.0.3` are one level, above `0.0.2` and below `0.0.4-dev`: the builds of a
/// version, before its tag and after, make one cluster (clustering design section 13.5). A
/// triple, which never changes shape.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
pub struct Level(pub u64, pub u64, pub u64);

impl Level {
    /// The first level: 0.0.3, the release that adds the cluster level. A Node of an earlier
    /// release reads neither the level nor the change that raises it, so none is below it.
    pub const FIRST: Level = Level(0, 0, 3);

    /// 0.0.4, the release that records the Replication groups' heartbeat in the Catalog
    /// ([`Catalog::replication_heartbeat_ms`]).
    pub const HEARTBEAT: Level = Level(0, 0, 4);

    /// 0.0.4, the release that adds replicated Collections: a create of more than one Data
    /// Replica or of Search-only Replicas ([`Catalog::refuses_replicated`]), the changes of such
    /// a Collection (its Codebooks, [`Change::SearchOnlyLost`], [`Change::SearchOnlyRemoved`],
    /// [`Change::ReplaceDataReplica`], [`Change::ReplacementEmpty`],
    /// [`Change::DataReplicaReplaced`], [`Change::GroupStartedAnew`],
    /// [`Change::GroupStarted`], [`Change::DataReplicaPlaced`]),
    /// and what Nodes send each other for it: the Replication groups' messages
    /// (`groups::GroupCall`), the refusals `NotPrimaryReplica` and `NotEligible`, and a search's
    /// `stale`, `confirmed` and `failover`. The same release as [`Level::HEARTBEAT`], named apart
    /// for what it gates.
    pub const REPLICATION: Level = Level(0, 0, 4);

    /// 0.0.4, the release that records what the call that made a change had read: in an alter, its
    /// Collection's version ([`Change::Alter`]); in the reset of a Shard of one Replica, its
    /// Primary term ([`Change::ResetShard`]). A Node of an earlier release would pass over it and
    /// apply the change the others refuse.
    pub const READ: Level = Level(0, 0, 4);

    /// The level of `release`, a version as `thoth-server`'s ([`RELEASE`]); `None` for one that
    /// is not `major.minor.patch` with an optional `-` or `+` suffix, which is then below every
    /// level, as a release not recorded is.
    pub fn of(release: &str) -> Option<Level> {
        let numbers = release.split(['-', '+']).next()?;
        let mut parts = numbers.split('.').map(|part| part.parse::<u64>().ok());
        let level = Level(parts.next()??, parts.next()??, parts.next()??);
        parts.next().is_none().then_some(level)
    }
}

impl Display for Level {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}.{}.{}", self.0, self.1, self.2)
    }
}

/// The voter count of a cluster no operator set one for.
pub const VOTER_COUNT: usize = 3;

/// The voter counts an operator may set.
pub const VOTER_COUNTS: [usize; 3] = [1, 3, 5];

fn voter_count() -> usize {
    VOTER_COUNT
}

impl Default for Catalog {
    fn default() -> Self {
        Self {
            version: 0,
            nodes: BTreeMap::new(),
            voter_count: VOTER_COUNT,
            removed: BTreeSet::new(),
            moves_between: BTreeSet::new(),
            level: None,
            replication_heartbeat_ms: None,
            heartbeats_in_use: BTreeMap::new(),
            collections: Vec::new(),
        }
    }
}

/// Where a Node is reached, as its configuration gives it.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct NodeAddr {
    /// Its API listener.
    #[serde(default)]
    pub api: Option<SocketAddr>,
    /// Where clients reach its API, its `server.api_address`; `None` when it sets none.
    #[serde(default)]
    pub api_address: Option<String>,
    /// Where the other Nodes reach it: its name on the network between Nodes.
    #[serde(default)]
    pub cluster: Option<String>,
    /// The release it runs, `thoth-server`'s version, recorded as its addresses are: when it
    /// starts its cluster or joins one, and at a start that finds it changed, as on an upgrade.
    /// A later release reads it before it sends what an earlier one cannot read (clustering
    /// design section 13.5). `None` for a Node recorded before it.
    #[serde(default)]
    pub release: Option<String>,
}

/// The release this Node runs, as [`NodeAddr::release`] records it.
pub const RELEASE: &str = env!("CARGO_PKG_VERSION");

/// A Node as the Catalog records it.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct NodeRecord {
    pub addr: NodeAddr,
    pub state: NodeState,
    /// Whether its agreement counts when the Catalog changes.
    pub voter: bool,
    /// The Catalog version that added it: the Nodes' join order.
    #[serde(default)]
    pub joined: u64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum NodeState {
    Active,
    /// Marked by an operator: no create places a Shard on it, and it may be removed once no
    /// Placement names it.
    Draining,
}

/// A change to the Catalog: one entry of its Raft log, checked against the Catalog it is
/// applied to.
///
/// **Adding a variant**, or a field whose loss changes what a Node does: a Node of an earlier
/// release cannot read it, receives no entry after it, and does not start while its `raft-log`
/// holds it (clustering design section 13.5). So propose it only once every Node runs the
/// release that adds it, which the cluster level says: name that release as a [`Level`], and
/// refuse the call that would propose the change unless [`Catalog::at_least`] holds for it, as
/// `if !catalog.at_least(Level(0, 0, 3)) { refuse }`. The same check comes before a new variant
/// of anything else Nodes send each other or store. Every Node must still apply the variant
/// alike, and its encoding joins its release's directory of fixtures (`compat.rs`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum Change {
    /// A new Collection, its version, field ids and Placement set when applied. Refused if its
    /// Tenant holds one of that name, or `max_collections` active ones: the limit of the Node
    /// that proposed it, so every Node applying it refuses alike; and, replicated, below
    /// [`Level::REPLICATION`].
    Create {
        collection: Collection,
        max_collections: u32,
    },
    /// An active Collection's declared fields and the names dropped from it, in place of those it
    /// has. `read` is the version of the Collection they were made from: refused if it changed
    /// since, as the change made meanwhile would be undone (thoth-ng-5eyq.105). Not set below
    /// [`Level::READ`], nor by a release before it, and then not checked.
    Alter {
        id: Uuid,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        read: Option<u64>,
        fields: BTreeMap<String, FieldDecl>,
        dropped_fields: BTreeSet<String>,
    },
    /// An active Collection becomes `dropping`; placed on no Node of the cluster (on lost Nodes
    /// only), it leaves the Catalog at once.
    Drop(Uuid),
    /// A `dropping` Collection whose drop finished leaves the Catalog. Logged by a Server of
    /// before, which dropped every Replica itself; a Node now reports [`Change::Dropped`].
    Remove(Uuid),
    /// The Node `node` removed its Replicas of the `dropping` Collection `id`, or is lost and the
    /// Leader reports it for that Node, which removes them if it returns: it leaves the
    /// Placement, In-sync set and Primary Replica of each of its Shards, and the Collection
    /// leaves the Catalog once no Placement of it names a Node of the cluster.
    Dropped { id: Uuid, node: Uuid },
    /// Records the field dictionary of an active Collection created before the Catalog held
    /// them: its Node's local copy, `names[id]` being field `id`'s name. Refused for a
    /// Collection that has one.
    FieldDictionary { id: Uuid, names: Vec<String> },
    /// The cluster's voter count, one of [`VOTER_COUNTS`]; the Leader then seats the voters it
    /// allows ([`Catalog::voters`]). The count it is already makes no version.
    VoterCount(usize),
    /// Marks a Node draining, or takes the mark away. Refused for a Node not in the cluster.
    Drain { node: Uuid, draining: bool },
    /// The Node `node` holds `definitions` of the active Collection `id` `Active` on every
    /// Replica it holds. A declared definition every Node in an In-sync set has reported is
    /// active for the Collection from this change on, its predecessor of the same field and
    /// kind no longer (clustering design section 7.2). Refused when it reports nothing new.
    IndexesActive {
        id: Uuid,
        node: Uuid,
        definitions: BTreeSet<u64>,
    },
    /// Starts a Move of Shard `shard` of the active Collection `id` from its Primary Replica to
    /// Node `destination` (clustering design section 8): the destination joins the Shard's
    /// Placement, catching up, and the Shard lists the Move, its id the version this change
    /// makes. Refused for a destination out of the cluster, draining or holding a Replica of the
    /// Shard, for a Shard with no Primary Replica or moving already, and between Nodes whose
    /// releases do not allow it ([`Catalog::refuses_move`], clustering design section 13.5).
    ///
    /// Of a replicated Shard, `source` names the Node whose Replica it replaces (replication
    /// design section 9, "Placement, Moves and Collection-wide gates"): a Data Replica's is
    /// replaced as a drained one is ([`ShardRange::replacements`]), the Move listed beside it, at
    /// its bootstrap until the destination holds no state of the Shard
    /// ([`Change::ReplacementEmpty`]), at its catch-up at once where the destination holds the
    /// Shard's Search-only Replica, promoted in place, which the Catalog then places no more; a
    /// Search-only Replica's is placed on the destination under a new Replica incarnation, the
    /// source's kept until its group's Primary Replica takes it out ([`Change::SearchOnlyRemoved`]).
    /// Refused below [`Level::REPLICATION`]; without `source`; for a source holding no Replica of
    /// the Shard; for a destination holding a Data Replica of it, or its Search-only Replica for
    /// a Search-only source; and while the Shard lists a Move or a replacement. Never set for a
    /// Shard of one Replica, which refuses it: its source is its Primary Replica.
    StartMove {
        id: Uuid,
        shard: u32,
        destination: Uuid,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        source: Option<Uuid>,
    },
    /// The Codebook version the Replicas of the active Collection `id` install for its vector
    /// definition `definition`, proposed by the Node that trained it (clustering design section
    /// 7.3). Refused unless that Node trains the Collection's Codebooks ([`Catalog::trainer`]),
    /// or, for a first version, holds the Primary Replica of one of its Shards, or a Data
    /// Replica of a replicated one (a stand-in, [`Catalog::stand_in`]), the definition is a
    /// declared vector definition, and the version advances the one named; and for a replicated
    /// Collection below [`Level::REPLICATION`].
    Codebook {
        id: Uuid,
        definition: u64,
        codebook: CodebookVersion,
    },
    /// The destination of Move `move_id` of Shard `shard` of the active Collection `id` holds
    /// the Shard copied: the Move goes on from its bootstrap to its catch-up, and the
    /// destination opens its Replica. Refused for a Move not listed, or past its bootstrap.
    MoveBootstrapped { id: Uuid, shard: u32, move_id: u64 },
    /// Move `move_id` of Shard `shard` of the active Collection `id` hands over: its destination
    /// is the Shard's Primary Replica under the next Primary term, and its In-sync set alone. Its
    /// source keeps its Replica, serving nothing, until the retire. Refused for a Move not
    /// listed, or not at its catch-up. Of a replicated Shard's Data Replica, proposed by its
    /// group's Primary Replica once the destination caught up: the Move only finishes from then
    /// on, its group making the destination a Data Replica in the source's place next; refused
    /// below [`Level::REPLICATION`], and unless the destination is placed.
    MoveHandedOver { id: Uuid, shard: u32, move_id: u64 },
    /// Move `move_id` of Shard `shard` of the active Collection `id` retires its source: the
    /// source leaves the Shard's Placement, whose Node then removes its Replica, and the Move
    /// ends. Refused for a Move not listed, or not handed over.
    MoveRetired { id: Uuid, shard: u32, move_id: u64 },
    /// Move `move_id` of Shard `shard` of the active Collection `id` is abandoned, by an operator
    /// or for making no progress (clustering design section 8): its destination leaves the
    /// Placement, whose Node then removes what it copied, and the source is the Primary Replica
    /// again, at its catch-up under a Primary term two above, past the one its hand-over may
    /// have taken. Refused for a Move not listed, or handed over, which only finishes. Of a
    /// replicated Shard, by an operator, or by its group's Primary Replica once the destination
    /// drains or leaves the cluster: the destination leaves the Placement, and the source's
    /// replacement, if any, ends; no Primary term changes. Refused below [`Level::REPLICATION`].
    AbortMove { id: Uuid, shard: u32, move_id: u64 },
    /// Move `move_id` of Shard `shard` of the active Collection `id`, at its catch-up, its source
    /// lost, has its destination's copy promoted, by an operator (clustering design section
    /// 13.3): the destination is the Primary Replica and the In-sync set alone under a Primary
    /// term two above, past the one its source may have taken at a fence and its destination at
    /// a promotion; the source leaves the Placement, whose Node removes its Replica if it
    /// returns, and the Move ends. Lossy: what the source wrote past the destination's log is
    /// gone. Refused for a Move not listed, or not at its catch-up.
    PromoteMove { id: Uuid, shard: u32, move_id: u64 },
    /// Shard `shard` of the active Collection `id`, its Replicas lost with their Nodes, is reset
    /// onto Node `node` by an operator (clustering design section 13): that Node alone is its
    /// Placement, Primary Replica and In-sync set, under the next Primary term, and opens it
    /// empty; the Shard records the version as its reset ([`ShardRange::reset`]). Lossy: every
    /// document the Shard held is gone. Refused for a Node not in the cluster, draining or placed
    /// already, and for a Shard with a Move listed. `read` is the Primary term of the Shard whose
    /// Placement the call found lost: refused if it took another since, as a Move, a promotion and
    /// another reset each do, and it may live where that placed it (thoth-ng-5eyq.106). Not set
    /// below [`Level::READ`], nor by a release before it, and then not checked; at that level,
    /// refused: the Node that made it had yet to apply the raise, so may be behind a Move too.
    ResetShard {
        id: Uuid,
        shard: u32,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        read: Option<u64>,
        node: Uuid,
    },
    /// Moves are allowed between Nodes of the two `releases` ([`Catalog::moves_between`]),
    /// proposed by a later release that knows its Moves with the other are safe (clustering
    /// design section 13.5). An allowance held already makes no version. Refused for a release
    /// that is empty, or the same twice.
    AllowMovesBetween { releases: [String; 2] },
    /// Raises the cluster level to `level` ([`Catalog::level`]), proposed by the Leader, by
    /// itself unless `server.raise_cluster_level` is `manual`, or at an operator's call
    /// (`POST /cluster/level`), once every Node records a release at or above it
    /// ([`Catalog::level_due`]): new in 0.0.3, so never proposed while a Node of an earlier
    /// release would have to read it. A level at or below the one held makes no version, so
    /// the level never goes down. Refused, changing nothing, while a Node records an earlier
    /// release, or none: one recorded since the Leader read its Catalog. The one a Node makes
    /// as it starts its cluster, at version 0, makes no version either: a new Server's Catalog
    /// stays at version 0.
    RaiseLevel { level: Level },
    /// The Node `node` lost the state of its Search-only Replica `replica` of Shard `shard` of
    /// the active Collection `id`: the Replica is placed there anew, under the Replica
    /// incarnation this change gives it ([`incarnation`]), and rebuilt from its Replication
    /// group, whose Primary Replica takes the incarnation lost out of its Membership. Refused
    /// unless the Shard places a Search-only Replica on that Node under `replica`, and below
    /// [`Level::REPLICATION`].
    SearchOnlyLost {
        id: Uuid,
        shard: u32,
        node: Uuid,
        replica: Uuid,
    },
    /// The Primary Replica of Shard `shard` of the active Collection `id` took the Search-only
    /// Replica `replica` of Node `node` out of its Replication group's Membership, and the change
    /// committed: the Replica leaves the Shard's Placement, and its Node reclaims its state once
    /// its group's committed Membership no longer holds it either (replication design section 9,
    /// "Intent in the Catalog, Membership in the Replication group"). A Move from or to that
    /// Replica ends. Refused unless the Shard places that Replica there and the Node drains, is
    /// out of the cluster, or is the source or the destination of the Search-only Replica's Move
    /// the Shard lists; and below [`Level::REPLICATION`].
    SearchOnlyRemoved {
        id: Uuid,
        shard: u32,
        node: Uuid,
        replica: Uuid,
    },
    /// The heartbeat of every Shard's Replication group becomes `ms` milliseconds
    /// ([`Catalog::replication_heartbeat_ms`]), taken up by each Node at its next restart:
    /// recorded by the Node that starts its cluster, which it leaves at version 0, or set by an
    /// operator (`PUT /cluster/replication-heartbeat`). The value held makes no version. Refused
    /// outside 1 to [`MAX_HEARTBEAT_MS`], and below [`Level::HEARTBEAT`].
    ReplicationHeartbeat { ms: u64 },
    /// The Node `node`'s Replication groups run with `timing` ([`Catalog::heartbeats_in_use`]),
    /// committed before the first starts (`groups::decide`), or reported after. The timing
    /// recorded makes no version, nor does one a Node alone at version 0 reports. Refused for a
    /// Node not in the cluster, below [`Level::HEARTBEAT`], for values outside 1 to
    /// [`MAX_HEARTBEAT_MS`] or a heartbeat longer than the election value, and where it is not
    /// safe with another Node's timing ([`Timing::safe_with`]).
    HeartbeatInUse { node: Uuid, timing: Timing },
    /// The Data Replica of Shard `shard` of the active Collection `id` on Node `node`, which
    /// drains or left the cluster, is to be replaced, as its group's Primary Replica proposes:
    /// the Shard lists the Node replacing it ([`ShardRange::replacements`]), chosen here alike on
    /// every Node, of the Nodes not draining: one holding no Replica of the Shard, the fewest
    /// Replicas first, the lowest id breaking ties; else one holding a Search-only Replica of
    /// it, promoted in place: no longer a Search-only Replica, it stays in the Placement. Another
    /// joins the Placement only once it holds no state of the Shard ([`Change::ReplacementEmpty`]).
    /// Proposed again once the Node replacing it drains or leaves the cluster before the change of
    /// the Membership: it leaves the Placement, and another is chosen; a Move handed over to it
    /// ends so too. `supersedes` is the Node the proposer read as replacing it, none for a first
    /// proposal. Refused below [`Level::REPLICATION`]; unless `node` holds a Data Replica of the
    /// Shard and drains, left the cluster, or is the source of a Move handed over that the Shard
    /// lists to `supersedes`; unless the Shard still lists
    /// `supersedes` as replacing it, so a proposal read from an earlier Catalog never chooses
    /// another in place of a Node chosen since; while another of its Data Replicas, or this one
    /// by a Node not draining, is being replaced; and when no Node can replace it.
    ReplaceDataReplica {
        id: Uuid,
        shard: u32,
        node: Uuid,
        supersedes: Option<Uuid>,
    },
    /// The Node `node`, replacing a Data Replica of Shard `shard` of the active Collection `id`,
    /// holds no state of that Shard: it joins the Placement, opens its Replica empty under its
    /// own id, and its group's Primary Replica adds it. Committed by that Node, once any state of
    /// the Shard it held is reclaimed. Refused below [`Level::REPLICATION`], and unless the Shard
    /// lists it as replacing a Data Replica, not placed yet.
    ReplacementEmpty { id: Uuid, shard: u32, node: Uuid },
    /// The Primary Replica of Shard `shard` of the active Collection `id` made `by` a Data Replica
    /// in place of `node` by one change of its group's Membership, and the change committed:
    /// `by` is one of the Shard's Data Replicas in place of `node`, which leaves the Placement,
    /// its Node reclaiming its state once the committed Membership no longer holds it either.
    /// `by` is placed, if it was not: a Primary Replica adds only a Node placed, but a recovery of
    /// the Catalog may lose the change that placed it, and the group's committed Membership is
    /// what the Catalog follows. A Move from `node` to `by` ends. Refused below
    /// [`Level::REPLICATION`], and unless the Shard lists `by` as replacing `node`.
    DataReplicaReplaced {
        id: Uuid,
        shard: u32,
        node: Uuid,
        by: Uuid,
    },
    /// The Replica `replica` (its id in its Replication group: its Node's for a Data Replica, its
    /// Replica incarnation for a Search-only Replica) of Shard `shard` of the active replicated
    /// Collection `id` holds `definitions` `Active` in its Replica generation `generation`; with
    /// `primary_term`, it is the Shard's Primary Replica at that Raft term, as its lease confirmed
    /// before its Node proposed it ([`ShardRange::indexed`], [`ShardRange::reported_primary`]). A
    /// pending definition every Shard's Primary Replica and enough of its placed Replicas report
    /// is active from this change on ([`Collection::activation_minimum`], replication design
    /// section 9, "Schema activation"). Refused below [`Level::REPLICATION`]; for a Collection or
    /// Shard without a Replication group; for a Replica the Shard does not place; for a Replica
    /// generation older than the one recorded for that Replica; for `primary_term` from a
    /// Search-only Replica, or lower than the one recorded, or equal to it from another Replica;
    /// and when it reports nothing new.
    ShardIndexesActive {
        id: Uuid,
        shard: u32,
        replica: Uuid,
        generation: u64,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        primary_term: Option<u64>,
        definitions: BTreeSet<u64>,
    },
    /// Shard `shard` of the active Collection `id`, holding fewer Search-only Replicas on Nodes in
    /// the cluster and not draining than its Collection asks, is placed one anew, as its group's
    /// Primary Replica proposes: on the first of the fewest Nodes not draining that hold no
    /// Replica of it, by id, as a create places one ([`Catalog::search_only_free`]), under the
    /// Replica incarnation this change gives it. A drained or lost Node's is so placed first,
    /// then taken out once the new one caught up ([`Change::SearchOnlyRemoved`]). Refused below
    /// [`Level::REPLICATION`]; while the Shard lists a Move or replaces a Data Replica, so a
    /// Search-only Replica promoted in place is placed anew only once its promotion is reported;
    /// and when it holds as many as asked, or no Node is free.
    SearchOnlyPlaced { id: Uuid, shard: u32 },
    /// The Node `node` lost the state of its Replica of Shard `shard` of the active Collection
    /// `id`, a Data Replica or the Replica of a Node replacing one, under its Node's id
    /// (replication design section 9, "A Replica that cannot open"): it leaves the Placement, and
    /// its Node reclaims what is left of its state once its group's committed Membership no
    /// longer holds it, then reports it holds none ([`Change::ReplacementEmpty`]) and opens it
    /// empty, sent a Shard snapshot. A Data Replica stays one of the Shard's Data Replicas,
    /// listed as replacing itself ([`ShardRange::replacements`]): its group's Primary Replica
    /// takes it out of its Membership first, as a Data Replica lost costs no tolerance, adds it
    /// back as a new member once it is placed again, then makes it a Data Replica again
    /// ([`Change::DataReplicaReplaced`], of itself). Refused below [`Level::REPLICATION`]; unless
    /// the Shard places a Replica on that Node under its id; for a Data Replica, while the Shard
    /// lists a Move or replaces another of its Data Replicas, and where fewer than three Data
    /// Replicas leave the others no majority without it.
    DataReplicaLost { id: Uuid, shard: u32, node: Uuid },
    /// The Replication group of Shard `shard` of the active Collection `id`, which lost a majority
    /// of its Data Replicas for good, starts anew under Shard incarnation `shard_incarnation`, by
    /// an operator (replication design section 9, "Lossy recovery under a new Shard incarnation";
    /// INVARIANTS.md RS12): the Node `from` names holds its only Data Replica, and it starts from
    /// that Replica's state, or from nothing. Whatever the Shard listed before goes: its other
    /// Replicas, a Move, a replacement, and what its Replicas reported of pending definitions with
    /// the Primary term they reported it at, which the group starts again. Its Primary Replica
    /// then has the Data Replicas its Collection asks placed ([`Change::DataReplicaPlaced`]), then
    /// its Search-only Replicas ([`Change::SearchOnlyPlaced`]).
    ///
    /// From nothing, the Node joins the Placement only once it reports it holds no state of the
    /// Shard ([`Change::ReplacementEmpty`]), and the Shard records the version as its reset
    /// ([`ShardRange::reset`]): every document it held is gone. From a survivor it does not: a
    /// Delete job only the lost Replicas held stays pending there, and its submit sent again runs
    /// it, as the documents it matches may be there still.
    ///
    /// `read` is the Collection's version as the call read it: refused once the Collection
    /// changed since, so of two calls at once one is refused, and a Replica that lost its state
    /// or left the Shard meanwhile is no survivor. Refused below [`Level::REPLICATION`]; for a
    /// Shard of one Replica ([`Change::ResetShard`]); for a Shard incarnation not above the
    /// Shard's; for a Node not in the cluster; and, from nothing, for one draining.
    GroupStartedAnew {
        id: Uuid,
        shard: u32,
        read: u64,
        shard_incarnation: u64,
        from: StartedFrom,
    },
    /// Node `node` holds the state its Replica of Shard `shard` of the active Collection `id`
    /// started the group from nothing with, under Shard incarnation `shard_incarnation`, every
    /// write acknowledged since included, though the Catalog lists the start as still to come: a
    /// recovery took the Catalog back to before the Node's report that it held nothing
    /// ([`Change::ReplacementEmpty`]). The Node joins the Placement with that state, nothing
    /// removed: reported empty instead, it would remove the only copy.
    ///
    /// No sequence known reaches it any more: the Node holds that report, so a recovery on a Node
    /// without it is refused ([`crate::raft::order`], thoth-ng-5eyq.97), or names it lost, and it
    /// leaves the cluster. Only an answer without its last entry, compared by version, lets one
    /// by, and every release that runs a Replication group reports it. Kept because what it stands
    /// before is the removal of an only copy. Refused below [`Level::REPLICATION`], and unless the
    /// Shard awaits that very start there ([`ShardRange::starts_empty`]).
    GroupStarted {
        id: Uuid,
        shard: u32,
        node: Uuid,
        shard_incarnation: u64,
    },
    /// Shard `shard` of the active Collection `id`, whose group started anew with one Data
    /// Replica, is given one more, on Node `node`, as its Primary Replica proposes, having asked
    /// which Nodes are down: one of the Shard's Data Replicas from this change on, listed as
    /// replacing itself, as one lost and rebuilt is ([`Change::DataReplicaLost`]). So its Node
    /// joins the Placement once it holds no state of the Shard, its group adds it, sends it a
    /// Shard snapshot and makes it a Data Replica beside the others, then reports it. Refused below
    /// [`Level::REPLICATION`]; while the Shard lists a Move or a replacement; when it holds as many
    /// Data Replicas as its Collection asks; and for a Node out of the cluster, draining or
    /// holding a Replica of the Shard.
    DataReplicaPlaced { id: Uuid, shard: u32, node: Uuid },
}

/// openraft logs a change by it.
impl Display for Change {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Change::Create { collection: c, .. } => write!(f, "create {} `{}`", c.id, c.name),
            Change::Alter { id, .. } => write!(f, "alter {id}"),
            Change::Drop(id) => write!(f, "drop {id}"),
            Change::Remove(id) => write!(f, "remove {id}"),
            Change::Dropped { id, node } => write!(f, "{id} dropped on {node}"),
            Change::FieldDictionary { id, .. } => write!(f, "field dictionary of {id}"),
            Change::VoterCount(count) => write!(f, "voter count {count}"),
            Change::Drain { node, draining } => write!(f, "drain {node}: {draining}"),
            Change::IndexesActive { id, node, .. } => {
                write!(f, "definitions of {id} active on {node}")
            }
            Change::StartMove {
                id,
                shard,
                destination,
                source,
            } => match source {
                None => write!(f, "move {id} Shard {shard} to {destination}"),
                Some(from) => write!(f, "move {id} Shard {shard} from {from} to {destination}"),
            },
            Change::Codebook {
                id,
                definition,
                codebook,
            } => write!(f, "Codebook v{} of {id} for {definition}", codebook.version),
            Change::MoveBootstrapped { id, shard, move_id } => {
                write!(f, "Move {move_id} of {id} Shard {shard} bootstrapped")
            }
            Change::MoveHandedOver { id, shard, move_id } => {
                write!(f, "Move {move_id} of {id} Shard {shard} handed over")
            }
            Change::MoveRetired { id, shard, move_id } => {
                write!(f, "Move {move_id} of {id} Shard {shard} retired")
            }
            Change::AbortMove { id, shard, move_id } => {
                write!(f, "Move {move_id} of {id} Shard {shard} aborted")
            }
            Change::PromoteMove { id, shard, move_id } => {
                write!(f, "Move {move_id} of {id} Shard {shard} promoted")
            }
            Change::ResetShard { id, shard, node, .. } => {
                write!(f, "{id} Shard {shard} reset onto {node}")
            }
            Change::AllowMovesBetween { releases: [a, b] } => {
                write!(f, "Moves allowed between releases {a} and {b}")
            }
            Change::RaiseLevel { level } => write!(f, "cluster level {level}"),
            Change::SearchOnlyLost {
                id,
                shard,
                node,
                replica,
            } => write!(
                f,
                "{id} Shard {shard}'s Search-only Replica {replica} lost on {node}"
            ),
            Change::SearchOnlyRemoved {
                id,
                shard,
                node,
                replica,
            } => write!(
                f,
                "{id} Shard {shard}'s Search-only Replica {replica} removed from {node}"
            ),
            Change::ReplicationHeartbeat { ms } => write!(f, "replication heartbeat {ms} ms"),
            Change::HeartbeatInUse { node, timing } => write!(
                f,
                "{node} runs a heartbeat of {} ms, election timeouts reckoned from {} ms",
                timing.heartbeat_ms, timing.election_ms
            ),
            Change::ReplaceDataReplica {
                id,
                shard,
                node,
                supersedes,
            } => match supersedes {
                None => write!(f, "{id} Shard {shard}'s Data Replica on {node} replaced"),
                Some(by) => write!(
                    f,
                    "{id} Shard {shard}'s Data Replica on {node} replaced, by another than {by}"
                ),
            },
            Change::ReplacementEmpty { id, shard, node } => {
                write!(f, "{id} Shard {shard}'s replacing Replica on {node} empty")
            }
            Change::DataReplicaReplaced {
                id,
                shard,
                node,
                by,
            } => write!(
                f,
                "{id} Shard {shard}'s Data Replica on {node} replaced by {by}"
            ),
            Change::ShardIndexesActive {
                id, shard, replica, ..
            } => write!(
                f,
                "definitions of {id} Shard {shard} active on Replica {replica}"
            ),
            Change::SearchOnlyPlaced { id, shard } => {
                write!(f, "{id} Shard {shard}'s Search-only Replica placed anew")
            }
            Change::DataReplicaLost { id, shard, node } => {
                write!(f, "{id} Shard {shard}'s Replica on {node} lost its state")
            }
            Change::GroupStartedAnew {
                id,
                shard,
                shard_incarnation,
                from,
                ..
            } => write!(
                f,
                "{id} Shard {shard}'s group anew under Shard incarnation {shard_incarnation}, from {from:?}"
            ),
            Change::GroupStarted {
                id, shard, node, ..
            } => write!(f, "{id} Shard {shard}'s group started already on {node}"),
            Change::DataReplicaPlaced { id, shard, node } => {
                write!(f, "{id} Shard {shard}'s Data Replica placed on {node}")
            }
        }
    }
}

/// What applying a change came to: the Catalog version it made, or why it was refused, which
/// changes nothing.
pub type Outcome = Result<u64, String>;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Collection {
    pub tenant_id: u64,
    /// Unique per Tenant.
    pub name: String,
    /// A UUIDv7, never reused.
    pub id: Uuid,
    pub state: CollectionState,
    pub shards: Vec<ShardRange>,
    pub fields: BTreeMap<String, FieldDecl>,
    /// The names of the fields dropped from it. None can be declared again: the field
    /// dictionary would give it its old id, and the stored documents' bytes with it.
    #[serde(default)]
    pub dropped_fields: BTreeSet<String>,
    /// The field dictionary: each name ever declared, dropped ones included, to its field id,
    /// assigned by the change that declares it (clustering design section 7.1). The ids are
    /// dense from 0 and never change. `None` for a Collection created before the Catalog held
    /// them, until its first reconcile records its Node's local copy
    /// ([`Change::FieldDictionary`]).
    #[serde(default)]
    pub field_ids: Option<BTreeMap<String, u16>>,
    /// The Index definitions active for the Collection, at most one per field and kind: those
    /// of a create, then each one every Node holding a Replica reported `Active`
    /// ([`Change::IndexesActive`]). A search reads only these (clustering design section 7.2).
    #[serde(default)]
    pub active: Vec<IndexDefinition>,
    /// By Node, the declared definitions not active yet that it holds `Active` on every
    /// Replica it holds.
    #[serde(default)]
    pub reported: BTreeMap<Uuid, BTreeSet<u64>>,
    /// By vector definition id, the Codebook version every Replica installs
    /// ([`Change::Codebook`]).
    #[serde(default)]
    pub codebooks: BTreeMap<u64, CodebookVersion>,
    /// The catalog version that last changed it.
    pub version: u64,
    /// The Data Replicas of each of its Shards, set at its create: above 1, each Shard runs a
    /// Replication group of that many on distinct Nodes ([`ShardRange::data_replicas`]); 1, not
    /// written, is one Replica per Shard, as before. A Node of an earlier release would read a
    /// create of more than 1 as one of a single Replica, so it is refused below
    /// [`Level::REPLICATION`] ([`Catalog::refuses_replicated`]).
    #[serde(default = "one", skip_serializing_if = "is_one")]
    pub data_replicas: u32,
    /// The Replicas of each of its Shards, set at its create when above its Data Replicas: its
    /// Data Replicas and, on as many other Nodes, Search-only Replicas
    /// ([`ShardRange::search_only_replicas`]). Not written when it has none, so a Collection
    /// without them encodes as before. A Node of an earlier release would read such a create as
    /// one without Search-only Replicas, so it is refused below [`Level::REPLICATION`].
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub search_replicas: Option<u32>,
    /// How many of each Shard's Replicas, its Primary Replica among them, hold a definition
    /// `Active` before it activates, as its create set it, for a replicated Collection only
    /// ([`Collection::activation_minimum`], [`Catalog::refuses_activation_replicas`]); a majority
    /// of its Data Replicas when not set, and not written then.
    ///
    /// shortcut: set at the create only, no alter changes it (thoth-ng-5eyq.26)
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub activation_replicas: Option<u32>,
}

fn one() -> u32 {
    1
}

fn is_zero(n: &u64) -> bool {
    *n == 0
}

fn is_one(n: &u32) -> bool {
    *n == 1
}

/// A Codebook version as the Catalog names it for a vector definition of a Collection.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CodebookVersion {
    pub version: u64,
    /// The BLAKE3 hash of its file.
    pub hash: [u8; 32],
    /// Its file's length.
    pub bytes: u64,
    /// The Node that trained it: the first a Node copying its file asks, before the others
    /// placed on the Collection, each of which offers the file once it holds it.
    pub node: Uuid,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum CollectionState {
    Active,
    Dropping,
}

/// A Shard as the Catalog records it: the contiguous range of the 64-bit hash space it owns,
/// both ends included, and where its Replicas are (clustering design section 5.1). A Shard of a
/// Collection of before has no Placement until the change that records its Node
/// ([`Catalog::place_unplaced`]).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ShardRange {
    pub shard_id: u32,
    pub hash_start: u64,
    pub hash_end: u64,
    /// The Nodes holding its Replicas.
    #[serde(default)]
    pub placement: BTreeSet<Uuid>,
    /// The Node holding the Replica that accepts its writes; none while no Replica does.
    #[serde(default)]
    pub primary_replica: Option<Uuid>,
    /// Rises each time the Catalog names another Primary Replica. The first is named at Primary
    /// term 0, the term a Replica opens with before it is told one (INVARIANTS CL1).
    #[serde(default)]
    pub primary_term: u64,
    /// The Nodes whose Replica holds every acknowledged Batch; a placed Replica outside it is
    /// catching up.
    #[serde(default)]
    pub in_sync: BTreeSet<Uuid>,
    /// The Move under way, if any.
    #[serde(default)]
    pub moving: Option<Move>,
    /// The Catalog version of the change that last reset it ([`Change::ResetShard`]), if any.
    /// A Delete job it does not know, and no Shard reset after it knows, was submitted before
    /// that reset and lost with its documents (`coordinator::delete_jobs`), or, its group started
    /// anew from a survivor since ([`Self::started_from`]), may have been lost then.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reset: Option<u64>,
    /// The Nodes of the Data Replicas of its Replication group, as its create placed them, its
    /// Placement too; empty for a Shard of one Replica. A replicated Shard keeps no Primary
    /// Replica, Primary term or In-sync set here: its group elects its Primary Replica, which
    /// the Catalog never names (replication design section 2).
    #[serde(default, skip_serializing_if = "BTreeSet::is_empty")]
    pub data_replicas: BTreeSet<Uuid>,
    /// The Search-only Replicas its Replication group is to hold, beside its Data Replicas: by
    /// Node, each with its Replica incarnation, its id in the group, which this Catalog gives it
    /// as it places it, and anew once its state there is lost ([`Change::SearchOnlyLost`]).
    /// Their Nodes are in its Placement too. The group's Primary Replica brings its Membership
    /// to them (replication design section 9, "Intent in the Catalog, Membership in the
    /// Replication group"). Empty without any, and not written.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub search_only_replicas: BTreeMap<Uuid, Uuid>,
    /// The Data Replica being replaced, at most one: by the Node of a Data Replica that drains or
    /// left the cluster, the Node replacing it ([`Change::ReplaceDataReplica`]). That Node joins
    /// the Placement only once it holds no state of the Shard ([`Change::ReplacementEmpty`]), and
    /// the Data Replicas once the group's Membership holds it in place of the other
    /// ([`Change::DataReplicaReplaced`]): never named a Data Replica before it is one, so it never
    /// initializes the group (replication design section 9, "Intent in the Catalog, Membership in
    /// the Replication group"). Empty, and not written, otherwise.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub replacements: BTreeMap<Uuid, Uuid>,
    /// While its Collection has pending definitions, by Replica (its id in the Replication group),
    /// the Replica generation it last reported and the pending definitions it holds `Active` in
    /// it ([`Change::ShardIndexesActive`]). Empty, and not written, once none is pending.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub indexed: BTreeMap<Uuid, (u64, BTreeSet<u64>)>,
    /// While its Collection has pending definitions, the Raft term and the Replica of the latest
    /// report from its Primary Replica: its Raft term never goes down here, so a report from a
    /// Primary Replica deposed since its successor reported is refused. None, and not written,
    /// once none is pending, and once its group starts anew ([`Change::GroupStartedAnew`]), whose
    /// terms are all later (INVARIANTS.md RS12). Nothing else starts a group's Raft terms again
    /// under the same Collection id and Shard: a Collection created again has another id, and a
    /// Shard snapshot's install keeps its group's terms. Its Replica is the nil id once that
    /// Replica left the Shard ([`ShardRange::forget`]).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reported_primary: Option<(u64, Uuid)>,
    /// The Shard incarnation its Replication group runs under, which rises each time an operator
    /// starts the group anew ([`Change::GroupStartedAnew`]): no message crosses from one to
    /// another, and a Replica of an earlier one is removed (INVARIANTS.md RS12). 0, and not
    /// written, before the first time.
    #[serde(default, skip_serializing_if = "is_zero")]
    pub shard_incarnation: u64,
    /// What its group last started anew from. A Node tells a survivor, which starts the group
    /// from the state it holds, from one that is to remove its own only by this record, never by
    /// what else the Shard lists: mistaken for the other, a survivor would remove the last copy.
    /// None, and not written, before the first time.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub started_from: Option<StartedFrom>,
}

/// What a Replication group starts anew from ([`Change::GroupStartedAnew`]), and the Node of the
/// Data Replica that starts it, alone.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum StartedFrom {
    /// The state its Replica on Node `node` holds, which this record never has removed.
    Survivor { node: Uuid },
    /// Nothing: Node `node` removes whatever it holds of the Shard first.
    Nothing { node: Uuid },
}

/// The Replica incarnation of a Search-only Replica of Shard `shard` of Collection `id` that
/// the change making Catalog version `version` places on Node `node`: alike on every Node
/// applying it, and never another Replica's id in the group, as each version makes one change.
pub fn incarnation(id: Uuid, shard: u32, node: Uuid, version: u64) -> Uuid {
    let mut hasher = blake3::Hasher::new();
    hasher.update(id.as_bytes());
    hasher.update(&shard.to_le_bytes());
    hasher.update(node.as_bytes());
    hasher.update(&version.to_le_bytes());
    let hash = hasher.finalize();
    Uuid::from_bytes(hash.as_bytes()[..16].try_into().expect("16 bytes"))
}

/// A Move of a Shard from one Node to another, as the Catalog lists it (clustering design
/// section 8). A restarted Node takes up the Move from its step.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Move {
    /// The Catalog version the change that started it made: no other change makes it, so no
    /// other Move has it, and every Node applying the change assigns the same.
    pub id: u64,
    /// The Node whose Replica it replaces: the Primary Replica when it started.
    pub source: Uuid,
    /// The Node it brings a Replica up on, catching up until the hand-over.
    pub destination: Uuid,
    pub step: MoveStep,
}

impl Move {
    /// The holder of the source's retention pin: the Move's id, so the pin lives as long as the
    /// Catalog lists the Move.
    pub fn holder(&self) -> String {
        format!("move-{}", self.id)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum MoveStep {
    /// From its start: the source holds a retention pin on its Manifest for the destination to
    /// copy, and takes the Shard's writes.
    Bootstrap,
    /// From [`Change::MoveBootstrapped`]: the destination holds the Shard as the source's
    /// pinned Manifest held it, and opens its Replica, catching up: the source ships it its log,
    /// taking the Shard's writes, its pin following what the destination holds, until it hands
    /// over.
    CatchUp,
    /// From [`Change::MoveHandedOver`]: the destination is the Primary Replica under the next
    /// Primary term. The source keeps its Replica, fenced and pinned, until the retire.
    HandedOver,
}

impl ShardRange {
    /// Places its one Replica on `node`: its Placement, its Primary Replica at Primary term 0
    /// and its In-sync set.
    pub fn place(&mut self, node: Uuid) {
        self.placement = BTreeSet::from([node]);
        self.primary_replica = Some(node);
        self.primary_term = 0;
        self.in_sync = BTreeSet::from([node]);
    }

    /// Whether `node` holds an open Replica of it: placed there, and not the destination of its
    /// Move at its bootstrap, which holds none until the Catalog records the Shard copied.
    pub fn hosted_on(&self, node: Uuid) -> bool {
        let copying = (self.moving.as_ref())
            .is_some_and(|m| m.destination == node && m.step == MoveStep::Bootstrap);
        self.placement.contains(&node) && !copying
    }

    /// Whether Node `node`'s Replica of it, placed there, is rebuilt once its state is lost
    /// (replication design section 9, "A Replica that cannot open"): a Search-only Replica, under
    /// a new Replica incarnation ([`Change::SearchOnlyLost`]); a Data Replica, or the Replica of a
    /// Node replacing one, out of its group's Membership, then back as a new member
    /// ([`Change::DataReplicaLost`]), a Data Replica only where the others are a majority of
    /// the Data Replicas without it, or where it joins its group still, listed as replacing itself.
    ///
    /// A lost Data Replica of a group of one or two is not, as its group cannot commit the change
    /// that takes it out: it stays listed not open, its Node not ready, until an operator starts
    /// the group anew ([`Change::GroupStartedAnew`]). Nor does the rebuild end of one lost while
    /// another of its group's is rebuilt where the two are a majority of the Data Replicas, as two
    /// of three: it waits for the other's, one change at a time, which its group cannot commit;
    /// its Node stays ready, listing it rebuilding, and logs the majority lost at error, until
    /// then too.
    pub fn rebuilds(&self, node: Uuid) -> bool {
        let data = self.data_replicas.contains(&node);
        let replacing = self.replacements.values().any(|y| *y == node);
        let joins = replacing && self.data_replicas.len() > 1;
        self.placement.contains(&node)
            && (self.search_only_replicas.contains_key(&node)
                || (data && (self.data_replicas.len() >= 3 || joins))
                || (replacing && !data))
    }

    /// What this Shard's group starts anew from on Node `node`, if it is that Node's Replica that
    /// starts it: the Node [`ShardRange::started_from`] names, its Replica the group's only Data
    /// Replica still. A Replica under a lower Shard incarnation there starts the group, and any
    /// other Node's, of the earlier one, is removed.
    pub fn starts_anew(&self, node: Uuid) -> Option<StartedFrom> {
        let named = self.started_from.filter(|f| {
            matches!(f, StartedFrom::Survivor { node: n } | StartedFrom::Nothing { node: n } if *n == node)
        });
        named.filter(|_| self.data_replicas.iter().eq([&node]))
    }

    /// Whether Node `node` is to remove whatever it holds of this Shard with no Primary Replica to
    /// confirm that its group let go of it, as no group is left: the group starts anew there from
    /// nothing, by this record alone, and the Node did not report yet that it holds none
    /// ([`Change::ReplacementEmpty`]), which places it. A Catalog taken back to before that report
    /// says so again of a Node whose group started since: state of this very Shard incarnation
    /// there is that group's, and never goes by this record ([`Change::GroupStarted`]).
    pub fn starts_empty(&self, node: Uuid) -> bool {
        matches!(self.starts_anew(node), Some(StartedFrom::Nothing { .. }))
            && !self.placement.contains(&node)
    }

    /// Whether it runs a Replication group ([`ShardRange::data_replicas`]).
    pub fn replicated(&self) -> bool {
        !self.data_replicas.is_empty()
    }

    /// The Nodes of every Replica of its Replication group, its Data Replicas' and its
    /// Search-only Replicas': those a search may go to (INVARIANTS.md RS9).
    pub fn replicas(&self) -> BTreeSet<Uuid> {
        let search_only = self.search_only_replicas.keys().copied();
        self.data_replicas
            .iter()
            .copied()
            .chain(search_only)
            .collect()
    }

    /// The ids in its Replication group of the Replicas it places: its Data Replicas' Nodes and
    /// its Search-only Replicas' incarnations.
    pub fn replica_ids(&self) -> BTreeSet<Uuid> {
        let search_only = self.search_only_replicas.values().copied();
        (self.data_replicas.iter().copied())
            .chain(search_only)
            .collect()
    }

    /// Drops what Replica `replica`, leaving the Shard, reported: a Data Replica's id is its
    /// Node's, which may come back under a Replica holding none of it. A Primary Replica claim
    /// of it keeps its term and names no Replica, so the next claim is still at a later term.
    fn forget(&mut self, replica: Uuid) {
        self.indexed.remove(&replica);
        if let Some((term, p)) = self.reported_primary {
            if p == replica {
                self.reported_primary = Some((term, Uuid::nil()));
            }
        }
    }

    /// The Nodes that train its Collection's Codebooks through it, in turn ([`Catalog::trainer`],
    /// [`Catalog::stand_in`]): its Primary Replica's; a replicated Shard's Data Replicas', lowest
    /// Node id first, as the Catalog names no Primary Replica for it, so every Node applying a
    /// change names them alike and nothing is elected (thoth-ng-5eyq.19).
    pub fn trainers(&self) -> impl Iterator<Item = Uuid> + '_ {
        (self.primary_replica.into_iter()).chain(self.data_replicas.iter().copied())
    }
}

/// A declared field: a text definition, a filter definition, both, a vector definition, a
/// multi-vector definition, or none (stored, not indexed). As each declaration here, read from
/// a client's JSON a member it does not know is refused, and from CBOR, the Catalog's, skipped
/// (`AnalyzerConfig`, clustering design section 13.5).
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize)]
pub struct FieldDecl {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub text: Option<AnalyzerConfig>,
    #[serde(skip_serializing_if = "std::ops::Not::not")]
    pub filter: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub vector: Option<VectorDecl>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub multi_vector: Option<MultiVectorDecl>,
}

impl<'de> Deserialize<'de> for FieldDecl {
    fn deserialize<D: serde::Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
        #[derive(Deserialize)]
        #[serde(
            remote = "FieldDecl",
            deny_unknown_fields,
            default = "FieldDecl::default"
        )]
        struct Strict {
            text: Option<AnalyzerConfig>,
            filter: bool,
            vector: Option<VectorDecl>,
            multi_vector: Option<MultiVectorDecl>,
        }
        #[derive(Deserialize)]
        #[serde(remote = "FieldDecl", default = "FieldDecl::default")]
        struct Lenient {
            text: Option<AnalyzerConfig>,
            filter: bool,
            vector: Option<VectorDecl>,
            multi_vector: Option<MultiVectorDecl>,
        }
        match d.is_human_readable() {
            true => Strict::deserialize(d),
            false => Lenient::deserialize(d),
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
pub struct VectorDecl {
    pub dims: u32,
    pub metric: Metric,
}

impl<'de> Deserialize<'de> for VectorDecl {
    fn deserialize<D: serde::Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
        #[derive(Deserialize)]
        #[serde(remote = "VectorDecl", deny_unknown_fields)]
        struct Strict {
            dims: u32,
            metric: Metric,
        }
        #[derive(Deserialize)]
        #[serde(remote = "VectorDecl")]
        struct Lenient {
            dims: u32,
            metric: Metric,
        }
        match d.is_human_readable() {
            true => Strict::deserialize(d),
            false => Lenient::deserialize(d),
        }
    }
}

/// Token vectors (ADR-0013): each document holds 1 to `max_vectors` rows of `dims` values.
/// No first-stage index: a search's rescore reads them.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
pub struct MultiVectorDecl {
    pub dims: u32,
    pub metric: Metric,
    pub max_vectors: u32,
}

impl<'de> Deserialize<'de> for MultiVectorDecl {
    fn deserialize<D: serde::Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
        #[derive(Deserialize)]
        #[serde(remote = "MultiVectorDecl", deny_unknown_fields)]
        struct Strict {
            dims: u32,
            metric: Metric,
            max_vectors: u32,
        }
        #[derive(Deserialize)]
        #[serde(remote = "MultiVectorDecl")]
        struct Lenient {
            dims: u32,
            metric: Metric,
            max_vectors: u32,
        }
        match d.is_human_readable() {
            true => Strict::deserialize(d),
            false => Lenient::deserialize(d),
        }
    }
}

/// `thoth_format::Metric` by name.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Metric {
    L2,
    InnerProduct,
    Cosine,
}

impl Metric {
    fn format(self) -> thoth_format::Metric {
        match self {
            Metric::L2 => thoth_format::Metric::L2,
            Metric::InnerProduct => thoth_format::Metric::InnerProduct,
            Metric::Cosine => thoth_format::Metric::Cosine,
        }
    }
}

impl MultiVectorDecl {
    pub fn definition(&self, field_id: u16) -> IndexDefinition {
        let (dims, metric) = (self.dims, self.metric.format());
        IndexDefinition::multi_vector(field_id, dims, metric, self.max_vectors)
    }
}

impl FieldDecl {
    /// The field's Index definitions once the field dictionary gave it `field_id`.
    pub fn definitions(&self, field_id: u16) -> Vec<IndexDefinition> {
        let mut defs = Vec::new();
        if let Some(analyzer) = &self.text {
            defs.push(IndexDefinition::text(field_id, analyzer.clone()));
        }
        if self.filter {
            defs.push(IndexDefinition::filter(field_id));
        }
        if let Some(v) = self.vector {
            defs.push(IndexDefinition::vector(field_id, v.dims, v.metric.format()));
        }
        if let Some(m) = self.multi_vector {
            defs.push(m.definition(field_id));
        }
        defs
    }

    /// Whether its values travel in `vectors`, beside the payload: a vector or a multi-vector
    /// field.
    pub fn in_vectors(&self) -> bool {
        self.vector.is_some() || self.multi_vector.is_some()
    }
}

impl Catalog {
    pub fn collection(&self, tenant_id: u64, name: &str) -> Option<&Collection> {
        self.collections
            .iter()
            .find(|c| c.tenant_id == tenant_id && c.name == name)
    }

    /// `read` of this Catalog, for a change made from it to name, and be refused if it changed
    /// since; none below [`Level::READ`].
    pub fn read(&self, read: u64) -> Option<u64> {
        self.at_least(Level::READ).then_some(read)
    }

    /// Applies `change` if it holds against this Catalog.
    pub fn apply(&mut self, change: Change) -> Outcome {
        let version = self.version + 1;
        match change {
            Change::Create {
                collection: mut c,
                max_collections,
            } => {
                if self.collection(c.tenant_id, &c.name).is_some() {
                    return Err(format!("the Tenant holds a Collection `{}`", c.name));
                }
                let held = (self.collections.iter())
                    .filter(|h| h.tenant_id == c.tenant_id && h.state == CollectionState::Active);
                if held.count() >= max_collections as usize {
                    return Err(format!(
                        "the Tenant holds its limit of {max_collections} Collections"
                    ));
                }
                if c.field_ids.as_ref().is_some_and(|ids| !ids.is_empty()) {
                    return Err("a create carries no field id: applying it assigns them".into());
                }
                c.assign_field_ids()?;
                // Its Shards are created empty, where a definition is Active once registered.
                c.active = c
                    .declared_ids()
                    .map_or_else(Vec::new, |ids| c.definitions(&ids));
                c.reported.clear();
                c.codebooks.clear();
                let active = self.nodes.values().any(|n| n.state == NodeState::Active);
                if !self.nodes.is_empty() && !active {
                    return Err("every Node is draining: no Node can hold a Shard".into());
                }
                if let Some(why) = self.refuses_replicated(c.data_replicas, c.search_replicas) {
                    return Err(why);
                }
                if let Some(why) = self.refuses_data_replicas(c.data_replicas) {
                    return Err(why);
                }
                if let Some(why) = self.refuses_search_replicas(c.data_replicas, c.search_replicas)
                {
                    return Err(why);
                }
                let (data, activation) = (c.data_replicas, c.activation_replicas);
                if let Some(why) =
                    Self::refuses_activation_replicas(data, c.search_replicas, activation)
                {
                    return Err(why);
                }
                // As many as its Data Replicas is none beside them: written as before.
                c.search_replicas = c.search_replicas.filter(|s| *s != c.data_replicas);
                self.place(&mut c);
                c.version = version;
                self.collections.push(c);
            }
            Change::Alter {
                id,
                read,
                fields,
                dropped_fields,
            } => {
                let c = self.find(id, CollectionState::Active)?;
                if let Some(read) = read.filter(|read| *read != c.version) {
                    return Err(changed_since(id, c.version, read));
                }
                let mut altered = c.clone();
                (altered.fields, altered.dropped_fields) = (fields, dropped_fields);
                altered.assign_field_ids()?;
                altered.activate(&BTreeSet::new());
                // A Codebook leaves with its field.
                let vectors = altered.vector_definitions();
                (altered.codebooks).retain(|d, _| vectors.iter().any(|v| v.definition_id() == *d));
                *c = Collection { version, ..altered };
            }
            Change::FieldDictionary { id, names } => {
                let c = self.find(id, CollectionState::Active)?;
                let count = names.len();
                let ids: BTreeMap<String, u16> = (names.into_iter().enumerate())
                    .map(|(i, name)| (name, i as u16))
                    .collect();
                if c.field_ids.is_some() || count > MAX_FIELD_IDS || ids.len() != count {
                    return Err(format!(
                        "Collection {id} has a field dictionary, or the names are not one"
                    ));
                }
                // The local copy may lack the names of a change its reconcile did not reach.
                let mut recorded = Collection {
                    field_ids: Some(ids),
                    ..c.clone()
                };
                recorded.assign_field_ids()?;
                *c = Collection {
                    version,
                    ..recorded
                };
            }
            Change::Drop(id) => {
                let c = self.find(id, CollectionState::Active)?;
                (c.state, c.version) = (CollectionState::Dropping, version);
                // Placed on lost Nodes only, it has no Node to report its drop.
                self.take_out_dropped();
            }
            Change::Remove(id) => {
                self.find(id, CollectionState::Dropping)?;
                self.collections.retain(|c| c.id != id);
            }
            Change::Dropped { id, node } => {
                let c = self.find(id, CollectionState::Dropping)?;
                for s in &mut c.shards {
                    s.placement.remove(&node);
                    s.in_sync.remove(&node);
                    s.primary_replica = s.primary_replica.filter(|p| *p != node);
                    s.data_replicas.remove(&node);
                    s.search_only_replicas.remove(&node);
                }
                c.version = version;
                self.take_out_dropped();
            }
            Change::VoterCount(count) if !VOTER_COUNTS.contains(&count) => {
                return Err(format!("the voter count is 1, 3 or 5, not {count}"));
            }
            Change::VoterCount(count) if count == self.voter_count => return Ok(self.version),
            Change::VoterCount(count) => self.voter_count = count,
            Change::Drain { node, draining } => {
                let n = (self.nodes.get_mut(&node))
                    .ok_or_else(|| format!("no Node {node} in the cluster"))?;
                n.state = match draining {
                    true => NodeState::Draining,
                    false => NodeState::Active,
                };
            }
            Change::IndexesActive {
                id,
                node,
                definitions,
            } => {
                let c = self.find(id, CollectionState::Active)?;
                if c.shards.iter().any(ShardRange::replicated) {
                    return Err(format!(
                        "Collection {id} is replicated: each of its Replicas reports per Shard"
                    ));
                }
                let mut reported = c.clone();
                reported
                    .reported
                    .entry(node)
                    .or_default()
                    .extend(definitions);
                let activated = reported.activate(&BTreeSet::from([node]));
                if !activated && reported.reported == c.reported {
                    return Err(format!("Node {node} reports nothing new of {id}"));
                }
                // Only an activation is for the Nodes to act on: they retire the predecessor.
                if activated {
                    reported.version = version;
                }
                *c = reported;
            }
            Change::StartMove {
                id,
                shard,
                destination,
                source,
            } => {
                let replicated = (self.collections.iter())
                    .find(|c| c.id == id && c.state == CollectionState::Active)
                    .is_some_and(|c| c.data_replicas > 1);
                if replicated || source.is_some() {
                    self.start_replicated_move((id, shard), source, destination, version)?;
                    self.version = version;
                    return Ok(version);
                }
                let state = self.nodes.get(&destination).map(|n| n.state);
                // A Move copies files, keyspaces and log records its destination's release may
                // not read; checked when applied, so every Node of a release refuses it alike.
                let primary = (self.collections.iter())
                    .find(|c| c.id == id && c.state == CollectionState::Active)
                    .and_then(|c| c.shards.iter().find(|s| s.shard_id == shard))
                    .and_then(|s| s.primary_replica);
                let refused = primary.and_then(|source| self.refuses_move(source, destination));
                let c = self.find(id, CollectionState::Active)?;
                let s = (c.shards.iter_mut().find(|s| s.shard_id == shard))
                    .ok_or_else(|| format!("Collection {id} has no Shard {shard}"))?;
                let named = format!("Shard {shard} of Collection {id}");
                let source = match (state, s.primary_replica, &s.moving) {
                    (None, ..) => return Err(format!("no Node {destination} in the cluster")),
                    (Some(NodeState::Draining), ..) => {
                        return Err(format!("Node {destination} is draining"))
                    }
                    (_, _, Some(m)) => {
                        return Err(format!(
                            "{named} is moving already: Move {} to Node {}",
                            m.id, m.destination
                        ))
                    }
                    (_, None, _) => return Err(format!("{named} has no Primary Replica")),
                    _ if s.placement.contains(&destination) => {
                        return Err(format!("Node {destination} holds a Replica of {named}"))
                    }
                    (_, Some(source), _) => source,
                };
                if let Some(why) = refused {
                    return Err(format!("{why}; move {named} before or after the upgrade"));
                }
                s.placement.insert(destination);
                s.moving = Some(Move {
                    id: version,
                    source,
                    destination,
                    step: MoveStep::Bootstrap,
                });
                c.version = version;
            }
            Change::Codebook {
                id,
                definition,
                codebook,
            } => {
                let c = (self.collections.iter())
                    .find(|c| c.id == id && c.state == CollectionState::Active)
                    .ok_or_else(|| format!("no active Collection {id}"))?;
                // A replicated Collection's vector fields come with its create, refused below
                // the level as this change is.
                if let Some(why) = self.refuses_replicated(c.data_replicas, c.search_replicas) {
                    return Err(why);
                }
                let vectors = c.vector_definitions();
                if !vectors.iter().any(|v| v.definition_id() == definition) {
                    return Err(format!("{id} declares no vector definition {definition}"));
                }
                let named = c.codebooks.get(&definition).map_or(0, |n| n.version);
                let trains = |s: &ShardRange| s.trainers().any(|n| n == codebook.node);
                let stand_in = named == 0 && c.shards.iter().any(trains);
                if self.trainer(c) != Some(codebook.node) && !stand_in {
                    let node = codebook.node;
                    return Err(format!("Node {node} does not train the Codebooks of {id}"));
                }
                if named >= codebook.version {
                    let proposed = codebook.version;
                    return Err(format!(
                        "Codebook v{proposed} does not advance v{named} of {id}"
                    ));
                }
                // The Nodes install it: a change of the Collection.
                let c = self.find(id, CollectionState::Active)?;
                c.codebooks.insert(definition, codebook);
                c.version = version;
            }
            Change::MoveBootstrapped { id, shard, move_id } => {
                let (c, s, m) = self.listed_move(id, shard, move_id)?;
                if s.replicated() {
                    return Err(format!("Shard {shard} of {id} is replicated: its Move's destination joins the Placement once it holds no state of it"));
                }
                if m.step != MoveStep::Bootstrap {
                    return Err(format!("Move {move_id} is past its bootstrap"));
                }
                s.moving = Some(Move {
                    step: MoveStep::CatchUp,
                    ..m
                });
                *c = version;
            }
            Change::MoveHandedOver { id, shard, move_id } => {
                let below = self.refuses_below_level(Level::REPLICATION, REPLICATED);
                let (c, s, m) = self.listed_move(id, shard, move_id)?;
                if m.step != MoveStep::CatchUp {
                    return Err(format!("Move {move_id} is not at its catch-up"));
                }
                // A replicated Shard's: past it the Move only finishes, its group making the
                // destination a Data Replica; the Catalog names no Primary Replica for it.
                if s.replicated() {
                    if let Some(why) = below {
                        return Err(why);
                    }
                    let replacing = s.replacements.get(&m.source) == Some(&m.destination);
                    if !replacing || !s.placement.contains(&m.destination) {
                        return Err(format!("Move {move_id} replaces no Data Replica by a Replica placed: nothing to hand over"));
                    }
                    s.moving = Some(Move {
                        step: MoveStep::HandedOver,
                        ..m
                    });
                    *c = version;
                    self.version = version;
                    return Ok(version);
                }
                s.primary_replica = Some(m.destination);
                s.primary_term += 1;
                s.in_sync = BTreeSet::from([m.destination]);
                s.moving = Some(Move {
                    step: MoveStep::HandedOver,
                    ..m
                });
                *c = version;
            }
            Change::MoveRetired { id, shard, move_id } => {
                let (c, s, m) = self.listed_move(id, shard, move_id)?;
                if s.replicated() {
                    return Err(format!("Shard {shard} of {id} is replicated: its Move ends as its group reports the change of its Membership"));
                }
                if m.step != MoveStep::HandedOver {
                    return Err(format!("Move {move_id} is not handed over"));
                }
                s.placement.remove(&m.source);
                s.in_sync.remove(&m.source);
                s.moving = None;
                *c = version;
            }
            Change::AbortMove { id, shard, move_id } => {
                let below = self.refuses_below_level(Level::REPLICATION, REPLICATED);
                let (c, s, m) = self.listed_move(id, shard, move_id)?;
                if m.step == MoveStep::HandedOver {
                    return Err(format!("Move {move_id} is handed over: it only finishes"));
                }
                // Before its hand-over the destination of a replicated Shard's Move holds no vote:
                // out of the Placement, its group's Primary Replica takes it out of the Membership,
                // and its Node reclaims its state once it is out (INVARIANTS.md RS8).
                if s.replicated() {
                    if let Some(why) = below {
                        return Err(why);
                    }
                    if s.replacements.get(&m.source) == Some(&m.destination) {
                        s.replacements.remove(&m.source);
                    }
                    if let Some(incarnation) = s.search_only_replicas.remove(&m.destination) {
                        s.forget(incarnation);
                    }
                    s.placement.remove(&m.destination);
                    s.moving = None;
                    *c = version;
                    // The Replicas left may be all a pending definition waits for.
                    self.find(id, CollectionState::Active)?
                        .activate(&BTreeSet::new());
                    self.version = version;
                    return Ok(version);
                }
                // At its catch-up the source may have taken the next Primary term, and the
                // destination too, as the Primary Replica no Catalog names: the one after both.
                if m.step == MoveStep::CatchUp {
                    s.primary_term += 2;
                }
                s.placement.remove(&m.destination);
                s.in_sync.remove(&m.destination);
                s.moving = None;
                *c = version;
            }
            Change::PromoteMove { id, shard, move_id } => {
                let (c, s, m) = self.listed_move(id, shard, move_id)?;
                if s.replicated() {
                    return Err(format!("Shard {shard} of {id} is replicated: its group, not an operator, makes a Move's destination a Data Replica"));
                }
                if m.step != MoveStep::CatchUp {
                    return Err(format!("Move {move_id} is not at its catch-up"));
                }
                // Past the term the source may have taken at a fence and the destination at a
                // promotion, as an abort's.
                s.primary_term += 2;
                s.primary_replica = Some(m.destination);
                s.in_sync = BTreeSet::from([m.destination]);
                s.placement.remove(&m.source);
                s.moving = None;
                *c = version;
            }
            Change::ResetShard {
                id,
                shard,
                read,
                node,
            } => {
                let state = self.nodes.get(&node).map(|n| n.state);
                let names = self.at_least(Level::READ);
                let c = self.find(id, CollectionState::Active)?;
                let s = (c.shards.iter_mut().find(|s| s.shard_id == shard))
                    .ok_or_else(|| format!("Collection {id} has no Shard {shard}"))?;
                let named = format!("Shard {shard} of Collection {id}");
                if s.replicated() {
                    return Err(format!(
                        "{named} is replicated: its reset starts its Replication group anew"
                    ));
                }
                if read.is_none() && names || read.is_some_and(|read| read != s.primary_term) {
                    return Err(format!(
                        "{named} is at Primary term {}, which is not what the call read: it may be placed elsewhere since: call again",
                        s.primary_term
                    ));
                }
                match (state, &s.moving) {
                    (None, _) => return Err(format!("no Node {node} in the cluster")),
                    (Some(NodeState::Draining), _) => {
                        return Err(format!("Node {node} is draining"))
                    }
                    (_, Some(m)) => return Err(format!("{named} lists Move {}", m.id)),
                    _ if s.placement.contains(&node) => {
                        return Err(format!("Node {node} holds a Replica of {named}"))
                    }
                    _ => {}
                }
                // With no Move listed, no Replica took a Primary term past the Catalog's (a
                // fence, a hand-over's promotion), so the next is above any a lost one held.
                s.primary_term += 1;
                s.placement = BTreeSet::from([node]);
                s.primary_replica = Some(node);
                s.in_sync = BTreeSet::from([node]);
                s.reset = Some(version);
                c.version = version;
            }
            Change::AllowMovesBetween { mut releases } => {
                releases.sort();
                let [a, b] = &releases;
                if a.is_empty() || a == b {
                    return Err(format!(
                        "Moves are allowed between two releases, not `{a}` and `{b}`"
                    ));
                }
                if !self.moves_between.insert(releases) {
                    return Ok(self.version);
                }
            }
            Change::RaiseLevel { level } => {
                if Some(level) <= self.level {
                    return Ok(self.version);
                }
                if let Some(why) = self.behind(level) {
                    return Err(format!("{why}: the cluster level is not raised to {level}"));
                }
                self.level = Some(level);
                // Raised by a Node as it starts its cluster, before any change: its Catalog
                // stays at version 0, by which `deploy/kubernetes/cluster/join.sh` tells a new
                // Server from a member.
                if self.version == 0 {
                    return Ok(0);
                }
            }
            Change::SearchOnlyLost {
                id,
                shard,
                node,
                replica,
            } => {
                if let Some(why) = self.refuses_below_level(Level::REPLICATION, REPLICATED) {
                    return Err(why);
                }
                let c = self.find(id, CollectionState::Active)?;
                let s = search_only(c, shard, node, replica)?;
                (s.search_only_replicas).insert(node, incarnation(id, shard, node, version));
                s.forget(replica);
                c.version = version;
            }
            Change::SearchOnlyRemoved {
                id,
                shard,
                node,
                replica,
            } => {
                if let Some(why) = self.refuses_below_level(Level::REPLICATION, REPLICATED) {
                    return Err(why);
                }
                let leaving =
                    (self.nodes.get(&node)).is_none_or(|n| n.state == NodeState::Draining);
                let c = self.find(id, CollectionState::Active)?;
                let s = search_only(c, shard, node, replica)?;
                // A Search-only Replica's Move: its source once its destination caught up, or
                // its destination, draining or lost before.
                let moving =
                    (s.moving.as_ref()).is_some_and(|m| m.source == node || m.destination == node);
                if !leaving && !moving {
                    return Err(format!(
                        "Node {node} is in the cluster, not draining, and moves no Search-only Replica of Shard {shard} of {id}: its Search-only Replica stays"
                    ));
                }
                if moving {
                    s.moving = None;
                }
                // Placed anew elsewhere as its group's Primary Replica proposes
                // (`Change::SearchOnlyPlaced`), before this where a Node is free.
                s.search_only_replicas.remove(&node);
                s.placement.remove(&node);
                s.forget(replica);
                // The Replicas left may be all a pending definition waits for.
                c.activate(&BTreeSet::new());
                c.version = version;
            }
            Change::ReplicationHeartbeat { ms } => {
                if let Some(why) = self.refuses_below_level(Level::HEARTBEAT, HEARTBEAT) {
                    return Err(why);
                }
                if !(1..=MAX_HEARTBEAT_MS).contains(&ms) {
                    return Err(format!("{HEARTBEAT} is 1 ms to 60 s, not {ms} ms"));
                }
                // A Node starting its cluster records it before any change, as its level.
                if self.replication_heartbeat_ms.replace(ms) == Some(ms) || self.version == 0 {
                    return Ok(self.version);
                }
            }
            Change::HeartbeatInUse { node, timing } => {
                if let Some(why) = self.refuses_below_level(Level::HEARTBEAT, HEARTBEAT) {
                    return Err(why);
                }
                if !self.nodes.contains_key(&node) {
                    return Err(format!("no Node {node} in the cluster"));
                }
                let Timing {
                    heartbeat_ms: h,
                    election_ms: e,
                } = timing;
                if !(1..=MAX_HEARTBEAT_MS).contains(&h) || !(h..=MAX_HEARTBEAT_MS).contains(&e) {
                    return Err(format!("a timing is 1 ms to 60 s, its heartbeat no longer than the value its election timeouts are reckoned from, not {h} ms and {e} ms"));
                }
                // The choice is made here, one at a time, so that every pair of timings
                // committed is safe whatever a Node's report lags (replication design
                // section 11): a Node runs the timing it proposed only once it is committed.
                let others = (self.heartbeats_in_use.iter())
                    .filter(|(id, _)| **id != node && self.nodes.contains_key(id));
                if let Some((other, t)) = others.into_iter().find(|(_, t)| !timing.safe_with(**t)) {
                    let (oh, oe) = (t.heartbeat_ms, t.election_ms);
                    return Err(format!("a heartbeat of {h} ms, election timeouts reckoned from {e} ms, is not safe with Node {other}'s {oh} ms and {oe} ms"));
                }
                if self.heartbeats_in_use.insert(node, timing) == Some(timing) || self.version == 0
                {
                    return Ok(self.version);
                }
            }
            Change::ReplaceDataReplica {
                id,
                shard,
                node,
                supersedes,
            } => {
                if let Some(why) = self.refuses_below_level(Level::REPLICATION, REPLICATED) {
                    return Err(why);
                }
                let held = self.held();
                let c = self.find(id, CollectionState::Active)?;
                let s = shard_of(c, shard)?;
                if !s.data_replicas.contains(&node) {
                    return Err(format!(
                        "Shard {shard} of {id} has no Data Replica on {node}"
                    ));
                }
                // A Move handed over only finishes: another Node takes the place of a destination
                // that drains or left the cluster, as for a drain.
                let handed = (s.moving.as_ref()).is_some_and(|m| {
                    m.source == node
                        && m.step == MoveStep::HandedOver
                        && Some(m.destination) == supersedes
                });
                if held.contains_key(&node) && !handed {
                    return Err(format!(
                        "Node {node} is in the cluster and not draining: its Data Replica stays"
                    ));
                }
                if let Some(m) = s.moving.as_ref().filter(|m| m.source != node) {
                    return Err(format!(
                        "Shard {shard} of {id} lists Move {} from Node {}: one at a time",
                        m.id, m.source
                    ));
                }
                match s.replacements.first_key_value() {
                    Some((x, _)) if *x != node => {
                        return Err(format!(
                            "Shard {shard} of {id} replaces its Data Replica on {x}: one at a time"
                        ))
                    }
                    Some((_, y)) if held.contains_key(y) => {
                        return Err(format!("Node {y}, not draining, replaces it already"))
                    }
                    _ => {}
                }
                // Read from an earlier Catalog: its Primary Replica may have made the Node
                // chosen since a Data Replica already.
                let replacing = s.replacements.get(&node).copied();
                if replacing != supersedes {
                    return Err(format!("Shard {shard} of {id} lists {replacing:?} as replacing its Data Replica on {node}, not {supersedes:?}: proposed from an earlier Catalog"));
                }
                // The first of the fewest, by id, of the Nodes not draining that hold no Replica
                // of it; else of those holding its Search-only Replicas.
                let fewest = |placed: &dyn Fn(&Uuid) -> bool| {
                    let held = held.iter().filter(|(n, _)| placed(n));
                    held.min_by_key(|(_, k)| **k).map(|(n, _)| *n)
                };
                let by = fewest(&|n| !s.placement.contains(n))
                    .or_else(|| fewest(&|n| s.search_only_replicas.contains_key(n)))
                    .ok_or_else(|| format!("no Node not draining can replace the Data Replica of Shard {shard} of {id} on {node}: each holds a Data Replica of it"))?;
                if let Some((_, gone)) = s.replacements.pop_first() {
                    s.placement.remove(&gone);
                }
                // The Move from it, if any, is now a replacement as a drain's.
                s.moving = None;
                // Its Search-only Replica is promoted in place: placed still, its Node reopens it
                // under its own id over the same state (`coordinator::search_only`), and another
                // is placed once the promotion is reported (`Change::SearchOnlyPlaced`).
                if let Some(incarnation) = s.search_only_replicas.remove(&by) {
                    s.forget(incarnation);
                }
                s.replacements.insert(node, by);
                // As for a Search-only Replica removed.
                c.activate(&BTreeSet::new());
                c.version = version;
            }
            Change::ReplacementEmpty { id, shard, node } => {
                if let Some(why) = self.refuses_below_level(Level::REPLICATION, REPLICATED) {
                    return Err(why);
                }
                let c = self.find(id, CollectionState::Active)?;
                let s = shard_of(c, shard)?;
                if !s.replacements.values().any(|y| *y == node) || s.placement.contains(&node) {
                    return Err(format!(
                        "Shard {shard} of {id} lists Node {node} as replacing none of its Data Replicas, not placed yet"
                    ));
                }
                s.placement.insert(node);
                if let Some(m) = s.moving.as_mut().filter(|m| m.destination == node) {
                    m.step = MoveStep::CatchUp;
                }
                c.version = version;
            }
            Change::DataReplicaReplaced {
                id,
                shard,
                node,
                by,
            } => {
                if let Some(why) = self.refuses_below_level(Level::REPLICATION, REPLICATED) {
                    return Err(why);
                }
                let c = self.find(id, CollectionState::Active)?;
                let s = shard_of(c, shard)?;
                if s.replacements.get(&node) != Some(&by) {
                    return Err(format!(
                        "Shard {shard} of {id} lists no Node {by} replacing its Data Replica on {node}"
                    ));
                }
                s.replacements.remove(&node);
                s.data_replicas.remove(&node);
                s.data_replicas.insert(by);
                s.placement.remove(&node);
                s.placement.insert(by);
                if s.moving.as_ref().is_some_and(|m| m.source == node) {
                    s.moving = None;
                }
                // Its Node may replace a Data Replica of the Shard again, its Replica empty. One
                // lost and rebuilt keeps what it reported since it was placed again.
                if node != by {
                    s.forget(node);
                }
                c.version = version;
            }
            Change::ShardIndexesActive {
                id,
                shard,
                replica,
                generation,
                primary_term,
                definitions,
            } => {
                if let Some(why) = self.refuses_below_level(Level::REPLICATION, REPLICATED) {
                    return Err(why);
                }
                let c = self.find(id, CollectionState::Active)?;
                let mut reported = c.clone();
                let s = shard_of(&mut reported, shard)?;
                if !s.replica_ids().contains(&replica) {
                    return Err(format!("Shard {shard} of {id} places no Replica {replica}"));
                }
                let held = match s.indexed.get(&replica) {
                    Some((g, _)) if *g > generation => {
                        return Err(format!("Replica {replica} of Shard {shard} of {id} reported its Replica generation {g}, not {generation}"));
                    }
                    Some((g, held)) if *g == generation => held.clone(),
                    _ => BTreeSet::new(),
                };
                s.indexed
                    .insert(replica, (generation, &held | &definitions));
                if let Some(term) = primary_term {
                    let data = s.data_replicas.contains(&replica);
                    match s.reported_primary {
                        _ if !data => {
                            return Err(format!("Replica {replica} of Shard {shard} of {id} is no Data Replica: never its Primary Replica"));
                        }
                        Some((t, p)) if t > term || (t == term && p != replica) => {
                            return Err(format!("Shard {shard} of {id} had Replica {p} report as its Primary Replica at Raft term {t}: Replica {replica} at {term} is not"));
                        }
                        _ => s.reported_primary = Some((term, replica)),
                    }
                }
                let activated = reported.activate(&BTreeSet::new());
                if !activated && reported == *c {
                    return Err(format!(
                        "Replica {replica} of Shard {shard} of {id} reports nothing new"
                    ));
                }
                // Only an activation is for the Nodes to act on: they retire the predecessor.
                if activated {
                    reported.version = version;
                }
                *c = reported;
            }
            Change::SearchOnlyPlaced { id, shard } => {
                if let Some(why) = self.refuses_below_level(Level::REPLICATION, REPLICATED) {
                    return Err(why);
                }
                let held = self.held();
                let c = self.find(id, CollectionState::Active)?;
                let wanted = c.search_only_wanted();
                let s = shard_of(c, shard)?;
                if let Some(m) = &s.moving {
                    return Err(format!(
                        "Shard {shard} of {id} lists Move {}: one change at a time",
                        m.id
                    ));
                }
                if let Some((x, y)) = s.replacements.first_key_value() {
                    return Err(format!("Shard {shard} of {id} replaces its Data Replica on {x} by {y}: one change at a time"));
                }
                let staying = (s.search_only_replicas.keys()).filter(|n| held.contains_key(n));
                if staying.count() >= wanted {
                    return Err(format!("Shard {shard} of {id} holds the {wanted} Search-only Replicas its Collection asks on Nodes not draining"));
                }
                let node = Self::free_for(&held, s).ok_or_else(|| format!("no Node not draining is free to hold a Search-only Replica of Shard {shard} of {id}: each holds a Replica of it"))?;
                s.placement.insert(node);
                (s.search_only_replicas).insert(node, incarnation(id, shard, node, version));
                c.version = version;
            }
            Change::DataReplicaLost { id, shard, node } => {
                if let Some(why) = self.refuses_below_level(Level::REPLICATION, REPLICATED) {
                    return Err(why);
                }
                let c = self.find(id, CollectionState::Active)?;
                let s = shard_of(c, shard)?;
                if !s.rebuilds(node) || s.search_only_replicas.contains_key(&node) {
                    return Err(format!("Shard {shard} of {id} places on Node {node} no Data Replica its group takes back, nor the Replica of a Node replacing one"));
                }
                if s.data_replicas.contains(&node) {
                    if let Some(m) = &s.moving {
                        return Err(format!(
                            "Shard {shard} of {id} lists Move {}: one change at a time",
                            m.id
                        ));
                    }
                    let other = (s.replacements.iter()).find(|(x, y)| (**x, **y) != (node, node));
                    if let Some((x, y)) = other {
                        return Err(format!("Shard {shard} of {id} replaces its Data Replica on {x} by {y}: one change at a time"));
                    }
                    s.replacements.insert(node, node);
                }
                s.placement.remove(&node);
                s.forget(node);
                // As for a Replica removed: one a pending definition waited for is gone.
                c.activate(&BTreeSet::new());
                c.version = version;
            }
            Change::GroupStartedAnew {
                id,
                shard,
                read,
                shard_incarnation,
                from,
            } => {
                if let Some(why) = self.refuses_below_level(Level::REPLICATION, REPLICATED) {
                    return Err(why);
                }
                let (StartedFrom::Survivor { node } | StartedFrom::Nothing { node }) = from;
                let state = self.nodes.get(&node).map(|n| n.state);
                let c = self.find(id, CollectionState::Active)?;
                let held = c.version;
                let s = shard_of(c, shard)?;
                if held != read {
                    return Err(changed_since(id, held, read));
                }
                if shard_incarnation <= s.shard_incarnation {
                    return Err(format!(
                        "Shard {shard} of {id} runs under Shard incarnation {}: its group does not start anew under {shard_incarnation}",
                        s.shard_incarnation
                    ));
                }
                if shard_incarnation > u64::MAX >> INCARNATION_SHIFT {
                    return Err(format!(
                        "Shard incarnation {shard_incarnation} is past the last whose terms fit"
                    ));
                }
                match (state, from) {
                    (None, _) => return Err(format!("no Node {node} in the cluster")),
                    (Some(NodeState::Draining), StartedFrom::Nothing { .. }) => {
                        return Err(format!("Node {node} is draining"))
                    }
                    _ => {}
                }
                s.data_replicas = BTreeSet::from([node]);
                s.search_only_replicas.clear();
                s.moving = None;
                s.indexed.clear();
                s.reported_primary = None;
                (s.shard_incarnation, s.started_from) = (shard_incarnation, Some(from));
                (s.placement, s.replacements) = match from {
                    StartedFrom::Survivor { .. } => (BTreeSet::from([node]), BTreeMap::new()),
                    // Placed once it reports it holds none of the Shard, as a Node replacing a
                    // Data Replica, here itself.
                    StartedFrom::Nothing { .. } => {
                        (BTreeSet::new(), BTreeMap::from([(node, node)]))
                    }
                };
                if let StartedFrom::Nothing { .. } = from {
                    s.reset = Some(version);
                }
                c.version = version;
            }
            Change::GroupStarted {
                id,
                shard,
                node,
                shard_incarnation,
            } => {
                if let Some(why) = self.refuses_below_level(Level::REPLICATION, REPLICATED) {
                    return Err(why);
                }
                let c = self.find(id, CollectionState::Active)?;
                let s = shard_of(c, shard)?;
                if !s.starts_empty(node) || s.shard_incarnation != shard_incarnation {
                    return Err(format!(
                        "Shard {shard} of {id} awaits no start of its group from nothing on Node {node} under Shard incarnation {shard_incarnation}"
                    ));
                }
                s.placement.insert(node);
                c.version = version;
            }
            Change::DataReplicaPlaced { id, shard, node } => {
                if let Some(why) = self.refuses_below_level(Level::REPLICATION, REPLICATED) {
                    return Err(why);
                }
                let state = self.nodes.get(&node).map(|n| n.state);
                let c = self.find(id, CollectionState::Active)?;
                let wanted = c.data_replicas as usize;
                let s = shard_of(c, shard)?;
                if let Some(m) = &s.moving {
                    return Err(format!(
                        "Shard {shard} of {id} lists Move {}: one change at a time",
                        m.id
                    ));
                }
                if let Some((x, y)) = s.replacements.first_key_value() {
                    return Err(format!("Shard {shard} of {id} replaces its Data Replica on {x} by {y}: one change at a time"));
                }
                if s.data_replicas.len() >= wanted {
                    return Err(format!(
                        "Shard {shard} of {id} holds the {wanted} Data Replicas its Collection asks"
                    ));
                }
                if state != Some(NodeState::Active) || s.placement.contains(&node) {
                    return Err(format!("Node {node} is out of the cluster, draining or holds a Replica of Shard {shard} of {id}"));
                }
                s.data_replicas.insert(node);
                s.replacements.insert(node, node);
                c.version = version;
            }
        }
        self.version = version;
        Ok(version)
    }

    /// Places Move `(id, shard)`'s replicated Shard's Replica on `source` on `destination`
    /// ([`Change::StartMove`]), the Move listed under `version`.
    fn start_replicated_move(
        &mut self,
        (id, shard): (Uuid, u32),
        source: Option<Uuid>,
        destination: Uuid,
        version: u64,
    ) -> Result<(), String> {
        if let Some(why) = self.refuses_below_level(Level::REPLICATION, REPLICATED) {
            return Err(why);
        }
        let state = self.nodes.get(&destination).map(|n| n.state);
        let c = self.find(id, CollectionState::Active)?;
        let s = (c.shards.iter_mut().find(|s| s.shard_id == shard))
            .ok_or_else(|| format!("Collection {id} has no Shard {shard}"))?;
        let named = format!("Shard {shard} of Collection {id}");
        if !s.replicated() {
            return Err(format!(
                "{named} has one Replica: its Move is from its Primary Replica, naming no source"
            ));
        }
        let Some(source) = source else {
            return Err(format!("{named} is replicated: a Move of it names its source, the Node whose Replica it replaces"));
        };
        // shortcut: no check of the releases of its source and destination, as a Move of a Shard
        // of one Replica has (`Catalog::refuses_move`): a new Replica joins a group whose Nodes
        // may run another release already; check them with the hardening (thoth-ng-5eyq.26.21).
        match state {
            None => return Err(format!("no Node {destination} in the cluster")),
            Some(NodeState::Draining) => return Err(format!("Node {destination} is draining")),
            Some(NodeState::Active) => {}
        }
        if let Some(m) = &s.moving {
            return Err(format!(
                "{named} is moving already: Move {} to Node {}",
                m.id, m.destination
            ));
        }
        if let Some((x, y)) = s.replacements.first_key_value() {
            return Err(format!(
                "{named} replaces its Data Replica on {x} by {y}: one at a time"
            ));
        }
        if s.data_replicas.len() == 1 {
            return Err(format!(
                "{named} has one Data Replica, its Replication group started anew: move its Replicas once it has the others its Collection asks"
            ));
        }
        if source == destination || s.data_replicas.contains(&destination) {
            return Err(format!(
                "Node {destination} holds a Data Replica of {named}"
            ));
        }
        let step = if s.data_replicas.contains(&source) {
            s.replacements.insert(source, destination);
            // Promoted in place, as a drained one's replacement may be: its Node reopens it under
            // its own id over the same state.
            match s.search_only_replicas.remove(&destination) {
                Some(incarnation) => {
                    s.forget(incarnation);
                    MoveStep::CatchUp
                }
                None => MoveStep::Bootstrap,
            }
        } else if s.search_only_replicas.contains_key(&source) {
            if s.placement.contains(&destination) {
                return Err(format!("Node {destination} holds a Replica of {named}"));
            }
            s.placement.insert(destination);
            let replica = incarnation(id, shard, destination, version);
            s.search_only_replicas.insert(destination, replica);
            MoveStep::CatchUp
        } else {
            return Err(format!("Node {source} holds no Replica of {named}"));
        };
        s.moving = Some(Move {
            id: version,
            source,
            destination,
            step,
        });
        // A Search-only Replica promoted in place may be one a pending definition waited for.
        c.activate(&BTreeSet::new());
        c.version = version;
        Ok(())
    }

    /// The Node a Search-only Replica of Shard `s` is placed on anew
    /// ([`Change::SearchOnlyPlaced`]): the first of the fewest, by id, of the Nodes not draining
    /// that hold no Replica of it and replace none of its Data Replicas, as a create places one.
    pub fn search_only_free(&self, s: &ShardRange) -> Option<Uuid> {
        Self::free_for(&self.held(), s)
    }

    /// The Node a Data Replica of Shard `s` is placed on, one short ([`Change::DataReplicaPlaced`]):
    /// as [`Catalog::search_only_free`], but for the Nodes `down`, on which its group would wait.
    pub fn data_replica_free(&self, s: &ShardRange, down: &BTreeSet<Uuid>) -> Option<Uuid> {
        let mut held = self.held();
        held.retain(|n, _| !down.contains(n));
        Self::free_for(&held, s)
    }

    /// [`Catalog::search_only_free`], of the Nodes `held` ([`Catalog::held`]).
    fn free_for(held: &BTreeMap<Uuid, usize>, s: &ShardRange) -> Option<Uuid> {
        let replacing = |n: &Uuid| s.replacements.values().any(|y| y == n);
        let free = held
            .iter()
            .filter(|(n, _)| !s.placement.contains(n) && !replacing(n));
        free.min_by_key(|(_, k)| **k).map(|(n, _)| *n)
    }

    /// By Node not draining, the Replicas the Placements place on it.
    fn held(&self) -> BTreeMap<Uuid, usize> {
        let active = (self.nodes.iter()).filter(|(_, n)| n.state == NodeState::Active);
        let mut held: BTreeMap<Uuid, usize> = active.map(|(id, _)| (*id, 0)).collect();
        let shards = self.collections.iter().flat_map(|c| &c.shards);
        for id in shards.flat_map(|s| &s.placement) {
            if let Some(n) = held.get_mut(id) {
                *n += 1;
            }
        }
        held
    }

    /// The timing the Node `node`, whose own setting is `file` milliseconds
    /// (`server.replication_heartbeat`), starts its Replication groups with, which they keep
    /// until it restarts (replication design section 11): its own setting in a Catalog that
    /// records no heartbeat, as before; the Catalog's alone once every other Node reports a timing
    /// that value fits (a heartbeat no longer, election timeouts reckoned from no less); else,
    /// a change of it rolling out, the shortest heartbeat and the longest value to reckon the
    /// election timeouts from, of the Catalog's and the others', so that no Replica's election
    /// comes due between its Primary Replica's heartbeats whatever mix of Nodes runs. Safe with
    /// every other Node's timing in this Catalog ([`Timing::safe_with`]): what the Node proposes
    /// ([`Change::HeartbeatInUse`]), and runs once committed (`groups::decide`).
    ///
    /// shortcut: a Node that reports no timing is taken to run no group, as one does that
    /// committed none; but one whose groups started before the cluster level let it commit one
    /// runs them meanwhile; have such a Node commit before the level lets the heartbeat change,
    /// if a cluster upgraded with Collections needs it (thoth-ng-5eyq.26).
    ///
    /// shortcut: a Node lost and never removed keeps its timing here, which keeps every Node
    /// that starts on a pair while it is not the Catalog's value, until it is removed
    /// (`DELETE /cluster/nodes/{id}`, which drops it) (thoth-ng-5eyq.26).
    pub fn timing(&self, node: Uuid, file: u64) -> Timing {
        let Some(set) = self.replication_heartbeat_ms else {
            return Timing::of(file);
        };
        let others: Vec<Timing> = (self.heartbeats_in_use.iter())
            .filter(|(id, _)| **id != node && self.nodes.contains_key(id))
            .map(|(_, timing)| *timing)
            .collect();
        if others
            .iter()
            .all(|t| t.heartbeat_ms <= set && set <= t.election_ms)
        {
            return Timing::of(set);
        }
        Timing {
            heartbeat_ms: others.iter().map(|t| t.heartbeat_ms).fold(set, u64::min),
            election_ms: others.iter().map(|t| t.election_ms).fold(set, u64::max),
        }
    }

    /// Whether every Node of the cluster runs the release `level` or a later one: the release
    /// gate (clustering design section 13.5). Whatever a Node of an earlier release cannot read
    /// (a new variant of a [`Change`], of a message or of a shard op, a new record kind, a field
    /// whose loss changes what a Node does) is proposed, set or sent only where this holds for
    /// the release that adds it. A Catalog a Node holds may be behind the cluster's, and the
    /// level only rises: where it holds here, it holds in the cluster. A call refused where it
    /// does not hold says so with [`Catalog::refuses_below_level`].
    pub fn at_least(&self, level: Level) -> bool {
        self.level >= Some(level)
    }

    /// The level the Leader, itself running `release`, raises the cluster to, if any: the
    /// earliest release the Nodes record, or its own if that is earlier, when above the level
    /// held. None while a Node records no release, or one that is not a version; and none below
    /// [`Level::FIRST`], as a Node of an earlier release does not read the change.
    pub fn level_due(&self, release: &str) -> Option<Level> {
        let recorded = |n: &NodeRecord| n.addr.release.as_deref().and_then(Level::of);
        let earliest = self.nodes.values().map(recorded).min()??;
        let due = earliest.min(Level::of(release)?);
        (due >= Level::FIRST && Some(due) > self.level).then_some(due)
    }

    /// The level an operator's raise makes on a Node running `release` (`POST /cluster/level`):
    /// the level due ([`Catalog::level_due`]), or none when the level held is at `release`'s
    /// already. Refused, before anything is proposed, while no level is due as a Node records a
    /// release earlier than `release`, or none: that Node may not read the change.
    pub fn level_to_raise(&self, release: &str) -> Result<Option<Level>, String> {
        if let Some(due) = self.level_due(release) {
            return Ok(Some(due));
        }
        let Some(own) = Level::of(release).filter(|own| Some(*own) > self.level) else {
            return Ok(None);
        };
        match self.behind(own) {
            Some(why) => Err(format!("{why}: the cluster level is not raised to {own}")),
            None => Ok(None),
        }
    }

    /// The refusal of `what`, which the release `level` adds, while the cluster level is below
    /// it ([`Catalog::at_least`] false), saying what lifts it: the Node that runs an earlier
    /// release, to upgrade; or, every Node running `level` or a later one, the operator's raise,
    /// which `server.raise_cluster_level: manual` waits for. None at or above `level`. Stage 2's
    /// refusals give it, one text for each (clustering design section 13.5).
    pub fn refuses_below_level(&self, level: Level, what: &str) -> Option<String> {
        if self.at_least(level) {
            return None;
        }
        let held = self.level.map_or("not set".into(), |l| l.to_string());
        Some(match self.behind(level) {
            Some(why) => format!(
                "the cluster level is {held}: {why}: start it on release {level} or a later one to use {what}"
            ),
            None => format!(
                "the cluster level is {held}: every Node runs release {level} or a later one: raise it with POST /cluster/level to use {what}"
            ),
        })
    }

    /// That a Node runs a release earlier than `level`, the first by id, if one does
    /// ([`earlier`]).
    fn behind(&self, level: Level) -> Option<String> {
        let mut nodes = self.nodes.iter();
        nodes.find_map(|(id, n)| earlier(*id, n.addr.release.as_deref(), level))
    }

    /// Why the Node `node`, running `release`, neither joins the cluster nor is recorded at its
    /// start, if it is not: its release is earlier than the cluster level, not recorded, or not
    /// a version. Never before a level is set.
    pub fn refuses_release(&self, node: Uuid, release: Option<&str>) -> Option<String> {
        let level = self.level?;
        let why = earlier(node, release, level)?;
        Some(format!(
            "{why}, the cluster level: start it on release {level} or a later one"
        ))
    }

    /// Why a Move between the Nodes `source` and `destination` is refused, if it is: either
    /// records no release, or they record different releases whose pair
    /// [`Catalog::moves_between`] does not hold. Read by a Move's start when applied, and by its
    /// source before it fences for the hand-over (clustering design sections 8 and 13.5).
    pub fn refuses_move(&self, source: Uuid, destination: Uuid) -> Option<String> {
        let release = |n: &Uuid| self.nodes.get(n).and_then(|r| r.addr.release.clone());
        let (from, to) = (release(&source), release(&destination));
        if let (Some(a), Some(b)) = (&from, &to) {
            let mut pair = [a.clone(), b.clone()];
            pair.sort();
            if a == b || self.moves_between.contains(&pair) {
                return None;
            }
        }
        let runs = |r: Option<String>| {
            r.map_or("a release not recorded".into(), |r| format!("release {r}"))
        };
        Some(format!(
            "Node {source} runs {} and Node {destination} {}: a Move between Nodes of different releases is refused",
            runs(from),
            runs(to)
        ))
    }

    /// The Node that trains `c`'s Codebooks: the one holding the Primary Replica of its
    /// lowest-numbered Shard, a Node alone in its Catalog too (clustering design section 7.3);
    /// for a Collection whose Shards run Replication groups, the lowest Node id among that
    /// Shard's Data Replicas ([`ShardRange::trainers`]). None while that Shard has no Primary
    /// Replica.
    pub fn trainer(&self, c: &Collection) -> Option<Uuid> {
        c.shards
            .iter()
            .min_by_key(|s| s.shard_id)?
            .trainers()
            .next()
    }

    /// The Node that trains a first Codebook version of `c` while the Nodes `down` are counted
    /// down by the Leader: the first of the Shards' [`ShardRange::trainers`], lowest-numbered
    /// Shard first, on none of them nor out of the cluster, as a Node lost for good still placed
    /// (thoth-ng-5eyq.102), so the one holding the Primary Replica of the lowest Shard
    /// whose Primary Replica is up, or the next Data Replica up of a replicated Collection; the
    /// trainer when it is not down (clustering design section 7.3). A trainer lost before naming
    /// a version is so stood in for, no Primary Replica moving; a version named, nothing
    /// retrains until it returns.
    pub fn stand_in(&self, c: &Collection, down: &BTreeSet<Uuid>) -> Option<Uuid> {
        let mut shards: Vec<&ShardRange> = c.shards.iter().collect();
        shards.sort_by_key(|s| s.shard_id);
        let mut trainers = shards.into_iter().flat_map(ShardRange::trainers);
        trainers.find(|n| self.nodes.contains_key(n) && !down.contains(n))
    }

    /// Places each of `c`'s Shards on the active Node holding the fewest Replicas, the lowest
    /// Node id breaking ties ([`ShardRange::place`], clustering design section 6.4); one with
    /// `data_replicas` above 1 on that many such Nodes, each taken in turn by the same rule and
    /// never two of one Shard on one Node, as its Placement and its Data Replicas
    /// ([`ShardRange::data_replicas`]). It reads only this Catalog, so every Node applying the
    /// change places alike. Without a Node, places none.
    fn place(&self, c: &mut Collection) {
        let mut held = self.held();
        // The first of the fewest, in id order, of the Nodes a Shard is not on yet.
        let mut take = |placed: &BTreeSet<Uuid>| {
            let fewest = (held.iter_mut())
                .filter(|(id, _)| !placed.contains(*id))
                .min_by_key(|(_, n)| **n);
            fewest.map(|(&id, n)| {
                *n += 1;
                id
            })
        };
        let version = self.version + 1;
        for shard in &mut c.shards {
            let mut placed = BTreeSet::new();
            while placed.len() < c.data_replicas.max(1) as usize {
                let Some(id) = take(&placed) else { break };
                placed.insert(id);
            }
            match (c.data_replicas, placed.first()) {
                (_, None) => return,
                (0 | 1, Some(&id)) => shard.place(id),
                (_, Some(_)) => {
                    shard.placement.clone_from(&placed);
                    shard.data_replicas = placed;
                }
            }
            // Its Search-only Replicas, by the same rule, on Nodes its Data Replicas are not on.
            let search = c.search_replicas.unwrap_or(0) as usize;
            while shard.placement.len() < search {
                let Some(node) = take(&shard.placement) else {
                    break;
                };
                shard.placement.insert(node);
                let replica = incarnation(c.id, shard.shard_id, node, version);
                shard.search_only_replicas.insert(node, replica);
            }
        }
    }

    /// The refusal below [`Level::REPLICATION`] of a create of `data_replicas` Data Replicas and
    /// `search_replicas` Replicas per Shard, or of a change of such a Collection, when they make
    /// it replicated: more than one Data Replica, or Search-only Replicas beside them.
    pub fn refuses_replicated(
        &self,
        data_replicas: u32,
        search_replicas: Option<u32>,
    ) -> Option<String> {
        let replicated = data_replicas > 1 || search_replicas.is_some_and(|s| s > data_replicas);
        replicated.then(|| self.refuses_below_level(Level::REPLICATION, REPLICATED))?
    }

    /// Why a create of `data_replicas` Data Replicas per Shard is refused, if it is: none, or
    /// more than the Nodes not draining, as two of one Shard never share a Node. One is always
    /// taken, by a Node alone too.
    pub fn refuses_data_replicas(&self, data_replicas: u32) -> Option<String> {
        let active = (self.nodes.values())
            .filter(|n| n.state == NodeState::Active)
            .count();
        match data_replicas {
            0 => Some("`data_replicas` is at least 1".into()),
            1 => None,
            n if n as usize > active => Some(format!(
                "`data_replicas` is {n}, more than the {active} Nodes of the cluster not draining: two Data Replicas of a Shard never share a Node"
            )),
            _ => None,
        }
    }

    /// Takes out each `dropping` Collection no Placement of which names a Node of the cluster:
    /// its drop is finished, as a lost Node, out of the cluster, never reports. Applied with a
    /// drop, a report ([`Change::Dropped`]) and a membership that takes Nodes out.
    pub(crate) fn take_out_dropped(&mut self) {
        let nodes = &self.nodes;
        let held = |c: &Collection| {
            let mut placed = c.shards.iter().flat_map(|s| &s.placement);
            placed.any(|n| nodes.contains_key(n))
        };
        (self.collections).retain(|c| c.state != CollectionState::Dropping || held(c));
    }

    /// Places the Shards of the Collections that have none: those of a Server of before, when
    /// the change that records the Node that started the cluster is applied, so on that Node.
    pub(crate) fn place_unplaced(&mut self) {
        for at in 0..self.collections.len() {
            let mut c = self.collections[at].clone();
            if c.shards.iter().any(|s| s.placement.is_empty()) {
                self.place(&mut c);
                self.collections[at] = c;
            }
        }
    }

    /// Why the Node `node` cannot leave the cluster, if it cannot: it is not draining, so a
    /// create may place a Shard on it meanwhile, a Placement names it, or it replaces a Data
    /// Replica ([`ShardRange::replacements`]).
    pub fn removable(&self, node: Uuid) -> Result<(), String> {
        self.drains(node)?;
        let (mut held, mut replicated, mut search_only) = (Vec::new(), Vec::new(), Vec::new());
        let mut replacing = Vec::new();
        let shards = (self.collections.iter()).flat_map(|c| c.shards.iter().map(move |s| (c, s)));
        for (c, s) in shards {
            let shard = format!("`{}` ({}) Shard {}", c.name, c.id, s.shard_id);
            if s.replacements.values().any(|y| *y == node) {
                replacing.push(shard);
                continue;
            }
            if !s.placement.contains(&node) {
                continue;
            }
            match (s.replicated(), s.search_only_replicas.contains_key(&node)) {
                (true, true) => search_only.push(shard),
                (true, false) => replicated.push(shard),
                (false, _) => held.push(shard),
            }
        }
        // Each group's Primary Replica replaces it, and reports it once its Membership did.
        if !replicated.is_empty() {
            return Err(format!(
                "Node {node} holds Data Replicas of the replicated Shards {}, which their Replication groups replace as it drains, each by a Node in the cluster, not draining, that holds no Data Replica of its Shard, so one must be there or join: try again once they have; if it is lost for good, remove it as lost (`?lost=true`)",
                replicated.join(", ")
            ));
        }
        // Each group's Primary Replica chooses another in its place, as it drains.
        if !replacing.is_empty() {
            return Err(format!(
                "Node {node} replaces Data Replicas of the replicated Shards {}, which their Replication groups give to other Nodes as it drains, each a Node in the cluster, not draining, that holds no Data Replica of its Shard, so one must be there or join: try again once they have",
                replacing.join(", ")
            ));
        }
        // Each group's Primary Replica takes it out of its Membership, and reports it.
        if !search_only.is_empty() {
            return Err(format!(
                "Node {node} holds Search-only Replicas of the replicated Shards {}, which their Replication groups take out as it drains: try again once they have",
                search_only.join(", ")
            ));
        }
        match held.is_empty() {
            true => Ok(()),
            false => Err(format!(
                "Node {node} holds Replicas of the Shards {}: move them off first",
                held.join(", ")
            )),
        }
    }

    fn drains(&self, node: Uuid) -> Result<(), String> {
        let state = self.nodes.get(&node).map(|n| n.state);
        match state == Some(NodeState::Draining) {
            true => Ok(()),
            false => Err(format!(
                "Node {node} is not draining: mark it draining first"
            )),
        }
    }

    /// Why the Node `node`, which an operator says is lost for good, cannot leave the cluster, if
    /// it cannot, `down` the Nodes the Leader counts down (thoth-ng-5eyq.102). Unlike
    /// [`Catalog::removable`], the Replicas it holds of replicated Shards do not keep it: with no
    /// Node free to replace them it could never leave, nor its machine join again at its address,
    /// its disk empty. Each Shard's group replaces them once a Node can, as after a recovery.
    ///
    /// Refused where a copy it may still hold would be needed: a Shard of one copy, or one whose
    /// other Data Replicas, up and not being rebuilt, are no majority, whichever Replica it holds:
    /// a Search-only Replica may hold writes the Data Replica left does not. None of a Collection
    /// being dropped is needed.
    pub fn removable_lost(&self, node: Uuid, down: &BTreeSet<Uuid>) -> Result<(), String> {
        self.drains(node)?;
        if !down.contains(&node) {
            return Err(format!("Node {node} is up: it is not lost"));
        }
        let (mut only, mut short) = (Vec::new(), Vec::new());
        let kept = (self.collections.iter()).filter(|c| c.state != CollectionState::Dropping);
        for (c, s) in kept.flat_map(|c| c.shards.iter().map(move |s| (c, s))) {
            if !s.placement.contains(&node) && !s.replacements.values().any(|y| *y == node) {
                continue;
            }
            let serves = |n: &&Uuid| {
                let rebuilt = s.replacements.get(n) == Some(*n);
                **n != node && self.nodes.contains_key(n) && !down.contains(n) && !rebuilt
            };
            let shard = format!("`{}` ({}) Shard {}", c.name, c.id, s.shard_id);
            if !s.replicated() {
                only.push(shard);
            } else if s.data_replicas.iter().filter(serves).count() * 2 <= s.data_replicas.len() {
                short.push(shard);
            }
        }
        if !only.is_empty() {
            return Err(format!(
                "Node {node} holds the only copy of the Shards {}: reset each, or drop its Collection, first",
                only.join(", ")
            ));
        }
        match short.is_empty() {
            true => Ok(()),
            false => Err(format!(
                "Node {node} holds Replicas of the replicated Shards {}, whose other Data Replicas that are up are no majority: bring theirs back up, or recover each Shard, first",
                short.join(", ")
            )),
        }
    }

    /// The version of the active Collection `id`, its Shard `shard` and the Move `move_id` that
    /// Shard lists, for a change that moves the Move on.
    fn listed_move(
        &mut self,
        id: Uuid,
        shard: u32,
        move_id: u64,
    ) -> Result<(&mut u64, &mut ShardRange, Move), String> {
        let c = self.find(id, CollectionState::Active)?;
        let s = (c.shards.iter_mut().find(|s| s.shard_id == shard))
            .ok_or_else(|| format!("Collection {id} has no Shard {shard}"))?;
        let m = (s.moving.clone()).filter(|m| m.id == move_id);
        let m = m.ok_or_else(|| format!("Shard {shard} of {id} lists no Move {move_id}"))?;
        Ok((&mut c.version, s, m))
    }

    fn find(&mut self, id: Uuid, state: CollectionState) -> Result<&mut Collection, String> {
        (self.collections.iter_mut())
            .find(|c| c.id == id && c.state == state)
            .ok_or_else(|| format!("no Collection {id} in the state {state:?}"))
    }

    /// Why a create of `search_replicas` Replicas per Shard beside `data_replicas` Data Replicas
    /// is refused, if it is: fewer than its Data Replicas, as each is one of them, or more than
    /// the Nodes not draining, as two of one Shard never share a Node.
    ///
    /// shortcut: a Shard of one Data Replica runs no Replication group, so takes no Search-only
    /// Replica; start one from its local copy (replication design section 9, "From one local
    /// copy to a group") at stage 4 (thoth-ng-5eyq.26).
    pub fn refuses_search_replicas(
        &self,
        data_replicas: u32,
        search_replicas: Option<u32>,
    ) -> Option<String> {
        let active = (self.nodes.values())
            .filter(|n| n.state == NodeState::Active)
            .count();
        match search_replicas? {
            s if s < data_replicas => Some(format!(
                "`search_replicas` is {s}, below `data_replicas`, {data_replicas}: each Data Replica is one of a Shard's Replicas"
            )),
            s if s == data_replicas => None,
            _ if data_replicas == 1 => Some(
                "`search_replicas` above a `data_replicas` of 1 asks for Search-only Replicas, which a Shard of one Data Replica does not take yet: it runs no Replication group"
                    .into(),
            ),
            s if s as usize > active => Some(format!(
                "`search_replicas` is {s}, more than the {active} Nodes of the cluster not draining: two Replicas of a Shard never share a Node"
            )),
            _ => None,
        }
    }

    /// Why a create's `activation_replicas` is refused, if it is: set for a Collection of one
    /// Data Replica per Shard, which activates a definition once every Node holding a Replica
    /// reports it, or not 1 to its Replicas per Shard (`search_replicas`, else `data_replicas`).
    pub fn refuses_activation_replicas(
        data_replicas: u32,
        search_replicas: Option<u32>,
        activation_replicas: Option<u32>,
    ) -> Option<String> {
        let replicas = search_replicas.unwrap_or(data_replicas);
        match activation_replicas? {
            _ if data_replicas <= 1 => Some(
                "`activation_replicas` is for a replicated Collection (`data_replicas` above 1): a Collection of one Data Replica per Shard activates a definition once every Node holding a Replica reports it"
                    .into(),
            ),
            n if n == 0 || n > replicas => Some(format!(
                "`activation_replicas` is {n}: 1 to the {replicas} Replicas of each Shard"
            )),
            _ => None,
        }
    }

    /// How many Nodes vote: the largest odd number the voter count and the Nodes allow
    /// (clustering design section 13).
    pub fn seats(&self) -> usize {
        self.voter_count.min(self.nodes.len()).saturating_sub(1) | 1
    }

    /// The Nodes that vote once the Leader `leader` has seated them: the voters, joined by the
    /// first joined non-voters while short of [`Catalog::seats`]; past it, the voters that joined
    /// most recently lose their seat, `leader` keeping its own.
    pub fn voters(&self, leader: Uuid) -> BTreeSet<Uuid> {
        let joined = |voter: bool| {
            let nodes = self.nodes.iter().filter(move |(_, n)| n.voter == voter);
            let mut nodes: Vec<(bool, u64, Uuid)> = nodes
                .map(|(id, n)| (*id != leader, n.joined, *id))
                .collect();
            nodes.sort_unstable();
            nodes.into_iter().map(|(_, _, id)| id)
        };
        let (seats, voters) = (
            self.seats(),
            self.nodes.values().filter(|n| n.voter).count(),
        );
        let waiting = joined(false).take(seats.saturating_sub(voters));
        joined(true).take(seats).chain(waiting).collect()
    }
}

/// That the Node `node`, running `release`, runs a release earlier than `level`, if it does: a
/// release not recorded, or one that is not a version, is earlier than every level.
fn earlier(node: Uuid, release: Option<&str>, level: Level) -> Option<String> {
    if release.and_then(Level::of) >= Some(level) {
        return None;
    }
    let runs = release.map_or("a release not recorded".into(), |r| format!("release {r}"));
    Some(format!("Node {node} runs {runs}, earlier than {level}"))
}

/// The rule for a Collection's name and a Tenant's: lowercase letters, digits, `-` and `_`, at
/// most 63 characters.
pub fn valid_name(name: &str) -> bool {
    (1..=63).contains(&name.len())
        && name
            .bytes()
            .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'-' || b == b'_')
}

/// `n` equal ranges covering the hash space, for Shards 1 to `n`. Ranges, not `hash mod n`: a
/// range can later be split without moving any other Shard's documents.
pub fn shard_ranges(n: u32) -> Vec<ShardRange> {
    let start = |i: u32| ((u128::from(i) << 64) / u128::from(n)) as u64;
    (0..n)
        .map(|i| ShardRange {
            shard_id: i + 1,
            hash_start: start(i),
            hash_end: if i + 1 == n {
                u64::MAX
            } else {
                start(i + 1) - 1
            },
            placement: BTreeSet::new(),
            primary_replica: None,
            primary_term: 0,
            in_sync: BTreeSet::new(),
            moving: None,
            reset: None,
            data_replicas: BTreeSet::new(),
            search_only_replicas: BTreeMap::new(),
            replacements: BTreeMap::new(),
            indexed: BTreeMap::new(),
            reported_primary: None,
            shard_incarnation: 0,
            started_from: None,
        })
        .collect()
}

/// Why a change made from Collection `id` at version `read` is refused once it holds `held`.
fn changed_since(id: Uuid, held: u64, read: u64) -> String {
    format!(
        "Collection {id} changed at version {held}, after the call read it at {read}: call again"
    )
}

/// Shard `shard` of the replicated Collection `c`, for a change to it; refused otherwise.
fn shard_of(c: &mut Collection, shard: u32) -> Result<&mut ShardRange, String> {
    let s = (c.shards.iter_mut()).find(|s| s.shard_id == shard && s.replicated());
    s.ok_or_else(|| format!("Collection {} has no replicated Shard {shard}", c.id))
}

/// Shard `shard` of `c`, which places a Search-only Replica on Node `node` under the Replica
/// incarnation `replica`, for a change to it; refused otherwise.
fn search_only(
    c: &mut Collection,
    shard: u32,
    node: Uuid,
    replica: Uuid,
) -> Result<&mut ShardRange, String> {
    let s = (c.shards.iter_mut()).find(|s| s.shard_id == shard);
    let s = s.ok_or_else(|| format!("Collection {} has no Shard {shard}", c.id))?;
    match s.search_only_replicas.get(&node) {
        Some(held) if *held == replica => Ok(s),
        held => Err(format!(
            "Shard {shard} places no Search-only Replica {replica} on Node {node}, but {held:?}"
        )),
    }
}

/// What [`Level::HEARTBEAT`] adds, as its refusals name it.
pub const HEARTBEAT: &str = "the Replication groups' heartbeat";

/// What [`Level::REPLICATION`] adds, as its refusals name it.
pub const REPLICATED: &str =
    "replicated Collections (`data_replicas` above 1, or `search_replicas` above it)";

impl Collection {
    /// The identity of the Shard at `at` in `shards`.
    pub fn identity(&self, at: usize) -> ShardIdentity {
        ShardIdentity {
            tenant_id: self.tenant_id,
            collection_id: self.id.as_u128(),
            shard_id: self.shards[at].shard_id,
        }
    }

    /// Every declared Index definition, once the field dictionary gave the declared fields
    /// `ids`, in the order of `fields`.
    pub fn definitions(&self, ids: &[u16]) -> Vec<IndexDefinition> {
        (self.fields.values().zip(ids))
            .flat_map(|(decl, id)| decl.definitions(*id))
            .collect()
    }

    /// Brings `active` and `reported` into line with the declared definitions: a definition
    /// every Node of an In-sync set has reported becomes active, in place of the one of its
    /// field and kind, or, for a replicated Collection, one every Shard holds as
    /// [`Self::shard_holds`] has it; an active definition neither declared nor serving in place
    /// of a declared one goes, and so do the reports of what is not pending, a replicated
    /// Shard's records with them once none is. Whether a definition became active. A Collection
    /// whose Shards are placed nowhere yet (a Server of before) is held by the Node alone,
    /// `alone`.
    fn activate(&mut self, alone: &BTreeSet<Uuid>) -> bool {
        let declared = self
            .declared_ids()
            .map_or_else(Vec::new, |ids| self.definitions(&ids));
        let replicated = self.shards.iter().any(ShardRange::replicated);
        let mut holders: BTreeSet<Uuid> = (self.shards.iter())
            .flat_map(|s| s.in_sync.iter().copied())
            .collect();
        if holders.is_empty() {
            holders.clone_from(alone);
        }
        let kind = |d: &IndexDefinition| (d.field_id, std::mem::discriminant(&d.kind));
        let mut activated = false;
        for d in &declared {
            let id = d.definition_id();
            let everywhere = match replicated {
                true => self.shards.iter().all(|s| self.shard_holds(s, id)),
                false => {
                    (holders.iter()).all(|n| self.reported.get(n).is_some_and(|r| r.contains(&id)))
                }
            };
            if !self.active.contains(d) && everywhere && (replicated || !holders.is_empty()) {
                self.active.retain(|a| kind(a) != kind(d));
                self.active.push(d.clone());
                activated = true;
            }
        }
        let serving = |a: &IndexDefinition| {
            let replacing = |d: &IndexDefinition| kind(d) == kind(a);
            declared.contains(a) || declared.iter().any(replacing)
        };
        self.active.retain(serving);
        let pending: BTreeSet<u64> = (declared.iter())
            .filter(|d| !self.active.contains(d))
            .map(IndexDefinition::definition_id)
            .collect();
        for r in self.reported.values_mut() {
            r.retain(|id| pending.contains(id));
        }
        self.reported.retain(|_, r| !r.is_empty());
        for s in &mut self.shards {
            match pending.is_empty() {
                true => (s.indexed, s.reported_primary) = (BTreeMap::new(), None),
                false => {
                    (s.indexed.values_mut()).for_each(|(_, d)| d.retain(|d| pending.contains(d)))
                }
            }
        }
        activated
    }

    /// Whether replicated Shard `s` holds definition `id` `Active` enough to activate it
    /// (replication design section 9, "Schema activation"): its Primary Replica as last reported
    /// is one of its Data Replicas and holds it, and so do at least
    /// [`Self::activation_minimum`] of the Replicas it places now, that one among them. A Replica
    /// it no longer places, or under an incarnation it no longer places, counts for nothing.
    fn shard_holds(&self, s: &ShardRange, id: u64) -> bool {
        let holds = |r: &Uuid| s.indexed.get(r).is_some_and(|(_, d)| d.contains(&id));
        let primary =
            (s.reported_primary).is_some_and(|(_, p)| s.data_replicas.contains(&p) && holds(&p));
        let placed = s.replica_ids();
        primary && placed.iter().filter(|r| holds(r)).count() >= self.activation_minimum(s)
    }

    /// How many of replicated Shard `s`'s Replicas, its Primary Replica among them, hold a
    /// definition `Active` before it activates: [`Self::activation_count`], at most the Replicas
    /// it places now, as one may be removed before another is placed anew.
    pub fn activation_minimum(&self, s: &ShardRange) -> usize {
        (self.activation_count() as usize).min(s.replica_ids().len())
    }

    /// How many Search-only Replicas each of its Shards holds beside its Data Replicas: its
    /// `search_replicas` less its `data_replicas`, none when not set.
    pub fn search_only_wanted(&self) -> usize {
        let replicas = self.search_replicas.unwrap_or(self.data_replicas);
        replicas.saturating_sub(self.data_replicas) as usize
    }

    /// Its `activation_replicas`, or, not set, a majority of its Data Replicas: the same failure
    /// budget as its writes, and at least two Replicas serving a definition once it activates
    /// (owner, thoth-ng-5eyq.26.11).
    pub fn activation_count(&self) -> u32 {
        (self.activation_replicas).unwrap_or(self.data_replicas / 2 + 1)
    }

    /// Its declared vector definitions: each has a Codebook.
    pub fn vector_definitions(&self) -> Vec<IndexDefinition> {
        let declared = self.declared_ids().map(|ids| self.definitions(&ids));
        (declared.into_iter().flatten())
            .filter(|d| matches!(d.kind, IndexKind::Vector { .. }))
            .collect()
    }

    /// The ids of the definitions active for the Collection: what its searches read.
    pub fn active_ids(&self) -> Vec<u64> {
        self.active
            .iter()
            .map(IndexDefinition::definition_id)
            .collect()
    }

    /// Gives each declared field the field dictionary lacks the next id, in name order, so every
    /// Node applying the change assigns the same. Without a dictionary, assigns none.
    fn assign_field_ids(&mut self) -> Result<(), String> {
        let Some(ids) = &mut self.field_ids else {
            return Ok(());
        };
        for name in self.fields.keys() {
            if !ids.contains_key(name) {
                let next = u16::try_from(ids.len()).map_err(|_| {
                    format!("the Collection has used its {MAX_FIELD_IDS} field ids")
                })?;
                ids.insert(name.clone(), next);
            }
        }
        Ok(())
    }

    /// The ids of the declared fields, in the order of `fields`; `None` without a dictionary.
    pub fn declared_ids(&self) -> Option<Vec<u16>> {
        let ids = self.field_ids.as_ref()?;
        self.fields.keys().map(|n| ids.get(n).copied()).collect()
    }

    /// The field dictionary as the engine's local copy holds it: `names[id]` is field `id`'s.
    pub fn field_names(&self) -> Vec<String> {
        let ids = self.field_ids.iter().flatten();
        let mut names = vec![String::new(); ids.clone().count()];
        for (name, &id) in ids {
            names[usize::from(id)] = name.clone();
        }
        names
    }

    /// The position in `shards` of the Shard that owns `pk`: the one whose range holds the
    /// first 8 bytes (big-endian) of `BLAKE3(collection id ‖ pk)`. Permanent once data exists.
    pub fn shard_of(&self, pk: &[u8]) -> usize {
        let mut hasher = blake3::Hasher::new();
        hasher.update(self.id.as_bytes()).update(pk);
        let digest = hasher.finalize();
        let hash = u64::from_be_bytes(digest.as_bytes()[..8].try_into().expect("8 bytes"));
        (self.shards.iter())
            .position(|r| (r.hash_start..=r.hash_end).contains(&hash))
            .expect("the ranges cover the hash space")
    }
}

#[derive(Debug, thiserror::Error)]
pub enum CatalogError {
    #[error(transparent)]
    Fs(#[from] FsError),
    #[error(transparent)]
    Io(#[from] std::io::Error),
    #[error("{path}: {reason}")]
    Corrupt { path: PathBuf, reason: String },
    /// The Raft group failed. A failed write stops it for good: restart the Server.
    #[error("the Catalog's Raft group: {0}")]
    Raft(String),
    /// The change did not hold against the Catalog it was applied to.
    #[error("the change is refused: {0}")]
    Refused(String),
    /// The join is refused, and would be again.
    #[error("the join is refused: {0}")]
    JoinRefused(String),
    /// Taking a vote away is refused, and would be again.
    #[error("{0}")]
    SeatRefused(String),
    /// Removing a Node is refused; nothing changed.
    #[error("{0}")]
    RemoveRefused(String),
    /// The cluster did not answer a join in time, or a change: the Node named is not reached,
    /// or there is no Leader. A join that dropped this Node's own Catalog resumes at the next
    /// call or start.
    #[error("the cluster did not answer: {0}")]
    Unavailable(String),
    /// The recovery call is refused; nothing changed.
    #[error("the recovery is refused: {0}")]
    RecoveryRefused(String),
    /// The Node does not start: its Catalog holds a cluster level above the release it runs
    /// ([`Catalog::refuses_release`]), and the level is never lowered.
    #[error(
        "{0} (the level is never lowered: going back is restoring the data directories copied \
         before the upgrade)"
    )]
    ReleaseRefused(String),
}

fn raft_error(e: impl Display) -> CatalogError {
    CatalogError::Raft(e.to_string())
}

const NODE_ID: &str = "node-id";

fn parse_name(name: &str) -> Option<u64> {
    let digits = name.strip_prefix("catalog-")?;
    digits
        .bytes()
        .all(|b| b.is_ascii_digit())
        .then(|| digits.parse().ok())?
}

/// A catalog file: a line holding the CRC-32C of the rest in hex, then the catalog as JSON.
fn decode(bytes: &[u8], version: u64) -> Result<Catalog, String> {
    let (crc, json) = bytes
        .split_at_checked(9)
        .ok_or("shorter than its checksum line")?;
    if crc != format!("{:08x}\n", crc32c::crc32c(json)).as_bytes() {
        return Err("checksum mismatch".into());
    }
    let catalog: Catalog = serde_json::from_slice(json).map_err(|e| e.to_string())?;
    if catalog.version != version {
        return Err(format!("holds version {}", catalog.version));
    }
    Ok(catalog)
}

/// Whether `names`, a data directory's, hold the Catalog's Raft state.
fn has_raft_state(names: &[String]) -> bool {
    names.iter().any(|n| n == raft::LOG || n == raft::SNAPSHOT)
}

/// This Node's id: a UUIDv7 made at its first start and kept in `node-id`. A directory that
/// holds the Raft state and no id is refused: its log names the Node that wrote it.
fn node_id(fs: &dyn Fs, dir: &Path, names: &[String]) -> Result<Uuid, CatalogError> {
    if let Some(id) = raft::load(fs, dir, NODE_ID)? {
        return Ok(id);
    }
    if has_raft_state(names) {
        let (path, reason) = (dir.join(NODE_ID), "missing beside the Raft log".into());
        return Err(CatalogError::Corrupt { path, reason });
    }
    let id = Uuid::now_v7();
    raft::save(fs, dir, (NODE_ID, "node"), &id)?;
    Ok(id)
}

/// Converts a data directory of before, whose catalog was `catalog-{version:06}` files, once
/// and one way: its newest readable version becomes the snapshot the Raft group starts from,
/// then every catalog file is removed. A cut before the snapshot is durable leaves the
/// directory as it was, to convert again; a cut after it leaves it converted, and the start
/// after removes the files left. Removed, not kept: nothing reads them again, and a Server of
/// before would start on a catalog behind this one and bring the Shards into line with it.
fn convert(fs: &dyn Fs, dir: &Path, names: &[String]) -> Result<(), CatalogError> {
    let files: Vec<&String> = names.iter().filter(|n| n.starts_with("catalog-")).collect();
    if files.is_empty() {
        return Ok(());
    }
    if !has_raft_state(names) {
        if let Some(catalog) = newest(fs, dir, &files)? {
            let (version, collections) = (catalog.version, catalog.collections.len());
            tracing::info!(
                version,
                collections,
                "the catalog files become the Catalog's Raft state"
            );
            let base = Applied {
                catalog: Arc::new(catalog),
                ..Default::default()
            };
            raft::save(fs, dir, (raft::SNAPSHOT, "snapshot"), &base)?;
        }
    }
    for name in files {
        fs.remove(&dir.join(name))?;
    }
    fs.sync_dir(dir)?;
    Ok(())
}

/// The newest catalog version in `files` that reads, falling back to the one before; none if
/// there is no version. Versions none of which reads refuse: starting empty over existing
/// Collections would hide them.
fn newest(fs: &dyn Fs, dir: &Path, files: &[&String]) -> Result<Option<Catalog>, CatalogError> {
    let mut versions: Vec<(u64, &String)> = (files.iter())
        .filter_map(|n| Some((parse_name(n)?, *n)))
        .collect();
    versions.sort_unstable_by(|a, b| b.cmp(a));
    let mut unreadable = None;
    for (version, name) in versions {
        let path = dir.join(name);
        let file = fs.open(&path)?;
        let mut buf = vec![0u8; file.len() as usize];
        file.read_at(0, &mut buf)?;
        match decode(&buf, version) {
            Ok(catalog) => return Ok(Some(catalog)),
            Err(reason) => {
                tracing::error!(path = %path.display(), reason, "catalog version unreadable, falling back to the one before");
                unreadable.get_or_insert(CatalogError::Corrupt { path, reason });
            }
        }
    }
    unreadable.map_or(Ok(None), Err)
}

/// The Raft settings of the Catalog's group. The timings are set from the Catalog's write
/// measured under load (clustering design section 15): the log written whole and synced twice,
/// up to 93 ms on Linux and 75 ms on macOS under a test suite, and up to 1.15 s while gigabytes
/// are written back. A Node's one Catalog thread is blocked in each such write, and a follower
/// may make three in a row before it answers: a snapshot, the log it purges, then the append.
/// They are constants, not settings: Nodes whose timings differ elect each other out (a
/// heartbeat interval past another's election timeout), and they follow the disk's sync, not the
/// deployment.
fn config() -> Arc<openraft::Config> {
    let config = openraft::Config {
        // An append or a heartbeat waits for its answer three quarters of it (`raft::ToNode`),
        // 375 ms, and as long as its bytes take: 1.3 times three writes at 93 ms, four times
        // one. Past it the follower is backed off, though its append lands.
        heartbeat_interval: 500,
        // A Leader's heartbeat is late by its own writes, a follower's answer by its own: 1 s
        // of stall before an election, 3.6 times three writes at 93 ms.
        election_timeout_min: 1_500,
        election_timeout_max: 3_000,
        // A snapshot installed is three writes or so (the snapshot, the log purged): 1.5 s,
        // five times that.
        install_snapshot_timeout: 2_000,
        // The log is written whole at each change (`LogStore`): a snapshot every
        // `raft::FAR_BEHIND` changes, and the log it holds purged, keep it short. A Node behind
        // the purged log, as one that joins, gets the snapshot: the whole Catalog, which is small.
        snapshot_policy: SnapshotPolicy::LogsSinceLast(raft::FAR_BEHIND),
        max_in_snapshot_log_to_keep: 0,
        ..Default::default()
    };
    Arc::new(config.validate().expect("a valid Raft configuration"))
}

/// How long the start waits for the Raft group to apply what its log holds, and a join for the
/// cluster's answer, before either fails rather than hangs.
pub(crate) const WAIT: std::time::Duration = std::time::Duration::from_secs(30);

/// How a Node reaches the others, and what a Node that joins must match.
#[derive(Clone)]
pub struct Cluster {
    /// This Node's side of the network between Nodes: its Raft messages and joins go over it,
    /// and it serves the others' under its cluster address. The cluster listener, or an
    /// in-memory network.
    pub network: Arc<dyn transport::Network>,
    /// The BLAKE3 hash of the cluster key, which `network` holds too and refuses a call
    /// without. Without one, the Node neither joins nor is joined.
    pub key: Option<blake3::Hash>,
    /// The files this Node serves to the others on `network`, beside its Raft messages.
    pub offers: Arc<Offers>,
}

impl Default for Cluster {
    /// A network of this Node alone, and no cluster key.
    fn default() -> Self {
        Self {
            network: InMemoryNetwork::new(0, Faults::default()).keyed(None),
            key: None,
            offers: Arc::default(),
        }
    }
}

/// The Catalog of this Node, applied from its Raft log.
pub struct CatalogStore {
    local: Local,
    /// The Raft group, and the Catalog it applies. A join starts another in its place.
    group: Mutex<Group>,
    /// The notices of [`Local::applied`], until [`CatalogStore::watch_applied`] takes them.
    applied: Mutex<Option<Receiver<()>>>,
}

/// What does not change while the Node runs.
struct Local {
    id: Uuid,
    /// Where it is reached. Its cluster address is its name on `cluster.network`.
    addr: NodeAddr,
    fs: Arc<dyn Fs>,
    dir: PathBuf,
    cluster: Cluster,
    /// Whether it raises the cluster level by itself when it leads (`server.raise_cluster_level`).
    raise: RaiseClusterLevel,
    /// Raft's tasks run on a runtime of their own, so a change is committed from blocking code
    /// whatever runtime its caller runs on, or none.
    runtime: Option<tokio::runtime::Runtime>,
    /// Told by each Raft group's state machine after the entries it applies.
    applied: SyncSender<()>,
    /// The Catalog version this Node has reconciled to, which it reports to the other Nodes.
    reconciled: tokio::sync::watch::Sender<u64>,
    /// Whether this Node has caught up with the Catalog since its start
    /// ([`CatalogStore::caught_up`]): set for good once it has, then told on `applied` too.
    caught_up: Arc<AtomicBool>,
    /// Why this Node cannot follow its Raft group any more, once it cannot: then told on
    /// `applied` too ([`CatalogStore::cannot_follow`]).
    cannot_follow: Arc<OnceLock<String>>,
}

struct Group {
    raft: Raft,
    applied: Arc<Mutex<Applied>>,
}

fn lock<T>(m: &Mutex<T>) -> std::sync::MutexGuard<'_, T> {
    m.lock().unwrap_or_else(|p| p.into_inner())
}

impl Local {
    /// Starts a Raft group over the data directory's log and snapshot, and serves it under the
    /// Node's cluster address.
    fn start(&self) -> Result<Group, CatalogError> {
        let log = LogStore::open(Arc::clone(&self.fs), &self.dir)?;
        let mut state_machine = StateMachine::open(Arc::clone(&self.fs), &self.dir)?;
        state_machine.changed = Some(self.applied.clone());
        state_machine.reconciled = Some(self.reconciled.clone());
        let applied = Arc::clone(&state_machine.applied);
        let name = self.addr.cluster.clone().unwrap_or_default();
        let transport = self.cluster.network.transport(&name);
        let network = Network(Arc::clone(&transport));
        // openraft draws its election timeouts from it: production seeds it from entropy.
        let seed = RandomState::new().hash_one(self.id);
        let raft = Raft::new(
            self.id.as_u128(),
            config(),
            network,
            log.clone(),
            state_machine,
        );
        let raft = self.block_on(Runtime::scope(seed, raft));
        let raft = raft.map_err(raft_error)?;
        let raises = self.raise == RaiseClusterLevel::Auto;
        let seat = raft::seat_voters(raft.clone(), Arc::clone(&applied), raises);
        let runtime = self.runtime.as_ref().expect("taken only on drop");
        runtime.spawn(Runtime::scope(seed, seat));
        runtime.spawn(Runtime::scope(seed, raft::step_down(raft.clone())));
        let (group, caught_up, told) = (
            raft.clone(),
            Arc::clone(&self.caught_up),
            self.applied.clone(),
        );
        let catch_up = async move {
            // Ends unmet as the group stops: the one started in its place waits in turn.
            if raft::catch_up(&group, None).await.is_ok() {
                caught_up.store(true, Ordering::SeqCst);
                let _ = told.try_send(());
            }
        };
        runtime.spawn(Runtime::scope(seed, catch_up));
        let (cannot_follow, told) = (Arc::clone(&self.cannot_follow), self.applied.clone());
        // Told once: the Leader sends the entry again until the Server stops.
        let stop = move |why: String| {
            if cannot_follow.set(why).is_ok() {
                let _ = told.try_send(());
            }
        };
        let handler = raft::handler(
            raft.clone(),
            transport,
            log,
            Arc::clone(&applied),
            Arc::clone(&self.caught_up),
            self.reconciled.subscribe(),
            Arc::new(stop),
        );
        let offers = Arc::clone(&self.cluster.offers);
        let handler = file_copy::handler(Arc::clone(&self.fs), offers, handler);
        self.cluster.network.serve(&name, handler);
        Ok(Group { raft, applied })
    }

    fn block_on<F: Future>(&self, future: F) -> F::Output {
        let runtime = self.runtime.as_ref().expect("taken only on drop");
        runtime.block_on(future)
    }
}

impl CatalogStore {
    /// Opens the Catalog of the Node whose data directory is `dir`, reached at `addr` over
    /// `cluster`: its id, made at its first start; the catalog files of a data directory of
    /// before, converted; then its Raft group. A Node whose join is under way finishes it
    /// ([`CatalogStore::join`]). Any other is initialized at its first start as a cluster of one
    /// voter, which elects itself without waiting out a timeout, and applies its log. Blocking.
    ///
    /// Fails with [`CatalogError::ReleaseRefused`] when the Catalog holds a cluster level above
    /// `addr`'s release: the one its data directory holds, before its Raft group starts, then the
    /// one it applied from the Leader. And, as on a `raft-log` it cannot read, when its Leader
    /// sends it what it cannot read while it catches up ([`CatalogStore::cannot_follow`]).
    ///
    /// A Node given no cluster address, as one without a cluster key, is reached at its id. The
    /// address is recorded when the Node starts its cluster or joins one, and again at a start
    /// that finds it changed ([`CatalogStore::record_address`]).
    pub fn open(
        fs: Arc<dyn Fs>,
        dir: &Path,
        addr: NodeAddr,
        cluster: Cluster,
    ) -> Result<Self, CatalogError> {
        Self::open_raising(fs, dir, addr, cluster, RaiseClusterLevel::Auto)
    }

    /// [`CatalogStore::open`], the Node raising the cluster level as `raise` says
    /// (`server.raise_cluster_level`): by itself when it leads, or, `Manual`, only at an
    /// operator's call ([`CatalogStore::raise_level`]), and then its start waits for no raise.
    pub fn open_raising(
        fs: Arc<dyn Fs>,
        dir: &Path,
        mut addr: NodeAddr,
        cluster: Cluster,
        raise: RaiseClusterLevel,
    ) -> Result<Self, CatalogError> {
        fs.create_dir_all(dir)?;
        let names = fs.list(dir)?;
        let id = node_id(&*fs, dir, &names)?;
        convert(&*fs, dir, &names)?;
        // Before its Raft group runs: a Node restarted on a release below the cluster level its
        // own Catalog holds does not start (clustering design section 13.5).
        let held = raft::held(&*fs, dir)?.0.catalog;
        if let Some(why) = held.refuses_release(id, addr.release.as_deref()) {
            return Err(CatalogError::ReleaseRefused(why));
        }
        addr.cluster.get_or_insert_with(|| id.to_string());
        let runtime = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(1)
            .thread_name("thoth-catalog")
            .enable_all()
            .build()?;
        let (applied, notices) = sync_channel(1);
        let local = Local {
            id,
            addr,
            fs,
            dir: dir.to_owned(),
            cluster,
            raise,
            runtime: Some(runtime),
            applied,
            reconciled: tokio::sync::watch::Sender::new(0),
            caught_up: Arc::default(),
            cannot_follow: Arc::default(),
        };
        let group = local.start()?;
        let store = Self {
            local,
            group: Mutex::new(group),
            applied: Mutex::new(Some(notices)),
        };
        match raft::load(&*store.local.fs, dir, join::JOIN)? {
            Some(joining) => store.finish_join(joining)?,
            None => store.recover()?,
        }
        // Sent what it cannot read as it caught up, it does not start, as on a `raft-log` that
        // holds it, rather than serve until the Leader sends it again (`raft::cannot_follow`).
        if let Some(why) = store.cannot_follow() {
            return Err(std::io::Error::new(std::io::ErrorKind::InvalidData, why).into());
        }
        let catalog = store.snapshot();
        // Again once it holds what the Leader sent it: a level raised while it was down, as when
        // the Leader refused its start record for its release (`record_address`), refuses it
        // as the Leader did, on the same Catalog.
        if let Some(why) = catalog.refuses_release(id, store.local.addr.release.as_deref()) {
            return Err(CatalogError::ReleaseRefused(why));
        }
        publish(&catalog);
        tracing::info!(node = %id, version = catalog.version, "the Catalog is open");
        Ok(store)
    }

    /// Initializes a Node that has no Raft state as a cluster of one; has any other recorded at
    /// its address if it changed; then waits until it has caught up with the Catalog
    /// ([`raft::catch_up`]): both within [`WAIT`]. Without a Leader, it holds what it applied.
    fn recover(&self) -> Result<(), CatalogError> {
        let raft = self.raft();
        let snapshot = (self.local.fs.list(&self.local.dir)?.iter()).any(|n| n == raft::SNAPSHOT);
        self.local.block_on(async {
            let deadline = tokio::time::Instant::now() + WAIT;
            if !raft.is_initialized().await.map_err(raft_error)? {
                let members = BTreeMap::from([(self.local.id.as_u128(), self.local.addr.clone())]);
                raft.initialize(members).await.map_err(raft_error)?;
            } else {
                // First: the Leader reaches this Node only at the address it records.
                self.record_address(&raft, deadline).await;
            }
            // Bounded: a Node whose cluster has no Leader it can reach starts on the Catalog it
            // applied rather than hang, so that it serves, and can be recovered (`recover.rs`).
            // Ended by what its Leader sends that it cannot read, as it never catches up then.
            let unreadable = async {
                while self.cannot_follow().is_none() {
                    tokio::time::sleep(std::time::Duration::from_millis(10)).await;
                }
            };
            let recovered = tokio::select! {
                recovered = raft::catch_up(&raft, Some(deadline)) => recovered,
                () = unreadable => return Ok(()),
            };
            let m = match recovered {
                Err(openraft::metrics::WaitError::Timeout(..)) => {
                    let version = self.snapshot().version;
                    tracing::warn!(
                        version,
                        "no Leader: the Node starts on the Catalog it applied"
                    );
                    return Ok(());
                }
                recovered => recovered.map_err(raft_error)?,
            };
            self.local.caught_up.store(true, Ordering::SeqCst);
            // openraft sends a Node that joins the log from its first entry while the log
            // holds it, without the snapshot beneath: that of a converted directory, whose
            // Collections only the snapshot holds. So a snapshot is never left beneath an
            // unpurged log.
            if snapshot && m.purged.is_none() {
                let (trigger, wait) = (raft.trigger(), raft.wait(Some(WAIT)));
                trigger.snapshot().await.map_err(raft_error)?;
                let built = wait.metrics(|m| m.snapshot.is_some(), "snapshot").await;
                let upto = built.map_err(raft_error)?.snapshot.map(|s| s.index());
                let purge = trigger.purge_log(upto.unwrap_or_default()).await;
                purge.map_err(raft_error)?;
                let purged = wait.metrics(|m| m.purged.is_some(), "purge").await;
                purged.map_err(raft_error)?;
            }
            // A Node that leads, as a cluster of one does at once, starts at the cluster level
            // it raises (`raft::seat_voters`): before any other change, so that a new Server's
            // Catalog is at version 0 with its level set. Held for an operator's raise
            // (`server.raise_cluster_level: manual`), there is none to wait for.
            let auto = self.local.raise == RaiseClusterLevel::Auto;
            let due = || {
                let leads = {
                    let metrics = raft.metrics();
                    let m = metrics.borrow_watched();
                    m.current_leader == Some(m.id)
                };
                leads && self.snapshot().level_due(RELEASE).is_some()
            };
            while auto && due() && tokio::time::Instant::now() < deadline {
                tokio::time::sleep(std::time::Duration::from_millis(10)).await;
            }
            Ok(())
        })
    }

    /// Has the Leader record this Node at its addresses and release when its membership holds
    /// others, as after a restart on a new port or an upgrade: a [`raft::Join`] of a member, one
    /// Catalog change, asked of this Node, which records it if it leads or passes it to the
    /// Leader it knows, then of each Node its membership lists, until one answers. The start
    /// waits for that until `deadline`; past it, the Node starts and goes on asking until one
    /// answers, so that a Leader elected later records it. Refused (another Node holds the
    /// address, or the release is earlier than the cluster level, [`Catalog::refuses_release`]),
    /// the Node asks to be recorded at its addresses alone, at the release recorded for it: so
    /// the Leader reaches it at a new address, and it applies the level that refused it, which
    /// fails its start once it has caught up ([`CatalogStore::open`]), or, past its start, stops
    /// it (`Coordinator::follow`). Refused again, they stay as they were, and the Node goes on.
    async fn record_address(&self, raft: &Raft, deadline: tokio::time::Instant) {
        let (id, addr) = (self.local.id.as_u128(), &self.local.addr);
        let membership = raft.metrics().borrow_watched().membership_config.clone();
        let Some(recorded) = membership.get_node(&id).filter(|r| *r != addr) else {
            return;
        };
        let others: Vec<String> = (membership.nodes())
            .filter(|(n, _)| **n != id)
            .filter_map(|(_, a)| a.cluster.clone())
            .collect();
        let ask = raft::Join {
            id,
            addr: addr.clone(),
            add: true,
            forwarded: false,
        };
        let release = recorded.release.clone();
        let addressed = raft::Join {
            addr: NodeAddr {
                release,
                ..addr.clone()
            },
            ..ask.clone()
        };
        let (raft, transport) = (raft.clone(), self.transport());
        let applied = Arc::clone(&lock(&self.group).applied);
        let cluster = addr.cluster.clone().unwrap_or_default();
        let asked = async move {
            let mut join = &ask;
            loop {
                let mut answer = raft::join(&raft, &*transport, &applied, join.clone()).await;
                for to in &others {
                    if !matches!(answer, raft::JoinAnswer::Retry(_)) {
                        break;
                    }
                    answer = raft::ask(&*transport, to, join).await;
                }
                match answer {
                    raft::JoinAnswer::Member => return Ok(()),
                    raft::JoinAnswer::Refused(why) if join.addr != addressed.addr => {
                        tracing::warn!(why, "the Node's record is refused: it asks to be recorded at its addresses alone");
                        join = &addressed;
                    }
                    raft::JoinAnswer::Refused(why) => return Err(why),
                    _ => tokio::time::sleep(std::time::Duration::from_millis(100)).await,
                }
            }
        };
        let told = move |recorded: Result<(), String>| match recorded {
            Ok(()) => tracing::info!(cluster, "the Node's new cluster address is recorded"),
            Err(why) => {
                tracing::warn!(cluster, why, "the Node's new address or release is refused")
            }
        };
        let mut asked = Box::pin(asked);
        match tokio::time::timeout_at(deadline, &mut asked).await {
            Ok(recorded) => told(recorded),
            Err(_) => {
                let cluster = addr.cluster.as_deref().unwrap_or_default();
                tracing::warn!(
                    cluster,
                    "no Leader recorded the Node's new address yet: it asks on"
                );
                tokio::spawn(async move { told(asked.await) });
            }
        }
    }

    /// The Raft group running now.
    fn raft(&self) -> Raft {
        lock(&self.group).raft.clone()
    }

    pub fn snapshot(&self) -> Arc<Catalog> {
        let applied = Arc::clone(&lock(&self.group).applied);
        let catalog = Arc::clone(&lock(&applied).catalog);
        catalog
    }

    /// The count of the cluster's recoveries this Node's Catalog follows. One may take the Catalog
    /// back, and give a version it gave before again.
    pub fn recoveries(&self) -> u64 {
        let applied = Arc::clone(&lock(&self.group).applied);
        let (recoveries, _) = raft::lineage(&lock(&applied));
        recoveries
    }

    /// Commits `change` and returns the version it made, once applied: the snapshot holds it
    /// then, as it holds a change that refused it. A Node that is not the Leader passes it to
    /// the Leader. Fails with [`CatalogError::Unavailable`] when no Leader is known (as on a
    /// Leader that hands its leadership over, [`raft::leader_at`]) or reached,
    /// or none commits it within the wait: a Leader cut off from the voters' majority commits
    /// nothing; and when this Node is not in the cluster, as a removed one: the Leader refuses
    /// it, changing nothing. The change is committed once its log write is durable, so a call
    /// that fails may have committed it. A failed write stops the Raft group, and every later
    /// change fails until the Server is restarted. Blocking.
    pub fn commit(&self, change: Change) -> Result<u64, CatalogError> {
        self.commit_within(change, WAIT)
    }

    /// [`CatalogStore::commit`], waiting `wait` at most for a Leader to commit it, not [`WAIT`].
    pub fn commit_within(&self, change: Change, wait: Duration) -> Result<u64, CatalogError> {
        let (raft, transport) = (self.raft(), self.transport());
        let applied = Arc::clone(&lock(&self.group).applied);
        let committed = async {
            let e = match raft::write(&raft, &applied, change.clone()).await {
                Ok((_, outcome)) => return Ok::<_, CatalogError>(outcome),
                Err(e) => e,
            };
            let leader = e.forward_to_leader().ok_or_else(|| raft_error(&e))?;
            let to = raft::leader_at(leader);
            let to = to.ok_or_else(|| CatalogError::Unavailable("no Leader is known".into()))?;
            let from = self.local.id.as_u128();
            let proposed = raft::propose(&*transport, to, from, &change).await;
            let (index, outcome) = proposed.map_err(CatalogError::Unavailable)?;
            let wait = raft.wait(Some(wait));
            let applied = wait
                .applied_index_at_least(Some(index), "the change applied")
                .await;
            applied.map_err(raft_error)?;
            Ok(outcome)
        };
        let late = || CatalogError::Unavailable("no Leader committed the change in time".into());
        let outcome = (self.local).block_on(async { tokio::time::timeout(wait, committed).await });
        outcome.map_err(|_| late())??.map_err(CatalogError::Refused)
    }

    /// This Node's Catalog once it holds every change committed before the call, as a Read barrier
    /// has it (INVARIANTS.md RS3), within `wait`. The Leader writes nothing for it: a majority of
    /// the voters confirms that it leads, itself alone where it is the only one, so a single
    /// Server's disk is not waited for. Another Node reads past a barrier of its own: a change
    /// every Node refuses alike, the drop report of a Collection no id names, committed through
    /// the Leader and applied here. Fails as [`Self::commit_within`] does, a Leader cut off or this
    /// Node behind past `wait`. Blocking.
    pub fn read_fresh(&self, wait: Duration) -> Result<Arc<Catalog>, CatalogError> {
        let (raft, start) = (self.raft(), std::time::Instant::now());
        let leads = async {
            let confirmed = raft.ensure_linearizable(openraft::ReadPolicy::ReadIndex);
            tokio::time::timeout(wait, confirmed).await
        };
        if let Ok(Ok(_)) = self.local.block_on(leads) {
            return Ok(self.snapshot());
        }
        let wait = wait.saturating_sub(start.elapsed());
        let barrier = Change::Dropped {
            id: Uuid::nil(),
            node: self.local.id,
        };
        match self.commit_within(barrier, wait) {
            Ok(_) | Err(CatalogError::Refused(_)) => Ok(self.snapshot()),
            Err(e) => Err(e),
        }
    }

    /// The Leader as this Node knows it.
    pub fn leader(&self) -> Option<Uuid> {
        let metrics = self.raft().metrics().borrow_watched().clone();
        metrics.current_leader.map(Uuid::from_u128)
    }

    /// Whether this Node has caught up with the Catalog once since its start
    /// ([`raft::catch_up`]): from then on, for good, its Catalog holds every change it ever
    /// applied. A Node whose start met no Leader has not, until it meets one and applies its
    /// changes. Until then its Catalog goes as far as the committed position it saved
    /// ([`LogStore`]): short of the last changes if the power was cut, or, that position lost, only
    /// as far as its last snapshot, up to [`raft::FAR_BEHIND`] changes before. One of those may
    /// have placed here the only copy of a Shard, or taken one away; so nothing here is removed on
    /// that Catalog's word, nor a Shard retired here opened empty (thoth-ng-5eyq.104). Read it
    /// before the Catalog it is to vouch for.
    pub fn caught_up(&self) -> bool {
        self.local.caught_up.load(Ordering::SeqCst)
    }

    /// Whether this Node speaks for the Catalog ([`raft::speaks`]). Asked before the Catalog it is
    /// to vouch for is read.
    pub(crate) async fn speaks(&self) -> bool {
        raft::speaks(&self.raft(), self.caught_up()).await
    }

    /// [`Self::speaks`], for a change checked on a thread of its own. Blocking.
    pub(crate) fn speaks_blocking(&self) -> bool {
        self.local.block_on(self.speaks())
    }

    /// Another Node's Catalog, of its Collections `name` of Tenant `tenant_id` alone, if listed,
    /// for a request here naming it, as this Node does not list it and does not speak for the
    /// Catalog ([`raft::listed`]); `None` where no Node can say. For that request only: this Node
    /// neither keeps it nor applies anything of it. It holds nothing of that Collection, whatever
    /// that Catalog places on it, so it is taken out of the replicated Shards' Replicas, for each
    /// op to go to another; a Shard of one copy placed here is unavailable, as one not open yet.
    pub(crate) async fn listed_elsewhere(&self, tenant_id: u64, name: &str) -> Option<Catalog> {
        let (here, held) = (self.id(), self.snapshot());
        let others: Vec<String> = (held.nodes.iter())
            .filter(|(id, _)| **id != here)
            .filter_map(|(_, n)| n.addr.cluster.clone())
            .collect();
        let term = self.raft().metrics().borrow_watched().current_term;
        let ask = raft::Message::Collection {
            recoveries: raft::recoveries(term),
            tenant_id,
            name: name.to_owned(),
        };
        let mut listed = raft::listed(&*self.transport(), &others, &ask, held.version).await?;
        let shards = (listed.collections.iter_mut()).flat_map(|c| &mut c.shards);
        for s in shards.filter(|s| s.replicated()) {
            s.placement.remove(&here);
            s.data_replicas.remove(&here);
            s.search_only_replicas.remove(&here);
        }
        Some(listed)
    }

    /// Tests only: as a start that met no Leader leaves this Node.
    #[cfg(test)]
    pub(crate) fn forget_caught_up(&self) {
        self.local.caught_up.store(false, Ordering::SeqCst);
    }

    /// Tests only: as it catches up.
    #[cfg(test)]
    pub(crate) fn has_caught_up(&self) {
        self.local.caught_up.store(true, Ordering::SeqCst);
    }

    /// Tests only: whether this Node's membership is a joint one, its voters changing: until
    /// it ends, the voters of before must elect a Leader too.
    #[cfg(test)]
    pub(crate) fn joint(&self) -> bool {
        let metrics = self.raft().metrics().borrow_watched().clone();
        let configs = metrics
            .membership_config
            .membership()
            .get_joint_config()
            .len();
        configs > 1
    }

    /// The Nodes this Node has had no answer from ([`raft::DOWN_AFTER`]) if it leads; `None`
    /// otherwise: liveness is in the Leader's memory only (clustering design section 5.1).
    pub fn down_here(&self) -> Option<BTreeSet<Uuid>> {
        let down = raft::down(&self.raft())?;
        Some(down.into_iter().map(Uuid::from_u128).collect())
    }

    /// The Nodes the Leader counts down, asked of it; `None` when no Leader answers. Blocking.
    pub fn down(&self) -> Option<BTreeSet<Uuid>> {
        let (raft, transport) = (self.raft(), self.transport());
        let down = self.local.block_on(raft::ask_down(&raft, &*transport))?;
        Some(down.into_iter().map(Uuid::from_u128).collect())
    }

    /// Takes the vote from the Node `node` (clustering design section 13): the Leader gives its
    /// seat to `successor`, or to the Node that is up with the most recent Catalog, the lowest id
    /// breaking ties ([`raft::successor`]). Returns once this Node's Catalog shows the vote
    /// taken, or after the wait. A Node that does not vote succeeds at once, so the call can be
    /// repeated, as after an answer that did not come, and is: the Leader is asked again while
    /// it answers not now, until the wait is over. Refused for the Leader, and when the Node
    /// that would take the seat is down or far behind or there is none. Blocking.
    pub fn unseat(&self, node: Uuid, successor: Option<Uuid>) -> Result<(), CatalogError> {
        let unseat = raft::Unseat {
            node: node.as_u128(),
            successor: successor.map(|s| s.as_u128()),
        };
        let (raft, transport) = (self.raft(), self.transport());
        let start = std::time::Instant::now();
        // The Leader's seat task may end the joint membership the change appended before the
        // change's own second step does, which then fails though the vote is taken: the next
        // ask finds the Node a non-voter.
        loop {
            let asked = raft::ask_unseat(&raft, &*transport, unseat.clone());
            match self.local.block_on(asked) {
                raft::Seated::Refused(why) => return Err(CatalogError::SeatRefused(why)),
                raft::Seated::Retry(why) if start.elapsed() > WAIT => {
                    return Err(CatalogError::Unavailable(why))
                }
                raft::Seated::Retry(_) => std::thread::sleep(std::time::Duration::from_millis(100)),
                raft::Seated::To(_) => break,
            }
        }
        while self.snapshot().nodes.get(&node).is_some_and(|n| n.voter) && start.elapsed() < WAIT {
            std::thread::sleep(std::time::Duration::from_millis(10));
        }
        Ok(())
    }

    /// Sets the voter count (clustering design section 13): one Catalog change, after which the
    /// Leader seats the voters it allows ([`Catalog::voters`]), the Leader after it if it stops
    /// in between. Returns once this Node's Catalog shows them seated, or after the wait. The
    /// count it is already changes nothing, so the call can be repeated. Blocking.
    pub fn set_voter_count(&self, count: usize) -> Result<(), CatalogError> {
        self.commit(Change::VoterCount(count))?;
        let start = std::time::Instant::now();
        let seated = |c: &Catalog| c.nodes.values().filter(|n| n.voter).count() == c.seats();
        while !seated(&self.snapshot()) && start.elapsed() < WAIT {
            std::thread::sleep(std::time::Duration::from_millis(10));
        }
        Ok(())
    }

    /// Allows Moves between Nodes of the two `releases` (clustering design section 13.5): one
    /// Catalog change, passed to the Leader as any other, which an allowance held already
    /// leaves as it is. No call of this release makes it: a later release does, once it knows
    /// its Moves with the other release are safe. Blocking.
    pub fn allow_moves_between(&self, releases: [String; 2]) -> Result<u64, CatalogError> {
        self.commit(Change::AllowMovesBetween { releases })
    }

    /// Raises the cluster level as an operator asks (clustering design section 13.5): one
    /// Catalog change, passed to the Leader as any other, which raises it to the level due as its
    /// own Catalog reads it at its own release ([`raft::raise`]), proposed only while its log
    /// ends at the entry it read that Catalog at; a level held already is left as it is. Nothing
    /// when none is due as this Node's Catalog reads it ([`Catalog::level_to_raise`]). Refused,
    /// changing nothing, while a Node records an earlier release or none, on this Node's Catalog
    /// or the Leader's. Whether the Nodes raise it by themselves (`server.raise_cluster_level`)
    /// does not matter. Blocking.
    pub fn raise_level(&self) -> Result<(), CatalogError> {
        let level = self.snapshot().level_to_raise(RELEASE);
        match level.map_err(CatalogError::Refused)? {
            Some(level) => self.commit(Change::RaiseLevel { level }).map(drop),
            None => Ok(()),
        }
    }

    /// Takes the Node `node` out of the cluster (clustering design section 13): the Leader
    /// removes it from the membership, giving its seat, if it votes and the Nodes left are due
    /// one, to the Node [`raft::successor`] chooses. Returns once this Node's Catalog no longer
    /// lists it. A Node removed already succeeds at once, so the call can be repeated. Refused
    /// for this Node itself, which would never see its own removal; for the Leader; unless the
    /// Node is draining and no Placement names it, or, `lost` for good by an operator's word,
    /// unless [`Catalog::removable_lost`]; and when a seat is due and no Node may take it.
    /// Blocking.
    pub fn remove(&self, node: Uuid, lost: bool) -> Result<(), CatalogError> {
        if node == self.local.id {
            let why = "a Node is not removed through itself: make the call on another Node";
            return Err(CatalogError::RemoveRefused(why.into()));
        }
        let (raft, transport) = (self.raft(), self.transport());
        let start = std::time::Instant::now();
        // Asked again until the wait is over: the Leader's seat task may end the joint membership
        // before the removal does, keeping the Node as a non-voter, which the next ask removes.
        loop {
            let asked = raft::ask_remove(&raft, &*transport, (node.as_u128(), lost));
            match self.local.block_on(asked) {
                raft::Seated::Refused(why) => return Err(CatalogError::RemoveRefused(why)),
                raft::Seated::Retry(why) if start.elapsed() > WAIT => {
                    return Err(CatalogError::Unavailable(why))
                }
                raft::Seated::Retry(_) => std::thread::sleep(std::time::Duration::from_millis(100)),
                raft::Seated::To(_) => break,
            }
        }
        while self.snapshot().nodes.contains_key(&node) {
            if start.elapsed() > WAIT {
                return Err(CatalogError::Unavailable(
                    "the removal is not applied yet".into(),
                ));
            }
            std::thread::sleep(std::time::Duration::from_millis(10));
        }
        Ok(())
    }

    /// This Node's id.
    pub fn id(&self) -> Uuid {
        self.local.id
    }

    /// Notices of the changes this Node applies from now on, coalesced: one waiting stands for
    /// any number. Given once; `None` after.
    pub fn watch_applied(&self) -> Option<Receiver<()>> {
        lock(&self.applied).take()
    }

    /// Why this Node cannot follow its Raft group any more, once it cannot: its Leader sends it
    /// an entry or a snapshot its release cannot read (`raft::cannot_follow`), so its Catalog
    /// stays where it is, below what the cluster applies. Told by a notice of [`CatalogStore::watch_applied`].
    pub fn cannot_follow(&self) -> Option<String> {
        self.local.cannot_follow.get().cloned()
    }

    /// The Catalog version this Node has reconciled to: 0 until it reports one.
    pub fn reconciled(&self) -> u64 {
        *self.local.reconciled.borrow()
    }

    /// Records that this Node has reconciled to `version`, which it reports from now on.
    pub fn report_reconciled(&self, version: u64) {
        self.local.reconciled.send_replace(version);
    }

    /// Asks each Node of `nodes` but this one for the Catalog version it has reconciled to,
    /// again until it reports `version` or a later one, or `until` passes; returns the Nodes
    /// that did not. A Node that is down, or unknown to this Node's Catalog, does not. Blocking.
    pub fn unreconciled(
        &self,
        nodes: impl IntoIterator<Item = Uuid>,
        version: u64,
        until: Instant,
    ) -> Vec<Uuid> {
        const RETRY: Duration = Duration::from_millis(100);
        let others: Vec<Uuid> = (nodes.into_iter())
            .filter(|n| *n != self.local.id)
            .collect();
        if others.is_empty() {
            return others;
        }
        let (catalog, transport) = (self.snapshot(), self.transport());
        let until = tokio::time::Instant::from_std(until);
        self.local.block_on(async {
            let asks: Vec<_> = (others.into_iter())
                .map(|id| {
                    let to = (catalog.nodes.get(&id)).and_then(|n| n.addr.cluster.clone());
                    let transport = Arc::clone(&transport);
                    let reported = async move {
                        let to = to?;
                        loop {
                            match raft::reconciled(&*transport, &to, version).await {
                                Ok(at) if at >= version => return Some(()),
                                _ => tokio::time::sleep(RETRY).await,
                            }
                        }
                    };
                    (id, tokio::spawn(tokio::time::timeout_at(until, reported)))
                })
                .collect();
            let mut late = Vec::new();
            for (id, ask) in asks {
                if !matches!(ask.await, Ok(Ok(Some(())))) {
                    late.push(id);
                }
            }
            late
        })
    }
}

impl Drop for CatalogStore {
    /// Stops the Raft group, so nothing writes to the data directory once this returns.
    fn drop(&mut self) {
        let (runtime, raft) = (self.local.runtime.take(), self.raft());
        // Neither waiting on a runtime nor dropping one may happen on an async thread: on a
        // thread of its own.
        let stopped = std::thread::spawn(move || {
            if let Some(runtime) = runtime {
                let _ = runtime.block_on(raft.shutdown());
            }
        });
        let _ = stopped.join();
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::pin::Pin;
    use std::sync::atomic::AtomicUsize;
    use std::time::{Duration, Instant};
    use thoth_engine::fs::{FaultFs, FsFile, OpKind, RealFs};

    fn collection(name: &str) -> Collection {
        Collection {
            tenant_id: 1,
            name: name.into(),
            id: Uuid::now_v7(),
            state: CollectionState::Active,
            shards: shard_ranges(3),
            fields: BTreeMap::from([("title".to_string(), FieldDecl::default())]),
            dropped_fields: BTreeSet::from(["subtitle".to_string()]),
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

    fn open(fs: Arc<dyn Fs>, dir: &Path) -> Result<CatalogStore, CatalogError> {
        let addr = NodeAddr {
            api: Some(SocketAddr::from(([127, 0, 0, 1], 8080))),
            api_address: None,
            cluster: None,
            release: None,
        };
        CatalogStore::open(fs, dir, addr, Cluster::default())
    }

    fn creating(collection: Collection) -> Change {
        Change::Create {
            collection,
            max_collections: u32::MAX,
        }
    }

    fn create(store: &CatalogStore, name: &str) -> Result<u64, CatalogError> {
        store.commit(creating(collection(name)))
    }

    /// `c` as a Catalog of one Node, `node`, records it: every Shard placed there.
    fn placed(mut c: Collection, node: Uuid) -> Collection {
        c.shards.iter_mut().for_each(|s| s.place(node));
        c
    }

    /// `catalog` as a Server of before wrote it, as `catalog-{version:06}` in `dir`.
    fn write_file(dir: &Path, catalog: &Catalog) {
        let mut json = serde_json::to_value(catalog).unwrap();
        for field in ["nodes", "voter_count", "removed"] {
            json.as_object_mut().unwrap().remove(field);
        }
        let json = serde_json::to_vec(&json).unwrap();
        let mut bytes = format!("{:08x}\n", crc32c::crc32c(&json)).into_bytes();
        bytes.extend_from_slice(&json);
        let name = format!("catalog-{:06}", catalog.version);
        std::fs::write(dir.join(name), bytes).unwrap();
    }

    /// The catalog files of a Server of before that created `a`, then `b`.
    fn files_of_before(dir: &Path) -> Catalog {
        let mut catalog = Catalog::default();
        for name in ["a", "b"] {
            catalog.version += 1;
            let mut c = collection(name);
            c.version = catalog.version;
            catalog.collections.push(c);
            write_file(dir, &catalog);
        }
        catalog
    }

    #[test]
    fn ranges_are_equal_contiguous_and_cover_the_hash_space() {
        for n in [1u32, 2, 3, 4, 7, 64, 1000] {
            let r = shard_ranges(n);
            assert_eq!(r.len(), n as usize);
            assert_eq!((r[0].hash_start, r[n as usize - 1].hash_end), (0, u64::MAX));
            for (i, w) in r.windows(2).enumerate() {
                assert_eq!(w[0].shard_id, i as u32 + 1);
                assert_eq!(w[0].hash_end + 1, w[1].hash_start, "{n} shards");
            }
            let sizes: Vec<u64> = r.iter().map(|s| s.hash_end - s.hash_start).collect();
            let (min, max) = (sizes.iter().min().unwrap(), sizes.iter().max().unwrap());
            assert!(max - min <= 1, "{n} shards: {min}..{max}");
        }
    }

    #[test]
    fn a_primary_key_routes_to_the_same_shard_for_ever() {
        let collection = |shards| Collection {
            tenant_id: 1,
            name: "c".into(),
            id: Uuid::from_u128(7),
            state: CollectionState::Active,
            shards: shard_ranges(shards),
            fields: BTreeMap::new(),
            dropped_fields: BTreeSet::new(),
            field_ids: None,
            active: Vec::new(),
            reported: Default::default(),
            codebooks: Default::default(),
            version: 1,
            data_replicas: 1,
            search_replicas: None,
            activation_replicas: None,
        };
        let keys = ["", "a", "doc-1", "doc-2", "é", "another key", "k7", "k8"];
        let at = |shards| -> Vec<usize> {
            let c = collection(shards);
            keys.iter().map(|k| c.shard_of(k.as_bytes())).collect()
        };
        // Pinned: another hash, input or byte order would look for stored documents on the
        // wrong Shard.
        assert_eq!(at(4), [1, 3, 2, 3, 2, 1, 3, 0]);
        assert_eq!(at(1), [0; 8]);
    }

    #[test]
    fn names_follow_the_rule() {
        for ok in ["a", "articles", "a-b_c9", &"x".repeat(63)] {
            assert!(valid_name(ok), "{ok}");
        }
        for bad in ["", "Articles", "a b", "a.b", "é", &"x".repeat(64)] {
            assert!(!valid_name(bad), "{bad}");
        }
    }

    #[test]
    fn a_version_written_before_dropped_fields_or_field_ids_were_recorded_still_reads() {
        let mut catalog = Catalog {
            version: 1,
            collections: vec![collection("a")],
            ..Default::default()
        };
        catalog.collections[0].field_ids = Some(BTreeMap::new());
        let mut json = serde_json::to_value(&catalog).unwrap();
        let written = json["collections"][0].as_object_mut().unwrap();
        assert!(written.remove("dropped_fields").is_some());
        assert!(written.remove("field_ids").is_some());
        let read: Catalog = serde_json::from_value(json).unwrap();
        assert!(read.collections[0].dropped_fields.is_empty());
        assert_eq!(read.collections[0].field_ids, None);
    }

    #[test]
    fn a_node_s_addresses_written_before_its_api_address_was_recorded_still_read() {
        // As a Raft log, snapshot or message of before carries them, in CBOR.
        #[derive(Serialize)]
        struct Before {
            api: Option<SocketAddr>,
            cluster: Option<String>,
        }
        let before = Before {
            api: Some(SocketAddr::from(([10, 0, 0, 1], 8080))),
            cluster: Some("thoth-0.thoth:8082".into()),
        };
        let mut cbor = Vec::new();
        ciborium::into_writer(&before, &mut cbor).unwrap();
        let read: NodeAddr = ciborium::from_reader(cbor.as_slice()).unwrap();
        let (api, cluster) = (before.api, before.cluster);
        let expected = NodeAddr {
            api,
            api_address: None,
            cluster,
            release: None,
        };
        assert_eq!(read, expected);
    }

    #[test]
    fn a_declaration_refuses_a_member_it_does_not_know_from_json_and_skips_it_from_cbor() {
        // A client's: refused, at every level, as every request body member it does not know.
        for json in [
            r#"{"txt": {}}"#,
            r#"{"text": {"folding": true}}"#,
            r#"{"vector": {"dims": 4, "metric": "cosine", "nlist": 8}}"#,
            r#"{"multi_vector": {"dims": 2, "metric": "l2", "max_vectors": 4, "pool": 1}}"#,
        ] {
            let refused = serde_json::from_str::<FieldDecl>(json)
                .unwrap_err()
                .to_string();
            assert!(refused.contains("unknown field"), "{json}: {refused}");
        }
        // The Catalog's, as a later release's change or snapshot carries it: skipped.
        let later = r#"{"sparse": {}, "text": {"stemmer": null, "folding": true},
            "vector": {"dims": 4, "metric": "cosine", "nlist": 8},
            "multi_vector": {"dims": 2, "metric": "l2", "max_vectors": 4, "pool": 1}}"#;
        let later: ciborium::Value = serde_json::from_str(later).unwrap();
        let mut cbor = Vec::new();
        ciborium::into_writer(&later, &mut cbor).unwrap();
        let read: FieldDecl = ciborium::from_reader(cbor.as_slice()).unwrap();
        let expected = FieldDecl {
            text: Some(AnalyzerConfig {
                stemmer: None,
                ..Default::default()
            }),
            filter: false,
            vector: Some(VectorDecl {
                dims: 4,
                metric: Metric::Cosine,
            }),
            multi_vector: Some(MultiVectorDecl {
                dims: 2,
                metric: Metric::L2,
                max_vectors: 4,
            }),
        };
        assert_eq!(read, expected);
    }

    fn declared(names: &[&str]) -> BTreeMap<String, FieldDecl> {
        (names.iter())
            .map(|n| (n.to_string(), FieldDecl::default()))
            .collect()
    }

    fn alter(id: Uuid, fields: &[&str], dropped: &[&str]) -> Change {
        Change::Alter {
            id,
            read: None,
            fields: declared(fields),
            dropped_fields: dropped.iter().map(|n| n.to_string()).collect(),
        }
    }

    #[test]
    fn a_field_s_id_is_assigned_by_the_change_that_declares_it_alike_on_every_node() {
        let mut c = collection("a");
        let id = c.id;
        (c.fields, c.dropped_fields) = (declared(&["title", "body"]), BTreeSet::new());
        c.field_ids = Some(BTreeMap::new());
        let changes = [
            creating(c),
            // A dropped field keeps its id; the new ones take the next, in name order.
            alter(id, &["title", "zeta", "alpha"], &["body"]),
            alter(id, &["title", "zeta", "alpha", "abstract"], &["body"]),
        ];
        let (mut one, mut other) = (Catalog::default(), Catalog::default());
        for change in changes {
            one.apply(change.clone()).unwrap();
            other.apply(change).unwrap();
        }
        assert_eq!(
            one, other,
            "every Node applying the log assigns the same ids"
        );
        let a = &one.collections[0];
        let names = ["body", "title", "alpha", "zeta", "abstract"];
        assert_eq!(a.field_names(), names);
        let ids = (names.iter().enumerate()).map(|(i, n)| (n.to_string(), i as u16));
        assert_eq!(a.field_ids, Some(ids.collect()));
        // `fields` in name order: abstract, alpha, title, zeta.
        assert_eq!(a.declared_ids(), Some(vec![4, 2, 1, 3]));

        // Refused, changing nothing: a create carrying an id, and an alter past the id space.
        let applied = one.clone();
        let mut carrying = collection("b");
        carrying.field_ids = Some(BTreeMap::from([("title".to_string(), 7)]));
        assert!(one.apply(creating(carrying)).is_err());
        let many: Vec<String> = (0..MAX_FIELD_IDS - 4).map(|i| format!("f{i}")).collect();
        let many: Vec<&str> = many.iter().map(String::as_str).collect();
        assert!(one.apply(alter(id, &many, &["body"])).is_err());
        assert_eq!(one, applied);
        assert!(one.apply(alter(id, &many[1..], &["body"])).is_ok());
        assert_eq!(
            one.collections[0].field_ids.as_ref().unwrap().len(),
            MAX_FIELD_IDS
        );
    }

    /// thoth-ng-5eyq.105: an alter replaces every field, so one made from an earlier version of the
    /// Collection would undo the change made since; one that names no version, as those of an
    /// earlier release in the log, is applied as they applied it.
    #[test]
    fn an_alter_made_from_an_earlier_version_of_its_collection_is_refused() {
        let mut c = collection("a");
        let id = c.id;
        (c.fields, c.dropped_fields) = (declared(&["title"]), BTreeSet::new());
        c.field_ids = Some(BTreeMap::new());
        let mut catalog = Catalog::default();
        let created = catalog.apply(creating(c)).unwrap();
        let from = |version, fields: &[&str]| match alter(id, fields, &[]) {
            Change::Alter {
                fields,
                dropped_fields,
                ..
            } => Change::Alter {
                id,
                read: Some(version),
                fields,
                dropped_fields,
            },
            change => change,
        };
        // Another Collection's change leaves the version as the alter read it.
        catalog.apply(creating(collection("b"))).unwrap();
        let altered = catalog.apply(from(created, &["title", "body"])).unwrap();
        let held = catalog.clone();
        let refused = catalog
            .apply(from(created, &["title", "kind"]))
            .unwrap_err();
        assert!(refused.contains("call again"), "{refused}");
        assert_eq!(catalog, held);
        (catalog.apply(from(altered, &["title", "body", "kind"]))).unwrap();
        catalog.apply(alter(id, &["title"], &[])).unwrap();
        assert_eq!(catalog.collections[0].fields, declared(&["title"]));
    }

    #[test]
    fn a_definition_is_active_once_every_node_holding_a_replica_reports_it_in_its_predecessor_s_place(
    ) {
        let nodes: Vec<Uuid> = (1..=3).map(Uuid::from_u128).collect();
        let node = NodeRecord {
            addr: NodeAddr::default(),
            state: NodeState::Active,
            voter: false,
            joined: 0,
        };
        let mut catalog = Catalog {
            nodes: nodes.iter().map(|id| (*id, node.clone())).collect(),
            ..Default::default()
        };
        // Two Shards, on the first two Nodes; the third holds no Replica.
        let mut c = collection("a");
        let id = c.id;
        let text = |stemmer| FieldDecl {
            text: Some(AnalyzerConfig {
                stemmer,
                ..Default::default()
            }),
            ..Default::default()
        };
        let stemmed = text(AnalyzerConfig::default().stemmer);
        (c.shards, c.dropped_fields) = (shard_ranges(2), BTreeSet::new());
        c.fields = BTreeMap::from([("title".to_string(), stemmed.clone())]);
        c.field_ids = Some(BTreeMap::new());
        catalog.apply(creating(c)).unwrap();
        // A create's definitions are active from its version: its Shards are created empty.
        let created = catalog.collections[0].clone();
        let old = stemmed.definitions(0)[0].clone();
        assert_eq!(created.active, std::slice::from_ref(&old));

        // A replacement and a new filter field: the old definition stays active meanwhile.
        let unstemmed = text(None);
        let new = unstemmed.definitions(0)[0].clone();
        let filter = FieldDecl {
            filter: true,
            ..Default::default()
        };
        let fields = BTreeMap::from([
            ("title".to_string(), unstemmed),
            ("year".to_string(), filter.clone()),
        ]);
        let altering = Change::Alter {
            id,
            read: None,
            fields,
            dropped_fields: BTreeSet::new(),
        };
        let altered = catalog.apply(altering).unwrap();
        let year = filter.definitions(1)[0].clone();
        assert_eq!(catalog.collections[0].active, std::slice::from_ref(&old));
        let report = |node: Uuid, definitions: &[&IndexDefinition]| Change::IndexesActive {
            id,
            node,
            definitions: definitions.iter().map(|d| d.definition_id()).collect(),
        };

        // One Node reports both, the other only the filter: the filter is active, at a new
        // version of the Collection; then the replacement, in its predecessor's place.
        let mut log = vec![
            report(nodes[0], &[&new, &year]),
            report(nodes[1], &[&year]),
            report(nodes[1], &[&new, &year]),
        ];
        let mut other = catalog.clone();
        let first = catalog.apply(log[0].clone()).unwrap();
        assert_eq!(catalog.collections[0].version, altered, "nothing activated");
        let second = catalog.apply(log[1].clone()).unwrap();
        assert_eq!(catalog.collections[0].version, second);
        assert_eq!(catalog.collections[0].active, [old.clone(), year.clone()]);
        let third = catalog.apply(log[2].clone()).unwrap();
        assert_eq!(
            (
                &catalog.collections[0].active,
                catalog.collections[0].version
            ),
            (&vec![year.clone(), new.clone()], third)
        );
        assert_eq!(catalog.collections[0].reported, BTreeMap::new());
        assert!(first < second && second < third);

        // Refused, changing nothing: a report of what is active, or of what is not declared.
        let applied = catalog.clone();
        assert!(catalog.apply(report(nodes[0], &[&new])).is_err());
        assert!(catalog.apply(report(nodes[0], &[&old])).is_err());
        assert_eq!(catalog, applied);
        // A field that loses its filter loses its active definition with it.
        let fields = BTreeMap::from([
            ("title".to_string(), text(None)),
            ("year".to_string(), FieldDecl::default()),
        ]);
        let dropping_filter = Change::Alter {
            id,
            read: None,
            fields,
            dropped_fields: BTreeSet::new(),
        };
        catalog.apply(dropping_filter.clone()).unwrap();
        assert_eq!(catalog.collections[0].active, [new]);

        // Every Node applying the log reaches the same Catalog.
        log.extend([report(nodes[0], &[&old]), dropping_filter]);
        for change in log {
            let _ = other.apply(change);
        }
        assert_eq!(other.collections[0].active, catalog.collections[0].active);
    }

    /// thoth-ng-yyyx.22: exactly one Node trains a Collection's Codebooks and the Catalog says
    /// which; the version and its file's hash are one change.
    #[test]
    fn a_codebook_version_is_named_by_the_one_node_that_trains_it_alike_on_every_node() {
        let nodes: Vec<Uuid> = (1..=3).map(Uuid::from_u128).collect();
        let node = NodeRecord {
            addr: NodeAddr::default(),
            state: NodeState::Active,
            voter: false,
            joined: 0,
        };
        let mut catalog = Catalog {
            nodes: nodes.iter().map(|id| (*id, node.clone())).collect(),
            ..Default::default()
        };
        let vector = FieldDecl {
            vector: Some(VectorDecl {
                dims: 8,
                metric: Metric::L2,
            }),
            ..Default::default()
        };
        let text = FieldDecl {
            text: Some(AnalyzerConfig::default()),
            ..Default::default()
        };
        let mut c = collection("a");
        let id = c.id;
        (c.shards, c.dropped_fields) = (shard_ranges(3), BTreeSet::new());
        c.fields = BTreeMap::from([
            ("embedding".to_string(), vector.clone()),
            ("title".to_string(), text.clone()),
        ]);
        c.field_ids = Some(BTreeMap::new());
        catalog.apply(creating(c)).unwrap();
        // Shard 1 is on the first Node, which holds its Primary Replica: it trains.
        let created = catalog.collections[0].clone();
        assert_eq!(catalog.trainer(&created), Some(nodes[0]));
        let embedding = vector.definitions(0)[0].definition_id();
        let title = text.definitions(1)[0].definition_id();
        let named = |version, node| CodebookVersion {
            version,
            hash: [version as u8; 32],
            bytes: 1_000 + version,
            node,
        };
        let proposed = |definition, version, node| Change::Codebook {
            id,
            definition,
            codebook: named(version, node),
        };
        let log = vec![
            proposed(embedding, 1, nodes[0]),
            // Refused: the same version again, one from a Node that does not train, one of a
            // definition that is not a vector's, and one of a Collection that does not exist.
            proposed(embedding, 1, nodes[0]),
            proposed(embedding, 2, nodes[1]),
            proposed(title, 2, nodes[0]),
            Change::Codebook {
                id: Uuid::from_u128(99),
                definition: embedding,
                codebook: named(2, nodes[0]),
            },
            // A retrain's, which advances.
            proposed(embedding, 2, nodes[0]),
        ];
        let mut other = catalog.clone();
        let outcomes: Vec<bool> = (log.iter())
            .map(|change| catalog.apply(change.clone()).is_ok())
            .collect();
        assert_eq!(outcomes, [true, false, false, false, false, true]);
        let c = &catalog.collections[0];
        assert_eq!(
            c.codebooks,
            BTreeMap::from([(embedding, named(2, nodes[0]))])
        );
        // Each one named is a change of the Collection, which its Nodes reconcile.
        assert_eq!(c.version, catalog.version);
        assert_eq!(catalog.version, created.version + 2);
        // A Codebook leaves with its field.
        let dropping = Change::Alter {
            id,
            read: None,
            fields: BTreeMap::from([("title".to_string(), text)]),
            dropped_fields: BTreeSet::from(["embedding".to_string()]),
        };
        catalog.apply(dropping.clone()).unwrap();
        assert_eq!(catalog.collections[0].codebooks, BTreeMap::new());
        // Every Node applying the log reaches the same Catalog.
        for change in log.into_iter().chain([dropping]) {
            let _ = other.apply(change);
        }
        assert_eq!(other, catalog);

        // A Node left alone in its Catalog, as by a recovery naming the others lost, trains only
        // as its Placement names: Shard 1 went with the first Node, and no Node trains.
        let alone = Catalog {
            nodes: BTreeMap::from([(nodes[2], node)]),
            ..catalog
        };
        assert_eq!(alone.trainer(&alone.collections[0]), Some(nodes[0]));
    }

    /// thoth-ng-yyyx.63: before a definition's first Codebook version is named, a Node holding
    /// the Primary Replica of one of the Collection's Shards may name it, as a stand-in for a
    /// trainer the Leader counts down; once one is named, only the trainer names the next.
    #[test]
    fn a_first_codebook_version_is_named_by_the_trainer_or_a_stand_in_holding_a_primary_replica() {
        let nodes: Vec<Uuid> = (1..=3).map(Uuid::from_u128).collect();
        let node = NodeRecord {
            addr: NodeAddr::default(),
            state: NodeState::Active,
            voter: false,
            joined: 0,
        };
        let mut catalog = Catalog {
            nodes: nodes.iter().map(|id| (*id, node.clone())).collect(),
            ..Default::default()
        };
        let vector = FieldDecl {
            vector: Some(VectorDecl {
                dims: 8,
                metric: Metric::L2,
            }),
            ..Default::default()
        };
        let mut c = collection("a");
        let id = c.id;
        (c.shards, c.dropped_fields) = (shard_ranges(3), BTreeSet::new());
        c.fields = BTreeMap::from([("embedding".to_string(), vector.clone())]);
        c.field_ids = Some(BTreeMap::new());
        catalog.apply(creating(c)).unwrap();
        // Shard n is on Node n, which holds its Primary Replica, and trains through it alone.
        let created = catalog.collections[0].clone();
        for s in &created.shards {
            let trainers: Vec<Uuid> = s.trainers().collect();
            assert_eq!(trainers, [s.primary_replica.unwrap()]);
        }
        let down = |n: &[usize]| n.iter().map(|at| nodes[*at]).collect::<BTreeSet<_>>();
        assert_eq!(catalog.stand_in(&created, &down(&[])), Some(nodes[0]));
        assert_eq!(catalog.stand_in(&created, &down(&[0])), Some(nodes[1]));
        assert_eq!(catalog.stand_in(&created, &down(&[0, 1])), Some(nodes[2]));
        assert_eq!(catalog.stand_in(&created, &down(&[0, 1, 2])), None);
        let embedding = vector.definitions(0)[0].definition_id();
        let proposed = |version, node| Change::Codebook {
            id,
            definition: embedding,
            codebook: CodebookVersion {
                version,
                hash: [version as u8; 32],
                bytes: 1_000 + version,
                node,
            },
        };
        let outcomes: Vec<bool> = [
            // A Node holding no Primary Replica of it stands in for none.
            proposed(1, Uuid::from_u128(9)),
            proposed(1, nodes[1]),
            // Named: only the trainer names the next.
            proposed(2, nodes[1]),
            proposed(2, nodes[0]),
        ]
        .into_iter()
        .map(|change| catalog.apply(change).is_ok())
        .collect();
        assert_eq!(outcomes, [false, true, false, true]);
        assert_eq!(catalog.collections[0].codebooks[&embedding].node, nodes[0]);
    }

    /// thoth-ng-5eyq.19: a replicated Collection's Codebooks are trained by the lowest Node id
    /// among the Data Replicas of its lowest Shard, stood in for by the next Data Replica up,
    /// that Shard's then the next Shard's, all named from the Catalog alone; a first version is
    /// taken from any Data Replica of the Collection, and the next only from the trainer.
    #[test]
    fn a_replicated_collection_s_codebook_is_named_by_its_lowest_data_replica_or_a_stand_in() {
        let nodes: Vec<Uuid> = (1..=3).map(Uuid::from_u128).collect();
        let node = NodeRecord {
            addr: NodeAddr::default(),
            state: NodeState::Active,
            voter: false,
            joined: 0,
        };
        let mut catalog = Catalog {
            nodes: nodes.iter().map(|id| (*id, node.clone())).collect(),
            level: Some(Level::REPLICATION),
            ..Default::default()
        };
        let vector = FieldDecl {
            vector: Some(VectorDecl {
                dims: 8,
                metric: Metric::L2,
            }),
            ..Default::default()
        };
        let mut c = collection("a");
        let id = c.id;
        (c.shards, c.dropped_fields, c.data_replicas) = (shard_ranges(2), BTreeSet::new(), 2);
        c.fields = BTreeMap::from([("embedding".to_string(), vector.clone())]);
        c.field_ids = Some(BTreeMap::new());
        catalog.apply(creating(c)).unwrap();
        // Shard 1 on Nodes 1 and 2, Shard 2 on Nodes 3 and 1: no Primary Replica named.
        let created = catalog.collections[0].clone();
        let placed = |at: &[usize]| at.iter().map(|n| nodes[*n]).collect::<BTreeSet<_>>();
        assert_eq!(created.shards[0].data_replicas, placed(&[0, 1]));
        assert_eq!(created.shards[1].data_replicas, placed(&[0, 2]));
        assert_eq!(catalog.trainer(&created), Some(nodes[0]));
        let down = |n: &[usize]| n.iter().map(|at| nodes[*at]).collect::<BTreeSet<_>>();
        assert_eq!(catalog.stand_in(&created, &down(&[])), Some(nodes[0]));
        assert_eq!(catalog.stand_in(&created, &down(&[0])), Some(nodes[1]));
        assert_eq!(catalog.stand_in(&created, &down(&[0, 1])), Some(nodes[2]));
        assert_eq!(catalog.stand_in(&created, &down(&[0, 1, 2])), None);
        let mut left = catalog.clone();
        left.nodes.remove(&nodes[0]);
        assert_eq!(left.stand_in(&created, &down(&[])), Some(nodes[1]), "lost");
        let embedding = vector.definitions(0)[0].definition_id();
        let proposed = |version, node| Change::Codebook {
            id,
            definition: embedding,
            codebook: CodebookVersion {
                version,
                hash: [version as u8; 32],
                bytes: 1_000 + version,
                node,
            },
        };
        let log = [
            // A Node holding no Data Replica of it stands in for none.
            proposed(1, Uuid::from_u128(9)),
            // A Data Replica of the second Shard stands in.
            proposed(1, nodes[2]),
            // Named: only the trainer names the next, not another Data Replica of Shard 1.
            proposed(2, nodes[1]),
            proposed(2, nodes[0]),
        ];
        let mut other = catalog.clone();
        let outcomes: Vec<bool> = (log.iter())
            .map(|change| catalog.apply(change.clone()).is_ok())
            .collect();
        assert_eq!(outcomes, [false, true, false, true]);
        assert_eq!(catalog.collections[0].codebooks[&embedding].node, nodes[0]);
        for change in log {
            let _ = other.apply(change);
        }
        assert_eq!(other, catalog, "every Node applying the log names alike");
    }

    #[test]
    fn a_create_is_placed_and_checked_when_applied_alike_on_every_node() {
        let ids: Vec<Uuid> = (1..=4).map(Uuid::from_u128).collect();
        let node = NodeRecord {
            addr: NodeAddr::default(),
            state: NodeState::Active,
            voter: false,
            joined: 0,
        };
        let catalog = Catalog {
            nodes: ids.iter().map(|id| (*id, node.clone())).collect(),
            ..Default::default()
        };
        let with = |mut c: Collection, shards| {
            c.shards = shard_ranges(shards);
            Change::Create {
                collection: c,
                max_collections: 3,
            }
        };
        let two = collection("two");
        let changes = [
            with(collection("four"), 4),
            with(two.clone(), 2),
            with(collection("four"), 1),
            with(collection("three"), 3),
            with(collection("five"), 1),
            Change::Drop(two.id),
            with(collection("five"), 1),
        ];
        let (mut one, mut other) = (catalog.clone(), catalog);
        let outcomes: Vec<bool> = (changes.iter())
            .map(|change| one.apply(change.clone()).is_ok())
            .collect();
        for change in changes {
            let _ = other.apply(change);
        }
        assert_eq!(
            one, other,
            "every Node applying the log places and refuses alike"
        );
        // Refused: a name taken, and a fourth Collection; a dropping one does not count.
        assert_eq!(outcomes, [true, true, false, true, false, true, true]);
        let on = |name: &str| -> Vec<Uuid> {
            let c = one.collections.iter().find(|c| c.name == name).unwrap();
            for s in &c.shards {
                let only = BTreeSet::from([s.primary_replica.unwrap()]);
                assert_eq!(
                    (&s.placement, &s.in_sync, s.primary_term),
                    (&only, &only, 0)
                );
            }
            c.shards
                .iter()
                .map(|s| s.primary_replica.unwrap())
                .collect()
        };
        // Each on the Node holding the fewest Replicas, the lowest id first; a dropping
        // Collection's Replicas are still held.
        assert_eq!(on("four"), ids);
        assert_eq!(on("two"), [ids[0], ids[1]]);
        assert_eq!(on("three"), [ids[2], ids[3], ids[0]]);
        assert_eq!(on("five"), [ids[1]]);
    }

    /// thoth-ng-5eyq.6: a Shard of a Collection of several Data Replicas is placed on that many
    /// Nodes, each taken by the rule of one Replica, never two on one Node, and keeps no Primary
    /// Replica, Primary term or In-sync set; more than the Nodes not draining is refused alike on
    /// every Node, and a Collection of one is placed and encoded as before.
    #[test]
    fn a_replicated_shard_is_placed_on_distinct_nodes_holding_the_fewest_replicas() {
        let ids: Vec<Uuid> = (1..=4).map(Uuid::from_u128).collect();
        let node = |state| NodeRecord {
            addr: NodeAddr::default(),
            state,
            voter: false,
            joined: 0,
        };
        let mut nodes: BTreeMap<Uuid, NodeRecord> = ids
            .iter()
            .map(|id| (*id, node(NodeState::Active)))
            .collect();
        nodes.insert(ids[3], node(NodeState::Draining));
        let catalog = Catalog {
            nodes,
            level: Some(Level::REPLICATION),
            ..Default::default()
        };
        let with = |name: &str, shards, data_replicas| Change::Create {
            collection: Collection {
                shards: shard_ranges(shards),
                data_replicas,
                ..collection(name)
            },
            max_collections: 9,
        };
        let changes = [
            with("one", 1, 1),
            with("three", 2, 3),
            with("four", 1, 4),
            with("zero", 1, 0),
            with("two", 2, 2),
        ];
        let (mut one, mut other) = (catalog.clone(), catalog);
        let outcomes: Vec<_> = (changes.iter())
            .map(|change| one.apply(change.clone()).map(|_| ()))
            .collect();
        for change in changes {
            let _ = other.apply(change);
        }
        assert_eq!(one, other, "every Node places and refuses alike");
        assert!(outcomes[2]
            .as_ref()
            .unwrap_err()
            .contains("more than the 3 Nodes"));
        assert!(outcomes[3].is_err());
        assert!(
            [0, 1, 4].iter().all(|i| outcomes[*i].is_ok()),
            "{outcomes:?}"
        );
        let shards = |name: &str| one.collection(1, name).unwrap().shards.clone();
        let placed = |ns: &[usize]| ns.iter().map(|n| ids[*n]).collect::<BTreeSet<_>>();
        // Node 1 holds "one"'s Replica: each Shard of "three" takes all three Nodes not
        // draining; then "two" the two holding the fewest, the lowest ids first.
        let [first, second] = [&shards("two")[0], &shards("two")[1]];
        for (s, on) in [
            (&shards("three")[0], placed(&[0, 1, 2])),
            (&shards("three")[1], placed(&[0, 1, 2])),
            (first, placed(&[1, 2])),
            (second, placed(&[0, 1])),
        ] {
            assert_eq!((&s.placement, &s.data_replicas), (&on, &on));
            assert_eq!((s.primary_replica, s.primary_term), (None, 0));
            assert!(s.in_sync.is_empty() && s.replicated());
        }
        let alone = &shards("one")[0];
        assert!(!alone.replicated() && alone.primary_replica == Some(ids[0]));
        // A Collection of one Replica per Shard writes neither new field.
        let names = |name: &str| {
            let mut bytes = Vec::new();
            ciborium::into_writer(one.collection(1, name).unwrap(), &mut bytes).unwrap();
            String::from_utf8_lossy(&bytes).contains("data_replicas")
        };
        assert_eq!((names("one"), names("three")), (false, true));
        // A draining Node holding Data Replicas is told their groups replace them, not to move
        // them.
        one.nodes.get_mut(&ids[1]).unwrap().state = NodeState::Draining;
        let why = one.removable(ids[1]).unwrap_err();
        assert!(why.contains("replace as it drains"), "{why}");
        assert!(
            why.contains("`three`") && !why.contains("move them off"),
            "{why}"
        );
    }

    #[test]
    fn search_only_replicas_are_placed_beside_the_data_replicas_and_recorded_with_their_incarnations(
    ) {
        let ids: Vec<Uuid> = (1..=5).map(Uuid::from_u128).collect();
        let node = |state| NodeRecord {
            addr: NodeAddr::default(),
            state,
            voter: false,
            joined: 0,
        };
        let mut nodes: BTreeMap<Uuid, NodeRecord> = ids
            .iter()
            .map(|id| (*id, node(NodeState::Active)))
            .collect();
        nodes.insert(ids[4], node(NodeState::Draining));
        let catalog = Catalog {
            nodes,
            level: Some(Level::REPLICATION),
            ..Default::default()
        };
        let with = |name: &str, shards, data_replicas, search_replicas| Change::Create {
            collection: Collection {
                shards: shard_ranges(shards),
                data_replicas,
                search_replicas,
                ..collection(name)
            },
            max_collections: 9,
        };
        let changes = [
            with("searched", 2, 3, Some(4)),
            with("same", 1, 3, Some(3)),
            with("below", 1, 3, Some(2)),
            with("alone", 1, 1, Some(2)),
            with("over", 1, 3, Some(5)),
        ];
        let (mut one, mut other) = (catalog.clone(), catalog);
        let outcomes: Vec<_> = (changes.iter())
            .map(|change| one.apply(change.clone()).map(|_| ()))
            .collect();
        for change in changes {
            let _ = other.apply(change);
        }
        assert_eq!(one, other, "every Node places and refuses alike");
        assert!(outcomes[0].is_ok() && outcomes[1].is_ok(), "{outcomes:?}");
        let refused = |i: usize| outcomes[i].as_ref().unwrap_err().clone();
        assert!(
            refused(2).contains("below `data_replicas`"),
            "{}",
            refused(2)
        );
        assert!(
            refused(3).contains("a `data_replicas` of 1"),
            "{}",
            refused(3)
        );
        assert!(
            refused(4).contains("more than the 4 Nodes"),
            "{}",
            refused(4)
        );
        // Each Shard's Search-only Replica is on the one Node not draining its Data Replicas
        // are not on, beside them in its Placement, under an incarnation of its own.
        let c = one.collection(1, "searched").unwrap().clone();
        assert_eq!(c.search_replicas, Some(4));
        let mut incarnations = BTreeSet::new();
        for s in &c.shards {
            assert_eq!(s.data_replicas.len(), 3);
            assert_eq!(s.search_only_replicas.len(), 1);
            let (node, replica) = s.search_only_replicas.first_key_value().unwrap();
            assert!(!s.data_replicas.contains(node) && *node != ids[4], "{s:?}");
            let all: BTreeSet<Uuid> = (s.data_replicas.iter().chain([node])).copied().collect();
            assert_eq!(s.placement, all);
            assert!(!ids.contains(replica), "an incarnation is no Node's id");
            incarnations.insert(*replica);
        }
        assert_eq!(incarnations.len(), 2, "one incarnation per Replica");
        // As many as its Data Replicas: no Search-only Replica, and written as before.
        let same = one.collection(1, "same").unwrap();
        assert_eq!(same.search_replicas, None);
        assert!(same.shards[0].search_only_replicas.is_empty());
        let names = |name: &str| {
            let mut bytes = Vec::new();
            ciborium::into_writer(one.collection(1, name).unwrap(), &mut bytes).unwrap();
            let text = String::from_utf8_lossy(&bytes).into_owned();
            (
                text.contains("search_replicas"),
                text.contains("search_only_replicas"),
            )
        };
        assert_eq!(names("same"), (false, false));
        assert_eq!(names("searched"), (true, true));
        // A Node holding a Search-only Replica drains once its group took it out.
        let s = &c.shards[0];
        let (&on, &replica) = s.search_only_replicas.first_key_value().unwrap();
        let removed = |replica| Change::SearchOnlyRemoved {
            id: c.id,
            shard: s.shard_id,
            node: on,
            replica,
        };
        let refused = one.apply(removed(replica)).unwrap_err();
        assert!(refused.contains("not draining"), "{refused}");
        one.nodes.get_mut(&on).unwrap().state = NodeState::Draining;
        let why = one.removable(on).unwrap_err();
        assert!(why.contains("Search-only Replicas"), "{why}");
        let refused = one.apply(removed(ids[0])).unwrap_err();
        assert!(
            refused.contains("places no Search-only Replica"),
            "{refused}"
        );
        let at = one.apply(removed(replica)).unwrap();
        let after = one.collection(1, "searched").unwrap();
        assert_eq!(after.version, at, "its Nodes reconcile it");
        assert!(after.shards[0].search_only_replicas.is_empty());
        assert_eq!(after.shards[0].placement, s.data_replicas);
        assert_eq!(
            after.shards[0].data_replicas, s.data_replicas,
            "the quorum stays"
        );
    }

    #[test]
    fn a_search_only_replica_whose_state_is_lost_is_placed_anew_under_a_new_incarnation() {
        let ids: Vec<Uuid> = (1..=4).map(Uuid::from_u128).collect();
        let nodes = (ids.iter())
            .map(|id| {
                let record = NodeRecord {
                    addr: NodeAddr::default(),
                    state: NodeState::Active,
                    voter: false,
                    joined: 0,
                };
                (*id, record)
            })
            .collect();
        let mut catalog = Catalog {
            nodes,
            level: Some(Level::REPLICATION),
            ..Default::default()
        };
        let c = Collection {
            shards: shard_ranges(1),
            data_replicas: 3,
            search_replicas: Some(4),
            ..collection("a")
        };
        catalog.apply(creating(c.clone())).unwrap();
        let s = catalog.collections[0].shards[0].clone();
        let (&on, &replica) = s.search_only_replicas.first_key_value().unwrap();
        let lost = |replica| Change::SearchOnlyLost {
            id: c.id,
            shard: s.shard_id,
            node: on,
            replica,
        };
        let refused = catalog.apply(lost(Uuid::from_u128(9))).unwrap_err();
        assert!(
            refused.contains("places no Search-only Replica"),
            "{refused}"
        );
        let at = catalog.apply(lost(replica)).unwrap();
        let after = &catalog.collections[0];
        assert_eq!(after.version, at, "its Nodes reconcile it");
        let anew = after.shards[0].search_only_replicas[&on];
        assert_ne!(anew, replica);
        assert_eq!(anew, incarnation(c.id, s.shard_id, on, at));
        assert_eq!(
            (&after.shards[0].placement, &after.shards[0].data_replicas),
            (&s.placement, &s.data_replicas),
            "only its incarnation changes"
        );
        // The incarnation lost is not taken again.
        assert!(catalog.apply(lost(replica)).is_err());
        // A drop done on its Node takes its Search-only Replica out of the record too.
        catalog.collections[0].state = CollectionState::Dropping;
        catalog
            .apply(Change::Dropped { id: c.id, node: on })
            .unwrap();
        let s = &catalog.collections[0].shards[0];
        assert!(s.search_only_replicas.is_empty() && !s.placement.contains(&on));
    }

    /// `count` active Nodes, of ids 1 up, at [`Level::REPLICATION`], holding a Collection `a` of
    /// one Shard of three Data Replicas, on Nodes 1 to 3, and four Replicas, the Search-only
    /// Replica on Node 4.
    fn replicated_on(count: u128) -> Catalog {
        let node = NodeRecord {
            addr: NodeAddr::default(),
            state: NodeState::Active,
            voter: false,
            joined: 0,
        };
        let mut catalog = Catalog {
            nodes: (1..=count)
                .map(|i| (Uuid::from_u128(i), node.clone()))
                .collect(),
            level: Some(Level::REPLICATION),
            ..Default::default()
        };
        catalog
            .apply(creating(Collection {
                shards: shard_ranges(1),
                data_replicas: 3,
                search_replicas: Some(4),
                ..collection("a")
            }))
            .unwrap();
        catalog
    }

    /// [`activating_on`] 4 Nodes.
    fn activating() -> (Catalog, Uuid, u64, Uuid) {
        activating_on(4)
    }

    /// [`replicated_on`] `count` with a field dictionary, then altered to declare a text field
    /// `body`: the Catalog, the Collection's id, the pending definition's id and the Search-only
    /// Replica's incarnation.
    fn activating_on(count: u128) -> (Catalog, Uuid, u64, Uuid) {
        let mut catalog = replicated_on(count);
        let c = &mut catalog.collections[0];
        (c.field_ids, c.dropped_fields) = (Some(BTreeMap::new()), BTreeSet::new());
        let id = c.id;
        let body = FieldDecl {
            text: Some(AnalyzerConfig::default()),
            ..Default::default()
        };
        let fields = BTreeMap::from([("body".to_string(), body)]);
        let dropped_fields = BTreeSet::new();
        (catalog.apply(Change::Alter {
            id,
            read: None,
            fields,
            dropped_fields,
        }))
        .unwrap();
        let c = &catalog.collections[0];
        let declared = c.definitions(&c.declared_ids().unwrap());
        assert_eq!((declared.len(), c.active.len()), (1, 0));
        let search_only = *c.shards[0].search_only_replicas.values().next().unwrap();
        (
            catalog.clone(),
            id,
            declared[0].definition_id(),
            search_only,
        )
    }

    /// Replica `replica` of Shard 1 of `id` holds `definitions` in Replica generation
    /// `generation`, the Primary Replica at Raft term `term` if any.
    fn indexed(
        id: Uuid,
        replica: Uuid,
        generation: u64,
        term: Option<u64>,
        definitions: &[u64],
    ) -> Change {
        Change::ShardIndexesActive {
            id,
            shard: 1,
            replica,
            generation,
            primary_term: term,
            definitions: definitions.iter().copied().collect(),
        }
    }

    /// thoth-ng-5eyq.26.11: a pending definition of a replicated Collection activates once each
    /// Shard's Primary Replica and a majority of its Data Replicas' count of its placed Replicas,
    /// the Primary Replica among them, report it; neither a majority without the Primary Replica
    /// nor the Primary Replica alone does. Its Shards' records go with the activation.
    #[test]
    fn a_replicated_definition_activates_once_its_primary_replica_and_a_majority_of_replicas_report_it(
    ) {
        let n = Uuid::from_u128;
        let (mut catalog, id, d, search_only) = activating();
        let altered = catalog.collections[0].version;
        assert_eq!(
            catalog.collections[0].activation_minimum(&catalog.collections[0].shards[0]),
            2
        );
        let mut other = catalog.clone();
        // Two Replicas, neither the Primary Replica; then the Primary Replica without it.
        let log = [
            indexed(id, n(2), 0, None, &[d]),
            indexed(id, search_only, 0, None, &[d]),
            indexed(id, n(1), 0, Some(3), &[]),
        ];
        for change in log.iter().cloned() {
            catalog.apply(change).unwrap();
            assert!(catalog.collections[0].active.is_empty());
            assert_eq!(catalog.collections[0].version, altered, "nothing activated");
        }
        // Reported again, nothing new: refused, changing nothing.
        let held = catalog.clone();
        assert!(catalog.apply(log[1].clone()).is_err());
        assert_eq!(catalog, held);
        let activated = catalog.apply(indexed(id, n(1), 0, Some(3), &[d])).unwrap();
        let c = &catalog.collections[0];
        assert_eq!((c.active_ids(), c.version), (vec![d], activated));
        assert_eq!(
            (&c.shards[0].indexed, c.shards[0].reported_primary),
            (&BTreeMap::new(), None)
        );
        assert!(
            catalog.apply(indexed(id, n(3), 0, None, &[d])).is_err(),
            "active already"
        );
        // Every Node applying the log reaches the same Catalog.
        for change in log.into_iter().chain([indexed(id, n(1), 0, Some(3), &[d])]) {
            other.apply(change).unwrap();
        }
        assert_eq!(other.collections, catalog.collections);

        // The Primary Replica counts once within the minimum: alone, it activates nothing.
        let (mut catalog, id, d, _) = activating();
        catalog.apply(indexed(id, n(1), 0, Some(3), &[d])).unwrap();
        assert!(catalog.collections[0].active.is_empty());
        catalog.apply(indexed(id, n(3), 0, None, &[d])).unwrap();
        assert_eq!(catalog.collections[0].active_ids(), [d]);
    }

    /// thoth-ng-5eyq.26.11: what a report of a replicated Shard's Replica cannot claim is refused,
    /// changing nothing: a Search-only Replica as the Primary Replica, a Replica the Shard does not
    /// place, a Collection without Replication groups, and any of it below the cluster level.
    #[test]
    fn a_replicated_shard_s_report_claiming_what_its_replica_is_not_is_refused() {
        let n = Uuid::from_u128;
        let (mut catalog, id, d, search_only) = activating();
        let held = catalog.clone();
        let refused = catalog
            .apply(indexed(id, search_only, 0, Some(3), &[d]))
            .unwrap_err();
        assert!(refused.contains("no Data Replica"), "{refused}");
        let refused = catalog.apply(indexed(id, n(9), 0, None, &[d])).unwrap_err();
        assert!(refused.contains("places no Replica"), "{refused}");
        assert_eq!(catalog, held);
        let one = catalog.collections[0].clone();
        let mut below = holding_below(Collection {
            shards: shard_ranges(1),
            data_replicas: 3,
            ..collection("below")
        });
        let below_id = below.collections[0].id;
        assert_eq!(
            below.apply(indexed(below_id, n(1), 0, None, &[d])),
            Err(BELOW.into())
        );
        let mut single = Catalog {
            level: Some(Level::REPLICATION),
            ..Default::default()
        };
        let c = Collection {
            shards: shard_ranges(1),
            ..collection("one")
        };
        let single_id = c.id;
        single.apply(creating(c)).unwrap();
        let refused = single
            .apply(indexed(single_id, n(1), 0, None, &[d]))
            .unwrap_err();
        assert!(refused.contains("no replicated Shard"), "{refused}");
        // A replicated Collection takes no per-Node report.
        let per_node = Change::IndexesActive {
            id: one.id,
            node: n(1),
            definitions: BTreeSet::from([d]),
        };
        assert!(catalog.apply(per_node).is_err());
    }

    /// thoth-ng-5eyq.26.11: a change of a replicated Shard's Primary Replica during an activation
    /// is rechecked: once a later Raft term's Primary Replica reports, the definition waits for it
    /// to hold it, and a report of the one deposed, or of another at that term, is refused; a
    /// report of a later Replica generation replaces what that Replica reported, and one of an
    /// earlier generation is refused.
    #[test]
    fn a_change_of_primary_replica_or_replica_generation_during_an_activation_is_rechecked() {
        let n = Uuid::from_u128;
        let (mut catalog, id, d, search_only) = activating();
        catalog.apply(indexed(id, n(1), 0, Some(3), &[d])).unwrap();
        // Node 2's Replica elected at term 4, the definition not built there yet.
        catalog.apply(indexed(id, n(2), 0, Some(4), &[])).unwrap();
        catalog
            .apply(indexed(id, search_only, 0, None, &[d]))
            .unwrap();
        assert!(
            catalog.collections[0].active.is_empty(),
            "its Primary Replica lacks it"
        );
        let held = catalog.clone();
        let refused = catalog
            .apply(indexed(id, n(1), 0, Some(3), &[d]))
            .unwrap_err();
        assert!(refused.contains("Raft term 4"), "{refused}");
        assert!(catalog.apply(indexed(id, n(3), 0, Some(4), &[d])).is_err());
        assert_eq!(catalog, held);
        // The Search-only Replica installs a Shard snapshot: its next generation holds nothing yet.
        catalog
            .apply(indexed(id, search_only, 1, None, &[]))
            .unwrap();
        let refused = catalog
            .apply(indexed(id, search_only, 0, None, &[d]))
            .unwrap_err();
        assert!(refused.contains("Replica generation 1"), "{refused}");
        assert_eq!(
            catalog.collections[0].shards[0].indexed[&search_only],
            (1, BTreeSet::new())
        );
        // The new Primary Replica holds it: with Node 1's, two of four.
        catalog.apply(indexed(id, n(2), 0, Some(4), &[d])).unwrap();
        assert_eq!(catalog.collections[0].active_ids(), [d]);
    }

    /// thoth-ng-5eyq.26.11: a Replica taken out of its Shard during an activation counts no more,
    /// and the definition still activates on the Replicas placed: a Search-only Replica whose
    /// state is lost, under a new Replica incarnation, which reports anew from generation 0.
    #[test]
    fn a_replica_taken_out_of_its_shard_during_an_activation_counts_no_more_and_the_definition_still_activates(
    ) {
        let n = Uuid::from_u128;
        let (mut catalog, id, d, search_only) = activating();
        catalog
            .apply(indexed(id, search_only, 3, None, &[d]))
            .unwrap();
        let on = *catalog.collections[0].shards[0]
            .search_only_replicas
            .keys()
            .next()
            .unwrap();
        let lost = Change::SearchOnlyLost {
            id,
            shard: 1,
            node: on,
            replica: search_only,
        };
        catalog.apply(lost).unwrap();
        let indexed_now = &catalog.collections[0].shards[0].indexed;
        assert!(!indexed_now.contains_key(&search_only), "{indexed_now:?}");
        let anew = catalog.collections[0].shards[0].search_only_replicas[&on];
        catalog.apply(indexed(id, n(1), 0, Some(3), &[d])).unwrap();
        assert!(
            catalog.collections[0].active.is_empty(),
            "the lost incarnation counts no more"
        );
        catalog.apply(indexed(id, anew, 0, None, &[])).unwrap();
        catalog.apply(indexed(id, n(3), 0, None, &[d])).unwrap();
        assert_eq!(catalog.collections[0].active_ids(), [d]);
    }

    /// thoth-ng-5eyq.102: a Node lost for good leaves the cluster holding a Data Replica no Node is
    /// free to replace, once draining and counted down, and a Node that joins then replaces it.
    /// Not where a copy it may still hold is needed: its Shard's other Data Replicas that are up,
    /// one being rebuilt on its own Node not counted, no majority, or a Shard of one copy.
    #[test]
    fn a_node_lost_for_good_leaves_the_replicas_its_shards_go_on_without_and_no_other() {
        let n = Uuid::from_u128;
        let mut catalog = replicated_on(4);
        catalog.nodes.remove(&n(4));
        let (id, shard) = (
            catalog.collections[0].id,
            catalog.collections[0].shards[0].shard_id,
        );
        let down = |ids: &[u128]| ids.iter().map(|i| n(*i)).collect::<BTreeSet<_>>();
        let refused = |c: &Catalog, ids: &[u128]| c.removable_lost(n(1), &down(ids)).unwrap_err();
        assert!(refused(&catalog, &[1]).contains("not draining"));
        let drain = Change::Drain {
            node: n(1),
            draining: true,
        };
        catalog.apply(drain).unwrap();
        let why = catalog.removable(n(1)).unwrap_err();
        assert!(why.contains("?lost=true"), "{why}");
        assert!(refused(&catalog, &[]).contains("is up"));
        assert!(refused(&catalog, &[1, 2]).contains("no majority"));
        assert_eq!(catalog.removable_lost(n(1), &down(&[1])), Ok(()));

        let mut rebuilding = catalog.clone();
        let lost = Change::DataReplicaLost {
            id,
            shard,
            node: n(2),
        };
        rebuilding.apply(lost).unwrap();
        assert!(refused(&rebuilding, &[1]).contains("no majority"));

        let mut single = catalog.clone();
        let alone = Collection {
            shards: shard_ranges(1),
            ..collection("alone")
        };
        single.apply(creating(alone)).unwrap();
        let s = &mut single.collections[1].shards[0];
        s.placement = BTreeSet::from([n(1)]);
        let why = refused(&single, &[1]);
        assert!(
            why.contains("only copy") && why.contains("`alone`"),
            "{why}"
        );
        single.collections[1].state = CollectionState::Dropping;
        assert_eq!(single.removable_lost(n(1), &down(&[1])), Ok(()));

        let node = catalog.nodes.remove(&n(1)).unwrap();
        let replace = Change::ReplaceDataReplica {
            id,
            shard,
            node: n(1),
            supersedes: None,
        };
        catalog.clone().apply(replace.clone()).unwrap_err();
        let active = NodeState::Active;
        (catalog.nodes).insert(
            n(5),
            NodeRecord {
                state: active,
                ..node
            },
        );
        catalog.apply(replace).unwrap();
        let s = &catalog.collections[0].shards[0];
        assert_eq!(s.replacements, BTreeMap::from([(n(1), n(5))]));
    }

    /// A create's `activation_replicas` is refused on a Collection of one Data Replica per Shard
    /// and outside 1 to its Replicas per Shard. Set, it is how many of each Shard's Replicas, its
    /// Primary Replica among them, hold a definition before it activates: 1 is the Primary
    /// Replica alone; every Replica waits for each, but a Search-only Replica removed meanwhile
    /// is waited for no more.
    #[test]
    fn a_replicated_collection_s_activation_replicas_is_how_many_of_a_shard_s_replicas_activate_a_definition(
    ) {
        let n = Uuid::from_u128;
        let mut catalog = replicated_on(4);
        let with = |name: &str, data_replicas: u32, activation_replicas| {
            creating(Collection {
                shards: shard_ranges(1),
                data_replicas,
                search_replicas: (data_replicas > 1).then_some(4),
                activation_replicas,
                ..collection(name)
            })
        };
        for (name, data, count, why) in [
            ("none", 3, 0, "is 0: 1 to the 4 Replicas"),
            ("over", 3, 5, "is 5: 1 to the 4 Replicas"),
            ("alone", 1, 1, "is for a replicated Collection"),
        ] {
            let refused = catalog.apply(with(name, data, Some(count))).unwrap_err();
            assert!(refused.contains(why), "{refused}");
        }
        catalog.apply(with("every", 3, Some(4))).unwrap();
        assert_eq!(
            catalog.collection(1, "every").unwrap().activation_count(),
            4
        );
        assert_eq!(catalog.collections[0].activation_count(), 2, "a majority");

        let (mut alone, id, d, _) = activating();
        alone.collections[0].activation_replicas = Some(1);
        alone.apply(indexed(id, n(1), 0, Some(3), &[d])).unwrap();
        assert_eq!(
            alone.collections[0].active_ids(),
            [d],
            "its Primary Replica"
        );

        let (mut every, id, d, search_only) = activating();
        every.collections[0].activation_replicas = Some(4);
        for (replica, term) in [(n(1), Some(3)), (n(2), None), (n(3), None)] {
            every.apply(indexed(id, replica, 0, term, &[d])).unwrap();
        }
        assert!(
            every.collections[0].active.is_empty(),
            "its Search-only Replica"
        );
        let on = *every.collections[0].shards[0]
            .search_only_replicas
            .keys()
            .next()
            .unwrap();
        every.nodes.get_mut(&on).unwrap().state = NodeState::Draining;
        let removed = Change::SearchOnlyRemoved {
            id,
            shard: 1,
            node: on,
            replica: search_only,
        };
        every.apply(removed).unwrap();
        assert_eq!(
            every.collections[0].active_ids(),
            [d],
            "three Replicas placed"
        );
    }

    /// What a Data Replica reported goes with it once it is replaced, its id being its Node's:
    /// Node 1, the Primary Replica, replaced by Node 5, then replacing Node 5, its Replica empty.
    /// Its report before counts for nothing, neither as a holder nor as the Primary Replica, and
    /// its Replica anew reports from Replica generation 0, below its old one.
    #[test]
    fn a_data_replica_s_report_counts_for_nothing_once_it_is_replaced_and_its_node_comes_back() {
        let n = Uuid::from_u128;
        let (mut catalog, id, d, _) = activating_on(5);
        catalog.apply(indexed(id, n(1), 5, Some(3), &[d])).unwrap();
        let drain = |node, draining| Change::Drain { node, draining };
        let replace = |node| Change::ReplaceDataReplica {
            id,
            shard: 1,
            node,
            supersedes: None,
        };
        let empty = |node| Change::ReplacementEmpty { id, shard: 1, node };
        let replaced = |node, by| Change::DataReplicaReplaced {
            id,
            shard: 1,
            node,
            by,
        };
        let there_and_back = [
            drain(n(1), true),
            replace(n(1)),
            empty(n(5)),
            replaced(n(1), n(5)),
            drain(n(1), false),
            drain(n(5), true),
            replace(n(5)),
            empty(n(1)),
            replaced(n(5), n(1)),
        ];
        for change in there_and_back {
            catalog.apply(change).unwrap();
        }
        let s = &catalog.collections[0].shards[0];
        assert!(s.data_replicas.contains(&n(1)), "{s:?}");
        catalog.apply(indexed(id, n(2), 0, None, &[d])).unwrap();
        assert!(
            catalog.collections[0].active.is_empty(),
            "Node 1's report before"
        );
        catalog.apply(indexed(id, n(1), 0, Some(4), &[d])).unwrap();
        assert_eq!(catalog.collections[0].active_ids(), [d]);
    }

    /// A Node holding a Search-only Replica chosen to replace a Data Replica holds it no more,
    /// so a definition each of the Shard's Replicas is to hold activates once those left do.
    #[test]
    fn a_search_only_replica_given_up_to_replace_a_data_replica_is_waited_for_no_more() {
        let n = Uuid::from_u128;
        let (mut catalog, id, d, _) = activating();
        catalog.collections[0].activation_replicas = Some(4);
        for (replica, term) in [(n(1), Some(3)), (n(2), None), (n(3), None)] {
            catalog.apply(indexed(id, replica, 0, term, &[d])).unwrap();
        }
        assert!(
            catalog.collections[0].active.is_empty(),
            "its Search-only Replica"
        );
        let drain = Change::Drain {
            node: n(3),
            draining: true,
        };
        catalog.apply(drain).unwrap();
        let replace = Change::ReplaceDataReplica {
            id,
            shard: 1,
            node: n(3),
            supersedes: None,
        };
        catalog.apply(replace).unwrap();
        let s = &catalog.collections[0].shards[0];
        assert!(s.search_only_replicas.is_empty(), "{s:?}");
        assert_eq!(
            catalog.collections[0].active_ids(),
            [d],
            "three Replicas placed"
        );
    }

    /// thoth-ng-5eyq.26.7: a Data Replica on a draining Node, or on one out of the cluster, is
    /// replaced by one Catalog change at a time, alike on every Node: a Node holding no Replica
    /// of the Shard is chosen before one holding its Search-only Replica, and stays out of the
    /// Placement until its Node reports it holds no state of the Shard; reported in place of the
    /// other, it is a Data Replica, and the other leaves the Placement, its Node then removable.
    #[test]
    fn a_data_replica_on_a_node_draining_or_out_of_the_cluster_is_replaced_one_at_a_time_its_replacement_placed_once_empty(
    ) {
        let n = Uuid::from_u128;
        let mut catalog = replicated_on(5);
        let id = catalog.collections[0].id;
        let s = catalog.collections[0].shards[0].clone();
        assert_eq!(s.data_replicas, BTreeSet::from([n(1), n(2), n(3)]));
        assert_eq!(s.search_only_replicas.keys().next(), Some(&n(4)));
        let replace = |node| Change::ReplaceDataReplica {
            id,
            shard: 1,
            node,
            supersedes: None,
        };
        let empty = |node| Change::ReplacementEmpty { id, shard: 1, node };
        let replaced = |node, by| Change::DataReplicaReplaced {
            id,
            shard: 1,
            node,
            by,
        };
        let drain = |node| Change::Drain {
            node,
            draining: true,
        };
        let refused = |c: &mut Catalog, change| c.apply(change).unwrap_err();
        assert!(refused(&mut catalog, replace(n(1))).contains("not draining"));
        catalog.apply(drain(n(1))).unwrap();
        catalog.apply(drain(n(4))).unwrap();
        assert!(refused(&mut catalog, replace(n(4))).contains("no Data Replica on"));
        catalog
            .apply(Change::Drain {
                node: n(4),
                draining: false,
            })
            .unwrap();
        let mut other = catalog.clone();
        let changes = [
            replace(n(1)),
            replace(n(1)),
            drain(n(2)),
            replace(n(2)),
            replaced(n(1), n(4)),
            empty(n(4)),
            empty(n(5)),
            empty(n(5)),
        ];
        let outcomes: Vec<Outcome> = (changes.iter().cloned())
            .map(|c| catalog.apply(c))
            .collect();
        for change in changes {
            let _ = other.apply(change);
        }
        assert_eq!(catalog, other, "every Node chooses and refuses alike");
        let why = |i: usize| outcomes[i].clone().unwrap_err();
        // Node 5, holding no Replica of the Shard, before Node 4, holding its Search-only Replica.
        assert!(outcomes[0].is_ok(), "{outcomes:?}");
        assert!(why(1).contains("replaces it already"), "{}", why(1));
        assert!(why(3).contains("one at a time"), "{}", why(3));
        assert!(why(4).contains("lists no Node"), "{}", why(4));
        assert!(why(5).contains("replacing none"), "{}", why(5));
        assert!(outcomes[6].is_ok() && outcomes[7].is_err(), "{outcomes:?}");
        let s = &catalog.collections[0].shards[0];
        assert_eq!(s.replacements, BTreeMap::from([(n(1), n(5))]));
        assert_eq!(s.data_replicas, BTreeSet::from([n(1), n(2), n(3)]));
        assert_eq!(s.placement, BTreeSet::from([n(1), n(2), n(3), n(4), n(5)]));
        assert_eq!(s.search_only_replicas.keys().next(), Some(&n(4)));
        let why = catalog.removable(n(1)).unwrap_err();
        assert!(why.contains("replace as it drains"), "{why}");
        // Node 5 replacing it stays while it does.
        catalog.apply(drain(n(5))).unwrap();
        let why = catalog.removable(n(5)).unwrap_err();
        assert!(why.contains("replaces Data Replicas"), "{why}");
        catalog
            .apply(Change::Drain {
                node: n(5),
                draining: false,
            })
            .unwrap();
        assert!(refused(&mut catalog, replaced(n(1), n(4))).contains("lists no Node"));
        let at = catalog.apply(replaced(n(1), n(5))).unwrap();
        let c = &catalog.collections[0];
        assert_eq!(c.version, at, "its Nodes reconcile it");
        let s = &c.shards[0];
        assert!(s.replacements.is_empty());
        assert_eq!(s.data_replicas, BTreeSet::from([n(2), n(3), n(5)]));
        assert_eq!(s.placement, BTreeSet::from([n(2), n(3), n(4), n(5)]));
        assert_eq!(catalog.removable(n(1)), Ok(()));
        // A Node out of the cluster, as after a recovery: replaced too, by Node 4 now, the one
        // left, whose Search-only Replica is promoted in place: placed still, no longer as one.
        catalog.nodes.remove(&n(3));
        catalog.apply(replace(n(3))).unwrap();
        let s = &catalog.collections[0].shards[0];
        assert_eq!(s.replacements, BTreeMap::from([(n(3), n(4))]));
        assert!(s.search_only_replicas.is_empty());
        assert_eq!(s.placement, BTreeSet::from([n(2), n(3), n(4), n(5)]));
        // A Shard that replaces none writes nothing new.
        let mut bytes = Vec::new();
        ciborium::into_writer(&other.collections[0].shards[0], &mut bytes).unwrap();
        assert!(String::from_utf8_lossy(&bytes).contains("replacements"));
        let mut bytes = Vec::new();
        ciborium::into_writer(&replicated_on(5).collections[0].shards[0], &mut bytes).unwrap();
        assert!(!String::from_utf8_lossy(&bytes).contains("replacements"));
    }

    /// thoth-ng-5eyq.26.7: with no Node free, a Node holding the Shard's Search-only Replica
    /// replaces the Data Replica, its Search-only Replica promoted in place: placed still, no
    /// longer as a Search-only Replica; once it drains before it is a Data Replica, the change
    /// proposed again chooses another, refused while none is free, and it leaves the Placement.
    #[test]
    fn a_node_holding_a_search_only_replica_replaces_a_data_replica_once_none_is_free_and_one_draining_is_chosen_again(
    ) {
        let n = Uuid::from_u128;
        let mut catalog = replicated_on(4);
        let id = catalog.collections[0].id;
        let replace = |supersedes: Option<u128>| Change::ReplaceDataReplica {
            id,
            shard: 1,
            node: n(1),
            supersedes: supersedes.map(n),
        };
        let drain = |node| Change::Drain {
            node,
            draining: true,
        };
        catalog.apply(drain(n(1))).unwrap();
        catalog.apply(replace(None)).unwrap();
        let s = &catalog.collections[0].shards[0];
        assert_eq!(s.replacements, BTreeMap::from([(n(1), n(4))]));
        assert!(s.search_only_replicas.is_empty());
        assert_eq!(s.placement, BTreeSet::from([n(1), n(2), n(3), n(4)]));
        let why = catalog.apply(Change::ReplacementEmpty {
            id,
            shard: 1,
            node: n(4),
        });
        assert!(
            why.unwrap_err().contains("not placed yet"),
            "placed already"
        );
        // It drains before it is a Data Replica: chosen again, none free.
        catalog.apply(drain(n(4))).unwrap();
        let why = catalog.removable(n(4)).unwrap_err();
        assert!(why.contains("replaces Data Replicas"), "{why}");
        let why = catalog.apply(replace(Some(4))).unwrap_err();
        assert!(why.contains("no Node not draining can replace"), "{why}");
        // A Node joins: it is chosen, and Node 4 leaves.
        let joined = catalog.nodes[&n(2)].clone();
        catalog.nodes.insert(n(5), joined);
        catalog.apply(replace(Some(4))).unwrap();
        let s = &catalog.collections[0].shards[0];
        assert_eq!(s.replacements, BTreeMap::from([(n(1), n(5))]));
        assert_eq!(s.placement, BTreeSet::from([n(1), n(2), n(3)]));
        assert_eq!(catalog.removable(n(4)), Ok(()));
        // Placed, then draining: it leaves the Placement as another is chosen.
        let empty = Change::ReplacementEmpty {
            id,
            shard: 1,
            node: n(5),
        };
        catalog.apply(empty).unwrap();
        catalog.apply(drain(n(5))).unwrap();
        catalog.nodes.insert(n(6), catalog.nodes[&n(2)].clone());
        catalog.apply(replace(Some(5))).unwrap();
        let s = &catalog.collections[0].shards[0];
        assert_eq!(s.replacements, BTreeMap::from([(n(1), n(6))]));
        assert_eq!(s.placement, BTreeSet::from([n(1), n(2), n(3)]));
    }

    /// thoth-ng-5eyq.26.8: a Data Replica whose Node lost its state leaves the Placement, a Data
    /// Replica still, listed as replacing itself; its Node, placed again once it holds no state of
    /// the Shard, is reported a Data Replica again, keeping what it reported since. Lost again
    /// meanwhile, it starts over; its Node draining, another is chosen, and the Replica of that
    /// one lost leaves the Placement alone. Refused for a Search-only Replica, for a Node holding
    /// none, while another change of the Shard is listed, and for a group of fewer than three Data
    /// Replicas; and below the level of the release that adds it.
    #[test]
    fn a_data_replica_whose_state_is_lost_leaves_the_placement_and_rejoins_its_group() {
        let n = Uuid::from_u128;
        let mut catalog = replicated_on(5);
        let id = catalog.collections[0].id;
        let lost = |node| Change::DataReplicaLost { id, shard: 1, node };
        let empty = |node| Change::ReplacementEmpty { id, shard: 1, node };
        let refused = |catalog: &Catalog, change| catalog.clone().apply(change).unwrap_err();
        assert!(refused(&catalog, lost(n(4))).contains("no Data Replica"));
        assert!(refused(&catalog, lost(n(5))).contains("no Data Replica"));
        let mut below = catalog.clone();
        below.level = Some(Level(0, 0, 3));
        let why = below.apply(lost(n(3))).unwrap_err();
        assert!(why.contains("the cluster level is 0.0.3"), "{why}");
        let shard = |catalog: &Catalog| catalog.collections[0].shards[0].clone();
        let at = catalog.apply(lost(n(3))).unwrap();
        assert_eq!(catalog.collections[0].version, at, "its Nodes reconcile it");
        let s = shard(&catalog);
        assert_eq!(s.replacements, BTreeMap::from([(n(3), n(3))]));
        assert_eq!(s.data_replicas, BTreeSet::from([n(1), n(2), n(3)]));
        assert_eq!(s.placement, BTreeSet::from([n(1), n(2), n(4)]));
        assert!(refused(&catalog, lost(n(1))).contains("one change at a time"));
        catalog.apply(empty(n(3))).unwrap();
        assert!(shard(&catalog).placement.contains(&n(3)));
        // Lost again as it is rebuilt: out of the Placement again.
        catalog.apply(lost(n(3))).unwrap();
        assert!(!shard(&catalog).placement.contains(&n(3)));
        catalog.apply(empty(n(3))).unwrap();
        catalog.collections[0].shards[0]
            .indexed
            .insert(n(3), (1, BTreeSet::new()));
        let back = Change::DataReplicaReplaced {
            id,
            shard: 1,
            node: n(3),
            by: n(3),
        };
        catalog.apply(back).unwrap();
        let s = shard(&catalog);
        assert!(s.replacements.is_empty());
        assert_eq!(s.data_replicas, BTreeSet::from([n(1), n(2), n(3)]));
        assert_eq!(s.placement, BTreeSet::from([n(1), n(2), n(3), n(4)]));
        assert!(s.indexed.contains_key(&n(3)), "its report since stays");
        // Its Node drains as it is rebuilt: another replaces it, and comes beside the others.
        catalog.apply(lost(n(3))).unwrap();
        let drain = Change::Drain {
            node: n(3),
            draining: true,
        };
        catalog.apply(drain).unwrap();
        let replace = Change::ReplaceDataReplica {
            id,
            shard: 1,
            node: n(3),
            supersedes: Some(n(3)),
        };
        catalog.apply(replace).unwrap();
        let s = shard(&catalog);
        assert_eq!(s.replacements, BTreeMap::from([(n(3), n(5))]));
        assert_eq!(s.placement, BTreeSet::from([n(1), n(2), n(4)]));
        catalog.apply(empty(n(5))).unwrap();
        catalog.apply(lost(n(5))).unwrap();
        let s = shard(&catalog);
        assert_eq!(s.replacements, BTreeMap::from([(n(3), n(5))]));
        assert_eq!(s.placement, BTreeSet::from([n(1), n(2), n(4)]));
        // Two Data Replicas: the other is no majority without it.
        let mut two = replicated_on(5);
        two.collections[0].shards[0].data_replicas.remove(&n(1));
        let id = two.collections[0].id;
        let why = refused(
            &two,
            Change::DataReplicaLost {
                id,
                shard: 1,
                node: n(2),
            },
        );
        assert!(
            why.contains("no Data Replica its group takes back"),
            "{why}"
        );
    }

    /// thoth-ng-5eyq.26.10: a Replication group started anew from a survivor has that Replica
    /// alone, a Search-only Replica's Node too, and one draining; from nothing, its Node joins the
    /// Placement only once it reports it holds none of the Shard, and the Shard records a reset.
    /// Either way what the Shard listed goes: its other Replicas, a replacement, its Move, and what
    /// its Replicas reported with the term they did. Only the record of what it started from tells
    /// the Node that keeps its state from the one that removes it.
    #[test]
    fn a_group_started_anew_has_one_data_replica_and_keeps_or_removes_its_state_as_recorded() {
        let n = Uuid::from_u128;
        let (mut catalog, id, body, _) = activating_on(6);
        catalog
            .apply(indexed(id, n(1), 0, Some(9), &[body]))
            .unwrap();
        catalog.apply(replicated_move(id, Some(1), 5)).unwrap();
        for node in [n(4), n(6)] {
            let draining = true;
            catalog.apply(Change::Drain { node, draining }).unwrap();
        }
        let shard = |catalog: &Catalog| catalog.collections[0].shards[0].clone();
        let read = catalog.collections[0].version;
        let anew = |shard_incarnation, from| Change::GroupStartedAnew {
            id,
            shard: 1,
            read,
            shard_incarnation,
            from,
        };
        let survivor = StartedFrom::Survivor { node: n(4) };
        let nothing = StartedFrom::Nothing { node: n(3) };
        let before = shard(&catalog);
        assert!(before.moving.is_some() && before.reported_primary.is_some());
        assert_eq!(before.starts_anew(n(4)), None);

        let mut kept = catalog.clone();
        let at = kept.apply(anew(1, survivor)).unwrap();
        assert_eq!(kept.collections[0].version, at, "its Nodes reconcile it");
        let expected = ShardRange {
            data_replicas: BTreeSet::from([n(4)]),
            placement: BTreeSet::from([n(4)]),
            search_only_replicas: BTreeMap::new(),
            replacements: BTreeMap::new(),
            moving: None,
            indexed: BTreeMap::new(),
            reported_primary: None,
            shard_incarnation: 1,
            started_from: Some(survivor),
            ..before.clone()
        };
        assert_eq!(shard(&kept), expected);
        assert_eq!(expected.starts_anew(n(4)), Some(survivor));
        assert!(!expected.starts_empty(n(4)) && !expected.rebuilds(n(4)));
        assert_eq!(expected.starts_anew(n(3)), None);
        // Its group's claims start again below the term recorded before.
        kept.apply(indexed(id, n(4), 0, Some(2), &[])).unwrap();

        let mut empty = catalog.clone();
        let at = empty.apply(anew(4, nothing)).unwrap();
        let expected = ShardRange {
            data_replicas: BTreeSet::from([n(3)]),
            placement: BTreeSet::new(),
            replacements: BTreeMap::from([(n(3), n(3))]),
            shard_incarnation: 4,
            started_from: Some(nothing),
            reset: Some(at),
            ..expected
        };
        assert_eq!(shard(&empty), expected);
        assert!(expected.starts_empty(n(3)) && !expected.starts_empty(n(4)));
        let (shard_id, node) = (1, n(3));
        let reported = Change::ReplacementEmpty {
            id,
            shard: shard_id,
            node,
        };
        empty.apply(reported).unwrap();
        let s = shard(&empty);
        assert_eq!(s.placement, BTreeSet::from([n(3)]));
        assert_eq!(s.starts_anew(n(3)), Some(nothing));
        assert!(!s.starts_empty(n(3)), "emptied once");

        // Refused, nothing changed.
        let refused = |catalog: &Catalog, change: Change| {
            let mut c = catalog.clone();
            let why = c.apply(change).unwrap_err();
            assert_eq!(c, *catalog);
            why
        };
        // Its Node telling that its group started already is placed too, by the very start the
        // Catalog awaits alone.
        let started = |node, shard_incarnation| Change::GroupStarted {
            id,
            shard: 1,
            node,
            shard_incarnation,
        };
        let mut awaited = catalog.clone();
        awaited.apply(anew(4, nothing)).unwrap();
        for other in [started(n(3), 3), started(n(3), 5), started(n(4), 4)] {
            assert!(refused(&awaited, other).contains("awaits no start"));
        }
        assert!(refused(&kept, started(n(4), 1)).contains("awaits no start"));
        assert!(refused(&empty, started(n(3), 4)).contains("awaits no start"));
        awaited.apply(started(n(3), 4)).unwrap();
        assert_eq!(shard(&awaited), shard(&empty));
        let last = u64::MAX >> INCARNATION_SHIFT;
        assert!(catalog.clone().apply(anew(last, survivor)).is_ok());
        assert!(refused(&catalog, anew(last + 1, survivor)).contains("terms fit"));
        assert!(refused(&kept, anew(2, survivor)).contains("changed at version"));
        assert!(refused(&catalog, anew(0, survivor)).contains("does not start anew under 0"));
        let gone = StartedFrom::Survivor { node: n(9) };
        assert!(refused(&catalog, anew(1, gone)).contains("no Node"));
        let draining = StartedFrom::Nothing { node: n(6) };
        assert!(refused(&catalog, anew(1, draining)).contains("draining"));
        let mut below = catalog.clone();
        below.level = Some(Level(0, 0, 3));
        assert!(refused(&below, anew(1, survivor)).contains("the cluster level is 0.0.3"));
        let (shard, node) = (1, n(5));
        let reset = Change::ResetShard {
            id,
            shard,
            read: None,
            node,
        };
        assert!(refused(&catalog, reset).contains("is replicated"));
    }

    /// thoth-ng-5eyq.26.10: a group started anew is given the Data Replicas its Collection asks
    /// one at a time, each on a free Node its Primary Replica names, listed as replacing itself
    /// until its group made it a Data Replica; no Move of its one Data Replica starts meanwhile,
    /// and a Node down is not offered.
    #[test]
    fn a_group_started_anew_is_given_its_data_replicas_one_at_a_time() {
        let n = Uuid::from_u128;
        let mut catalog = replicated_on(5);
        let id = catalog.collections[0].id;
        let placed = |node| Change::DataReplicaPlaced { id, shard: 1, node };
        let shard = |catalog: &Catalog| catalog.collections[0].shards[0].clone();
        let refused = |catalog: &Catalog, change| catalog.clone().apply(change).unwrap_err();
        assert!(refused(&catalog, placed(n(5))).contains("holds the 3 Data Replicas"));
        let anew = Change::GroupStartedAnew {
            id,
            shard: 1,
            read: catalog.collections[0].version,
            shard_incarnation: 1,
            from: StartedFrom::Survivor { node: n(2) },
        };
        catalog.apply(anew).unwrap();
        assert!(refused(&catalog, replicated_move(id, Some(2), 5)).contains("one Data Replica"));
        assert!(refused(&catalog, placed(n(2))).contains("holds a Replica"));
        assert!(refused(&catalog, placed(n(9))).contains("out of the cluster"));
        let s = shard(&catalog);
        assert_eq!(catalog.data_replica_free(&s, &BTreeSet::new()), Some(n(1)));
        let down = BTreeSet::from([n(1), n(3)]);
        assert_eq!(catalog.data_replica_free(&s, &down), Some(n(4)));
        let all = (1..=5).map(n).collect();
        assert_eq!(catalog.data_replica_free(&s, &all), None);
        for node in [n(4), n(1)] {
            catalog.apply(placed(node)).unwrap();
            let s = shard(&catalog);
            assert_eq!(s.replacements, BTreeMap::from([(node, node)]));
            assert!(s.data_replicas.contains(&node) && !s.placement.contains(&node));
            assert_eq!(s.starts_anew(n(2)), None, "not alone");
            assert!(refused(&catalog, placed(n(5))).contains("one change at a time"));
            let (shard_id, by) = (1, node);
            for change in [
                Change::ReplacementEmpty {
                    id,
                    shard: shard_id,
                    node,
                },
                Change::DataReplicaReplaced {
                    id,
                    shard: shard_id,
                    node,
                    by,
                },
            ] {
                if let Change::DataReplicaReplaced { .. } = change {
                    assert!(shard(&catalog).rebuilds(node), "joining, its state lost");
                }
                catalog.apply(change).unwrap();
            }
        }
        let s = shard(&catalog);
        assert_eq!(s.data_replicas, BTreeSet::from([n(1), n(2), n(4)]));
        assert_eq!(s.placement, s.data_replicas);
        assert!(refused(&catalog, placed(n(5))).contains("holds the 3 Data Replicas"));
    }

    /// thoth-ng-5eyq.26.7: the report of a replacement its group made is recorded even when the
    /// Node replacing is not placed, as after a recovery of the Catalog lost the change placing
    /// it, and places it: the Catalog follows the group's committed Membership.
    #[test]
    fn a_replacement_reported_before_its_node_is_placed_is_recorded_and_places_it() {
        let n = Uuid::from_u128;
        let mut catalog = replicated_on(5);
        let id = catalog.collections[0].id;
        let drain = Change::Drain {
            node: n(1),
            draining: true,
        };
        catalog.apply(drain).unwrap();
        let replace = Change::ReplaceDataReplica {
            id,
            shard: 1,
            node: n(1),
            supersedes: None,
        };
        catalog.apply(replace).unwrap();
        assert!(!catalog.collections[0].shards[0].placement.contains(&n(5)));
        let replaced = Change::DataReplicaReplaced {
            id,
            shard: 1,
            node: n(1),
            by: n(5),
        };
        catalog.apply(replaced).unwrap();
        let s = &catalog.collections[0].shards[0];
        assert!(s.replacements.is_empty());
        assert_eq!(s.data_replicas, BTreeSet::from([n(2), n(3), n(5)]));
        assert_eq!(s.placement, BTreeSet::from([n(2), n(3), n(4), n(5)]));
        assert_eq!(catalog.removable(n(1)), Ok(()));
    }

    /// thoth-ng-5eyq.26.7: a proposal to replace a Data Replica names the Node it read as
    /// replacing it, none for a first, and is refused once the Shard lists another: a Primary
    /// Replica reading an earlier Catalog never chooses a Node in place of one chosen since,
    /// which its group may have made a Data Replica already.
    #[test]
    fn a_data_replica_s_replacement_proposed_from_an_earlier_catalog_is_refused() {
        let n = Uuid::from_u128;
        let mut catalog = replicated_on(5);
        let id = catalog.collections[0].id;
        let replace = |supersedes: Option<u128>| Change::ReplaceDataReplica {
            id,
            shard: 1,
            node: n(1),
            supersedes: supersedes.map(n),
        };
        let drain = |node| Change::Drain {
            node,
            draining: true,
        };
        let replacements = |c: &Catalog| c.collections[0].shards[0].replacements.clone();
        catalog.apply(drain(n(1))).unwrap();
        let why = catalog.apply(replace(Some(5))).unwrap_err();
        assert!(why.contains("earlier Catalog"), "{why}");
        catalog.apply(replace(None)).unwrap();
        assert_eq!(replacements(&catalog), BTreeMap::from([(n(1), n(5))]));
        // Node 5 drains: a first proposal, read before it was chosen, chooses none in its place.
        catalog.apply(drain(n(5))).unwrap();
        let why = catalog.apply(replace(None)).unwrap_err();
        assert!(why.contains("earlier Catalog"), "{why}");
        assert_eq!(replacements(&catalog), BTreeMap::from([(n(1), n(5))]));
        // Read since: Node 4 in its place, and a second from the same read refused.
        catalog.apply(replace(Some(5))).unwrap();
        assert_eq!(replacements(&catalog), BTreeMap::from([(n(1), n(4))]));
        catalog.apply(drain(n(4))).unwrap();
        let why = catalog.apply(replace(Some(5))).unwrap_err();
        assert!(why.contains("earlier Catalog"), "{why}");
        assert_eq!(replacements(&catalog), BTreeMap::from([(n(1), n(4))]));
    }

    /// The changes of a replicated Shard's Move of its Replica on `source` (Shard 1 of
    /// [`replicated_on`]'s Collection `id`), by Move id where they need one.
    fn move_changes(id: Uuid) -> impl Fn(&str, u64) -> Change {
        let n = Uuid::from_u128;
        move |what, at| match what {
            "empty" => Change::ReplacementEmpty {
                id,
                shard: 1,
                node: n(at.into()),
            },
            "handed" => Change::MoveHandedOver {
                id,
                shard: 1,
                move_id: at,
            },
            "abort" => Change::AbortMove {
                id,
                shard: 1,
                move_id: at,
            },
            "placed" => Change::SearchOnlyPlaced { id, shard: 1 },
            _ => unreachable!("{what}"),
        }
    }

    /// A Move of Shard 1 of Collection `id` from `source` to `destination`.
    fn replicated_move(id: Uuid, source: Option<u128>, destination: u128) -> Change {
        Change::StartMove {
            id,
            shard: 1,
            destination: Uuid::from_u128(destination),
            source: source.map(Uuid::from_u128),
        }
    }

    /// thoth-ng-5eyq.26.7: a replicated Shard's Move names its source, a Node holding a Replica
    /// of it, and goes to an active Node holding no Data Replica of it, one change at a time:
    /// from a Data Replica, it replaces that one as a drain does, its destination placed once
    /// empty, handed over once caught up, past which it is not cancelled, and ends as its
    /// replacement is reported. Alike on every Node.
    #[test]
    fn a_replicated_shard_s_move_names_its_source_and_replaces_its_data_replica_alike_on_every_node(
    ) {
        let n = Uuid::from_u128;
        let mut catalog = replicated_on(6);
        let id = catalog.collections[0].id;
        let change = move_changes(id);
        catalog
            .apply(Change::Drain {
                node: n(6),
                draining: true,
            })
            .unwrap();
        let mut other = catalog.clone();
        let refusals = [
            (replicated_move(id, None, 5), "names its source"),
            (replicated_move(id, Some(5), 6), "draining"),
            (replicated_move(id, Some(1), 9), "no Node"),
            (replicated_move(id, Some(5), 1), "holds a Data Replica"),
            (replicated_move(id, Some(1), 2), "holds a Data Replica"),
            (replicated_move(id, Some(5), 4), "holds no Replica"),
            (replicated_move(id, Some(4), 1), "holds a Data Replica"),
        ];
        for (start, why) in &refusals {
            let refused = catalog.apply(start.clone()).unwrap_err();
            assert!(refused.contains(why), "{start}: {refused}");
        }
        let unchanged = catalog.clone();
        let move_id = catalog.apply(replicated_move(id, Some(1), 5)).unwrap();
        let s = &catalog.collections[0].shards[0];
        let listed = s.moving.clone().unwrap();
        assert_eq!(
            (listed.id, listed.source, listed.destination),
            (move_id, n(1), n(5))
        );
        assert_eq!(listed.step, MoveStep::Bootstrap);
        assert_eq!(s.replacements, BTreeMap::from([(n(1), n(5))]));
        assert_eq!(s.placement, unchanged.collections[0].shards[0].placement);
        let after = [
            replicated_move(id, Some(2), 5),
            change("placed", 0),
            change("handed", move_id),
            change("empty", 5),
            change("handed", move_id),
            change("abort", move_id),
            Change::MoveBootstrapped {
                id,
                shard: 1,
                move_id,
            },
            Change::PromoteMove {
                id,
                shard: 1,
                move_id,
            },
            Change::MoveRetired {
                id,
                shard: 1,
                move_id,
            },
        ];
        let outcomes: Vec<Outcome> = (after.iter().cloned()).map(|c| catalog.apply(c)).collect();
        let why = |i: usize| outcomes[i].clone().unwrap_err();
        assert!(why(0).contains("moving already"), "{}", why(0));
        assert!(why(1).contains("one change at a time"), "{}", why(1));
        assert!(why(2).contains("not at its catch-up"), "{}", why(2));
        assert!(outcomes[3].is_ok() && outcomes[4].is_ok(), "{outcomes:?}");
        assert!(why(5).contains("handed over"), "{}", why(5));
        for i in 6..9 {
            assert!(why(i).contains("is replicated"), "{}", why(i));
        }
        let s = &catalog.collections[0].shards[0];
        assert_eq!(
            s.moving.as_ref().map(|m| m.step),
            Some(MoveStep::HandedOver)
        );
        assert!(s.placement.contains(&n(5)));
        let replaced = Change::DataReplicaReplaced {
            id,
            shard: 1,
            node: n(1),
            by: n(5),
        };
        catalog.apply(replaced.clone()).unwrap();
        let s = &catalog.collections[0].shards[0];
        assert!(s.moving.is_none() && s.replacements.is_empty(), "{s:?}");
        assert_eq!(s.data_replicas, BTreeSet::from([n(2), n(3), n(5)]));
        assert_eq!(s.placement, BTreeSet::from([n(2), n(3), n(4), n(5)]));
        for change in refusals.into_iter().map(|(c, _)| c) {
            let _ = other.apply(change);
        }
        let _ = other.apply(replicated_move(id, Some(1), 5));
        for change in after.into_iter().chain([replaced]) {
            let _ = other.apply(change);
        }
        assert_eq!(catalog, other, "every Node moves and refuses alike");
    }

    /// thoth-ng-5eyq.26.7: a Move of a Data Replica to the Node of the Shard's Search-only
    /// Replica promotes that one in place: placed still, no longer as a Search-only Replica, and
    /// at its catch-up at once, holding the Shard's state. Once it is a Data Replica, a
    /// Search-only Replica is placed anew, on the one Node free, the source, under a new Replica
    /// incarnation, and only while the Shard holds fewer than its Collection asks.
    #[test]
    fn a_move_to_the_search_only_replica_s_node_promotes_it_in_place_then_one_is_placed_anew() {
        let n = Uuid::from_u128;
        let mut catalog = replicated_on(4);
        let id = catalog.collections[0].id;
        let change = move_changes(id);
        let before = catalog.collections[0].shards[0].clone();
        let move_id = catalog.apply(replicated_move(id, Some(1), 4)).unwrap();
        let s = &catalog.collections[0].shards[0];
        assert!(s.search_only_replicas.is_empty(), "{s:?}");
        assert_eq!(s.placement, before.placement);
        assert_eq!(s.replacements, BTreeMap::from([(n(1), n(4))]));
        assert_eq!(s.moving.as_ref().map(|m| m.step), Some(MoveStep::CatchUp));
        let why = catalog.apply(change("empty", 4)).unwrap_err();
        assert!(why.contains("not placed yet"), "{why}");
        catalog.apply(change("handed", move_id)).unwrap();
        let replaced = Change::DataReplicaReplaced {
            id,
            shard: 1,
            node: n(1),
            by: n(4),
        };
        catalog.apply(replaced).unwrap();
        let s = &catalog.collections[0].shards[0];
        assert_eq!(s.placement, BTreeSet::from([n(2), n(3), n(4)]));
        assert_eq!(catalog.search_only_free(s), Some(n(1)));
        catalog.apply(change("placed", 0)).unwrap();
        let s = &catalog.collections[0].shards[0];
        let incarnation = s.search_only_replicas[&n(1)];
        assert_ne!(incarnation, before.search_only_replicas[&n(4)]);
        assert_ne!(
            incarnation,
            n(1),
            "a Replica incarnation, not its Node's id"
        );
        assert_eq!(s.placement, BTreeSet::from([n(1), n(2), n(3), n(4)]));
        let why = catalog.apply(change("placed", 0)).unwrap_err();
        assert!(why.contains("holds the 1 Search-only"), "{why}");
    }

    /// thoth-ng-5eyq.26.7: a Search-only Replica's Move places its destination at once, under a
    /// Replica incarnation of its own; it has no hand-over, and ends as its source's removal is
    /// reported, which only its Move allows of a Node active and not draining.
    #[test]
    fn a_search_only_replica_s_move_places_its_destination_and_ends_as_its_source_is_removed() {
        let n = Uuid::from_u128;
        let mut catalog = replicated_on(5);
        let id = catalog.collections[0].id;
        let change = move_changes(id);
        let r4 = catalog.collections[0].shards[0].search_only_replicas[&n(4)];
        let removed = |node, replica| Change::SearchOnlyRemoved {
            id,
            shard: 1,
            node,
            replica,
        };
        let why = catalog.clone().apply(removed(n(4), r4)).unwrap_err();
        assert!(why.contains("its Search-only Replica stays"), "{why}");
        let move_id = catalog.apply(replicated_move(id, Some(4), 5)).unwrap();
        let s = &catalog.collections[0].shards[0];
        let r5 = s.search_only_replicas[&n(5)];
        assert_ne!(r5, r4);
        assert_eq!(s.placement, BTreeSet::from([n(1), n(2), n(3), n(4), n(5)]));
        assert!(s.replacements.is_empty());
        assert_eq!(s.moving.as_ref().map(|m| m.step), Some(MoveStep::CatchUp));
        let why = catalog.apply(change("handed", move_id)).unwrap_err();
        assert!(why.contains("nothing to hand over"), "{why}");
        catalog.apply(removed(n(4), r4)).unwrap();
        let s = &catalog.collections[0].shards[0];
        assert!(s.moving.is_none(), "{s:?}");
        assert_eq!(s.search_only_replicas, BTreeMap::from([(n(5), r5)]));
        assert_eq!(s.placement, BTreeSet::from([n(1), n(2), n(3), n(5)]));
    }

    /// thoth-ng-5eyq.26.7: a replicated Shard's Move cancelled before its hand-over takes its
    /// destination out of the Placement, and the Data Replica it was to replace stays one; a
    /// Search-only Replica's Move cancelled leaves its source placed as it was.
    #[test]
    fn a_replicated_move_cancelled_before_its_hand_over_takes_its_destination_out() {
        let n = Uuid::from_u128;
        let mut catalog = replicated_on(5);
        let id = catalog.collections[0].id;
        let change = move_changes(id);
        let before = catalog.collections[0].shards[0].clone();
        let move_id = catalog.apply(replicated_move(id, Some(1), 5)).unwrap();
        catalog.apply(change("empty", 5)).unwrap();
        catalog.apply(change("abort", move_id)).unwrap();
        assert_eq!(catalog.collections[0].shards[0], before);
        let move_id = catalog.apply(replicated_move(id, Some(4), 5)).unwrap();
        catalog.apply(change("abort", move_id)).unwrap();
        assert_eq!(catalog.collections[0].shards[0], before);
        // In place: the Search-only Replica's Node leaves the Placement, to be placed anew.
        let move_id = catalog.apply(replicated_move(id, Some(1), 4)).unwrap();
        catalog.apply(change("abort", move_id)).unwrap();
        let s = &catalog.collections[0].shards[0];
        assert_eq!(s.placement, BTreeSet::from([n(1), n(2), n(3)]));
        assert!(s.search_only_replicas.is_empty() && s.replacements.is_empty());
        catalog.apply(change("placed", 0)).unwrap();
        let s = &catalog.collections[0].shards[0];
        assert_eq!(s.search_only_replicas.len(), 1, "{s:?}");
    }

    /// thoth-ng-5eyq.26.7: a Move handed over only finishes: once its destination drains, its
    /// source, active and not draining, is replaced as a drained Node's is, by another Node, and
    /// the Move ends. Before its hand-over the same proposal is refused: the Move is abandoned
    /// instead.
    #[test]
    fn a_handed_over_move_whose_destination_drains_is_finished_by_another_node() {
        let n = Uuid::from_u128;
        let mut catalog = replicated_on(6);
        let id = catalog.collections[0].id;
        let change = move_changes(id);
        let move_id = catalog.apply(replicated_move(id, Some(1), 5)).unwrap();
        catalog.apply(change("empty", 5)).unwrap();
        catalog
            .apply(Change::Drain {
                node: n(5),
                draining: true,
            })
            .unwrap();
        let replace = Change::ReplaceDataReplica {
            id,
            shard: 1,
            node: n(1),
            supersedes: Some(n(5)),
        };
        let why = catalog.clone().apply(replace.clone()).unwrap_err();
        assert!(why.contains("not draining"), "{why}");
        catalog.apply(change("handed", move_id)).unwrap();
        catalog.apply(replace).unwrap();
        let s = &catalog.collections[0].shards[0];
        assert!(s.moving.is_none(), "{s:?}");
        assert_eq!(s.replacements, BTreeMap::from([(n(1), n(6))]));
        assert!(!s.placement.contains(&n(5)));
    }

    /// thoth-ng-5eyq.26.7: a Search-only Replica removed as its Node drains is placed anew on the
    /// active Node free that holds the fewest Replicas, refused while none is free, while the
    /// Shard holds the Search-only Replicas its Collection asks, and while it replaces or moves
    /// a Replica.
    #[test]
    fn a_search_only_replica_removed_is_placed_anew_on_a_free_node_once_one_is() {
        let n = Uuid::from_u128;
        let mut catalog = replicated_on(4);
        let id = catalog.collections[0].id;
        let change = move_changes(id);
        let r4 = catalog.collections[0].shards[0].search_only_replicas[&n(4)];
        let why = catalog.clone().apply(change("placed", 0)).unwrap_err();
        assert!(why.contains("holds the 1 Search-only"), "{why}");
        let drain = |node, draining| Change::Drain { node, draining };
        catalog.apply(drain(n(4), true)).unwrap();
        let removed = Change::SearchOnlyRemoved {
            id,
            shard: 1,
            node: n(4),
            replica: r4,
        };
        catalog.apply(removed).unwrap();
        let why = catalog.clone().apply(change("placed", 0)).unwrap_err();
        assert!(why.contains("no Node not draining is free"), "{why}");
        catalog.apply(drain(n(4), false)).unwrap();
        let mut other = catalog.clone();
        let mut moving = catalog.clone();
        catalog.apply(change("placed", 0)).unwrap();
        let s = &catalog.collections[0].shards[0];
        assert!(
            s.search_only_replicas.get(&n(4)).is_some_and(|r| *r != r4),
            "{s:?}"
        );
        other.apply(change("placed", 0)).unwrap();
        assert_eq!(catalog, other, "every Node places alike");
        // Moving a Replica: one change at a time.
        moving.nodes.insert(n(5), moving.nodes[&n(1)].clone());
        moving.apply(replicated_move(id, Some(1), 5)).unwrap();
        let why = moving.apply(change("placed", 0)).unwrap_err();
        assert!(why.contains("one change at a time"), "{why}");
    }

    #[test]
    fn a_draining_node_is_placed_nothing_and_may_leave_once_no_placement_names_it() {
        let ids: Vec<Uuid> = (1..=3).map(Uuid::from_u128).collect();
        let node = NodeRecord {
            addr: NodeAddr::default(),
            state: NodeState::Active,
            voter: false,
            joined: 0,
        };
        let mut catalog = Catalog {
            nodes: ids.iter().map(|id| (*id, node.clone())).collect(),
            ..Default::default()
        };
        let drain = |node, draining| Change::Drain { node, draining };
        let create = |name: &str| creating(collection(name));
        catalog.apply(create("a")).unwrap();
        let removable = |c: &Catalog, id| c.removable(id).map_err(|why| why.contains("Shard"));
        assert_eq!(removable(&catalog, ids[0]), Err(false), "not draining");
        assert!(catalog.apply(drain(Uuid::from_u128(9), true)).is_err());
        // Drained, 1 holds a Replica still, which the refusal names.
        assert_eq!(catalog.apply(drain(ids[0], true)), Ok(2));
        let held = catalog.removable(ids[0]).unwrap_err();
        assert!(held.contains("`a`") && held.contains("Shard 1"), "{held}");
        // Nothing new is placed on it: the two others hold one Shard each, so they take the next
        // three, the lowest id first.
        catalog.apply(create("b")).unwrap();
        let b = &catalog.collections[1].shards;
        let on: Vec<Uuid> = b.iter().map(|s| s.primary_replica.unwrap()).collect();
        assert_eq!(on, [ids[1], ids[2], ids[1]]);
        // Every Node draining: a create is refused, changing nothing.
        catalog.apply(drain(ids[1], true)).unwrap();
        catalog.apply(drain(ids[2], true)).unwrap();
        let before = catalog.clone();
        assert!(catalog.apply(create("c")).is_err());
        assert_eq!(catalog, before);
        // Once its Collection is gone, nothing holds 1 back; the mark taken away, it is placed again.
        let a = catalog.collections[0].id;
        catalog.apply(Change::Drop(a)).unwrap();
        catalog.apply(Change::Remove(a)).unwrap();
        assert_eq!(catalog.removable(ids[0]), Ok(()));
        catalog.apply(drain(ids[0], false)).unwrap();
        assert_eq!(catalog.nodes[&ids[0]].state, NodeState::Active);
        catalog.apply(create("c")).unwrap();
        let c = &catalog.collections[1];
        assert!(c
            .shards
            .iter()
            .all(|s| s.placement == BTreeSet::from([ids[0]])));
    }

    #[test]
    fn a_dropping_collection_leaves_the_catalog_once_every_node_placed_on_it_reported() {
        let ids: Vec<Uuid> = (1..=3).map(Uuid::from_u128).collect();
        let node = NodeRecord {
            addr: NodeAddr::default(),
            state: NodeState::Active,
            voter: false,
            joined: 0,
        };
        let mut catalog = Catalog {
            nodes: ids.iter().map(|id| (*id, node.clone())).collect(),
            ..Default::default()
        };
        // Three Shards, one on each Node.
        let a = collection("a");
        catalog.apply(creating(a.clone())).unwrap();
        let dropped = |id, node| Change::Dropped { id, node };
        assert!(catalog.apply(dropped(a.id, ids[0])).is_err(), "active");
        catalog.apply(Change::Drop(a.id)).unwrap();
        // A Node that reported leaves its Shard; the name stays taken until the last report.
        for (at, id) in ids.iter().enumerate() {
            assert!(catalog.apply(creating(collection("a"))).is_err(), "taken");
            let version = catalog.apply(dropped(a.id, *id)).unwrap();
            let Some(c) = catalog.collection(1, "a") else {
                assert_eq!(at, 2, "the last report removes it");
                break;
            };
            let s = &c.shards[at];
            let none = BTreeSet::new();
            assert_eq!(
                (&s.placement, &s.in_sync, s.primary_replica),
                (&none, &none, None)
            );
            assert_eq!((c.state, c.version), (CollectionState::Dropping, version));
        }
        assert!(catalog.apply(dropped(a.id, ids[2])).is_err(), "removed");
        catalog.apply(creating(collection("a"))).unwrap();
        // A Node lost for good never reports: out of the cluster, it holds nothing back.
        let b = catalog.collections[0].id;
        catalog.apply(Change::Drop(b)).unwrap();
        catalog.nodes.remove(&ids[2]);
        catalog.apply(dropped(b, ids[0])).unwrap();
        assert!(catalog.collection(1, "a").is_some());
        catalog.apply(dropped(b, ids[1])).unwrap();
        assert_eq!(catalog.collections, []);
    }

    /// A Node's addresses as a Node of this release records them.
    fn released() -> NodeAddr {
        NodeAddr {
            release: Some(RELEASE.into()),
            ..Default::default()
        }
    }

    #[test]
    fn a_move_between_nodes_of_different_releases_is_refused_changing_nothing() {
        let node = NodeRecord {
            addr: released(),
            state: NodeState::Active,
            voter: false,
            joined: 0,
        };
        let ids: Vec<Uuid> = (1..=2).map(Uuid::from_u128).collect();
        let mut catalog = Catalog {
            nodes: ids.iter().map(|id| (*id, node.clone())).collect(),
            ..Default::default()
        };
        catalog.apply(creating(collection("a"))).unwrap();
        let (a, s) = (&catalog.collections[0], &catalog.collections[0].shards[0]);
        let source = s.primary_replica.unwrap();
        let destination = *ids.iter().find(|id| **id != source).unwrap();
        let start = Change::StartMove {
            id: a.id,
            shard: s.shard_id,
            destination,
            source: None,
        };
        // The destination of a later release, of none recorded, or the source of none.
        for (at, release, named) in [
            (destination, Some("99.0.0"), "release 99.0.0"),
            (destination, None, "a release not recorded"),
            (source, None, "a release not recorded"),
        ] {
            let mut mixed = catalog.clone();
            mixed.nodes.get_mut(&at).unwrap().addr.release = release.map(str::to_owned);
            let unchanged = mixed.clone();
            let refused = mixed.apply(start.clone()).unwrap_err();
            assert!(refused.contains("different releases"), "{refused}");
            let both = refused.contains(named) && refused.contains(&format!("release {RELEASE}"));
            assert!(both, "{refused}");
            assert_eq!(mixed, unchanged);
        }
        // Of the same release: started.
        let version = catalog.apply(start).unwrap();
        let moving = catalog.collections[0].shards[0].moving.as_ref();
        assert_eq!(
            moving.map(|m| (m.id, m.destination)),
            Some((version, destination))
        );
    }

    #[test]
    fn a_move_between_two_releases_starts_once_one_change_allows_them_either_way_round_never_with_a_node_of_no_release(
    ) {
        let node = NodeRecord {
            addr: released(),
            state: NodeState::Active,
            voter: false,
            joined: 0,
        };
        let ids: Vec<Uuid> = (1..=2).map(Uuid::from_u128).collect();
        let mut catalog = Catalog {
            nodes: ids.iter().map(|id| (*id, node.clone())).collect(),
            ..Default::default()
        };
        catalog.apply(creating(collection("a"))).unwrap();
        let (a, s) = (&catalog.collections[0], &catalog.collections[0].shards[0]);
        let source = s.primary_replica.unwrap();
        let destination = *ids.iter().find(|id| **id != source).unwrap();
        let start = Change::StartMove {
            id: a.id,
            shard: s.shard_id,
            destination,
            source: None,
        };
        // The destination of a later release.
        let at = catalog.nodes.get_mut(&destination).unwrap();
        at.addr.release = Some("99.0.0".into());
        assert!(catalog.clone().apply(start.clone()).is_err());

        // Allowed by one change, stored in order; the same pair again, the other way round,
        // changes nothing.
        let allow = |a: &str, b: &str| Change::AllowMovesBetween {
            releases: [a.into(), b.into()],
        };
        let version = catalog.apply(allow("99.0.0", RELEASE)).unwrap();
        let pair = BTreeSet::from([[RELEASE.to_string(), "99.0.0".to_string()]]);
        assert_eq!((catalog.version, &catalog.moves_between), (version, &pair));
        let allowed = catalog.clone();
        assert_eq!(catalog.apply(allow(RELEASE, "99.0.0")), Ok(version));
        assert_eq!(catalog.apply(allow("99.0.0", RELEASE)), Ok(version));
        assert_eq!(catalog, allowed);

        // A Node of no release recorded is refused all the same, source or destination.
        for at in [destination, source] {
            let mut unknown = catalog.clone();
            unknown.nodes.get_mut(&at).unwrap().addr.release = None;
            let unchanged = unknown.clone();
            let refused = unknown.apply(start.clone()).unwrap_err();
            assert!(refused.contains("a release not recorded"), "{refused}");
            assert_eq!(unknown, unchanged);
        }
        // Between the two releases allowed: started.
        let version = catalog.apply(start).unwrap();
        let moving = catalog.collections[0].shards[0].moving.as_ref();
        assert_eq!(
            moving.map(|m| (m.id, m.destination)),
            Some((version, destination))
        );
    }

    #[test]
    fn an_allowance_of_moves_between_one_release_or_an_empty_one_is_refused_changing_nothing() {
        let mut catalog = Catalog::default();
        for [a, b] in [[RELEASE, RELEASE], ["", RELEASE], [RELEASE, ""], ["", ""]] {
            let unchanged = catalog.clone();
            let releases = [a.into(), b.into()];
            let refused = catalog.apply(Change::AllowMovesBetween { releases });
            assert!(refused.is_err(), "{a:?} and {b:?}");
            assert_eq!(catalog, unchanged);
        }
    }

    /// A Catalog of the Nodes 1, 2, ..., each recording its release of `releases`.
    fn recording(releases: &[Option<&str>]) -> Catalog {
        let node = |(i, release): (usize, &Option<&str>)| {
            let addr = NodeAddr {
                release: release.map(str::to_owned),
                ..Default::default()
            };
            let record = NodeRecord {
                addr,
                state: NodeState::Active,
                voter: true,
                joined: 0,
            };
            (Uuid::from_u128(i as u128 + 1), record)
        };
        Catalog {
            nodes: releases.iter().enumerate().map(node).collect(),
            ..Default::default()
        }
    }

    #[test]
    fn a_release_s_level_is_its_major_minor_and_patch_and_what_is_not_a_version_has_none() {
        let of = Level::of;
        assert_eq!(of("0.0.3"), Some(Level(0, 0, 3)));
        // A build of a version, before its tag or with build metadata, is of its level.
        for build in ["0.0.3-dev", "0.0.3-rc.1", "0.0.3+abc.1", "0.0.3-dev+abc"] {
            assert_eq!(of(build), of("0.0.3"), "{build}");
        }
        assert!(of("0.0.2") < of("0.0.3-dev") && of("0.0.3") < of("0.0.4-dev"));
        // By number, not by text.
        assert!(of("0.0.10") > of("0.0.9") && of("0.1.0") > of("0.0.99"));
        assert!(of("1.0.0") > of("0.99.99"));
        for not in [
            "", "0.0", "0.0.3.1", "0.0.x", "v0.0.3", "0..3", "-dev", "0.0.-3", "latest",
        ] {
            assert_eq!(of(not), None, "{not:?}");
        }
        assert_eq!(Level(0, 0, 3).to_string(), "0.0.3");
        // This release has a level, at or above the first.
        assert!(of(RELEASE) >= Some(Level::FIRST), "{RELEASE}");
    }

    #[test]
    fn the_cluster_level_is_due_once_every_node_records_a_release_at_or_above_it_never_above_the_leader_s(
    ) {
        let due = |releases: &[Option<&str>], leader| recording(releases).level_due(leader);
        let third = Some(Level(0, 0, 3));
        // Every Node of one release, or of builds of it.
        assert_eq!(due(&[Some("0.0.3"), Some("0.0.3")], "0.0.3"), third);
        assert_eq!(due(&[Some("0.0.3-dev"), Some("0.0.3")], "0.0.3-dev"), third);
        // The earliest release recorded.
        let mixed = [Some("0.0.4"), Some("0.0.3"), Some("0.0.5")];
        assert_eq!(due(&mixed, "0.0.5"), third);
        // None while a Node records an earlier release than the first with a level, which does
        // not read the change, no release, or one that is not a version; nor with no Node.
        for below in [Some("0.0.2"), None, Some("latest")] {
            assert_eq!(due(&[Some("0.0.3"), below], "0.0.3"), None, "{below:?}");
        }
        assert_eq!(due(&[Some("0.0.2"), Some("0.0.2")], "0.0.3"), None);
        assert_eq!(due(&[], "0.0.3"), None);
        // Never above the release the Leader runs, whatever the Catalog records of it: one gone
        // back to 0.0.3 leaves the level there, and its own going back possible.
        let later = [Some("0.0.4"), Some("0.0.4")];
        assert_eq!(due(&later, "0.0.3"), third);
        assert_eq!(due(&later, "0.0.4"), Some(Level(0, 0, 4)));
        assert_eq!(due(&later, "latest"), None);
        // Not the level held, nor one below it.
        let mut held = recording(&mixed);
        held.level = third;
        assert_eq!(held.level_due("0.0.5"), None);
        held.level = Some(Level(0, 0, 4));
        assert_eq!(held.level_due("0.0.5"), None);
    }

    #[test]
    fn a_raise_of_the_cluster_level_is_one_version_never_lowers_it_and_is_refused_while_a_node_is_below_it(
    ) {
        let raise = |level| Change::RaiseLevel { level };
        let second = Uuid::from_u128(2);
        let mut catalog = recording(&[Some("0.0.4"), Some("0.0.3-dev")]);
        assert_eq!(catalog.apply(Change::VoterCount(5)), Ok(1));
        assert!(!catalog.at_least(Level::FIRST), "no level yet");
        // Refused, changing nothing, while a Node records an earlier release, none, or one that
        // is not a version: as one recorded after the Leader read its Catalog.
        for (release, level, named) in [
            (Some("0.0.3-dev"), Level(0, 0, 4), "release 0.0.3-dev"),
            (None, Level(0, 0, 3), "a release not recorded"),
            (Some("latest"), Level(0, 0, 3), "release latest"),
        ] {
            let mut below = catalog.clone();
            below.nodes.get_mut(&second).unwrap().addr.release = release.map(str::to_owned);
            let unchanged = below.clone();
            let refused = below.apply(raise(level)).unwrap_err();
            let named = format!("Node {second} runs {named}, earlier than {level}");
            assert!(refused.contains(&named), "{refused}");
            assert_eq!(below, unchanged);
        }
        // Raised: one version, and every release up to it has its gate open.
        assert_eq!(catalog.apply(raise(Level(0, 0, 3))), Ok(2));
        assert_eq!((catalog.level, catalog.version), (Some(Level(0, 0, 3)), 2));
        assert!(catalog.at_least(Level(0, 0, 3)) && catalog.at_least(Level(0, 0, 2)));
        assert!(!catalog.at_least(Level(0, 0, 4)));
        // Applied again, as proposed by two Leaders, or to an earlier level: no version, and
        // the level is not lowered.
        let raised = catalog.clone();
        assert_eq!(catalog.apply(raise(Level(0, 0, 3))), Ok(2));
        assert_eq!(catalog.apply(raise(Level(0, 0, 2))), Ok(2));
        assert_eq!(catalog, raised);
        // Once the last Node records the next release, raised to it, one version more.
        catalog.nodes.get_mut(&second).unwrap().addr.release = Some("0.0.4".into());
        assert_eq!(catalog.apply(raise(Level(0, 0, 4))), Ok(3));
        assert!(catalog.at_least(Level(0, 0, 4)));
    }

    #[test]
    fn the_level_a_node_raises_as_it_starts_its_cluster_leaves_its_catalog_at_version_0() {
        let mut catalog = recording(&[Some(RELEASE)]);
        let level = catalog.level_due(RELEASE).unwrap();
        assert_eq!(catalog.apply(Change::RaiseLevel { level }), Ok(0));
        assert_eq!((catalog.level, catalog.version), (Some(level), 0));
        assert_eq!(catalog.level_due(RELEASE), None);
        assert_eq!(catalog.apply(creating(collection("a"))), Ok(1));
    }

    #[test]
    fn a_node_of_a_release_earlier_than_the_cluster_level_is_refused_naming_both_and_none_before_a_level(
    ) {
        let node = Uuid::from_u128(7);
        let mut catalog = Catalog::default();
        for release in [None, Some("0.0.2"), Some("latest")] {
            assert_eq!(catalog.refuses_release(node, release), None, "no level");
        }
        catalog.level = Some(Level(0, 0, 3));
        for (release, named) in [
            (Some("0.0.2"), "release 0.0.2"),
            (None, "a release not recorded"),
            (Some("latest"), "release latest"),
        ] {
            let refused = catalog.refuses_release(node, release).unwrap();
            let named = format!("Node {node} runs {named}, earlier than 0.0.3, the cluster level");
            assert!(refused.contains(&named), "{refused}");
        }
        for release in ["0.0.3", "0.0.3-dev", "0.0.4-dev", "1.0.0"] {
            assert_eq!(catalog.refuses_release(node, Some(release)), None);
        }
    }

    #[test]
    fn an_operator_s_raise_is_to_the_level_due_none_at_the_level_held_and_refused_naming_a_node_behind(
    ) {
        let second = Uuid::from_u128(2);
        let raise = |releases: &[Option<&str>], held, release| {
            let mut catalog = recording(releases);
            catalog.level = held;
            catalog.level_to_raise(release)
        };
        let (third, fourth) = (Level(0, 0, 3), Level(0, 0, 4));
        // The level due, as the Leader would raise it, a partial raise included.
        let upgraded = [Some("0.0.3"), Some("0.0.3-dev")];
        assert_eq!(raise(&upgraded, None, "0.0.3"), Ok(Some(third)));
        let mixed = [Some("0.0.4"), Some("0.0.3")];
        assert_eq!(raise(&mixed, None, "0.0.4"), Ok(Some(third)));
        // Nothing at the level held, at or above this Node's release.
        assert_eq!(raise(&upgraded, Some(third), "0.0.3"), Ok(None));
        assert_eq!(raise(&mixed, Some(third), "0.0.3"), Ok(None));
        assert_eq!(raise(&mixed, Some(fourth), "0.0.4"), Ok(None));
        // Refused before anything is proposed while a Node records an earlier release than this
        // Node's, or none: it may not read the change.
        for (releases, held, release, named) in [
            (
                &[Some("0.0.3"), Some("0.0.2")],
                None,
                "0.0.3",
                "release 0.0.2",
            ),
            (
                &[Some("0.0.3"), None],
                None,
                "0.0.3",
                "a release not recorded",
            ),
            (
                &[Some("0.0.4"), Some("0.0.3")],
                Some(third),
                "0.0.4",
                "release 0.0.3",
            ),
        ] {
            let level = Level::of(release).unwrap();
            let refused = raise(releases, held, release).unwrap_err();
            assert_eq!(
                refused,
                format!("Node {second} runs {named}, earlier than {level}: the cluster level is not raised to {level}")
            );
        }
    }

    #[test]
    fn a_call_below_its_level_is_refused_naming_the_node_behind_or_the_operator_s_raise() {
        let second = Uuid::from_u128(2);
        let mut catalog = recording(&[Some("0.0.3"), Some("0.0.2")]);
        assert_eq!(
            catalog.refuses_below_level(Level(0, 0, 3), "replicas").unwrap(),
            format!("the cluster level is not set: Node {second} runs release 0.0.2, earlier than 0.0.3: start it on release 0.0.3 or a later one to use replicas")
        );
        // Every Node upgraded, the level held: the operator raises it.
        catalog.nodes.get_mut(&second).unwrap().addr.release = Some("0.0.3".into());
        assert_eq!(
            catalog.refuses_below_level(Level(0, 0, 3), "replicas").unwrap(),
            "the cluster level is not set: every Node runs release 0.0.3 or a later one: raise it with POST /cluster/level to use replicas"
        );
        catalog.level = Some(Level(0, 0, 3));
        assert_eq!(
            catalog.refuses_below_level(Level(0, 0, 3), "replicas"),
            None
        );
        let refused = catalog
            .refuses_below_level(Level(0, 0, 4), "heartbeats")
            .unwrap();
        assert!(
            refused.starts_with("the cluster level is 0.0.3: Node 00000000-0000-0000-0000-000000000001 runs release 0.0.3, earlier than 0.0.4"),
            "{refused}"
        );
    }

    /// The refusal of a replicated Collection's create or change on a Catalog of Nodes of 0.0.4
    /// whose cluster level is still 0.0.3.
    const BELOW: &str = "the cluster level is 0.0.3: every Node runs release 0.0.4 or a later one: raise it with POST /cluster/level to use replicated Collections (`data_replicas` above 1, or `search_replicas` above it)";

    /// Four Nodes of 0.0.4 at the cluster level 0.0.3.
    fn below_replication() -> Catalog {
        let mut catalog = recording(&[Some("0.0.4"); 4]);
        catalog.level = Some(Level(0, 0, 3));
        catalog
    }

    /// [`below_replication`] holding `c`, created at [`Level::REPLICATION`]: what a cluster still
    /// below it would hold, were the create not refused, as no level is ever lowered.
    fn holding_below(c: Collection) -> Catalog {
        let mut catalog = below_replication();
        catalog.level = Some(Level::REPLICATION);
        catalog.apply(creating(c)).unwrap();
        catalog.level = Some(Level(0, 0, 3));
        catalog
    }

    /// A Collection of three Data Replicas per Shard and a vector field.
    fn replicated_with_vectors() -> Collection {
        let vector = FieldDecl {
            vector: Some(VectorDecl {
                dims: 8,
                metric: Metric::L2,
            }),
            ..Default::default()
        };
        Collection {
            data_replicas: 3,
            fields: BTreeMap::from([("embedding".to_string(), vector)]),
            field_ids: Some(BTreeMap::new()),
            ..collection("replicated")
        }
    }

    /// thoth-ng-5eyq.26.1: a create of several Data Replicas, its vector field with it, applies
    /// only at the level of the release that adds them; one of one Data Replica as before.
    #[test]
    fn below_the_replication_level_a_create_of_several_data_replicas_is_refused_when_applied() {
        let mut catalog = below_replication();
        let create = creating(replicated_with_vectors());
        assert_eq!(catalog.clone().apply(create.clone()), Err(BELOW.into()));
        assert!(catalog.clone().apply(creating(collection("one"))).is_ok());
        catalog.level = Some(Level::REPLICATION);
        assert!(catalog.apply(create).is_ok());
    }

    /// thoth-ng-5eyq.26.1: a create of Search-only Replicas is refused below the level first,
    /// before what a Shard of one Data Replica refuses at any level; as many Replicas as its Data
    /// Replicas are none beside them.
    #[test]
    fn below_the_replication_level_a_create_of_search_only_replicas_is_refused_when_applied() {
        let mut catalog = below_replication();
        let with = |data_replicas, search_replicas| {
            creating(Collection {
                data_replicas,
                search_replicas,
                ..collection("searched")
            })
        };
        assert_eq!(catalog.clone().apply(with(1, Some(2))), Err(BELOW.into()));
        assert!(catalog.clone().apply(with(1, Some(1))).is_ok());
        catalog.level = Some(Level::REPLICATION);
        let refused = catalog.apply(with(1, Some(2))).unwrap_err();
        assert!(refused.contains("a `data_replicas` of 1"), "{refused}");
    }

    /// thoth-ng-5eyq.26.1: a replicated Collection's Codebook is named only at the level of the
    /// release that adds them.
    #[test]
    fn below_the_replication_level_a_replicated_collection_s_codebook_is_refused_when_applied() {
        let mut catalog = holding_below(replicated_with_vectors());
        let c = catalog.collections[0].clone();
        let named = Change::Codebook {
            id: c.id,
            definition: c.vector_definitions()[0].definition_id(),
            codebook: CodebookVersion {
                version: 1,
                hash: [1; 32],
                bytes: 1_000,
                node: catalog.trainer(&c).unwrap(),
            },
        };
        assert_eq!(catalog.clone().apply(named.clone()), Err(BELOW.into()));
        catalog.level = Some(Level::REPLICATION);
        assert!(catalog.apply(named).is_ok());
    }

    /// [`holding_below`] a Collection of one Shard of three Data Replicas and a Search-only
    /// Replica, and that Search-only Replica's Node and incarnation.
    fn search_only_below() -> (Catalog, Uuid, Uuid) {
        let catalog = holding_below(Collection {
            shards: shard_ranges(1),
            data_replicas: 3,
            search_replicas: Some(4),
            ..collection("searched")
        });
        let held = &catalog.collections[0].shards[0].search_only_replicas;
        let (&node, &replica) = held.first_key_value().unwrap();
        (catalog, node, replica)
    }

    /// thoth-ng-5eyq.26.1: a Search-only Replica's lost state is recorded only at the level of
    /// the release that adds them.
    #[test]
    fn below_the_replication_level_a_search_only_replica_s_loss_is_refused_when_applied() {
        let (mut catalog, node, replica) = search_only_below();
        let lost = Change::SearchOnlyLost {
            id: catalog.collections[0].id,
            shard: 1,
            node,
            replica,
        };
        assert_eq!(catalog.clone().apply(lost.clone()), Err(BELOW.into()));
        catalog.level = Some(Level::REPLICATION);
        assert!(catalog.apply(lost).is_ok());
    }

    /// thoth-ng-5eyq.26.1: a draining Node's Search-only Replica's removal is recorded only at
    /// the level of the release that adds them.
    #[test]
    fn below_the_replication_level_a_search_only_replica_s_removal_is_refused_when_applied() {
        let (mut catalog, node, replica) = search_only_below();
        catalog.nodes.get_mut(&node).unwrap().state = NodeState::Draining;
        let removed = Change::SearchOnlyRemoved {
            id: catalog.collections[0].id,
            shard: 1,
            node,
            replica,
        };
        assert_eq!(catalog.clone().apply(removed.clone()), Err(BELOW.into()));
        catalog.level = Some(Level::REPLICATION);
        assert!(catalog.apply(removed).is_ok());
    }

    /// thoth-ng-5eyq.26.7: a Data Replica's replacement, its Node's report that it holds no state
    /// of the Shard, and the report of the replacement are each recorded only at the level of the
    /// release that adds them.
    #[test]
    fn below_the_replication_level_a_data_replica_s_replacement_is_refused_when_applied() {
        let (mut catalog, search_only, _) = search_only_below();
        let id = catalog.collections[0].id;
        let first = *catalog.collections[0].shards[0]
            .data_replicas
            .first()
            .unwrap();
        catalog.nodes.get_mut(&first).unwrap().state = NodeState::Draining;
        // A Node free, chosen before the Search-only Replica's, which is promoted in place.
        let node = Uuid::from_u128(99);
        let free = catalog.nodes[&search_only].clone();
        catalog.nodes.insert(node, free);
        let changes = [
            Change::ReplaceDataReplica {
                id,
                shard: 1,
                node: first,
                supersedes: None,
            },
            Change::ReplacementEmpty { id, shard: 1, node },
            Change::DataReplicaReplaced {
                id,
                shard: 1,
                node: first,
                by: node,
            },
        ];
        for change in changes {
            catalog.level = Some(Level(0, 0, 3));
            assert_eq!(catalog.clone().apply(change.clone()), Err(BELOW.into()));
            catalog.level = Some(Level::REPLICATION);
            assert!(catalog.apply(change.clone()).is_ok(), "{change}");
        }
    }

    /// thoth-ng-5eyq.26.7: a replicated Shard's Move, its hand-over and its cancel, and a
    /// Search-only Replica placed anew are each recorded only at the level of the release that
    /// adds them, as is a Move naming its source, refused at any level for a Shard of one
    /// Replica.
    #[test]
    fn below_the_replication_level_a_replicated_move_and_a_search_only_replica_placed_anew_are_refused_when_applied(
    ) {
        let (mut catalog, search_only, replica) = search_only_below();
        let id = catalog.collections[0].id;
        let s = catalog.collections[0].shards[0].clone();
        let first = *s.data_replicas.first().unwrap();
        let free = Uuid::from_u128(99);
        catalog
            .nodes
            .insert(free, catalog.nodes[&search_only].clone());
        let below = |c: &Catalog, change: &Change| {
            let mut c = c.clone();
            c.level = Some(Level(0, 0, 3));
            assert_eq!(c.apply(change.clone()), Err(BELOW.into()), "{change}");
        };
        let start = Change::StartMove {
            id,
            shard: 1,
            destination: free,
            source: Some(first),
        };
        below(&catalog, &start);
        catalog.level = Some(Level::REPLICATION);
        let move_id = catalog.apply(start).unwrap();
        let empty = Change::ReplacementEmpty {
            id,
            shard: 1,
            node: free,
        };
        catalog.apply(empty).unwrap();
        let abort = Change::AbortMove {
            id,
            shard: 1,
            move_id,
        };
        below(&catalog, &abort);
        let handed = Change::MoveHandedOver {
            id,
            shard: 1,
            move_id,
        };
        below(&catalog, &handed);
        catalog.apply(abort).unwrap();
        // The Search-only Replica's Node drains, and its Replica is removed: placed anew.
        catalog.nodes.get_mut(&search_only).unwrap().state = NodeState::Draining;
        let removed = Change::SearchOnlyRemoved {
            id,
            shard: 1,
            node: search_only,
            replica,
        };
        catalog.apply(removed).unwrap();
        let placed = Change::SearchOnlyPlaced { id, shard: 1 };
        below(&catalog, &placed);
        catalog.apply(placed).unwrap();
        let s = &catalog.collections[0].shards[0];
        assert!(s.search_only_replicas.contains_key(&free), "{s:?}");
        // A Shard of one Replica moves from its Primary Replica, naming no source.
        let mut one = below_replication();
        one.apply(creating(collection("one"))).unwrap();
        let s = &one.collections[0].shards[0];
        let (on, to) = (
            s.primary_replica.unwrap(),
            *one.nodes.keys().next().unwrap(),
        );
        let named = Change::StartMove {
            id: one.collections[0].id,
            shard: s.shard_id,
            destination: to,
            source: Some(on),
        };
        assert_eq!(one.clone().apply(named.clone()), Err(BELOW.into()));
        one.level = Some(Level::REPLICATION);
        let why = one.apply(named).unwrap_err();
        assert!(why.contains("naming no source"), "{why}");
    }

    /// The Replication groups' heartbeat and each Node's timing in use are recorded only at the
    /// level of the release that adds them, a heartbeat only from 1 ms to 60 s, a timing only
    /// for a Node of the cluster; a value held makes no version, nor does one at version 0.
    #[test]
    fn the_replication_heartbeat_and_the_timings_in_use_are_recorded_at_their_level_only() {
        let node = Uuid::from_u128(1);
        let set = |ms| Change::ReplicationHeartbeat { ms };
        let report = |node, ms| Change::HeartbeatInUse {
            node,
            timing: Timing::of(ms),
        };
        let mut catalog = recording(&[Some("0.0.4")]);
        catalog.level = Some(Level(0, 0, 3));
        for change in [set(500), report(node, 500)] {
            let refused = catalog.clone().apply(change).unwrap_err();
            let named = "the cluster level is 0.0.3: every Node runs release 0.0.4 or a later one: raise it with POST /cluster/level to use the Replication groups' heartbeat";
            assert_eq!(refused, named);
        }
        // At version 0, as a Node starting its cluster records it: no version.
        catalog.level = Some(Level::HEARTBEAT);
        assert_eq!(catalog.apply(set(1_000)), Ok(0));
        assert_eq!(catalog.apply(report(node, 1_000)), Ok(0));
        assert_eq!(
            (
                catalog.replication_heartbeat_ms,
                catalog.heartbeats_in_use.len()
            ),
            (Some(1_000), 1)
        );
        catalog.version = 7;
        for ms in [0, MAX_HEARTBEAT_MS + 1] {
            let refused = catalog.clone().apply(set(ms)).unwrap_err();
            assert_eq!(
                refused,
                format!("the Replication groups' heartbeat is 1 ms to 60 s, not {ms} ms")
            );
        }
        let stranger = Uuid::from_u128(9);
        let refused = catalog.clone().apply(report(stranger, 1)).unwrap_err();
        assert_eq!(refused, format!("no Node {stranger} in the cluster"));
        assert_eq!(catalog.apply(set(1_000)), Ok(7), "the value held");
        assert_eq!(catalog.apply(report(node, 1_000)), Ok(7), "the timing held");
        assert_eq!(catalog.apply(set(MAX_HEARTBEAT_MS)), Ok(8));
        assert_eq!(catalog.apply(report(node, 1)), Ok(9));
        let expected = (Some(MAX_HEARTBEAT_MS), Some(&Timing::of(1)));
        let held = (
            catalog.replication_heartbeat_ms,
            catalog.heartbeats_in_use.get(&node),
        );
        assert_eq!(held, expected);
    }

    /// A timing in use is refused outside 1 ms to 60 s, or with its heartbeat longer than the
    /// value its election timeouts are reckoned from, and where it is not safe with another
    /// Node's committed one, changing nothing: so no Node folds or builds a group from such a
    /// timing.
    #[test]
    fn a_timing_in_use_is_refused_out_of_range_and_where_it_is_not_safe_with_another_node_s() {
        let (first, second) = (Uuid::from_u128(1), Uuid::from_u128(2));
        let mut catalog = recording(&[Some("0.0.4"), Some("0.0.4")]);
        (catalog.level, catalog.version) = (Some(Level::HEARTBEAT), 7);
        let report = |node, heartbeat_ms, election_ms| Change::HeartbeatInUse {
            node,
            timing: Timing {
                heartbeat_ms,
                election_ms,
            },
        };
        let max = MAX_HEARTBEAT_MS;
        for (h, e) in [
            (0, 1_000),
            (1_000, 999),
            (1_000, max + 1),
            (u64::MAX, u64::MAX),
        ] {
            let refused = catalog.clone().apply(report(first, h, e)).unwrap_err();
            assert!(refused.starts_with("a timing is 1 ms to 60 s"), "{refused}");
        }
        assert_eq!(catalog.apply(report(first, 1_000, 5_000)), Ok(8));
        // 5 s alone beside 1 s and 5 s: each beats within the other's election value.
        assert_eq!(catalog.apply(report(second, 5_000, 5_000)), Ok(9));
        // 1 s alone is not safe beside 5 s: its Replicas elect between 5 s heartbeats.
        let refused = catalog
            .clone()
            .apply(report(first, 1_000, 1_000))
            .unwrap_err();
        let named = format!("a heartbeat of 1000 ms, election timeouts reckoned from 1000 ms, is not safe with Node {second}'s 5000 ms and 5000 ms");
        assert_eq!(refused, named);
        // A Node's own timing of before is not reckoned with.
        assert_eq!(catalog.apply(report(second, 1_000, 5_000)), Ok(10));
        assert_eq!(catalog.apply(report(first, 1_000, 1_000)), Ok(11));
    }

    /// A Node starts its groups at its own setting while the Catalog records no heartbeat; at the
    /// Catalog's alone once every other Node runs a timing that fits it; otherwise at the
    /// shortest heartbeat and the longest election timeouts of the Catalog's and the others',
    /// raising or lowering it alike. Its own report, and those of Nodes out of the cluster, do
    /// not count, and a Node that reports nothing runs no group as far as it can tell.
    #[test]
    fn a_node_starts_its_groups_at_the_catalog_s_heartbeat_once_every_other_runs_a_timing_it_fits()
    {
        let ids: Vec<Uuid> = (1..=3).map(Uuid::from_u128).collect();
        let mut catalog = recording(&[Some(RELEASE); 3]);
        let (me, two, three) = (ids[0], ids[1], ids[2]);
        let both = |heartbeat_ms, election_ms| Timing {
            heartbeat_ms,
            election_ms,
        };
        // A Catalog of before: the Node's own setting.
        assert_eq!(catalog.timing(me, 300), Timing::of(300));
        catalog.replication_heartbeat_ms = Some(1_000);
        assert_eq!(catalog.timing(me, 300), Timing::of(1_000), "no report");
        catalog.heartbeats_in_use = BTreeMap::from([(two, Timing::of(1_000))]);
        assert_eq!(catalog.timing(me, 300), Timing::of(1_000));
        // Raised to 5 s while the others run 1 s: beat at 1 s, time out from 5 s.
        catalog.replication_heartbeat_ms = Some(5_000);
        let running = [(me, Timing::of(5_000)), (two, Timing::of(1_000))];
        catalog.heartbeats_in_use = BTreeMap::from(running);
        catalog.heartbeats_in_use.insert(three, Timing::of(1_000));
        assert_eq!(catalog.timing(me, 300), both(1_000, 5_000));
        // Every other Node started since: 5 s alone, for the Node starting next.
        catalog.heartbeats_in_use.insert(two, both(1_000, 5_000));
        assert_eq!(
            catalog.timing(me, 300),
            both(1_000, 5_000),
            "Node 3 runs 1 s"
        );
        catalog.heartbeats_in_use.insert(three, Timing::of(5_000));
        assert_eq!(catalog.timing(me, 300), Timing::of(5_000));
        // A Node out of the cluster counts no more.
        catalog
            .heartbeats_in_use
            .insert(Uuid::from_u128(9), Timing::of(10));
        assert_eq!(catalog.timing(me, 300), Timing::of(5_000));
        // Lowered back to 1 s: beat at 1 s, time out from 5 s, until the others run it.
        catalog.replication_heartbeat_ms = Some(1_000);
        assert_eq!(catalog.timing(me, 300), both(1_000, 5_000));
        catalog.heartbeats_in_use.insert(two, both(1_000, 5_000));
        catalog.heartbeats_in_use.insert(three, both(1_000, 5_000));
        assert_eq!(catalog.timing(me, 300), Timing::of(1_000));
    }

    #[test]
    fn a_move_is_started_bootstrapped_handed_over_and_retired_by_one_change_each_or_refused_changing_nothing(
    ) {
        let ids: Vec<Uuid> = (1..=3).map(Uuid::from_u128).collect();
        let node = NodeRecord {
            addr: released(),
            state: NodeState::Active,
            voter: false,
            joined: 0,
        };
        let nodes = ids.iter().map(|id| (*id, node.clone())).collect();
        // A Collection of before has no Primary Replica until its Node is recorded.
        let mut catalog = Catalog::default();
        catalog.apply(creating(collection("before"))).unwrap();
        catalog.nodes = nodes;
        // One Shard on each Node; the third is then marked draining.
        catalog.apply(creating(collection("a"))).unwrap();
        let drain = |draining| Change::Drain {
            node: ids[2],
            draining,
        };
        catalog.apply(drain(true)).unwrap();
        let (before, a) = (catalog.collections[0].id, catalog.collections[1].id);
        let start = |id, shard, destination| Change::StartMove {
            id,
            shard,
            destination,
            source: None,
        };
        let unchanged = catalog.clone();
        for (change, why) in [
            (start(a, 1, Uuid::from_u128(9)), "no Node"),
            (start(a, 1, ids[2]), "draining"),
            (start(a, 1, ids[0]), "holds a Replica"),
            (start(a, 4, ids[1]), "no Shard 4"),
            (start(Uuid::from_u128(9), 1, ids[1]), "no Collection"),
            (start(before, 1, ids[1]), "no Primary Replica"),
        ] {
            let refused = catalog.apply(change).unwrap_err();
            assert!(refused.contains(why), "{refused}");
            assert_eq!(catalog, unchanged);
        }
        // Started: the destination is placed, catching up, and the Move's id is the version.
        let version = catalog.apply(start(a, 1, ids[1])).unwrap();
        let c = &catalog.collections[1];
        let s = &c.shards[0];
        assert_eq!(c.version, version, "its Nodes reconcile it");
        assert_eq!(s.placement, BTreeSet::from([ids[0], ids[1]]));
        assert_eq!((s.primary_replica, s.primary_term), (Some(ids[0]), 0));
        assert_eq!(s.in_sync, BTreeSet::from([ids[0]]));
        let listed = Move {
            id: version,
            source: ids[0],
            destination: ids[1],
            step: MoveStep::Bootstrap,
        };
        assert_eq!(s.moving.as_ref(), Some(&listed));
        assert_eq!(listed.holder(), format!("move-{version}"));
        assert!(s.hosted_on(ids[0]) && !s.hosted_on(ids[1]) && !s.hosted_on(ids[2]));
        // One Move at a time, to whichever Node.
        let moving = catalog.clone();
        catalog.apply(drain(false)).unwrap();
        for destination in [ids[1], ids[2]] {
            let refused = catalog.apply(start(a, 1, destination)).unwrap_err();
            assert!(refused.contains("moving already"), "{refused}");
        }
        assert_eq!(catalog.collections, moving.collections);
        // Another Shard moves meanwhile.
        assert!(catalog.apply(start(a, 2, ids[0])).is_ok());

        // The destination's copy is recorded once, for the Move listed: it then holds an open
        // Replica, still catching up.
        let bootstrapped = |move_id| Change::MoveBootstrapped {
            id: a,
            shard: 1,
            move_id,
        };
        let unchanged = catalog.clone();
        for (change, why) in [
            (bootstrapped(version + 1), "no Move"),
            (
                Change::MoveBootstrapped {
                    id: a,
                    shard: 3,
                    move_id: version,
                },
                "no Move",
            ),
        ] {
            let refused = catalog.apply(change).unwrap_err();
            assert!(refused.contains(why), "{refused}");
            assert_eq!(catalog, unchanged);
        }
        let recorded = catalog.apply(bootstrapped(version)).unwrap();
        let c = &catalog.collections[1];
        let s = &c.shards[0];
        assert_eq!(c.version, recorded, "its Nodes reconcile it");
        let step = s.moving.as_ref().map(|m| (m.id, m.step));
        assert_eq!(step, Some((version, MoveStep::CatchUp)));
        assert_eq!(s.in_sync, BTreeSet::from([ids[0]]));
        assert!(s.hosted_on(ids[0]) && s.hosted_on(ids[1]) && !s.hosted_on(ids[2]));
        let refused = catalog.apply(bootstrapped(version)).unwrap_err();
        assert!(refused.contains("past its bootstrap"), "{refused}");

        // Handed over at its catch-up only: the destination is the Primary Replica under the
        // next Primary term and the only in-sync Replica; the source stays placed, hosting its
        // Replica until the retire, which takes it out and ends the Move.
        let (handed_over, retired) = (
            |move_id| Change::MoveHandedOver {
                id: a,
                shard: 1,
                move_id,
            },
            |move_id| Change::MoveRetired {
                id: a,
                shard: 1,
                move_id,
            },
        );
        let unchanged = catalog.clone();
        for (change, why) in [
            (retired(version), "not handed over"),
            (handed_over(version + 1), "no Move"),
        ] {
            let refused = catalog.apply(change).unwrap_err();
            assert!(refused.contains(why), "{refused}");
            assert_eq!(catalog, unchanged);
        }
        let other = catalog.collections[1].shards[1].clone();
        let at = catalog.apply(handed_over(version)).unwrap();
        let c = &catalog.collections[1];
        let s = &c.shards[0];
        assert_eq!(c.version, at, "its Nodes reconcile it");
        assert_eq!((s.primary_replica, s.primary_term), (Some(ids[1]), 1));
        assert_eq!(s.in_sync, BTreeSet::from([ids[1]]));
        assert_eq!(s.placement, BTreeSet::from([ids[0], ids[1]]));
        assert!(s.hosted_on(ids[0]) && s.hosted_on(ids[1]));
        let step = s.moving.as_ref().map(|m| (m.id, m.step));
        assert_eq!(step, Some((version, MoveStep::HandedOver)));
        assert_eq!(c.shards[1], other, "the other Shard's Move is its own");
        let refused = catalog.apply(handed_over(version)).unwrap_err();
        assert!(refused.contains("not at its catch-up"), "{refused}");
        let at = catalog.apply(retired(version)).unwrap();
        let c = &catalog.collections[1];
        let s = &c.shards[0];
        assert_eq!(c.version, at, "its Nodes reconcile it");
        assert_eq!(
            (&s.placement, &s.in_sync),
            (&BTreeSet::from([ids[1]]), &BTreeSet::from([ids[1]]))
        );
        assert_eq!(
            (s.primary_replica, s.primary_term, &s.moving),
            (Some(ids[1]), 1, &None)
        );
        assert!(!s.hosted_on(ids[0]) && s.hosted_on(ids[1]));
        let refused = catalog.apply(retired(version)).unwrap_err();
        assert!(refused.contains("no Move"), "{refused}");
        // Moved again, from the destination: a new Move.
        assert!(catalog.apply(start(a, 1, ids[2])).is_ok());
    }

    #[test]
    fn a_move_is_aborted_by_one_change_before_its_hand_over_its_source_the_primary_replica_again() {
        let ids: Vec<Uuid> = (1..=2).map(Uuid::from_u128).collect();
        let node = NodeRecord {
            addr: released(),
            state: NodeState::Active,
            voter: false,
            joined: 0,
        };
        let mut catalog = Catalog {
            nodes: ids.iter().map(|id| (*id, node.clone())).collect(),
            ..Catalog::default()
        };
        catalog.apply(creating(collection("a"))).unwrap();
        let a = catalog.collections[0].id;
        let placed = catalog.collections[0].shards[0].clone();
        let source = placed.primary_replica.unwrap();
        let destination = *ids.iter().find(|id| **id != source).unwrap();
        let start = Change::StartMove {
            id: a,
            shard: 1,
            destination,
            source: None,
        };
        let aborted = |move_id| Change::AbortMove {
            id: a,
            shard: 1,
            move_id,
        };
        // At its bootstrap: the destination leaves the Placement, the Primary term stays.
        let move_id = catalog.apply(start.clone()).unwrap();
        let refused = catalog.apply(aborted(move_id + 1)).unwrap_err();
        assert!(refused.contains("no Move"), "{refused}");
        let at = catalog.apply(aborted(move_id)).unwrap();
        let c = &catalog.collections[0];
        assert_eq!(c.version, at, "its Nodes reconcile it");
        assert_eq!(c.shards[0], placed);
        let refused = catalog.apply(aborted(move_id)).unwrap_err();
        assert!(refused.contains("no Move"), "{refused}");
        // At its catch-up: the Primary term two above, past the one a hand-over takes.
        let move_id = catalog.apply(start.clone()).unwrap();
        let bootstrapped = Change::MoveBootstrapped {
            id: a,
            shard: 1,
            move_id,
        };
        catalog.apply(bootstrapped).unwrap();
        catalog.apply(aborted(move_id)).unwrap();
        let s = &catalog.collections[0].shards[0];
        let term = placed.primary_term + 2;
        assert_eq!(
            *s,
            ShardRange {
                primary_term: term,
                ..placed.clone()
            }
        );
        // Handed over, it only finishes.
        let move_id = catalog.apply(start).unwrap();
        for change in [
            Change::MoveBootstrapped {
                id: a,
                shard: 1,
                move_id,
            },
            Change::MoveHandedOver {
                id: a,
                shard: 1,
                move_id,
            },
        ] {
            catalog.apply(change).unwrap();
        }
        let unchanged = catalog.clone();
        let refused = catalog.apply(aborted(move_id)).unwrap_err();
        assert!(refused.contains("handed over"), "{refused}");
        assert_eq!(catalog, unchanged);
    }

    #[test]
    fn a_move_s_copy_is_promoted_by_one_change_at_its_catch_up_only_its_source_out_of_the_placement(
    ) {
        let ids: Vec<Uuid> = (1..=2).map(Uuid::from_u128).collect();
        let node = NodeRecord {
            addr: released(),
            state: NodeState::Active,
            voter: false,
            joined: 0,
        };
        let mut catalog = Catalog {
            nodes: ids.iter().map(|id| (*id, node.clone())).collect(),
            ..Catalog::default()
        };
        catalog.apply(creating(collection("a"))).unwrap();
        let a = catalog.collections[0].id;
        let placed = catalog.collections[0].shards[0].clone();
        let source = placed.primary_replica.unwrap();
        let destination = *ids.iter().find(|id| **id != source).unwrap();
        let (id, shard) = (a, 1);
        let promoted = |move_id| Change::PromoteMove { id, shard, move_id };
        let bootstrapped = |move_id| Change::MoveBootstrapped { id, shard, move_id };
        let handed_over = |move_id| Change::MoveHandedOver { id, shard, move_id };
        let start = Change::StartMove {
            id: a,
            shard: 1,
            destination,
            source: None,
        };
        // At its bootstrap, or not listed: refused, nothing changed.
        let move_id = catalog.apply(start.clone()).unwrap();
        let unchanged = catalog.clone();
        for (move_id, why) in [(move_id, "not at its catch-up"), (move_id + 1, "no Move")] {
            let refused = catalog.apply(promoted(move_id)).unwrap_err();
            assert!(refused.contains(why), "{refused}");
            assert_eq!(catalog, unchanged);
        }
        // At its catch-up: the destination alone, the Primary Replica under the Primary term two
        // above, the Move ended.
        catalog.apply(bootstrapped(move_id)).unwrap();
        let at = catalog.apply(promoted(move_id)).unwrap();
        let c = &catalog.collections[0];
        assert_eq!(c.version, at, "its Nodes reconcile it");
        let only = BTreeSet::from([destination]);
        let expected = ShardRange {
            placement: only.clone(),
            primary_replica: Some(destination),
            primary_term: placed.primary_term + 2,
            in_sync: only,
            moving: None,
            ..placed
        };
        assert_eq!(c.shards[0], expected);
        let refused = catalog.apply(promoted(move_id)).unwrap_err();
        assert!(refused.contains("no Move"), "{refused}");
        // Handed over: refused, it only finishes.
        let start = Change::StartMove {
            id: a,
            shard: 1,
            destination: source,
            source: None,
        };
        let move_id = catalog.apply(start).unwrap();
        catalog.apply(bootstrapped(move_id)).unwrap();
        catalog.apply(handed_over(move_id)).unwrap();
        let unchanged = catalog.clone();
        let refused = catalog.apply(promoted(move_id)).unwrap_err();
        assert!(refused.contains("not at its catch-up"), "{refused}");
        assert_eq!(catalog, unchanged);
    }

    #[test]
    fn a_shard_is_reset_by_one_change_onto_a_node_of_the_cluster_alone_under_the_next_primary_term()
    {
        let ids: Vec<Uuid> = (1..=3).map(Uuid::from_u128).collect();
        let node = NodeRecord {
            addr: released(),
            state: NodeState::Active,
            voter: false,
            joined: 0,
        };
        let mut catalog = Catalog {
            nodes: ids.iter().map(|id| (*id, node.clone())).collect(),
            ..Catalog::default()
        };
        catalog.apply(creating(collection("a"))).unwrap();
        let a = catalog.collections[0].id;
        let placed = catalog.collections[0].shards[0].clone();
        let held = placed.primary_replica.unwrap();
        let [onto, other] = [0, 1].map(|i| *ids.iter().filter(|id| **id != held).nth(i).unwrap());
        let reset = |shard, node| Change::ResetShard {
            id: a,
            shard,
            read: None,
            node,
        };
        catalog
            .apply(Change::Drain {
                node: other,
                draining: true,
            })
            .unwrap();
        // Refused, nothing changed: a Node not in the cluster, draining or holding the Shard, a
        // Shard not of the Collection, and one with a Move listed.
        let unchanged = catalog.clone();
        for (change, why) in [
            (reset(1, Uuid::from_u128(9)), "no Node"),
            (reset(1, other), "draining"),
            (reset(1, held), "holds a Replica"),
            (reset(9, onto), "no Shard 9"),
        ] {
            let refused = catalog.apply(change).unwrap_err();
            assert!(refused.contains(why), "{refused}");
            assert_eq!(catalog, unchanged);
        }
        let start = Change::StartMove {
            id: a,
            shard: 1,
            destination: onto,
            source: None,
        };
        let move_id = catalog.apply(start).unwrap();
        let moving = catalog.clone();
        let refused = catalog.apply(reset(1, onto)).unwrap_err();
        assert!(refused.contains("lists Move"), "{refused}");
        assert_eq!(catalog, moving);
        catalog
            .apply(Change::AbortMove {
                id: a,
                shard: 1,
                move_id,
            })
            .unwrap();
        // Reset: the Node alone, the Primary Replica under the next Primary term.
        let at = catalog.apply(reset(1, onto)).unwrap();
        let c = &catalog.collections[0];
        assert_eq!(c.version, at, "its Nodes reconcile it");
        let only = BTreeSet::from([onto]);
        let expected = ShardRange {
            placement: only.clone(),
            primary_replica: Some(onto),
            primary_term: placed.primary_term + 1,
            in_sync: only,
            reset: Some(at),
            ..placed
        };
        assert_eq!(c.shards[0], expected);

        // thoth-ng-5eyq.106: from the level that reads it on, a reset names the Primary term its
        // checks read the Shard at. Of two that read it alike, the later would remove what the
        // first made: refused, as one that names none, made by a Node behind the level's raise.
        let term = expected.primary_term;
        assert_eq!(catalog.read(term), None);
        catalog.level = Some(Level::READ);
        assert_eq!(catalog.read(term), Some(term));
        let reading = |read, node| Change::ResetShard {
            id: a,
            shard: 1,
            read,
            node,
        };
        catalog.apply(reading(Some(term), held)).unwrap();
        let first = catalog.clone();
        for read in [Some(term), None] {
            let refused = catalog.apply(reading(read, onto)).unwrap_err();
            assert!(refused.contains("call again"), "{refused}");
            assert_eq!(catalog, first);
        }
        catalog.apply(reading(Some(term + 1), onto)).unwrap();
    }

    #[test]
    fn a_collection_of_before_records_its_local_dictionary_once() {
        let mut catalog = Catalog::default();
        // A create logged before the Catalog held field ids: it carries none.
        let before = collection("a");
        let id = before.id;
        catalog.apply(creating(before)).unwrap();
        catalog
            .apply(alter(id, &["title", "body"], &["subtitle"]))
            .unwrap();
        assert_eq!(catalog.collections[0].field_ids, None, "assigned none");
        let names = ["title", "subtitle"].map(String::from).to_vec();
        let record = |names: &[String]| Change::FieldDictionary {
            id,
            names: names.to_vec(),
        };
        let twice = ["title", "title"].map(String::from);
        assert!(catalog.apply(record(&twice)).is_err(), "not a dictionary");
        assert_eq!(catalog.apply(record(&names)), Ok(3));
        // The local copy's ids kept, and `body`, which it lacked, the next.
        let a = &catalog.collections[0];
        assert_eq!(a.field_names(), ["title", "subtitle", "body"]);
        assert_eq!(a.version, 3);
        assert!(catalog.apply(record(&names)).is_err(), "once");
    }

    #[test]
    fn the_version_counts_the_changes_applied_and_a_refused_change_changes_nothing() {
        let dir = tempfile::tempdir().unwrap();
        let store = open(Arc::new(RealFs), dir.path()).unwrap();
        assert_eq!(
            (store.snapshot().version, store.snapshot().collections.len()),
            (0, 0)
        );
        assert_eq!(create(&store, "a").unwrap(), 1);
        let taken = create(&store, "a");
        assert!(matches!(taken, Err(CatalogError::Refused(_))), "{taken:?}");
        let a = store.snapshot().collections[0].clone();
        assert_eq!(a.version, 1);
        let fields = BTreeMap::from([("body".to_string(), FieldDecl::default())]);
        let dropped_fields = BTreeSet::from(["title".to_string()]);
        let alter = |id| Change::Alter {
            id,
            read: None,
            fields: fields.clone(),
            dropped_fields: dropped_fields.clone(),
        };
        assert_eq!(store.commit(alter(a.id)).unwrap(), 2);
        let altered = &store.snapshot().collections[0];
        assert_eq!((&altered.fields, altered.version), (&fields, 2));
        let refused = |change| matches!(store.commit(change), Err(CatalogError::Refused(_)));
        assert!(refused(Change::Remove(a.id)), "an active Collection");
        assert_eq!(store.commit(Change::Drop(a.id)).unwrap(), 3);
        assert!(refused(alter(a.id)), "a dropping Collection");
        assert!(refused(Change::Drop(a.id)), "a dropping Collection");
        assert_eq!(store.commit(Change::Remove(a.id)).unwrap(), 4);
        assert!(refused(Change::Remove(a.id)), "a Collection removed");
        assert_eq!(create(&store, "a").unwrap(), 5, "the name is free again");
        assert_eq!(store.snapshot().version, 5);
    }

    #[test]
    fn the_node_s_id_and_the_changes_survive_a_restart() {
        let dir = tempfile::tempdir().unwrap();
        let store = open(Arc::new(RealFs), dir.path()).unwrap();
        // The Catalog records this Node, its only voter.
        let nodes = store.snapshot().nodes.clone();
        let (&id, node) = nodes.iter().next().unwrap();
        assert_eq!(nodes.len(), 1);
        assert_eq!(id.get_version_num(), 7);
        // Reached at its API address, and at its id on the in-memory network.
        let api = Some(SocketAddr::from(([127, 0, 0, 1], 8080)));
        let expected = NodeRecord {
            addr: NodeAddr {
                api,
                api_address: None,
                cluster: Some(id.to_string()),
                release: None,
            },
            state: NodeState::Active,
            voter: true,
            joined: 0,
        };
        assert_eq!(*node, expected);
        for name in ["a", "b", "c"] {
            create(&store, name).unwrap();
        }
        let committed = store.snapshot();
        drop(store);
        let store = open(Arc::new(RealFs), dir.path()).unwrap();
        assert_eq!(store.snapshot(), committed);
        assert_eq!(create(&store, "d").unwrap(), 4);
        drop(store);
        let mut names = RealFs.list(dir.path()).unwrap();
        names.sort();
        let expected = ["node-id", "raft-committed", "raft-log"];
        assert_eq!(names, expected, "no catalog file");
        // The log names the Node that wrote it: without its id the directory is refused.
        std::fs::remove_file(dir.path().join("node-id")).unwrap();
        let refused = open(Arc::new(RealFs), dir.path());
        assert!(matches!(refused, Err(CatalogError::Corrupt { .. })));
    }

    #[test]
    fn a_cluster_of_one_records_its_changed_cluster_address_and_release_at_start() {
        let dirs = [0, 1, 2].map(|_| tempfile::tempdir().unwrap());
        let open_in = |dir: &tempfile::TempDir, cluster: Option<&str>, release: &str| {
            let addr = NodeAddr {
                api: None,
                api_address: None,
                cluster: cluster.map(str::to_owned),
                release: Some(release.into()),
            };
            CatalogStore::open(Arc::new(RealFs), dir.path(), addr, Cluster::default()).unwrap()
        };
        let open_at = |cluster: Option<&str>, release: &str| open_in(&dirs[0], cluster, release);
        let at = |store: &CatalogStore| {
            let catalog = store.snapshot();
            let node = catalog.nodes.values().next().unwrap();
            let release = node.addr.release.clone().unwrap();
            (node.addr.cluster.clone().unwrap(), release, catalog.version)
        };
        let release = |r: &str| r.to_string();
        // Started without a cluster key, then given one: its id, then its address. A new
        // Server's Catalog, alone and holding nothing else, records it at version 0
        // (thoth-ng-yyyx.138: `join.sh` tells a new Server by it).
        let store = open_at(None, RELEASE);
        let (id, recorded, version) = at(&store);
        assert_eq!((recorded.as_str(), version), (RELEASE, 0));
        drop(store);
        let store = open_at(Some("10.0.0.1:8082"), RELEASE);
        let address = "10.0.0.1:8082".to_string();
        assert_eq!(at(&store), (address.clone(), release(RELEASE), 0));
        drop(store);
        // The same address and release again change nothing.
        let store = open_at(Some("10.0.0.1:8082"), RELEASE);
        assert_eq!(at(&store), (address.clone(), release(RELEASE), 0));
        assert_ne!(id, "10.0.0.1:8082");
        drop(store);
        // Restarted on another release, as an upgrade before its join ran: recorded at it, and
        // still at version 0.
        let store = open_at(Some("10.0.0.1:8082"), "99.0.0");
        assert_eq!(at(&store), (address, release("99.0.0"), 0));
        // Past version 0, as after a create: another address and release are one version.
        assert_eq!(create(&store, "a").unwrap(), 1);
        drop(store);
        let store = open_at(Some("10.0.0.2:8082"), "99.0.1");
        let moved = ("10.0.0.2:8082".to_string(), release("99.0.1"), 2);
        assert_eq!(at(&store), moved);
        // A new Server of v0.0.2 upgraded before its join ran: still at version 0, its level
        // raised there too.
        drop(open_in(&dirs[1], Some("10.0.0.3:8082"), "0.0.2"));
        let store = open_in(&dirs[1], Some("10.0.0.3:8082"), RELEASE);
        let upgraded = ("10.0.0.3:8082".to_string(), release(RELEASE), 0);
        assert_eq!(at(&store), upgraded);
        assert_eq!(store.snapshot().level, Level::of(RELEASE));
        // A record v0.0.2 wrote at version 0 is one version, as there: a Node that replays its
        // log counts it as the Nodes of v0.0.2 do.
        drop(open_in(&dirs[2], None, "0.0.2"));
        let store = open_in(&dirs[2], Some("10.0.0.4:8082"), "0.0.2");
        assert_eq!(at(&store), ("10.0.0.4:8082".into(), release("0.0.2"), 1));
    }

    #[test]
    fn a_data_directory_of_catalog_files_is_converted_once_from_its_newest_version() {
        let dir = tempfile::tempdir().unwrap();
        let before = files_of_before(dir.path());
        let store = open(Arc::new(RealFs), dir.path()).unwrap();
        let catalog = store.snapshot();
        assert_eq!(catalog.nodes.len(), 1, "the Node is recorded");
        assert_eq!(
            catalog.voter_count, VOTER_COUNT,
            "the default, which no file holds"
        );
        // Its Collections are placed on it.
        let node = *catalog.nodes.keys().next().unwrap();
        let converted: Vec<Collection> = (before.collections.into_iter())
            .map(|c| placed(c, node))
            .collect();
        assert_eq!((catalog.version, &catalog.collections), (2, &converted));
        assert_eq!(create(&store, "c").unwrap(), 3);
        drop(store);
        let mut names = RealFs.list(dir.path()).unwrap();
        names.sort();
        let expected = ["node-id", "raft-committed", "raft-log", "raft-snapshot"];
        assert_eq!(names, expected);
        // Once: the restart is applied from the log, not from a catalog file.
        let store = open(Arc::new(RealFs), dir.path()).unwrap();
        assert_eq!(store.snapshot().version, 3);
        assert_eq!(store.snapshot().collections[2].name, "c");
    }

    #[test]
    fn a_conversion_falls_back_to_the_version_before_and_refuses_when_none_reads() {
        let dir = tempfile::tempdir().unwrap();
        let mut first = files_of_before(dir.path());
        first.version = 1;
        first.collections.truncate(1);
        let newest = dir.path().join("catalog-000002");
        let mut bytes = std::fs::read(&newest).unwrap();
        *bytes.last_mut().unwrap() ^= 1;
        std::fs::write(&newest, &bytes).unwrap();
        let store = open(Arc::new(RealFs), dir.path()).unwrap();
        let catalog = store.snapshot();
        let node = *catalog.nodes.keys().next().unwrap();
        let converted = vec![placed(first.collections[0].clone(), node)];
        assert_eq!((catalog.version, &catalog.collections), (1, &converted));
        drop(store);

        let dir = tempfile::tempdir().unwrap();
        files_of_before(dir.path());
        for name in ["catalog-000001", "catalog-000002"] {
            std::fs::write(dir.path().join(name), b"").unwrap();
        }
        assert!(matches!(
            open(Arc::new(RealFs), dir.path()),
            Err(CatalogError::Corrupt { .. })
        ));
    }

    #[test]
    fn the_voters_are_the_largest_odd_number_the_count_allows_in_join_order() {
        let node = |joined, voter| NodeRecord {
            addr: NodeAddr::default(),
            state: NodeState::Active,
            voter,
            joined,
        };
        // Joined in the order 0, 1, 2, 3, 4, which is not the order of their ids; the first leads.
        let ids = [5, 1, 4, 2, 3].map(Uuid::from_u128);
        let set = |ids: &[Uuid]| ids.iter().copied().collect::<BTreeSet<Uuid>>();
        let mut catalog = Catalog::default();
        for (n, seats) in [1, 1, 3, 3, 3].into_iter().enumerate() {
            catalog.nodes.insert(ids[n], node(n as u64, n == 0));
            assert_eq!(
                catalog.voters(ids[0]),
                set(&ids[..seats]),
                "{} Nodes",
                n + 1
            );
        }
        // Raised, the first joined non-voters are seated.
        catalog.voter_count = 5;
        assert_eq!(catalog.voters(ids[0]), set(&ids));
        // Lowered, the voters that joined most recently lose their seat, the Leader keeping its.
        for id in &ids {
            catalog.nodes.get_mut(id).unwrap().voter = true;
        }
        catalog.voter_count = 3;
        assert_eq!(catalog.voters(ids[0]), set(&ids[..3]));
        assert_eq!(catalog.voters(ids[4]), set(&[ids[0], ids[1], ids[4]]));
        catalog.voter_count = 1;
        assert_eq!(catalog.voters(ids[3]), set(&[ids[3]]));
        // Voters already seated stay, whoever they are.
        catalog.voter_count = 3;
        for (id, voter) in ids.iter().zip([false, false, true, true, true]) {
            catalog.nodes.get_mut(id).unwrap().voter = voter;
        }
        assert_eq!(catalog.voters(ids[2]), set(&ids[2..]));
    }

    #[test]
    fn a_voter_count_is_one_three_or_five_and_the_count_it_is_makes_no_version() {
        let mut catalog = Catalog::default();
        for count in [0, 2, 4, 6] {
            assert!(catalog.apply(Change::VoterCount(count)).is_err(), "{count}");
        }
        assert_eq!(catalog.apply(Change::VoterCount(VOTER_COUNT)), Ok(0));
        assert_eq!(catalog.apply(Change::VoterCount(5)), Ok(1));
        assert_eq!((catalog.version, catalog.voter_count), (1, 5));
    }

    #[test]
    fn a_failed_sync_fails_every_change_until_the_store_is_reopened() {
        let dir = tempfile::tempdir().unwrap();
        let fault = Arc::new(FaultFs::new(Arc::new(RealFs)));
        let store = open(fault.clone(), dir.path()).unwrap();
        fault.fail_at(OpKind::SyncData, fault.op_count(OpKind::SyncData) + 1);
        assert!(matches!(create(&store, "a"), Err(CatalogError::Raft(_))));
        assert!(matches!(create(&store, "b"), Err(CatalogError::Raft(_))));
        assert_eq!(store.snapshot().version, 0, "the snapshot did not move");
        drop(store);
        let store = open(Arc::new(RealFs), dir.path()).unwrap();
        assert_eq!(create(&store, "a").unwrap(), 1);
    }

    /// Files in memory whose syncs are a sleep of `.1`, each counted in `.2` once done: a disk
    /// that syncs that slowly, and a write waits on nothing else. Not the machine's file system,
    /// whose create or rename alone stalls up to half a second while other tests write, on top of
    /// the syncs.
    struct SlowSyncs(
        Mutex<BTreeMap<PathBuf, Arc<Mutex<Vec<u8>>>>>,
        Duration,
        Arc<AtomicUsize>,
    );
    struct SlowFile(Arc<Mutex<Vec<u8>>>, Duration, Arc<AtomicUsize>);

    /// A sync of the disk: `time` long, then counted in `done`.
    fn slow_sync(time: Duration, done: &AtomicUsize) {
        std::thread::sleep(time);
        done.fetch_add(1, Ordering::SeqCst);
    }

    fn missing() -> FsError {
        std::io::Error::from(std::io::ErrorKind::NotFound).into()
    }

    impl Fs for SlowSyncs {
        fn create(&self, path: &Path) -> Result<Box<dyn FsFile>, FsError> {
            let mut files = lock(&self.0);
            if files.contains_key(path) {
                return Err(std::io::Error::from(std::io::ErrorKind::AlreadyExists).into());
            }
            let file = Arc::clone(files.entry(path.to_owned()).or_default());
            Ok(Box::new(SlowFile(file, self.1, Arc::clone(&self.2))))
        }
        fn open(&self, path: &Path) -> Result<Box<dyn FsFile>, FsError> {
            self.open_append(path)
        }
        fn open_append(&self, path: &Path) -> Result<Box<dyn FsFile>, FsError> {
            let file = lock(&self.0).get(path).cloned().ok_or_else(missing)?;
            Ok(Box::new(SlowFile(file, self.1, Arc::clone(&self.2))))
        }
        fn rename(&self, from: &Path, to: &Path) -> Result<(), FsError> {
            let mut files = lock(&self.0);
            let file = files.remove(from).ok_or_else(missing)?;
            files.insert(to.to_owned(), file);
            Ok(())
        }
        fn remove(&self, path: &Path) -> Result<(), FsError> {
            lock(&self.0).remove(path).map(drop).ok_or_else(missing)
        }
        fn list(&self, dir: &Path) -> Result<Vec<String>, FsError> {
            let files = lock(&self.0);
            let names = files.keys().filter(|p| p.parent() == Some(dir));
            Ok(names
                .map(|p| p.file_name().unwrap().to_string_lossy().into())
                .collect())
        }
        fn create_dir_all(&self, _path: &Path) -> Result<(), FsError> {
            Ok(())
        }
        fn sync_dir(&self, _dir: &Path) -> Result<(), FsError> {
            slow_sync(self.1, &self.2);
            Ok(())
        }
    }

    impl FsFile for SlowFile {
        fn len(&self) -> u64 {
            lock(&self.0).len() as u64
        }
        fn append(&mut self, buf: &[u8]) -> Result<(), FsError> {
            lock(&self.0).extend_from_slice(buf);
            Ok(())
        }
        fn read_at(&self, offset: u64, buf: &mut [u8]) -> Result<(), FsError> {
            let file = lock(&self.0);
            let eof = || std::io::Error::from(std::io::ErrorKind::UnexpectedEof);
            let at = usize::try_from(offset).map_err(|_| eof())?;
            buf.copy_from_slice(file.get(at..at + buf.len()).ok_or_else(eof)?);
            Ok(())
        }
        fn set_len(&mut self, len: u64) -> Result<(), FsError> {
            lock(&self.0).resize(len as usize, 0);
            Ok(())
        }
        fn sync_data(&self) -> Result<(), FsError> {
            slow_sync(self.1, &self.2);
            Ok(())
        }
        fn sync_all(&self) -> Result<(), FsError> {
            self.sync_data()
        }
    }

    /// A network that counts the calls ending without an answer (cut at openraft's deadline,
    /// `raft::ToNode`, which backs the Node called off, or failed) that the slow disk is the
    /// cause of.
    struct Counted(Arc<dyn transport::Network>, Arc<Cuts>);
    struct CountedCalls(Arc<dyn transport::Transport>, Arc<Cuts>);
    struct Cuts {
        cut: AtomicUsize,
        /// The slow disk's syncs done, and how long each takes.
        syncs: Arc<AtomicUsize>,
        sync: Duration,
    }
    /// Counts its call if it ends unanswered and the slow disk's syncs during it are the cause,
    /// given the syncs done and the time as it began.
    struct Unanswered(Arc<Cuts>, bool, usize, Instant);

    impl Drop for Unanswered {
        fn drop(&mut self) {
            // A deadline is 1.3 times the disk's time of a follower's writes before it answers
            // (`config`): a call cut whose syncs took less was held up by the machine's load.
            let synced = self.0.syncs.load(Ordering::SeqCst) - self.2;
            let disk = self.0.sync * synced as u32;
            if !self.1 && disk * 13 / 10 > self.3.elapsed() {
                self.0.cut.fetch_add(1, Ordering::SeqCst);
            }
        }
    }

    impl transport::Network for Counted {
        fn serve(&self, address: &str, handler: transport::Handler) {
            self.0.serve(address, handler)
        }
        fn transport(&self, address: &str) -> Arc<dyn transport::Transport> {
            Arc::new(CountedCalls(self.0.transport(address), Arc::clone(&self.1)))
        }
    }

    impl transport::Transport for CountedCalls {
        fn call(&self, to: &str, request: Vec<u8>) -> transport::Answer {
            let synced = self.1.syncs.load(Ordering::SeqCst);
            let (call, unanswered) = (
                self.0.call(to, request),
                Unanswered(Arc::clone(&self.1), false, synced, Instant::now()),
            );
            Box::pin(async move {
                // Moved in whole, so it drops with the call.
                let mut unanswered = unanswered;
                let answer = call.await;
                unanswered.1 = answer.is_ok();
                answer
            })
        }

        fn call_fresh(&self, to: &str, request: Vec<u8>, wait: Duration) -> transport::Answer {
            self.0.call_fresh(to, request, wait)
        }

        fn while_gone(&self, to: &str) -> Pin<Box<dyn Future<Output = ()> + Send>> {
            self.0.while_gone(to)
        }
    }

    #[test]
    fn a_follower_whose_disk_syncs_slowly_is_neither_backed_off_nor_the_cause_of_an_election() {
        // Each write synced twice takes 90 ms on the third Node, about the slowest measured under
        // a test suite (`config`): its snapshots, the purges after them and its appends.
        let network = InMemoryNetwork::new(0, Faults::default());
        let key = Some(blake3::hash(b"cluster-key"));
        let cuts = Arc::new(Cuts {
            cut: AtomicUsize::new(0),
            syncs: Arc::default(),
            sync: Duration::from_millis(45),
        });
        let open = |sync: Duration| {
            let cluster = Cluster {
                network: Arc::new(Counted(network.keyed(key), Arc::clone(&cuts))),
                key,
                offers: Arc::default(),
            };
            let synced = match sync.is_zero() {
                true => Arc::default(),
                false => Arc::clone(&cuts.syncs),
            };
            let fs = Arc::new(SlowSyncs(Mutex::default(), sync, synced));
            let dir = Path::new("catalog");
            CatalogStore::open(fs, dir, NodeAddr::default(), cluster).unwrap()
        };
        let stores = [open(Duration::ZERO), open(Duration::ZERO), open(cuts.sync)];
        let to = stores[0].local.id.to_string();
        for store in &stores[1..] {
            store.join(&to).unwrap();
        }
        let start = Instant::now();
        let voters = |s: &CatalogStore| s.snapshot().nodes.values().filter(|n| n.voter).count();
        while !stores.iter().all(|s| voters(s) == 3) {
            assert!(
                start.elapsed() < Duration::from_secs(10),
                "the voters are not seated"
            );
            std::thread::sleep(Duration::from_millis(10));
        }
        let elected = |s: &CatalogStore| {
            let m = s.raft().metrics().borrow_watched().clone();
            (m.current_term, m.current_leader)
        };
        let before = (elected(&stores[0]), cuts.cut.load(Ordering::SeqCst));
        assert_eq!(before.0 .1, Some(stores[0].local.id.as_u128()));

        // Changes for as long as the longest election timeout, the third Node syncing throughout.
        let (start, mut n) = (Instant::now(), 0);
        while start.elapsed() < Duration::from_millis(config().election_timeout_max) {
            create(&stores[0], &format!("c{n}")).unwrap();
            n += 1;
            std::thread::sleep(Duration::from_millis(10));
        }
        let version = stores[0].snapshot().version;
        while stores.iter().any(|s| s.snapshot().version < version) {
            assert!(
                start.elapsed() < Duration::from_secs(20),
                "the slow Node lags"
            );
            std::thread::sleep(Duration::from_millis(10));
        }
        for store in &stores {
            assert_eq!(elected(store), before.0, "an election, {n} changes");
        }
        let cut = cuts.cut.load(Ordering::SeqCst) - before.1;
        assert_eq!(
            cut, 0,
            "calls cut at the deadline by the slow disk, {n} changes"
        );
    }

    #[test]
    fn a_node_whose_raft_log_holds_an_entry_its_release_cannot_read_does_not_start_and_says_why() {
        use ciborium::Value;
        fn field<'a>(value: &'a mut Value, key: &str) -> &'a mut Value {
            let map = value.as_map_mut().unwrap();
            &mut map
                .iter_mut()
                .find(|(k, _)| k.as_text() == Some(key))
                .unwrap()
                .1
        }
        let dir = tempfile::tempdir().unwrap();
        let fs: Arc<dyn Fs> = Arc::new(RealFs);
        create(&open(Arc::clone(&fs), dir.path()).unwrap(), "notes").unwrap();
        let held: Value = raft::load(&*fs, dir.path(), raft::LOG).unwrap().unwrap();
        // The log of a later release: its last entry a change this release does not know, or a
        // change of the right name and the wrong shape.
        let written = |change: Value| {
            let mut log = held.clone();
            let entries = field(&mut log, "entries").as_map_mut().unwrap();
            let (index, entry) = entries.last_mut().unwrap();
            let index = u64::try_from(index.as_integer().unwrap()).unwrap();
            *field(field(entry, "payload"), "Normal") = change;
            raft::save(&*fs, dir.path(), (raft::LOG, "test"), &log).unwrap();
            (
                index,
                open(Arc::clone(&fs), dir.path()).err().unwrap().to_string(),
            )
        };
        let later = Value::Map(vec![("ALaterChange".into(), Value::Null)]);
        let (index, refused) = written(later);
        let why = format!(
            "raft-log entry {index} was written by a release later than {RELEASE}, which cannot \
             read it: start this Node on that release again (going back is restoring the data \
             directory copied before the upgrade)"
        );
        assert_eq!(refused, why);
        // One that is not a variant it does not know reads as before, as does a corrupt log.
        let (_, refused) = written(Value::Map(vec![("Create".into(), Value::Null)]));
        assert!(!refused.contains("a release later"), "{refused}");
        let mut bytes = std::fs::read(dir.path().join(raft::LOG)).unwrap();
        *bytes.last_mut().unwrap() ^= 1;
        std::fs::write(dir.path().join(raft::LOG), bytes).unwrap();
        let refused = open(fs, dir.path()).err().unwrap().to_string();
        assert_eq!(refused, "raft-log: corrupt");
    }
}

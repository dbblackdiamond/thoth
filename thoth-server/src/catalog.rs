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
//! synced. A data directory of before, whose catalog was `catalog-{version:06}` files, is
//! converted at its first start ([`convert`]). When no majority of voters can return, a
//! recovery makes one surviving Node the only voter (`recover.rs`).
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
use std::sync::mpsc::{sync_channel, Receiver, SyncSender};
use std::sync::{Arc, Mutex, OnceLock};
use std::time::{Duration, Instant};
use thoth_engine::fs::{Fs, FsError};
use thoth_engine::log::ShardIdentity;
use thoth_engine::search::{AnalyzerConfig, IndexDefinition, IndexKind};
use thoth_format::limits::MAX_FIELD_IDS;
use uuid::Uuid;

/// The version of the catalog the Server serves (gauge).
pub const CATALOG_VERSION: &str = "thoth_catalog_version";
/// Collections in the state `dropping` (gauge).
pub const COLLECTIONS_DROPPING: &str = "thoth_collections_dropping";
/// The voters the Leader has had no answer from ([`raft::DOWN_AFTER`]), on the Leader; 0 on
/// every other Node (gauge).
pub const VOTERS_DOWN: &str = "thoth_cluster_voters_down";
/// By Collection (`collection`, its id), its Shards whose In-sync set is smaller than its
/// `min_in_sync`, which refuse writes; 0 once it is dropping (gauge, clustering design 9.2).
pub const SHARDS_BELOW_MIN_IN_SYNC: &str = "thoth_cluster_shards_below_min_in_sync";
/// By Collection (`collection`, its id), its Shards whose In-sync set is smaller than its
/// `replicas`: their redundancy is reduced ([`Collection::below_replicas`]; gauge,
/// `thoth-ng-6xc9.10`).
pub const SHARDS_BELOW_REPLICAS: &str = "thoth_cluster_shards_below_replicas";

/// Sets the gauges read from the catalog the Server serves.
pub(crate) fn publish(catalog: &Catalog) {
    metrics::gauge!(CATALOG_VERSION).set(catalog.version as f64);
    let dropping = (catalog.collections.iter()).filter(|c| c.state == CollectionState::Dropping);
    metrics::gauge!(COLLECTIONS_DROPPING).set(dropping.count() as f64);
    for c in &catalog.collections {
        let below = (c.shards.iter()).filter(|s| c.short_of_in_sync(s));
        let below = if c.state == CollectionState::Active {
            below.count()
        } else {
            0
        };
        let collection = c.id.to_string();
        let short = (c.shards.iter()).filter(|s| c.below_replicas(s)).count();
        metrics::gauge!(SHARDS_BELOW_REPLICAS, "collection" => collection.clone())
            .set(short as f64);
        metrics::gauge!(SHARDS_BELOW_MIN_IN_SYNC, "collection" => collection).set(below as f64);
    }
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
    pub collections: Vec<Collection>,
}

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

fn one() -> u32 {
    1
}

fn is_one(n: &u32) -> bool {
    *n == 1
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
    /// that proposed it, so every Node applying it refuses alike.
    Create {
        collection: Collection,
        max_collections: u32,
    },
    /// An active Collection's declared fields and the names dropped from it.
    Alter {
        id: Uuid,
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
    StartMove {
        id: Uuid,
        shard: u32,
        destination: Uuid,
    },
    /// The Codebook version the Replicas of the active Collection `id` install for its vector
    /// definition `definition`, proposed by the Node that trained it (clustering design section
    /// 7.3). Refused unless that Node trains the Collection's Codebooks ([`Catalog::trainer`]),
    /// or, for a first version, holds the Primary Replica of one of its Shards (a stand-in,
    /// [`Catalog::stand_in`]), the definition is a declared vector definition, and the version
    /// advances the one named.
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
    /// is the Shard's Primary Replica under the next Primary term, and takes its source's place
    /// in the In-sync set, whose other members stay: they hold the source's log through its
    /// fence, and follow the destination. Its source keeps its Replica, serving nothing, until
    /// the retire. Refused for a Move not listed, not at its catch-up, or whose source is no
    /// longer the Primary Replica.
    MoveHandedOver { id: Uuid, shard: u32, move_id: u64 },
    /// Move `move_id` of Shard `shard` of the active Collection `id` retires its source: the
    /// source leaves the Shard's Placement, whose Node then removes its Replica, and the Move
    /// ends. Refused for a Move not listed, or not handed over.
    MoveRetired { id: Uuid, shard: u32, move_id: u64 },
    /// Move `move_id` of Shard `shard` of the active Collection `id` is abandoned, by an operator
    /// or for making no progress (clustering design section 8): its destination leaves the
    /// Placement, whose Node then removes what it copied, and the source is the Primary Replica
    /// again, at its catch-up under a Primary term two above, past the one its hand-over may
    /// have taken. Refused for a Move not listed, or handed over, which only finishes.
    AbortMove { id: Uuid, shard: u32, move_id: u64 },
    /// Move `move_id` of Shard `shard` of the active Collection `id`, at its catch-up, its source
    /// lost, has its destination's copy promoted, by an operator (clustering design section
    /// 13.3): the destination is the Primary Replica and the In-sync set alone under a Primary
    /// term two above, past the one its source may have taken at a fence and its destination at
    /// a promotion; the source leaves the Placement, whose Node removes its Replica if it
    /// returns, and the Move ends. Lossy: what the source wrote past the destination's log is
    /// gone. Refused for a Move not listed, or not at its catch-up, and for a Shard whose
    /// In-sync set holds a Replica besides the source, which holds every acknowledged write: a
    /// change of Primary Replica replaces a lost source. A Secondary Replica catching up leaves
    /// the Placement too: it may hold what the copy lacks, which it could not cut back.
    PromoteMove { id: Uuid, shard: u32, move_id: u64 },
    /// Shard `shard` of the active Collection `id`, its Replicas lost with their Nodes, is reset
    /// onto Node `node` by an operator (clustering design section 13): that Node alone is its
    /// Placement, Primary Replica and In-sync set, under the next Primary term, and opens it
    /// empty; the Shard records the version as its reset ([`ShardRange::reset`]). Lossy: every
    /// document the Shard held is gone. Refused for a Node not in the cluster, draining or placed
    /// already, and for a Shard with a Move listed.
    ResetShard { id: Uuid, shard: u32, node: Uuid },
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
    /// Node `node`, a Secondary Replica of Shard `shard` of the active Collection `id`, joins
    /// its In-sync set, proposed by its Primary Replica under Primary term `primary_term` once
    /// the Replica holds the log to the committed Seq, keeps up, and serves every active Index
    /// definition and Codebook version the Collection named at its version `version`
    /// (clustering design section 9.1). Refused for a Shard at another Primary term, a
    /// Collection changed since `version`, and a Node not among the Shard's Secondary Replicas
    /// or in the set already. New in 0.0.4: proposed only for a Collection of more than one
    /// Replica, which only a cluster at level 0.0.4 or above holds.
    InSync {
        id: Uuid,
        shard: u32,
        node: Uuid,
        primary_term: u64,
        version: u64,
    },
    /// Node `node` leaves the In-sync set of Shard `shard` of the active Collection `id`, its
    /// Replica catching up from then on, proposed by the Primary Replica under its own Primary
    /// term `primary_term` once that Replica has held back its commit past
    /// `server.replica_lag_timeout` (clustering design section 9.3, CL3): only once this change
    /// is applied does the Primary Replica acknowledge without it. Made whatever the set's size
    /// after it, below the Collection's `min_in_sync` too. Refused for a Shard at another Primary
    /// term, and for a Node not in the set or its Primary Replica. New in 0.0.4: proposed only
    /// for a Collection of more than one Replica, which only a cluster at level 0.0.4 or above
    /// holds.
    RemoveFromInSync {
        id: Uuid,
        shard: u32,
        node: Uuid,
        primary_term: u64,
    },
    /// Node `node`, a member of the In-sync set of Shard `shard` of the active Collection `id`,
    /// becomes its Primary Replica under the Primary term past `primary_term`, the one the
    /// Leader read, which proposes it once the Primary Replica's Node has been silent past
    /// `server.primary_replica_timeout` (clustering design section 9.3, CL1, CL4). The Primary
    /// Replica it replaces leaves the set, and stays a Secondary Replica, catching up once
    /// back. Made whatever the set's size after it, below the Collection's `min_in_sync` too.
    /// A Move of the Shard copying from the Replica replaced ends with it, its destination out
    /// of the Placement, as an abort ends it: one at its bootstrap, whose copy may end where the
    /// new Primary Replica's log is not whole (`thoth-ng-6xc9.64`), and one of the Primary
    /// Replica at its catch-up, which would hand over a log the new one's writes are not in,
    /// under the Primary term past the one its source may have taken at a fence and its
    /// destination at a promotion (`thoth-ng-6xc9.21`); and an add that moves the Replica it names,
    /// which would take the new Primary Replica out. An added Replica at its catch-up follows
    /// the new one as any Secondary Replica does. Refused for a Shard at another Primary term,
    /// and for a Node not in the set or its Primary Replica: a removal from the set committed
    /// first refuses it. New in 0.0.4:
    /// proposed only for a Collection of more than one Replica, which only a cluster at level
    /// 0.0.4 or above holds.
    ReplacePrimaryReplica {
        id: Uuid,
        shard: u32,
        node: Uuid,
        primary_term: u64,
    },
    /// Adds a Replica of Shard `shard` of the active Collection `id` on Node `node`, by an
    /// operator (clustering design section 9.1): the Node joins the Shard's Placement, catching
    /// up, and the Shard lists a Move to it from its Primary Replica that adds
    /// ([`Move::adds`]), its id the version this change makes. It is bootstrapped and catches
    /// up as a Move's destination; copied, it is a Secondary Replica, and its entry to the
    /// In-sync set ([`Change::InSync`]) ends the Move; nothing is handed over. Refused as
    /// [`Change::StartMove`] is, and for a Collection of `replicas` 1. New in 0.0.4: proposed
    /// only at cluster level 0.0.4 or above.
    ///
    /// With `replaces`, it moves the Secondary Replica on that Node (clustering design section
    /// 8): the Move lists it ([`Move::replaces`]), and the change that ends the Move takes that
    /// Node out of the Placement and the In-sync set; a change of Primary Replica naming that
    /// Node ends the Move instead ([`Change::ReplacePrimaryReplica`]). Refused unless that Node
    /// holds a Secondary Replica of the Shard.
    AddReplica {
        id: Uuid,
        shard: u32,
        node: Uuid,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        replaces: Option<Uuid>,
    },
    /// The active Collection `id`'s `replicas` and `min_in_sync`, by an alter (clustering design
    /// section 9.1). Lowered, each Shard holding more Replicas loses the one a Move adds to it,
    /// then Secondary Replicas, outside the In-sync set first, then on a Node leaving, then on
    /// the Node holding the most Replicas, the highest id breaking ties
    /// ([`ShardRange::shrink`]); never its Primary Replica. Raised, nothing more: the Leader
    /// then adds a Replica to each Shard short of it ([`Change::AddReplica`]). Refused for
    /// `replicas` 0, a `min_in_sync` outside 1 to `replicas`, and a `replicas` raised past the
    /// Nodes that are not draining. New in 0.0.4: proposed only at cluster level 0.0.4 or above.
    AlterReplicas {
        id: Uuid,
        replicas: u32,
        min_in_sync: u32,
    },
    /// Node `node`'s Secondary Replica of Shard `shard` of the active Collection `id` leaves the
    /// Shard's Placement and In-sync set, by an operator; its Node then removes it (CL8).
    /// Refused for the Primary Replica, a Node holding no Secondary Replica of the Shard, a
    /// Move's Node, a member of the In-sync set whose removal leaves it below `min_in_sync`
    /// ([`ShardRange::remove_replica`]), and a removal leaving the Shard fewer Replicas than
    /// `replicas`. New in 0.0.4: proposed only at cluster level 0.0.4 or above.
    RemoveReplica { id: Uuid, shard: u32, node: Uuid },
    /// Node `node`'s Secondary Replica of Shard `shard` of the active Collection `id`, outside
    /// its In-sync set, asked its Primary Replica for a Seq that Replica's log no longer holds
    /// as frames (CL9): it is added again in place, by a Move from the Primary Replica that adds
    /// ([`Change::AddReplica`]) to that Node, which stays placed and clears what it holds of the
    /// Shard first ([`Move::clears`]), then copies it as an added Replica's Node does
    /// (`thoth-ng-6xc9.20`). Proposed by the Primary Replica under its Primary term
    /// `primary_term`. Refused for a Shard at another Primary term, a Node holding no Secondary
    /// Replica of it or in its In-sync set, and as [`Change::AddReplica`] is otherwise, between
    /// Nodes of different releases included ([`Catalog::refuses_move`]). New in 0.0.4: proposed
    /// only at cluster level 0.0.4 or above.
    AddReplicaAgain {
        id: Uuid,
        shard: u32,
        node: Uuid,
        primary_term: u64,
    },
    /// The destination of Move `move_id` of Shard `shard` of the active Collection `id`, added
    /// again in place ([`Change::AddReplicaAgain`]), removed what it held of the Shard: it
    /// copies the Shard from here on. Refused for a Move not listed, or that clears nothing. New
    /// in 0.0.4, as the change that lists such a Move.
    MoveCleared { id: Uuid, shard: u32, move_id: u64 },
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
            } => write!(f, "move {id} Shard {shard} to {destination}"),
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
            Change::ResetShard { id, shard, node } => {
                write!(f, "{id} Shard {shard} reset onto {node}")
            }
            Change::AllowMovesBetween { releases: [a, b] } => {
                write!(f, "Moves allowed between releases {a} and {b}")
            }
            Change::RaiseLevel { level } => write!(f, "cluster level {level}"),
            Change::InSync {
                id, shard, node, ..
            } => write!(f, "{node} in sync for {id} Shard {shard}"),
            Change::RemoveFromInSync {
                id, shard, node, ..
            } => write!(f, "{node} out of the In-sync set of {id} Shard {shard}"),
            Change::ReplacePrimaryReplica {
                id, shard, node, ..
            } => write!(f, "{node} the Primary Replica of {id} Shard {shard}"),
            Change::AddReplica {
                id,
                shard,
                node,
                replaces,
            } => {
                write!(f, "add a Replica of {id} Shard {shard} on {node}")?;
                match replaces {
                    Some(r) => write!(f, " in place of {r}'s"),
                    None => Ok(()),
                }
            }
            Change::AlterReplicas {
                id,
                replicas,
                min_in_sync,
            } => write!(f, "{id}: replicas {replicas}, min_in_sync {min_in_sync}"),
            Change::RemoveReplica { id, shard, node } => {
                write!(f, "remove the Replica of {id} Shard {shard} on {node}")
            }
            Change::AddReplicaAgain {
                id, shard, node, ..
            } => write!(f, "add the Replica of {id} Shard {shard} on {node} again"),
            Change::MoveCleared { id, shard, move_id } => {
                write!(f, "Move {move_id} of {id} Shard {shard} cleared")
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
    /// The Replicas each of its Shards has, on as many Nodes: its Primary Replica and the
    /// Secondary Replicas. 1 unless its create asked more, which only a cluster at level 0.0.4
    /// or above takes; left out at 1, so a Catalog without it encodes as 0.0.3 wrote it.
    #[serde(default = "one", skip_serializing_if = "is_one")]
    pub replicas: u32,
    /// The In-sync set each of its Shards needs to take writes: a Shard whose set is smaller
    /// refuses them, retryably (clustering design section 9.2). 1 to `replicas`; 1 unless its
    /// create asked more, left out at 1 as `replicas` is.
    #[serde(default = "one", skip_serializing_if = "is_one")]
    pub min_in_sync: u32,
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
    /// that reset and lost with its documents (`coordinator::delete_jobs`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reset: Option<u64>,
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
    /// It adds a Replica ([`Change::AddReplica`]): at its catch-up the destination is a
    /// Secondary Replica, which follows the Primary Replica's log, and the Move ends as it
    /// enters the In-sync set; nothing is handed over. New in 0.0.4, absent when false.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub adds: bool,
    /// One that adds moves the Secondary Replica on this Node: it leaves the Placement as the
    /// destination enters the In-sync set ([`Change::AddReplica`]). New in 0.0.4, absent when
    /// none.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub replaces: Option<Uuid>,
    /// One that adds a Replica again in place ([`Change::AddReplicaAgain`]): its destination
    /// holds a Replica of the Shard that cannot follow the log, which it removes before the
    /// copy, and [`Change::MoveCleared`] records that, taking this off; until then nothing is
    /// copied. New in 0.0.4, absent when false.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub clears: bool,
}

impl Move {
    /// The holder of the source's retention pin: the Move's id, so the pin lives as long as the
    /// Catalog lists the Move.
    pub fn holder(&self) -> String {
        format!("move-{}", self.id)
    }
}

/// The holder of the retention pin a Shard's Primary Replica holds for its Secondary Replica on
/// Node `node`: held for as long as the Catalog names it so, following what that Replica holds
/// (CL9).
pub fn replica_holder(node: Uuid) -> String {
    format!("replica-{node}")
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

    /// The Nodes holding its Secondary Replicas: its Placement but its Primary Replica and the
    /// Nodes of a Move under way, whose Replicas the Move's steps hold; but a Move that adds a
    /// Replica holds only its destination's copy, which is a Secondary Replica from its
    /// catch-up on.
    pub fn secondary_replicas(&self) -> impl Iterator<Item = Uuid> + '_ {
        let moving = |n: &Uuid| {
            (self.moving.as_ref()).is_some_and(|m| match m.adds {
                true => *n == m.destination && m.step == MoveStep::Bootstrap,
                false => *n == m.source || *n == m.destination,
            })
        };
        (self.placement.iter())
            .filter(move |n| Some(**n) != self.primary_replica && !moving(n))
            .copied()
    }

    /// Takes the Secondary Replica on `node` out of its Placement and In-sync set, whose Node
    /// then removes it (CL8). Refused, changing nothing, for its Primary Replica, a Node holding
    /// no Secondary Replica of it, a Node of its Move, the one it replaces included, which the
    /// Move's own changes end, and a member of the In-sync set whose removal leaves fewer than
    /// `min_in_sync` there: one outside it leaves the set as it is.
    pub fn remove_replica(&mut self, node: Uuid, min_in_sync: u32) -> Result<(), String> {
        if self.primary_replica == Some(node) {
            return Err(format!(
                "Node {node} holds the Primary Replica: change the Primary Replica first"
            ));
        }
        let moving = self.moving.as_ref();
        let of = |m: &&Move| m.source == node || m.destination == node || m.replaces == Some(node);
        if let Some(m) = moving.filter(of) {
            return Err(format!(
                "Node {node} is a Node of Move {}: cancel it or let it end first",
                m.id
            ));
        }
        if !self.secondary_replicas().any(|n| n == node) {
            return Err(format!("Node {node} holds no Secondary Replica"));
        }
        if self.in_sync.contains(&node) && self.in_sync.len() <= min_in_sync as usize {
            return Err(format!(
                "Node {node} is in the In-sync set, which would hold fewer than `min_in_sync`, {min_in_sync}"
            ));
        }
        self.take_out(node);
        Ok(())
    }

    /// Takes `node` out of its Placement and In-sync set, whose Node then removes its Replica
    /// (CL8): an operator's removal ([`Self::remove_replica`]), a lowered `replicas`
    /// ([`Self::shrink`]), and the end of a Move of a Secondary Replica ([`Move::replaces`]).
    fn take_out(&mut self, node: Uuid) {
        self.placement.remove(&node);
        self.in_sync.remove(&node);
    }

    /// The Replicas it holds, as `replicas` counts them: its Placement, where a Move proper's
    /// source and destination count as one, its Shard's copy going from one to the other, and
    /// so do a Move's destination and the Secondary Replica it replaces ([`Move::replaces`]).
    pub fn replicas_held(&self) -> usize {
        let one = |m: &Move| !m.adds || m.replaces.is_some();
        self.placement.len() - usize::from(self.moving.as_ref().is_some_and(one))
    }

    /// Takes Replicas out until it holds `replicas` ([`Self::replicas_held`]): first the one a
    /// Move adds, ending the Move, then Secondary Replicas, outside its In-sync set first, then
    /// the one of the highest `rank` (a Node leaving, then the Replicas it holds), the highest
    /// id breaking ties. Never its Primary Replica, nor a Move proper's Nodes.
    fn shrink<R: Ord>(&mut self, replicas: u32, rank: impl Fn(&Uuid) -> R) {
        let over = |s: &Self| s.replicas_held() > replicas as usize;
        if let Some(m) = (self.moving.clone()).filter(|m| m.adds && over(self)) {
            self.take_out(m.destination);
            self.moving = None;
        }
        while over(self) {
            let out = self.secondary_replicas().max_by_key(|n| {
                let outside = !self.in_sync.contains(n);
                (outside, rank(n), *n)
            });
            let Some(out) = out else { return };
            self.take_out(out);
        }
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
                let up = (self.nodes.values()).filter(|n| n.state == NodeState::Active);
                let up = up.count();
                if c.replicas == 0 || (c.replicas > 1 && up < c.replicas as usize) {
                    return Err(format!(
                        "{} Replicas of each Shard need as many Nodes that are not draining: the cluster has {up}",
                        c.replicas
                    ));
                }
                self.place(&mut c);
                c.version = version;
                self.collections.push(c);
            }
            Change::Alter {
                id,
                fields,
                dropped_fields,
            } => {
                let c = self.find(id, CollectionState::Active)?;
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
            } => self.start_move(version, (id, shard, destination), (false, None, false))?,
            Change::AddReplica {
                id,
                shard,
                node,
                replaces,
            } => self.start_move(version, (id, shard, node), (true, replaces, false))?,
            Change::AddReplicaAgain {
                id,
                shard,
                node,
                primary_term,
            } => {
                let c = self.find(id, CollectionState::Active)?;
                let s = (c.shards.iter().find(|s| s.shard_id == shard))
                    .ok_or_else(|| format!("Collection {id} has no Shard {shard}"))?;
                if s.primary_term != primary_term {
                    let held = s.primary_term;
                    return Err(format!("Shard {shard} of {id} is at Primary term {held}"));
                }
                // A member holds the log through the committed Seq, which its pin keeps (CL9).
                if s.in_sync.contains(&node) {
                    return Err(format!("{node} is in sync for {id} Shard {shard}"));
                }
                if s.moving.is_none() && !s.secondary_replicas().any(|n| n == node) {
                    return Err(format!(
                        "{node} holds no Secondary Replica of {id} Shard {shard}"
                    ));
                }
                self.start_move(version, (id, shard, node), (true, None, true))?
            }
            Change::MoveCleared { id, shard, move_id } => {
                let (c, s, m) = self.listed_move(id, shard, move_id)?;
                if !m.clears {
                    return Err(format!("Move {move_id} clears nothing"));
                }
                s.moving = Some(Move { clears: false, ..m });
                *c = version;
            }
            Change::AlterReplicas {
                id,
                replicas,
                min_in_sync,
            } => {
                let up = (self.nodes.values()).filter(|n| n.state == NodeState::Active);
                let up = up.count();
                let mut held = BTreeMap::<Uuid, usize>::new();
                for s in (self.collections.iter()).flat_map(|c| &c.shards) {
                    for node in &s.placement {
                        *held.entry(*node).or_default() += 1;
                    }
                }
                let nodes = &self.nodes;
                let leaves = |n: &Uuid| nodes.get(n).is_none_or(|n| n.state != NodeState::Active);
                let c = (self.collections.iter_mut())
                    .find(|c| c.id == id && c.state == CollectionState::Active)
                    .ok_or_else(|| format!("no active Collection {id}"))?;
                if replicas == 0 || !(1..=replicas).contains(&min_in_sync) {
                    return Err(format!(
                        "`replicas` {replicas} and `min_in_sync` {min_in_sync}: `min_in_sync` is 1 to `replicas`"
                    ));
                }
                if replicas > c.replicas && up < replicas as usize {
                    return Err(format!(
                        "{replicas} Replicas of each Shard need as many Nodes that are not draining: the cluster has {up}"
                    ));
                }
                for s in &mut c.shards {
                    s.shrink(replicas, |n| (leaves(n), held.get(n).copied()));
                }
                (c.replicas, c.min_in_sync, c.version) = (replicas, min_in_sync, version);
            }
            Change::RemoveReplica { id, shard, node } => {
                let c = self.find(id, CollectionState::Active)?;
                let (replicas, min_in_sync) = (c.replicas, c.min_in_sync);
                let s = (c.shards.iter_mut().find(|s| s.shard_id == shard))
                    .ok_or_else(|| format!("Collection {id} has no Shard {shard}"))?;
                let mut removed = s.clone();
                removed.remove_replica(node, min_in_sync)?;
                // The Leader would add one back (`coordinator/resize.rs`).
                if removed.replicas_held() < replicas as usize {
                    return Err(format!(
                        "Shard {shard} would hold fewer Replicas than `replicas`, {replicas}: add one first, or lower `replicas`"
                    ));
                }
                *s = removed;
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
                let vectors = c.vector_definitions();
                if !vectors.iter().any(|v| v.definition_id() == definition) {
                    return Err(format!("{id} declares no vector definition {definition}"));
                }
                let named = c.codebooks.get(&definition).map_or(0, |n| n.version);
                let primary = |s: &ShardRange| s.primary_replica == Some(codebook.node);
                let stand_in = named == 0 && c.shards.iter().any(primary);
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
                if m.step != MoveStep::Bootstrap {
                    return Err(format!("Move {move_id} is past its bootstrap"));
                }
                // What it holds is no copy (CL9): it is removed first (`thoth-ng-6xc9.20`).
                if m.clears {
                    return Err(format!("Move {move_id} clears its destination first"));
                }
                s.moving = Some(Move {
                    step: MoveStep::CatchUp,
                    ..m
                });
                *c = version;
            }
            Change::MoveHandedOver { id, shard, move_id } => {
                let (c, s, m) = self.listed_move(id, shard, move_id)?;
                if m.step != MoveStep::CatchUp || m.adds {
                    return Err(format!("Move {move_id} is not at its catch-up, or adds"));
                }
                // Replaced meanwhile, its log is not the Shard's (CL4).
                if s.primary_replica != Some(m.source) {
                    return Err(format!(
                        "Move {move_id}'s source is no longer the Primary Replica"
                    ));
                }
                s.primary_replica = Some(m.destination);
                s.primary_term += 1;
                // The other members hold the source's log through its fence (CL2).
                s.in_sync.remove(&m.source);
                s.in_sync.insert(m.destination);
                s.moving = Some(Move {
                    step: MoveStep::HandedOver,
                    ..m
                });
                *c = version;
            }
            Change::MoveRetired { id, shard, move_id } => {
                let (c, s, m) = self.listed_move(id, shard, move_id)?;
                if m.step != MoveStep::HandedOver {
                    return Err(format!("Move {move_id} is not handed over"));
                }
                s.placement.remove(&m.source);
                s.in_sync.remove(&m.source);
                s.moving = None;
                *c = version;
            }
            Change::AbortMove { id, shard, move_id } => {
                let (c, s, m) = self.listed_move(id, shard, move_id)?;
                if m.step == MoveStep::HandedOver {
                    return Err(format!("Move {move_id} is handed over: it only finishes"));
                }
                // At its catch-up the source may have taken the next Primary term, and the
                // destination too, as the Primary Replica no Catalog names: the one after both.
                // One that adds hands nothing over, so neither does.
                if m.step == MoveStep::CatchUp && !m.adds {
                    s.primary_term += 2;
                }
                s.placement.remove(&m.destination);
                s.in_sync.remove(&m.destination);
                s.moving = None;
                *c = version;
            }
            Change::PromoteMove { id, shard, move_id } => {
                let (c, s, m) = self.listed_move(id, shard, move_id)?;
                // The In-sync set of a Shard that adds a Replica holds every acknowledged write:
                // a change of Primary Replica replaces a lost one, losing nothing.
                if m.adds {
                    return Err(format!("Move {move_id} adds a Replica: it is not promoted"));
                }
                if m.step != MoveStep::CatchUp {
                    return Err(format!("Move {move_id} is not at its catch-up"));
                }
                // Another member holds every acknowledged write: it replaces the source losslessly.
                if let Some(n) = s.in_sync.iter().find(|n| **n != m.source) {
                    return Err(format!(
                        "Node {n} is in the In-sync set of Shard {shard} of {id}: a change of Primary Replica replaces a lost source, losing nothing"
                    ));
                }
                // Past the term the source may have taken at a fence and the destination at a
                // promotion, as an abort's.
                s.primary_term += 2;
                s.primary_replica = Some(m.destination);
                s.in_sync = BTreeSet::from([m.destination]);
                // A Secondary Replica catching up may hold what the copy lacks, past its cut-back.
                s.placement = BTreeSet::from([m.destination]);
                s.moving = None;
                *c = version;
            }
            Change::ResetShard { id, shard, node } => {
                let state = self.nodes.get(&node).map(|n| n.state);
                let c = self.find(id, CollectionState::Active)?;
                let s = (c.shards.iter_mut().find(|s| s.shard_id == shard))
                    .ok_or_else(|| format!("Collection {id} has no Shard {shard}"))?;
                let named = format!("Shard {shard} of Collection {id}");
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
            Change::InSync {
                id,
                shard,
                node,
                primary_term,
                version: named,
            } => {
                let c = self.find(id, CollectionState::Active)?;
                if c.version != named {
                    return Err(format!(
                        "{id} changed at version {}, past {named}",
                        c.version
                    ));
                }
                let s = (c.shards.iter_mut())
                    .find(|s| s.shard_id == shard)
                    .ok_or_else(|| format!("Collection {id} has no Shard {shard}"))?;
                if s.primary_term != primary_term {
                    let held = s.primary_term;
                    return Err(format!("Shard {shard} of {id} is at Primary term {held}"));
                }
                if !s.secondary_replicas().any(|n| n == node) {
                    return Err(format!(
                        "{node} holds no Secondary Replica of {id} Shard {shard}"
                    ));
                }
                if !s.in_sync.insert(node) {
                    return Err(format!("{node} is in sync for {id} Shard {shard} already"));
                }
                // The Replica added there is in sync: the Move that added it ends, and the one it
                // replaces leaves by the Move's own change, which no removal's refusals hold up; a
                // change of Primary Replica naming it ended the Move first.
                let ends = s
                    .moving
                    .as_ref()
                    .filter(|m| m.adds && m.destination == node);
                if let Some(m) = ends.cloned() {
                    s.moving = None;
                    if let Some(r) = m.replaces.filter(|r| s.primary_replica != Some(*r)) {
                        s.take_out(r);
                    }
                }
                c.version = version;
            }
            Change::RemoveFromInSync {
                id,
                shard,
                node,
                primary_term,
            } => {
                let c = self.find(id, CollectionState::Active)?;
                let s = (c.shards.iter_mut())
                    .find(|s| s.shard_id == shard)
                    .ok_or_else(|| format!("Collection {id} has no Shard {shard}"))?;
                // A Primary Replica deposed since cannot shrink the set (CL3).
                if s.primary_term != primary_term {
                    let held = s.primary_term;
                    return Err(format!("Shard {shard} of {id} is at Primary term {held}"));
                }
                if s.primary_replica == Some(node) {
                    return Err(format!(
                        "{node} is the Primary Replica of {id} Shard {shard}"
                    ));
                }
                if !s.in_sync.remove(&node) {
                    return Err(format!("{node} is not in sync for {id} Shard {shard}"));
                }
                c.version = version;
            }
            Change::ReplacePrimaryReplica {
                id,
                shard,
                node,
                primary_term,
            } => {
                let c = self.find(id, CollectionState::Active)?;
                let s = (c.shards.iter_mut())
                    .find(|s| s.shard_id == shard)
                    .ok_or_else(|| format!("Collection {id} has no Shard {shard}"))?;
                if s.primary_term != primary_term {
                    let held = s.primary_term;
                    return Err(format!("Shard {shard} of {id} is at Primary term {held}"));
                }
                if s.primary_replica == Some(node) {
                    return Err(format!(
                        "{node} is the Primary Replica of {id} Shard {shard}"
                    ));
                }
                // Any member holds every acknowledged Batch (CL2); one removed does not.
                if !s.in_sync.contains(&node) {
                    return Err(format!("{node} is not in sync for {id} Shard {shard}"));
                }
                if let Some(replaced) = s.primary_replica.replace(node) {
                    s.in_sync.remove(&replaced);
                }
                s.primary_term += 1;
                let copying = |m: &&Move| match m.step {
                    MoveStep::Bootstrap => true,
                    MoveStep::CatchUp => !m.adds || m.replaces == Some(node),
                    MoveStep::HandedOver => false,
                };
                if let Some(m) = s.moving.as_ref().filter(copying).cloned() {
                    // An add hands nothing over.
                    if m.step == MoveStep::CatchUp && !m.adds {
                        s.primary_term += 1;
                    }
                    s.placement.remove(&m.destination);
                    s.in_sync.remove(&m.destination);
                    s.moving = None;
                }
                c.version = version;
            }
        }
        self.version = version;
        Ok(version)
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
    /// lowest-numbered Shard, a Node alone in its Catalog too (clustering design section 7.3).
    /// None while that Shard has no Primary Replica.
    pub fn trainer(&self, c: &Collection) -> Option<Uuid> {
        c.shards.iter().min_by_key(|s| s.shard_id)?.primary_replica
    }

    /// The Node that trains a first Codebook version of `c` while the Nodes `down` are counted
    /// down by the Leader: the one holding the Primary Replica of the lowest-numbered Shard whose
    /// Primary Replica is on none of them; the trainer when it is not down (clustering design
    /// section 7.3). A trainer lost before naming a version is so stood in for, no Primary
    /// Replica moving; a version named, nothing retrains until it returns.
    pub fn stand_in(&self, c: &Collection, down: &BTreeSet<Uuid>) -> Option<Uuid> {
        let up = |s: &&ShardRange| s.primary_replica.is_some_and(|n| !down.contains(&n));
        c.shards
            .iter()
            .filter(up)
            .min_by_key(|s| s.shard_id)?
            .primary_replica
    }

    /// Places each of `c`'s Shards' `c.replicas` Replicas, each on the active Node holding the
    /// fewest Replicas, never two of one Shard on one Node: the first is its Primary Replica
    /// ([`ShardRange::place`]), on the one of those holding the fewest Primary Replicas; the
    /// others its Secondary Replicas, catching up; the lowest Node id breaking the ties left
    /// (clustering design sections 6.4 and 9). It reads only this Catalog, so every Node applying
    /// the change places alike. Without a Node, places none; the create refuses a `c` with more
    /// Replicas than active Nodes.
    fn place(&self, c: &mut Collection) {
        let mut held = self.held();
        for shard in &mut c.shards {
            for replica in 0..c.replicas.max(1) {
                // The first of the fewest, in id order, not holding this Shard yet.
                let free = held
                    .iter_mut()
                    .filter(|(id, _)| replica == 0 || !shard.placement.contains(id));
                let fewest = |(_, (n, primaries)): &(&Uuid, &mut (usize, usize))| match replica {
                    0 => (*n, *primaries),
                    _ => (*n, 0),
                };
                let Some((&id, (n, primaries))) = free.min_by_key(fewest) else {
                    return;
                };
                *n += 1;
                if replica == 0 {
                    *primaries += 1;
                    shard.place(id);
                } else {
                    shard.placement.insert(id);
                }
            }
        }
    }

    /// By active Node, the Replicas and the Primary Replicas it holds.
    fn held(&self) -> BTreeMap<Uuid, (usize, usize)> {
        let active = (self.nodes.iter()).filter(|(_, n)| n.state == NodeState::Active);
        let mut held: BTreeMap<Uuid, (usize, usize)> =
            active.map(|(id, _)| (*id, (0, 0))).collect();
        for s in self.collections.iter().flat_map(|c| &c.shards) {
            for id in &s.placement {
                if let Some((n, primaries)) = held.get_mut(id) {
                    *n += 1;
                    *primaries += usize::from(s.primary_replica == Some(*id));
                }
            }
        }
        held
    }

    /// The Node the Placement rule adds a Replica of Shard `s` on: of the active Nodes holding
    /// none of it, but `out`, the one holding the fewest Replicas, the lowest id breaking ties.
    pub fn adds_on(&self, s: &ShardRange, out: &BTreeSet<Uuid>) -> Option<Uuid> {
        let held = self.held().into_iter();
        let free = held.filter(|(id, _)| !s.placement.contains(id) && !out.contains(id));
        free.min_by_key(|(_, (n, _))| *n).map(|(id, _)| id)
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
    /// create may place a Shard on it meanwhile, or a Placement names it.
    pub fn removable(&self, node: Uuid) -> Result<(), String> {
        if self
            .nodes
            .get(&node)
            .is_none_or(|n| n.state != NodeState::Draining)
        {
            return Err(format!(
                "Node {node} is not draining: mark it draining first"
            ));
        }
        let held: Vec<String> = (self.collections.iter())
            .flat_map(|c| c.shards.iter().map(move |s| (c, s)))
            .filter(|(_, s)| s.placement.contains(&node))
            .map(|(c, s)| format!("`{}` ({}) Shard {}", c.name, c.id, s.shard_id))
            .collect();
        match held.is_empty() {
            true => Ok(()),
            false => Err(format!(
                "Node {node} holds Replicas of the Shards {}: move them off first, or replace each if the Node is lost (POST /cluster/collections/{{id}}/shards/{{shard_id}}/replicas/{node}/replace)",
                held.join(", ")
            )),
        }
    }

    /// Lists a Move of Shard `shard` of the active Collection `id` from its Primary Replica to
    /// Node `destination`, which joins the Placement, under id `version`: a Move proper
    /// ([`Change::StartMove`]), or one that `adds` a Replica ([`Change::AddReplica`]), which a
    /// Collection of `replicas` 1 refuses, and that `replaces` the Secondary Replica on a Node,
    /// or `clears` the one on `destination`, placed already ([`Change::AddReplicaAgain`]).
    fn start_move(
        &mut self,
        version: u64,
        (id, shard, destination): (Uuid, u32, Uuid),
        (adds, replaces, clears): (bool, Option<Uuid>, bool),
    ) -> Result<(), String> {
        let state = self.nodes.get(&destination).map(|n| n.state);
        // A Move copies files, keyspaces and log records its destination's release may not
        // read; checked when applied, so every Node of a release refuses it alike.
        let primary = (self.collections.iter())
            .find(|c| c.id == id && c.state == CollectionState::Active)
            .and_then(|c| c.shards.iter().find(|s| s.shard_id == shard))
            .and_then(|s| s.primary_replica);
        let refused = primary.and_then(|source| self.refuses_move(source, destination));
        let c = self.find(id, CollectionState::Active)?;
        let one = c.replicas < 2;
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
            _ if replaces.is_some_and(|r| !s.secondary_replicas().any(|n| n == r)) => {
                let r = replaces.unwrap_or_default();
                return Err(format!("Node {r} holds no Secondary Replica of {named}"));
            }
            // A Collection of one Replica answers gets without a lease and never changes its
            // Primary Replica (CL4, CL12): a second Replica would be held to neither.
            _ if adds && one => {
                return Err(format!(
                "Collection {id} has `replicas` 1: a Replica is added only to a Collection of more"
            ))
            }
            _ if s.placement.contains(&destination) && !clears => {
                return Err(format!("Node {destination} holds a Replica of {named}"))
            }
            (_, Some(source), _) => source,
        };
        if let Some(why) = refused {
            let what = if adds { "add a Replica of" } else { "move" };
            return Err(format!("{why}; {what} {named} before or after the upgrade"));
        }
        s.placement.insert(destination);
        s.moving = Some(Move {
            id: version,
            source,
            destination,
            step: MoveStep::Bootstrap,
            adds,
            replaces,
            clears,
        });
        c.version = version;
        Ok(())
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
        })
        .collect()
}

impl Collection {
    /// The identity of the Shard at `at` in `shards`.
    pub fn identity(&self, at: usize) -> ShardIdentity {
        ShardIdentity {
            tenant_id: self.tenant_id,
            collection_id: self.id.as_u128(),
            shard_id: self.shards[at].shard_id,
        }
    }

    /// Whether its Shard `s` has an In-sync set smaller than `min_in_sync`: it refuses writes.
    pub fn short_of_in_sync(&self, s: &ShardRange) -> bool {
        s.in_sync.len() < self.min_in_sync as usize
    }

    /// Whether its Shard `s`, the Collection active, has an In-sync set smaller than `replicas`:
    /// it survives the loss of fewer Nodes than asked, as while a Replica is cut off, catching
    /// up or being added.
    pub fn below_replicas(&self, s: &ShardRange) -> bool {
        self.state == CollectionState::Active && s.in_sync.len() < self.replicas as usize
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
    /// field and kind; an active definition neither declared nor serving in place of a
    /// declared one goes, and so do the reports of what is not pending. Whether a definition
    /// became active. A Collection whose Shards are placed nowhere yet (a Server of before) is
    /// held by the Node alone, `alone`.
    fn activate(&mut self, alone: &BTreeSet<Uuid>) -> bool {
        let declared = self
            .declared_ids()
            .map_or_else(Vec::new, |ids| self.definitions(&ids));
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
            let everywhere =
                (holders.iter()).all(|n| self.reported.get(n).is_some_and(|r| r.contains(&id)));
            if !self.active.contains(d) && everywhere && !holders.is_empty() {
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
        activated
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
        // 375 ms: 1.3 times three writes at 93 ms, four times one. Past it the follower is
        // backed off, though its append lands.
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
    /// Why this Node cannot follow its Raft group any more, once it cannot: then told on
    /// `applied` too ([`CatalogStore::cannot_follow`]).
    cannot_follow: Arc<OnceLock<String>>,
}

struct Group {
    raft: Raft,
    applied: Arc<Mutex<Applied>>,
    /// The entry written last to `raft::COMMITTED`, and the Catalog applied through it, which
    /// [`CatalogStore::snapshot`] returns.
    held: Arc<Mutex<(Option<raft::LogId>, Arc<Catalog>)>>,
    /// When this Node last heard its Leader with its Catalog applied through all it had said
    /// is committed ([`CatalogStore::current_within`]).
    heard: Arc<Mutex<raft::Heard>>,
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
        // openraft applied the log again through `raft::COMMITTED`, and may have applied on.
        let held = {
            let applied = lock(&applied);
            (applied.last, Arc::clone(&applied.catalog))
        };
        if held.0 > log.committed {
            raft::save(
                &*self.fs,
                &self.dir,
                (raft::COMMITTED, "committed"),
                &held.0,
            )?;
        }
        let raises = self.raise == RaiseClusterLevel::Auto;
        let seat = raft::seat_voters(raft.clone(), Arc::clone(&applied), raises);
        let runtime = self.runtime.as_ref().expect("taken only on drop");
        runtime.spawn(Runtime::scope(seed, seat));
        runtime.spawn(Runtime::scope(seed, raft::step_down(raft.clone())));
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
            self.reconciled.subscribe(),
            Arc::new(stop),
        );
        let offers = Arc::clone(&self.cluster.offers);
        let handler = file_copy::handler(Arc::clone(&self.fs), offers, handler);
        self.cluster.network.serve(&name, handler);
        let held = Arc::new(Mutex::new(held));
        Ok(Group {
            raft,
            applied,
            held,
            heard: Arc::default(),
        })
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
    /// its address if it changed; then waits until its Catalog holds what its log does: both
    /// within [`WAIT`]. Without a Leader, it holds what it applied.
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
            let left = deadline.saturating_duration_since(tokio::time::Instant::now());
            let unreadable = async {
                while self.cannot_follow().is_none() {
                    tokio::time::sleep(std::time::Duration::from_millis(10)).await;
                }
            };
            let recovered = tokio::select! {
                recovered = raft.wait_for_recovery(Some(left)) => recovered,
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

    /// The Catalog this Node applied, once the entry it was applied through is durable in
    /// `raft::COMMITTED`, through which a start applies the log again: so the Node acts on no
    /// Catalog a restart takes back, a Leader heard or not (`thoth-ng-6xc9.68`). The first read
    /// of each newly applied Catalog writes it, off the Raft core's thread, and the reads meanwhile
    /// wait for it; a failed write leaves the Node reading the Catalog held before.
    pub fn snapshot(&self) -> Arc<Catalog> {
        let (applied, held) = {
            let group = lock(&self.group);
            (Arc::clone(&group.applied), Arc::clone(&group.held))
        };
        let (catalog, last) = {
            let applied = lock(&applied);
            (Arc::clone(&applied.catalog), applied.last)
        };
        let mut held = lock(&held);
        if last > held.0 {
            let (fs, dir) = (&*self.local.fs, &self.local.dir);
            match raft::save(fs, dir, (raft::COMMITTED, "committed"), &last) {
                Ok(()) => *held = (last, catalog),
                Err(e) => {
                    tracing::error!(error = %e, "the Catalog applied is not held durably: the Node reads the one before")
                }
            }
        }
        Arc::clone(&held.1)
    }

    /// Commits `change` and returns the version it made, once applied: the snapshot holds it
    /// then, as it holds a change that refused it. A Node that is not the Leader passes it to
    /// the Leader. Fails with [`CatalogError::Unavailable`] when no Leader is known (as on a
    /// Leader that hands its leadership over, [`raft::leader_at`]) or reached,
    /// or none commits it within the wait: a Leader cut off from the voters' majority commits
    /// nothing; and when this Node is not in the cluster, as a removed one: the Leader refuses
    /// it, changing nothing. The change is committed once its log write is durable, so a call
    /// that fails may have committed it. A failed write stops the Raft group, and every later
    /// change fails until the Server is restarted; a failed write of `raft::COMMITTED` fails
    /// the call too, the snapshot not holding the change ([`CatalogStore::snapshot`]). Blocking.
    pub fn commit(&self, change: Change) -> Result<u64, CatalogError> {
        self.commit_within(change, WAIT)
    }

    /// [`CatalogStore::commit`], failing [`CatalogError::Unavailable`] once `wait` has passed
    /// rather than [`WAIT`]: a Node that stops waits no longer for the changes it proposes then
    /// (`Coordinator::replace_stopping`). Blocking.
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
            let wait = raft.wait(Some(WAIT));
            let applied = wait
                .applied_index_at_least(Some(index), "the change applied")
                .await;
            applied.map_err(raft_error)?;
            Ok(outcome)
        };
        let late = || CatalogError::Unavailable("no Leader committed the change in time".into());
        let outcome = (self.local).block_on(async { tokio::time::timeout(wait, committed).await });
        let version = outcome
            .map_err(|_| late())??
            .map_err(CatalogError::Refused)?;
        // As a failed log write fails the call, so does the write that lets it be read (RG5).
        if self.snapshot().version < version {
            let why = "the Catalog applied is not held durably";
            return Err(CatalogError::Unavailable(why.into()));
        }
        Ok(version)
    }

    /// The Leader as this Node knows it.
    pub fn leader(&self) -> Option<Uuid> {
        let metrics = self.raft().metrics().borrow_watched().clone();
        metrics.current_leader.map(Uuid::from_u128)
    }

    /// Whether this Node's Catalog holds every change committed until `within` ago, taken at
    /// most the Catalog's least election timeout, past which a follower takes its Leader to be
    /// lost ([`raft::holds_current`]).
    pub fn current_within(&self, within: Duration) -> bool {
        let within = self.current_window(within);
        let (metrics, heard) = {
            let group = lock(&self.group);
            (group.raft.metrics(), Arc::clone(&group.heard))
        };
        let current = raft::holds_current(&metrics.borrow_watched(), within, &mut lock(&heard));
        current
    }

    /// `within`, taken at most the Catalog's least election timeout ([`Self::current_within`]).
    pub fn current_window(&self, within: Duration) -> Duration {
        within.min(Duration::from_millis(
            self.raft().config().election_timeout_min,
        ))
    }

    /// Whether this Node's Catalog holds every entry its Raft log does, so every Collection it
    /// ever applied: not while it applies what it appended, nor after a start that met no
    /// Leader, which holds the Catalog it read before it stopped (`raft::COMMITTED`), not the
    /// entries its log holds past it.
    pub fn holds_its_log(&self) -> bool {
        let metrics = self.raft().metrics().borrow_watched().clone();
        metrics.last_applied.map(|l| l.index()) >= metrics.last_log_index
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
    /// Node is draining and no Placement names it; and when a seat is due and no Node may take
    /// it. Blocking.
    pub fn remove(&self, node: Uuid) -> Result<(), CatalogError> {
        if node == self.local.id {
            let why = "a Node is not removed through itself: make the call on another Node";
            return Err(CatalogError::RemoveRefused(why.into()));
        }
        let (raft, transport) = (self.raft(), self.transport());
        let start = std::time::Instant::now();
        // Asked again until the wait is over: the Leader's seat task may end the joint membership
        // before the removal does, keeping the Node as a non-voter, which the next ask removes.
        loop {
            let asked = raft::ask_remove(&raft, &*transport, node.as_u128());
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
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::time::{Duration, Instant};
    use thoth_engine::fs::{FaultFs, FsFile, OpKind, RealFs};

    fn collection(name: &str) -> Collection {
        Collection {
            tenant_id: 1,
            name: name.into(),
            id: Uuid::now_v7(),
            state: CollectionState::Active,
            shards: shard_ranges(3),
            replicas: 1,
            min_in_sync: 1,
            fields: BTreeMap::from([("title".to_string(), FieldDecl::default())]),
            dropped_fields: BTreeSet::from(["subtitle".to_string()]),
            field_ids: None,
            active: Vec::new(),
            reported: Default::default(),
            codebooks: Default::default(),
            version: 0,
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
            replicas: 1,
            min_in_sync: 1,
            fields: BTreeMap::new(),
            dropped_fields: BTreeSet::new(),
            field_ids: None,
            active: Vec::new(),
            reported: Default::default(),
            codebooks: Default::default(),
            version: 1,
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
        // Shard n is on Node n, which holds its Primary Replica.
        let created = catalog.collections[0].clone();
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

    /// PL1 for more than one Replica: each on the Node holding the fewest, never two of one
    /// Shard on one Node, the first the Primary Replica and the In-sync set, on the one of those
    /// holding the fewest Primary Replicas, the lowest id breaking ties; refused, changing
    /// nothing, with fewer Nodes that are not draining than Replicas.
    #[test]
    fn each_replica_of_a_shard_goes_on_its_own_node_holding_the_fewest_and_too_few_nodes_refuse_it()
    {
        let ids: Vec<Uuid> = (1..=4).map(Uuid::from_u128).collect();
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
        let create = |name: &str, shards, replicas| {
            let mut c = collection(name);
            (c.shards, c.replicas) = (shard_ranges(shards), replicas);
            Change::Create {
                collection: c,
                max_collections: 10,
            }
        };
        // Node 1 holds one Replica already.
        catalog.apply(create("one", 1, 1)).unwrap();
        catalog.apply(create("three", 2, 3)).unwrap();
        let c = catalog.collections[1].clone();
        let placed: Vec<(Uuid, Vec<Uuid>)> = (c.shards.iter())
            .map(|s| {
                let primary = s.primary_replica.unwrap();
                assert_eq!(s.in_sync, BTreeSet::from([primary]));
                assert_eq!(s.primary_term, 0);
                assert!(s.placement.contains(&primary));
                (primary, s.secondary_replicas().collect())
            })
            .collect();
        // Shard 1: 2, 3, 4 (1 holds one). Shard 2: each holds one, and 1 and 2 a Primary
        // Replica each: 3, the first holding none, then 1 and 2.
        assert_eq!(
            placed,
            [
                (ids[1], vec![ids[2], ids[3]]),
                (ids[2], vec![ids[0], ids[1]])
            ]
        );
        // Five Replicas, or four with a Node draining: refused, changing nothing.
        let before = catalog.clone();
        let refused = catalog.apply(create("five", 1, 5)).unwrap_err();
        assert!(refused.contains("the cluster has 4"), "{refused}");
        catalog
            .apply(Change::Drain {
                node: ids[3],
                draining: true,
            })
            .unwrap();
        let drained = catalog.clone();
        assert!(catalog.apply(create("four", 1, 4)).is_err());
        assert_eq!(catalog, drained);
        assert_eq!(catalog.collections, before.collections);
        // A Node holding nothing takes the Primary Replica, and holding the fewest still, not
        // the Secondary Replica: 1 does, the first of those holding two (4 draining).
        let new = Uuid::from_u128(5);
        catalog.nodes.insert(new, node);
        catalog.apply(create("two", 1, 2)).unwrap();
        let s = &catalog.collections.last().unwrap().shards[0];
        assert_eq!(s.primary_replica, Some(new));
        assert_eq!(s.placement, BTreeSet::from([ids[0], new]));
    }

    /// A Secondary Replica enters the In-sync set by one change and leaves it by another, each
    /// under the Shard's Primary term (CL3); the removal is made below `min_in_sync` too, and a
    /// refused change changes nothing.
    #[test]
    fn a_secondary_replica_leaves_the_in_sync_set_by_one_change_under_the_primary_term_or_is_refused(
    ) {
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
        let mut c = collection("three");
        (c.shards, c.replicas, c.min_in_sync) = (shard_ranges(1), 3, 3);
        catalog.apply(creating(c)).unwrap();
        // As after two hand-overs.
        catalog.collections[0].shards[0].primary_term = 2;
        let c = catalog.collections[0].clone();
        let s = &c.shards[0];
        let (primary, others) = (s.primary_replica.unwrap(), s.secondary_replicas());
        let others: Vec<Uuid> = others.collect();
        for node in &others {
            catalog
                .apply(Change::InSync {
                    id: c.id,
                    shard: 1,
                    node: *node,
                    primary_term: 2,
                    version: catalog.collections[0].version,
                })
                .unwrap();
        }
        let remove = |node, primary_term| Change::RemoveFromInSync {
            id: c.id,
            shard: 1,
            node,
            primary_term,
        };
        let before = catalog.clone();
        for (change, why) in [
            // A Primary Replica deposed since, or not named yet.
            (remove(others[0], 1), "at Primary term 2"),
            (remove(others[0], 3), "at Primary term 2"),
            (remove(primary, 2), "is the Primary Replica"),
            (remove(Uuid::from_u128(9), 2), "is not in sync"),
            (
                Change::RemoveFromInSync {
                    id: c.id,
                    shard: 2,
                    node: others[0],
                    primary_term: 2,
                },
                "has no Shard 2",
            ),
        ] {
            let refused = catalog.apply(change).unwrap_err();
            assert!(refused.contains(why), "{refused}");
            assert_eq!(catalog, before);
        }
        // Below `min_in_sync`, one change each: the Collection's version with it.
        for (left, node) in others.iter().enumerate() {
            let version = catalog.apply(remove(*node, 2)).unwrap();
            let c = &catalog.collections[0];
            assert_eq!(c.version, version);
            assert_eq!(c.shards[0].in_sync.len(), 2 - left);
            assert!(c.short_of_in_sync(&c.shards[0]));
        }
        assert_eq!(
            catalog.collections[0].shards[0].in_sync,
            BTreeSet::from([primary])
        );
        let refused = catalog.apply(remove(others[0], 2)).unwrap_err();
        assert!(refused.contains("is not in sync"), "{refused}");
    }

    /// The Leader names another member of the In-sync set the Primary Replica under the next
    /// Primary term by one change, which takes the one it replaces out of the set and leaves it
    /// placed, a Secondary Replica (CL1, CL4). One naming a Node out of the set, the Primary
    /// Replica, or read at another Primary term is refused, changing nothing: whichever of a
    /// removal from the set and a change of Primary Replica naming the Replica removed commits
    /// first, the other is refused, and the Shard keeps one Primary Replica.
    #[test]
    fn a_member_of_the_in_sync_set_replaces_the_primary_replica_by_one_change_or_is_refused() {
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
        let mut c = collection("three");
        (c.shards, c.replicas, c.min_in_sync) = (shard_ranges(1), 3, 1);
        catalog.apply(creating(c)).unwrap();
        let c = catalog.collections[0].clone();
        let s = &c.shards[0];
        let (primary, others) = (s.primary_replica.unwrap(), s.secondary_replicas());
        let others: Vec<Uuid> = others.collect();
        for node in &others {
            let version = catalog.collections[0].version;
            let (id, shard, node, primary_term) = (c.id, 1, *node, s.primary_term);
            let admitted = Change::InSync {
                id,
                shard,
                node,
                primary_term,
                version,
            };
            catalog.apply(admitted).unwrap();
        }
        let term = s.primary_term;
        let replace = |node, primary_term| Change::ReplacePrimaryReplica {
            id: c.id,
            shard: 1,
            node,
            primary_term,
        };
        let remove = |node, primary_term| Change::RemoveFromInSync {
            id: c.id,
            shard: 1,
            node,
            primary_term,
        };
        let before = catalog.clone();
        for (change, why) in [
            (replace(others[0], term + 1), "at Primary term"),
            (replace(primary, term), "is the Primary Replica"),
            (replace(Uuid::from_u128(9), term), "is not in sync"),
        ] {
            let refused = catalog.apply(change).unwrap_err();
            assert!(refused.contains(why), "{refused}");
            assert_eq!(catalog, before);
        }
        // The removal first: the change naming the Replica removed is refused.
        let mut removed_first = before.clone();
        removed_first.apply(remove(others[0], term)).unwrap();
        let after_removal = removed_first.clone();
        let refused = removed_first.apply(replace(others[0], term)).unwrap_err();
        assert!(refused.contains("is not in sync"), "{refused}");
        assert_eq!(removed_first, after_removal);
        // The change first: the deposed Primary Replica's removal is refused.
        let version = catalog.apply(replace(others[0], term)).unwrap();
        let replaced = catalog.clone();
        let refused = catalog.apply(remove(others[0], term)).unwrap_err();
        assert!(refused.contains("at Primary term"), "{refused}");
        assert_eq!(catalog, replaced);
        let c = &catalog.collections[0];
        let s = &c.shards[0];
        assert_eq!(c.version, version);
        assert_eq!(s.primary_replica, Some(others[0]));
        assert_eq!(s.primary_term, term + 1);
        assert_eq!(s.in_sync, BTreeSet::from([others[0], others[1]]));
        assert_eq!(s.placement, before.collections[0].shards[0].placement);
        assert!(s.secondary_replicas().any(|n| n == primary));
        // The same change again is refused: one Primary Replica, one Primary term past it.
        let refused = catalog.apply(replace(others[0], term)).unwrap_err();
        assert!(refused.contains("at Primary term"), "{refused}");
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
            adds: false,
            replaces: None,
            clears: false,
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

    /// A Replica is added by one change, refused as a Move is but for a Shard with Secondary
    /// Replicas; copied, it is a Secondary Replica, and its entry to the In-sync set ends the
    /// Move; an abort takes it out, the Primary term kept; nothing is handed over or promoted.
    #[test]
    fn a_replica_is_added_by_one_change_ends_as_it_enters_the_in_sync_set_or_is_refused_changing_nothing(
    ) {
        let ids: Vec<Uuid> = (1..=4).map(Uuid::from_u128).collect();
        let node = NodeRecord {
            addr: released(),
            state: NodeState::Active,
            voter: false,
            joined: 0,
        };
        let mut catalog = Catalog {
            nodes: ids.iter().map(|id| (*id, node.clone())).collect(),
            ..Default::default()
        };
        let mut two = collection("two");
        (two.shards, two.replicas) = (shard_ranges(1), 2);
        catalog.apply(creating(two)).unwrap();
        catalog.apply(creating(collection("one"))).unwrap();
        let (c, one) = (catalog.collections[0].clone(), catalog.collections[1].id);
        let s = c.shards[0].clone();
        let (primary, secondary) = (s.primary_replica.unwrap(), s.secondary_replicas().next());
        let secondary = secondary.unwrap();
        let mut outside = ids.iter().copied().filter(|n| !s.placement.contains(n));
        let (node, draining) = (outside.next().unwrap(), outside.next().unwrap());
        let drain = Change::Drain {
            node: draining,
            draining: true,
        };
        catalog.apply(drain).unwrap();
        let add = |id, shard, node| Change::AddReplica {
            id,
            shard,
            node,
            replaces: None,
        };
        let refuses = |catalog: &mut Catalog, change: Change, why: &str| {
            let unchanged = catalog.clone();
            let refused = catalog.apply(change).unwrap_err();
            assert!(refused.contains(why), "{refused}");
            assert_eq!(*catalog, unchanged);
        };
        for (change, why) in [
            (add(c.id, 1, Uuid::from_u128(9)), "no Node"),
            (add(c.id, 1, draining), "draining"),
            (add(c.id, 1, secondary), "holds a Replica"),
            (add(c.id, 2, node), "no Shard 2"),
            (add(one, 1, node), "`replicas` 1"),
        ] {
            refuses(&mut catalog, change, why);
        }
        let mut mixed = catalog.clone();
        mixed.nodes.get_mut(&node).unwrap().addr.release = Some("99.0.0".into());
        let why = format!("add a Replica of Shard 1 of Collection {}", c.id);
        refuses(&mut mixed, add(c.id, 1, node), &why);

        // Added: placed, copying, so no Secondary Replica yet; the Shard's roles unchanged.
        let version = catalog.apply(add(c.id, 1, node)).unwrap();
        let listed = Move {
            id: version,
            source: primary,
            destination: node,
            step: MoveStep::Bootstrap,
            adds: true,
            replaces: None,
            clears: false,
        };
        let added = &catalog.collections[0];
        let s = &added.shards[0];
        assert_eq!(added.version, version);
        assert_eq!(s.placement, BTreeSet::from([primary, secondary, node]));
        assert_eq!(
            (s.primary_term, &s.in_sync),
            (c.shards[0].primary_term, &c.shards[0].in_sync)
        );
        assert_eq!(s.moving.as_ref(), Some(&listed));
        assert!(!s.hosted_on(node));
        assert_eq!(s.secondary_replicas().collect::<Vec<_>>(), [secondary]);
        let primary_term = s.primary_term;
        let (id, move_id) = (c.id, version);
        let in_sync = |catalog: &Catalog| Change::InSync {
            id,
            shard: 1,
            node,
            primary_term,
            version: catalog.collections[0].version,
        };
        for (change, why) in [
            (add(c.id, 1, node), "moving already"),
            (
                Change::MoveHandedOver {
                    id,
                    shard: 1,
                    move_id,
                },
                "adds",
            ),
            (
                Change::PromoteMove {
                    id,
                    shard: 1,
                    move_id,
                },
                "adds a Replica",
            ),
            (in_sync(&catalog), "holds no Secondary Replica"),
        ] {
            refuses(&mut catalog, change, why);
        }

        // Copied: a Secondary Replica, catching up, open there; still never handed over.
        let bootstrapped = Change::MoveBootstrapped {
            id,
            shard: 1,
            move_id,
        };
        catalog.apply(bootstrapped).unwrap();
        let s = &catalog.collections[0].shards[0];
        assert!(s.hosted_on(node));
        let secondaries: BTreeSet<Uuid> = s.secondary_replicas().collect();
        assert_eq!(secondaries, BTreeSet::from([secondary, node]));
        let handed_over = Change::MoveHandedOver {
            id,
            shard: 1,
            move_id,
        };
        refuses(&mut catalog, handed_over, "adds");
        // Abandoned, it leaves the Placement, the Primary term kept: nothing took another.
        let mut aborted = catalog.clone();
        aborted
            .apply(Change::AbortMove {
                id,
                shard: 1,
                move_id,
            })
            .unwrap();
        let s = &aborted.collections[0].shards[0];
        assert_eq!(
            (&s.placement, s.primary_term),
            (&c.shards[0].placement, primary_term)
        );
        assert_eq!(s.moving, None);

        // In sync: the Move ends, and the Shard holds one Replica more than `replicas`.
        catalog.apply(in_sync(&catalog)).unwrap();
        let s = &catalog.collections[0].shards[0];
        assert_eq!(s.moving, None);
        let mut joined = c.shards[0].in_sync.clone();
        joined.insert(node);
        assert_eq!(s.in_sync, joined);
        assert_eq!(s.placement.len(), 3);
        assert_eq!(catalog.collections[0].replicas, 2);
    }

    /// Five active Nodes, ids 1 to 5, then a Collection `three` of two Shards of three Replicas,
    /// `min_in_sync` 2, every Replica in sync, and a Collection `one` of one Replica.
    fn three_and_one() -> Catalog {
        let node = NodeRecord {
            addr: released(),
            state: NodeState::Active,
            voter: false,
            joined: 0,
        };
        let mut catalog = Catalog {
            nodes: (1..=5)
                .map(|id| (Uuid::from_u128(id), node.clone()))
                .collect(),
            ..Default::default()
        };
        let mut three = collection("three");
        (three.shards, three.replicas, three.min_in_sync) = (shard_ranges(2), 3, 2);
        catalog.apply(creating(three)).unwrap();
        catalog.apply(creating(collection("one"))).unwrap();
        for s in &mut catalog.collections[0].shards {
            s.in_sync = s.placement.clone();
        }
        catalog
    }

    fn refuses(catalog: &mut Catalog, change: Change, why: &str) {
        let unchanged = catalog.clone();
        let refused = catalog.apply(change).unwrap_err();
        assert!(refused.contains(why), "{refused}");
        assert_eq!(*catalog, unchanged);
    }

    /// A Secondary Replica outside the In-sync set is added again in place by one change, under
    /// its Shard's Primary term (`thoth-ng-6xc9.20`): placed still, it is copied anew, which
    /// waits for its Node to record what it held removed ([`Change::MoveCleared`]), then ends as
    /// any add does. Refused as an add is, between Nodes of different releases too, changing
    /// nothing.
    #[test]
    fn a_replica_outside_the_in_sync_set_is_added_again_in_place_clearing_what_it_held_first() {
        let mut catalog = three_and_one();
        let c = catalog.collections[0].clone();
        let s = c.shards[0].clone();
        let (primary, term) = (s.primary_replica.unwrap(), s.primary_term);
        let secondary = s.secondary_replicas().next().unwrap();
        let outside = (1..=5)
            .map(Uuid::from_u128)
            .find(|n| !s.placement.contains(n));
        let again = |shard, node, primary_term| Change::AddReplicaAgain {
            id: c.id,
            shard,
            node,
            primary_term,
        };
        // In sync, it holds the log through the committed Seq, which its pin keeps (CL9).
        refuses(&mut catalog, again(1, secondary, term), "is in sync");
        refuses(&mut catalog, again(1, primary, term), "is in sync");
        let removed = Change::RemoveFromInSync {
            id: c.id,
            shard: 1,
            node: secondary,
            primary_term: term,
        };
        catalog.apply(removed).unwrap();
        for (change, why) in [
            (again(1, secondary, term + 1), "Primary term"),
            (
                again(1, outside.unwrap(), term),
                "holds no Secondary Replica",
            ),
            (again(3, secondary, term), "no Shard 3"),
        ] {
            refuses(&mut catalog, change, why);
        }
        let mut mixed = catalog.clone();
        mixed.nodes.get_mut(&secondary).unwrap().addr.release = Some("99.0.0".into());
        refuses(
            &mut mixed,
            again(1, secondary, term),
            "before or after the upgrade",
        );

        // Added again: placed still, copying, so no Secondary Replica; the roles unchanged.
        let move_id = catalog.apply(again(1, secondary, term)).unwrap();
        let s = &catalog.collections[0].shards[0];
        let listed = Move {
            id: move_id,
            source: primary,
            destination: secondary,
            step: MoveStep::Bootstrap,
            adds: true,
            replaces: None,
            clears: true,
        };
        assert_eq!(s.moving.as_ref(), Some(&listed));
        assert_eq!(
            (&s.placement, s.primary_term),
            (&c.shards[0].placement, term)
        );
        assert!(!s.hosted_on(secondary));
        assert!(s.secondary_replicas().all(|n| n != secondary));
        assert_eq!(s.replicas_held(), 3);
        let (id, shard) = (c.id, 1);
        let cleared = Change::MoveCleared { id, shard, move_id };
        let bootstrapped = Change::MoveBootstrapped { id, shard, move_id };
        refuses(&mut catalog, again(1, secondary, term), "moving already");
        refuses(
            &mut catalog,
            bootstrapped.clone(),
            "clears its destination first",
        );
        // Its Node removed what it held: copied from here on, then as any add.
        catalog.apply(cleared.clone()).unwrap();
        refuses(&mut catalog, cleared, "clears nothing");
        catalog.apply(bootstrapped).unwrap();
        let s = &catalog.collections[0].shards[0];
        assert!(s.hosted_on(secondary) && s.secondary_replicas().any(|n| n == secondary));
        let version = catalog.collections[0].version;
        let in_sync = Change::InSync {
            id,
            shard,
            node: secondary,
            primary_term: term,
            version,
        };
        catalog.apply(in_sync).unwrap();
        let s = &catalog.collections[0].shards[0];
        assert_eq!(s.moving, None);
        assert_eq!(
            (&s.in_sync, &s.placement),
            (&c.shards[0].in_sync, &c.shards[0].placement)
        );
    }

    /// One change alters `replicas` and `min_in_sync`. Raised, it places nothing: the Leader
    /// adds each Replica, where `adds_on` says; lowered, each Shard loses the Replica a Move
    /// adds, then Secondary Replicas, outside the In-sync set first, never its Primary
    /// Replica nor its Primary term. Refused, it changes nothing.
    #[test]
    fn replicas_are_altered_by_one_change_lowering_takes_out_secondary_replicas_only_or_it_is_refused_changing_nothing(
    ) {
        let mut catalog = three_and_one();
        let (three, one) = (
            catalog.collections[0].clone(),
            catalog.collections[1].clone(),
        );
        let alter = |id, replicas, min_in_sync| Change::AlterReplicas {
            id,
            replicas,
            min_in_sync,
        };
        let draining = Uuid::from_u128(5);
        catalog
            .apply(Change::Drain {
                node: draining,
                draining: true,
            })
            .unwrap();
        for (change, why) in [
            (alter(three.id, 0, 1), "`min_in_sync` is 1 to `replicas`"),
            (alter(three.id, 2, 0), "`min_in_sync` is 1 to `replicas`"),
            (alter(three.id, 2, 3), "`min_in_sync` is 1 to `replicas`"),
            (alter(three.id, 5, 2), "the cluster has 4"),
            (alter(Uuid::from_u128(9), 2, 1), "no active Collection"),
        ] {
            refuses(&mut catalog, change, why);
        }

        // Raised from 1: nothing placed, and the Replica is then added as to any Collection
        // of more, on the active Node holding the fewest Replicas, none of the Shard.
        let version = catalog.apply(alter(one.id, 2, 1)).unwrap();
        let raised = &catalog.collections[1];
        assert_eq!((raised.replicas, raised.min_in_sync), (2, 1));
        assert_eq!(raised.version, version);
        assert_eq!(raised.shards, one.shards);
        let s = &raised.shards[0];
        assert_eq!(s.replicas_held(), 1);
        let none = BTreeSet::new();
        let on = catalog.adds_on(s, &none).unwrap();
        assert!(!s.placement.contains(&on) && on != draining);
        let fewest = catalog.held()[&on].0;
        assert!(catalog.held().values().all(|(n, _)| *n >= fewest));
        assert_ne!(catalog.adds_on(s, &BTreeSet::from([on])), Some(on));
        let add = Change::AddReplica {
            id: one.id,
            shard: 1,
            node: on,
            replaces: None,
        };
        catalog.apply(add).unwrap();
        assert_eq!(catalog.collections[1].shards[0].replicas_held(), 2);

        // Lowered from 3 to 2: Shard 1, all in sync, loses the Secondary Replica on the Node
        // holding the most Replicas, the highest id breaking ties; Shard 2 the one outside its
        // In-sync set.
        let outside = three.shards[1].secondary_replicas().next().unwrap();
        catalog.collections[0].shards[1].in_sync.remove(&outside);
        let shards = || catalog.collections.iter().flat_map(|c| &c.shards);
        let held = |n: &Uuid| shards().filter(|s| s.placement.contains(n)).count();
        let most = (catalog.collections[0].shards[0].secondary_replicas())
            .max_by_key(|n| (*n == draining, held(n), *n))
            .unwrap();
        let before = catalog.collections[0].clone();
        let version = catalog.apply(alter(three.id, 2, 2)).unwrap();
        let lowered = &catalog.collections[0];
        assert_eq!((lowered.replicas, lowered.min_in_sync), (2, 2));
        assert_eq!(lowered.version, version);
        let gone = [most, outside];
        for ((s, was), gone) in lowered.shards.iter().zip(&before.shards).zip(gone) {
            let mut kept = was.placement.clone();
            kept.remove(&gone);
            assert_eq!(s.placement, kept);
            assert!(!s.in_sync.contains(&gone));
            assert_eq!(s.in_sync.len(), 2);
            assert_eq!(
                (s.primary_replica, s.primary_term),
                (was.primary_replica, 0)
            );
        }

        // A Replica being added goes first, ending its Move; then down to the Primary Replica.
        let s = &catalog.collections[0].shards[0];
        let on = catalog.adds_on(s, &none).unwrap();
        let add = Change::AddReplica {
            id: three.id,
            shard: 1,
            node: on,
            replaces: None,
        };
        catalog.apply(add).unwrap();
        let before = catalog.collections[0].shards[0].clone();
        catalog.apply(alter(three.id, 2, 1)).unwrap();
        let s = &catalog.collections[0].shards[0];
        assert_eq!(s.moving, None);
        let mut kept = before.placement.clone();
        kept.remove(&on);
        assert_eq!((&s.placement, &s.in_sync), (&kept, &before.in_sync));
        catalog.apply(alter(three.id, 1, 1)).unwrap();
        for (s, was) in catalog.collections[0].shards.iter().zip(&three.shards) {
            let primary = was.primary_replica.unwrap();
            assert_eq!(s.placement, BTreeSet::from([primary]));
            assert_eq!(s.in_sync, BTreeSet::from([primary]));
            assert_eq!(s.primary_replica, Some(primary));
        }
    }

    /// One change removes a Secondary Replica a Shard holds past `replicas`, leaving its roles
    /// and Primary term; refused, changing nothing, for the Primary Replica, a Node holding no
    /// Secondary Replica, a Move's Node, an In-sync set left below `min_in_sync`, and a Shard
    /// left fewer Replicas than `replicas`.
    #[test]
    fn a_secondary_replica_is_removed_by_one_change_or_is_refused_changing_nothing() {
        let mut catalog = three_and_one();
        let (id, one) = (&catalog.collections[0], &catalog.collections[1]);
        let one_primary = one.shards[0].primary_replica.unwrap();
        let (id, one) = (id.id, one.id);
        // Shard 1 adds a fourth Replica.
        let s = catalog.collections[0].shards[0].clone();
        let (primary, secondaries) = (s.primary_replica.unwrap(), s.secondary_replicas());
        let secondaries: Vec<Uuid> = secondaries.collect();
        let on = catalog.adds_on(&s, &BTreeSet::new()).unwrap();
        let add = Change::AddReplica {
            id,
            shard: 1,
            node: on,
            replaces: None,
        };
        catalog.apply(add).unwrap();
        let remove = |id, shard, node| Change::RemoveReplica { id, shard, node };
        let outside = Uuid::from_u128(6);
        for (change, why) in [
            (remove(id, 1, primary), "change the Primary Replica first"),
            (remove(id, 1, on), "Move"),
            (remove(id, 1, outside), "holds no Secondary Replica"),
            (remove(id, 3, secondaries[0]), "no Shard 3"),
            (
                remove(one, 1, one_primary),
                "change the Primary Replica first",
            ),
        ] {
            refuses(&mut catalog, change, why);
        }
        let alter = Change::AlterReplicas {
            id,
            replicas: 2,
            min_in_sync: 1,
        };
        catalog.apply(alter).unwrap();
        // The add is taken out by the alter, and a Secondary Replica: Shard 1 holds `replicas`.
        let s = &catalog.collections[0].shards[0];
        assert_eq!(s.replicas_held(), 2);
        let kept = s.secondary_replicas().next().unwrap();
        refuses(
            &mut catalog,
            remove(id, 1, kept),
            "fewer Replicas than `replicas`",
        );

        // Three again, two in sync: the one in sync stays while `min_in_sync` needs it.
        let c = &mut catalog.collections[0];
        c.min_in_sync = 2;
        c.shards[0].placement.extend(secondaries.iter().copied());
        c.shards[0].in_sync = BTreeSet::from([primary, secondaries[0]]);
        let before = catalog.clone();
        refuses(
            &mut catalog,
            remove(id, 1, secondaries[0]),
            "`min_in_sync`, 2",
        );
        let version = catalog.apply(remove(id, 1, secondaries[1])).unwrap();
        let (c, was) = (&catalog.collections[0], &before.collections[0]);
        assert_eq!(c.version, version);
        let s = &c.shards[0];
        assert_eq!(s.placement, BTreeSet::from([primary, secondaries[0]]));
        assert_eq!(s.in_sync, was.shards[0].in_sync);
        let roles = |s: &ShardRange| (s.primary_replica, s.primary_term, s.moving.clone());
        assert_eq!(roles(s), roles(&was.shards[0]));
        assert_eq!(c.shards[1], was.shards[1]);
    }

    /// A Move of a Secondary Replica (`thoth-ng-6xc9.21`) holds the Shard at `replicas` all
    /// along, its destination and the Replica it replaces counting as one: the Leader adds none
    /// to it, an alter keeping `replicas` keeps the Move, and an operator's removal of the Node it
    /// replaces is refused as a Move's Node's; ended, the Shard holds `replicas`. Lowered
    /// meanwhile, `replicas` takes the destination out first, ending the Move, then a Secondary
    /// Replica, never the Primary Replica.
    #[test]
    fn a_move_of_a_secondary_replica_holds_replicas_all_along_and_a_lowered_replicas_ends_it() {
        let mut catalog = three_and_one();
        let id = catalog.collections[0].id;
        let s = catalog.collections[0].shards[0].clone();
        let (primary, old) = (s.primary_replica.unwrap(), s.secondary_replicas().next());
        let (old, on) = (old.unwrap(), catalog.adds_on(&s, &BTreeSet::new()).unwrap());
        let moved = Change::AddReplica {
            id,
            shard: 1,
            node: on,
            replaces: Some(old),
        };
        let move_id = catalog.apply(moved).unwrap();
        let shard = |catalog: &Catalog| catalog.collections[0].shards[0].clone();
        let moving = shard(&catalog);
        assert_eq!((moving.placement.len(), moving.replicas_held()), (4, 3));
        let remove = Change::RemoveReplica {
            id,
            shard: 1,
            node: old,
        };
        refuses(&mut catalog, remove, "Move");
        let alter = |replicas, min_in_sync| Change::AlterReplicas {
            id,
            replicas,
            min_in_sync,
        };
        catalog.apply(alter(3, 1)).unwrap();
        assert_eq!(shard(&catalog), moving);

        // Lowered to 2: the destination out first, ending the Move, then a Secondary Replica.
        let mut lowered = catalog.clone();
        lowered.apply(alter(2, 1)).unwrap();
        let s = shard(&lowered);
        assert_eq!(
            (&s.moving, s.placement.len(), s.replicas_held()),
            (&None, 2, 2)
        );
        assert!(s.placement.contains(&primary) && !s.placement.contains(&on));
        assert_eq!(
            (s.primary_replica, s.primary_term),
            (Some(primary), moving.primary_term)
        );

        // Ended: the Node replaced out, `replicas` held, nothing for the Leader to add.
        let bootstrapped = Change::MoveBootstrapped {
            id,
            shard: 1,
            move_id,
        };
        catalog.apply(bootstrapped).unwrap();
        let in_sync = Change::InSync {
            id,
            shard: 1,
            node: on,
            primary_term: shard(&catalog).primary_term,
            version: catalog.collections[0].version,
        };
        catalog.apply(in_sync).unwrap();
        let s = shard(&catalog);
        let mut placed = moving.placement.clone();
        placed.remove(&old);
        assert_eq!(
            (&s.placement, &s.in_sync, &s.moving),
            (&placed, &placed, &None)
        );
        assert_eq!(s.replicas_held(), 3);
    }

    /// A Move of a Shard with Secondary Replicas (`thoth-ng-6xc9.21`). Of its Primary Replica:
    /// the hand-over puts the destination in the source's place in the In-sync set, the other
    /// members kept; an abort leaves the set as it was, and so does a change of Primary Replica,
    /// which ends the Move; the copy is not promoted while another member is in sync, and
    /// otherwise is left alone in the Placement. Of a Secondary Replica: an add that replaces
    /// it, which takes it out as the destination enters the In-sync set; a change of Primary
    /// Replica ends it at its bootstrap, or naming the Node it replaces.
    #[test]
    fn a_move_of_a_shard_with_secondary_replicas_keeps_the_other_members_of_its_in_sync_set() {
        let ids: Vec<Uuid> = (1..=5).map(Uuid::from_u128).collect();
        let node = NodeRecord {
            addr: released(),
            state: NodeState::Active,
            voter: false,
            joined: 0,
        };
        let mut catalog = Catalog {
            nodes: ids.iter().map(|id| (*id, node.clone())).collect(),
            ..Default::default()
        };
        let mut three = collection("three");
        (three.shards, three.replicas) = (shard_ranges(1), 3);
        catalog.apply(creating(three)).unwrap();
        let s = catalog.collections[0].shards[0].clone();
        let (id, primary) = (catalog.collections[0].id, s.primary_replica.unwrap());
        let secondaries: Vec<Uuid> = s.secondary_replicas().collect();
        let (b, d) = (secondaries[0], secondaries[1]);
        let mut outside = ids.iter().copied().filter(|n| !s.placement.contains(n));
        let (e, f) = (outside.next().unwrap(), outside.next().unwrap());
        let shard = |catalog: &Catalog| catalog.collections[0].shards[0].clone();
        let in_sync = |catalog: &Catalog, node| Change::InSync {
            id,
            shard: 1,
            node,
            primary_term: shard(catalog).primary_term,
            version: catalog.collections[0].version,
        };
        catalog.apply(in_sync(&catalog, b)).unwrap();
        catalog.apply(in_sync(&catalog, d)).unwrap();
        let before = shard(&catalog);
        assert_eq!(before.in_sync, BTreeSet::from([primary, b, d]));

        // The Primary Replica moves to e: its Secondary Replicas serve as before.
        let start = Change::StartMove {
            id,
            shard: 1,
            destination: e,
        };
        let move_id = catalog.apply(start).unwrap();
        let step = |change: fn(Uuid, u32, u64) -> Change| change(id, 1, move_id);
        let bootstrapped = |id, shard, move_id| Change::MoveBootstrapped { id, shard, move_id };
        let handed_over = |id, shard, move_id| Change::MoveHandedOver { id, shard, move_id };
        let retired = |id, shard, move_id| Change::MoveRetired { id, shard, move_id };
        let aborted = |id, shard, move_id| Change::AbortMove { id, shard, move_id };
        let promoted = |id, shard, move_id| Change::PromoteMove { id, shard, move_id };
        catalog.apply(step(bootstrapped)).unwrap();
        assert_eq!(
            shard(&catalog).secondary_replicas().collect::<Vec<_>>(),
            [b, d]
        );
        // Abandoned at its catch-up: the In-sync set as it was, past the hand-over's terms.
        let mut abandoned = catalog.clone();
        abandoned.apply(step(aborted)).unwrap();
        let expected = ShardRange {
            primary_term: before.primary_term + 2,
            ..before.clone()
        };
        assert_eq!(shard(&abandoned), expected);
        // Not promoted while a member holds every acknowledged write.
        refuses(&mut catalog, step(promoted), "In-sync set");
        // Its source replaced meanwhile, its log is not the Shard's: the Move ends, past the
        // Primary terms of its fence and its promotion.
        let mut replaced = catalog.clone();
        let replace = Change::ReplacePrimaryReplica {
            id,
            shard: 1,
            node: b,
            primary_term: before.primary_term,
        };
        replaced.apply(replace).unwrap();
        let expected = ShardRange {
            primary_replica: Some(b),
            primary_term: before.primary_term + 2,
            in_sync: BTreeSet::from([b, d]),
            ..before.clone()
        };
        assert_eq!(shard(&replaced), expected);
        refuses(&mut replaced, step(handed_over), "lists no Move");
        // Handed over: e takes the source's place in the set, the others kept.
        catalog.apply(step(handed_over)).unwrap();
        let s = shard(&catalog);
        assert_eq!(s.primary_replica, Some(e));
        assert_eq!(s.primary_term, before.primary_term + 1);
        assert_eq!(s.in_sync, BTreeSet::from([b, d, e]));
        catalog.apply(step(retired)).unwrap();
        let s = shard(&catalog);
        assert_eq!(
            (&s.placement, &s.moving),
            (&BTreeSet::from([b, d, e]), &None)
        );
        assert_eq!(s.secondary_replicas().collect::<Vec<_>>(), [b, d]);

        // The Secondary Replica on b moves to f, by an add that replaces it; neither the Primary
        // Replica nor a Node holding none is.
        let add = |node, replaces| Change::AddReplica {
            id,
            shard: 1,
            node,
            replaces: Some(replaces),
        };
        refuses(&mut catalog, add(f, e), "holds no Secondary Replica");
        refuses(&mut catalog, add(f, primary), "holds no Secondary Replica");
        // Its source replaced at its bootstrap, an add ends.
        let mut replaced = catalog.clone();
        replaced.apply(add(f, b)).unwrap();
        let replace = Change::ReplacePrimaryReplica {
            id,
            shard: 1,
            node: d,
            primary_term: before.primary_term + 1,
        };
        replaced.apply(replace).unwrap();
        let ended = shard(&replaced);
        let placed = BTreeSet::from([b, d, e]);
        assert_eq!((&ended.placement, &ended.moving), (&placed, &None));
        let move_id = catalog.apply(add(f, b)).unwrap();
        let listed = Move {
            id: move_id,
            source: e,
            destination: f,
            step: MoveStep::Bootstrap,
            adds: true,
            replaces: Some(b),
            clears: false,
        };
        assert_eq!(shard(&catalog).moving, Some(listed));
        let step = |change: fn(Uuid, u32, u64) -> Change| change(id, 1, move_id);
        catalog.apply(step(bootstrapped)).unwrap();
        let secondaries: BTreeSet<Uuid> = shard(&catalog).secondary_replicas().collect();
        assert_eq!(secondaries, BTreeSet::from([b, d, f]));
        // Named the Primary Replica meanwhile, b stays, and the Move ends with f out.
        let mut named = catalog.clone();
        let replace = Change::ReplacePrimaryReplica {
            id,
            shard: 1,
            node: b,
            primary_term: s.primary_term,
        };
        named.apply(replace).unwrap();
        let (term, s) = (s.primary_term, shard(&named));
        let placed = BTreeSet::from([b, d, e]);
        assert_eq!(
            (&s.placement, &s.moving, s.primary_replica, s.primary_term),
            (&placed, &None, Some(b), term + 1)
        );
        let late = in_sync(&named, f);
        refuses(&mut named, late, "holds no Secondary Replica");
        // In sync, f takes b's place, in the Placement and the In-sync set; the roles kept.
        catalog.apply(in_sync(&catalog, f)).unwrap();
        let s = shard(&catalog);
        let three = BTreeSet::from([d, e, f]);
        assert_eq!(
            (&s.placement, &s.in_sync, &s.moving),
            (&three, &three, &None)
        );
        assert_eq!(
            (s.primary_replica, s.primary_term),
            (Some(e), before.primary_term + 1)
        );

        // The source alone in sync: its copy is promoted, alone in the Placement, as each
        // Secondary Replica catching up may hold what the copy lacks.
        for node in [d, f] {
            let removed = Change::RemoveFromInSync {
                id,
                shard: 1,
                node,
                primary_term: s.primary_term,
            };
            catalog.apply(removed).unwrap();
        }
        let start = Change::StartMove {
            id,
            shard: 1,
            destination: b,
        };
        let move_id = catalog.apply(start).unwrap();
        let step = |change: fn(Uuid, u32, u64) -> Change| change(id, 1, move_id);
        catalog.apply(step(bootstrapped)).unwrap();
        catalog.apply(step(promoted)).unwrap();
        let s = shard(&catalog);
        let only = BTreeSet::from([b]);
        assert_eq!((&s.placement, &s.in_sync), (&only, &only));
        assert_eq!(s.primary_replica, Some(b));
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
        let reset = |shard, node| Change::ResetShard { id: a, shard, node };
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
        assert_eq!(
            RealFs.list(dir.path()).unwrap(),
            ["node-id", "raft-committed", "raft-log"],
            "no catalog file"
        );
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
        assert_eq!(
            names,
            ["node-id", "raft-committed", "raft-log", "raft-snapshot"]
        );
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

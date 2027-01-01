//! Golden fixtures of v0.0.2, the first release with clustering (clustering design section
//! 13.5): a representative value of each message one Node sends another and of each file it
//! leaves in its data directory, every variant of their enums included, as v0.0.2 encodes them,
//! in `tests/fixtures/v0.0.2`. Each test reads its files back and compares what it decodes with
//! the values below. A later release keeps the files unchanged, and these values as they are,
//! its new fields at their defaults: so it proves it still reads what a Node of v0.0.2 sends and
//! leaves behind. It adds a directory of its own for its own encodings: `tests/fixtures/v0.0.3`
//! holds what 0.0.3 adds, the change that raises the cluster level and a Catalog holding one.
//!
//! `THOTH_WRITE_FIXTURES=1 cargo test -p thoth-server --lib compat` wrote the files from the
//! values until v0.0.2 shipped, and `THOTH_WRITE_FIXTURES=0.0.3` wrote 0.0.3's until it shipped.
//! Both now fail, writing nothing: a released version's fixtures are frozen, and a new release
//! writes a directory of its own. `tests/fixtures/v0.0.4` holds what 0.0.4 adds, the Replication
//! work's encodings (replication design section 12), `THOTH_WRITE_FIXTURES=0.0.4` writing them
//! until 0.0.4 ships.
use crate::catalog::join::Joining;
use crate::catalog::*;
use crate::coordinator::ApiError;
use crate::file_copy::{Chunk, FileRequest, Offered};
use crate::groups::{GroupCall, GroupMessage, Imported, ProbeAnswer, Turn};
use crate::raft::{
    self, Applied, Join, JoinAnswer, Listed, Log, Message, NodeId, Promised, Seated, Types, Unseat,
};
use crate::shard_ops::{Clauses, ShardJob};
use crate::shard_service::{
    Call, ExportPart, Holding, RevisionFrame, SampleRows, ShardExported, ShardRequest,
    ShardResponse,
};
use ciborium::Value;
use openraft::raft::{
    AppendEntriesRequest, SnapshotResponse, StreamAppendError, StreamAppendResult,
    TransferLeaderError, TransferLeaderRequest, TransferLeaderResponse, VoteRequest, VoteResponse,
};
use openraft::type_config::alias::{
    EntryOf, LogIdOf, MembershipOf, SnapshotMetaOf, StoredMembershipOf, VoteOf,
};
use openraft::{EmptyNode, EntryPayload};
use serde::de::DeserializeOwned;
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, BTreeSet};
use std::ops::Bound;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;
use thoth_engine::fs::RealFs;
use thoth_engine::log::{Ack, Appended, Directory, PackInfo, ShardIdentity};
use thoth_engine::manifest::{
    CodebookInfo, DeferredRun, DeleteJobState, DeleteJobStatus, DerivedCheckpoints, DirectoryRoot,
    FinishedJob, Manifest, PendingJob, ProjectionChunk, ReplicaRole, ReplicaState, RetentionPin,
    RowsetInfo, SegmentIndex, SegmentInfo, TombstoneRun, TombstoneSet, VisibilityState,
    REPLICATION_POLICY_VERSION,
};
use thoth_engine::schema::{IndexState, Schema, SchemaIndex};
use thoth_engine::search::{
    AnalyzerConfig, ClauseLists, FieldBoost, Filter, FilterValue, Freshness, IndexDefinition,
    Number, Rescore, SearchTimings, TextQuery,
};
use thoth_format::{
    encode_payload, DocKey, EntryId, InlineVector, LogRecord, MembershipRecord, PayloadEncoding,
    Put, RecordBody, ReplicationCheckpoint,
};
use thoth_replication::freshness::ProbeId;
use thoth_replication::group::{Proposal, Types as GroupTypes};
use uuid::Uuid;

/// Where v0.0.2's fixtures are, under the crate.
const FIXTURES: &str = "tests/fixtures/v0.0.2";

/// Every file of [`FIXTURES`], each read by a test below but `directories/*`, which
/// thoth-engine's `tests/shard_copy.rs` reads, beside the history that makes them.
const FILES: [&str; 15] = [
    "MANIFEST-000012",
    "data/join",
    "data/node-id",
    "data/raft-log",
    "data/raft-snapshot",
    "definition-ids.cbor",
    "directories/ops.hex",
    "directories/pk.hex",
    "directories/vis.hex",
    "file-copy.cbor",
    "raft-answers.cbor",
    "raft-messages.cbor",
    "shard-requests.cbor",
    "shard-responses.cbor",
    "transport-refusal.cbor",
];

/// Where 0.0.3's own fixtures are, under the crate: the encodings it adds to v0.0.2's, by the
/// same rules. `THOTH_WRITE_FIXTURES=0.0.3 cargo test -p thoth-server --lib compat` wrote them
/// from the values below until 0.0.3 shipped: they are frozen as v0.0.2's are, and
/// [`writing_0_0_3`] refuses as [`writing`] does.
const FIXTURES_0_0_3: &str = "tests/fixtures/v0.0.3";

/// Every file of [`FIXTURES_0_0_3`], each read by a test below.
const FILES_0_0_3: [&str; 3] = ["api-errors.cbor", "data/raft-log", "data/raft-snapshot"];

/// Where 0.0.4's own fixtures are, under the crate: the encodings the Replication work adds to
/// 0.0.3's, by the same rules, each also written byte for byte as its file holds it.
/// `THOTH_WRITE_FIXTURES=0.0.4 cargo test -p thoth-server --lib compat` writes them from the
/// values below, and `THOTH_WRITE_FIXTURES=0.0.4 cargo test -p thoth-replication --lib 0_0_4`
/// thoth-replication's, until 0.0.4 ships: then [`writing_0_0_4`] refuses as [`writing_0_0_3`]
/// does, and so does `golden_0_0_4` there.
const FIXTURES_0_0_4: &str = "tests/fixtures/v0.0.4";

/// Every file of [`FIXTURES_0_0_4`], each read by a test below but `replicas/*` (a Replica's
/// selection record), `wal/*` (a Replication WAL segment and its index) and `shard-snapshot` (a Shard
/// snapshot's transfer), which thoth-replication's `0_0_4` tests read beside the values they
/// hold.
const FILES_0_0_4: [&str; 14] = [
    "MANIFEST-000007",
    "collection-asked.cbor",
    "data/raft-committed",
    "data/raft-log",
    "data/raft-snapshot",
    "group-answers.cbor",
    "group-messages.cbor",
    "promised.cbor",
    "replicas/shard-1",
    "shard-requests.cbor",
    "shard-responses.cbor",
    "shard-snapshot",
    "wal/00000000000000000001.index",
    "wal/00000000000000000001.segment",
];

fn dir() -> PathBuf {
    fixtures(FIXTURES)
}

fn fixtures(of: &str) -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR")).join(of)
}

/// Whether to write 0.0.3's fixtures rather than read them: never, since 0.0.3 is released.
fn writing_0_0_3() -> bool {
    let asked = std::env::var_os("THOTH_WRITE_FIXTURES").is_some_and(|v| v == "0.0.3");
    // 0.0.3 shipped (tag v0.0.3): a Node of it may run, so the files it reads back are frozen.
    assert!(
        !asked,
        "THOTH_WRITE_FIXTURES refused: {FIXTURES_0_0_3} holds 0.0.3's fixtures, released and \
         frozen; a new release adds a directory of its own (clustering design section 13.5)"
    );
    asked
}

/// Whether to write 0.0.4's fixtures rather than read them: asked, until 0.0.4 ships.
fn writing_0_0_4() -> bool {
    std::env::var_os("THOTH_WRITE_FIXTURES").is_some_and(|v| v == "0.0.4")
}

/// [`message_in`] of 0.0.4's fixtures, which `expected` encodes to byte for byte.
fn message_0_0_4<T: Serialize + DeserializeOwned>(name: &str, expected: &T) {
    let fixtures = fixtures(FIXTURES_0_0_4);
    message_in(&fixtures, writing_0_0_4(), name, expected);
    let bytes = std::fs::read(fixtures.join(name)).unwrap();
    assert!(bytes == cbor(expected), "{name}: not written the same");
}

/// [`file_in`] of 0.0.4's fixtures, which `expected` is saved as byte for byte.
fn file_0_0_4<T: Serialize + DeserializeOwned>(name: &str, expected: &T) {
    let fixtures = fixtures(FIXTURES_0_0_4);
    file_in(&fixtures, writing_0_0_4(), name, expected);
    let body = cbor(expected);
    let saved = [&crc32c::crc32c(&body).to_le_bytes()[..], &body].concat();
    let bytes = std::fs::read(fixtures.join("data").join(name)).unwrap();
    assert!(bytes == saved, "{name}: not written the same");
}

/// Whether to write the fixtures rather than read them: never, since v0.0.2 is released.
fn writing() -> bool {
    let asked = std::env::var_os("THOTH_WRITE_FIXTURES").is_some_and(|v| v == "1");
    // v0.0.2 shipped (tag v0.0.2): a Node of it may run, so the files it reads back are frozen.
    assert!(
        !asked,
        "THOTH_WRITE_FIXTURES refused: {FIXTURES} holds v0.0.2's fixtures, released and frozen; \
         a new release adds a directory of its own (clustering design section 13.5)"
    );
    asked
}

fn value(v: &impl Serialize) -> Value {
    Value::serialized(v).unwrap()
}

fn cbor(v: &impl Serialize) -> Vec<u8> {
    let mut out = Vec::new();
    ciborium::into_writer(v, &mut out).unwrap();
    out
}

/// Reads `name`, a message as a Node sends it, and checks it decodes to `expected`.
fn message<T: Serialize + DeserializeOwned>(name: &str, expected: &T) {
    message_in(&dir(), writing(), name, expected)
}

/// [`message`], of the fixtures in `fixtures`, written first when `write`.
fn message_in<T: Serialize + DeserializeOwned>(
    fixtures: &std::path::Path,
    write: bool,
    name: &str,
    expected: &T,
) {
    let path = fixtures.join(name);
    if write {
        std::fs::create_dir_all(fixtures).unwrap();
        std::fs::write(&path, cbor(expected)).unwrap();
    }
    let bytes = std::fs::read(&path).unwrap_or_else(|e| panic!("{name}: {e}"));
    let read: T = ciborium::from_reader(bytes.as_slice()).unwrap_or_else(|e| panic!("{name}: {e}"));
    assert_eq!(value(&read), value(expected), "{name}");
}

/// Reads `name`, a file of a data directory, through the Node's own read of it, and checks it
/// decodes to `expected`.
fn file<T: Serialize + DeserializeOwned>(name: &str, expected: &T) {
    file_in(&dir(), writing(), name, expected)
}

/// [`file`], of the fixtures in `fixtures`, written first when `write`.
fn file_in<T: Serialize + DeserializeOwned>(
    fixtures: &std::path::Path,
    write: bool,
    name: &str,
    expected: &T,
) {
    let data = fixtures.join("data");
    if write {
        std::fs::create_dir_all(&data).unwrap();
        raft::save(&RealFs, &data, (name, "fixture"), expected).unwrap();
    }
    let read: Option<T> =
        raft::load(&RealFs, &data, name).unwrap_or_else(|e| panic!("{name}: {e}"));
    let read = read.unwrap_or_else(|| panic!("{name}: missing"));
    assert_eq!(value(&read), value(expected), "{name}");
}

/// Adds a field no release knows to each map `path` reaches in `value`, by map key or array
/// index, `*` standing for every entry or item; how many it added to.
fn add_unknown(value: &mut Value, path: &[&str]) -> usize {
    match (path.split_first(), value) {
        (None, Value::Map(entries)) => {
            entries.push(("from_a_later_release".into(), Value::Integer(7.into())));
            1
        }
        (Some((&"*", rest)), Value::Map(entries)) => (entries.iter_mut())
            .map(|(_, v)| add_unknown(v, rest))
            .sum(),
        (Some((&"*", rest)), Value::Array(items)) => {
            items.iter_mut().map(|v| add_unknown(v, rest)).sum()
        }
        (Some((key, rest)), Value::Map(entries)) => (entries.iter_mut())
            .filter(|(k, _)| k.as_text() == Some(*key))
            .map(|(_, v)| add_unknown(v, rest))
            .sum(),
        (Some((key, rest)), Value::Array(items)) => (key.parse::<usize>().ok())
            .and_then(|i| items.get_mut(i))
            .map_or(0, |v| add_unknown(v, rest)),
        _ => 0,
    }
}

/// Checks that `message`, sent by a later release with a field this one does not know in each
/// map `paths` reach, each `/`-separated, decodes here to what it carries.
fn tolerates<T: Serialize + DeserializeOwned>(what: &str, message: &T, paths: &[&str]) {
    let mut later = value(message);
    for path in paths {
        let steps: Vec<&str> = path.split('/').filter(|s| !s.is_empty()).collect();
        assert!(
            add_unknown(&mut later, &steps) > 0,
            "{what}: no map at `{path}`"
        );
    }
    let read: T =
        ciborium::from_reader(cbor(&later).as_slice()).unwrap_or_else(|e| panic!("{what}: {e}"));
    assert_eq!(value(&read), value(message), "{what}");
}

// What the fixtures hold.

/// A Node's id, a UUIDv7 as every Node's.
fn node(n: u128) -> Uuid {
    Uuid::from_u128(0x0193_1a2b_3c4d_7e5f_8a6b_7c8d_9e0f_1a00 + n)
}

fn id(n: u128) -> NodeId {
    node(n).as_u128()
}

fn collection_id(n: u128) -> Uuid {
    Uuid::from_u128(0x0193_1a2b_3c4d_7e5f_8a6b_7c8d_9e0f_2b00 + n)
}

fn addr(n: u8) -> NodeAddr {
    NodeAddr {
        api: Some(([10, 0, 0, n], 8080).into()),
        api_address: Some(format!("thoth-{n}.thoth:8080")),
        cluster: Some(format!("thoth-{n}.thoth:8082")),
        release: Some("0.0.2".into()),
    }
}

fn log_id(term: u64, index: u64) -> LogIdOf<Types> {
    LogIdOf::<Types>::new(VoteOf::<Types>::new_committed(term, id(1)).leader_id, index)
}

/// Nodes 1 and 2 vote, then 1, 2 and 3 (a joint membership); Node 4 does not.
fn membership() -> MembershipOf<Types> {
    let configs = vec![
        BTreeSet::from([id(1), id(2)]),
        BTreeSet::from([id(1), id(2), id(3)]),
    ];
    let nodes = BTreeMap::from([1, 2, 3, 4].map(|n| (id(n), addr(n as u8))));
    MembershipOf::<Types>::new(configs, nodes).unwrap()
}

fn analyzer() -> AnalyzerConfig {
    AnalyzerConfig {
        lowercase: false,
        stop_words: BTreeSet::from(["the".to_string()]),
        stemmer: None,
    }
}

/// A field of each kind: text (the default analyzer and another), filter, vector by each
/// metric, multi-vector, and stored only.
fn fields() -> BTreeMap<String, FieldDecl> {
    let vector = |dims, metric| FieldDecl {
        vector: Some(VectorDecl { dims, metric }),
        ..Default::default()
    };
    BTreeMap::from([
        (
            "title".to_string(),
            FieldDecl {
                text: Some(AnalyzerConfig::default()),
                filter: true,
                ..Default::default()
            },
        ),
        (
            "body".to_string(),
            FieldDecl {
                text: Some(analyzer()),
                ..Default::default()
            },
        ),
        (
            "year".to_string(),
            FieldDecl {
                filter: true,
                ..Default::default()
            },
        ),
        ("embedding".to_string(), vector(4, Metric::Cosine)),
        ("image".to_string(), vector(2, Metric::L2)),
        ("sparse".to_string(), vector(3, Metric::InnerProduct)),
        (
            "tokens".to_string(),
            FieldDecl {
                multi_vector: Some(MultiVectorDecl {
                    dims: 2,
                    metric: Metric::InnerProduct,
                    max_vectors: 8,
                }),
                ..Default::default()
            },
        ),
        ("raw".to_string(), FieldDecl::default()),
    ])
}

/// Its Shards: placed with no Move, and moving at each step, the last reset once.
fn shards() -> Vec<ShardRange> {
    let mut shards = shard_ranges(4);
    for (shard, step) in shards.iter_mut().zip([
        None,
        Some(MoveStep::Bootstrap),
        Some(MoveStep::CatchUp),
        Some(MoveStep::HandedOver),
    ]) {
        shard.place(node(1));
        shard.primary_term = 3;
        if let Some(step) = step {
            shard.placement.insert(node(2));
            shard.moving = Some(Move {
                id: 30 + u64::from(shard.shard_id),
                source: node(1),
                destination: node(2),
                step,
            });
        }
    }
    shards[0].reset = Some(29);
    shards
}

fn collection() -> Collection {
    let fields = fields();
    let mut field_ids: BTreeMap<String, u16> = fields.keys().cloned().zip(0..).collect();
    field_ids.insert("subtitle".into(), field_ids.len() as u16);
    let active: Vec<IndexDefinition> = (fields.iter())
        .flat_map(|(name, decl)| decl.definitions(field_ids[name]))
        .collect();
    Collection {
        tenant_id: 1,
        name: "articles".into(),
        id: collection_id(1),
        state: CollectionState::Active,
        shards: shards(),
        fields,
        dropped_fields: BTreeSet::from(["subtitle".to_string()]),
        field_ids: Some(field_ids),
        active,
        reported: BTreeMap::from([(node(2), BTreeSet::from([11, 12]))]),
        codebooks: BTreeMap::from([(
            21,
            CodebookVersion {
                version: 2,
                hash: [7; 32],
                bytes: 4096,
                node: node(1),
            },
        )]),
        version: 38,
        data_replicas: 1,
        search_replicas: None,
        activation_replicas: None,
    }
}

/// A Collection of before the Catalog held its field dictionary, being dropped.
fn dropping() -> Collection {
    let mut shards = shard_ranges(1);
    shards[0].place(node(3));
    Collection {
        tenant_id: 2,
        name: "notes".into(),
        id: collection_id(2),
        state: CollectionState::Dropping,
        shards,
        fields: BTreeMap::new(),
        dropped_fields: BTreeSet::new(),
        field_ids: None,
        active: Vec::new(),
        reported: BTreeMap::new(),
        codebooks: BTreeMap::new(),
        version: 39,
        data_replicas: 1,
        search_replicas: None,
        activation_replicas: None,
    }
}

fn catalog() -> Catalog {
    let record = |n: u8, state, voter, joined| NodeRecord {
        addr: addr(n),
        state,
        voter,
        joined,
    };
    Catalog {
        version: 40,
        nodes: BTreeMap::from([
            (node(1), record(1, NodeState::Active, true, 0)),
            (node(2), record(2, NodeState::Active, true, 5)),
            (node(3), record(3, NodeState::Draining, true, 6)),
            (node(4), record(4, NodeState::Active, false, 7)),
        ]),
        voter_count: 3,
        removed: BTreeSet::from([node(5)]),
        moves_between: BTreeSet::from([["0.0.2".into(), "0.0.3".into()]]),
        // v0.0.2 holds no cluster level.
        level: None,
        replication_heartbeat_ms: None,
        heartbeats_in_use: BTreeMap::new(),
        collections: vec![collection(), dropping()],
    }
}

fn applied() -> Applied {
    Applied {
        last: Some(log_id(3, 41)),
        membership: StoredMembershipOf::<Types>::new(Some(log_id(3, 11)), membership()),
        catalog: Arc::new(catalog()),
    }
}

/// Every Catalog change.
fn changes() -> Vec<Change> {
    let (id, n2) = (collection_id(1), node(2));
    vec![
        Change::Create {
            collection: collection(),
            max_collections: 100,
        },
        Change::Alter {
            id,
            read: None,
            fields: fields(),
            dropped_fields: BTreeSet::from(["subtitle".to_string()]),
        },
        Change::Drop(id),
        Change::Remove(id),
        Change::Dropped { id, node: n2 },
        Change::FieldDictionary {
            id,
            names: vec!["title".into(), "body".into()],
        },
        Change::VoterCount(5),
        Change::Drain {
            node: n2,
            draining: true,
        },
        Change::IndexesActive {
            id,
            node: n2,
            definitions: BTreeSet::from([11, 12]),
        },
        Change::StartMove {
            id,
            shard: 2,
            destination: n2,
            source: None,
        },
        Change::Codebook {
            id,
            definition: 21,
            codebook: CodebookVersion {
                version: 3,
                hash: [9; 32],
                bytes: 8192,
                node: n2,
            },
        },
        Change::MoveBootstrapped {
            id,
            shard: 2,
            move_id: 32,
        },
        Change::MoveHandedOver {
            id,
            shard: 2,
            move_id: 32,
        },
        Change::MoveRetired {
            id,
            shard: 2,
            move_id: 32,
        },
        Change::AbortMove {
            id,
            shard: 3,
            move_id: 33,
        },
        Change::PromoteMove {
            id,
            shard: 3,
            move_id: 33,
        },
        Change::ResetShard {
            id,
            shard: 1,
            read: None,
            node: n2,
        },
        Change::AllowMovesBetween {
            releases: ["0.0.2".into(), "0.0.3".into()],
        },
    ]
}

/// The Catalog changes 0.0.3 adds to v0.0.2's.
fn changes_0_0_3() -> Vec<Change> {
    vec![Change::RaiseLevel {
        level: Level(0, 0, 3),
    }]
}

/// The Catalog changes 0.0.4 adds to 0.0.3's: a create of a Collection of three Data Replicas
/// and a Search-only Replica per Shard, which its new fields encode, then each new variant.
fn changes_0_0_4() -> Vec<Change> {
    let (id, n4) = (collection_id(3), node(4));
    vec![
        Change::Create {
            collection: Collection {
                shards: shard_ranges(2),
                ..replicated()
            },
            max_collections: 100,
        },
        Change::SearchOnlyLost {
            id,
            shard: 1,
            node: n4,
            replica: search_only(1),
        },
        Change::SearchOnlyRemoved {
            id,
            shard: 2,
            node: n4,
            replica: search_only(2),
        },
        Change::ReplicationHeartbeat { ms: 2_000 },
        Change::HeartbeatInUse {
            node: node(2),
            timing: Timing {
                heartbeat_ms: 1_000,
                election_ms: 2_000,
            },
        },
        Change::ReplaceDataReplica {
            id,
            shard: 2,
            node: node(3),
            supersedes: None,
        },
        Change::ReplacementEmpty {
            id,
            shard: 2,
            node: n4,
        },
        Change::DataReplicaReplaced {
            id,
            shard: 2,
            node: node(3),
            by: n4,
        },
        Change::ShardIndexesActive {
            id,
            shard: 1,
            replica: node(1),
            generation: 2,
            primary_term: Some(7),
            definitions: BTreeSet::from([11, 12]),
        },
        Change::ShardIndexesActive {
            id,
            shard: 1,
            replica: search_only(1),
            generation: 0,
            primary_term: None,
            definitions: BTreeSet::new(),
        },
        // A replicated Shard's Move, which names its source, and a Search-only Replica placed
        // anew (thoth-ng-5eyq.26.7).
        Change::StartMove {
            id,
            shard: 1,
            destination: node(5),
            source: Some(node(3)),
        },
        Change::SearchOnlyPlaced { id, shard: 2 },
        // A Data Replica whose state is lost, rebuilt as a new member (thoth-ng-5eyq.26.8).
        Change::DataReplicaLost {
            id,
            shard: 1,
            node: node(2),
        },
        // A Replication group started anew, from a survivor and from nothing, and one more of its
        // Data Replicas placed (thoth-ng-5eyq.26.10).
        Change::GroupStartedAnew {
            id,
            shard: 1,
            read: 41,
            shard_incarnation: 1,
            from: StartedFrom::Survivor { node: node(3) },
        },
        Change::GroupStartedAnew {
            id,
            shard: 2,
            read: 42,
            shard_incarnation: 3,
            from: StartedFrom::Nothing { node: n4 },
        },
        Change::DataReplicaPlaced {
            id,
            shard: 1,
            node: node(5),
        },
        Change::GroupStarted {
            id,
            shard: 2,
            node: n4,
            shard_incarnation: 3,
        },
        // An alter that names the version of the Collection it was made from (thoth-ng-5eyq.105).
        Change::Alter {
            id,
            read: Some(43),
            fields: fields(),
            dropped_fields: BTreeSet::from(["subtitle".to_string()]),
        },
        // And a reset of a Shard of one Replica (thoth-ng-5eyq.106).
        Change::ResetShard {
            id: collection_id(1),
            shard: 1,
            read: Some(3),
            node: n4,
        },
    ]
}

/// The Replica incarnation of the Search-only Replica of Shard `shard` of [`replicated`].
fn search_only(shard: u32) -> Uuid {
    incarnation(collection_id(3), shard, node(4), 41)
}

/// A Collection of three Data Replicas per Shard, on Nodes 1 to 3, and a Search-only Replica on
/// Node 4, placed as its create's apply places them.
fn replicated() -> Collection {
    let mut shards = shard_ranges(2);
    for shard in &mut shards {
        shard.data_replicas = BTreeSet::from([node(1), node(2), node(3)]);
        let search_only = BTreeMap::from([(node(4), search_only(shard.shard_id))]);
        shard.placement = (shard.data_replicas.iter().chain(search_only.keys()))
            .copied()
            .collect();
        shard.search_only_replicas = search_only;
    }
    Collection {
        tenant_id: 1,
        name: "replicated".into(),
        id: collection_id(3),
        state: CollectionState::Active,
        shards,
        fields: fields(),
        dropped_fields: BTreeSet::new(),
        field_ids: Some(fields().keys().cloned().zip(0..).collect()),
        active: Vec::new(),
        reported: BTreeMap::new(),
        codebooks: BTreeMap::new(),
        version: 41,
        data_replicas: 3,
        search_replicas: Some(4),
        activation_replicas: None,
    }
}

/// Never called: it compiles only while it names every `Change`. A new variant fails to compile
/// here: add a value of it to the changes of the release that adds it ([`changes_0_0_4`] for
/// 0.0.4's, [`changes_0_0_3`] being frozen), then name it below that release's line.
#[allow(dead_code)]
fn every_change_has_a_fixture(change: &Change) {
    match change {
        // In [`changes`], v0.0.2's, frozen.
        Change::Create { .. }
        | Change::Alter { .. }
        | Change::Drop(_)
        | Change::Remove(_)
        | Change::Dropped { .. }
        | Change::FieldDictionary { .. }
        | Change::VoterCount(_)
        | Change::Drain { .. }
        | Change::IndexesActive { .. }
        | Change::StartMove { .. }
        | Change::Codebook { .. }
        | Change::MoveBootstrapped { .. }
        | Change::MoveHandedOver { .. }
        | Change::MoveRetired { .. }
        | Change::AbortMove { .. }
        | Change::PromoteMove { .. }
        | Change::ResetShard { .. }
        | Change::AllowMovesBetween { .. } => {}
        // In [`changes_0_0_3`].
        Change::RaiseLevel { .. } => {}
        // In [`changes_0_0_4`].
        Change::SearchOnlyLost { .. }
        | Change::SearchOnlyRemoved { .. }
        | Change::ReplicationHeartbeat { .. }
        | Change::HeartbeatInUse { .. }
        | Change::ReplaceDataReplica { .. }
        | Change::ReplacementEmpty { .. }
        | Change::DataReplicaReplaced { .. }
        | Change::ShardIndexesActive { .. }
        | Change::SearchOnlyPlaced { .. }
        | Change::DataReplicaLost { .. }
        | Change::GroupStartedAnew { .. }
        | Change::GroupStarted { .. }
        | Change::DataReplicaPlaced { .. } => {}
    }
}

/// A `raft-log` holding each of [`changes_0_0_3`].
fn log_0_0_3() -> Log {
    let entry = |(i, change)| EntryOf::<Types> {
        log_id: log_id(4, 60 + i as u64),
        payload: EntryPayload::Normal(change),
    };
    Log {
        vote: Some(VoteOf::<Types>::new_committed(4, id(1))),
        purged: Some(log_id(3, 59)),
        entries: (changes_0_0_3().into_iter().enumerate())
            .map(entry)
            .map(|e| (e.log_id.index(), e))
            .collect(),
        committed: None,
    }
}

/// [`applied`] once every Node runs 0.0.3 and the Leader raised the cluster level.
fn applied_0_0_3() -> Applied {
    let mut catalog = catalog();
    for node in catalog.nodes.values_mut() {
        node.addr.release = Some("0.0.3".into());
    }
    catalog.level = Some(Level(0, 0, 3));
    Applied {
        catalog: Arc::new(catalog),
        ..applied()
    }
}

/// A `raft-log` holding each of [`changes_0_0_4`].
fn log_0_0_4() -> Log {
    let entry = |(i, change)| EntryOf::<Types> {
        log_id: log_id(5, 70 + i as u64),
        payload: EntryPayload::Normal(change),
    };
    Log {
        vote: Some(VoteOf::<Types>::new_committed(5, id(1))),
        purged: Some(log_id(4, 69)),
        entries: (changes_0_0_4().into_iter().enumerate())
            .map(entry)
            .map(|e| (e.log_id.index(), e))
            .collect(),
        committed: Some(log_id(5, 70)),
    }
}

/// [`applied_0_0_3`] once every Node runs 0.0.4: the cluster level raised, the Replication
/// groups' heartbeat recorded, the timing two Nodes run, the second's rolling out a change, and
/// [`replicated`] created, its second Shard replacing its Data Replica on Node 3, which drains,
/// by Node 4, whose Search-only Replica it no longer places; one whose Shard reports a definition
/// pending; and one whose Shards' groups started anew, from a survivor and from nothing.
fn applied_0_0_4() -> Applied {
    let mut catalog = (*applied_0_0_3().catalog).clone();
    for node in catalog.nodes.values_mut() {
        node.addr.release = Some("0.0.4".into());
    }
    catalog.level = Some(Level::HEARTBEAT);
    catalog.replication_heartbeat_ms = Some(1_000);
    let rolling = Timing {
        heartbeat_ms: 1_000,
        election_ms: 2_000,
    };
    catalog.heartbeats_in_use = BTreeMap::from([(node(1), Timing::of(1_000)), (node(2), rolling)]);
    let mut c = replicated();
    let s = &mut c.shards[1];
    s.search_only_replicas.clear();
    s.placement.remove(&node(4));
    s.replacements = BTreeMap::from([(node(3), node(4))]);
    catalog.collections.push(c);
    // Beside it, one whose first Shard's Replicas report a definition pending, three of them to
    // activate it (thoth-ng-5eyq.26.11): its Primary Replica at Raft term 7, and its Search-only
    // Replica.
    let mut activating = replicated();
    (activating.name, activating.id) = ("activating".into(), collection_id(4));
    activating.activation_replicas = Some(3);
    let s = &mut activating.shards[0];
    s.indexed = BTreeMap::from([
        (node(1), (2, BTreeSet::from([11]))),
        (search_only(1), (0, BTreeSet::new())),
    ]);
    s.reported_primary = Some((7, node(1)));
    catalog.collections.push(activating);
    let mut anew = replicated();
    (anew.name, anew.id) = ("anew".into(), collection_id(5));
    for (s, from) in anew.shards.iter_mut().zip([
        StartedFrom::Survivor { node: node(3) },
        StartedFrom::Nothing { node: node(3) },
    ]) {
        s.data_replicas = BTreeSet::from([node(3)]);
        s.search_only_replicas.clear();
        (s.shard_incarnation, s.started_from) = (2, Some(from));
        s.placement = BTreeSet::from([node(3)]);
    }
    (anew.shards[1].placement, anew.shards[1].reset) = (BTreeSet::new(), Some(43));
    anew.shards[1].replacements = BTreeMap::from([(node(3), node(3))]);
    catalog.collections.push(anew);
    Applied {
        catalog: Arc::new(catalog),
        ..applied()
    }
}

/// A Replication WAL entry's log id: its Primary term, the Raft term, and its index.
fn group_log_id(term: u64, index: u64) -> LogIdOf<GroupTypes> {
    LogIdOf::<GroupTypes>::new_term_index(term, index)
}

/// Shard 1 of [`replicated`].
fn group_shard() -> ShardIdentity {
    ShardIdentity {
        tenant_id: 1,
        collection_id: collection_id(3).as_u128(),
        shard_id: 1,
    }
}

/// The Membership of its Replication group: the Data Replicas of Nodes 1 to 3 vote; the
/// Search-only Replica, by its Replica incarnation, does not.
fn group_membership() -> MembershipOf<GroupTypes> {
    let voters = BTreeSet::from([id(1), id(2), id(3)]);
    let nodes: BTreeMap<u128, EmptyNode> = (voters.iter().copied())
        .chain([search_only(1).as_u128()])
        .map(|n| (n, EmptyNode {}))
        .collect();
    MembershipOf::<GroupTypes>::new(vec![voters], nodes).unwrap()
}

/// A Batch as its Primary Replica proposes it: its mutation frames at Seq 0.
fn proposal() -> Proposal {
    let delete = RecordBody::DeleteById {
        pk: b"doc-1".to_vec(),
    };
    Proposal {
        op_id: b"op-2".to_vec(),
        frames: [frame(0, put()), frame(0, delete)].concat(),
        proposed_at_ms: 1_700_000_000_000,
        op_id_retention_ms: 3_600_000,
        held: Default::default(),
    }
}

/// A Replication WAL entry of each kind, from index 100.
fn group_entries() -> Vec<EntryOf<GroupTypes>> {
    let payloads = [
        EntryPayload::Blank,
        EntryPayload::Membership(group_membership()),
        EntryPayload::Normal(proposal()),
    ];
    let entry = |(i, payload)| EntryOf::<GroupTypes> {
        log_id: group_log_id(4, 100 + i as u64),
        payload,
    };
    payloads.into_iter().enumerate().map(entry).collect()
}

/// Every message of a Replication group, as one Node sends another.
fn group_messages() -> Vec<GroupCall> {
    let vote = VoteOf::<GroupTypes>::new_committed(4, id(1));
    let ask = || {
        let candidate = VoteOf::<GroupTypes>::new(5, id(2));
        VoteRequest::new(candidate, Some(group_log_id(4, 102)))
    };
    let messages = vec![
        GroupMessage::Append(AppendEntriesRequest {
            vote,
            prev_log_id: Some(group_log_id(4, 99)),
            entries: group_entries(),
            leader_commit: Some(group_log_id(4, 101)),
        }),
        GroupMessage::Vote(ask()),
        GroupMessage::PreVote(ask()),
        GroupMessage::TransferLeader(TransferLeaderRequest::new(
            vote,
            id(2),
            Some(group_log_id(4, 102)),
        )),
        // Whether a Replica's Node takes a Shard snapshot now (thoth-ng-5eyq.126), answered with
        // `turn`.
        GroupMessage::TakesSnapshot { transfer: 77, vote },
        GroupMessage::SnapshotChunk {
            transfer: 77,
            n: 3,
            records: Value::Bytes(vec![1, 2, 3]),
            vote,
        },
        GroupMessage::SnapshotEnd { transfer: 77, vote },
        GroupMessage::Membership,
        GroupMessage::Probe {
            id: ProbeId {
                start: 0x0123_4567_89ab_cdef,
                n: 9,
            },
            ready: None,
        },
        // A probe carrying its Replica's readiness (thoth-ng-5eyq.26.3).
        GroupMessage::Probe {
            id: ProbeId {
                start: 0x0123_4567_89ab_cdef,
                n: 10,
            },
            ready: Some((node(2), ready())),
        },
        // Whether a Data Replica takes the role as its Primary Replica's Node stops
        // (thoth-ng-5eyq.26.14), answered with `takes_role`.
        GroupMessage::TakesRole,
    ];
    let call = |message, shard_incarnation| GroupCall::ShardGroup {
        shard: group_shard(),
        to: id(2),
        message,
        shard_incarnation,
    };
    // Each under the first Shard incarnation, which is not written; the last under a later one
    // (thoth-ng-5eyq.26.10).
    let first = messages.into_iter().map(|m| call(m, 0));
    first.chain([call(GroupMessage::Membership, 3)]).collect()
}

/// The answers to a Replication group's messages, each as `Result<_, String>`, its refusal `Err`.
#[derive(Serialize, Deserialize)]
struct GroupAnswers {
    append: Vec<Result<StreamAppendResult<GroupTypes>, String>>,
    vote: Result<VoteResponse<GroupTypes>, String>,
    transfer_leader: Vec<Result<TransferLeaderResponse<GroupTypes>, String>>,
    turn: Vec<Result<Turn, String>>,
    /// Taken, refused by the receiving Replica's import, and not taken there.
    chunk: Vec<Result<Imported<()>, String>>,
    /// Installed, and refused by the import.
    end: Vec<Result<Imported<SnapshotResponse<GroupTypes>>, String>>,
    takes_role: Result<(), String>,
    membership: Result<Vec<NodeId>, String>,
    probe: Vec<Result<ProbeAnswer, String>>,
}

fn group_answers() -> GroupAnswers {
    let vote = VoteOf::<GroupTypes>::new_committed(4, id(1));
    let higher = VoteOf::<GroupTypes>::new(5, id(2));
    GroupAnswers {
        append: vec![
            Ok(Ok(Some(group_log_id(4, 102)))),
            Ok(Err(StreamAppendError::Conflict(group_log_id(4, 99)))),
            Ok(Err(StreamAppendError::HigherVote(higher))),
            Err("no running Replica of the Shard on this Node".into()),
        ],
        vote: Ok(VoteResponse::new(vote, Some(group_log_id(4, 102)), false)),
        transfer_leader: vec![
            Ok(Ok(())),
            Ok(Err(TransferLeaderError::VoteChanged {
                expected: vote,
                actual: higher,
            })),
            Ok(Err(TransferLeaderError::LogNotFlushed {
                expected: Some(group_log_id(4, 102)),
                actual: None,
            })),
        ],
        turn: vec![
            Ok(Turn::Yours),
            Ok(Turn::Wait {
                ahead: 3,
                again_ms: 350,
            }),
            Err("the receiving Replica stopped".into()),
        ],
        chunk: vec![
            Ok(Ok(())),
            Ok(Err("chunk 3: a record fails its checksum".into())),
            Err("transfer 77, not begun here".into()),
        ],
        end: vec![
            Ok(Ok(SnapshotResponse::new(vote))),
            Ok(Err("its import: no room".into())),
        ],
        takes_role: Err("Node 2 is leaving: it takes no hand-over".into()),
        membership: Ok(vec![id(1), id(2), id(3), search_only(1).as_u128()]),
        probe: vec![
            Ok(ProbeAnswer::Confirmed {
                id: ProbeId {
                    start: 0x0123_4567_89ab_cdef,
                    n: 9,
                },
                term: 4,
                index: 102,
                hints: Vec::new(),
            }),
            Ok(ProbeAnswer::Refused {
                primary: Some(id(1)),
                hints: Vec::new(),
            }),
            Ok(ProbeAnswer::Refused {
                primary: None,
                hints: Vec::new(),
            }),
            // An answer bringing the hints its Node holds (thoth-ng-5eyq.26.3).
            Ok(ProbeAnswer::Confirmed {
                id: ProbeId {
                    start: 0x0123_4567_89ab_cdef,
                    n: 10,
                },
                term: 4,
                index: 103,
                hints: hints(),
            }),
            // A refusal bringing them too, as a Primary Replica that lost its majority answers.
            Ok(ProbeAnswer::Refused {
                primary: None,
                hints: hints(),
            }),
        ],
    }
}

/// A Replica's readiness, as a probe carries it (thoth-ng-5eyq.26.3): building a text
/// definition, holding a Codebook of a vector one.
fn ready() -> crate::groups::Ready {
    crate::groups::Ready {
        generation: 1,
        applied: 1_042,
        covered: 1_017,
        confirmed: Some(1_250),
        building: vec![0x0102_0304_0506_0708],
        codebooks: vec![(0x1112_1314_1516_1718, 3)],
    }
}

/// The readiness hints of a Shard's Replicas, as a probe's or a search's answer carries them:
/// one Replica's as [`ready`] has it, another's holding no Confirmation and building nothing.
fn hints() -> Vec<crate::groups::Hint> {
    let unconfirmed = crate::groups::Ready {
        generation: 0,
        applied: 0,
        covered: 0,
        confirmed: None,
        building: Vec::new(),
        codebooks: Vec::new(),
    };
    vec![(node(1), 320, ready()), (node(3), 1_900, unconfirmed)]
}

/// The shard ops of a search through replicated Shards, the first allowed to answer stale.
fn shard_requests_0_0_4() -> Vec<Call<ShardRequest>> {
    let replicated = |n| ShardIdentity {
        shard_id: n,
        ..group_shard()
    };
    let requests = vec![
        ShardRequest::Search {
            shards: vec![replicated(1), replicated(2), shard(1)],
            primary_terms: vec![0, 0, 3],
            clauses: clauses(),
            rerank: true,
            stale: vec![true, false, false],
            hints: Vec::new(),
        },
        ShardRequest::SearchRandom {
            shards: vec![(replicated(1), 42)],
            primary_terms: vec![0],
            top_k: 10,
            stale: vec![true],
            hints: Vec::new(),
        },
        // Asking the readiness hints of a replicated Shard the caller holds no Replica of
        // (thoth-ng-5eyq.26.3).
        ShardRequest::Search {
            shards: vec![replicated(1), replicated(2), shard(1)],
            primary_terms: vec![0, 0, 3],
            clauses: clauses(),
            rerank: true,
            stale: Vec::new(),
            hints: vec![false, true, false],
        },
        ShardRequest::SearchRandom {
            shards: vec![(replicated(1), 42)],
            primary_terms: vec![0],
            top_k: 10,
            stale: vec![true],
            hints: vec![true],
        },
        // What a Node holds of a Shard whose group is to start anew (thoth-ng-5eyq.26.10).
        ShardRequest::ReplicaHeld {
            shard: replicated(1),
            read: 41,
        },
    ];
    requests.into_iter().map(Call::ShardOp).collect()
}

/// A search's answer through replicated Shards, the first fresh, the second stale, the third
/// refused; and the refusals 0.0.4 adds.
fn shard_responses_0_0_4() -> Vec<Result<ShardResponse, ApiError>> {
    let Ok(ShardResponse::Search { lists, .. }) = shard_responses().swap_remove(3) else {
        panic!("v0.0.2's search answer")
    };
    let Ok(lists) = lists.into_iter().next().unwrap() else {
        panic!("its first Shard's lists")
    };
    let not_eligible = ApiError::NotEligible {
        shard: group_shard(),
        from: node(4),
        why: "it holds no Confirmation within the Freshness bound that its view covers".into(),
    };
    let not_primary = |leader, unproposed| ApiError::NotPrimaryReplica {
        shard: group_shard(),
        from: node(2),
        leader,
        term: 4,
        unproposed,
    };
    vec![
        Ok(ShardResponse::Search {
            lists: vec![
                Ok(lists.clone()),
                Ok(lists.clone()),
                Err(not_eligible.clone()),
            ],
            confirmed: vec![Some(1_250), Some(61_000), None],
            failover: vec![false, true, false],
            hints: Vec::new(),
        }),
        Err(not_primary(Some(node(1)), false)),
        Err(not_primary(None, false)),
        Err(not_eligible),
        // With the readiness hints of the second Shard's Replicas, which the call asked for
        // (thoth-ng-5eyq.26.3).
        Ok(ShardResponse::Search {
            lists: vec![Ok(lists.clone()), Ok(lists)],
            confirmed: vec![Some(1_250), Some(800)],
            failover: Vec::new(),
            hints: vec![Vec::new(), hints()],
        }),
        // A write's, which says that it was not proposed (thoth-ng-5eyq.129).
        Err(not_primary(Some(node(1)), true)),
    ]
    .into_iter()
    .chain(holdings())
    .collect()
}

/// What a Node answers it holds of a replicated Shard (thoth-ng-5eyq.26.10).
fn holdings() -> impl Iterator<Item = Result<ShardResponse, ApiError>> {
    let held = [
        Holding::Nothing {},
        Holding::Lost {
            why: "its Replication WAL is missing".into(),
        },
        Holding::NotOpen {
            why: "it opens still".into(),
        },
        Holding::State {
            shard_incarnation: 1,
            last: (1 << 40, 102),
            data_replicas: vec![[node(1), node(2)].into(), [node(2), node(3)].into()],
            applied: Some(300),
            leads: Some(true),
            halted: None,
        },
        Holding::State {
            shard_incarnation: 0,
            last: (4, 102),
            data_replicas: vec![[node(1), node(2), node(3)].into()],
            applied: None,
            leads: None,
            halted: Some("entry T4-102: refused".into()),
        },
    ];
    held.into_iter().map(|held| {
        Ok(ShardResponse::ReplicaHeld {
            node: node(2),
            held,
        })
    })
}

/// The Replication checkpoint [`manifest_0_0_4`] holds: its Membership is [`group_membership`],
/// as the Replication group encodes it.
fn checkpoint_0_0_4() -> ReplicationCheckpoint {
    let mut encoded = Vec::new();
    ciborium::into_writer(&group_membership(), &mut encoded).unwrap();
    ReplicationCheckpoint {
        shard_incarnation: 0,
        entry: Some(EntryId {
            primary_term: 4,
            index: 102,
        }),
        seq: 40,
        logical_time_ms: 1_700_000_000_000,
        op_ids_expired_through_ms: Some(1_699_996_400_000),
        policy_version: REPLICATION_POLICY_VERSION,
        membership: Some(MembershipRecord {
            entry: EntryId {
                primary_term: 4,
                index: 101,
            },
            encoded,
        }),
    }
}

/// Every file [`manifest_0_0_4`] names, one of each kind at least, in the order that is part of
/// its encoding (`Manifest::files`), each with its length and CRC32C there; a Pack's block
/// directory without, as of a Pack adopted at an open.
const SUMS_0_0_4: [(&str, Option<(u64, u32)>); 11] = [
    ("docs/segments/doc-000003.pack", Some((65_536, 0x0102_0304))),
    ("docs/segments/doc-000003.dir", None),
    (
        "derived/projections/f00000-00000000000000000001-00000000000000000040-g000001.col",
        Some((300, 0x1112_1314)),
    ),
    (
        "derived/projections/f00001-00000000000000000001-00000000000000000040-g000001.col",
        Some((301, 0x2122_2324)),
    ),
    (
        "derived/rowsets/rowset-000005.map",
        Some((302, 0x3132_3334)),
    ),
    (
        "indexes/s000006-d000021-ivf-v000002.lists",
        Some((1 << 33, 0x4142_4344)),
    ),
    ("indexes/cb-d000021-v000002.cbk", Some((303, 0x5152_5354))),
    ("visibility/run-000001.tsr", Some((304, 0x6162_6364))),
    ("visibility/run-000002.tsr", Some((305, 0x7172_7374))),
    ("visibility/run-000003.tsr", Some((306, 0x8182_8384))),
    ("visibility/run-000004.tsr", Some((307, 0))),
];

/// [`manifest`] of a Shard with a Replication group, as a Replica publishes it: marked so, with
/// its Replication checkpoint, a Shard snapshot's retention pin held, its Codebook not lost, and
/// its files' lengths and CRC32Cs ([`SUMS_0_0_4`]).
fn manifest_0_0_4() -> Manifest {
    let identity = group_shard();
    let mut m = manifest();
    m.manifest_id = 7;
    (m.tenant_id, m.collection_id, m.shard_id) = (
        identity.tenant_id,
        identity.collection_id,
        identity.shard_id,
    );
    m.pk_root.keyspace = identity.keyspace_name("pk");
    m.ops_root.keyspace = identity.keyspace_name("ops");
    m.retention_pins[0].holder = "shard-snapshot-3".into();
    m.retention_pins[0].manifest_id = 7;
    m.replica = ReplicaState::default();
    m.replicated = true;
    m.replication = Some(checkpoint_0_0_4().encode());
    m.codebooks[0].lost = false;
    m.sums = SUMS_0_0_4.map(|(_, sum)| sum).into();
    m
}

/// A log entry of each kind, every change among them, from index `first`.
fn entries(first: u64) -> Vec<EntryOf<Types>> {
    let payloads = [EntryPayload::Blank, EntryPayload::Membership(membership())]
        .into_iter()
        .chain(changes().into_iter().map(EntryPayload::Normal));
    let entry = |(i, payload)| EntryOf::<Types> {
        log_id: log_id(3, first + i as u64),
        payload,
    };
    payloads.enumerate().map(entry).collect()
}

fn log() -> Log {
    Log {
        vote: Some(VoteOf::<Types>::new_committed(3, id(1))),
        purged: Some(log_id(2, 9)),
        entries: entries(10)
            .into_iter()
            .map(|e| (e.log_id.index(), e))
            .collect(),
        committed: None,
    }
}

fn join() -> Join {
    Join {
        id: id(4),
        addr: addr(4),
        add: true,
        forwarded: true,
    }
}

fn vote_request() -> VoteRequest<Types> {
    VoteRequest::new(VoteOf::<Types>::new(4, id(2)), Some(log_id(3, 41)))
}

/// Every Raft message.
fn raft_messages() -> Vec<Message> {
    let meta = SnapshotMetaOf::<Types> {
        last_log_id: Some(log_id(3, 41)),
        last_membership: StoredMembershipOf::<Types>::new(Some(log_id(3, 11)), membership()),
    };
    let vote = VoteOf::<Types>::new_committed(3, id(1));
    vec![
        Message::Append(
            id(2),
            AppendEntriesRequest {
                vote,
                prev_log_id: Some(log_id(3, 9)),
                entries: entries(10),
                leader_commit: Some(log_id(3, 10)),
            },
        ),
        Message::Vote(id(1), vote_request()),
        Message::PreVote(id(1), vote_request()),
        Message::Snapshot(id(2), Box::new((vote, meta, applied()))),
        Message::Join(join()),
        Message::Change {
            from: id(2),
            change: changes().swap_remove(0),
        },
        Message::Unseat {
            from: id(2),
            unseat: Unseat {
                node: id(3),
                successor: Some(id(4)),
            },
        },
        Message::Remove {
            from: id(2),
            node: id(3),
            lost: false,
        },
        Message::Down,
        Message::Reconciled(40),
        Message::Promise {
            to: id(2),
            ask: vote_request(),
            keep: true,
        },
    ]
}

/// The answers to the Raft messages, each as `Result<_, String>`, its refusal `Err`.
#[derive(Serialize, Deserialize)]
struct RaftAnswers {
    append: Vec<Result<StreamAppendResult<Types>, String>>,
    vote: Result<VoteResponse<Types>, String>,
    snapshot: Result<SnapshotResponse<Types>, String>,
    join: Vec<Result<JoinAnswer, String>>,
    change: Vec<Result<(u64, Outcome), String>>,
    unseat: Vec<Result<Seated, String>>,
    down: Result<BTreeSet<NodeId>, String>,
    reconciled: Result<u64, String>,
    promise: Result<Promised, String>,
}

fn raft_answers() -> RaftAnswers {
    let vote = VoteOf::<Types>::new_committed(3, id(1));
    RaftAnswers {
        append: vec![
            Ok(Ok(Some(log_id(3, 28)))),
            Ok(Ok(None)),
            Ok(Err(StreamAppendError::Conflict(log_id(3, 12)))),
            Ok(Err(StreamAppendError::HigherVote(VoteOf::<Types>::new(
                4,
                id(2),
            )))),
            Err("this is Node 1, not Node 2: they share a cluster address".into()),
        ],
        vote: Ok(VoteResponse::new(vote, Some(log_id(3, 41)), true)),
        snapshot: Ok(SnapshotResponse::new(vote)),
        join: vec![
            Ok(JoinAnswer::Member),
            Ok(JoinAnswer::Welcome),
            Ok(JoinAnswer::Refused(
                "Node holds that cluster address".into(),
            )),
            Ok(JoinAnswer::Retry("no Leader is known".into())),
        ],
        change: vec![
            Ok((28, Ok(40))),
            Ok((29, Err("a name already taken".into()))),
        ],
        unseat: vec![
            Ok(Seated::To(Some(id(4)))),
            Ok(Seated::To(None)),
            Ok(Seated::Refused("the Leader keeps its seat".into())),
            Ok(Seated::Retry("this Node does not lead".into())),
        ],
        down: Ok(BTreeSet::from([id(3)])),
        reconciled: Ok(40),
        promise: Ok(Promised {
            node: id(2),
            vote: VoteOf::<Types>::new_committed(1 << 40, id(1)),
            refused: Some("it holds a vote at term 4".into()),
            held: (1, 40),
            last: None,
        }),
    }
}

fn shard(n: u32) -> ShardIdentity {
    ShardIdentity {
        tenant_id: 1,
        collection_id: collection_id(1).as_u128(),
        shard_id: n,
    }
}

fn key(put_seq: u64) -> DocKey {
    DocKey {
        origin_shard_id: 1,
        put_seq,
    }
}

fn put() -> RecordBody {
    RecordBody::Put(Put {
        pk: b"doc-9".to_vec(),
        vectors: vec![
            InlineVector::f32(3, vec![0.5, -1.0, 0.25, 0.0]),
            InlineVector::f32_rows(6, 2, 2, vec![1.0, 0.0, 0.0, 1.0]),
        ],
        payload_encoding: PayloadEncoding::Cbor,
        payload: encode_payload(&[(0, Value::Text("a title".into()))]),
    })
}

fn frame(seq: u64, body: RecordBody) -> Vec<u8> {
    let mut out = Vec::new();
    LogRecord { seq, body }.encode(&mut out).unwrap();
    out
}

/// A filter of every kind, every value and bound among them.
fn filter() -> Filter {
    let range = Filter::Range {
        field_id: 2,
        lower: Bound::Included(Number::Int(2000)),
        upper: Bound::Excluded(Number::Float(2010.5)),
    };
    let open = Filter::Range {
        field_id: 2,
        lower: Bound::Unbounded,
        upper: Bound::Included(Number::Int(1990)),
    };
    let values = vec![
        FilterValue::Text("en".into()),
        FilterValue::Bool(true),
        FilterValue::Int(-3),
        FilterValue::Float(0.5),
    ];
    Filter::And(vec![
        Filter::In {
            field_id: 1,
            values,
        },
        Filter::Or(vec![
            Filter::Eq {
                field_id: 0,
                value: FilterValue::Text("x".into()),
            },
            Filter::Not(Box::new(range)),
            open,
        ]),
    ])
}

fn clauses() -> Clauses {
    Clauses {
        text: Some(TextQuery {
            text: "disk-first search".into(),
            fields: vec![FieldBoost {
                field_id: 0,
                boost: 2.0,
            }],
        }),
        vector: Some((3, vec![0.5, -1.0, 0.25, 0.0], Some(8))),
        filter: Some(filter()),
        rescore: Some(Rescore::MaxSim {
            definition: MultiVectorDecl {
                dims: 2,
                metric: Metric::InnerProduct,
                max_vectors: 8,
            }
            .definition(6),
            query_vectors: vec![1.0, 0.0],
            window: 20,
        }),
        top_k: 10,
        active: Some(vec![11, 12]),
    }
}

/// Every shard op, as a Node sends it.
fn shard_requests() -> Vec<Call<ShardRequest>> {
    let wait = Duration::from_millis(1500);
    let keys = vec![(shard(1), vec![key(1), key(2)])];
    let requests = vec![
        ShardRequest::Append {
            shard: shard(1),
            primary_term: 3,
            op_id: b"op-1".to_vec(),
            mutations: vec![
                frame(0, put()),
                frame(
                    0,
                    RecordBody::DeleteById {
                        pk: b"doc-1".to_vec(),
                    },
                ),
            ],
            wait,
        },
        ShardRequest::Get {
            shard: shard(1),
            primary_term: 3,
            pk: b"doc-1".to_vec(),
        },
        ShardRequest::Search {
            shards: vec![shard(1), shard(2)],
            primary_terms: vec![3, 0],
            clauses: clauses(),
            rerank: true,
            stale: Vec::new(),
            hints: Vec::new(),
        },
        ShardRequest::SearchRandom {
            shards: vec![(shard(1), 42)],
            primary_terms: vec![3],
            top_k: 10,
            stale: Vec::new(),
            hints: Vec::new(),
        },
        ShardRequest::Rerank {
            clauses: clauses(),
            keys: keys.clone(),
            primary_terms: vec![3],
        },
        ShardRequest::Rescore {
            clauses: clauses(),
            keys: keys.clone(),
            primary_terms: vec![3],
        },
        ShardRequest::Fetch {
            keys,
            primary_terms: vec![3],
            without_vectors: true,
        },
        ShardRequest::SubmitDeleteJob {
            shard: shard(1),
            primary_term: 3,
            job_id: 77,
            filter: filter(),
            wait,
        },
        ShardRequest::DeleteJobState {
            shard: shard(1),
            primary_term: 3,
            job_id: 77,
        },
        ShardRequest::DeleteJobs {
            shard: shard(1),
            primary_term: 3,
        },
        ShardRequest::PendingDeleteJobs {
            shard: shard(1),
            primary_term: 3,
        },
        ShardRequest::IndexStates { shard: shard(1) },
        ShardRequest::SampleVectors {
            shard: shard(1),
            field_id: 3,
            want: [64, 8],
            seed: 7,
        },
        ShardRequest::VectorHeld {
            shard: shard(1),
            field_id: 3,
        },
        ShardRequest::ExportShard {
            shard: shard(2),
            move_id: 32,
        },
        ShardRequest::HandOver {
            shard: shard(2),
            move_id: 32,
        },
        ShardRequest::MoveProgress {
            shard: shard(2),
            move_id: 32,
        },
        ShardRequest::ExportPart {
            shard: shard(2),
            move_id: 32,
            manifest_id: 12,
            part: ExportPart::Entries {
                directory: Directory::Pk,
                after: Some(b"doc-1".to_vec()),
            },
        },
        ShardRequest::ExportPart {
            shard: shard(2),
            move_id: 32,
            manifest_id: 12,
            part: ExportPart::Entries {
                directory: Directory::Operation,
                after: None,
            },
        },
        ShardRequest::ExportPart {
            shard: shard(2),
            move_id: 32,
            manifest_id: 12,
            part: ExportPart::Entries {
                directory: Directory::Visibility,
                after: None,
            },
        },
        ShardRequest::ExportPart {
            shard: shard(2),
            move_id: 32,
            manifest_id: 12,
            part: ExportPart::Frames {
                from: 40,
                through: 44,
            },
        },
        ShardRequest::ShipLog {
            shard: shard(2),
            move_id: 32,
            from: 42,
            held: 37,
        },
    ];
    requests.into_iter().map(Call::ShardOp).collect()
}

/// A Manifest with every part set, as a Move's source sends it.
fn manifest() -> Manifest {
    let run = |run_id| TombstoneRun {
        run_id,
        count: 3,
        first: 2,
        last: 9,
    };
    let identity = shard(2);
    Manifest {
        manifest_id: 12,
        tenant_id: identity.tenant_id,
        collection_id: identity.collection_id,
        shard_id: identity.shard_id,
        active_pack_id: 4,
        packs: vec![PackInfo {
            pack_id: 3,
            first_seq: 1,
            last_seq: 40,
            min_put_seq: 2,
            max_put_seq: 39,
            record_count: 120,
            block_count: 2,
            bytes: 65536,
            max_committed_at_ms: 1_700_000_000_000,
        }],
        pk_root: DirectoryRoot {
            path: "derived/directories".into(),
            keyspace: identity.keyspace_name("pk"),
        },
        ops_root: DirectoryRoot {
            path: "derived/directories".into(),
            keyspace: identity.keyspace_name("ops"),
        },
        derived_checkpoints: DerivedCheckpoints {
            committed_seq: 40,
            pk_directory_seq: 40,
            projection_seq: vec![(0, 40)],
            index_seq: vec![(11, 40)],
            visibility_seq: 38,
        },
        retention_pins: vec![RetentionPin {
            holder: "move-32".into(),
            manifest_id: 12,
            seq: 40,
            taken_at_ms: 1_700_000_000_000,
        }],
        projections: vec![ProjectionChunk {
            first_seq: 1,
            last_seq: 40,
            first_put_seq: 2,
            fields: vec![0, 1],
            generation: 1,
        }],
        rowsets: vec![RowsetInfo {
            rowset_id: 5,
            first_seq: 1,
            last_seq: 40,
            doc_keys: 30,
        }],
        segments: vec![SegmentInfo {
            segment_id: 6,
            rowset_id: 5,
            first_seq: 1,
            last_seq: 40,
            tier: 1,
            indexes: vec![SegmentIndex {
                definition_id: 21,
                rowset_id: 5,
                files: vec!["indexes/s000006-d000021-ivf-v000002.lists".into()],
            }],
        }],
        codebooks: vec![CodebookInfo {
            definition_id: 21,
            field_id: 3,
            version: 2,
            crc32c: 0xdead_beef,
            lost: true,
        }],
        visibility: VisibilityState {
            generation: 4,
            direct: TombstoneSet {
                base: Some(run(1)),
                runs: vec![run(2)],
            },
            jobs: TombstoneSet::default(),
            pending_jobs: vec![PendingJob {
                job_id: 78,
                snapshot_cut: 30,
                command_seq: 31,
                predicate: vec![1, 2],
                schema: vec![3],
                chunks: 2,
                resolved: 4,
                digest: vec![5; 4],
                last_put_seq: Some(29),
                runs: vec![run(3)],
            }],
            completed_jobs: vec![76, 77],
            deferred: vec![DeferredRun {
                run: run(4),
                activate_at: 41,
            }],
            aborted_jobs: vec![76],
            finished_jobs: vec![FinishedJob {
                job_id: 77,
                resolved: 12,
                finished_at_ms: 1_700_000_000_000,
            }],
        },
        schema: Schema {
            fields: vec![0, 1, 3, 6],
            indexes: (collection().active.into_iter().enumerate())
                .map(|(i, definition)| SchemaIndex {
                    definition_id: 10 + i as u64,
                    definition,
                    retired: i == 0,
                })
                .collect(),
            dropped: vec![9],
            outside_activation: true,
        },
        replica: ReplicaState {
            role: ReplicaRole::SecondaryReplica,
            primary_term: 3,
        },
        replicated: false,
        replication: None,
        sums: Vec::new(),
    }
}

/// Every shard op's answer, and every refusal.
fn shard_responses() -> Vec<Result<ShardResponse, ApiError>> {
    let revision = RevisionFrame {
        doc_key: key(9),
        frame: Value::Bytes(frame(9, put())),
    };
    let lists = ClauseLists {
        text: Some(vec![(key(1), 3.25)]),
        vector: Some(vec![(key(2), 0.125)]),
        vector_candidates: vec![(key(3), 0.5)],
        unscored: Some(vec![key(4)]),
        freshness: Freshness {
            manifest_id: 7,
            indexed_seq: 5,
            committed_seq: 6,
            visibility_seq: 5,
        },
        incomplete: true,
        timings: SearchTimings {
            total: Duration::from_micros(900),
            turn_wait: Duration::from_micros(10),
            filter: Duration::from_micros(20),
            text: Duration::from_micros(300),
            vector: Duration::from_micros(400),
            exclusion_runs: Duration::from_micros(5),
        },
    };
    let status = |state, finished_at_ms| DeleteJobStatus {
        state,
        resolved: Some(12),
        finished_at_ms,
    };
    let bytes = vec![1, 2, 3];
    let hash = *blake3::hash(&bytes).as_bytes();
    let answers = vec![
        ShardResponse::Append {
            appended: Appended {
                ack: Ack {
                    first_seq: 4,
                    last_seq: 7,
                },
                deduped: true,
            },
        },
        ShardResponse::Get {
            revision: Some(revision.clone()),
        },
        ShardResponse::Get { revision: None },
        ShardResponse::Search {
            lists: vec![Ok(lists), Err(ApiError::IndexNotReady("building".into()))],
            confirmed: Vec::new(),
            failover: Vec::new(),
            hints: Vec::new(),
        },
        ShardResponse::Rerank {
            hits: vec![Ok(vec![(key(1), 0.25)])],
        },
        ShardResponse::Rescore {
            hits: vec![Ok(vec![(key(1), 1.5)])],
        },
        ShardResponse::Fetch {
            revisions: vec![Ok(vec![(key(9), Some(revision)), (key(8), None)])],
        },
        ShardResponse::SubmitDeleteJob {},
        ShardResponse::DeleteJobState {
            status: Some(status(DeleteJobState::Aborted, Some(1_700_000_000_000))),
        },
        ShardResponse::DeleteJobs {
            jobs: vec![
                ShardJob {
                    job_id: 78,
                    status: status(DeleteJobState::Pending, None),
                    predicate: Some(vec![1, 2]),
                },
                ShardJob {
                    job_id: 77,
                    status: status(DeleteJobState::Completed, Some(1_700_000_000_000)),
                    predicate: None,
                },
            ],
        },
        ShardResponse::PendingDeleteJobs { job_ids: vec![78] },
        ShardResponse::IndexStates {
            states: vec![
                (10, IndexState::Registered),
                (11, IndexState::Backfilling),
                (12, IndexState::Active),
                (13, IndexState::Retired),
            ],
        },
        ShardResponse::SampleVectors {
            sample: SampleRows {
                dims: 2,
                train: (vec![0, 255, 7, 9], vec![(-1.0, 0.5), (0.0, 0.25)]),
                holdout: (vec![1, 2], vec![(0.5, 0.125)]),
            },
        },
        ShardResponse::VectorHeld {
            entries: 100,
            weight: 90,
            floor: 2,
            lost: true,
            drifted: true,
        },
        ShardResponse::ExportShard {
            export: Box::new(ShardExported {
                manifest: manifest(),
                through: 44,
                files: vec![Offered {
                    name: "move-32/doc-000003.pack".into(),
                    path: "segments/doc-000003.pack".into(),
                    len: 65536,
                    hash: [3; 32],
                }],
            }),
        },
        ShardResponse::HandOver { through: 44 },
        ShardResponse::MoveProgress {
            progress: 3,
            held: Some(40),
            appended_at_ms: Some(1_700_000_000_000),
            node: Some(node(2)),
            waiting: Some("definition 11 is not Active on it".into()),
        },
        ShardResponse::ExportPart {
            bytes: Value::Bytes(bytes.clone()),
            hash,
        },
        ShardResponse::ShipLog {
            bytes: Value::Bytes(bytes),
            hash,
            end: 44,
        },
    ];
    let refusals = [
        ApiError::InvalidRequest("a bad filter".into()),
        ApiError::NotFound("no such Collection".into()),
        ApiError::MethodNotAllowed,
        ApiError::CollectionExists("articles".into()),
        ApiError::CollectionDropping("articles".into()),
        ApiError::CollectionLimit(100),
        ApiError::FieldDropped("subtitle".into()),
        ApiError::VectorFixed("embedding".into()),
        ApiError::Refused("a Put too large".into()),
        ApiError::OpIdConflict,
        ApiError::TooLarge("a batch too large".into()),
        ApiError::Backpressure {
            retry_after_secs: 3,
        },
        ApiError::Overloaded,
        ApiError::PendingJobs(8),
        ApiError::NotIndexed("title".into()),
        ApiError::IndexNotReady("building".into()),
        ApiError::TooManySearches,
        ApiError::ShardUnavailable,
        ApiError::ShardFailed("the log's sync failed".into()),
        ApiError::Misrouted(40),
        ApiError::NoPrimaryReplica,
        ApiError::CoverageChanged,
        ApiError::Unauthenticated,
        ApiError::Forbidden,
        ApiError::JoinRefused("removed".into()),
        ApiError::ClusterUnavailable("no Leader".into()),
        ApiError::SeatRefused("the Leader".into()),
        ApiError::RemoveRefused("Shards on it".into()),
        ApiError::MoveRefused("draining".into()),
        ApiError::RecoveryRefused("a Node runs".into()),
        ApiError::ResetRefused("a copy may live".into()),
        ApiError::Deadline,
        ApiError::Internal("a shard request: unknown variant".into()),
    ];
    answers
        .into_iter()
        .map(Ok)
        .chain(refusals.map(Err))
        .collect()
}

/// A request for a chunk of a file, and its answers.
type FileCopy = (FileRequest, Result<Chunk, String>, Result<Chunk, String>);

fn file_copy() -> FileCopy {
    let request = FileRequest::FileRead {
        name: "codebook-21-2".into(),
        offset: 4 << 20,
    };
    let chunk = Chunk {
        len: 5 << 20,
        bytes: Value::Bytes(vec![1, 2, 3, 4]),
    };
    (
        request,
        Ok(chunk),
        Err("no file is offered as `codebook-21-3`".into()),
    )
}

#[test]
fn every_fixture_file_is_read_by_a_test() {
    if writing() || writing_0_0_3() || writing_0_0_4() {
        return; // The other tests write them meanwhile.
    }
    for (dir, files) in [
        (dir(), &FILES[..]),
        (fixtures(FIXTURES_0_0_3), &FILES_0_0_3[..]),
        (fixtures(FIXTURES_0_0_4), &FILES_0_0_4[..]),
    ] {
        let mut found = Vec::new();
        for entry in walk(&dir) {
            let name = entry
                .strip_prefix(&dir)
                .unwrap()
                .to_str()
                .unwrap()
                .to_owned();
            found.push(name.replace('\\', "/"));
        }
        found.sort();
        assert_eq!(found, files);
    }
}

fn walk(dir: &std::path::Path) -> Vec<PathBuf> {
    let mut files = Vec::new();
    for entry in std::fs::read_dir(dir).unwrap_or_else(|e| panic!("{}: {e}", dir.display())) {
        let path = entry.unwrap().path();
        match path.is_dir() {
            true => files.extend(walk(&path)),
            false => files.push(path),
        }
    }
    files
}

#[test]
fn a_v0_0_2_data_directory_s_cluster_files_still_read() {
    file("node-id", &node(1));
    file(
        "join",
        &Joining {
            address: "thoth-0.thoth:8082".into(),
            dropped: true,
        },
    );
    file("raft-log", &log());
    file("raft-snapshot", &applied());
}

/// v0.0.2 holds no cluster level: its Catalog reads with none, under which no Node is refused
/// for its release, no release's gate is open, and a Leader raises nothing while a Node of
/// v0.0.2, which does not read the change, is recorded.
#[test]
fn a_v0_0_2_catalog_reads_with_no_cluster_level_and_refuses_no_node_for_its_release() {
    let read: Option<Applied> = raft::load(&RealFs, &dir().join("data"), "raft-snapshot").unwrap();
    let catalog = read.unwrap().catalog;
    assert_eq!(catalog.level, None);
    assert!(!catalog.at_least(Level::FIRST));
    for release in [None, Some("0.0.1"), Some("0.0.2"), Some("not a version")] {
        assert_eq!(catalog.refuses_release(node(9), release), None);
    }
    assert_eq!(catalog.level_due(RELEASE), None);
}

/// What 0.0.3 adds to a data directory's cluster files: the change that raises the cluster
/// level, in a `raft-log`, and a Catalog holding a level, in a `raft-snapshot`.
#[test]
fn a_0_0_3_data_directory_s_cluster_files_still_read() {
    let (fixtures, write) = (fixtures(FIXTURES_0_0_3), writing_0_0_3());
    file_in(&fixtures, write, "raft-log", &log_0_0_3());
    file_in(&fixtures, write, "raft-snapshot", &applied_0_0_3());
}

/// The refusal 0.0.3 adds: an operator's raise of the cluster level, refused. Answered on the
/// admin listener and never sent to another Node, its encoding is frozen with 0.0.3's all the
/// same.
#[test]
fn a_0_0_3_refusal_still_decodes() {
    let refusals = [ApiError::LevelRefused(format!(
        "Node {} runs release 0.0.2, earlier than 0.0.3: the cluster level is not raised to 0.0.3",
        node(2)
    ))];
    let (fixtures, write) = (fixtures(FIXTURES_0_0_3), writing_0_0_3());
    message_in(&fixtures, write, "api-errors.cbor", &refusals);
}

/// What 0.0.4 adds to a data directory's cluster files: its Catalog changes, in a `raft-log` that
/// holds the committed position it was written with, the last one, in `raft-committed`, and a
/// Catalog holding a replicated Collection and the Replication groups' timing, in a
/// `raft-snapshot`.
#[test]
fn a_0_0_4_data_directory_s_cluster_files_still_read() {
    file_0_0_4("raft-log", &log_0_0_4());
    file_0_0_4("raft-committed", &Some(log_id(5, 71)));
    file_0_0_4("raft-snapshot", &applied_0_0_4());
}

/// Every message of a Replication group and its answers, as 0.0.4 sends them between Nodes.
#[test]
fn the_0_0_4_replication_group_messages_and_their_answers_still_decode() {
    message_0_0_4("group-messages.cbor", &group_messages());
    message_0_0_4("group-answers.cbor", &group_answers());
}

/// The answer to a recovery's ask for a promise, with the last entry its Node holds, as 0.0.4
/// sends it.
#[test]
fn a_0_0_4_promise_still_decodes() {
    let promised = Promised {
        node: id(2),
        vote: VoteOf::<Types>::new_committed(1 << 40, id(1)),
        refused: None,
        held: (0, 40),
        last: Some(log_id(4, 60)),
    };
    message_0_0_4("promised.cbor", &Ok::<_, String>(promised));
}

/// A Node's ask for a Collection its Catalog does not list, and the answers to it: the Catalog of a
/// Node that speaks for it, with that Collection alone, and a Node's that cannot say.
#[test]
fn the_0_0_4_ask_for_a_collection_and_its_answers_still_decode() {
    let ask = Message::Collection {
        recoveries: 1,
        tenant_id: 1,
        name: "activating".into(),
    };
    let mut catalog = (*applied_0_0_4().catalog).clone();
    catalog.collections.retain(|c| c.name == "activating");
    assert_eq!(catalog.collections.len(), 1);
    let answers: [Result<Listed, String>; 2] = [
        Ok(Listed {
            speaks: true,
            catalog: Some(catalog),
        }),
        Ok(Listed {
            speaks: false,
            catalog: None,
        }),
    ];
    message_0_0_4("collection-asked.cbor", &(ask, answers));
}

/// A search's shard ops through replicated Shards, allowed to answer stale, their answer with
/// Confirmation ages and Shards answered stale, and the refusals 0.0.4 adds.
#[test]
fn the_0_0_4_shard_ops_and_their_answers_still_decode() {
    message_0_0_4("shard-requests.cbor", &shard_requests_0_0_4());
    message_0_0_4("shard-responses.cbor", &shard_responses_0_0_4());
}

/// A `MANIFEST` file of a Shard with a Replication group, as 0.0.4 writes it: it reads, its
/// Replication checkpoint decodes under this build's rules, and the Membership in it as the
/// Replication group reads it; and each length and CRC32C is its own file's, as the order of a
/// manifest's files is part of its encoding.
#[test]
fn a_0_0_4_replicated_shard_s_manifest_file_still_reads_and_is_written_the_same() {
    let (dir, name) = (fixtures(FIXTURES_0_0_4), "MANIFEST-000007");
    if writing_0_0_4() {
        std::fs::create_dir_all(&dir).unwrap();
        std::fs::write(dir.join(name), manifest_0_0_4().encode()).unwrap();
    }
    let bytes = std::fs::read(dir.join(name)).unwrap_or_else(|e| panic!("{name}: {e}"));
    let read = Manifest::decode(&bytes).unwrap_or_else(|e| panic!("{name}: {e}"));
    assert_eq!(value(&read), value(&manifest_0_0_4()), "{name}");
    assert!(manifest_0_0_4().encode() == bytes, "{name}");
    let checkpoint = read.replication_checkpoint().unwrap();
    assert_eq!(checkpoint, Some(checkpoint_0_0_4()));
    let encoded = checkpoint.and_then(|c| c.membership).unwrap().encoded;
    let membership: MembershipOf<GroupTypes> = ciborium::from_reader(&encoded[..]).unwrap();
    assert_eq!(membership, group_membership());
    let sums: Vec<_> = read.file_sums().collect();
    assert_eq!(sums, SUMS_0_0_4.map(|(f, sum)| (f.to_owned(), sum)));
}

#[test]
fn v0_0_2_s_raft_messages_and_their_answers_still_decode() {
    message("raft-messages.cbor", &raft_messages());
    message("raft-answers.cbor", &raft_answers());
    // What a Node answers a message it cannot read, one of a later release included.
    let refused: Result<(), String> = Err("unknown variant `Lease`".into());
    message("transport-refusal.cbor", &refused);
}

#[test]
fn v0_0_2_s_shard_ops_and_their_answers_still_decode() {
    message("shard-requests.cbor", &shard_requests());
    message("shard-responses.cbor", &shard_responses());
}

/// A `MANIFEST` file as v0.0.2 writes it, [`manifest`] after its header: `THMF`, version 1, a
/// reserved u16, the body's length and its CRC-32C. Written the same while the header's
/// version is 1 and the body's encoding is ciborium's.
#[test]
fn v0_0_2_s_manifest_file_still_reads_and_is_written_the_same() {
    let name = "MANIFEST-000012";
    let bytes = std::fs::read(dir().join(name)).unwrap_or_else(|e| panic!("{name}: {e}"));
    let read = Manifest::decode(&bytes).unwrap_or_else(|e| panic!("{name}: {e}"));
    assert_eq!(value(&read), value(&manifest()), "{name}");
    assert_eq!(bytes[..8], *b"THMF\x01\x00\x00\x00", "{name}");
    assert!(manifest().encode() == bytes, "{name}");
}

#[test]
fn v0_0_2_s_file_copy_still_decodes() {
    message("file-copy.cbor", &file_copy());
}

/// A definition's id crosses releases too: in the Catalog (`reported`, a Codebook's key), in
/// `Change::IndexesActive`, in a search's `Clauses::active`, and in each Manifest and Segment.
#[test]
fn v0_0_2_s_index_definitions_still_have_the_same_ids() {
    let ids: Vec<(IndexDefinition, u64)> = (collection().active.into_iter())
        .map(|d| (d.clone(), d.definition_id()))
        .collect();
    message("definition-ids.cbor", &ids);
}

#[test]
fn a_later_release_s_messages_and_files_with_fields_this_one_does_not_know_still_decode() {
    let messages = raft_messages();
    let [append, _, _, snapshot, join, change, unseat, _, _, _, promise] = &messages[..] else {
        panic!("every Raft message")
    };
    tolerates(
        "a Raft append",
        append,
        &[
            "Append/1",
            "Append/1/vote",
            "Append/1/vote/leader_id",
            "Append/1/entries/*",
            "Append/1/entries/*/log_id",
            "Append/1/entries/1/payload/Membership",
        ],
    );
    tolerates(
        "a Raft snapshot",
        snapshot,
        &[
            "Snapshot/1/1",
            "Snapshot/1/1/last_membership",
            "Snapshot/1/1/last_membership/membership",
            "Snapshot/1/2",
            "Snapshot/1/2/catalog",
            "Snapshot/1/2/catalog/nodes/*",
            "Snapshot/1/2/catalog/nodes/*/addr",
            "Snapshot/1/2/catalog/collections/*",
            "Snapshot/1/2/catalog/collections/*/shards/*",
            "Snapshot/1/2/catalog/collections/0/shards/*/moving",
            "Snapshot/1/2/catalog/collections/0/fields/*",
            "Snapshot/1/2/catalog/collections/0/fields/title/text",
            "Snapshot/1/2/catalog/collections/0/fields/embedding/vector",
            "Snapshot/1/2/catalog/collections/0/fields/tokens/multi_vector",
            "Snapshot/1/2/catalog/collections/0/codebooks/*",
            "Snapshot/1/2/catalog/collections/0/active/*",
        ],
    );
    tolerates("a join", join, &["Join", "Join/addr"]);
    tolerates(
        "a Catalog change",
        change,
        &[
            "Change",
            "Change/change/Create",
            "Change/change/Create/collection",
            "Change/change/Create/collection/shards/*",
            "Change/change/Create/collection/fields/body/text",
            "Change/change/Create/collection/fields/image/vector",
        ],
    );
    // A variant of named fields, so a later release may add one, as to this allowance.
    let allow = Message::Change {
        from: id(2),
        change: changes().pop().unwrap(),
    };
    tolerates(
        "an allowance of Moves",
        &allow,
        &["Change/change/AllowMovesBetween"],
    );
    let raise = Message::Change {
        from: id(2),
        change: changes_0_0_3().pop().unwrap(),
    };
    tolerates(
        "a raise of the cluster level",
        &raise,
        &["Change/change/RaiseLevel"],
    );
    tolerates("an unseat", unseat, &["Unseat", "Unseat/unseat"]);
    tolerates("a promise", promise, &["Promise", "Promise/ask"]);
    tolerates(
        "the Raft answers",
        &raft_answers(),
        &["vote/Ok", "snapshot/Ok", "promise/Ok"],
    );
    // A data directory's files, as a later release leaves them.
    tolerates("a Raft log", &log(), &["", "entries/*", "entries/*/log_id"]);
    let joining = Joining {
        address: "thoth-0.thoth:8082".into(),
        dropped: false,
    };
    tolerates("a join under way", &joining, &[""]);
    // The shard ops: a search's round and its answer, a Move's copy and its progress.
    tolerates(
        "a search's round",
        &shard_requests()[2],
        &[
            "ShardOp/Search",
            "ShardOp/Search/shards/*",
            "ShardOp/Search/clauses",
            "ShardOp/Search/clauses/text",
            "ShardOp/Search/clauses/text/fields/*",
            "ShardOp/Search/clauses/rescore/MaxSim",
            "ShardOp/Search/clauses/rescore/MaxSim/definition",
            "ShardOp/Search/clauses/filter/And/0/In",
        ],
    );
    let responses = shard_responses();
    tolerates(
        "a search's answer",
        &responses[3],
        &[
            "Ok/Search/lists/0/Ok",
            "Ok/Search/lists/0/Ok/freshness",
            "Ok/Search/lists/0/Ok/timings",
        ],
    );
    let export: Vec<String> = [
        "",
        "/files/*",
        "/manifest",
        "/manifest/packs/*",
        "/manifest/pk_root",
        "/manifest/derived_checkpoints",
        "/manifest/retention_pins/*",
        "/manifest/projections/*",
        "/manifest/rowsets/*",
        "/manifest/segments/*",
        "/manifest/segments/*/indexes/*",
        "/manifest/codebooks/*",
        "/manifest/visibility",
        "/manifest/visibility/direct",
        "/manifest/visibility/pending_jobs/*",
        "/manifest/visibility/deferred/*",
        "/manifest/schema",
        "/manifest/schema/indexes/*",
        "/manifest/schema/indexes/0/definition/kind/text",
        "/manifest/replica",
    ]
    .iter()
    .map(|path| format!("Ok/ExportShard/export{path}"))
    .collect();
    let export: Vec<&str> = export.iter().map(String::as_str).collect();
    tolerates("a Move's copy", &responses[14], &export);
    tolerates("a Move's progress", &responses[16], &["Ok/MoveProgress"]);
    tolerates("a chunk of a file", &file_copy(), &["0/FileRead", "1/Ok"]);
}

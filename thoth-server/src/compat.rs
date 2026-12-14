//! Golden fixtures of v0.0.2, the first release with clustering (clustering design section
//! 13.5): a representative value of each message one Node sends another and of each file it
//! leaves in its data directory, every variant of their enums included, as v0.0.2 encodes them,
//! in `tests/fixtures/v0.0.2`. Each test reads its files back and compares what it decodes with
//! the values below. A later release keeps the files unchanged, and these values as they are,
//! its new fields at their defaults: so it proves it still reads what a Node of v0.0.2 sends and
//! leaves behind. It adds a directory of its own for its own encodings: `tests/fixtures/v0.0.3`
//! holds what 0.0.3 adds, the change that raises the cluster level and a Catalog holding one, and
//! `tests/fixtures/v0.0.4` what stage 2 adds: a Manifest whose committed Seq is advanced from
//! outside, a Collection of more than one Replica in a create and in a Catalog, a Secondary
//! Replica's ask of its Primary Replica's log and its answer, a page's token naming the
//! Replicas that answered, a Node's heartbeat renewing the leases its Secondary Replicas grant
//! and its answer, and a Replica added again in place, in a change and in a Catalog.
//!
//! `THOTH_WRITE_FIXTURES=1 cargo test -p thoth-server --lib compat` wrote the files from the
//! values until v0.0.2 shipped, and `THOTH_WRITE_FIXTURES=0.0.3` wrote 0.0.3's until it shipped.
//! Both now fail, writing nothing: a released version's fixtures are frozen, and a new release
//! writes a directory of its own, as `THOTH_WRITE_FIXTURES=0.0.4` writes 0.0.4's until it ships.
use crate::catalog::join::Joining;
use crate::catalog::*;
use crate::coordinator::{ApiError, Token};
use crate::file_copy::{Chunk, FileRequest, Offered};
use crate::raft::{
    self, Applied, Join, JoinAnswer, Log, Message, NodeId, Promised, Seated, Types, Unseat,
};
use crate::shard_ops::{Clauses, ShardJob};
use crate::shard_service::{
    Call, ExportPart, RevisionFrame, SampleRows, ShardExported, ShardRequest, ShardResponse,
};
use ciborium::Value;
use openraft::raft::{
    AppendEntriesRequest, SnapshotResponse, StreamAppendError, StreamAppendResult, VoteRequest,
    VoteResponse,
};
use openraft::type_config::alias::{
    EntryOf, LogIdOf, MembershipOf, SnapshotMetaOf, StoredMembershipOf, VoteOf,
};
use openraft::EntryPayload;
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
};
use thoth_engine::schema::{IndexState, Schema, SchemaIndex};
use thoth_engine::search::{
    AnalyzerConfig, ClauseLists, FieldBoost, Filter, FilterValue, Freshness, IndexDefinition,
    Number, Rescore, SearchTimings, TextQuery,
};
use thoth_format::{
    encode_payload, DocKey, InlineVector, LogRecord, PayloadEncoding, Put, RecordBody,
};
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

/// Where 0.0.4's own fixtures are, under the crate: the encodings stage 2 adds to 0.0.3's, by
/// the same rules. Not released yet: `THOTH_WRITE_FIXTURES=0.0.4 cargo test -p thoth-server
/// --lib compat` writes them from the values below, and reads the earlier ones as ever. Once
/// 0.0.4 is tagged they are frozen as 0.0.3's are: [`writing_0_0_4`] then refuses as
/// [`writing_0_0_3`] does.
const FIXTURES_0_0_4: &str = "tests/fixtures/v0.0.4";

/// Every file of [`FIXTURES_0_0_4`], each read by a test below.
const FILES_0_0_4: [&str; 7] = [
    "MANIFEST-000012",
    "data/raft-committed",
    "data/raft-log",
    "data/raft-snapshot",
    "pagination-tokens",
    "shard-requests.cbor",
    "shard-responses.cbor",
];

fn dir() -> PathBuf {
    fixtures(FIXTURES)
}

fn fixtures(of: &str) -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR")).join(of)
}

/// Whether to write 0.0.4's fixtures rather than read them.
fn writing_0_0_4() -> bool {
    std::env::var_os("THOTH_WRITE_FIXTURES").is_some_and(|v| v == "0.0.4")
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
                adds: false,
                replaces: None,
                clears: false,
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
        replicas: 1,
        min_in_sync: 1,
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
        replicas: 1,
        min_in_sync: 1,
        fields: BTreeMap::new(),
        dropped_fields: BTreeSet::new(),
        field_ids: None,
        active: Vec::new(),
        reported: BTreeMap::new(),
        codebooks: BTreeMap::new(),
        version: 39,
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

/// A Collection of three Replicas of each Shard, as 0.0.4 places them: its Primary Replica on
/// Node 1, its Secondary Replicas on Nodes 2 and 4, catching up; writes need two in sync.
fn replicated() -> Collection {
    let mut c = collection();
    (c.name, c.id, c.replicas, c.version) = ("replicated".into(), collection_id(3), 3, 41);
    c.min_in_sync = 2;
    for s in &mut c.shards {
        (s.moving, s.reset) = (None, None);
        s.place(node(1));
        s.placement.extend([node(2), node(4)]);
    }
    c
}

/// What 0.0.4 adds to the Catalog changes: fields, `replicas` and `min_in_sync`, in a create,
/// a Secondary Replica's admission to its Shard's In-sync set and its removal from it, the
/// change of a Shard's Primary Replica, the add of a Replica, an alter of `replicas` and
/// `min_in_sync`, the removal of a Replica, and the add of one again in place with the record
/// of its removal.
fn changes_0_0_4() -> Vec<Change> {
    vec![
        Change::Create {
            collection: replicated(),
            max_collections: 100,
        },
        Change::InSync {
            id: collection_id(3),
            shard: 2,
            node: node(2),
            primary_term: 1,
            version: 41,
        },
        Change::RemoveFromInSync {
            id: collection_id(3),
            shard: 2,
            node: node(2),
            primary_term: 1,
        },
        Change::ReplacePrimaryReplica {
            id: collection_id(3),
            shard: 2,
            node: node(4),
            primary_term: 1,
        },
        Change::AddReplica {
            id: collection_id(3),
            shard: 2,
            node: node(3),
            replaces: None,
        },
        // A Move of a Secondary Replica (thoth-ng-6xc9.21).
        Change::AddReplica {
            id: collection_id(3),
            shard: 2,
            node: node(3),
            replaces: Some(node(2)),
        },
        Change::AlterReplicas {
            id: collection_id(3),
            replicas: 2,
            min_in_sync: 1,
        },
        Change::RemoveReplica {
            id: collection_id(3),
            shard: 1,
            node: node(4),
        },
        // A Replica added again in place, and its removal recorded (thoth-ng-6xc9.20).
        Change::AddReplicaAgain {
            id: collection_id(3),
            shard: 1,
            node: node(4),
            primary_term: 1,
        },
        Change::MoveCleared {
            id: collection_id(3),
            shard: 1,
            move_id: 39,
        },
    ]
}

/// Never called: it compiles only while it names every `Change`. A new variant fails to compile
/// here: add a value of it to the changes of the release that adds it ([`changes_0_0_4`] for
/// stage 2's, [`changes_0_0_3`] being frozen), then name it below that release's line.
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
        Change::InSync { .. }
        | Change::RemoveFromInSync { .. }
        | Change::ReplacePrimaryReplica { .. }
        | Change::AddReplica { .. }
        | Change::AlterReplicas { .. }
        | Change::RemoveReplica { .. }
        | Change::AddReplicaAgain { .. }
        | Change::MoveCleared { .. } => {}
    }
}

/// Never called: it compiles only while it names every shard op. A new one fails to compile
/// here: add a value of it, and of its answer, to the shard ops of the release that adds it
/// ([`shard_requests_0_0_4`] for stage 2's, [`shard_requests`] being frozen), then name it below
/// that release's line.
#[allow(dead_code)]
fn every_shard_op_has_a_fixture(request: &ShardRequest) {
    match request {
        // In [`shard_requests`], v0.0.2's, frozen.
        ShardRequest::Append { .. }
        | ShardRequest::Get { .. }
        | ShardRequest::Search { .. }
        | ShardRequest::SearchRandom { .. }
        | ShardRequest::Rerank { .. }
        | ShardRequest::Rescore { .. }
        | ShardRequest::Fetch { .. }
        | ShardRequest::SubmitDeleteJob { .. }
        | ShardRequest::DeleteJobState { .. }
        | ShardRequest::DeleteJobs { .. }
        | ShardRequest::PendingDeleteJobs { .. }
        | ShardRequest::IndexStates { .. }
        | ShardRequest::SampleVectors { .. }
        | ShardRequest::VectorHeld { .. }
        | ShardRequest::ExportShard { .. }
        | ShardRequest::HandOver { .. }
        | ShardRequest::MoveProgress { .. }
        | ShardRequest::ExportPart { .. }
        | ShardRequest::ShipLog { .. } => {}
        // In [`shard_requests_0_0_4`].
        ShardRequest::ShipReplica { .. }
        | ShardRequest::Heartbeat { .. }
        | ShardRequest::IndexingLag { .. }
        | ShardRequest::Left { .. } => {}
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
    }
}

/// [`applied_0_0_3`] once every Node runs 0.0.4, the cluster level raised to it, and a
/// Collection of three Replicas created.
fn applied_0_0_4() -> Applied {
    let mut catalog = catalog();
    for node in catalog.nodes.values_mut() {
        node.addr.release = Some("0.0.4".into());
    }
    (catalog.level, catalog.version) = (Some(Level(0, 0, 4)), 41);
    // Its first Shard adds its Replica on Node 4 again, to be cleared (thoth-ng-6xc9.20); its
    // second adds a Replica on Node 3, copied.
    let mut c = replicated();
    c.shards[0].moving = Some(Move {
        id: 39,
        source: node(1),
        destination: node(4),
        step: MoveStep::Bootstrap,
        adds: true,
        replaces: None,
        clears: true,
    });
    c.shards[1].placement.insert(node(3));
    c.shards[1].moving = Some(Move {
        id: 40,
        source: node(1),
        destination: node(3),
        step: MoveStep::CatchUp,
        adds: true,
        replaces: Some(node(2)),
        clears: false,
    });
    catalog.collections.push(c);
    Applied {
        last: Some(log_id(5, 70)),
        catalog: Arc::new(catalog),
        ..applied()
    }
}

/// What 0.0.4 adds to the shard ops: a Secondary Replica's ask of its Primary Replica's log,
/// a Node's heartbeat to another, renewing the leases its Secondary Replicas grant there, a
/// search's clauses round that reads a Shard from a Secondary Replica past its freshness
/// target, and its empty search's, the Leader's ask of a Replica's Indexing lag, and a Node
/// stopping telling a Primary Replica its Replica left the In-sync set.
fn shard_requests_0_0_4() -> Vec<Call<ShardRequest>> {
    vec![
        Call::ShardOp(ShardRequest::ShipReplica {
            shard: shard(2),
            node: node(2),
            from: 42,
            held: 41,
            committed: 40,
            serves: Some(41),
            primary_term: 3,
        }),
        Call::ShardOp(ShardRequest::Heartbeat {
            node: node(2),
            epoch: 0x9E37_79B9_7F4A_7C15,
            stamp: 86_400_000,
            shards: vec![shard(1), shard(2)],
        }),
        Call::ShardOp(ShardRequest::Search {
            shards: vec![shard(1), shard(2)],
            primary_terms: vec![3, 0],
            clauses: clauses(),
            rerank: false,
            lagging: vec![false, true],
        }),
        Call::ShardOp(ShardRequest::SearchRandom {
            shards: vec![(shard(2), 42)],
            primary_terms: vec![3],
            top_k: 10,
            lagging: vec![true],
        }),
        Call::ShardOp(ShardRequest::IndexingLag { shard: shard(2) }),
        // Node 1, stopping, replaced as the Primary Replica of Shard 2 under Primary term 3.
        Call::ShardOp(ShardRequest::Left {
            shard: shard(2),
            node: node(1),
            primary_term: 3,
            now: 4,
        }),
    ]
}

/// The answer to each of [`shard_requests_0_0_4`].
fn shard_responses_0_0_4() -> Vec<Result<ShardResponse, ApiError>> {
    let read = (shard_responses().into_iter())
        .find_map(|r| match r {
            Ok(ShardResponse::Search { lists, .. }) => lists.into_iter().next()?.ok(),
            _ => None,
        })
        .expect("a Shard's clause lists");
    let bytes = vec![1, 2, 3];
    let hash = *blake3::hash(&bytes).as_bytes();
    vec![
        Ok(ShardResponse::ShipReplica {
            bytes: Value::Bytes(bytes),
            hash,
            end: 44,
            primary_term: 3,
        }),
        // An append's refusal, by a Shard too few Replicas are in sync for.
        Err(ApiError::InSyncBelowMin(
            "Shard 2 of `replicated` has 1 Replicas in its In-sync set, fewer than its `min_in_sync` of 2".into(),
        )),
        // Shard 2's Primary Replica's writer stuck: its lease not to be granted.
        Ok(ShardResponse::Heartbeat {
            epoch: 0x9E37_79B9_7F4A_7C15,
            stamp: 86_400_250,
            withheld: vec![shard(2)],
        }),
        // A get's refusal, by a Primary Replica cut off from its In-sync set.
        Err(ApiError::NoLease(
            "Shard 2 of `replicated`: its Primary Replica holds no lease from every Replica of its In-sync set, so it answers no get: retry shortly".into(),
        )),
        // A search's round's Shard refused by a Secondary Replica past its freshness target,
        // naming its Indexing lag in ms.
        Ok(ShardResponse::Search {
            lists: vec![Err(ApiError::PastFreshnessTarget(31_250))],
            failover: Vec::new(),
        }),
        Ok(ShardResponse::IndexingLag { lag_ms: 1_500 }),
        // A write's or a get's refusal by the Replica named the Primary Replica in place of a
        // lost one, waiting out its lease (thoth-ng-6xc9.84).
        Err(ApiError::Failover(
            "Shard 2 of `replicated` is failing over: the Replica named its Primary Replica in place of a lost one, on Node 01931a2b-3c4d-7e5f-8a6b-7c8d9e0f1a02, takes writes and gets once it has waited out the lease it granted that one: retry shortly, a write with the same Op id".into(),
        )),
        // A search's round's Shards, the second read on a Secondary Replica whose Primary
        // Replica is lost (thoth-ng-6xc9.84).
        Ok(ShardResponse::Search {
            lists: vec![Err(ApiError::PastFreshnessTarget(31_250)), Ok(read)],
            failover: vec![false, true],
        }),
        Ok(ShardResponse::Left {}),
    ]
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
            lagging: Vec::new(),
        },
        ShardRequest::SearchRandom {
            shards: vec![(shard(1), 42)],
            primary_terms: vec![3],
            top_k: 10,
            lagging: Vec::new(),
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
            ..Default::default()
        },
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
            failover: Vec::new(),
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

/// What 0.0.4 adds to a data directory's cluster files: a create of a Collection of three
/// Replicas, in a `raft-log`, and a Catalog holding one, a Replica being added to a Shard of
/// it, in a `raft-snapshot`; and the entry the Node's Catalog was read at, which a start
/// applies the log through, in a `raft-committed` (`thoth-ng-6xc9.68`).
#[test]
fn a_0_0_4_data_directory_s_cluster_files_still_read() {
    let (fixtures, write) = (fixtures(FIXTURES_0_0_4), writing_0_0_4());
    file_in(&fixtures, write, "raft-log", &log_0_0_4());
    file_in(&fixtures, write, "raft-snapshot", &applied_0_0_4());
    file_in(&fixtures, write, "raft-committed", &Some(log_id(5, 70)));
}

/// A Collection of one Replica leaves `replicas` out: a Catalog of 0.0.3 is written byte for
/// byte as 0.0.3 wrote it, so a Node of 0.0.3 reads what this one writes until the level rises.
#[test]
fn a_catalog_of_collections_of_one_replica_encodes_as_0_0_3_wrote_it() {
    let path = fixtures(FIXTURES_0_0_3).join("data/raft-snapshot");
    let written = std::fs::read(&path).unwrap_or_else(|e| panic!("{}: {e}", path.display()));
    let body = cbor(&applied_0_0_3());
    let crc = crc32c::crc32c(&body).to_le_bytes();
    assert!(written == [&crc[..], &body].concat());
    let collection = value(&collection());
    let keys = collection.as_map().unwrap().iter();
    assert!(keys
        .filter_map(|(k, _)| k.as_text())
        .all(|k| k != "replicas" && k != "min_in_sync"));
}

/// What 0.0.4 adds to the shard ops: a Secondary Replica's ask of its Primary Replica's log, and
/// its answer, which carries the Primary term; a write's refusal for too few Replicas in sync;
/// a heartbeat and its answer; a get's refusal for want of a lease; a search's clauses
/// round reading a Secondary Replica past its freshness target, and its refusal by one; the
/// Leader's ask of a Replica's Indexing lag and its answer; and a write's or a get's refusal by
/// a Shard failing over, and a clauses round's answer flagging a Shard read so.
#[test]
fn a_0_0_4_shard_op_and_its_answer_still_decode() {
    let (fixtures, write) = (fixtures(FIXTURES_0_0_4), writing_0_0_4());
    message_in(
        &fixtures,
        write,
        "shard-requests.cbor",
        &shard_requests_0_0_4(),
    );
    message_in(
        &fixtures,
        write,
        "shard-responses.cbor",
        &shard_responses_0_0_4(),
    );
}

/// What 0.0.4 adds to a `MANIFEST` file: a Replica whose committed Seq is advanced from outside
/// (CL6). A Replica that commits what it syncs leaves the field out, its file as v0.0.2's above.
#[test]
fn a_0_0_4_manifest_file_still_reads_and_is_written_the_same() {
    let name = "MANIFEST-000012";
    let mut expected = manifest();
    expected.replica.outside_commit = true;
    let path = fixtures(FIXTURES_0_0_4).join(name);
    if writing_0_0_4() {
        std::fs::create_dir_all(path.parent().unwrap()).unwrap();
        std::fs::write(&path, expected.encode()).unwrap();
    }
    let bytes = std::fs::read(&path).unwrap_or_else(|e| panic!("{name}: {e}"));
    let read = Manifest::decode(&bytes).unwrap_or_else(|e| panic!("{name}: {e}"));
    assert_eq!(value(&read), value(&expected), "{name}");
    assert!(expected.encode() == bytes, "{name}");
}

/// A page's token, one per line, as a client carries it from one Node to another, of either
/// release: of a Collection of one Replica, whole and partial, 40 and 56 hex digits, which 0.0.3
/// writes and reads alike; and what 0.0.4 adds, of a Collection of more than one Replica, which
/// names the Replica that answered for each Shard, none for one left out, written only at
/// cluster level 0.0.4 (clustering design section 9.4).
#[test]
fn a_page_s_token_reads_on_every_node_of_either_release() {
    let token = |coverage, replicas: Vec<u32>| Token {
        fingerprint: 0x5a1e_c7ed_0f1e_1d5e,
        position: 14,
        seed: 0x0193_1a2b_3c4d_7e5f,
        coverage,
        replicas,
    };
    let named = |n| node(n).as_u128() as u32;
    let tokens = [
        token(0, Vec::new()),
        token(0x0c0f_fee0_dec0_de00, Vec::new()),
        token(0, vec![named(1), named(2), named(3)]),
        token(0x0c0f_fee0_dec0_de00, vec![named(2), 0, named(1)]),
    ];
    let path = fixtures(FIXTURES_0_0_4).join("pagination-tokens");
    if writing_0_0_4() {
        let lines: Vec<String> = tokens.iter().map(Token::encode).collect();
        std::fs::write(&path, lines.join("\n") + "\n").unwrap();
    }
    let read = std::fs::read_to_string(&path).unwrap_or_else(|e| panic!("{e}"));
    let lines: Vec<&str> = read.lines().collect();
    assert_eq!(lines.len(), tokens.len());
    for (line, token) in lines.iter().zip(&tokens) {
        assert_eq!(Token::decode(line).as_ref(), Some(token), "{line}");
        assert_eq!(&token.encode(), line);
        // 0.0.3 reads a token of 40 or 56 hex digits, as many as one of one Replica holds.
        assert_eq!(
            matches!(line.len(), 40 | 56),
            token.replicas.is_empty(),
            "{line}"
        );
    }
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
    let (ask, shipped) = (&shard_requests_0_0_4()[0], &shard_responses_0_0_4()[0]);
    tolerates("a Secondary Replica's ask", ask, &["ShardOp/ShipReplica"]);
    tolerates("a part of the log for it", shipped, &["Ok/ShipReplica"]);
    let (beat, answered) = (&shard_requests_0_0_4()[1], &shard_responses_0_0_4()[2]);
    tolerates("a heartbeat", beat, &["ShardOp/Heartbeat"]);
    tolerates("its answer", answered, &["Ok/Heartbeat"]);
    tolerates("a chunk of a file", &file_copy(), &["0/FileRead", "1/Ok"]);
}

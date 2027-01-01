//! The shard service: the shard ops as messages, for a Coordinator to reach the Shards of a
//! Node through a [`Transport`] (clustering design sections 4 and 6). Each op has a request and
//! a response, CBOR on the wire. A message evolves by defaulted fields, and a decoder skips the
//! fields it does not know. [`ShardService`] answers them on the Node holding the Shards;
//! [`ShardClient`] sends them from the Coordinator. No `SearchView` crosses: each round of a
//! search names DocKeys, and one call to a Node names every Shard of the search it answers for
//! (section 6.2). An op that a Shard's Primary Replica serves carries the Primary term the caller
//! knows, and a Node that does not hold that Replica at that Primary term, as its Catalog places
//! it, refuses it, naming its Catalog version (section 6.1); a search's clauses, rerank, rescore
//! and fetch carry each Shard's, and are refused by a Node that does not hold an in-sync Replica
//! of it there.
use crate::catalog::{Catalog, CatalogStore, CollectionState, Level, ShardRange};
use crate::coordinator::{fenced, holds_in_sync, holds_primary, ApiError};
use crate::file_copy::Offered;
use crate::groups::{self, Groups, Hint};
use crate::host::{CollectionHost, ShardHost};
use crate::shard_ops::{self, append_error, Clauses, ShardJob};
use crate::transport::{CallError, Handler, Transport};
use serde::de::{DeserializeOwned, IgnoredAny};
use serde::{Deserialize, Serialize};
use std::collections::{BTreeSet, HashMap};
use std::future::Future;
use std::sync::{Arc, Mutex, Weak};
use std::time::{Duration, Instant};
use thoth_engine::config::EngineConfig;
use thoth_engine::log::{AppendError, Appended, Directory, Engine, Revision, ShardIdentity};
use thoth_engine::manifest::{DeleteJobStatus, Manifest};
use thoth_engine::schema::IndexState;
use thoth_engine::search::{ClauseLists, Filter};
use thoth_engine::vector::{Held, RowCodes, Sample};
use thoth_format::{DocKey, LogRecord, Put, RecordBody};
use thoth_replication::group::Replica;
use uuid::Uuid;

/// A shard op sent to a Node, by the Shards it names. Each is answered by the
/// [`ShardResponse`] of the same name, or by the op's [`ApiError`].
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub enum ShardRequest {
    Append {
        shard: ShardIdentity,
        /// The Shard's Primary term, as the caller knows it.
        #[serde(default)]
        primary_term: u64,
        op_id: Vec<u8>,
        /// Each mutation's frame, as the Canonical log holds it: the Node decodes it whole.
        mutations: Vec<Vec<u8>>,
        wait: Duration,
    },
    Get {
        shard: ShardIdentity,
        #[serde(default)]
        primary_term: u64,
        pk: Vec<u8>,
    },
    /// The clauses of each of `shards`, as one search (`shard_ops::search_shards`).
    Search {
        shards: Vec<ShardIdentity>,
        /// Each Shard's Primary term as the caller knows it, in their order; 0 past its end.
        #[serde(default)]
        primary_terms: Vec<u64>,
        clauses: Clauses,
        rerank: bool,
        /// Whether each Shard, replicated, may answer stale, flagged `failover`, in their order;
        /// false past its end (INVARIANTS.md RS10). Written only when one may, so a call that
        /// allows none encodes as before.
        #[serde(default, skip_serializing_if = "Vec::is_empty")]
        stale: Vec<bool>,
        /// Whether the answer brings each Shard's readiness hints, in their order, false past
        /// its end: for a replicated Shard the calling Node holds no Replica of
        /// (thoth-ng-5eyq.26.3). Written only when one does, and never below
        /// [`Level::REPLICATION`], as `stale`.
        #[serde(default, skip_serializing_if = "Vec::is_empty")]
        hints: Vec<bool>,
    },
    /// The empty search: each Shard's random set, drawn from its seed.
    SearchRandom {
        shards: Vec<(ShardIdentity, u64)>,
        #[serde(default)]
        primary_terms: Vec<u64>,
        top_k: usize,
        /// As `Search`'s.
        #[serde(default, skip_serializing_if = "Vec::is_empty")]
        stale: Vec<bool>,
        /// As `Search`'s.
        #[serde(default, skip_serializing_if = "Vec::is_empty")]
        hints: Vec<bool>,
    },
    /// The rerank of each Shard's keys, by key.
    Rerank {
        clauses: Clauses,
        keys: Vec<(ShardIdentity, Vec<DocKey>)>,
        #[serde(default)]
        primary_terms: Vec<u64>,
    },
    /// The rescore of each Shard's keys, by key.
    Rescore {
        clauses: Clauses,
        keys: Vec<(ShardIdentity, Vec<DocKey>)>,
        #[serde(default)]
        primary_terms: Vec<u64>,
    },
    /// The Revisions at each Shard's keys, by key.
    Fetch {
        keys: Vec<(ShardIdentity, Vec<DocKey>)>,
        #[serde(default)]
        primary_terms: Vec<u64>,
        /// Each Revision without its vectors, for a search that returns none (thoth-ng-yyyx.74).
        #[serde(default)]
        without_vectors: bool,
    },
    SubmitDeleteJob {
        shard: ShardIdentity,
        #[serde(default)]
        primary_term: u64,
        job_id: u64,
        filter: Filter,
        wait: Duration,
    },
    DeleteJobState {
        shard: ShardIdentity,
        #[serde(default)]
        primary_term: u64,
        job_id: u64,
    },
    DeleteJobs {
        shard: ShardIdentity,
        #[serde(default)]
        primary_term: u64,
    },
    PendingDeleteJobs {
        shard: ShardIdentity,
        #[serde(default)]
        primary_term: u64,
    },
    IndexStates {
        shard: ShardIdentity,
    },
    SampleVectors {
        shard: ShardIdentity,
        field_id: u16,
        want: [usize; 2],
        seed: u64,
    },
    /// What the Shard holds of a vector definition, for a Codebook training.
    VectorHeld {
        shard: ShardIdentity,
        field_id: u16,
    },
    /// The source's copy of the Shard for the destination of Move `move_id`, its files offered
    /// (clustering design section 8, step 2). Answered by the Coordinator of the source, which
    /// refuses it, naming its Catalog version, unless that Catalog lists the Move from there at
    /// its bootstrap.
    ExportShard {
        shard: ShardIdentity,
        move_id: u64,
    },
    /// The source of Move `move_id` stops serving the Shard's writes and gets, for good, and
    /// answers the last Seq it committed (clustering design section 8, step 4). Answered by the
    /// Coordinator of the source, which refuses it, naming its Catalog version, unless that
    /// Catalog lists the Move from there at its catch-up.
    HandOver {
        shard: ShardIdentity,
        move_id: u64,
    },
    /// How far the destination of Move `move_id` has gone: a count it raises at each file its
    /// copy finishes and each step it takes, which the Leader asks for to tell a stalled Move
    /// (clustering design section 8). Answered by the Coordinator of the destination.
    MoveProgress {
        shard: ShardIdentity,
        move_id: u64,
    },
    /// The next part of the copy Move `move_id`'s source made at Manifest `manifest_id`
    /// ([`ShardExported`]), answered by the source's Coordinator as `ExportShard` is.
    ExportPart {
        shard: ShardIdentity,
        move_id: u64,
        manifest_id: u64,
        part: ExportPart,
    },
    /// The Canonical log's frames from Seq `from`, a Batch's first, for the destination of Move
    /// `move_id`, which holds the log through `held` durably, `from - 1` or a part before it
    /// (clustering design section 8, step 3). Answered by the Coordinator of the source, which
    /// refuses it, naming its Catalog version, unless that Catalog lists the Move from there at
    /// its catch-up.
    ShipLog {
        shard: ShardIdentity,
        move_id: u64,
        from: u64,
        /// 0 from a release before it, which leaves the Move's pin where it is.
        #[serde(default)]
        held: u64,
    },
    /// What a Node holds of a replicated Shard, placed there or not, for an operator's call that
    /// starts its Replication group anew (INVARIANTS.md RS12). Answered by the Coordinator of the
    /// Node, whatever its Catalog says; never sent below [`Level::REPLICATION`]. `read` is the
    /// Collection's version as the call read it: a Node whose Catalog is behind it never says it
    /// holds nothing, as it may be about to start the group by a change it did not apply yet.
    ReplicaHeld {
        shard: ShardIdentity,
        read: u64,
    },
}

/// What a Node holds of a replicated Shard ([`ShardRequest::ReplicaHeld`]).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub enum Holding {
    /// No entry of it: no Replica, or one that holds none yet.
    Nothing {},
    /// A Replica whose state is lost there, or that its Engine refuses for what its files hold,
    /// and why: nothing opens it again.
    Lost { why: String },
    /// A Replica that does not run, and why: its disk failed as it opened, or it opens still, or
    /// is placed there and yet to. It may hold the Shard.
    NotOpen { why: String },
    /// A Replica's state, running, or kept there though the Catalog places it no more.
    State {
        /// The Shard incarnation it is of.
        shard_incarnation: u64,
        /// The Primary term and index of the last entry it holds, durable.
        last: (u64, u64),
        /// The Data Replicas of the last Membership it holds, committed or not, each half of a joint
        /// one: a majority of each elects and commits.
        data_replicas: Vec<BTreeSet<Uuid>>,
        /// The Seq its Shard applied through, where it is open.
        applied: Option<u64>,
        /// Whether it is its group's Primary Replica, as a majority of its Data Replicas confirms;
        /// none where its Replica does not run, or halted.
        leads: Option<bool>,
        /// Why its Replica halted, if it did, which it does again each time it opens
        /// (INVARIANTS.md RS2).
        halted: Option<String>,
    },
}

/// A part of a Move's copy streamed from its source (`coordinator/bootstrap.rs`), up to about
/// 4 MiB, or one entry or Batch past it; none past the end.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub enum ExportPart {
    /// A directory keyspace's entries through the export's snapshot past the key `after`
    /// (none: from its first), each its key then its value, each after its length as 4 bytes
    /// little-endian.
    Entries {
        directory: Directory,
        after: Option<Vec<u8>>,
    },
    /// The Canonical log's frames from Seq `from`, a Batch's first, through `through`, whole
    /// Batches one after the other.
    Frames { from: u64, through: u64 },
}

/// A Move's copy of a Shard as its source offers it ([`ShardRequest::ExportShard`]): the
/// pinned Manifest `M`, the committed Seq `L`, and every file `M` names, at the place `M` names
/// it. The `ops`, `pk` and `vis` keyspaces through one snapshot and the Canonical log's frames
/// past `M`'s last Pack through `L` are streamed ([`ShardRequest::ExportPart`]).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ShardExported {
    pub manifest: Manifest,
    pub through: u64,
    pub files: Vec<Offered>,
}

/// The answer to a [`ShardRequest`]. An op of several Shards answers each one's outcome, in
/// the order the request named them.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub enum ShardResponse {
    Append {
        appended: Appended,
    },
    Get {
        revision: Option<RevisionFrame>,
    },
    /// To `Search` and `SearchRandom`; with each Shard's Confirmation age, in milliseconds, when
    /// one is replicated (INVARIANTS.md RS9), and whether each answered stale, flagged
    /// `failover`, its age then that of the youngest Confirmation its view covers (RS10); and
    /// the readiness hints this Node holds of each Shard's Replicas the request's `hints` asks
    /// for, none at all without one (thoth-ng-5eyq.26.3). A Node of an earlier release reads
    /// none of them, nor a request's `stale` or `hints`: none is sent below
    /// [`Level::REPLICATION`] ([`for_level`]).
    Search {
        lists: Vec<Result<ClauseLists, ApiError>>,
        #[serde(default, skip_serializing_if = "Vec::is_empty")]
        confirmed: Vec<Option<u64>>,
        #[serde(default, skip_serializing_if = "Vec::is_empty")]
        failover: Vec<bool>,
        #[serde(default, skip_serializing_if = "Vec::is_empty")]
        hints: Vec<Vec<Hint>>,
    },
    Rerank {
        hits: Vec<Result<Vec<(DocKey, f32)>, ApiError>>,
    },
    Rescore {
        hits: Vec<Result<Vec<(DocKey, f64)>, ApiError>>,
    },
    Fetch {
        revisions: Vec<Result<FramedPart, ApiError>>,
    },
    SubmitDeleteJob {},
    DeleteJobState {
        status: Option<DeleteJobStatus>,
    },
    DeleteJobs {
        jobs: Vec<ShardJob>,
    },
    PendingDeleteJobs {
        job_ids: Vec<u64>,
    },
    IndexStates {
        states: Vec<(u64, IndexState)>,
    },
    SampleVectors {
        sample: SampleRows,
    },
    /// `thoth_engine::vector::Held`: entries, weight, version floor, and whether its Codebook
    /// was lost or drifted.
    VectorHeld {
        entries: u64,
        weight: u64,
        floor: u64,
        lost: bool,
        drifted: bool,
    },
    ExportShard {
        export: Box<ShardExported>,
    },
    HandOver {
        through: u64,
    },
    MoveProgress {
        progress: u64,
        /// The Seq the Replica there holds: none while it is not open, or from a release before
        /// it.
        #[serde(default)]
        held: Option<u64>,
        /// When the destination last appended a part of the Move's log, or ended its copy, on
        /// its clock, in ms since the Unix epoch; if it has not since its start, the commit time
        /// the last Batch its Replica holds carries, on the source's clock; none while that
        /// Replica is not open or holds no Batch, or from a release before it.
        #[serde(default)]
        appended_at_ms: Option<u64>,
        /// The Node answering: none from a release before it. Another than the Node asked
        /// answers at its address when that Node is lost and another took its name, as a pod
        /// recreated on an empty volume.
        #[serde(default)]
        node: Option<Uuid>,
        /// Why the Replica there, open at the Move's catch-up, cannot lead yet: none while it
        /// can, or from a release before it (`thoth-ng-yyyx.108`).
        #[serde(default)]
        waiting: Option<String>,
    },
    /// A CBOR byte string, as a `Vec<u8>` would go as an array of integers, and its BLAKE3
    /// hash, which the destination checks.
    ExportPart {
        bytes: ciborium::Value,
        hash: [u8; 32],
    },
    /// Whole Batches one after the other, as `ExportPart`'s bytes and hash, and the source's
    /// committed Seq when it read them.
    ShipLog {
        bytes: ciborium::Value,
        hash: [u8; 32],
        end: u64,
    },
    /// With the Node answering, as `MoveProgress`: another at the asked Node's address answers
    /// for itself.
    ReplicaHeld {
        node: Uuid,
        held: Holding,
    },
}

impl ShardRequest {
    /// The append of `mutations` as one Batch, each framed as the Canonical log holds it. A
    /// mutation the log cannot frame is refused as the Shard refuses it.
    pub fn append(
        shard: ShardIdentity,
        primary_term: u64,
        op_id: Vec<u8>,
        mutations: Vec<RecordBody>,
        wait: Duration,
    ) -> Result<Self, ApiError> {
        let framed = mutations.into_iter().map(|body| {
            frame(LogRecord { seq: 0, body }).map_err(|e| append_error(AppendError::Refused(e)))
        });
        Ok(Self::Append {
            shard,
            primary_term,
            op_id,
            mutations: framed.collect::<Result<_, _>>()?,
            wait,
        })
    }

    /// How long a write may wait at its Shard for the ingest limits; none for any other op.
    pub(crate) fn held_back(&self) -> Option<Duration> {
        match self {
            Self::Append { wait, .. } | Self::SubmitDeleteJob { wait, .. } => Some(*wait),
            _ => None,
        }
    }

    /// The Shards a search's round names, in its order, each one's outcome in the answer in
    /// that order ([`ShardResponse::refusals`]); none for an op of one Shard.
    pub fn named(&self) -> Vec<ShardIdentity> {
        match self {
            Self::Search { shards, .. } => shards.clone(),
            Self::SearchRandom { shards, .. } => shards.iter().map(|s| s.0).collect(),
            Self::Rerank { keys, .. } | Self::Rescore { keys, .. } | Self::Fetch { keys, .. } => {
                keys.iter().map(|k| k.0).collect()
            }
            _ => Vec::new(),
        }
    }

    /// The Shard of an op its Primary Replica serves, and the Primary term the op carries.
    pub fn primary_term(&mut self) -> Option<(ShardIdentity, &mut u64)> {
        match self {
            Self::Append {
                shard,
                primary_term,
                ..
            }
            | Self::Get {
                shard,
                primary_term,
                ..
            }
            | Self::SubmitDeleteJob {
                shard,
                primary_term,
                ..
            }
            | Self::DeleteJobState {
                shard,
                primary_term,
                ..
            }
            | Self::DeleteJobs {
                shard,
                primary_term,
            }
            | Self::PendingDeleteJobs {
                shard,
                primary_term,
            } => Some((*shard, primary_term)),
            _ => None,
        }
    }

    /// The op's name, its variant's, as the logs give it.
    pub fn op(&self) -> &'static str {
        match self {
            Self::Append { .. } => "Append",
            Self::Get { .. } => "Get",
            Self::Search { .. } => "Search",
            Self::SearchRandom { .. } => "SearchRandom",
            Self::Rerank { .. } => "Rerank",
            Self::Rescore { .. } => "Rescore",
            Self::Fetch { .. } => "Fetch",
            Self::SubmitDeleteJob { .. } => "SubmitDeleteJob",
            Self::DeleteJobState { .. } => "DeleteJobState",
            Self::DeleteJobs { .. } => "DeleteJobs",
            Self::PendingDeleteJobs { .. } => "PendingDeleteJobs",
            Self::IndexStates { .. } => "IndexStates",
            Self::SampleVectors { .. } => "SampleVectors",
            Self::VectorHeld { .. } => "VectorHeld",
            Self::ExportShard { .. } => "ExportShard",
            Self::HandOver { .. } => "HandOver",
            Self::MoveProgress { .. } => "MoveProgress",
            Self::ExportPart { .. } => "ExportPart",
            Self::ShipLog { .. } => "ShipLog",
            Self::ReplicaHeld { .. } => "ReplicaHeld",
        }
    }
}

impl ShardResponse {
    /// Each Shard's refusal in the answer to a search's round, `None` for one that answered, in
    /// the order the request named them ([`ShardRequest::named`]); none for an op of one Shard.
    pub fn refusals(&self) -> Vec<Option<&ApiError>> {
        match self {
            Self::Search { lists, .. } => lists.iter().map(|l| l.as_ref().err()).collect(),
            Self::Rerank { hits } => hits.iter().map(|h| h.as_ref().err()).collect(),
            Self::Rescore { hits } => hits.iter().map(|h| h.as_ref().err()).collect(),
            Self::Fetch { revisions } => revisions.iter().map(|r| r.as_ref().err()).collect(),
            _ => Vec::new(),
        }
    }

    pub fn appended(self) -> Result<Appended, ApiError> {
        match self {
            Self::Append { appended } => Ok(appended),
            _ => Err(unexpected()),
        }
    }

    pub fn revision(self) -> Result<Option<Revision>, ApiError> {
        match self {
            Self::Get { revision } => revision.map(RevisionFrame::revision).transpose(),
            _ => Err(unexpected()),
        }
    }

    pub fn submitted(self) -> Result<(), ApiError> {
        match self {
            Self::SubmitDeleteJob {} => Ok(()),
            _ => Err(unexpected()),
        }
    }

    pub fn delete_job_state(self) -> Result<Option<DeleteJobStatus>, ApiError> {
        match self {
            Self::DeleteJobState { status } => Ok(status),
            _ => Err(unexpected()),
        }
    }

    pub fn delete_jobs(self) -> Result<Vec<ShardJob>, ApiError> {
        match self {
            Self::DeleteJobs { jobs } => Ok(jobs),
            _ => Err(unexpected()),
        }
    }

    pub fn pending_delete_jobs(self) -> Result<Vec<u64>, ApiError> {
        match self {
            Self::PendingDeleteJobs { job_ids } => Ok(job_ids),
            _ => Err(unexpected()),
        }
    }

    pub fn sample(self) -> Result<Sample, ApiError> {
        match self {
            Self::SampleVectors { sample } => sample.sample(),
            _ => Err(unexpected()),
        }
    }

    pub fn held(self) -> Result<Held, ApiError> {
        match self {
            Self::VectorHeld {
                entries,
                weight,
                floor,
                lost,
                drifted,
            } => Ok(Held {
                entries,
                weight,
                floor,
                lost,
                drifted,
            }),
            _ => Err(unexpected()),
        }
    }
}

/// A shard op as the network between Nodes carries it: a variant of its own, so that none of the
/// other messages a Node serves (Raft's, joins, file reads) decodes as one, their variants
/// having other names. Sent over a borrowed request, received as an owned one.
#[derive(Serialize, Deserialize)]
pub(crate) enum Call<R> {
    ShardOp(R),
}

/// What a Node serves: the shard ops, answered by `serve`, and every other request through
/// `rest`.
pub fn handler<F, A>(serve: F, rest: Handler) -> Handler
where
    F: Fn(ShardRequest) -> A + Send + Sync + 'static,
    A: Future<Output = Result<ShardResponse, ApiError>> + Send + 'static,
{
    Arc::new(move |request: Vec<u8>| {
        let answer = match ciborium::from_reader::<Call<ShardRequest>, _>(&request[..]) {
            Ok(Call::ShardOp(op)) => serve(op),
            // A shard op this release cannot read, as one of an op it does not know.
            Err(e) if ciborium::from_reader::<Call<IgnoredAny>, _>(&request[..]).is_ok() => {
                let refused =
                    Err::<ShardResponse, _>(ApiError::Internal(format!("a shard request: {e}")));
                return Box::pin(std::future::ready(encode(&refused)));
            }
            Err(_) => return rest(request),
        };
        Box::pin(async move { encode(&answer.await) })
    })
}

/// `answer` as a Node of an earlier release than [`Level::REPLICATION`] reads it, where `catalog`
/// is below that level: [`ApiError::NotPrimaryReplica`] as `Misrouted`, which has it route the op
/// again once its Catalog is at this one's version, [`ApiError::NotEligible`] as
/// `ShardUnavailable`, and a search's answer without `confirmed`, `failover` and `hints`. As it
/// is at or above the level.
fn for_level(
    catalog: &Catalog,
    answer: Result<ShardResponse, ApiError>,
) -> Result<ShardResponse, ApiError> {
    if catalog.at_least(Level::REPLICATION) {
        return answer;
    }
    let known = |e| match e {
        ApiError::NotPrimaryReplica { .. } => ApiError::Misrouted(catalog.version),
        ApiError::NotEligible { .. } => ApiError::ShardUnavailable,
        e => e,
    };
    match answer.map_err(known)? {
        ShardResponse::Search { lists, .. } => Ok(ShardResponse::Search {
            lists: lists.into_iter().map(|l| l.map_err(known)).collect(),
            confirmed: Vec::new(),
            failover: Vec::new(),
            hints: Vec::new(),
        }),
        other => Ok(other),
    }
}

/// One Shard's part of a fetch on the wire: the Revision at each key, `None` where none is
/// current.
pub type FramedPart = Vec<(DocKey, Option<RevisionFrame>)>;

/// A Revision on the wire: its DocKey and its Put's frame, which the decode checks whole, as a
/// CBOR byte string, as `ExportPart`'s bytes (thoth-ng-yyyx.74).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct RevisionFrame {
    pub doc_key: DocKey,
    pub frame: ciborium::Value,
}

impl RevisionFrame {
    /// `r`'s frame, without its vectors if `without_vectors`.
    fn of(r: Revision, without_vectors: bool) -> Result<Self, ApiError> {
        let put = Put {
            pk: r.pk,
            vectors: if without_vectors {
                Vec::new()
            } else {
                r.vectors
            },
            payload_encoding: r.payload_encoding,
            payload: r.payload,
        };
        let record = LogRecord {
            seq: r.doc_key.put_seq,
            body: RecordBody::Put(put),
        };
        let frame = frame(record).map_err(|e| ApiError::Internal(e.to_string()))?;
        Ok(Self {
            doc_key: r.doc_key,
            frame: ciborium::Value::Bytes(frame),
        })
    }

    fn revision(self) -> Result<Revision, ApiError> {
        let ciborium::Value::Bytes(frame) = self.frame else {
            return Err(ApiError::Internal("a Revision's frame is not bytes".into()));
        };
        match LogRecord::decode_owned(frame) {
            Ok(LogRecord {
                body: RecordBody::Put(p),
                ..
            }) => Ok(Revision {
                doc_key: self.doc_key,
                pk: p.pk,
                payload_encoding: p.payload_encoding,
                payload: p.payload,
                vectors: p.vectors,
            }),
            Ok(_) => Err(ApiError::Internal("a Revision's frame is not a Put".into())),
            Err(e) => Err(ApiError::Internal(format!("a Revision's frame: {e}"))),
        }
    }
}

/// A Codebook training's sample on the wire (`Sample::into_parts`).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct SampleRows {
    pub dims: usize,
    pub train: RowCodes,
    pub holdout: RowCodes,
}

impl SampleRows {
    fn of(sample: Sample) -> Self {
        let (dims, [train, holdout]) = sample.into_parts();
        Self {
            dims,
            train,
            holdout,
        }
    }

    fn sample(self) -> Result<Sample, ApiError> {
        let parts = [self.train, self.holdout];
        Sample::from_parts(self.dims, parts)
            .ok_or_else(|| ApiError::Internal("a sample whose rows are not whole".into()))
    }
}

/// `record`'s frame: the Canonical log's encoding of it.
fn frame(record: LogRecord) -> Result<Vec<u8>, thoth_format::FormatError> {
    let mut out = Vec::new();
    record.encode(&mut out)?;
    Ok(out)
}

fn encode<T: Serialize>(message: &T) -> Vec<u8> {
    let mut out = Vec::new();
    ciborium::into_writer(message, &mut out).expect("a message encodes");
    out
}

fn decode<T: DeserializeOwned>(bytes: &[u8], what: &str) -> Result<T, ApiError> {
    ciborium::from_reader(bytes).map_err(|e| ApiError::Internal(format!("{what}: {e}")))
}

fn internal(e: tokio::task::JoinError) -> ApiError {
    ApiError::Internal(e.to_string())
}

async fn blocking<R: Send + 'static>(
    f: impl FnOnce() -> R + Send + 'static,
) -> Result<R, ApiError> {
    tokio::task::spawn_blocking(f).await.map_err(internal)
}

/// The shard ops of a Node's hosted Shards, served to Coordinators.
pub struct ShardService {
    pub hosts: Arc<Mutex<HashMap<Uuid, Arc<CollectionHost>>>>,
    pub engine: Engine,
    pub config: EngineConfig,
    /// This Node's Catalog, which an op its Shard's Primary Replica serves is checked against.
    pub catalog: Weak<CatalogStore>,
    /// The Replicas of this Node's replicated Shards, which serve their writes, gets and
    /// searches while they are the Primary Replica.
    pub groups: Arc<Groups>,
}

impl ShardService {
    /// The service as a Node's transport serves it: a request's bytes to its answer's.
    pub fn handler(self: Arc<Self>) -> Handler {
        let serve = move |request| {
            let service = Arc::clone(&self);
            async move {
                let answer = service.serve(request).await;
                match service.catalog.upgrade() {
                    Some(store) => for_level(&store.snapshot(), answer),
                    None => answer,
                }
            }
        };
        let other = Err::<ShardResponse, _>(ApiError::Internal("not a shard request".into()));
        let other = encode(&other);
        handler(
            serve,
            Arc::new(move |_| Box::pin(std::future::ready(other.clone()))),
        )
    }

    /// The hosted Shard `identity`; not hosted, it is unavailable.
    pub(crate) fn shard(&self, identity: ShardIdentity) -> Result<Arc<ShardHost>, ApiError> {
        let hosts = self.hosts.lock().unwrap_or_else(|p| p.into_inner());
        let host = hosts.get(&Uuid::from_u128(identity.collection_id));
        let shard = host.and_then(|h| h.shards.iter().find(|s| s.identity == identity));
        shard.cloned().ok_or(ApiError::ShardUnavailable)
    }

    /// `e`, the refusal of an op that [`Self::primary`] passed, as the routing Node takes it: a
    /// writer that refused the op as no longer the Primary Replica under its Primary term
    /// (`shard_ops::append_error`), as a Move's source fenced since the check (clustering design
    /// section 8), is a stale route, which names this Node's Catalog version.
    fn stale(&self, e: ApiError) -> ApiError {
        match (e, self.catalog.upgrade()) {
            (ApiError::ShardUnavailable, Some(store)) => {
                ApiError::Misrouted(store.snapshot().version)
            }
            (e, _) => e,
        }
    }

    /// The hosted Shard `identity` whose Delete jobs a job's state, the list or the pending ones
    /// read: where [`Self::served`] serves it; for a replicated Shard, this Node's host of it
    /// once its Replica answered as the Primary Replica and its Visibility generation caught up
    /// ([`groups::jobs_read`]), over the Replica generation the Replica serves ([`groups::hosted`]).
    async fn jobs_of(
        &self,
        identity: ShardIdentity,
        primary_term: u64,
    ) -> Result<Arc<ShardHost>, ApiError> {
        let replica = match self.served(identity, primary_term)? {
            Ok(host) => return Ok(host),
            Err(replica) => replica,
        };
        groups::jobs_read(&replica, (identity, self.groups.node())).await?;
        let host = self.shard(identity)?;
        groups::hosted(&host, &replica)?;
        Ok(host)
    }

    /// `shard`, unless its Replica has taken a Primary term later than `primary_term`
    /// ([`fenced`]): refused then, naming the Catalog's version.
    fn unfenced(
        &self,
        shard: Arc<ShardHost>,
        primary_term: u64,
    ) -> Result<Arc<ShardHost>, ApiError> {
        match fenced(&shard, primary_term) {
            false => Ok(shard),
            true => {
                let store = self.catalog.upgrade().ok_or(ApiError::ShardUnavailable)?;
                Err(ApiError::Misrouted(store.snapshot().version))
            }
        }
    }

    /// The hosted Shard `identity`, when this Node's Catalog holds its Collection active and, at
    /// `primary_term`, places here the Replica `holds` names; refused otherwise, naming the
    /// Catalog's version.
    fn placed(
        &self,
        identity: ShardIdentity,
        primary_term: u64,
        holds: fn(&ShardRange, Uuid) -> bool,
    ) -> Result<Arc<ShardHost>, ApiError> {
        let store = self.catalog.upgrade().ok_or(ApiError::ShardUnavailable)?;
        let (catalog, here) = (store.snapshot(), store.id());
        drop(store);
        let active = (catalog.collections.iter()).find(|c| {
            c.id.as_u128() == identity.collection_id && c.state == CollectionState::Active
        });
        let s = active.and_then(|c| c.shards.iter().find(|s| s.shard_id == identity.shard_id));
        match s.is_some_and(|s| s.primary_term == primary_term && holds(s, here)) {
            true => self.shard(identity),
            false => Err(ApiError::Misrouted(catalog.version)),
        }
    }

    /// Whether this Node hosts Shard `identity` with a Replication group: a Data Replica of it
    /// is placed here ([`ShardHost::replicated`]).
    fn replicated(&self, identity: ShardIdentity) -> bool {
        self.shard(identity).is_ok_and(|s| s.replicated)
    }

    /// Where a write, a get or a Delete job's op of Shard `identity` is served here: by the
    /// hosted Shard of one copy when this Node's Catalog places its Primary Replica here at
    /// `primary_term`, its Collection active, and the Replica has not taken a later Primary term
    /// ([`fenced`]); else by this Node's Replica of it if it is replicated and hosted here, which
    /// serves while it is the Primary Replica its group elected; refused otherwise, naming the
    /// Catalog's version (clustering design sections 6.1 and 8).
    fn served(
        &self,
        identity: ShardIdentity,
        primary_term: u64,
    ) -> Result<Result<Arc<ShardHost>, Arc<Replica>>, ApiError> {
        // The Catalog's check first, all a Shard of one copy pays.
        let refused = match self.placed(identity, primary_term, holds_primary) {
            Ok(shard) => return self.unfenced(shard, primary_term).map(Ok),
            Err(e) => e,
        };
        match self.replicated(identity) {
            true => Ok(Err(self.groups.replica(identity)?)),
            false => Err(refused),
        }
    }

    /// [`Self::in_sync`], each replicated Shard's Replica here running its group over the
    /// Shard hosted: any Replica serves a search, held to its Freshness bound once its view is
    /// taken ([`Self::fresh`]).
    fn searchable<T>(
        &self,
        parts: Vec<(ShardIdentity, T)>,
        primary_terms: &[u64],
    ) -> Result<Vec<(Arc<ShardHost>, T)>, ApiError> {
        let parts = self.in_sync(parts, primary_terms)?;
        for (shard, _) in parts.iter().filter(|(s, _)| s.replicated) {
            self.serves(shard)?;
        }
        Ok(parts)
    }

    /// Whether this Node's Replica of `shard`, replicated, runs its group over the Shard hosted.
    fn serves(&self, shard: &ShardHost) -> Result<(), ApiError> {
        let replica = self.groups.replica(shard.identity)?;
        groups::running(&replica, shard.identity)?;
        groups::hosted(shard, &replica)
    }

    /// Each of `shards`, which a search's clauses round names, in order: its host, or why it alone
    /// is refused, before its work: not open here, or, replicated, its Replica here not serving
    /// ([`Self::serves`]) or refused by `eligible`, given its place among them. The others answer
    /// (thoth-ng-5eyq.103: before, one Shard's Replica closing, or its state lost here, failed the
    /// round of every Shard asked with it). The round is refused whole on a stale route, naming the
    /// Catalog's version.
    fn each_searchable(
        &self,
        shards: &[ShardIdentity],
        primary_terms: &[u64],
        eligible: impl Fn(usize, &ShardHost) -> Result<(), ApiError>,
    ) -> Result<Vec<Result<Arc<ShardHost>, ApiError>>, ApiError> {
        let terms = primary_terms.iter().copied().chain(std::iter::repeat(0));
        let answers = |i: usize, host: Arc<ShardHost>| {
            if host.replicated {
                self.serves(&host)?;
                eligible(i, &host)?;
            }
            Ok(host)
        };
        (shards.iter().zip(terms).enumerate())
            .map(
                |(i, (shard, term))| match self.placed(*shard, term, holds_in_sync) {
                    Err(e @ ApiError::Misrouted(_)) => Err(e),
                    host => Ok(host.and_then(|host| answers(i, host))),
                },
            )
            .collect()
    }

    /// Whether this Node's Replica of `shard`, replicated, the `i`th a search names, holds a
    /// Confirmation within the bound at all ([`Groups::holds_confirmation`]), unless `stale` lets
    /// it answer stale: checked before a search's round.
    ///
    /// [`Groups::holds_confirmation`]: crate::groups::Groups::holds_confirmation
    fn holds_confirmation(
        &self,
        shard: &ShardHost,
        stale: &[bool],
        i: usize,
    ) -> Result<(), ApiError> {
        let replica = self.groups.replica(shard.identity)?;
        match stale.get(i).copied().unwrap_or(false) {
            true => Ok(()),
            false => self.groups.holds_confirmation(&replica, shard),
        }
    }

    /// Each of `shards`' clause lists, those of the ones not refused `lists`, in order, refused
    /// too where a replicated Shard's Replica here may not answer through the view taken
    /// ([`Groups::fresh`]), or answered stale where `stale` allows it; and each replicated Shard's
    /// Confirmation age, in milliseconds, and whether it answered stale, none at all without one.
    ///
    /// [`Groups::fresh`]: crate::groups::Groups::fresh
    fn fresh(
        &self,
        shards: &[Result<Arc<ShardHost>, ApiError>],
        lists: Vec<Result<ClauseLists, ApiError>>,
        stale: &[bool],
    ) -> SearchAnswer {
        let (mut ages, mut failover) = (vec![None; shards.len()], vec![false; shards.len()]);
        let mut lists = lists.into_iter();
        let lists = (shards.iter().enumerate())
            .map(|(i, shard)| {
                let shard = shard.as_ref().map_err(ApiError::clone)?;
                let lists = lists.next().expect("searched")?;
                if shard.replicated {
                    let replica = self.groups.replica(shard.identity)?;
                    let stale = stale.get(i).copied().unwrap_or(false);
                    (ages[i], failover[i]) =
                        self.groups
                            .fresh(&replica, shard, &lists.freshness, stale)?;
                }
                Ok(lists)
            })
            .collect();
        if ages.iter().all(Option::is_none) {
            ages.clear();
        }
        if !failover.contains(&true) {
            failover.clear();
        }
        (lists, ages, failover)
    }

    /// The readiness hints this Node holds of the Replicas of each of `shards` that `asked` asks
    /// for, in order, false past its end; none at all without one (thoth-ng-5eyq.26.3).
    fn hints(&self, shards: &[ShardIdentity], asked: &[bool]) -> Vec<Vec<Hint>> {
        let mut hints: Vec<Vec<Hint>> = (shards.iter().enumerate())
            .map(|(i, shard)| match asked.get(i) {
                Some(true) => self.groups.hints.of(*shard),
                _ => Vec::new(),
            })
            .collect();
        if hints.iter().all(Vec::is_empty) {
            hints.clear();
        }
        hints
    }

    /// The hosted Shards of `parts`, each where this Node holds an in-sync Replica of it at the
    /// Primary term `primary_terms` gives it, in their order, 0 past its end; refused otherwise,
    /// naming the Catalog's version (clustering design section 6.2).
    fn in_sync<T>(
        &self,
        parts: Vec<(ShardIdentity, T)>,
        primary_terms: &[u64],
    ) -> Result<Vec<(Arc<ShardHost>, T)>, ApiError> {
        let terms = primary_terms.iter().copied().chain(std::iter::repeat(0));
        (parts.into_iter().zip(terms))
            .map(|((identity, part), term)| Ok((self.placed(identity, term, holds_in_sync)?, part)))
            .collect()
    }

    /// Each op runs as the Coordinator runs it on its own Shards: the blocking ones off the
    /// async threads, a search's rounds under one turn.
    pub(crate) async fn serve(&self, request: ShardRequest) -> Result<ShardResponse, ApiError> {
        use ShardRequest as Q;
        use ShardResponse as A;
        let engine = self.engine.clone();
        Ok(match request {
            Q::Append {
                shard,
                primary_term,
                op_id,
                mutations,
                wait,
            } => {
                let (identity, served) = (shard, self.served(shard, primary_term)?);
                let decoded = mutations.into_iter().map(|frame| {
                    let record = LogRecord::decode_owned(frame);
                    record.map(|r| r.body).map_err(|e| {
                        ApiError::Internal(format!("a mutation's frame does not decode: {e}"))
                    })
                });
                let mutations = decoded.collect::<Result<_, _>>()?;
                let appended = match served {
                    Ok(shard) => {
                        let appended =
                            shard_ops::append(&shard, primary_term, op_id, mutations, wait);
                        appended.await.map_err(|e| self.stale(e))?
                    }
                    Err(replica) => {
                        let written = replica.write(op_id, mutations, wait).await;
                        let here = (identity, self.groups.node());
                        let written = written.map_err(|e| groups::write_error(&replica, here, e));
                        written?.appended
                    }
                };
                A::Append { appended }
            }
            Q::Get {
                shard,
                primary_term,
                pk,
            } => {
                let revision = match self.served(shard, primary_term)? {
                    Ok(shard) => blocking(move || shard_ops::get(&shard, &pk)).await??,
                    Err(replica) => {
                        let here = (shard, self.groups.node());
                        let revision = replica.get(&pk, groups::GET_WITHIN).await;
                        revision.map_err(|e| groups::get_error(&replica, here, e))?
                    }
                };
                let revision = revision.map(|r| RevisionFrame::of(r, false)).transpose()?;
                A::Get { revision }
            }
            Q::Search {
                shards,
                primary_terms,
                clauses,
                rerank,
                stale,
                hints,
            } => {
                // A replicated Shard's Replica not eligible for a vector search, or that holds no
                // Confirmation within the bound (unless it may answer stale), refuses that Shard's
                // round alone, before its work, so a partial search leaves only it out; its
                // Collection not in this Node's Catalog, it is not served unchecked.
                let eligible = |i, shard: &ShardHost| {
                    if clauses.vector.is_some() {
                        let catalog = self.catalog.upgrade().map(|store| store.snapshot());
                        let c = (catalog.as_deref())
                            .and_then(|c| crate::coordinator::locate(c, shard.identity));
                        let (c, _) = c.ok_or(ApiError::ShardUnavailable)?;
                        groups::eligible(shard, c, &clauses, self.groups.node())?;
                    }
                    self.holds_confirmation(shard, &stale, i)
                };
                let hosts = self.each_searchable(&shards, &primary_terms, eligible)?;
                let open: Vec<_> = hosts.iter().flatten().cloned().collect();
                let lists = blocking(move || {
                    let searched = shard_ops::search_shards(&engine, &open, &clauses, rerank);
                    (searched.into_iter())
                        .map(|s| s.map(|(_, lists)| lists))
                        .collect::<Vec<_>>()
                });
                let (lists, confirmed, failover) = self.fresh(&hosts, lists.await?, &stale);
                A::Search {
                    lists,
                    confirmed,
                    failover,
                    hints: self.hints(&shards, &hints),
                }
            }
            Q::SearchRandom {
                shards,
                primary_terms,
                top_k,
                stale,
                hints,
            } => {
                let (shards, seeds): (Vec<_>, Vec<_>) = shards.into_iter().unzip();
                let eligible = |i, shard: &ShardHost| self.holds_confirmation(shard, &stale, i);
                let hosts = self.each_searchable(&shards, &primary_terms, eligible)?;
                let open: Vec<_> = (hosts.iter().cloned().zip(seeds))
                    .filter_map(|(host, seed)| Some((host.ok()?, seed)))
                    .collect();
                let lists = blocking(move || {
                    engine.search_each(open, |(shard, seed)| {
                        shard_ops::search_random(shard, *seed, top_k).map(|(_, lists)| lists)
                    })
                });
                let (lists, confirmed, failover) = self.fresh(&hosts, lists.await?, &stale);
                A::Search {
                    lists,
                    confirmed,
                    failover,
                    hints: self.hints(&shards, &hints),
                }
            }
            Q::Rerank {
                clauses,
                keys,
                primary_terms,
            } => {
                let parts = self.searchable(keys, &primary_terms)?;
                let hits = blocking(move || {
                    engine.search_each(parts, |(shard, keys)| {
                        shard_ops::rerank_by_key(shard, clauses.clone(), keys.clone())
                    })
                });
                A::Rerank { hits: hits.await? }
            }
            Q::Rescore {
                clauses,
                keys,
                primary_terms,
            } => {
                let parts = self.searchable(keys, &primary_terms)?;
                let hits = blocking(move || {
                    engine.search_each(parts, |(shard, keys)| {
                        shard_ops::rescore_by_key(shard, clauses.clone(), keys.clone())
                    })
                });
                A::Rescore { hits: hits.await? }
            }
            Q::Fetch {
                keys,
                primary_terms,
                without_vectors,
            } => {
                // Each Shard's part at once, as the Coordinator reads its own Shards'.
                let reads: Vec<_> = (self.searchable(keys, &primary_terms)?.into_iter())
                    .map(|(shard, keys)| {
                        tokio::task::spawn_blocking(move || {
                            let read = thoth_engine::fs::for_search(|| {
                                shard_ops::fetch_by_key(&shard, keys)
                            })?;
                            let framed = |r| RevisionFrame::of(r, without_vectors);
                            (read.into_iter())
                                .map(|(key, r)| Ok((key, r.map(framed).transpose()?)))
                                .collect()
                        })
                    })
                    .collect();
                let mut revisions = Vec::with_capacity(reads.len());
                for read in reads {
                    revisions.push(read.await.map_err(internal)?);
                }
                A::Fetch { revisions }
            }
            Q::SubmitDeleteJob {
                shard,
                primary_term,
                job_id,
                filter,
                wait,
            } => {
                let config = &self.config;
                match self.served(shard, primary_term)? {
                    Ok(host) => {
                        let submitted =
                            shard_ops::submit_delete_job(&host, config, job_id, &filter, wait);
                        submitted.await.map_err(|e| self.stale(e))?;
                    }
                    // Its command through the group's history, as a write (INVARIANTS.md RS11).
                    Err(replica) => {
                        let (name, records) = shard_ops::delete_job_batch(config, job_id, &filter)?;
                        let written = replica.write_engine(&name, records, Some(wait)).await;
                        let here = (shard, self.groups.node());
                        written.map_err(|e| groups::write_error(&replica, here, e))?;
                    }
                }
                A::SubmitDeleteJob {}
            }
            Q::DeleteJobState {
                shard,
                primary_term,
                job_id,
            } => {
                let shard = self.jobs_of(shard, primary_term).await?;
                let read = blocking(move || shard_ops::delete_job_state(&shard, job_id));
                A::DeleteJobState {
                    status: read.await??,
                }
            }
            Q::DeleteJobs {
                shard,
                primary_term,
            } => A::DeleteJobs {
                jobs: shard_ops::delete_jobs(&*self.jobs_of(shard, primary_term).await?),
            },
            Q::PendingDeleteJobs {
                shard,
                primary_term,
            } => A::PendingDeleteJobs {
                job_ids: shard_ops::pending_delete_jobs(&*self.jobs_of(shard, primary_term).await?),
            },
            Q::IndexStates { shard } => A::IndexStates {
                states: shard_ops::index_states(&*self.shard(shard)?),
            },
            Q::SampleVectors {
                shard,
                field_id,
                want,
                seed,
            } => {
                let shard = self.shard(shard)?;
                let read =
                    blocking(move || shard_ops::sample_vectors(&shard, field_id, want, seed));
                A::SampleVectors {
                    sample: SampleRows::of(read.await??),
                }
            }
            Q::VectorHeld { shard, field_id } => {
                let held = shard_ops::vector_held(&*self.shard(shard)?, field_id)?;
                A::VectorHeld {
                    entries: held.entries,
                    weight: held.weight,
                    floor: held.floor,
                    lost: held.lost,
                    drifted: held.drifted,
                }
            }
            // Its files are offered on the Node's network, which the Coordinator holds.
            Q::ExportShard { .. }
            | Q::HandOver { .. }
            | Q::ExportPart { .. }
            | Q::MoveProgress { .. }
            | Q::ShipLog { .. } => {
                return Err(ApiError::Internal(
                    "a Move's op is the Coordinator's".into(),
                ))
            }
            Q::ReplicaHeld { .. } => {
                return Err(ApiError::Internal(
                    "what a Node holds of a Shard is its Coordinator's to say".into(),
                ))
            }
        })
    }
}

/// The shard ops of one Node, sent through a [`Transport`]: the Coordinator's side. Each
/// takes and returns what the shard op of its name does.
#[derive(Clone)]
pub struct ShardClient {
    transport: Arc<dyn Transport>,
    node: String,
}

fn unexpected() -> ApiError {
    ApiError::Internal("a shard answer to another request".into())
}

/// `outcomes`, one per Shard or part of `asked`, in their order.
fn each<T>(asked: usize, outcomes: Vec<T>) -> Result<Vec<T>, ApiError> {
    match outcomes.len() == asked {
        true => Ok(outcomes),
        false => Err(ApiError::Internal(format!(
            "{} shard outcomes for {asked} Shards",
            outcomes.len()
        ))),
    }
}

type Parts = Vec<(ShardIdentity, Vec<DocKey>)>;

/// A search round's answer: each Shard's clause lists, each replicated Shard's Confirmation age
/// in milliseconds, none at all without one, and whether each answered stale, none at all
/// without one ([`ShardResponse::Search`]).
pub type SearchAnswer = (
    Vec<Result<ClauseLists, ApiError>>,
    Vec<Option<u64>>,
    Vec<bool>,
);

/// A search round's answer through the transport: [`SearchAnswer`], and the readiness hints of
/// each Shard's Replicas its call asked for, none at all without one.
pub type SearchedAnswer = (SearchAnswer, Vec<Vec<Hint>>);

/// A shard op's call to another Node, logged at DEBUG when it ends, however it ends.
struct Ended<'a> {
    node: &'a str,
    op: &'static str,
    asked: Instant,
    outcome: &'static str,
}

impl Drop for Ended<'_> {
    fn drop(&mut self) {
        let (node, op, took, outcome) = (self.node, self.op, self.asked.elapsed(), self.outcome);
        tracing::debug!(
            node,
            op,
            ?took,
            outcome,
            "a shard op sent to another Node ended"
        );
    }
}

impl ShardClient {
    pub fn new(transport: Arc<dyn Transport>, node: &str) -> Self {
        Self {
            transport,
            node: node.to_owned(),
        }
    }

    /// The cluster address of the Node the calls go to.
    pub fn node(&self) -> &str {
        &self.node
    }

    /// [`Transport::while_gone`], of the Node the calls go to.
    pub(crate) async fn while_gone(&self) {
        self.transport.while_gone(&self.node).await
    }

    /// [`Self::ask`], a Node that gives no answer taken as an unavailable Shard.
    pub async fn call(&self, request: &ShardRequest) -> Result<ShardResponse, ApiError> {
        (self.ask(request).await).map_err(ApiError::or_unavailable)
    }

    /// `request`, answered by the Node, or [`ApiError::NotReached`].
    async fn ask(&self, request: &ShardRequest) -> Result<ShardResponse, ApiError> {
        (self.sent(request).await).unwrap_or(Err(ApiError::NotReached))
    }

    /// What the Node answers `request`, or why no answer came. Logged at DEBUG once it ends, with
    /// the op and how long it took: answered, failed, or dropped by its caller first, as at a
    /// deadline.
    pub(crate) async fn sent(
        &self,
        request: &ShardRequest,
    ) -> Result<Result<ShardResponse, ApiError>, CallError> {
        let mut ended = Ended {
            node: &self.node,
            op: request.op(),
            asked: Instant::now(),
            outcome: "dropped before its answer",
        };
        let answer = self
            .transport
            .call(&self.node, encode(&Call::ShardOp(request)));
        let answer = answer.await;
        ended.outcome = if answer.is_ok() { "answered" } else { "failed" };
        let answer = decode::<Result<ShardResponse, ApiError>>(&answer?, "a shard answer");
        Ok(answer.and_then(|answer| answer))
    }

    pub async fn append(
        &self,
        shard: ShardIdentity,
        primary_term: u64,
        op_id: Vec<u8>,
        mutations: Vec<RecordBody>,
        wait: Duration,
    ) -> Result<Appended, ApiError> {
        let request = ShardRequest::append(shard, primary_term, op_id, mutations, wait)?;
        self.call(&request).await?.appended()
    }

    pub async fn get(
        &self,
        shard: ShardIdentity,
        primary_term: u64,
        pk: Vec<u8>,
    ) -> Result<Option<Revision>, ApiError> {
        let request = ShardRequest::Get {
            shard,
            primary_term,
            pk,
        };
        self.call(&request).await?.revision()
    }

    pub async fn export(
        &self,
        shard: ShardIdentity,
        move_id: u64,
    ) -> Result<ShardExported, ApiError> {
        match self
            .call(&ShardRequest::ExportShard { shard, move_id })
            .await?
        {
            ShardResponse::ExportShard { export } => Ok(*export),
            _ => Err(unexpected()),
        }
    }

    /// The source of Move `move_id` stops serving `shard` ([`ShardRequest::HandOver`]); the
    /// last Seq it committed.
    pub async fn hand_over(&self, shard: ShardIdentity, move_id: u64) -> Result<u64, ApiError> {
        match self
            .call(&ShardRequest::HandOver { shard, move_id })
            .await?
        {
            ShardResponse::HandOver { through } => Ok(through),
            _ => Err(unexpected()),
        }
    }

    /// `part` of the copy of Move `move_id` at Manifest `manifest_id`, its hash checked.
    pub async fn export_part(
        &self,
        shard: ShardIdentity,
        (move_id, manifest_id): (u64, u64),
        part: ExportPart,
    ) -> Result<Vec<u8>, ApiError> {
        let request = ShardRequest::ExportPart {
            shard,
            move_id,
            manifest_id,
            part,
        };
        match self.call(&request).await? {
            ShardResponse::ExportPart {
                bytes: ciborium::Value::Bytes(bytes),
                hash,
            } if *blake3::hash(&bytes).as_bytes() == hash => Ok(bytes),
            ShardResponse::ExportPart { .. } => Err(ApiError::Internal(
                "a part of a Move's copy does not hash as its source sent it".into(),
            )),
            _ => Err(unexpected()),
        }
    }

    /// The source's log from Seq `from` for the destination of Move `move_id`, which holds it
    /// through `held` durably ([`ShardRequest::ShipLog`]), its hash checked: whole Batches, and
    /// the source's committed Seq when it read them.
    pub async fn ship_log(
        &self,
        shard: ShardIdentity,
        move_id: u64,
        (from, held): (u64, u64),
    ) -> Result<(Vec<u8>, u64), ApiError> {
        let request = ShardRequest::ShipLog {
            shard,
            move_id,
            from,
            held,
        };
        match self.call(&request).await? {
            ShardResponse::ShipLog {
                bytes: ciborium::Value::Bytes(bytes),
                hash,
                end,
            } if *blake3::hash(&bytes).as_bytes() == hash => Ok((bytes, end)),
            ShardResponse::ShipLog { .. } => Err(ApiError::Internal(
                "a part of a Move's log does not hash as its source sent it".into(),
            )),
            _ => Err(unexpected()),
        }
    }

    /// How far the destination of Move `move_id` has gone ([`ShardRequest::MoveProgress`]), the
    /// Seq its Replica of `shard` holds, if open, when it last appended a part of the log, and
    /// why its Replica cannot lead yet, if it cannot.
    pub async fn move_progress(
        &self,
        shard: ShardIdentity,
        move_id: u64,
    ) -> Result<(u64, Option<u64>, Option<u64>, Option<String>), ApiError> {
        match self
            .call(&ShardRequest::MoveProgress { shard, move_id })
            .await?
        {
            ShardResponse::MoveProgress {
                progress,
                held,
                appended_at_ms,
                waiting,
                ..
            } => Ok((progress, held, appended_at_ms, waiting)),
            _ => Err(unexpected()),
        }
    }

    /// What the Node reached holds of replicated Shard `shard`, its Collection read at version
    /// `read` ([`ShardRequest::ReplicaHeld`]), and its id.
    pub async fn replica_held(
        &self,
        shard: ShardIdentity,
        read: u64,
    ) -> Result<(Uuid, Holding), ApiError> {
        let asked = ShardRequest::ReplicaHeld { shard, read };
        match self.call(&asked).await? {
            ShardResponse::ReplicaHeld { node, held } => Ok((node, held)),
            _ => Err(unexpected()),
        }
    }

    /// Sends a harmless op over a connection made for it alone ([`Transport::call_fresh`]),
    /// waiting `wait` for the connection, then as long for the answer: `Ok` if a Node answers,
    /// with its id when it says it, and [`CallError::Unreachable`] only when no connection to it
    /// is made, so that a connection made before its host stopped is never taken for it running.
    pub async fn reach(
        &self,
        shard: ShardIdentity,
        move_id: u64,
        wait: Duration,
    ) -> Result<Option<Uuid>, CallError> {
        let ask = encode(&Call::ShardOp(&ShardRequest::MoveProgress {
            shard,
            move_id,
        }));
        let answer = self.transport.call_fresh(&self.node, ask, wait).await?;
        Ok(
            match decode::<Result<_, ApiError>>(&answer, "a shard answer") {
                Ok(Ok(ShardResponse::MoveProgress { node, .. })) => node,
                _ => None,
            },
        )
    }

    /// Each Shard's clause lists, each replicated Shard's Confirmation age in milliseconds, and
    /// whether each answered stale, as `stale` lets each ([`SearchAnswer`]); with the readiness
    /// hints of each Shard's Replicas `hints` asks for.
    pub async fn search(
        &self,
        shards: Vec<ShardIdentity>,
        primary_terms: Vec<u64>,
        clauses: Clauses,
        rerank: bool,
        (stale, hints): (Vec<bool>, Vec<bool>),
    ) -> Result<SearchedAnswer, ApiError> {
        let asked = shards.len();
        let request = ShardRequest::Search {
            shards,
            primary_terms,
            clauses,
            rerank,
            stale,
            hints,
        };
        self.searched(asked, &request).await
    }

    pub async fn search_random(
        &self,
        shards: Vec<(ShardIdentity, u64)>,
        primary_terms: Vec<u64>,
        top_k: usize,
        (stale, hints): (Vec<bool>, Vec<bool>),
    ) -> Result<SearchedAnswer, ApiError> {
        let asked = shards.len();
        let request = ShardRequest::SearchRandom {
            shards,
            primary_terms,
            top_k,
            stale,
            hints,
        };
        self.searched(asked, &request).await
    }

    async fn searched(
        &self,
        asked: usize,
        request: &ShardRequest,
    ) -> Result<SearchedAnswer, ApiError> {
        match self.ask(request).await? {
            ShardResponse::Search {
                lists,
                confirmed,
                failover,
                hints,
            } => Ok(((each(asked, lists)?, confirmed, failover), hints)),
            _ => Err(unexpected()),
        }
    }

    pub async fn rerank(
        &self,
        clauses: Clauses,
        keys: Parts,
        primary_terms: Vec<u64>,
    ) -> Result<Vec<Result<Vec<(DocKey, f32)>, ApiError>>, ApiError> {
        let asked = keys.len();
        let request = ShardRequest::Rerank {
            clauses,
            keys,
            primary_terms,
        };
        match self.ask(&request).await? {
            ShardResponse::Rerank { hits } => each(asked, hits),
            _ => Err(unexpected()),
        }
    }

    pub async fn rescore(
        &self,
        clauses: Clauses,
        keys: Parts,
        primary_terms: Vec<u64>,
    ) -> Result<Vec<Result<Vec<(DocKey, f64)>, ApiError>>, ApiError> {
        let asked = keys.len();
        let request = ShardRequest::Rescore {
            clauses,
            keys,
            primary_terms,
        };
        match self.ask(&request).await? {
            ShardResponse::Rescore { hits } => each(asked, hits),
            _ => Err(unexpected()),
        }
    }

    /// The Revisions at `keys`, without their vectors if `without_vectors`.
    pub async fn fetch(
        &self,
        keys: Parts,
        primary_terms: Vec<u64>,
        without_vectors: bool,
    ) -> Result<Vec<Result<FetchedPart, ApiError>>, ApiError> {
        let asked = keys.len();
        let request = ShardRequest::Fetch {
            keys,
            primary_terms,
            without_vectors,
        };
        let revisions = match self.ask(&request).await? {
            ShardResponse::Fetch { revisions } => each(asked, revisions)?,
            _ => return Err(unexpected()),
        };
        let revision = |(key, r): (DocKey, Option<RevisionFrame>)| {
            Ok((key, r.map(RevisionFrame::revision).transpose()?))
        };
        let part = |read: Vec<_>| read.into_iter().map(revision).collect();
        Ok(revisions.into_iter().map(|r| r.and_then(part)).collect())
    }

    pub async fn index_states(
        &self,
        shard: ShardIdentity,
    ) -> Result<Vec<(u64, IndexState)>, ApiError> {
        match self.call(&ShardRequest::IndexStates { shard }).await? {
            ShardResponse::IndexStates { states } => Ok(states),
            _ => Err(unexpected()),
        }
    }

    pub async fn sample_vectors(
        &self,
        shard: ShardIdentity,
        field_id: u16,
        want: [usize; 2],
        seed: u64,
    ) -> Result<Sample, ApiError> {
        let request = ShardRequest::SampleVectors {
            shard,
            field_id,
            want,
            seed,
        };
        self.call(&request).await?.sample()
    }
}

/// One Shard's part of a fetch: the Revision at each key, `None` where none is current.
pub type FetchedPart = Vec<(DocKey, Option<Revision>)>;

#[cfg(test)]
mod tests {
    use super::*;
    use ciborium::Value;
    use std::fmt::Debug;
    use std::ops::Bound;
    use thoth_engine::log::Ack;
    use thoth_engine::manifest::DeleteJobState;
    use thoth_engine::search::{
        FieldBoost, FilterValue, Freshness, IndexDefinition, Number, Rescore, SearchTimings,
        TextQuery,
    };
    use thoth_format::{encode_payload, InlineVector, Metric, PayloadEncoding};

    fn shard() -> ShardIdentity {
        ShardIdentity {
            tenant_id: 1,
            collection_id: 2 << 64,
            shard_id: 3,
        }
    }

    fn key(put_seq: u64) -> DocKey {
        DocKey {
            origin_shard_id: 3,
            put_seq,
        }
    }

    fn revision() -> Revision {
        Revision {
            doc_key: key(9),
            pk: b"doc-9".to_vec(),
            payload_encoding: PayloadEncoding::Cbor,
            payload: encode_payload(&[(1, Value::Text("a title".into()))]),
            vectors: vec![
                InlineVector::f32(4, vec![0.5, -1.0]),
                InlineVector::f32_rows(5, 2, 2, vec![1.0, 0.0, 0.0, 1.0]),
            ],
        }
    }

    fn clauses() -> Clauses {
        let range = Filter::Range {
            field_id: 3,
            lower: Bound::Included(Number::Int(2000)),
            upper: Bound::Excluded(Number::Float(2010.5)),
        };
        let lang = Filter::In {
            field_id: 2,
            values: vec![FilterValue::Text("en".into()), FilterValue::Bool(true)],
        };
        Clauses {
            text: Some(TextQuery {
                text: "disk-first search".into(),
                fields: vec![FieldBoost {
                    field_id: 1,
                    boost: 2.0,
                }],
            }),
            vector: Some((4, vec![0.5, -1.0], Some(8))),
            filter: Some(Filter::And(vec![lang, Filter::Not(Box::new(range))])),
            rescore: Some(Rescore::MaxSim {
                definition: IndexDefinition::multi_vector(5, 2, Metric::InnerProduct, 4),
                query_vectors: vec![1.0, 0.0],
                window: 20,
            }),
            top_k: 10,
            active: Some(vec![11, 12]),
        }
    }

    fn lists() -> ClauseLists {
        ClauseLists {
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
            timings: SearchTimings::default(),
        }
    }

    fn round_trip<T: Serialize + DeserializeOwned + PartialEq + Debug>(message: &T) {
        let decoded: T = decode(&encode(message), "a message").unwrap();
        assert_eq!(&decoded, message);
    }

    #[test]
    fn every_shard_op_has_messages_that_round_trip_through_cbor() {
        let wait = Duration::from_millis(1500);
        let keys = vec![(shard(), vec![key(1), key(2)])];
        let put = RecordBody::Put(Put {
            pk: revision().pk,
            vectors: revision().vectors,
            payload_encoding: PayloadEncoding::Cbor,
            payload: revision().payload,
        });
        let delete = RecordBody::DeleteById {
            pk: b"doc-1".to_vec(),
        };
        let mutations: Vec<Vec<u8>> = (vec![put.clone(), delete.clone()].into_iter())
            .map(|body| frame(LogRecord { seq: 0, body }).unwrap())
            .collect();
        let requests = [
            ShardRequest::Append {
                shard: shard(),
                primary_term: 3,
                op_id: b"op-1".to_vec(),
                mutations: mutations.clone(),
                wait,
            },
            ShardRequest::Get {
                shard: shard(),
                primary_term: 3,
                pk: b"doc-1".to_vec(),
            },
            ShardRequest::Search {
                shards: vec![shard(), shard()],
                primary_terms: vec![3, 0],
                clauses: clauses(),
                rerank: false,
                stale: vec![false, true],
                hints: vec![true, false],
            },
            ShardRequest::SearchRandom {
                shards: vec![(shard(), 42)],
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
                shard: shard(),
                primary_term: 3,
                job_id: 77,
                filter: clauses().filter.unwrap(),
                wait,
            },
            ShardRequest::DeleteJobState {
                shard: shard(),
                primary_term: 3,
                job_id: 77,
            },
            ShardRequest::DeleteJobs {
                shard: shard(),
                primary_term: 3,
            },
            ShardRequest::PendingDeleteJobs {
                shard: shard(),
                primary_term: 3,
            },
            ShardRequest::IndexStates { shard: shard() },
            ShardRequest::SampleVectors {
                shard: shard(),
                field_id: 4,
                want: [64, 8],
                seed: 7,
            },
            ShardRequest::VectorHeld {
                shard: shard(),
                field_id: 4,
            },
            ShardRequest::HandOver {
                shard: shard(),
                move_id: 12,
            },
            ShardRequest::MoveProgress {
                shard: shard(),
                move_id: 12,
            },
            ShardRequest::ShipLog {
                shard: shard(),
                move_id: 12,
                from: 42,
                held: 37,
            },
        ];
        requests.iter().for_each(round_trip);
        // A mutation's frame decodes to the mutation framed.
        let decoded = mutations.into_iter().map(LogRecord::decode_owned);
        let bodies: Vec<_> = decoded.map(|r| r.unwrap().body).collect();
        assert_eq!(bodies, [put, delete]);

        let frame = RevisionFrame::of(revision(), false).unwrap();
        let sample = SampleRows {
            dims: 2,
            train: (vec![0, 255, 7, 9], vec![(-1.0, 0.5), (0.0, 0.25)]),
            holdout: (vec![1, 2], vec![(0.5, 0.125)]),
        };
        let failed = ApiError::ShardFailed("the log's sync failed".into());
        let responses = [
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
                revision: Some(frame.clone()),
            },
            ShardResponse::Search {
                lists: vec![Ok(lists()), Err(ApiError::IndexNotReady("building".into()))],
                confirmed: Vec::new(),
                failover: Vec::new(),
                hints: Vec::new(),
            },
            ShardResponse::Search {
                lists: vec![Ok(lists()), Ok(lists())],
                confirmed: vec![Some(250), None],
                failover: vec![false, true],
                hints: vec![vec![(Uuid::from_u128(3), 400, ready())], Vec::new()],
            },
            ShardResponse::Rerank {
                hits: vec![Ok(vec![(key(1), 0.25)]), Err(failed.clone())],
            },
            ShardResponse::Rescore {
                hits: vec![Ok(vec![(key(1), 1.5)])],
            },
            ShardResponse::Fetch {
                revisions: vec![Ok(vec![(key(9), Some(frame.clone())), (key(8), None)])],
            },
            ShardResponse::SubmitDeleteJob {},
            ShardResponse::DeleteJobState {
                status: Some(DeleteJobStatus {
                    state: DeleteJobState::Completed,
                    resolved: Some(12),
                    finished_at_ms: Some(1_700_000_000_000),
                }),
            },
            ShardResponse::DeleteJobs {
                jobs: vec![ShardJob {
                    job_id: 77,
                    status: DeleteJobStatus {
                        state: DeleteJobState::Pending,
                        resolved: Some(3),
                        finished_at_ms: None,
                    },
                    predicate: Some(vec![1, 2, 3]),
                }],
            },
            ShardResponse::PendingDeleteJobs { job_ids: vec![77] },
            ShardResponse::IndexStates {
                states: vec![(11, IndexState::Active), (12, IndexState::Backfilling)],
            },
            ShardResponse::SampleVectors {
                sample: sample.clone(),
            },
            ShardResponse::VectorHeld {
                entries: 100,
                weight: 100,
                floor: 2,
                lost: true,
                drifted: false,
            },
            ShardResponse::HandOver { through: 41 },
            ShardResponse::MoveProgress {
                progress: 3,
                held: Some(40),
                appended_at_ms: Some(1_700_000_000_000),
                node: Some(Uuid::from_u128(7)),
                waiting: Some("definition 3 is not Active on it".into()),
            },
            ShardResponse::ShipLog {
                bytes: ciborium::Value::Bytes(vec![1, 2, 3]),
                hash: *blake3::hash(&[1, 2, 3]).as_bytes(),
                end: 44,
            },
        ];
        for response in responses {
            round_trip(&Ok::<_, ApiError>(response));
        }
        let refusals = [
            failed,
            ApiError::Backpressure {
                retry_after_secs: 3,
            },
            ApiError::ShardUnavailable,
            ApiError::Misrouted(12),
        ];
        for refusal in refusals {
            round_trip(&Err::<ShardResponse, _>(refusal));
        }
        // What a Revision's frame and a sample's rows carry comes back whole, and rows that
        // are not whole are refused.
        assert_eq!(frame.clone().revision().unwrap(), revision());
        // A frame goes as a CBOR byte string, not one integer per byte; a fetch for a search
        // that returns no vectors leaves them out.
        let ciborium::Value::Bytes(bytes) = &frame.frame else {
            panic!("{frame:?}")
        };
        assert!(encode(&frame).len() < bytes.len() + 64);
        let bare = RevisionFrame::of(revision(), true).unwrap();
        let without = Revision {
            vectors: Vec::new(),
            ..revision()
        };
        assert_eq!(bare.revision().unwrap(), without);
        assert_eq!(SampleRows::of(sample.clone().sample().unwrap()), sample);
        let torn = SampleRows { dims: 3, ..sample };
        assert!(torn.sample().is_err());
    }

    #[test]
    fn a_search_round_names_its_shards_in_the_order_its_answer_gives_their_outcomes() {
        let other = ShardIdentity {
            shard_id: 4,
            ..shard()
        };
        let random = ShardRequest::SearchRandom {
            shards: vec![(shard(), 1), (other, 2)],
            primary_terms: Vec::new(),
            top_k: 1,
            stale: Vec::new(),
            hints: Vec::new(),
        };
        assert_eq!(random.named(), [shard(), other]);
        let fetch = ShardRequest::Fetch {
            keys: vec![(other, vec![key(1)])],
            primary_terms: Vec::new(),
            without_vectors: false,
        };
        assert_eq!(fetch.named(), [other]);
        let rescore = ShardRequest::Rescore {
            clauses: clauses(),
            keys: vec![(other, vec![key(1)]), (shard(), vec![key(2)])],
            primary_terms: Vec::new(),
        };
        assert_eq!(rescore.named(), [other, shard()]);
        let get = ShardRequest::Get {
            shard: shard(),
            primary_term: 0,
            pk: Vec::new(),
        };
        assert_eq!(get.named(), []);
        let failed = ApiError::ShardFailed("the log's sync failed".into());
        let answer = ShardResponse::Search {
            lists: vec![Ok(lists()), Err(failed.clone())],
            confirmed: Vec::new(),
            failover: Vec::new(),
            hints: Vec::new(),
        };
        assert_eq!(answer.refusals(), [None, Some(&failed)]);
    }

    /// The map `depth` maps down `value`, each the value of the one entry of the one above:
    /// at 1 a variant's fields, at 2 `Ok`'s variant's.
    fn fields(value: &mut Value, depth: usize) -> &mut Vec<(Value, Value)> {
        let Value::Map(entries) = value else {
            panic!("{value:?}")
        };
        match depth {
            0 => entries,
            _ => fields(&mut entries[0].1, depth - 1),
        }
    }

    #[test]
    fn a_message_carrying_a_field_this_release_does_not_know_decodes() {
        let unknown = || (Value::Text("lease".into()), Value::Integer(7.into()));
        // A newer Node's request carries a field this release does not know, and its Shard
        // identity one too.
        let get = ShardRequest::Get {
            shard: shard(),
            primary_term: 2,
            pk: b"doc-1".to_vec(),
        };
        let mut value = Value::serialized(&get).unwrap();
        let get_fields = fields(&mut value, 1);
        get_fields.push(unknown());
        fields(&mut get_fields[0].1, 0).push(unknown());
        assert_eq!(decode::<ShardRequest>(&encode(&value), "").unwrap(), get);
        // An older one's carries no Primary term: it is the first, 0.
        fields(&mut value, 1).retain(|(k, _)| *k != Value::Text("primary_term".into()));
        let ShardRequest::Get { primary_term, .. } = decode(&encode(&value), "").unwrap() else {
            panic!("a get")
        };
        assert_eq!(primary_term, 0);
        // And its answer.
        let answer = Ok::<_, ApiError>(ShardResponse::IndexStates {
            states: vec![(11, IndexState::Active)],
        });
        let mut value = Value::serialized(&answer).unwrap();
        fields(&mut value, 2).push(unknown());
        let decoded = decode::<Result<ShardResponse, ApiError>>(&encode(&value), "").unwrap();
        assert_eq!(decoded, answer);
    }

    #[test]
    fn a_node_serves_shard_ops_beside_its_other_messages() {
        let rest: Handler =
            Arc::new(|request| Box::pin(async move { [b"rest:".to_vec(), request].concat() }));
        let served = handler(
            |request: ShardRequest| async move {
                match request {
                    ShardRequest::Get { primary_term, .. } => {
                        Err(ApiError::Misrouted(primary_term))
                    }
                    _ => Err(ApiError::ShardUnavailable),
                }
            },
            rest,
        );
        let rt = tokio::runtime::Builder::new_current_thread()
            .build()
            .unwrap();
        let get = ShardRequest::Get {
            shard: shard(),
            primary_term: 4,
            pk: b"doc-1".to_vec(),
        };
        let answer = rt.block_on(served(encode(&Call::ShardOp(&get))));
        let answer = decode::<Result<ShardResponse, ApiError>>(&answer, "").unwrap();
        assert_eq!(answer, Err(ApiError::Misrouted(4)));
        // Another message, as a Raft group's, goes on; a shard op this release cannot read is
        // answered as one.
        let other = encode(&Value::Map(vec![(
            "Append".into(),
            Value::Integer(1.into()),
        )]));
        let passed = rt.block_on(served(other.clone()));
        assert_eq!(passed, [b"rest:".to_vec(), other].concat());
        let unknown = Value::Map(vec![("Truncate".into(), Value::Integer(1.into()))]);
        let unknown = encode(&Value::Map(vec![("ShardOp".into(), unknown)]));
        let answer = rt.block_on(served(unknown));
        let answer = decode::<Result<ShardResponse, ApiError>>(&answer, "").unwrap();
        assert!(matches!(answer, Err(ApiError::Internal(_))), "{answer:?}");
    }

    /// A Catalog at version 9 at the cluster level 0.0.3, below [`Level::REPLICATION`].
    fn below_replication() -> Catalog {
        Catalog {
            version: 9,
            level: Some(Level(0, 0, 3)),
            ..Default::default()
        }
    }

    const REFUSED: ShardIdentity = ShardIdentity {
        tenant_id: 1,
        collection_id: 7,
        shard_id: 1,
    };

    fn not_primary() -> ApiError {
        ApiError::NotPrimaryReplica {
            shard: REFUSED,
            from: Uuid::from_u128(2),
            leader: None,
            term: 3,
            unproposed: false,
        }
    }

    fn not_eligible() -> ApiError {
        ApiError::NotEligible {
            shard: REFUSED,
            from: Uuid::from_u128(2),
            why: "no Confirmation".into(),
        }
    }

    /// thoth-ng-5eyq.26.1: below the level of the release that adds it, a Node sends
    /// `NotPrimaryReplica` as `Misrouted`, naming its Catalog's version, which a Node of an
    /// earlier release reads, in a write's answer and in a search's alike.
    #[test]
    fn not_primary_replica_is_sent_as_misrouted_below_the_replication_level() {
        let mut catalog = below_replication();
        assert_eq!(
            for_level(&catalog, Err(not_primary())),
            Err(ApiError::Misrouted(9))
        );
        let search = |lists| ShardResponse::Search {
            lists,
            confirmed: Vec::new(),
            failover: Vec::new(),
            hints: Vec::new(),
        };
        let answered = for_level(&catalog, Ok(search(vec![Err(not_primary())])));
        assert_eq!(answered, Ok(search(vec![Err(ApiError::Misrouted(9))])));
        catalog.level = Some(Level::REPLICATION);
        assert_eq!(for_level(&catalog, Err(not_primary())), Err(not_primary()));
    }

    /// thoth-ng-5eyq.26.1: below the level of the release that adds it, a Node sends
    /// `NotEligible` as `ShardUnavailable`, which a Node of an earlier release reads.
    #[test]
    fn not_eligible_is_sent_as_shard_unavailable_below_the_replication_level() {
        let mut catalog = below_replication();
        let search = |lists| ShardResponse::Search {
            lists,
            confirmed: Vec::new(),
            failover: Vec::new(),
            hints: Vec::new(),
        };
        let answered = for_level(&catalog, Ok(search(vec![Err(not_eligible())])));
        assert_eq!(answered, Ok(search(vec![Err(ApiError::ShardUnavailable)])));
        assert_eq!(
            for_level(&catalog, Err(not_eligible())),
            Err(ApiError::ShardUnavailable)
        );
        catalog.level = Some(Level::REPLICATION);
        let answered = for_level(&catalog, Ok(search(vec![Err(not_eligible())])));
        assert_eq!(answered, Ok(search(vec![Err(not_eligible())])));
    }

    /// thoth-ng-5eyq.26.1: below the level of the release that adds them, a search's answer
    /// carries no Confirmation age nor stale flag; nor readiness hints (thoth-ng-5eyq.26.3).
    #[test]
    fn a_search_s_confirmation_ages_and_stale_flags_are_not_sent_below_the_replication_level() {
        let mut catalog = below_replication();
        let search = |confirmed, failover, hints| ShardResponse::Search {
            lists: vec![Err(ApiError::ShardUnavailable)],
            confirmed,
            failover,
            hints,
        };
        let hinted = || vec![vec![(Uuid::from_u128(3), 400, ready())]];
        let answered = for_level(&catalog, Ok(search(vec![Some(5)], vec![true], hinted())));
        assert_eq!(answered, Ok(search(Vec::new(), Vec::new(), Vec::new())));
        catalog.level = Some(Level::REPLICATION);
        let answered = for_level(&catalog, Ok(search(vec![Some(5)], vec![true], hinted())));
        assert_eq!(answered, Ok(search(vec![Some(5)], vec![true], hinted())));
    }

    /// A Replica's readiness hint.
    fn ready() -> groups::Ready {
        groups::Ready {
            generation: 0,
            applied: 12,
            covered: 10,
            confirmed: Some(250),
            building: Vec::new(),
            codebooks: vec![(7, 2)],
        }
    }
}

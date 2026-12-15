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
use crate::catalog::{CatalogStore, CollectionState, ShardRange};
use crate::coordinator::{
    answers_gets, catalog_current, failing_over, fenced, holds_in_sync, holds_primary, locate,
    serves_searches, taken_over, takes_writes, ApiError,
};
use crate::file_copy::Offered;
use crate::host::{CollectionHost, ShardHost};
use crate::shard_ops::{self, append_error, Clauses, ShardJob};
use crate::transport::{CallError, Handler, Transport};
use serde::de::{DeserializeOwned, IgnoredAny};
use serde::{Deserialize, Serialize};
use std::collections::HashMap;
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
        /// Whether each Shard, in their order, false past its end, is read even from a
        /// Secondary Replica past its freshness target: the least lagging, the caller having
        /// found none within it to answer (`thoth-ng-6xc9.18`). New in 0.0.4: sent only for a
        /// Collection of more than one Replica, which only a cluster at level 0.0.4 or above
        /// holds; left out when empty, so every other op is encoded as before.
        #[serde(default, skip_serializing_if = "Vec::is_empty")]
        lagging: Vec<bool>,
    },
    /// The empty search: each Shard's random set, drawn from its seed.
    SearchRandom {
        shards: Vec<(ShardIdentity, u64)>,
        #[serde(default)]
        primary_terms: Vec<u64>,
        top_k: usize,
        /// As `Search`'s.
        #[serde(default, skip_serializing_if = "Vec::is_empty")]
        lagging: Vec<bool>,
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
    /// The Canonical log's frames from Seq `from`, a Batch's first, for the Secondary Replica
    /// on Node `node`, which holds the log through `held` durably, `from - 1`, and committed
    /// through `committed` (clustering design section 9). Answered by the Coordinator of the
    /// Primary Replica, which refuses it, naming its Catalog version, unless that Catalog names
    /// it the Primary Replica and `node` a Secondary Replica, and which holds it while it has
    /// nothing past `held` to ship and has committed nothing past `committed`, for a while.
    /// `serves` is the version of the Collection as the Secondary Replica's Catalog holds it,
    /// if it serves every active definition and Codebook version the Collection names there:
    /// its admission to the In-sync set checks it (`Change::InSync`). `primary_term` is the
    /// Secondary Replica's: under another than the Primary Replica's own, `held` was seen under
    /// another log, so the ask is refused, naming the Catalog version, and counts for neither its
    /// commit nor its admission (CL5). New in 0.0.4: sent only for a Collection of more than one
    /// Replica, which only a cluster at level 0.0.4 or above holds.
    ShipReplica {
        shard: ShardIdentity,
        node: Uuid,
        from: u64,
        held: u64,
        committed: u64,
        serves: Option<u64>,
        primary_term: u64,
    },
    /// Node `node`'s heartbeat to the Node holding the Primary Replica of each of `shards`, of
    /// which it holds a Secondary Replica: it renews the lease each grants that Primary Replica
    /// from `stamp` under `epoch`, the ones the answer to its last heartbeat carried, 0 for none
    /// (clustering design section 9.3, CL12). One per pair of Nodes, whatever the Shards.
    /// Answered by the Coordinator. New in 0.0.4: sent only for Shards of a Collection of more
    /// than one Replica, which only a cluster at level 0.0.4 or above holds.
    Heartbeat {
        node: Uuid,
        epoch: u64,
        stamp: u64,
        shards: Vec<ShardIdentity>,
    },
    /// The Indexing lag of the Replica of `shard` here, which the Leader asks of each in-sync
    /// Replica it may name the Primary Replica (clustering design section 9.3). New in 0.0.4:
    /// sent only for a Collection of more than one Replica, which only a cluster at level 0.0.4
    /// or above holds.
    IndexingLag {
        shard: ShardIdentity,
    },
    /// Node `node`, stopping, has applied the Catalog change that took its Replica of `shard` out
    /// of the In-sync set it was in under Primary term `primary_term`, which left the Shard at
    /// Primary term `now`: the same for its removal from the set, a later one for a change of
    /// Primary Replica replacing it. So it serves the Shard no more, no get and no search. Sent
    /// to the Shard's Primary Replica under `now` (clustering design section 9.3,
    /// `thoth-ng-6xc9.90`, `thoth-ng-6xc9.91`): its commit waits on that Replica no more (CL13),
    /// and named in its place, it waits out no lease it granted that one (CL12). Answered by the
    /// Coordinator. New in 0.0.4: sent only for a Collection of more than one Replica, which
    /// only a cluster at level 0.0.4 or above holds.
    Left {
        shard: ShardIdentity,
        node: Uuid,
        primary_term: u64,
        now: u64,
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
    /// To `Search` and `SearchRandom`.
    Search {
        lists: Vec<Result<ClauseLists, ApiError>>,
        /// Whether each Shard, in the order of `lists`, was read on a Replica whose Primary
        /// Replica is lost or being replaced, or on a Primary Replica that has not committed its
        /// Primary term marker ([`failing_over`], `thoth-ng-6xc9.84`); empty when
        /// none was. New in 0.0.4: set only for a Collection of more than one Replica, which
        /// only a cluster at level 0.0.4 or above holds.
        #[serde(default, skip_serializing_if = "Vec::is_empty")]
        failover: Vec<bool>,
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
    /// `ShipLog`'s, and the Primary term of the Primary Replica that read them, under which the
    /// Secondary Replica appends them (CL5).
    ShipReplica {
        bytes: ciborium::Value,
        hash: [u8; 32],
        end: u64,
        primary_term: u64,
    },
    /// The answering Node's monotonic clock, in ms, and the epoch that names its process's
    /// readings (`Clock::monotonic_epoch`): the stamp the next heartbeat renews from. And the
    /// Shards, their Primary Replica on the answering Node and a Secondary Replica on the
    /// asking one, whose lease the asking Node is not to grant, their Primary Replica's writer
    /// stuck (`thoth-ng-6xc9.115`); left out when empty.
    Heartbeat {
        epoch: u64,
        stamp: u64,
        #[serde(default, skip_serializing_if = "Vec::is_empty")]
        withheld: Vec<ShardIdentity>,
    },
    /// The Replica's Indexing lag, in ms.
    IndexingLag {
        lag_ms: u64,
    },
    Left {},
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
            Self::ShipReplica { .. } => "ShipReplica",
            Self::Heartbeat { .. } => "Heartbeat",
            Self::IndexingLag { .. } => "IndexingLag",
            Self::Left { .. } => "Left",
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

/// The Shards of a search's clauses round read here, each with its part, each one's refusal by
/// their order, none for those read, and whether each read is one whose Primary Replica is lost
/// or being replaced, empty when none is ([`ShardService::readable`]).
type Readable<T> = (Vec<(Arc<ShardHost>, T)>, Vec<Option<ApiError>>, Vec<bool>);

/// A round's answer for each Shard it names, in their order: its refusal in `refused`, or, for
/// each Shard read, the next of `searched` ([`ShardService::readable`]).
fn in_place<T>(
    refused: Vec<Option<ApiError>>,
    searched: impl IntoIterator<Item = Result<T, ApiError>>,
) -> Vec<Result<T, ApiError>> {
    let mut searched = searched.into_iter();
    let answer = |refused: Option<ApiError>| match refused {
        Some(e) => Err(e),
        None => searched.next().expect("one answer per Shard read"),
    };
    refused.into_iter().map(answer).collect()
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
    /// `server.replica_lag_timeout`, which bounds how long a Secondary Replica out of touch with
    /// its Primary Replica serves searches ([`serves_searches`]).
    pub replica_lag_timeout: Duration,
}

impl ShardService {
    /// The service as a Node's transport serves it: a request's bytes to its answer's.
    pub fn handler(self: Arc<Self>) -> Handler {
        let serve = move |request| {
            let service = Arc::clone(&self);
            async move { service.serve(request).await }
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

    /// The hosted Shard `identity`, when this Node's Catalog places its Primary Replica here at
    /// `primary_term`, its Collection active, and the Replica has not taken a later Primary term
    /// ([`fenced`]); refused otherwise, naming the Catalog's version (clustering design sections
    /// 6.1 and 8).
    fn primary(
        &self,
        identity: ShardIdentity,
        primary_term: u64,
    ) -> Result<Arc<ShardHost>, ApiError> {
        let shard = self.placed(identity, primary_term, holds_primary)?;
        match fenced(&shard, primary_term) {
            false => Ok(shard),
            true => {
                let store = self.catalog.upgrade().ok_or(ApiError::ShardUnavailable)?;
                Err(ApiError::Misrouted(store.snapshot().version))
            }
        }
    }

    /// Refuses a write to Shard `identity` while this Node's Catalog gives it an In-sync set
    /// smaller than its Collection's `min_in_sync` ([`takes_writes`]).
    fn takes_writes(&self, identity: ShardIdentity) -> Result<(), ApiError> {
        let store = self.catalog.upgrade().ok_or(ApiError::ShardUnavailable)?;
        let catalog = store.snapshot();
        locate(&catalog, identity).map_or(Ok(()), |(c, at)| takes_writes(c, at))
    }

    /// Refuses a get at the Primary Replica `host` of Shard `identity` unless it holds a lease
    /// from each other member of its In-sync set, as this Node's Catalog gives it
    /// ([`answers_gets`]).
    fn answers_gets(&self, identity: ShardIdentity, host: &ShardHost) -> Result<(), ApiError> {
        let store = self.catalog.upgrade().ok_or(ApiError::ShardUnavailable)?;
        let catalog = store.snapshot();
        locate(&catalog, identity).map_or(Ok(()), |(c, at)| answers_gets(c, at, host))
    }

    /// Refuses a write at the Primary Replica `host` of Shard `identity` until it has taken the
    /// role, as this Node's Catalog gives the Shard ([`taken_over`]): its writer would refuse
    /// it, and the routing Node holds it as it holds a stale route, answering `failover`.
    fn taken_over(&self, identity: ShardIdentity, host: &ShardHost) -> Result<(), ApiError> {
        let store = self.catalog.upgrade().ok_or(ApiError::ShardUnavailable)?;
        let catalog = store.snapshot();
        locate(&catalog, identity).map_or(Ok(()), |(c, at)| taken_over(c, at, host))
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

    /// The hosted Shards of `parts`, each where this Node holds an in-sync Replica of it at the
    /// Primary term `primary_terms` gives it, in their order, 0 past its end; refused otherwise
    /// (clustering design section 6.2). A search's later rounds read what its clauses round
    /// ranked there ([`Self::readable`]), as this Node's own Shards do through views pinned at
    /// it, so contact lost meanwhile fails none of them (section 9.4).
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

    /// A search's clauses round's `parts` as [`Self::in_sync`] gives them, each served only by
    /// a Replica that serves searches ([`serves_searches`]), refused unavailable otherwise, as a
    /// Secondary Replica out of touch with its Primary Replica: the caller reads another
    /// Replica. But a Secondary Replica past its freshness target that `lagging` does not take,
    /// by their order, false past its end, is refused alone, naming its Indexing lag in ms
    /// (`thoth-ng-6xc9.18`), its place in the answer kept. Each Shard read is flagged when its
    /// Primary Replica is lost or being replaced ([`failing_over`]).
    fn readable<T>(
        &self,
        parts: Vec<(ShardIdentity, T)>,
        primary_terms: &[u64],
        lagging: &[bool],
    ) -> Result<Readable<T>, ApiError> {
        let parts = self.in_sync(parts, primary_terms)?;
        let store = self.catalog.upgrade().ok_or(ApiError::ShardUnavailable)?;
        let (catalog, here) = (store.snapshot(), store.id());
        let current = || catalog_current(&store, self.replica_lag_timeout);
        let lagging = lagging.iter().copied().chain(std::iter::repeat(false));
        let (mut read, mut refused, mut failover) = (Vec::new(), Vec::new(), Vec::new());
        for ((shard, part), lagging) in parts.into_iter().zip(lagging) {
            let located = locate(&catalog, shard.identity);
            let s = located.map(|(c, at)| &c.shards[at]);
            let serves =
                |lagging| s.is_some_and(|s| serves_searches(s, here, &shard, lagging, current));
            if !serves(true) {
                return Err(ApiError::ShardUnavailable);
            }
            if serves(lagging) {
                failover.push(located.is_some_and(|(c, at)| failing_over(c, at, here, &shard)));
                read.push((shard, part));
                refused.push(None);
            } else {
                let lag = shard.shard.indexing_lag().0.as_millis() as u64;
                refused.push(Some(ApiError::PastFreshnessTarget(lag)));
                failover.push(false);
            }
        }
        if !failover.contains(&true) {
            failover.clear();
        }
        Ok((read, refused, failover))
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
                self.takes_writes(shard)?;
                let host = self.primary(shard, primary_term)?;
                self.taken_over(shard, &host)?;
                let shard = host;
                let decoded = mutations.into_iter().map(|frame| {
                    let record = LogRecord::decode_owned(frame);
                    record.map(|r| r.body).map_err(|e| {
                        ApiError::Internal(format!("a mutation's frame does not decode: {e}"))
                    })
                });
                let mutations = decoded.collect::<Result<_, _>>()?;
                let appended = shard_ops::append(&shard, primary_term, op_id, mutations, wait);
                let appended = appended.await.map_err(|e| self.stale(e))?;
                A::Append { appended }
            }
            Q::Get {
                shard,
                primary_term,
                pk,
            } => {
                let host = self.primary(shard, primary_term)?;
                self.answers_gets(shard, &host)?;
                let revision = blocking(move || shard_ops::get(&host, &pk)).await??;
                let revision = revision.map(|r| RevisionFrame::of(r, false)).transpose()?;
                A::Get { revision }
            }
            Q::Search {
                shards,
                primary_terms,
                clauses,
                rerank,
                lagging,
            } => {
                let shards = shards.into_iter().map(|s| (s, ())).collect();
                let (shards, refused, failover) =
                    self.readable(shards, &primary_terms, &lagging)?;
                let shards: Vec<_> = shards.into_iter().map(|(s, ())| s).collect();
                let lists = blocking(move || {
                    let searched = shard_ops::search_shards(&engine, &shards, &clauses, rerank);
                    let searched = searched.into_iter().map(|s| s.map(|(_, lists)| lists));
                    in_place(refused, searched)
                });
                A::Search {
                    lists: lists.await?,
                    failover,
                }
            }
            Q::SearchRandom {
                shards,
                primary_terms,
                top_k,
                lagging,
            } => {
                let (shards, refused, failover) =
                    self.readable(shards, &primary_terms, &lagging)?;
                let lists = blocking(move || {
                    let searched = engine.search_each(shards, |(shard, seed)| {
                        shard_ops::search_random(shard, *seed, top_k).map(|(_, lists)| lists)
                    });
                    in_place(refused, searched)
                });
                A::Search {
                    lists: lists.await?,
                    failover,
                }
            }
            Q::Rerank {
                clauses,
                keys,
                primary_terms,
            } => {
                let parts = self.in_sync(keys, &primary_terms)?;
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
                let parts = self.in_sync(keys, &primary_terms)?;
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
                let reads: Vec<_> = (self.in_sync(keys, &primary_terms)?.into_iter())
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
                self.takes_writes(shard)?;
                let host = self.primary(shard, primary_term)?;
                self.taken_over(shard, &host)?;
                let shard = host;
                let config = &self.config;
                let submitted = shard_ops::submit_delete_job(&shard, config, job_id, &filter, wait);
                submitted.await.map_err(|e| self.stale(e))?;
                A::SubmitDeleteJob {}
            }
            Q::DeleteJobState {
                shard,
                primary_term,
                job_id,
            } => {
                let shard = self.primary(shard, primary_term)?;
                let read = blocking(move || shard_ops::delete_job_state(&shard, job_id));
                A::DeleteJobState {
                    status: read.await??,
                }
            }
            Q::DeleteJobs {
                shard,
                primary_term,
            } => A::DeleteJobs {
                jobs: shard_ops::delete_jobs(&*self.primary(shard, primary_term)?),
            },
            Q::PendingDeleteJobs {
                shard,
                primary_term,
            } => A::PendingDeleteJobs {
                job_ids: shard_ops::pending_delete_jobs(&*self.primary(shard, primary_term)?),
            },
            Q::IndexStates { shard } => A::IndexStates {
                states: shard_ops::index_states(&*self.shard(shard)?),
            },
            Q::IndexingLag { shard } => A::IndexingLag {
                lag_ms: self.shard(shard)?.shard.indexing_lag().0.as_millis() as u64,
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
            | Q::ShipLog { .. }
            | Q::ShipReplica { .. }
            | Q::Heartbeat { .. }
            | Q::Left { .. } => {
                return Err(ApiError::Internal(
                    "a Move's, a Secondary Replica's or a heartbeat's op is the Coordinator's"
                        .into(),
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

/// A search's clauses round's answer for each Shard it names, and whether each was read on a
/// Replica whose Primary Replica is lost or being replaced, empty when none was
/// ([`ShardResponse::Search`]).
pub type Searched = (Vec<Result<ClauseLists, ApiError>>, Vec<bool>);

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

    /// `request`, answered by the Node. Logged at DEBUG once it ends, with the op and how long it
    /// took: answered, failed, or dropped by its caller first, as at a deadline.
    pub async fn call(&self, request: &ShardRequest) -> Result<ShardResponse, ApiError> {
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
        // A Node that cannot be reached is an unavailable Shard (clustering design 6.1).
        let answer = answer.map_err(|_| ApiError::ShardUnavailable)?;
        decode::<Result<ShardResponse, ApiError>>(&answer, "a shard answer")?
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

    /// The Primary Replica's log from Seq `from` for the Secondary Replica on Node `node`, which
    /// holds it through `held` durably and committed through `committed`, serving the
    /// Collection as at version `serves` if it does, under `primary_term`
    /// ([`ShardRequest::ShipReplica`]), its hash checked: whole Batches, the Primary Replica's
    /// committed Seq, and its Primary term.
    pub async fn ship_replica(
        &self,
        shard: ShardIdentity,
        node: Uuid,
        (from, held, committed): (u64, u64, u64),
        (serves, primary_term): (Option<u64>, u64),
    ) -> Result<(Vec<u8>, u64, u64), ApiError> {
        let request = ShardRequest::ShipReplica {
            shard,
            node,
            from,
            held,
            committed,
            serves,
            primary_term,
        };
        match self.call(&request).await? {
            ShardResponse::ShipReplica {
                bytes: ciborium::Value::Bytes(bytes),
                hash,
                end,
                primary_term,
            } if *blake3::hash(&bytes).as_bytes() == hash => Ok((bytes, end, primary_term)),
            ShardResponse::ShipReplica { .. } => Err(ApiError::Internal(
                "a part of the log does not hash as its Primary Replica sent it".into(),
            )),
            _ => Err(unexpected()),
        }
    }

    /// Node `node`'s heartbeat, renewing from `stamp` under `epoch` the lease it grants the
    /// Primary Replica of each of `shards` here ([`ShardRequest::Heartbeat`]): the epoch and
    /// stamp to renew from next, and the Shards whose lease not to grant.
    pub async fn heartbeat(
        &self,
        node: Uuid,
        (epoch, stamp): (u64, u64),
        shards: Vec<ShardIdentity>,
    ) -> Result<((u64, u64), Vec<ShardIdentity>), ApiError> {
        let request = ShardRequest::Heartbeat {
            node,
            epoch,
            stamp,
            shards,
        };
        match self.call(&request).await? {
            ShardResponse::Heartbeat {
                epoch,
                stamp,
                withheld,
            } => Ok(((epoch, stamp), withheld)),
            _ => Err(unexpected()),
        }
    }

    /// Tells the Primary Replica of `shard` there that the Replica on Node `node`, in its
    /// In-sync set under `primary_term`, left it, the Shard at Primary term `now` since, and
    /// serves the Shard no more ([`ShardRequest::Left`]).
    pub async fn left(
        &self,
        shard: ShardIdentity,
        node: Uuid,
        (primary_term, now): (u64, u64),
    ) -> Result<(), ApiError> {
        let request = ShardRequest::Left {
            shard,
            node,
            primary_term,
            now,
        };
        match self.call(&request).await? {
            ShardResponse::Left {} => Ok(()),
            _ => Err(unexpected()),
        }
    }

    /// The Indexing lag of the Replica of `shard` there ([`ShardRequest::IndexingLag`]).
    pub async fn indexing_lag(&self, shard: ShardIdentity) -> Result<Duration, ApiError> {
        match self.call(&ShardRequest::IndexingLag { shard }).await? {
            ShardResponse::IndexingLag { lag_ms } => Ok(Duration::from_millis(lag_ms)),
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

    pub async fn search(
        &self,
        shards: Vec<ShardIdentity>,
        primary_terms: Vec<u64>,
        lagging: Vec<bool>,
        clauses: Clauses,
        rerank: bool,
    ) -> Result<Searched, ApiError> {
        let asked = shards.len();
        let request = ShardRequest::Search {
            shards,
            primary_terms,
            clauses,
            rerank,
            lagging,
        };
        match self.call(&request).await? {
            ShardResponse::Search { lists, failover } => Ok((each(asked, lists)?, failover)),
            _ => Err(unexpected()),
        }
    }

    pub async fn search_random(
        &self,
        shards: Vec<(ShardIdentity, u64)>,
        primary_terms: Vec<u64>,
        lagging: Vec<bool>,
        top_k: usize,
    ) -> Result<Searched, ApiError> {
        let asked = shards.len();
        let request = ShardRequest::SearchRandom {
            shards,
            primary_terms,
            top_k,
            lagging,
        };
        match self.call(&request).await? {
            ShardResponse::Search { lists, failover } => Ok((each(asked, lists)?, failover)),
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
        match self.call(&request).await? {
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
        match self.call(&request).await? {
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
        let revisions = match self.call(&request).await? {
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
                lagging: vec![false, true],
            },
            ShardRequest::SearchRandom {
                shards: vec![(shard(), 42)],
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
            ShardRequest::ShipReplica {
                shard: shard(),
                node: Uuid::from_u128(7),
                from: 42,
                held: 41,
                committed: 40,
                serves: Some(9),
                primary_term: 3,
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
                failover: Vec::new(),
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
            ShardResponse::ShipReplica {
                bytes: ciborium::Value::Bytes(vec![1, 2, 3]),
                hash: *blake3::hash(&[1, 2, 3]).as_bytes(),
                end: 44,
                primary_term: 3,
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
            lagging: Vec::new(),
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
            failover: Vec::new(),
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
}

//! Shard ops: one function per Shard-local operation. Each takes a hosted Shard and plain
//! data and returns plain data, so the coordinator never touches a `Shard`. Here a shard op is
//! a function call; to a Shard on another Node it is a message (`shard_service`).
use crate::coordinator::ApiError;
use crate::host::ShardHost;
use serde::{Deserialize, Serialize};
use std::collections::HashSet;
use std::sync::Arc;
use std::time::Duration;
use thoth_engine::config::EngineConfig;
use thoth_engine::log::{AppendError, Appended, Engine, LogError, Revision, SearchView};
use thoth_engine::manifest::{DeleteJobState, DeleteJobStatus};
use thoth_engine::search::{
    self, ClauseLists, Filter, Query, Rescore, SearchError, TextBound, TextQuery, VectorQuery,
};
use thoth_engine::vector::VectorError;
use thoth_engine::visibility::{self, VisibilityError};
use thoth_format::{DocKey, RecordBody};

/// Appends one Batch under the caller's `primary_term` (CL5) and returns once it is in the
/// Committed prefix, saying whether this call appended it or its Op id had. A Batch still
/// waiting on the Ingest throttle or an ingest budget after `wait` is refused, with nothing
/// appended.
pub async fn append(
    shard: &ShardHost,
    primary_term: u64,
    op_id: Vec<u8>,
    mutations: Vec<RecordBody>,
    wait: Duration,
) -> Result<Appended, ApiError> {
    let appended = (shard.shard).append_batch_under(primary_term, op_id, mutations, wait);
    appended.await.map_err(append_error)
}

/// The Current revision of `pk`. Reads files: blocking.
pub fn get(shard: &ShardHost, pk: &[u8]) -> Result<Option<Revision>, ApiError> {
    shard.shard.get(pk).map_err(read_error)
}

/// A search's clauses, the vector clause by its field id with its probe width, if set, and the
/// definitions active for the Collection, which its text and filter clauses read
/// (`Query::active`, clustering design section 7.2).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Clauses {
    pub text: Option<TextQuery>,
    pub vector: Option<(u16, Vec<f32>, Option<u32>)>,
    pub filter: Option<Filter>,
    pub rescore: Option<Rescore>,
    pub top_k: usize,
    #[serde(default)]
    pub active: Option<Vec<u64>>,
}

/// The engine's query of `clauses` on `shard`.
fn query(shard: &ShardHost, clauses: Clauses) -> Result<Query, ApiError> {
    let vector = match clauses.vector {
        Some((field_id, vector, nprobe)) => {
            let index = shard.vector(field_id).ok_or_else(|| {
                ApiError::Internal(format!("vector field {field_id} has no handle"))
            })?;
            Some(VectorQuery {
                index,
                vector,
                nprobe,
            })
        }
        None => None,
    };
    Ok(Query {
        text: clauses.text,
        vector,
        filter: clauses.filter,
        rescore: clauses.rescore,
        top_k: clauses.top_k,
        active: clauses.active,
    })
}

/// Each clause's best `top_k` with its native score, its rescore's `window` with one, through
/// a new view of the Shard. The view comes back with them: the hits are rescored and fetched
/// through its pin ([`rescore`], [`fetch`]). The text clause prunes against `text_bound` too,
/// the search's Shards' shared threshold. Without `rerank`, the vector clause's approximate
/// candidates come back unreranked, for the search to rerank its best through [`rerank`].
/// Blocking.
///
/// The view is an in-process handle: a Shard on another Node keeps none, and its later rounds
/// take a new one each ([`rerank_by_key`], [`rescore_by_key`], [`fetch_by_key`]).
pub fn search_clauses(
    shard: &ShardHost,
    clauses: Clauses,
    rerank: bool,
    text_bound: Option<&TextBound>,
) -> Result<(SearchView, ClauseLists), ApiError> {
    let query = query(shard, clauses)?;
    let view = shard.shard.search_view();
    let lists = match rerank {
        true => shard.searcher.search_clauses(&view, &query, text_bound),
        false => shard
            .searcher
            .search_clauses_unreranked(&view, &query, text_bound),
    };
    Ok((view, lists.map_err(search_error)?))
}

/// [`search_clauses`] of every Shard of `shards` without the rerank, as one search: each phase's
/// work of all of them dealt from one pool, not a Shard's search at a time
/// (`thoth_engine::search::search_clauses_pooled`, thoth-ng-s2ev.4). Each Shard's outcome, in
/// their order. Blocking.
pub fn search_clauses_pooled(
    shards: &[Arc<ShardHost>],
    clauses: &Clauses,
    text_bound: Option<&TextBound>,
) -> Vec<Result<(SearchView, ClauseLists), ApiError>> {
    let queries: Vec<_> = (shards.iter()).map(|s| query(s, clauses.clone())).collect();
    let views: Vec<SearchView> = shards.iter().map(|s| s.shard.search_view()).collect();
    let parts: Vec<_> = (shards.iter().zip(&queries).zip(&views))
        .filter_map(|((s, q), view)| Some((&s.searcher, view, q.as_ref().ok()?)))
        .collect();
    let mut lists = search::search_clauses_pooled(&parts, text_bound).into_iter();
    (queries.into_iter().zip(views))
        .map(|(q, view)| {
            q?;
            let l = lists.next().expect("one per query");
            Ok((view, l.map_err(search_error)?))
        })
        .collect()
}

/// The clauses of every Shard of `shards`, as one search: with `rerank`, each Shard's
/// [`search_clauses`] reranked; without, [`search_clauses_pooled`] under the text bound the
/// Shards share. Under one turn (`Engine::search_each`). Each Shard's outcome, in their order.
/// Blocking.
pub fn search_shards(
    engine: &Engine,
    shards: &[Arc<ShardHost>],
    clauses: &Clauses,
    rerank: bool,
) -> Vec<Result<(SearchView, ClauseLists), ApiError>> {
    // The text lists merge by score, cut at the window: the Shards prune together.
    let bound = (shards.len() > 1 && clauses.text.is_some()).then(TextBound::new);
    if !rerank {
        // The Shards' clause work from one pool, under the one turn this takes.
        let pooled = |_: &()| search_clauses_pooled(shards, clauses, bound.as_ref());
        return engine.search_each(vec![()], pooled).pop().expect("one");
    }
    engine.search_each(shards.iter().collect(), |shard| {
        search_clauses(shard, clauses.clone(), true, bound.as_ref())
    })
}

/// The vector clause's rerank of `keys`, this Shard's part of the search's best approximate
/// candidates, through the view that found them: the nearest, with their exact distances.
/// Blocking.
pub fn rerank(
    shard: &ShardHost,
    view: &SearchView,
    clauses: Clauses,
    keys: Vec<DocKey>,
) -> Result<Vec<(DocKey, f32)>, ApiError> {
    let query = query(shard, clauses)?;
    (shard.searcher.search_rerank(view, &query, keys)).map_err(search_error)
}

/// The rescore of `clauses` over `keys`, this Shard's part of the fused window, through the
/// view that ranked them: each scored key, best first, those without the field's rows
/// dropped. Blocking.
pub fn rescore(
    shard: &ShardHost,
    view: &SearchView,
    clauses: Clauses,
    keys: Vec<DocKey>,
) -> Result<Vec<(DocKey, f64)>, ApiError> {
    let query = query(shard, clauses)?;
    let hits = (shard.searcher.search_rescore(view, &query, keys)).map_err(search_error)?;
    Ok(hits.into_iter().map(|h| (h.doc_key, h.score)).collect())
}

/// The empty search: up to `top_k` random live documents drawn from `seed`, in their drawn
/// order, as the unscored list of [`search_clauses`]. Blocking.
pub fn search_random(
    shard: &ShardHost,
    seed: u64,
    top_k: usize,
) -> Result<(SearchView, ClauseLists), ApiError> {
    let view = shard.shard.search_view();
    let found = (shard.searcher.search_random(&view, seed, top_k)).map_err(search_error)?;
    let lists = ClauseLists {
        text: None,
        vector: None,
        vector_candidates: Vec::new(),
        unscored: Some(found.hits.iter().map(|h| h.doc_key).collect()),
        freshness: found.freshness,
        incomplete: found.incomplete,
        timings: found.timings,
    };
    Ok((view, lists))
}

/// The Revision at each of `keys` through `view`'s pin, `None` where no pinned Pack holds it.
/// Blocking.
pub fn fetch(
    view: &SearchView,
    keys: Vec<DocKey>,
) -> Result<Vec<(DocKey, Option<Revision>)>, ApiError> {
    let read = view.read_frames(keys, |key, revision| (key, revision));
    read.into_iter().map(|r| r.map_err(read_error)).collect()
}

/// [`rerank`] of `keys`, found by an earlier round, through a new view of the Shard: nothing of
/// that round is needed, as for a Shard on another Node (clustering design section 6.2). A key
/// that died since is dropped. Blocking.
pub fn rerank_by_key(
    shard: &ShardHost,
    clauses: Clauses,
    keys: Vec<DocKey>,
) -> Result<Vec<(DocKey, f32)>, ApiError> {
    let view = shard.shard.search_view();
    let keys = current(&view, keys)?;
    rerank(shard, &view, clauses, keys)
}

/// [`rescore`] of `keys` through a new view of the Shard, as [`rerank_by_key`]. Blocking.
pub fn rescore_by_key(
    shard: &ShardHost,
    clauses: Clauses,
    keys: Vec<DocKey>,
) -> Result<Vec<(DocKey, f64)>, ApiError> {
    let view = shard.shard.search_view();
    let keys = current(&view, keys)?;
    rescore(shard, &view, clauses, keys)
}

/// [`fetch`] of `keys` through a new view of the Shard, as [`rerank_by_key`]. Blocking.
pub fn fetch_by_key(
    shard: &ShardHost,
    keys: Vec<DocKey>,
) -> Result<Vec<(DocKey, Option<Revision>)>, ApiError> {
    let view = shard.shard.search_view();
    let keys = current(&view, keys)?;
    fetch(&view, keys)
}

/// Those of `keys` still current in `view`, in their order: the rounds after the clauses check
/// liveness again, as the engine's rerank and rescore trust their view's clauses to have.
fn current(view: &SearchView, keys: Vec<DocKey>) -> Result<Vec<DocKey>, ApiError> {
    let mut live = Vec::with_capacity(keys.len());
    for key in keys {
        if view.is_current(key).map_err(read_error)? {
            live.push(key);
        }
    }
    Ok(live)
}

/// The Shard's share of a Codebook training's sample of `field_id`'s vector definition: up to
/// `want[0]` vectors to train on, drawn from `seed`, and `want[1]` more held out, each part at
/// most what one training draws (`thoth_engine::vector::VectorIndex::sample`), its bytes held
/// from the index-build pool while it is drawn: `Overloaded` without room. Reads files:
/// blocking.
pub fn sample_vectors(
    shard: &ShardHost,
    field_id: u16,
    want: [usize; 2],
    seed: u64,
) -> Result<thoth_engine::vector::Sample, ApiError> {
    let index = (shard.vector(field_id))
        .ok_or_else(|| ApiError::Internal(format!("vector field {field_id} has no handle")))?;
    index.sample(&shard.shard, want, seed).map_err(|e| match e {
        VectorError::Log(e) => read_error(e),
        VectorError::BackedOff => ApiError::Overloaded,
        e => ApiError::Internal(e.to_string()),
    })
}

/// What the Shard holds of `field_id`'s vector definition, for a Codebook training across
/// Nodes: its entries, its weight in a sample and its version floor
/// (`thoth_engine::vector::VectorIndex::held`).
pub fn vector_held(
    shard: &ShardHost,
    field_id: u16,
) -> Result<thoth_engine::vector::Held, ApiError> {
    let index = (shard.vector(field_id))
        .ok_or_else(|| ApiError::Internal(format!("vector field {field_id} has no handle")))?;
    Ok(index.held())
}

pub(crate) fn read_error(e: LogError) -> ApiError {
    match e {
        LogError::WriterStopped(_) => ApiError::ShardFailed(e.to_string()),
        e => ApiError::Internal(e.to_string()),
    }
}

/// A search round's error as the API says it. The request's own, alike on every Replica of a
/// replicated Shard, says so (400), so that a search fails at once rather than asking another
/// Replica (`Coordinator::unrouted`, thoth-ng-5eyq.64); the rest is the Shard's own.
fn search_error(e: SearchError) -> ApiError {
    match e {
        // Unsupported names what the engine does not implement: none of it is sent today.
        SearchError::InvalidQuery(_) | SearchError::Unsupported(_) => {
            ApiError::InvalidRequest(e.to_string())
        }
        SearchError::NotIndexed { .. } => ApiError::NotIndexed(e.to_string()),
        SearchError::IndexNotReady { .. } => ApiError::IndexNotReady(e.to_string()),
        SearchError::Closed => ApiError::ShardUnavailable,
        SearchError::Log(e) | SearchError::Vector(VectorError::Log(e)) => read_error(e),
        // Its files, derived files or vector index: a storage error, a Segment its definition
        // does not cover, an invariant broken. `VectorError::BadQuery` among them: the one a
        // request could cause, a cosine query vector of zero length, is refused before
        // (`coordinator::search`).
        e => ApiError::Internal(e.to_string()),
    }
}

/// Appends Delete job `job_id`'s command and returns once it is in the Committed prefix. The
/// Shard's visibility worker runs the job. A command still waiting on an ingest budget after
/// `wait` is refused, with nothing appended.
pub async fn submit_delete_job(
    shard: &ShardHost,
    config: &EngineConfig,
    job_id: u64,
    filter: &Filter,
    wait: Duration,
) -> Result<(), ApiError> {
    let submitted =
        visibility::submit_delete_job_within(&shard.shard, config, job_id, filter, wait).await;
    submitted.map(drop).map_err(|e| match e {
        VisibilityError::Append(e) => append_error(e),
        VisibilityError::Log(e) => read_error(e),
        // The coordinator checks the filter against the same limits first.
        e => ApiError::Internal(e.to_string()),
    })
}

/// Delete job `job_id`'s command, by name and records, for a replicated Shard's Primary Replica
/// to propose to its group (`Replica::write_engine`), its filter checked as
/// [`submit_delete_job`] checks it.
pub fn delete_job_batch(
    config: &EngineConfig,
    job_id: u64,
    filter: &Filter,
) -> Result<(String, Vec<RecordBody>), ApiError> {
    // The coordinator checks the filter against the same limits first.
    visibility::delete_job_batch(config, job_id, filter)
        .map_err(|e| ApiError::Internal(e.to_string()))
}

/// Delete job `job_id`'s state on the Shard, `None` if the Shard does not know it. A job whose
/// command the visibility worker has not consumed is pending, with nothing deleted yet. Reads
/// the Operation directory: blocking.
pub fn delete_job_state(
    shard: &ShardHost,
    job_id: u64,
) -> Result<Option<DeleteJobStatus>, ApiError> {
    if let Some(status) = shard.shard.pin().manifest().visibility.delete_job(job_id) {
        return Ok(Some(status));
    }
    let queued = visibility::delete_job_submitted(&shard.shard, job_id).map_err(read_error)?;
    Ok(queued.then_some(DeleteJobStatus {
        state: DeleteJobState::Pending,
        resolved: Some(0),
        finished_at_ms: None,
    }))
}

/// One Delete job as a Shard's manifest knows it, with a pending job's encoded filter.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ShardJob {
    pub job_id: u64,
    pub status: DeleteJobStatus,
    pub predicate: Option<Vec<u8>>,
}

/// The Shard's pending Delete jobs in the order they run, then its finished ones in the order
/// they finished. Not the jobs whose command the visibility worker has not consumed, nor those
/// finished under a manifest that did not keep the finish time.
pub fn delete_jobs(shard: &ShardHost) -> Vec<ShardJob> {
    let pin = shard.shard.pin();
    let v = &pin.manifest().visibility;
    let aborted: HashSet<u64> = v.aborted_jobs.iter().copied().collect();
    let pending = v.pending_jobs.iter().map(|j| ShardJob {
        job_id: j.job_id,
        status: DeleteJobStatus {
            state: DeleteJobState::Pending,
            resolved: Some(j.resolved),
            finished_at_ms: None,
        },
        predicate: Some(j.predicate.clone()),
    });
    let finished = v.finished_jobs.iter().map(|j| {
        let aborted = aborted.contains(&j.job_id);
        ShardJob {
            job_id: j.job_id,
            status: DeleteJobStatus {
                state: match aborted {
                    true => DeleteJobState::Aborted,
                    false => DeleteJobState::Completed,
                },
                resolved: (!aborted).then_some(j.resolved),
                finished_at_ms: Some(j.finished_at_ms),
            },
            predicate: None,
        }
    });
    pending.chain(finished).collect()
}

/// The job ids of the Shard's pending Delete jobs: not those whose command the visibility
/// worker has not consumed.
pub fn pending_delete_jobs(shard: &ShardHost) -> Vec<u64> {
    let pin = shard.shard.pin();
    let pending = pin.manifest().visibility.pending_jobs.iter();
    pending.map(|j| j.job_id).collect()
}

/// The state of each Index definition the Shard's Schema lists, by definition id.
pub fn index_states(shard: &ShardHost) -> Vec<(u64, thoth_engine::schema::IndexState)> {
    let pin = shard.shard.pin();
    let m = pin.manifest();
    (m.schema.indexes.iter())
        .filter_map(|i| Some((i.definition_id, m.index_state(i.definition_id)?)))
        .collect()
}

pub(crate) fn append_error(e: AppendError) -> ApiError {
    match e {
        AppendError::Refused(_)
        | AppendError::InvalidVector { .. }
        | AppendError::ReservedOpId
        | AppendError::EmptyOpId => ApiError::Refused(e.to_string()),
        AppendError::BatchBytesTooLarge { .. } => ApiError::TooLarge(e.to_string()),
        AppendError::OpIdConflict => ApiError::OpIdConflict,
        // The coordinator logs the cause, fails readiness and stops the Server.
        AppendError::Failed(_) => ApiError::ShardFailed(e.to_string()),
        // The throttle's estimate in whole seconds when it held the Batch, otherwise 1.
        AppendError::Backpressure { retry_after } => ApiError::Backpressure {
            retry_after_secs: retry_after.map_or(1, |d| d.as_secs_f64().ceil().max(1.0) as u64),
        },
        // Retryable: nothing was appended. Every Shard here is a Primary Replica at term 0 until
        // a cluster tells it otherwise.
        AppendError::NotPrimaryReplica
        | AppendError::StalePrimaryTerm { .. }
        | AppendError::Replicated => ApiError::ShardUnavailable,
        // The coordinator builds Puts and DeleteByIds only, ships no log and applies no
        // Replication group's entries.
        AppendError::NotAMutation
        | AppendError::EngineRecord
        | AppendError::ShipRefused { .. }
        | AppendError::NotReplicated
        | AppendError::EntryApplied { .. } => ApiError::Internal(e.to_string()),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn retry_after_is_the_throttles_estimate_in_whole_seconds_and_1_without_one() {
        let secs = |retry_after: Option<f64>| {
            let retry_after = retry_after.map(Duration::from_secs_f64);
            match append_error(AppendError::Backpressure { retry_after }) {
                ApiError::Backpressure { retry_after_secs } => retry_after_secs,
                other => panic!("{other:?}"),
            }
        };
        assert_eq!(secs(None), 1, "an ingest budget gives no estimate");
        assert_eq!(secs(Some(0.0)), 1);
        assert_eq!(secs(Some(0.3)), 1);
        assert_eq!(secs(Some(1.0)), 1);
        assert_eq!(secs(Some(4.052)), 5);
    }
}

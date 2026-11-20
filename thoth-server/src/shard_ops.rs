//! Shard ops: one function per Shard-local operation. Each takes a hosted Shard and plain
//! data and returns plain data, so the coordinator never touches a `Shard`. Here a shard op is
//! a function call; in a cluster it becomes an RPC to the node that holds the Shard.
use crate::coordinator::ApiError;
use crate::host::ShardHost;
use std::collections::HashSet;
use thoth_engine::config::EngineConfig;
use thoth_engine::log::{Ack, AppendError, LogError, Revision};
use thoth_engine::manifest::{DeleteJobState, DeleteJobStatus};
use thoth_engine::search::Filter;
use thoth_engine::visibility::{self, VisibilityError};
use thoth_format::RecordBody;

/// Appends one Batch and returns once it is in the Committed prefix.
pub async fn append(
    shard: &ShardHost,
    op_id: Vec<u8>,
    mutations: Vec<RecordBody>,
) -> Result<Ack, ApiError> {
    (shard.shard.append_batch(op_id, mutations).await).map_err(append_error)
}

/// The Current revision of `pk`. Reads files: blocking.
pub fn get(shard: &ShardHost, pk: &[u8]) -> Result<Option<Revision>, ApiError> {
    shard.shard.get(pk).map_err(|e| match e {
        LogError::WriterStopped(_) => ApiError::ShardFailed(e.to_string()),
        e => ApiError::Internal(e.to_string()),
    })
}

/// Appends Delete job `job_id`'s command and returns once it is in the Committed prefix. The
/// Shard's visibility worker runs the job.
pub async fn submit_delete_job(
    shard: &ShardHost,
    config: &EngineConfig,
    job_id: u64,
    filter: &Filter,
) -> Result<(), ApiError> {
    let submitted = visibility::submit_delete_job(&shard.shard, config, job_id, filter).await;
    submitted.map(drop).map_err(|e| match e {
        VisibilityError::Append(e) => append_error(e),
        VisibilityError::Log(e) => log_error(e),
        // The coordinator checks the filter against the same limits first.
        e => ApiError::Internal(e.to_string()),
    })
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
    let queued = visibility::delete_job_submitted(&shard.shard, job_id).map_err(log_error)?;
    Ok(queued.then_some(DeleteJobStatus {
        state: DeleteJobState::Pending,
        resolved: Some(0),
        finished_at_ms: None,
    }))
}

/// One Delete job as a Shard's manifest knows it, with a pending job's encoded filter.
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

fn log_error(e: LogError) -> ApiError {
    match e {
        LogError::WriterStopped(_) => ApiError::ShardFailed(e.to_string()),
        e => ApiError::Internal(e.to_string()),
    }
}

fn append_error(e: AppendError) -> ApiError {
    match e {
        AppendError::Refused(_)
        | AppendError::InvalidVector { .. }
        | AppendError::ReservedOpId
        | AppendError::EmptyOpId => ApiError::Refused(e.to_string()),
        AppendError::BatchBytesTooLarge { .. } => ApiError::TooLarge(e.to_string()),
        AppendError::OpIdConflict => ApiError::OpIdConflict,
        // The coordinator logs the cause, fails readiness and stops the Server.
        AppendError::Failed(_) => ApiError::ShardFailed(e.to_string()),
        // The coordinator builds Puts and DeleteByIds only.
        AppendError::NotAMutation | AppendError::EngineRecord => ApiError::Internal(e.to_string()),
        // Only append_batch_within returns it; slice 3 moves writes there and answers 429.
        AppendError::Backpressure { .. } => ApiError::Internal(e.to_string()),
    }
}

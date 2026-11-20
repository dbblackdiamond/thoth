//! Shard ops: one function per Shard-local operation. Each takes a hosted Shard and plain
//! data and returns plain data, so the coordinator never touches a `Shard`. Here a shard op is
//! a function call; in a cluster it becomes an RPC to the node that holds the Shard.
use crate::coordinator::ApiError;
use crate::host::ShardHost;
use std::time::Duration;
use thoth_engine::log::{Ack, AppendError, LogError, Revision};
use thoth_format::RecordBody;

/// Appends one Batch and returns once it is in the Committed prefix. A Batch still waiting
/// on the Ingest throttle or an ingest budget after `wait` is refused, with nothing appended.
pub async fn append(
    shard: &ShardHost,
    op_id: Vec<u8>,
    mutations: Vec<RecordBody>,
    wait: Duration,
) -> Result<Ack, ApiError> {
    let appended = shard.shard.append_batch_within(op_id, mutations, wait);
    appended.await.map_err(append_error)
}

/// The Current revision of `pk`. Reads files: blocking.
pub fn get(shard: &ShardHost, pk: &[u8]) -> Result<Option<Revision>, ApiError> {
    shard.shard.get(pk).map_err(|e| match e {
        LogError::WriterStopped(_) => ApiError::ShardFailed(e.to_string()),
        e => ApiError::Internal(e.to_string()),
    })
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
        // The throttle's estimate in whole seconds when it held the Batch, otherwise 1.
        AppendError::Backpressure { retry_after } => ApiError::Backpressure {
            retry_after_secs: retry_after.map_or(1, |d| d.as_secs_f64().ceil().max(1.0) as u64),
        },
        // The coordinator builds Puts and DeleteByIds only.
        AppendError::NotAMutation | AppendError::EngineRecord => ApiError::Internal(e.to_string()),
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

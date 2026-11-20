//! Shard ops: one function per Shard-local operation. Each takes a hosted Shard and plain
//! data and returns plain data, so the coordinator never touches a `Shard`. Here a shard op is
//! a function call; in a cluster it becomes an RPC to the node that holds the Shard.
use crate::coordinator::ApiError;
use crate::host::ShardHost;
use thoth_engine::log::{Ack, AppendError, LogError, Revision};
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

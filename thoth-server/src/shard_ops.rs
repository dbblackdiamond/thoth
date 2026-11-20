//! Shard ops: one function per Shard-local operation. Each takes a hosted Shard and plain
//! data and returns plain data, so the coordinator never touches a `Shard`. Here a shard op is
//! a function call; in a cluster it becomes an RPC to the node that holds the Shard.
use crate::coordinator::ApiError;
use crate::host::ShardHost;
use thoth_engine::log::{Ack, AppendError, LogError, Revision, SearchView};
use thoth_engine::search::{ClauseLists, Filter, Query, SearchError, TextQuery, VectorQuery};
use thoth_format::{DocKey, RecordBody};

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
    shard.shard.get(pk).map_err(read_error)
}

/// A search's clauses, the vector clause by its field id.
#[derive(Debug, Clone)]
pub struct Clauses {
    pub text: Option<TextQuery>,
    pub vector: Option<(u16, Vec<f32>)>,
    pub filter: Option<Filter>,
    pub top_k: usize,
}

/// Each clause's best `top_k` with its native score, through a new view of the Shard. The view
/// comes back with them: the hits are fetched through its pin ([`fetch`]). Blocking.
///
/// shortcut: the view is an in-process handle; in a cluster the fetch is a second RPC on a
/// newer view, which drops a winner that died in between (design section 9.3).
pub fn search_clauses(
    shard: &ShardHost,
    clauses: Clauses,
) -> Result<(SearchView, ClauseLists), ApiError> {
    let vector = match clauses.vector {
        Some((field_id, vector)) => {
            let index = shard.vector(field_id).ok_or_else(|| {
                ApiError::Internal(format!("vector field {field_id} has no handle"))
            })?;
            Some(VectorQuery { index, vector })
        }
        None => None,
    };
    let query = Query {
        text: clauses.text,
        vector,
        filter: clauses.filter,
        rescore: None,
        top_k: clauses.top_k,
    };
    let view = shard.shard.search_view();
    let lists = (shard.searcher.search_clauses(&view, &query)).map_err(search_error)?;
    Ok((view, lists))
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

fn read_error(e: LogError) -> ApiError {
    match e {
        LogError::WriterStopped(_) => ApiError::ShardFailed(e.to_string()),
        e => ApiError::Internal(e.to_string()),
    }
}

fn search_error(e: SearchError) -> ApiError {
    match e {
        SearchError::InvalidQuery(_) => ApiError::InvalidRequest(e.to_string()),
        SearchError::NotIndexed { .. } => ApiError::NotIndexed(e.to_string()),
        SearchError::IndexNotReady { .. } => ApiError::IndexNotReady(e.to_string()),
        SearchError::Closed => ApiError::ShardUnavailable,
        SearchError::Log(e) => read_error(e),
        // Unsupported is a rescore's, and a search sends none.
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

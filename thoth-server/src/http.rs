//! The API port: routes under `/v1/tenants/{tenant}/...`, JSON, limits and the error mapping. A
//! handler only parses, calls the coordinator and maps the result. `openapi.yaml` beside this
//! crate's manifest is the contract; the HTTP tests check every response against it.
use crate::codec::Document;
use crate::coordinator::{
    ApiError, CollectionAlter, CollectionInfo, Coordinator, DeleteJob, DeleteJobIn, Held, KeyClass,
    SearchResults, Written,
};
use crate::filter::FilterIn;
use axum::body::{Bytes, HttpBody};
use axum::extract::rejection::BytesRejection;
use axum::extract::{
    DefaultBodyLimit, FromRequestParts, MatchedPath, Path, RawQuery, Request, State,
};
use axum::http::header::{AUTHORIZATION, CONTENT_ENCODING, RETRY_AFTER, WWW_AUTHENTICATE};
use axum::http::request::Parts;
use axum::http::{HeaderMap, HeaderValue, Method, StatusCode};
use axum::middleware::{from_fn_with_state, Next};
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post, put};
use axum::{Json, Router};
use serde::de::DeserializeOwned;
use serde_json::json;
use std::sync::Arc;
use std::time::Instant;
use tokio::sync::Semaphore;
use tracing::Instrument;

/// Requests served, labelled `route` and `status` (counter).
pub const REQUESTS: &str = "thoth_api_requests_total";
/// How long a request took to serve, seconds, labelled `route` (histogram).
pub const REQUEST_SECONDS: &str = "thoth_api_request_seconds";
/// The request memory budget in use, bytes (gauge).
pub const REQUEST_BYTES: &str = "thoth_api_request_bytes";

pub fn router(coordinator: Arc<Coordinator>) -> Router {
    let settings = coordinator.settings();
    // The request memory budget: no engine pool counts a body being read and encoded.
    let budget = Arc::new(Semaphore::new(
        settings.request_bytes.min(Semaphore::MAX_PERMITS),
    ));
    let bounded = |limit: usize| {
        let budget = Arc::clone(&budget);
        let held =
            move |request, next| within_request_bytes(Arc::clone(&budget), limit, request, next);
        (
            DefaultBodyLimit::max(limit),
            axum::middleware::from_fn(held),
        )
    };
    let document = put(put_document)
        .get(get_document)
        .delete(delete_document)
        .layer(bounded(settings.max_document_bytes));
    // Deleting every document takes no body, so it is added past the body limit.
    let documents = post(put_documents)
        .layer(bounded(settings.max_batch_bytes))
        .delete(delete_all);
    Router::new()
        .route("/v1/tenants/{tenant}/collections", post(create).get(list))
        .route(
            "/v1/tenants/{tenant}/collections/{collection}",
            get(get_one).patch(alter).delete(drop_one),
        )
        .route(
            "/v1/tenants/{tenant}/collections/{collection}/documents",
            documents,
        )
        // `documents/`, with an empty Primary key, matches neither route: not found.
        .route(
            "/v1/tenants/{tenant}/collections/{collection}/documents/{pk}",
            document,
        )
        .route(
            "/v1/tenants/{tenant}/collections/{collection}/delete-jobs",
            post(submit_delete_job).get(delete_jobs),
        )
        .route(
            "/v1/tenants/{tenant}/collections/{collection}/delete-jobs/{job_id}",
            get(delete_job),
        )
        .route(
            "/v1/tenants/{tenant}/collections/{collection}/search",
            post(search),
        )
        .fallback(|| async { ApiError::NotFound("no such route".into()) })
        // After the routes: it applies to the routes added so far. axum keeps the Allow header.
        .method_not_allowed_fallback(|| async { ApiError::MethodNotAllowed })
        .layer(axum::middleware::from_fn(identity_encoding_only))
        .layer(from_fn_with_state(
            Arc::clone(&coordinator),
            within_deadline,
        ))
        .layer(from_fn_with_state(Arc::clone(&coordinator), authorize))
        .layer(axum::middleware::from_fn(in_request_span))
        .with_state(coordinator)
}

/// Runs the request in a span holding a new request id, so every line logged while it is
/// served carries it, and counts and times it by route.
async fn in_request_span(request: Request, next: Next) -> Response {
    let span = tracing::info_span!("request", request_id = %uuid::Uuid::now_v7());
    let (method, path) = (request.method().clone(), request.uri().path().to_owned());
    let route = route(&request);
    let start = Instant::now();
    async move {
        let response = next.run(request).await;
        let status = response.status();
        tracing::info!(%method, path, status = status.as_u16(), "request served");
        let labels = [
            ("route", route.clone()),
            ("status", status.as_str().to_owned()),
        ];
        metrics::counter!(REQUESTS, &labels).increment(1);
        metrics::histogram!(REQUEST_SECONDS, "route" => route)
            .record(start.elapsed().as_secs_f64());
        response
    }
    .instrument(span)
    .await
}

/// Holds the size of the request's body in the request memory budget, from before the body
/// is read until the call has answered. A body of undeclared length counts as `limit`, the
/// most its route reads.
///
/// shortcut: held until the answer, not released when the Batches are handed to the engine:
/// the engine does not say when that is. A request's bytes are then counted here and in
/// `memory.ingest_bytes` while its Batches commit.
async fn within_request_bytes(
    budget: Arc<Semaphore>,
    limit: usize,
    request: Request,
    next: Next,
) -> Response {
    let declared = request.body().size_hint().upper();
    let bytes = declared.map_or(limit, |n| limit.min(n as usize));
    let bytes = u32::try_from(bytes).unwrap_or(u32::MAX);
    match budget.try_acquire_many_owned(bytes) {
        Ok(_held) => {
            let _in_use = Held::new(metrics::gauge!(REQUEST_BYTES), f64::from(bytes));
            next.run(request).await
        }
        Err(_) => ApiError::Overloaded.into_response(),
    }
}

/// The status and code of each refusal.
fn status(error: &ApiError) -> (StatusCode, &'static str) {
    match error {
        ApiError::InvalidRequest(_) => (StatusCode::BAD_REQUEST, "invalid_request"),
        ApiError::Refused(_) => (StatusCode::BAD_REQUEST, "refused"),
        ApiError::NotFound(_) => (StatusCode::NOT_FOUND, "not_found"),
        ApiError::MethodNotAllowed => (StatusCode::METHOD_NOT_ALLOWED, "method_not_allowed"),
        ApiError::OpIdConflict => (StatusCode::CONFLICT, "op_id_conflict"),
        ApiError::CollectionExists(_) => (StatusCode::CONFLICT, "collection_exists"),
        ApiError::CollectionDropping(_) => (StatusCode::CONFLICT, "collection_dropping"),
        ApiError::CollectionLimit(_) => (StatusCode::CONFLICT, "collection_limit"),
        ApiError::FieldDropped(_) => (StatusCode::CONFLICT, "field_dropped"),
        ApiError::VectorFixed(_) => (StatusCode::CONFLICT, "vector_fixed"),
        ApiError::TooLarge(_) => (StatusCode::PAYLOAD_TOO_LARGE, "too_large"),
        ApiError::Backpressure { .. } => (StatusCode::TOO_MANY_REQUESTS, "backpressure"),
        ApiError::Overloaded | ApiError::PendingJobs(_) | ApiError::TooManySearches => {
            (StatusCode::TOO_MANY_REQUESTS, "overloaded")
        }
        ApiError::NotIndexed(_) => (StatusCode::BAD_REQUEST, "not_indexed"),
        ApiError::IndexNotReady(_) => (StatusCode::SERVICE_UNAVAILABLE, "index_not_ready"),
        ApiError::ShardUnavailable
        | ApiError::ShardFailed(_)
        | ApiError::Misrouted(_)
        | ApiError::NoPrimaryReplica
        | ApiError::PastFreshnessTarget(_)
        | ApiError::SearchUnserved(_) => (StatusCode::SERVICE_UNAVAILABLE, "shard_unavailable"),
        ApiError::InSyncBelowMin(_) => (StatusCode::SERVICE_UNAVAILABLE, "in_sync_below_min"),
        ApiError::NoLease(_) => (StatusCode::SERVICE_UNAVAILABLE, "no_lease"),
        ApiError::Failover(_) => (StatusCode::SERVICE_UNAVAILABLE, "failover"),
        ApiError::Unauthenticated => (StatusCode::UNAUTHORIZED, "unauthenticated"),
        ApiError::Forbidden => (StatusCode::FORBIDDEN, "forbidden"),
        ApiError::JoinRefused(_) => (StatusCode::CONFLICT, "join_refused"),
        ApiError::SeatRefused(_) => (StatusCode::CONFLICT, "seat_refused"),
        ApiError::RemoveRefused(_) => (StatusCode::CONFLICT, "remove_refused"),
        ApiError::MoveRefused(_) => (StatusCode::CONFLICT, "move_refused"),
        ApiError::ClusterUnavailable(_) => (StatusCode::SERVICE_UNAVAILABLE, "cluster_unavailable"),
        ApiError::RecoveryRefused(_) => (StatusCode::CONFLICT, "recovery_refused"),
        ApiError::ResetRefused(_) => (StatusCode::CONFLICT, "reset_refused"),
        ApiError::LevelRefused(_) => (StatusCode::CONFLICT, "level_refused"),
        ApiError::CoverageChanged => (StatusCode::CONFLICT, "coverage_changed"),
        ApiError::Deadline => (StatusCode::GATEWAY_TIMEOUT, "deadline"),
        ApiError::Internal(_) => (StatusCode::INTERNAL_SERVER_ERROR, "internal"),
    }
}

/// How long a client should wait before it retries, in seconds, for the refusals that say.
fn retry_after(error: &ApiError) -> Option<u64> {
    match error {
        ApiError::Backpressure { retry_after_secs } => Some(*retry_after_secs),
        ApiError::Overloaded
        | ApiError::PendingJobs(_)
        | ApiError::TooManySearches
        | ApiError::IndexNotReady(_)
        | ApiError::NoPrimaryReplica
        | ApiError::SearchUnserved(_)
        | ApiError::InSyncBelowMin(_)
        | ApiError::NoLease(_)
        | ApiError::Failover(_) => Some(1),
        _ => None,
    }
}

/// `{ "code", "message" }`.
fn error_body(error: &ApiError) -> serde_json::Value {
    if let ApiError::Internal(cause) = error {
        tracing::error!(cause, "internal error");
    }
    json!({ "code": status(error).1, "message": error.to_string() })
}

/// The answer to a refused call; a failed batch adds each Shard's outcome, `shards`.
fn refusal(error: &ApiError, shards: Option<serde_json::Value>) -> Response {
    let mut body = json!({ "error": error_body(error) });
    if let Some(shards) = shards {
        body["shards"] = shards;
    }
    let mut response = (status(error).0, Json(body)).into_response();
    if let Some(seconds) = retry_after(error) {
        (response.headers_mut()).insert(RETRY_AFTER, HeaderValue::from(seconds));
    }
    if *error == ApiError::Unauthenticated {
        let bearer = HeaderValue::from_static("Bearer");
        response.headers_mut().insert(WWW_AUTHENTICATE, bearer);
    }
    response
}

/// The `route` label: the method and the route template the request matched, or `unmatched`.
/// Never the raw path nor a method a client invents, so the series stay few.
fn route(request: &Request) -> String {
    let Some(template) = request.extensions().get::<MatchedPath>() else {
        return "unmatched".into();
    };
    let method = match *request.method() {
        Method::GET
        | Method::HEAD
        | Method::POST
        | Method::PUT
        | Method::PATCH
        | Method::DELETE => request.method().as_str(),
        _ => "OTHER",
    };
    format!("{method} {}", template.as_str())
}

impl IntoResponse for ApiError {
    fn into_response(self) -> Response {
        refusal(&self, None)
    }
}

/// Every call needs a key, and creating, altering or dropping a Collection a management key.
/// Then the key must act for the path's Tenant: one it may not act for is not found, as one
/// that does not exist is.
async fn authorize(
    State(coordinator): State<Arc<Coordinator>>,
    request: Request,
    next: Next,
) -> Response {
    let authorization = request.headers().get(AUTHORIZATION).map(|v| v.as_bytes());
    let key = match coordinator.authenticate(authorization) {
        Ok(key) => key,
        Err(e) => return e.into_response(),
    };
    let path = request.uri().path();
    if needs_management_key(request.method(), path) && key != KeyClass::Management {
        return ApiError::Forbidden.into_response();
    }
    // shortcut: the raw segment, so a percent-encoded Tenant name is not found; decode it if
    // a client ever needs that (a Tenant name never needs encoding).
    if let ["", "v1", "tenants", tenant, ..] = path.split('/').collect::<Vec<_>>()[..] {
        if !coordinator.may_act_for(key, tenant) {
            return ApiError::NotFound(format!("no Tenant `{tenant}`")).into_response();
        }
    }
    next.run(request).await
}

/// Creating (`POST .../collections`), altering (`PATCH`) and dropping (`DELETE
/// .../collections/{collection}`) a Collection.
fn needs_management_key(method: &Method, path: &str) -> bool {
    match path.split('/').collect::<Vec<_>>()[..] {
        ["", "v1", "tenants", _, "collections"] => method == Method::POST,
        ["", "v1", "tenants", _, "collections", _] => {
            method == Method::PATCH || method == Method::DELETE
        }
        _ => false,
    }
}

/// A call still running at the request deadline is answered 504 and dropped. A write's Batch
/// may still commit: its outcome is unknown.
async fn within_deadline(
    State(coordinator): State<Arc<Coordinator>>,
    request: Request,
    next: Next,
) -> Response {
    let deadline = coordinator.settings().request_deadline;
    match tokio::time::timeout(deadline, next.run(request)).await {
        Ok(response) => response,
        Err(_) => ApiError::Deadline.into_response(),
    }
}

/// A body is read as sent: one with a `Content-Encoding` other than `identity` is refused
/// rather than parsed as compressed bytes.
async fn identity_encoding_only(request: Request, next: Next) -> Response {
    match request.headers().get(CONTENT_ENCODING) {
        Some(coding) if !coding.as_bytes().eq_ignore_ascii_case(b"identity") => {
            ApiError::InvalidRequest("a body with a Content-Encoding is not accepted".into())
                .into_response()
        }
        _ => next.run(request).await,
    }
}

/// `Path`, refusing in the one error shape: a path parameter that is not UTF-8 once decoded
/// would otherwise get axum's plain text.
pub(crate) struct ApiPath<T>(pub T);

impl<S: Send + Sync, T: DeserializeOwned + Send> FromRequestParts<S> for ApiPath<T> {
    type Rejection = ApiError;

    async fn from_request_parts(parts: &mut Parts, state: &S) -> Result<Self, ApiError> {
        match Path::<T>::from_request_parts(parts, state).await {
            Ok(Path(value)) => Ok(Self(value)),
            Err(e) => Err(ApiError::InvalidRequest(e.body_text())),
        }
    }
}

/// The body as JSON. Read as bytes, not through `Json`, so a wrong content type or bad JSON
/// gets the one error shape. The route's body limit bounds it (axum's default is 2 MiB).
pub(crate) fn parse<T: DeserializeOwned>(
    body: Result<Bytes, BytesRejection>,
) -> Result<T, ApiError> {
    serde_json::from_slice(&read(body)?).map_err(|e| ApiError::InvalidRequest(e.to_string()))
}

/// The body, or why it could not be read: over its route's limit, or cut short.
fn read(body: Result<Bytes, BytesRejection>) -> Result<Bytes, ApiError> {
    body.map_err(|e| match e.status() {
        StatusCode::PAYLOAD_TOO_LARGE => ApiError::TooLarge(e.body_text()),
        _ => ApiError::InvalidRequest(e.body_text()),
    })
}

/// The Op id a client sent, if any.
fn op_id(headers: &HeaderMap) -> Option<Vec<u8>> {
    headers.get("op-id").map(|v| v.as_bytes().to_vec())
}

async fn create(
    State(coordinator): State<Arc<Coordinator>>,
    ApiPath(tenant): ApiPath<String>,
    body: Result<Bytes, BytesRejection>,
) -> Result<(StatusCode, Json<CollectionInfo>), ApiError> {
    let created = coordinator.create_collection(&tenant, parse(body)?).await?;
    Ok((StatusCode::CREATED, Json(created)))
}

async fn get_one(
    State(coordinator): State<Arc<Coordinator>>,
    ApiPath((tenant, name)): ApiPath<(String, String)>,
) -> Result<Json<CollectionInfo>, ApiError> {
    Ok(Json(coordinator.get_collection(&tenant, &name).await?))
}

async fn alter(
    State(coordinator): State<Arc<Coordinator>>,
    ApiPath((tenant, name)): ApiPath<(String, String)>,
    body: Result<Bytes, BytesRejection>,
) -> Result<Json<CollectionInfo>, ApiError> {
    let alter: CollectionAlter = parse(body)?;
    let altered = coordinator.alter_collection(&tenant, &name, alter);
    Ok(Json(altered.await?))
}

/// 202: the drop is committed and runs in the background.
async fn drop_one(
    State(coordinator): State<Arc<Coordinator>>,
    ApiPath((tenant, name)): ApiPath<(String, String)>,
) -> Result<(StatusCode, Json<CollectionInfo>), ApiError> {
    let dropping = coordinator.drop_collection(&tenant, &name).await?;
    Ok((StatusCode::ACCEPTED, Json(dropping)))
}

async fn list(
    State(coordinator): State<Arc<Coordinator>>,
    ApiPath(tenant): ApiPath<String>,
) -> Result<Json<serde_json::Value>, ApiError> {
    let collections = coordinator.list_collections(&tenant).await?;
    Ok(Json(json!({ "collections": collections })))
}

/// Tenant, Collection and Primary key.
type DocumentPath = ApiPath<(String, String, String)>;

async fn put_document(
    State(coordinator): State<Arc<Coordinator>>,
    ApiPath((tenant, collection, pk)): DocumentPath,
    headers: HeaderMap,
    body: Result<Bytes, BytesRejection>,
) -> Result<Json<Written>, ApiError> {
    let (at, document) = ((&*tenant, &*collection, &*pk), parse(body)?);
    let written = coordinator.put_document(at, op_id(&headers), document);
    Ok(Json(written.await?))
}

async fn get_document(
    State(coordinator): State<Arc<Coordinator>>,
    ApiPath((tenant, collection, pk)): DocumentPath,
    RawQuery(query): RawQuery,
) -> Result<Json<Document>, ApiError> {
    let mut vectors = false;
    for parameter in query.iter().flat_map(|q| q.split('&')) {
        vectors = match parameter {
            "vectors=true" => true,
            "vectors=false" => false,
            other => {
                let why = format!("query parameter `{other}`: only `vectors=true|false` is known");
                return Err(ApiError::InvalidRequest(why));
            }
        };
    }
    let at = (&*tenant, &*collection, &*pk);
    Ok(Json(coordinator.get_document(at, vectors).await?))
}

async fn delete_document(
    State(coordinator): State<Arc<Coordinator>>,
    ApiPath((tenant, collection, pk)): DocumentPath,
    headers: HeaderMap,
) -> Result<Json<Written>, ApiError> {
    let at = (&*tenant, &*collection, &*pk);
    let written = coordinator.delete_document(at, op_id(&headers));
    Ok(Json(written.await?))
}

async fn put_documents(
    State(coordinator): State<Arc<Coordinator>>,
    ApiPath((tenant, collection)): ApiPath<(String, String)>,
    headers: HeaderMap,
    body: Result<Bytes, BytesRejection>,
) -> Result<Response, ApiError> {
    let (at, body) = ((&*tenant, &*collection), read(body)?);
    let parts = coordinator.put_documents(at, op_id(&headers), &body);
    let parts = parts.await?;
    let shards: Vec<_> = (parts.iter())
        .map(|part| match &part.outcome {
            Ok(ack) => json!({
                "shard": part.shard,
                "first_seq": ack.first_seq,
                "last_seq": ack.last_seq,
                "documents": part.documents,
            }),
            Err(error) => json!({
                "shard": part.shard,
                "documents": part.documents,
                "error": error_body(error),
            }),
        })
        .collect();
    // Success only if every part committed. Otherwise the gravest failure answers for the
    // request, the longest wait among equals, and the body lists each Shard's outcome.
    let failed = parts.iter().filter_map(|part| part.outcome.as_ref().err());
    Ok(
        match failed.max_by_key(|e| (status(e).0.as_u16(), retry_after(e))) {
            None => Json(json!({ "shards": shards })).into_response(),
            Some(gravest) => refusal(gravest, Some(json!(shards))),
        },
    )
}

/// Tenant and Collection.
type CollectionPath = ApiPath<(String, String)>;

async fn submit_delete_job(
    State(coordinator): State<Arc<Coordinator>>,
    ApiPath((tenant, collection)): CollectionPath,
    headers: HeaderMap,
    body: Result<Bytes, BytesRejection>,
) -> Result<(StatusCode, Json<DeleteJob>), ApiError> {
    let DeleteJobIn { filter } = parse(body)?;
    let at = (&*tenant, &*collection);
    let job = coordinator.submit_delete_job(at, op_id(&headers), filter);
    Ok((StatusCode::ACCEPTED, Json(job.await?)))
}

/// Deletes every document: the same Delete job as `{"all": true}`.
async fn delete_all(
    State(coordinator): State<Arc<Coordinator>>,
    ApiPath((tenant, collection)): CollectionPath,
    headers: HeaderMap,
) -> Result<(StatusCode, Json<DeleteJob>), ApiError> {
    let at = (&*tenant, &*collection);
    let job = coordinator.submit_delete_job(at, op_id(&headers), FilterIn::All(true));
    Ok((StatusCode::ACCEPTED, Json(job.await?)))
}

async fn delete_job(
    State(coordinator): State<Arc<Coordinator>>,
    ApiPath((tenant, collection, job_id)): ApiPath<(String, String, String)>,
) -> Result<Json<DeleteJob>, ApiError> {
    let at = (&*tenant, &*collection);
    Ok(Json(coordinator.delete_job(at, &job_id).await?))
}

async fn delete_jobs(
    State(coordinator): State<Arc<Coordinator>>,
    ApiPath((tenant, collection)): CollectionPath,
) -> Result<Json<serde_json::Value>, ApiError> {
    let jobs = coordinator.delete_jobs((&tenant, &collection)).await?;
    Ok(Json(json!({ "jobs": jobs })))
}

async fn search(
    State(coordinator): State<Arc<Coordinator>>,
    ApiPath((tenant, collection)): ApiPath<(String, String)>,
    body: Result<Bytes, BytesRejection>,
) -> Result<Json<SearchResults>, ApiError> {
    let found = coordinator.search((&tenant, &collection), parse(body)?);
    Ok(Json(found.await?))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn create_alter_and_drop_need_a_management_key_by_method_and_path() {
        let collections = "/v1/tenants/default/collections";
        let articles = "/v1/tenants/default/collections/articles";
        let document = "/v1/tenants/default/collections/articles/documents/doc-1";
        for (method, path, needs) in [
            (Method::POST, collections, true),
            (Method::PATCH, articles, true),
            (Method::DELETE, articles, true),
            (Method::GET, collections, false),
            (Method::GET, articles, false),
            (Method::PUT, document, false),
            (Method::DELETE, document, false),
            (
                Method::POST,
                "/v1/tenants/default/collections/articles/documents",
                false,
            ),
            (
                Method::DELETE,
                "/v1/tenants/default/collections/articles/documents",
                false,
            ),
        ] {
            assert_eq!(
                needs_management_key(&method, path),
                needs,
                "{method} {path}"
            );
        }
    }
}

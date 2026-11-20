//! The API port: routes under `/v1/tenants/{tenant}/...`, JSON, limits and the error mapping. A
//! handler only parses, calls the coordinator and maps the result. `openapi.yaml` beside this
//! crate's manifest is the contract; the HTTP tests check every response against it.
use crate::codec::Document;
use crate::coordinator::{
    ApiError, CollectionAlter, CollectionInfo, Coordinator, DeleteJob, DeleteJobIn, KeyClass,
    Written,
};
use crate::filter::FilterIn;
use axum::body::Bytes;
use axum::extract::rejection::BytesRejection;
use axum::extract::{DefaultBodyLimit, FromRequestParts, Path, RawQuery, Request, State};
use axum::http::header::{AUTHORIZATION, RETRY_AFTER, WWW_AUTHENTICATE};
use axum::http::request::Parts;
use axum::http::{HeaderMap, HeaderValue, Method, StatusCode};
use axum::middleware::{from_fn_with_state, Next};
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post, put};
use axum::{Json, Router};
use serde::de::DeserializeOwned;
use serde_json::json;
use std::sync::Arc;
use tracing::Instrument;

pub fn router(coordinator: Arc<Coordinator>) -> Router {
    let document = put(put_document)
        .get(get_document)
        .delete(delete_document)
        .layer(DefaultBodyLimit::max(
            coordinator.settings().max_document_bytes,
        ));
    Router::new()
        .route("/v1/tenants/{tenant}/collections", post(create).get(list))
        .route(
            "/v1/tenants/{tenant}/collections/{collection}",
            get(get_one).patch(alter),
        )
        .route(
            "/v1/tenants/{tenant}/collections/{collection}/documents/{pk}",
            document,
        )
        // `documents/`, with an empty Primary key, matches neither route: not found.
        .route(
            "/v1/tenants/{tenant}/collections/{collection}/documents",
            axum::routing::delete(delete_all),
        )
        .route(
            "/v1/tenants/{tenant}/collections/{collection}/delete-jobs",
            post(submit_delete_job).get(delete_jobs),
        )
        .route(
            "/v1/tenants/{tenant}/collections/{collection}/delete-jobs/{job_id}",
            get(delete_job),
        )
        .fallback(|| async { ApiError::NotFound("no such route".into()) })
        .layer(from_fn_with_state(
            Arc::clone(&coordinator),
            within_deadline,
        ))
        .layer(from_fn_with_state(Arc::clone(&coordinator), authorize))
        .layer(axum::middleware::from_fn(in_request_span))
        .with_state(coordinator)
}

/// Runs the request in a span holding a new request id, so every line logged while it is
/// served carries it.
async fn in_request_span(request: Request, next: Next) -> Response {
    let span = tracing::info_span!("request", request_id = %uuid::Uuid::now_v7());
    let (method, path) = (request.method().clone(), request.uri().path().to_owned());
    async move {
        let response = next.run(request).await;
        tracing::info!(%method, path, status = response.status().as_u16(), "request served");
        response
    }
    .instrument(span)
    .await
}

impl IntoResponse for ApiError {
    fn into_response(self) -> Response {
        let (status, code) = match &self {
            ApiError::InvalidRequest(_) => (StatusCode::BAD_REQUEST, "invalid_request"),
            ApiError::Refused(_) => (StatusCode::BAD_REQUEST, "refused"),
            ApiError::NotFound(_) => (StatusCode::NOT_FOUND, "not_found"),
            ApiError::OpIdConflict => (StatusCode::CONFLICT, "op_id_conflict"),
            ApiError::CollectionExists(_) => (StatusCode::CONFLICT, "collection_exists"),
            ApiError::CollectionLimit(_) => (StatusCode::CONFLICT, "collection_limit"),
            ApiError::FieldDropped(_) => (StatusCode::CONFLICT, "field_dropped"),
            ApiError::VectorFixed(_) => (StatusCode::CONFLICT, "vector_fixed"),
            ApiError::TooLarge(_) => (StatusCode::PAYLOAD_TOO_LARGE, "too_large"),
            ApiError::PendingJobs(_) => (StatusCode::TOO_MANY_REQUESTS, "overloaded"),
            ApiError::ShardUnavailable | ApiError::ShardFailed(_) => {
                (StatusCode::SERVICE_UNAVAILABLE, "shard_unavailable")
            }
            ApiError::Unauthenticated => (StatusCode::UNAUTHORIZED, "unauthenticated"),
            ApiError::Forbidden => (StatusCode::FORBIDDEN, "forbidden"),
            ApiError::Deadline => (StatusCode::GATEWAY_TIMEOUT, "deadline"),
            ApiError::Internal(cause) => {
                tracing::error!(cause, "internal error");
                (StatusCode::INTERNAL_SERVER_ERROR, "internal")
            }
        };
        let body = json!({ "error": { "code": code, "message": self.to_string() } });
        let mut response = (status, Json(body)).into_response();
        if status == StatusCode::UNAUTHORIZED {
            let bearer = HeaderValue::from_static("Bearer");
            response.headers_mut().insert(WWW_AUTHENTICATE, bearer);
        }
        if status == StatusCode::TOO_MANY_REQUESTS {
            (response.headers_mut()).insert(RETRY_AFTER, HeaderValue::from_static("1"));
        }
        response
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

/// `Path`, refusing in the one error shape: a path parameter that is not UTF-8 once decoded
/// would otherwise get axum's plain text.
struct ApiPath<T>(T);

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
fn parse<T: DeserializeOwned>(body: Result<Bytes, BytesRejection>) -> Result<T, ApiError> {
    let body = body.map_err(|e| match e.status() {
        StatusCode::PAYLOAD_TOO_LARGE => ApiError::TooLarge(e.body_text()),
        _ => ApiError::InvalidRequest(e.body_text()),
    })?;
    serde_json::from_slice(&body).map_err(|e| ApiError::InvalidRequest(e.to_string()))
}

/// The Op id a client sent, if any. The engine checks it.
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

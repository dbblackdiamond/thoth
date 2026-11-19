//! The API port: routes under `/v1/tenants/{tenant}/...`, JSON and the error mapping. A handler
//! only parses, calls the coordinator and maps the result.
use crate::coordinator::{ApiError, CollectionDecl, CollectionInfo, Coordinator};
use axum::body::Bytes;
use axum::extract::rejection::BytesRejection;
use axum::extract::{Path, Request, State};
use axum::http::StatusCode;
use axum::middleware::Next;
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post};
use axum::{Json, Router};
use serde_json::json;
use std::sync::Arc;
use tracing::Instrument;

pub fn router(coordinator: Arc<Coordinator>) -> Router {
    Router::new()
        .route("/v1/tenants/{tenant}/collections", post(create).get(list))
        .route("/v1/tenants/{tenant}/collections/{name}", get(get_one))
        .fallback(|| async { ApiError::NotFound("no such route".into()) })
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
            ApiError::NotFound(_) => (StatusCode::NOT_FOUND, "not_found"),
            ApiError::CollectionExists(_) => (StatusCode::CONFLICT, "collection_exists"),
            ApiError::CollectionLimit(_) => (StatusCode::CONFLICT, "collection_limit"),
            ApiError::TooLarge(_) => (StatusCode::PAYLOAD_TOO_LARGE, "too_large"),
            ApiError::ShardUnavailable => (StatusCode::SERVICE_UNAVAILABLE, "shard_unavailable"),
            ApiError::Internal(cause) => {
                tracing::error!(cause, "internal error");
                (StatusCode::INTERNAL_SERVER_ERROR, "internal")
            }
        };
        let body = json!({ "error": { "code": code, "message": self.to_string() } });
        (status, Json(body)).into_response()
    }
}

async fn create(
    State(coordinator): State<Arc<Coordinator>>,
    Path(tenant): Path<String>,
    body: Result<Bytes, BytesRejection>,
) -> Result<(StatusCode, Json<CollectionInfo>), ApiError> {
    // The body is read as bytes, not through `Json`, so a wrong content type or bad JSON gets
    // the one error shape. axum's default limit bounds it at 2 MiB.
    let body = body.map_err(|e| match e.status() {
        StatusCode::PAYLOAD_TOO_LARGE => ApiError::TooLarge(e.body_text()),
        _ => ApiError::InvalidRequest(e.body_text()),
    })?;
    let decl: CollectionDecl =
        serde_json::from_slice(&body).map_err(|e| ApiError::InvalidRequest(e.to_string()))?;
    let created = coordinator.create_collection(&tenant, decl).await?;
    Ok((StatusCode::CREATED, Json(created)))
}

async fn get_one(
    State(coordinator): State<Arc<Coordinator>>,
    Path((tenant, name)): Path<(String, String)>,
) -> Result<Json<CollectionInfo>, ApiError> {
    Ok(Json(coordinator.get_collection(&tenant, &name).await?))
}

async fn list(
    State(coordinator): State<Arc<Coordinator>>,
    Path(tenant): Path<String>,
) -> Result<Json<serde_json::Value>, ApiError> {
    let collections = coordinator.list_collections(&tenant).await?;
    Ok(Json(json!({ "collections": collections })))
}

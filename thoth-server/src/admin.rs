//! The admin port: the liveness and readiness probes, the metrics and the ingest stats.
//! Read-only, no key; for the cluster's own network, not for clients.
use crate::coordinator::Coordinator;
use axum::extract::State;
use axum::http::header::CONTENT_TYPE;
use axum::http::StatusCode;
use axum::response::IntoResponse;
use axum::routing::get;
use axum::{Json, Router};
use serde_json::{json, Value};
use std::sync::{Arc, OnceLock};
use thoth_engine::telemetry::Telemetry;

/// Set once start is done: the Engine is open, the catalog loaded, every Collection reconciled.
pub type Started = Arc<OnceLock<Arc<Coordinator>>>;

/// `telemetry` is what `GET /metrics` renders: the process's global recorder, so that every
/// `thoth_*` series, the engine's and the Server's, is in it.
pub fn router(started: Started, telemetry: Telemetry) -> Router {
    Router::new()
        // Passes as soon as the process is up, so a long recovery is not killed.
        .route("/livez", get(|| async { StatusCode::OK }))
        .route("/readyz", get(ready))
        .route("/stats", get(stats))
        .route(
            "/metrics",
            get(move || std::future::ready(metrics(&telemetry))),
        )
        .with_state(started)
}

/// Every series in the Prometheus text format.
fn metrics(telemetry: &Telemetry) -> impl IntoResponse {
    let text = telemetry.snapshot().prometheus();
    ([(CONTENT_TYPE, "text/plain; version=0.0.4")], text)
}

/// 200 once start is done and every Shard is open, until the Server stops; otherwise 503,
/// naming each Collection and Shard that is not open and why.
async fn ready(State(started): State<Started>) -> (StatusCode, Json<Value>) {
    let (starting, not_open, stopping) = match started.get() {
        None => (true, Vec::new(), false),
        Some(c) => (false, c.not_open(), c.stopping().is_some()),
    };
    let ready = !starting && not_open.is_empty() && !stopping;
    let status = match ready {
        true => StatusCode::OK,
        false => StatusCode::SERVICE_UNAVAILABLE,
    };
    let body = json!({ "ready": ready, "starting": starting, "not_open": not_open });
    (status, Json(body))
}

/// The uptime, the documents ingested and their rates ([`crate::stats::Stats`]); 503 while
/// the Server is starting.
async fn stats(State(started): State<Started>) -> (StatusCode, Json<Value>) {
    match started.get() {
        Some(c) => (StatusCode::OK, Json(json!(c.stats()))),
        None => (
            StatusCode::SERVICE_UNAVAILABLE,
            Json(json!({ "starting": true })),
        ),
    }
}

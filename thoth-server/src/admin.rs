//! The admin port: the liveness and readiness probes. Read-only, no key; for the cluster's own
//! network, not for clients.
use crate::coordinator::Coordinator;
use axum::extract::State;
use axum::http::StatusCode;
use axum::routing::get;
use axum::{Json, Router};
use serde_json::{json, Value};
use std::sync::{Arc, OnceLock};

/// Set once start is done: the Engine is open, the catalog loaded, every Collection reconciled.
pub type Started = Arc<OnceLock<Arc<Coordinator>>>;

pub fn router(started: Started) -> Router {
    Router::new()
        // Passes as soon as the process is up, so a long recovery is not killed.
        .route("/livez", get(|| async { StatusCode::OK }))
        .route("/readyz", get(ready))
        .with_state(started)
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

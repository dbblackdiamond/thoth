//! The admin port: the liveness and readiness probes, the metrics, the ingest stats, the
//! cluster's Nodes and its Placement, which take no key, and the cluster operations, which take
//! a management key.
//! For the cluster's own network, not for clients.
use crate::catalog::Catalog;
use crate::coordinator::{ApiError, Coordinator, KeyClass};
use axum::body::Bytes;
use axum::extract::rejection::BytesRejection;
use axum::extract::State;
use axum::http::header::{AUTHORIZATION, CONTENT_TYPE};
use axum::http::{HeaderMap, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post};
use axum::{Json, Router};
use serde::Deserialize;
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
        .route("/cluster/nodes", get(nodes))
        .route("/cluster/placement", get(placement))
        .route("/cluster/join", post(join))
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

/// 503 while the Server is starting.
fn starting() -> Response {
    let body = Json(json!({ "starting": true }));
    (StatusCode::SERVICE_UNAVAILABLE, body).into_response()
}

/// The uptime, the documents ingested and their rates ([`crate::stats::Stats`]); 503 while
/// the Server is starting.
async fn stats(State(started): State<Started>) -> Response {
    match started.get() {
        Some(c) => Json(json!(c.stats())).into_response(),
        None => starting(),
    }
}

/// The cluster's Nodes as this Node's Catalog records them, its voter count and its version.
fn listing(catalog: &Catalog) -> Value {
    let node = |(id, n): (_, &crate::catalog::NodeRecord)| {
        let (api, cluster) = (n.addr.api, &n.addr.cluster);
        json!({ "id": id, "api": api, "cluster": cluster, "state": n.state, "voter": n.voter })
    };
    let nodes: Vec<Value> = catalog.nodes.iter().map(node).collect();
    let voter_count = catalog.voter_count;
    json!({ "version": catalog.version, "voter_count": voter_count, "nodes": nodes })
}

/// `GET /cluster/nodes`: [`listing`]; 503 while the Server is starting.
async fn nodes(State(started): State<Started>) -> Response {
    match started.get() {
        Some(c) => Json(listing(&c.catalog())).into_response(),
        None => starting(),
    }
}

/// `GET /cluster/placement`: every Collection's Shards, each with its hash range, Placement,
/// Primary Replica, Primary term and In-sync set, as this Node's Catalog records them, and its
/// version; 503 while the Server is starting.
async fn placement(State(started): State<Started>) -> Response {
    let Some(c) = started.get() else {
        return starting();
    };
    let catalog = c.catalog();
    let collection = |c: &crate::catalog::Collection| {
        let (id, name, state, shards) = (c.id, &c.name, c.state, &c.shards);
        json!({ "id": id, "name": name, "state": state, "shards": shards })
    };
    let collections: Vec<Value> = catalog.collections.iter().map(collection).collect();
    Json(json!({ "version": catalog.version, "collections": collections })).into_response()
}

/// The body of `POST /cluster/join`.
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct JoinIn {
    /// The cluster address of any Node of the cluster to join.
    address: String,
}

/// `POST /cluster/join`, with a management key: this Node joins the cluster of the Node at
/// `address`, and answers the Nodes once it holds the cluster's Catalog.
async fn join(
    State(started): State<Started>,
    headers: HeaderMap,
    body: Result<Bytes, BytesRejection>,
) -> Response {
    let Some(coordinator) = started.get() else {
        return starting();
    };
    let joined = async {
        let key = coordinator.authenticate(headers.get(AUTHORIZATION).map(|v| v.as_bytes()))?;
        if key != KeyClass::Management {
            return Err(ApiError::Forbidden);
        }
        let JoinIn { address } = crate::http::parse(body)?;
        coordinator.join(address).await
    };
    match joined.await {
        Ok(()) => Json(listing(&coordinator.catalog())).into_response(),
        Err(e) => e.into_response(),
    }
}

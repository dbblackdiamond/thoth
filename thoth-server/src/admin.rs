//! The admin port: the liveness and readiness probes, the metrics, the ingest stats, the
//! cluster's Nodes and its Placement, which take no key, and the cluster operations, which take
//! a management key.
//! For the cluster's own network, not for clients.
use crate::catalog::{Catalog, RELEASE, VOTERS_DOWN};
use crate::coordinator::{ApiError, Coordinator, KeyClass};
use crate::http::ApiPath;
use axum::body::Bytes;
use axum::extract::rejection::BytesRejection;
use axum::extract::State;
use axum::http::header::{AUTHORIZATION, CONTENT_TYPE};
use axum::http::{HeaderMap, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::routing::{delete, get, post, put};
use axum::{Json, Router};
use humantime_serde::re::humantime::format_rfc3339_seconds;
use serde::Deserialize;
use serde_json::{json, Value};
use std::collections::BTreeSet;
use std::sync::{Arc, OnceLock};
use std::time::{Duration, UNIX_EPOCH};
use thoth_engine::telemetry::Telemetry;
use uuid::Uuid;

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
            get(move |State(started)| std::future::ready(metrics(&telemetry, &started))),
        )
        .route("/cluster/nodes", get(nodes))
        .route("/cluster/placement", get(placement))
        .route("/cluster/join", post(join))
        .route("/cluster/nodes/{id}", delete(remove))
        .route("/cluster/nodes/{id}/drain", post(drain))
        .route("/cluster/nodes/{id}/unseat", post(unseat))
        .route("/cluster/recover", post(recover))
        .route("/cluster/voter-count", put(voter_count))
        .route("/cluster/level", post(raise_level))
        .route("/cluster/moves", post(start_move))
        .route("/cluster/moves/{id}", delete(abort_move))
        .route("/cluster/moves/{id}/promote", post(promote_move))
        .route(
            "/cluster/collections/{id}/shards/{shard_id}/reset",
            post(reset_shard),
        )
        .route(
            "/cluster/collections/{id}/shards/{shard_id}/replicas",
            post(add_replica),
        )
        .route(
            "/cluster/collections/{id}/shards/{shard_id}/replicas/{node}",
            delete(remove_replica),
        )
        .route(
            "/cluster/collections/{id}/shards/{shard_id}/replicas/{node}/replace",
            post(replace_replica),
        )
        .with_state(started)
}

/// Every series in the Prometheus text format. The voters down are counted at each scrape:
/// liveness is in the Leader's memory only; and so are the Replicas' Indexing lags, which
/// their writers measure.
fn metrics(telemetry: &Telemetry, started: &Started) -> impl IntoResponse {
    if let Some(c) = started.get() {
        let down = c.voters_down() as f64;
        telemetry.in_scope(|| ::metrics::gauge!(VOTERS_DOWN).set(down));
        c.report_indexing_lags();
    }
    let text = telemetry.snapshot().prometheus();
    ([(CONTENT_TYPE, "text/plain; version=0.0.4")], text)
}

/// 200 once start is done and every Shard is open, until the Server stops; otherwise 503,
/// naming each Collection and Shard that is not open and why. Shards below their `replicas`
/// are reported, `below_replicas`, and fail nothing: the Node serves them as well as before.
async fn ready(State(started): State<Started>) -> (StatusCode, Json<Value>) {
    let (starting, not_open, stopping, below) = match started.get() {
        None => (true, Vec::new(), false, None),
        Some(c) => {
            let below = below_replicas(&c.catalog());
            (false, c.not_open(), c.stopping().is_some(), below)
        }
    };
    let ready = !starting && not_open.is_empty() && !stopping;
    let status = match ready {
        true => StatusCode::OK,
        false => StatusCode::SERVICE_UNAVAILABLE,
    };
    let mut body = json!({ "ready": ready, "starting": starting, "not_open": not_open });
    if let Some(below) = below {
        body["below_replicas"] = below;
    }
    (status, Json(body))
}

/// How many Shards below their `replicas` readiness names.
const BELOW_REPLICAS_NAMED: usize = 10;

/// The Shards [`Collection::below_replicas`](crate::catalog::Collection::below_replicas) as
/// `catalog` holds them: their `count`, and the first [`BELOW_REPLICAS_NAMED`] by Collection and
/// Shard, each with its In-sync set's size and its `replicas`; `None` when there is none.
fn below_replicas(catalog: &Catalog) -> Option<Value> {
    let below: Vec<Value> = (catalog.collections.iter())
        .flat_map(|c| {
            let below = c.shards.iter().filter(|s| c.below_replicas(s));
            below.map(|s| {
                let (in_sync, replicas) = (s.in_sync.len(), c.replicas);
                json!({ "collection": c.name, "collection_id": c.id, "shard": s.shard_id, "in_sync": in_sync, "replicas": replicas })
            })
        })
        .collect();
    let count = below.len();
    let shards: Vec<Value> = below.into_iter().take(BELOW_REPLICAS_NAMED).collect();
    (count > 0).then(|| json!({ "count": count, "shards": shards }))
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

/// The cluster's Nodes as this Node's Catalog records them, its voter count, its level (`null`
/// while it has none), the level `POST /cluster/level` would raise it to (`level_due`, `null`
/// when none) and its version, and whether the Leader counts each Node down (`down`, `null`
/// when no Leader answers). A Node's `api` is its `api_address`, or its `api_bind` when it sets
/// none; its `release` the release it was recorded running.
fn listing(catalog: &Catalog, down: Option<&BTreeSet<Uuid>>) -> Value {
    let node = |(id, n): (&Uuid, &crate::catalog::NodeRecord)| {
        let api = (n.addr.api_address.clone()).or_else(|| n.addr.api.map(|a| a.to_string()));
        let (cluster, voter, release) = (&n.addr.cluster, n.voter, &n.addr.release);
        let down = down.map(|d| d.contains(id));
        json!({ "id": id, "api": api, "cluster": cluster, "state": n.state, "voter": voter, "down": down, "release": release })
    };
    let nodes: Vec<Value> = catalog.nodes.iter().map(node).collect();
    let (voter_count, level) = (catalog.voter_count, catalog.level.map(|l| l.to_string()));
    let level_due = catalog.level_due(RELEASE).map(|l| l.to_string());
    json!({ "version": catalog.version, "voter_count": voter_count, "level": level, "level_due": level_due, "nodes": nodes })
}

/// `GET /cluster/nodes`: [`listing`]; 503 while the Server is starting.
async fn nodes(State(started): State<Started>) -> Response {
    match started.get() {
        Some(c) => listed(c).await,
        None => starting(),
    }
}

/// `GET /cluster/placement`: every Collection's Shards, each with its hash range, Placement,
/// Primary Replica, Secondary Replicas, Primary term, In-sync set, the Replicas catching up and
/// the Move under way, as this Node's Catalog records them, and its version; 503 while the
/// Server is starting.
async fn placement(State(started): State<Started>) -> Response {
    match started.get() {
        Some(c) => placed(c).await,
        None => starting(),
    }
}

/// The Placement listing, as `coordinator` reads it.
async fn placed(coordinator: &Arc<Coordinator>) -> Response {
    Json(placement_of(coordinator).await).into_response()
}

/// The Placement listing: a Move before its hand-over whose destination answers that it waits,
/// as its Replica cannot lead yet or its Nodes' releases refuse it, lists why, `waiting`
/// (`Coordinator::waiting_to_lead`). Each Shard lists its `secondary_replicas`
/// (`ShardRange::secondary_replicas`), the placed Replicas outside its In-sync set,
/// `catching_up`, and whether its In-sync set is smaller than `replicas`, `below_replicas`
/// (`Collection::below_replicas`); each Collection its `replicas` and `min_in_sync`.
async fn placement_of(coordinator: &Arc<Coordinator>) -> Value {
    let catalog = coordinator.catalog();
    let waiting = coordinator.waiting_to_lead(&catalog).await;
    let shard = |c: &crate::catalog::Collection, s: &crate::catalog::ShardRange| {
        let mut listed = json!(s);
        if let Some(why) = s.moving.as_ref().and_then(|m| waiting.get(&m.id)) {
            listed["moving"]["waiting"] = json!(why);
        }
        let secondaries: Vec<_> = s.secondary_replicas().collect();
        let catching_up: Vec<_> = s.placement.difference(&s.in_sync).collect();
        listed["secondary_replicas"] = json!(secondaries);
        listed["catching_up"] = json!(catching_up);
        listed["below_replicas"] = json!(c.below_replicas(s));
        listed
    };
    let collection = |c: &crate::catalog::Collection| {
        let (id, name, state, replicas) = (c.id, &c.name, c.state, c.replicas);
        let shards: Vec<Value> = c.shards.iter().map(|s| shard(c, s)).collect();
        let min_in_sync = c.min_in_sync;
        json!({ "id": id, "name": name, "state": state, "replicas": replicas, "min_in_sync": min_in_sync, "shards": shards })
    };
    let collections: Vec<Value> = catalog.collections.iter().map(collection).collect();
    json!({ "version": catalog.version, "collections": collections })
}

/// [`listing`], as `coordinator` reads it.
async fn listed(coordinator: &Arc<Coordinator>) -> Response {
    let down = coordinator.down().await;
    Json(listing(&coordinator.catalog(), down.as_ref())).into_response()
}

/// Nothing unless `headers` carry a management key.
fn management(coordinator: &Coordinator, headers: &HeaderMap) -> Result<(), ApiError> {
    let key = coordinator.authenticate(headers.get(AUTHORIZATION).map(|v| v.as_bytes()))?;
    match key {
        KeyClass::Management => Ok(()),
        _ => Err(ApiError::Forbidden),
    }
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
        management(coordinator, &headers)?;
        let JoinIn { address } = crate::http::parse(body)?;
        coordinator.join(address).await
    };
    match joined.await {
        Ok(()) => listed(coordinator).await,
        Err(e) => e.into_response(),
    }
}

/// The body of `POST /cluster/nodes/{id}/unseat`, which may be empty.
#[derive(Default, Deserialize)]
#[serde(deny_unknown_fields)]
struct UnseatIn {
    /// The Node that takes the seat; without it, the cluster chooses.
    #[serde(default)]
    successor: Option<Uuid>,
}

/// `POST /cluster/nodes/{id}/unseat`, with a management key: the Node `id` loses its vote, and
/// its seat goes to `successor` or to the Node the cluster chooses. Answers the Nodes once this
/// Node's Catalog shows the change.
async fn unseat(
    State(started): State<Started>,
    ApiPath(id): ApiPath<Uuid>,
    headers: HeaderMap,
    body: Result<Bytes, BytesRejection>,
) -> Response {
    let Some(coordinator) = started.get() else {
        return starting();
    };
    let unseated = async {
        management(coordinator, &headers)?;
        let UnseatIn { successor } = match &body {
            Ok(bytes) if bytes.is_empty() => UnseatIn::default(),
            _ => crate::http::parse(body)?,
        };
        coordinator.unseat(id, successor).await
    };
    match unseated.await {
        Ok(()) => listed(coordinator).await,
        Err(e) => e.into_response(),
    }
}

/// The body of `POST /cluster/nodes/{id}/drain`, which may be empty.
#[derive(Default, Deserialize)]
#[serde(deny_unknown_fields)]
struct DrainIn {
    /// `false` takes the mark away; without it, the Node is marked draining.
    #[serde(default)]
    draining: Option<bool>,
}

/// `POST /cluster/nodes/{id}/drain`, with a management key: the Node `id` is marked draining,
/// so that no create places a Shard on it, or with `{"draining": false}` the mark is taken
/// away. Answers the Nodes once this Node's Catalog shows the change.
async fn drain(
    State(started): State<Started>,
    ApiPath(id): ApiPath<Uuid>,
    headers: HeaderMap,
    body: Result<Bytes, BytesRejection>,
) -> Response {
    let Some(coordinator) = started.get() else {
        return starting();
    };
    let drained = async {
        management(coordinator, &headers)?;
        let DrainIn { draining } = match &body {
            Ok(bytes) if bytes.is_empty() => DrainIn::default(),
            _ => crate::http::parse(body)?,
        };
        coordinator.drain(id, draining.unwrap_or(true)).await
    };
    match drained.await {
        Ok(()) => listed(coordinator).await,
        Err(e) => e.into_response(),
    }
}

/// `DELETE /cluster/nodes/{id}`, with a management key: the Node `id`, draining and holding no
/// Replica, leaves the cluster, its seat going to another Node if it votes. Answers the Nodes
/// once this Node's Catalog no longer lists it.
async fn remove(
    State(started): State<Started>,
    ApiPath(id): ApiPath<Uuid>,
    headers: HeaderMap,
) -> Response {
    let Some(coordinator) = started.get() else {
        return starting();
    };
    let removed = async {
        management(coordinator, &headers)?;
        coordinator.remove(id).await
    };
    match removed.await {
        Ok(()) => listed(coordinator).await,
        Err(e) => e.into_response(),
    }
}

/// The body of `POST /cluster/recover`.
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct RecoverIn {
    /// The Nodes lost for good, by id: they leave the cluster.
    lost: BTreeSet<Uuid>,
    /// Makes the recovery; without it, the answer only says what it would make.
    #[serde(default)]
    confirm: bool,
}

/// What every answer of `POST /cluster/recover` says the call costs.
const PRICE: &str = "A Catalog change that the lost Nodes held and this Node does not is gone \
    for good: the cluster goes on from the version this Node holds. The lost Nodes leave the \
    cluster, whose Nodes refuse them from then on: one returns only on an empty data directory, \
    as a new Node. Every other Node follows this one, dropping a change it holds that this one \
    does not. Each Shard `unavailable` lists went with the lost Nodes, its documents too: it \
    answers 503 until it is reset, empty, onto a Node of the cluster \
    (POST /cluster/collections/{id}/shards/{shard_id}/reset), or its Collection is dropped.";

/// `POST /cluster/recover`, with a management key: this Node becomes the only voter of its
/// cluster, which has no Leader, and the Nodes `lost` leave it; without `confirm`, nothing
/// changes. Answers the Catalog version this Node holds, `held`, and the count of recoveries it
/// follows, `held_recovery`, what the call costs, the Shards placed on lost Nodes only,
/// `unavailable`, and the Node listing of the Catalog it makes.
async fn recover(
    State(started): State<Started>,
    headers: HeaderMap,
    body: Result<Bytes, BytesRejection>,
) -> Response {
    let Some(coordinator) = started.get() else {
        return starting();
    };
    let recovered = async {
        management(coordinator, &headers)?;
        let RecoverIn { lost, confirm } = crate::http::parse(body)?;
        coordinator.recover(lost, confirm).await
    };
    match recovered.await {
        Ok(recovery) => {
            let mut answer = listing(&recovery.catalog, None);
            answer["held"] = json!(recovery.held);
            answer["held_recovery"] = json!(recovery.held_recovery);
            answer["recovered"] = json!(recovery.made);
            answer["price"] = json!(PRICE);
            answer["unavailable"] = json!(recovery.unavailable);
            Json(answer).into_response()
        }
        Err(e) => e.into_response(),
    }
}

/// The body of `PUT /cluster/voter-count`.
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct VoterCountIn {
    voter_count: usize,
}

/// `PUT /cluster/voter-count`, with a management key: the cluster's voter count becomes 1, 3 or
/// 5, and the Leader seats the voters it allows. Answers the Nodes once this Node's Catalog
/// shows them seated.
async fn voter_count(
    State(started): State<Started>,
    headers: HeaderMap,
    body: Result<Bytes, BytesRejection>,
) -> Response {
    let Some(coordinator) = started.get() else {
        return starting();
    };
    let set = async {
        management(coordinator, &headers)?;
        let VoterCountIn { voter_count } = crate::http::parse(body)?;
        coordinator.set_voter_count(voter_count).await
    };
    match set.await {
        Ok(()) => listed(coordinator).await,
        Err(e) => e.into_response(),
    }
}

/// `POST /cluster/level`, with a management key: the cluster level is raised to the level
/// due as the Leader reads it, never above its release (the listing's `level_due` is this
/// Node's reading), whoever raises it by itself (`server.raise_cluster_level`). Answers the
/// Nodes once this Node's Catalog shows it, or at once when none is due; 409 `level_refused`
/// while a Node records an earlier release or none.
async fn raise_level(State(started): State<Started>, headers: HeaderMap) -> Response {
    let Some(coordinator) = started.get() else {
        return starting();
    };
    let raised = async {
        management(coordinator, &headers)?;
        coordinator.raise_level().await
    };
    match raised.await {
        Ok(()) => listed(coordinator).await,
        Err(e) => e.into_response(),
    }
}

/// The body of `POST /cluster/moves`.
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct MoveIn {
    /// The Collection's id.
    collection: Uuid,
    /// The Shard's id in it.
    shard: u32,
    /// The Node it moves to.
    destination: Uuid,
    /// The Node whose Replica moves: the Primary Replica's when absent; a Secondary Replica's
    /// moves by an add that replaces it (`thoth-ng-6xc9.21`).
    #[serde(default)]
    source: Option<Uuid>,
}

/// `POST /cluster/moves`, with a management key: starts a Move of the Shard's Replica on
/// `source`, its Primary Replica's by default, to `destination`, which joins its Placement,
/// catching up, while the Shard serves. Answers the Placement once the Primary Replica holds the
/// Move.
async fn start_move(
    State(started): State<Started>,
    headers: HeaderMap,
    body: Result<Bytes, BytesRejection>,
) -> Response {
    let Some(coordinator) = started.get() else {
        return starting();
    };
    let moved = async {
        management(coordinator, &headers)?;
        let MoveIn {
            collection,
            shard,
            destination,
            source,
        } = crate::http::parse(body)?;
        (coordinator.move_replica((collection, shard), source, destination)).await
    };
    match moved.await {
        Ok(()) => placed(coordinator).await,
        Err(e) => e.into_response(),
    }
}

/// `DELETE /cluster/moves/{id}`, with a management key: abandons Move `id` before its
/// hand-over; its destination leaves the Shard's Placement and removes what it copied, and its
/// source takes the Shard's writes again. Answers the Placement once the source holds the abort.
async fn abort_move(
    State(started): State<Started>,
    ApiPath(id): ApiPath<u64>,
    headers: HeaderMap,
) -> Response {
    let Some(coordinator) = started.get() else {
        return starting();
    };
    let aborted = async {
        management(coordinator, &headers)?;
        coordinator.abort_move(id).await
    };
    match aborted.await {
        Ok(()) => placed(coordinator).await,
        Err(e) => e.into_response(),
    }
}

/// The body of `POST /cluster/moves/{id}/promote`; none is `{}`.
#[derive(Deserialize, Default)]
#[serde(deny_unknown_fields)]
struct PromoteIn {
    /// Makes the promotion; without it, the answer only says what it would keep.
    #[serde(default)]
    confirm: bool,
}

/// `POST /cluster/moves/{id}/promote`, with a management key: the copy of Move `id`, at its
/// catch-up, whose source is lost, becomes the Shard's Primary Replica, and the source leaves
/// its Placement; what the source acknowledged past the copy is lost. Without `confirm`, nothing
/// changes: the same checks, the same refusal. Answers the Placement, `held`, the Seq the
/// destination held, the last one kept, `appended_at`, when it last appended a part of the log,
/// on its clock, or since its restart the commit time of the last Batch it holds, and
/// `promoted`, once the destination holds it.
async fn promote_move(
    State(started): State<Started>,
    ApiPath(id): ApiPath<u64>,
    headers: HeaderMap,
    body: Result<Bytes, BytesRejection>,
) -> Response {
    let Some(coordinator) = started.get() else {
        return starting();
    };
    let promoted = async {
        management(coordinator, &headers)?;
        let PromoteIn { confirm } = match body.as_ref().is_ok_and(|b| b.is_empty()) {
            true => PromoteIn::default(),
            false => crate::http::parse(body)?,
        };
        coordinator.promote_move(id, confirm).await
    };
    match promoted.await {
        Ok(promotion) => {
            let at =
                |ms| format_rfc3339_seconds(UNIX_EPOCH + Duration::from_millis(ms)).to_string();
            let mut answer = placement_of(coordinator).await;
            answer["held"] = json!(promotion.held);
            answer["appended_at"] = json!(promotion.appended_at_ms.map(at));
            answer["promoted"] = json!(promotion.promoted);
            Json(answer).into_response()
        }
        Err(e) => e.into_response(),
    }
}

/// The body of `POST /cluster/collections/{id}/shards/{shard_id}/replicas`.
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct ReplicaIn {
    /// The Node the Replica is added on.
    node: Uuid,
}

/// `POST /cluster/collections/{id}/shards/{shard_id}/replicas`, with a management key: adds a
/// Replica of Shard `shard_id` of Collection `id` on `node`, which joins its Placement,
/// catching up, while the Shard serves: a Move from its Primary Replica that adds, listed in
/// `moving` with `adds`, which copies the Shard to `node` and ends as its Replica enters the
/// In-sync set; `DELETE /cluster/moves/{id}` abandons it. Answers the Placement once the
/// Primary Replica holds the Move.
async fn add_replica(
    State(started): State<Started>,
    ApiPath((id, shard)): ApiPath<(Uuid, u32)>,
    headers: HeaderMap,
    body: Result<Bytes, BytesRejection>,
) -> Response {
    let Some(coordinator) = started.get() else {
        return starting();
    };
    let added = async {
        management(coordinator, &headers)?;
        let ReplicaIn { node } = crate::http::parse(body)?;
        coordinator.add_replica(id, shard, node).await
    };
    match added.await {
        Ok(()) => placed(coordinator).await,
        Err(e) => e.into_response(),
    }
}

/// `DELETE /cluster/collections/{id}/shards/{shard_id}/replicas/{node}`, with a management
/// key: Node `node`'s Secondary Replica of Shard `shard_id` of Collection `id` leaves its
/// Placement and In-sync set, and the Node then removes it. Refused for the Primary Replica,
/// a Node of a Move of the Shard, and a removal leaving the In-sync set below `min_in_sync`
/// or the Shard fewer Replicas than `replicas`. Answers the Placement once the change is
/// committed; a Node holding no Replica of the Shard, as removed.
async fn remove_replica(
    State(started): State<Started>,
    ApiPath((id, shard, node)): ApiPath<(Uuid, u32, Uuid)>,
    headers: HeaderMap,
) -> Response {
    let Some(coordinator) = started.get() else {
        return starting();
    };
    let removed = async {
        management(coordinator, &headers)?;
        coordinator.remove_replica(id, shard, node).await
    };
    match removed.await {
        Ok(()) => placed(coordinator).await,
        Err(e) => e.into_response(),
    }
}

/// The body of `POST /cluster/collections/{id}/shards/{shard_id}/replicas/{node}/replace`,
/// which may be empty.
#[derive(Default, Deserialize)]
#[serde(deny_unknown_fields)]
struct ReplaceIn {
    /// The Node the Replica is added on; without it, the Placement rule picks one.
    #[serde(default)]
    destination: Option<Uuid>,
}

/// `POST /cluster/collections/{id}/shards/{shard_id}/replicas/{node}/replace`, with a
/// management key: Node `node`'s Replica of Shard `shard_id` of Collection `id`, lost with its
/// Node, is replaced by a Replica added on `destination`, or on the Node the Placement rule
/// picks, by an add that replaces it, listed in `moving` with `adds` and `replaces`: `node`
/// leaves the Placement as the added Replica enters the In-sync set (`thoth-ng-6xc9.11`).
/// Refused for the Primary Replica and for a member of the In-sync set whose Node the Leader
/// does not count down. Answers the Placement once the Primary Replica holds the add; a Node
/// no longer placed, as replaced.
async fn replace_replica(
    State(started): State<Started>,
    ApiPath((id, shard, node)): ApiPath<(Uuid, u32, Uuid)>,
    headers: HeaderMap,
    body: Result<Bytes, BytesRejection>,
) -> Response {
    let Some(coordinator) = started.get() else {
        return starting();
    };
    let replaced = async {
        management(coordinator, &headers)?;
        let ReplaceIn { destination } = match body.as_ref().is_ok_and(|b| b.is_empty()) {
            true => ReplaceIn::default(),
            false => crate::http::parse(body)?,
        };
        (coordinator.replace_replica((id, shard), node, destination)).await
    };
    match replaced.await {
        Ok(()) => placed(coordinator).await,
        Err(e) => e.into_response(),
    }
}

/// The body of `POST /cluster/collections/{id}/shards/{shard_id}/reset`.
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct ResetIn {
    /// The Node the Shard is placed on, empty.
    node: Uuid,
    /// Makes the reset; without it, the answer only says what it would make.
    #[serde(default)]
    confirm: bool,
}

/// `POST /cluster/collections/{id}/shards/{shard_id}/reset`, with a management key: Shard
/// `shard_id` of Collection `id`, whose Replicas are lost with their Nodes, is placed on `node`
/// alone, which opens it empty; every document it held is lost. Without `confirm`, nothing
/// changes: the same checks, the same refusal. Answers the Placement, `lost`, the Nodes its
/// Placement named, `node`, and `reset`, once `node` holds it.
async fn reset_shard(
    State(started): State<Started>,
    ApiPath((id, shard)): ApiPath<(Uuid, u32)>,
    headers: HeaderMap,
    body: Result<Bytes, BytesRejection>,
) -> Response {
    let Some(coordinator) = started.get() else {
        return starting();
    };
    let reset = async {
        management(coordinator, &headers)?;
        let ResetIn { node, confirm } = crate::http::parse(body)?;
        coordinator.reset_shard(id, shard, node, confirm).await
    };
    match reset.await {
        Ok(reset) => {
            let mut answer = placement_of(coordinator).await;
            answer["lost"] = json!(reset.lost);
            answer["node"] = json!(reset.node);
            answer["reset"] = json!(reset.made);
            Json(answer).into_response()
        }
        Err(e) => e.into_response(),
    }
}

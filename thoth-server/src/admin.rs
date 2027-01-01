//! The admin port: the liveness and readiness probes, the metrics, the ingest stats, the
//! cluster's Nodes and its Placement, which take no key, and the cluster operations, which take
//! a management key.
//! For the cluster's own network, not for clients.
use crate::catalog::{Catalog, RELEASE, VOTERS_DOWN};
use crate::coordinator::{ApiError, Coordinator, KeyClass};
use crate::http::ApiPath;
use crate::shard_service::Holding;
use axum::body::Bytes;
use axum::extract::rejection::BytesRejection;
use axum::extract::{RawQuery, State};
use axum::http::header::{AUTHORIZATION, CONTENT_TYPE};
use axum::http::{HeaderMap, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::routing::{delete, get, post, put};
use axum::{Json, Router};
use humantime_serde::re::humantime::format_rfc3339_seconds;
use openraft::async_runtime::WatchReceiver;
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
        .route("/cluster/replication-heartbeat", put(replication_heartbeat))
        .route("/cluster/moves", post(start_move))
        .route("/cluster/moves/{id}", delete(abort_move))
        .route("/cluster/moves/{id}/promote", post(promote_move))
        .route(
            "/cluster/collections/{id}/shards/{shard_id}/reset",
            post(reset_shard),
        )
        .route(
            "/cluster/collections/{id}/shards/{shard_id}/recover",
            post(recover_shard),
        )
        .with_state(started)
}

/// This Node's Replicas of replicated Shards, counted at each scrape.
const REPLICAS: &str = "thoth_replication_replicas";
/// Of them, those that are their Replication group's Primary Replica.
const PRIMARY_REPLICAS: &str = "thoth_replication_primary_replicas";
/// Their Primary terms, summed: it rises by one for each term a Replica here enters, so its rise
/// over a while counts the elections its groups held (thoth-ng-5eyq.15). Each counted from its
/// Shard incarnation's first, so a group started anew under the next adds no more than that.
const TERMS: &str = "thoth_replication_terms";
/// The index of the last entry each applied, summed.
const APPLIED_ENTRIES: &str = "thoth_replication_applied_entries";
/// The index each one's Replication WAL is purged through, summed.
const PURGED_ENTRIES: &str = "thoth_replication_purged_entries";

/// Every series in the Prometheus text format. The voters down are counted at each scrape:
/// liveness is in the Leader's memory only; so are this Node's Replicas, from their groups'
/// metrics.
fn metrics(telemetry: &Telemetry, started: &Started) -> impl IntoResponse {
    if let Some(c) = started.get() {
        let down = c.voters_down() as f64;
        let replicas = c.groups().running_replicas();
        let (mut primary, mut terms, mut applied, mut purged) = (0, 0, 0, 0);
        for (_, replica) in &replicas {
            let m = replica.raft().metrics().borrow_watched().clone();
            primary += u64::from(m.current_leader == Some(m.id));
            terms += thoth_replication::group::term_within(m.current_term);
            applied += m.last_applied.map_or(0, |l| l.index);
            purged += m.purged.map_or(0, |l| l.index);
        }
        telemetry.in_scope(|| {
            ::metrics::gauge!(VOTERS_DOWN).set(down);
            ::metrics::gauge!(REPLICAS).set(replicas.len() as f64);
            ::metrics::gauge!(PRIMARY_REPLICAS).set(primary as f64);
            ::metrics::gauge!(TERMS).set(terms as f64);
            ::metrics::gauge!(APPLIED_ENTRIES).set(applied as f64);
            ::metrics::gauge!(PURGED_ENTRIES).set(purged as f64);
        });
    }
    let text = telemetry.snapshot().prometheus();
    ([(CONTENT_TYPE, "text/plain; version=0.0.4")], text)
}

/// 200 once start is done, every Shard is open and nothing is waited for, until the Server
/// stops; otherwise 503, naming each Collection and Shard that is not open and why, and what
/// is `waiting` ([`Coordinator::waiting`](crate::coordinator::Coordinator::waiting)). Each Shard
/// whose Replica here is `rebuilding`, its state lost, is named too, and keeps no Node from
/// being ready ([`Coordinator::rebuilding`](crate::coordinator::Coordinator::rebuilding)).
async fn ready(State(started): State<Started>) -> (StatusCode, Json<Value>) {
    // `waiting` before `not_open`: a Replica opening as the first is read and failed by the second
    // is then in one of them.
    let (starting, waiting, not_open, stopping, rebuilding) = match started.get() {
        None => (true, Vec::new(), Vec::new(), false, Vec::new()),
        Some(c) => (
            false,
            c.waiting(),
            c.not_open(),
            c.stopping().is_some(),
            c.rebuilding(),
        ),
    };
    let ready = !starting && not_open.is_empty() && waiting.is_empty() && !stopping;
    let status = match ready {
        true => StatusCode::OK,
        false => StatusCode::SERVICE_UNAVAILABLE,
    };
    let body = json!({
        "ready": ready,
        "starting": starting,
        "not_open": not_open,
        "waiting": waiting,
        "rebuilding": rebuilding,
    });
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

/// The cluster's Nodes as this Node's Catalog records them, its voter count, its level (`null`
/// while it has none), the level `POST /cluster/level` would raise it to (`level_due`, `null`
/// when none), its Replication groups' heartbeat (`replication_heartbeat_ms`, `null` when it
/// records none) and its version, and whether the Leader counts each Node down (`down`, `null`
/// when no Leader answers). A Node's `api` is its `api_address`, or its `api_bind` when it sets
/// none; its `release` the release it was recorded running; its `heartbeat_in_use` the timing
/// its Replication groups run with, as it reported it (`null` before it did).
fn listing(catalog: &Catalog, down: Option<&BTreeSet<Uuid>>) -> Value {
    let node = |(id, n): (&Uuid, &crate::catalog::NodeRecord)| {
        let api = (n.addr.api_address.clone()).or_else(|| n.addr.api.map(|a| a.to_string()));
        let (cluster, voter, release) = (&n.addr.cluster, n.voter, &n.addr.release);
        let down = down.map(|d| d.contains(id));
        let in_use = catalog.heartbeats_in_use.get(id);
        json!({ "id": id, "api": api, "cluster": cluster, "state": n.state, "voter": voter, "down": down, "release": release, "heartbeat_in_use": in_use })
    };
    let nodes: Vec<Value> = catalog.nodes.iter().map(node).collect();
    let (voter_count, level) = (catalog.voter_count, catalog.level.map(|l| l.to_string()));
    let level_due = catalog.level_due(RELEASE).map(|l| l.to_string());
    let heartbeat = catalog.replication_heartbeat_ms;
    json!({ "version": catalog.version, "voter_count": voter_count, "level": level, "level_due": level_due, "replication_heartbeat_ms": heartbeat, "nodes": nodes })
}

/// `GET /cluster/nodes`: [`listing`]; 503 while the Server is starting.
async fn nodes(State(started): State<Started>) -> Response {
    match started.get() {
        Some(c) => listed(c).await,
        None => starting(),
    }
}

/// `GET /cluster/placement`: every Collection's Shards, each with its hash range, Placement,
/// Primary Replica, Primary term, In-sync set and Move under way, as this Node's Catalog records
/// them, and its version; 503 while the Server is starting.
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
/// (`Coordinator::waiting_to_lead`).
async fn placement_of(coordinator: &Arc<Coordinator>) -> Value {
    let catalog = coordinator.catalog();
    let waiting = coordinator.waiting_to_lead(&catalog).await;
    let shard = |s: &crate::catalog::ShardRange| {
        let mut listed = json!(s);
        if let Some(why) = s.moving.as_ref().and_then(|m| waiting.get(&m.id)) {
            listed["moving"]["waiting"] = json!(why);
        }
        listed
    };
    let collection = |c: &crate::catalog::Collection| {
        let (id, name, state) = (c.id, &c.name, c.state);
        let shards: Vec<Value> = c.shards.iter().map(shard).collect();
        json!({ "id": id, "name": name, "state": state, "shards": shards })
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
/// Replica, leaves the cluster, its seat going to another Node if it votes. With `?lost=true`, a
/// Node lost for good leaves holding Replicas that its Shards go on without. Answers the Nodes
/// once this Node's Catalog no longer lists it.
async fn remove(
    State(started): State<Started>,
    ApiPath(id): ApiPath<Uuid>,
    RawQuery(query): RawQuery,
    headers: HeaderMap,
) -> Response {
    let Some(coordinator) = started.get() else {
        return starting();
    };
    let removed = async {
        management(coordinator, &headers)?;
        let lost = match query.as_deref() {
            None | Some("" | "lost=false") => false,
            Some("lost=true") => true,
            Some(other) => {
                let why = format!("query `{other}`: only `lost=true|false` is known");
                return Err(ApiError::InvalidRequest(why));
            }
        };
        coordinator.remove(id, lost).await
    };
    match removed.await {
        Ok(()) => listed(coordinator).await,
        Err(e) => e.into_response(),
    }
}

/// The body of `POST /cluster/recover`, and of a Shard's recovery ([`recover_shard`]).
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct RecoverIn {
    /// The Nodes lost for good, by id: the cluster's recovery takes them out of the cluster.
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
/// changes. Answers the Catalog version this Node holds, `held`, the count of recoveries it
/// follows, `held_recovery`, the last entry it holds, `last_entry`, by its term, its Leader and its
/// index, what the call costs, the Shards placed on lost Nodes only, `unavailable`, and the Node
/// listing of the Catalog it makes.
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
            let last = recovery.last_entry;
            let leader = Uuid::from_u128(last.leader_id.node_id);
            answer["last_entry"] =
                json!({ "term": last.leader_id.term, "leader": leader, "index": last.index() });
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

/// The body of `PUT /cluster/replication-heartbeat`.
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct HeartbeatIn {
    replication_heartbeat_ms: u64,
}

/// `PUT /cluster/replication-heartbeat`, with a management key: every Shard's Replication group
/// beats every `replication_heartbeat_ms` milliseconds, 1 to 60,000, from each Node's next
/// restart, committed through the Catalog Leader. Answers the Nodes once this Node's Catalog
/// shows it; 400 outside the range, 409 `level_refused` below the release that adds it.
async fn replication_heartbeat(
    State(started): State<Started>,
    headers: HeaderMap,
    body: Result<Bytes, BytesRejection>,
) -> Response {
    let Some(coordinator) = started.get() else {
        return starting();
    };
    let set = async {
        management(coordinator, &headers)?;
        let HeartbeatIn {
            replication_heartbeat_ms: ms,
        } = crate::http::parse(body)?;
        coordinator.set_replication_heartbeat(ms).await
    };
    match set.await {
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
    /// The Node whose Replica it replaces: required for a replicated Shard; for a Shard of one
    /// Replica, its Primary Replica's if given.
    #[serde(default)]
    source: Option<Uuid>,
}

/// `POST /cluster/moves`, with a management key: starts a Move of the Shard to `destination`,
/// which joins its Placement, catching up, while its source refuses the Shard's writes. Answers
/// the Placement once the source holds the Move; for a replicated Shard, a Move of its Replica
/// on `source`, once the Move is listed.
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
        coordinator
            .start_move_from(collection, shard, source, destination)
            .await
    };
    match moved.await {
        Ok(()) => placed(coordinator).await,
        Err(e) => e.into_response(),
    }
}

/// `DELETE /cluster/moves/{id}`, with a management key: abandons Move `id` before its
/// hand-over; its destination leaves the Shard's Placement and removes what it copied, and its
/// source takes the Shard's writes again. Answers the Placement once the source holds the abort;
/// for a replicated Shard, once the abort is committed, its group then taking the destination out.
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
/// Placement named, `node`, and `reset`, once `node` holds it. A replicated Shard's group starts
/// anew from nothing on `node`, and then has the other Replicas its Collection asks placed.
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

/// `POST /cluster/collections/{id}/shards/{shard_id}/recover`, with a management key and the body
/// of `POST /cluster/recover`: Shard `shard_id` of Collection `id`, whose Replication group lost a
/// majority of its Data Replicas with the Nodes `lost`, goes on from the Replica that holds the
/// most of those left; what only the lost ones held is gone. Without `confirm`, nothing changes:
/// the same checks, the same refusal. Answers the Placement, the Node whose Replica is kept,
/// `from`, the Seq it applied through, `held`, and the last entry it holds, `last_entry`; the
/// `shard_incarnation` its group starts under; what each Node holds, `replicas`; `lost`; and
/// `recovered`, once that Replica runs. The group then has the other Replicas its Collection asks
/// placed.
async fn recover_shard(
    State(started): State<Started>,
    ApiPath((id, shard)): ApiPath<(Uuid, u32)>,
    headers: HeaderMap,
    body: Result<Bytes, BytesRejection>,
) -> Response {
    let Some(coordinator) = started.get() else {
        return starting();
    };
    let recovered = async {
        management(coordinator, &headers)?;
        let RecoverIn { lost, confirm } = crate::http::parse(body)?;
        coordinator.recover_shard(id, shard, lost, confirm).await
    };
    match recovered.await {
        Ok(r) => {
            let replicas: Vec<Value> = r.held.iter().filter_map(replica_held).collect();
            let from = r.held.get(&r.from).map(|held| (&r.from, held));
            let from = from.and_then(replica_held).unwrap_or_default();
            let mut answer = placement_of(coordinator).await;
            answer["from"] = json!(r.from);
            answer["held"] = from["held"].clone();
            answer["last_entry"] = from["last_entry"].clone();
            answer["shard_incarnation"] = json!(r.shard_incarnation);
            answer["replicas"] = json!(replicas);
            answer["lost"] = json!(r.lost);
            answer["recovered"] = json!(r.made);
            Json(answer).into_response()
        }
        Err(e) => e.into_response(),
    }
}

/// What a Node holds of a replicated Shard, as `replicas` of a Shard's recovery lists it; none
/// where it holds nothing.
fn replica_held((node, held): (&Uuid, &Result<Holding, String>)) -> Option<Value> {
    Some(match held {
        Ok(Holding::Nothing {}) => return None,
        Ok(Holding::Lost { why }) => json!({ "node": node, "lost": why }),
        Ok(Holding::NotOpen { why }) => json!({ "node": node, "not_open": why }),
        Ok(Holding::State {
            shard_incarnation,
            last: (term, index),
            applied,
            halted,
            ..
        }) => {
            json!({ "node": node, "shard_incarnation": shard_incarnation, "last_entry": { "term": term, "index": index }, "held": applied, "halted": halted })
        }
        Err(why) => json!({ "node": node, "unanswered": why }),
    })
}

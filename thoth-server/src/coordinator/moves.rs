//! Starting a Move (clustering design section 8). An operator names a Shard and a destination
//! Node; one Catalog change adds the destination to the Shard's Placement, catching up, and
//! lists the Move under the id that change assigns. The source's reconcile then freezes the
//! Shard's log and takes a retention pin on its Manifest, held by the Move's id: from then on the
//! Shard answers searches and gets and refuses writes, retryably, while the Collection's other
//! Shards take theirs. The pin lives as long as the Catalog lists the Move: each reconcile
//! releases every pin no Move listed from this Node names. Nothing is copied yet
//! (thoth-ng-yyyx.29).
use super::{holds_primary, lock, ApiError, Coordinator, NotOpen};
use crate::catalog::{
    Catalog, CatalogError, Change, Collection, CollectionState, Move, ShardRange,
};
use std::future::Future;
use std::sync::Arc;
use std::task::{Context, Poll, Wake, Waker};
use std::time::Instant;
use thoth_engine::log::Shard;
use thoth_engine::manifest::{ReplicaRole, ReplicaState};
use uuid::Uuid;

impl Coordinator {
    /// Starts a Move of Shard `shard` of the active Collection `collection` to Node
    /// `destination`, and returns once its source holds it: the Shard's log frozen and its
    /// retention pin taken. The same Move listed already is answered as the call that started
    /// it, so the call can be repeated. 404 for a Collection, a Shard or a Node this Node's
    /// Catalog does not list; [`ApiError::MoveRefused`] for a draining destination, one holding
    /// a Replica of the Shard, and a Shard moving elsewhere already; 503 when no Leader commits
    /// the change, or the source does not report it within nine tenths of the request deadline,
    /// the Move started.
    pub async fn start_move(
        self: &Arc<Self>,
        collection: Uuid,
        shard: u32,
        destination: Uuid,
    ) -> Result<(), ApiError> {
        let until = Instant::now() + self.server.request_deadline * 9 / 10;
        let this = Arc::clone(self);
        // Commits the change and freezes a Shard: blocking.
        let started = tokio::task::spawn_blocking(move || {
            let m = {
                let _change = lock(&this.changes);
                let m = this.listed_move(collection, shard, destination)?;
                this.reconcile_placed();
                m
            };
            // This Node's own reconcile ran above; it reports no version while a Shard is not open.
            let held_here = m.source != this.node_id() || this.catalog.reconciled() >= m.id;
            let late = this.catalog.unreconciled([m.source], m.id, until);
            match held_here && late.is_empty() {
                true => Ok(()),
                false => Err(ApiError::ClusterUnavailable(format!(
                    "Move {} is started, and its source, Node {}, does not hold it yet; the same call, made again, returns once it does",
                    m.id, m.source
                ))),
            }
        });
        started
            .await
            .map_err(|e| ApiError::Internal(e.to_string()))?
    }

    /// The Move of Shard `shard` of Collection `id` to `destination` the Catalog lists: listed
    /// already, or started by a change this commits.
    fn listed_move(&self, id: Uuid, shard: u32, destination: Uuid) -> Result<Move, ApiError> {
        let listed = |catalog: &Catalog| {
            let c = (catalog.collections.iter())
                .find(|c| c.id == id && c.state == CollectionState::Active)
                .ok_or_else(|| ApiError::NotFound(format!("no active Collection {id}")))?;
            let s = (c.shards.iter().find(|s| s.shard_id == shard)).ok_or_else(|| {
                ApiError::NotFound(format!("Collection {id} has no Shard {shard}"))
            })?;
            if !catalog.nodes.contains_key(&destination) {
                let why = format!("no Node {destination} in the cluster");
                return Err(ApiError::NotFound(why));
            }
            Ok(s.moving.clone().filter(|m| m.destination == destination))
        };
        if let Some(m) = listed(&self.catalog.snapshot())? {
            return Ok(m);
        }
        // Applying the change checks the rest, against the Catalog it is applied to.
        let change = Change::StartMove {
            id,
            shard,
            destination,
        };
        self.catalog.commit(change).map_err(|e| match e {
            CatalogError::Refused(why) => ApiError::MoveRefused(why),
            CatalogError::Unavailable(why) => ApiError::ClusterUnavailable(why),
            e => ApiError::Internal(format!("starting a Move: {e}")),
        })?;
        let m = listed(&self.catalog.snapshot())?;
        m.ok_or_else(|| ApiError::Internal("the Move started is not listed".into()))
    }

    /// Holds each Shard of `c` hosted here as the Catalog's Moves ask ([`Self::hold_move`]). A
    /// Shard that cannot be held so stops serving, as one whose Schema cannot follow the
    /// Catalog, until the next start.
    pub(super) fn hold_moves(&self, c: &Collection) {
        let Some(host) = lock(&self.hosts).get(&c.id).cloned() else {
            return;
        };
        let catalog = self.catalog.snapshot();
        for shard in &host.shards {
            let shard_id = shard.identity.shard_id;
            let Some(s) = c.shards.iter().find(|s| s.shard_id == shard_id) else {
                continue;
            };
            let Err(cause) = self.hold_move(&catalog, s, &shard.shard) else {
                continue;
            };
            tracing::error!(collection = %c.name, collection_id = %c.id, shard = shard_id, cause, "the Shard is not held as its Move asks");
            shard.not_open();
            lock(&self.not_open).push(NotOpen {
                collection: c.name.clone(),
                collection_id: c.id,
                shard: shard_id,
                cause,
            });
        }
    }

    /// Holds `shard`, the Replica here of Shard `s`, as `s`'s Move asks. A Move from here
    /// freezes its log, durably: as a Secondary Replica's, the writer commits what was queued
    /// before and refuses every later Batch, the engine's own included, and the visibility
    /// worker resolves no Delete job (CL7), while gets and searches read on. It takes the
    /// retention pin the Move's id names. Without one, the Replica the Catalog names the Primary
    /// Replica takes writes again. Every pin no Move from here names is released.
    fn hold_move(&self, catalog: &Catalog, s: &ShardRange, shard: &Shard) -> Result<(), String> {
        let here = self.node_id();
        let moving = s.moving.as_ref().filter(|m| m.source == here);
        let role = match moving {
            Some(_) => Some(ReplicaRole::SecondaryReplica),
            None => holds_primary(catalog, s, here).then_some(ReplicaRole::PrimaryReplica),
        };
        if let Some(role) = role.filter(|role| *role != shard.replica().role) {
            let replica = ReplicaState {
                role,
                primary_term: s.primary_term,
            };
            let set = block_on(shard.set_replica(replica));
            set.map_err(|e| format!("making it a {role:?}: {e}"))?;
        }
        let holder = moving.map(Move::holder);
        let pins = shard.retention_pins();
        for pin in pins.iter().filter(|p| Some(&p.holder) != holder.as_ref()) {
            let released = shard.release_retention_pin(&pin.holder);
            released.map_err(|e| format!("releasing the retention pin of {}: {e}", pin.holder))?;
        }
        if let Some(holder) = holder.filter(|h| pins.iter().all(|p| p.holder != *h)) {
            let taken = shard.take_retention_pin(&holder);
            taken.map_err(|e| format!("taking the retention pin of {holder}: {e}"))?;
        }
        Ok(())
    }
}

/// Polls `f` on this thread until it completes: a change of role needs no runtime, and the
/// reconcile runs on a thread of its own or a blocking one.
fn block_on<F: Future>(f: F) -> F::Output {
    struct Unpark(std::thread::Thread);
    impl Wake for Unpark {
        fn wake(self: Arc<Self>) {
            self.0.unpark();
        }
    }
    let waker = Waker::from(Arc::new(Unpark(std::thread::current())));
    let mut cx = Context::from_waker(&waker);
    let mut f = std::pin::pin!(f);
    loop {
        if let Poll::Ready(out) = f.as_mut().poll(&mut cx) {
            return out;
        }
        std::thread::park();
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::catalog::MoveStep;
    use crate::config::Config;
    use crate::transport::{Faults, InMemoryNetwork};
    use axum::body::Body;
    use axum::http::{Request, StatusCode};
    use axum::Router;
    use serde_json::{json, Value};
    use std::collections::BTreeSet;
    use std::path::Path;
    use std::time::Duration;
    use thoth_engine::fs::RealFs;
    use thoth_engine::log::metric_names;
    use thoth_engine::telemetry::Telemetry;
    use tower::ServiceExt;

    const MANAGEMENT: &str = "management-key";
    const DOCUMENT: &str = "document-key";

    /// A Node over `dir` on `network`, holding the tests' cluster key, whose active logs seal
    /// within a moment.
    fn open(dir: &Path, network: &Arc<InMemoryNetwork>) -> Arc<Coordinator> {
        let mut config = Config::default();
        config.server.data_dir = dir.to_owned();
        config.engine.log.seal_age = Duration::from_millis(100);
        config.engine.log.maintenance_interval = Duration::from_millis(50);
        for (file, name, key) in [
            (
                &mut config.server.management_key_file,
                "management.keys",
                MANAGEMENT,
            ),
            (
                &mut config.server.document_key_file,
                "document.keys",
                DOCUMENT,
            ),
        ] {
            *file = dir.join(name);
            std::fs::write(&*file, key).unwrap();
        }
        config.server.cluster_key_file = dir.join("cluster.key");
        std::fs::write(&config.server.cluster_key_file, "cluster-key").unwrap();
        config.validate().unwrap();
        Coordinator::open_on(Arc::new(RealFs), &config, Arc::clone(network)).unwrap()
    }

    /// `node`'s API router and admin router.
    fn routers(node: &Arc<Coordinator>) -> (Router, Router) {
        let started = crate::admin::Started::default();
        let _ = started.set(Arc::clone(node));
        let admin = crate::admin::router(started, Telemetry::new());
        (crate::http::router(Arc::clone(node)), admin)
    }

    /// One request through `router`, sending `key` if any; its status and JSON body.
    async fn call(
        router: &Router,
        key: Option<&str>,
        (method, path): (&str, &str),
        body: Value,
    ) -> (StatusCode, Value) {
        let mut request = Request::builder().method(method).uri(path);
        if let Some(key) = key {
            request = request.header("authorization", format!("Bearer {key}"));
        }
        let body = match body.is_null() {
            true => String::new(),
            false => body.to_string(),
        };
        let request = request.body(Body::from(body)).unwrap();
        let response = router.clone().oneshot(request).await.unwrap();
        let status = response.status();
        let bytes = axum::body::to_bytes(response.into_body(), usize::MAX);
        let body = serde_json::from_slice(&bytes.await.unwrap());
        (status, body.unwrap_or(Value::Null))
    }

    /// Drops `node` once no other holder is left, so its data directory opens again.
    fn stop(mut node: Arc<Coordinator>) {
        loop {
            match Arc::try_unwrap(node) {
                Ok(stopped) => return drop(stopped),
                Err(held) => node = held,
            }
            std::thread::sleep(Duration::from_millis(10));
        }
    }

    fn eventually(what: &str, mut done: impl FnMut() -> bool) {
        let start = Instant::now();
        while !done() {
            assert!(start.elapsed() < Duration::from_secs(60), "{what}");
            std::thread::sleep(Duration::from_millis(10));
        }
    }

    #[test]
    fn a_move_freezes_its_shard_on_the_source_which_pins_its_manifest_while_the_catalog_lists_it() {
        let network = InMemoryNetwork::new(0, Faults::default());
        let dirs: Vec<_> = (0..2).map(|_| tempfile::tempdir().unwrap()).collect();
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        // A holds both Shards: the Collection is created before B joins.
        let mut a = open(dirs[0].path(), &network);
        let decl = json!({ "name": "notes", "shards": 2, "fields": { "title": { "text": {} } } });
        let decl = serde_json::from_value(decl).unwrap();
        rt.block_on(a.create_collection("default", decl)).unwrap();
        let b = open(dirs[1].path(), &network);
        rt.block_on(b.join(a.node_id().to_string())).unwrap();
        let (ida, idb) = (a.node_id(), b.node_id());
        let c = a.catalog().collection(1, "notes").unwrap().clone();
        let pk_on = |at: usize| {
            let mut pks = (0..).map(|i| format!("doc-{i}"));
            pks.find(|pk| c.shard_of(pk.as_bytes()) == at).unwrap()
        };
        let (moving, staying) = (pk_on(0), pk_on(1));
        let notes = "/v1/tenants/default/collections/notes";
        let document = |pk: &str| format!("{notes}/documents/{pk}");
        let put = |node: &Arc<Coordinator>, pk: &str| {
            let (path, body) = (document(pk), json!({ "fields": { "title": pk } }));
            rt.block_on(call(&routers(node).0, Some(DOCUMENT), ("PUT", &path), body))
        };
        for pk in [&moving, &staying] {
            assert_eq!(put(&a, pk).0, StatusCode::OK);
        }

        // The call takes a management key; it refuses a Node out of the cluster, a Shard the
        // Collection lacks, a draining destination and one that holds the Shard.
        let start = |node: &Arc<Coordinator>, key, shard: u32, destination: Uuid| {
            let body = json!({ "collection": c.id, "shard": shard, "destination": destination });
            rt.block_on(call(
                &routers(node).1,
                key,
                ("POST", "/cluster/moves"),
                body,
            ))
        };
        assert_eq!(start(&b, None, 1, idb).0, StatusCode::UNAUTHORIZED);
        assert_eq!(start(&b, Some(DOCUMENT), 1, idb).0, StatusCode::FORBIDDEN);
        rt.block_on(a.drain(idb, true)).unwrap();
        for (shard, destination, status, code) in [
            (1, Uuid::from_u128(9), StatusCode::NOT_FOUND, "not_found"),
            (3, idb, StatusCode::NOT_FOUND, "not_found"),
            (1, idb, StatusCode::CONFLICT, "move_refused"),
            (1, ida, StatusCode::CONFLICT, "move_refused"),
        ] {
            let (refused, body) = start(&b, Some(MANAGEMENT), shard, destination);
            assert_eq!(refused, status, "{body}");
            assert_eq!(body["error"]["code"], code, "{body}");
        }
        rt.block_on(a.drain(idb, false)).unwrap();
        let before = a.catalog().version;
        let service = Arc::clone(&a.service);
        let source = || service.shard(c.identity(0)).unwrap();
        let committed = source().shard.committed_seq();

        // Started through B, which neither leads nor holds the Shard: one Catalog change.
        let (status, listing) = start(&b, Some(MANAGEMENT), 1, idb);
        assert_eq!(status, StatusCode::OK, "{listing}");
        let version = listing["version"].as_u64().unwrap();
        assert_eq!(version, before + 1);
        let listed = &listing["collections"][0]["shards"][0];
        let placement: BTreeSet<Uuid> =
            serde_json::from_value(listed["placement"].clone()).unwrap();
        assert_eq!(placement, BTreeSet::from([ida, idb]));
        assert_eq!(listed["in_sync"], json!([ida]), "B is catching up");
        assert_eq!(listed["primary_replica"], json!(ida));
        let step = json!({ "id": version, "source": ida, "destination": idb, "step": "bootstrap" });
        assert_eq!(listed["moving"], step);
        // Listed alike on every Node; the same call again answers alike, another is refused.
        eventually("A applies it", || a.catalog().version >= version);
        let placed = |node| {
            let path = ("GET", "/cluster/placement");
            rt.block_on(call(&routers(node).1, None, path, Value::Null))
                .1
        };
        assert_eq!(placed(&a), listing);
        let again = start(&b, Some(MANAGEMENT), 1, idb);
        assert_eq!(again, (StatusCode::OK, listing.clone()));
        let (refused, body) = start(&a, Some(MANAGEMENT), 1, ida);
        assert_eq!(refused, StatusCode::CONFLICT, "{body}");
        let message = body["error"]["message"].as_str().unwrap();
        assert!(message.contains("moving already"), "{message}");

        // A, the source, froze the Shard's log before the call returned, and pinned its
        // Manifest under the Move's id; B opened nothing.
        let m = Move {
            id: version,
            source: ida,
            destination: idb,
            step: MoveStep::Bootstrap,
        };
        let held = |shard: &Shard| (shard.replica().role, shard.retention_pins());
        let (role, pins) = held(&source().shard);
        assert_eq!(role, ReplicaRole::SecondaryReplica);
        let holders: Vec<&String> = pins.iter().map(|p| &p.holder).collect();
        assert_eq!(holders, [&m.holder()]);
        assert_eq!(source().shard.committed_seq(), committed);
        assert!(b.service.shard(c.identity(0)).is_err());
        // Writes to it are refused, retryably, through either Node, a Delete job's too; the
        // other Shard takes its own; gets and searches answer.
        for node in [&a, &b] {
            let (status, body) = put(node, &moving);
            assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE, "{body}");
            assert_eq!(body["error"]["code"], "shard_unavailable", "{body}");
            assert_eq!(put(node, &staying).0, StatusCode::OK);
            let (api, path) = (routers(node).0, document(&moving));
            let get = call(&api, Some(DOCUMENT), ("GET", &path), Value::Null);
            assert_eq!(rt.block_on(get).0, StatusCode::OK);
        }
        let (api, _) = routers(&a);
        let jobs = format!("{notes}/delete-jobs");
        let job = json!({ "filter": { "all": true } });
        let job = rt.block_on(call(&api, Some(DOCUMENT), ("POST", &jobs), job));
        assert_eq!(job.0, StatusCode::SERVICE_UNAVAILABLE, "{}", job.1);
        let search = format!("{notes}/search");
        let query = json!({ "text": { "query": moving.as_str() }, "top_k": 10 });
        let found = || {
            let searched = call(&api, Some(DOCUMENT), ("POST", &search), query.clone());
            let (status, body) = rt.block_on(searched);
            assert_eq!(status, StatusCode::OK, "{body}");
            let hits = body["hits"].as_array().unwrap().clone();
            hits.iter().any(|h| h["pk"] == moving.as_str())
        };
        eventually("a search finds the Shard's document", found);
        // Its log stays where the freeze left it while the source seals and derives on: its
        // workers append nothing.
        std::thread::sleep(Duration::from_millis(500));
        assert_eq!(source().shard.committed_seq(), committed);

        // A Move given up while A was down leaves a frozen Shard and a pin behind; so does a pin
        // of no Move. Restarted, A releases both and lets the other Shard take writes, and
        // holds the Move listed as it was.
        let other = service.shard(c.identity(1)).unwrap();
        other.shard.take_retention_pin("move-1").unwrap();
        let frozen = ReplicaState {
            role: ReplicaRole::SecondaryReplica,
            primary_term: 0,
        };
        block_on(other.shard.set_replica(frozen)).unwrap();
        let pinned = held(&source().shard);
        drop((other, service, api));
        stop(a);
        let telemetry = Telemetry::new();
        a = telemetry.in_scope(|| open(dirs[0].path(), &network));
        let service = Arc::clone(&a.service);
        let shard = |at| service.shard(c.identity(at)).unwrap();
        assert_eq!(held(&shard(0).shard), pinned);
        assert_eq!(held(&shard(1).shard), (ReplicaRole::PrimaryReplica, vec![]));
        assert_eq!(put(&a, &staying).0, StatusCode::OK);
        assert_eq!(put(&a, &moving).0, StatusCode::SERVICE_UNAVAILABLE);
        // It reports the age of each Shard's oldest pin, and the Seqs compaction waits for.
        let gauge = |name, at: usize| {
            let label = c.identity(at).label();
            telemetry.snapshot().gauge(name, &[("shard", &label)])
        };
        let pin_seq = shard(0).shard.retention_pins()[0].seq;
        eventually("the pin's age and the Packed Seqs past it", || {
            let packed = shard(0).shard.packs().last().map_or(0, |p| p.last_seq);
            let held_back = gauge(metric_names::RETENTION_PIN_HELD_BACK, 0);
            gauge(metric_names::RETENTION_PIN_AGE, 0).is_some_and(|age| age > 0.0)
                && held_back == Some((packed - pin_seq) as f64)
        });
        assert_eq!(gauge(metric_names::RETENTION_PIN_AGE, 1), Some(0.0));

        // Dropped while moving, the Collection leaves the Catalog once both Nodes report, the
        // destination too.
        let api = routers(&a).0;
        let dropped = call(&api, Some(MANAGEMENT), ("DELETE", notes), Value::Null);
        assert_eq!(rt.block_on(dropped).0, StatusCode::ACCEPTED);
        eventually("the Collection leaves the Catalog", || {
            [&a, &b].iter().all(|n| n.catalog().collections.is_empty())
        });
    }
}

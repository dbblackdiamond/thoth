//! Starting a Move (clustering design section 8). An operator names a Shard and a destination
//! Node; one Catalog change adds the destination to the Shard's Placement, catching up, and
//! lists the Move under the id that change assigns. The source's reconcile then takes a
//! retention pin on its Manifest, held by the Move's id, and the Shard goes on answering
//! writes, gets and searches. The pin lives as long as the Catalog lists the Move: each
//! reconcile releases every pin no Move listed from this Node names. The destination then
//! copies the Shard (`bootstrap.rs`), follows its log (`catch_up.rs`) and takes it over
//! (`hand_over.rs`).
use super::{holds_primary, lock, ApiError, Coordinator};
use crate::catalog::{
    Catalog, CatalogError, Change, Collection, CollectionState, Level, Move, ShardRange, REPLICATED,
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
    /// `destination`, and returns once its source holds it: its retention pin taken. The same Move listed already is answered as the call that started
    /// it, so the call can be repeated. 404 for a Collection, a Shard or a Node this Node's
    /// Catalog does not list; [`ApiError::MoveRefused`] for a draining destination, one holding
    /// a Replica of the Shard, one that does not record the source's release, and a Shard
    /// moving elsewhere already; 503 when no Leader commits
    /// the change, or the source does not report it within nine tenths of the request deadline,
    /// the Move started.
    pub async fn start_move(
        self: &Arc<Self>,
        collection: Uuid,
        shard: u32,
        destination: Uuid,
    ) -> Result<(), ApiError> {
        self.start_move_from(collection, shard, None, destination)
            .await
    }

    /// [`Self::start_move`], of the Replica on `source` if given (`POST /cluster/moves`'s
    /// `source`): for a Shard of one Replica, it must be its Primary Replica, and is not proposed,
    /// so Stage 1b's change is as before; for a replicated Shard it is required, and the call
    /// returns once the Move is listed, its group's Primary Replica bringing its Membership to
    /// it (replication design section 9). [`ApiError::MoveRefused`] for a source the Shard does
    /// not place there, or none for a replicated Shard, and as the change's apply refuses it.
    pub async fn start_move_from(
        self: &Arc<Self>,
        collection: Uuid,
        shard: u32,
        source: Option<Uuid>,
        destination: Uuid,
    ) -> Result<(), ApiError> {
        let until = Instant::now() + self.server.request_deadline * 9 / 10;
        let this = Arc::clone(self);
        // Commits the change and pins a Shard's Manifest: blocking.
        let started = tokio::task::spawn_blocking(move || {
            let (m, replicated) = {
                let _change = this.changes_by(until)?;
                let listed = this.listed_move(collection, shard, source, destination, until)?;
                this.reconcile_placed();
                listed
            };
            if replicated {
                return Ok(());
            }
            // A Collection of before's Replicas open, their pins taken, at the reconcile of the
            // version that records its field dictionary, none before (thoth-ng-5eyq.79).
            let c = this.applied_collection(collection).ok();
            let at = c
                .filter(|c| c.field_ids.is_some())
                .map(|c| c.version.max(m.id));
            // This Node's own reconcile ran above; it reports no version while a Shard is not open.
            let held_here =
                m.source != this.node_id() || at.is_some_and(|at| this.catalog.reconciled() >= at);
            let late = match at {
                Some(at) => this.catalog.unreconciled([m.source], at, until),
                None => vec![m.source],
            };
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

    /// The Move of Shard `shard` of Collection `id` from `source`, if given, to `destination` the
    /// Catalog lists, listed already or started by a change this commits by `until`, and whether
    /// the Shard is replicated.
    fn listed_move(
        &self,
        id: Uuid,
        shard: u32,
        source: Option<Uuid>,
        destination: Uuid,
        until: Instant,
    ) -> Result<(Move, bool), ApiError> {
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
            let from = |m: &Move| source.is_none_or(|n| n == m.source);
            let m = (s.moving.clone()).filter(|m| m.destination == destination && from(m));
            Ok((m, s.replicated(), s.primary_replica))
        };
        let catalog = self.catalog.snapshot();
        let (m, replicated, primary) = listed(&catalog)?;
        if let Some(m) = m {
            return Ok((m, replicated));
        }
        // A Shard of one Replica moves from its Primary Replica: its change names no source, as
        // before, which a Node of an earlier release reads.
        let source = match (replicated, source) {
            (false, Some(n)) if Some(n) != primary => {
                return Err(ApiError::MoveRefused(format!("the Primary Replica of Shard {shard} of {id} is on Node {primary:?}, not {n}: a Shard of one Replica moves from it")));
            }
            (false, _) => None,
            (true, source) => {
                let below = catalog.refuses_below_level(Level::REPLICATION, REPLICATED);
                if let Some(why) = below {
                    return Err(ApiError::MoveRefused(why));
                }
                source
            }
        };
        // Applying the change checks the rest, against the Catalog it is applied to.
        let change = Change::StartMove {
            id,
            shard,
            destination,
            source,
        };
        self.commit_by(change, until).map_err(|e| match e {
            CatalogError::Refused(why) => ApiError::MoveRefused(why),
            CatalogError::Unavailable(why) => ApiError::ClusterUnavailable(why),
            e => ApiError::Internal(format!("starting a Move: {e}")),
        })?;
        let (m, ..) = listed(&self.catalog.snapshot())?;
        let m = m.ok_or_else(|| ApiError::Internal("the Move started is not listed".into()))?;
        Ok((m, replicated))
    }

    /// Holds each Shard of `c` hosted here as the Catalog's Moves ask ([`Self::hold_move`]).
    /// A Shard that cannot be held so stops serving, as one whose Schema cannot follow the
    /// Catalog, until the next start.
    pub(super) fn hold_moves(&self, c: &Collection) {
        let Some(host) = lock(&self.hosts).get(&c.id).cloned() else {
            return;
        };
        for shard in &host.shards {
            let shard_id = shard.identity.shard_id;
            // A replicated Shard's Move is a change of its group's Membership, and its group, not
            // the Catalog, names its Primary Replica: nothing to hold, and no pin to release.
            let Some(s) = (c.shards.iter()).find(|s| s.shard_id == shard_id && !s.replicated())
            else {
                continue;
            };
            let Err(cause) = self.hold_move(s, &shard.shard) else {
                continue;
            };
            tracing::error!(collection = %c.name, collection_id = %c.id, shard = shard_id, cause, "the Shard is not held as its Move asks");
            shard.not_open();
            self.list_not_open(c, shard_id, cause, false);
        }
    }

    /// Holds `shard`, the Replica here of Shard `s`, as `s`'s Move asks. A Move from here takes
    /// the retention pin its id names, and the Replica goes on taking the Shard's writes: once
    /// the Catalog records the copy, the source ships its log (`catch_up.rs`). The Replica the
    /// Catalog names the Primary Replica takes writes under the Catalog's Primary term, which an
    /// abort raised past the one a hand-over took; but a Move's source that handed over keeps
    /// its fence, a Primary term past the Catalog's, while the Catalog lists the Move: the
    /// destination takes that Primary term. So a Move's copy at its catch-up, which the Catalog
    /// does not name, is never made the Primary Replica here, its source lost included: a
    /// promotion names it under a Primary term of its own (`aborts.rs`). A Primary term is never
    /// lowered. Every pin no Move from here names is released.
    fn hold_move(&self, s: &ShardRange, shard: &Shard) -> Result<(), String> {
        let here = self.node_id();
        let moving = s.moving.as_ref().filter(|m| m.source == here);
        let held = shard.replica();
        let fenced = moving.is_some() && held.primary_term > s.primary_term;
        let replica = (holds_primary(s, here) && !fenced).then(|| ReplicaState {
            role: ReplicaRole::PrimaryReplica,
            primary_term: s.primary_term.max(held.primary_term),
        });
        if let Some(replica) = replica.filter(|r| *r != held) {
            let set = block_on(shard.set_replica(replica));
            set.map_err(|e| format!("making it a {:?}: {e}", replica.role))?;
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
            let cut = self.fs.crash_point("move.pinned");
            cut.map_err(|e| format!("after taking the retention pin of {holder}: {e}"))?;
        }
        Ok(())
    }
}

/// Polls `f` on this thread until it completes: a change of role needs no runtime, and the
/// reconcile runs on a thread of its own or a blocking one.
pub(super) fn block_on<F: Future>(f: F) -> F::Output {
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
    use crate::catalog::{Cluster, MoveStep, RELEASE};
    use crate::config::Config;
    use crate::coordinator::bootstrap::FILES_AT_ONCE;
    use crate::coordinator::hand_over::cannot_lead;
    use crate::file_copy::{self, CopyError, Offered, CALL_WAIT};
    use crate::host::ShardHost;
    use crate::shard_ops::{self, Clauses};
    use crate::shard_service::{
        ExportPart, ShardClient, ShardExported, ShardRequest, ShardResponse,
    };
    use crate::transport::{
        Answer, CallError, Faults, Handler, InMemoryNetwork, Network, Transport,
    };
    use axum::body::Body;
    use axum::http::{Request, StatusCode};
    use axum::Router;
    use humantime_serde::re::humantime::parse_rfc3339;
    use serde_json::{json, Value};
    use std::collections::BTreeSet;
    use std::path::Path;
    use std::pin::Pin;
    use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
    use std::sync::{Mutex, OnceLock};
    use std::time::{Duration, SystemTime};
    use thoth_engine::config::Pool;
    use thoth_engine::fs::{FaultFs, Fs, FsError, FsFile, RealFs};
    use thoth_engine::log::{importing, metric_names, Appended, Directory, Engine, Revision};
    use thoth_engine::search::{FieldBoost, TextQuery};
    use thoth_engine::telemetry::Telemetry;
    use thoth_format::{DocKey, LogRecord, RecordBody};
    use tower::ServiceExt;

    const MANAGEMENT: &str = "management-key";
    const DOCUMENT: &str = "document-key";

    /// A Move whose destination makes no progress for this long is abandoned: in these tests,
    /// never, but where one says otherwise.
    const NEVER: Duration = Duration::from_secs(600);

    /// A Node over `dir` on `network`, holding the tests' cluster key, whose active logs seal
    /// within a moment.
    fn open(dir: &Path, network: &Arc<InMemoryNetwork>) -> Arc<Coordinator> {
        open_as(Arc::new(RealFs), dir, network, NEVER)
    }

    /// [`open`], its files through `fs`; while it leads, a Move whose destination makes no
    /// progress for `stall` is abandoned.
    fn open_as(
        fs: Arc<dyn Fs>,
        dir: &Path,
        network: &Arc<InMemoryNetwork>,
        stall: Duration,
    ) -> Arc<Coordinator> {
        let mut config = config(dir);
        config.server.move_stall_timeout = stall;
        Coordinator::open_on(fs, &config, Arc::clone(network)).unwrap()
    }

    /// [`open`], its files through `fs` and its calls to the other Nodes through `tap`.
    fn open_tapped(
        fs: Arc<dyn Fs>,
        dir: &Path,
        network: &Arc<InMemoryNetwork>,
        tap: &Arc<Tap>,
    ) -> Arc<Coordinator> {
        open_tapped_as(fs, dir, network, tap, NEVER)
    }

    /// [`open_tapped`]; while it leads, a Move whose destination makes no progress for `stall`
    /// is abandoned.
    fn open_tapped_as(
        fs: Arc<dyn Fs>,
        dir: &Path,
        network: &Arc<InMemoryNetwork>,
        tap: &Arc<Tap>,
        stall: Duration,
    ) -> Arc<Coordinator> {
        let key = Some(blake3::hash(b"cluster-key"));
        let tapped = Tapped(network.keyed(key), Arc::clone(tap));
        let cluster = Cluster {
            network: Arc::new(tapped),
            key,
            offers: Arc::default(),
        };
        // It holds a write or a get 10 s while no Replica serves its Shard, where `open`'s
        // Node holds it 1 s.
        let mut config = config(dir);
        config.server.ingest_wait = Duration::from_secs(10);
        config.server.move_stall_timeout = stall;
        if let pace @ 1.. = tap.pace.load(Ordering::SeqCst) {
            config.server.move_bytes_per_second = pace;
        }
        config.server.release = tap.release.lock().unwrap().clone();
        Coordinator::open_in(fs, &config, cluster, None).unwrap()
    }

    fn config(dir: &Path) -> Config {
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
        config
    }

    /// The machine's file system, but for the crash point `move.pin_followed`, a Move's source
    /// having moved its pin onto what the destination holds: counted, held while `held` is, and
    /// a panic once if `panics` is set.
    #[derive(Default)]
    struct PinGate {
        held: AtomicBool,
        hits: AtomicU64,
        panics: AtomicBool,
    }

    impl Fs for PinGate {
        fn create(&self, path: &Path) -> Result<Box<dyn FsFile>, FsError> {
            RealFs.create(path)
        }
        fn open(&self, path: &Path) -> Result<Box<dyn FsFile>, FsError> {
            RealFs.open(path)
        }
        fn open_append(&self, path: &Path) -> Result<Box<dyn FsFile>, FsError> {
            RealFs.open_append(path)
        }
        fn rename(&self, from: &Path, to: &Path) -> Result<(), FsError> {
            RealFs.rename(from, to)
        }
        fn remove(&self, path: &Path) -> Result<(), FsError> {
            RealFs.remove(path)
        }
        fn list(&self, dir: &Path) -> Result<Vec<String>, FsError> {
            RealFs.list(dir)
        }
        fn create_dir_all(&self, path: &Path) -> Result<(), FsError> {
            RealFs.create_dir_all(path)
        }
        fn sync_dir(&self, dir: &Path) -> Result<(), FsError> {
            RealFs.sync_dir(dir)
        }
        fn crash_point(&self, name: &str) -> Result<(), FsError> {
            if name == "move.pin_followed" {
                self.hits.fetch_add(1, Ordering::SeqCst);
                while self.held.load(Ordering::SeqCst) {
                    std::thread::sleep(Duration::from_millis(1));
                }
                assert!(
                    !self.panics.swap(false, Ordering::SeqCst),
                    "a pin's publish panics"
                );
            }
            Ok(())
        }
    }

    /// What a Node's calls to the others meet on their way ([`Tapped`]).
    #[derive(Default)]
    struct Tap {
        /// A Move's export and file reads are lost while set.
        held: AtomicBool,
        /// Each file read is answered this many milliseconds late.
        slow: AtomicU64,
        /// Each file read's answer waits while set.
        reads_gated: AtomicBool,
        /// The first answer to a read of a file whose name ends so has its last byte changed.
        corrupt: Mutex<Option<String>>,
        /// The names of the files whose reads were asked, as each is asked.
        asked: Mutex<BTreeSet<String>>,
        /// The file reads answered, by name and offset.
        reads: Mutex<Vec<(String, u64)>>,
        /// The file reads answered, by name, from when each was asked to when it was answered.
        spans: Mutex<Vec<(String, Instant, Instant)>>,
        /// The names of the files whose answer was changed.
        corrupted: Mutex<Vec<String>>,
        /// The first answer to a part of a Move's copy while set has its last byte changed.
        corrupt_part: AtomicBool,
        /// The export the destination was answered last.
        exported: Mutex<Option<ShardExported>>,
        /// A Move's hand-over is lost while set: the Move stays at its catch-up.
        hand_over_held: AtomicBool,
        /// The answer to a Move's hand-over comes this many milliseconds late.
        hand_over_late: AtomicU64,
        /// Each part of a Move's log comes this many milliseconds late.
        ship_late: AtomicU64,
        /// How far each part of a Move's log left the destination behind the source's end when
        /// it was read, in Seqs, and whether a hand-over was asked before it.
        behind: Mutex<Vec<(u64, bool)>>,
        /// When a Move's hand-over was first asked.
        handing_over: OnceLock<Instant>,
        /// The Node that opens tapped paces its Moves so, in bytes a second, if set
        /// (`server.move_bytes_per_second`).
        pace: AtomicU64,
        /// The Node that opens tapped runs this release, if set (`server.release`).
        release: Mutex<Option<String>>,
        /// The other Node of [`moving`], the Move's source, holds a call routed again this many
        /// milliseconds, if set (`server.ingest_wait`).
        source_ingest_wait: AtomicU64,
    }

    /// A Node's side of the network, its calls to the others through a [`Tap`].
    struct Tapped(Arc<dyn Network>, Arc<Tap>);
    struct TappedTransport(Arc<dyn Transport>, Arc<Tap>);

    impl Network for Tapped {
        fn serve(&self, address: &str, handler: Handler) {
            self.0.serve(address, handler)
        }

        fn transport(&self, address: &str) -> Arc<dyn Transport> {
            Arc::new(TappedTransport(
                self.0.transport(address),
                Arc::clone(&self.1),
            ))
        }
    }

    /// The variant a CBOR message names, and what it holds.
    fn variant(message: &ciborium::Value) -> Option<(&str, &ciborium::Value)> {
        let (name, inner) = message.as_map()?.first()?;
        Some((name.as_text()?, inner))
    }

    impl Transport for TappedTransport {
        fn call(&self, to: &str, request: Vec<u8>) -> Answer {
            let message: Option<ciborium::Value> = ciborium::from_reader(&request[..]).ok();
            let (read, op) = match message.as_ref().and_then(variant) {
                Some(("FileRead", read)) => {
                    let field = |name| {
                        let mut fields = read.as_map().unwrap().iter();
                        fields
                            .find(|(k, _)| k.as_text() == Some(name))
                            .unwrap()
                            .1
                            .clone()
                    };
                    let name = field("name").into_text().unwrap();
                    let offset = u64::try_from(field("offset").into_integer().unwrap());
                    (Some((name, offset.unwrap())), "")
                }
                Some(("ShardOp", op)) => (None, variant(op).unwrap().0),
                _ => (None, ""),
            };
            let (export, hand_over) = (op == "ExportShard", op == "HandOver");
            let (part, ship) = (op == "ExportPart", op == "ShipLog");
            let tap = Arc::clone(&self.1);
            let held = (read.is_some() || export) && tap.held.load(Ordering::SeqCst);
            if held || hand_over && tap.hand_over_held.load(Ordering::SeqCst) {
                let to = to.to_owned();
                return Box::pin(async move { Err(CallError::Unreachable(to)) });
            }
            if hand_over {
                let _ = tap.handing_over.set(Instant::now());
            }
            let (answer, asked) = (self.0.call(to, request), Instant::now());
            if let Some((name, _)) = &read {
                tap.asked.lock().unwrap().insert(name.clone());
            }
            Box::pin(async move {
                let mut answer = answer.await?;
                if hand_over {
                    let late = tap.hand_over_late.load(Ordering::SeqCst);
                    tokio::time::sleep(Duration::from_millis(late)).await;
                }
                if export {
                    let exported: Result<Result<ShardResponse, ApiError>, _> =
                        ciborium::from_reader(&answer[..]);
                    if let Ok(Ok(ShardResponse::ExportShard { export })) = exported {
                        *tap.exported.lock().unwrap() = Some(*export);
                    }
                }
                if ship {
                    let late = tap.ship_late.load(Ordering::SeqCst);
                    tokio::time::sleep(Duration::from_millis(late)).await;
                    let shipped: Result<Result<ShardResponse, ApiError>, _> =
                        ciborium::from_reader(&answer[..]);
                    if let Ok(Ok(ShardResponse::ShipLog {
                        bytes: ciborium::Value::Bytes(bytes),
                        end,
                        ..
                    })) = shipped
                    {
                        let (mut at, mut last) = (&bytes[..], None);
                        while let Ok((r, len)) = LogRecord::decode(at) {
                            (at, last) = (&at[len..], Some(r.seq));
                        }
                        if let Some(last) = last {
                            let after = tap.handing_over.get().is_some();
                            tap.behind
                                .lock()
                                .unwrap()
                                .push((end.saturating_sub(last), after));
                        }
                    }
                }
                if part && tap.corrupt_part.swap(false, Ordering::SeqCst) {
                    *answer.last_mut().unwrap() ^= 1;
                }
                let Some((name, offset)) = read else {
                    return Ok(answer);
                };
                while tap.reads_gated.load(Ordering::SeqCst) {
                    tokio::time::sleep(Duration::from_millis(10)).await;
                }
                let slow = tap.slow.load(Ordering::SeqCst);
                tokio::time::sleep(Duration::from_millis(slow)).await;
                let mut corrupt = tap.corrupt.lock().unwrap();
                if corrupt.as_ref().is_some_and(|end| name.ends_with(&**end)) {
                    *corrupt = None;
                    *answer.last_mut().unwrap() ^= 1;
                    tap.corrupted.lock().unwrap().push(name.clone());
                }
                let span = (name.clone(), asked, Instant::now());
                tap.spans.lock().unwrap().push(span);
                tap.reads.lock().unwrap().push((name, offset));
                Ok(answer)
            })
        }

        fn call_fresh(&self, to: &str, request: Vec<u8>, wait: Duration) -> Answer {
            self.0.call_fresh(to, request, wait)
        }

        fn while_gone(&self, to: &str) -> Pin<Box<dyn Future<Output = ()> + Send>> {
            self.0.while_gone(to)
        }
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
        let (status, _, body) = call_as(router, key, None, (method, path), body).await;
        (status, body)
    }

    /// [`call`] under the Op id `op_id`, if any; its status, `Retry-After` and JSON body.
    async fn call_as(
        router: &Router,
        key: Option<&str>,
        op_id: Option<&str>,
        (method, path): (&str, &str),
        body: Value,
    ) -> (StatusCode, Option<String>, Value) {
        let mut request = Request::builder().method(method).uri(path);
        if let Some(key) = key {
            request = request.header("authorization", format!("Bearer {key}"));
        }
        if let Some(op_id) = op_id {
            request = request.header("op-id", op_id);
        }
        let body = match body.is_null() {
            true => String::new(),
            false => body.to_string(),
        };
        let request = request.body(Body::from(body)).unwrap();
        let response = router.clone().oneshot(request).await.unwrap();
        let status = response.status();
        let retry_after = response.headers().get("retry-after");
        let retry_after = retry_after.map(|v| v.to_str().unwrap().to_owned());
        let bytes = axum::body::to_bytes(response.into_body(), usize::MAX);
        let body = serde_json::from_slice(&bytes.await.unwrap());
        (status, retry_after, body.unwrap_or(Value::Null))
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

    /// Creates `decl` through `node`, sent again while answered 503, as a client does: a create
    /// waits 10 s at most for its commit (`CHANGE_WAIT`), and a Catalog of several voters may
    /// take longer on a loaded machine. Within 120 s.
    fn create_on(rt: &tokio::runtime::Runtime, node: &Arc<Coordinator>, decl: Value) {
        let decl: super::super::CollectionDecl = serde_json::from_value(decl).unwrap();
        let start = Instant::now();
        while let Err(e) = rt.block_on(node.create_collection("default", decl.clone())) {
            assert!(matches!(e, ApiError::ClusterUnavailable(_)), "{e:?}");
            assert!(start.elapsed() < Duration::from_secs(120), "{e}");
        }
    }

    /// Waits until `done`. Its bound only catches a hang: a loaded machine slows a Move's every
    /// step, as a tail of hundreds of parts of the log.
    fn eventually(what: &str, done: impl FnMut() -> bool) {
        within(Duration::from_secs(300), what, done);
    }

    fn within(bound: Duration, what: &str, mut done: impl FnMut() -> bool) {
        let start = Instant::now();
        while !done() {
            assert!(start.elapsed() < bound, "{what}");
            std::thread::sleep(Duration::from_millis(10));
        }
    }

    #[test]
    fn a_move_s_source_pins_its_manifest_while_the_catalog_lists_it_and_takes_the_shard_s_writes_throughout(
    ) {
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
        // B's copy is held throughout: the Move stays at its bootstrap.
        let tap = Arc::new(Tap::default());
        tap.held.store(true, Ordering::SeqCst);
        let b = open_tapped(Arc::new(RealFs), dirs[1].path(), &network, &tap);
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

        // A, the source, pinned its Manifest under the Move's id before the call returned, and
        // is the Shard's Primary Replica still; B opened nothing.
        let m = Move {
            id: version,
            source: ida,
            destination: idb,
            step: MoveStep::Bootstrap,
        };
        let held = |shard: &Shard| (shard.replica().role, shard.retention_pins());
        let (role, pins) = held(&source().shard);
        assert_eq!(role, ReplicaRole::PrimaryReplica);
        let holders: Vec<&String> = pins.iter().map(|p| &p.holder).collect();
        assert_eq!(holders, [&m.holder()]);
        assert!(b.service.shard(c.identity(0)).is_err());
        // Writes to it and to the other Shard are taken through either Node; gets and searches
        // answer.
        for node in [&a, &b] {
            let (status, body) = put(node, &moving);
            assert_eq!(status, StatusCode::OK, "{body}");
            assert_eq!(put(node, &staying).0, StatusCode::OK);
            let (api, path) = (routers(node).0, document(&moving));
            let get = call(&api, Some(DOCUMENT), ("GET", &path), Value::Null);
            assert_eq!(rt.block_on(get).0, StatusCode::OK);
        }
        let (api, _) = routers(&a);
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
        // A Delete job is taken too, and the source's visibility worker resolves it on the
        // moving Shard.
        let jobs = format!("{notes}/delete-jobs");
        let job = json!({ "filter": { "all": true } });
        let job = rt.block_on(call(&api, Some(DOCUMENT), ("POST", &jobs), job));
        assert_eq!(job.0, StatusCode::ACCEPTED, "{}", job.1);
        let path = document(&moving);
        eventually("the Delete job removes the moving Shard's document", || {
            let got = call(&api, Some(DOCUMENT), ("GET", &path), Value::Null);
            rt.block_on(got).0 == StatusCode::NOT_FOUND
        });

        // A Replica demoted while A was down, as by a Move given up, and a pin of no Move are
        // left behind on the other Shard. Restarted, A releases the pin and lets that Shard take
        // writes again, and holds the Move listed as it was.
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
        assert_eq!(put(&a, &moving).0, StatusCode::OK);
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

    /// A Batch of Shard 0 acknowledged: its Op id, its mutations and the Ack.
    type Acked = (Vec<u8>, Vec<RecordBody>, Appended);

    /// A Move's two Nodes. A leads and holds both Shards of `notes`; B, its calls to A through
    /// `tap`, has joined, and abandons, while it leads, a Move that makes no progress for
    /// `stall`; each Node's files go through its `fs`. Shard 0 holds `pks`, three Batches written on A, one deleting, each
    /// acknowledged; A has sealed and indexed them, and holds a fourth in its log.
    struct Moving {
        rt: tokio::runtime::Runtime,
        a: Arc<Coordinator>,
        b: Arc<Coordinator>,
        c: Collection,
        pks: Vec<String>,
        acked: Vec<Acked>,
    }

    fn moving(
        dirs: &[tempfile::TempDir],
        network: &Arc<InMemoryNetwork>,
        [fs_a, fs]: [Arc<dyn Fs>; 2],
        tap: &Arc<Tap>,
        stall: Duration,
    ) -> Moving {
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        let mut config = config(dirs[0].path());
        config.server.move_stall_timeout = NEVER;
        if let ms @ 1.. = tap.source_ingest_wait.load(Ordering::SeqCst) {
            config.server.ingest_wait = Duration::from_millis(ms);
        }
        let a = Coordinator::open_on(fs_a, &config, Arc::clone(network)).unwrap();
        let decl = json!({ "name": "notes", "shards": 2, "fields": { "title": { "text": {} } } });
        let decl = serde_json::from_value(decl).unwrap();
        rt.block_on(a.create_collection("default", decl)).unwrap();
        let b = open_tapped_as(fs, dirs[1].path(), network, tap, stall);
        rt.block_on(b.join(a.node_id().to_string())).unwrap();
        let c = a.catalog().collection(1, "notes").unwrap().clone();
        let on = |at: usize| -> Vec<String> {
            let pks = (0..).map(|i| format!("doc-{i}"));
            pks.filter(|pk| c.shard_of(pk.as_bytes()) == at)
                .take(30)
                .collect()
        };
        let pks = on(0);
        let codec = a.codec(&c).unwrap();
        let puts = |pks: &[String], word: &str| -> Vec<RecordBody> {
            let put = |pk: &String| {
                let title = json!({ "fields": { "title": format!("{word} note {pk}") } });
                RecordBody::Put(
                    codec
                        .put(pk, serde_json::from_value(title).unwrap())
                        .unwrap(),
                )
            };
            pks.iter().map(put).collect()
        };
        let delete = RecordBody::DeleteById {
            pk: pks[20].clone().into_bytes(),
        };
        let host = a.service.shard(c.identity(0)).unwrap();
        let term = c.shards[0].primary_term;
        let mut acked = Vec::new();
        let mut append = |i: usize, mutations: Vec<RecordBody>| {
            let op_id = format!("op-{i}").into_bytes();
            let wait = Duration::from_secs(5);
            let appended = shard_ops::append(&host, term, op_id.clone(), mutations.clone(), wait);
            acked.push((op_id, mutations, rt.block_on(appended).unwrap()));
        };
        append(0, puts(&pks, "disk"));
        append(1, puts(&pks[..10], "flash"));
        append(2, vec![delete]);
        let others = on(1)
            .into_iter()
            .map(|pk| json!({ "pk": pk, "fields": { "title": pk } }));
        let body = json!({ "documents": others.collect::<Vec<_>>() }).to_string();
        rt.block_on(a.put_documents(("default", "notes"), None, body.as_bytes()))
            .unwrap();
        eventually("A seals Shard 0's log into Packs and indexes them", || {
            let m = host.shard.pin().manifest().clone();
            !m.packs.is_empty() && m.segment_coverage() == host.shard.committed_seq()
        });
        append(3, puts(&pks[25..], "memory"));
        drop(host);
        Moving {
            rt,
            a,
            b,
            c,
            pks,
            acked,
        }
    }

    /// The text search of `word` on `shard`, as one Shard's clauses.
    fn searched(engine: &Engine, shard: &Arc<ShardHost>, word: &str) -> Option<Vec<(DocKey, f64)>> {
        let clauses = text_clauses(word);
        let mut lists = shard_ops::search_shards(engine, &[Arc::clone(shard)], &clauses, true);
        lists.pop().unwrap().unwrap().1.text
    }

    /// The clauses of a text search of `word` in the title.
    fn text_clauses(word: &str) -> Clauses {
        Clauses {
            text: Some(TextQuery {
                text: word.into(),
                fields: vec![FieldBoost {
                    field_id: 0,
                    boost: 1.0,
                }],
            }),
            vector: None,
            filter: None,
            rescore: None,
            top_k: 100,
            active: None,
        }
    }

    #[test]
    fn while_a_move_s_destination_copies_the_shard_its_source_answers_and_takes_its_writes_and_nothing_waits_on_the_copy(
    ) {
        let network = InMemoryNetwork::new(0, Faults::default());
        let dirs: Vec<_> = (0..2).map(|_| tempfile::tempdir().unwrap()).collect();
        let tap = Arc::new(Tap::default());
        tap.held.store(true, Ordering::SeqCst);
        tap.hand_over_held.store(true, Ordering::SeqCst);
        let Moving {
            rt, a, b, c, pks, ..
        } = moving(
            &dirs,
            &network,
            [Arc::new(RealFs), Arc::new(RealFs)],
            &tap,
            NEVER,
        );
        let notes = "/v1/tenants/default/collections/notes";
        let staying = (0..).map(|i| format!("doc-{i}"));
        let staying = staying.filter(|pk| c.shard_of(pk.as_bytes()) == 1);
        let staying: Vec<String> = staying.take(5).collect();
        let mut fresh = {
            let (mut pks, c) = ((0..).map(|i| format!("live-{i}")), c.clone());
            move || pks.find(|pk| c.shard_of(pk.as_bytes()) == 0).unwrap()
        };
        rt.block_on(a.start_move(c.id, c.shards[0].shard_id, b.node_id()))
            .unwrap();
        let b_root = b.shard_root(c.id, c.shards[0].shard_id);
        // Through either Node: a get and a search of the moving Shard answered by its source, a
        // write to either Shard acknowledged at once. The destination's copy is held meanwhile,
        // so none of them waits on it.
        let answers = |node: &Arc<Coordinator>, i: usize| {
            let api = routers(node).0;
            let path = format!("{notes}/documents/{}", pks[i % 20]);
            let got = rt.block_on(call(&api, Some(DOCUMENT), ("GET", &path), Value::Null));
            assert_eq!(got.0, StatusCode::OK, "{}", got.1);
            let search = format!("{notes}/search");
            let query = json!({ "text": { "query": "disk" }, "top_k": 100 });
            let found = rt.block_on(call(&api, Some(DOCUMENT), ("POST", &search), query));
            assert_eq!(found.0, StatusCode::OK, "{}", found.1);
            let hits = found.1["hits"].as_array().unwrap().iter();
            let moving = hits.filter(|h| h["shard"] == c.shards[0].shard_id).count();
            assert!(moving >= 14, "{}", found.1);
        };
        let put = |node: &Arc<Coordinator>, pk: &str| {
            let (path, body) = (
                format!("{notes}/documents/{pk}"),
                json!({ "fields": { "title": pk } }),
            );
            let api = routers(node).0;
            rt.block_on(call(&api, Some(DOCUMENT), ("PUT", &path), body))
        };
        for node in [&a, &b] {
            answers(node, 0);
            assert_eq!(put(node, &staying[0]).0, StatusCode::OK);
            let started = Instant::now();
            let (status, body) = put(node, &fresh());
            assert_eq!(status, StatusCode::OK, "{body}");
            assert!(started.elapsed() < Duration::from_secs(5));
        }
        assert!(b.service.shard(c.identity(0)).is_err());

        // Copied slowly, each of its files' chunks late: the source answers throughout. Its
        // chunks wait until a round of calls begun once B imports is answered, so that one is
        // made while it copies, however long a round takes, and until reads of two files are
        // asked, so that two are read at once, however late a loaded machine starts the second.
        tap.slow.store(20, Ordering::SeqCst);
        tap.reads_gated.store(true, Ordering::SeqCst);
        tap.held.store(false, Ordering::SeqCst);
        let (mut asked, mut while_copying) = (0, 0);
        let recorded = |node: &Arc<Coordinator>| {
            let catalog = node.catalog();
            let s = &catalog.collections[0].shards[0];
            s.moving
                .as_ref()
                .is_some_and(|m| m.step == MoveStep::CatchUp)
        };
        while !recorded(&a) {
            let copying = importing(&RealFs, &b_root).unwrap();
            answers([&a, &b][asked % 2], asked);
            assert_eq!(put(&b, &staying[asked % 5]).0, StatusCode::OK);
            let (status, body) = put([&b, &a][asked % 2], &fresh());
            assert_eq!(status, StatusCode::OK, "{body}");
            while_copying += copying as usize;
            if copying && tap.asked.lock().unwrap().len() >= FILES_AT_ONCE {
                tap.reads_gated.store(false, Ordering::SeqCst);
            }
            asked += 1;
        }
        assert!(while_copying > 0, "{asked} asked");
        // Its files copied two at a time, never more: the first two read at once, as held.
        let spans = tap.spans.lock().unwrap().clone();
        let at_once = |at| {
            let reading = spans.iter().filter(|(_, from, to)| *from <= at && at < *to);
            let names: BTreeSet<_> = reading.map(|(name, ..)| name).collect();
            names.len()
        };
        let most = spans.iter().map(|(_, from, _)| at_once(*from)).max();
        assert_eq!(most, Some(FILES_AT_ONCE));
        eventually("B opens its Replica", || {
            b.service.shard(c.identity(0)).is_ok()
        });
        answers(&b, 0);
    }

    #[test]
    fn a_move_s_destination_copies_each_file_checked_and_opens_a_replica_answering_as_the_source_did_once_the_catalog_records_its_copy(
    ) {
        let network = InMemoryNetwork::new(0, Faults::default());
        let dirs: Vec<_> = (0..2).map(|_| tempfile::tempdir().unwrap()).collect();
        let tap = Arc::new(Tap::default());
        // The first chunk of a Pack read is changed on its way: that Pack is copied again. So is
        // the first part of the keyspaces streamed: that part is asked again. The hand-over is
        // held: the Move stays at its catch-up.
        *tap.corrupt.lock().unwrap() = Some(".pack".into());
        tap.corrupt_part.store(true, Ordering::SeqCst);
        tap.hand_over_held.store(true, Ordering::SeqCst);
        let moving = moving(
            &dirs,
            &network,
            [Arc::new(RealFs), Arc::new(RealFs)],
            &tap,
            NEVER,
        );
        let Moving { rt, a, b, c, .. } = &moving;
        let (ida, idb, identity) = (a.node_id(), b.node_id(), c.identity(0));
        let source = a.service.shard(identity).unwrap();
        let before = a.catalog().version;
        rt.block_on(a.start_move(c.id, c.shards[0].shard_id, idb))
            .unwrap();
        let started = before + 1;

        // One Catalog change records the copy, on every Node: the Move goes on to its catch-up,
        // the destination still outside the In-sync set; the Collection's version is its.
        let recorded = |node: &Arc<Coordinator>| {
            let catalog = node.catalog();
            let s = &catalog.collections[0].shards[0];
            s.moving
                .as_ref()
                .is_some_and(|m| m.step == MoveStep::CatchUp)
        };
        eventually("the Catalog records the copy", || {
            recorded(a) && recorded(b)
        });
        let catalog = a.catalog();
        let (listed, s) = (&catalog.collections[0], &catalog.collections[0].shards[0]);
        let m = Move {
            id: started,
            source: ida,
            destination: idb,
            step: MoveStep::CatchUp,
        };
        assert_eq!(s.moving.as_ref(), Some(&m));
        assert!(listed.version > started);
        assert_eq!(
            (&s.placement, &s.in_sync, s.primary_replica),
            (
                &BTreeSet::from([ida, idb]),
                &BTreeSet::from([ida]),
                Some(ida)
            )
        );
        let placed = rt.block_on(call(
            &routers(a).1,
            None,
            ("GET", "/cluster/placement"),
            Value::Null,
        ));
        assert_eq!(
            placed.1["collections"][0]["shards"][0]["moving"]["step"],
            "catch_up"
        );

        // B opened its Replica: a Secondary Replica under A's Primary term, holding the Shard's
        // whole log, as its source does.
        eventually("B opens its Replica", || b.service.shard(identity).is_ok());
        let replica = b.service.shard(identity).unwrap();
        let term = s.primary_term;
        let secondary = ReplicaState {
            role: ReplicaRole::SecondaryReplica,
            primary_term: term,
        };
        assert_eq!(replica.shard.replica(), secondary);
        assert_eq!(replica.shard.committed_seq(), source.shard.committed_seq());
        assert!(b.not_open().is_empty());

        // It copied every file of the Manifest the source pinned for it, each from its start;
        // the Pack whose chunk was changed twice, refused the first time. The three keyspaces
        // and the frames past it were streamed, none of them a file on either Node. The pin has
        // followed what B holds since, at most.
        assert!(!tap.corrupt_part.load(Ordering::SeqCst));
        let exported = tap.exported.lock().unwrap().clone().unwrap();
        let pins = source.shard.retention_pins();
        assert_eq!(pins.len(), 1);
        assert_eq!(pins[0].holder, m.holder());
        assert!(pins[0].manifest_id >= exported.manifest.manifest_id);
        let copied = exported.manifest.canonical_checkpoint();
        assert!(copied <= pins[0].seq && pins[0].seq <= replica.shard.committed_seq());
        assert!(!exported.manifest.packs.is_empty());
        let want: BTreeSet<String> = exported.manifest.files().collect();
        let paths: BTreeSet<String> = exported.files.iter().map(|f| f.path.clone()).collect();
        assert_eq!(paths, want);
        let reads = tap.reads.lock().unwrap().clone();
        for f in &exported.files {
            assert_eq!(f.name, format!("move-{started}/{}", f.path));
            assert!(reads.contains(&(f.name.clone(), 0)), "{}", f.name);
        }
        let corrupted = tap.corrupted.lock().unwrap().clone();
        assert_eq!(corrupted.len(), 1);
        let from_start = reads.iter().filter(|r| **r == (corrupted[0].clone(), 0));
        assert_eq!(from_start.count(), 2, "{reads:?}");
        // Nothing of the copy's own is left: on B its marker, on A the copy it held.
        let b_root = b.shard_root(c.id, c.shards[0].shard_id);
        assert!(!importing(&RealFs, &b_root).unwrap());
        eventually("A lets its copy go", || lock(&a.exports).is_empty());

        // Asked directly, it answers every get as the source does on its frozen log, and each
        // text search as the source does, once each has indexed its log.
        for pk in &moving.pks {
            let get = |shard| shard_ops::get(shard, pk.as_bytes()).unwrap();
            assert_eq!(get(&replica), get(&source), "{pk}");
        }
        assert!(shard_ops::get(&replica, moving.pks[20].as_bytes())
            .unwrap()
            .is_none());
        let engines = (&a.engine, &b.engine);
        for word in ["disk", "flash", "memory", "note"] {
            eventually(&format!("a search of `{word}` answers alike"), || {
                let found = searched(engines.1, &replica, word);
                found.as_ref().is_some_and(|f| !f.is_empty())
                    && found == searched(engines.0, &source, word)
            });
        }
        // Made the Primary Replica under the next Primary term, it finds each Batch the source
        // acknowledged by its Op id, with its Ack, and takes the next as new.
        let primary = ReplicaState {
            role: ReplicaRole::PrimaryReplica,
            primary_term: term + 1,
        };
        rt.block_on(replica.shard.set_replica(primary)).unwrap();
        let wait = Duration::from_secs(5);
        for (op_id, mutations, appended) in &moving.acked {
            let again =
                shard_ops::append(&replica, term + 1, op_id.clone(), mutations.clone(), wait);
            let again = rt.block_on(again).unwrap();
            assert!(again.deduped && again.ack == appended.ack, "{op_id:?}");
        }
        let (op_id, mutations, appended) = moving.acked[0].clone();
        let new = shard_ops::append(
            &replica,
            term + 1,
            [op_id, b"!".to_vec()].concat(),
            mutations,
            wait,
        );
        let new = rt.block_on(new).unwrap();
        assert!(!new.deduped && new.ack.first_seq > appended.ack.last_seq);
    }

    /// A Move whose destination, B, is cut at the `nth` `point` of its bootstrap from the
    /// Move's start; B then restarts on what the cut left. No Replica opens from the cut's
    /// leftovers: B's reconcile at its restart finishes the copy, or begins it again on a
    /// directory the import clears, and the Catalog records it once whole.
    fn bootstrap_cut_then_restart(point: &str, nth: u64) {
        let what = format!("B cut at {point} #{nth}");
        let network = InMemoryNetwork::new(0, Faults::default());
        let dirs: Vec<_> = (0..2).map(|_| tempfile::tempdir().unwrap()).collect();
        let fault = Arc::new(FaultFs::new(Arc::new(RealFs)));
        let tap = Arc::new(Tap::default());
        tap.hand_over_held.store(true, Ordering::SeqCst);
        let moving = moving(
            &dirs,
            &network,
            [Arc::new(RealFs), fault.clone()],
            &tap,
            NEVER,
        );
        let Moving { rt, a, b, c, .. } = moving;
        let identity = c.identity(0);
        fault.arm_crash_point_at(point, fault.crash_point_hits(point) + nth);
        rt.block_on(a.start_move(c.id, c.shards[0].shard_id, b.node_id()))
            .unwrap();
        eventually(&what, || fault.crashed());
        assert!(b.service.shard(identity).is_err(), "{what}");
        stop(b);
        let b = open_tapped(fault.recover(), dirs[1].path(), &network, &tap);
        let recorded = |node: &Arc<Coordinator>| {
            let catalog = node.catalog();
            let s = &catalog.collections[0].shards[0];
            s.moving
                .as_ref()
                .is_some_and(|m| m.step == MoveStep::CatchUp)
        };
        eventually(&what, || recorded(&a) && b.service.shard(identity).is_ok());
        let (source, replica) = (
            a.service.shard(identity).unwrap(),
            b.service.shard(identity).unwrap(),
        );
        assert_eq!(
            replica.shard.committed_seq(),
            source.shard.committed_seq(),
            "{what}"
        );
        for pk in &moving.pks {
            let get = |shard| shard_ops::get(shard, pk.as_bytes()).unwrap();
            assert_eq!(get(&replica), get(&source), "{what}: {pk}");
        }
        let b_root = b.shard_root(c.id, c.shards[0].shard_id);
        assert!(!importing(&RealFs, &b_root).unwrap(), "{what}");
        assert!(b.not_open().is_empty(), "{what}");
        drop((source, replica));
        stop(b);
        stop(a);
    }

    #[test]
    fn a_bootstrap_cut_at_each_step_on_the_destination_is_finished_or_begun_again_at_its_restart_opening_no_partial_replica(
    ) {
        // The import's marker; a file copied, before and once in place; the keyspaces loaded;
        // the log written; the files synced; the Manifest installed; the marker removed.
        for (point, nth) in [
            ("import.marked", 1),
            ("file_copy.synced", 1),
            ("file_copy.renamed", 2),
            ("import.directory_loaded", 2),
            ("active.dir_synced", 1),
            ("import.files_synced", 1),
            ("current.renamed", 1),
            ("import.unmarked", 1),
        ] {
            bootstrap_cut_then_restart(point, nth);
        }
    }

    /// thoth-ng-5eyq.108: B cut between its copy's end and the record. The whole copy found at its
    /// restart is recorded as it is, naming the Move. Named by no Move, as an earlier release left
    /// it, or by one of before a recovery of the Catalog, which may have given its id again, it is
    /// removed and the Shard copied anew.
    #[test]
    fn a_whole_copy_found_at_a_restart_is_recorded_only_if_it_names_its_move() {
        for named in ["it", "none", "one of before a recovery"] {
            let network = InMemoryNetwork::new(0, Faults::default());
            let dirs: Vec<_> = (0..2).map(|_| tempfile::tempdir().unwrap()).collect();
            let fault = Arc::new(FaultFs::new(Arc::new(RealFs)));
            let tap = Arc::new(Tap::default());
            tap.hand_over_held.store(true, Ordering::SeqCst);
            let fs: [Arc<dyn Fs>; 2] = [Arc::new(RealFs), fault.clone()];
            let Moving { rt, a, b, c, .. } = moving(&dirs, &network, fs, &tap, NEVER);
            let (identity, shard_id) = (c.identity(0), c.shards[0].shard_id);
            let point = "import.unmarked";
            fault.arm_crash_point_at(point, fault.crash_point_hits(point) + 1);
            rt.block_on(a.start_move(c.id, shard_id, b.node_id()))
                .unwrap();
            eventually("B is cut", || fault.crashed());
            let root = b.shard_root(c.id, shard_id);
            stop(b);
            let fs = fault.recover();
            let id = listed(&a).unwrap().id;
            let name = root.join(format!("move-0-{id}"));
            assert!(name.exists() && !importing(&RealFs, &root).unwrap());
            match named {
                "none" => std::fs::remove_file(&name).unwrap(),
                "it" => {}
                _ => std::fs::rename(&name, root.join(format!("move-1-{id}"))).unwrap(),
            }
            // Gone once the Shard is copied anew.
            let left = root.join("left");
            std::fs::write(&left, "").unwrap();
            let b = open_tapped(fs, dirs[1].path(), &network, &tap);
            eventually(named, || {
                phase(&a, &c, 0) == "catch_up" && b.service.shard(identity).is_ok()
            });
            assert_eq!(left.exists(), named == "it", "named by {named}");
            assert!(name.exists() && !root.join(format!("move-1-{id}")).exists());
            let end = |n: &Coordinator| n.service.shard(identity).unwrap().shard.committed_seq();
            assert_eq!(end(&b), end(&a));
            stop(b);
            stop(a);
        }
    }

    /// thoth-ng-5eyq.108: B, which has yet to catch up with the Catalog since its start, copies
    /// nothing of a Shard moved to it. The Placement listing of either Node says why, and the Move
    /// counts as going on, so the Leader does not abandon it as stalled. Once B has caught up, the
    /// Move goes on and ends as any.
    #[test]
    fn a_move_to_a_node_that_has_yet_to_catch_up_waits_saying_so_and_goes_on_once_it_has() {
        let network = InMemoryNetwork::new(0, Faults::default());
        let dirs: Vec<_> = (0..2).map(|_| tempfile::tempdir().unwrap()).collect();
        let tap = Arc::new(Tap::default());
        let fs: [Arc<dyn Fs>; 2] = [Arc::new(RealFs), Arc::new(RealFs)];
        let Moving {
            rt,
            a,
            b,
            c,
            pks,
            acked,
        } = moving(&dirs, &network, fs, &tap, NEVER);
        let shard_id = c.shards[0].shard_id;
        let (before, through) = held_by_a(&a, &c, &pks);
        b.catalog.forget_caught_up();
        b.caught_up.store(false, Ordering::SeqCst);
        rt.block_on(a.start_move(c.id, shard_id, b.node_id()))
            .unwrap();
        let id = listed(&a).unwrap().id;
        for node in [&a, &b] {
            eventually("the listing says why it waits", || {
                let path = ("GET", "/cluster/placement");
                let listing = rt.block_on(call(&routers(node).1, None, path, Value::Null));
                let moving = &listing.1["collections"][0]["shards"][0]["moving"];
                let why = moving["waiting"].as_str().unwrap_or_default();
                why.contains("has yet to catch up with the Catalog")
            });
        }
        let gone_on = b.move_progress(id);
        eventually("it counts as going on", || b.move_progress(id) > gone_on);
        assert!(tap.exported.lock().unwrap().is_none());
        assert!(!b.shard_root(c.id, shard_id).exists());

        b.catalog.has_caught_up();
        let look = lock(&b.changes);
        b.reconcile_placed();
        drop(look);
        let what = "to a Node that caught up since";
        ended_on_b(&rt, [&a, &b], (&c, &pks, &acked), (&before, through), what);
        stop(b);
        stop(a);
    }

    /// thoth-ng-5eyq.108: a Move aborted at its catch-up and begun again to B, both changes applied
    /// before B's reconcile looks, so its Replica of the first is open still. B closes and removes
    /// it and copies the Shard anew, cut at each step of that or not, and the Move ends as any.
    #[test]
    fn a_move_begun_again_over_the_open_copy_of_the_one_aborted_copies_the_shard_anew_whatever_cuts_it(
    ) {
        for cut in [
            None,
            Some("retire.keyspaces_removed"),
            Some("import.marked"),
            Some("import.unmarked"),
        ] {
            let network = InMemoryNetwork::new(0, Faults::default());
            let dirs: Vec<_> = (0..2).map(|_| tempfile::tempdir().unwrap()).collect();
            let fault = Arc::new(FaultFs::new(Arc::new(RealFs)));
            let tap = Arc::new(Tap::default());
            tap.hand_over_held.store(true, Ordering::SeqCst);
            let fs: [Arc<dyn Fs>; 2] = [Arc::new(RealFs), fault.clone()];
            let Moving {
                rt,
                a,
                mut b,
                c,
                pks,
                acked,
            } = moving(&dirs, &network, fs, &tap, NEVER);
            let (identity, shard_id) = (c.identity(0), c.shards[0].shard_id);
            let to_b = || {
                rt.block_on(a.start_move(c.id, shard_id, b.node_id()))
                    .unwrap();
                listed(&a).unwrap().id
            };
            let first = to_b();
            eventually("B catches up", || {
                phase(&a, &c, 0) == "catch_up" && b.service.shard(identity).is_ok()
            });
            let look = lock(&b.changes);
            rt.block_on(a.abort_move(first)).unwrap();
            let now = a.catalog().collection(1, "notes").unwrap().clone();
            let (before, through) = held_by_a(&a, &now, &pks);
            let second = to_b();
            eventually("B holds both changes", || {
                b.catalog().version >= second && b.service.shard(identity).is_ok()
            });
            if let Some(point) = cut {
                fault.arm_crash_point_at(point, fault.crash_point_hits(point) + 1);
            }
            let root = b.shard_root(c.id, shard_id);
            drop(look);
            tap.hand_over_held.store(false, Ordering::SeqCst);
            if cut.is_some() {
                eventually("B is cut", || fault.crashed());
                stop(b);
                b = open_tapped(fault.recover(), dirs[1].path(), &network, &tap);
            }
            let what = format!("begun again, B cut at {cut:?}");
            ended_on_b(
                &rt,
                [&a, &b],
                (&now, &pks, &acked),
                (&before, through),
                &what,
            );
            let named = |id: u64| root.join(format!("move-0-{id}")).exists();
            assert!(named(second) && !named(first), "{what}");
            stop(b);
            stop(a);
        }
    }

    #[test]
    fn a_move_hands_its_shard_over_under_the_next_primary_term_and_its_source_s_replica_is_removed()
    {
        let network = InMemoryNetwork::new(0, Faults::default());
        let dirs: Vec<_> = (0..2).map(|_| tempfile::tempdir().unwrap()).collect();
        let tap = Arc::new(Tap::default());
        // A's answer to the hand-over reaches B 6 s late: meanwhile A serves the Shard no more,
        // and no Catalog names B. A holds a search B refuses 3 s, not 1 s, while B's Catalog
        // catches up with A's, the Leader's: longer than a loaded machine leaves B behind.
        tap.hand_over_late.store(6_000, Ordering::SeqCst);
        tap.source_ingest_wait.store(3_000, Ordering::SeqCst);
        let moving = moving(
            &dirs,
            &network,
            [Arc::new(RealFs), Arc::new(RealFs)],
            &tap,
            NEVER,
        );
        let Moving {
            rt,
            a,
            b,
            c,
            pks,
            acked,
        } = moving;
        let (ida, idb, identity) = (a.node_id(), b.node_id(), c.identity(0));
        let (shard_id, term) = (c.shards[0].shard_id, c.shards[0].primary_term);
        let got = |shard: &ShardHost| -> Vec<_> {
            let get = |pk: &String| shard_ops::get(shard, pk.as_bytes()).unwrap();
            pks.iter().map(get).collect()
        };
        let source = a.service.shard(identity).unwrap();
        let (before, through) = (got(&source), source.shard.committed_seq());
        drop(source);
        let stale = a.catalog();
        let notes = "/v1/tenants/default/collections/notes";
        let document = |pk: &str| format!("{notes}/documents/{pk}");
        let late = |pk: &str| json!({ "fields": { "title": format!("late note {pk}") } });

        // Searches through either Node, all along the Move, each finding the moving Shard's.
        let searching = Arc::new(AtomicBool::new(true));
        let searches = {
            let (nodes, searching) = ([Arc::clone(&a), Arc::clone(&b)], Arc::clone(&searching));
            std::thread::spawn(move || {
                let rt = tokio::runtime::Builder::new_current_thread()
                    .enable_all()
                    .build()
                    .unwrap();
                let (path, query) = (
                    format!("{notes}/search"),
                    json!({ "text": { "query": "disk" }, "top_k": 100 }),
                );
                let mut searched = 0;
                while searching.load(Ordering::SeqCst) {
                    let api = routers(&nodes[searched % 2]).0;
                    let search = call(&api, Some(DOCUMENT), ("POST", &path), query.clone());
                    let (status, found) = rt.block_on(search);
                    assert_eq!(status, StatusCode::OK, "{found}");
                    let hits = found["hits"].as_array().unwrap().iter();
                    let moving = hits.filter(|h| h["shard"] == shard_id).count();
                    assert!(moving >= 14, "{found}");
                    searched += 1;
                }
                searched
            })
        };

        // Once B opened its Replica and it can lead, A hands over: it takes the next Primary
        // term, as a Secondary Replica, before any Catalog does.
        rt.block_on(a.start_move(c.id, shard_id, idb)).unwrap();
        let fence = ReplicaState {
            role: ReplicaRole::SecondaryReplica,
            primary_term: term + 1,
        };
        eventually("A hands the Shard over", || {
            (a.service.shard(identity)).is_ok_and(|s| s.shard.replica() == fence)
        });
        // B's Replica serves every definition active for the Collection; it could not lead
        // without one.
        let (replica, listed) = (b.service.shard(identity).unwrap(), c.clone());
        assert_eq!(cannot_lead(&listed, &replica), None);
        let building = Collection {
            active: vec![thoth_engine::search::IndexDefinition::filter(9)],
            ..listed
        };
        assert!(cannot_lead(&building, &replica).is_some());
        drop(replica);
        // Asked directly under the Primary term of before, A refuses a get, naming its Catalog.
        let key = Some(blake3::hash(b"cluster-key"));
        let direct = ShardClient::new(network.keyed(key).transport("test"), &ida.to_string());
        let pk = pks[0].clone().into_bytes();
        let refused = rt.block_on(direct.get(identity, term, pk.clone()));
        assert!(
            matches!(refused, Err(ApiError::Misrouted(_))),
            "{refused:?}"
        );
        // Through either Node, a write or a get waits for the hand-over and succeeds, though
        // the hand-over outlasts A's ingest wait, 3 s: it is held while the Catalog lists the
        // Move at its catch-up (thoth-ng-yyyx.69).
        let (api_a, api_b) = (routers(&a).0, routers(&b).0);
        let timed = |f| async move {
            let started = Instant::now();
            (f.await, started.elapsed())
        };
        let paths: Vec<String> = pks[..4].iter().map(|pk| document(pk)).collect();
        let (w1, g1, w2, g2) = rt.block_on(async {
            tokio::join!(
                timed(call_as(
                    &api_a,
                    Some(DOCUMENT),
                    Some("w1"),
                    ("PUT", &paths[0]),
                    late(&pks[0])
                )),
                timed(call_as(
                    &api_a,
                    Some(DOCUMENT),
                    None,
                    ("GET", &paths[2]),
                    Value::Null
                )),
                timed(call_as(
                    &api_b,
                    Some(DOCUMENT),
                    Some("w2"),
                    ("PUT", &paths[1]),
                    late(&pks[1])
                )),
                timed(call_as(
                    &api_b,
                    Some(DOCUMENT),
                    None,
                    ("GET", &paths[3]),
                    Value::Null
                )),
            )
        });
        for ((status, _, body), waited) in [&w1, &g1, &w2, &g2] {
            assert_eq!(*status, StatusCode::OK, "{body}");
            assert!(*waited > a.server.ingest_wait, "{waited:?}");
        }
        let title = format!("flash note {}", pks[3]);
        assert_eq!(g2.0 .2["fields"]["title"], title.as_str(), "{}", g2.0 .2);

        // The Catalog names B the Primary Replica under the next Primary term, alone in the
        // In-sync set, then retires A: the Move ends, on both Nodes.
        eventually("the Move ends on both Nodes", || {
            [&a, &b]
                .iter()
                .all(|n| n.catalog().collections[0].shards[0].moving.is_none())
        });
        let catalog = a.catalog();
        let s = &catalog.collections[0].shards[0];
        let only_b = BTreeSet::from([idb]);
        assert_eq!(
            (&s.placement, &s.in_sync, s.primary_replica, s.primary_term),
            (&only_b, &only_b, Some(idb), term + 1)
        );
        // A removes its Replica: it serves it no more and its files are gone; the other Shard
        // stays.
        let a_root = a.shard_root(c.id, shard_id);
        eventually("A removes its Replica", || {
            a.service.shard(identity).is_err() && !a_root.exists()
        });
        assert!(a.service.shard(c.identity(1)).is_ok());
        assert!(a.not_open().is_empty());
        // B's Replica is the Primary Replica under the next Primary term, and its first record
        // past the source's log is its Primary term marker, alone in its Batch.
        let replica = b.service.shard(identity).unwrap();
        let primary = ReplicaState {
            role: ReplicaRole::PrimaryReplica,
            primary_term: term + 1,
        };
        assert_eq!(replica.shard.replica(), primary);
        let records = replica.shard.ship_log(through + 1, u64::MAX).unwrap();
        let bodies: Vec<_> = records[..3].iter().map(|r| &r.body).collect();
        assert!(matches!(bodies[0], RecordBody::BatchStart(_)), "{bodies:?}");
        let marker = RecordBody::PrimaryTermMarker {
            primary_term: term + 1,
        };
        assert_eq!(bodies[1], &marker);
        assert!(
            matches!(bodies[2], RecordBody::BatchCommit(_)),
            "{bodies:?}"
        );
        // It holds every document and delete the Shard held, but the two writes it took since.
        let after = got(&replica);
        for (i, pk) in pks.iter().enumerate().skip(2) {
            assert_eq!(after[i], before[i], "{pk}");
        }
        assert!(after[20].is_none());
        // Each Batch the source acknowledged is found by its Op id, with its Ack, through
        // either Node.
        let wait = Duration::from_secs(5);
        for (op_id, mutations, appended) in &acked {
            for node in [&a, &b] {
                let catalog = node.catalog();
                let at = (&catalog.collections[0], 0);
                let again = node.append(&catalog, at, op_id.clone(), mutations.clone(), wait);
                let again = rt.block_on(again).unwrap();
                assert!(again.deduped && again.ack == appended.ack, "{op_id:?}");
            }
        }
        // Each write held, sent again with its Op id through the other Node, is the same write.
        let put = |api, op_id, pk: &str| {
            let (path, body) = (document(pk), late(pk));
            rt.block_on(call_as(
                api,
                Some(DOCUMENT),
                Some(op_id),
                ("PUT", &path),
                body,
            ))
        };
        for (api, op_id, pk, written) in [
            (&api_b, "w1", &pks[0], &w1.0 .2),
            (&api_a, "w2", &pks[1], &w2.0 .2),
        ] {
            assert_eq!(put(api, op_id, pk), (StatusCode::OK, None, written.clone()));
        }
        for pk in &pks[..2] {
            let path = document(pk);
            let get = call(&api_a, Some(DOCUMENT), ("GET", &path), Value::Null);
            let (status, got) = rt.block_on(get);
            assert_eq!(status, StatusCode::OK, "{got}");
            assert_eq!(got["fields"], late(pk)["fields"], "{got}");
        }
        // A call routed by a Catalog of before the Move goes to A under the old Primary term: A
        // refuses it, and it is routed again, to B.
        let (old, wait) = (&stale.collections[0], Duration::from_secs(5));
        let put = b
            .codec(old)
            .unwrap()
            .put(&pks[4], serde_json::from_value(late(&pks[4])).unwrap());
        let appended = b.append(
            &stale,
            (old, 0),
            b"routed-again".to_vec(),
            vec![RecordBody::Put(put.unwrap())],
            wait,
        );
        assert!(!rt.block_on(appended).unwrap().deduped);
        let get = |shard, primary_term| ShardRequest::Get {
            shard,
            primary_term,
            pk: pks[4].clone().into_bytes(),
        };
        let routed = rt
            .block_on(b.on_primary(&stale, old, 0, Instant::now(), get))
            .unwrap()
            .revision()
            .unwrap();
        assert_eq!(routed, shard_ops::get(&replica, pks[4].as_bytes()).unwrap());
        assert!(routed.is_some());
        let refused = rt.block_on(direct.get(identity, term, pk));
        assert!(
            matches!(refused, Err(ApiError::Misrouted(_))),
            "{refused:?}"
        );

        searching.store(false, Ordering::SeqCst);
        assert!(searches.join().unwrap() > 0);
        // A's keyspaces of the Shard are gone from its Engine's Database; the other Shard's stay.
        drop((replica, api_a, api_b));
        stop(a);
        let db = fjall::Database::builder(dirs[0].path().join("directories"))
            .open()
            .unwrap();
        for directory in ["ops", "pk", "vis"] {
            assert!(!db.keyspace_exists(&identity.keyspace_name(directory)));
            assert!(db.keyspace_exists(&c.identity(1).keyspace_name(directory)));
        }
    }

    /// thoth-ng-yyyx.69: a hand-over that outlasts the ingest wait of a Node holding none of the
    /// Shard. A write through that Node, refused by the fenced source, is held while its Catalog
    /// lists the Move at its catch-up and acknowledged once it names the destination; one whose
    /// request began nearer its deadline is answered 503 at nine tenths of it, appending nothing.
    /// A Delete job submitted through that Node is held alike, not refused at its ingest wait,
    /// which bounds only its wait on the Shards' ingest budgets (thoth-ng-yyyx.117).
    #[test]
    fn a_write_through_a_third_node_waits_out_a_hand_over_past_its_ingest_wait_and_is_refused_at_its_request_s_bound(
    ) {
        let network = InMemoryNetwork::new(0, Faults::default());
        let dirs: Vec<_> = (0..3).map(|_| tempfile::tempdir().unwrap()).collect();
        let tap = Arc::new(Tap::default());
        // A's answer to the hand-over reaches B 3 s late: meanwhile A serves the Shard no more,
        // and no Catalog names B.
        tap.hand_over_late.store(3_000, Ordering::SeqCst);
        let fs: [Arc<dyn Fs>; 2] = [Arc::new(RealFs), Arc::new(RealFs)];
        let (moving, third) = moving_with_a_third(&dirs, &network, fs, &tap);
        let Moving {
            rt, a, b, c, pks, ..
        } = moving;
        let (identity, term) = (c.identity(0), c.shards[0].primary_term);
        rt.block_on(a.start_move(c.id, c.shards[0].shard_id, b.node_id()))
            .unwrap();
        let fence = ReplicaState {
            role: ReplicaRole::SecondaryReplica,
            primary_term: term + 1,
        };
        eventually("A hands the Shard over", || {
            (a.service.shard(identity)).is_ok_and(|s| s.shard.replica() == fence)
        });
        eventually("the third Node lists the Move at its catch-up", || {
            phase(&third, &c, 0) == "catch_up"
        });
        // The third Node, whose ingest wait is 1 s: a client's write, and a write whose request
        // began 1.5 s before nine tenths of its deadline.
        let (api, catalog) = (routers(&third).0, third.catalog());
        let notes = &catalog.collections[0];
        let document = |pk: &str| format!("/v1/tenants/default/collections/notes/documents/{pk}");
        let title = |word, pk: &str| json!({ "fields": { "title": format!("{word} note {pk}") } });
        let (path, body) = (document(&pks[0]), title("held", &pks[0]));
        let held = call_as(&api, Some(DOCUMENT), Some("held"), ("PUT", &path), body);
        let left = Duration::from_millis(1_500);
        let bound = third.server.request_deadline * 9 / 10;
        let begun = Instant::now().checked_sub(bound - left).unwrap();
        let document_in = serde_json::from_value(title("late", &pks[1])).unwrap();
        let codec = third.codec(notes).unwrap();
        let put = RecordBody::Put(codec.put(&pks[1], document_in).unwrap());
        let late = third.on_primary(&catalog, notes, 0, begun, |shard, primary_term| {
            let (op_id, wait) = (b"late".to_vec(), Duration::from_secs(5));
            ShardRequest::append(shard, primary_term, op_id, vec![put], wait).unwrap()
        });
        // And a Delete job that matches nothing.
        let (jobs, nothing) = (
            "/v1/tenants/default/collections/notes/delete-jobs",
            json!({ "filter": { "or": [] } }),
        );
        let submit = call_as(
            &api,
            Some(DOCUMENT),
            Some("nothing"),
            ("POST", jobs),
            nothing,
        );
        let started = Instant::now();
        let held = async { (held.await, started.elapsed()) };
        let late = async { (late.await, started.elapsed()) };
        let submit = async { (submit.await, started.elapsed()) };
        let ((held, held_for), (late, late_for), (submitted, submitted_for)) =
            rt.block_on(async { tokio::join!(held, late, submit) });
        let (status, _, answer) = held;
        assert_eq!(status, StatusCode::OK, "{answer}");
        assert!(held_for > third.server.ingest_wait, "{held_for:?}");
        assert_eq!(late.err(), Some(ApiError::NoPrimaryReplica));
        assert!(late_for >= left, "{late_for:?}");
        let (status, _, answer) = submitted;
        assert_eq!(status, StatusCode::ACCEPTED, "{answer}");
        assert!(
            submitted_for > third.server.ingest_wait,
            "{submitted_for:?}"
        );
        // The write held is the destination's; the write refused appended nothing.
        let get = |pk: &str| {
            rt.block_on(call(
                &api,
                Some(DOCUMENT),
                ("GET", &document(pk)),
                Value::Null,
            ))
        };
        let (status, got) = get(&pks[0]);
        assert_eq!(status, StatusCode::OK, "{got}");
        assert_eq!(got["fields"], title("held", &pks[0])["fields"], "{got}");
        let (status, got) = get(&pks[1]);
        assert_eq!(status, StatusCode::OK, "{got}");
        assert_eq!(got["fields"], title("flash", &pks[1])["fields"], "{got}");
        drop(api);
        stop(third);
        stop(b);
        stop(a);
    }

    /// thoth-ng-yyyx.117: a hand-over that outlasts nine tenths of the request deadline of a
    /// Node holding none of the Shard, as one whose Catalog change is never made. A write
    /// through that Node is held until then and answered 503 `shard_unavailable` with
    /// `Retry-After: 1`, appending nothing; meanwhile it is sent to the fenced source again
    /// after ever longer pauses, not every 10 ms.
    #[test]
    fn a_write_held_at_a_hand_over_past_its_request_s_bound_is_a_503_with_retry_after_and_asks_the_fenced_source_ever_less_often(
    ) {
        let network = InMemoryNetwork::new(0, Faults::default());
        let dirs: Vec<_> = (0..3).map(|_| tempfile::tempdir().unwrap()).collect();
        let tap = Arc::new(Tap::default());
        // A's answer to the hand-over reaches B 6 s late: meanwhile A serves the Shard no more,
        // and no Catalog names B.
        tap.hand_over_late.store(6_000, Ordering::SeqCst);
        let fs: [Arc<dyn Fs>; 2] = [Arc::new(RealFs), Arc::new(RealFs)];
        let Moving {
            rt, a, b, c, pks, ..
        } = moving(&dirs[..2], &network, fs, &tap, NEVER);
        // A third Node, whose request deadline, 4 s, ends inside the hand-over.
        let mut config = config(dirs[2].path());
        config.server.request_deadline = Duration::from_secs(4);
        let third = Coordinator::open_on(Arc::new(RealFs), &config, Arc::clone(&network));
        let third = third.unwrap();
        rt.block_on(third.join(a.node_id().to_string())).unwrap();
        eventually("three voters", || {
            let voters = a.catalog().nodes.values().filter(|n| n.voter).count();
            voters == 3 && [&b, &third].iter().all(|n| !n.catalog.joint())
        });
        // The writes A is sent.
        let ida = a.node_id();
        let address = a.catalog().nodes[&ida].addr.cluster.clone().unwrap();
        let asked = Arc::new(AtomicU64::new(0));
        let counted = Arc::clone(&asked);
        network.wrap(&address, move |inner| {
            Arc::new(move |request: Vec<u8>| {
                let message: Option<ciborium::Value> = ciborium::from_reader(&request[..]).ok();
                if let Some(("ShardOp", op)) = message.as_ref().and_then(variant) {
                    if variant(op).is_some_and(|(op, _)| op == "Append") {
                        counted.fetch_add(1, Ordering::SeqCst);
                    }
                }
                inner(request)
            }) as Handler
        });
        let (identity, term) = (c.identity(0), c.shards[0].primary_term);
        rt.block_on(a.start_move(c.id, c.shards[0].shard_id, b.node_id()))
            .unwrap();
        let fence = ReplicaState {
            role: ReplicaRole::SecondaryReplica,
            primary_term: term + 1,
        };
        eventually("A hands the Shard over", || {
            (a.service.shard(identity)).is_ok_and(|s| s.shard.replica() == fence)
        });
        eventually("the third Node lists the Move at its catch-up", || {
            phase(&third, &c, 0) == "catch_up"
        });
        let api = routers(&third).0;
        let path = format!("/v1/tenants/default/collections/notes/documents/{}", pks[0]);
        let body = json!({ "fields": { "title": format!("held note {}", pks[0]) } });
        let started = Instant::now();
        let put = call_as(&api, Some(DOCUMENT), Some("held"), ("PUT", &path), body);
        let (status, retry_after, answer) = rt.block_on(put);
        let took = started.elapsed();
        assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE, "{answer}");
        assert_eq!(answer["error"]["code"], "shard_unavailable", "{answer}");
        assert_eq!(retry_after.as_deref(), Some("1"));
        let deadline = third.server.request_deadline;
        assert!(took >= deadline * 9 / 10 && took < deadline, "{took:?}");
        // Every 10 ms, 3.6 s of it would be some 360 sends; pausing an eighth of the time held
        // so far, some 40.
        let asked = asked.load(Ordering::SeqCst);
        assert!(asked < 100, "{asked}");
        // Once the third Node names B, it reads what the Shard held: the write appended nothing.
        eventually("the third Node names B", || phase(&third, &c, 0) == "after");
        let get = call(&api, Some(DOCUMENT), ("GET", &path), Value::Null);
        let (status, got) = rt.block_on(get);
        assert_eq!(status, StatusCode::OK, "{got}");
        let flash = format!("flash note {}", pks[0]);
        assert_eq!(got["fields"]["title"], flash.as_str(), "{got}");
        drop(api);
        stop(third);
        stop(b);
        stop(a);
    }

    /// Where Shard 0 of `c` stands on A, its source: each of `pks`' Revision and its log's end.
    fn held_by_a(a: &Coordinator, c: &Collection, pks: &[String]) -> (Vec<Option<Revision>>, u64) {
        let source = a.service.shard(c.identity(0)).unwrap();
        let get = |pk: &String| shard_ops::get(&source, pk.as_bytes()).unwrap();
        (pks.iter().map(get).collect(), source.shard.committed_seq())
    }

    /// A write a [`Writer`] had acknowledged: its Op id, its Primary key, its body and its
    /// answer, and where the Move stood then in its Node's Catalog ([`phase`]).
    #[derive(Clone, Debug)]
    struct Live {
        op_id: String,
        pk: String,
        body: Value,
        answer: Value,
        phase: &'static str,
    }

    /// Where the Move of Shard `at` of `c` stands in `node`'s Catalog: `before` it, at its step,
    /// or `after` it, when another Node than at `c`'s time is the Primary Replica.
    fn phase(node: &Coordinator, c: &Collection, at: usize) -> &'static str {
        let catalog = node.catalog();
        let s = &catalog.collections[0].shards[at];
        match s.moving.as_ref().map(|m| m.step) {
            Some(MoveStep::Bootstrap) => "bootstrap",
            Some(MoveStep::CatchUp) => "catch_up",
            Some(MoveStep::HandedOver) => "handed_over",
            None if s.primary_replica == c.shards[at].primary_replica => "before",
            None => "after",
        }
    }

    /// A refusal a [`Writer`] was answered: its status and body, and when it came back.
    type Refusal = (StatusCode, Value, Instant);

    /// A client writing new documents to Shard `at` of `c` through one Node's API while it runs,
    /// one after the other, each under an Op id of its own and sent again with it after a
    /// refusal, its title padded with `pad` words.
    struct Writer {
        running: Arc<AtomicBool>,
        acked: Arc<Mutex<Vec<Live>>>,
        refused: Arc<Mutex<Vec<Refusal>>>,
        thread: std::thread::JoinHandle<()>,
    }

    impl Writer {
        fn start(
            node: &Arc<Coordinator>,
            (c, at): (&Collection, usize),
            (name, pad): (&str, usize),
        ) -> Self {
            let running = Arc::new(AtomicBool::new(true));
            let acked: Arc<Mutex<Vec<Live>>> = Arc::default();
            let refused: Arc<Mutex<Vec<Refusal>>> = Arc::default();
            let thread = {
                let (node, c, name) = (Arc::clone(node), c.clone(), name.to_owned());
                let (running, acked) = (Arc::clone(&running), Arc::clone(&acked));
                let refused = Arc::clone(&refused);
                std::thread::spawn(move || {
                    let rt = tokio::runtime::Builder::new_current_thread()
                        .enable_all()
                        .build()
                        .unwrap();
                    let api = routers(&node).0;
                    let pks = (0..).map(|i| format!("{name}-{i}"));
                    let mut pks = pks.filter(|pk| c.shard_of(pk.as_bytes()) == at);
                    for i in 0.. {
                        let (pk, op_id) = (pks.next().unwrap(), format!("{name}-op-{i}"));
                        let path = format!("/v1/tenants/default/collections/notes/documents/{pk}");
                        let title = format!("live note {pk}") + &" more".repeat(pad);
                        let body = json!({ "fields": { "title": title } });
                        // Given up once stopped, held or not.
                        while running.load(Ordering::SeqCst) {
                            let put = ("PUT", path.as_str());
                            let put =
                                call_as(&api, Some(DOCUMENT), Some(&op_id), put, body.clone());
                            let (status, _, answer) = rt.block_on(put);
                            if status == StatusCode::OK {
                                let phase = phase(&node, &c, at);
                                let live = Live {
                                    op_id,
                                    pk,
                                    body,
                                    answer,
                                    phase,
                                };
                                acked.lock().unwrap().push(live);
                                break;
                            }
                            let refusal = (status, answer, Instant::now());
                            refused.lock().unwrap().push(refusal);
                            std::thread::sleep(Duration::from_millis(20));
                        }
                        if !running.load(Ordering::SeqCst) {
                            return;
                        }
                        std::thread::sleep(Duration::from_millis(20));
                    }
                })
            };
            Self {
                running,
                acked,
                refused,
                thread,
            }
        }

        /// The writes acknowledged so far at `phase`.
        fn count(&self, phase: &str) -> usize {
            let acked = self.acked.lock().unwrap();
            acked.iter().filter(|w| w.phase == phase).count()
        }

        /// Waits until it has acknowledged writes at `phase`.
        fn wrote_at(&self, phase: &str) {
            eventually(&format!("writes at {phase}"), || self.count(phase) >= 3);
        }

        /// Stops it: the writes it had acknowledged, and the refusals it was answered.
        fn stop(self) -> (Vec<Live>, Vec<Refusal>) {
            self.running.store(false, Ordering::SeqCst);
            self.thread.join().unwrap();
            let acked = self.acked.lock().unwrap().clone();
            let refused = self.refused.lock().unwrap().clone();
            (acked, refused)
        }
    }

    /// Checks that `node` answers each of `written`: a get with its document as written, and
    /// its Op id, sent again, as at first.
    fn holds_written(
        rt: &tokio::runtime::Runtime,
        node: &Arc<Coordinator>,
        written: &[Live],
        what: &str,
    ) {
        let api = routers(node).0;
        for w in written {
            let path = format!("/v1/tenants/default/collections/notes/documents/{}", w.pk);
            let got = call(&api, Some(DOCUMENT), ("GET", &path), Value::Null);
            let (status, got) = rt.block_on(got);
            assert_eq!(status, StatusCode::OK, "{what}: {} {got}", w.pk);
            assert_eq!(got["fields"], w.body["fields"], "{what}: {}", w.pk);
            let put = ("PUT", path.as_str());
            let again = call_as(&api, Some(DOCUMENT), Some(&w.op_id), put, w.body.clone());
            let again = rt.block_on(again);
            assert_eq!(
                again,
                (StatusCode::OK, None, w.answer.clone()),
                "{what}: {w:?}"
            );
        }
    }

    /// Checks that the Shard `identity`'s Replica `shard`, the Primary Replica under
    /// `primary_term`, holds every Revision of `before` and every Op id of `acked` with its Ack,
    /// and as its only Primary term marker past `through` that of `primary_term`: past the
    /// source's log of before the Move lie the Batches it committed during the Move, shipped,
    /// then the marker.
    fn holds_the_shard(
        rt: &tokio::runtime::Runtime,
        shard: &ShardHost,
        primary_term: u64,
        (pks, before, through): (&[String], &[Option<Revision>], u64),
        acked: &[Acked],
        what: &str,
    ) {
        let primary = ReplicaState {
            role: ReplicaRole::PrimaryReplica,
            primary_term,
        };
        assert_eq!(shard.shard.replica(), primary, "{what}");
        assert!(shard.shard.retention_pins().is_empty(), "{what}");
        let records = shard.shard.ship_log(through + 1, u64::MAX).unwrap();
        let markers: Vec<_> = (records.iter().map(|r| &r.body))
            .filter(|b| matches!(b, RecordBody::PrimaryTermMarker { .. }))
            .collect();
        let marker = RecordBody::PrimaryTermMarker { primary_term };
        assert_eq!(markers, [&marker], "{what}");
        for (pk, was) in pks.iter().zip(before) {
            let got = shard_ops::get(shard, pk.as_bytes()).unwrap();
            assert_eq!(&got, was, "{what}: {pk}");
        }
        let wait = Duration::from_secs(5);
        for (op_id, mutations, appended) in acked {
            let again =
                shard_ops::append(shard, primary_term, op_id.clone(), mutations.clone(), wait);
            let again = rt.block_on(again).unwrap();
            assert!(
                again.deduped && again.ack == appended.ack,
                "{what}: {op_id:?}"
            );
        }
    }

    /// Checks that the Move of Shard 0 of `c` from A to B ended handed over, on both Nodes: B
    /// alone placed, the Primary Replica under the next Primary term, its Replica holding the
    /// Shard as A held it ([`holds_the_shard`]); nothing of the Shard left on A, nor of the copy
    /// on B.
    fn ended_on_b(
        rt: &tokio::runtime::Runtime,
        [a, b]: [&Arc<Coordinator>; 2],
        (c, pks, acked): (&Collection, &[String], &[Acked]),
        (before, through): (&[Option<Revision>], u64),
        what: &str,
    ) {
        let (identity, term, idb) = (c.identity(0), c.shards[0].primary_term, b.node_id());
        let only_b = BTreeSet::from([idb]);
        eventually(what, || {
            [a, b].iter().all(|n| {
                let catalog = n.catalog();
                let s = &catalog.collections[0].shards[0];
                s.moving.is_none() && s.placement == only_b
            })
        });
        let catalog = a.catalog();
        let s = &catalog.collections[0].shards[0];
        assert_eq!(
            (s.primary_replica, s.primary_term, &s.in_sync),
            (Some(idb), term + 1, &only_b),
            "{what}"
        );
        let a_root = a.shard_root(c.id, s.shard_id);
        eventually(what, || {
            a.service.shard(identity).is_err() && !a_root.exists()
        });
        let replica = b.service.shard(identity).unwrap();
        let held = (pks, before, through);
        holds_the_shard(rt, &replica, term + 1, held, acked, what);
        let b_root = b.shard_root(c.id, s.shard_id);
        assert!(!importing(&RealFs, &b_root).unwrap(), "{what}");
        assert!(lock(&a.exports).is_empty(), "{what}");
        assert!(lock(&a.pins).is_empty(), "{what}");
        assert!(a.not_open().is_empty() && b.not_open().is_empty(), "{what}");
    }

    /// A Move of Shard 0 from A, its source and the Leader, to B, the Node `cut` (0 for A, 1 for
    /// B) cut at the `nth` `point` from the Move's start, or, `shipping`, from when B holds a
    /// part of the log shipped past its copy; then that Node restarts on what the cut left. A
    /// client writes to the Shard through the other Node all along. Whatever the step, the Move
    /// ends handed over ([`ended_on_b`]), holding every write acknowledged ([`holds_written`]):
    /// its start made again when the cut left it uncommitted, as a client does, and every other
    /// step resumed from the Catalog's record of it.
    fn move_cut_then_restart(cut: usize, (point, nth): (&str, u64), shipping: bool) {
        let what = format!("{} cut at {point} #{nth}", ["A", "B"][cut]);
        let network = InMemoryNetwork::new(0, Faults::default());
        let dirs: Vec<_> = (0..2).map(|_| tempfile::tempdir().unwrap()).collect();
        let fault = Arc::new(FaultFs::new(Arc::new(RealFs)));
        let tap = Arc::new(Tap::default());
        let fs = |at: usize| -> Arc<dyn Fs> {
            match at == cut {
                true => fault.clone(),
                false => Arc::new(RealFs),
            }
        };
        let Moving {
            rt,
            mut a,
            mut b,
            c,
            pks,
            acked,
        } = moving(&dirs, &network, [fs(0), fs(1)], &tap, NEVER);
        let shard_id = c.shards[0].shard_id;
        let (before, through) = held_by_a(&a, &c, &pks);
        let writer = Writer::start([&a, &b][1 - cut], (&c, 0), ("live", 0));
        let arm = || fault.arm_crash_point_at(point, fault.crash_point_hits(point) + nth);
        match shipping {
            true => {
                // B's hand-over is held meanwhile, so that it ships the log from its copy on.
                tap.hand_over_held.store(true, Ordering::SeqCst);
                rt.block_on(a.start_move(c.id, shard_id, b.node_id()))
                    .unwrap();
                eventually("B ships the log past its copy", || {
                    let copied = tap.exported.lock().unwrap().as_ref().map(|e| e.through);
                    let replica = b.service.shard(c.identity(0)).ok();
                    let held = replica.map(|r| r.shard.committed_seq());
                    copied.zip(held).is_some_and(|(copied, held)| held > copied)
                });
                arm();
            }
            false => {
                arm();
                // Not answered when the cut leaves the start uncommitted.
                let _ = rt.block_on(a.start_move(c.id, shard_id, b.node_id()));
            }
        }
        eventually(&what, || fault.crashed());
        match cut {
            0 => {
                stop(a);
                a = open_as(fault.recover(), dirs[0].path(), &network, NEVER);
            }
            _ => {
                stop(b);
                b = open_tapped(fault.recover(), dirs[1].path(), &network, &tap);
            }
        }
        if shipping {
            // The pin a cut left is never past what B holds durably (CL9).
            let pins = a
                .service
                .shard(c.identity(0))
                .unwrap()
                .shard
                .retention_pins();
            let held = b
                .service
                .shard(c.identity(0))
                .unwrap()
                .shard
                .committed_seq();
            assert!(
                pins.iter().all(|p| p.seq <= held),
                "{what}: {pins:?} {held}"
            );
        }
        let catalog = a.catalog();
        let s = &catalog.collections[0].shards[0];
        if s.moving.is_none() && s.primary_replica == Some(a.node_id()) {
            rt.block_on(a.start_move(c.id, shard_id, b.node_id()))
                .unwrap();
        }
        tap.hand_over_held.store(false, Ordering::SeqCst);
        let checked = (&c, &pks[..], &acked[..]);
        ended_on_b(&rt, [&a, &b], checked, (&before, through), &what);
        let (written, _) = writer.stop();
        assert!(!written.is_empty(), "{what}");
        holds_written(&rt, &b, &written, &what);
        stop(b);
        stop(a);
    }

    #[test]
    fn a_move_cut_at_each_step_on_its_source_finishes_once_the_source_restarts() {
        // The start's Raft log write (A leads, the only voter: uncommitted); the pin taken, the
        // call unanswered; the copy's record (uncommitted); the hand-over's fence, before and
        // once published, unanswered; the hand-over's record (uncommitted); the retire, the
        // Replica's keyspaces removed and not its files, which A's start finishes.
        for (point, nth) in [
            ("catalog.synced", 1),
            ("move.pinned", 1),
            ("catalog.synced", 2),
            ("replica.fenced", 1),
            ("hand_over.fenced", 1),
            ("catalog.synced", 3),
            ("retire.keyspaces_removed", 1),
        ] {
            move_cut_then_restart(0, (point, nth), false);
        }
    }

    #[test]
    fn a_move_cut_at_each_step_on_its_destination_finishes_once_the_destination_restarts() {
        // The start's Raft log write; the copy's last step; the copy recorded, its Replica not
        // open; the first Batch its Replica commits, a part of the log shipped or the
        // promotion's marker, synced and not recorded; the promotion, its marker written and
        // the role not published, then published, unrecorded; the hand-over recorded, the source
        // not retired; the source retired.
        for (point, nth) in [
            ("catalog.synced", 1),
            ("import.unmarked", 1),
            ("move.committed", 1),
            ("commit.synced", 1),
            ("replica.fenced", 1),
            ("hand_over.promoted", 1),
            ("move.committed", 2),
            ("move.committed", 3),
        ] {
            move_cut_then_restart(1, (point, nth), false);
        }
    }

    #[test]
    fn a_move_cut_while_its_source_ships_its_log_finishes_once_the_cut_node_restarts() {
        // A once it moved its pin onto what B holds, off the ask's path, the part asked
        // answered or not; B as it appends a part of the log, synced and not recorded.
        move_cut_then_restart(0, ("move.pin_followed", 1), true);
        move_cut_then_restart(1, ("commit.synced", 1), true);
    }

    #[test]
    fn a_move_s_source_answers_its_log_while_its_pin_s_publish_waits_then_the_pin_follows_the_newest_seq_held(
    ) {
        let network = InMemoryNetwork::new(0, Faults::default());
        let dirs: Vec<_> = (0..2).map(|_| tempfile::tempdir().unwrap()).collect();
        let tap = Arc::new(Tap::default());
        tap.hand_over_held.store(true, Ordering::SeqCst);
        let gate = Arc::new(PinGate::default());
        gate.held.store(true, Ordering::SeqCst);
        let fs: [Arc<dyn Fs>; 2] = [gate.clone(), Arc::new(RealFs)];
        let Moving {
            rt,
            a,
            b,
            c,
            pks,
            acked,
        } = moving(&dirs, &network, fs, &tap, NEVER);
        let (identity, shard_id) = (c.identity(0), c.shards[0].shard_id);
        let (before, through) = held_by_a(&a, &c, &pks);
        let writer = Writer::start(&b, (&c, 0), ("live", 0));
        rt.block_on(a.start_move(c.id, shard_id, b.node_id()))
            .unwrap();
        let source = a.service.shard(identity).unwrap();
        let held = || {
            b.service
                .shard(identity)
                .map_or(0, |r| r.shard.committed_seq())
        };
        let pin = || source.shard.retention_pins()[0].seq;

        // A moved its pin once B held past a Pack's end, and that publish waits. B goes on past
        // the end A's log had then, sooner than an ask waiting on the publish gives up, and A
        // begins no other publish meanwhile: B's later Seqs wait for this one to end.
        eventually("A moves its pin", || gate.hits.load(Ordering::SeqCst) == 1);
        let (waiting, pinned) = (Instant::now(), pin());
        let end = source.shard.committed_seq() + 1;
        eventually("B catches up while A's publish waits", || held() >= end);
        assert!(waiting.elapsed() < CALL_WAIT, "{:?}", waiting.elapsed());
        assert_eq!((gate.hits.load(Ordering::SeqCst), pin()), (1, pinned));

        // Once it ends, the pin follows what B holds, and never past it (CL9).
        gate.held.store(false, Ordering::SeqCst);
        eventually("A's pin follows what B holds", || {
            let (pin, held) = (pin(), held());
            assert!(pin <= held, "{pin} {held}");
            pin > pinned
        });
        drop(source);
        tap.hand_over_held.store(false, Ordering::SeqCst);
        let checked = (&c, &pks[..], &acked[..]);
        let what = "a Move whose source's pin publish waited";
        ended_on_b(&rt, [&a, &b], checked, (&before, through), what);
        let (written, _) = writer.stop();
        holds_written(&rt, &b, &written, what);
        stop(b);
        stop(a);
    }

    #[test]
    fn a_move_s_pin_publish_that_panics_leaves_the_next_ask_to_follow_the_pin_and_the_node_to_close(
    ) {
        let network = InMemoryNetwork::new(0, Faults::default());
        let dirs: Vec<_> = (0..2).map(|_| tempfile::tempdir().unwrap()).collect();
        let tap = Arc::new(Tap::default());
        tap.hand_over_held.store(true, Ordering::SeqCst);
        let gate = Arc::new(PinGate::default());
        gate.panics.store(true, Ordering::SeqCst);
        let fs: [Arc<dyn Fs>; 2] = [gate.clone(), Arc::new(RealFs)];
        let Moving {
            rt,
            a,
            b,
            c,
            pks,
            acked,
        } = moving(&dirs, &network, fs, &tap, NEVER);
        let (identity, shard_id) = (c.identity(0), c.shards[0].shard_id);
        let (before, through) = held_by_a(&a, &c, &pks);
        let writer = Writer::start(&b, (&c, 0), ("live", 0));
        rt.block_on(a.start_move(c.id, shard_id, b.node_id()))
            .unwrap();
        let source = a.service.shard(identity).unwrap();
        let pin = || source.shard.retention_pins()[0].seq;

        // A's first publish moves the pin, then its thread panics. It leaves no publish
        // behind it: the next ask that would raise the pin starts another, which does.
        eventually("A's first pin publish panics", || {
            !gate.panics.load(Ordering::SeqCst)
        });
        let pinned = pin();
        eventually("A's pin follows again", || {
            gate.hits.load(Ordering::SeqCst) > 1 && pin() > pinned
        });
        drop(source);

        // The Move ends with no publish left, and A closes at once.
        tap.hand_over_held.store(false, Ordering::SeqCst);
        let checked = (&c, &pks[..], &acked[..]);
        let what = "a Move whose source's pin publish panicked";
        ended_on_b(&rt, [&a, &b], checked, (&before, through), what);
        let (written, _) = writer.stop();
        holds_written(&rt, &b, &written, what);
        a.close();
        stop(b);
        stop(a);
    }

    #[test]
    fn a_move_takes_its_shard_s_writes_throughout_but_for_its_hand_over_and_holds_every_one_acknowledged(
    ) {
        let network = InMemoryNetwork::new(0, Faults::default());
        let dirs: Vec<_> = (0..2).map(|_| tempfile::tempdir().unwrap()).collect();
        let tap = Arc::new(Tap::default());
        // The copy waits until the Shard takes writes at the Move's bootstrap, the hand-over
        // until it takes some at its catch-up.
        tap.held.store(true, Ordering::SeqCst);
        tap.hand_over_held.store(true, Ordering::SeqCst);
        let fs: [Arc<dyn Fs>; 2] = [Arc::new(RealFs), Arc::new(RealFs)];
        let Moving {
            rt,
            a,
            b,
            c,
            pks,
            acked,
        } = moving(&dirs, &network, fs, &tap, NEVER);
        let (identity, shard_id) = (c.identity(0), c.shards[0].shard_id);
        let (before, through) = held_by_a(&a, &c, &pks);
        // A client writes through A, which holds a write 1 s while no Replica serves its
        // Shard, and another through B, which holds it 10 s.
        let writers = [&a, &b].map(|node| {
            let name = format!("via-{}", node.node_id());
            Writer::start(node, (&c, 0), (&name, 0))
        });
        let wrote_at = |phase| writers.iter().for_each(|w| w.wrote_at(phase));
        wrote_at("before");
        rt.block_on(a.start_move(c.id, shard_id, b.node_id()))
            .unwrap();
        wrote_at("bootstrap");
        tap.held.store(false, Ordering::SeqCst);
        wrote_at("catch_up");

        // While B catches up, A's pin follows the Seq B holds durably, past the copy's Manifest
        // and never past what B holds.
        let source = a.service.shard(identity).unwrap();
        let exported = tap.exported.lock().unwrap().clone().unwrap();
        let copied = exported.manifest.canonical_checkpoint();
        eventually("A's pin follows what B holds", || {
            let pin = source.shard.retention_pins()[0].seq;
            let held = b.service.shard(identity).map(|r| r.shard.committed_seq());
            let held = held.unwrap_or(0);
            assert!(pin <= held.max(copied), "{pin} {held}");
            pin > copied
        });
        drop(source);

        // Handed over, the Shard holds every write acknowledged before, during and after the
        // Move.
        tap.hand_over_held.store(false, Ordering::SeqCst);
        let checked = (&c, &pks[..], &acked[..]);
        let what = "a Move under writes";
        ended_on_b(&rt, [&a, &b], checked, (&before, through), what);
        wrote_at("after");
        let [(via_a, refused_a), (via_b, refused_b)] = writers.map(Writer::stop);
        let backpressure = |r: &&Refusal| r.0 == StatusCode::TOO_MANY_REQUESTS;
        // Through either Node no write was refused, backpressure aside: A's fence refuses the
        // Shard's writes while the tail is shipped and one Catalog change made, and each Node
        // holds them meanwhile, the Move listed at its catch-up (thoth-ng-yyyx.69).
        let refused: Vec<_> = (refused_a.iter().chain(&refused_b))
            .filter(|r| !backpressure(r))
            .collect();
        assert!(refused.is_empty(), "{refused:?}");
        holds_written(&rt, &b, &[via_a, via_b].concat(), what);
        stop(b);
        stop(a);
    }

    #[test]
    fn a_move_whose_source_is_written_faster_than_its_destination_appends_hands_over_all_the_same_and_holds_every_write_acknowledged(
    ) {
        let network = InMemoryNetwork::new(0, Faults::default());
        let dirs: Vec<_> = (0..2).map(|_| tempfile::tempdir().unwrap()).collect();
        let tap = Arc::new(Tap::default());
        // Each part of A's log reaches B half a second late, and a part holds about three of the
        // clients' writes: they outrun B.
        tap.ship_late.store(500, Ordering::SeqCst);
        let fs: [Arc<dyn Fs>; 2] = [Arc::new(RealFs), Arc::new(RealFs)];
        let Moving {
            rt,
            a,
            b,
            c,
            pks,
            acked,
        } = moving(&dirs, &network, fs, &tap, NEVER);
        let (identity, shard_id) = (c.identity(0), c.shards[0].shard_id);
        let (before, through) = held_by_a(&a, &c, &pks);
        let writers = [&a, &b].map(|node| {
            let name = format!("via-{}", node.node_id());
            Writer::start(node, (&c, 0), (&name, 250))
        });
        writers.iter().for_each(|w| w.wrote_at("before"));
        rt.block_on(a.start_move(c.id, shard_id, b.node_id()))
            .unwrap();

        // B never comes within a part of A's end, each part leaving it further behind. Once
        // parts stop bringing it closer, A hands the Shard over all the same, within the bound
        // `eventually` sets, its fence stopping the writes; the tail ships at once from then on.
        let fence = ReplicaState {
            role: ReplicaRole::SecondaryReplica,
            primary_term: c.shards[0].primary_term + 1,
        };
        eventually("A hands the Shard over", || {
            (a.service.shard(identity)).is_ok_and(|s| s.shard.replica() == fence)
        });
        tap.ship_late.store(0, Ordering::SeqCst);
        let behind: Vec<u64> = tap.behind.lock().unwrap().iter().map(|b| b.0).collect();
        assert!(behind.iter().max() > behind.first(), "{behind:?}");
        let checked = (&c, &pks[..], &acked[..]);
        let what = "a Move outrun by its source's writes";
        ended_on_b(&rt, [&a, &b], checked, (&before, through), what);
        let written: Vec<Live> = writers.into_iter().flat_map(|w| w.stop().0).collect();
        holds_written(&rt, &b, &written, what);
        stop(b);
        stop(a);
    }

    #[test]
    fn a_paced_move_copies_at_its_pace_and_hands_over_under_writes_holding_every_one_acknowledged()
    {
        let network = InMemoryNetwork::new(0, Faults::default());
        let dirs: Vec<_> = (0..2).map(|_| tempfile::tempdir().unwrap()).collect();
        let tap = Arc::new(Tap::default());
        // B reads 32 KiB a second from A, which takes the clients' writes slower than that.
        const PACE: u64 = 32 << 10;
        tap.pace.store(PACE, Ordering::SeqCst);
        let fs: [Arc<dyn Fs>; 2] = [Arc::new(RealFs), Arc::new(RealFs)];
        let Moving {
            rt,
            a,
            b,
            c,
            pks,
            acked,
        } = moving(&dirs, &network, fs, &tap, NEVER);
        let (before, through) = held_by_a(&a, &c, &pks);
        let writers = [&a, &b].map(|node| {
            let name = format!("via-{}", node.node_id());
            Writer::start(node, (&c, 0), (&name, 0))
        });
        writers.iter().for_each(|w| w.wrote_at("before"));
        rt.block_on(a.start_move(c.id, c.shards[0].shard_id, b.node_id()))
            .unwrap();
        // Each byte B reads counts as progress, so a paced copy is not taken for a stalled one.
        let m = listed(&a).unwrap();
        eventually("B counts the bytes it reads", || {
            b.move_progress(m.id) > 1 << 10
        });
        let checked = (&c, &pks[..], &acked[..]);
        let what = "a paced Move under writes";
        ended_on_b(&rt, [&a, &b], checked, (&before, through), what);

        // The files went at the pace: between the first chunk asked and the last, it let all
        // but the last one's bytes go, the keyspaces' parts taking their turns besides.
        let files = tap.exported.lock().unwrap().clone().unwrap().files;
        let bytes: u64 = files.iter().map(|f| f.len).sum();
        let largest = files.iter().map(|f| f.len).max().unwrap();
        let spans = tap.spans.lock().unwrap().clone();
        let first = spans.iter().map(|s| s.1).min().unwrap();
        let last = spans.iter().map(|s| s.1).max().unwrap();
        let paced = Duration::from_secs_f64((bytes - largest) as f64 / PACE as f64);
        // Less the first call's wake-up, later than its turn.
        let paced = paced.saturating_sub(Duration::from_millis(50));
        assert!(
            last - first >= paced,
            "{:?} for {bytes} bytes",
            last - first
        );
        // The catch-up came within a part of A's end before the hand-over, which shipped the
        // rest. (Writes that outrun the pace: `catch_up::tests`.)
        let behind = tap.behind.lock().unwrap().clone();
        let caught = (behind.iter()).rev().find(|b| !b.1).map(|b| b.0);
        assert_eq!(caught, Some(0), "{behind:?}");
        let written: Vec<Live> = writers.into_iter().flat_map(|w| w.stop().0).collect();
        holds_written(&rt, &b, &written, what);
        stop(b);
        stop(a);
    }

    #[test]
    fn an_operator_spreads_a_collection_s_shards_onto_a_new_node_and_empties_a_draining_one_with_moves(
    ) {
        let network = InMemoryNetwork::new(0, Faults::default());
        let dirs: Vec<_> = (0..3).map(|_| tempfile::tempdir().unwrap()).collect();
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        // A, alone, holds each of the four Shards of a Collection.
        let a = open(dirs[0].path(), &network);
        let decl = json!({ "name": "notes", "shards": 4, "fields": { "title": { "text": {} } } });
        let decl = serde_json::from_value(decl).unwrap();
        rt.block_on(a.create_collection("default", decl)).unwrap();
        let c = a.catalog().collection(1, "notes").unwrap().clone();
        let ida = a.node_id();
        // A client writes to Shards 1 and 3 through A all along.
        let writers = [1, 3].map(|at| Writer::start(&a, (&c, at), (&format!("shard-{at}"), 0)));
        writers.iter().for_each(|w| w.wrote_at("before"));
        // Moves Shard `at` to `to`, and waits until every Node of `nodes` lists it there alone.
        let moved = |at: usize, to: &Arc<Coordinator>, nodes: &[&Arc<Coordinator>]| {
            let shard = c.shards[at].shard_id;
            rt.block_on(a.start_move(c.id, shard, to.node_id()))
                .unwrap();
            let only = BTreeSet::from([to.node_id()]);
            eventually(&format!("Shard {at} moves"), || {
                nodes.iter().all(|n| {
                    let catalog = n.catalog();
                    let s = &catalog.collections[0].shards[at];
                    s.moving.is_none() && s.placement == only
                })
            });
        };

        // B joins, and two of the Shards are spread onto it.
        let b = open(dirs[1].path(), &network);
        rt.block_on(b.join(ida.to_string())).unwrap();
        for at in [1, 3] {
            moved(at, &b, &[&a, &b]);
        }
        // C joins, and B is marked draining: no Move goes to it, and its Shards move to C;
        // then it holds none, and leaves the cluster.
        let third = open(dirs[2].path(), &network);
        rt.block_on(third.join(ida.to_string())).unwrap();
        let idb = b.node_id();
        rt.block_on(a.drain(idb, true)).unwrap();
        let refused = rt.block_on(a.start_move(c.id, c.shards[0].shard_id, idb));
        assert!(
            matches!(refused, Err(ApiError::MoveRefused(_))),
            "{refused:?}"
        );
        assert!(a.catalog().removable(idb).is_err());
        for at in [1, 3] {
            moved(at, &third, &[&a, &b, &third]);
        }
        assert_eq!(a.catalog().removable(idb), Ok(()));
        rt.block_on(a.remove(idb, false)).unwrap();
        let catalog = a.catalog();
        assert!(!catalog.nodes.contains_key(&idb));
        let placed: Vec<_> = (catalog.collections[0].shards.iter())
            .map(|s| s.placement.clone())
            .collect();
        let (on_a, on_c) = (BTreeSet::from([ida]), BTreeSet::from([third.node_id()]));
        assert_eq!(placed, [on_a.clone(), on_c.clone(), on_a, on_c]);

        // Every write acknowledged before, during and after the Moves reads through A and C,
        // and is the same write sent again.
        let written: Vec<Live> = writers.into_iter().flat_map(|w| w.stop().0).collect();
        for node in [&a, &third] {
            holds_written(&rt, node, &written, "spread, then drained");
        }
        eventually("B removes its Replicas", || b.replicas(c.id).is_empty());
        stop(b);
        stop(third);
        stop(a);
    }

    #[test]
    fn a_move_whose_source_leads_and_is_cut_at_its_hand_over_finishes_under_another_leader() {
        let network = InMemoryNetwork::new(0, Faults::default());
        let dirs: Vec<_> = (0..3).map(|_| tempfile::tempdir().unwrap()).collect();
        let fault = Arc::new(FaultFs::new(Arc::new(RealFs)));
        let tap = Arc::new(Tap::default());
        let fs: [Arc<dyn Fs>; 2] = [fault.clone(), Arc::new(RealFs)];
        let Moving {
            rt,
            a,
            b,
            c,
            pks,
            acked,
        } = moving(&dirs[..2], &network, fs, &tap, NEVER);
        // A third Node joins: three voters, so a Leader is elected without A.
        let third = open(dirs[2].path(), &network);
        rt.block_on(third.join(a.node_id().to_string())).unwrap();
        eventually("three voters", || {
            a.catalog().nodes.values().filter(|n| n.voter).count() == 3
        });
        let (ida, shard_id) = (a.node_id(), c.shards[0].shard_id);
        let (before, through) = held_by_a(&a, &c, &pks);
        let point = "hand_over.fenced";
        fault.arm_crash_point_at(point, fault.crash_point_hits(point) + 1);
        rt.block_on(a.start_move(c.id, shard_id, b.node_id()))
            .unwrap();
        eventually("A is cut at its hand-over", || fault.crashed());
        stop(a);
        // B or the third Node leads; the Move waits for its source.
        eventually("another Node leads", || {
            [&b, &third].iter().all(|n| {
                let leader = n.catalog.leader();
                leader.is_some_and(|l| l != ida)
            })
        });
        let catalog = b.catalog();
        let s = &catalog.collections[0].shards[0];
        assert!(s
            .moving
            .as_ref()
            .is_some_and(|m| m.step == MoveStep::CatchUp));
        let a = open_as(fault.recover(), dirs[0].path(), &network, NEVER);
        let checked = (&c, &pks[..], &acked[..]);
        let what = "A cut at its hand-over while it led";
        ended_on_b(&rt, [&a, &b], checked, (&before, through), what);
        stop(third);
        stop(b);
        stop(a);
    }

    /// The Move of Shard 0 of `c` that `node`'s Catalog lists.
    fn listed(node: &Coordinator) -> Option<Move> {
        node.catalog().collections[0].shards[0].moving.clone()
    }

    /// Checks that a Move of Shard 0 of `c` from A to B left nothing behind once abandoned, on
    /// both Nodes: A alone placed, the Primary Replica under `primary_term`, taking writes, its
    /// pin released and its copy let go; B holding nothing of the Shard.
    fn abandoned(
        rt: &tokio::runtime::Runtime,
        [a, b]: [&Arc<Coordinator>; 2],
        c: &Collection,
        (move_id, primary_term): (u64, u64),
        what: &str,
    ) {
        let (identity, ida) = (c.identity(0), a.node_id());
        let only_a = BTreeSet::from([ida]);
        eventually(what, || {
            [a, b].iter().all(|n| {
                let catalog = n.catalog();
                let s = &catalog.collections[0].shards[0];
                s.moving.is_none() && s.placement == only_a
            })
        });
        let catalog = a.catalog();
        let s = &catalog.collections[0].shards[0];
        assert_eq!(
            (s.primary_replica, s.primary_term, &s.in_sync),
            (Some(ida), primary_term, &only_a),
            "{what}"
        );
        let source = a.service.shard(identity).unwrap();
        let primary = ReplicaState {
            role: ReplicaRole::PrimaryReplica,
            primary_term,
        };
        assert_eq!(source.shard.replica(), primary, "{what}");
        assert!(source.shard.retention_pins().is_empty(), "{what}");
        let b_root = b.shard_root(c.id, s.shard_id);
        assert!(!lock(&a.exports).contains_key(&move_id), "{what}");
        eventually(what, || {
            b.service.shard(identity).is_err() && !b_root.exists() && lock(&b.bootstraps).is_empty()
        });
        // Through either Node, a write to the Shard is taken again.
        let notes = "/v1/tenants/default/collections/notes";
        let mut pk = (0..).map(|i| format!("after-{move_id}-{i}"));
        let pk = pk.find(|pk| c.shard_of(pk.as_bytes()) == 0).unwrap();
        for node in [a, b] {
            let (path, body) = (
                format!("{notes}/documents/{pk}"),
                json!({ "fields": { "title": pk } }),
            );
            let api = routers(node).0;
            let (status, body) = rt.block_on(call(&api, Some(DOCUMENT), ("PUT", &path), body));
            assert_eq!(status, StatusCode::OK, "{what}: {body}");
        }
        assert!(a.not_open().is_empty() && b.not_open().is_empty(), "{what}");
    }

    #[test]
    fn a_move_cancelled_before_its_hand_over_leaves_its_source_the_primary_replica_and_nothing_of_it_on_either_node(
    ) {
        let network = InMemoryNetwork::new(0, Faults::default());
        let dirs: Vec<_> = (0..3).map(|_| tempfile::tempdir().unwrap()).collect();
        let tap = Arc::new(Tap::default());
        // Each chunk B reads reaches it late: it is cancelled while it copies.
        tap.slow.store(300, Ordering::SeqCst);
        let fs: [Arc<dyn Fs>; 2] = [Arc::new(RealFs), Arc::new(RealFs)];
        let Moving {
            rt,
            a,
            b,
            c,
            pks,
            acked,
        } = moving(&dirs[..2], &network, fs, &tap, NEVER);
        let (identity, shard_id) = (c.identity(0), c.shards[0].shard_id);
        let term = c.shards[0].primary_term;
        let cancel = |node: &Arc<Coordinator>, key, move_id: u64| {
            let path = format!("/cluster/moves/{move_id}");
            rt.block_on(call(&routers(node).1, key, ("DELETE", &path), Value::Null))
        };

        // At its bootstrap, B part way through the copy: the call takes a management key; the
        // Move leaves the Catalog with B, and A is the Primary Replica under the same Primary
        // term, its log as it was, B's copy removed.
        let through = held_by_a(&a, &c, &pks).1;
        rt.block_on(a.start_move(c.id, shard_id, b.node_id()))
            .unwrap();
        let first = listed(&a).unwrap();
        let b_root = b.shard_root(c.id, shard_id);
        eventually("B copies", || !tap.reads.lock().unwrap().is_empty());
        assert!(importing(&RealFs, &b_root).unwrap());
        assert_eq!(cancel(&b, None, first.id).0, StatusCode::UNAUTHORIZED);
        assert_eq!(
            cancel(&b, Some(DOCUMENT), first.id).0,
            StatusCode::FORBIDDEN
        );
        let (status, listing) = cancel(&b, Some(MANAGEMENT), first.id);
        assert_eq!(status, StatusCode::OK, "{listing}");
        assert_eq!(
            listing["collections"][0]["shards"][0]["moving"],
            Value::Null
        );
        abandoned(
            &rt,
            [&a, &b],
            &c,
            (first.id, term),
            "cancelled at its bootstrap",
        );
        let (status, body) = cancel(&a, Some(MANAGEMENT), first.id);
        assert_eq!(status, StatusCode::NOT_FOUND, "{body}");
        let source = a.service.shard(identity).unwrap();
        let records = source.shard.ship_log(through + 1, u64::MAX).unwrap();
        let marked = |r: &LogRecord| matches!(r.body, RecordBody::PrimaryTermMarker { .. });
        assert!(!records.iter().any(marked));
        drop(source);

        // At its catch-up, to a third Node, once A handed over, its answer late: A is the
        // Primary Replica again under a Primary term two above the Shard's, past the one it
        // took, and the destination, which the Catalog no longer lists when the answer comes,
        // is never made the Primary Replica.
        tap.slow.store(0, Ordering::SeqCst);
        tap.hand_over_late.store(3_000, Ordering::SeqCst);
        let third = open_tapped(Arc::new(RealFs), dirs[2].path(), &network, &tap);
        rt.block_on(third.join(a.node_id().to_string())).unwrap();
        let (before, through) = held_by_a(&a, &c, &pks);
        rt.block_on(a.start_move(c.id, shard_id, third.node_id()))
            .unwrap();
        let second = listed(&a).unwrap();
        assert!(second.id > first.id);
        let fence = ReplicaState {
            role: ReplicaRole::SecondaryReplica,
            primary_term: term + 1,
        };
        eventually("A hands the Shard over", || {
            (a.service.shard(identity)).is_ok_and(|s| s.shard.replica() == fence)
        });
        let (status, listing) = cancel(&a, Some(MANAGEMENT), second.id);
        assert_eq!(status, StatusCode::OK, "{listing}");
        let waited = Instant::now();
        while waited.elapsed() < Duration::from_secs(5) {
            if let Ok(replica) = third.service.shard(identity) {
                assert_eq!(replica.shard.replica().role, ReplicaRole::SecondaryReplica);
            }
            std::thread::sleep(Duration::from_millis(10));
        }
        let what = "cancelled at its catch-up, handed over";
        abandoned(&rt, [&a, &third], &c, (second.id, term + 2), what);
        let source = a.service.shard(identity).unwrap();
        // Its Primary term marker is the first record past its log of before.
        let records = source.shard.ship_log(through + 1, u64::MAX).unwrap();
        let marker = RecordBody::PrimaryTermMarker {
            primary_term: term + 2,
        };
        assert_eq!(records[1].body, marker, "{what}");
        let wait = Duration::from_secs(5);
        for (op_id, mutations, appended) in &acked {
            let again =
                shard_ops::append(&source, term + 2, op_id.clone(), mutations.clone(), wait);
            let again = rt.block_on(again).unwrap();
            assert!(
                again.deduped && again.ack == appended.ack,
                "{what}: {op_id:?}"
            );
        }
        for (pk, was) in pks.iter().zip(&before) {
            let got = shard_ops::get(&source, pk.as_bytes()).unwrap();
            assert_eq!(&got, was, "{what}: {pk}");
        }
        drop(source);
        stop(third);
        stop(b);
        stop(a);
    }

    #[test]
    fn a_shard_moves_again_to_a_node_whose_move_of_it_was_cancelled_and_back_to_the_node_it_left_whatever_a_cut_removal_left_there(
    ) {
        let network = InMemoryNetwork::new(0, Faults::default());
        let dirs: Vec<_> = (0..2).map(|_| tempfile::tempdir().unwrap()).collect();
        let fault = Arc::new(FaultFs::new(Arc::new(RealFs)));
        let tap = Arc::new(Tap::default());
        // Each chunk B reads reaches it late: it is cancelled while it copies.
        tap.slow.store(300, Ordering::SeqCst);
        let fs: [Arc<dyn Fs>; 2] = [Arc::new(RealFs), fault.clone()];
        let Moving {
            rt,
            a,
            mut b,
            c,
            pks,
            acked,
        } = moving(&dirs, &network, fs, &tap, NEVER);
        let (identity, shard_id, idb) = (c.identity(0), c.shards[0].shard_id, b.node_id());
        let writer = Writer::start(&a, (&c, 0), ("live", 0));
        // The Collection as A's Catalog holds it now, and Shard 0 as `node` holds it.
        let now = |node: &Coordinator| {
            let c = a.catalog().collection(1, "notes").unwrap().clone();
            let (before, through) = held_by_a(node, &c, &pks);
            (c, before, through)
        };
        let checked = (&pks[..], &acked[..]);

        // Cancelled at its bootstrap, B part way through the copy, which B removes, then started
        // again to B: it finishes.
        rt.block_on(a.start_move(c.id, shard_id, b.node_id()))
            .unwrap();
        let first = listed(&a).unwrap();
        eventually("B copies", || !tap.reads.lock().unwrap().is_empty());
        rt.block_on(a.abort_move(first.id)).unwrap();
        let term = c.shards[0].primary_term;
        abandoned(
            &rt,
            [&a, &b],
            &c,
            (first.id, term),
            "cancelled at its bootstrap",
        );
        tap.slow.store(0, Ordering::SeqCst);
        let (c, before, through) = now(&a);
        rt.block_on(a.start_move(c.id, shard_id, idb)).unwrap();
        let what = "moved again to B";
        ended_on_b(
            &rt,
            [&a, &b],
            (&c, checked.0, checked.1),
            (&before, through),
            what,
        );

        // Moved back to A, which it left: it finishes. A source named that is not its Primary
        // Replica is refused (thoth-ng-5eyq.26.7); its Primary Replica, B, is the Move's as before.
        let (c, before, through) = now(&b);
        let wrong = a.start_move_from(c.id, shard_id, Some(a.node_id()), a.node_id());
        let refused = rt.block_on(wrong);
        assert!(
            matches!(&refused, Err(ApiError::MoveRefused(why)) if why.contains("Primary Replica")),
            "{refused:?}"
        );
        rt.block_on(a.start_move_from(c.id, shard_id, Some(b.node_id()), a.node_id()))
            .unwrap();
        let what = "moved back to A";
        ended_on_b(
            &rt,
            [&b, &a],
            (&c, checked.0, checked.1),
            (&before, through),
            what,
        );

        // Cancelled at its catch-up, B is cut as it removes its Replica, between its keyspaces
        // and its files; the Move started again to B meanwhile finishes once B restarts, its
        // copy made anew over what the cut left.
        tap.hand_over_held.store(true, Ordering::SeqCst);
        rt.block_on(a.start_move(c.id, shard_id, idb)).unwrap();
        let third = listed(&a).unwrap();
        eventually("B catches up", || {
            phase(&a, &c, 0) == "catch_up" && b.service.shard(identity).is_ok()
        });
        let point = "retire.keyspaces_removed";
        fault.arm_crash_point_at(point, fault.crash_point_hits(point) + 1);
        rt.block_on(a.abort_move(third.id)).unwrap();
        eventually("B is cut", || fault.crashed());
        stop(b);
        tap.hand_over_held.store(false, Ordering::SeqCst);
        let (c, before, through) = now(&a);
        rt.block_on(a.start_move(c.id, shard_id, idb)).unwrap();
        b = open_tapped(fault.recover(), dirs[1].path(), &network, &tap);
        let what = "moved again to B, cut as it removed its Replica";
        ended_on_b(
            &rt,
            [&a, &b],
            (&c, checked.0, checked.1),
            (&before, through),
            what,
        );
        let (written, _) = writer.stop();
        holds_written(&rt, &b, &written, what);
        stop(b);
        stop(a);
    }

    #[test]
    fn a_collection_dropped_while_its_shard_moves_withdraws_every_file_its_source_offered_for_the_copy(
    ) {
        let network = InMemoryNetwork::new(0, Faults::default());
        let dirs: Vec<_> = (0..2).map(|_| tempfile::tempdir().unwrap()).collect();
        let tap = Arc::new(Tap::default());
        let fs: [Arc<dyn Fs>; 2] = [Arc::new(RealFs), Arc::new(RealFs)];
        let Moving { rt, a, b, c, .. } = moving(&dirs, &network, fs, &tap, NEVER);
        // B's copy is held once A answered its export: the Move stays at its bootstrap.
        rt.block_on(a.start_move(c.id, c.shards[0].shard_id, b.node_id()))
            .unwrap();
        eventually("A answers the export", || {
            tap.exported.lock().unwrap().is_some()
        });
        tap.held.store(true, Ordering::SeqCst);
        let exported = tap.exported.lock().unwrap().clone().unwrap();
        let source = a.catalog().nodes[&a.node_id()]
            .addr
            .cluster
            .clone()
            .unwrap();
        let transport = network.keyed(Some(blake3::hash(b"cluster-key")));
        let transport = transport.transport("a-reader");
        let copies = tempfile::tempdir().unwrap();
        let fs: Arc<dyn Fs> = Arc::new(RealFs);
        let fetch = |f: &Offered| {
            let to = copies.path().join("copy");
            let hash = (&f.hash, f.len);
            let fetched = file_copy::fetch(&fs, &*transport, &source, &f.name, hash, &to);
            rt.block_on(fetched)
        };
        fetch(&exported.files[0]).unwrap();

        // Dropped: once it has left the Catalog, A offers none of the copy's files, and a fetch
        // of one is refused as a name not offered.
        let (api, notes) = (routers(&a).0, "/v1/tenants/default/collections/notes");
        let dropped = call(&api, Some(MANAGEMENT), ("DELETE", notes), Value::Null);
        assert_eq!(rt.block_on(dropped).0, StatusCode::ACCEPTED);
        drop(api);
        eventually("the Collection leaves the Catalog", || {
            [&a, &b].iter().all(|n| n.catalog().collections.is_empty())
        });
        for f in &exported.files {
            match fetch(f) {
                Err(CopyError::Refused(why)) => {
                    assert!(why.contains("no file is offered"), "{why}")
                }
                fetched => panic!("{}: {fetched:?}", f.name),
            }
        }
        stop(b);
        stop(a);
    }

    #[test]
    fn a_move_whose_destination_is_lost_after_its_promotion_is_abandoned_once_it_stalls_and_the_destination_removes_its_copy_at_its_return(
    ) {
        let network = InMemoryNetwork::new(0, Faults::default());
        let dirs: Vec<_> = (0..2).map(|_| tempfile::tempdir().unwrap()).collect();
        let fault = Arc::new(FaultFs::new(Arc::new(RealFs)));
        let tap = Arc::new(Tap::default());
        let fs: [Arc<dyn Fs>; 2] = [Arc::new(RealFs), fault.clone()];
        let Moving {
            rt,
            a,
            b,
            c,
            pks,
            acked,
        } = moving(&dirs, &network, fs, &tap, NEVER);
        let (identity, shard_id, term) = (
            c.identity(0),
            c.shards[0].shard_id,
            c.shards[0].primary_term,
        );
        let (before, through) = held_by_a(&a, &c, &pks);
        // B is cut once its Replica is the Primary Replica under the next Primary term, before
        // the Catalog records it, and stays down: A was handed over and fenced under that term.
        let point = "hand_over.promoted";
        fault.arm_crash_point_at(point, fault.crash_point_hits(point) + 1);
        rt.block_on(a.start_move(c.id, shard_id, b.node_id()))
            .unwrap();
        let m = listed(&a).unwrap();
        eventually("B is cut", || fault.crashed());
        stop(b);
        let fence = ReplicaState {
            role: ReplicaRole::SecondaryReplica,
            primary_term: term + 1,
        };
        assert_eq!(a.service.shard(identity).unwrap().shard.replica(), fence);
        // A, the Leader, restarts abandoning a Move that makes no progress for 2 s, a clock it
        // starts afresh, as a new Leader does.
        stop(a);
        let a = open_as(
            Arc::new(RealFs),
            dirs[0].path(),
            &network,
            Duration::from_secs(2),
        );

        // Abandoned by A, the Primary Replica again under a Primary term two above, which its
        // marker opens past its log of before; it holds the Shard as it did.
        let only_a = BTreeSet::from([a.node_id()]);
        eventually("the Move is abandoned", || {
            let catalog = a.catalog();
            let s = &catalog.collections[0].shards[0];
            s.moving.is_none() && s.placement == only_a
        });
        let source = a.service.shard(identity).unwrap();
        let held = (&pks[..], &before[..], through);
        let what = "abandoned once stalled";
        // Its reconcile makes it the Primary Replica, then releases the pin.
        eventually(what, || source.shard.retention_pins().is_empty());
        holds_the_shard(&rt, &source, term + 2, held, &acked, what);
        drop(source);
        assert!(!lock(&a.exports).contains_key(&m.id), "{what}");

        // B returns: its reconcile removes the Replica it had promoted, which no Catalog named,
        // and nothing of the Move is left on either Node.
        let b = open_tapped(fault.recover(), dirs[1].path(), &network, &tap);
        abandoned(&rt, [&a, &b], &c, (m.id, term + 2), what);
        stop(b);
        stop(a);
    }

    /// Starts a Move of Shard 0 of `c` from A to B, its hand-over held so that it stays at its
    /// catch-up, and returns it once B holds its Replica.
    fn at_catch_up(
        rt: &tokio::runtime::Runtime,
        [a, b]: [&Arc<Coordinator>; 2],
        c: &Collection,
        tap: &Tap,
    ) -> Move {
        tap.hand_over_held.store(true, Ordering::SeqCst);
        rt.block_on(a.start_move(c.id, c.shards[0].shard_id, b.node_id()))
            .unwrap();
        let m = listed(a).unwrap();
        eventually("B catches up", || {
            phase(a, c, 0) == "catch_up" && b.service.shard(c.identity(0)).is_ok()
        });
        m
    }

    /// Checks, for four times `stall`, that B's Catalog lists Move `m` of Shard 0 of `c` at
    /// `step`, and that B holds its Replica at the catch-up and none at the bootstrap.
    fn kept(
        b: &Coordinator,
        c: &Collection,
        (m, step): (&Move, MoveStep),
        stall: Duration,
        what: &str,
    ) {
        let since = Instant::now();
        while since.elapsed() < stall * 4 {
            let listed = listed(b).filter(|l| l.id == m.id).map(|l| l.step);
            assert_eq!(listed, Some(step), "{what}");
            let held = b.service.shard(c.identity(0)).is_ok();
            assert_eq!(held, step == MoveStep::CatchUp, "{what}");
            std::thread::sleep(Duration::from_millis(50));
        }
    }

    /// Shard 0's Move as `node`'s Placement listing gives it.
    fn in_listing(rt: &tokio::runtime::Runtime, node: &Arc<Coordinator>) -> Value {
        let path = ("GET", "/cluster/placement");
        let listing = rt.block_on(call(&routers(node).1, None, path, Value::Null));
        listing.1["collections"][0]["shards"][0]["moving"].clone()
    }

    /// Whether `listed`, a Move as the Placement listing gives it, waits naming both `releases`.
    fn waits_naming(listed: &Value, releases: [&str; 2]) -> bool {
        let waiting = listed["waiting"].as_str().unwrap_or_default();
        (releases.iter()).all(|r| waiting.contains(&format!("release {r}")))
    }

    #[test]
    fn a_move_at_its_catch_up_whose_source_is_down_past_the_stall_timeout_keeps_its_destination_s_copy(
    ) {
        let network = InMemoryNetwork::new(0, Faults::default());
        let dirs: Vec<_> = (0..3).map(|_| tempfile::tempdir().unwrap()).collect();
        let tap = Arc::new(Tap::default());
        let fs: [Arc<dyn Fs>; 2] = [Arc::new(RealFs), Arc::new(RealFs)];
        let stall = Duration::from_secs(1);
        let Moving { rt, a, b, c, .. } = moving(&dirs[..2], &network, fs, &tap, stall);
        // A third Node joins, abandoning a stalled Move as B does: three voters, so a Leader is
        // elected without A.
        let third = open_as(Arc::new(RealFs), dirs[2].path(), &network, stall);
        rt.block_on(third.join(a.node_id().to_string())).unwrap();
        eventually("three voters", || {
            a.catalog().nodes.values().filter(|n| n.voter).count() == 3
        });
        let m = at_catch_up(&rt, [&a, &b], &c, &tap);
        // A, the source, goes down: B or the third Node leads and counts it down, and B keeps
        // its copy.
        let ida = a.node_id();
        stop(a);
        eventually("another Node leads", || {
            [&b, &third].iter().all(|n| {
                let leader = n.catalog.leader();
                leader.is_some_and(|l| l != ida)
            })
        });
        kept(&b, &c, (&m, MoveStep::CatchUp), stall, "its source down");
        stop(third);
        stop(b);
    }

    #[test]
    fn a_move_at_its_catch_up_whose_source_is_lost_for_good_keeps_its_destination_s_copy_once_the_destination_is_recovered(
    ) {
        let network = InMemoryNetwork::new(0, Faults::default());
        let dirs: Vec<_> = (0..2).map(|_| tempfile::tempdir().unwrap()).collect();
        let tap = Arc::new(Tap::default());
        let fs: [Arc<dyn Fs>; 2] = [Arc::new(RealFs), Arc::new(RealFs)];
        let stall = Duration::from_secs(1);
        let Moving { rt, a, b, c, .. } = moving(&dirs, &network, fs, &tap, stall);
        let m = at_catch_up(&rt, [&a, &b], &c, &tap);
        // A, the source and the only voter, is lost for good: B, recovered the only voter, leads
        // a cluster A has left, and keeps its copy.
        let ida = a.node_id();
        let address = a.catalog().nodes[&ida].addr.cluster.clone().unwrap();
        stop(a);
        network.stop(&address);
        let lost = BTreeSet::from([ida]);
        eventually("B is recovered", || {
            rt.block_on(b.recover(lost.clone(), true)).is_ok()
        });
        eventually("B leads", || b.catalog.leader() == Some(b.node_id()));
        assert!(!b.catalog().nodes.contains_key(&ida));
        kept(
            &b,
            &c,
            (&m, MoveStep::CatchUp),
            stall,
            "its source lost for good",
        );
        stop(b);
    }

    #[test]
    fn a_move_whose_destination_waits_to_lead_past_the_stall_timeout_while_its_source_takes_no_writes_is_kept_and_hands_over_once_it_can(
    ) {
        let network = InMemoryNetwork::new(0, Faults::default());
        let dirs: Vec<_> = (0..2).map(|_| tempfile::tempdir().unwrap()).collect();
        let tap = Arc::new(Tap::default());
        let fs: [Arc<dyn Fs>; 2] = [Arc::new(RealFs), Arc::new(RealFs)];
        let Moving { rt, a, b, c, .. } = moving(&dirs, &network, fs, &tap, NEVER);
        // A, the Leader, restarts abandoning a Move that makes no progress for 5 s, and taking a
        // second Collection. The stall clock runs from the Move's start, before B has claimed
        // it, and the test can raise B's progress only from then on: a loaded B claims it past
        // 1 s (thoth-ng-yyyx.139).
        let stall = Duration::from_secs(5);
        stop(a);
        let mut config = config(dirs[0].path());
        config.server.move_stall_timeout = stall;
        config.server.max_collections_per_tenant = 2;
        let a = Coordinator::open_on(Arc::new(RealFs), &config, Arc::clone(&network)).unwrap();
        eventually("A leads", || a.catalog.leader() == Some(a.node_id()));
        // B builds nothing while the test holds its Engine's index-build pool, which a Shard of
        // another Collection, placed on B, the Node holding the fewest Replicas, lends.
        let other = json!({ "name": "other", "shards": 1, "fields": {} });
        let other = serde_json::from_value(other).unwrap();
        rt.block_on(a.create_collection("default", other)).unwrap();
        let other = a.catalog().collection(1, "other").unwrap().identity(0);
        eventually("B opens its Shard of `other`", || {
            b.service.shard(other).is_ok()
        });
        let pool = b.service.shard(other).unwrap().shard.index_build_pool();
        let all = Pool::IndexBuild.budget_bytes(&b.engine_config);
        let mut builds = None;
        eventually("the test holds B's index-build pool", || {
            builds = pool.try_reserve(all);
            builds.is_some()
        });

        // B's copy waits, the test raising its progress meanwhile, while a definition is added:
        // A exported the Shard before it builds it, and the Catalog activates it, A alone in
        // the In-sync set, before B opens its Replica, where it stays building.
        tap.reads_gated.store(true, Ordering::SeqCst);
        rt.block_on(a.start_move(c.id, c.shards[0].shard_id, b.node_id()))
            .unwrap();
        let m = listed(&a).unwrap();
        let raising = Arc::new(AtomicBool::new(true));
        let done = Arc::new(AtomicBool::new(false));
        let raiser = {
            let (b, id) = (Arc::clone(&b), m.id);
            let (raising, done) = (Arc::clone(&raising), Arc::clone(&done));
            std::thread::spawn(move || {
                while !done.load(Ordering::SeqCst) {
                    if raising.load(Ordering::SeqCst) {
                        b.progressed(id);
                    }
                    std::thread::sleep(Duration::from_millis(50));
                }
            })
        };
        eventually("A answers B's export", || {
            tap.exported.lock().unwrap().is_some()
        });
        // The Move as the Placement listing of `node` gives it.
        let in_listing = |node: &Arc<Coordinator>| {
            let path = ("GET", "/cluster/placement");
            let listing = rt.block_on(call(&routers(node).1, None, path, Value::Null));
            listing.1["collections"][0]["shards"][0]["moving"].clone()
        };
        // B copies: no Node lists it waiting.
        for node in [&a, &b] {
            let listed = in_listing(node);
            assert_eq!(listed["step"], "bootstrap", "{listed}");
            assert_eq!(listed.get("waiting"), None, "{listed}");
        }
        let filter = json!({ "put_fields": { "title": { "text": {}, "filter": true } } });
        let filter = serde_json::from_value(filter).unwrap();
        rt.block_on(a.alter_collection("default", "notes", filter))
            .unwrap();
        let notes = || a.catalog().collection(1, "notes").unwrap().clone();
        eventually("the Catalog activates the definition", || {
            notes().active.len() == 2
        });
        tap.reads_gated.store(false, Ordering::SeqCst);
        eventually("B opens its Replica", || {
            b.service.shard(c.identity(0)).is_ok()
        });
        let replica = b.service.shard(c.identity(0)).unwrap();
        let why = cannot_lead(&notes(), &replica).unwrap();
        drop(replica);
        raising.store(false, Ordering::SeqCst);

        // B, caught up, waits to lead for four times the stall timeout, A taking no write: the
        // Move is kept, and the Placement listing of either Node says why it waits, as B
        // answers it.
        kept(
            &b,
            &c,
            (&m, MoveStep::CatchUp),
            stall,
            "its destination waiting to lead",
        );
        for node in [&a, &b] {
            let listed = in_listing(node);
            assert_eq!(listed["step"], "catch_up", "{listed}");
            assert_eq!(listed["waiting"], json!(why), "{listed}");
        }
        // Once B builds the definition, it hands over: B alone holds the Shard. The test raises
        // B's progress again, so that a step of the hand-over slower than the stall timeout on a
        // loaded host is not abandoned.
        raising.store(true, Ordering::SeqCst);
        drop(builds);
        let only_b = BTreeSet::from([b.node_id()]);
        eventually("B holds the Shard alone", || {
            [&a, &b].iter().all(|n| {
                let catalog = n.catalog();
                let s = &catalog.collections[0].shards[0];
                (s.moving.is_none() && s.placement == only_b)
                    && s.primary_replica == Some(b.node_id())
            })
        });
        assert_eq!(in_listing(&a), Value::Null);
        done.store(true, Ordering::SeqCst);
        raiser.join().unwrap();
        drop(pool);
        stop(b);
        stop(a);
    }

    /// Has the Catalog record Node `node` of `nodes` running `release`, as its start on it does:
    /// a member's join at its addresses, asked of the first, one membership change; returns once
    /// both hold it.
    fn record_release(
        rt: &tokio::runtime::Runtime,
        network: &Arc<InMemoryNetwork>,
        nodes: [&Coordinator; 2],
        node: Uuid,
        release: &str,
    ) {
        let catalog = nodes[0].catalog();
        let mut addr = catalog.nodes[&node].addr.clone();
        addr.release = Some(release.into());
        let join = crate::raft::Join {
            id: node.as_u128(),
            addr,
            add: true,
            forwarded: false,
        };
        let key = Some(blake3::hash(b"cluster-key"));
        let transport = network.keyed(key).transport("the-test");
        let to = catalog.nodes[&nodes[0].node_id()].addr.cluster.clone();
        let answer = rt.block_on(crate::raft::ask(&*transport, &to.unwrap(), &join));
        assert_eq!(answer, crate::raft::JoinAnswer::Member);
        eventually("both Nodes record the release", || {
            let at = |n: &&Coordinator| n.catalog().nodes[&node].addr.release.clone();
            nodes.iter().all(|n| at(n).as_deref() == Some(release))
        });
    }

    /// The release a Node restarted on another one runs in these tests.
    const LATER: &str = "99.0.0";

    /// A Node over `dir` on `network`, as [`open`] opens it, running `release`.
    fn open_running(dir: &Path, network: &Arc<InMemoryNetwork>, release: &str) -> Arc<Coordinator> {
        let mut config = config(dir);
        config.server.release = Some(release.into());
        Coordinator::open_on(Arc::new(RealFs), &config, Arc::clone(network)).unwrap()
    }

    /// Raises B's progress for Move `move_id` every 50 ms while `raising` is set, until `done` is:
    /// so that a step slower than a short stall timeout on a loaded host is not abandoned.
    fn raise(
        b: &Arc<Coordinator>,
        move_id: impl Fn(&Coordinator) -> Option<u64> + Send + 'static,
        [raising, done]: [&Arc<AtomicBool>; 2],
    ) -> std::thread::JoinHandle<()> {
        let b = Arc::clone(b);
        let (raising, done) = (Arc::clone(raising), Arc::clone(done));
        std::thread::spawn(move || {
            while !done.load(Ordering::SeqCst) {
                if let Some(id) = move_id(&b).filter(|_| raising.load(Ordering::SeqCst)) {
                    b.progressed(id);
                }
                std::thread::sleep(Duration::from_millis(50));
            }
        })
    }

    /// Whether `node`'s Catalog has B alone hold Shard 0 of the first Collection, its Primary
    /// Replica.
    fn moved_to_b(node: &Coordinator, b: &Coordinator) -> bool {
        let catalog = node.catalog();
        let s = &catalog.collections[0].shards[0];
        let only_b = BTreeSet::from([b.node_id()]);
        (s.moving.is_none() && s.placement == only_b) && s.primary_replica == Some(b.node_id())
    }

    #[test]
    fn a_move_whose_destination_restarts_on_another_release_waits_where_it_is_its_source_taking_writes_and_goes_on_once_the_releases_match_or_are_allowed(
    ) {
        // At its bootstrap, going on once A restarts on B's release too; at its catch-up, once
        // the Catalog allows Moves between the two.
        for (step, allowed) in [(MoveStep::Bootstrap, false), (MoveStep::CatchUp, true)] {
            let network = InMemoryNetwork::new(0, Faults::default());
            let dirs: Vec<_> = (0..2).map(|_| tempfile::tempdir().unwrap()).collect();
            let tap = Arc::new(Tap::default());
            let fs: [Arc<dyn Fs>; 2] = [Arc::new(RealFs), Arc::new(RealFs)];
            let Moving {
                rt, a, b, c, pks, ..
            } = moving(&dirs, &network, fs, &tap, NEVER);
            let identity = c.identity(0);
            // The Move under way: B's export lost, or B caught up and its hand-over lost.
            let m = match step {
                MoveStep::Bootstrap => {
                    tap.held.store(true, Ordering::SeqCst);
                    rt.block_on(a.start_move(c.id, c.shards[0].shard_id, b.node_id()))
                        .unwrap();
                    listed(&a).unwrap()
                }
                _ => at_catch_up(&rt, [&a, &b], &c, &tap),
            };
            // B restarts on a later release, which its start has the Catalog record; then A, the
            // Leader, restarts abandoning a Move that makes no progress for 2 s. The test raises
            // B's progress until A refuses B, so that B's attempts while its calls are lost are
            // not taken for a stall.
            stop(b);
            *tap.release.lock().unwrap() = Some(LATER.into());
            let b = open_tapped(Arc::new(RealFs), dirs[1].path(), &network, &tap);
            let stall = Duration::from_secs(2);
            stop(a);
            let a = open_as(Arc::new(RealFs), dirs[0].path(), &network, stall);
            eventually("A leads", || a.catalog.leader() == Some(a.node_id()));
            eventually("both Nodes record B at its release", || {
                let at =
                    |n: &Arc<Coordinator>| n.catalog().nodes[&b.node_id()].addr.release.clone();
                [&a, &b].iter().all(|n| at(n).as_deref() == Some(LATER))
            });
            let (raising, done) = (
                Arc::new(AtomicBool::new(true)),
                Arc::new(AtomicBool::new(false)),
            );
            let id = m.id;
            let raiser = raise(&b, move |_| Some(id), [&raising, &done]);
            tap.held.store(false, Ordering::SeqCst);
            tap.hand_over_held.store(false, Ordering::SeqCst);
            let releases = [RELEASE, LATER];
            eventually("B says why it waits", || {
                waits_naming(&in_listing(&rt, &b), releases)
            });
            raising.store(false, Ordering::SeqCst);

            // A, not fenced, takes the Shard's writes meanwhile, one through B too.
            let host = a.service.shard(identity).unwrap();
            let term = a.catalog().collections[0].shards[0].primary_term;
            assert!(!crate::coordinator::fenced(&host, term));
            drop(host);
            let put = json!({ "documents": [{ "pk": pks[0], "fields": { "title": "waiting" } }] });
            let put = put.to_string();
            rt.block_on(b.put_documents(("default", "notes"), None, put.as_bytes()))
                .unwrap();

            // A refuses to export, to ship its log and to hand over: the Move waits where it is
            // past four times the stall timeout, B copying nothing, or appending none of that
            // write; and the Placement listing of either Node says why, naming both releases.
            kept(&b, &c, (&m, step), stall, "its Nodes' releases differing");
            for node in [&a, &b] {
                let listed = in_listing(&rt, node);
                assert_eq!(listed["step"], json!(step), "{listed}");
                assert!(waits_naming(&listed, releases), "{listed}");
            }
            match step {
                MoveStep::Bootstrap => {
                    assert!(tap.exported.lock().unwrap().is_none());
                    // A part of the copy, asked directly, is refused alike.
                    let key = Some(blake3::hash(b"cluster-key"));
                    let to = a.catalog().nodes[&a.node_id()].addr.cluster.clone();
                    let transport = network.keyed(key).transport("the-test");
                    let client = ShardClient::new(transport, &to.unwrap());
                    let part = ExportPart::Entries {
                        directory: Directory::ALL[0],
                        after: None,
                    };
                    let refused = rt.block_on(client.export_part(identity, (m.id, 0), part));
                    let named = |why: &str| why.contains(&format!("release {LATER}"));
                    let refused_so =
                        matches!(&refused, Err(ApiError::MoveRefused(why)) if named(why));
                    assert!(refused_so, "{refused:?}");
                }
                _ => assert!(b.seq_held(identity) < a.seq_held(identity)),
            }

            // Once A runs B's release too, restarted on it, or the Catalog allows Moves between
            // the two, proposed through B, which does not lead, the Move goes on by itself: B
            // alone holds the Shard, the write made meanwhile included. The test raises B's
            // progress again, so that a step slower than 2 s on a loaded host is not abandoned.
            raising.store(true, Ordering::SeqCst);
            let a = match allowed {
                true => {
                    let pair = [RELEASE.into(), LATER.into()];
                    b.catalog.allow_moves_between(pair).unwrap();
                    a
                }
                false => {
                    stop(a);
                    open_running(dirs[0].path(), &network, LATER)
                }
            };
            eventually("B holds the Shard alone", || {
                [&a, &b].iter().all(|n| moved_to_b(n, &b))
            });
            let path = format!("/v1/tenants/default/collections/notes/documents/{}", pks[0]);
            let api = routers(&b).0;
            let get = call(&api, Some(DOCUMENT), ("GET", &path), Value::Null);
            let (status, got) = rt.block_on(get);
            drop(api);
            assert_eq!(status, StatusCode::OK, "{got}");
            assert_eq!(got["fields"]["title"], "waiting", "{got}");
            assert_eq!(a.catalog().moves_between.len(), usize::from(allowed));
            done.store(true, Ordering::SeqCst);
            raiser.join().unwrap();
            stop(b);
            stop(a);
        }
    }

    #[test]
    fn a_move_waits_while_the_catalog_records_its_source_or_its_destination_at_another_release_than_it_runs_and_goes_on_once_the_leader_records_it(
    ) {
        for stale_source in [true, false] {
            let network = InMemoryNetwork::new(0, Faults::default());
            let dirs: Vec<_> = (0..2).map(|_| tempfile::tempdir().unwrap()).collect();
            let tap = Arc::new(Tap::default());
            let fs: [Arc<dyn Fs>; 2] = [Arc::new(RealFs), Arc::new(RealFs)];
            let Moving {
                rt, a, b, c, pks, ..
            } = moving(&dirs, &network, fs, &tap, NEVER);
            let identity = c.identity(0);
            // A, the Leader, restarts abandoning a Move that makes no progress for 5 s: on a
            // loaded machine B was seen to make none for 2.5 s before its copy began, and the
            // Move, abandoned at 2 s, never reached its catch-up (thoth-ng-5eyq.65).
            let stall = Duration::from_secs(5);
            stop(a);
            let a = open_as(Arc::new(RealFs), dirs[0].path(), &network, stall);
            eventually("A leads", || a.catalog.leader() == Some(a.node_id()));
            // B copies and catches up, its hand-over held, the test raising its progress; then
            // the Catalog allows Moves between this release and a later one, so that the two
            // Nodes' records never refuse the Move, and records one of them at the later
            // release, which it does not run: stale, as after a restart the Leader has not
            // recorded yet.
            let (raising, done) = (
                Arc::new(AtomicBool::new(true)),
                Arc::new(AtomicBool::new(false)),
            );
            let raiser = raise(&b, |b| listed(b).map(|m| m.id), [&raising, &done]);
            let m = at_catch_up(&rt, [&a, &b], &c, &tap);
            b.catalog
                .allow_moves_between([RELEASE.into(), LATER.into()])
                .unwrap();
            let stale = [b.node_id(), a.node_id()][usize::from(stale_source)];
            record_release(&rt, &network, [&a, &b], stale, LATER);
            tap.hand_over_held.store(false, Ordering::SeqCst);
            let releases = [RELEASE, LATER];
            eventually("B says why it waits", || {
                waits_naming(&in_listing(&rt, &b), releases)
            });
            raising.store(false, Ordering::SeqCst);

            // The stale Node refuses to ship its log and to hand over, or does not ask: the Move
            // waits at its catch-up past four times the stall timeout, B appending none of a
            // write A takes meanwhile, and the Placement listing of either Node names that
            // Node, the release it runs and the one the Catalog records.
            let put = json!({ "documents": [{ "pk": pks[0], "fields": { "title": "waiting" } }] });
            let put = put.to_string();
            rt.block_on(b.put_documents(("default", "notes"), None, put.as_bytes()))
                .unwrap();
            kept(&b, &c, (&m, MoveStep::CatchUp), stall, "a stale release");
            for node in [&a, &b] {
                let listed = in_listing(&rt, node);
                let waiting = listed["waiting"].as_str().unwrap_or_default();
                let named = format!("Node {stale} runs release {RELEASE}");
                assert!(waiting.contains(&named), "{listed}");
                assert!(waits_naming(&listed, releases), "{listed}");
            }
            assert!(b.seq_held(identity) < a.seq_held(identity));

            // Once the Leader records the release it runs, the Move hands over by itself.
            raising.store(true, Ordering::SeqCst);
            record_release(&rt, &network, [&a, &b], stale, RELEASE);
            eventually("B holds the Shard alone", || {
                [&a, &b].iter().all(|n| moved_to_b(n, &b))
            });
            done.store(true, Ordering::SeqCst);
            raiser.join().unwrap();
            stop(b);
            stop(a);
        }
    }

    #[test]
    fn a_move_whose_hand_over_with_an_empty_tail_outlasts_the_stall_timeout_in_steps_shorter_than_it_is_handed_over(
    ) {
        let network = InMemoryNetwork::new(0, Faults::default());
        let dirs: Vec<_> = (0..2).map(|_| tempfile::tempdir().unwrap()).collect();
        let tap = Arc::new(Tap::default());
        let fs: [Arc<dyn Fs>; 2] = [Arc::new(RealFs), Arc::new(RealFs)];
        let Moving { rt, a, b, c, .. } = moving(&dirs, &network, fs, &tap, NEVER);
        // A, the Leader, restarts abandoning a Move that makes no progress for 5 s.
        let stall = Duration::from_secs(5);
        stop(a);
        let a = open_as(Arc::new(RealFs), dirs[0].path(), &network, stall);
        eventually("A leads", || a.catalog.leader() == Some(a.node_id()));
        // B copies and catches up, its hand-over held, the test raising its progress until B
        // asks for the hand-over.
        tap.hand_over_held.store(true, Ordering::SeqCst);
        rt.block_on(a.start_move(c.id, c.shards[0].shard_id, b.node_id()))
            .unwrap();
        let m = listed(&a).unwrap();
        let raiser = {
            let (b, tap) = (Arc::clone(&b), Arc::clone(&tap));
            std::thread::spawn(move || {
                while tap.handing_over.get().is_none() {
                    b.progressed(m.id);
                    std::thread::sleep(Duration::from_millis(50));
                }
            })
        };
        let identity = c.identity(0);
        eventually("B holds A's log whole: the tail is empty", || {
            phase(&a, &c, 0) == "catch_up" && b.seq_held(identity) == a.seq_held(identity)
        });

        // A answers the hand-over 3 s late; then B's promotion waits 3 s on a reconcile. Each
        // step is shorter than the stall timeout, the hand-over longer. Each step's margin, 2 s,
        // takes the fence, the promotion's Catalog write and the Leader's look at the progress,
        // which a loaded machine slows past the 0.6 s of a 1.4 s step against 2 s
        // (thoth-ng-yyyx.139).
        let step = stall * 6 / 10;
        tap.hand_over_late
            .store(step.as_millis() as u64, Ordering::SeqCst);
        let reconcile = lock(&b.changes);
        tap.hand_over_held.store(false, Ordering::SeqCst);
        eventually("B asks A to hand over", || tap.handing_over.get().is_some());
        let asked = *tap.handing_over.get().unwrap();
        std::thread::sleep((asked + step * 2).saturating_duration_since(Instant::now()));
        drop(reconcile);
        raiser.join().unwrap();

        // Handed over, not abandoned: B alone holds the Shard.
        eventually("the Move ends", || listed(&a).is_none());
        let catalog = a.catalog();
        let s = &catalog.collections[0].shards[0];
        let only_b = BTreeSet::from([b.node_id()]);
        assert_eq!(s.placement, only_b, "the Move was abandoned: {s:?}");
        assert_eq!(s.primary_replica, Some(b.node_id()));
        assert_eq!(s.primary_term, c.shards[0].primary_term + 1);
        stop(b);
        stop(a);
    }

    /// `POST /cluster/moves/{move_id}/promote` through `node`'s admin listener, sending `key`,
    /// confirmed.
    fn promote(
        rt: &tokio::runtime::Runtime,
        node: &Arc<Coordinator>,
        key: Option<&str>,
        move_id: u64,
    ) -> (StatusCode, Value) {
        let path = format!("/cluster/moves/{move_id}/promote");
        let body = json!({ "confirm": true });
        rt.block_on(call(&routers(node).1, key, ("POST", &path), body))
    }

    /// [`promote`] with no body: what the promotion would keep, or its refusal.
    fn ask_promote(
        rt: &tokio::runtime::Runtime,
        node: &Arc<Coordinator>,
        key: Option<&str>,
        move_id: u64,
    ) -> (StatusCode, Value) {
        let path = format!("/cluster/moves/{move_id}/promote");
        rt.block_on(call(&routers(node).1, key, ("POST", &path), Value::Null))
    }

    /// A process at a Node's cluster address that answers every op as the Node `node`.
    fn answering_as(node: Uuid) -> Handler {
        let mut answer = Vec::new();
        let progress = ShardResponse::MoveProgress {
            progress: 0,
            held: None,
            appended_at_ms: None,
            node: Some(node),
            waiting: None,
        };
        ciborium::into_writer(&Ok::<_, ApiError>(progress), &mut answer).unwrap();
        Arc::new(move |_| Box::pin(std::future::ready(answer.clone())))
    }

    /// [`moving`], and a third Node joined: three voters, so that a Leader is elected without A.
    fn moving_with_a_third(
        dirs: &[tempfile::TempDir],
        network: &Arc<InMemoryNetwork>,
        fs: [Arc<dyn Fs>; 2],
        tap: &Arc<Tap>,
    ) -> (Moving, Arc<Coordinator>) {
        let moving = moving(&dirs[..2], network, fs, tap, NEVER);
        let third = open_as(Arc::new(RealFs), dirs[2].path(), network, NEVER);
        let a = &moving.a;
        moving
            .rt
            .block_on(third.join(a.node_id().to_string()))
            .unwrap();
        // The Catalog counts them at the joint membership, which A alone ends.
        eventually("three voters", || {
            let voters = a.catalog().nodes.values().filter(|n| n.voter).count();
            voters == 3 && [&moving.b, &third].iter().all(|n| !n.catalog.joint())
        });
        (moving, third)
    }

    /// Stops A, and with it every connection to its address, and waits until another of `nodes`
    /// leads, which counts A down; A's address.
    fn cut_off(
        a: Arc<Coordinator>,
        network: &InMemoryNetwork,
        nodes: [&Arc<Coordinator>; 2],
    ) -> String {
        let ida = a.node_id();
        let address = a.catalog().nodes[&ida].addr.cluster.clone().unwrap();
        stop(a);
        network.stop(&address);
        // A Leader other than A before the cut counts A up for `raft::DOWN_AFTER` past it.
        eventually("another Node leads, which counts A down", || {
            (nodes.iter()).all(|n| n.catalog.leader().is_some_and(|l| l != ida))
                && (nodes[0].catalog.down()).is_some_and(|down| down.contains(&ida))
        });
        address
    }

    /// Checks that each of `nodes` lists Shard 0 of `c` on B alone under `primary_term`, as a
    /// promotion or a reset leaves it: B alone placed, the Primary Replica and the In-sync set,
    /// no Move; and waits until B's Replica is the Primary Replica under it.
    fn placed_alone(
        nodes: &[&Arc<Coordinator>],
        b: &Coordinator,
        (c, primary_term): (&Collection, u64),
        what: &str,
    ) -> Arc<ShardHost> {
        let only_b = BTreeSet::from([b.node_id()]);
        eventually(what, || {
            nodes.iter().all(|n| {
                let catalog = n.catalog();
                let s = &catalog.collections[0].shards[0];
                (s.moving.is_none() && s.placement == only_b)
                    && (s.primary_replica, s.primary_term, &s.in_sync)
                        == (Some(b.node_id()), primary_term, &only_b)
            })
        });
        let primary = ReplicaState {
            role: ReplicaRole::PrimaryReplica,
            primary_term,
        };
        let identity = c.identity(0);
        eventually(what, || {
            (b.service.shard(identity)).is_ok_and(|s| s.shard.replica() == primary)
        });
        b.service.shard(identity).unwrap()
    }

    #[test]
    fn a_move_s_copy_whose_source_is_cut_off_is_promoted_serving_every_write_through_the_seq_answered_and_the_source_removes_its_replica_at_its_return(
    ) {
        let network = InMemoryNetwork::new(0, Faults::default());
        let dirs: Vec<_> = (0..3).map(|_| tempfile::tempdir().unwrap()).collect();
        let tap = Arc::new(Tap::default());
        let fs: [Arc<dyn Fs>; 2] = [Arc::new(RealFs), Arc::new(RealFs)];
        let (moving, third) = moving_with_a_third(&dirs, &network, fs, &tap);
        let Moving {
            rt,
            a,
            b,
            c,
            pks,
            acked,
        } = moving;
        let (identity, shard_id, term) = (
            c.identity(0),
            c.shards[0].shard_id,
            c.shards[0].primary_term,
        );
        let (before, through) = held_by_a(&a, &c, &pks);
        // A client writes through the third Node all along: to A, then to B once promoted.
        let writer = Writer::start(&third, (&c, 0), ("live", 0));
        let m = at_catch_up(&rt, [&a, &b], &c, &tap);
        writer.wrote_at("catch_up");
        // Writes sent a second past the end of B's copy, so that the time B last appended a part
        // of A's log tells from that end.
        std::thread::sleep(Duration::from_secs(1));
        let past_copy = SystemTime::now();
        let sent_after = writer.acked.lock().unwrap().len() + 1;
        eventually("writes past it", || {
            writer.acked.lock().unwrap().len() > sent_after
        });
        let written = writer.acked.lock().unwrap().clone();
        let at_catch_up = written.iter().filter(|w| w.phase == "catch_up");
        let last = at_catch_up.map(|w| w.answer["seq"].as_u64().unwrap()).max();
        eventually("B holds writes made at its catch-up", || {
            let replica = b.service.shard(identity).unwrap();
            replica.shard.committed_seq() >= last.unwrap()
        });
        // Promoted through the third Node, once its Catalog lists the Move as A's does.
        eventually("the third Node lists the Move at its catch-up", || {
            phase(&third, &c, 0) == "catch_up"
        });
        cut_off(a, &network, [&b, &third]);
        let cut = SystemTime::now();

        // Promoted through the third Node: B is the Primary Replica under the Primary term two
        // above, its marker the first record past the Seq answered, holding the Shard as A had
        // shipped it.
        let mut answer = Value::Null;
        eventually("the copy is promoted", || {
            let (status, body) = promote(&rt, &third, Some(MANAGEMENT), m.id);
            let leaderless = status == StatusCode::SERVICE_UNAVAILABLE;
            assert!(status == StatusCode::OK || leaderless, "{status} {body}");
            answer = body;
            status == StatusCode::OK
        });
        let what = "promoted";
        let shard = &answer["collections"][0]["shards"][0];
        assert_eq!(shard["moving"], Value::Null, "{answer}");
        assert_eq!(shard["primary_term"], term + 2, "{answer}");
        let held = answer["held"].as_u64().unwrap();
        assert!(held >= through, "{answer}");
        // To the second, truncated.
        let appended_at = parse_rfc3339(answer["appended_at"].as_str().unwrap()).unwrap();
        let past_copy = past_copy - Duration::from_secs(1);
        assert!(past_copy < appended_at && appended_at <= cut, "{answer}");
        let replica = placed_alone(&[&b, &third], &b, (&c, term + 2), what);
        let records = replica.shard.ship_log(held + 1, u64::MAX).unwrap();
        let marker = RecordBody::PrimaryTermMarker {
            primary_term: term + 2,
        };
        assert_eq!(records[1].body, marker, "{what}");
        holds_the_shard(
            &rt,
            &replica,
            term + 2,
            (&pks, &before, through),
            &acked,
            what,
        );
        drop(replica);

        // Writes, gets and searches through the third Node are served by B: every write
        // acknowledged through the Seq answered is kept, and every one after the promotion.
        writer.wrote_at("after");
        let (written, _) = writer.stop();
        let seq = |w: &Live| w.answer["seq"].as_u64().unwrap();
        let (kept, lost): (Vec<_>, Vec<_>) =
            (written.into_iter()).partition(|w| w.phase == "after" || seq(w) <= held);
        assert!(lost.iter().all(|w| w.phase != "after"), "{lost:?}");
        assert!(kept.iter().any(|w| w.phase == "catch_up"), "{kept:?}");
        holds_written(&rt, &third, &kept, what);
        // A's other Shard is lost with it: a search's round of this one, as a Node routes it.
        let key = Some(blake3::hash(b"cluster-key"));
        let direct = network.keyed(key).transport("test");
        let direct = ShardClient::new(direct, &b.node_id().to_string());
        let round = direct.search(
            vec![identity],
            vec![term + 2],
            text_clauses("disk"),
            true,
            (Vec::new(), Vec::new()),
        );
        let ((mut lists, ..), _) = rt.block_on(round).unwrap();
        let text = lists.pop().unwrap().unwrap().text.unwrap();
        assert!(text.len() >= 14, "{text:?}");
        let notes = "/v1/tenants/default/collections/notes";

        // A returns on its data directory: it holds the promotion once open, never opens its
        // Replica, and removes it; a write through it is served by B.
        let a = open_as(Arc::new(RealFs), dirs[0].path(), &network, NEVER);
        assert!(a.service.shard(identity).is_err());
        let a_root = a.shard_root(c.id, shard_id);
        eventually("A removes its Replica", || !a_root.exists());
        let replica = placed_alone(&[&a], &b, (&c, term + 2), "A returned");
        let mut pk = (0..).map(|i| format!("returned-{i}"));
        let pk = pk.find(|pk| c.shard_of(pk.as_bytes()) == 0).unwrap();
        let (path, body) = (
            format!("{notes}/documents/{pk}"),
            json!({ "fields": { "title": pk } }),
        );
        let api = routers(&a).0;
        let put = call(&api, Some(DOCUMENT), ("PUT", &path), body);
        let (status, answer) = rt.block_on(put);
        drop(api);
        assert_eq!(status, StatusCode::OK, "{answer}");
        assert!(shard_ops::get(&replica, pk.as_bytes()).unwrap().is_some());
        assert!(a.not_open().is_empty() && b.not_open().is_empty());
        drop(replica);
        stop(third);
        stop(b);
        stop(a);
    }

    #[test]
    fn a_promotion_is_refused_changing_nothing_unless_the_move_is_at_its_catch_up_and_no_connection_reaches_its_source(
    ) {
        let network = InMemoryNetwork::new(0, Faults::default());
        let dirs: Vec<_> = (0..3).map(|_| tempfile::tempdir().unwrap()).collect();
        let tap = Arc::new(Tap::default());
        let fs: [Arc<dyn Fs>; 2] = [Arc::new(RealFs), Arc::new(RealFs)];
        let (moving, third) = moving_with_a_third(&dirs, &network, fs, &tap);
        let Moving { rt, a, b, c, .. } = moving;
        let (identity, term) = (c.identity(0), c.shards[0].primary_term);
        let refused = |(status, body): (StatusCode, Value), why: &str| {
            assert_eq!(status, StatusCode::CONFLICT, "{why}: {body}");
            let message = body["error"]["message"].as_str().unwrap();
            assert!(message.contains(why), "{message}");
        };
        // Asked first, then made: the same answer, nothing changed.
        let both = |key, move_id| {
            let asked = ask_promote(&rt, &third, key, move_id);
            let made = promote(&rt, &third, key, move_id);
            assert_eq!(asked, made, "the promotion answers as it is asked");
            made
        };
        let started = SystemTime::now();

        // At its bootstrap, B's copy held: refused, as are a call without a management key and
        // one naming no Move.
        tap.held.store(true, Ordering::SeqCst);
        rt.block_on(a.start_move(c.id, c.shards[0].shard_id, b.node_id()))
            .unwrap();
        let m = listed(&a).unwrap();
        // Through the third Node, once its Catalog lists the Move as A's does.
        eventually("the third Node lists the Move", || listed(&third).is_some());
        let status = |key| both(key, m.id).0;
        assert_eq!(status(None), StatusCode::UNAUTHORIZED);
        assert_eq!(status(Some(DOCUMENT)), StatusCode::FORBIDDEN);
        let unknown = both(Some(MANAGEMENT), m.id + 1_000);
        assert_eq!(unknown.0, StatusCode::NOT_FOUND, "{}", unknown.1);
        refused(both(Some(MANAGEMENT), m.id), "not at its catch-up");
        assert_eq!(listed(&third).map(|m| m.step), Some(MoveStep::Bootstrap));

        // At its catch-up, A up: refused.
        tap.held.store(false, Ordering::SeqCst);
        tap.hand_over_held.store(true, Ordering::SeqCst);
        eventually("B catches up", || {
            let caught_up = [&a, &third].iter().all(|n| phase(n, &c, 0) == "catch_up");
            caught_up && b.service.shard(identity).is_ok()
        });
        refused(both(Some(MANAGEMENT), m.id), "is up");

        // A down, as the Leader counts it, and a process at its address that answers, then one
        // that takes the connection and does not answer: refused, A runs.
        let a_id = a.node_id();
        let address = cut_off(a, &network, [&b, &third]);
        let cut = SystemTime::now();
        let unchanged = third.catalog().collections[0].shards[0].clone();
        let key = Some(blake3::hash(b"cluster-key"));
        let echo: Handler = Arc::new(|request| Box::pin(async move { request }));
        network.keyed(key).serve(&address, echo);
        let answered = both(Some(MANAGEMENT), m.id);
        refused(answered, "runs (it answers)");
        let silent: Handler = Arc::new(|_| Box::pin(std::future::pending()));
        network.keyed(key).serve(&address, silent);
        network.set_wait(Some(Duration::from_secs(1)));
        let silent = both(Some(MANAGEMENT), m.id);
        refused(silent, "was reached and did not answer");
        network.set_wait(None);
        for node in [&b, &third] {
            let catalog = node.catalog();
            assert_eq!(catalog.collections[0].shards[0], unchanged);
        }
        let secondary = ReplicaState {
            role: ReplicaRole::SecondaryReplica,
            primary_term: term,
        };
        assert_eq!(
            b.service.shard(identity).unwrap().shard.replica(),
            secondary
        );

        // A answering as itself: refused. Another Node answering at its address, as a pod
        // recreated at its name on an empty volume: A is lost, and the call answers.
        network.keyed(key).serve(&address, answering_as(a_id));
        refused(both(Some(MANAGEMENT), m.id), "runs (it answers)");
        network
            .keyed(key)
            .serve(&address, answering_as(Uuid::now_v7()));
        let (status, asked) = ask_promote(&rt, &third, Some(MANAGEMENT), m.id);
        assert_eq!(status, StatusCode::OK, "{asked}");

        // No connection reaches A: asked, the call answers the Seq B holds and when B last
        // appended a part of A's log, before A was cut off, and changes nothing.
        network.stop(&address);
        let versions = || [&b, &third].map(|n| n.catalog().version);
        let before = versions();
        let (status, asked) = ask_promote(&rt, &third, Some(MANAGEMENT), m.id);
        assert_eq!(status, StatusCode::OK, "{asked}");
        assert_eq!(asked["promoted"], false, "{asked}");
        let held = b.service.shard(identity).unwrap().shard.committed_seq();
        assert_eq!(asked["held"], held, "{asked}");
        let appended_at = asked["appended_at"].as_str().unwrap();
        let appended_at = parse_rfc3339(appended_at).unwrap();
        // To the second, truncated.
        let started = started - Duration::from_secs(1);
        assert!(started <= appended_at && appended_at <= cut, "{asked}");
        assert_eq!(versions(), before);
        for node in [&b, &third] {
            assert_eq!(node.catalog().collections[0].shards[0], unchanged);
        }
        assert_eq!(
            b.service.shard(identity).unwrap().shard.replica(),
            secondary
        );
        // Confirmed, promoted, answering the same.
        let (status, answer) = promote(&rt, &third, Some(MANAGEMENT), m.id);
        assert_eq!(status, StatusCode::OK, "{answer}");
        assert_eq!(answer["promoted"], true, "{answer}");
        let kept = |a: &Value| (a["held"].clone(), a["appended_at"].clone());
        assert_eq!(kept(&answer), kept(&asked), "{answer}");
        drop(placed_alone(&[&b, &third], &b, (&c, term + 2), "promoted"));
        stop(third);
        stop(b);
    }

    #[test]
    fn a_move_s_destination_restarted_while_its_source_is_cut_off_answers_the_promotion_when_it_last_appended_a_part_of_the_source_s_log(
    ) {
        let network = InMemoryNetwork::new(0, Faults::default());
        let dirs: Vec<_> = (0..3).map(|_| tempfile::tempdir().unwrap()).collect();
        let tap = Arc::new(Tap::default());
        let fs: [Arc<dyn Fs>; 2] = [Arc::new(RealFs), Arc::new(RealFs)];
        let (moving, third) = moving_with_a_third(&dirs, &network, fs, &tap);
        let Moving {
            rt, a, mut b, c, ..
        } = moving;
        let identity = c.identity(0);
        let m = at_catch_up(&rt, [&a, &b], &c, &tap);
        // Parts of A's log B appends two seconds past the end of its copy and of the Batches it
        // holds, so that the time answered tells from both; the last one between `sent` and
        // `appended`.
        std::thread::sleep(Duration::from_secs(2));
        let source = a.service.shard(identity).unwrap();
        let (mut sent, mut appended) = (SystemTime::now(), SystemTime::now());
        for round in 0..3 {
            sent = SystemTime::now();
            let pks = (0..).map(|i| format!("part-{round}-{i}"));
            let pks = pks.filter(|pk| c.shard_of(pk.as_bytes()) == 0).take(3);
            let documents: Vec<_> = pks.map(|pk| json!({ "pk": pk, "fields": {} })).collect();
            let body = json!({ "documents": documents }).to_string();
            rt.block_on(a.put_documents(("default", "notes"), None, body.as_bytes()))
                .unwrap();
            let seq = source.shard.committed_seq();
            eventually("B appends the part", || {
                (b.service.shard(identity)).is_ok_and(|r| r.shard.committed_seq() >= seq)
            });
            appended = SystemTime::now();
        }
        drop(source);
        cut_off(a, &network, [&b, &third]);
        stop(b);
        b = open_tapped(Arc::new(RealFs), dirs[1].path(), &network, &tap);

        // Asked through the third Node, and on B, the destination: that time, though B appended
        // nothing since it started, read from its log.
        for node in [&third, &b] {
            let mut asked = Value::Null;
            eventually("B answers the Seq it holds", || {
                let (status, body) = ask_promote(&rt, node, Some(MANAGEMENT), m.id);
                let leaderless = status == StatusCode::SERVICE_UNAVAILABLE;
                assert!(status == StatusCode::OK || leaderless, "{status} {body}");
                asked = body;
                status == StatusCode::OK
            });
            let appended_at = asked["appended_at"].as_str();
            let appended_at = parse_rfc3339(appended_at.expect("a time, not null")).unwrap();
            // To the second, truncated.
            let sent = sent - Duration::from_secs(1);
            assert!(sent <= appended_at && appended_at <= appended, "{asked}");
        }
        stop(third);
        stop(b);
    }

    /// A Move of Shard 0 from A to B at its catch-up, A cut off, its copy promoted with B cut at
    /// the `point` the promotion next reaches; B then restarts on what the cut left. A third Node
    /// joined first, the call made through it, or, `recovered`, none did and B was recovered the
    /// only voter, A named lost, the call made on B, alone in its Catalog. The Shard is promoted,
    /// or not and then by the call made again: B the Primary Replica under the Primary term two
    /// above, its only marker past A's log, never the Primary Replica under A's Primary term,
    /// holding every get and Op id of before ([`holds_the_shard`]).
    fn promotion_cut_then_restart(point: &str, recovered: bool) {
        let what = format!("B cut at {point}, recovered: {recovered}");
        let network = InMemoryNetwork::new(0, Faults::default());
        let dirs: Vec<_> = (0..3).map(|_| tempfile::tempdir().unwrap()).collect();
        let fault = Arc::new(FaultFs::new(Arc::new(RealFs)));
        let tap = Arc::new(Tap::default());
        let fs: [Arc<dyn Fs>; 2] = [Arc::new(RealFs), fault.clone()];
        let (moving, third) = match recovered {
            true => (moving(&dirs[..2], &network, fs, &tap, NEVER), None),
            false => {
                let (moving, third) = moving_with_a_third(&dirs, &network, fs, &tap);
                (moving, Some(third))
            }
        };
        let Moving {
            rt,
            a,
            mut b,
            c,
            pks,
            acked,
        } = moving;
        let (identity, term, ida) = (c.identity(0), c.shards[0].primary_term, a.node_id());
        let (before, through) = held_by_a(&a, &c, &pks);
        let m = at_catch_up(&rt, [&a, &b], &c, &tap);
        match &third {
            Some(third) => drop(cut_off(a, &network, [&b, third])),
            None => {
                let address = a.catalog().nodes[&ida].addr.cluster.clone().unwrap();
                stop(a);
                network.stop(&address);
                let lost = BTreeSet::from([ida]);
                eventually("B is recovered", || {
                    rt.block_on(b.recover(lost.clone(), true)).is_ok()
                });
                eventually("B leads", || b.catalog.leader() == Some(b.node_id()));
            }
        }
        fault.arm_crash_point_at(point, fault.crash_point_hits(point) + 1);
        // Its answer is whatever the cut leaves; made again while refused before it, as when the
        // Leader is slow to answer on a loaded machine.
        let promoting = {
            let (node, fault) = (Arc::clone(third.as_ref().unwrap_or(&b)), Arc::clone(&fault));
            std::thread::spawn(move || {
                let rt = tokio::runtime::Builder::new_current_thread()
                    .enable_all()
                    .build()
                    .unwrap();
                loop {
                    let answer = promote(&rt, &node, Some(MANAGEMENT), m.id);
                    if answer.0.is_success() || fault.crashed() {
                        return answer;
                    }
                    std::thread::sleep(Duration::from_millis(100));
                }
            })
        };
        eventually(&what, || fault.crashed());
        // A call on B holds it until answered.
        let mut promoting = Some(promoting);
        if recovered {
            let _ = promoting.take().unwrap().join().unwrap();
        }
        stop(b);
        b = open_tapped(fault.recover(), dirs[1].path(), &network, &tap);
        // Promoted or not: never the Primary Replica under A's Primary term.
        let held = b.service.shard(identity).unwrap().shard.replica();
        let states = [
            (ReplicaRole::SecondaryReplica, term),
            (ReplicaRole::PrimaryReplica, term + 2),
        ];
        let states = states.map(|(role, primary_term)| ReplicaState { role, primary_term });
        assert!(states.contains(&held), "{what}: {held:?}");
        if let Some(promoting) = promoting {
            let _ = promoting.join().unwrap();
        }
        let node = third.as_ref().unwrap_or(&b);
        eventually(&what, || {
            listed(node).is_none() || promote(&rt, node, Some(MANAGEMENT), m.id).0.is_success()
        });
        let nodes: Vec<_> = [&b].into_iter().chain(&third).collect();
        let replica = placed_alone(&nodes, &b, (&c, term + 2), &what);
        holds_the_shard(
            &rt,
            &replica,
            term + 2,
            (&pks, &before, through),
            &acked,
            &what,
        );
        assert!(b.not_open().is_empty(), "{what}");
        drop(replica);
        if let Some(third) = third {
            stop(third);
        }
        stop(b);
    }

    #[test]
    fn a_promotion_cut_at_its_catalog_change_or_at_the_destination_s_marker_is_made_or_not_and_names_one_primary_replica_a_primary_term(
    ) {
        // B's Raft log write of the change, cut before it is in place, as the Leader or a
        // follower of three voters, and as the only voter, which leaves it uncommitted; B's
        // marker written and its role not published.
        for (point, recovered) in [
            ("catalog.synced", false),
            ("replica.fenced", false),
            ("catalog.synced", true),
        ] {
            promotion_cut_then_restart(point, recovered);
        }
    }

    /// `POST /cluster/collections/{collection}/shards/{shard}/reset` through `node`'s admin
    /// listener, sending `key`, onto Node `onto`, confirmed or only asked.
    fn reset(
        rt: &tokio::runtime::Runtime,
        node: &Arc<Coordinator>,
        key: Option<&str>,
        (collection, shard): (Uuid, u32),
        (onto, confirm): (Uuid, bool),
    ) -> (StatusCode, Value) {
        let path = format!("/cluster/collections/{collection}/shards/{shard}/reset");
        let body = json!({ "node": onto, "confirm": confirm });
        rt.block_on(call(&routers(node).1, key, ("POST", &path), body))
    }

    /// Checks that `shard`, the Replica of a Shard reset onto its Node under `primary_term`, is
    /// empty: none of `pks` found, its log that Primary term's marker alone.
    fn reset_empty(shard: &ShardHost, pks: &[String], primary_term: u64, what: &str) {
        for pk in pks {
            let got = shard_ops::get(shard, pk.as_bytes()).unwrap();
            assert_eq!(got, None, "{what}: {pk}");
        }
        let records = shard.shard.ship_log(1, u64::MAX).unwrap();
        let framing =
            |b: &RecordBody| matches!(b, RecordBody::BatchStart(_) | RecordBody::BatchCommit(_));
        let bodies = records.into_iter().map(|r| r.body);
        let written: Vec<_> = bodies.filter(|b| !framing(b)).collect();
        let marker = RecordBody::PrimaryTermMarker { primary_term };
        assert_eq!(written, [marker], "{what}");
    }

    #[test]
    fn a_shard_lost_with_its_node_is_reset_empty_onto_a_node_that_held_it_before_and_the_lost_node_removes_its_replica_at_its_return(
    ) {
        let network = InMemoryNetwork::new(0, Faults::default());
        let dirs: Vec<_> = (0..2).map(|_| tempfile::tempdir().unwrap()).collect();
        let tap = Arc::new(Tap::default());
        let fs: [Arc<dyn Fs>; 2] = [Arc::new(RealFs), Arc::new(RealFs)];
        let Moving {
            rt, a, b, c, pks, ..
        } = moving(&dirs, &network, fs, &tap, NEVER);
        let (identity, shard_id) = (c.identity(0), c.shards[0].shard_id);
        let (ida, idb) = (a.node_id(), b.node_id());
        // Shard 0 moves to B, and A retires its Replica.
        rt.block_on(a.start_move(c.id, shard_id, idb)).unwrap();
        let a_root = a.shard_root(c.id, shard_id);
        eventually("the Move ends on B", || {
            let s = a.catalog().collections[0].shards[0].clone();
            s.moving.is_none() && s.placement == BTreeSet::from([idb]) && !a_root.exists()
        });
        assert!(a.engine.retired(identity).unwrap());
        let term = a.catalog().collections[0].shards[0].primary_term;

        // B is lost for good, A counting it down. Onto B, down, a reset is refused, asked or
        // confirmed.
        let b_address = a.catalog().nodes[&idb].addr.cluster.clone().unwrap();
        stop(b);
        network.stop(&b_address);
        eventually("A counts B down", || {
            a.catalog.down().is_some_and(|d| d.contains(&idb))
        });
        for confirm in [false, true] {
            let other = (c.id, c.shards[1].shard_id);
            let (status, body) = reset(&rt, &a, Some(MANAGEMENT), other, (idb, confirm));
            assert_eq!(status, StatusCode::CONFLICT, "{body}");
            assert_eq!(body["error"]["code"], "reset_refused", "{body}");
            let message = body["error"]["message"].as_str().unwrap();
            assert!(
                message.contains(&format!("Node {idb} is down")),
                "{message}"
            );
        }

        // Asked: what the reset makes, nothing changed.
        let at = (c.id, shard_id);
        let made = |a: &Value| (a["reset"].clone(), a["lost"].clone(), a["node"].clone());
        let version = a.catalog().version;
        let (status, asked) = reset(&rt, &a, Some(MANAGEMENT), at, (ida, false));
        assert_eq!(status, StatusCode::OK, "{asked}");
        assert_eq!(made(&asked), (json!(false), json!([idb]), json!(ida)));
        assert_eq!(a.catalog().version, version);
        assert!(a.service.shard(identity).is_err());
        // Reset onto A, which held it before the Move: A opens it empty, the Primary Replica
        // under the next Primary term, and serves its writes and gets again.
        let (status, answer) = reset(&rt, &a, Some(MANAGEMENT), at, (ida, true));
        assert_eq!(status, StatusCode::OK, "{answer}");
        assert_eq!(made(&answer), (json!(true), json!([idb]), json!(ida)));
        let replica = placed_alone(&[&a], &a, (&c, term + 1), "reset");
        reset_empty(&replica, &pks, term + 1, "reset");
        drop(replica);
        let notes = "/v1/tenants/default/collections/notes";
        let path = format!("{notes}/documents/{}", pks[0]);
        let api = routers(&a).0;
        let title = json!({ "fields": { "title": "again" } });
        let (status, put) = rt.block_on(call(&api, Some(DOCUMENT), ("PUT", &path), title));
        assert_eq!(status, StatusCode::OK, "{put}");
        let get = call(&api, Some(DOCUMENT), ("GET", &path), Value::Null);
        let (status, got) = rt.block_on(get);
        assert_eq!(status, StatusCode::OK, "{got}");
        assert_eq!(got["fields"]["title"], "again", "{got}");
        drop(api);

        // B returns on its data directory: it holds the reset once open, never opens its
        // Replica, and removes it; a write through it is served by A.
        let b = open_tapped(Arc::new(RealFs), dirs[1].path(), &network, &tap);
        assert!(b.service.shard(identity).is_err());
        let b_root = b.shard_root(c.id, shard_id);
        eventually("B removes its Replica", || !b_root.exists());
        let path = format!("{notes}/documents/{}", pks[1]);
        let api = routers(&b).0;
        let title = json!({ "fields": { "title": "through B" } });
        let (status, put) = rt.block_on(call(&api, Some(DOCUMENT), ("PUT", &path), title));
        drop(api);
        assert_eq!(status, StatusCode::OK, "{put}");
        let replica = a.service.shard(identity).unwrap();
        assert!(shard_ops::get(&replica, pks[1].as_bytes())
            .unwrap()
            .is_some());
        drop(replica);
        assert!(a.not_open().is_empty() && b.not_open().is_empty());
        stop(b);
        stop(a);
    }

    #[test]
    fn a_reset_is_refused_changing_nothing_while_a_copy_may_live_and_a_lost_node_whose_shards_are_reset_is_removed(
    ) {
        let network = InMemoryNetwork::new(0, Faults::default());
        let dirs: Vec<_> = (0..3).map(|_| tempfile::tempdir().unwrap()).collect();
        let tap = Arc::new(Tap::default());
        let fs: [Arc<dyn Fs>; 2] = [Arc::new(RealFs), Arc::new(RealFs)];
        let (moving, third) = moving_with_a_third(&dirs, &network, fs, &tap);
        let Moving {
            rt, a, b, c, pks, ..
        } = moving;
        let (identity, term) = (c.identity(0), c.shards[0].primary_term);
        let (ida, idb) = (a.node_id(), b.node_id());
        let at = (c.id, c.shards[0].shard_id);
        let refused = |(status, body): (StatusCode, Value), why: &str| {
            assert_eq!(status, StatusCode::CONFLICT, "{why}: {body}");
            assert_eq!(body["error"]["code"], "reset_refused", "{body}");
            let message = body["error"]["message"].as_str().unwrap();
            assert!(message.contains(why), "{message}");
        };
        // Asked first, then made: the same answer, nothing changed.
        let both = |key, at, onto| {
            let asked = reset(&rt, &third, key, at, (onto, false));
            let made = reset(&rt, &third, key, at, (onto, true));
            assert_eq!(asked, made, "the reset answers as it is asked");
            made
        };
        // No management key; a Collection, a Shard or a Node this Node's Catalog does not list.
        assert_eq!(both(None, at, idb).0, StatusCode::UNAUTHORIZED);
        assert_eq!(both(Some(DOCUMENT), at, idb).0, StatusCode::FORBIDDEN);
        let unknown = Uuid::now_v7();
        for (at, onto) in [((unknown, at.1), idb), ((c.id, 99), idb), (at, unknown)] {
            let (status, body) = both(Some(MANAGEMENT), at, onto);
            assert_eq!(status, StatusCode::NOT_FOUND, "{body}");
        }
        // A, which holds it, up: refused.
        let up = format!("Node {ida}, which holds it, is up");
        refused(both(Some(MANAGEMENT), at, idb), &up);
        // A Move of it listed: refused until it is cancelled.
        tap.held.store(true, Ordering::SeqCst);
        rt.block_on(a.start_move(at.0, at.1, idb)).unwrap();
        let m = listed(&a).unwrap();
        eventually("the third Node lists the Move", || listed(&third).is_some());
        refused(
            both(Some(MANAGEMENT), at, idb),
            &format!("lists Move {}", m.id),
        );
        rt.block_on(a.abort_move(m.id)).unwrap();
        tap.held.store(false, Ordering::SeqCst);
        eventually("the third Node lists no Move", || listed(&third).is_none());
        // Onto a draining Node: refused.
        rt.block_on(third.drain(idb, true)).unwrap();
        let draining = format!("Node {idb} is draining");
        refused(both(Some(MANAGEMENT), at, idb), &draining);
        rt.block_on(third.drain(idb, false)).unwrap();

        // A down, as the Leader counts it, and a process at its address that answers, then one
        // that takes the connection and does not answer: refused, A runs. A Leader just elected
        // counts B down until B answers it.
        let address = cut_off(a, &network, [&b, &third]);
        eventually("the Leader counts B up", || {
            third.catalog.down().is_some_and(|d| !d.contains(&idb))
        });
        let unchanged = third.catalog().collections[0].shards[0].clone();
        let key = Some(blake3::hash(b"cluster-key"));
        let echo: Handler = Arc::new(|request| Box::pin(async move { request }));
        network.keyed(key).serve(&address, echo);
        refused(both(Some(MANAGEMENT), at, idb), "runs (it answers)");
        network.keyed(key).serve(&address, answering_as(ida));
        refused(both(Some(MANAGEMENT), at, idb), "runs (it answers)");
        let silent: Handler = Arc::new(|_| Box::pin(std::future::pending()));
        network.keyed(key).serve(&address, silent);
        network.set_wait(Some(Duration::from_secs(1)));
        let silent = both(Some(MANAGEMENT), at, idb);
        refused(silent, "was reached and did not answer");
        network.set_wait(None);

        // Another Node answers at A's address, as a pod recreated at its name on an empty
        // volume: A is lost. Asked, the call answers what it would make, and changes nothing.
        network
            .keyed(key)
            .serve(&address, answering_as(Uuid::now_v7()));
        let versions = || [&b, &third].map(|n| n.catalog().version);
        let before = versions();
        let made = |a: &Value| (a["reset"].clone(), a["lost"].clone(), a["node"].clone());
        let (status, asked) = reset(&rt, &third, Some(MANAGEMENT), at, (idb, false));
        assert_eq!(status, StatusCode::OK, "{asked}");
        assert_eq!(made(&asked), (json!(false), json!([ida]), json!(idb)));
        assert_eq!(versions(), before);
        for node in [&b, &third] {
            assert_eq!(node.catalog().collections[0].shards[0], unchanged);
        }
        assert!(b.service.shard(identity).is_err());
        // Confirmed: reset onto B, which opens it empty, the Primary Replica under the next
        // Primary term.
        let (status, answer) = reset(&rt, &third, Some(MANAGEMENT), at, (idb, true));
        assert_eq!(status, StatusCode::OK, "{answer}");
        assert_eq!(made(&answer), (json!(true), json!([ida]), json!(idb)));
        let replica = placed_alone(&[&b, &third], &b, (&c, term + 1), "reset");
        reset_empty(&replica, &pks, term + 1, "reset");
        drop(replica);

        // No connection reaches A: its other Shard reset onto the third Node, no Placement names
        // A, which the cluster's voters, a majority without it, then remove.
        network.stop(&address);
        let other = (c.id, c.shards[1].shard_id);
        let (status, answer) = reset(
            &rt,
            &third,
            Some(MANAGEMENT),
            other,
            (third.node_id(), true),
        );
        assert_eq!(status, StatusCode::OK, "{answer}");
        rt.block_on(third.drain(ida, true)).unwrap();
        rt.block_on(third.remove(ida, false)).unwrap();
        eventually("A is removed", || {
            [&b, &third].iter().all(|n| {
                let catalog = n.catalog();
                !catalog.nodes.contains_key(&ida) && catalog.removed.contains(&ida)
            })
        });
        assert!(b.not_open().is_empty() && third.not_open().is_empty());
        stop(third);
        stop(b);
    }

    /// thoth-ng-5eyq.106: a reset made on a Node whose Catalog is of before a Move finds the Shard's
    /// Node of then lost, and was committed all the same: every Node then took the Shard from the
    /// Node it had moved to, which removed the one copy of it. It is refused, 409 `reset_refused`.
    #[test]
    fn a_reset_on_a_node_that_lists_the_shard_where_it_was_before_a_move_is_refused_and_the_copy_kept(
    ) {
        let network = InMemoryNetwork::new(0, Faults::default());
        let dirs: Vec<_> = (0..4).map(|_| tempfile::tempdir().unwrap()).collect();
        let tap = Arc::new(Tap::default());
        let fs: [Arc<dyn Fs>; 2] = [Arc::new(RealFs), Arc::new(RealFs)];
        let (moving, third) = moving_with_a_third(&dirs[..3], &network, fs, &tap);
        let Moving {
            rt, a, b, c, pks, ..
        } = moving;
        let behind = open_running(dirs[3].path(), &network, crate::catalog::RELEASE);
        rt.block_on(behind.join(a.node_id().to_string())).unwrap();
        let shard = c.shards[0].shard_id;
        let on = |node: &Coordinator, holder: &Coordinator| {
            let s = node.catalog().collections[0].shards[0].clone();
            s.moving.is_none() && s.placement == BTreeSet::from([holder.node_id()])
        };
        rt.block_on(a.start_move(c.id, shard, b.node_id())).unwrap();
        eventually("every Node lists the Shard on B alone", || {
            [&a, &b, &third, &behind].iter().all(|n| on(n, &b))
        });

        // From now on the fourth Node applies no change, until the Leader answered its reset. Then the
        // Shard moves on to the third, and B is lost.
        let held = Arc::new(AtomicBool::new(true));
        let holds = Arc::clone(&held);
        network.wrap(&behind.node_id().to_string(), move |handler| {
            Arc::new(
                move |request: Vec<u8>| -> Pin<Box<dyn Future<Output = Vec<u8>> + Send>> {
                    let message = ciborium::from_reader(&request[..]);
                    let append = matches!(message, Ok(crate::raft::Message::Append(..)));
                    let (handler, holds) = (Arc::clone(&handler), Arc::clone(&holds));
                    Box::pin(async move {
                        while append && holds.load(Ordering::SeqCst) {
                            tokio::time::sleep(Duration::from_millis(10)).await;
                        }
                        handler(request).await
                    })
                },
            ) as Handler
        });
        // Whichever of the two leads then.
        for node in [&a, &third] {
            let sent = Arc::clone(&held);
            network.wrap(&node.node_id().to_string(), move |handler| {
                Arc::new(
                    move |request: Vec<u8>| -> Pin<Box<dyn Future<Output = Vec<u8>> + Send>> {
                        let message = ciborium::from_reader(&request[..]);
                        let reset = matches!(
                            message,
                            Ok(crate::raft::Message::Change {
                                change: Change::ResetShard { .. },
                                ..
                            })
                        );
                        let (handler, sent) = (Arc::clone(&handler), Arc::clone(&sent));
                        Box::pin(async move {
                            let answer = handler(request).await;
                            if reset {
                                sent.store(false, Ordering::SeqCst);
                            }
                            answer
                        })
                    },
                ) as Handler
            });
        }
        rt.block_on(a.start_move(c.id, shard, third.node_id()))
            .unwrap();
        eventually("the Shard is on the third Node alone", || {
            [&a, &b, &third].iter().all(|n| on(n, &third))
        });
        let idb = b.node_id();
        let b_address = a.catalog().nodes[&idb].addr.cluster.clone().unwrap();
        stop(b);
        network.stop(&b_address);
        eventually("A counts B down", || {
            a.catalog.down().is_some_and(|d| d.contains(&idb))
        });

        let asked = |confirm| {
            let at = (c.id, shard);
            reset(&rt, &behind, Some(MANAGEMENT), at, (a.node_id(), confirm))
        };
        // Its own Catalog alone does not tell: asked, it says what it would make.
        let (status, body) = asked(false);
        assert_eq!(status, StatusCode::OK, "{body}");
        assert_eq!(body["lost"], json!([idb]), "{body}");
        let (status, body) = asked(true);
        assert_eq!(status, StatusCode::CONFLICT, "{body}");
        assert_eq!(body["error"]["code"], "reset_refused", "{body}");
        let message = body["error"]["message"].as_str().unwrap();
        assert!(message.contains("call again"), "{message}");
        eventually("the fourth Node lists the Shard on the third", || {
            on(&behind, &third)
        });
        // Called again, it finds the copy.
        let (status, body) = asked(true);
        assert_eq!(status, StatusCode::CONFLICT, "{body}");
        let message = body["error"]["message"].as_str().unwrap();
        let up = format!("Node {}, which holds it, is up", third.node_id());
        assert!(message.contains(&up), "{message}");
        assert!(on(&a, &third));
        let got = rt.block_on(a.get_document(("default", "notes", &pks[0]), false));
        assert_eq!(got.unwrap().pk, pks[0]);
        stop(behind);
        stop(third);
        stop(a);
    }

    #[test]
    fn a_delete_job_submitted_before_a_shard_s_reset_completes_counting_none_of_it_and_one_submitted_after_runs_on_it(
    ) {
        use thoth_engine::manifest::DeleteJobState;
        let network = InMemoryNetwork::new(0, Faults::default());
        let dirs: Vec<_> = (0..3).map(|_| tempfile::tempdir().unwrap()).collect();
        let (rt, [a, b, third], c) = three_holding_notes(&dirs, &network, 3);
        let idb = b.node_id();
        let lost = (c.shards.iter().position(|s| s.placement.contains(&idb))).unwrap();
        // B restarts with no visibility worker: its Shard never runs a Delete job.
        stop(b);
        let mut quiet = config(dirs[1].path());
        quiet.engine.visibility.interval = Duration::ZERO;
        let b = Coordinator::open_on(Arc::new(RealFs), &quiet, Arc::clone(&network)).unwrap();
        eventually("B opens its Shard", || {
            b.service.shard(c.identity(lost)).is_ok()
        });
        let notes = "/v1/tenants/default/collections/notes";
        let api = routers(&a).0;
        let put = |at: usize, word: &str| {
            let pks = (0..).map(|i| format!("{word}-{i}"));
            let pks: Vec<_> = (pks.filter(|pk| c.shard_of(pk.as_bytes()) == at))
                .take(3)
                .collect();
            for pk in &pks {
                let path = format!("{notes}/documents/{pk}");
                let title = json!({ "fields": { "title": word } });
                let (status, put) = rt.block_on(call(&api, Some(DOCUMENT), ("PUT", &path), title));
                assert_eq!(status, StatusCode::OK, "{put}");
            }
            pks
        };
        let submit = |op_id: &str| {
            let jobs = format!("{notes}/delete-jobs");
            let all = json!({ "filter": { "all": true } });
            let asked = call_as(&api, Some(DOCUMENT), Some(op_id), ("POST", &jobs), all);
            let (status, _, job) = rt.block_on(asked);
            assert_eq!(status, StatusCode::ACCEPTED, "{job}");
            let id = job["job_id"].as_str().unwrap().to_owned();
            (
                u64::from_str_radix(&id, 16).unwrap(),
                format!("{jobs}/{id}"),
            )
        };
        let state = |node: &Coordinator, at: usize, id: u64| {
            let shard = node.service.shard(c.identity(at)).unwrap();
            shard_ops::delete_job_state(&shard, id).unwrap()
        };
        let read = |path: &str| {
            let (status, job) = rt.block_on(call(&api, Some(DOCUMENT), ("GET", path), Value::Null));
            assert_eq!(status, StatusCode::OK, "{job}");
            job
        };

        // A job deleting every document, run on the two Shards B does not hold, pending on B's.
        for at in 0..c.shards.len() {
            put(at, "before");
        }
        let (before, path) = submit("before");
        let holder = |at: usize| match c.shards[at].placement.contains(&a.node_id()) {
            true => &a,
            false => &third,
        };
        let others: Vec<_> = (0..c.shards.len()).filter(|&at| at != lost).collect();
        eventually("the job runs on the two other Shards", || {
            (others.iter()).all(|&at| {
                let done = state(holder(at), at, before);
                done.is_some_and(|s| s.state == DeleteJobState::Completed)
            })
        });
        let pending = state(&b, lost, before).unwrap().state;
        assert_eq!(pending, DeleteJobState::Pending);
        let job = read(&path);
        assert_eq!(
            (&job["state"], &job["resolved"]),
            (&json!("pending"), &json!(6))
        );

        // B is lost for good, and its Shard reset onto the third Node: the job is completed, its
        // count the two other Shards' alone.
        let b_address = a.catalog().nodes[&idb].addr.cluster.clone().unwrap();
        stop(b);
        network.stop(&b_address);
        eventually("A counts B down", || {
            a.catalog.down().is_some_and(|d| d.contains(&idb))
        });
        let at = (c.id, c.shards[lost].shard_id);
        let (status, answer) = reset(&rt, &a, Some(MANAGEMENT), at, (third.node_id(), true));
        assert_eq!(status, StatusCode::OK, "{answer}");
        assert_eq!(state(&third, lost, before), None);
        let job = read(&path);
        assert_eq!(job["state"], "completed", "{job}");
        assert_eq!(job["resolved"], 6, "{job}");
        assert!(job["finished_at"].is_string(), "{job}");

        // Documents written to the reset Shard since stay when the job is retried with its Op id,
        // as after a 503 on its first submit: the reset Shard, which lost it, is not sent it.
        let written = put(lost, "after");
        let found = |pk: &str| {
            let path = format!("{notes}/documents/{pk}");
            rt.block_on(call(&api, Some(DOCUMENT), ("GET", &path), Value::Null))
                .0
        };
        assert_eq!(submit("before").0, before);
        assert_eq!(state(&third, lost, before), None);
        let job = read(&path);
        assert_eq!(job["state"], "completed", "{job}");
        assert_eq!(job["resolved"], 6, "{job}");
        for pk in &written {
            assert_eq!(found(pk), StatusCode::OK, "{pk}");
        }

        // A job submitted after the reset runs on the reset Shard, deleting what was written
        // there since.
        let (after, path) = submit("after");
        eventually("the job of after completes", || {
            read(&path)["state"] == "completed"
        });
        assert_eq!(read(&path)["resolved"], 3);
        let ran = state(&third, lost, after).unwrap();
        assert_eq!(
            (ran.state, ran.resolved),
            (DeleteJobState::Completed, Some(3))
        );
        for pk in &written {
            assert_eq!(found(pk), StatusCode::NOT_FOUND, "{pk}");
        }
        let jobs = format!("{notes}/delete-jobs");
        let listed = call(&api, Some(DOCUMENT), ("GET", &jobs), Value::Null);
        let (status, listed) = rt.block_on(listed);
        assert_eq!(status, StatusCode::OK, "{listed}");
        let states: Vec<_> = (listed["jobs"].as_array().unwrap().iter())
            .map(|j| j["state"].clone())
            .collect();
        assert_eq!(states, ["completed", "completed"], "{listed}");
        drop(api);
        stop(third);
        stop(a);
    }

    #[test]
    fn a_delete_job_whose_submit_failed_at_a_reset_shard_after_a_shard_reset_later_took_it_stays_pending_and_its_retry_runs_it_there(
    ) {
        use thoth_engine::manifest::DeleteJobState;
        let network = InMemoryNetwork::new(0, Faults::default());
        let dirs: Vec<_> = (0..3).map(|_| tempfile::tempdir().unwrap()).collect();
        let (rt, [a, b, third], c) = three_holding_notes(&dirs, &network, 6);
        let idb = b.node_id();
        let on_b: Vec<_> = (0..c.shards.len())
            .filter(|&at| c.shards[at].placement.contains(&idb))
            .collect();
        let [earlier, later] = on_b[..] else {
            panic!("{on_b:?}")
        };

        // B is lost for good, and its two Shards reset onto the third Node one after the other.
        let address = |id: &Uuid| a.catalog().nodes[id].addr.cluster.clone().unwrap();
        let (a_address, b_address) = (address(&a.node_id()), address(&idb));
        let third_address = address(&third.node_id());
        stop(b);
        network.stop(&b_address);
        eventually("A counts B down", || {
            a.catalog.down().is_some_and(|d| d.contains(&idb))
        });
        for at in [earlier, later] {
            let at = (c.id, c.shards[at].shard_id);
            let (status, answer) = reset(&rt, &a, Some(MANAGEMENT), at, (third.node_id(), true));
            assert_eq!(status, StatusCode::OK, "{answer}");
        }
        let notes = "/v1/tenants/default/collections/notes";
        let api = routers(&a).0;
        let pks = (0..).map(|i| format!("doc-{i}"));
        let pks: Vec<_> = (pks.filter(|pk| c.shard_of(pk.as_bytes()) == earlier))
            .take(3)
            .collect();
        let found = |pk: &str| {
            let path = format!("{notes}/documents/{pk}");
            rt.block_on(call(&api, Some(DOCUMENT), ("GET", &path), Value::Null))
                .0
        };
        for pk in &pks {
            let path = format!("{notes}/documents/{pk}");
            let title = json!({ "fields": { "title": "written" } });
            let (status, put) = rt.block_on(call(&api, Some(DOCUMENT), ("PUT", &path), title));
            assert_eq!(status, StatusCode::OK, "{put}");
        }

        // The submit reaches the Shard reset later, then fails at the one reset earlier: the
        // third Node is cut off from A as that command reaches it, unrun, so A has no answer.
        let identity = c.identity(earlier);
        let (armed, cut) = (Arc::new(AtomicBool::new(true)), Arc::downgrade(&network));
        let (fired, from, to) = (Arc::clone(&armed), a_address, third_address.clone());
        network.wrap(&third_address, move |inner| {
            let lost: Handler = Arc::new(|_| Box::pin(std::future::ready(Vec::new())));
            Arc::new(move |request: Vec<u8>| {
                let message: Option<ciborium::Value> = ciborium::from_reader(&request[..]).ok();
                let op = message.as_ref().and_then(variant).and_then(|(name, op)| {
                    (name == "ShardOp").then(|| op.deserialized::<ShardRequest>().ok())?
                });
                let ours = matches!(
                    op,
                    Some(ShardRequest::SubmitDeleteJob { shard, .. }) if shard == identity
                );
                if ours && fired.swap(false, Ordering::SeqCst) {
                    cut.upgrade().unwrap().partition(&from, &to);
                    return lost(request);
                }
                inner(request)
            })
        });
        let jobs = format!("{notes}/delete-jobs");
        let submit = || {
            let all = json!({ "filter": { "all": true } });
            rt.block_on(call_as(
                &api,
                Some(DOCUMENT),
                Some("retried"),
                ("POST", &jobs),
                all,
            ))
        };
        let (status, _, failed) = submit();
        assert!(
            !armed.load(Ordering::SeqCst),
            "the earlier reset Shard is sent the job"
        );
        network.heal();
        assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE, "{failed}");
        let id = super::super::delete_jobs::job_id_of(b"retried");
        let state = |at: usize| {
            let shard = third.service.shard(c.identity(at)).unwrap();
            shard_ops::delete_job_state(&shard, id).unwrap()
        };
        assert!(state(later).is_some());
        assert_eq!(state(earlier), None);
        let path = format!("{jobs}/{id:016x}");
        let read = || {
            let (status, job) =
                rt.block_on(call(&api, Some(DOCUMENT), ("GET", &path), Value::Null));
            assert_eq!(status, StatusCode::OK, "{job}");
            job
        };
        assert_eq!(read()["state"], "pending");

        // The retry with the same Op id runs it on the Shard reset earlier, which a Shard reset
        // after it knows: it deletes what was written there since.
        let (status, _, job) = submit();
        assert_eq!(status, StatusCode::ACCEPTED, "{job}");
        eventually("the job completes", || read()["state"] == "completed");
        assert_eq!(read()["resolved"], 3);
        let ran = state(earlier).unwrap();
        assert_eq!(
            (ran.state, ran.resolved),
            (DeleteJobState::Completed, Some(3))
        );
        for pk in &pks {
            assert_eq!(found(pk), StatusCode::NOT_FOUND, "{pk}");
        }
        drop(api);
        stop(third);
        stop(a);
    }

    /// thoth-ng-5eyq.26.10: a job that a Shard reset onto a Node took, its command committed and not
    /// consumed there, and that the other Shard ended: the list reads it pending, as its state does,
    /// not completed as one lost at the reset; and one from before the reset, which the Shard does
    /// not know, completed still. Once consumed, both completed.
    #[test]
    fn the_list_reads_a_job_pending_that_a_reset_shard_holds_and_has_yet_to_consume() {
        let network = InMemoryNetwork::new(0, Faults::default());
        let dirs: Vec<_> = (0..3).map(|_| tempfile::tempdir().unwrap()).collect();
        let (rt, [a, b, third], _) = three_holding_notes(&dirs, &network, 3);
        let api = routers(&a).0;
        let notes = "/v1/tenants/default/collections/notes";
        let dropped = call(&api, Some(MANAGEMENT), ("DELETE", notes), Value::Null);
        assert_eq!(rt.block_on(dropped).0, StatusCode::ACCEPTED);
        eventually("dropped", || a.catalog().collections.is_empty());
        // One Shard on A and one on B, none on the third Node.
        let decl = json!({ "name": "two", "shards": 2, "fields": { "title": { "text": {} } } });
        create_on(&rt, &a, decl);
        let c = a.catalog().collection(1, "two").unwrap().clone();
        let (idb, id) = (b.node_id(), third.node_id());
        assert!(c.shards.iter().all(|s| !s.placement.contains(&id)));
        let lost = (c.shards.iter().find(|s| s.placement.contains(&idb))).unwrap();
        let jobs = "/v1/tenants/default/collections/two/delete-jobs";
        let submit = |op_id: &str| {
            let all = json!({ "filter": { "all": true } });
            let asked = call_as(&api, Some(DOCUMENT), Some(op_id), ("POST", jobs), all);
            let (status, _, job) = rt.block_on(asked);
            assert_eq!(status, StatusCode::ACCEPTED, "{job}");
            job["job_id"].as_str().unwrap().to_owned()
        };
        let read = |path: &str| {
            let (status, read) =
                rt.block_on(call(&api, Some(DOCUMENT), ("GET", path), Value::Null));
            assert_eq!(status, StatusCode::OK, "{read}");
            read
        };
        // A job's state, alone and from the list, null where it is not listed yet.
        let states = |id: &str| {
            let list = read(jobs);
            let mut listed = list["jobs"].as_array().unwrap().iter();
            let listed = listed.find(|j| j["job_id"] == id).cloned();
            let one = read(&format!("{jobs}/{id}"));
            [one, listed.unwrap_or_default()].map(|job| job["state"].clone())
        };
        let both = |state: &str| [json!(state), json!(state)];
        let before = submit("before");
        eventually("the first job ends", || {
            states(&before) == both("completed")
        });

        // The third Node runs no visibility worker as the Shard is reset onto it.
        stop(third);
        let mut quiet = config(dirs[2].path());
        quiet.engine.visibility.interval = Duration::ZERO;
        let third = Coordinator::open_on(Arc::new(RealFs), &quiet, Arc::clone(&network)).unwrap();
        let address = a.catalog().nodes[&idb].addr.cluster.clone().unwrap();
        stop(b);
        network.stop(&address);
        eventually("A counts B down alone", || {
            a.catalog.down().is_some_and(|d| d == BTreeSet::from([idb]))
        });
        let at = (c.id, lost.shard_id);
        let (status, answer) = reset(&rt, &a, Some(MANAGEMENT), at, (id, true));
        assert_eq!(status, StatusCode::OK, "{answer}");
        let after = submit("after");
        let here = (c.shards.iter().position(|s| s.shard_id != lost.shard_id)).unwrap();
        let ended = u64::from_str_radix(&after, 16).unwrap();
        eventually("it ends on the other Shard", || {
            let shard = a.service.shard(c.identity(here)).unwrap();
            let state = shard_ops::delete_job_state(&shard, ended).unwrap();
            state.is_some_and(|s| s.state == thoth_engine::manifest::DeleteJobState::Completed)
        });
        assert_eq!(states(&after), both("pending"));
        assert_eq!(states(&before), both("completed"));
        stop(third);
        let third = open(dirs[2].path(), &network);
        eventually("consumed, it ends", || {
            let path = format!("{jobs}/{after}");
            let read = rt.block_on(call(&api, Some(DOCUMENT), ("GET", &path), Value::Null));
            read.1["state"] == "completed"
        });
        assert_eq!(states(&after), both("completed"));
        drop(api);
        stop(third);
        stop(a);
    }

    /// Three Nodes, each a voter: A, which leads and looks for a lost Node's drop every half
    /// second, B and a third; and `notes` created over them, `shards` Shards, as many on each.
    fn three_holding_notes(
        dirs: &[tempfile::TempDir],
        network: &Arc<InMemoryNetwork>,
        shards: usize,
    ) -> (tokio::runtime::Runtime, [Arc<Coordinator>; 3], Collection) {
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        // It looks every quarter of its Move stall timeout; no Move is made.
        let a = open_as(
            Arc::new(RealFs),
            dirs[0].path(),
            network,
            Duration::from_secs(2),
        );
        let (b, third) = (open(dirs[1].path(), network), open(dirs[2].path(), network));
        for node in [&b, &third] {
            rt.block_on(node.join(a.node_id().to_string())).unwrap();
        }
        eventually("three voters", || {
            let voters = a.catalog().nodes.values().filter(|n| n.voter).count();
            voters == 3 && [&b, &third].iter().all(|n| !n.catalog.joint())
        });
        let decl =
            json!({ "name": "notes", "shards": shards, "fields": { "title": { "text": {} } } });
        create_on(&rt, &a, decl);
        let c = a.catalog().collection(1, "notes").unwrap().clone();
        for node in [&a, &b, &third] {
            let on = |s: &&ShardRange| s.placement.contains(&node.node_id());
            assert_eq!(c.shards.iter().filter(on).count(), shards / 3);
        }
        (rt, [a, b, third], c)
    }

    /// The Nodes the Placements of `node`'s first Collection name, if it lists one.
    fn placed(node: &Coordinator) -> Option<BTreeSet<Uuid>> {
        let catalog = node.catalog();
        let c = catalog.collections.first()?;
        Some(c.shards.iter().flat_map(|s| s.placement.clone()).collect())
    }

    #[test]
    fn a_collection_dropped_while_a_node_holding_one_of_its_shards_is_lost_still_in_the_cluster_leaves_the_catalog_and_the_node_is_removed(
    ) {
        let network = InMemoryNetwork::new(0, Faults::default());
        let dirs: Vec<_> = (0..3).map(|_| tempfile::tempdir().unwrap()).collect();
        let (rt, [a, b, third], _) = three_holding_notes(&dirs, &network, 3);
        let idb = b.node_id();
        // B is lost for good, no recovery made: no connection reaches it, and A counts it down.
        let address = a.catalog().nodes[&idb].addr.cluster.clone().unwrap();
        stop(b);
        network.stop(&address);
        eventually("A counts B down", || {
            a.catalog.down().is_some_and(|d| d.contains(&idb))
        });

        // Dropped: A and the third Node report their drop, and A reports B's for it.
        rt.block_on(a.drop_collection("default", "notes")).unwrap();
        eventually("the Collection leaves the Catalog", || {
            [&a, &third]
                .iter()
                .all(|n| n.catalog().collections.is_empty())
        });
        // B, still in the cluster, which no Placement names: drained and removed.
        assert!(third.catalog().nodes.contains_key(&idb));
        rt.block_on(third.drain(idb, true)).unwrap();
        rt.block_on(third.remove(idb, false)).unwrap();
        eventually("B is removed", || {
            [&a, &third].iter().all(|n| {
                let catalog = n.catalog();
                !catalog.nodes.contains_key(&idb) && catalog.removed.contains(&idb)
            })
        });
        assert!(a.not_open().is_empty() && third.not_open().is_empty());
        stop(third);
        stop(a);
    }

    #[test]
    fn a_drop_waits_for_a_node_that_runs_and_one_lost_still_in_the_cluster_removes_its_replica_at_its_return(
    ) {
        let network = InMemoryNetwork::new(0, Faults::default());
        let dirs: Vec<_> = (0..3).map(|_| tempfile::tempdir().unwrap()).collect();
        let (rt, [a, b, third], c) = three_holding_notes(&dirs, &network, 3);
        let idb = b.node_id();
        let only_b = Some(BTreeSet::from([idb]));
        let files = dirs[1].path().join("collections").join(c.id.to_string());
        assert!(files.exists());
        // B stops, and a process at its address answers as B: A counts it down, and B runs.
        let address = a.catalog().nodes[&idb].addr.cluster.clone().unwrap();
        stop(b);
        let key = Some(blake3::hash(b"cluster-key"));
        network.keyed(key).serve(&address, answering_as(idb));
        eventually("A counts B down", || {
            a.catalog.down().is_some_and(|d| d.contains(&idb))
        });

        // Dropped: A and the third Node report their drop; B's is waited for, look after look.
        rt.block_on(a.drop_collection("default", "notes")).unwrap();
        eventually("A and the third Node report their drop", || {
            [&a, &third].iter().all(|n| placed(n) == only_b)
        });
        std::thread::sleep(Duration::from_secs(3));
        for node in [&a, &third] {
            assert_eq!(placed(node), only_b, "B runs: its drop is waited for");
            let state = node.catalog().collections[0].state;
            assert_eq!(state, CollectionState::Dropping);
        }

        // Another Node answers at B's address, as a pod recreated at its name on an empty
        // volume: B is lost, and A reports its drop for it.
        let other = answering_as(Uuid::now_v7());
        network.keyed(key).serve(&address, other);
        eventually("the Collection leaves the Catalog", || {
            [&a, &third]
                .iter()
                .all(|n| n.catalog().collections.is_empty())
        });

        // B returns on its data directory, still in the cluster: it opens nothing of the
        // Collection, and removes its Replica.
        assert!(files.exists());
        let b = open(dirs[1].path(), &network);
        eventually("B removes its Replica", || !files.exists());
        assert!(b.replicas(c.id).is_empty());
        assert!([&a, &b, &third].iter().all(|n| n.not_open().is_empty()));
        stop(b);
        stop(third);
        stop(a);
    }

    /// thoth-ng-yyyx.91: a lost Node still in the cluster whose address takes each call and
    /// answers none holds the Leader's ask for its drop 10 s at each look (20 s over TCP); a Move
    /// whose destination makes no progress is abandoned all the same once it stalls.
    #[test]
    fn a_stalled_move_is_abandoned_on_time_while_a_lost_node_whose_address_answers_nothing_holds_a_drop(
    ) {
        let network = InMemoryNetwork::new(0, Faults::default());
        let dirs: Vec<_> = (0..3).map(|_| tempfile::tempdir().unwrap()).collect();
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        // A leads, abandons a Move that makes no progress for 2 s, and takes two Collections.
        let stall = Duration::from_secs(2);
        let mut config = config(dirs[0].path());
        config.server.move_stall_timeout = stall;
        config.server.max_collections_per_tenant = 2;
        let a = Coordinator::open_on(Arc::new(RealFs), &config, Arc::clone(&network)).unwrap();
        let (b, third) = (
            open(dirs[1].path(), &network),
            open(dirs[2].path(), &network),
        );
        for node in [&b, &third] {
            rt.block_on(node.join(a.node_id().to_string())).unwrap();
        }
        eventually("three voters", || {
            let voters = a.catalog().nodes.values().filter(|n| n.voter).count();
            voters == 3 && [&b, &third].iter().all(|n| !n.catalog.joint())
        });
        for name in ["notes", "other"] {
            create_on(&rt, &a, json!({ "name": name, "shards": 3, "fields": {} }));
        }
        let (ida, idb) = (a.node_id(), b.node_id());
        let notes = a.catalog().collection(1, "notes").unwrap().clone();
        assert!(notes.shards.iter().any(|s| s.placement.contains(&idb)));
        let other = a.catalog().collection(1, "other").unwrap().clone();
        let on_a = other.shards.iter().find(|s| s.primary_replica == Some(ida));
        let on_a = on_a.unwrap().shard_id;

        // B stops, and its address takes each call and answers none: A counts B down.
        let address = a.catalog().nodes[&idb].addr.cluster.clone().unwrap();
        stop(b);
        let nothing: Handler = Arc::new(|_| Box::pin(std::future::pending::<Vec<u8>>()));
        let key = Some(blake3::hash(b"cluster-key"));
        network.keyed(key).serve(&address, nothing);
        eventually("A counts B down", || {
            a.catalog.down().is_some_and(|d| d.contains(&idb))
        });

        // `notes` dropped: A and the third Node report their drop, and B's is waited for.
        rt.block_on(a.drop_collection("default", "notes")).unwrap();
        let placed = |n: &Coordinator| {
            let catalog = n.catalog();
            let c = catalog.collections.iter().find(|c| c.id == notes.id)?;
            Some(c.shards.iter().flat_map(|s| s.placement.clone()).collect())
        };
        let only_b = Some(BTreeSet::from([idb]));
        eventually("A and the third Node report their drop", || {
            [&a, &third].iter().all(|n| placed(n) == only_b)
        });

        // A Move onto B, which makes no progress, is abandoned once it stalls, within a look.
        rt.block_on(a.start_move(other.id, on_a, idb)).unwrap();
        let started = Instant::now();
        eventually("the Move is abandoned", || {
            let catalog = a.catalog();
            let c = catalog.collection(1, "other").unwrap();
            let s = c.shards.iter().find(|s| s.shard_id == on_a).unwrap();
            s.moving.is_none()
        });
        let took = started.elapsed();
        assert!(took < stall * 3, "{took:?}");
        assert_eq!(
            placed(&a),
            only_b,
            "B takes the call: its drop is waited for"
        );
        stop(third);
        stop(a);
    }

    /// Three voters: B and the third joined to A.
    fn three_voters(
        dirs: &[tempfile::TempDir],
        network: &Arc<InMemoryNetwork>,
    ) -> [Arc<Coordinator>; 3] {
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        let a = open(dirs[0].path(), network);
        let (b, third) = (open(dirs[1].path(), network), open(dirs[2].path(), network));
        for node in [&b, &third] {
            rt.block_on(node.join(a.node_id().to_string())).unwrap();
        }
        eventually("three voters", || {
            let voters = a.catalog().nodes.values().filter(|n| n.voter).count();
            voters == 3 && [&b, &third].iter().all(|n| !n.catalog.joint())
        });
        [a, b, third]
    }

    /// Nodes A, the Catalog's Leader, and B, running `release`, and Collection `notes` of the field
    /// `title`, which both list. Each alter B passes to A is held there while the flag is set, and
    /// the version it says it was made from is kept.
    #[allow(clippy::type_complexity)]
    fn altering_through_b(
        dirs: &[tempfile::TempDir; 2],
        release: &str,
    ) -> (
        [Arc<Coordinator>; 2],
        Arc<AtomicBool>,
        Arc<Mutex<Vec<Option<u64>>>>,
    ) {
        let network = InMemoryNetwork::new(0, Faults::default());
        let [a, b] = [&dirs[0], &dirs[1]].map(|d| open_running(d.path(), &network, release));
        let rt = tokio::runtime::Runtime::new().unwrap();
        rt.block_on(b.join(a.node_id().to_string())).unwrap();
        let notes = json!({ "name": "notes", "fields": { "title": {} } });
        let notes = serde_json::from_value(notes).unwrap();
        rt.block_on(a.create_collection("default", notes)).unwrap();
        eventually("B lists the Collection", || {
            b.catalog().collection(1, "notes").is_some()
        });
        let held = Arc::new(AtomicBool::new(false));
        let sent: Arc<Mutex<Vec<_>>> = Arc::default();
        let (holding, reads) = (Arc::clone(&held), Arc::clone(&sent));
        network.wrap(&a.node_id().to_string(), move |handler| {
            Arc::new(move |request: Vec<u8>| {
                let message = ciborium::from_reader(&request[..]);
                let Ok(crate::raft::Message::Change {
                    change: Change::Alter { read, .. },
                    ..
                }) = message
                else {
                    return handler(request);
                };
                lock(&reads).push(read);
                let (handler, holding) = (Arc::clone(&handler), Arc::clone(&holding));
                Box::pin(async move {
                    while holding.load(Ordering::SeqCst) {
                        tokio::time::sleep(Duration::from_millis(10)).await;
                    }
                    handler(request).await
                })
            }) as Handler
        });
        ([a, b], held, sent)
    }

    /// `alter` of the Collection of [`altering_through_b`], sent through `node`.
    fn altered(
        node: &Arc<Coordinator>,
        alter: Value,
    ) -> std::thread::JoinHandle<Result<(), ApiError>> {
        let node = Arc::clone(node);
        let alter = serde_json::from_value(alter).unwrap();
        std::thread::spawn(move || {
            let rt = tokio::runtime::Runtime::new().unwrap();
            rt.block_on(node.alter_collection("default", "notes", alter))
                .map(drop)
        })
    }

    /// thoth-ng-5eyq.105: of two alters that cross, sent through two Nodes, each made on the
    /// Collection of before the other, the one committed last undid the other, both answered 200.
    /// It is made anew on the Collection the other left, and both are kept.
    #[test]
    fn of_two_alters_that_cross_the_later_is_made_on_what_the_other_left() {
        let dirs = [(); 2].map(|()| tempfile::tempdir().unwrap());
        let ([a, b], held, sent) = altering_through_b(&dirs, crate::catalog::RELEASE);
        held.store(true, Ordering::SeqCst);
        let through_b = altered(&b, json!({ "put_fields": { "body": {} } }));
        eventually("B's alter has reached A", || !lock(&sent).is_empty());
        let both = json!({ "put_fields": { "kind": {} }, "drop_fields": ["title"] });
        let through_a = altered(&a, both);
        let notes = |node: &Arc<Coordinator>| node.catalog().collection(1, "notes").cloned();
        eventually("A's alter is committed", || {
            notes(&a).unwrap().fields.contains_key("kind")
        });
        held.store(false, Ordering::SeqCst);
        through_b.join().unwrap().unwrap();
        through_a.join().unwrap().unwrap();
        for node in [&a, &b] {
            let c = notes(node).unwrap();
            let fields: Vec<&str> = c.fields.keys().map(String::as_str).collect();
            assert_eq!(fields, ["body", "kind"], "{:?}", lock(&sent));
            assert_eq!(c.dropped_fields, BTreeSet::from(["title".to_string()]));
        }
        stop(b);
        stop(a);
    }

    /// Below the cluster level that records it, an alter names no version: a Node of an earlier
    /// release would pass over it, and apply the alter the others refuse.
    #[test]
    fn an_alter_names_the_version_it_was_made_from_from_the_cluster_level_that_reads_it_on() {
        for (release, named) in [("0.0.3", false), (crate::catalog::RELEASE, true)] {
            let dirs = [(); 2].map(|()| tempfile::tempdir().unwrap());
            let ([a, b], _, sent) = altering_through_b(&dirs, release);
            let read = b.catalog().collection(1, "notes").unwrap().version;
            let body = altered(&b, json!({ "put_fields": { "body": {} } }));
            body.join().unwrap().unwrap();
            assert_eq!(*lock(&sent), [named.then_some(read)], "{release}");
            stop(b);
            stop(a);
        }
    }

    /// thoth-ng-5eyq.106: calls through B, which has yet to apply what was just changed through A.
    /// Each was answered from the Catalog B held: a create with the Collection dropped since, an
    /// alter and a drain that change nothing of it as done, nothing committed, and a request naming
    /// a field declared since with a final 400. The first three are answered from the Catalog as A
    /// left it; the last is 503 until B knows, and 400 then for a field nobody declared.
    #[test]
    fn a_node_behind_the_catalog_answers_nothing_from_what_it_was() {
        let dirs = [(); 2].map(|()| tempfile::tempdir().unwrap());
        let network = InMemoryNetwork::new(0, Faults::default());
        let [a, b] = [&dirs[0], &dirs[1]].map(|d| {
            let mut config = config(d.path());
            config.server.max_collections_per_tenant = 2;
            Coordinator::open_on(Arc::new(RealFs), &config, Arc::clone(&network)).unwrap()
        });
        let rt = tokio::runtime::Runtime::new().unwrap();
        rt.block_on(b.join(a.node_id().to_string())).unwrap();
        // B applies nothing while `held`; `asked` counts the barriers it passes to A.
        let held = Arc::new(AtomicBool::new(false));
        let asked = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        for node in [&a, &b] {
            let (held, asked) = (Arc::clone(&held), Arc::clone(&asked));
            network.wrap(&node.node_id().to_string(), move |handler| {
                Arc::new(
                    move |request: Vec<u8>| -> Pin<Box<dyn Future<Output = Vec<u8>> + Send>> {
                        let message = ciborium::from_reader(&request[..]);
                        if let Ok(crate::raft::Message::Change {
                            change: Change::Dropped { id, .. },
                            ..
                        }) = message
                        {
                            asked.fetch_add(usize::from(id.is_nil()), Ordering::SeqCst);
                        }
                        let append = matches!(message, Ok(crate::raft::Message::Append(..)));
                        let (handler, held) = (Arc::clone(&handler), Arc::clone(&held));
                        Box::pin(async move {
                            while append && held.load(Ordering::SeqCst) {
                                tokio::time::sleep(Duration::from_millis(10)).await;
                            }
                            handler(request).await
                        })
                    },
                ) as Handler
            });
        }
        let decl = |name: &str| -> crate::coordinator::CollectionDecl {
            serde_json::from_value(json!({ "name": name, "fields": { "title": {} } })).unwrap()
        };
        // Both on A, so that no call through A waits for B.
        let idb = b.node_id();
        rt.block_on(a.drain(idb, true)).unwrap();
        let made = ["gone", "notes"].map(|name| {
            rt.block_on(a.create_collection("default", decl(name)))
                .unwrap()
        });
        let listed = |node: &Arc<Coordinator>, name| node.catalog().collection(1, name).cloned();
        for name in ["gone", "notes"] {
            eventually("B lists it", || listed(&b, name).is_some());
        }
        rt.block_on(a.drain(idb, false)).unwrap();
        // `call` through B, begun after `change` through A and before B applied it.
        let behind = |change: &dyn Fn(), call: Box<dyn FnOnce() + Send>| {
            held.store(true, Ordering::SeqCst);
            change();
            let before = asked.load(Ordering::SeqCst);
            let call = std::thread::spawn(call);
            eventually("B asked A, or answered", || {
                call.is_finished() || asked.load(Ordering::SeqCst) > before
            });
            held.store(false, Ordering::SeqCst);
            call.join().unwrap();
        };

        let anew = Arc::new(Mutex::new(None));
        let (node, answer, gone) = (Arc::clone(&b), Arc::clone(&anew), decl("gone"));
        behind(
            &|| {
                rt.block_on(a.drop_collection("default", "gone")).unwrap();
                eventually("A dropped it", || listed(&a, "gone").is_none());
            },
            Box::new(move || {
                let rt = tokio::runtime::Runtime::new().unwrap();
                *lock(&answer) = Some(rt.block_on(node.create_collection("default", gone)));
            }),
        );
        let anew = lock(&anew).take().unwrap().unwrap();
        assert_ne!(anew.id, made[0].id, "the Collection dropped");
        assert_eq!(listed(&a, "gone").unwrap().id, anew.id);

        // B is asked for the declaration it lists still.
        let filtered = || {
            let title = &listed(&a, "notes").unwrap().fields["title"];
            title.filter
        };
        let node = Arc::clone(&b);
        behind(
            &|| {
                let filter = json!({ "put_fields": { "title": { "filter": true } } });
                altered(&a, filter).join().unwrap().unwrap();
                assert!(filtered());
            },
            Box::new(move || {
                let plain = json!({ "put_fields": { "title": {} } });
                altered(&node, plain).join().unwrap().unwrap();
            }),
        );
        assert!(!filtered(), "the alter through B is lost");

        let draining = || a.catalog().nodes[&idb].state == crate::catalog::NodeState::Draining;
        let node = Arc::clone(&b);
        behind(
            &|| {
                rt.block_on(a.drain(idb, true)).unwrap();
                assert!(draining());
            },
            Box::new(move || {
                let rt = tokio::runtime::Runtime::new().unwrap();
                rt.block_on(node.drain(idb, false)).unwrap();
            }),
        );
        assert!(!draining(), "the mark B was asked to take away stays");

        // Each kind of request that names a field, by what refuses it.
        let naming = |field: &str| -> [Result<(), ApiError>; 4] {
            let at = ("default", "notes");
            let fields = json!({ "fields": { field: "x" } });
            let documents = json!({ "documents": [{ "pk": "b", "fields": { field: "x" } }] });
            let search =
                json!({ "text": { "query": "x", "fields": [{ "field": field }] }, "top_k": 1 });
            let filter = json!({ "eq": { "field": field, "value": "none" } });
            let (put, search, filter) = (
                serde_json::from_value(fields).unwrap(),
                serde_json::from_value(search).unwrap(),
                serde_json::from_value(filter).unwrap(),
            );
            let documents = documents.to_string();
            rt.block_on(async {
                [
                    (b.put_document((at.0, at.1, "a"), None, put).await).map(drop),
                    (b.put_documents(at, None, documents.as_bytes()).await).map(drop),
                    (b.search(at, search).await).map(drop),
                    (b.submit_delete_job(at, None, filter).await).map(drop),
                ]
            })
        };
        held.store(true, Ordering::SeqCst);
        let body = json!({ "put_fields": { "body": { "text": {}, "filter": true } } });
        altered(&a, body).join().unwrap().unwrap();
        eventually("B hears A no more", || !b.catalog.speaks_blocking());
        for refused in naming("body") {
            let unsaid = matches!(refused, Err(ApiError::ClusterUnavailable(_)));
            assert!(unsaid, "{refused:?}");
        }
        held.store(false, Ordering::SeqCst);
        eventually("B serves the field", || {
            naming("body").iter().all(Result::is_ok)
        });
        eventually("a field never declared is refused for good", || {
            let refused = naming("never");
            (refused.iter()).all(|r| matches!(r, Err(ApiError::InvalidRequest(_))))
        });
        // So B speaks for the Catalog. What a codec of before the alter refuses, as a Node has until
        // its reconcile took the alter up, is not refused for good all the same.
        let now = listed(&b, "notes").unwrap();
        let of_before = crate::codec::Codec::new(&Default::default(), &[]);
        let refused = Err::<(), _>(ApiError::InvalidRequest("refused".into()));
        let judged = rt.block_on(b.judged(&now, &of_before, refused));
        let unsaid = matches!(judged, Err(ApiError::ClusterUnavailable(_)));
        assert!(unsaid, "{judged:?}");
        stop(b);
        stop(a);
    }

    /// thoth-ng-5eyq.106: a Leader cut off from the other voters leads still as far as it knows,
    /// though they may have elected another and changed the Catalog since: it answers neither that
    /// a Collection exists nor that an alter changes nothing, 503, though its Catalog says so.
    #[test]
    fn a_leader_cut_off_answers_neither_a_create_nor_an_alter_from_its_catalog() {
        let network = InMemoryNetwork::new(0, Faults::default());
        let dirs = [(); 3].map(|()| tempfile::tempdir().unwrap());
        let nodes = three_voters(&dirs, &network);
        let rt = tokio::runtime::Runtime::new().unwrap();
        let notes = || -> crate::coordinator::CollectionDecl {
            serde_json::from_value(json!({ "name": "notes", "fields": { "title": {} } })).unwrap()
        };
        rt.block_on(nodes[0].create_collection("default", notes()))
            .unwrap();
        let led = nodes[0].catalog.leader().unwrap();
        let leader = nodes.iter().find(|n| n.node_id() == led).unwrap();
        eventually("the Leader lists it", || {
            leader.catalog().collection(1, "notes").is_some()
        });
        let calls = || {
            let same = json!({ "put_fields": { "title": {} } });
            let same = serde_json::from_value(same).unwrap();
            rt.block_on(async {
                tokio::join!(
                    leader.create_collection("default", notes()),
                    leader.alter_collection("default", "notes", same),
                )
            })
        };
        let (create, alter) = calls();
        assert_eq!(create.unwrap().id, alter.unwrap().id);
        for other in nodes.iter().filter(|n| n.node_id() != led) {
            network.partition(&led.to_string(), &other.node_id().to_string());
        }
        let (create, alter) = calls();
        for refused in [create, alter] {
            let unsaid = matches!(refused, Err(ApiError::ClusterUnavailable(_)));
            assert!(unsaid, "{refused:?}");
        }
        network.heal();
        nodes.into_iter().for_each(stop);
    }

    /// Collection `name`, of one Shard of `data_replicas` Data Replicas and the field `title`,
    /// committed through the first Node's Catalog with `field_ids` (`None`: a Collection of
    /// before), as every Node holds it.
    fn created(
        nodes: &[Arc<Coordinator>; 3],
        name: &str,
        data_replicas: u32,
        field_ids: Option<std::collections::BTreeMap<String, u16>>,
    ) -> Collection {
        let title = ("title".to_string(), crate::catalog::FieldDecl::default());
        let collection = Collection {
            tenant_id: 1,
            name: name.into(),
            id: Uuid::now_v7(),
            state: CollectionState::Active,
            shards: crate::catalog::shard_ranges(1),
            fields: std::collections::BTreeMap::from([title]),
            dropped_fields: Default::default(),
            field_ids,
            active: Vec::new(),
            reported: Default::default(),
            codebooks: Default::default(),
            version: 0,
            data_replicas,
            search_replicas: None,
            activation_replicas: None,
        };
        let max_collections = u32::MAX;
        let create = Change::Create {
            collection,
            max_collections,
        };
        nodes[0].catalog.commit(create).unwrap();
        eventually("every Node holds it", || {
            nodes
                .iter()
                .all(|n| n.catalog().collection(1, name).is_some())
        });
        nodes[0].catalog().collection(1, name).unwrap().clone()
    }

    /// thoth-ng-5eyq.79: an alter of Collection `name` sent through `node`, cut off from every
    /// other Node of `network` since its reconcile took up a Replica, is answered 503 within its
    /// request deadline, where it waited behind that reconcile for a Catalog Leader; then the
    /// network heals.
    fn answered_cut_off(network: &InMemoryNetwork, node: &Arc<Coordinator>, name: &str) {
        let (sent, answer) = std::sync::mpsc::channel();
        let (altering, name) = (Arc::clone(node), name.to_string());
        std::thread::spawn(move || {
            let rt = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .unwrap();
            let body = ("body".to_string(), crate::catalog::FieldDecl::default());
            let alter = super::super::CollectionAlter {
                put_fields: std::collections::BTreeMap::from([body]),
                drop_fields: BTreeSet::new(),
            };
            let altered = altering.alter_collection("default", &name, alter);
            let _ = sent.send(rt.block_on(altered).map(drop));
        });
        let answered = answer.recv_timeout(node.server.request_deadline);
        network.heal();
        let answered =
            answered.expect("an alter through the Node cut off answered within its deadline");
        assert!(
            matches!(answered, Err(ApiError::ClusterUnavailable(_))),
            "{answered:?}"
        );
    }

    /// thoth-ng-5eyq.69 and .79: the field dictionary of a Collection of before, which its
    /// Replica on the Node holding its local copy waits for to open there, is asked again while
    /// no Catalog Leader commits it, past the 10 s a change made under `changes` waits, which
    /// left it not open until a restart; and asked out of `changes`, so an alter sent through
    /// that Node meanwhile is answered within its deadline, where it waited for a Catalog
    /// Leader as long as the Node was cut off. Meanwhile its Replica there is not opened and
    /// the Node is not ready, naming the dictionary it waits for.
    #[test]
    fn a_collection_of_before_records_its_field_dictionary_once_a_catalog_leader_answers_again_holding_no_change_meanwhile(
    ) {
        let network = InMemoryNetwork::new(0, Faults::default());
        let dirs: Vec<_> = (0..3).map(|_| tempfile::tempdir().unwrap()).collect();
        let nodes = three_voters(&dirs, &network);
        // No reconcile takes it up before its local copy is written and its Node cut off.
        let held: Vec<_> = nodes.iter().map(|n| lock(&n.changes)).collect();
        let c = created(&nodes, "before", 1, None);
        let placed = |n: &Arc<Coordinator>| c.shards[0].placement.contains(&n.node_id());
        let at = nodes.iter().position(placed).unwrap();
        let dir = dirs[at].path().join("collections").join(c.id.to_string());
        let local = thoth_engine::fields::FieldDictionaryStore::open(
            Arc::new(RealFs),
            &dir.join("fields"),
            1,
            c.id.as_u128(),
        );
        local.unwrap().extend(&["title".to_string()]).unwrap();
        let holder = &nodes[at];
        for other in nodes.iter().filter(|n| !placed(n)) {
            network.partition(&holder.node_id().to_string(), &other.node_id().to_string());
        }
        drop(held);
        // Its reconcile takes the Collection up.
        std::thread::sleep(Duration::from_secs(1));
        within(
            Duration::from_secs(20),
            "the Node waiting for its field dictionary",
            || holder.waiting() == ["Collection `before`'s field dictionary"],
        );
        assert!(!lock(&holder.hosts).contains_key(&c.id));
        answered_cut_off(&network, holder, "before");
        eventually("its field dictionary recorded and its Replica open", || {
            let recorded = |n: &Arc<Coordinator>| {
                let c = n.catalog().collection(1, "before").cloned();
                c.is_some_and(|c| c.field_ids.is_some())
            };
            nodes.iter().all(recorded) && lock(&holder.hosts).contains_key(&c.id)
        });
        assert_eq!(holder.waiting(), Vec::<String>::new());
        let [a, b, third] = nodes;
        stop(b);
        stop(third);
        stop(a);
    }

    /// thoth-ng-5eyq.79: a Node that committed no timing for its Replication groups decides it
    /// as its first Replica opens, on the groups' runtime, asking until a Catalog Leader commits
    /// it, not in the reconcile that starts the Replica, under `changes`: so an alter sent
    /// through it meanwhile, of a Collection of one copy, is answered within its deadline, where
    /// it waited for a Catalog Leader as long as the Node was cut off. Meanwhile the Node is not
    /// ready, naming the timing it waits for; then its group runs the timing committed.
    #[test]
    fn a_node_that_committed_no_timing_decides_it_as_its_replica_opens_holding_no_change_meanwhile()
    {
        let network = InMemoryNetwork::new(0, Faults::default());
        let dirs: Vec<_> = (0..3).map(|_| tempfile::tempdir().unwrap()).collect();
        let nodes = three_voters(&dirs, &network);
        let third = &nodes[2];
        // The Collection of one copy the Node cut off alters.
        created(&nodes, "other", 1, Some(Default::default()));
        // Its reconcile takes the replicated Collection up only once it is cut off.
        let held = lock(&third.changes);
        let c = created(&nodes, "replicated", 3, Some(Default::default()));
        let id = third.node_id();
        assert!(!third.catalog().heartbeats_in_use.contains_key(&id));
        for other in &nodes[..2] {
            network.partition(&id.to_string(), &other.node_id().to_string());
        }
        drop(held);
        std::thread::sleep(Duration::from_secs(1));
        within(
            Duration::from_secs(20),
            "the Node waiting for its timing",
            || third.waiting() == ["the Replication groups' timing"],
        );
        answered_cut_off(&network, third, "other");
        eventually("its timing committed and its Replica running", || {
            let committed = third.catalog().heartbeats_in_use.contains_key(&id);
            committed && third.groups.replica(c.identity(0)).is_ok()
        });
        let committed = third.catalog().heartbeats_in_use[&id];
        assert_eq!(third.groups.timing(), Some(committed));
        let replica = third.groups.replica(c.identity(0)).unwrap();
        let config = replica.raft().config().clone();
        assert_eq!(config.heartbeat_interval, committed.heartbeat_ms);
        assert_eq!(third.waiting(), Vec::<String>::new());
        let [a, b, third] = nodes;
        stop(b);
        stop(third);
        stop(a);
    }

    /// Shard 0 of `c`, on A alone, reset onto B once A is cut off, with B cut at the `point` the
    /// reset next reaches; B then restarts on what the cut left. A third Node joined first, the
    /// call made through it, or, `recovered`, none did and B was recovered the only voter, A
    /// named lost, the call made on B, alone in its Catalog. The Shard is reset, or not and then
    /// by the call made again: B the Primary Replica under the next Primary term, the Shard
    /// empty but for that term's one marker; never an open Replica on B under A's Primary term.
    fn reset_cut_then_restart(point: &str, recovered: bool) {
        let what = format!("B cut at {point}, recovered: {recovered}");
        let network = InMemoryNetwork::new(0, Faults::default());
        let dirs: Vec<_> = (0..3).map(|_| tempfile::tempdir().unwrap()).collect();
        let fault = Arc::new(FaultFs::new(Arc::new(RealFs)));
        let tap = Arc::new(Tap::default());
        let fs: [Arc<dyn Fs>; 2] = [Arc::new(RealFs), fault.clone()];
        let (moving, third) = match recovered {
            true => (moving(&dirs[..2], &network, fs, &tap, NEVER), None),
            false => {
                let (moving, third) = moving_with_a_third(&dirs, &network, fs, &tap);
                (moving, Some(third))
            }
        };
        let Moving {
            rt,
            a,
            mut b,
            c,
            pks,
            ..
        } = moving;
        let (identity, term) = (c.identity(0), c.shards[0].primary_term);
        let (ida, idb) = (a.node_id(), b.node_id());
        let at = (c.id, c.shards[0].shard_id);
        match &third {
            Some(third) => drop(cut_off(a, &network, [&b, third])),
            None => {
                let address = a.catalog().nodes[&ida].addr.cluster.clone().unwrap();
                stop(a);
                network.stop(&address);
                let lost = BTreeSet::from([ida]);
                eventually("B is recovered", || {
                    rt.block_on(b.recover(lost.clone(), true)).is_ok()
                });
                eventually("B leads", || b.catalog.leader() == Some(b.node_id()));
            }
        }
        fault.arm_crash_point_at(point, fault.crash_point_hits(point) + 1);
        // Its answer is whatever the cut leaves; made again while refused before it, as when the
        // Leader is slow to answer on a loaded machine.
        let resetting = {
            let (node, fault) = (Arc::clone(third.as_ref().unwrap_or(&b)), Arc::clone(&fault));
            std::thread::spawn(move || {
                let rt = tokio::runtime::Builder::new_current_thread()
                    .enable_all()
                    .build()
                    .unwrap();
                loop {
                    let answer = reset(&rt, &node, Some(MANAGEMENT), at, (idb, true));
                    if answer.0.is_success() || fault.crashed() {
                        return answer;
                    }
                    std::thread::sleep(Duration::from_millis(100));
                }
            })
        };
        eventually(&what, || fault.crashed());
        // A call on B holds it until answered.
        let mut resetting = Some(resetting);
        if recovered {
            let _ = resetting.take().unwrap().join().unwrap();
        }
        stop(b);
        b = open_tapped(fault.recover(), dirs[1].path(), &network, &tap);
        // Reset or not: B's Replica, if open, the Primary Replica under the next Primary term, as
        // its Catalog places it, never under A's.
        let held = b.service.shard(identity).ok().map(|r| r.shard.replica());
        let primary = ReplicaState {
            role: ReplicaRole::PrimaryReplica,
            primary_term: term + 1,
        };
        assert!(held.is_none() || held == Some(primary), "{what}: {held:?}");
        let placed = b.catalog().collections[0].shards[0].primary_replica;
        assert!(held.is_none() || placed == Some(idb), "{what}");
        if let Some(resetting) = resetting {
            let _ = resetting.join().unwrap();
        }
        let node = third.as_ref().unwrap_or(&b);
        let only_b = BTreeSet::from([idb]);
        eventually(&what, || {
            node.catalog().collections[0].shards[0].placement == only_b
                || reset(&rt, node, Some(MANAGEMENT), at, (idb, true))
                    .0
                    .is_success()
        });
        let nodes: Vec<_> = [&b].into_iter().chain(&third).collect();
        let replica = placed_alone(&nodes, &b, (&c, term + 1), &what);
        reset_empty(&replica, &pks, term + 1, &what);
        assert!(b.not_open().is_empty(), "{what}");
        drop(replica);
        if let Some(third) = third {
            stop(third);
        }
        stop(b);
    }

    #[test]
    fn a_reset_cut_at_its_catalog_change_or_at_its_node_s_marker_is_made_or_not_and_names_one_primary_replica_a_primary_term(
    ) {
        // B's Raft log write of the change, cut before it is in place, as the Leader or a
        // follower of three voters, and as the only voter, which leaves it uncommitted; B's
        // marker written and its role not published.
        for (point, recovered) in [
            ("catalog.synced", false),
            ("replica.fenced", false),
            ("catalog.synced", true),
        ] {
            reset_cut_then_restart(point, recovered);
        }
    }
}

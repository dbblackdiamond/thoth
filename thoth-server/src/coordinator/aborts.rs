//! Abandoning a Move (clustering design section 8): by an operator's call, or by the Leader once
//! the Move's destination has made no progress for `server.move_stall_timeout`, which at the
//! catch-up runs only while the source is up: the copy may be the Shard's only one. Either way one
//! Catalog change ([`Change::AbortMove`]) takes the destination out of the Shard's Placement and
//! the Move off the Shard, its source the Primary Replica again, at the catch-up under a Primary
//! term two above, past the one its hand-over may have taken. Then each Node's reconcile cleans
//! up: the source, which took the Shard's writes until any hand-over's fence, takes them again
//! and releases the Move's pin (`moves.rs`), the destination removes what it copied
//! (`Coordinator::retire`). A Move handed over only finishes.
use super::{lock, ApiError, Coordinator};
use crate::catalog::{Catalog, CatalogError, Change, CollectionState, Move, MoveStep};
use crate::shard_service::ShardClient;
use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;
use std::time::{Duration, Instant};
use thoth_engine::log::ShardIdentity;
use uuid::Uuid;

/// The Collection, the Shard and the Move `move_id` of an active Collection of `catalog`, if a
/// Shard lists it.
fn listed(catalog: &Catalog, move_id: u64) -> Option<(Uuid, u32, Move)> {
    let active = catalog.collections.iter();
    let active = active.filter(|c| c.state == CollectionState::Active);
    let mut shards = active.flat_map(|c| c.shards.iter().map(move |s| (c.id, s)));
    shards.find_map(|(id, s)| {
        let m = s.moving.clone().filter(|m| m.id == move_id)?;
        Some((id, s.shard_id, m))
    })
}

/// Per Move the Leader watches, the last progress its destination answered, and when that
/// answer changed or the Leader first saw the Move.
type Seen = BTreeMap<u64, (Option<u64>, Instant)>;

impl Coordinator {
    /// Abandons Move `move_id` (`DELETE /cluster/moves/{id}`) and returns once its source holds
    /// the abort: the Shard's writes taken, the Move's pin released. 404 for a Move this
    /// Node's Catalog does not list; [`ApiError::MoveRefused`] for one handed over, which only
    /// finishes; 503 when no Leader commits the change, or the source does not report it within
    /// nine tenths of the request deadline, the Move abandoned.
    pub async fn abort_move(self: &Arc<Self>, move_id: u64) -> Result<(), ApiError> {
        let until = Instant::now() + self.server.request_deadline * 9 / 10;
        let this = Arc::clone(self);
        let aborted = tokio::task::spawn_blocking(move || {
            let (source, version) = {
                let _change = lock(&this.changes);
                let catalog = this.catalog.snapshot();
                let (id, shard, m) = listed(&catalog, move_id)
                    .ok_or_else(|| ApiError::NotFound(format!("no Move {move_id} is under way")))?;
                let abort = Change::AbortMove { id, shard, move_id };
                let version = this.catalog.commit(abort).map_err(|e| match e {
                    CatalogError::Refused(why) => ApiError::MoveRefused(why),
                    CatalogError::Unavailable(why) => ApiError::ClusterUnavailable(why),
                    e => ApiError::Internal(format!("aborting a Move: {e}")),
                })?;
                this.reconcile_placed();
                (m.source, version)
            };
            // This Node's own reconcile ran above; it reports no version while a Shard is not open.
            let held_here = source != this.node_id() || this.catalog.reconciled() >= version;
            let late = this.catalog.unreconciled([source], version, until);
            match held_here && late.is_empty() {
                true => Ok(()),
                false => Err(ApiError::ClusterUnavailable(format!(
                    "Move {move_id} is abandoned, and its source, Node {source}, does not hold the abort yet; it takes the Shard's writes again once it does"
                ))),
            }
        });
        aborted
            .await
            .map_err(|e| ApiError::Internal(e.to_string()))?
    }

    /// How far Move `move_id` has gone on this Node, its destination: 0 while no thread of it
    /// runs here ([`ShardRequest::MoveProgress`]).
    ///
    /// [`ShardRequest::MoveProgress`]: crate::shard_service::ShardRequest::MoveProgress
    pub(super) fn move_progress(&self, move_id: u64) -> u64 {
        lock(&self.bootstraps)
            .get(&move_id)
            .map_or(0, |c| c.progress)
    }

    /// Starts the thread on which this Node, while it leads, abandons each Move whose
    /// destination makes no progress for `server.move_stall_timeout` ([`Self::look_for_stalls`]),
    /// looking every quarter of it, at most every 5 s. A Node that becomes the Leader starts each
    /// Move's clock afresh, so a change of Leader delays an abort and never hastens one.
    pub(super) fn watch_stalls(self: &Arc<Self>) {
        let this = Arc::downgrade(self);
        let every = (self.server.move_stall_timeout / 4).min(Duration::from_secs(5));
        let watch = move || {
            let rt = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .expect("a runtime for the Move stall thread");
            let mut seen = Seen::new();
            loop {
                {
                    let Some(this) = this.upgrade() else { return };
                    if this.stopping().is_some() {
                        return;
                    }
                    match this.catalog.leader() == Some(this.node_id()) {
                        true => this.look_for_stalls(&rt, every, &mut seen),
                        false => seen.clear(),
                    }
                }
                std::thread::sleep(every);
            }
        };
        let thread = std::thread::Builder::new().name("thoth-move-stalls".into());
        thread.spawn(watch).expect("a thread for the Move stalls");
    }

    /// One look, on the Leader: asks the destination of each Move listed before its hand-over
    /// how far it has gone, waiting at most `wait`, and abandons each whose answer has not
    /// changed, or which has not answered, for `server.move_stall_timeout` since this Node first
    /// saw it ([`Seen`]). The clock of a Move at its catch-up whose source is down, or out of
    /// the cluster, starts afresh at each look: its destination holds the whole Shard but the
    /// source's tail, which may be the Shard's only copy.
    fn look_for_stalls(&self, rt: &tokio::runtime::Runtime, wait: Duration, seen: &mut Seen) {
        let Some(down) = self.catalog.down_here() else {
            return;
        };
        let catalog = self.catalog.snapshot();
        let mut watched = BTreeSet::new();
        let active = catalog.collections.iter();
        let active = active.filter(|c| c.state == CollectionState::Active);
        for (c, at) in active.flat_map(|c| (0..c.shards.len()).map(move |at| (c, at))) {
            let (id, shard) = (c.id, c.shards[at].shard_id);
            let m = c.shards[at].moving.as_ref();
            let Some(m) = m.filter(|m| m.step != MoveStep::HandedOver) else {
                continue;
            };
            let move_id = m.id;
            watched.insert(move_id);
            let progress = self.progress_of(rt, wait, &catalog, c.identity(at), m);
            let now = Instant::now();
            let (last, since) = seen.entry(move_id).or_insert((progress, now));
            if progress.is_some() && progress != *last {
                (*last, *since) = (progress, now);
            }
            let gone = down.contains(&m.source) || !catalog.nodes.contains_key(&m.source);
            if m.step == MoveStep::CatchUp && gone {
                *since = now;
            }
            let stalled = now.duration_since(*since);
            if stalled < self.server.move_stall_timeout {
                continue;
            }
            let _change = lock(&self.changes);
            let abort = Change::AbortMove { id, shard, move_id };
            match self.catalog.commit(abort) {
                Ok(_) => {
                    tracing::warn!(collection_id = %id, shard, move_id, destination = %m.destination, ?stalled, "a Move whose destination made no progress is abandoned");
                    self.reconcile_placed();
                }
                Err(e) => {
                    tracing::warn!(collection_id = %id, shard, move_id, error = ?e, "a stalled Move is not abandoned yet")
                }
            }
        }
        seen.retain(|id, _| watched.contains(id));
    }

    /// The progress the destination of Move `m` of Shard `identity` answers within `wait`; none
    /// from a destination not reached.
    fn progress_of(
        &self,
        rt: &tokio::runtime::Runtime,
        wait: Duration,
        catalog: &Catalog,
        identity: ShardIdentity,
        m: &Move,
    ) -> Option<u64> {
        if m.destination == self.node_id() {
            return Some(self.move_progress(m.id));
        }
        let to = catalog.nodes.get(&m.destination)?.addr.cluster.clone()?;
        let client = ShardClient::new(Arc::clone(&self.transport), &to);
        let asked = client.move_progress(identity, m.id);
        rt.block_on(async { tokio::time::timeout(wait, asked).await })
            .ok()?
            .ok()
    }
}

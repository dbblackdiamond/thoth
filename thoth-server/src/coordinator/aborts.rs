//! Abandoning a Move (clustering design section 8): by an operator's call, or by the Leader once
//! the Move's destination has made no progress for `server.move_stall_timeout`, which at the
//! catch-up runs only while the source is up: the copy may be the Shard's only one. Either way one
//! Catalog change ([`Change::AbortMove`]) takes the destination out of the Shard's Placement and
//! the Move off the Shard, its source the Primary Replica again, at the catch-up under a Primary
//! term two above, past the one its hand-over may have taken. Then each Node's reconcile cleans
//! up: the source, which took the Shard's writes until any hand-over's fence, takes them again
//! and releases the Move's pin (`moves.rs`), the destination removes what it copied
//! (`Coordinator::retire`). A Move handed over only finishes.
//!
//! A Move at its catch-up whose source is lost for good is ended otherwise, by an operator's
//! call only: one Catalog change ([`Change::PromoteMove`]) makes its destination's copy the
//! Primary Replica, under a Primary term two above too, and takes the source out of the
//! Placement (section 13.3). It is lossy, so it is refused while the source may run: unless the
//! Leader counts the source down, or the Catalog lists it no more, and no connection to its
//! cluster address is made, or another Node answers there, as the recovery call tells a lost
//! Node (`catalog/recover.rs`). The
//! destination's reconcile then makes its Replica the Primary Replica, its marker first
//! (`moves.rs`), and the source's removes its Replica if it returns. Unconfirmed, the call makes
//! the same checks and stops before the change, answering what the promotion would keep.
use super::{lock, ApiError, Coordinator};
use crate::catalog::{Catalog, CatalogError, Change, Collection, CollectionState, Move, MoveStep};
use crate::raft;
use crate::shard_service::ShardClient;
use crate::transport::CallError;
use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;
use std::time::{Duration, Instant};
use thoth_engine::log::ShardIdentity;
use uuid::Uuid;

/// The active Collection of `catalog`, the position of its Shard and the Move `move_id`, if a
/// Shard lists it.
fn listed(catalog: &Catalog, move_id: u64) -> Option<(&Collection, usize, Move)> {
    let active = catalog.collections.iter();
    let active = active.filter(|c| c.state == CollectionState::Active);
    let mut shards = active.flat_map(|c| (0..c.shards.len()).map(move |at| (c, at)));
    shards.find_map(|(c, at)| {
        let m = c.shards[at].moving.clone().filter(|m| m.id == move_id)?;
        Some((c, at, m))
    })
}

fn unlisted(move_id: u64) -> ApiError {
    ApiError::NotFound(format!("no Move {move_id} is under way"))
}

fn commit_error(e: CatalogError) -> ApiError {
    match e {
        CatalogError::Refused(why) => ApiError::MoveRefused(why),
        CatalogError::Unavailable(why) => ApiError::ClusterUnavailable(why),
        e => ApiError::Internal(format!("ending a Move: {e}")),
    }
}

/// What the promotion of a Move's copy keeps ([`Coordinator::promote_move`]).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Promotion {
    /// The Seq the destination holds: every write the source acknowledged through it is kept,
    /// every one past it lost.
    pub held: u64,
    /// When the destination last appended a part of the source's log, or ended its copy, on its
    /// clock, in ms since the Unix epoch; if it has not since its start, the commit time the last
    /// Batch it holds carries, on the source's clock; none while it holds no Batch.
    pub appended_at_ms: Option<u64>,
    /// Whether the copy is promoted, rather than the promotion only reported.
    pub promoted: bool,
}

/// Per Move the Leader watches, the last progress its destination answered, and when that
/// answer changed or the Leader first saw the Move.
type Seen = BTreeMap<u64, (Option<u64>, Instant)>;

impl Coordinator {
    /// Abandons Move `move_id` (`DELETE /cluster/moves/{id}`) and returns once its source holds
    /// the abort: the Shard's writes taken, or, by a source fenced of a Collection of more than
    /// one Replica, taken once it has waited out its lease (`hold_move`), the Move's pin
    /// released. 404 for a Move this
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
                let (c, at, m) = listed(&catalog, move_id).ok_or_else(|| unlisted(move_id))?;
                let (id, shard) = (c.id, c.shards[at].shard_id);
                let abort = Change::AbortMove { id, shard, move_id };
                let version = this.catalog.commit(abort).map_err(commit_error)?;
                this.reconcile_placed();
                (m.source, version)
            };
            match this.holds(source, version, until) {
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

    /// Whether `node` reports it has reconciled Catalog `version`, asked again until `until`;
    /// this Node, once its own reconcile ran, which reports no version while a Shard is not
    /// open. Blocking.
    pub(super) fn holds(&self, node: Uuid, version: u64, until: Instant) -> bool {
        let held_here = node != self.node_id() || self.catalog.reconciled() >= version;
        held_here && (self.catalog.unreconciled([node], version, until)).is_empty()
    }

    /// Promotes the copy of Move `move_id`, at its catch-up, whose source is lost
    /// (`POST /cluster/moves/{id}/promote`, clustering design section 13.3), and returns the Seq
    /// its destination held, every write the source acknowledged through it kept and every one
    /// past it lost, and when the destination last appended a part of the log, once the
    /// destination holds the promotion: a copy of a Shard of more than one Replica takes writes
    /// once it has waited out its lease then (`hold_move`). Unless `confirm`, it makes every
    /// check below and asks the destination alike, then stops before the change: the same
    /// refusal, or what the promotion would keep, nothing changed. 404 for a Move this Node's
    /// Catalog does not list;
    /// [`ApiError::MoveRefused`], nothing changed, for one not at its catch-up, and for one whose
    /// source the Catalog lists and the Leader does not count down, or a connection to whose
    /// cluster address is made within [`raft::ASK_WAIT`], over one made for the ask, whether it
    /// answers or not: a source that runs may still acknowledge writes. 503, nothing changed,
    /// when no Leader answers or the destination does not answer the Seq its Replica holds; when
    /// no Leader commits the change; and when the destination does not hold it within nine
    /// tenths of the request deadline, the copy promoted.
    pub async fn promote_move(
        self: &Arc<Self>,
        move_id: u64,
        confirm: bool,
    ) -> Result<Promotion, ApiError> {
        let catalog = self.catalog.snapshot();
        let (c, at, m) = listed(&catalog, move_id).ok_or_else(|| unlisted(move_id))?;
        let (id, shard, identity) = (c.id, c.shards[at].shard_id, c.identity(at));
        let refused = |why| ApiError::MoveRefused(format!("Move {move_id} is not promoted: {why}"));
        if m.step != MoveStep::CatchUp {
            return Err(refused("it is not at its catch-up".into()));
        }
        if m.adds {
            let why = "it adds a Replica: a lost Primary Replica is replaced from the In-sync set";
            return Err(refused(why.into()));
        }
        let source = m.source;
        // Applying the change refuses it alike; checked here for a call not confirmed too.
        if let Some(n) = (c.shards[at].in_sync.iter()).find(|n| **n != source) {
            let why = format!("Node {n} is in its Shard's In-sync set, holding every acknowledged write: a change of Primary Replica replaces a lost source, losing nothing");
            return Err(refused(why));
        }
        // Out of the cluster, lost by a recovery, which found no connection to it.
        if catalog.nodes.contains_key(&source) {
            let down = self.down().await;
            let down =
                down.ok_or_else(|| ApiError::ClusterUnavailable("no Leader answers".into()))?;
            if let Some(why) = self.runs(&catalog, &down, source, identity).await {
                return Err(refused(format!("its source, Node {source}, {why}")));
            }
        }
        let held = self.held_by(&catalog, identity, &m).await;
        let (held, appended_at_ms) = held.ok_or_else(|| {
            ApiError::ClusterUnavailable(format!(
                "the destination, Node {}, does not answer the Seq its Replica holds",
                m.destination
            ))
        })?;
        let promotion = Promotion {
            held,
            appended_at_ms,
            promoted: confirm,
        };
        if !confirm {
            return Ok(promotion);
        }
        let this = Arc::clone(self);
        let promoted = tokio::task::spawn_blocking(move || {
            let until = Instant::now() + this.server.request_deadline * 9 / 10;
            let version = {
                let _change = lock(&this.changes);
                let promote = Change::PromoteMove { id, shard, move_id };
                let version = this.catalog.commit(promote).map_err(commit_error)?;
                this.reconcile_placed();
                version
            };
            tracing::warn!(collection_id = %id, shard, move_id, %source, destination = %m.destination, held, "a Move's copy is promoted: what its source acknowledged past the Seq it held is lost");
            match this.holds(m.destination, version, until) {
                true => Ok(promotion),
                false => Err(ApiError::ClusterUnavailable(format!(
                    "Move {move_id}'s copy is promoted, and its destination, Node {}, does not hold the promotion yet; it takes the Shard's writes once it does",
                    m.destination
                ))),
            }
        });
        promoted
            .await
            .map_err(|e| ApiError::Internal(e.to_string()))?
    }

    /// How Node `node` of `catalog`, which holds a Replica of Shard `identity`, may still run,
    /// if it may: the Leader does not count it down (`down`), or a connection to its cluster
    /// address is made within [`raft::ASK_WAIT`], over one made for the ask alone, whether it
    /// answers, answers any status or not, as the recovery call tells a lost Node
    /// (`catalog/recover.rs`). None for a Node out of the cluster, for one no connection
    /// reaches, and for one at whose address another Node answers, as a pod recreated on an
    /// empty volume at its name: lost.
    pub(super) async fn runs(
        &self,
        catalog: &Catalog,
        down: &BTreeSet<Uuid>,
        node: Uuid,
        identity: ShardIdentity,
    ) -> Option<String> {
        let record = catalog.nodes.get(&node)?;
        if !down.contains(&node) {
            return Some("is up".into());
        }
        let reached = match &record.addr.cluster {
            // Any op that changes nothing: what tells is whether a connection is made.
            Some(to) => {
                let client = ShardClient::new(Arc::clone(&self.transport), to);
                client.reach(identity, 0, raft::ASK_WAIT).await
            }
            None => Err(CallError::Unreachable(node.to_string())),
        };
        let sign = match reached {
            Err(CallError::Unreachable(_)) => return None,
            Ok(Some(other)) if other != node => return None,
            Ok(_) => "it answers".into(),
            Err(e) => e.to_string(),
        };
        Some(format!(
            "runs ({sign}): stop it, or cut it off for good, and call again"
        ))
    }

    /// The Seq the Replica of `identity` holds on the destination of `m`, and when it last
    /// appended a part of the log ([`Self::appended_at`]), asked of it within the request
    /// deadline; none while that Replica is not open, or the destination is not reached.
    async fn held_by(
        self: &Arc<Self>,
        catalog: &Catalog,
        identity: ShardIdentity,
        m: &Move,
    ) -> Option<(u64, Option<u64>)> {
        if m.destination == self.node_id() {
            let held = self.seq_held(identity)?;
            return Some((held, self.appended_at(m.id, identity).await));
        }
        let to = catalog.nodes.get(&m.destination)?.addr.cluster.clone()?;
        let client = ShardClient::new(Arc::clone(&self.transport), &to);
        let asked = client.move_progress(identity, m.id);
        let asked = tokio::time::timeout(self.server.request_deadline, asked).await;
        let (_, held, appended_at_ms, _) = asked.ok()?.ok()?;
        Some((held?, appended_at_ms))
    }

    /// The Seq this Node's Replica of `identity` holds, if it is open.
    pub(super) fn seq_held(&self, identity: ShardIdentity) -> Option<u64> {
        let replica = self.service.shard(identity).ok();
        replica.map(|r| r.shard.durable_seq())
    }

    /// How far Move `move_id` has gone on this Node, its destination: 0 while no thread of it
    /// runs here ([`ShardRequest::MoveProgress`]). Each byte its pace lets it read counts, so a
    /// paced copy of a large file goes on counting.
    ///
    /// [`ShardRequest::MoveProgress`]: crate::shard_service::ShardRequest::MoveProgress
    pub(super) fn move_progress(&self, move_id: u64) -> u64 {
        lock(&self.bootstraps)
            .get(&move_id)
            .map_or(0, |c| c.progress + c.pace.taken())
    }

    /// Starts the thread on which this Node, while it leads, abandons each Move whose
    /// destination makes no progress for `server.move_stall_timeout` ([`Self::look_for_stalls`]),
    /// and the one on which it reports the drop of each lost Node (`Self::report_lost_drops`,
    /// `dropping.rs`), each looking every quarter of it, at most every 5 s: apart, as a lost
    /// Node whose address takes the connection and never answers holds a look of the second up
    /// to 20 s. A Node that becomes the Leader starts each Move's clock afresh, so a change of
    /// Leader delays an abort and never hastens one.
    pub(super) fn watch_stalls(self: &Arc<Self>) {
        let every = (self.server.move_stall_timeout / 4).min(Duration::from_secs(5));
        let mut seen = Seen::new();
        self.while_leading(
            "thoth-move-stalls",
            every,
            move |this, rt, leads| match leads {
                true => this.look_for_stalls(rt, every, &mut seen),
                false => seen.clear(),
            },
        );
        self.while_leading("thoth-lost-drops", every, |this, rt, leads| {
            if leads {
                this.report_lost_drops(rt)
            }
        });
    }

    /// Runs `look` every `every` on a thread named `name`, telling it whether this Node leads,
    /// holding the Coordinator only while it looks, until it is dropped or stops.
    pub(super) fn while_leading(
        self: &Arc<Self>,
        name: &str,
        every: Duration,
        mut look: impl FnMut(&Arc<Self>, &tokio::runtime::Runtime, bool) + Send + 'static,
    ) {
        let this = Arc::downgrade(self);
        let watch = move || {
            let rt = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .expect("a runtime for a Leader's thread");
            loop {
                {
                    let Some(this) = this.upgrade() else { return };
                    if this.stopping().is_some() {
                        return;
                    }
                    look(&this, &rt, this.catalog.leader() == Some(this.node_id()));
                }
                std::thread::sleep(every);
            }
        };
        let thread = std::thread::Builder::new().name(name.into());
        thread.spawn(watch).expect("a thread for a Leader's looks");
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
            // An added Replica is no Shard's only copy.
            if m.step == MoveStep::CatchUp && gone && !m.adds {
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
        let asked = rt.block_on(async { tokio::time::timeout(wait, asked).await });
        asked.ok()?.ok().map(|(progress, ..)| progress)
    }
}

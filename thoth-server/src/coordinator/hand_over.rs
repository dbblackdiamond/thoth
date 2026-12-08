//! A Move's hand-over and retire (clustering design section 8, steps 4 and 5).
//!
//! Once its Replica is open, holds the source's log to within a part of its end, or as close as
//! the catch-up comes (`catch_up.rs`), and can lead, serving every definition active for the
//! Collection with the Codebook versions the Catalog names ([`cannot_lead`]), the destination
//! asks the source to hand over ([`ShardRequest::HandOver`]). The source refuses while its
//! Catalog records the two Nodes at releases it does not allow a Move between: the Move waits at
//! its catch-up, the source taking the Shard's writes ([`waits_for_release`]). Otherwise it
//! makes its Replica a Secondary Replica under the next Primary term, durably: its writer commits the Batches
//! queued before and none after (CL7), and from then on it serves no write or get routed under
//! the Primary term before ([`fenced`]), whatever its Catalog says. It answers the last Seq it committed. The
//! destination ships the tail of the source's log through that Seq, checks its log holds it,
//! becomes the Primary Replica under the next Primary term, its Primary term marker its first
//! record, and commits one Catalog change that names it so and makes it the In-sync set
//! ([`Change::MoveHandedOver`]), then another that takes the source out of the Placement
//! ([`Change::MoveRetired`]). The source's reconcile then closes
//! its Replica and removes its keyspaces and files, as a drop does ([`Coordinator::retire`]).
//! Meanwhile a write or a get routed to the source is refused there and held by the Coordinator
//! that routed it until its Catalog names the destination ([`Coordinator::served`]): the
//! Shard's writes wait for the tail and one Catalog change. Searches go on, on the source until
//! the hand-over's change, then on the destination.
//!
//! [`ShardRequest::HandOver`]: crate::shard_service::ShardRequest::HandOver
//! [`fenced`]: super::fenced
use super::bootstrap::source_address;
use super::dropping::remove_tree;
use super::moves::block_on;
use super::route::locate;
use super::{lock, ApiError, Coordinator};
use crate::catalog::{Catalog, CatalogError, Change, Collection, CollectionState, Move, MoveStep};
use crate::host::{CollectionHost, ShardHost};
use crate::shard_ops;
use crate::shard_service::ShardClient;
use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::{Duration, Instant};
use thoth_engine::log::ShardIdentity;
use thoth_engine::manifest::{ReplicaRole, ReplicaState};
use thoth_engine::schema::IndexState;
use uuid::Uuid;

/// The Collection `id` of `catalog`, active, the position of its Shard `shard`, and the step of
/// its Move `move_id` to `node`, if it lists that Move.
pub(super) fn listed_to(
    catalog: &Catalog,
    (id, shard, move_id): (Uuid, u32, u64),
    node: Uuid,
) -> Option<(&Collection, usize, MoveStep)> {
    let c = (catalog.collections.iter()).find(|c| c.id == id)?;
    let c = Some(c).filter(|c| c.state == CollectionState::Active)?;
    let at = c.shards.iter().position(|s| s.shard_id == shard)?;
    let m = c.shards[at].moving.as_ref()?;
    (m.id == move_id && m.destination == node).then_some((c, at, m.step))
}

/// Why `replica`, a Replica of a Shard of `c`, cannot be its Primary Replica yet, if it cannot: a
/// definition active for `c` is not `Active` on it, so a search it answers would be refused
/// (clustering design section 7.2), or it holds a Codebook version below the one the Catalog
/// names (section 7.3).
pub(super) fn cannot_lead(c: &Collection, replica: &ShardHost) -> Option<String> {
    let states = shard_ops::index_states(replica);
    let active = |id: &u64| states.contains(&(*id, IndexState::Active));
    if let Some(id) = c.active_ids().into_iter().find(|id| !active(id)) {
        return Some(format!("definition {id} is not Active on it"));
    }
    c.vector_definitions().iter().find_map(|d| {
        let named = c.codebooks.get(&d.definition_id())?.version;
        let held = replica.vector(d.field_id).map_or(0, |v| v.held().floor);
        let definition = d.definition_id();
        (held < named)
            .then(|| format!("it holds Codebook v{held} of definition {definition}, not v{named}"))
    })
}

/// Why Move `m` of `catalog` does not hand over, if its Nodes' releases refuse it
/// ([`Catalog::refuses_move`]): it waits at its catch-up, the source taking the Shard's writes,
/// until both record one release or the Catalog allows their pair (clustering design section
/// 8). Its source checks it, against its Catalog, before it fences.
fn waits_for_release(catalog: &Catalog, m: &Move) -> Option<String> {
    let why = catalog.refuses_move(m.source, m.destination)?;
    Some(format!(
        "{why}; its hand-over waits for both to run one release, or for Moves between the two to be allowed"
    ))
}

/// How long the Placement listing waits for a Move's destination to say why it waits to lead.
const WAITING_ASK: Duration = Duration::from_secs(1);

impl Coordinator {
    /// Why this Node's Replica of `identity`, the destination of Move `move_id` at its catch-up,
    /// cannot lead yet ([`cannot_lead`]), or why the Move's releases keep it from handing over
    /// ([`waits_for_release`]); none while it can, is not open, or this Node's Catalog lists no
    /// such Move. Answered with the Move's progress (`thoth-ng-yyyx.108`).
    pub(super) fn waits_to_lead(&self, identity: ShardIdentity, move_id: u64) -> Option<String> {
        let catalog = self.catalog.snapshot();
        let id = Uuid::from_u128(identity.collection_id);
        let listed = listed_to(&catalog, (id, identity.shard_id, move_id), self.node_id());
        let Some((c, at, MoveStep::CatchUp)) = listed else {
            return None;
        };
        let m = c.shards[at].moving.as_ref()?;
        cannot_lead(c, &*self.service.shard(identity).ok()?)
            .or_else(|| waits_for_release(&catalog, m))
    }

    /// Why the destination of each Move at its catch-up in `catalog` cannot lead yet, by the
    /// Move's id, as each answers within [`WAITING_ASK`]: none for one that can, or does not
    /// answer in time.
    pub async fn waiting_to_lead(self: &Arc<Self>, catalog: &Catalog) -> BTreeMap<u64, String> {
        let active = catalog.collections.iter();
        let active = active.filter(|c| c.state == CollectionState::Active);
        let moves = active.flat_map(|c| (0..c.shards.len()).map(move |at| (c, at)));
        let asks = moves.filter_map(|(c, at)| {
            let m = c.shards[at].moving.as_ref();
            let m = m.filter(|m| m.step == MoveStep::CatchUp)?;
            Some(async move {
                let identity = c.identity(at);
                if m.destination == self.node_id() {
                    return Some((m.id, self.waits_to_lead(identity, m.id)?));
                }
                let to = catalog.nodes.get(&m.destination)?.addr.cluster.as_ref()?;
                let client = ShardClient::new(Arc::clone(&self.transport), to);
                let asked = tokio::time::timeout(WAITING_ASK, client.move_progress(identity, m.id));
                Some((m.id, asked.await.ok()?.ok()?.3?))
            })
        });
        let answers = futures_util::future::join_all(asks).await;
        answers.into_iter().flatten().collect()
    }

    /// What Move `m` of Shard `shard` of Collection `id` asks of this Node, its destination, one
    /// step after the other as the Catalog lists it: the copy ([`Self::bootstrap_once`]), the
    /// hand-over ([`Self::take_over`]), the retire of the source. `None` once nothing is left to
    /// do, the Catalog no longer listing the Move to this Node; or why the hand-over waits, while
    /// the Replica here is not open or cannot lead.
    pub(super) fn move_once(
        &self,
        id: Uuid,
        shard: u32,
        m: &Move,
    ) -> Result<Option<String>, String> {
        loop {
            let catalog = self.catalog.snapshot();
            let listed = listed_to(&catalog, (id, shard, m.id), self.node_id());
            let Some((c, at, step)) = listed else {
                return Ok(None);
            };
            match step {
                MoveStep::Bootstrap => self.bootstrap_once(id, shard, m)?,
                MoveStep::CatchUp => {
                    if let Some(why) = self.take_over(&catalog, (c, at), m)? {
                        return Ok(Some(why));
                    }
                }
                MoveStep::HandedOver => {
                    let _change = lock(&self.changes);
                    let retired = Change::MoveRetired {
                        id,
                        shard,
                        move_id: m.id,
                    };
                    self.move_on(retired)
                        .map_err(|e| format!("retiring the source: {e}"))?;
                }
            }
            self.progressed(m.id);
        }
    }

    /// Commits `change`, which takes a Move a step on, and reconciles what it changed here; a
    /// refusal is a step the Move has taken already, or its end, which the next look at the
    /// Catalog finds. Run under `changes`.
    pub(super) fn move_on(&self, change: Change) -> Result<(), CatalogError> {
        match self.catalog.commit(change) {
            Ok(_) => {
                let cut = self.fs.crash_point("move.committed");
                cut.map_err(|e| CatalogError::Unavailable(e.to_string()))?;
            }
            Err(CatalogError::Refused(_)) => {}
            Err(e) => return Err(e),
        }
        self.reconcile_placed();
        Ok(())
    }

    /// The hand-over of Move `m` of Shard `at` of `c` to this Node, at its catch-up in `catalog`:
    /// once the Replica here holds the source's log to within a part of its end, or as close as
    /// it comes ([`Self::catch_up`]), and can lead ([`cannot_lead`]), the source hands over and
    /// names the last Seq it committed, through which the Replica here ships the rest; the
    /// Replica becomes the Primary Replica under the next Primary term, its Primary term marker
    /// its first record (CL7), before any Catalog names it so, and [`Change::MoveHandedOver`]
    /// does. The promotion and the change are made under `changes`, only while this Node's
    /// Catalog still lists the Move at its catch-up: an abort applied before is not raced, and one
    /// applied after refuses the change, the Replica promoted being removed here unnamed. `None`
    /// to look at the Catalog again at once; why the hand-over waits while the Replica here is not
    /// open or cannot lead, or the source refuses to fence for the Move's releases
    /// ([`waits_for_release`]), a look at one that cannot lead, or refused so, raising the Move's
    /// progress (`thoth-ng-yyyx.64`): the Leader abandons a destination stuck, not one that
    /// builds or waits for a release. The fence answered, the tail appended and the promotion
    /// each raise it too, an empty tail appending nothing (`thoth-ng-yyyx.107`).
    fn take_over(
        &self,
        catalog: &Catalog,
        (c, at): (&Collection, usize),
        m: &Move,
    ) -> Result<Option<String>, String> {
        let (s, identity) = (&c.shards[at], c.identity(at));
        if self.service.shard(identity).is_err() {
            return Ok(Some("its Replica is not open yet".into()));
        }
        let source = source_address(catalog, m)?;
        let client = ShardClient::new(Arc::clone(&self.transport), &source);
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .map_err(|e| e.to_string())?;
        // Whether or not it can lead yet, so that the source's pin follows it.
        let close = self.catch_up(&rt, &client, identity, m.id, None)?;
        let replica = self.service.shard(identity).map_err(|e| e.to_string())?;
        if let Some(why) = cannot_lead(c, &replica) {
            // Up, open and caught up: not stalled, however long its builds take.
            self.progressed(m.id);
            return Ok(Some(format!("its Replica cannot lead yet: {why}")));
        }
        // Not held across the call: a reconcile removing it here would wait on it.
        drop(replica);
        let wait = self.server.request_deadline;
        let through = rt
            .block_on(async { tokio::time::timeout(wait, client.hand_over(identity, m.id)).await });
        let through =
            through.map_err(|_| format!("no hand-over from the source within {wait:?}"))?;
        let through = match through {
            // Its Nodes' releases refuse it (`waits_for_release`): the source did not fence.
            Err(ApiError::MoveRefused(why)) => {
                self.progressed(m.id);
                return Ok(Some(why));
            }
            through => through.map_err(|e| format!("the source's hand-over: {e}"))?,
        };
        // From here the Shard's writes and gets wait: for the tail and one Catalog change.
        let fenced = Instant::now();
        // Each step is progress, as an empty tail appends none (`thoth-ng-yyyx.107`).
        self.progressed(m.id);
        self.catch_up(&rt, &client, identity, m.id, Some(through))?;
        self.progressed(m.id);
        let _change = lock(&self.changes);
        let catalog = self.catalog.snapshot();
        let here = listed_to(&catalog, (c.id, s.shard_id, m.id), self.node_id());
        let Some((c, at, MoveStep::CatchUp)) = here else {
            return Ok(None);
        };
        let s = &c.shards[at];
        let replica = self.service.shard(identity).map_err(|e| e.to_string())?;
        let held = replica.shard.committed_seq();
        if held < through {
            return Err(format!(
                "the Replica here ends at Seq {held}, before the source's last, {through}"
            ));
        }
        let primary = ReplicaState {
            role: ReplicaRole::PrimaryReplica,
            primary_term: s.primary_term + 1,
        };
        let promoted = block_on(replica.shard.set_replica(primary));
        promoted.map_err(|e| format!("making the Replica here the Primary Replica: {e}"))?;
        self.progressed(m.id);
        drop(replica);
        let cut = self.fs.crash_point("hand_over.promoted");
        cut.map_err(|e| format!("after making the Replica here the Primary Replica: {e}"))?;
        let handed_over = Change::MoveHandedOver {
            id: c.id,
            shard: s.shard_id,
            move_id: m.id,
        };
        self.move_on(handed_over)
            .map_err(|e| format!("recording the hand-over: {e}"))?;
        let (tail, waited_ms) = (through.saturating_sub(close), fenced.elapsed().as_millis());
        tracing::info!(collection = %c.name, collection_id = %c.id, shard = s.shard_id, move_id = m.id, primary_term = primary.primary_term, through, tail, waited_ms, "a Move handed its Shard over to this Node");
        Ok(None)
    }

    /// The source's side of Move `move_id`'s hand-over of Shard `identity`
    /// ([`ShardRequest::HandOver`]): its Replica becomes a Secondary Replica under the next
    /// Primary term, durably, so it serves no write or get routed under the one before, from any
    /// Catalog ([`fenced`]); the last Seq its writer committed. Refused naming this Node's Catalog
    /// version unless it lists the Move from here at its catch-up; and, not fenced yet,
    /// [`ApiError::MoveRefused`] while the Move's releases refuse it ([`waits_for_release`]), so
    /// the Replica goes on taking the Shard's writes. The same call again answers alike.
    /// Blocking.
    ///
    /// [`ShardRequest::HandOver`]: crate::shard_service::ShardRequest::HandOver
    /// [`fenced`]: super::fenced
    pub(super) fn fence_for_hand_over(
        &self,
        identity: ShardIdentity,
        move_id: u64,
    ) -> Result<u64, ApiError> {
        // A change of role is serialized with the reconcile's; taken before the Shard is, so a
        // reconcile retiring it never waits on this call.
        let _change = lock(&self.changes);
        let catalog = self.catalog.snapshot();
        let misrouted = || ApiError::Misrouted(catalog.version);
        let (c, at) = locate(&catalog, identity).ok_or_else(misrouted)?;
        let s = &c.shards[at];
        let here = self.node_id();
        let listed = (s.moving.as_ref())
            .filter(|m| m.id == move_id && m.source == here && m.step == MoveStep::CatchUp);
        let m = listed.ok_or_else(misrouted)?;
        let host = self.service.shard(identity)?;
        // Fenced already, it only finishes: the Shard's writes wait on it.
        if !super::fenced(&host, s.primary_term) {
            if let Some(why) = waits_for_release(&catalog, m) {
                return Err(ApiError::MoveRefused(why));
            }
        }
        let fence = ReplicaState {
            role: ReplicaRole::SecondaryReplica,
            primary_term: s.primary_term + 1,
        };
        let what = || format!("Shard {} of {}", s.shard_id, c.id);
        let through = block_on(host.shard.set_replica(fence)).map_err(|e| {
            ApiError::Internal(format!("handing {} over for Move {move_id}: {e}", what()))
        })?;
        self.fs
            .crash_point("hand_over.fenced")
            .map_err(|e| ApiError::Internal(format!("after handing {} over: {e}", what())))?;
        tracing::info!(collection = %c.name, collection_id = %c.id, shard = s.shard_id, move_id, through, "a Move's source handed its Shard over: it serves it no more");
        Ok(through)
    }

    /// Removes this Node's Replica of each Shard of `c` whose Placement does not name it: a
    /// Move's source once the Catalog retires it, an aborted Move's destination, or what a cut
    /// left of either. A Shard whose Move's thread still runs here is left to that thread, which
    /// runs this once it stops writing there ([`move_here`]). A step that fails is taken up again
    /// at the next reconcile of `c`, or at the next start. A Node alone in its Catalog too
    /// ([`holds_primary`]).
    ///
    /// [`move_here`]: super::bootstrap::move_here
    /// [`holds_primary`]: super::holds_primary
    pub(super) fn retire(&self, c: &Collection) {
        let here = self.node_id();
        let moving = lock(&self.bootstraps);
        let gone: Vec<u32> = (c.shards.iter())
            .filter(|s| !s.placement.contains(&here))
            .map(|s| s.shard_id)
            .filter(|s| !(moving.values()).any(|r| r.collection == c.id && r.shard == *s))
            .collect();
        drop(moving);
        if gone.is_empty() {
            return;
        }
        if let Err(cause) = self.remove_replicas(c, &gone) {
            tracing::error!(collection = %c.name, collection_id = %c.id, cause, "a Replica no longer placed here is not removed yet: the next reconcile of its Collection, or the next start, resumes it");
        }
    }

    /// Removes this Node's Replicas of `c`'s Shards `gone`, as a drop does (`dropping.rs`): takes
    /// each out of its host, closes it once no call in flight holds it, removes its keyspaces,
    /// then its files; and the Collection's files here once none of its Shards is placed here.
    /// Its identity is marked retired, not dropped: it opens here again only once a Move's
    /// import has copied it anew (`Engine::retire_shard_keyspaces`).
    fn remove_replicas(&self, c: &Collection, gone: &[u32]) -> Result<(), String> {
        let mut hosts = lock(&self.hosts);
        let host = hosts.get(&c.id).cloned();
        let (leaving, staying): (Vec<_>, Vec<_>) = (host.iter().flat_map(|h| h.shards.clone()))
            .partition(|s| gone.contains(&s.identity.shard_id));
        if let Some(host) = host.filter(|_| !leaving.is_empty()) {
            let kept = CollectionHost {
                fields: Arc::clone(&host.fields),
                codec: Arc::clone(&host.codec),
                shards: staying,
            };
            match kept.shards.is_empty() {
                true => drop(hosts.remove(&c.id)),
                false => drop(hosts.insert(c.id, Arc::new(kept))),
            }
        }
        drop(hosts);
        for shard in leaving {
            self.close_shard(shard)?;
        }
        let collections = self.server.data_dir.join("collections");
        let collection = collections.join(c.id.to_string());
        let fs = &*self.fs;
        for shard_id in gone {
            let root = self.shard_root(c.id, *shard_id);
            if !root.exists() {
                continue;
            }
            let identity = ShardIdentity {
                tenant_id: c.tenant_id,
                collection_id: c.id.as_u128(),
                shard_id: *shard_id,
            };
            let removed = self.engine.retire_shard_keyspaces(identity);
            removed.map_err(|e| format!("Shard {shard_id}: removing its keyspaces: {e}"))?;
            let cut = fs.crash_point("retire.keyspaces_removed");
            cut.map_err(|e| format!("Shard {shard_id}: after removing its keyspaces: {e}"))?;
            let removed = remove_tree(fs, &root).and_then(|()| fs.sync_dir(&collection));
            removed.map_err(|e| format!("Shard {shard_id}: deleting its files: {e}"))?;
            tracing::info!(collection = %c.name, collection_id = %c.id, shard = shard_id, "the Replica of a Shard no longer placed here is removed");
        }
        if gone.len() < c.shards.len() || !collection.exists() {
            return Ok(());
        }
        let removed = remove_tree(fs, &collection).and_then(|()| fs.sync_dir(&collections));
        removed.map_err(|e| format!("deleting the Collection's files: {e}"))
    }
}

//! Secondary Replicas (clustering design section 9, `thoth-ng-6xc9.2`). A Collection created
//! with `replicas` above 1 has as many Replicas of each Shard, each on a Node of its own: its
//! Primary Replica, and Secondary Replicas, catching up. Each Node's reconcile opens those
//! placed on it as Secondary Replicas, under the Catalog's Primary term (`moves.rs`), and the
//! Primary Replica's Node holds a retention pin for each (`catalog::replica_holder`).
//!
//! Each Secondary Replica pulls: a thread on its Node asks the Primary Replica's Node for its
//! Canonical log past the Seq it holds durably ([`ShardRequest::ShipReplica`]), as a Move's
//! destination does (`catch_up.rs`), and appends the frames as they are, at the Seqs they carry
//! (CL10), under the Primary term the answer carries: one below its own is refused, appending
//! nothing (CL5). Its durable Seq is its cursor, so a restart resumes where it stands, and the
//! Primary Replica keeps nothing per Secondary Replica but the pin, which each ask moves onto
//! what the Secondary Replica holds (CL9). Nothing waits on a Secondary Replica: the Primary
//! Replica acknowledges a write as alone, and the In-sync set is the Primary Replica alone.
//!
//! [`ShardRequest::ShipReplica`]: crate::shard_service::ShardRequest::ShipReplica
use super::catch_up::{records, PART_BYTES};
use super::route::locate;
use super::{holds_primary, lock, ApiError, Coordinator};
use crate::catalog::{replica_holder, Catalog, CollectionState};
use crate::file_copy::CALL_WAIT;
use std::sync::{Arc, Weak};
use std::time::Duration;
use thoth_engine::log::ShardIdentity;
use thoth_engine::manifest::ReplicaRole;
use uuid::Uuid;

/// The wait after an ask that brought nothing new, or failed, doubled after each up to
/// [`LONGEST_WAIT`].
const FIRST_WAIT: Duration = Duration::from_millis(20);
const LONGEST_WAIT: Duration = Duration::from_secs(1);

/// The Shard of Collection `id` at `shard` whose Secondary Replica the Catalog places on Node
/// `node`: its identity and the Node holding its Primary Replica, if any.
fn secondary_of(
    catalog: &Catalog,
    (id, shard): (Uuid, u32),
    node: Uuid,
) -> Option<(ShardIdentity, Option<Uuid>)> {
    let c =
        (catalog.collections.iter()).find(|c| c.id == id && c.state == CollectionState::Active)?;
    let at = c.shards.iter().position(|s| s.shard_id == shard)?;
    let s = &c.shards[at];
    s.secondary_replicas()
        .any(|n| n == node)
        .then(|| (c.identity(at), s.primary_replica))
}

impl Coordinator {
    /// The Primary Replica's side of a Secondary Replica's catch-up
    /// ([`ShardRequest::ShipReplica`]): the frames of its log from Seq `from`, whole Batches up
    /// to about a part's bytes, as its log stores them (`Shard::ship_frames`), its committed Seq
    /// before it read them, and its Primary term. The Secondary Replica on Node `node` holds
    /// the log through `held` durably, so its pin follows it there, never past `from - 1`, off
    /// the ask's path ([`Self::follow_pin`]). Refused naming this Node's Catalog version unless
    /// that Catalog names the Replica here the Primary Replica and `node` a Secondary Replica.
    /// Blocking.
    ///
    /// [`ShardRequest::ShipReplica`]: crate::shard_service::ShardRequest::ShipReplica
    pub(super) fn ship_replica(
        self: &Arc<Self>,
        identity: ShardIdentity,
        node: Uuid,
        (from, held): (u64, u64),
    ) -> Result<(Vec<u8>, u64, u64), ApiError> {
        let catalog = self.catalog.snapshot();
        let misrouted = || ApiError::Misrouted(catalog.version);
        let (c, at) = locate(&catalog, identity).ok_or_else(misrouted)?;
        let s = &c.shards[at];
        if !holds_primary(s, self.node_id()) || !s.secondary_replicas().any(|n| n == node) {
            return Err(misrouted());
        }
        let host = self.service.shard(identity)?;
        let replica = host.shard.replica();
        // Its reconcile has not made it the Primary Replica yet.
        if replica.role != ReplicaRole::PrimaryReplica {
            return Err(ApiError::ShardUnavailable);
        }
        let end = host.shard.committed_seq();
        let frames = host.shard.ship_frames(from, PART_BYTES).map_err(|e| {
            ApiError::Internal(format!("shipping the log to a Secondary Replica: {e}"))
        })?;
        let holder = replica_holder(node);
        // Taken by the reconcile here once the Catalog names the Secondary Replica.
        if host
            .shard
            .retention_pins()
            .iter()
            .any(|p| p.holder == holder)
        {
            let held = held.min(from.saturating_sub(1));
            self.follow_pin((identity, &host.shard), holder, held);
        }
        Ok((frames, end, replica.primary_term))
    }

    /// Starts a thread for each Secondary Replica the Catalog places on this Node that none
    /// follows yet ([`follow_primary`]). Run under `changes`.
    pub(super) fn run_replicas(self: &Arc<Self>) {
        let catalog = self.catalog.snapshot();
        let here = self.node_id();
        let mut running = lock(&self.secondaries);
        for c in (catalog.collections.iter()).filter(|c| c.state == CollectionState::Active) {
            for s in c
                .shards
                .iter()
                .filter(|s| s.secondary_replicas().any(|n| n == here))
            {
                if !running.insert((c.id, s.shard_id)) {
                    continue;
                }
                let (this, shard) = (Arc::downgrade(self), (c.id, s.shard_id));
                let task = std::thread::Builder::new().name("thoth-secondary".into());
                let task = task.spawn(move || follow_primary(this, shard));
                task.expect("a thread for a Secondary Replica");
            }
        }
    }

    /// One ask of the Secondary Replica here of Shard `shard` of Collection `id` to its Primary
    /// Replica for its log past the Seq it holds durably, appended under the Primary term the
    /// answer carries: whether it appended anything. None once the Catalog places no such
    /// Secondary Replica here. The Replica is held only while it is read or appended to, never
    /// across the call: a reconcile closing it here would wait on it.
    fn ship_once(
        &self,
        rt: &tokio::runtime::Runtime,
        (id, shard): (Uuid, u32),
    ) -> Result<Option<bool>, String> {
        let (catalog, here) = (self.catalog.snapshot(), self.node_id());
        let Some((identity, primary)) = secondary_of(&catalog, (id, shard), here) else {
            return Ok(None);
        };
        let client = self.client(&catalog, primary);
        let client = client.map_err(|_| "no Primary Replica to ask".to_string())?;
        let replica = || self.service.shard(identity).map_err(|e| e.to_string());
        let open = replica()?;
        // Its reconcile has not made it a Secondary Replica yet.
        if open.shard.replica().role != ReplicaRole::SecondaryReplica {
            return Ok(Some(false));
        }
        let held = open.shard.durable_seq();
        drop(open);
        let asked = client.ship_replica(identity, here, (held + 1, held));
        let asked = rt.block_on(async { tokio::time::timeout(CALL_WAIT, asked).await });
        let asked = asked.map_err(|_| format!("no part of the log within {CALL_WAIT:?}"))?;
        let (bytes, _, primary_term) = asked.map_err(|e| format!("the Primary Replica: {e}"))?;
        let records = records(&bytes)?;
        if records.is_empty() {
            return Ok(Some(false));
        }
        let open = replica()?;
        let appended = rt.block_on(open.shard.append_shipped_under(primary_term, records));
        appended.map_err(|e| format!("appending the Primary Replica's log: {e}"))?;
        Ok(Some(true))
    }
}

/// The Secondary Replica here of Shard `shard` of Collection `id` following its Primary
/// Replica's log, on a thread of its own, until the Catalog places it here no more or the Node
/// stops ([`Coordinator::ship_once`]): at once after an ask that appended, else after
/// [`FIRST_WAIT`], doubled up to [`LONGEST_WAIT`] while nothing comes; a failure is logged once
/// until another. Between asks the thread does not hold the Coordinator, so a Coordinator
/// dropped meanwhile ends it. It lets its claim go under `changes`, having found the Replica
/// no longer placed there, so a change placing it again starts another.
fn follow_primary(this: Weak<Coordinator>, (id, shard): (Uuid, u32)) {
    // A panic lets the claim go, so the next reconcile starts another.
    struct Unwinding(Weak<Coordinator>, (Uuid, u32));
    impl Drop for Unwinding {
        fn drop(&mut self) {
            if let Some(this) = self.0.upgrade().filter(|_| std::thread::panicking()) {
                lock(&this.secondaries).remove(&self.1);
            }
        }
    }
    let _unwinding = Unwinding(this.clone(), (id, shard));
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .expect("a runtime for a Secondary Replica");
    let (mut wait, mut failed) = (FIRST_WAIT, None);
    loop {
        let Some(this) = this.upgrade() else {
            return;
        };
        if this.stopping().is_some() {
            lock(&this.secondaries).remove(&(id, shard));
            return;
        }
        let slept = match this.ship_once(&rt, (id, shard)) {
            Ok(None) => {
                let _change = lock(&this.changes);
                let here = this.node_id();
                if secondary_of(&this.catalog.snapshot(), (id, shard), here).is_none() {
                    lock(&this.secondaries).remove(&(id, shard));
                    return;
                }
                Duration::ZERO
            }
            Ok(Some(true)) => {
                (wait, failed) = (FIRST_WAIT, None);
                Duration::ZERO
            }
            Ok(Some(false)) => wait,
            Err(cause) => {
                if failed.as_ref() != Some(&cause) {
                    tracing::warn!(collection_id = %id, shard, cause, "a Secondary Replica's ask of its Primary Replica failed: asked again");
                }
                failed = Some(cause);
                wait
            }
        };
        if !slept.is_zero() {
            wait = (wait * 2).min(LONGEST_WAIT);
        }
        drop(this);
        std::thread::sleep(slept);
    }
}

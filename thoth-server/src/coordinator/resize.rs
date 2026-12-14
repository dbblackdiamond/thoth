//! A Collection's Replicas brought to its `replicas` (clustering design section 9.1). An alter
//! that raises `replicas` places no Replica itself: the Leader adds one to each Shard short of
//! them, as `POST /cluster/collections/{id}/shards/{shard_id}/replicas` does
//! ([`Change::AddReplica`]), one at a time for each Shard, again after a restart, a change of
//! Leader or an add abandoned. An alter that lowers it takes Secondary Replicas out in its own
//! Catalog change ([`Change::AlterReplicas`]). An operator removes a Secondary Replica a Shard
//! holds past them ([`Change::RemoveReplica`]): its Node then removes it, as a Move's source
//! does at its retire (CL8, MV6). An operator replaces a Replica lost with its Node by an add
//! that replaces it (`thoth-ng-6xc9.11`, [`Coordinator::replace_replica`]).
use super::{lock, ApiError, Coordinator};
use crate::catalog::{CatalogError, Change, CollectionState, Level};
use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;
use uuid::Uuid;

/// How often the Leader looks for Shards short of their Collection's `replicas`.
const LOOK_EVERY: Duration = Duration::from_millis(500);

impl Coordinator {
    /// Starts the thread on which this Node, while it leads, adds a Replica to each Shard short
    /// of its Collection's `replicas` ([`Self::add_short`]).
    pub(super) fn watch_replica_counts(self: &Arc<Self>) {
        let mut refused = BTreeMap::new();
        self.while_leading(
            "thoth-replica-counts",
            LOOK_EVERY,
            move |this, _, leads| match leads {
                true => this.add_short(&mut refused),
                false => refused.clear(),
            },
        );
    }

    /// One look, on the Leader, at cluster level 0.0.4 or above: adds a Replica to each Shard of
    /// an active Collection holding fewer Replicas than its `replicas`, listing no Move and
    /// whose Primary Replica is not down, on the Node the Placement rule picks of those not
    /// down ([`crate::catalog::Catalog::adds_on`]). Why the last add of each Shard was refused
    /// is in `refused`, logged once.
    fn add_short(&self, refused: &mut BTreeMap<(Uuid, u32), String>) {
        let Some(down) = self.catalog.down_here() else {
            return;
        };
        let short = |catalog: &crate::catalog::Catalog| {
            let active = catalog.collections.iter();
            let active = active.filter(|c| c.state == CollectionState::Active);
            let shards = active.flat_map(|c| c.shards.iter().map(move |s| (c, s)));
            let short = shards.filter(|(c, s)| {
                let up = s.primary_replica.is_some_and(|p| !down.contains(&p));
                up && s.moving.is_none() && s.replicas_held() < c.replicas as usize
            });
            short.map(|(c, s)| (c.id, s.shard_id)).collect::<Vec<_>>()
        };
        let catalog = self.catalog.snapshot();
        if !catalog.at_least(Level(0, 0, 4)) {
            return;
        }
        for (id, shard) in short(&catalog) {
            let _change = lock(&self.changes);
            // Each add changes what the Nodes hold: the next is placed on the Catalog after it.
            let catalog = self.catalog.snapshot();
            if !short(&catalog).contains(&(id, shard)) {
                continue;
            }
            let c = catalog.collections.iter().find(|c| c.id == id);
            let s = c.and_then(|c| c.shards.iter().find(|s| s.shard_id == shard));
            let Some(node) = s.and_then(|s| catalog.adds_on(s, &down)) else {
                continue;
            };
            match self.catalog.commit(Change::AddReplica {
                id,
                shard,
                node,
                replaces: None,
            }) {
                Ok(version) => {
                    refused.remove(&(id, shard));
                    tracing::info!(collection_id = %id, shard, node = %node, move_id = version, "a Replica is added to a Shard short of its Collection's `replicas`");
                    self.reconcile_placed();
                }
                Err(e) => {
                    let why = e.to_string();
                    if refused.insert((id, shard), why.clone()).as_ref() != Some(&why) {
                        tracing::warn!(collection_id = %id, shard, node = %node, why, "a Replica is not added to a Shard short of its Collection's `replicas`");
                    }
                }
            }
        }
    }

    /// Removes Node `node`'s Secondary Replica of Shard `shard` of the active Collection
    /// `collection` ([`Change::RemoveReplica`]), and returns once the change is committed: the
    /// Replica leaves the Shard's Placement and In-sync set, and its Node then removes it (CL8).
    /// A Node holding no Replica of the Shard is answered as removed, so the call can be
    /// repeated. 404 for a Collection, a Shard or a Node this Node's Catalog does not list;
    /// [`ApiError::RemoveRefused`] for the Primary Replica, a Node of a Move of the Shard, and a
    /// removal leaving the In-sync set below `min_in_sync` or the Shard fewer Replicas than
    /// `replicas`; [`ApiError::LevelRefused`] below cluster level 0.0.4, nothing proposed; 503
    /// when no Leader commits the change. Nothing changes on a refusal.
    pub async fn remove_replica(
        self: &Arc<Self>,
        collection: Uuid,
        shard: u32,
        node: Uuid,
    ) -> Result<(), ApiError> {
        let refused = (self.catalog()).refuses_below_level(Level(0, 0, 4), "a removed Replica");
        if let Some(why) = refused {
            return Err(ApiError::LevelRefused(why));
        }
        let this = Arc::clone(self);
        // Commits a change: blocking.
        let removed = tokio::task::spawn_blocking(move || {
            let _change = lock(&this.changes);
            let catalog = this.catalog.snapshot();
            let c = (catalog.collections.iter())
                .find(|c| c.id == collection && c.state == CollectionState::Active)
                .ok_or_else(|| ApiError::NotFound(format!("no active Collection {collection}")))?;
            let s = (c.shards.iter().find(|s| s.shard_id == shard)).ok_or_else(|| {
                ApiError::NotFound(format!("Collection {collection} has no Shard {shard}"))
            })?;
            if !catalog.nodes.contains_key(&node) {
                return Err(ApiError::NotFound(format!("no Node {node} in the cluster")));
            }
            if !s.placement.contains(&node) {
                return Ok(());
            }
            let change = Change::RemoveReplica {
                id: collection,
                shard,
                node,
            };
            this.catalog.commit(change).map_err(|e| match e {
                CatalogError::Refused(why) => ApiError::RemoveRefused(why),
                CatalogError::Unavailable(why) => ApiError::ClusterUnavailable(why),
                e => ApiError::Internal(format!("removing a Replica: {e}")),
            })?;
            tracing::info!(collection_id = %collection, shard, node = %node, "a Replica is removed");
            this.reconcile_placed();
            Ok(())
        });
        removed
            .await
            .map_err(|e| ApiError::Internal(e.to_string()))?
    }

    /// Replaces Node `node`'s Replica of Shard `shard` of the active Collection `collection`,
    /// lost with its Node (`thoth-ng-6xc9.11`): an add on `destination`, or on the Node the
    /// Placement rule picks of those the Leader does not count down
    /// ([`crate::catalog::Catalog::adds_on`]), that replaces it ([`Self::move_replica`]), so
    /// `node` leaves the Placement and the In-sync set only as the added Replica enters the
    /// set, by the same change. One Catalog change starts it, and the Move's own changes end
    /// it: a cut before leaves the Shard as it was, and the same call made again finds the add
    /// listed and answers it; one abandoned leaves `node` placed, for the call made again. A
    /// Node no longer placed is answered as replaced, so the call can be repeated. Refused,
    /// [`ApiError::MoveRefused`], for the Primary Replica, which a change of Primary Replica
    /// replaces first, and for a member of the In-sync set whose Node may live: in the cluster
    /// and not counted down by the Leader, a Move's to make. That check guides the operator and
    /// guards nothing: an add that replaces a Secondary Replica loses no acknowledged write,
    /// whatever its Node. Refused too for a `destination` the Leader counts down, and as
    /// [`Self::move_replica`] refuses; 404 for a Collection or a Shard this Node's Catalog does
    /// not list, and a Node it neither lists, records removed nor places;
    /// [`ApiError::LevelRefused`] below cluster level 0.0.4, nothing proposed; 503 when no
    /// Leader answers.
    pub async fn replace_replica(
        self: &Arc<Self>,
        (collection, shard): (Uuid, u32),
        node: Uuid,
        destination: Option<Uuid>,
    ) -> Result<(), ApiError> {
        let catalog = self.catalog();
        if let Some(why) = catalog.refuses_below_level(Level(0, 0, 4), "a replaced Replica") {
            return Err(ApiError::LevelRefused(why));
        }
        let c = (catalog.collections.iter())
            .find(|c| c.id == collection && c.state == CollectionState::Active)
            .ok_or_else(|| ApiError::NotFound(format!("no active Collection {collection}")))?;
        let s = (c.shards.iter().find(|s| s.shard_id == shard)).ok_or_else(|| {
            ApiError::NotFound(format!("Collection {collection} has no Shard {shard}"))
        })?;
        if !s.placement.contains(&node) {
            return match catalog.nodes.contains_key(&node) || catalog.removed.contains(&node) {
                true => Ok(()),
                false => Err(ApiError::NotFound(format!("no Node {node} in the cluster"))),
            };
        }
        // Under way: answered as the call that started it.
        if let Some(m) = (s.moving.as_ref()).filter(|m| m.adds && m.replaces == Some(node)) {
            let to = destination.unwrap_or(m.destination);
            return self.move_replica((collection, shard), Some(node), to).await;
        }
        let named = format!("Shard {shard} of Collection {collection}");
        if s.primary_replica == Some(node) {
            return Err(ApiError::MoveRefused(format!(
                "Node {node} holds the Primary Replica of {named}: a change of Primary Replica replaces it first, which the Leader makes from the In-sync set once the Node is silent past `server.primary_replica_timeout`"
            )));
        }
        let down = self.down().await.ok_or_else(|| {
            ApiError::ClusterUnavailable("no Leader answers: it counts the Nodes down".into())
        })?;
        if catalog.nodes.contains_key(&node) && !down.contains(&node) && s.in_sync.contains(&node) {
            return Err(ApiError::MoveRefused(format!(
                "Node {node} is up as the Leader counts it, and its Replica of {named} is in the In-sync set: move it (POST /cluster/moves with `source`), or replace it once the Leader counts its Node down"
            )));
        }
        let to = match destination {
            Some(d) if down.contains(&d) => {
                let why = format!("Node {d} is down as the Leader counts it");
                return Err(ApiError::MoveRefused(why));
            }
            Some(d) => d,
            None => catalog.adds_on(s, &down).ok_or_else(|| {
                ApiError::MoveRefused(format!(
                    "no active Node up holds none of {named}: join one, or name a `destination`"
                ))
            })?,
        };
        self.move_replica((collection, shard), Some(node), to).await
    }
}

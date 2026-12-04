//! Resetting a Shard lost with its Nodes (clustering design section 13). With one copy per Shard
//! a Node lost for good takes its Shards' documents with it, and a Shard placed on it only is
//! served by no Node: its writes, gets and searches answer 503. An operator accepts that loss for
//! one Shard: one Catalog change ([`Change::ResetShard`]) places it on a surviving Node, its
//! Placement, Primary Replica and In-sync set alone under the next Primary term, and that Node's
//! reconcile opens it empty ([`Coordinator::make_way`]). It is lossy, so it is refused while a
//! copy may live: unless every Node its Placement names is out of the cluster, or counted down
//! by the Leader and reached by no connection, as the promotion of a Move's copy tells a lost
//! source (`aborts.rs`). A lost Node that returns on its data directory, placed nowhere, removes
//! its Replica ([`Coordinator::retire`]). Unconfirmed, the call makes the same checks and stops
//! before the change, answering what it would make.
use super::dropping::remove_tree;
use super::{lock, ApiError, Coordinator};
use crate::catalog::{CatalogError, Change, Collection, CollectionState, NodeState, ShardRange};
use std::collections::BTreeSet;
use std::sync::Arc;
use std::time::Instant;
use thoth_engine::log::ShardIdentity;
use uuid::Uuid;

/// What the reset of a Shard makes ([`Coordinator::reset_shard`]).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Reset {
    /// The Nodes its Placement named, whose copies are lost.
    pub lost: BTreeSet<Uuid>,
    /// The Node it is placed on, empty.
    pub node: Uuid,
    /// Whether the Shard is reset, rather than the reset only reported.
    pub made: bool,
}

impl Coordinator {
    /// Resets Shard `shard` of the active Collection `collection` onto Node `node`
    /// (`POST /cluster/collections/{id}/shards/{shard_id}/reset`, clustering design section
    /// 13): every document it held is lost; and returns once `node` holds it, open and empty.
    /// Unless `confirm`, it makes every check below, then stops before the change: the same
    /// refusal, or what the reset would make, nothing changed. 404 for a Collection, a Shard or
    /// a Node this Node's Catalog does not list; [`ApiError::ResetRefused`], nothing changed, for
    /// a Shard with a Move listed, a draining Node, one the Leader counts down, and a Shard
    /// placed on a Node of the cluster that the Leader does not count down, or a connection to
    /// whose cluster address is made within [`crate::raft::ASK_WAIT`], over one made for the
    /// ask, whether it answers or not: its copy may live. 503, nothing changed, when no Leader
    /// answers; when no Leader commits the change; and when `node` does not hold it within nine
    /// tenths of the request deadline, the Shard reset.
    pub async fn reset_shard(
        self: &Arc<Self>,
        collection: Uuid,
        shard: u32,
        node: Uuid,
        confirm: bool,
    ) -> Result<Reset, ApiError> {
        let catalog = self.catalog.snapshot();
        let c = (catalog.collections.iter())
            .find(|c| c.id == collection && c.state == CollectionState::Active)
            .ok_or_else(|| ApiError::NotFound(format!("no active Collection {collection}")))?;
        let at = (c.shards.iter().position(|s| s.shard_id == shard)).ok_or_else(|| {
            ApiError::NotFound(format!("Collection {collection} has no Shard {shard}"))
        })?;
        let state = (catalog.nodes.get(&node).map(|n| n.state))
            .ok_or_else(|| ApiError::NotFound(format!("no Node {node} in the cluster")))?;
        let (s, identity) = (&c.shards[at], c.identity(at));
        let refused = |why| {
            ApiError::ResetRefused(format!(
                "Shard {shard} of Collection {collection} is not reset: {why}"
            ))
        };
        if let Some(m) = &s.moving {
            let why = format!("it lists Move {}: promote or cancel it first", m.id);
            return Err(refused(why));
        }
        if state == NodeState::Draining {
            return Err(refused(format!("Node {node} is draining")));
        }
        let down = self.down().await;
        let down = down.ok_or_else(|| ApiError::ClusterUnavailable("no Leader answers".into()))?;
        // It would open the Shard at its return, over whatever it held of it before.
        if down.contains(&node) {
            return Err(refused(format!("Node {node} is down")));
        }
        for &placed in &s.placement {
            if let Some(why) = self.runs(&catalog, &down, placed, identity).await {
                return Err(refused(format!("Node {placed}, which holds it, {why}")));
            }
        }
        let reset = Reset {
            lost: s.placement.clone(),
            node,
            made: confirm,
        };
        if !confirm {
            return Ok(reset);
        }
        let this = Arc::clone(self);
        let made = tokio::task::spawn_blocking(move || {
            let until = Instant::now() + this.server.request_deadline * 9 / 10;
            let version = {
                let _change = lock(&this.changes);
                let change = Change::ResetShard {
                    id: collection,
                    shard,
                    node,
                };
                let version = this.catalog.commit(change).map_err(|e| match e {
                    CatalogError::Refused(why) => ApiError::ResetRefused(why),
                    CatalogError::Unavailable(why) => ApiError::ClusterUnavailable(why),
                    e => ApiError::Internal(format!("resetting a Shard: {e}")),
                })?;
                this.reconcile_placed();
                version
            };
            tracing::warn!(collection_id = %collection, shard, lost = ?reset.lost, %node, "a Shard lost with its Nodes is reset, empty: every document it held is gone");
            match this.holds(node, version, until) {
                true => Ok(reset),
                false => Err(ApiError::ClusterUnavailable(format!(
                    "Shard {shard} of Collection {collection} is reset, and Node {node} does not hold it yet; it takes the Shard's writes once it does"
                ))),
            }
        });
        made.await.map_err(|e| ApiError::Internal(e.to_string()))?
    }

    /// Makes way for the Replica of Shard `s` of `c` this Node opens next: a Shard this Node
    /// held and retired ([`Coordinator::retire`]) that the Catalog places here again, its Primary
    /// Replica with no Move listed, was reset onto it ([`Change::ResetShard`]), and what a Move's
    /// import would claim is not a Shard: its files are removed, then the identity's keyspaces
    /// and mark, so that it opens empty. Any other Replica is left as it is; one retired opens
    /// only once a Move's import claims it. A cut leaves it retired, or its files gone too.
    pub(super) fn make_way(
        &self,
        c: &Collection,
        s: &ShardRange,
        identity: ShardIdentity,
    ) -> Result<(), String> {
        let reset = s.primary_replica == Some(self.node_id()) && s.moving.is_none();
        let retired = self.engine.retired(identity).map_err(|e| e.to_string())?;
        if !reset || !retired {
            return Ok(());
        }
        let collection = self
            .server
            .data_dir
            .join("collections")
            .join(c.id.to_string());
        let root = self.shard_root(c.id, s.shard_id);
        let fs = &*self.fs;
        let removed = remove_tree(fs, &root).and_then(|()| match collection.exists() {
            true => fs.sync_dir(&collection),
            false => Ok(()),
        });
        removed.map_err(|e| format!("deleting what its retire left: {e}"))?;
        let cleared = self.engine.unretire_shard(identity);
        cleared.map_err(|e| format!("clearing its retired keyspaces: {e}"))?;
        tracing::info!(collection = %c.name, collection_id = %c.id, shard = s.shard_id, "a Shard reset onto this Node opens empty where its Replica of before was retired");
        Ok(())
    }
}

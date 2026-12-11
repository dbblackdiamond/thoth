//! The change of Primary Replica (clustering design section 9.3, `thoth-ng-6xc9.7`). Shard
//! replication needs no heartbeat of its own to find a Primary Replica lost with its Node: the
//! Leader counts a Node down from the Catalog's Raft group already, after 3 s without an answer
//! (`raft::DOWN_AFTER`). Once a Shard's Primary Replica's Node has been silent past
//! `server.primary_replica_timeout`, the Leader proposes one Catalog change naming another
//! member of the Shard's In-sync set whose Node is up the Primary Replica, under the next
//! Primary term, the silent one out of the set ([`Change::ReplacePrimaryReplica`]). Any member
//! holds every acknowledged Batch (CL2); the one named is the one with the least Indexing lag,
//! which comes due as it takes the role, as each answers within [`LAG_WAIT`], the lowest Node id
//! breaking ties, and taking it when none answers.
//!
//! The Replica named waits out the lease it last granted, writes its Primary term marker, and
//! takes writes (`moves.rs`); the Batches it holds that the old one never acknowledged commit
//! once its In-sync set holds them. The other members follow it under the new Primary term,
//! each cutting its log back to where it parts from the new one's (`replicas.rs`), and so does
//! the old one once its Node is back.
//!
//! shortcut: a Primary Replica stalled on a Node that is up keeps its place until its Node is
//! counted down; give replication a heartbeat of its own if such stalls must be replaced too.
use super::{Coordinator, PRIMARY_REPLICA_CHANGES};
use crate::catalog::{CatalogError, Change, Collection, CollectionState, Level};
use crate::raft::DOWN_AFTER;
use std::collections::{BTreeSet, HashMap};
use std::time::{Duration, Instant};
use thoth_engine::log::ShardIdentity;
use uuid::Uuid;

/// How long the Leader waits for a Replica's Indexing lag: one not answered by then is not
/// named while another answers.
const LAG_WAIT: Duration = Duration::from_secs(1);

/// By Node, when this Node, the Leader, first counted it down since it last became the Leader.
type Silent = HashMap<Uuid, Instant>;

impl Coordinator {
    /// Looks, on the Leader, every tenth of `server.primary_replica_timeout`, from a tenth of a
    /// second to one, for Primary Replicas whose Node has been silent past it
    /// ([`Self::replace_silent`]). A Node that becomes the Leader counts each Node's silence
    /// afresh, so a change of Leader delays a change of Primary Replica and never hastens one.
    pub(super) fn watch_primary_replicas(self: &std::sync::Arc<Self>) {
        let every = (self.server.primary_replica_timeout / 10)
            .clamp(Duration::from_millis(100), Duration::from_secs(1));
        let mut silent = Silent::new();
        self.while_leading(
            "thoth-primary-replicas",
            every,
            move |this, rt, leads| match leads {
                true => this.replace_silent(rt, &mut silent),
                false => silent.clear(),
            },
        );
    }

    /// One look, on the Leader: each Shard of a Collection of more than one Replica whose
    /// Primary Replica's Node has been silent past `server.primary_replica_timeout`, counted
    /// from [`DOWN_AFTER`] before this Node first counted it down, and whose In-sync set holds a
    /// member on a Node that is up, gets that member as its Primary Replica
    /// ([`Self::replace_primary`]). A Shard whose set holds none waits for its Node.
    fn replace_silent(&self, rt: &tokio::runtime::Runtime, silent: &mut Silent) {
        let Some(down) = self.catalog.down_here() else {
            return;
        };
        let now = Instant::now();
        silent.retain(|node, _| down.contains(node));
        for node in &down {
            silent.entry(*node).or_insert(now);
        }
        let catalog = self.catalog.snapshot();
        if !catalog.at_least(Level(0, 0, 4)) {
            return;
        }
        let active = catalog.collections.iter();
        let replicated = active.filter(|c| c.state == CollectionState::Active && c.replicas > 1);
        for (c, at) in replicated.flat_map(|c| (0..c.shards.len()).map(move |at| (c, at))) {
            let s = &c.shards[at];
            let Some(since) = s.primary_replica.and_then(|p| silent.get(&p)) else {
                continue;
            };
            let silent_for = now - *since + DOWN_AFTER;
            if silent_for < self.server.primary_replica_timeout {
                continue;
            }
            let members = s.in_sync.iter().copied();
            let up: BTreeSet<Uuid> = (members.filter(|n| Some(*n) != s.primary_replica))
                .filter(|n| !down.contains(n))
                .collect();
            if up.is_empty() {
                continue;
            }
            let node = self.least_lagging(rt, &catalog, c.identity(at), &up);
            self.replace_primary((c, at), node, silent_for);
        }
    }

    /// Of `members`, Nodes holding an in-sync Replica of Shard `identity`, the one whose
    /// Replica answers the least Indexing lag within [`LAG_WAIT`], the lowest Node id breaking
    /// ties; the lowest Node id when none answers. All asked at once.
    fn least_lagging(
        &self,
        rt: &tokio::runtime::Runtime,
        catalog: &crate::catalog::Catalog,
        identity: ShardIdentity,
        members: &BTreeSet<Uuid>,
    ) -> Uuid {
        let asks = members.iter().map(|node| async move {
            let client = self.client(catalog, Some(*node));
            let lag = async { client?.indexing_lag(identity).await };
            (tokio::time::timeout(LAG_WAIT, lag).await, *node)
        });
        let answers = rt.block_on(futures_util::future::join_all(asks));
        let answered = answers.into_iter().filter_map(|(lag, node)| match lag {
            Ok(Ok(lag)) => Some((lag, node)),
            _ => None,
        });
        let first = *members.first().expect("one member at least");
        answered.min().map_or(first, |(_, node)| node)
    }

    /// Proposes Node `node`, in the In-sync set of Shard `at` of `c`, as its Primary Replica
    /// under the next Primary term, the one before silent for `silent_for`. Refused, as when a
    /// removal from the set committed first, or not known to be committed, the next look
    /// proposes one again while the Primary Replica's Node is down. The Leader's own reconcile
    /// follows the change on its thread, so a promotion here waits out its lease off this one.
    fn replace_primary(&self, (c, at): (&Collection, usize), node: Uuid, silent_for: Duration) {
        let s = &c.shards[at];
        let (shard, primary_term) = (s.shard_id, s.primary_term);
        let replaced = s.primary_replica.map(|p| p.to_string()).unwrap_or_default();
        let change = Change::ReplacePrimaryReplica {
            id: c.id,
            shard,
            node,
            primary_term,
        };
        let silent_ms = silent_for.as_millis() as u64;
        match self.catalog.commit(change) {
            Ok(_) => {
                let primary_term = primary_term + 1;
                tracing::warn!(collection_id = %c.id, shard, %node, replaced, primary_term, silent_ms, cause = "node_down", "a Shard's Primary Replica, its Node silent past server.primary_replica_timeout, is replaced by a Replica of its In-sync set");
                let labels = [
                    ("collection", c.id.to_string()),
                    ("cause", "node_down".into()),
                ];
                metrics::counter!(PRIMARY_REPLICA_CHANGES, &labels).increment(1);
            }
            Err(CatalogError::Refused(why)) => {
                tracing::info!(collection_id = %c.id, shard, %node, replaced, why, "a change of Primary Replica is refused");
            }
            Err(e) => {
                tracing::warn!(collection_id = %c.id, shard, %node, replaced, cause = %e, "a change of Primary Replica is not known to be committed: proposed again while its Node is down");
            }
        }
    }
}

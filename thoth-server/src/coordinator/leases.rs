//! The lease a Primary Replica holds from each other member of its Shard's In-sync set, for
//! gets (clustering design section 9.3, CL12, `thoth-ng-6xc9.6`). A Primary Replica cut off from
//! its set may have been replaced, so it answers a get only while each member's lease holds,
//! and a search only while each holds or its Node's Catalog is current
//! (`route::refuses_searches`, `thoth-ng-6xc9.95`).
//!
//! Each Node sends a heartbeat, every quarter of `server.replica_lease`, to each Node holding
//! the Primary Replica of a Shard whose Secondary Replica it holds: one per pair of Nodes,
//! naming those Shards, whatever their number ([`ShardRequest::Heartbeat`]). The Primary
//! Replica's Node answers with a reading of its monotonic clock, the one its Shards read, the
//! stamp, with the epoch naming its process's readings; the next heartbeat names both back, and
//! the Primary Replica renews each Shard's lease from the stamp, so it counts the lease from a
//! time of its own clock before the grant, and neither Node reads the other's clock. A stamp of
//! another epoch, read before the Node restarted, renews nothing. The Secondary Replica grants
//! the lease of each Shard the next heartbeat names as it takes the stamp, which is after the
//! Primary Replica read it, and a Secondary Replica named the Primary Replica waits that grant
//! out, the lease's length and the drift bound past it on its own monotonic clock, before it
//! takes the role (`moves.rs`); restarted, it counts one granted at its open. A Primary
//! Replica whose Node stops gives its lease up: once its Node has applied the change naming
//! another, it tells that one, which then takes the role without the wait
//! (`Coordinator::given_up`, `thoth-ng-6xc9.91`); untold, it waits. A Primary Replica whose
//! writer is stuck stops having its lease granted: its Node's answer withholds it once the
//! writer has finished no step for `server.primary_replica_timeout` less a lease and the drift
//! bound, so the lease is out by the time its Node replaces it (`thoth-ng-6xc9.115`). A grantor
//! only ever skips a grant, so its wait, from the last one it made, only ends sooner; and its
//! Primary Replica, renewed only for grants made, runs out before that wait ends as ever.
//!
//! [`ShardRequest::Heartbeat`]: crate::shard_service::ShardRequest::Heartbeat
use super::{ApiError, Coordinator};
use crate::catalog::{Collection, CollectionState, Level};
use crate::host::ShardHost;
use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;
use std::time::Duration;
use thoth_engine::log::ShardIdentity;
use thoth_engine::manifest::ReplicaRole;
use uuid::Uuid;

/// By the Node holding their Primary Replicas, the epoch and stamp its last answer carried and
/// the Shards whose lease this Node granted as it took it, which the next heartbeat renews.
type Granted = HashMap<Uuid, ((u64, u64), Vec<ShardIdentity>)>;

/// Refuses a write or a get at `host`, the Replica of Shard `at` of `c` its Catalog names the
/// Primary Replica, of a Collection of more than one Replica, until it has taken the role: a
/// Secondary Replica named the Primary Replica in place of a lost one waits out the lease it
/// granted first (`moves.rs`), so the Shard is failing over (`thoth-ng-6xc9.84`). A Move's
/// destination takes the role before a Catalog names it. Retryable.
pub(crate) fn taken_over(c: &Collection, at: usize, host: &ShardHost) -> Result<(), ApiError> {
    let s = &c.shards[at];
    match c.replicas > 1 && host.shard.replica().role != ReplicaRole::PrimaryReplica {
        false => Ok(()),
        true => Err(ApiError::Failover(format!(
            "Shard {} of `{}` is failing over: the Replica named its Primary Replica in place of a lost one, on Node {}, takes writes and gets once it has waited out the lease it granted that one: retry shortly, a write with the same Op id",
            s.shard_id,
            c.name,
            s.primary_replica.map(|n| n.to_string()).unwrap_or_default()
        ))),
    }
}

/// Refuses a get at `host`, the Replica of Shard `at` of `c` its Catalog names the Primary
/// Replica, until it has taken the role ([`taken_over`]), then unless each other member of the
/// Shard's In-sync set grants it a lease that holds and it has committed through its Primary
/// term marker, or what it held at its open (`ShardHost::gets_from`), so it lacks no Batch
/// acknowledged before. Retryable. A Shard whose set is its Primary Replica alone needs no
/// lease.
pub(crate) fn answers_gets(c: &Collection, at: usize, host: &ShardHost) -> Result<(), ApiError> {
    taken_over(c, at, host)?;
    let s = &c.shards[at];
    let others = s.in_sync.iter().filter(|n| Some(**n) != s.primary_replica);
    let leased = host.shard.leased_by(others.map(|n| n.as_u128()));
    match leased && host.committed_its_term() {
        true => Ok(()),
        false => Err(ApiError::NoLease(format!(
            "Shard {} of `{}`: its Primary Replica holds no lease from every Replica of its In-sync set, so it answers no get: retry shortly",
            s.shard_id, c.name
        ))),
    }
}

impl Coordinator {
    /// Sends, every quarter of `server.replica_lease`, on a thread of its own, a heartbeat to
    /// each Node holding the Primary Replica of a Shard whose Secondary Replica is here
    /// ([`Self::heartbeat`]): a lease holds through two missed. Each waits at most half that
    /// for its answer, so a Node that does not answer delays the others' by no more.
    pub(super) fn send_heartbeats(self: &Arc<Self>) {
        let every = (self.server.replica_lease / 4).max(Duration::from_millis(10));
        let mut granted = Granted::new();
        self.while_leading("thoth-heartbeat", every, move |this, rt, _| {
            this.heartbeat(rt, every / 2, &mut granted)
        });
    }

    /// One heartbeat to each Node holding the Primary Replica of a Shard whose Secondary
    /// Replica is here, all at once, each answered within `wait`: it renews the leases
    /// `granted` names for that Node from its stamp. Answered, this Node grants from now the
    /// lease of each such Shard the answer does not withhold whose Replica here grants one,
    /// which the next heartbeat renews from the stamp the answer carries; unanswered, the next
    /// one renews as this one did.
    fn heartbeat(&self, rt: &tokio::runtime::Runtime, wait: Duration, granted: &mut Granted) {
        let (catalog, here) = (self.catalog.snapshot(), self.node_id());
        if !catalog.at_least(Level(0, 0, 4)) {
            return;
        }
        let mut followed = BTreeMap::<Uuid, Vec<ShardIdentity>>::new();
        for c in (catalog.collections.iter()).filter(|c| c.state == CollectionState::Active) {
            for (at, s) in c.shards.iter().enumerate() {
                let primary = s.primary_replica;
                if let Some(p) = primary.filter(|_| s.secondary_replicas().any(|n| n == here)) {
                    followed.entry(p).or_default().push(c.identity(at));
                }
            }
        }
        granted.retain(|p, _| followed.contains_key(p));
        let beats = followed.into_iter().map(|(p, shards)| {
            let (stamp, renewed) = granted.get(&p).cloned().unwrap_or_default();
            let client = self.client(&catalog, Some(p));
            async move {
                let beat = async { client?.heartbeat(here, stamp, renewed).await };
                (p, shards, tokio::time::timeout(wait, beat).await)
            }
        });
        for (p, shards, answer) in rt.block_on(futures_util::future::join_all(beats)) {
            let Ok(Ok((stamp, withheld))) = answer else {
                continue;
            };
            let grants = |id: &ShardIdentity| {
                !withheld.contains(id)
                    && (self.service.shard(*id)).is_ok_and(|h| h.shard.grant_lease())
            };
            granted.insert(p, (stamp, shards.into_iter().filter(grants).collect()));
        }
    }

    /// Answers Node `node`'s heartbeat ([`ShardRequest::Heartbeat`]): renews, from `stamp` under
    /// `epoch`, for `server.replica_lease`, the lease `node` grants each Primary Replica here of
    /// `shards`. The epoch and stamp to renew from next: this Node's monotonic clock now, the
    /// one its Shards read, read first. And the Shards whose Replica here is the Primary Replica,
    /// as its role says, and whose writer has finished no step for
    /// `server.primary_replica_timeout` less a lease and the drift bound: `node` is not to grant
    /// their lease (`thoth-ng-6xc9.115`), so the last one granted has run out by the time
    /// [`Self::replace_stuck`] replaces it, and the Replica named waits out no lease, only its
    /// Catalog window. None when the timeout is no longer than a lease and the drift bound.
    ///
    /// [`ShardRequest::Heartbeat`]: crate::shard_service::ShardRequest::Heartbeat
    pub(super) fn heartbeat_from(
        &self,
        node: Uuid,
        (epoch, stamp): (u64, u64),
        shards: &[ShardIdentity],
    ) -> ((u64, u64), Vec<ShardIdentity>) {
        let now = (self.clock.monotonic_epoch(), self.clock.monotonic_ms());
        let length = self.server.replica_lease;
        let primary = |h: &ShardHost| h.shard.replica().role == ReplicaRole::PrimaryReplica;
        for identity in shards {
            let Ok(host) = self.service.shard(*identity) else {
                continue;
            };
            if primary(&host) {
                (host.shard).renew_lease(node.as_u128(), epoch, stamp, length);
            }
        }
        let s = &self.server;
        let after = (s.primary_replica_timeout).saturating_sub(length + s.replica_lease_drift);
        if after.is_zero() {
            return (now, Vec::new());
        }
        // Each one here, not only of `shards`, which names the leases granted last only; and by
        // its own role, not this Node's Catalog: one that applied the change first would let
        // `node`, yet to apply it, grant again, and wait that grant out once named.
        let stuck = |h: &&Arc<ShardHost>| h.shard.since_writer_progress() >= after && primary(h);
        let stuck: Vec<Arc<ShardHost>> = {
            let hosts = super::lock(&self.hosts);
            let all = hosts.values().flat_map(|c| c.shards.iter());
            all.filter(stuck).cloned().collect()
        };
        for host in &stuck {
            // Heard all the same, a lease of no length renewing nothing: `node` is not silent,
            // so this stuck Replica does not have it removed from its In-sync set (CL3) before
            // its change.
            (host.shard).renew_lease(node.as_u128(), epoch, 0, Duration::ZERO);
        }
        (now, stuck.iter().map(|h| h.identity).collect())
    }
}

//! Routing a shard op to the Node that serves it (clustering design section 6.1): a write, a
//! get or a Delete job's op goes to the Node holding its Shard's Primary Replica as this Node's
//! Catalog places it, a function call when that is this Node and a message through the
//! transport otherwise, and it carries the Shard's Primary term as that Catalog gives it. A Node
//! that does not hold the Replica at that Primary term refuses, naming its Catalog version; the
//! call is routed again once this Node's Catalog holds that version, and sent once more, then
//! held, routed again after pauses growing from 10 ms to half a second, for the ingest wait, or,
//! while that Catalog lists the Shard's Move at its catch-up, until nine tenths of the request
//! deadline (section 8, a Move's hand-over); nothing of it waits past nine tenths of the request
//! deadline from the request's start. A search goes, per Shard, to a Node holding an in-sync
//! Replica, the same way (section 6.2).
use super::*;
use crate::catalog::{MoveStep, ShardRange};
use crate::shard_service::{self, ShardRequest, ShardResponse};
use crate::transport::{Handler, Network, Transport};
use std::sync::{OnceLock, Weak};
use thoth_engine::log::{Appended, ShardIdentity};
use thoth_engine::manifest::ReplicaRole;

/// Whether Node `node` holds the Primary Replica of Shard `s` as its Catalog places it. A Node
/// alone in its Catalog too: a single Server's places every Shard on it, and a Shard placed on
/// a Node a recovery took out went with that Node, never held by another (clustering design
/// section 13).
pub(crate) fn holds_primary(s: &ShardRange, node: Uuid) -> bool {
    s.primary_replica == Some(node)
}

/// Whether the Replica `shard` took a Primary term past `primary_term`, the one a call carries:
/// a Move's source handing over, which does so before any Catalog names the next Primary term,
/// so it serves nothing that Catalog's route sent under the one before (clustering design
/// section 8).
pub(crate) fn fenced(shard: &ShardHost, primary_term: u64) -> bool {
    shard.shard.replica().primary_term > primary_term
}

/// Whether Node `node` holds an in-sync Replica of Shard `s` as its Catalog places it, which a
/// search may read; a Node alone in its Catalog too ([`holds_primary`]).
pub(crate) fn holds_in_sync(s: &ShardRange, node: Uuid) -> bool {
    s.in_sync.contains(&node)
}

/// Why `shard`, the Replica of Shard `s` on Node `node` as its Catalog places it, serves no
/// search now; `None` if it serves one (clustering design section 9.4). Only a member of the
/// In-sync set serves one. A Secondary Replica serves one while in touch with its Primary Replica
/// ([`ShardHost::hears_primary`]), or while its Node's Catalog is `current` ([`catalog_current`]):
/// by CL2 and CL3 a member of the In-sync set of the latest Catalog holds every acknowledged
/// write, and a current Catalog misses only the changes of the last moments. So it serves while
/// its Primary Replica's Node is lost, until the change of Primary Replica (`thoth-ng-6xc9.60`);
/// cut off from both, it may never hear of its removal from the set (`thoth-ng-6xc9.5`), and
/// stops before its Primary Replica could have it removed: being in touch ends
/// `server.replica_lag_timeout` past the sending of an ask its Primary Replica heard when it
/// lacked nothing that one held durably ([`ShardHost::in_touch`]). And, unless the search takes it `lagging`, while its
/// Indexing lag has not passed `search.freshness_target` since it was last below
/// `search.freshness_resume` (`Shard::indexing_lag`, `thoth-ng-6xc9.18`): the Primary Replica's
/// throttle bounds its own. The Primary Replica of a set holding other members serves one while
/// it holds, as the Primary Replica, a lease from each (CL12), or its Node's Catalog is current
/// (`thoth-ng-6xc9.95`): a change of Primary Replica its Node has not applied deposed it no
/// sooner than either ends, as the Replica named waits out the lease it granted and a Catalog
/// window past the change (`Coordinator::hold_move`). A Move's source that handed over
/// ([`fenced`]) serves one only while its Node's Catalog is current, alone in its set too
/// (`thoth-ng-6xc9.103`): its destination takes writes a Catalog window past the change
/// (`ShardHost::writes_from`), by when the source's Node has applied it or its Catalog is current
/// no more. `current` is read only when contact is out.
pub(crate) fn refuses_searches(
    s: &ShardRange,
    node: Uuid,
    shard: &ShardHost,
    lagging: bool,
    current: impl FnOnce() -> bool,
) -> Option<&'static str> {
    if !holds_in_sync(s, node) {
        return Some("not in its In-sync set");
    }
    if holds_primary(s, node) {
        let others = || {
            (s.in_sync.iter())
                .filter(|n| **n != node)
                .map(|n| n.as_u128())
        };
        // A Move's fenced source, or a Replica named waiting out its lease, holds none; a fenced
        // source alone in its set serves on its Catalog alone too (thoth-ng-6xc9.103).
        let primary = shard.shard.replica().role == ReplicaRole::PrimaryReplica;
        let (fenced, alone) = (fenced(shard, s.primary_term), others().next().is_none());
        let leased = !fenced && (alone || (primary && shard.shard.leased_by(others())));
        let refused = match fenced {
            true => "handed over to its Move's destination, its Node's Catalog not known current",
            false => "holding no lease from every other member of its In-sync set, its Node's Catalog not known current",
        };
        return (!leased && !current()).then_some(refused);
    }
    if !shard.hears_primary() && !current() {
        return Some("out of touch with its Primary Replica, its Node's Catalog not known current");
    }
    (!lagging && shard.shard.indexing_lag().1).then_some("past its freshness target")
}

/// Whether `shard` serves a search now ([`refuses_searches`]). Read where this Node picks its
/// own Replica for a search ([`Coordinator::search_replica`]) and where it serves another Node's
/// round (`ShardService::readable`).
pub(crate) fn serves_searches(
    s: &ShardRange,
    node: Uuid,
    shard: &ShardHost,
    lagging: bool,
    current: impl FnOnce() -> bool,
) -> bool {
    refuses_searches(s, node, shard, lagging, current).is_none()
}

/// Whether this Node's Catalog, `store`'s, is current enough to stand for a Secondary Replica's
/// contact with its Primary Replica ([`refuses_searches`]): it holds every change committed until
/// a third of `lag_timeout`, `server.replica_lag_timeout`, ago, at most the Catalog's least
/// election timeout, 1.5 s, past which Raft takes its Leader to be lost
/// (`CatalogStore::current_within`): three of its heartbeats. A third, so that a Secondary
/// Replica cut off from both at once stops before its Primary Replica could have it removed,
/// which is no sooner than the timeout past the moment the oldest Seq it lacks became durable
/// there (`Followers::lag`): the Catalog's contact ends a third of the timeout past the last
/// heartbeat before the cut, so first while it lags by up to two thirds, 3.5 s with the
/// defaults, where a Secondary Replica keeping up lags by an ask or two.
pub(crate) fn catalog_current(store: &CatalogStore, lag_timeout: Duration) -> bool {
    store.current_within(current_window(store, lag_timeout))
}

/// How long past its Leader's last word a Catalog stays current ([`catalog_current`]): a third of
/// `lag_timeout`, at most the Catalog's least election timeout. A Primary Replica waits that long
/// past applying a member's removal from its In-sync set before it acknowledges a write that
/// member lacks (CL13, `Followers::waits_on_left`), and a Replica named the Primary Replica past
/// the change before it takes writes (`Coordinator::hold_move`): by then the Node of the Replica
/// left out has applied the change too, or its Catalog is current no more.
pub(crate) fn current_window(store: &CatalogStore, lag_timeout: Duration) -> Duration {
    store.current_window(lag_timeout / 3)
}

/// The Nodes a search goes to, each with the positions of the Shards it answers for: `None` is
/// this Node.
pub(super) type Route = Vec<(Option<ShardClient>, Vec<usize>)>;

/// How a page's token names the Replica of a Shard that answered (clustering design section
/// 9.4): by the low 32 bits of its Node's id, random in a UUIDv7, so two Replicas of one Shard
/// share a name about once in four billion pairs; a page may then read the other, as one whose
/// Replica left the In-sync set does.
pub(super) fn replica_name(node: Uuid) -> u32 {
    node.as_u128() as u32
}

/// Where a shard op goes.
pub(crate) enum To {
    /// This Node, which hosts the Shard: a function call.
    Here(Arc<ShardHost>),
    /// Another Node, through the transport.
    Node(ShardClient),
}

/// The Collection of Shard `identity` in `catalog`, if active, and the Shard's position in it.
pub(crate) fn locate(catalog: &Catalog, identity: ShardIdentity) -> Option<(&Collection, usize)> {
    let c = (catalog.collections.iter())
        .find(|c| c.id.as_u128() == identity.collection_id && c.state == CollectionState::Active)?;
    let at = (c.shards.iter()).position(|s| s.shard_id == identity.shard_id)?;
    Some((c, at))
}

/// Refuses a write to Shard `at` of `c` while its In-sync set is smaller than `c`'s
/// `min_in_sync`, retryably (clustering design section 9.2): checked by its Primary Replica.
pub(crate) fn takes_writes(c: &Collection, at: usize) -> Result<(), ApiError> {
    let s = &c.shards[at];
    match c.short_of_in_sync(s) {
        false => Ok(()),
        true => Err(ApiError::InSyncBelowMin(format!(
            "Shard {} of `{}` has {} Replicas in its In-sync set, fewer than its `min_in_sync` of {}: retry shortly, a write with the same Op id",
            s.shard_id,
            c.name,
            s.in_sync.len(),
            c.min_in_sync
        ))),
    }
}

/// `call`, the shard op `op` that only reads, sent to the Node `client` reaches, answered by
/// `until`, set before the request deadline: past it 503, logged with the Node, the op and how
/// long it waited, so that a call no answer came back for is named, not left to an unexplained
/// 504 (thoth-ng-yyyx.72). The transport fails a call sooner when no connection to the Node is
/// made, or its connection stops answering pings (`transport::http2`), so a call still waiting
/// then was most likely taken by a Node that did not answer it; not surely, as for one sent
/// close to `until` (thoth-ng-5jsm.4).
pub(super) async fn answered_by<T>(
    until: Instant,
    (client, op): (&ShardClient, &str),
    call: impl std::future::Future<Output = Result<T, ApiError>>,
) -> Result<T, ApiError> {
    let asked = Instant::now();
    match tokio::time::timeout_at(until.into(), call).await {
        Ok(answer) => answer,
        Err(_) => {
            let (node, waited) = (client.node(), asked.elapsed());
            tracing::warn!(node, op, ?waited, "a call to another Node had no answer by nine tenths of the request deadline: answered 503");
            Err(ApiError::ShardUnavailable)
        }
    }
}

/// A write's call to another Node, for Shard `shard` of the Collection `collection`, logged at
/// WARN if it is given up unanswered, at the request deadline or with its client gone: its
/// outcome is unknown, and the Node it went to is named (thoth-ng-yyyx.77). A batch's part,
/// which goes on without its client, is given up at its own deadline, each logged so.
struct Unanswered<'a> {
    node: &'a str,
    op: &'static str,
    collection: &'a str,
    shard: u32,
    asked: Instant,
    answered: bool,
}

impl Drop for Unanswered<'_> {
    fn drop(&mut self) {
        if !self.answered {
            let (node, op, collection, shard) = (self.node, self.op, self.collection, self.shard);
            let waited = self.asked.elapsed();
            tracing::warn!(node, op, collection, shard, ?waited, "a write's call to another Node had no answer when the write was given up, at the request deadline or with its client gone: its outcome is unknown");
        }
    }
}

impl Coordinator {
    /// Where an op that Shard `at` of `c`'s Primary Replica serves goes, as `catalog` places it,
    /// with the Primary term it carries. 503 for a Shard with no Primary Replica, for one placed
    /// here and not open, and for one on a Node the Catalog has no cluster address for.
    pub(crate) fn primary(
        &self,
        catalog: &Catalog,
        c: &Collection,
        at: usize,
    ) -> Result<(To, u64), ApiError> {
        let s = &c.shards[at];
        let to = match holds_primary(s, self.node_id()) {
            true => To::Here(self.service.shard(c.identity(at))?),
            false => To::Node(self.client(catalog, s.primary_replica)?),
        };
        Ok((to, s.primary_term))
    }

    /// The shard ops of Node `node`, at its cluster address in `catalog`; 503 for none, or a Node
    /// the Catalog has no cluster address for.
    pub(super) fn client(
        &self,
        catalog: &Catalog,
        node: Option<Uuid>,
    ) -> Result<ShardClient, ApiError> {
        let node = node.and_then(|n| catalog.nodes.get(&n));
        let address = node.and_then(|n| n.addr.cluster.as_deref());
        let address = address.ok_or(ApiError::ShardUnavailable)?;
        Ok(ShardClient::new(self.catalog.transport(), address))
    }

    /// The Node whose Replica of Shard `at` of `c` a search reads (clustering design sections 6.2
    /// and 9.4), of the members of its In-sync set but those `tried`, which did not answer this
    /// search, and this Node while its Replica serves no search ([`serves_searches`]): the one a
    /// page's token `named` ([`replica_name`]), so that its pages read the Replicas that ranked
    /// its first; otherwise this Node; otherwise one drawn by `seed`, random for each search, so
    /// that the searches of a Node holding no Replica of the Shard spread evenly over its
    /// in-sync Replicas with no state kept, where the lowest Node id would take them all. With
    /// none left, the least lagging of the Secondary Replicas past their freshness target
    /// (`thoth-ng-6xc9.18`), as `lagging` gives each that refused this search by its Indexing
    /// lag in ms, and this Node's, read here, if it is one not `tried`: the Shard is read
    /// behind rather than left out, as while its Primary Replica is lost. Each with whether it
    /// is one such. None when none is left.
    pub(super) fn search_replica(
        &self,
        c: &Collection,
        at: usize,
        (named, tried, seed): (Option<u32>, &BTreeSet<(usize, Uuid)>, u64),
        lagging: &BTreeMap<(usize, Uuid), u64>,
    ) -> Option<(Uuid, bool)> {
        let (s, here) = (&c.shards[at], self.node_id());
        let shard = self.service.shard(c.identity(at)).ok();
        let current = || catalog_current(&self.catalog, self.server.replica_lag_timeout);
        let serves_here = |lagging| {
            let serves = |shard: &Arc<ShardHost>| serves_searches(s, here, shard, lagging, current);
            !tried.contains(&(at, here)) && shard.as_ref().is_some_and(serves)
        };
        let members: Vec<Uuid> = (s.in_sync.iter().copied())
            .filter(|n| !tried.contains(&(at, *n)) && (*n != here || serves_here(false)))
            .collect();
        let named = named.and_then(|named| members.iter().find(|n| replica_name(**n) == named));
        let fresh = match (named, members.contains(&here)) {
            (Some(named), _) => Some(*named),
            (None, true) => Some(here),
            (None, false) if members.is_empty() => None,
            (None, false) => {
                let drawn = seed.wrapping_add(at as u64) % members.len() as u64;
                Some(members[drawn as usize])
            }
        };
        if let Some(fresh) = fresh {
            return Some((fresh, false));
        }
        let lag = |shard: &Arc<ShardHost>| shard.shard.indexing_lag().0.as_millis() as u64;
        let local = (shard.as_ref().filter(|_| serves_here(true))).map(|s| (lag(s), here));
        let refused = lagging.iter().filter(|((of, _), _)| *of == at);
        let least = refused
            .map(|((_, node), lag)| (*lag, *node))
            .chain(local)
            .min();
        least.map(|(_, node)| (node, true))
    }

    /// The refusal of a search of `c`, a Collection of more than one Replica, that no in-sync
    /// Replica of its Shard `at` serves now (thoth-ng-6xc9.61): it names the Shard, and each
    /// member of its In-sync set as this Node's Catalog holds it with why it did not answer, as
    /// far as this Node knows: its own Replica's reason ([`refuses_searches`]); another's, past
    /// its freshness target by the lag its refusal named (`lagging`), or not reached or refusing
    /// the search as unavailable, as the search `tried` it, which another Node does not explain.
    /// It names a failover where this Node takes one to be under way: its Primary Replica lost
    /// ([`Self::lost_primary`]), or here and not done taking the role, its Primary term marker
    /// not committed ([`failing_over`], `thoth-ng-6xc9.161`).
    pub(super) fn unserved(
        &self,
        c: &Collection,
        at: usize,
        tried: &BTreeSet<(usize, Uuid)>,
        lagging: &BTreeMap<(usize, Uuid), u64>,
    ) -> ApiError {
        let (s, here) = (&c.shards[at], self.node_id());
        let current = || catalog_current(&self.catalog, self.server.replica_lag_timeout);
        let why = |node: Uuid| -> String {
            let role = match holds_primary(s, node) {
                true => "the Primary Replica",
                false => "a Secondary Replica",
            };
            let open = self.service.shard(c.identity(at));
            let why = match (lagging.get(&(at, node)), open) {
                (Some(lag), _) => format!("past its freshness target, {lag} ms behind"),
                (None, Err(_)) if node == here => "not open".into(),
                (None, Ok(shard)) if node == here => {
                    let refused = refuses_searches(s, here, &shard, false, current);
                    refused.unwrap_or("did not answer this search").into()
                }
                // Another Node's refusal does not say why.
                _ if tried.contains(&(at, node)) => "not reached, or refused it unavailable".into(),
                _ => "not tried in the time the search had".into(),
            };
            let this = if node == here { ", this one" } else { "" };
            format!("{role} on Node {node}{this}: {why}")
        };
        let members: Vec<String> = s.in_sync.iter().map(|n| why(*n)).collect();
        let members = match members.is_empty() {
            true => "its In-sync set is empty".to_owned(),
            false => members.join("; "),
        };
        // Its Primary Replica tried and not read, or counted down here (thoth-ng-6xc9.84); or
        // here, its Primary term marker not committed (thoth-ng-6xc9.161).
        let tried_primary = s.primary_replica.is_some_and(|p| tried.contains(&(at, p)));
        let unmarked = || {
            let shard = self.service.shard(c.identity(at)).ok()?;
            let primary = shard.shard.replica().role == ReplicaRole::PrimaryReplica;
            (primary && failing_over(c, at, here, &shard)).then(|| {
                "its Primary Replica, on this Node, has not committed its Primary term marker, which it does once its In-sync set holds it".to_owned()
            })
        };
        let failover = (self.lost_primary((c, at), tried_primary).or_else(unmarked))
            .map_or(String::new(), |why| format!("; failover: {why}"));
        ApiError::SearchUnserved(format!(
            "Shard {} of `{}` has no in-sync Replica that serves this search now: {members}{failover}; retry shortly",
            s.shard_id, c.name
        ))
    }

    /// The Nodes a search sends its Shards `ats` to, in order, as `catalog` places them, each to
    /// the Node `read` gives it by its position ([`Coordinator::search_replica`]): each Node with
    /// the positions of the Shards it answers for, in order. `None` is this Node, first when it
    /// answers for any. 503 for a Shard `read` gives none, with no in-sync Replica to read, or one
    /// on a Node the Catalog has no cluster address for, as a lost one; with `partial`, such a
    /// Shard is left out instead, and returned by its position.
    pub(super) fn search_route(
        &self,
        catalog: &Catalog,
        (ats, read): (&[usize], &[Option<Uuid>]),
        partial: bool,
    ) -> Result<(Route, BTreeSet<usize>), ApiError> {
        let here = self.node_id();
        let (mut nodes, mut missing) = (BTreeMap::<_, Vec<usize>>::new(), BTreeSet::new());
        for &at in ats {
            let node = match read[at] {
                Some(node) => (node != here).then_some(node),
                None if partial => {
                    missing.insert(at);
                    continue;
                }
                None => return Err(ApiError::ShardUnavailable),
            };
            nodes.entry(node).or_default().push(at);
        }
        let mut route = Vec::with_capacity(nodes.len());
        for (node, ats) in nodes {
            match node.map(|n| self.client(catalog, Some(n))).transpose() {
                Ok(client) => route.push((client, ats)),
                Err(_) if partial => missing.extend(ats),
                Err(e) => return Err(e),
            }
        }
        Ok((route, missing))
    }

    /// The codec of `c`'s declared fields: its host's, or, on a Node holding none of its Shards,
    /// one from the Catalog's field ids. 503 for a Collection of before whose field dictionary
    /// the Catalog does not record yet.
    pub(crate) fn codec(&self, c: &Collection) -> Result<Arc<Codec>, ApiError> {
        if let Some(host) = lock(&self.hosts).get(&c.id) {
            return Ok(Arc::clone(&host.codec));
        }
        let ids = c.declared_ids().ok_or(ApiError::ShardUnavailable)?;
        Ok(Arc::new(Codec::new(&c.fields, &ids)))
    }

    /// Appends `mutations` as one Batch on Shard `at` of `c`, at its Primary Replica under its
    /// Primary term, both as `catalog` gives them (clustering design section 6.4), sent again on
    /// a stale route ([`Coordinator::served`]).
    pub(crate) async fn append(
        &self,
        catalog: &Catalog,
        (c, at): (&Collection, usize),
        op_id: Vec<u8>,
        mutations: Vec<RecordBody>,
        wait: Duration,
    ) -> Result<Appended, ApiError> {
        let identity = c.identity(at);
        let (to, primary_term) = self.primary(catalog, c, at)?;
        if let (To::Here(shard), None) = (&to, self.remote()) {
            // A Move's source may fence it under the call (its hand-over), and a Replica named
            // the Primary Replica takes the role only once its lease has run out: through the
            // shard service, a refusal then is a stale route, held as any other.
            let named = shard.shard.replica().role == ReplicaRole::PrimaryReplica;
            if named && !fenced(shard, primary_term) && c.shards[at].moving.is_none() {
                takes_writes(c, at)?;
                let appended = shard_ops::append(shard, primary_term, op_id, mutations, wait);
                return appended.await.map_err(|e| self.failed(c, at, e));
            }
        }
        let request = ShardRequest::append(identity, primary_term, op_id, mutations, wait)?;
        self.served((c, at), to, request, Instant::now())
            .await?
            .appended()
    }

    /// The answer to the op `request` makes for Shard `at` of `c` under the Primary term
    /// `catalog` gives, from the Node `catalog` places its Primary Replica on, sent again on a
    /// stale route ([`Coordinator::served`]), for a request begun at `start`. A Delete job's ops
    /// go this way (clustering design section 6.4).
    pub(crate) async fn on_primary(
        &self,
        catalog: &Catalog,
        c: &Collection,
        at: usize,
        start: Instant,
        request: impl FnOnce(ShardIdentity, u64) -> ShardRequest,
    ) -> Result<ShardResponse, ApiError> {
        let (to, primary_term) = self.primary(catalog, c, at)?;
        let request = request(c.identity(at), primary_term);
        self.served((c, at), to, request, start).await
    }

    /// `request`, an op Shard `at` of `c`'s Primary Replica serves, sent `to` the Node this
    /// Node's Catalog places that Replica on, this Node's a call to its own shard service, for a
    /// request begun at `start` ([`Coordinator::sent`]). Refused there on a stale route, it is
    /// routed again and sent once more, under the Primary term it then gives, from the Catalog
    /// [`Coordinator::route_again`] gives, until served; and once held for the ingest wait, or
    /// until nine tenths of the request deadline from `start` if that comes first, answered
    /// [`ApiError::NoPrimaryReplica`]: so a write or a get waits out a Move's hand-over
    /// (clustering design sections 6.1 and 8). While that Catalog lists the Shard's Move at its
    /// catch-up, whose hand-over refuses the Shard's calls until a Catalog names the
    /// destination, it is held instead until nine tenths of the request deadline from `start`,
    /// so a hand-over slower than the ingest wait is waited out too (thoth-ng-yyyx.69). Safe
    /// for a write: its Op id deduplicates it. A Primary Replica of a Collection of more than
    /// one Replica whose Node is not reached is held as a stale route: the Leader names another
    /// once that Node has been silent past `server.primary_replica_timeout` (section 9.3); so is
    /// the one named in its place while it waits out its lease, refused `failover`. A hold that
    /// met either, or the Primary Replica's Node counted down by this Node as the Leader, ends
    /// `failover` rather than `NoPrimaryReplica` ([`Coordinator::lost_primary`],
    /// `thoth-ng-6xc9.84`).
    pub(crate) async fn served(
        &self,
        (c, at): (&Collection, usize),
        to: To,
        mut request: ShardRequest,
        start: Instant,
    ) -> Result<ShardResponse, ApiError> {
        let unreached = |to: &To| matches!(to, To::Node(_)) && c.replicas > 1;
        let mut lost = unreached(&to);
        let mut answer = self.send((c, at), to, &request, start).await;
        let mut failover = self.failover_of((c, at), &answer, lost);
        let mut held = None;
        loop {
            let version = match answer {
                Err(ApiError::Misrouted(version)) => version,
                Err(ApiError::ShardUnavailable) if lost => 0,
                Err(ApiError::Failover(_)) => 0,
                _ => return answer,
            };
            let catalog = match self.route_again(&mut held, version, start).await {
                Err(ApiError::NoPrimaryReplica) => {
                    return Err(failover.unwrap_or(ApiError::NoPrimaryReplica))
                }
                catalog => catalog?,
            };
            let (identity, primary_term) = request.primary_term().expect("a Primary Replica's op");
            let (c, at) = locate(&catalog, identity).ok_or(ApiError::ShardUnavailable)?;
            let moving = c.shards[at].moving.as_ref();
            if moving.is_some_and(|m| m.step == MoveStep::CatchUp) {
                let bound = start + self.server.request_deadline * 9 / 10;
                held = held.map(|(since, _)| (since, bound));
            }
            let (to, term) = self.primary(&catalog, c, at)?;
            *primary_term = term;
            lost = unreached(&to);
            answer = self.send((c, at), to, &request, start).await;
            failover = self.failover_of((c, at), &answer, lost).or(failover);
        }
    }

    /// `request` for Shard `at` of `c`, sent `to` its Node: another's through the transport
    /// ([`Coordinator::sent`]), this one's to its own shard service, which checks it as another
    /// Node's would.
    async fn send(
        &self,
        (c, at): (&Collection, usize),
        to: To,
        request: &ShardRequest,
        start: Instant,
    ) -> Result<ShardResponse, ApiError> {
        let answer = match (to, self.remote()) {
            (To::Node(client), _) => return self.sent((c, at), &client, request, start).await,
            (To::Here(_), Some(remote)) => remote.call(request).await,
            (To::Here(_), None) => self.service.serve(request.clone()).await,
        };
        answer.map_err(|e| self.failed(c, at, e))
    }

    /// `request` for Shard `at` of `c`, sent to `client` for a request begun at `start`. A Node
    /// that does not answer a read (a get, a Delete job's state, list or pending count) is a 503
    /// by nine tenths of the request deadline from `start` ([`answered_by`]): one bound for all
    /// the request's calls, so that a Delete job's reads, made Shard after Shard, answer before
    /// the deadline too (thoth-ng-yyyx.77). One that does not answer a write within the request
    /// deadline leaves its outcome unknown, as the deadline does, and is named once the write
    /// is given up ([`Unanswered`]).
    async fn sent(
        &self,
        (c, at): (&Collection, usize),
        client: &ShardClient,
        request: &ShardRequest,
        start: Instant,
    ) -> Result<ShardResponse, ApiError> {
        let op = request.op();
        if let ShardRequest::Get { .. }
        | ShardRequest::DeleteJobState { .. }
        | ShardRequest::DeleteJobs { .. }
        | ShardRequest::PendingDeleteJobs { .. } = request
        {
            let until = start + self.server.request_deadline * 9 / 10;
            return answered_by(until, (client, op), client.call(request)).await;
        }
        let mut unanswered = Unanswered {
            node: client.node(),
            op,
            collection: &c.name,
            shard: c.shards[at].shard_id,
            asked: Instant::now(),
            answered: false,
        };
        let answer = tokio::time::timeout(self.server.request_deadline, client.call(request));
        let answer = answer.await;
        unanswered.answered = answer.is_ok();
        answer.unwrap_or(Err(ApiError::Deadline))
    }

    /// The Catalog to route a call again from, refused on a stale route by a Node whose Catalog
    /// is at `version`, for a request begun at `start`: this Node's once it holds that version,
    /// at once the first time; after that, while a Node whose Catalog is behind this one's
    /// refuses, or one this Node's still routes to under a Primary term its Replica has left (a
    /// Move's hand-over), this Node's newest after a pause of an eighth of the time held so
    /// far, from 10 ms up to half a second, so that a hand-over that never ends is not asked
    /// every 10 ms for the whole hold (thoth-ng-yyyx.117); until the ingest wait has passed
    /// since the first refusal, then [`ApiError::NoPrimaryReplica`]. `held` is when the call
    /// was first refused and when its hold ends, set then; [`Coordinator::served`] moves the
    /// end while a Move hands the Shard over. Neither wait runs past nine tenths of the request
    /// deadline from `start`, the bound of a read's calls, so that no call is sent again once
    /// it has passed (thoth-ng-yyyx.114).
    pub(super) async fn route_again(
        &self,
        held: &mut Option<(Instant, Instant)>,
        version: u64,
        start: Instant,
    ) -> Result<Arc<Catalog>, ApiError> {
        let bound = start + self.server.request_deadline * 9 / 10;
        let catalog = self.catalog_at(version, bound).await?;
        let now = Instant::now();
        let Some((since, until)) = *held else {
            *held = Some((now, (now + self.server.ingest_wait).min(bound)));
            return match now < bound {
                true => Ok(catalog),
                false => Err(ApiError::NoPrimaryReplica),
            };
        };
        let pause =
            ((now - since) / 8).clamp(Duration::from_millis(10), Duration::from_millis(500));
        tokio::time::sleep_until((now + pause).min(until).into()).await;
        match Instant::now() < until {
            true => Ok(self.catalog.snapshot()),
            false => Err(ApiError::NoPrimaryReplica),
        }
    }

    /// This Node's Catalog once it holds `version`, waited for until `until`, nine tenths of
    /// the request deadline from the request's start, so that the call is answered before it:
    /// 503 if it does not by then, logged with both versions.
    pub(super) async fn catalog_at(
        &self,
        version: u64,
        until: Instant,
    ) -> Result<Arc<Catalog>, ApiError> {
        loop {
            let catalog = self.catalog.snapshot();
            if catalog.version >= version {
                return Ok(catalog);
            }
            if Instant::now() >= until {
                let held = catalog.version;
                tracing::warn!(named = version, held, "another Node refused a call naming a Catalog version this Node did not reach in time: answered 503");
                return Err(ApiError::ShardUnavailable);
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    }

    /// Answers a shard op another Node sent ([`ShardService::serve`]), a Move's export, its
    /// parts, its log or its hand-over here ([`Coordinator::export_shard`],
    /// [`Coordinator::export_part`], [`Coordinator::ship_log`],
    /// [`Coordinator::fence_for_hand_over`]), a Secondary Replica's ask of its Primary
    /// Replica's log ([`Coordinator::ship_replica`]), and a Node's heartbeat
    /// ([`Coordinator::heartbeat_from`]). A search's round, an op naming its Shards
    /// ([`ShardRequest::named`]), holds a place in this Node's search cap until its answer is
    /// built, waiting for one when none is free ([`Coordinator::round_slot`]). A Shard the op
    /// finds failed stops this Node, as a request made here does.
    async fn serve_shard(
        self: Arc<Self>,
        mut request: ShardRequest,
    ) -> Result<ShardResponse, ApiError> {
        if let ShardRequest::ExportShard { shard, move_id } = request {
            let this = Arc::clone(&self);
            let export = tokio::task::spawn_blocking(move || this.export_shard(shard, move_id));
            let export = export
                .await
                .map_err(|e| ApiError::Internal(e.to_string()))?;
            return Ok(ShardResponse::ExportShard {
                export: Box::new(export?),
            });
        }
        if let ShardRequest::HandOver { shard, move_id } = request {
            let this = Arc::clone(&self);
            let fence =
                tokio::task::spawn_blocking(move || this.fence_for_hand_over(shard, move_id));
            let fence = fence.await.map_err(|e| ApiError::Internal(e.to_string()))?;
            return Ok(ShardResponse::HandOver { through: fence? });
        }
        if let ShardRequest::ExportPart {
            shard,
            move_id,
            manifest_id,
            part,
        } = request
        {
            let this = Arc::clone(&self);
            let part = tokio::task::spawn_blocking(move || {
                this.export_part(shard, (move_id, manifest_id), part)
            });
            let bytes = part
                .await
                .map_err(|e| ApiError::Internal(e.to_string()))??;
            return Ok(ShardResponse::ExportPart {
                hash: *blake3::hash(&bytes).as_bytes(),
                bytes: ciborium::Value::Bytes(bytes),
            });
        }
        if let ShardRequest::ShipLog {
            shard,
            move_id,
            from,
            held,
        } = request
        {
            let this = Arc::clone(&self);
            let shipped =
                tokio::task::spawn_blocking(move || this.ship_log(shard, move_id, (from, held)));
            let (bytes, end) = shipped
                .await
                .map_err(|e| ApiError::Internal(e.to_string()))??;
            return Ok(ShardResponse::ShipLog {
                hash: *blake3::hash(&bytes).as_bytes(),
                bytes: ciborium::Value::Bytes(bytes),
                end,
            });
        }
        if let ShardRequest::ShipReplica {
            shard,
            node,
            from,
            held,
            committed,
            serves,
            primary_term,
        } = request
        {
            let ask = (from, held, committed);
            let asker = (serves, primary_term);
            let (bytes, end, primary_term) = self.answer_replica(shard, node, ask, asker).await?;
            return Ok(ShardResponse::ShipReplica {
                hash: *blake3::hash(&bytes).as_bytes(),
                bytes: ciborium::Value::Bytes(bytes),
                end,
                primary_term,
            });
        }
        if let ShardRequest::Heartbeat {
            node,
            epoch,
            stamp,
            ref shards,
        } = request
        {
            let ((epoch, stamp), withheld) = self.heartbeat_from(node, (epoch, stamp), shards);
            return Ok(ShardResponse::Heartbeat {
                epoch,
                stamp,
                withheld,
            });
        }
        if let ShardRequest::Left {
            shard,
            node,
            primary_term,
            now,
        } = request
        {
            let this = Arc::clone(&self);
            let heard = move || this.left_by(shard, node, (primary_term, now));
            // Not awaited: the change of commit mode the word brings waits on `changes`, and the
            // Node stopping, which waits for this answer, holds writes routed to it until its
            // Shards close (thoth-ng-6xc9.124). A word lost or late leaves the waits as they were.
            drop(tokio::task::spawn_blocking(heard));
            return Ok(ShardResponse::Left {});
        }
        if let ShardRequest::MoveProgress { shard, move_id } = request {
            let progress = self.move_progress(move_id);
            let held = self.seq_held(shard);
            let appended_at_ms = self.appended_at(move_id, shard).await;
            return Ok(ShardResponse::MoveProgress {
                progress,
                held,
                appended_at_ms,
                node: Some(self.node_id()),
                waiting: self.waits_to_lead(shard, move_id),
            });
        }
        let (shard, named) = (request.primary_term().map(|(s, _)| s), request.named());
        let _slot = match named.is_empty() {
            true => None,
            false => Some(self.round_slot().await?),
        };
        let answer = self.service.serve(request).await;
        // An op of one Shard fails whole; a search's round answers each Shard's outcome.
        let failures: Vec<_> = match &answer {
            Err(e) => shard.map(|s| (s, e)).into_iter().collect(),
            Ok(a) => (named.into_iter().zip(a.refusals()))
                .filter_map(|(s, e)| Some((s, e?)))
                .collect(),
        };
        let catalog = self.catalog.snapshot();
        for (identity, e) in failures {
            if let (ApiError::ShardFailed(_), Some((c, at))) = (e, locate(&catalog, identity)) {
                self.failed(c, at, e.clone());
            }
        }
        answer
    }
}

/// A Node's side of the network between Nodes that serves, beside what its Catalog serves
/// there, the shard ops the other Nodes send its Coordinator, once that is open. A Node starting
/// or stopped answers them 503.
pub(super) struct ShardOps {
    pub(super) network: Arc<dyn Network>,
    pub(super) coordinator: Arc<OnceLock<Weak<Coordinator>>>,
}

impl Network for ShardOps {
    fn serve(&self, address: &str, rest: Handler) {
        let coordinator = Arc::clone(&self.coordinator);
        let serve = move |request| {
            // Held while the op runs, as a request's call holds it.
            let coordinator = coordinator.get().and_then(Weak::upgrade);
            async move {
                let coordinator = coordinator.ok_or(ApiError::ShardUnavailable)?;
                coordinator.serve_shard(request).await
            }
        };
        self.network
            .serve(address, shard_service::handler(serve, rest));
    }

    fn transport(&self, address: &str) -> Arc<dyn Transport> {
        self.network.transport(address)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::coordinator::CollectionDecl;
    use crate::transport::Faults;
    use serde_json::json;
    use std::path::Path;
    use thoth_engine::fs::RealFs;
    use thoth_format::Codebook;

    /// A Node over `dir` on `network`, holding the tests' cluster key, whose Packs seal, and
    /// whose Segments are built from them, within a moment.
    fn open(dir: &Path, network: &Arc<InMemoryNetwork>) -> Arc<Coordinator> {
        tuned(dir, network, |_| {})
    }

    /// [`open`], its configuration changed by `tune`.
    fn tuned(
        dir: &Path,
        network: &Arc<InMemoryNetwork>,
        tune: fn(&mut Config),
    ) -> Arc<Coordinator> {
        let mut config = Config::default();
        config.server.data_dir = dir.to_owned();
        config.server.request_deadline = Duration::from_secs(5);
        config.engine.log.seal_age = Duration::from_millis(100);
        config.engine.log.maintenance_interval = Duration::from_millis(50);
        // The test calls the coordinator directly, so no key is ever presented.
        for (file, name) in [
            (&mut config.server.management_key_file, "management.keys"),
            (&mut config.server.document_key_file, "document.keys"),
        ] {
            *file = dir.join(name);
            std::fs::write(&*file, "").unwrap();
        }
        config.server.cluster_key_file = dir.join("cluster.key");
        std::fs::write(&config.server.cluster_key_file, "cluster-key").unwrap();
        config.server.max_shards_per_collection = 4;
        tune(&mut config);
        config.validate().unwrap();
        Coordinator::open_on(Arc::new(RealFs), &config, Arc::clone(network)).unwrap()
    }

    fn put(c: &Coordinator, collection: &Collection, pk: &str) -> RecordBody {
        let document = serde_json::from_value(json!({ "fields": { "title": pk } })).unwrap();
        RecordBody::Put(c.codec(collection).unwrap().put(pk, document).unwrap())
    }

    #[test]
    fn a_call_on_a_stale_route_is_refused_and_sent_once_more_where_the_named_version_places_it() {
        let network = InMemoryNetwork::new(0, Faults::default());
        let dirs: Vec<_> = (0..4).map(|_| tempfile::tempdir().unwrap()).collect();
        let nodes: Vec<_> = dirs.iter().map(|d| open(d.path(), &network)).collect();
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        let ids: Vec<Uuid> = nodes.iter().map(|n| n.node_id()).collect();
        for node in &nodes[1..] {
            rt.block_on(node.join(ids[0].to_string())).unwrap();
        }
        let decl = json!({ "name": "notes", "shards": 4, "fields": { "title": {} } });
        let decl: CollectionDecl = serde_json::from_value(decl).unwrap();
        // Sent again while a Node placed is late to open its Replica, as a client does.
        let start = Instant::now();
        while let Err(e) = rt.block_on(nodes[0].create_collection("default", decl.clone())) {
            assert!(matches!(e, ApiError::ClusterUnavailable(_)), "{e:?}");
            assert!(start.elapsed() < Duration::from_secs(120), "{e}");
        }
        // Node 1 routes a write to Shard `at`, held by Node 2, from a Catalog of its own that
        // places it on Node 3.
        let (a, catalog) = (&nodes[1], nodes[1].catalog());
        let tenant = a.server.tenant.id;
        let c = catalog.collection(tenant, "notes").unwrap();
        let at = (c
            .shards
            .iter()
            .position(|s| s.primary_replica == Some(ids[2])))
        .unwrap();
        let mut stale = (*catalog).clone();
        let i = stale.collections.iter().position(|s| s.id == c.id).unwrap();
        stale.collections[i].shards[at].primary_replica = Some(ids[3]);
        let wait = Duration::from_secs(5);
        let append = |op_id: &str, pk: &str| {
            let mutations = vec![put(a, c, pk)];
            let c = (&stale.collections[i], at);
            a.append(&stale, c, op_id.into(), mutations, wait)
        };
        // Node 3 refuses; Node 1 routes it again by its own Catalog, to Node 2.
        let appended = rt.block_on(append("op-1", "doc-1")).unwrap();
        assert!(!appended.deduped);
        let shard = nodes[2].service.shard(c.identity(at)).unwrap();
        assert!(shard.shard.get(b"doc-1").unwrap().is_some());

        // Node 1 no longer hears the Leader, Node 0, and lacks a change Node 3 holds: refused
        // naming that version, it waits until it holds it too, once healed.
        network.partition(&ids[1].to_string(), &ids[0].to_string());
        rt.block_on(nodes[0].drain(ids[3], true)).unwrap();
        let version = nodes[0].catalog().version;
        while nodes[3].catalog().version < version {
            std::thread::sleep(Duration::from_millis(10));
        }
        assert!(a.catalog().version < version);
        let healing = Arc::clone(&network);
        let healer = std::thread::spawn(move || {
            std::thread::sleep(Duration::from_millis(300));
            healing.heal();
        });
        let start = Instant::now();
        let appended = rt.block_on(append("op-2", "doc-2")).unwrap();
        assert!(start.elapsed() >= Duration::from_millis(300));
        assert!(!appended.deduped);
        assert!(a.catalog().version >= version);
        healer.join().unwrap();
        // The same write through another Node, routed by its own Catalog: deduplicated.
        let (d, mutations) = (&nodes[3], vec![put(a, c, "doc-2")]);
        let routed = d.catalog();
        let again = d.append(&routed, (c, at), "op-2".into(), mutations, wait);
        let again = rt.block_on(again).unwrap();
        assert_eq!((again.ack, again.deduped), (appended.ack, true));
    }

    /// thoth-ng-yyyx.80: a Shard on a Node the Catalog holds no address for, as one a recovery
    /// took out, or with no in-sync Replica, is a 503 for a search, and left out of a partial one.
    #[test]
    fn a_partial_search_routes_around_a_shard_on_a_lost_node_or_with_no_replica_to_read() {
        let network = InMemoryNetwork::new(0, Faults::default());
        let dir = tempfile::tempdir().unwrap();
        let node = open(dir.path(), &network);
        let decl = json!({ "name": "notes", "shards": 3, "fields": { "title": {} } });
        let create = node.create_collection("default", serde_json::from_value(decl).unwrap());
        tokio::runtime::Runtime::new()
            .unwrap()
            .block_on(create)
            .unwrap();
        let catalog = node.catalog();
        let mut c = (catalog.collection(node.server.tenant.id, "notes"))
            .unwrap()
            .clone();
        c.shards[1].in_sync = BTreeSet::from([Uuid::now_v7()]);
        c.shards[2].in_sync.clear();
        let tried = BTreeSet::new();
        let read: Vec<_> = (0..3)
            .map(|at| node.search_replica(&c, at, (None, &tried, 0), &BTreeMap::new()))
            .map(|read| read.map(|(node, _)| node))
            .collect();
        let route = |partial| node.search_route(&catalog, (&[0, 1, 2], &read), partial);
        assert_eq!(route(false).err(), Some(ApiError::ShardUnavailable));
        let (route, missing) = route(true).unwrap();
        assert_eq!(missing, BTreeSet::from([1, 2]));
        let route: Vec<_> = (route.iter()).map(|(n, ats)| (n.is_none(), ats)).collect();
        assert_eq!(route, [(true, &vec![0])]);
    }

    /// A Codebook of four lists, trained once the Shards hold 48 vectors; a filtered vector
    /// search probes them too; the rerank keeps `top_k` candidates, so the Collection's cut,
    /// not each Shard's or Node's, decides which are reranked.
    fn coded(config: &mut Config) {
        let v = &mut config.engine.vector;
        (v.ivf_list_count, v.max_ivf_lists, v.nprobe) = (4, 4, 4);
        (v.training_sample_vectors, v.rerank_factor) = (48, 1);
        v.exact_filter_max_docs = 0;
    }

    /// [`coded`], training no Codebook: it is installed by hand.
    fn untrained(config: &mut Config) {
        coded(config);
        config.engine.vector.trainer_interval = Duration::ZERO;
    }

    /// The Codebook of `c`'s field `embedding` on every Replica `nodes` hold, once each holds the
    /// same one and has built every Segment's lists against it.
    fn coded_everywhere(nodes: &[&Arc<Coordinator>], c: &Collection) -> Codebook {
        let field = c.field_ids.as_ref().unwrap()["embedding"];
        let start = Instant::now();
        loop {
            let replicas: Vec<Arc<ShardHost>> =
                (nodes.iter()).flat_map(|n| n.replicas(c.id)).collect();
            let held: Vec<Option<Arc<Codebook>>> = (replicas.iter())
                .map(|s| s.vector(field).unwrap().codebook().unwrap())
                .collect();
            let file = |cb: &Option<Arc<Codebook>>| cb.as_ref().map(|cb| cb.encode().unwrap());
            let built = |s: &Arc<ShardHost>, version: u64| {
                let view = s.shard.search_view();
                let m = view.manifest();
                (m.segments.iter()).all(|segment| {
                    (segment.indexes.iter())
                        .any(|i| m.codebook_of(i).is_some_and(|cb| cb.version == version))
                })
            };
            if let Some(Some(cb)) = held.first() {
                let alike = held.iter().all(|h| file(h) == file(&held[0]));
                if replicas.len() == c.shards.len()
                    && alike
                    && replicas.iter().all(|s| built(s, cb.version()))
                {
                    return Codebook::clone(cb);
                }
            }
            assert!(start.elapsed() < Duration::from_secs(120), "no Codebook");
            std::thread::sleep(Duration::from_millis(50));
        }
    }

    /// Document `i` of a batch: the searched term a different number of times, another word
    /// every third, a language, a year, a vector and two token rows.
    fn note(i: u64) -> serde_json::Value {
        let (word, times) = (
            ["disk", "memory", "flash"][i as usize % 3],
            i as usize % 4 + 1,
        );
        let title = format!("{word} {} note {i}", vec!["search"; times].join(" "));
        let lang = ["en", "fr"][i as usize % 2];
        // Scattered over a cube 100 wide, so that 4-bit codes misorder near neighbours.
        let vector =
            [7_919, 104_729, 1_299_709, 15_485_863].map(|p| (i * p % 10_007) as f32 / 100.0);
        let tokens = [[i % 7, i % 5], [i % 3, 1]].map(|row| row.map(|x| x as f32));
        json!({ "pk": format!("doc-{i}"), "fields": { "title": title, "lang": lang, "year": 2000 + i },
            "vectors": { "embedding": vector, "tokens": tokens } })
    }

    #[test]
    fn searches_answer_alike_spread_over_nodes_and_on_one_node() {
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        let network = InMemoryNetwork::new(0, Faults::default());
        let dirs: Vec<_> = (0..4).map(|_| tempfile::tempdir().unwrap()).collect();
        let spread: Vec<_> = (dirs[..3].iter())
            .map(|d| tuned(d.path(), &network, coded))
            .collect();
        let leader = spread[0].node_id().to_string();
        for node in &spread[1..] {
            rt.block_on(node.join(leader.clone())).unwrap();
        }
        let decl = json!({ "name": "notes", "shards": 4, "fields": {
            "title": { "text": {} }, "lang": { "filter": true }, "year": { "filter": true },
            "embedding": { "vector": { "dims": 4, "metric": "l2" } },
            "tokens": { "multi_vector": { "dims": 2, "metric": "inner_product", "max_vectors": 2 } }
        }});
        let decl: CollectionDecl = serde_json::from_value(decl).unwrap();
        // Sent again while a Node placed is late to open its Replica, as a client does.
        let start = Instant::now();
        while let Err(e) = rt.block_on(spread[0].create_collection("default", decl.clone())) {
            assert!(matches!(e, ApiError::ClusterUnavailable(_)), "{e:?}");
            assert!(start.elapsed() < Duration::from_secs(120), "{e}");
        }
        let catalog = spread[0].catalog();
        let c = catalog
            .collection(spread[0].server.tenant.id, "notes")
            .unwrap();
        let holders: BTreeSet<_> = c.shards.iter().map(|s| s.primary_replica).collect();
        assert_eq!(holders.len(), 3, "{c:?}");
        // The same Collection on a Node alone, its id included, so that its Shards own the same
        // keys: created as a create is, by one Catalog change that places its Shards.
        let alone = tuned(
            dirs[3].path(),
            &InMemoryNetwork::new(0, Faults::default()),
            untrained,
        );
        let collection = Collection {
            field_ids: Some(BTreeMap::new()),
            ..c.clone()
        };
        let change = Change::Create {
            collection,
            max_collections: 2,
        };
        {
            let _change = lock(&alone.changes);
            alone.commit(change).unwrap();
            alone.reconcile_placed();
        }
        // The same batch on both: each Shard's part lands at the same Seqs, so the same DocKeys.
        let body = json!({ "documents": (0..60).map(note).collect::<Vec<_>>() }).to_string();
        let written = |node: &Arc<Coordinator>| {
            let put = node.put_documents(("default", "notes"), None, body.as_bytes());
            let parts = rt.block_on(put).unwrap();
            (parts.into_iter())
                .map(|p| (p.shard, p.documents, p.outcome.unwrap()))
                .collect::<Vec<_>>()
        };
        assert_eq!(written(&spread[1]), written(&alone));
        // A search's answer as JSON, without the freshness, which says when each Shard's
        // indexing caught up.
        let search = |node: &Coordinator, request: &serde_json::Value| {
            let request: SearchRequest = serde_json::from_value(request.clone()).unwrap();
            let found = rt
                .block_on(node.search(("default", "notes"), request))
                .unwrap();
            let mut found = serde_json::to_value(found).unwrap();
            found.as_object_mut().unwrap().remove("freshness");
            found
        };
        let every = json!({ "filter": { "range": { "field": "year", "gte": 0 } }, "top_k": 100 });
        for node in [&spread[0], &alone] {
            let start = Instant::now();
            while search(node, &every)["hits"].as_array().unwrap().len() < 60 {
                assert!(start.elapsed() < Duration::from_secs(120), "indexing");
                std::thread::sleep(Duration::from_millis(20));
            }
        }
        // The Codebook the cluster trained, installed on the Node alone too.
        let codebook = coded_everywhere(&spread.iter().collect::<Vec<_>>(), c);
        let field = c.field_ids.as_ref().unwrap()["embedding"];
        for s in alone.replicas(c.id) {
            let index = s.vector(field).unwrap();
            index.install(&s.shard, codebook.clone()).unwrap();
        }
        let installed = coded_everywhere(&[&alone], c);
        assert_eq!(installed.encode().unwrap(), codebook.encode().unwrap());

        let en = json!({ "eq": { "field": "lang", "value": "en" } });
        let near = json!({ "field": "embedding", "values": [50.0, 50.0, 50.0, 50.0] });
        let rescore =
            json!({ "field": "tokens", "query_vectors": [[1.0, 0.5], [0.25, 2.0]], "window": 40 });
        let requests = [
            json!({ "text": { "query": "disk search" }, "top_k": 30, "page_size": 7 }),
            json!({ "text": { "query": "search" }, "filter": en, "top_k": 30, "page_size": 7 }),
            json!({ "filter": { "range": { "field": "year", "gte": 2010 } }, "top_k": 30, "page_size": 7 }),
            json!({ "top_k": 30, "page_size": 7 }),
            json!({ "vector": near, "top_k": 30, "page_size": 7 }),
            json!({ "vector": near, "filter": en, "top_k": 30, "page_size": 7 }),
            json!({ "text": { "query": "disk search" }, "vector": near, "top_k": 30, "page_size": 7 }),
            json!({ "text": { "query": "search" }, "rescore": rescore, "top_k": 30, "page_size": 7 }),
            json!({ "filter": { "range": { "field": "year", "gte": 2010 } }, "rescore": rescore, "top_k": 30, "page_size": 7 }),
            json!({ "vector": near, "filter": en, "rescore": rescore, "top_k": 30, "page_size": 7 }),
            json!({ "text": { "query": "disk search" }, "vector": near, "rescore": rescore, "top_k": 30, "page_size": 7 }),
        ];
        for request in requests {
            // The first page through a Node of the cluster draws the empty search's seed; its
            // token moved back to position 0 starts each walk of the pages on that seed.
            let first = search(&spread[0], &request);
            let token = first["pagination_token"].as_str().unwrap();
            let start = format!("{}{:08x}{}", &token[..16], 0, &token[24..]);
            let walk = |through: &dyn Fn(usize) -> Arc<Coordinator>| {
                let mut request = request.clone();
                request["pagination_token"] = json!(start);
                let mut pages = Vec::new();
                loop {
                    let page = search(&through(pages.len()), &request);
                    let next = page.get("pagination_token").cloned();
                    pages.push(page);
                    match next {
                        Some(token) => request["pagination_token"] = token,
                        None => return pages,
                    }
                }
            };
            let one = walk(&|_| Arc::clone(&alone));
            let each = walk(&|page| Arc::clone(&spread[page % 3]));
            assert_eq!(one, each, "{request}");
            assert_eq!(one[0], first, "{request}");
            let hits = one.iter().map(|p| p["hits"].as_array().unwrap().len());
            assert_eq!(hits.collect::<Vec<_>>(), [7, 7, 7, 7, 2], "{request}");
            // Joined, the pages are the whole ranking, each hit once: the search unpaged,
            // through another Node, but for the empty search, whose unpaged draw is another.
            let joined: Vec<&serde_json::Value> = (each.iter())
                .flat_map(|page| page["hits"].as_array().unwrap())
                .collect();
            let pks: BTreeSet<&str> = joined.iter().map(|h| h["pk"].as_str().unwrap()).collect();
            assert_eq!(pks.len(), 30, "{request}");
            let mut whole = request.clone();
            whole.as_object_mut().unwrap().remove("page_size");
            if whole != json!({ "top_k": 30 }) {
                let whole = search(&spread[1], &whole);
                let whole: Vec<&serde_json::Value> =
                    whole["hits"].as_array().unwrap().iter().collect();
                assert_eq!(whole, joined, "{request}");
            }
        }
    }
}

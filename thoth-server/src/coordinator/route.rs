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
use super::search::{asked_stale, AskedShards, Refusals};
use super::*;
use crate::catalog::{MoveStep, ShardRange};
use crate::groups::Read;
use crate::shard_service::{self, ShardRequest, ShardResponse};
use crate::transport::{CallError, Handler, Network, Transport};
use std::sync::{OnceLock, Weak};
use thoth_engine::log::{Appended, ShardIdentity};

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
/// search may read; a Node alone in its Catalog too ([`holds_primary`]). For a replicated Shard,
/// whether it holds any of its Replicas, a Data Replica or a Search-only Replica, which a search
/// reads under its Freshness bound (`ShardService::searchable`, INVARIANTS.md RS9).
pub(crate) fn holds_in_sync(s: &ShardRange, node: Uuid) -> bool {
    s.in_sync.contains(&node)
        || s.data_replicas.contains(&node)
        || s.search_only_replicas.contains_key(&node)
}

/// The refusal of an op served by the Primary Replica the Catalog names, for the replicated
/// Shard `identity`, whose Catalog names none: a backstop. Its writes, gets and Delete jobs' ops
/// go through its Replication group ([`Coordinator::on_group`]; a Delete job's since
/// thoth-ng-5eyq.26.12), a Codebook's go to its Data Replicas (`coordinator::codebooks`), a
/// Move of it is a change of its group's Membership (`coordinator::moves`, thoth-ng-5eyq.26.7),
/// and a reset of it starts its group anew (`coordinator::reset`): no op reaches this.
pub(crate) fn not_for_replicated(identity: ShardIdentity) -> ApiError {
    ApiError::InvalidRequest(format!(
        "Shard {} is replicated: its Primary Replica is its Replication group's, which the Catalog does not name, and this op is not served for a replicated Collection yet",
        identity.label()
    ))
}

/// How often a replicated Shard's op waiting on a Data Replica looks whether its route moved on
/// ([`Coordinator::on_group`]).
const ROUTE_CHECK: Duration = Duration::from_millis(100);

/// The Nodes a search goes to, each with the positions of the Shards it answers for: `None` is
/// this Node.
pub(super) type Route = Vec<(Option<ShardClient>, Vec<usize>)>;

/// A search's [`Route`], the positions of the Shards it leaves out, and the Replica each
/// replicated Shard's round goes to, by position ([`Coordinator::search_route`]).
pub(super) type SearchRoute = (Route, BTreeSet<usize>, Vec<Option<Uuid>>);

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

/// `call`, the shard op `op` that only reads, sent to the Node `client` reaches, answered by
/// `until`, set before the request deadline: past it [`ApiError::NotReached`], logged with the
/// Node, the op and how long it waited, so that a call no answer came back for is named, not left
/// to an unexplained 504 (thoth-ng-yyyx.72). The transport fails a call sooner when no connection to the Node is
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
            tracing::warn!(
                node,
                op,
                ?waited,
                "a call to another Node had no answer by nine tenths of the request deadline: answered 503"
            );
            Err(ApiError::NotReached)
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

/// The names a Node asks the others for at once, at most: a request naming one more is refused, as
/// one that no Node could answer, so that a client naming many that do not exist costs each Node no
/// more messages at a time.
const MAX_ASKS: usize = 64;

/// The asks of the other Nodes for one Collection ([`Coordinator::resolve`]): one at a time,
/// however many requests here name it.
#[derive(Default)]
pub(super) struct Ask {
    /// Held by the ask under way.
    one: tokio::sync::Mutex<()>,
    /// The ask that begins next, which every request that came before it begins shares.
    next: Mutex<Arc<tokio::sync::OnceCell<Option<Arc<Catalog>>>>>,
}

/// The refusal of a request naming Collection `name`, which this Node's Catalog does not list
/// active, read after whether it speaks for the Catalog (`speaks`, [`CatalogStore::speaks`]).
pub(super) fn unlisted(name: &str, speaks: bool) -> ApiError {
    match speaks {
        true => ApiError::NotFound(format!("no Collection `{name}`")),
        false => ApiError::ClusterUnavailable(format!(
            "this Node cannot say whether Collection `{name}` exists: it has yet to catch up with the cluster, or hears no Leader; send the request again"
        )),
    }
}

impl Coordinator {
    /// The Catalog that a request naming Collection `name` of `tenant` runs on: this Node's, if
    /// it lists it active or speaks for the Catalog ([`CatalogStore::speaks`]); else another
    /// Node's, asked for this request ([`CatalogStore::listed_elsewhere`]), so that a Collection
    /// created or dropped since this Node last heard is answered as through any other Node; 503
    /// where none can say (thoth-ng-5eyq.95). A Collection it does not hold is none
    /// ([`Self::active`]). The ask is shared by the requests that came before it began, never by a
    /// later one, which a create may have been answered before.
    pub(super) async fn resolve(&self, tenant: &str, name: &str) -> Result<Arc<Catalog>, ApiError> {
        let tenant_id = self.serving(tenant)?;
        self.lookup(tenant_id, name).await
    }

    /// [`Self::resolve`], by the Tenant's id.
    async fn lookup(&self, tenant_id: u64, name: &str) -> Result<Arc<Catalog>, ApiError> {
        let lists = |catalog: &Catalog| {
            let listed = catalog.collection(tenant_id, name);
            listed.is_some_and(|c| c.state == CollectionState::Active)
        };
        let catalog = self.catalog.snapshot();
        if lists(&catalog) {
            return Ok(catalog);
        }
        let speaks = self.catalog.speaks().await;
        let catalog = self.catalog.snapshot();
        if speaks || lists(&catalog) {
            return Ok(catalog);
        }
        let ask = {
            let (mut asks, key) = (lock(&self.asks), (tenant_id, name.to_owned()));
            asks.retain(|_, ask| ask.strong_count() > 0);
            if asks.len() >= MAX_ASKS && !asks.contains_key(&key) {
                return Err(unlisted(name, false));
            }
            asks.get(&key).and_then(Weak::upgrade).unwrap_or_else(|| {
                let ask = Arc::default();
                asks.insert(key, Arc::downgrade(&ask));
                ask
            })
        };
        let next = Arc::clone(&lock(&ask.next));
        let asked = next.get_or_init(|| async {
            let _one = ask.one.lock().await;
            *lock(&ask.next) = Arc::default();
            let listed = self.catalog.listed_elsewhere(tenant_id, name).await;
            listed.map(Arc::new)
        });
        asked.await.clone().ok_or_else(|| unlisted(name, false))
    }

    /// Collection `name` of Tenant `tenant_id`, active in this Node's Catalog, for an alter or a
    /// drop checked against it; refused, not asked of another Node, where it is not listed
    /// ([`unlisted`]). Whether this Node speaks for the Catalog, which may wait, is asked then
    /// alone, and the Catalog read again after. Blocking.
    pub(super) fn listed_here(&self, tenant_id: u64, name: &str) -> Result<Collection, ApiError> {
        let find = || {
            let catalog = self.catalog.snapshot();
            let c = catalog.collection(tenant_id, name);
            c.filter(|c| c.state == CollectionState::Active).cloned()
        };
        if let Some(c) = find() {
            return Ok(c);
        }
        let speaks = self.catalog.speaks_blocking();
        find().ok_or_else(|| unlisted(name, speaks))
    }

    /// Shard `identity` of `c`, the Collection a request began on, in `catalog`, the one it goes on
    /// from ([`Self::later`]). Where that does not list it active, it was dropped since: answered as
    /// a request naming it now, 404, or, another made in its name, 503, for the request to be sent
    /// again to that one.
    pub(super) async fn located<'a>(
        &self,
        catalog: &'a Catalog,
        c: &Collection,
        identity: ShardIdentity,
    ) -> Result<(&'a Collection, usize), ApiError> {
        if let Some(found) = locate(catalog, identity) {
            return Ok(found);
        }
        let now = self.lookup(c.tenant_id, &c.name).await?;
        let anew = (now.collection(c.tenant_id, &c.name))
            .is_some_and(|c| c.state == CollectionState::Active);
        Err(match anew {
            true => ApiError::ShardUnavailable,
            false => unlisted(&c.name, true),
        })
    }

    /// This Node's Catalog, for a request that began on `held` to route again from, or `held`
    /// while it is the later: one asked of another Node ([`Self::resolve`]), which this Node's
    /// is behind still.
    pub(super) fn later(&self, held: &Arc<Catalog>) -> Arc<Catalog> {
        let own = self.catalog.snapshot();
        match held.version > own.version {
            true => Arc::clone(held),
            false => own,
        }
    }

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
        if s.replicated() {
            return Err(not_for_replicated(c.identity(at)));
        }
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

    /// The Nodes a search of `c` goes to, as `catalog` places its Shards, each with the positions
    /// of the Shards it answers for, in order: per Shard one Node holding an in-sync Replica, this
    /// Node first, otherwise the lowest Node id of its In-sync set (clustering design sections
    /// 6.2 and 9.4); for a replicated Shard, one of its Replicas, the In-sync set unread: the one
    /// `named` names by its position, as a page's token does, else this Node's, else the one
    /// `named`'s seed falls on, passing over one refused lately for a search reading `read`'s
    /// vector field, if any, or a hint says will not answer a search reading `read`, its vector
    /// field and its text and filter definitions ([`Groups::search_copy`]), returned by its
    /// position; one that refused this search (`asked`) only once each of the others did, and for
    /// one the search asks stale, the token's, else the one a hint says covers most
    /// ([`Groups::most_covering`]), else as above. `None` is this
    /// Node, first when it answers for any. 503 for a Shard with no in-sync Replica, or one on a
    /// Node the Catalog has no cluster address for, as a lost one; with `partial`, such a Shard
    /// is left out instead, and returned by its position. A replicated Shard's Replica on such a
    /// Node refuses as one not reached, with `partial` too, its refusal recorded in `why`, so
    /// that the search asks another ([`Coordinator::unrouted`], thoth-ng-5eyq.66: before, 503,
    /// or the Shard left out, at once). The Shards `lost` are left out, routed nowhere, so that
    /// none of their Replicas refuses again.
    ///
    /// [`Groups::search_copy`]: crate::groups::Groups::search_copy
    /// [`Groups::most_covering`]: crate::groups::Groups::most_covering
    pub(super) fn search_route(
        &self,
        catalog: &Catalog,
        c: &Collection,
        partial: bool,
        ((seed, named), asked): ((u64, &[u64]), &AskedShards),
        read: Read<'_>,
        (lost, why): (&BTreeSet<usize>, &Refusals),
    ) -> Result<SearchRoute, ApiError> {
        let here = self.node_id();
        let (mut nodes, mut missing) = (BTreeMap::<_, Vec<usize>>::new(), BTreeSet::new());
        let mut copies = vec![None; c.shards.len()];
        for (at, s) in c.shards.iter().enumerate() {
            if lost.contains(&at) {
                missing.insert(at);
                continue;
            }
            if s.replicated() {
                let replicas = match asked.get(&at) {
                    Some(a) if !s.replicas().is_subset(&a.refused) => {
                        &s.replicas().difference(&a.refused).copied().collect()
                    }
                    _ => &s.replicas(),
                };
                let named = (named.get(at))
                    .and_then(|n| replicas.iter().find(|r| r.as_u128() as u64 == *n).copied());
                // Asked stale, the Replica whose view covers most first, as hinted
                // (thoth-ng-5eyq.26.3: before, the first the route gave, however far behind).
                let stale = asked_stale(asked, at);
                let named = match stale {
                    true => named.or_else(|| self.groups.most_covering(c.identity(at), replicas)),
                    false => named,
                };
                let turn = seed.wrapping_add(at as u64);
                let to = (self.groups).search_copy(
                    c.identity(at),
                    replicas,
                    named,
                    turn,
                    (c, read, stale),
                );
                copies[at] = Some(to);
                nodes
                    .entry((to != here).then_some(to))
                    .or_default()
                    .push(at);
                continue;
            }
            let node = match (holds_in_sync(s, here), s.in_sync.first()) {
                (true, _) => None,
                (false, Some(node)) => Some(*node),
                (false, None) if partial => {
                    missing.insert(at);
                    continue;
                }
                (false, None) => return Err(ApiError::ShardUnavailable),
            };
            nodes.entry(node).or_default().push(at);
        }
        let mut route = Vec::with_capacity(nodes.len());
        for (node, ats) in nodes {
            match node.map(|n| self.client(catalog, Some(n))).transpose() {
                Ok(client) => route.push((client, ats)),
                Err(_) => {
                    let gone = ApiError::NotReached;
                    match self.unrouted(c, ((&copies, why), &ats), partial, gone) {
                        ApiError::ShardUnavailable if partial => missing.extend(ats),
                        e => return Err(e),
                    }
                }
            }
        }
        Ok((route, missing, copies))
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

    /// `checked`, a request on `c` checked against `codec`, the one [`Self::codec`] gave for it.
    /// A refusal is final only if no alter since may have declared what it lacks: this Node speaks
    /// for the Catalog ([`CatalogStore::speaks`]) and `codec` is of the fields that declares now;
    /// 503 otherwise, for the request to be sent again (thoth-ng-5eyq.106). A Collection this Node
    /// does not list was asked of another Node for this request ([`Self::resolve`]), or dropped
    /// since: refused as it is.
    pub(super) async fn judged<T>(
        &self,
        c: &Collection,
        codec: &Codec,
        checked: Result<T, ApiError>,
    ) -> Result<T, ApiError> {
        let Err(refused @ (ApiError::InvalidRequest(_) | ApiError::NotIndexed(_))) = checked else {
            return checked;
        };
        let speaks = self.catalog.speaks().await;
        let catalog = self.catalog.snapshot();
        let now = catalog.collections.iter().find(|now| now.id == c.id);
        Err(match now {
            Some(now) if !speaks || !codec.is_of(&now.fields) => {
                ApiError::ClusterUnavailable(format!(
                    "{refused}, as far as this Node knows: it has yet to catch up with the cluster, or hears no Leader, and the Collection's fields may have been altered since; send the request again"
                ))
            }
            _ => refused,
        })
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
        if c.shards[at].replicated() {
            let request = ShardRequest::append(identity, 0, op_id, mutations, wait)?;
            let answer = self.on_group(catalog, (c, at), request, Instant::now());
            return answer.await?.appended();
        }
        let (to, primary_term) = self.primary(catalog, c, at)?;
        if let (To::Here(shard), None) = (&to, self.remote()) {
            // A Move's source may fence it under the call (its hand-over): through the shard
            // service, a refusal then is a stale route, held as any other.
            if !fenced(shard, primary_term) && c.shards[at].moving.is_none() {
                let appended = shard_ops::append(shard, primary_term, op_id, mutations, wait);
                return appended.await.map_err(|e| self.failed(c, at, e));
            }
        }
        let request = ShardRequest::append(identity, primary_term, op_id, mutations, wait)?;
        self.served(catalog, (c, at), to, request, Instant::now())
            .await?
            .appended()
    }

    /// The answer to the op `request` makes for Shard `at` of `c` under the Primary term
    /// `catalog` gives, from the Node `catalog` places its Primary Replica on, sent again on a
    /// stale route ([`Coordinator::served`]), for a request begun at `start`; a replicated
    /// Shard's, under none, from the Primary Replica its group elected
    /// ([`Coordinator::on_group`]). A Delete job's ops go this way (clustering design section
    /// 6.4; replication design section 9, "Background mutations").
    pub(crate) async fn on_primary(
        &self,
        catalog: &Catalog,
        c: &Collection,
        at: usize,
        start: Instant,
        request: impl FnOnce(ShardIdentity, u64) -> ShardRequest,
    ) -> Result<ShardResponse, ApiError> {
        if c.shards[at].replicated() {
            return (self.on_group(catalog, (c, at), request(c.identity(at), 0), start)).await;
        }
        let (to, primary_term) = self.primary(catalog, c, at)?;
        let request = request(c.identity(at), primary_term);
        self.served(catalog, (c, at), to, request, start).await
    }

    /// `request`, an op Shard `at` of `c`'s Primary Replica serves, sent `to` the Node `begun`, the
    /// Catalog the request runs on, places that Replica on, this Node's a call to its own shard
    /// service, for a request begun at `start` ([`Coordinator::sent`]). Refused there on a stale
    /// route, it is routed again and sent once more, under the Primary term it then gives, from the
    /// Catalog [`Coordinator::route_again`] gives, until served; and once held for the ingest wait,
    /// or until nine tenths of the request deadline from `start` if that comes first, answered
    /// [`ApiError::NoPrimaryReplica`]: so a write or a get waits out a Move's hand-over (clustering
    /// design sections 6.1 and 8). While that Catalog lists the Shard's Move at its catch-up, whose
    /// hand-over refuses the Shard's calls until a Catalog names the destination, it is held
    /// instead until nine tenths of the request deadline from `start`, so a hand-over slower than
    /// the ingest wait is waited out too (thoth-ng-yyyx.69). Safe for a write: its Op id
    /// deduplicates it.
    pub(crate) async fn served(
        &self,
        begun: &Catalog,
        (c, at): (&Collection, usize),
        to: To,
        mut request: ShardRequest,
        start: Instant,
    ) -> Result<ShardResponse, ApiError> {
        let mut answer = self.send((c, at), to, &request, start).await;
        // `begun`, cloned only once a call is refused.
        let (mut held, mut route) = (None, None);
        loop {
            let Err(ApiError::Misrouted(version)) = answer else {
                return answer;
            };
            let begun = route.get_or_insert_with(|| Arc::new(begun.clone()));
            let catalog = (self.route_again(begun, &mut held, version, start)).await?;
            let (identity, primary_term) = request.primary_term().expect("a Primary Replica's op");
            let (c, at) = self.located(&catalog, c, identity).await?;
            let moving = c.shards[at].moving.as_ref();
            if moving.is_some_and(|m| m.step == MoveStep::CatchUp) {
                let bound = start + self.server.request_deadline * 9 / 10;
                held = held.map(|(since, _)| (since, bound));
            }
            let (to, term) = self.primary(&catalog, c, at)?;
            *primary_term = term;
            answer = self.send((c, at), to, &request, start).await;
        }
    }

    /// `request`, a write or a get of the replicated Shard `at` of `c`, as `catalog` places it,
    /// for a request begun at `start`, sent to the Data Replica this Node takes for its
    /// Primary Replica ([`Groups::route`]), this Node's a call to its own shard service. A
    /// Replica that refuses it names the Primary Replica it knows, which the op is sent to at
    /// once, or none, and the op goes to the next Data Replica after a pause; so does one not
    /// reached, one that does not answer within half the time left before nine tenths of the
    /// request deadline (so that one silent leaves time to ask another), one whose Shard failed
    /// there, and one whose Catalog does not place the Shard yet, which names its version,
    /// waited for if this Node's is behind it; this Node's own Shard failed stops this Node
    /// ([`Coordinator::failed`]). The pauses grow from 10 ms to half a second, until nine
    /// tenths of the request deadline from `start`, past the ingest wait that
    /// [`Coordinator::served`] holds a call for: an election takes up to the group's election
    /// timeout, as a Move's hand-over does; then [`ApiError::NoPrimaryReplica`]. A call not
    /// answered yet once the route moves on to a Primary Replica of a later term than this
    /// Node knew of at the send, as when its Replica hears of the next, is given up and the op
    /// sent there at once, so a Primary Replica hung holds it no longer than its successor
    /// takes to be elected (thoth-ng-5eyq.55); so is one to a Data Replica this Node's Replica
    /// does not name, after a heartbeat, and the route moves on from it; a route moved by
    /// another op's refusal at the same term gives up no call ([`Groups::given_up`]); a Node
    /// holding no Replica of the Shard, which hears of the next Primary Replica only from a
    /// refusal, gives up a call once it waited an election timeout and asks the next Data
    /// Replica (thoth-ng-5eyq.26.3), once an op: a Primary Replica slow, not lost, is not sent
    /// the op again each election timeout. A write not answered, or refused with its outcome
    /// unknown, is sent again under its Op id, which deduplicates it.
    ///
    /// A write held back there past its ingest wait is refused [`ApiError::Backpressure`], 429, as
    /// nothing was proposed: unless an earlier try of it may have been, which any answer but a
    /// refusal that says otherwise leaves open, one lost among them. It is then sent again until it
    /// is answered or, past nine tenths of the request deadline, [`ApiError::Deadline`], its
    /// outcome unknown (thoth-ng-5eyq.129). It waits `wait` anew at each Primary Replica, as a
    /// Shard of one copy's does across its Move.
    ///
    /// [`Groups::route`]: crate::groups::Groups::route
    /// [`Groups::given_up`]: crate::groups::Groups::given_up
    pub(crate) async fn on_group(
        &self,
        catalog: &Catalog,
        (c, at): (&Collection, usize),
        request: ShardRequest,
        start: Instant,
    ) -> Result<ShardResponse, ApiError> {
        let identity = c.identity(at);
        let bound = start + self.server.request_deadline * 9 / 10;
        let (here, mut catalog) = (self.node_id(), Arc::new(catalog.clone()));
        let (mut pause, mut hops) = (Duration::from_millis(10), 0);
        // A call may still be given up for an election timeout ([`Groups::given_up`]).
        let mut elect = true;
        // How long it may wait there, if a write; whether an earlier try of it may have been
        // proposed; and whether one since was held back.
        let write = request.held_back();
        let held = write.unwrap_or_default();
        let (mut proposed, mut held_back) = (false, false);
        let unserved = |held_back: bool| {
            if held_back {
                tracing::warn!(shard = %identity.label(), "a write whose first try may have been proposed was held back by its Shard's ingest limits until nine tenths of the request deadline: answered 504, its outcome unknown");
                return Err(ApiError::Deadline);
            }
            tracing::warn!(shard = %identity.label(), "no Data Replica served a replicated Shard's op as its Primary Replica by nine tenths of the request deadline: answered 503");
            Err(ApiError::NoPrimaryReplica)
        };
        loop {
            let (c, at) = self.located(&catalog, c, identity).await?;
            let replicas = &c.shards[at].data_replicas;
            let (to, sent) = self.groups.route(identity, replicas);
            let call = async {
                match (to == here, self.remote()) {
                    (true, Some(remote)) => remote.call(&request).await,
                    (true, None) => self.service.serve(request.clone()).await,
                    (false, _) => {
                        let sent = self.client(&catalog, Some(to))?.sent(&request).await;
                        sent.unwrap_or_else(|e| match e {
                            // Nothing reached it, as its Node is gone: nothing was proposed there.
                            CallError::Unreachable(_) => Err(ApiError::NotPrimaryReplica {
                                shard: identity,
                                from: to,
                                leader: None,
                                term: 0,
                                unproposed: true,
                            }),
                            _ => Err(ApiError::ShardUnavailable),
                        })
                    }
                }
            };
            let now = Instant::now();
            let waits = now + held;
            let attempt = (waits + bound.saturating_duration_since(waits) / 2).min(bound);
            // A call to a Data Replica hung is not held to the attempt's end ([`Groups::given_up`]).
            let given_up = async {
                loop {
                    tokio::time::sleep(ROUTE_CHECK).await;
                    let waited = (now.elapsed(), held);
                    if (self.groups).given_up(identity, replicas, (to, sent), waited, &mut elect) {
                        return;
                    }
                }
            };
            let answer = tokio::select! {
                answer = tokio::time::timeout_at(attempt.into(), call) => answer,
                () = given_up => {
                    tracing::debug!(node = %to, op = request.op(), shard = %identity.label(), "a Data Replica had not answered a replicated Shard's op once another was known Primary Replica: the op is sent on");
                    self.groups.refused(identity, replicas, (to, 0), None);
                    proposed = true;
                    if Instant::now() >= bound {
                        return unserved(held_back);
                    }
                    continue;
                }
            };
            // Cut off by the bound within the time it may wait there, where one before was held
            // back: no sign that the Replica is gone.
            let cut = held_back && waits > bound;
            let answer = answer.unwrap_or_else(|_| {
                if !cut {
                    tracing::warn!(node = %to, op = request.op(), shard = %identity.label(), "a Data Replica did not answer a replicated Shard's op within half the time left: the next is asked");
                }
                Err(ApiError::Deadline)
            });
            match answer {
                Err(ApiError::NotPrimaryReplica {
                    leader,
                    term,
                    unproposed,
                    ..
                }) => {
                    proposed |= !unproposed;
                    self.groups.refused(identity, replicas, (to, term), leader);
                    // A Primary Replica named elsewhere is asked at once, a few times.
                    if leader.is_some_and(|l| l != to && replicas.contains(&l)) && hops < 3 {
                        hops += 1;
                        continue;
                    }
                }
                // Failed here: this Node stops ([`Coordinator::failed`]).
                Err(e @ ApiError::ShardFailed(_)) if to == here => {
                    return Err(self.failed(c, at, e))
                }
                Err(ApiError::Deadline) if cut => {}
                // Not answering, its Replica not open there, or failed there, which stops that
                // Node, and the group elects among the others.
                Err(ApiError::ShardUnavailable | ApiError::Deadline | ApiError::ShardFailed(_)) => {
                    proposed = true;
                    self.groups.refused(identity, replicas, (to, 0), None)
                }
                // Nothing of this try was proposed, but what came of an earlier one is not known.
                Err(ApiError::Backpressure { .. }) if write.is_some() && proposed => {
                    held_back = true;
                }
                // Its Catalog is behind this one's, or this one's behind it.
                Err(ApiError::Misrouted(version)) => {
                    self.groups.refused(identity, replicas, (to, 0), None);
                    catalog = self.catalog_at(&catalog, version, bound).await?;
                }
                Err(e) if to == here => return Err(self.failed(c, at, e)),
                answer => return answer,
            }
            let now = Instant::now();
            if now >= bound {
                return unserved(held_back);
            }
            tokio::time::sleep_until((now + pause).min(bound).into()).await;
            (pause, hops) = ((pause * 2).min(Duration::from_millis(500)), 0);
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
            let answer = answered_by(until, (client, op), client.call(request)).await;
            return answer.map_err(ApiError::or_unavailable);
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
    /// is at `version`, for a request begun at `start` on `begun`: this Node's, or `begun` while it
    /// is the later ([`Coordinator::later`]), once it holds that version,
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
        begun: &Arc<Catalog>,
        held: &mut Option<(Instant, Instant)>,
        version: u64,
        start: Instant,
    ) -> Result<Arc<Catalog>, ApiError> {
        let bound = start + self.server.request_deadline * 9 / 10;
        let catalog = self.catalog_at(begun, version, bound).await?;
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
            true => Ok(self.later(begun)),
            false => Err(ApiError::NoPrimaryReplica),
        }
    }

    /// This Node's Catalog, or `begun`, the one the request runs on, while it is the later
    /// ([`Coordinator::later`]), once it holds `version`, waited for until `until`, nine tenths of
    /// the request deadline from the request's start, so that the call is answered before it:
    /// 503 if it does not by then, logged with both versions.
    pub(super) async fn catalog_at(
        &self,
        begun: &Arc<Catalog>,
        version: u64,
        until: Instant,
    ) -> Result<Arc<Catalog>, ApiError> {
        loop {
            let catalog = self.later(begun);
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
    /// [`Coordinator::fence_for_hand_over`]). A search's round, an op naming its Shards
    /// ([`ShardRequest::named`]), holds a place in this Node's search cap until its answer is
    /// built, waiting for one when none is free ([`Coordinator::round_slot`]). A Shard the op
    /// finds failed stops this Node, as a request made here does.
    async fn serve_shard(
        self: &Arc<Self>,
        mut request: ShardRequest,
    ) -> Result<ShardResponse, ApiError> {
        if let ShardRequest::ExportShard { shard, move_id } = request {
            let this = Arc::clone(self);
            let export = tokio::task::spawn_blocking(move || this.export_shard(shard, move_id));
            let export = export
                .await
                .map_err(|e| ApiError::Internal(e.to_string()))?;
            return Ok(ShardResponse::ExportShard {
                export: Box::new(export?),
            });
        }
        if let ShardRequest::HandOver { shard, move_id } = request {
            let this = Arc::clone(self);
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
            let this = Arc::clone(self);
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
            let this = Arc::clone(self);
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
        if let ShardRequest::ReplicaHeld { shard, read } = request {
            let (node, held) = (self.node_id(), self.replica_held(shard, read).await);
            return Ok(ShardResponse::ReplicaHeld { node, held });
        }
        let (shard, named) = (request.primary_term().map(|(s, _)| s), request.named());
        let _slot = match named.is_empty() {
            true => None,
            false => Some(self.round_slot().await?),
        };
        let answer = self.service.serve(request).await;
        // An op of one Shard fails whole; a search's round answers each Shard's outcome, or
        // fails whole for a replicated Shard's Replica: each whose group failed here.
        let failures: Vec<_> = match &answer {
            Err(e @ ApiError::ShardFailed(_)) if shard.is_none() => (named.iter())
                .filter(|s| self.groups.failed_here(**s))
                .map(|s| (*s, e))
                .collect(),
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
        // Each replicated Shard's Raft messages, to the Replica they name here.
        let coordinator = Arc::clone(&self.coordinator);
        let find = move || {
            let coordinator = coordinator.get().and_then(Weak::upgrade);
            let coordinator = coordinator.ok_or("the Node is starting or stopped")?;
            Ok(Arc::clone(&coordinator.groups))
        };
        let rest = crate::groups::handler(find, rest);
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

    /// Each change of the Catalog is told committed a moment before it is applied. A Node asked in
    /// that moment for a Collection that does not exist, alone here, says so still, and does not
    /// send the client away with a 503 (thoth-ng-5eyq.95). Fails with that moment not waited out.
    #[test]
    fn a_node_that_applies_a_catalog_change_says_a_missing_collection_is_not_found() {
        let dir = tempfile::tempdir().unwrap();
        let node = open(dir.path(), &InMemoryNetwork::new(0, Faults::default()));
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        for i in 0..50 {
            let ms = 1_000 + (i + 1) % 2;
            node.catalog
                .commit(crate::catalog::Change::ReplicationHeartbeat { ms })
                .unwrap();
            let missing = rt.block_on(node.get_collection("default", "none"));
            assert!(
                matches!(missing, Err(ApiError::NotFound(_))),
                "{i}: {missing:?}"
            );
        }
        node.close();
    }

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

        // Dropped since the Catalog that a write and a get run on, a Shard of one copy's then a
        // replicated one's: refused by the Shard's Nodes, each finds this Node's own Catalog later,
        // and the Collection gone, 404; made anew in its name, 503, for the call to be sent again
        // (thoth-ng-5eyq.95).
        let gone = || (nodes.iter()).all(|n| n.catalog().collections.is_empty());
        let create = |decl: &serde_json::Value| {
            let decl: CollectionDecl = serde_json::from_value(decl.clone()).unwrap();
            let start = Instant::now();
            while let Err(e) = rt.block_on(nodes[0].create_collection("default", decl.clone())) {
                assert!(start.elapsed() < Duration::from_secs(120), "{e}");
            }
            while nodes.iter().any(|n| *n.catalog() != *nodes[0].catalog()) {
                assert!(start.elapsed() < Duration::from_secs(120), "no one Catalog");
                std::thread::sleep(Duration::from_millis(10));
            }
        };
        let drop_it = |name: &str| {
            let start = Instant::now();
            rt.block_on(nodes[0].drop_collection("default", name))
                .unwrap();
            while !gone() {
                assert!(start.elapsed() < Duration::from_secs(120), "not dropped");
                std::thread::sleep(Duration::from_millis(10));
            }
        };
        // What a write and a get of Shard `at` of the one Collection of `held` are refused with.
        let refused = |held: &Catalog, at: usize| {
            let c = &held.collections[0];
            let mutations = vec![put(a, c, "doc-3")];
            let write = a.append(held, (c, at), "op-3".into(), mutations, wait);
            let get = |shard, primary_term| ShardRequest::Get {
                shard,
                primary_term,
                pk: b"doc-3".to_vec(),
            };
            let get = a.on_primary(held, c, at, Instant::now(), get);
            [rt.block_on(write).err(), rt.block_on(get).err()]
        };
        let none = |name: &str| Some(ApiError::NotFound(format!("no Collection `{name}`")));
        // A drop waits for whoever holds a Shard.
        drop(shard);
        drop_it("notes");
        assert_eq!(refused(&catalog, at), [none("notes"), none("notes")]);
        let copies = json!({
            "name": "copies", "shards": 1, "data_replicas": 3, "fields": { "title": {} }
        });
        create(&copies);
        let held = a.catalog();
        drop_it("copies");
        assert_eq!(refused(&held, 0), [none("copies"), none("copies")]);
        create(&copies);
        let again = Some(ApiError::ShardUnavailable);
        assert_eq!(refused(&held, 0), [again.clone(), again]);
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
        let none = (&BTreeSet::new(), &Refusals::default());
        let refused = node
            .search_route(
                &catalog,
                &c,
                false,
                ((0, &[]), &AskedShards::new()),
                (None, &[]),
                none,
            )
            .err();
        assert_eq!(refused, Some(ApiError::ShardUnavailable));
        let (route, missing, _) = node
            .search_route(
                &catalog,
                &c,
                true,
                ((0, &[]), &AskedShards::new()),
                (None, &[]),
                none,
            )
            .unwrap();
        assert_eq!(missing, BTreeSet::from([1, 2]));
        let route: Vec<_> = (route.iter()).map(|(n, ats)| (n.is_none(), ats)).collect();
        assert_eq!(route, [(true, &vec![0])]);
    }

    /// thoth-ng-5eyq.11: a search of a replicated Shard reads no In-sync set: it goes to one of
    /// its Data Replicas, this Node's here, whether the In-sync set names another Node or none.
    #[test]
    fn a_search_of_a_replicated_shard_routes_among_its_data_replicas_reading_no_in_sync_set() {
        let network = InMemoryNetwork::new(0, Faults::default());
        let dir = tempfile::tempdir().unwrap();
        let node = open(dir.path(), &network);
        let decl = json!({ "name": "notes", "shards": 1, "fields": { "title": {} } });
        let create = node.create_collection("default", serde_json::from_value(decl).unwrap());
        tokio::runtime::Runtime::new()
            .unwrap()
            .block_on(create)
            .unwrap();
        let catalog = node.catalog();
        let mut c = (catalog.collection(node.server.tenant.id, "notes"))
            .unwrap()
            .clone();
        let (here, other) = (node.node_id(), Uuid::now_v7());
        c.shards[0].data_replicas = BTreeSet::from([here, other, Uuid::now_v7()]);
        for in_sync in [BTreeSet::from([Uuid::now_v7()]), BTreeSet::new()] {
            c.shards[0].in_sync = in_sync;
            let none = (&BTreeSet::new(), &Refusals::default());
            let (route, missing, copies) = node
                .search_route(
                    &catalog,
                    &c,
                    false,
                    ((0, &[]), &AskedShards::new()),
                    (None, &[]),
                    none,
                )
                .unwrap();
            assert!(missing.is_empty());
            let route: Vec<_> = (route.iter()).map(|(n, ats)| (n.is_none(), ats)).collect();
            assert_eq!((route, copies), (vec![(true, &vec![0])], vec![Some(here)]));
        }
    }

    /// thoth-ng-5eyq.66: a replicated Shard's Replica on a Node the Catalog holds no cluster
    /// address for, as one joining or leaving, here the one a page's token names, refuses a
    /// search as one not reached, by the default policy and with `allow_partial`, its refusal
    /// recorded as such, not as an internal error, so the search waits for it as for any that
    /// may mend ([`Coordinator::search`]); passed over as the search passes over a refusal, the
    /// next round goes to another Replica. A Shard left out is routed nowhere, so refuses
    /// nothing more. Before, the search answered 503 at once, or left the Shard out, though
    /// another Replica would answer.
    #[test]
    fn a_search_passes_over_a_replica_on_a_node_with_no_cluster_address_for_another() {
        let network = InMemoryNetwork::new(0, Faults::default());
        let dir = tempfile::tempdir().unwrap();
        let node = open(dir.path(), &network);
        let decl = json!({ "name": "notes", "shards": 1, "fields": { "title": {} } });
        let create = node.create_collection("default", serde_json::from_value(decl).unwrap());
        tokio::runtime::Runtime::new()
            .unwrap()
            .block_on(create)
            .unwrap();
        let catalog = node.catalog();
        let mut c = (catalog.collection(node.server.tenant.id, "notes"))
            .unwrap()
            .clone();
        let (here, other) = (node.node_id(), Uuid::now_v7());
        c.shards[0].data_replicas = BTreeSet::from([here, other]);
        let (shard, named) = (c.identity(0), [other.as_u128() as u64]);
        let routed = |partial, lost: &BTreeSet<usize>, why: &Refusals| {
            let named = ((0, &named[..]), &AskedShards::new());
            node.search_route(&catalog, &c, partial, named, (None, &[]), (lost, why))
        };
        for partial in [false, true] {
            let why = Refusals::default();
            let refused = routed(partial, &BTreeSet::new(), &why).err();
            let from = match &refused {
                Some(ApiError::NotPrimaryReplica { shard: s, from, .. }) if *s == shard => {
                    Some(*from)
                }
                _ => None,
            };
            assert_eq!(from, Some(other), "{partial}: {refused:?}");
            let recorded = lock(&why).remove(&(shard, other));
            assert_eq!(recorded, Some(ApiError::NotReached), "{partial}");
            let (route, missing, _) = routed(partial, &BTreeSet::from([0]), &why).unwrap();
            assert!(route.is_empty() && lock(&why).is_empty(), "{partial}");
            assert_eq!(missing, BTreeSet::from([0]), "{partial}");
        }
        node.groups.avoid(shard, other, None, Some(false));
        let (route, missing, copies) =
            routed(false, &BTreeSet::new(), &Refusals::default()).unwrap();
        let route: Vec<_> = (route.iter()).map(|(n, ats)| (n.is_none(), ats)).collect();
        assert!(missing.is_empty());
        assert_eq!((route, copies), (vec![(true, &vec![0])], vec![Some(here)]));
        // A Replica that refused this search gives way to one that has not, passed over for a
        // moment though that one is, until each refused it (thoth-ng-5eyq.103): of three on Nodes
        // powered off, two could else take turns, the third never asked.
        let mut asked = AskedShards::new();
        let mut to_once_refused_by = |refused| {
            asked.entry(0).or_default().refused.insert(refused);
            let none = (&BTreeSet::new(), &Refusals::default());
            let named = ((0, &[][..]), &asked);
            match node.search_route(&catalog, &c, false, named, (None, &[]), none) {
                Ok((.., copies)) => copies[0],
                Err(ApiError::NotPrimaryReplica { from, .. }) => Some(from),
                Err(e) => panic!("{e:?}"),
            }
        };
        assert_eq!(to_once_refused_by(here), Some(other));
        assert_eq!(to_once_refused_by(other), Some(here));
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

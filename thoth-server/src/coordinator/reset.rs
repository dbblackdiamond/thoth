//! Resetting a Shard lost with its Nodes (clustering design section 13). With one copy per Shard
//! a Node lost for good takes its Shards' documents with it, and a Shard placed on it only is
//! served by no Node: its writes, gets and searches answer 503. An operator accepts that loss for
//! one Shard: one Catalog change ([`Change::ResetShard`]) places it on a surviving Node, its
//! Placement, Primary Replica and In-sync set alone under the next Primary term, and that Node's
//! reconcile opens it empty ([`Coordinator::make_way`]). It is lossy, so it is refused while a
//! copy may live: unless every Node its Placement names is out of the cluster, or counted down
//! by the Leader and reached by no connection, or another Node answering at its address, as the
//! promotion of a Move's copy tells a lost source (`aborts.rs`). A lost Node that returns on its data directory, placed nowhere, removes
//! its Replica ([`Coordinator::retire`]). Unconfirmed, the call makes the same checks and stops
//! before the change, answering what it would make.
//!
//! A replicated Shard's reset starts its Replication group anew from nothing, under the next
//! Shard incarnation ([`Change::GroupStartedAnew`]; replication design section 9, "Lossy recovery
//! under a new Shard incarnation"; INVARIANTS.md RS12). Its Replicas can all be gone with every
//! Node up, so what tells a copy is what each Node says it holds ([`Coordinator::replica_held`]),
//! not whether it runs ([`copy_left`]).
//!
//! shortcut: the lost Nodes returning together, enough of them for a majority of the group of
//! before, before each applied the change, may acknowledge writes that then go with their
//! Replicas, as with a Shard of one copy whose lost Node returns; the operator empties their data
//! directories first. Lift it with a Node that reads a fresh Catalog before its first group
//! starts (thoth-ng-5eyq.26.25)
use super::dropping::remove_tree;
use super::route::locate;
use super::{lock, ApiError, Coordinator, NotOpen};
use crate::catalog::{
    Catalog, CatalogError, Change, Collection, CollectionState, Level, NodeState, ShardRange,
    StartedFrom, REPLICATED,
};
use crate::groups::{leading, running};
use crate::raft::ASK_WAIT;
use crate::shard_service::Holding;
use futures_util::future::join_all;
use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;
use std::time::{Duration, Instant};
use thoth_engine::log::ShardIdentity;
use thoth_replication::group::NodeId;
use uuid::Uuid;

/// How long a Node asked what it holds of a Shard waits for its Catalog to reach the version the
/// call read, before it says it is behind: a change made just before the call, as another reset's,
/// may be on its way to it. Within the call's wait for the answer ([`ASK_WAIT`]).
const BEHIND: Duration = Duration::from_secs(5);

/// How long it then waits for the last entries its Replica took to be durable, within the same.
const DURABLE_WITHIN: Duration = Duration::from_secs(2);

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
    /// ask, whether it answers or not, but for another Node answering there: its copy may live;
    /// and one placed elsewhere since the Catalog those checks read, as this Node's may be behind:
    /// call again. 503, nothing changed, when no Leader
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
        let (c, at) = shard_at(&catalog, collection, shard)?;
        let state = (catalog.nodes.get(&node).map(|n| n.state))
            .ok_or_else(|| ApiError::NotFound(format!("no Node {node} in the cluster")))?;
        let (s, identity) = (&c.shards[at], c.identity(at));
        let refused = |why| {
            ApiError::ResetRefused(format!(
                "Shard {shard} of Collection {collection} is not reset: {why}"
            ))
        };
        if let Some(m) = s.moving.as_ref().filter(|_| !s.replicated()) {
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
        if s.replicated() {
            return self
                .reset_group(&catalog, (c, at), &down, node, confirm)
                .await;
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
        let until = Instant::now() + self.server.request_deadline * 9 / 10;
        // What the checks above are of: the Shard may be placed elsewhere since, on this Node's
        // Catalog or on a later one it has yet to apply, and live there.
        let read = catalog.read(s.primary_term);
        let this = Arc::clone(self);
        let made = tokio::task::spawn_blocking(move || {
            let version = {
                let _change = this.changes_by(until)?;
                let change = Change::ResetShard {
                    id: collection,
                    shard,
                    read,
                    node,
                };
                let version = this.commit_by(change, until).map_err(|e| match e {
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

    /// [`Self::reset_shard`] for the replicated Shard at `at` of `c`, the Nodes `down` counted
    /// down by the Catalog's Leader: starts its group anew from nothing on Node `node`, which
    /// removes whatever it holds of the Shard first, and returns once that Node's Replica runs
    /// it; its group then has the other Replicas its Collection asks placed. Refused while a copy
    /// may be left ([`copy_left`]), as every Node of the cluster says what it holds.
    async fn reset_group(
        self: &Arc<Self>,
        catalog: &Catalog,
        (c, at): (&Collection, usize),
        down: &BTreeSet<Uuid>,
        node: Uuid,
        confirm: bool,
    ) -> Result<Reset, ApiError> {
        let (s, identity) = (&c.shards[at], c.identity(at));
        let (id, shard) = (c.id, s.shard_id);
        if let Some(why) = catalog.refuses_below_level(Level::REPLICATION, REPLICATED) {
            return Err(ApiError::LevelRefused(why));
        }
        let refused = |why| {
            ApiError::ResetRefused(format!(
                "Shard {shard} of Collection {id} is not reset: {why}"
            ))
        };
        let named = named(s);
        let up = catalog.nodes.keys().filter(|n| !down.contains(n));
        let held = self.survey(catalog, up, identity, c.version).await;
        if let Some(Err(why)) = held.get(&node) {
            return Err(refused(format!("Node {node} does not answer ({why})")));
        }
        if let Some(why) = copy_left(&named, &held, node) {
            return Err(refused(why));
        }
        // Those down last: the later the look, the less time one has to return before the change.
        let gone = named.intersection(down).copied().collect();
        if let Some((n, why)) = self.one_runs(catalog, down, &gone, identity).await {
            return Err(refused(format!("Node {n}, which holds it, {why}")));
        }
        let reset = Reset {
            lost: named,
            node,
            made: confirm,
        };
        if !confirm {
            return Ok(reset);
        }
        let next = next_incarnation(s, &held);
        let from = StartedFrom::Nothing { node };
        self.start_group_anew((id, shard), c.version, next, from)
            .await?;
        tracing::warn!(collection_id = %id, shard, lost = ?reset.lost, %node, shard_incarnation = next, "a replicated Shard whose Replicas are lost is reset: its Replication group starts anew, empty, and every document it held is gone");
        Ok(reset)
    }

    /// Starts the Replication group of replicated Shard `shard` of the active Collection `id`
    /// anew, from `from`, under Shard incarnation `next` ([`Change::GroupStartedAnew`]), and
    /// returns once the Node `from` names runs its Replica under it. Checks nothing of what other
    /// Nodes hold, which is its caller's to do; [`ApiError::ResetRefused`], nothing changed, where
    /// the Collection changed since version `read`, which the caller read. 503, nothing changed,
    /// when no Catalog Leader commits the change; and when that Node does not run it within nine
    /// tenths of the request deadline, the group started anew all the same.
    #[doc(hidden)]
    pub async fn start_group_anew(
        self: &Arc<Self>,
        (id, shard): (Uuid, u32),
        read: u64,
        next: u64,
        from: StartedFrom,
    ) -> Result<(), ApiError> {
        let until = Instant::now() + self.server.request_deadline * 9 / 10;
        let this = Arc::clone(self);
        let made = tokio::task::spawn_blocking(move || {
            let _change = this.changes_by(until)?;
            let change = Change::GroupStartedAnew {
                id,
                shard,
                read,
                shard_incarnation: next,
                from,
            };
            this.commit_by(change, until).map_err(|e| match e {
                CatalogError::Refused(why) => ApiError::ResetRefused(why),
                CatalogError::Unavailable(why) => ApiError::ClusterUnavailable(why),
                e => ApiError::Internal(format!("starting a Replication group anew: {e}")),
            })?;
            this.reconcile_placed();
            Ok::<_, ApiError>(())
        });
        made.await
            .map_err(|e| ApiError::Internal(e.to_string()))??;
        let (StartedFrom::Survivor { node } | StartedFrom::Nothing { node }) = from;
        let catalog = self.catalog.snapshot();
        let located = catalog.collections.iter().find(|c| c.id == id);
        let identity = located.and_then(|c| {
            let at = c.shards.iter().position(|s| s.shard_id == shard)?;
            Some(c.identity(at))
        });
        let identity = identity.ok_or(ApiError::ShardUnavailable)?;
        while Instant::now() < until {
            let held = self.held_on(&catalog, node, identity, 0).await;
            if matches!(held, Ok(Holding::State { shard_incarnation, .. }) if shard_incarnation >= next)
            {
                return Ok(());
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
        Err(ApiError::ClusterUnavailable(format!(
            "the Replication group of Shard {shard} of Collection {id} starts anew, and Node {node} does not run it yet; it takes the Shard's writes once it does"
        )))
    }

    /// What each of `nodes` holds of replicated Shard `identity`, as [`Self::held_on`] says, all
    /// asked at once.
    pub(super) async fn survey<'a>(
        self: &Arc<Self>,
        catalog: &Catalog,
        nodes: impl Iterator<Item = &'a Uuid>,
        identity: ShardIdentity,
        read: u64,
    ) -> BTreeMap<Uuid, Result<Holding, String>> {
        let asked = nodes.map(|n| async { (*n, self.held_on(catalog, *n, identity, read).await) });
        join_all(asked).await.into_iter().collect()
    }

    /// One of `nodes` that may still run, and how ([`Self::runs`]), all asked at once; none where
    /// each is lost.
    pub(super) async fn one_runs(
        &self,
        catalog: &Catalog,
        down: &BTreeSet<Uuid>,
        nodes: &BTreeSet<Uuid>,
        identity: ShardIdentity,
    ) -> Option<(Uuid, String)> {
        let asked = nodes.iter();
        let asked = asked.map(|n| async { (*n, self.runs(catalog, down, *n, identity).await) });
        let runs = join_all(asked).await.into_iter();
        runs.filter_map(|(n, why)| Some((n, why?))).next()
    }

    /// What Node `node` of `catalog` holds of replicated Shard `identity`, whose Collection the
    /// caller read at version `read`, as it answers within [`ASK_WAIT`]; nothing where
    /// another Node answers at its address, as a pod recreated on an empty volume at its name. Why
    /// it did not answer, if not.
    pub(super) async fn held_on(
        self: &Arc<Self>,
        catalog: &Catalog,
        node: Uuid,
        identity: ShardIdentity,
        read: u64,
    ) -> Result<Holding, String> {
        if node == self.node_id() {
            return Ok(self.replica_held(identity, read).await);
        }
        let client = self
            .client(catalog, Some(node))
            .map_err(|e| e.to_string())?;
        match tokio::time::timeout(ASK_WAIT, client.replica_held(identity, read)).await {
            Ok(Ok((other, _))) if other != node => Ok(Holding::Nothing {}),
            Ok(answer) => answer.map(|(_, held)| held).map_err(|e| e.to_string()),
            Err(_) => Err(format!("no answer within {ASK_WAIT:?}")),
        }
    }

    /// What this Node holds of replicated Shard `identity`, placed here or not: its running
    /// Replica's; else that it is not open, or its state lost, as it was found; else what its
    /// files hold, read from its Replication WAL; each as its Catalog, read before it looked, has
    /// the Shard ([`judged`]). Its caller read the Collection at version `read`, and commits its
    /// change only at that version: so what this Node may start by a change past it is no matter,
    /// and what it may start by one up to it is told, its Catalog waited for up to [`BEHIND`].
    pub(super) async fn replica_held(
        self: &Arc<Self>,
        identity: ShardIdentity,
        read: u64,
    ) -> Holding {
        let (asked, here) = (Instant::now(), self.node_id());
        let (catalog, behind) = loop {
            let catalog = self.catalog.snapshot();
            let behind = locate(&catalog, identity).is_none_or(|(c, _)| c.version < read);
            if !behind || asked.elapsed() >= BEHIND {
                break (catalog, behind);
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        };
        let s = locate(&catalog, identity).map(|(c, at)| &c.shards[at]);
        let held = match self.running_held(identity).await {
            Some(held) => judged(held, None, here, behind),
            None => {
                // What it lost before its group started anew here says nothing of it since.
                let anew = s.is_some_and(|s| s.starts_anew(here).is_some());
                judged(self.unopened_held(identity, anew).await, s, here, behind)
            }
        };
        match s.is_some_and(|s| yet_to_start(s, here, &held)) {
            true => Holding::NotOpen {
                why: "its group is to start anew from it, once it opens again".into(),
            },
            false => held,
        }
    }

    /// What this Node's running Replica of replicated Shard `identity` holds, if one runs, halted or
    /// not; not open where its disk does not make the last entries it took durable, as they are
    /// held or not.
    async fn running_held(&self, identity: ShardIdentity) -> Option<Holding> {
        let replica = self.groups.replica(identity).ok()?;
        let not_open = |why: String| Some(Holding::NotOpen { why });
        let held = match tokio::time::timeout(DURABLE_WITHIN, replica.held()).await {
            Ok(Ok(held)) => held,
            Ok(Err(e)) => return not_open(e.to_string()),
            Err(_) => return not_open("its last entries are not durable yet".into()),
        };
        let Some(last) = held.last else {
            return Some(Holding::Nothing {});
        };
        let runs = running(&replica, identity).is_ok();
        let leads = match runs {
            true => Some(leading(&replica, identity, self.node_id()).await.is_ok()),
            false => None,
        };
        Some(Holding::State {
            shard_incarnation: held.shard_incarnation,
            last: (last.primary_term, last.index),
            data_replicas: nodes(&held.data_replicas),
            applied: replica.shard().and_then(|s| Some(s.applied()?.seq)),
            leads,
            halted: replica.halted().map(str::to_owned),
        })
    }

    /// What this Node finds it holds of replicated Shard `identity`, no Replica of it running,
    /// whatever its Catalog says of it; `anew`, its group started anew here, or is to, past what
    /// it told of a rebuild.
    async fn unopened_held(self: &Arc<Self>, identity: ShardIdentity, anew: bool) -> Holding {
        let id = Uuid::from_u128(identity.collection_id);
        let listed = lock(&self.not_open).clone();
        let listed =
            (listed.into_iter()).find(|n| (n.collection_id, n.shard) == (id, identity.shard_id));
        if let Some(NotOpen {
            cause: why, lost, ..
        }) = listed
        {
            return match lost {
                true => Holding::Lost { why },
                false => Holding::NotOpen { why },
            };
        }
        if self.groups.member(identity).is_some() {
            let why = "it opens still".into();
            return Holding::NotOpen { why };
        }
        let told = lock(&self.groups.rebuilding).get(&identity).cloned();
        let told = told.filter(|_| !anew);
        if let Some(why) = told.or_else(|| self.groups.lost(identity)) {
            return Holding::Lost { why };
        }
        let this = Arc::clone(self);
        let read = tokio::task::spawn_blocking(move || {
            let placement = this.placement(id, identity.shard_id, identity);
            match crate::groups::lost_state(&*this.fs, &placement) {
                Ok(Some(why)) => return Holding::Lost { why },
                Ok(None) => {}
                Err(why) => return Holding::NotOpen { why },
            }
            match this.groups.held(identity, &placement) {
                Ok(Some(held)) => match held.last {
                    Some(last) => Holding::State {
                        shard_incarnation: held.shard_incarnation,
                        last: (last.primary_term, last.index),
                        data_replicas: nodes(&held.data_replicas),
                        applied: None,
                        leads: None,
                        halted: None,
                    },
                    None => Holding::Nothing {},
                },
                Ok(None) => Holding::Nothing {},
                Err(e) if thoth_replication::state_lost(&e) => Holding::Lost { why: e.to_string() },
                Err(e) => Holding::NotOpen { why: e.to_string() },
            }
        });
        let failed = |e: tokio::task::JoinError| Holding::NotOpen { why: e.to_string() };
        read.await.unwrap_or_else(failed)
    }

    /// Clears the way for the Replica of Shard `s` of `c` this Node is about to open. A Shard the
    /// Catalog places here as its Primary Replica, no Move listed, whose identity this Node
    /// retired ([`Coordinator::retire`]) was reset onto it ([`Change::ResetShard`]): what the
    /// retire left is not a Shard, so its files are removed, then its keyspaces and retired
    /// mark, and it opens empty. Any other is left as it is: a retired one opens only once a
    /// Move's import claims it. A cut leaves the identity retired, or its files gone too, and
    /// the Node's next start goes on.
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

/// Shard `shard` of the active Collection `collection` of `catalog`: the Collection, and the Shard's
/// place in it.
pub(super) fn shard_at(
    catalog: &Catalog,
    collection: Uuid,
    shard: u32,
) -> Result<(&Collection, usize), ApiError> {
    let c = (catalog.collections.iter())
        .find(|c| c.id == collection && c.state == CollectionState::Active)
        .ok_or_else(|| ApiError::NotFound(format!("no active Collection {collection}")))?;
    let at = (c.shards.iter().position(|s| s.shard_id == shard)).ok_or_else(|| {
        ApiError::NotFound(format!("Collection {collection} has no Shard {shard}"))
    })?;
    Ok((c, at))
}

/// The Nodes replicated Shard `s` names: those it is placed on, its Data Replicas', and those that
/// replace one.
pub(super) fn named(s: &ShardRange) -> BTreeSet<Uuid> {
    let data = s.data_replicas.iter().chain(s.replacements.values());
    s.placement.iter().chain(data).copied().collect()
}

/// The Shard incarnation the group of Shard `s` starts anew under next: above the Catalog's and
/// every one a Node holds (`held`), as a recovery of the Catalog may have lost a start anew. After
/// such a recovery a Node out of reach may hold this very number, for another group: the recovery
/// named it lost, or was refused, and no Replica takes a message sent under the vote of a Node that
/// left the cluster and the Shard (`Groups::left`).
pub(super) fn next_incarnation(
    s: &ShardRange,
    held: &BTreeMap<Uuid, Result<Holding, String>>,
) -> u64 {
    let held = held.values().filter_map(|h| match h {
        Ok(Holding::State {
            shard_incarnation, ..
        }) => Some(*shard_incarnation),
        _ => None,
    });
    held.fold(s.shard_incarnation, u64::max) + 1
}

/// The Nodes of Data Replicas `ids`, each under its Node's id.
fn nodes(ids: &[BTreeSet<NodeId>]) -> Vec<BTreeSet<Uuid>> {
    let nodes = |half: &BTreeSet<NodeId>| half.iter().map(|id| Uuid::from_u128(*id)).collect();
    ids.iter().map(nodes).collect()
}

/// Whether the group of Shard `s` is to start anew from what Node `here` holds, `held`, and did not
/// yet: a call made again meanwhile, as after a 503, would have it start once more, its Replica to
/// open again each time.
fn yet_to_start(s: &ShardRange, here: Uuid, held: &Holding) -> bool {
    matches!(s.starts_anew(here), Some(StartedFrom::Survivor { .. }))
        && matches!(held, Holding::State { shard_incarnation, .. } if *shard_incarnation < s.shard_incarnation)
}

/// What Node `here` answers it holds of a Shard, having `found` that; `s`, the Shard as its Catalog
/// has it, if no Replica of it runs here; `behind`, that Catalog is of before the one its caller
/// read.
///
/// - Placed here with nothing found, its Replica is yet to open, and may acknowledge writes before
///   the caller's change: not open. So too, whatever it lost, where its Catalog is behind, as the
///   change that places it here may be the next it applies.
/// - Out of the Placement and to join it again, its state of the Shard incarnation its Catalog
///   names was told lost here, and goes: lost. Not one of before its group started anew elsewhere,
///   which goes only on that group's word, nor one of a later start its Catalog does not know,
///   which never goes (`search_only::removable`): either is here until then, as on a Node that does
///   not join. Where its group is to start from nothing here, a state of before goes instead: one
///   of that very Shard incarnation is of the group, which started already
///   ([`Change::GroupStarted`]).
/// - What its disk does not give may be any of these: not open, whether it joins or not.
pub(super) fn judged(found: Holding, s: Option<&ShardRange>, here: Uuid, behind: bool) -> Holding {
    let not_open = |why: &str| Holding::NotOpen { why: why.into() };
    let goes = || Holding::Lost {
        why: "its state is lost here, and what is left of it is removed".into(),
    };
    let placed = s.is_some_and(|s| s.placement.contains(&here));
    let joins = s.filter(|s| !placed && s.replacements.get(&here) == Some(&here));
    let gone = match (&found, joins) {
        (
            Holding::State {
                shard_incarnation: of,
                ..
            },
            Some(s),
        ) => match s.starts_empty(here) {
            true => *of < s.shard_incarnation,
            false => *of == s.shard_incarnation,
        },
        _ => false,
    };
    let held = match found {
        _ if gone => goes(),
        Holding::Nothing {} if placed => not_open("it is placed there, its Replica yet to open"),
        found => found,
    };
    match held {
        Holding::Nothing {} | Holding::Lost { .. } if behind => {
            not_open("its Catalog is behind the one this call read")
        }
        held => held,
    }
}

/// Why a replicated Shard is not reset onto Node `onto`, if a copy of it may be left, as the Nodes
/// that are up said what they hold of it (`held`), `named` those it names:
///
/// - Of a Node it names: a Replica that runs, or that halted, which a restart may clear
///   (INVARIANTS.md RS2); one not open that its disk may give back; or no answer. Not one whose
///   state is lost: so with every Node up and every Replica lost, a reset goes through. Nor one
///   that halted on `onto`, which the caller names: where every Replica halts at one entry, a
///   recovery leaves one, and a reset onto it goes through with no Node stopped.
/// - Of any other: a state the Catalog places no more, awaiting its group's word to go, as where
///   the group was to start anew from a Replica lost since. Not once the Replica on `onto` halted:
///   the group of now did start, and what others keep is of before.
///
/// Whatever refuses it names a Node, and goes once that Node is stopped.
pub(super) fn copy_left(
    named: &BTreeSet<Uuid>,
    held: &BTreeMap<Uuid, Result<Holding, String>>,
    onto: Uuid,
) -> Option<String> {
    let through = |(term, index): &(u64, u64)| format!("through entry {index} of term {term}");
    let recover = "recover the Shard from it (POST /cluster/collections/{id}/shards/{shard_id}/recover), or, to lose it, stop that Node, and call again";
    let mut started = false;
    for (n, held) in held.iter().filter(|(n, _)| named.contains(n)) {
        match held {
            Err(why) => return Some(format!("Node {n}, which it names, is up and does not say what it holds ({why}): stop it, and call again")),
            Ok(Holding::NotOpen { why }) => return Some(format!("Node {n} may hold it, its Replica there not open ({why}): wait for it, or restart or stop that Node, and call again")),
            Ok(Holding::State { halted: Some(_), .. }) if *n == onto => started = true,
            Ok(Holding::State { last, halted: Some(why), .. }) => return Some(format!("Node {n} holds it {}, its Replica halted ({why}): restart that Node, which may clear it, or stop it, and call again", through(last))),
            Ok(Holding::State { last, halted: None, .. }) => return Some(format!("Node {n} holds it {}: {recover}", through(last))),
            Ok(Holding::Nothing {} | Holding::Lost { .. }) => {}
        }
    }
    let mut kept = held.iter().filter(|_| !started);
    kept.find_map(|(n, held)| match held {
        Ok(Holding::State { last, .. }) => Some(format!(
            "Node {n}, on which it is placed no more, still holds it {}: {recover}",
            through(last)
        )),
        _ => None,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    /// thoth-ng-5eyq.26.10: of every mix of what the Nodes a Shard names, and another, hold of it,
    /// a reset is refused only where one holds a copy that serves, or may: a Replica running or
    /// halted, one its disk may give back, a Node that does not say, or a state kept by the Node
    /// that places it no more; but for one halted on the very Node it is reset onto, past which
    /// what others keep is of before. Every Replica lost, none refuses it with each Node up. And
    /// each refusal names a Node, and goes once that Node is stopped, so no mix is a dead end. A
    /// Node with nothing of a Shard placed on it, as one whose Replica a first call's start has yet
    /// to open, or whose Catalog is behind the call's, refuses it as one not open.
    #[test]
    fn a_reset_is_refused_only_while_a_copy_may_be_left_and_stopping_nodes_always_ends_it() {
        let n = Uuid::from_u128;
        let state = |halted: Option<&str>| Holding::State {
            shard_incarnation: 0,
            last: (4, 102),
            data_replicas: Vec::new(),
            applied: None,
            leads: None,
            halted: halted.map(str::to_owned),
        };
        let why = || "why".to_owned();
        // The Shard as Node 1's Catalog has it: its group starts from nothing there under Shard
        // incarnation 2, the Node placed or, before it reported, not.
        let awaited = ShardRange {
            shard_id: 1,
            hash_start: 0,
            hash_end: u64::MAX,
            placement: BTreeSet::new(),
            primary_replica: None,
            primary_term: 0,
            in_sync: BTreeSet::new(),
            moving: None,
            reset: Some(7),
            data_replicas: BTreeSet::from([n(1)]),
            search_only_replicas: BTreeMap::new(),
            replacements: BTreeMap::from([(n(1), n(1))]),
            indexed: BTreeMap::new(),
            reported_primary: None,
            shard_incarnation: 2,
            started_from: Some(StartedFrom::Nothing { node: n(1) }),
        };
        let placed = ShardRange {
            placement: BTreeSet::from([n(1)]),
            ..awaited.clone()
        };
        let of = |shard_incarnation| Holding::State {
            shard_incarnation,
            last: (4, 102),
            data_replicas: Vec::new(),
            applied: None,
            leads: None,
            halted: None,
        };
        let lost = || Holding::Lost { why: why() };
        let judge = |found, s, behind| judged(found, s, n(1), behind);
        let yet_to_open = judge(Holding::Nothing {}, Some(&placed), false);
        let behind = judge(lost(), Some(&awaited), true);
        for held in [
            &yet_to_open,
            &behind,
            &judge(Holding::Nothing {}, None, true),
        ] {
            assert!(matches!(held, Holding::NotOpen { .. }), "{held:?}");
        }
        for held in [Holding::Nothing {}, lost(), of(2)] {
            assert_eq!(judge(held.clone(), Some(&awaited), false), held);
            assert_eq!(judge(held.clone(), None, false), held, "it runs");
        }
        for held in [lost(), of(1), of(2)] {
            assert_eq!(judge(held.clone(), Some(&placed), false), held);
        }
        // Of before the start it goes, and so does a Data Replica's that joins its group again.
        let rejoins = ShardRange {
            data_replicas: BTreeSet::from([n(1), n(2), n(3)]),
            ..awaited.clone()
        };
        for gone in [
            judge(of(1), Some(&awaited), false),
            judge(of(2), Some(&rejoins), false),
            judge(lost(), Some(&rejoins), false),
        ] {
            assert!(matches!(gone, Holding::Lost { .. }), "{gone:?}");
        }
        // But one of before its group started anew elsewhere, which it was then to join, it did not
        // lose: until that group's word, a recovery may keep it. Nor one of a later start, which its
        // Catalog does not know, nor what its disk does not give.
        let unread = Holding::NotOpen { why: why() };
        for held in [of(1), of(3), unread] {
            assert_eq!(judge(held.clone(), Some(&rejoins), false), held);
        }
        // The state a group is to start anew from is not open until it did, there alone.
        let survivor = ShardRange {
            started_from: Some(StartedFrom::Survivor { node: n(1) }),
            ..placed.clone()
        };
        assert!(yet_to_start(&survivor, n(1), &of(1)));
        assert!(!yet_to_start(&survivor, n(1), &of(2)), "it did");
        assert!(!yet_to_start(&survivor, n(1), &lost()));
        assert!(!yet_to_start(&survivor, n(2), &of(1)));
        assert!(!yet_to_start(&placed, n(1), &of(1)), "from nothing");
        // What a Node answers, and whether that refuses a reset: of a Node the Shard names, and
        // of another.
        let each = [
            (Ok(Holding::Nothing {}), false, false),
            (Ok(Holding::Lost { why: why() }), false, false),
            (Ok(state(None)), true, true),
            (Ok(state(Some("a panic"))), true, true),
            (Ok(Holding::NotOpen { why: why() }), true, false),
            (Ok(yet_to_open), true, false),
            (Ok(behind), true, false),
            (Err(why()), true, false),
        ];
        let named = BTreeSet::from([n(1), n(2)]);
        for (a, (one, one_refuses, _)) in each.iter().enumerate() {
            for (b, (two, two_refuses, _)) in each.iter().enumerate() {
                for (k, (other, _, kept)) in each.iter().enumerate() {
                    for onto in [1, 2, 3, 4].map(n) {
                        let mut held = BTreeMap::from([
                            (n(1), one.clone()),
                            (n(2), two.clone()),
                            (n(3), other.clone()),
                            (n(4), Ok(Holding::Nothing {})),
                        ]);
                        let spared = |i: u128, h: &Result<Holding, String>| {
                            onto == n(i) && *h == Ok(state(Some("a panic")))
                        };
                        let started = spared(1, one) || spared(2, two);
                        let refused = (*one_refuses && !spared(1, one))
                            || (*two_refuses && !spared(2, two))
                            || (*kept && !started);
                        let what = format!("{a} {b} {k} onto {onto}");
                        let mut left = copy_left(&named, &held, onto);
                        assert_eq!(left.is_some(), refused, "{what}: {left:?}");
                        while let Some(why) = left {
                            let stopped = held.keys().find(|n| why.contains(&n.to_string()));
                            let stopped = *stopped.expect("a refusal names a Node");
                            held.remove(&stopped);
                            left = copy_left(&named, &held, onto);
                        }
                    }
                }
            }
        }
    }
}

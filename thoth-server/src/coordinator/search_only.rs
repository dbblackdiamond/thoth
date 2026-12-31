//! The Search-only Replicas of this Node (replication design section 9; thoth-ng-5eyq.10): each
//! opens as the reconcile opens any Replica of a replicated Shard, under its Replica incarnation,
//! and its group's Primary Replica adds it (`groups::keep_membership`). What waits here waits on
//! a thread of its own, never on the reconcile or under `changes`: the look at their files, the
//! rebuild of one whose state is lost, which waits on the Catalog's majority, and the reclaim of
//! one the Catalog no longer places, which waits for its group's committed Membership to no
//! longer hold it (INVARIANTS.md RS8). A step that fails is tried again on the same thread, each
//! time after a longer wait ([`Backoff`]). So too for a Data Replica here whose state is lost,
//! rebuilt as a new member of its group (INVARIANTS.md RS7, thoth-ng-5eyq.26.8).
use super::dropping::remove_tree;
use super::*;
use crate::catalog::ShardRange;
use crate::groups::{Backoff, MEMBERSHIP_WITHIN};
use std::sync::mpsc::sync_channel;
use std::sync::Weak;

/// What a Node does for one of its Replicas of a replicated Shard ([`Coordinator::search_only`]).
#[derive(Clone, Copy)]
enum Task {
    /// Rebuilds a Replica placed here that lost its state, why.
    Rebuild,
    /// Reclaims the state of a Replica the Catalog no longer places here.
    Reclaim,
    /// Reports that this Node, replacing a Data Replica, holds no state of the Shard.
    Empty,
    /// Reopens a Replica placed here that runs under another id than the Catalog gives it, a
    /// Search-only Replica promoted in place, or under an earlier Shard incarnation than it names.
    Reopen,
}

/// Lets go of a claim in `search_only`, the task ended or not (a panic included).
struct Claim(Weak<Coordinator>, ShardIdentity);

impl Drop for Claim {
    fn drop(&mut self) {
        if let Some(this) = self.0.upgrade() {
            lock(&this.search_only).remove(&self.1);
        }
    }
}

/// A Shard whose Replica here a thread closes or whose state it removes, kept from the
/// reconcile's opens until dropped, however that thread's step ends, a panic included, which
/// would otherwise keep it from them for good ([`Coordinator::closing`]).
struct Closing(Weak<Coordinator>, ShardIdentity);

impl Drop for Closing {
    fn drop(&mut self) {
        if let Some(this) = self.0.upgrade() {
            lock(&this.closing).remove(&self.1);
        }
    }
}

impl Coordinator {
    /// From the reconcile, under `changes`: wakes the thread that looks at this Node's
    /// Search-only Replicas ([`Self::look_at_search_only`]), started at the first call. Waits on
    /// nothing: a look reads disks.
    pub(super) fn search_only_upkeep(self: &Arc<Self>) {
        let mut wake = lock(&self.search_only_wake);
        let wake = wake.get_or_insert_with(|| {
            let (wake, woken) = sync_channel(1);
            let wake = Arc::new(wake);
            self.groups.on_lost(Arc::downgrade(&wake));
            let this = Arc::downgrade(self);
            // Ends once the Coordinator, which holds `wake`, is dropped.
            let looks = move || {
                while woken.recv().is_ok() {
                    match this.upgrade().filter(|t| t.stopping().is_none()) {
                        Some(this) => this.look_at_search_only(),
                        None => return,
                    }
                }
            };
            let thread = std::thread::Builder::new().name("thoth-search-only".into());
            thread
                .spawn(looks)
                .expect("a thread for the Search-only Replicas");
            wake
        });
        let _ = wake.try_send(());
    }

    /// Wakes that thread, if it runs.
    fn wake_search_only(&self) {
        if let Some(wake) = &*lock(&self.search_only_wake) {
            let _ = wake.try_send(());
        }
    }

    /// One look: starts, on a thread of its own, the rebuild of each Replica placed here that
    /// lost its state and that its group takes back ([`Self::rebuild`], `ShardRange::rebuilds`),
    /// told so by its files before it opens (`groups::lost_state`) or by its open
    /// (`Groups::lost`); the reclaim of each Replica of an active replicated Shard no longer placed
    /// here whose state remains ([`Self::reclaim`]): a Search-only Replica removed as its Node
    /// drains, or as this Node replaces a Data Replica of its Shard, or a Data Replica lost here;
    /// and the report of each Shard this Node replaces a Data Replica of, not placed here yet, of
    /// which it holds no state ([`Self::empty`]). One task at a time per Shard, claimed in
    /// `search_only`. Only a Replica that does not run is looked for a state lost. One that runs
    /// under a later Shard incarnation than this Catalog names is left as it is: this Catalog is
    /// of before its group started anew, or a recovery of it lost that change (INVARIANTS.md RS12).
    fn look_at_search_only(self: &Arc<Self>) {
        let (catalog, here) = (self.catalog.snapshot(), self.node_id());
        let told: Vec<_> = lock(&self.groups.rebuilding).keys().copied().collect();
        let claimed = lock(&self.search_only).clone();
        let idle: Vec<_> = told.into_iter().filter(|i| !claimed.contains(i)).collect();
        self.told_rebuilt(&idle);
        let active = (catalog.collections.iter()).filter(|c| c.state == CollectionState::Active);
        for c in active {
            for (at, s) in (c.shards.iter().enumerate()).filter(|(_, s)| s.replicated()) {
                let identity = c.identity(at);
                let placement = self.placement(c.id, s.shard_id, identity);
                let given = (s.search_only_replicas.get(&here))
                    .unwrap_or(&here)
                    .as_u128();
                let member = self.groups.member(identity);
                if member.is_some_and(|(_, under)| under > s.shard_incarnation) {
                    continue;
                }
                let lost = || match self.groups.lost(identity) {
                    Some(why) => Some(why),
                    None if member.is_some() => None,
                    None => crate::groups::lost_state(&*self.fs, &placement).ok()?,
                };
                let placed = s.placement.contains(&here);
                let cause = (placed && s.rebuilds(here)).then(lost).flatten();
                let task = match (placed, &cause) {
                    (true, Some(_)) => Task::Rebuild,
                    (true, None) if member.is_some_and(|m| m != (given, s.shard_incarnation)) => {
                        Task::Reopen
                    }
                    // A Data Replica lost here is reclaimed, its state or none, only once out
                    // of its group's committed Membership.
                    (false, _)
                        if self.holds_state(c.id, identity, &placement) || rejoins(s, here) =>
                    {
                        Task::Reclaim
                    }
                    (false, _) if replacing(s, here) => Task::Empty,
                    _ => continue,
                };
                if !lock(&self.search_only).insert(identity) {
                    continue;
                }
                if let Some(why) = &cause {
                    lock(&self.groups.rebuilding).insert(identity, why.clone());
                }
                let claim = Claim(Arc::downgrade(self), identity);
                let run = move || {
                    match task {
                        Task::Rebuild => {
                            Self::rebuild(&claim.0, identity, cause.unwrap_or_default());
                            if let Some(this) = claim.0.upgrade() {
                                this.told_rebuilt(&[identity]);
                            }
                        }
                        Task::Reclaim => Self::reclaim(&claim.0, identity),
                        Task::Empty => Self::empty(&claim.0, identity, None),
                        Task::Reopen => Self::reopen(&claim.0, identity),
                    }
                    // Its Shard, passed over by any look while claimed, is looked at again: one
                    // the Catalog placed here again meanwhile may have opened over a state told
                    // lost, whose own wake such a look took.
                    let this = claim.0.clone();
                    drop(claim);
                    if let Some(this) = this.upgrade() {
                        this.wake_search_only();
                    }
                };
                let thread = std::thread::Builder::new().name("thoth-search-only".into());
                thread
                    .spawn(run)
                    .expect("a thread for a Search-only Replica");
            }
        }
    }

    /// Whether this Node holds anything of its Replica of Shard `identity` of Collection `id`,
    /// kept at `placement`: its host, its Shard directory, its selection record or its keyspaces.
    fn holds_state(&self, id: Uuid, identity: ShardIdentity, placement: &Placement) -> bool {
        let hosted = lock(&self.hosts).get(&id).cloned();
        (hosted.iter().flat_map(|h| &h.shards)).any(|s| s.identity == identity)
            || placement.root.exists()
            || placement.record.exists()
            || !self.engine.generations(identity).is_empty()
    }

    /// Rebuilds this Node's Replica of Shard `identity`, whose state is lost for `cause`, logged
    /// at error once the Catalog recorded the rebuild, before what is left of it is deleted
    /// (replication design section 9, "A Replica that cannot open").
    ///
    /// A Search-only Replica: has the Catalog place it anew under a new Replica incarnation
    /// ([`Change::SearchOnlyLost`]), then closes it, if open, and removes what is left of its
    /// state, then opens it empty under the new one, which its Primary Replica adds and sends a
    /// Shard snapshot and the Replication WAL. The commit comes first: a cut after the removal
    /// finds no Replica to open under the incarnation lost, which its group holds entries for.
    ///
    /// A Data Replica, or the Replica of a Node replacing one: has the Catalog take it out of the
    /// Placement ([`Change::DataReplicaLost`]); then reclaims what is left of it once its group's
    /// committed Membership no longer holds it, and reports it holds none, which places it again,
    /// empty ([`Self::reclaim`]), in this task: a look meanwhile passes over the Shard it claims,
    /// and none may follow. It never opens under its Node's id while the Membership
    /// holds that id, so never votes or initializes a group under it with what it lost
    /// (INVARIANTS.md RS7). One that its group does not take back (`ShardRange::rebuilds`) is left;
    /// one whose Shard is no longer placed here is reclaimed.
    ///
    /// A Data Replica lost while another of its group's is rebuilt waits for that rebuild to
    /// end, the Catalog taking one at a time; where the two are a majority of the Data Replicas,
    /// that one never ends, which it logs at error once each time the Data Replicas lost change.
    fn rebuild(this: &Weak<Self>, identity: ShardIdentity, cause: String) {
        let mut backoff = Backoff::default();
        let mut told = None;
        let search_only = loop {
            let Some(this) = this.upgrade().filter(|t| t.stopping().is_none()) else {
                return;
            };
            let (catalog, here) = (this.catalog.snapshot(), this.node_id());
            let Some((c, at)) = locate(&catalog, identity) else {
                return;
            };
            let s = &c.shards[at];
            // Placed no more, its group started anew elsewhere as it waited: nothing wakes a
            // look for it once this task ends.
            if !s.placement.contains(&here) {
                break false;
            }
            if !s.rebuilds(here) {
                return;
            }
            let (id, shard) = (c.id, identity.shard_id);
            let replica = s.search_only_replicas.get(&here).copied();
            let change = match replica {
                Some(replica) => Change::SearchOnlyLost {
                    id,
                    shard,
                    node: here,
                    replica,
                },
                None => Change::DataReplicaLost {
                    id,
                    shard,
                    node: here,
                },
            };
            // Applying it refuses it too below the level; asked again until it is raised.
            let committed = (catalog.refuses_below_level(Level::REPLICATION, REPLICATED))
                .map_or_else(
                    || this.catalog.commit(change),
                    |why| Err(CatalogError::Refused(why)),
                );
            match committed {
                Ok(_) => {
                    match replica {
                        Some(replica) => {
                            tracing::error!(collection = %c.name, collection_id = %c.id, shard, %replica, cause, "a Search-only Replica here lost its state: what is left of it is deleted, and it is rebuilt under a new Replica incarnation")
                        }
                        None => {
                            tracing::error!(collection = %c.name, collection_id = %c.id, shard, cause, "a Replica here under its Node's id lost its state: what is left of it is deleted once it is out of its group's committed Membership, and it is rebuilt as a new member of its group")
                        }
                    }
                    break replica.is_some();
                }
                Err(e) => {
                    // A group of three Data Replicas that lost two, one rebuilt as the other is
                    // lost, commits nothing, the rebuild under way included: an operator recovers
                    // it ([`Coordinator::recover_shard`]).
                    let lost = majority_lost(s, here).filter(|lost| told.as_ref() != Some(lost));
                    if let Some(lost) = lost {
                        tracing::error!(collection = %c.name, collection_id = %c.id, shard, ?lost, cause, "a Replica here lost its state while its group rebuilds another: its group lost a majority of its Data Replicas, and commits nothing until an operator recovers the Shard (docs/design/clustering-design.md section 13.4)");
                        told = Some(lost);
                    }
                    if backoff.failed() {
                        tracing::warn!(collection = %c.name, collection_id = %c.id, shard, error = %e, cause, "a Replica here lost its state, and its rebuild is not recorded yet");
                    }
                }
            }
            drop(this);
            std::thread::sleep(backoff.wait());
        };
        if !search_only {
            return Self::reclaim(this, identity);
        }
        let mut backoff = Backoff::default();
        loop {
            let Some(this) = this.upgrade().filter(|t| t.stopping().is_none()) else {
                return;
            };
            let catalog = this.catalog.snapshot();
            let Some((c, at)) = locate(&catalog, identity) else {
                return;
            };
            if !c.shards[at]
                .search_only_replicas
                .contains_key(&this.node_id())
            {
                break;
            }
            // Out of the reconcile's opens, which then opens it under the incarnation the
            // Catalog now places: a Replica opening waits on no group ([`Groups::start`]).
            let removed = this.closing(identity, || match this.take_out(identity) {
                true => this.remove_state(c, identity),
                false => Err("its Replica here did not close".into()),
            });
            match removed {
                Ok(()) => return,
                Err(cause) => {
                    if backoff.failed() {
                        tracing::error!(collection = %c.name, collection_id = %c.id, shard = identity.shard_id, cause, "what a Search-only Replica here left of its lost state is not removed yet");
                    }
                }
            }
            drop(this);
            std::thread::sleep(backoff.wait());
        }
        Self::reclaim(this, identity)
    }

    /// Reclaims this Node's state of its Replica of Shard `identity`, which the Catalog no longer
    /// places here: a Search-only Replica its Primary Replica took out of its group as its Node
    /// drained ([`Change::SearchOnlyRemoved`]) or as this Node replaces a Data Replica of the
    /// Shard ([`Change::ReplaceDataReplica`]), a Data Replica replaced
    /// ([`Change::DataReplicaReplaced`]), or a Replica under its Node's id that lost its state
    /// here ([`Change::DataReplicaLost`]). Stops it, which fences it: no message for it finds it
    /// here; at each look, as one placed here again since the last, then no more, was opened
    /// meanwhile (thoth-ng-5eyq.111). Then removes its state only once a Primary Replica confirms
    /// that its group's committed Membership holds none but the Data Replicas, the Nodes replacing them
    /// and the Search-only Replicas the Catalog places on other Nodes (replication design section
    /// 9, "A copy removed while cut off"), asking again until one does; then, replacing a Data
    /// Replica, reports it holds no state of the Shard ([`Self::empty`]). One whose Shard is
    /// placed here again, or whose Collection is dropped, which its drop removes, is left: placed
    /// again before its removal began, a Search-only Replica placed anew or the destination of a
    /// Move, its Replica opens over the state left, under the id placed, as a reopen does
    /// ([`Self::reopen`]); after, empty ([`Self::closing`]).
    ///
    /// On the Node of a Shard whose group starts anew from nothing, no group is left to confirm
    /// anything: the state goes by the Catalog's record of that alone
    /// ([`ShardRange::starts_empty`]), read past a barrier, then again as it goes, as a Node that
    /// started with no Leader reached may hold a Catalog of before its group started. A recovery
    /// may take every Catalog back there: state of the very Shard incarnation the record names is
    /// of the group that started, and stays, reported as such ([`Change::GroupStarted`]). No state
    /// of a later one than the Catalog names goes at all, whoever confirms: a Catalog of before a
    /// start anew, or one a recovery took back past it, does not know that group (INVARIANTS.md
    /// RS12).
    fn reclaim(this: &Weak<Self>, identity: ShardIdentity) {
        let mut backoff = Backoff::default();
        loop {
            let Some(this) = this.upgrade().filter(|t| t.stopping().is_none()) else {
                return;
            };
            let here = this.node_id();
            let closed = this.closing(identity, || {
                let catalog = this.catalog.snapshot();
                let placed = locate(&catalog, identity)
                    .is_some_and(|(c, at)| c.shards[at].placement.contains(&here));
                placed || this.take_out(identity)
            });
            if !closed {
                return;
            }
            let catalog = this.catalog.snapshot();
            let Some((c, at)) = locate(&catalog, identity) else {
                return;
            };
            let s = &c.shards[at];
            if s.placement.contains(&here) {
                return;
            }
            let (empties, under) = (s.starts_empty(here), s.shard_incarnation);
            let (groups, data) = (&this.groups, &s.data_replicas);
            let confirmed = match empties {
                true => (this.catalog.read_fresh(MEMBERSHIP_WITHIN).map(drop))
                    .map_err(|e| format!("reading its Catalog past a barrier: {e}")),
                false => groups.out_of_membership(identity, data, &kept(s, here), under),
            };
            // A placement holds the Engine: not kept over the wait below, which would keep its
            // directory locked past this Coordinator's end.
            let known = |()| {
                let placement = this.placement(c.id, s.shard_id, identity);
                removable(
                    groups.incarnation_on_disk(identity, &placement),
                    under,
                    empties,
                )
            };
            let known = confirmed.and_then(known);
            if known == Ok(false) {
                tracing::warn!(collection = %c.name, collection_id = %c.id, shard = s.shard_id, shard_incarnation = under, "the Catalog names this Node to start a Replication group from nothing that its Replica here started already: its state is kept");
                let weak = Arc::downgrade(&this);
                drop(this);
                return Self::empty(&weak, identity, Some(under));
            }
            let out = known.and_then(|_| {
                this.closing(identity, || {
                    let catalog = this.catalog.snapshot();
                    let now = locate(&catalog, identity).map(|(c, at)| &c.shards[at]);
                    match now {
                        Some(s) if s.placement.contains(&here) => Ok(false),
                        Some(s)
                            if (s.starts_empty(here), s.shard_incarnation) != (empties, under) =>
                        {
                            Err("its group started anew meanwhile".into())
                        }
                        _ => this.remove_state(c, identity).map(|()| true),
                    }
                })
            });
            match out {
                // Placed here again: its state stays, for the Replica placed to open over.
                Ok(false) => return,
                Ok(true) => {
                    this.remove_collection_if_unplaced(c);
                    tracing::info!(collection = %c.name, collection_id = %c.id, shard = s.shard_id, "the state of a Replica no longer placed here, out of its group's committed Membership, is reclaimed");
                    let weak = Arc::downgrade(&this);
                    drop(this);
                    return Self::empty(&weak, identity, None);
                }
                Err(why) => {
                    if backoff.failed() {
                        tracing::warn!(collection = %c.name, collection_id = %c.id, shard = s.shard_id, why, "the state of a Replica no longer placed here is kept until its group's committed Membership confirms it no longer holds it");
                    }
                }
            }
            drop(this);
            std::thread::sleep(backoff.wait());
        }
    }

    /// Runs `step`, which closes or removes this Node's Replica of Shard `identity`, out of the
    /// reconcile's opens: an open meanwhile would find the Shard still open, or open it over a
    /// removal under way. Then, under `changes`, has the reconcile open it, if placed here: a
    /// Replica reopening under another id ([`Self::reopen`]), or one placed again meanwhile.
    /// A `step` that panics leaves it out of the set all the same ([`Closing`]), to the next
    /// reconcile. One that takes the last Shard not open here out of the list has the reconcile,
    /// which stops while one is, go on.
    fn closing<T>(self: &Arc<Self>, identity: ShardIdentity, step: impl FnOnce() -> T) -> T {
        lock(&self.closing).insert(identity);
        let closed = Closing(Arc::downgrade(self), identity);
        let listed = !lock(&self.not_open).is_empty();
        let out = step();
        let _change = lock(&self.changes);
        drop(closed);
        if listed && lock(&self.not_open).is_empty() {
            self.reconcile_placed();
        }
        let catalog = self.catalog.snapshot();
        let placed = locate(&catalog, identity)
            .filter(|(c, at)| c.shards[*at].placement.contains(&self.node_id()));
        if let Some((c, _)) = placed {
            self.reconcile(c);
        }
        out
    }

    /// Takes this Node's Replica of Shard `identity` out of its host, stops it, which fences it:
    /// no message for it finds it here, and closes its Shard; one that did not open is listed so
    /// no more. Whether it closed: it fails only as the Server stops, which ends the task calling
    /// it too. Never called under `changes`.
    fn take_out(&self, identity: ShardIdentity) -> bool {
        // Not while a reconcile runs, which would put back the host it began from, this Shard
        // in it, whose close would then wait for good (thoth-ng-5eyq.98), or list it not open
        // again.
        let change = lock(&self.changes);
        let id = Uuid::from_u128(identity.collection_id);
        lock(&self.not_open).retain(|n| (n.collection_id, n.shard) != (id, identity.shard_id));
        let mut hosts = lock(&self.hosts);
        let host = hosts.get(&id).cloned();
        let (leaving, staying): (Vec<_>, Vec<_>) =
            (host.iter().flat_map(|h| h.shards.clone())).partition(|s| s.identity == identity);
        if let Some(host) = host.filter(|_| !leaving.is_empty()) {
            let kept = CollectionHost {
                fields: Arc::clone(&host.fields),
                codec: Arc::clone(&host.codec),
                shards: staying,
            };
            match kept.shards.is_empty() {
                true => drop(hosts.remove(&id)),
                false => drop(hosts.insert(id, Arc::new(kept))),
            }
        }
        drop(hosts);
        // Before the stop, which waits on the Replica's disk.
        drop(change);
        self.groups.stop(identity);
        for shard in leaving {
            if let Err(cause) = self.close_shard(shard) {
                tracing::warn!(shard = %identity.label(), cause, "a Replica taken out here did not close");
                return false;
            }
        }
        true
    }

    /// Reopens this Node's Replica of Shard `identity`, placed here, under the id the Catalog
    /// gives it now, over the same state: a Search-only Replica promoted in place, which reopens
    /// under its Node's id ([`Change::StartMove`], [`Change::ReplaceDataReplica`]); or a Replica
    /// of an earlier Shard incarnation than its Catalog names, which starts its group anew as it
    /// opens if it is the one named to, and is told lost otherwise (INVARIANTS.md RS12). Takes it out
    /// first, then the reconcile opens it under the new id; its group's Primary Replica took the
    /// old incarnation out of its Membership, or does so before it adds the new id
    /// (`groups::membership_step`), and sends it the entries it misses, no Shard snapshot while
    /// its log reaches its own.
    ///
    /// Safe over the same state (replication design section 9, "A Search-only Replica promoted
    /// in place"): a Replica's state holds only entries a Primary Replica sent it, applied only
    /// once committed, and openraft's log matching truncates any tail the group did not commit
    /// before it appends; its stored vote was never counted under the old id, never a voter's in
    /// the Membership, and under the new one only makes it refuse a second candidate of a term,
    /// as any Replica's; a message to the old id finds no Replica running under it here, fenced
    /// as a Replica taken out is (`Groups::running_replica`). A Data Replica out of the committed
    /// Membership reopened under an incarnation is so too: its uncommitted tail is truncated the
    /// same way. One no longer placed here, or already under the id given, is left.
    fn reopen(this: &Weak<Self>, identity: ShardIdentity) {
        let Some(this) = this.upgrade().filter(|t| t.stopping().is_none()) else {
            return;
        };
        let (catalog, here) = (this.catalog.snapshot(), this.node_id());
        let Some((c, at)) = locate(&catalog, identity) else {
            return;
        };
        let s = &c.shards[at];
        let given = (s.search_only_replicas.get(&here))
            .unwrap_or(&here)
            .as_u128();
        let member = this.groups.member(identity);
        let differs = |&(id, under): &(u128, u64)| {
            under < s.shard_incarnation || (under == s.shard_incarnation && id != given)
        };
        let Some((id, held)) = member.filter(differs) else {
            return;
        };
        if !s.placement.contains(&here) {
            return;
        }
        let (from, to) = (Uuid::from_u128(id), Uuid::from_u128(given));
        tracing::info!(collection = %c.name, collection_id = %c.id, shard = s.shard_id, %from, %to, held, shard_incarnation = s.shard_incarnation, "a Replica here reopens under the id and the Shard incarnation its Catalog gives it now, over the same state");
        this.closing(identity, || this.take_out(identity));
    }

    /// Reports that this Node, which replaces a Data Replica of Shard `identity`, holds no state
    /// of it, once it holds none ([`Change::ReplacementEmpty`]): it joins the Placement, and the
    /// reconcile of that change opens its Replica empty, under this Node's id. Never while it holds
    /// some, which the reclaim removes first ([`Self::reclaim`]): so a Replica it opens as one
    /// replacing a Data Replica never opens over another's state, a restart in between included,
    /// which opens nothing for a Shard not placed here. Asked again, after a longer wait each
    /// time, until it commits; left once the Shard is placed here, or this Node replaces no Data
    /// Replica of it.
    ///
    /// Or, `started`, that it holds the state its group started from nothing with here, under that
    /// Shard incarnation ([`Change::GroupStarted`]), over which its Replica opens; left too once
    /// the Catalog awaits that start no more.
    fn empty(this: &Weak<Self>, identity: ShardIdentity, started: Option<u64>) {
        let mut backoff = Backoff::default();
        loop {
            let Some(this) = this.upgrade().filter(|t| t.stopping().is_none()) else {
                return;
            };
            let (catalog, here) = (this.catalog.snapshot(), this.node_id());
            let Some((c, at)) = locate(&catalog, identity) else {
                return;
            };
            let s = &c.shards[at];
            // Its placement not kept over the wait below, as in the reclaim.
            let holds =
                || this.holds_state(c.id, identity, &this.placement(c.id, s.shard_id, identity));
            let (id, shard, node) = (c.id, s.shard_id, here);
            let change = match started {
                None if !s.placement.contains(&here) && replacing(s, here) && !holds() => {
                    Change::ReplacementEmpty { id, shard, node }
                }
                Some(under) if s.starts_empty(here) && s.shard_incarnation == under => {
                    Change::GroupStarted {
                        id,
                        shard,
                        node,
                        shard_incarnation: under,
                    }
                }
                _ => return,
            };
            let holds = match started {
                None => "none of its state",
                Some(_) => "the state its group started from nothing with",
            };
            // Applying it refuses it too below the level; asked again until it is raised.
            let committed = (catalog.refuses_below_level(Level::REPLICATION, REPLICATED))
                .map_or_else(
                    || this.catalog.commit(change),
                    |why| Err(CatalogError::Refused(why)),
                );
            match committed {
                Ok(_) => {
                    tracing::info!(collection = %c.name, collection_id = %c.id, shard = s.shard_id, holds, "this Node, holding no Replica of the Shard the Catalog awaits one of here, reported what it holds: it opens its Replica");
                    return;
                }
                Err(e) => {
                    if backoff.failed() {
                        tracing::warn!(collection = %c.name, collection_id = %c.id, shard = s.shard_id, error = %e, holds, "this Node reports what it holds of a Shard the Catalog awaits its Replica of, which the Catalog does not record yet");
                    }
                }
            }
            drop(this);
            std::thread::sleep(backoff.wait());
        }
    }

    /// Forgets why each Replica of the Shards `rebuilt` here was rebuilt, unless it is a Data
    /// Replica still rejoining its group ([`Self::rebuilding`]).
    fn told_rebuilt(&self, rebuilt: &[ShardIdentity]) {
        let (catalog, here) = (self.catalog.snapshot(), self.node_id());
        let rejoining = |identity: &ShardIdentity| {
            let placed = locate(&catalog, *identity);
            placed.is_some_and(|(c, at)| rejoins(&c.shards[at], here))
        };
        let mut told = lock(&self.groups.rebuilding);
        for identity in rebuilt.iter().filter(|i| !rejoining(i)) {
            told.remove(identity);
        }
    }

    /// The Shards whose Replica here is rebuilt as its state is lost, and why: from the look that
    /// tells it lost until its Search-only Replica reopens under a new Replica incarnation, or its
    /// Data Replica is one of its group's again (`Change::DataReplicaReplaced`). This Node stays
    /// ready meanwhile: `/readyz` lists them beside its other Shards, never among those not open.
    pub fn rebuilding(&self) -> Vec<NotOpen> {
        let (catalog, here) = (self.catalog.snapshot(), self.node_id());
        let told = lock(&self.groups.rebuilding).clone();
        let active = (catalog.collections.iter()).filter(|c| c.state == CollectionState::Active);
        let mut listed = Vec::new();
        for c in active {
            for (at, s) in c.shards.iter().enumerate() {
                let rejoining = || {
                    rejoins(s, here).then(|| {
                        "its Data Replica here, its state lost, rejoins its Replication group as a \
                         new member"
                            .to_owned()
                    })
                };
                let told = told.get(&c.identity(at)).cloned();
                if let Some(cause) = told.or_else(rejoining) {
                    listed.push(NotOpen {
                        collection: c.name.clone(),
                        collection_id: c.id,
                        shard: s.shard_id,
                        cause,
                        lost: true,
                    });
                }
            }
        }
        listed
    }

    /// At its start, for a Node that ran (its id kept) whose store of keyspaces is gone: writes
    /// the selection record that each Replica `catalog` places here lacks, naming Replica
    /// generation 0, so each is told lost (`groups::lost_state`) and rebuilt, never opened empty
    /// under the id it ran under, which may have voted (INVARIANTS.md RS7). So too one replacing a
    /// Data Replica and not placed: its group may have made it one already, its state told lost
    /// before the Catalog records that, which places it (thoth-ng-5eyq.93); one that never ran is
    /// reclaimed, its record with it, once its group confirms so. Before any opens. Whether each
    /// is written, durably.
    pub(super) fn store_lost(&self, catalog: &Catalog) -> bool {
        let mut written = true;
        let here = self.node_id();
        let active = (catalog.collections.iter()).filter(|c| c.state == CollectionState::Active);
        for c in active {
            let placed = (c.shards.iter().enumerate()).filter(|(_, s)| {
                s.replicated() && (s.placement.contains(&here) || replacing(s, here))
            });
            for (at, s) in placed {
                let placement = self.placement(c.id, s.shard_id, c.identity(at));
                let recorded = placement.selected().map(|g| g.is_some());
                if let Err(e) = recorded.and_then(|held| match held {
                    true => Ok(()),
                    false => placement.select(0),
                }) {
                    tracing::error!(collection = %c.name, collection_id = %c.id, shard = s.shard_id, error = %e, "this Node's store of keyspaces is lost, and the selection record of its Replica here is not written: it may open empty");
                    written = false;
                }
            }
        }
        written
    }

    /// Removes this Node's state of its Replica of Shard `identity` of `c`, closed: its
    /// keyspaces, every generation's, then its Shard directory, then its selection record, last,
    /// so a removal cut short is met again (`groups::lost_state`), and a Replica opens there
    /// empty.
    fn remove_state(&self, c: &Collection, identity: ShardIdentity) -> Result<(), String> {
        let placement = self.placement(c.id, identity.shard_id, identity);
        let fs = &*self.fs;
        let removed = self.engine.retire_shard_keyspaces(identity);
        removed.map_err(|e| format!("removing its keyspaces: {e}"))?;
        let dir = placement
            .root
            .parent()
            .expect("a Shard directory in its Collection's");
        let removed = remove_tree(fs, &placement.root).and_then(|()| match dir.exists() {
            true => fs.sync_dir(dir),
            false => Ok(()),
        });
        removed.map_err(|e| format!("deleting its files: {e}"))?;
        let cleared = self.engine.unretire_shard(identity);
        cleared.map_err(|e| format!("clearing its retired keyspaces: {e}"))?;
        let record = &placement.record;
        let removed = match record.exists() {
            true => (fs.remove(record))
                .and_then(|()| fs.sync_dir(record.parent().expect("a record in a directory"))),
            false => Ok(()),
        };
        removed.map_err(|e| format!("deleting its selection record: {e}"))
    }

    /// Removes the files of `c` here, its field dictionary's local copy and its Replicas'
    /// selection records, once none of its Shards is placed here, holds state here, or has this
    /// Node replace one of its Data Replicas: another Shard's Replica no longer placed here may
    /// wait for its own group to confirm its reclaim.
    fn remove_collection_if_unplaced(&self, c: &Collection) {
        let here = self.node_id();
        let held = (c.shards.iter().enumerate()).any(|(at, s)| {
            let identity = c.identity(at);
            let placement = self.placement(c.id, s.shard_id, identity);
            s.placement.contains(&here)
                || replacing(s, here)
                || self.holds_state(c.id, identity, &placement)
        });
        if held {
            return;
        }
        let data = &self.server.data_dir;
        for dir in [data.join("collections"), data.join("replicas")] {
            let removed = remove_tree(&*self.fs, &dir.join(c.id.to_string()));
            if let Err(e) = removed.and_then(|()| self.fs.sync_dir(&dir)) {
                tracing::warn!(collection = %c.name, collection_id = %c.id, error = %e, "the files of a Collection no longer placed here are not removed");
            }
        }
    }
}

/// Whether the state of a Replica whose Replication WAL holds `held` may be removed on the word of
/// a Catalog that names Shard incarnation `under`. Not, and why, where it is of a later one, which
/// that Catalog does not know, nor while its Replication WAL does not read for its disk. `false`
/// where the Catalog has the Replica's group start from nothing here (`empties`) and it is of that
/// very Shard incarnation: the group started already, and no other Replica may hold what it does.
/// Its vote tells, durable before the first entry it writes.
fn removable(
    held: std::io::Result<Option<u64>>,
    under: u64,
    empties: bool,
) -> Result<bool, String> {
    match held {
        Ok(Some(held)) if held == under && empties => Ok(false),
        Ok(Some(held)) if held > under => Err(format!(
            "its Replica here holds Shard incarnation {held}, later than its Catalog's {under}"
        )),
        Err(e) if !thoth_replication::state_lost(&e) => {
            Err(format!("reading its Replication WAL: {e}"))
        }
        _ => Ok(true),
    }
}

/// The ids of the Replicas Shard `s`'s group keeps once this Node's, on `here`, is out: its Data
/// Replicas, the Node replacing one, and the Search-only Replicas the Catalog places on other
/// Nodes, none on this one. This Node's own id is never kept: a Node replacing a Data Replica
/// that holds state of the Shard reclaims it only once the Membership holds no Replica under its
/// id, so never a Data Replica's, which a recovery of the Catalog losing the change that placed it
/// leaves listed as replacing, unplaced; nor does a Data Replica lost here, listed as replacing
/// itself, before its group's Primary Replica took it out (`Change::DataReplicaLost`).
fn kept(s: &ShardRange, here: Uuid) -> BTreeSet<u128> {
    let replacing = s.replacements.values();
    let data = (s.data_replicas.iter().chain(replacing)).filter(|n| **n != here);
    let search_only = (s.search_only_replicas.iter()).filter(|(n, _)| **n != here);
    let search_only = search_only.map(|(_, r)| r.as_u128());
    data.map(Uuid::as_u128).chain(search_only).collect()
}

/// The Data Replicas of Shard `s` lost on their own Nodes (`Change::DataReplicaLost`), with Node
/// `here`'s, a Data Replica that lost its state too, where they are a majority of its Data
/// Replicas: its group commits nothing then, the rebuild under way included.
fn majority_lost(s: &ShardRange, here: Uuid) -> Option<BTreeSet<Uuid>> {
    if !s.data_replicas.contains(&here) {
        return None;
    }
    let rebuilt = (s.replacements.iter()).filter(|(x, y)| x == y && **x != here);
    let lost: BTreeSet<Uuid> = rebuilt.map(|(x, _)| *x).chain([here]).collect();
    (lost.len() > 1 && lost.len() * 2 >= s.data_replicas.len()).then_some(lost)
}

/// Whether Node `here` replaces a Data Replica of Shard `s` ([`ShardRange::replacements`]).
fn replacing(s: &ShardRange, here: Uuid) -> bool {
    s.replacements.values().any(|y| *y == here)
}

/// Whether the Data Replica of Shard `s` on Node `here` lost its state there and rejoins its
/// group ([`Change::DataReplicaLost`]).
fn rejoins(s: &ShardRange, here: Uuid) -> bool {
    s.replacements.get(&here) == Some(&here)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::coordinator::far;
    use std::path::Path;
    use std::sync::atomic::Ordering;
    use thoth_engine::fs::{FsError, FsFile, RealFs};

    /// thoth-ng-5eyq.26.7: a Node replacing a Data Replica never counts its own id as kept, so
    /// the state it reclaims is never a Data Replica's in the Membership under that id; another
    /// Node's reclaim keeps it, as its Replica joins the group.
    #[test]
    fn a_node_replacing_a_data_replica_keeps_no_replica_under_its_own_id() {
        let n = Uuid::from_u128;
        let s = ShardRange {
            shard_id: 1,
            hash_start: 0,
            hash_end: u64::MAX,
            placement: BTreeSet::from([n(1), n(2), n(3)]),
            primary_replica: None,
            primary_term: 0,
            in_sync: BTreeSet::new(),
            moving: None,
            reset: None,
            data_replicas: BTreeSet::from([n(1), n(2), n(3)]),
            search_only_replicas: BTreeMap::new(),
            replacements: BTreeMap::from([(n(3), n(4))]),
            indexed: BTreeMap::new(),
            reported_primary: None,
            shard_incarnation: 0,
            started_from: None,
        };
        assert_eq!(kept(&s, n(4)), BTreeSet::from([1, 2, 3]));
        assert_eq!(kept(&s, n(5)), BTreeSet::from([1, 2, 3, 4]));
        // thoth-ng-5eyq.26.8: a Data Replica lost on its Node, listed as replacing itself, is
        // not kept by its own Node's reclaim, so its state goes only once the Membership holds
        // it no more; another Node's keeps it.
        let lost = ShardRange {
            placement: BTreeSet::from([n(1), n(2)]),
            replacements: BTreeMap::from([(n(3), n(3))]),
            ..s
        };
        assert_eq!(kept(&lost, n(3)), BTreeSet::from([1, 2]));
        assert_eq!(kept(&lost, n(5)), BTreeSet::from([1, 2, 3]));
        assert!(rejoins(&lost, n(3)) && !rejoins(&lost, n(1)));
        // A second Data Replica of three lost while the first is rebuilt: a majority lost, told
        // with both; not of five, nor for a Node holding no Data Replica.
        let both = Some(BTreeSet::from([n(2), n(3)]));
        assert_eq!(majority_lost(&lost, n(2)), both);
        assert_eq!(majority_lost(&lost, n(4)), None);
        let s = ShardRange {
            replacements: BTreeMap::new(),
            ..lost.clone()
        };
        assert_eq!(majority_lost(&s, n(2)), None, "one lost alone");
        let five = ShardRange {
            data_replicas: (1..=5).map(n).collect(),
            ..lost
        };
        assert_eq!(majority_lost(&five, n(2)), None);
    }

    /// thoth-ng-5eyq.26.10: a state of a later Shard incarnation than the Catalog names is never
    /// removed on that Catalog's word, as one of before its group started anew; nor is one whose
    /// Replication WAL its disk does not give, which may say so. One damaged says nothing. One of
    /// the very Shard incarnation the Catalog names goes on its group's word, and never on the
    /// Catalog's alone, that its group is to start here from nothing: it started already.
    #[test]
    fn a_state_of_a_later_shard_incarnation_than_the_catalog_s_is_kept() {
        for empties in [false, true] {
            assert_eq!(removable(Ok(None), 0, empties), Ok(true));
            assert_eq!(removable(Ok(Some(0)), 1, empties), Ok(true));
            assert_eq!(removable(Ok(Some(1)), 1, empties), Ok(!empties));
            let later = removable(Ok(Some(2)), 1, empties).unwrap_err();
            assert!(later.contains("later than its Catalog's 1"), "{later}");
            let disk = std::io::Error::from_raw_os_error(5);
            assert!(removable(Err(disk), 1, empties).is_err());
        }
    }

    /// thoth-ng-5eyq.26.7: while a thread closes this Node's Replica of a Shard placed here, or
    /// removes its state, a reconcile opens none of it; that thread has it opened once done. A
    /// step that panics leaves it to the next reconcile, never kept from the opens for good.
    #[test]
    fn a_reconcile_opens_no_replica_of_a_shard_its_node_closes_and_one_after_a_close_that_panicked()
    {
        let dir = tempfile::tempdir().unwrap();
        let mut config = crate::config::Config::default();
        config.server.data_dir = dir.path().to_owned();
        for (file, name) in [
            (&mut config.server.management_key_file, "management.keys"),
            (&mut config.server.document_key_file, "document.keys"),
        ] {
            *file = dir.path().join(name);
            std::fs::write(&*file, "").unwrap();
        }
        config.validate().unwrap();
        let fs = Arc::new(thoth_engine::fs::RealFs);
        let c = Arc::new(Coordinator::open(fs, &config).unwrap());
        let decl = serde_json::json!({ "name": "notes", "fields": { "title": {} } });
        let notes = c.create("default", serde_json::from_value(decl).unwrap(), far());
        let notes = notes.unwrap();
        let identity = notes.identity(0);
        let open = || {
            let hosts = lock(&c.hosts);
            let shards = hosts.get(&notes.id).map(|h| h.shards.clone());
            (shards.unwrap_or_default().iter()).any(|s| s.identity == identity)
        };
        let reconcile = || {
            let _change = lock(&c.changes);
            c.reconcile(&notes);
        };
        assert!(open());
        c.closing(identity, || {
            assert!(c.take_out(identity));
            reconcile();
            assert!(!open(), "opened while its Node closes it");
        });
        assert!(open(), "not opened once closed");
        let panicked = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            c.closing(identity, || {
                c.take_out(identity);
                panic!("a close that panics");
            })
        }));
        assert!(panicked.is_err());
        assert!(!open());
        reconcile();
        assert!(
            open(),
            "kept from the reconcile's opens after a close that panicked"
        );
    }

    /// Files on the disk, but that opening one under a directory of the name held waits.
    #[derive(Default)]
    struct HeldDir {
        held: Mutex<Option<&'static str>>,
        waited: std::sync::atomic::AtomicBool,
    }

    impl HeldDir {
        fn wait(&self, path: &Path) {
            let held = |name| path.components().any(|c| c.as_os_str() == name);
            while lock(&self.held).is_some_and(held) {
                self.waited.store(true, Ordering::SeqCst);
                std::thread::sleep(Duration::from_millis(5));
            }
        }
    }

    impl Fs for HeldDir {
        fn create(&self, path: &Path) -> Result<Box<dyn FsFile>, FsError> {
            self.wait(path);
            RealFs.create(path)
        }
        fn open(&self, path: &Path) -> Result<Box<dyn FsFile>, FsError> {
            self.wait(path);
            RealFs.open(path)
        }
        fn open_append(&self, path: &Path) -> Result<Box<dyn FsFile>, FsError> {
            self.wait(path);
            RealFs.open_append(path)
        }
        fn rename(&self, from: &Path, to: &Path) -> Result<(), FsError> {
            RealFs.rename(from, to)
        }
        fn remove(&self, path: &Path) -> Result<(), FsError> {
            RealFs.remove(path)
        }
        fn list(&self, dir: &Path) -> Result<Vec<String>, FsError> {
            RealFs.list(dir)
        }
        fn create_dir_all(&self, path: &Path) -> Result<(), FsError> {
            RealFs.create_dir_all(path)
        }
        fn sync_dir(&self, dir: &Path) -> Result<(), FsError> {
            RealFs.sync_dir(dir)
        }
    }

    /// thoth-ng-5eyq.98: two Replicas of one Collection reopened at once, as a drain promotes two
    /// Search-only Replicas of one Node in place. The reconcile that reopens the second, waiting
    /// on its disk, began from the host that held the first too; the first, taken out meanwhile,
    /// closes and reopens all the same. Fails with it taken out while that reconcile runs, which
    /// then puts it back: its close waits for good.
    #[test]
    fn a_replica_reopened_while_a_reconcile_reopens_another_of_its_collection_is_not_put_back() {
        let dir = tempfile::tempdir().unwrap();
        let mut config = crate::config::Config::default();
        config.server.data_dir = dir.path().to_owned();
        for (file, name) in [
            (&mut config.server.management_key_file, "management.keys"),
            (&mut config.server.document_key_file, "document.keys"),
        ] {
            *file = dir.path().join(name);
            std::fs::write(&*file, "").unwrap();
        }
        config.validate().unwrap();
        let fs = Arc::new(HeldDir::default());
        let c = Arc::new(Coordinator::open(Arc::clone(&fs) as Arc<dyn Fs>, &config).unwrap());
        let decl = serde_json::json!({ "name": "notes", "shards": 2, "fields": { "title": {} } });
        let notes = c.create("default", serde_json::from_value(decl).unwrap(), far());
        let notes = notes.unwrap();
        let hosted = || {
            let mut shards: Vec<u32> = (c.replicas(notes.id).iter())
                .map(|s| s.identity.shard_id)
                .collect();
            shards.sort();
            shards
        };
        // As `Coordinator::reopen` does.
        let reopen = |at| {
            let (c, identity) = (Arc::clone(&c), notes.identity(at));
            std::thread::spawn(move || {
                c.closing(identity, || c.take_out(identity));
            })
        };
        let within = |secs, done: &dyn Fn() -> bool| {
            let began = Instant::now();
            while !done() && began.elapsed() < Duration::from_secs(secs) {
                std::thread::sleep(Duration::from_millis(5));
            }
            done()
        };
        assert_eq!(hosted(), [1, 2]);
        *lock(&fs.held) = Some("shard-2");
        let second = reopen(1);
        assert!(within(30, &|| fs.waited.load(Ordering::SeqCst)));
        let first = reopen(0);
        // Taken out now, unless that waits for the reconcile.
        within(1, &|| hosted().is_empty());
        *lock(&fs.held) = None;
        let ended = within(30, &|| first.is_finished() && second.is_finished());
        let left = hosted();
        // Ends a close that waits.
        c.stop(Stop::Terminated);
        assert!(ended, "a close waits, hosted: {left:?}");
        assert_eq!(left, [1, 2]);
    }
}

//! The Search-only Replicas of this Node (replication design section 9; thoth-ng-5eyq.10): each
//! opens as the reconcile opens any Replica of a replicated Shard, under its Replica incarnation,
//! and its group's Primary Replica adds it (`groups::keep_membership`). What waits here waits on
//! a thread of its own, never on the reconcile or under `changes`: the look at their files, the
//! rebuild of one whose state is lost, which waits on the Catalog's majority, and the reclaim of
//! one the Catalog no longer places, which waits for its group's committed Membership to no
//! longer hold it (INVARIANTS.md RS8). A step that fails is tried again on the same thread, each
//! time after a longer wait ([`Backoff`]).
use super::dropping::remove_tree;
use super::*;
use crate::catalog::ShardRange;
use crate::groups::Backoff;
use std::sync::mpsc::sync_channel;
use std::sync::Weak;

/// What a Node does for one of its Replicas of a replicated Shard ([`Coordinator::search_only`]).
#[derive(Clone, Copy)]
enum Task {
    /// Rebuilds a Search-only Replica placed here that lost its state.
    Rebuild,
    /// Reclaims the state of a Replica the Catalog no longer places here.
    Reclaim,
    /// Reports that this Node, replacing a Data Replica, holds no state of the Shard.
    Empty,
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

impl Coordinator {
    /// From the reconcile, under `changes`: wakes the thread that looks at this Node's
    /// Search-only Replicas ([`Self::look_at_search_only`]), started at the first call. Waits on
    /// nothing: a look reads disks.
    pub(super) fn search_only_upkeep(self: &Arc<Self>) {
        let mut wake = lock(&self.search_only_wake);
        let wake = wake.get_or_insert_with(|| {
            let (wake, woken) = sync_channel(1);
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

    /// One look: starts, on a thread of its own, the rebuild of each Search-only Replica placed
    /// here that lost its state ([`Self::rebuild`]), the reclaim of each Replica of an active
    /// replicated Shard no longer placed here whose state remains ([`Self::reclaim`]): a
    /// Search-only Replica removed as its Node drains, or as this Node replaces a Data Replica
    /// of its Shard; and the report of each Shard this Node replaces a Data Replica of, not placed
    /// here yet, of which it holds no state ([`Self::empty`]). One task at a time per Shard,
    /// claimed in `search_only`.
    fn look_at_search_only(self: &Arc<Self>) {
        let (catalog, here) = (self.catalog.snapshot(), self.node_id());
        let active = (catalog.collections.iter()).filter(|c| c.state == CollectionState::Active);
        for c in active {
            for (at, s) in (c.shards.iter().enumerate()).filter(|(_, s)| s.replicated()) {
                let identity = c.identity(at);
                let placement = self.placement(c.id, s.shard_id, identity);
                let task = match s.placement.contains(&here) {
                    true if s.search_only_replicas.contains_key(&here)
                        && crate::groups::lost_state(&*self.fs, &placement) =>
                    {
                        Task::Rebuild
                    }
                    false if self.holds_state(c.id, identity, &placement) => Task::Reclaim,
                    false if replacing(s, here) => Task::Empty,
                    _ => continue,
                };
                if !lock(&self.search_only).insert(identity) {
                    continue;
                }
                let claim = Claim(Arc::downgrade(self), identity);
                let run = move || {
                    match task {
                        Task::Rebuild => Self::rebuild(&claim.0, identity),
                        Task::Reclaim => Self::reclaim(&claim.0, identity),
                        Task::Empty => Self::empty(&claim.0, identity),
                    }
                    drop(claim);
                };
                let thread = std::thread::Builder::new().name("thoth-search-only".into());
                thread
                    .spawn(run)
                    .expect("a thread for a Search-only Replica");
            }
        }
    }

    /// Whether this Node holds anything of its Replica of Shard `identity` of Collection `id`,
    /// kept at `placement`: its host, its Shard directory or its selection record.
    fn holds_state(&self, id: Uuid, identity: ShardIdentity, placement: &Placement) -> bool {
        let hosted = lock(&self.hosts).get(&id).cloned();
        (hosted.iter().flat_map(|h| &h.shards)).any(|s| s.identity == identity)
            || placement.root.exists()
            || placement.record.exists()
    }

    /// Rebuilds this Node's Search-only Replica of Shard `identity`, whose state is lost: has the
    /// Catalog place it anew under a new Replica incarnation ([`Change::SearchOnlyLost`]), then
    /// removes what is left of its state, then opens it empty under the new one, which its
    /// Primary Replica adds and sends a Shard snapshot and the Replication WAL. The commit comes
    /// first: a cut after the removal finds no Replica to open under the incarnation lost, which
    /// its group holds entries for. One whose Shard is no longer placed here is left.
    fn rebuild(this: &Weak<Self>, identity: ShardIdentity) {
        let mut backoff = Backoff::default();
        loop {
            let Some(this) = this.upgrade().filter(|t| t.stopping().is_none()) else {
                return;
            };
            let (catalog, here) = (this.catalog.snapshot(), this.node_id());
            let Some((c, at)) = locate(&catalog, identity) else {
                return;
            };
            let Some(&replica) = c.shards[at].search_only_replicas.get(&here) else {
                return;
            };
            let shard = identity.shard_id;
            let change = Change::SearchOnlyLost {
                id: c.id,
                shard,
                node: here,
                replica,
            };
            // Applying it refuses it too below the level; asked again until it is raised.
            let committed = (catalog.refuses_below_level(Level::REPLICATION, REPLICATED))
                .map_or_else(
                    || this.catalog.commit(change),
                    |why| Err(CatalogError::Refused(why)),
                );
            match committed {
                Ok(_) => {
                    tracing::warn!(collection = %c.name, collection_id = %c.id, shard, %replica, "a Search-only Replica here lost its state: it is rebuilt under a new Replica incarnation");
                    break;
                }
                Err(e) => {
                    if backoff.failed() {
                        tracing::warn!(collection = %c.name, collection_id = %c.id, shard, error = %e, "a Search-only Replica here lost its state, and its rebuild is not recorded yet");
                    }
                }
            }
            drop(this);
            std::thread::sleep(backoff.wait());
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
                return;
            }
            match this.remove_state(c, identity) {
                Ok(()) => {
                    // Opens it under the incarnation the Catalog now places: a Replica opening
                    // waits on no group ([`Groups::start`]).
                    let _change = lock(&this.changes);
                    let catalog = this.catalog.snapshot();
                    if let Some((c, _)) = locate(&catalog, identity) {
                        this.reconcile(c);
                    }
                    return;
                }
                Err(cause) => {
                    if backoff.failed() {
                        tracing::error!(collection = %c.name, collection_id = %c.id, shard = identity.shard_id, cause, "what a Search-only Replica here left of its lost state is not removed yet");
                    }
                }
            }
            drop(this);
            std::thread::sleep(backoff.wait());
        }
    }

    /// Reclaims this Node's state of its Replica of Shard `identity`, which the Catalog no longer
    /// places here: a Search-only Replica its Primary Replica took out of its group as its Node
    /// drained ([`Change::SearchOnlyRemoved`]) or as this Node replaces a Data Replica of the
    /// Shard ([`Change::ReplaceDataReplica`]), or a Data Replica replaced
    /// ([`Change::DataReplicaReplaced`]). Stops it first, which fences it: no message for it
    /// finds it here. Then removes its state only once a Primary Replica confirms that its
    /// group's committed Membership holds none but the Data Replicas, the Nodes replacing them
    /// and the Search-only Replicas the Catalog places on other Nodes (replication design section
    /// 9, "A copy removed while cut off"), asking again until one does; then, replacing a Data
    /// Replica, reports it holds no state of the Shard ([`Self::empty`]). One whose Shard is
    /// placed here again, or whose Collection is dropped, which its drop removes, is left.
    fn reclaim(this: &Weak<Self>, identity: ShardIdentity) {
        if let Some(this) = this.upgrade() {
            let mut hosts = lock(&this.hosts);
            let id = Uuid::from_u128(identity.collection_id);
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
            this.groups.stop(identity);
            for shard in leaving {
                // Fails only as the Server stops, which ends this task too.
                if let Err(cause) = this.close_shard(shard) {
                    tracing::warn!(shard = %identity.label(), cause, "a Replica no longer placed here did not close");
                    return;
                }
            }
        }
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
            if s.placement.contains(&here) {
                return;
            }
            let out =
                match this
                    .groups
                    .out_of_membership(identity, &s.data_replicas, &kept(s, here))
                {
                    Ok(()) => this.remove_state(c, identity).map(|()| true),
                    Err(why) => Err(why),
                };
            match out {
                Ok(_) => {
                    this.remove_collection_if_unplaced(c);
                    tracing::info!(collection = %c.name, collection_id = %c.id, shard = s.shard_id, "the state of a Replica no longer placed here, out of its group's committed Membership, is reclaimed");
                    let weak = Arc::downgrade(&this);
                    drop(this);
                    return Self::empty(&weak, identity);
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

    /// Reports that this Node, which replaces a Data Replica of Shard `identity`, holds no state
    /// of it, once it holds none ([`Change::ReplacementEmpty`]): it joins the Placement, and the
    /// reconcile of that change opens its Replica empty, under this Node's id. Never while it holds
    /// some, which the reclaim removes first ([`Self::reclaim`]): so a Replica it opens as one
    /// replacing a Data Replica never opens over another's state, a restart in between included,
    /// which opens nothing for a Shard not placed here. Asked again, after a longer wait each
    /// time, until it commits; left once the Shard is placed here, or this Node replaces no Data
    /// Replica of it.
    fn empty(this: &Weak<Self>, identity: ShardIdentity) {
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
            let placement = this.placement(c.id, s.shard_id, identity);
            if s.placement.contains(&here)
                || !replacing(s, here)
                || this.holds_state(c.id, identity, &placement)
            {
                return;
            }
            let change = Change::ReplacementEmpty {
                id: c.id,
                shard: s.shard_id,
                node: here,
            };
            // Applying it refuses it too below the level; asked again until it is raised.
            let committed = (catalog.refuses_below_level(Level::REPLICATION, REPLICATED))
                .map_or_else(
                    || this.catalog.commit(change),
                    |why| Err(CatalogError::Refused(why)),
                );
            match committed {
                Ok(_) => {
                    tracing::info!(collection = %c.name, collection_id = %c.id, shard = s.shard_id, "this Node, replacing a Data Replica, holds no state of its Shard: it opens its Replica empty");
                    return;
                }
                Err(e) => {
                    if backoff.failed() {
                        tracing::warn!(collection = %c.name, collection_id = %c.id, shard = s.shard_id, error = %e, "this Node, replacing a Data Replica, holds no state of its Shard, which the Catalog does not record yet");
                    }
                }
            }
            drop(this);
            std::thread::sleep(backoff.wait());
        }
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

/// The ids of the Replicas Shard `s`'s group keeps once this Node's, on `here`, is out: its Data
/// Replicas, the Node replacing one but this one, and the Search-only Replicas the Catalog
/// places on other Nodes. This Node's own id is never kept: a Node replacing a Data Replica that
/// holds state of the Shard reclaims it only once the Membership holds no Replica under its id,
/// so never a Data Replica's, which a recovery of the Catalog losing the change that placed it
/// leaves listed as replacing, unplaced.
fn kept(s: &ShardRange, here: Uuid) -> BTreeSet<u128> {
    let replacing = s.replacements.values().filter(|y| **y != here);
    let data = s.data_replicas.iter().chain(replacing);
    let search_only = (s.search_only_replicas.iter()).filter(|(n, _)| **n != here);
    let search_only = search_only.map(|(_, r)| r.as_u128());
    data.map(Uuid::as_u128).chain(search_only).collect()
}

/// Whether Node `here` replaces a Data Replica of Shard `s` ([`ShardRange::replacements`]).
fn replacing(s: &ShardRange, here: Uuid) -> bool {
    s.replacements.values().any(|y| *y == here)
}

#[cfg(test)]
mod tests {
    use super::*;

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
        };
        assert_eq!(kept(&s, n(4)), BTreeSet::from([1, 2, 3]));
        assert_eq!(kept(&s, n(5)), BTreeSet::from([1, 2, 3, 4]));
    }
}

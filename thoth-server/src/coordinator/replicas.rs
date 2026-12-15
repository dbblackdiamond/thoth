//! Secondary Replicas and the In-sync set (clustering design section 9, `thoth-ng-6xc9.2`,
//! `thoth-ng-6xc9.3`). A Collection created with `replicas` above 1 has as many Replicas of each
//! Shard, each on a Node of its own: its Primary Replica, and Secondary Replicas. Each Node's
//! reconcile opens those placed on it as Secondary Replicas, under the Catalog's Primary term
//! and the outside commit (`moves.rs`), and the Primary Replica's Node holds a retention pin for
//! each (`catalog::replica_holder`).
//!
//! Each Secondary Replica pulls: a thread on its Node asks the Primary Replica's Node for its
//! Canonical log past the Seq it holds durably ([`ShardRequest::ShipReplica`]), as a Move's
//! destination does (`catch_up.rs`), and appends the frames as they are, at the Seqs they carry
//! (CL10), under the Primary term the answer carries: one below its own is refused, appending
//! nothing (CL5). Its durable Seq is its cursor, so a restart resumes where it stands; but past
//! its committed Seq its log may part from a new Primary Replica's, so after a restart or a new
//! Primary term it asks from there, keeps what the answers show the two hold alike, and cuts its
//! log back where they part (`Coordinator::ship_once`, `thoth-ng-6xc9.8`). The Primary Replica
//! holds an ask that finds nothing to ship and nothing new committed to tell for up to
//! [`LONG_POLL`], so a Batch ships as soon as it is durable (`thoth-ng-6xc9.33`).
//!
//! Each ask tells the Primary Replica the Seq through which the Secondary Replica holds its log
//! durably, as far as an answer under its Primary term showed the two alike: its pin
//! follows it there (CL9), and, for a Replica of its In-sync set, its committed Seq follows the
//! lowest durable Seq of the set (CL2). The answer carries the committed Seq, which the
//! Secondary Replica commits through as far as it holds the log, so it learns it without
//! waiting for the next write. A Secondary Replica that holds the log the last answer shipped
//! it whole, and serves every active definition and Codebook version, is admitted to the
//! In-sync set ([`Change::InSync`]): its Primary Replica goes under the outside commit first,
//! so the committed Seq waits on it from then on, and proposes the change once it holds the
//! log to that committed Seq.
//!
//! A member that lacks a Seq durable on its Primary Replica for longer than
//! `server.replica_lag_timeout`, silent or stuck, is removed from the set
//! ([`Change::RemoveFromInSync`], `thoth-ng-6xc9.5`): the Primary Replica proposes it under its
//! own Primary term, and acknowledges without it only once the change is applied on its Node
//! (CL3). One being admitted is admitted no longer, which needs no change (`thoth-ng-6xc9.34`),
//! once its admission cannot be in the Catalog (`thoth-ng-6xc9.125`); a Primary Replica reopened
//! under the outside commit counts so each Secondary Replica outside the set, as its admission
//! may have been proposed before the restart (`thoth-ng-6xc9.128`).
//! Either way it catches up again, and is admitted again as any other. Below `min_in_sync`
//! nothing commits, so no write is acknowledged on fewer Replicas than the Collection asks.
//!
//! [`ShardRequest::ShipReplica`]: crate::shard_service::ShardRequest::ShipReplica
use super::catch_up::{records, PART_BYTES};
use super::hand_over::cannot_lead;
use super::moves::{block_on, Aside};
use super::route::{current_window, locate};
use super::{holds_primary, lock, ApiError, Coordinator};
use super::{IN_SYNC_CHANGES, REPLICA_LAG_SECONDS, REPLICA_LAG_SEQS};
use super::{REPLICA_PIN_AGE, REPLICA_PIN_HELD_BACK};
use crate::catalog::{
    replica_holder, Catalog, CatalogError, Change, Collection, CollectionState, Level, ShardRange,
};
use crate::file_copy::CALL_WAIT;
use crate::host::ShardHost;
use crate::shard_ops::append_error;
use std::collections::{BTreeSet, HashMap, HashSet, VecDeque};
use std::sync::{Arc, Weak};
use std::time::{Duration, Instant};
use thoth_engine::log::{LogError, ShardIdentity};
use thoth_engine::manifest::{ReplicaRole, ReplicaState};
use thoth_format::RecordBody;
use uuid::Uuid;

/// The wait after an ask that failed, or was not made, doubled after each up to
/// [`LONGEST_WAIT`].
const FIRST_WAIT: Duration = Duration::from_millis(20);
const LONGEST_WAIT: Duration = Duration::from_secs(1);

/// How long a Primary Replica holds an ask with nothing to ship and nothing new committed.
const LONG_POLL: Duration = Duration::from_millis(500);

/// What the Secondary Replicas of a Primary Replica here last told it.
#[derive(Default)]
pub(super) struct Followers {
    /// By Node, the Seq its Secondary Replica holds durably, as its last ask said.
    held: HashMap<Uuid, u64>,
    /// By Node, this Replica's durable Seq when its last answer to it shipped the log through
    /// it, whole: one holding that much keeps up.
    whole_to: HashMap<Uuid, u64>,
    /// The Nodes whose Secondary Replica is being admitted to the In-sync set: the committed
    /// Seq waits on them already.
    admitting: BTreeSet<Uuid>,
    /// By Node, the Collection version its [`Change::InSync`] named, whose outcome is not known:
    /// the Leader may have committed it, so it is admitted still while this Node's Catalog holds
    /// the Collection at that version, the only one it applies at ([`Followers::let_go`]). At
    /// this Node's start, the version its Catalog held, for each that may have had one
    /// ([`Coordinator::reopened`]).
    proposed: HashMap<Uuid, u64>,
    /// By Node, a Seq durable here that its Secondary Replica lacked when this Replica last
    /// looked, and since when it has seen it lacking it ([`Followers::lag`]).
    behind: HashMap<Uuid, (u64, Instant)>,
    /// The Primary term and the other members of the In-sync set as this Replica's commit last
    /// read them ([`Followers::waits_on_left`]).
    members: (u64, BTreeSet<Uuid>),
    /// By Node, a member that left the set lately, which the commit still waits on.
    left: HashMap<Uuid, Left>,
    /// By Node, when this Replica last took an ask of its Secondary Replica, in ms of this Node's
    /// monotonic clock.
    asked: HashMap<Uuid, u64>,
    /// By Node, stopping, that said its Replica left the In-sync set it was in under the first
    /// Primary term, the Shard at the second since, and serves the Shard no more
    /// ([`ShardRequest::Left`]); until it asks again, as it does once back.
    ///
    /// [`ShardRequest::Left`]: crate::shard_service::ShardRequest::Left
    gone: HashMap<Uuid, (u64, u64)>,
    /// The Nodes whose Secondary Replica asked for a Seq this Replica's log no longer holds as
    /// frames (CL9), until one of its asks is shipped again: each is added again in place
    /// ([`Coordinator::add_again`]).
    unshippable: BTreeSet<Uuid>,
    /// The Nodes whose [`Change::AddReplicaAgain`] is being proposed, on a thread of its own.
    again: BTreeSet<Uuid>,
    /// The highest Seq a commit target let this Replica commit through
    /// ([`Coordinator::commit_target`]): that commit may still be on its way to the writer, so a
    /// Replica counted from now on is admitted only holding it (CL2, `thoth-ng-6xc9.173`).
    granted: u64,
}

/// A member of the In-sync set its Primary Replica saw leave it, in ms of that Node's monotonic
/// clock ([`Followers::waits_on_left`]).
#[derive(Clone, Copy, Debug, PartialEq)]
struct Left {
    /// When this Replica first saw it out of the set.
    at: u64,
    /// When this Replica first refused it an ask since, as placed in its Shard no more.
    told: Option<u64>,
}

impl Followers {
    /// Lets go of the Secondary Replica on Node `node` being admitted, its Collection at
    /// `version` in this Node's Catalog, if any: not while its [`Change::InSync`] of unknown
    /// outcome may still apply there, as the committed Catalog may list it in the set (CL2).
    /// Whether it was being admitted and is let go of.
    fn let_go(&mut self, node: Uuid, version: Option<u64>) -> bool {
        if version.is_some() && self.proposed.get(&node).copied() == version {
            return false;
        }
        self.proposed.remove(&node);
        self.admitting.remove(&node)
    }

    /// The members of the In-sync set of Shard `s`, whose Primary Replica is here on Node
    /// `here`, that left it lately and that its commit still waits on, at `now`, `window` the
    /// time a Catalog stays current ([`route::current_window`]) and `timeout`
    /// `server.replica_lag_timeout`, all in ms of this Node's monotonic clock (CL13). A Replica
    /// that left the set may not know it yet and serve searches on: its Node's Catalog, which
    /// still lists it, while current, until `window` past this Replica's apply of the change,
    /// as its Node hears of it from the same Leader; or being in touch with this Replica. Placed
    /// still, removed for its lag (CL3), it lost touch before its removal; taken out of the
    /// Shard, its asks answered until the change, it is in touch until `timeout` past the last
    /// ask this Replica took, or until it hears this Replica refuse one (`Coordinator::ship_once`),
    /// given `window` to hear it. A member is seen to leave only between two reads under one
    /// Primary term: a change of Primary Replica takes the old one out under the next, and the
    /// Replica named bounds the searches the deposed one serves by its own wait
    /// (`Coordinator::hold_move`, RT2), as a Move's destination bounds its fenced source's
    /// (`ShardHost::writes_from`). One whose Node said it left under this Primary term as it
    /// stopped, its removal applied there, serves no more: no wait (`thoth-ng-6xc9.90`).
    ///
    /// [`route::current_window`]: super::route::current_window
    fn waits_on_left(
        &mut self,
        s: &ShardRange,
        here: Uuid,
        now: u64,
        (window, timeout): (u64, u64),
    ) -> BTreeSet<Uuid> {
        let members: BTreeSet<Uuid> = (s.in_sync.iter())
            .filter(|n| **n != here)
            .copied()
            .collect();
        if self.members.0 == s.primary_term {
            for n in self.members.1.difference(&members) {
                self.left.entry(*n).or_insert(Left {
                    at: now,
                    told: None,
                });
            }
        }
        let gone = (s.primary_term, s.primary_term);
        self.left.retain(|n, l| {
            let in_touch = match s.secondary_replicas().any(|m| m == *n) {
                true => 0,
                false => {
                    let asked = self.asked.get(n).map_or(0, |a| a + timeout);
                    l.told.map_or(asked, |told| asked.min(told + window))
                }
            };
            let serves = self.gone.get(n) != Some(&gone);
            serves && !members.contains(n) && now < (l.at + window).max(in_touch)
        });
        self.members = (s.primary_term, members);
        self.left.keys().copied().collect()
    }

    /// How far the Secondary Replica on Node `node` is behind its Primary Replica here, durable
    /// through `durable` and committed through `committed`, at `now`: the Seqs it lacks, and how
    /// long it has lacked one, to within a look. One that has not asked since this Node started
    /// is taken to hold the committed Seq.
    fn lag(
        &mut self,
        node: Uuid,
        (durable, committed): (u64, u64),
        now: Instant,
    ) -> (u64, Duration) {
        let held = self.held.get(&node).copied().unwrap_or(committed);
        if held >= durable {
            self.behind.remove(&node);
            return (0, Duration::ZERO);
        }
        let since = match self.behind.get(&node) {
            Some(&(seq, since)) if held < seq => since,
            // It holds what it lacked: from now on, what it lacks now.
            _ => {
                self.behind.insert(node, (durable, now));
                now
            }
        };
        (durable - held, now - since)
    }
}

/// The Shard of Collection `id` at `shard` whose Secondary Replica the Catalog places on Node
/// `node`: its Collection and place there.
fn secondary_of(
    catalog: &Catalog,
    (id, shard): (Uuid, u32),
    node: Uuid,
) -> Option<(&Collection, usize)> {
    let c =
        (catalog.collections.iter()).find(|c| c.id == id && c.state == CollectionState::Active)?;
    let at = c.shards.iter().position(|s| s.shard_id == shard)?;
    (c.shards[at].secondary_replicas().any(|n| n == node)).then_some((c, at))
}

impl Coordinator {
    /// The Primary Replica's answer to its Secondary Replica on Node `node`, which holds the log
    /// through `held` durably and committed through `committed`, and serves the Collection as
    /// at version `serves`, if it does, under Primary term `primary_term`, both `asker`
    /// ([`ShardRequest::ShipReplica`]): its log from Seq `from`, whole Batches up to about a
    /// part's bytes, as its log stores them (`Shard::ship_frames`), its committed Seq, and its
    /// Primary term. The ask is heard first ([`Self::heard_from`]), committing what it allows;
    /// then, with nothing to ship and the committed Seq not past `committed`, held until one
    /// changes, for up to [`LONG_POLL`]. Refused naming this Node's Catalog version unless that
    /// Catalog names the Replica here the Primary Replica and `node` a Secondary Replica, and
    /// the ask is under the Replica's Primary term. Neither the Replica nor the Coordinator is
    /// held across the wait: a reconcile closing the Replica, or a Node stopping, would wait on
    /// it.
    ///
    /// [`ShardRequest::ShipReplica`]: crate::shard_service::ShardRequest::ShipReplica
    pub(super) async fn answer_replica(
        self: Arc<Self>,
        identity: ShardIdentity,
        node: Uuid,
        (from, held, committed): (u64, u64, u64),
        asker: (Option<u64>, u64),
    ) -> Result<(Vec<u8>, u64, u64), ApiError> {
        let internal = |e: tokio::task::JoinError| ApiError::Internal(e.to_string());
        let this = Arc::clone(&self);
        let heard =
            tokio::task::spawn_blocking(move || this.heard_from(identity, node, held, asker));
        let (host, through) = heard.await.map_err(internal)??;
        if let Some(through) = through.filter(|t| *t > host.shard.committed_seq()) {
            host.shard
                .commit_through(through)
                .await
                .map_err(append_error)?;
        }
        let mut seqs = host.shard.watch_seqs();
        let this = Arc::downgrade(&self);
        drop((host, self));
        let news = |&(durable, now): &(u64, u64)| durable >= from || now > committed;
        let _ = tokio::time::timeout(LONG_POLL, seqs.wait_for(news)).await;
        let this = this.upgrade().ok_or(ApiError::ShardUnavailable)?;
        let shipped = tokio::task::spawn_blocking(move || this.ship_replica(identity, node, from));
        shipped.await.map_err(internal)?
    }

    /// Hears the ask of the Secondary Replica on Node `node` of Shard `identity`, which holds the
    /// log through `held` durably and serves its Collection as at version `serves`, under
    /// `primary_term`: its pin follows it, off the ask's path ([`Self::follow_pin`]); it is
    /// admitted to the In-sync set if it may be ([`Self::admit`]), or no longer if it may not.
    /// Returns the Primary Replica and the Seq it may commit through, if any
    /// ([`Self::commit_target`]). Refused, counting for nothing, under another Primary term than
    /// the Replica's here: `held` was seen alike with another log than this one, as by a
    /// Secondary Replica still following this Replica under a Primary term it held before it was
    /// deposed and named again (CL5). Blocking.
    fn heard_from(
        self: &Arc<Self>,
        identity: ShardIdentity,
        node: Uuid,
        held: u64,
        (serves, primary_term): (Option<u64>, u64),
    ) -> Result<(Arc<ShardHost>, Option<u64>), ApiError> {
        let catalog = self.catalog.snapshot();
        let misrouted = || ApiError::Misrouted(catalog.version);
        let (c, at) = locate(&catalog, identity).ok_or_else(misrouted)?;
        let s = &c.shards[at];
        if !holds_primary(s, self.node_id()) || !s.secondary_replicas().any(|n| n == node) {
            // A member taken out of the Shard is told so: it is out of touch from then on.
            let now = self.clock.monotonic_ms();
            let mut followers = lock(&self.followers);
            if let Some(l) = followers
                .get_mut(&identity)
                .and_then(|f| f.left.get_mut(&node))
            {
                l.told.get_or_insert(now);
            }
            return Err(misrouted());
        }
        let host = self.service.shard(identity)?;
        let replica = host.shard.replica();
        // Its reconcile has not made it the Primary Replica yet.
        if replica.role != ReplicaRole::PrimaryReplica {
            return Err(ApiError::ShardUnavailable);
        }
        // The asker follows its Catalog first.
        if replica.primary_term != primary_term {
            return Err(misrouted());
        }
        let holder = replica_holder(node);
        // Taken by the reconcile here once the Catalog names the Secondary Replica.
        if (host.shard.retention_pins().iter()).any(|p| p.holder == holder) {
            self.follow_pin((identity, &host.shard), holder, held);
        }
        let (may, admitting) = {
            let mut followers = lock(&self.followers);
            let f = followers.entry(identity).or_default();
            f.held.insert(node, held);
            f.asked.insert(node, self.clock.monotonic_ms());
            // Back, it may serve again once in the set: its word of leaving holds no more.
            f.gone.remove(&node);
            let keeps_up = f.admitting.contains(&node)
                || f.whole_to.get(&node).is_some_and(|whole| held >= *whole);
            let may = !s.in_sync.contains(&node) && keeps_up && serves == Some(c.version);
            (may, f.admitting.contains(&node))
        };
        if may && catalog.at_least(Level(0, 0, 4)) {
            self.admit(&host, (c, at), node, held)?;
        } else if admitting {
            // It no longer serves the Collection as named: the committed Seq waits on it no more,
            // unless its admission may yet apply, as when its Node applied it and this one not.
            let _changes = lock(&self.changes);
            lock(&self.followers)
                .entry(identity)
                .or_default()
                .let_go(node, Some(c.version));
            self.set_commit_mode(identity);
        }
        let catalog = self.catalog.snapshot();
        let durable = host.shard.durable_seq();
        let through = locate(&catalog, identity)
            .and_then(|(c, at)| self.commit_target(identity, (c, &c.shards[at]), durable));
        Ok((host, through))
    }

    /// Admits the Secondary Replica on Node `node` of Shard `at` of `c`, which holds the log
    /// through `held` and keeps up, to the In-sync set: the Primary Replica `host` goes under
    /// the outside commit first, so that its committed Seq waits on `node` from then on; once
    /// `node` holds the log to that committed Seq, and to any a commit target read before let
    /// through ([`Followers::granted`]), and `host` the lease it grants (CL12),
    /// [`Change::InSync`] is proposed. Refused, the Replica is admitted no longer; its outcome
    /// unknown, it is admitted still and proposed again at the next ask
    /// ([`Followers::let_go`]). Under `changes`. Blocking.
    fn admit(
        &self,
        host: &ShardHost,
        (c, at): (&Collection, usize),
        node: Uuid,
        held: u64,
    ) -> Result<(), ApiError> {
        let _changes = lock(&self.changes);
        let identity = c.identity(at);
        // `c` was read before the lock: a change since, as an add cancelled, may have had its
        // reconcile let go of the Replica already, which would then be admitted for good, the
        // commit waiting on it, gone (thoth-ng-6xc9.113). Its next ask reads the change.
        let now = self.catalog.snapshot();
        if locate(&now, identity).is_none_or(|(now, _)| now.version != c.version) {
            return Ok(());
        }
        // Another change of the Replica's state under way, as of its commit mode, on a thread of
        // its own (`moves::change_role`): the commit mode set here would cross it. The next ask
        // admits it.
        if lock(&self.roles).contains_key(&identity) {
            return Ok(());
        }
        // Counted from here: a commit target read before counted it not, and its commit may
        // reach the writer after the committed Seq is read below (thoth-ng-6xc9.173).
        let granted = {
            let mut followers = lock(&self.followers);
            let f = followers.entry(identity).or_default();
            f.admitting.insert(node);
            f.granted
        };
        self.hold_commit_mode(identity, host)?;
        // Holding its lease first, a member never holds back gets as it enters (CL12).
        let committed = host.shard.committed_seq().max(granted);
        if held < committed || !host.shard.leased_by([node.as_u128()]) {
            return Ok(());
        }
        let s = &c.shards[at];
        let change = Change::InSync {
            id: c.id,
            shard: s.shard_id,
            node,
            primary_term: s.primary_term,
            version: c.version,
        };
        match self.catalog.commit(change) {
            Ok(_) => {
                tracing::info!(collection_id = %c.id, shard = s.shard_id, %node, cause = "caught_up", "a Secondary Replica enters the In-sync set");
                count_change(c.id, "joined", "caught_up");
            }
            Err(CatalogError::Refused(why)) => {
                tracing::info!(collection_id = %c.id, shard = s.shard_id, %node, why, "a Secondary Replica is not admitted to the In-sync set: asked again");
            }
            Err(e) => {
                tracing::warn!(collection_id = %c.id, shard = s.shard_id, %node, cause = %e, "a Secondary Replica's admission to the In-sync set is not known to be committed: the writes wait on it, and it is proposed again");
                lock(&self.followers)
                    .entry(identity)
                    .or_default()
                    .proposed
                    .insert(node, c.version);
                return Ok(());
            }
        }
        lock(&self.followers)
            .entry(identity)
            .or_default()
            .let_go(node, None);
        self.hold_commit_mode(identity, host)
    }

    /// The Replica here of Shard `s` of `c` (`identity`) opened as the Primary Replica under the
    /// outside commit, as at this Node's start: before, it may have proposed [`Change::InSync`]
    /// for a Secondary Replica and not learnt the outcome, which [`Followers::proposed`] kept in
    /// memory only; the committed Catalog may list that Replica in sync, this Node's not, and
    /// the Leader name it the Primary Replica (CL2, CL4, `thoth-ng-6xc9.128`). An admission puts
    /// the Primary Replica under the outside commit, durably, before it is proposed, and keeps
    /// it there while its outcome is unknown, so one opened out of it proposed none. So each
    /// Secondary Replica `s` places outside the In-sync set is counted as one whose admission's
    /// outcome is unknown, at the Collection's version here, which is at least the one any such
    /// change named (RG5), the only one it applies at: let go of as [`Followers::let_go`] says,
    /// or at its lapse ([`Self::lapse`]), which comes at the first look for one that has not
    /// asked since this Node started.
    pub(super) fn reopened(&self, identity: ShardIdentity, (c, s): (&Collection, &ShardRange)) {
        if !holds_primary(s, self.node_id()) {
            return;
        }
        let mut followers = lock(&self.followers);
        let f = followers.entry(identity).or_default();
        for node in s.secondary_replicas().filter(|n| !s.in_sync.contains(n)) {
            f.admitting.insert(node);
            f.proposed.insert(node, c.version);
        }
    }

    /// Lets go of each Replica being admitted to the In-sync set of Shard `s` (`identity`) that
    /// `s` no longer names a Secondary Replica, as an added one whose add was abandoned: the
    /// commit waits on it no more. Under `changes`.
    pub(super) fn admitted_no_longer(&self, identity: ShardIdentity, s: &ShardRange) {
        if let Some(f) = lock(&self.followers).get_mut(&identity) {
            f.admitting
                .retain(|n| s.secondary_replicas().any(|m| m == *n));
        }
    }

    /// Whether the Primary Replica here of Shard `s` of `c` (`identity`) commits from outside:
    /// while its In-sync set holds another Replica, or one is being admitted to it, or one left
    /// it lately ([`Followers::waits_on_left`]), or the set is smaller than `c`'s `min_in_sync`,
    /// when nothing commits ([`Self::commit_target`]). A Collection of one Replica never does,
    /// but for the wait after a lowered `replicas` took its last Secondary Replica out.
    pub(super) fn commits_outside(
        &self,
        identity: ShardIdentity,
        (c, s): (&Collection, &ShardRange),
    ) -> bool {
        let (admitting, left) = {
            let mut followers = lock(&self.followers);
            let f = followers.entry(identity).or_default();
            (
                !f.admitting.is_empty(),
                !self.waits_on_left(f, s).is_empty(),
            )
        };
        s.in_sync.len() > 1 || admitting || left || (c.replicas > 1 && c.short_of_in_sync(s))
    }

    /// [`Followers::waits_on_left`] of `f`, the Primary Replica here of Shard `s`, now.
    fn waits_on_left(&self, f: &mut Followers, s: &ShardRange) -> BTreeSet<Uuid> {
        let timeout = self.server.replica_lag_timeout;
        let window = current_window(&self.catalog, timeout);
        let ms = |d: Duration| d.as_millis() as u64;
        let now = self.clock.monotonic_ms();
        f.waits_on_left(s, self.node_id(), now, (ms(window), ms(timeout)))
    }

    /// Puts the Primary Replica `host` of Shard `identity` under the outside commit, or takes it
    /// out, as [`Self::commit_mode`] says, in place. Under `changes`, no other change of the
    /// Replica's state under way ([`Self::admit`]). Blocking.
    fn hold_commit_mode(&self, identity: ShardIdentity, host: &ShardHost) -> Result<(), ApiError> {
        let Some(replica) = self.commit_mode(identity, host) else {
            return Ok(());
        };
        let set = block_on(host.shard.set_replica(replica));
        set.map(drop).map_err(append_error)
    }

    /// The state that puts the Primary Replica `host` of Shard `identity` under the outside
    /// commit, or takes it out, as [`Self::commits_outside`] says from this Node's Catalog, if it
    /// differs from the one it holds. Out of it, the Replica commits what it holds. Read once a
    /// promotion setting the Replica's role is done ([`Self::after_promotion`]).
    pub(super) fn commit_mode(
        &self,
        identity: ShardIdentity,
        host: &ShardHost,
    ) -> Option<ReplicaState> {
        let replica = self.after_promotion(host);
        let catalog = self.catalog.snapshot();
        let (c, at) = locate(&catalog, identity)?;
        let s = &c.shards[at];
        let outside_commit = self.commits_outside(identity, (c, s));
        if replica.role != ReplicaRole::PrimaryReplica || replica.outside_commit == outside_commit {
            return None;
        }
        // Deposed, its reconcile not run yet, it never leaves the outside commit: that would
        // commit its durable tail, which the Replica named in its place may lack, and the
        // deposed one, following it, names its committed Seq as held alike, cutting nothing
        // back (CL2, CL7). A Node slow under load had done so (thoth-ng-6xc9.113).
        let named = holds_primary(s, self.node_id()) && s.primary_term == replica.primary_term;
        if replica.outside_commit && !named {
            return None;
        }
        Some(ReplicaState {
            outside_commit,
            ..replica
        })
    }

    /// The Seq the Primary Replica of Shard `s` of `c` (`identity`), durable through `durable`,
    /// may commit through: the lowest durable Seq of its In-sync set, of the Replicas being
    /// admitted to it, and of those that left it lately ([`Followers::waits_on_left`], CL13), as
    /// each last told it (CL2); none while one has not told it since this Node started, nor
    /// while the set is smaller than `c`'s `min_in_sync`: a write is never acknowledged on fewer
    /// Replicas, one taken before a removal shrank the set included.
    fn commit_target(
        &self,
        identity: ShardIdentity,
        (c, s): (&Collection, &ShardRange),
        durable: u64,
    ) -> Option<u64> {
        if c.short_of_in_sync(s) {
            return None;
        }
        let here = self.node_id();
        let mut followers = lock(&self.followers);
        let f = followers.entry(identity).or_default();
        let left = self.waits_on_left(f, s);
        let members: BTreeSet<&Uuid> = (s.in_sync.iter().filter(|n| **n != here))
            .chain(&f.admitting)
            .chain(&left)
            .collect();
        let target = members
            .into_iter()
            .try_fold(durable, |t, n| Some(t.min(*f.held.get(n)?)));
        f.granted = f.granted.max(target.unwrap_or(0));
        target
    }

    /// Looks every tenth of `server.replica_lag_timeout`, on a thread of its own, at how far
    /// each Secondary Replica of each Primary Replica here is behind ([`Self::look_at_lag`]).
    pub(super) fn watch_lag(self: &Arc<Self>) {
        let every = (self.server.replica_lag_timeout / 10).max(Duration::from_millis(10));
        let (mut published, mut refused) = (HashSet::new(), HashMap::new());
        // The look starts threads that hold the Coordinator (`Self::follow_pin`).
        let weak = Arc::downgrade(self);
        self.while_leading("thoth-replica-lag", every, move |_, _, _| {
            if let Some(this) = weak.upgrade() {
                this.look_at_lag(&mut published, &mut refused)
            }
        });
    }

    /// One look: publishes how far each Secondary Replica of each Primary Replica here is
    /// behind ([`REPLICA_LAG_SEQS`], [`REPLICA_LAG_SECONDS`]; 0 for one `published` last time
    /// and placed no more), and acts on each that has lacked a Seq for longer than
    /// `server.replica_lag_timeout`, silent or stuck, or, in the In-sync set, whose lease has
    /// been out that long, silent on an idle Shard too (CL12): it keeps up no longer until a
    /// shipment brings it the whole log again; being admitted, it is admitted no longer
    /// ([`Self::lapse`]), as is one counted for an admission proposed before this Node started,
    /// maybe, that has not asked since ([`Self::reopened`]); in sync, its removal is proposed
    /// ([`Self::remove_lagging`]). It publishes the age and the bytes of the log each one's
    /// retention pin holds back ([`REPLICA_PIN_AGE`], [`REPLICA_PIN_HELD_BACK`]), and raises the
    /// pin of one outside the In-sync set held back past `server.replica_pin_timeout` onto the
    /// latest Pack (CL9), on a thread of its own ([`Self::follow_pin`]); then proposes to add
    /// again each that asked for a Seq the log no longer holds as frames ([`Self::add_again`]),
    /// with the refusals of the last proposals in `refused`. Blocking.
    ///
    /// shortcut: the removals are proposed one after the other, each waiting for its change;
    /// propose them together if a Node holding many Primary Replicas loses one holding their
    /// Secondary Replicas and the last ones wait too long.
    fn look_at_lag(
        self: &Arc<Self>,
        published: &mut HashSet<(ShardIdentity, Uuid)>,
        refused: &mut HashMap<(ShardIdentity, Uuid), String>,
    ) {
        let (catalog, here) = (self.catalog.snapshot(), self.node_id());
        let timeout = self.server.replica_lag_timeout;
        let mut seen = HashSet::new();
        for c in (catalog.collections.iter()).filter(|c| c.state == CollectionState::Active) {
            for (at, s) in c.shards.iter().enumerate() {
                if !holds_primary(s, here) {
                    continue;
                }
                let identity = c.identity(at);
                self.settle((c, s), identity);
                if s.secondary_replicas().next().is_none() {
                    continue;
                }
                let Ok(host) = self.service.shard(identity) else {
                    continue;
                };
                let replica = host.shard.replica();
                if replica.role != ReplicaRole::PrimaryReplica {
                    continue;
                }
                let seqs = (host.shard.durable_seq(), host.shard.committed_seq());
                // A member whose lease has run out is silent, idle Shard or not (CL12).
                let silent: HashMap<Uuid, Duration> = (s.in_sync.iter())
                    .map(|n| (*n, host.shard.silent_for(n.as_u128())))
                    .collect();
                let held_back = self.hold_back((s, &host), identity);
                // Not held across a Catalog change: a reconcile closing it would wait.
                drop(host);
                let (now, mut late, mut again) = (Instant::now(), Vec::new(), Vec::new());
                {
                    let mut followers = lock(&self.followers);
                    let f = followers.entry(identity).or_default();
                    for node in s.secondary_replicas() {
                        let (lacks, since) = f.lag(node, seqs, now);
                        let labels = lag_labels(identity, node);
                        metrics::gauge!(REPLICA_LAG_SEQS, &labels).set(lacks as f64);
                        metrics::gauge!(REPLICA_LAG_SECONDS, &labels).set(since.as_secs_f64());
                        let (age, bytes) = held_back.get(&node).copied().unwrap_or_default();
                        metrics::gauge!(REPLICA_PIN_AGE, &labels).set(age.as_secs_f64());
                        metrics::gauge!(REPLICA_PIN_HELD_BACK, &labels).set(bytes as f64);
                        seen.insert((identity, node));
                        // A member holds what it lacks: it lags first, and leaves the set (CL3).
                        if f.unshippable.contains(&node)
                            && !s.in_sync.contains(&node)
                            && !f.again.contains(&node)
                        {
                            again.push(node);
                        }
                        let since = since.max(silent.get(&node).copied().unwrap_or_default());
                        // Counted for an admission proposed before this Node started, maybe
                        // (`Self::reopened`), and silent since: its removal is proposed at once.
                        let forgot = f.proposed.contains_key(&node) && !f.held.contains_key(&node);
                        if since > timeout || forgot {
                            f.whole_to.remove(&node);
                            late.push((node, since, f.admitting.contains(&node)));
                        }
                    }
                }
                for (node, since, admitting) in late {
                    if admitting {
                        self.lapse((c, at), node, since);
                    } else if s.in_sync.contains(&node) && catalog.at_least(Level(0, 0, 4)) {
                        self.remove_lagging((c, at), (node, replica.primary_term), since);
                    }
                }
                for node in again {
                    self.add_again(&catalog, (c, at), (node, replica.primary_term), refused);
                }
            }
        }
        for (identity, node) in published.difference(&seen) {
            let labels = lag_labels(*identity, *node);
            metrics::gauge!(REPLICA_LAG_SEQS, &labels).set(0.0);
            metrics::gauge!(REPLICA_LAG_SECONDS, &labels).set(0.0);
            metrics::gauge!(REPLICA_PIN_AGE, &labels).set(0.0);
            metrics::gauge!(REPLICA_PIN_HELD_BACK, &labels).set(0.0);
        }
        refused.retain(|key, _| seen.contains(key));
        *published = seen;
    }

    /// By Node, how long the retention pin the Primary Replica `host` of Shard `s` holds for its
    /// Secondary Replica there has held back the oldest Pack past it, from that Pack's last
    /// commit, and the bytes of the Packs past it; nothing for one held back by none. Raises the
    /// pin of each outside the In-sync set held back past `server.replica_pin_timeout` onto the
    /// latest Pack, on a thread of its own ([`Self::follow_pin`]): compaction may then take the
    /// log it lacks (CL9), and back, it is copied anew if it lacks what is gone
    /// ([`Self::add_again`]).
    fn hold_back(
        self: &Arc<Self>,
        (s, host): (&ShardRange, &ShardHost),
        identity: ShardIdentity,
    ) -> HashMap<Uuid, (Duration, u64)> {
        let pins = host.shard.retention_pins();
        let pinned = |node: Uuid| {
            let holder = replica_holder(node);
            pins.iter()
                .find(|p| p.holder == holder)
                .map(|p| (node, p.seq))
        };
        let pinned: Vec<(Uuid, u64)> = s.secondary_replicas().filter_map(pinned).collect();
        if pinned.is_empty() {
            return HashMap::new();
        }
        let (packs, now, limit) = (
            host.shard.packs(),
            self.clock.now_ms(),
            self.server.replica_pin_timeout,
        );
        let mut held_back = HashMap::new();
        for (node, seq) in pinned {
            let past = packs.partition_point(|p| p.last_seq <= seq);
            let Some(oldest) = packs.get(past) else {
                continue;
            };
            // A Pack sealed before ds2.15 has no commit time: its age is not known.
            let age = match oldest.max_committed_at_ms {
                0 => 0,
                at => now.saturating_sub(at),
            };
            let age = Duration::from_millis(age);
            let bytes = packs[past..].iter().map(|p| p.bytes).sum();
            held_back.insert(node, (age, bytes));
            if age > limit && !s.in_sync.contains(&node) {
                let collection_id = Uuid::from_u128(identity.collection_id);
                let shard = identity.shard_id;
                let age_s = age.as_secs();
                tracing::info!(%collection_id, shard, %node, age_s, bytes, "the retention pin held for a Secondary Replica outside the In-sync set held its log back past server.replica_pin_timeout: compaction may take it, and the Replica is copied anew if it lacks what is gone");
                self.follow_pin((identity, &host.shard), replica_holder(node), u64::MAX);
            }
        }
        held_back
    }

    /// Proposes to add again in place the Secondary Replica on Node `node` of Shard `at` of `c`,
    /// outside its In-sync set, which asked this Primary Replica, under Primary term
    /// `primary_term`, for a Seq its log no longer holds as frames ([`Change::AddReplicaAgain`]):
    /// its Node removes what it holds once its Catalog lists the Move, then copies the Shard
    /// from files, as an added Replica's Node does (CL8, CL9). Proposed only if `catalog`, this
    /// Node's, would apply it, at cluster level 0.0.4 or above: a refusal, as between Nodes of
    /// different releases (`Catalog::refuses_move`), is logged once, in `refused`, and the next
    /// look tries again. The change is committed on a thread of its own, one at a time for each
    /// Replica, so that no look waits on the Catalog.
    fn add_again(
        self: &Arc<Self>,
        catalog: &Catalog,
        (c, at): (&Collection, usize),
        (node, primary_term): (Uuid, u64),
        refused: &mut HashMap<(ShardIdentity, Uuid), String>,
    ) {
        let (identity, shard) = (c.identity(at), c.shards[at].shard_id);
        if !catalog.at_least(Level(0, 0, 4)) {
            return;
        }
        let change = Change::AddReplicaAgain {
            id: c.id,
            shard,
            node,
            primary_term,
        };
        if let Err(why) = catalog.clone().apply(change.clone()) {
            if refused.insert((identity, node), why.clone()).as_ref() != Some(&why) {
                tracing::warn!(collection_id = %c.id, shard, %node, why, "a Secondary Replica that asked for a Seq the log no longer holds is not added again yet");
            }
            return;
        }
        refused.remove(&(identity, node));
        lock(&self.followers)
            .entry(identity)
            .or_default()
            .again
            .insert(node);
        let (this, id) = (Arc::clone(self), c.id);
        let propose = move || {
            let committed = this.catalog.commit(change);
            let mut followers = lock(&this.followers);
            let f = followers.entry(identity).or_default();
            f.again.remove(&node);
            match committed {
                Ok(move_id) => {
                    f.unshippable.remove(&node);
                    drop(followers);
                    tracing::warn!(collection_id = %id, shard, %node, move_id, "a Secondary Replica asked for a Seq the log no longer holds: it is added again, copied anew from files");
                    // One reconcile at a time; the pins it asks for then on their own thread
                    // (`Coordinator::hold_pins`, thoth-ng-6xc9.152).
                    let _changes = lock(&this.changes);
                    this.reconcile_placed();
                    this.run_roles();
                }
                Err(e) => {
                    tracing::info!(collection_id = %id, shard, %node, cause = %e, "a Secondary Replica that asked for a Seq the log no longer holds is not added again: proposed again")
                }
            }
        };
        let thread = std::thread::Builder::new().name("thoth-replica-again".into());
        thread
            .spawn(propose)
            .expect("a thread for a Replica added again");
    }

    /// The Secondary Replica on Node `node` of Shard `at` of `c`, being admitted to the In-sync
    /// set, has lacked a Seq for `since`, past the timeout: it is admitted no longer, so the
    /// commit waits on it no more, and its Primary Replica here leaves the outside commit if
    /// nothing else holds it there, committing what it holds (`thoth-ng-6xc9.34`). But its
    /// [`Change::InSync`] of unknown outcome may be in the Catalog, not yet applied here: its
    /// removal is proposed first, under this Replica's Primary term (CL3), and it is let go of
    /// only once that is applied here, committed, then waited on as a member that left (CL13),
    /// or refused, as out of the set (CL2, `thoth-ng-6xc9.125`). Under `changes`. Blocking.
    fn lapse(self: &Arc<Self>, (c, at): (&Collection, usize), node: Uuid, since: Duration) {
        let (identity, s) = (c.identity(at), &c.shards[at]);
        let _changes = lock(&self.changes);
        let named =
            (lock(&self.followers).get(&identity)).and_then(|f| f.proposed.get(&node).copied());
        if named == Some(c.version) {
            let change = Change::RemoveFromInSync {
                id: c.id,
                shard: s.shard_id,
                node,
                primary_term: s.primary_term,
            };
            let removed = match self.catalog.commit(change) {
                Ok(_) => true,
                Err(CatalogError::Refused(_)) => false,
                Err(e) => {
                    tracing::warn!(collection_id = %c.id, shard = s.shard_id, %node, cause = %e, "a lagging Secondary Replica's admission to the In-sync set is not known to be committed, nor its removal: the writes wait on it, and its removal is proposed again");
                    return;
                }
            };
            let now = self.clock.monotonic_ms();
            let mut followers = lock(&self.followers);
            let f = followers.entry(identity).or_default();
            f.proposed.remove(&node);
            if removed {
                f.left.insert(
                    node,
                    Left {
                        at: now,
                        told: None,
                    },
                );
            }
        }
        let version = locate(&self.catalog.snapshot(), identity).map(|(c, _)| c.version);
        let mut followers = lock(&self.followers);
        if !followers.entry(identity).or_default().let_go(node, version) {
            return;
        }
        drop(followers);
        let (collection_id, shard) = (Uuid::from_u128(identity.collection_id), identity.shard_id);
        let lag_ms = since.as_millis() as u64;
        tracing::warn!(%collection_id, shard, %node, lag_ms, cause = "lag_timeout", "a Secondary Replica being admitted to the In-sync set lags past server.replica_lag_timeout, or has not asked since this Node started: admitted no longer, the writes wait on it no more");
        self.set_commit_mode(identity);
    }

    /// Sets the commit mode of the Primary Replica here of Shard `identity`, if it is hosted, as
    /// [`Self::commit_mode`] says, on a thread of its own, as the reconcile's change of a
    /// Replica's role: its manifest publish waits on its disk, which may hang, and `changes` is
    /// held (`moves::change_role`, `thoth-ng-6xc9.152`). Left alone while another change of the
    /// Replica's state is under way: the reconcile its thread ends with sets the mode.
    fn set_commit_mode(self: &Arc<Self>, identity: ShardIdentity) {
        let Ok(host) = self.service.shard(identity) else {
            return;
        };
        if lock(&self.roles).contains_key(&identity) {
            return;
        }
        if let Some(replica) = self.commit_mode(identity, &host) {
            let due = Aside::Due(Arc::downgrade(&host), replica, None);
            lock(&self.roles).insert(identity, due);
            self.run_roles();
        }
    }

    /// Sets the commit mode of the Primary Replica here of Shard `s` of `c` (`identity`) as
    /// [`Self::commits_outside`] says, if it differs: once the wait after a member left the
    /// In-sync set is over, so that a Primary Replica left alone in it commits what it holds
    /// (CL13), on a thread of its own ([`Self::set_commit_mode`]). The Replica is not held while
    /// `changes` is taken.
    fn settle(self: &Arc<Self>, (c, s): (&Collection, &ShardRange), identity: ShardIdentity) {
        let differs = self.service.shard(identity).is_ok_and(|host| {
            let replica = host.shard.replica();
            replica.role == ReplicaRole::PrimaryReplica
                && replica.outside_commit != self.commits_outside(identity, (c, s))
        });
        if differs {
            let _changes = lock(&self.changes);
            self.set_commit_mode(identity);
        }
    }

    /// Proposes the removal of the Secondary Replica on Node `node` from the In-sync set of
    /// Shard `at` of `c`, under `primary_term`, the one its Primary Replica here holds (CL3): it
    /// has lacked a Seq for `since`, past the timeout. Until the change is applied here the
    /// commit waits on it still; refused, or not known to be committed, the next look proposes
    /// it again while it lags. Applied, the Primary Replica leaves the outside commit unless
    /// something else holds it there, committing what it holds. Blocking.
    fn remove_lagging(
        self: &Arc<Self>,
        (c, at): (&Collection, usize),
        (node, primary_term): (Uuid, u64),
        since: Duration,
    ) {
        let (identity, shard) = (c.identity(at), c.shards[at].shard_id);
        let change = Change::RemoveFromInSync {
            id: c.id,
            shard,
            node,
            primary_term,
        };
        match self.catalog.commit(change) {
            Ok(_) => {}
            Err(CatalogError::Refused(why)) => {
                tracing::info!(collection_id = %c.id, shard, %node, why, "a lagging Secondary Replica's removal from the In-sync set is refused");
                return;
            }
            Err(e) => {
                tracing::warn!(collection_id = %c.id, shard, %node, cause = %e, "a lagging Secondary Replica's removal from the In-sync set is not known to be committed: the writes wait on it, and it is proposed again");
                return;
            }
        }
        let lag_ms = since.as_millis() as u64;
        tracing::warn!(collection_id = %c.id, shard, %node, lag_ms, cause = "lag_timeout", "a Secondary Replica leaves the In-sync set: it lagged past server.replica_lag_timeout, and catches up from here");
        count_change(c.id, "left", "lag_timeout");
        let _changes = lock(&self.changes);
        self.set_commit_mode(identity);
    }

    /// As this Node stops, before its Shards close (`thoth-ng-6xc9.90`): proposes the removal of
    /// its Secondary Replica of Shard `at` of `c` from the In-sync set, under the Shard's Primary
    /// term, waiting up to `wait` for the commit, and once applied here, so that it serves no
    /// more, tells the Primary Replica ([`Self::tell_left`]), which acknowledges writes without
    /// it at once rather than once its lease and `server.replica_lag_timeout` have passed; all
    /// by `until`. Whether it left the set. Blocking.
    pub(super) fn leave_stopping(
        &self,
        rt: &tokio::runtime::Runtime,
        (c, at): (&Collection, usize),
        until: Instant,
    ) -> bool {
        let (s, node) = (&c.shards[at], self.node_id());
        let change = Change::RemoveFromInSync {
            id: c.id,
            shard: s.shard_id,
            node,
            primary_term: s.primary_term,
        };
        let shard = s.shard_id;
        let wait = until.saturating_duration_since(Instant::now());
        if let Err(e) = self.catalog.commit_within(change, wait) {
            tracing::info!(collection_id = %c.id, shard, cause = %e, "a Secondary Replica of the Node stopping does not leave the In-sync set: its Primary Replica removes it once it lags");
            return false;
        }
        tracing::warn!(collection_id = %c.id, shard, %node, cause = "node_stopping", "a Secondary Replica leaves the In-sync set: its Node stops");
        count_change(c.id, "left", "node_stopping");
        let primary = s.primary_replica.unwrap_or_default();
        self.tell_left(rt, (c, at), primary, s.primary_term, until);
        true
    }

    /// Tells `primary`, which the Catalog applied here names the Primary Replica of Shard `at`
    /// of `c`, that the Replica here, in its In-sync set under Primary term `was` and taken out
    /// of it by this Node's change, serves the Shard no more ([`ShardRequest::Left`]), its Node
    /// stopping: by `until`, unanswered, it waits as before. Told only while the
    /// Shard is at `was`, or `primary` named in place of the Replica here, at most two Primary
    /// terms past it (`Change::ReplacePrimaryReplica`, which raises it by two as it ends a
    /// Move): a later change may have named another between, to which the Replica named may
    /// have granted a lease this word does not cover (CL12). Blocking.
    ///
    /// [`ShardRequest::Left`]: crate::shard_service::ShardRequest::Left
    pub(super) fn tell_left(
        &self,
        rt: &tokio::runtime::Runtime,
        (c, at): (&Collection, usize),
        primary: Uuid,
        was: u64,
        until: Instant,
    ) {
        let (catalog, here, identity) = (self.catalog.snapshot(), self.node_id(), c.identity(at));
        let now = locate(&catalog, identity).map(|(c, at)| &c.shards[at]);
        let Some(now) =
            now.filter(|s| s.primary_replica == Some(primary) && !s.in_sync.contains(&here))
        else {
            return;
        };
        let replaced = primary != c.shards[at].primary_replica.unwrap_or_default();
        if now.primary_term != was && !(replaced && now.primary_term <= was + 2) {
            return;
        }
        let client = self.client(&catalog, Some(primary));
        let told = async { client?.left(identity, here, (was, now.primary_term)).await };
        let told = rt.block_on(async { tokio::time::timeout_at(until.into(), told).await });
        if !matches!(told, Ok(Ok(()))) {
            tracing::info!(collection_id = %c.id, shard = identity.shard_id, %primary, "the Primary Replica is not told the Node stopping left the In-sync set: it waits as before");
        }
    }

    /// Hears Node `node`, stopping, say its Replica of Shard `identity` left the In-sync set it
    /// was in under Primary term `was`, the Shard at Primary term `now` since, and serves the
    /// Shard no more ([`ShardRequest::Left`]): the commit of a Primary Replica here waits on it
    /// no more ([`Followers::waits_on_left`], CL13), at once, and a Replica here named in its
    /// place need not wait out the lease it granted it ([`Self::given_up`], CL12). Blocking.
    ///
    /// [`ShardRequest::Left`]: crate::shard_service::ShardRequest::Left
    pub(super) fn left_by(
        self: &Arc<Self>,
        identity: ShardIdentity,
        node: Uuid,
        (was, now): (u64, u64),
    ) {
        let mut followers = lock(&self.followers);
        followers
            .entry(identity)
            .or_default()
            .gone
            .insert(node, (was, now));
        drop(followers);
        let catalog = self.catalog.snapshot();
        if let Some((c, at)) = locate(&catalog, identity) {
            if holds_primary(&c.shards[at], self.node_id()) {
                self.settle((c, &c.shards[at]), identity);
            }
        }
    }

    /// Whether the Primary Replica of Shard `identity` under Primary term `was`, the one the
    /// Replica here followed and granted its leases to, said it left, the Shard at Primary term
    /// `now`, the one this Replica takes the role under ([`Self::left_by`]): its Node applied
    /// that change before, so it answers no get or search, and this Replica need neither wait
    /// out its lease nor a Catalog window to take the role (`thoth-ng-6xc9.91`). The Replicas
    /// before it took their own waits. A Secondary Replica tells only the Primary Replica of
    /// its own Primary term, never one named after it, so no other member's word reads so.
    pub(super) fn given_up(&self, identity: ShardIdentity, (was, now): (u64, u64)) -> bool {
        let followers = lock(&self.followers);
        let gone = followers.get(&identity).map(|f| f.gone.values());
        was < now && gone.is_some_and(|mut g| g.any(|t| *t == (was, now)))
    }

    /// The part of the log the Primary Replica here of Shard `identity` ships its Secondary
    /// Replica on Node `node` from Seq `from`, the committed Seq, and the Primary term. A part
    /// that holds the log through what was durable when it was read is recorded as whole.
    /// Blocking.
    fn ship_replica(
        &self,
        identity: ShardIdentity,
        node: Uuid,
        from: u64,
    ) -> Result<(Vec<u8>, u64, u64), ApiError> {
        let host = self.service.shard(identity)?;
        let replica = host.shard.replica();
        if replica.role != ReplicaRole::PrimaryReplica {
            return Err(ApiError::ShardUnavailable);
        }
        let (end, durable) = (host.shard.committed_seq(), host.shard.durable_seq());
        let shipped = host.shard.ship_frames(from, PART_BYTES);
        {
            let mut followers = lock(&self.followers);
            let f = followers.entry(identity).or_default();
            match &shipped {
                Ok(frames) if (frames.len() as u64) < PART_BYTES => {
                    f.whole_to.insert(node, durable);
                    f.unshippable.remove(&node);
                }
                Ok(_) => drop(f.unshippable.remove(&node)),
                // Compaction took what it lacks: it is copied anew (`Self::add_again`).
                Err(LogError::NotShippable { .. }) => drop(f.unshippable.insert(node)),
                Err(_) => {}
            }
        }
        let frames = shipped.map_err(|e| {
            ApiError::Internal(format!("shipping the log to a Secondary Replica: {e}"))
        })?;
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
    /// Replica for its log past `agreed`, the Seq through which an answer under its Primary
    /// term showed the Replica then open here holds that Replica's log; its committed Seq when
    /// none did, or when that Replica was removed since and the Shard copied anew, as one added
    /// again in place is, its log ending maybe short of that Seq (`thoth-ng-6xc9.20`): past it,
    /// its log may part from a new Primary Replica's (clustering design 9.3). It names that Seq as
    /// the one it holds, so the Primary Replica never commits through a Batch it holds
    /// otherwise; it keeps what the answer shows the two hold alike, record for record, cuts
    /// its log back where they part, unless the answer ends first and more follows, commits
    /// through the committed Seq the answer carries as far as the two agree, then appends the
    /// rest under the Primary term the answer carries. Whether it asked; none once the Catalog
    /// places no such Secondary Replica here. The Replica is held only while it is read, cut
    /// or appended to, and the Coordinator not across the call, which its Primary Replica may
    /// hold: a reconcile closing the Replica, or the Node stopping, would wait on it.
    /// `caught_up` keeps, for each recent ask whose answer held its Primary Replica's whole log,
    /// the Primary term, when it was sent, and the Seq this Replica held once it appended it:
    /// an answer to an ask naming that much keeps it in touch from then (`ShardHost::in_touch`).
    fn ship_once(
        self: Arc<Self>,
        rt: &tokio::runtime::Runtime,
        (id, shard): (Uuid, u32),
        agreed: &mut Option<(Weak<ShardHost>, u64, u64)>,
        caught_up: &mut VecDeque<(u64, Instant, u64)>,
    ) -> Result<Option<bool>, String> {
        let (catalog, here) = (self.catalog.snapshot(), self.node_id());
        let Some((c, at)) = secondary_of(&catalog, (id, shard), here) else {
            return Ok(None);
        };
        let identity = c.identity(at);
        // An added Replica's Move goes on at each answer (`aborts.rs`).
        let adding = (c.shards[at].moving.as_ref())
            .filter(|m| m.adds && m.destination == here)
            .map(|m| m.id);
        let client = self.client(&catalog, c.shards[at].primary_replica);
        let client = client.map_err(|_| "no Primary Replica to ask".to_string())?;
        let replica = || self.service.shard(identity).map_err(|e| e.to_string());
        let open = replica()?;
        if agreed
            .as_ref()
            .is_some_and(|(r, ..)| !Weak::ptr_eq(r, &Arc::downgrade(&open)))
        {
            *agreed = None;
            caught_up.clear();
        }
        // Its reconcile has not made it a Secondary Replica under the Catalog's Primary term
        // yet: an answer under that one would be refused (CL5).
        let state = open.shard.replica();
        if state.role != ReplicaRole::SecondaryReplica
            || state.primary_term < c.shards[at].primary_term
        {
            return Ok(Some(false));
        }
        let (durable, committed) = (open.shard.durable_seq(), open.shard.committed_seq());
        let held = match *agreed {
            Some((_, term, seq)) if term == state.primary_term && seq <= durable => seq,
            _ => committed,
        };
        let serves = cannot_lead(c, &open).is_none().then_some(c.version);
        let this = Arc::downgrade(&self);
        let (sent, lag_timeout) = (Instant::now(), self.server.replica_lag_timeout);
        drop((open, catalog, self));
        let asker = (serves, state.primary_term);
        let asked = client.ship_replica(identity, here, (held + 1, held, committed), asker);
        let asked = rt.block_on(async { tokio::time::timeout(CALL_WAIT, asked).await });
        let asked = asked.map_err(|_| format!("no part of the log within {CALL_WAIT:?}"))?;
        // Refused by a Primary Replica whose Catalog takes it out of the Shard, or follows another
        // Catalog: out of touch from now (`Followers::waits_on_left`).
        if let Err(ApiError::Misrouted(_)) = &asked {
            caught_up.clear();
            let open = this.upgrade().map(|this| this.service.shard(identity));
            if let Some(Ok(open)) = open {
                open.in_touch(Instant::now());
            }
        }
        let (bytes, end, primary_term) = asked.map_err(|e| format!("the Primary Replica: {e}"))?;
        let mut records = records(&bytes)?;
        // The Node stopped meanwhile: the next turn finds it so.
        let Some(this) = this.upgrade() else {
            return Ok(Some(true));
        };
        let open = this.service.shard(identity).map_err(|e| e.to_string())?;
        // A Primary Replica named before this Replica's ships nothing, nor commits (CL5); nor
        // does one named after, until this Replica follows it; and `held` holds under its own.
        let current = open.shard.replica().primary_term;
        if primary_term != current || current != state.primary_term {
            return Err(format!(
                "the Primary Replica answers under Primary term {primary_term}, not {}",
                state.primary_term
            ));
        }
        // It serves searches while in touch (clustering design section 9.4, `route::refuses_searches`).
        // Its Primary Replica heard this ask, naming all it held durably when it answered, if it
        // shipped nothing, or all the latest whole answer the ask covers shipped: so it sees it
        // lack only Seqs durable after that ask's sending, and removes it no sooner than the
        // timeout past it (`Followers::lag`).
        caught_up.retain(|(term, ..)| *term == current);
        if bytes.is_empty() {
            caught_up.push_back((current, sent, held));
        }
        while caught_up
            .get(1)
            .is_some_and(|(_, _, through)| *through <= held)
        {
            caught_up.pop_front();
        }
        if let Some((_, sent, _)) = caught_up.front().filter(|(.., through)| *through <= held) {
            open.in_touch(*sent + lag_timeout);
        }
        let (whole, shipped) = ((bytes.len() as u64) < PART_BYTES, !bytes.is_empty());
        let mut held = held;
        if open.shard.durable_seq() > held {
            let own = open.shard.ship_log(held + 1, u64::MAX);
            let own = own.map_err(|e| format!("reading its own log past Seq {held}: {e}"))?;
            let same = (own.iter().zip(&records))
                .take_while(|(a, b)| a == b)
                .count();
            let whole =
                (own[..same].iter().rev()).find(|r| matches!(r.body, RecordBody::BatchCommit(_)));
            let through = whole.map_or(held, |r| r.seq);
            let goes_on = same == records.len() && bytes.len() as u64 >= PART_BYTES;
            if same < own.len() && !goes_on {
                let cut = rt.block_on(open.shard.cut_back(through));
                cut.map_err(|e| format!("cutting its log back to Seq {through}: {e}"))?;
            }
            records.drain(..(through - held) as usize);
            held = through;
        }
        // What its Primary Replica committed, as far as this Replica holds it alike (CL2).
        let through = end.min(held);
        if through > open.shard.committed_seq() {
            let committed = rt.block_on(open.shard.commit_through(through));
            committed.map_err(|e| format!("committing the Primary Replica's log: {e}"))?;
        }
        if !records.is_empty() {
            let appended = rt.block_on(open.shard.append_shipped_under(primary_term, records));
            held = appended
                .map_err(|e| format!("appending the Primary Replica's log: {e}"))?
                .0;
        }
        *agreed = Some((Arc::downgrade(&open), current, held));
        if whole && shipped {
            // shortcut: the oldest dropped past 1024, which only shortens being in touch.
            if caught_up.len() >= 1024 {
                caught_up.pop_front();
            }
            caught_up.push_back((current, sent, held));
        }
        if let Some(move_id) = adding {
            this.progressed(move_id);
        }
        Ok(Some(true))
    }
}

/// The labels of the lag series of the Secondary Replica on Node `node` of Shard `identity`.
fn lag_labels(identity: ShardIdentity, node: Uuid) -> [(&'static str, String); 3] {
    let collection = Uuid::from_u128(identity.collection_id).to_string();
    let shard = identity.label();
    [
        ("collection", collection),
        ("shard", shard),
        ("node", node.to_string()),
    ]
}

/// Counts a change of an In-sync set of Collection `id` this Node made ([`IN_SYNC_CHANGES`]).
fn count_change(id: Uuid, change: &'static str, cause: &'static str) {
    let labels = [
        ("collection", id.to_string()),
        ("change", change.into()),
        ("cause", cause.into()),
    ];
    metrics::counter!(IN_SYNC_CHANGES, &labels).increment(1);
}

/// The Secondary Replica here of Shard `shard` of Collection `id` following its Primary
/// Replica's log, on a thread of its own, until the Catalog places it here no more or the Node
/// stops ([`Coordinator::ship_once`]): at once after an answer, which its Primary Replica holds
/// while there is nothing new; else after [`FIRST_WAIT`], doubled up to [`LONGEST_WAIT`]; a
/// failure is logged once until another. Between asks, and across one, the thread does not
/// hold the Coordinator, so a Coordinator dropped meanwhile ends it. It lets its claim go under
/// `changes`, having found the Replica no longer placed there, so a change placing it again
/// starts another.
///
/// shortcut: one OS thread per Secondary Replica, each blocked on its ask; a Node holding
/// thousands of them wants tasks on a runtime instead.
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
    let (weak, _unwinding) = (this.clone(), Unwinding(this.clone(), (id, shard)));
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .expect("a runtime for a Secondary Replica");
    let (mut wait, mut failed) = (FIRST_WAIT, None);
    // For which Replica, under which Primary term, and through which Seq, its log is its
    // Primary Replica's.
    let mut agreed = None;
    // When it sent its recent asks whose whole answers it appended ([`Coordinator::ship_once`]).
    let mut caught_up = VecDeque::new();
    loop {
        let Some(this) = this.upgrade() else {
            return;
        };
        if this.stopping().is_some() {
            lock(&this.secondaries).remove(&(id, shard));
            return;
        }
        let slept = match this.ship_once(&rt, (id, shard), &mut agreed, &mut caught_up) {
            Ok(None) => {
                let Some(this) = weak.upgrade() else {
                    return;
                };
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
        std::thread::sleep(slept);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// CL13, on readings of a monotonic clock in ms, a 1.5 s window and a 5 s timeout: a member
    /// that left the In-sync set is waited on for the window past the read that saw it go;
    /// taken out of the Shard too, until the timeout past its last ask taken, or the window past
    /// its first refusal if sooner; never once back in the set, nor across a Primary term.
    #[test]
    fn a_member_that_left_the_in_sync_set_is_waited_on_until_it_may_serve_no_more() {
        let [p, r, s] = [1, 2, 3].map(Uuid::from_u128);
        let shard = |term, placement: &[Uuid], in_sync: &[Uuid]| ShardRange {
            shard_id: 1,
            hash_start: 0,
            hash_end: u64::MAX,
            placement: placement.iter().copied().collect(),
            primary_replica: Some(p),
            primary_term: term,
            in_sync: in_sync.iter().copied().collect(),
            moving: None,
            reset: None,
        };
        let waits =
            |f: &mut Followers, at: &ShardRange, now| f.waits_on_left(at, p, now, (1_500, 5_000));
        let (all, none, just_r) = (
            shard(1, &[p, r, s], &[p, r, s]),
            BTreeSet::new(),
            BTreeSet::from([r]),
        );

        // Removed for its lag, placed still: the window past the read that saw it go.
        let mut f = Followers::default();
        assert_eq!(waits(&mut f, &all, 0), none);
        let lagged = shard(1, &[p, r, s], &[p, s]);
        assert_eq!(waits(&mut f, &lagged, 100), just_r);
        assert_eq!(waits(&mut f, &lagged, 1_599), just_r);
        assert_eq!(waits(&mut f, &lagged, 1_600), none);
        // Back in the set, it is a member again; out again, waited on again from then.
        assert_eq!(waits(&mut f, &all, 1_700), none);
        assert_eq!(waits(&mut f, &lagged, 1_800), just_r);
        assert_eq!(waits(&mut f, &all, 1_900), none);
        assert!(f.left.is_empty());

        // Taken out of the Shard, its last ask taken at 50: the timeout past it.
        let out = shard(1, &[p, s], &[p, s]);
        let taken_out = |told| {
            let mut f = Followers::default();
            f.asked.insert(r, 50);
            waits(&mut f, &all, 0);
            assert_eq!(waits(&mut f, &out, 100), just_r);
            f.left.get_mut(&r).unwrap().told = told;
            f
        };
        let mut f = taken_out(None);
        assert_eq!(waits(&mut f, &out, 5_049), just_r);
        assert_eq!(waits(&mut f, &out, 5_050), none);
        // Refused at 300: the window past that.
        let mut f = taken_out(Some(300));
        assert_eq!(waits(&mut f, &out, 1_799), just_r);
        assert_eq!(waits(&mut f, &out, 1_800), none);
        // Refused at once: the window past the read still.
        let mut f = taken_out(Some(100));
        assert_eq!(waits(&mut f, &out, 1_599), just_r);
        assert_eq!(waits(&mut f, &out, 1_600), none);

        // A change of Primary Replica comes with the next Primary term: no wait.
        let mut f = Followers::default();
        waits(&mut f, &all, 0);
        assert_eq!(waits(&mut f, &shard(2, &[p, r, s], &[p, s]), 100), none);

        // Its Node stopping said it left under this Primary term, before the read or after it:
        // no wait from then (thoth-ng-6xc9.90). Under another Primary term, it says nothing.
        let mut f = Followers::default();
        waits(&mut f, &all, 0);
        f.gone.insert(r, (1, 1));
        assert_eq!(waits(&mut f, &lagged, 100), none);
        let mut f = Followers::default();
        waits(&mut f, &all, 0);
        assert_eq!(waits(&mut f, &lagged, 100), just_r);
        f.gone.insert(r, (0, 1));
        assert_eq!(waits(&mut f, &lagged, 200), just_r);
        f.gone.insert(r, (1, 1));
        assert_eq!(waits(&mut f, &lagged, 300), none);
    }
}

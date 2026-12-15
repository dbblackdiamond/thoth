//! The change of Primary Replica (clustering design section 9.3, `thoth-ng-6xc9.7`). Shard
//! replication needs no heartbeat of its own to find a Primary Replica lost with its Node: the
//! Leader counts a Node down from the Catalog's Raft group already, after 3 s without an answer
//! (`raft::DOWN_AFTER`). Once a Shard's Primary Replica's Node has been silent past
//! `server.primary_replica_timeout`, the Leader proposes one Catalog change naming another
//! member of the Shard's In-sync set whose Node is up the Primary Replica, under the next
//! Primary term, the silent one out of the set ([`Change::ReplacePrimaryReplica`]). Any member
//! holds every acknowledged Batch (CL2); the one named is the one with the least Indexing lag,
//! which comes due as it takes the role, as each answers within [`LAG_WAIT`], the lowest Node id
//! breaking ties. When none answers, a sole member is named; of several, none is named and the
//! next look asks again, until the silence passes twice the timeout, then the lowest Node id.
//!
//! A Primary Replica stuck on a Node that is up (`thoth-ng-6xc9.49`) is replaced by the same
//! change, which its own Node proposes, since it alone sees its Shard: each Node probes the
//! writer of each Primary Replica it holds (`Shard::probe_writer`), and one that failed, or whose
//! Shard did not open, or that does not answer and has finished no step for
//! `server.primary_replica_timeout` (`Shard::since_writer_progress`), on a disk that hangs or a
//! frozen thread, gets the member of its In-sync set with the least Indexing lag of those that
//! answer. A writer slow under load is making progress, and keeps its place (`thoth-ng-6xc9.99`);
//! so does one whose Batches the Ingest throttle holds or that wait for the outside commit, as
//! they wait outside the writer: a Shard that is throttled (ADR-0007) or below `min_in_sync`
//! keeps its Primary Replica.
//!
//! A Node that stops, for SIGTERM or a failed Shard, proposes the same change for each Primary
//! Replica it holds before its Shards close (`thoth-ng-6xc9.56`,
//! [`Coordinator::replace_stopping`]), rather than leaving them to the Leader once it has exited
//! and been silent past the timeout; and its Secondary Replicas leave their In-sync sets.
//!
//! The Replica named waits out the lease it last granted and a Catalog window past the change,
//! by when the one it replaces serves searches no more (`thoth-ng-6xc9.95`), unless that one's
//! Node, stopping, said it serves no more (`thoth-ng-6xc9.91`), writes its Primary term
//! marker, and takes writes (`moves.rs`); the Batches it holds that the old one never
//! acknowledged commit once its In-sync set holds them. The other members follow it under the
//! new Primary term, each cutting its log back to where it parts from the new one's
//! (`replicas.rs`), and so does the old one once its Node is back, or its writer answers again.
use super::route::holds_primary;
use super::{ApiError, Coordinator, Stop, PRIMARY_REPLICA_CHANGES};
use crate::catalog::{CatalogError, Change, Collection, CollectionState, Level, WAIT};
use crate::host::ShardHost;
use crate::raft::DOWN_AFTER;
use crate::shard_ops::append_error;
use std::collections::{BTreeSet, HashMap};
use std::sync::Arc;
use std::time::{Duration, Instant};
use thoth_engine::log::ShardIdentity;
use thoth_engine::manifest::ReplicaRole;
use uuid::Uuid;

/// How long the Leader waits for a Replica's Indexing lag: one not answered by then is not
/// named while another answers.
const LAG_WAIT: Duration = Duration::from_secs(1);

/// How long a Node that stops waits for the changes of Primary Replica it proposes
/// ([`Coordinator::replace_stopping`]) before it closes its Shards all the same: [`LAG_WAIT`]
/// for the lags, then the commits, each a round trip to the Leader and a sync on a majority of
/// the voters, tens of ms, which only a Leader lost or cut off outlasts. That case costs the
/// Node's exit, and so the Leader's change for the Shards it did not change, this much more;
/// and with the `preStop` hook (5 s) and `server.request_deadline` (30 s) it leaves 20 s of the
/// 60 s Kubernetes gives a pod to stop for its Shards to close.
const STOPPING_WAIT: Duration = Duration::from_secs(5);

/// By Node, when this Node, the Leader, first counted it down since it last became the Leader.
type Silent = HashMap<Uuid, Instant>;

/// Whether `shard`, the Replica of Shard `at` of `c` on Node `node` as its Catalog places it,
/// read by a search, is one whose Primary Replica is lost or being replaced
/// (`thoth-ng-6xc9.84`): of a Collection of more than one Replica, a Secondary Replica by its
/// role that is out of touch with its Primary Replica ([`ShardHost::hears_primary`]), or that
/// the Catalog names the Primary Replica and that still waits out its lease; or a Primary
/// Replica by its role that has not committed its Primary term marker, or what it held at its
/// open ([`ShardHost::committed_its_term`], `thoth-ng-6xc9.161`), as one named alone in its
/// In-sync set below `min_in_sync`, where nothing commits until a member is back. Until the
/// change of Primary Replica ends, it may lack the writes acknowledged in its last round trip
/// with the one lost (`thoth-ng-6xc9.76`): a Primary Replica's committed Seq is what it last
/// heard as a Secondary Replica until the marker commits.
pub(crate) fn failing_over(c: &Collection, at: usize, node: Uuid, shard: &ShardHost) -> bool {
    let lost = || holds_primary(&c.shards[at], node) || !shard.hears_primary();
    c.replicas > 1
        && match shard.shard.replica().role {
            ReplicaRole::SecondaryReplica => lost(),
            ReplicaRole::PrimaryReplica => !shard.committed_its_term(),
        }
}

impl Coordinator {
    /// Whether `answer`, to a Primary Replica's op for Shard `at` of `c` sent where `c` places
    /// it, says the Shard is failing over, and so how a hold of the op ends
    /// ([`Coordinator::served`]): refused `failover` by the Replica named in place of a lost one
    /// ([`super::taken_over`]), or refused on a route `lost`, to another Node, unreached or not
    /// ([`Self::lost_primary`]).
    pub(super) fn failover_of(
        &self,
        (c, at): (&Collection, usize),
        answer: &Result<crate::shard_service::ShardResponse, ApiError>,
        lost: bool,
    ) -> Option<ApiError> {
        let lost = match answer {
            Err(e @ ApiError::Failover(_)) => return Some(e.clone()),
            Err(ApiError::ShardUnavailable) if lost => self.lost_primary((c, at), true),
            Err(ApiError::Misrouted(_)) => self.lost_primary((c, at), false),
            _ => None,
        };
        lost.map(|why| {
            ApiError::Failover(format!(
                "Shard {} of `{}` is failing over: {why}: retry shortly, a write with the same Op id",
                c.shards[at].shard_id, c.name
            ))
        })
    }

    /// Why this Node takes Shard `at` of `c` to be failing over (`thoth-ng-6xc9.84`), if it
    /// does: of a Collection of more than one Replica, its Primary Replica, as `c` places it,
    /// `unreached` by a call, its Node not reached or answering the Shard unavailable (failed or
    /// not open, which that Node's probe replaces, `thoth-ng-6xc9.49`), or its Node counted down
    /// by this Node as the Leader, while its In-sync set holds another member to take its place
    /// ([`Self::replace_silent`]). A Shard whose set holds none waits for that Node: no failover.
    pub(super) fn lost_primary(
        &self,
        (c, at): (&Collection, usize),
        unreached: bool,
    ) -> Option<String> {
        let s = &c.shards[at];
        let lost = s
            .primary_replica
            .filter(|p| s.in_sync.iter().any(|n| n != p))?;
        let down = || self.catalog.down_here().is_some_and(|d| d.contains(&lost));
        (c.replicas > 1 && (unreached || down())).then(|| {
            format!(
                "its Primary Replica, on Node {lost}, is not reached or does not serve, and another Replica of its In-sync set takes its place within about {} s of its loss (`server.primary_replica_timeout`)",
                self.server.primary_replica_timeout.as_secs()
            )
        })
    }

    /// Looks, on the Leader, every tenth of `server.primary_replica_timeout`, from a tenth of a
    /// second to one, for Primary Replicas whose Node has been silent past it
    /// ([`Self::replace_silent`]). A Node that becomes the Leader counts each Node's silence
    /// afresh, so a change of Leader delays a change of Primary Replica and never hastens one.
    /// Every Node looks as often for the Primary Replicas it holds that are stuck
    /// ([`Self::replace_stuck`]), on a thread of its own, as a look may wait on a probe, and
    /// goes on looking while it stops for a failed Shard, so that the Shard's Primary Replica
    /// is replaced as the Node goes, not once it is counted down.
    pub(super) fn watch_primary_replicas(self: &Arc<Self>) {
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
        let coordinator = Arc::downgrade(self);
        let watch = move || {
            let rt = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .expect("a runtime for a Node's looks");
            while let Some(this) = coordinator.upgrade() {
                match this.stopping() {
                    None | Some(Stop::ShardFailed) => this.replace_stuck(&rt, every),
                    Some(_) => return,
                }
                drop(this);
                std::thread::sleep(every);
            }
        };
        let thread = std::thread::Builder::new().name("thoth-stuck-replicas".into());
        thread.spawn(watch).expect("a thread for a Node's looks");
    }

    /// One look, on the Leader: each Shard of a Collection of more than one Replica whose
    /// Primary Replica's Node has been silent past `server.primary_replica_timeout`, counted
    /// from [`DOWN_AFTER`] before this Node first counted it down, and whose In-sync set holds a
    /// member on a Node that is up, gets as its Primary Replica the member with the least
    /// Indexing lag of those that answer ([`Self::replace_primary`]). A Shard whose set holds
    /// none waits for its Node. Of several members none answering, none is named until the
    /// silence passes twice the timeout, then the lowest Node id; a sole member needs no answer.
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
            let Some(first) = up.first().copied() else {
                continue;
            };
            // Of several members none answering, the lowest Node id may be the one that does
            // not, while another is only slow under load: the next look asks again, until the
            // silence passes twice the timeout (`thoth-ng-6xc9.99`). A sole member is the choice.
            let timeout = self.server.primary_replica_timeout;
            let node = match self.least_lagging(rt, &catalog, c.identity(at), &up) {
                Some(node) => node,
                None if up.len() == 1 || silent_for >= 2 * timeout => first,
                None => {
                    let shard = s.shard_id;
                    tracing::info!(collection_id = %c.id, shard, "a change of Primary Replica waits: no member of the In-sync set answered its Indexing lag, asked again at the next look");
                    continue;
                }
            };
            self.replace_primary((c, at), node, ("node_down", Some(silent_for)), WAIT);
        }
    }

    /// As this Node stops, for SIGTERM or a failed Shard, before its Shards close
    /// (`thoth-ng-6xc9.56`): each Primary Replica its Catalog places here, at cluster level
    /// 0.0.4, of an active Collection of more than one Replica whose In-sync set holds another
    /// member gets as its Primary Replica the member with the least Indexing lag of those that
    /// answer ([`Self::replace_primary`], cause `node_stopping`), all at once, each on a thread
    /// of its own, within [`STOPPING_WAIT`]. A Shard failed or not open is
    /// [`Self::replace_stuck`]'s, `shard_failed`. The Shard takes writes meanwhile. One not
    /// changed, refused or late, waits for the Leader to count this Node down once it has
    /// exited, as before. Blocking.
    ///
    /// Each of its Secondary Replicas in an In-sync set holding more than `min_in_sync` members
    /// leaves it at the same time (`thoth-ng-6xc9.90`, [`Self::leave_stopping`]). Each Replica
    /// gone, its change applied here so that it serves no more, tells the Primary Replica the
    /// change left the Shard with ([`Self::tell_left`]): that one acknowledges writes without it
    /// at once, or, named in its place, takes the role without waiting out the lease it granted
    /// it nor a Catalog window (`thoth-ng-6xc9.91`). A Primary Replica tells it only if it took
    /// the role, so waited out the leases of the one before it; untold, it waits as before.
    pub(super) fn replace_stopping(&self) {
        let (catalog, here, start) = (self.catalog.snapshot(), self.node_id(), Instant::now());
        if !catalog.at_least(Level(0, 0, 4)) {
            return;
        }
        let not_open = self.not_open();
        let active = catalog.collections.iter();
        let replicated = active.filter(|c| c.state == CollectionState::Active && c.replicas > 1);
        let shards: Vec<_> = (replicated.flat_map(|c| (0..c.shards.len()).map(move |at| (c, at))))
            .filter(|(c, at)| c.shards[*at].in_sync.contains(&here))
            .collect();
        // A Secondary Replica leaves its set too, unless that takes it below `min_in_sync`
        // (`thoth-ng-6xc9.90`).
        let (led, followed): (Vec<_>, Vec<_>) = (shards.into_iter())
            .filter(|(c, at)| {
                let s = &c.shards[*at];
                let failed =
                    (not_open.iter()).any(|n| n.collection_id == c.id && n.shard == s.shard_id);
                match holds_primary(s, here) {
                    true => s.in_sync.len() > 1 && !failed,
                    false => s.in_sync.len() > c.min_in_sync as usize,
                }
            })
            .partition(|(c, at)| holds_primary(&c.shards[*at], here));
        if led.is_empty() && followed.is_empty() {
            return;
        }
        let (until, catalog) = (start + STOPPING_WAIT, &catalog);
        let runtime = || {
            tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .expect("a runtime for a change of the Node stopping")
        };
        let (replaced, left) = std::thread::scope(|scope| {
            let thread = || std::thread::Builder::new().name("thoth-stopping".into());
            let replacing: Vec<_> = (led.iter().copied())
                .map(|(c, at)| {
                    let replace = move || {
                        let rt = runtime();
                        let s = &c.shards[at];
                        // Given up only by a Replica that took the role, so waited out the
                        // leases the one before held (CL12).
                        let took = self.service.shard(c.identity(at)).is_ok_and(|h| {
                            let held = h.shard.replica();
                            held.role == ReplicaRole::PrimaryReplica
                                && held.primary_term == s.primary_term
                        });
                        let others = (s.in_sync.iter().copied()).filter(|n| *n != here);
                        let others = others.collect();
                        let node = self.least_lagging(&rt, catalog, c.identity(at), &others);
                        let wait = until.saturating_duration_since(Instant::now());
                        let replaced = node.filter(|node| {
                            self.replace_primary((c, at), *node, ("node_stopping", None), wait)
                        });
                        if let Some(node) = replaced.filter(|_| took) {
                            self.tell_left(&rt, (c, at), node, s.primary_term, until);
                        }
                        replaced.is_some()
                    };
                    let replacing = thread().spawn_scoped(scope, replace);
                    replacing.expect("a thread for a change of Primary Replica")
                })
                .collect();
            let leaving: Vec<_> = (followed.iter().copied())
                .map(|(c, at)| {
                    let leave = move || self.leave_stopping(&runtime(), (c, at), until);
                    let leaving = thread().spawn_scoped(scope, leave);
                    leaving.expect("a thread for a removal from an In-sync set")
                })
                .collect();
            let done = |threads: Vec<std::thread::ScopedJoinHandle<'_, bool>>| {
                let done = threads.into_iter().map(|t| t.join().unwrap_or(false));
                done.filter(|done| *done).count()
            };
            (done(replacing), done(leaving))
        });
        let seconds = start.elapsed().as_secs_f64();
        tracing::info!(
            replaced,
            of = led.len(),
            left,
            of_in_sync = followed.len(),
            seconds,
            "the Node stopping had its Primary Replicas replaced and left the In-sync sets of its Secondary Replicas, its Shards close now"
        );
    }

    /// One look, on any Node, at each Primary Replica it holds of a Collection of more than one
    /// Replica whose In-sync set holds another member, at cluster level 0.0.4, all probed at
    /// once: one whose Shard did not open or failed since ([`Coordinator::not_open`]), or whose
    /// writer answers its probe failed, has failed; one whose writer does not answer it within
    /// `every`, the looks' period, and has finished no step for `server.primary_replica_timeout`
    /// (`Shard::since_writer_progress`) has stalled. Either gets as its Primary Replica the
    /// member with the least Indexing lag of those that answer ([`Self::replace_primary`]);
    /// this Node counts no Node down, so one that does not answer is not named. A writer slow to
    /// answer, its syncs slow under load or many steps queued before the probe, is making
    /// progress, and keeps its place (`thoth-ng-6xc9.99`). The whole timeout, as for a Node
    /// silent to the Leader, not half of it: on a loaded machine one sync took up to 5 s. The
    /// one named waits out the lease it granted, which this Node stopped having it grant once
    /// the writer had finished no step for the timeout less a lease and the drift bound
    /// (`Self::heartbeat_from`, `thoth-ng-6xc9.115`): out by now, so the writes are taken again
    /// about the timeout after the stall, and a Catalog window. A writer that
    /// failed then stops the Server, as a call finding it so does. A Replica not open yet, or
    /// not made the Primary Replica yet, is its reconcile's.
    fn replace_stuck(&self, rt: &tokio::runtime::Runtime, every: Duration) {
        let (catalog, here) = (self.catalog.snapshot(), self.node_id());
        if !catalog.at_least(Level(0, 0, 4)) {
            return;
        }
        let (timeout, not_open) = (self.server.primary_replica_timeout, self.not_open());
        let active = catalog.collections.iter();
        let replicated = active.filter(|c| c.state == CollectionState::Active && c.replicas > 1);
        let led = (replicated.flat_map(|c| (0..c.shards.len()).map(move |at| (c, at)))).filter(
            |(c, at)| holds_primary(&c.shards[*at], here) && c.shards[*at].in_sync.len() > 1,
        );
        let probes = led.map(|(c, at)| {
            let shard = c.shards[at].shard_id;
            let failed = (not_open.iter()).any(|n| n.collection_id == c.id && n.shard == shard);
            let host = (self.service.shard(c.identity(at)).ok())
                .filter(|h| h.shard.replica().role == ReplicaRole::PrimaryReplica);
            async move {
                let stalled = |host: &ShardHost| {
                    let stalled = host.shard.since_writer_progress();
                    (stalled >= timeout).then_some(("writer_stalled", Some(stalled), None))
                };
                let stuck = match host {
                    _ if failed => Some(("shard_failed", None, None)),
                    None => None,
                    // Seen stalled before the probe's wait or after it, so within a period. Stalled
                    // already, the probe waits for nothing: it only tells a writer gone, which
                    // answers it at once, failed, from one stuck.
                    Some(host) => {
                        let wait = stalled(&host).map_or(every, |_| Duration::ZERO);
                        match tokio::time::timeout(wait, host.shard.probe_writer()).await {
                            Ok(Ok(())) => None,
                            Ok(Err(e)) => Some(("shard_failed", None, Some(e))),
                            Err(_) => stalled(&host),
                        }
                    }
                };
                ((c, at), stuck)
            }
        });
        for ((c, at), stuck) in rt.block_on(futures_util::future::join_all(probes)) {
            let Some((cause, stalled, failure)) = stuck else {
                continue;
            };
            let s = &c.shards[at];
            let others = (s.in_sync.iter().copied()).filter(|n| *n != here).collect();
            if let Some(node) = self.least_lagging(rt, &catalog, c.identity(at), &others) {
                self.replace_primary((c, at), node, (cause, stalled), WAIT);
            }
            if let Some(e) = failure {
                self.failed(c, at, append_error(e));
            }
        }
    }

    /// Of `members`, Nodes holding an in-sync Replica of Shard `identity`, the one whose
    /// Replica answers the least Indexing lag within [`LAG_WAIT`], the lowest Node id breaking
    /// ties; none when none answers. All asked at once.
    fn least_lagging(
        &self,
        rt: &tokio::runtime::Runtime,
        catalog: &crate::catalog::Catalog,
        identity: ShardIdentity,
        members: &BTreeSet<Uuid>,
    ) -> Option<Uuid> {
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
        answered.min().map(|(_, node)| node)
    }

    /// Proposes Node `node`, in the In-sync set of Shard `at` of `c`, as its Primary Replica
    /// under the next Primary term, the one before unavailable for `cause`, for `unavailable`
    /// if known, waiting up to `wait` for the commit; whether it is committed.
    /// Refused, as when a removal from the set committed first, or not known to be committed,
    /// the next look proposes one again while it is unavailable. The Leader's own reconcile
    /// follows the change on its thread, so a promotion here waits out its lease off this one.
    fn replace_primary(
        &self,
        (c, at): (&Collection, usize),
        node: Uuid,
        (cause, unavailable): (&'static str, Option<Duration>),
        wait: Duration,
    ) -> bool {
        let s = &c.shards[at];
        let (shard, primary_term) = (s.shard_id, s.primary_term);
        let replaced = s.primary_replica.map(|p| p.to_string()).unwrap_or_default();
        let change = Change::ReplacePrimaryReplica {
            id: c.id,
            shard,
            node,
            primary_term,
        };
        let why = match cause {
            "node_down" => "its Node silent past server.primary_replica_timeout",
            "node_stopping" => "its Node stopping",
            "writer_stalled" => "its writer finished no step for server.primary_replica_timeout on a Node that is up",
            _ => "its Shard failed on a Node that is up",
        };
        let next = match cause {
            "node_stopping" => "the Leader replaces it once it counts this Node down",
            _ => "proposed again at the next look while its Primary Replica is unavailable",
        };
        let unavailable_ms = unavailable.map(|d| d.as_millis() as u64);
        match self.catalog.commit_within(change, wait) {
            Ok(_) => {
                let primary_term = primary_term + 1;
                tracing::warn!(collection_id = %c.id, shard, %node, replaced, primary_term, unavailable_ms, cause, "a Shard's Primary Replica, {why}, is replaced by a Replica of its In-sync set");
                let labels = [("collection", c.id.to_string()), ("cause", cause.into())];
                metrics::counter!(PRIMARY_REPLICA_CHANGES, &labels).increment(1);
                true
            }
            Err(CatalogError::Refused(why)) => {
                tracing::info!(collection_id = %c.id, shard, %node, replaced, why, "a change of Primary Replica is refused");
                false
            }
            Err(e) => {
                tracing::warn!(collection_id = %c.id, shard, %node, replaced, cause = %e, "a change of Primary Replica is not known to be committed: {next}");
                false
            }
        }
    }
}

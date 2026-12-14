//! A Replica's leases, on its Shard's monotonic clock (clustering design section 9.3, CL12):
//! those the other members of its In-sync set grant it as the Primary Replica, which it answers
//! gets under, and the last one it granted as a Secondary Replica, which it waits out before it
//! becomes the Primary Replica. A step of the wall clock moves none of them.
use super::Shard;
use crate::manifest::ReplicaRole;
use std::collections::HashMap;
use std::sync::MutexGuard;
use std::time::Duration;

pub(super) struct Leases {
    /// By grantor, when the lease it grants this Replica runs out, and when it last renewed it.
    held: HashMap<u128, Held>,
    /// When this Replica opened, or last became the Primary Replica: a grantor that renewed
    /// none since has been silent since then.
    since: u64,
    /// When this Replica last granted a lease: its open until it grants one, as it may have
    /// granted one just before.
    granted: u64,
    /// A promotion waits out the last lease granted: none is granted meanwhile.
    promoting: bool,
}

#[derive(Default)]
struct Held {
    until: u64,
    renewed: u64,
}

impl Leases {
    /// The leases of a Shard opened at `now`.
    pub(super) fn opened(now: u64) -> Self {
        Self {
            held: HashMap::new(),
            since: now,
            granted: now,
            promoting: false,
        }
    }
}

impl Shard {
    fn leases(&self) -> MutexGuard<'_, Leases> {
        self.leases.lock().unwrap_or_else(|p| p.into_inner())
    }

    /// Renews the lease `grantor` grants this Replica, the Primary Replica: it runs out `length`
    /// past `stamp`, a monotonic reading of this Shard's clock under `epoch`, taken before the
    /// grantor granted it. One that runs out later is kept; a stamp of another epoch, as one
    /// read before a restart, or ahead of the clock extends nothing. The grantor is heard from
    /// all the same ([`Self::silent_for`]).
    pub fn renew_lease(&self, grantor: u128, epoch: u64, stamp: u64, length: Duration) {
        let now = self.shared.clock.monotonic_ms();
        let mut leases = self.leases();
        let held = leases.held.entry(grantor).or_default();
        held.renewed = now;
        if epoch == self.shared.clock.monotonic_epoch() && stamp <= now {
            held.until = held
                .until
                .max(stamp.saturating_add(length.as_millis() as u64));
        }
    }

    /// Whether each of `grantors` grants this Replica a lease that has not run out, by this
    /// Shard's monotonic clock: the Primary Replica answers gets only then. None asked, it is.
    pub fn leased_by(&self, grantors: impl IntoIterator<Item = u128>) -> bool {
        let now = self.shared.clock.monotonic_ms();
        let leases = self.leases();
        let holds = |g: u128| leases.held.get(&g).is_some_and(|h| now < h.until);
        grantors.into_iter().all(holds)
    }

    /// How long `grantor` has been silent: zero while the lease it grants this Replica holds,
    /// else since it ran out or `grantor` last renewed it, whichever is later, or since this
    /// Replica opened or became the Primary Replica if it renewed none since.
    pub fn silent_for(&self, grantor: u128) -> Duration {
        let now = self.shared.clock.monotonic_ms();
        let leases = self.leases();
        let held = leases.held.get(&grantor);
        let heard = held.map_or(leases.since, |h| h.until.max(h.renewed));
        Duration::from_millis(now.saturating_sub(heard))
    }

    /// Grants a lease from now, as a Secondary Replica: whether it does. Neither the Primary
    /// Replica nor one waiting out its last lease ([`Self::wait_out_lease`]) grants one.
    pub fn grant_lease(&self) -> bool {
        let mut leases = self.leases();
        let grants = !leases.promoting && self.replica().role == ReplicaRole::SecondaryReplica;
        if grants {
            leases.granted = leases.granted.max(self.shared.clock.monotonic_ms());
        }
        grants
    }

    /// Waits until the last lease this Replica granted has run out: `span`, its length and the
    /// drift bound, past when it granted it, by this Shard's monotonic clock, or past its open
    /// if it granted none since, as it may have granted one just before; or until `given_up`
    /// says the Replica it granted it to answers nothing more: whether that ended it. It grants
    /// none from then until [`Self::set_replica`] makes it a Secondary Replica again. Blocking.
    pub fn wait_out_lease(&self, span: Duration, given_up: impl Fn() -> bool) -> bool {
        let until = {
            let mut leases = self.leases();
            leases.promoting = true;
            leases.granted.saturating_add(span.as_millis() as u64)
        };
        // Polled, so a test's clock moved by hand ends it too.
        loop {
            if given_up() {
                return true;
            }
            let now = self.shared.clock.monotonic_ms();
            if now >= until {
                return false;
            }
            std::thread::sleep(Duration::from_millis((until - now).min(10)));
        }
    }

    /// A change of role from `from` to `to` ([`Self::set_replica`]): a Secondary Replica
    /// grants leases again, and a new Primary Replica counts the leases it holds from now.
    pub(super) fn lease_role(&self, from: ReplicaRole, to: ReplicaRole) {
        let mut leases = self.leases();
        match (from, to) {
            (_, ReplicaRole::SecondaryReplica) => leases.promoting = false,
            (ReplicaRole::SecondaryReplica, ReplicaRole::PrimaryReplica) => {
                leases.held.clear();
                leases.since = self.shared.clock.monotonic_ms();
            }
            (ReplicaRole::PrimaryReplica, ReplicaRole::PrimaryReplica) => {}
        }
    }
}

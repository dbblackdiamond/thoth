//! Bounded freshness for searches (replication design section 6, "How to establish and check the
//! bound"; INVARIANTS.md RS9; checked first in `spec/freshness`). Each Replica asks its Shard's
//! Primary Replica for a Confirmation at an interval (a probe), noting the asking on its own
//! clock, one that counts suspended time ([`BootClock`]). The Primary Replica answers with a read
//! position from a Read barrier of the probe's own (`Replica::confirm`). The Replica keeps a few
//! Confirmations ([`Freshness`]), and answers an unflagged search only under one asked for within
//! the Freshness bound, less a clock margin, whose position it has applied and whose Seq its view
//! covers ([`Freshness::check`]). Nothing else renews one: a Replication heartbeat carries no
//! Confirmation.
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, VecDeque};
use std::hash::BuildHasher;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::Duration;
use thoth_engine::clock::Clock;
use thoth_engine::log::AppliedPosition;
use thoth_format::EntryId;

/// A clock that counts the time its Node spends suspended, so a Confirmation never looks younger
/// than it is after a suspension: Linux's `CLOCK_BOOTTIME`, and macOS's `CLOCK_MONOTONIC`, which
/// counts the time asleep. Not `std::time::Instant`, which reads `CLOCK_MONOTONIC` on Linux and
/// `CLOCK_UPTIME_RAW` on macOS, neither of which does.
///
/// shortcut: on other Unix targets it reads `CLOCK_MONOTONIC` too, which may not count the time
/// suspended there; pick each target's clock once Thoth runs on one (thoth-ng-5eyq.26).
///
/// Its [`Clock::now_ms`] counts from the boot, not the Unix epoch: only ages are read from it,
/// and never against another Node's.
#[derive(Debug, Default, Clone, Copy)]
pub struct BootClock;

impl Clock for BootClock {
    fn now_ms(&self) -> u64 {
        #[cfg(any(target_os = "linux", target_os = "android"))]
        const COUNTS_SUSPENDED: libc::clockid_t = libc::CLOCK_BOOTTIME;
        #[cfg(not(any(target_os = "linux", target_os = "android")))]
        const COUNTS_SUSPENDED: libc::clockid_t = libc::CLOCK_MONOTONIC;
        let mut now = libc::timespec {
            tv_sec: 0,
            tv_nsec: 0,
        };
        // SAFETY: `clock_gettime` fills the `timespec` it is given, a plain struct of numbers.
        let read = unsafe { libc::clock_gettime(COUNTS_SUSPENDED, &mut now) };
        assert_eq!(read, 0, "the clock that counts suspended time is read");
        now.tv_sec as u64 * 1_000 + now.tv_nsec as u64 / 1_000_000
    }
}

/// A probe's id: the number its Replica drew at its start, and the probe's count since. No
/// restart reuses one, so an answer to a probe sent before a restart matches none after it
/// (`spec/freshness`, `answer_from_before_restart`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct ProbeId {
    pub start: u64,
    pub n: u64,
}

/// The probes a Replica awaits at most: an older one's answer matches nothing.
const AWAITED: usize = 8;

/// The Confirmations a Replica keeps at most, so one its view covers is not pushed out by newer
/// ones ahead of the view (design section 6). Kept spaced by age within each Replica generation,
/// each but the generation's newest at least the bound over `HELD - 2` after the one of its
/// generation kept before it ([`Freshness::answered`]), so those kept span the bound at any
/// probe interval and the oldest leaves only once past it (up to two spacings sooner for each
/// other generation held, as just after an install); a view that covered one dropped for
/// the spacing falls back on the one before, at most that spacing older (0.48 s at the default
/// 30 s bound, so none is dropped at the default 1 s probes).
const HELD: usize = 64;

/// A Replica's Confirmations and the probes it awaits, since its start: dropped with the Replica,
/// so a restart holds none until a new probe is answered.
pub struct Freshness {
    clock: Arc<dyn Clock>,
    start: u64,
    inner: Mutex<Inner>,
}

#[derive(Default)]
struct Inner {
    next: u64,
    /// Each probe awaited and when it was asked, oldest first.
    awaited: VecDeque<(u64, u64)>,
    /// Oldest asked first.
    held: VecDeque<Confirmation>,
}

#[derive(Debug, Clone, Copy)]
struct Confirmation {
    asked_ms: u64,
    position: EntryId,
    /// The Replica generation it was answered under: one installed since drops it.
    generation: u64,
    /// The Seq of an applied prefix through `position`, once the Replica has applied through it:
    /// that of the first such prefix seen, which may be later than `position`'s own.
    seq: Option<u64>,
}

/// Why a Replica's view does not qualify for an unflagged search.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Stale {
    /// No Confirmation asked for within the bound.
    None,
    /// Confirmations within the bound, none applied through yet.
    Unapplied { position: EntryId },
    /// The view covers `covered`, short of `needed`, the least Seq a Confirmation within the
    /// bound maps to.
    Ahead { needed: u64, covered: u64 },
}

impl std::fmt::Display for Stale {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::None => f.write_str("it holds no Confirmation within the Freshness bound"),
            Self::Unapplied { position } => write!(
                f,
                "it has not applied through its Confirmation at entry {}.{} yet",
                position.primary_term, position.index
            ),
            Self::Ahead { needed, covered } => write!(
                f,
                "its Segments and Visibility generation cover Seq {covered}, short of Seq {needed} \
                 that its oldest Confirmation within the Freshness bound needs"
            ),
        }
    }
}

fn lock(inner: &Mutex<Inner>) -> MutexGuard<'_, Inner> {
    inner.lock().unwrap_or_else(PoisonError::into_inner)
}

/// [`Freshness::map`].
fn map(inner: &mut Inner, applied: Option<AppliedPosition>, generation: u64) {
    let Some((entry, seq)) = applied.and_then(|a| Some((a.entry?, a.seq))) else {
        return;
    };
    // Applied through its position: the Seq of that prefix, never of an earlier one.
    let through = |c: &&mut Confirmation| {
        c.generation == generation && c.seq.is_none() && entry >= c.position
    };
    for c in inner.held.iter_mut().filter(through) {
        c.seq = Some(seq);
    }
}

impl Freshness {
    /// A Replica's at its start, holding nothing, its probes numbered from a number drawn now,
    /// its Confirmations aged on `clock`.
    pub fn new(clock: Arc<dyn Clock>) -> Self {
        Self {
            clock,
            start: std::hash::RandomState::new().hash_one(0u8),
            inner: Mutex::default(),
        }
    }

    /// A new probe, asked now.
    pub fn ask(&self) -> ProbeId {
        let asked_ms = self.clock.now_ms();
        let mut inner = lock(&self.inner);
        let n = inner.next;
        inner.next += 1;
        if inner.awaited.len() == AWAITED {
            inner.awaited.pop_front();
        }
        inner.awaited.push_back((n, asked_ms));
        ProbeId {
            start: self.start,
            n,
        }
    }

    /// The Primary Replica answered probe `id` with the read position `position`, under Replica
    /// generation `generation`: a Confirmation, aged from the asking, if `id` is a probe this
    /// Replica still awaits since its start, kept spaced for checks within `within` (the
    /// Freshness bound less the clock margin, as [`Self::check`] is given). Whether it was.
    pub fn answered(
        &self,
        id: ProbeId,
        position: EntryId,
        generation: u64,
        within: Duration,
    ) -> bool {
        if id.start != self.start {
            return false;
        }
        let mut inner = lock(&self.inner);
        let Some(at) = inner.awaited.iter().position(|(n, _)| *n == id.n) else {
            return false;
        };
        let (_, asked_ms) = inner.awaited.remove(at).expect("found");
        let at = inner.held.partition_point(|c| c.asked_ms <= asked_ms);
        inner.held.insert(
            at,
            Confirmation {
                asked_ms,
                position,
                generation,
                seq: None,
            },
        );
        // HELD - 1 spacings past the oldest pass `within`, so it is popped only once expired.
        let apart = within.as_millis().div_ceil(HELD as u128 - 2) as u64;
        // Spaced within each Replica generation, its newest kept: one generation's never pushes
        // out another's.
        let newest: BTreeMap<u64, usize> = (inner.held.iter().enumerate())
            .map(|(i, c)| (c.generation, i))
            .collect();
        let (mut i, mut kept) = (0, BTreeMap::new());
        inner.held.retain(|c| {
            let last = kept.get(&c.generation);
            let keep = newest[&c.generation] == i || last.is_none_or(|k| c.asked_ms >= k + apart);
            if keep {
                kept.insert(c.generation, c.asked_ms);
            }
            i += 1;
            keep
        });
        if inner.held.len() > HELD {
            inner.held.pop_front();
        }
        true
    }

    /// Whether a view of Replica generation `generation`, whose Segments and Visibility
    /// generation both cover Seq `covered`, may answer an unflagged search now, its Shard applied
    /// through `applied`: under a Confirmation asked for no more than `within` ago (the Freshness
    /// bound less the clock margin), on this Replica's clock, of that generation, whose position
    /// the Shard has applied through, mapped then to the Seq of the prefix applied, and which
    /// `covered` reaches. The youngest such Confirmation's age, or why none qualifies.
    /// Confirmations past `within` qualify nothing but are kept, up to [`HELD`] spaced, for the
    /// age a stale answer reports ([`Self::covered_age`]); those of another generation are kept,
    /// for a search through that generation's view, as one still holding the generation an
    /// install replaced must not drop the new one's.
    pub fn check(
        &self,
        applied: Option<AppliedPosition>,
        generation: u64,
        covered: u64,
        within: Duration,
    ) -> Result<Duration, Stale> {
        let now = self.clock.now_ms();
        let within = within.as_millis() as u64;
        let mut inner = lock(&self.inner);
        map(&mut inner, applied, generation);
        let live = |c: &&Confirmation| now.saturating_sub(c.asked_ms) <= within;
        let of = || (inner.held.iter()).filter(|c| c.generation == generation && live(c));
        if let Some(c) = of().rev().find(|c| c.seq.is_some_and(|s| s <= covered)) {
            return Ok(Duration::from_millis(now.saturating_sub(c.asked_ms)));
        }
        let needed = of().filter_map(|c| c.seq).min();
        Err(match (needed, of().next()) {
            (Some(needed), _) => Stale::Ahead { needed, covered },
            (None, Some(c)) => Stale::Unapplied {
                position: c.position,
            },
            (None, None) => Stale::None,
        })
    }

    /// The age of the youngest Confirmation of Replica generation `generation` that a view
    /// covering Seq `covered` covers, the Shard applied through `applied`, however old: what a
    /// search answered stale reports (INVARIANTS.md RS10), as the answer holds every write the
    /// Primary Replica had committed when it was asked. `None` when the view covers none held:
    /// none answered since this Replica's start or of that generation, none applied through, or
    /// the view short of each one's Seq.
    pub fn covered_age(
        &self,
        applied: Option<AppliedPosition>,
        generation: u64,
        covered: u64,
    ) -> Option<Duration> {
        let now = self.clock.now_ms();
        let mut inner = lock(&self.inner);
        map(&mut inner, applied, generation);
        let c = (inner.held.iter().rev())
            .find(|c| c.generation == generation && c.seq.is_some_and(|s| s <= covered))?;
        Some(Duration::from_millis(now.saturating_sub(c.asked_ms)))
    }

    /// Maps each Confirmation of Replica generation `generation` whose position the Shard has
    /// applied through, as that generation's `applied` says, to that prefix's Seq, if not mapped
    /// yet: called as soon as the Replica applied through a new one, so it maps to a Seq little
    /// past its position's, which a view covers sooner.
    pub fn map(&self, applied: Option<AppliedPosition>, generation: u64) {
        map(&mut lock(&self.inner), applied, generation);
    }

    /// The age of the youngest Confirmation held, whether it qualifies or not: what the metrics
    /// report.
    pub fn age(&self) -> Option<Duration> {
        let now = self.clock.now_ms();
        let newest = lock(&self.inner).held.back().map(|c| c.asked_ms)?;
        Some(Duration::from_millis(now.saturating_sub(newest)))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use thoth_engine::clock::ManualClock;

    const BOUND: Duration = Duration::from_secs(10);

    fn entry(index: u64) -> EntryId {
        EntryId {
            primary_term: 1,
            index,
        }
    }

    fn applied(index: u64, seq: u64) -> Option<AppliedPosition> {
        Some(AppliedPosition {
            entry: Some(entry(index)),
            seq,
            logical_time_ms: 0,
        })
    }

    fn at(ms: u64) -> (Arc<ManualClock>, Freshness) {
        let clock = Arc::new(ManualClock::new(ms));
        let freshness = Freshness::new(Arc::clone(&clock) as Arc<dyn Clock>);
        (clock, freshness)
    }

    /// A Confirmation is aged from the asking: an answer that comes past the bound qualifies
    /// nothing, and one that comes late within it is as old as its probe.
    #[test]
    fn an_answer_delayed_past_the_bound_qualifies_nothing() {
        let (clock, freshness) = at(1_000);
        let late = freshness.ask();
        clock.advance(BOUND + Duration::from_millis(1));
        assert!(
            freshness.answered(late, entry(5), 0, BOUND),
            "still awaited"
        );
        let checked = freshness.check(applied(5, 50), 0, 50, BOUND);
        assert_eq!(
            checked,
            Err(Stale::None),
            "a late answer restarted the clock"
        );
        let delayed = freshness.ask();
        clock.advance(Duration::from_secs(4));
        assert!(freshness.answered(delayed, entry(6), 0, BOUND));
        assert_eq!(
            freshness.check(applied(6, 60), 0, 60, BOUND),
            Ok(Duration::from_secs(4))
        );
        clock.advance(Duration::from_secs(6) + Duration::from_millis(1));
        assert_eq!(
            freshness.check(applied(6, 60), 0, 60, BOUND),
            Err(Stale::None)
        );
    }

    /// A restart is a new `Freshness`: it holds nothing, and an answer to a probe sent before it
    /// matches none of its probes, though the count of probes starts again.
    #[test]
    fn an_answer_to_a_probe_sent_before_a_restart_qualifies_nothing() {
        let (clock, before) = at(0);
        let old = before.ask();
        assert!(before.answered(old, entry(3), 0, BOUND));
        let old = before.ask();
        let after = Freshness::new(Arc::clone(&clock) as Arc<dyn Clock>);
        assert_eq!(after.check(applied(3, 30), 0, 30, BOUND), Err(Stale::None));
        let _ = after.ask();
        let new = after.ask();
        assert_eq!(new.n, old.n, "the count starts again");
        assert!(
            !after.answered(old, entry(3), 0, BOUND),
            "matched a probe of before"
        );
        assert_eq!(after.check(applied(3, 30), 0, 30, BOUND), Err(Stale::None));
        assert!(after.answered(new, entry(4), 0, BOUND));
        assert!(!after.answered(new, entry(4), 0, BOUND), "answered twice");
        assert!(after.check(applied(4, 40), 0, 40, BOUND).is_ok());
    }

    /// A Confirmation maps to a Seq only once its position is applied, at the Seq of that prefix:
    /// a view covering an earlier Applied position's Seq does not qualify.
    #[test]
    fn a_confirmation_maps_to_a_seq_only_once_applied_through_its_position() {
        let (_, freshness) = at(0);
        let id = freshness.ask();
        assert!(freshness.answered(id, entry(10), 0, BOUND));
        // Applied through entry 8, at Seq 80, and the view covers it: not through entry 10.
        let unapplied = freshness.check(applied(8, 80), 0, 80, BOUND);
        assert_eq!(
            unapplied,
            Err(Stale::Unapplied {
                position: entry(10)
            })
        );
        // Applied through entry 12, at Seq 95: the view must cover 95.
        let ahead = freshness.check(applied(12, 95), 0, 90, BOUND);
        assert_eq!(
            ahead,
            Err(Stale::Ahead {
                needed: 95,
                covered: 90
            })
        );
        assert!(freshness.check(applied(12, 95), 0, 95, BOUND).is_ok());
        // Mapped once: a later prefix does not move it.
        assert!(freshness.check(applied(14, 120), 0, 95, BOUND).is_ok());
    }

    /// A newer Confirmation ahead of the view leaves an older one it covers usable until that
    /// one expires; then the view does not qualify.
    #[test]
    fn an_older_confirmation_the_view_covers_qualifies_until_it_expires() {
        let (clock, freshness) = at(0);
        let first = freshness.ask();
        assert!(freshness.answered(first, entry(5), 0, BOUND));
        assert!(freshness.check(applied(5, 50), 0, 50, BOUND).is_ok());
        clock.advance(Duration::from_secs(3));
        let second = freshness.ask();
        assert!(freshness.answered(second, entry(9), 0, BOUND));
        assert_eq!(
            freshness.check(applied(9, 90), 0, 50, BOUND),
            Ok(Duration::from_secs(3)),
            "the older one, three seconds old"
        );
        assert_eq!(
            freshness.check(applied(9, 90), 0, 90, BOUND),
            Ok(Duration::ZERO)
        );
        clock.advance(Duration::from_secs(7) + Duration::from_millis(1));
        let expired = freshness.check(applied(9, 90), 0, 50, BOUND);
        assert_eq!(
            expired,
            Err(Stale::Ahead {
                needed: 90,
                covered: 50
            })
        );
    }

    /// A Confirmation qualifies only a view of the Replica generation it was answered under; a
    /// check through another generation's view, as a search still holding the generation an
    /// install replaced makes, neither maps it by that generation's Seqs nor drops it.
    #[test]
    fn a_confirmation_qualifies_only_the_views_of_its_own_replica_generation() {
        let (_, freshness) = at(0);
        let id = freshness.ask();
        assert!(freshness.answered(id, entry(5), 0, BOUND));
        assert_eq!(
            freshness.check(applied(5, 50), 1, 50, BOUND),
            Err(Stale::None)
        );
        // Generation 1 installed and probed; a search still through generation 0's view, its
        // Shard applied further.
        let id = freshness.ask();
        assert!(freshness.answered(id, entry(5), 1, BOUND));
        assert!(freshness.check(applied(9, 90), 0, 90, BOUND).is_ok());
        assert!(freshness.check(applied(5, 50), 1, 50, BOUND).is_ok());
    }

    /// A Replica whose clock runs slow measures a Confirmation younger than it is: a search sent
    /// more than the bound after a write the Confirmation misses is answered stale without the
    /// clock margin, and refused with it (`spec/freshness`, `slow_clock`, `slow_clock_margin`).
    #[test]
    fn a_replica_clock_running_slow_answers_stale_without_the_margin_and_not_with_it() {
        // The client's clock, the reference, and the Replica's, losing 1 ms in 1,000.
        let (replica, freshness) = at(0);
        let slow = |reference_ms: u64| replica.set(reference_ms - reference_ms / 1_000);
        // Asked at 0; the Primary Replica's commit when the probe arrived is entry 5, Seq 50, and
        // a write it acknowledges right after, at Seq 51, is in none of it.
        let id = freshness.ask();
        assert!(freshness.answered(id, entry(5), 0, BOUND));
        freshness.map(applied(5, 50), 0);
        // A search sent 1 ms past the bound after that write, on a view through Seq 50.
        let sent = BOUND.as_millis() as u64 + 1;
        slow(sent);
        let stale = freshness.check(applied(6, 51), 0, 50, BOUND);
        assert!(stale.is_ok(), "the slow clock went unseen: {stale:?}");
        let margin = Duration::from_millis(sent / 1_000);
        let refused = freshness.check(applied(6, 51), 0, 50, BOUND - margin);
        assert_eq!(refused, Err(Stale::None));
    }

    /// thoth-ng-5eyq.12: past the bound a view qualifies nothing, and the age a stale answer
    /// reports is that of the youngest Confirmation the view covers, however old: not of a
    /// younger one ahead of the view, nor of another Replica generation; none before any is
    /// answered. It fails with expired Confirmations dropped by a check, as before.
    #[test]
    fn a_stale_answer_reports_the_youngest_confirmation_its_view_covers_however_old() {
        let (clock, freshness) = at(0);
        assert_eq!(freshness.covered_age(applied(5, 50), 0, 50), None);
        let first = freshness.ask();
        assert!(freshness.answered(first, entry(5), 0, BOUND));
        freshness.map(applied(5, 50), 0);
        clock.advance(Duration::from_secs(3));
        let second = freshness.ask();
        assert!(freshness.answered(second, entry(9), 0, BOUND));
        freshness.map(applied(9, 90), 0);
        clock.advance(BOUND + Duration::from_secs(1));
        assert_eq!(
            freshness.check(applied(9, 90), 0, 90, BOUND),
            Err(Stale::None)
        );
        // Through a view covering Seq 90, the second; through one short of it, the first.
        let after_check = freshness.covered_age(applied(9, 90), 0, 90);
        assert_eq!(after_check, Some(BOUND + Duration::from_secs(1)));
        let short = freshness.covered_age(applied(9, 90), 0, 89);
        assert_eq!(short, Some(BOUND + Duration::from_secs(4)));
        assert_eq!(freshness.covered_age(applied(9, 90), 0, 49), None);
        assert_eq!(freshness.covered_age(applied(9, 90), 1, 90), None);
    }

    /// thoth-ng-5eyq.26.2: probed every hundredth of the bound, more often than [`HELD`]
    /// Confirmations span it, a Replica whose view stays behind keeps the one Confirmation the
    /// view covers until it expires, and the newest besides. It fails with the Confirmations
    /// counted, the oldest pushed out by the 64th after it, 6.4 s into a 10 s bound.
    #[test]
    fn probes_closer_than_held_span_keep_a_covered_confirmation_until_it_expires() {
        let (clock, freshness) = at(0);
        let first = freshness.ask();
        assert!(freshness.answered(first, entry(5), 0, BOUND));
        freshness.map(applied(5, 50), 0);
        // Every 100 ms a Confirmation, applied through at once, ahead of a view held at Seq 50.
        for i in 1..=99 {
            clock.advance(Duration::from_millis(100));
            let id = freshness.ask();
            assert!(freshness.answered(id, entry(5 + i), 0, BOUND));
            let behind = freshness.check(applied(5 + i, 50 + i), 0, 50, BOUND);
            assert_eq!(behind, Ok(Duration::from_millis(100 * i)), "probe {i}");
            let newest = freshness.check(applied(5 + i, 50 + i), 0, 50 + i, BOUND);
            assert_eq!(newest, Ok(Duration::ZERO), "probe {i}");
        }
        clock.advance(Duration::from_millis(101));
        let expired = freshness.check(applied(104, 149), 0, 50, BOUND);
        assert!(
            matches!(expired, Err(Stale::Ahead { covered: 50, .. })),
            "{expired:?}"
        );
    }

    /// thoth-ng-5eyq.26.2: the spacing runs within each Replica generation, so a generation's
    /// first Confirmation is kept however soon after the last of the generation before, and a
    /// view of the new generation covering it, not the newer one ahead of it, qualifies. It fails
    /// with one chain across generations: generation 1's first dropped for coming 50 ms after
    /// generation 0's, within the 162 ms spacing of a 10 s bound.
    #[test]
    fn each_replica_generation_keeps_its_first_confirmation_beside_the_last_of_the_one_before() {
        let (clock, freshness) = at(0);
        let last = freshness.ask();
        assert!(freshness.answered(last, entry(5), 0, BOUND));
        freshness.map(applied(5, 50), 0);
        // Generation 1 installed: its first Confirmation applied through, then one ahead.
        clock.advance(Duration::from_millis(50));
        let first = freshness.ask();
        assert!(freshness.answered(first, entry(6), 1, BOUND));
        freshness.map(applied(6, 60), 1);
        clock.advance(Duration::from_millis(50));
        let ahead = freshness.ask();
        assert!(freshness.answered(ahead, entry(9), 1, BOUND));
        let covered = freshness.check(applied(9, 90), 1, 60, BOUND);
        assert_eq!(covered, Ok(Duration::from_millis(50)));
        let before = freshness.check(applied(5, 50), 0, 50, BOUND);
        assert_eq!(before, Ok(Duration::from_millis(100)));
    }

    /// The suspended-time clock moves forward, in milliseconds.
    #[test]
    fn the_boot_clock_moves_forward() {
        let (a, b) = (BootClock.now_ms(), {
            std::thread::sleep(Duration::from_millis(20));
            BootClock.now_ms()
        });
        assert!(b >= a + 15, "{a} then {b}");
    }
}

//! Time behind a trait, so seal age, Op id retention and leases can be tested without waiting.
use std::collections::hash_map::RandomState;
use std::hash::BuildHasher;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::OnceLock;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

pub trait Clock: Send + Sync {
    /// Milliseconds since the Unix epoch.
    fn now_ms(&self) -> u64;
    /// Milliseconds on a clock no step of the wall clock moves, from a start of its own: a
    /// reading compares only with another of the same [`Self::monotonic_epoch`].
    fn monotonic_ms(&self) -> u64;
    /// Names the run of readings [`Self::monotonic_ms`] belongs to: random per process for the
    /// system's, so a reading from another process, as one from before a restart, is never
    /// taken for one of this one.
    fn monotonic_epoch(&self) -> u64;
}

fn random() -> u64 {
    // Seeded from the OS per thread, and moved on per instance.
    RandomState::new().hash_one(())
}

#[derive(Debug, Default, Clone, Copy)]
pub struct SystemClock;

impl Clock for SystemClock {
    fn now_ms(&self) -> u64 {
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map_or(0, |d| d.as_millis() as u64)
    }

    /// Since boot, counting a suspend as the wall clock does, so a lease never outlasts one.
    #[cfg(target_os = "linux")]
    fn monotonic_ms(&self) -> u64 {
        let mut t = libc::timespec {
            tv_sec: 0,
            tv_nsec: 0,
        };
        // SAFETY: `t` is a valid timespec for the call to fill; Linux has the clock since 2.6.39.
        unsafe { libc::clock_gettime(libc::CLOCK_BOOTTIME, &mut t) };
        t.tv_sec as u64 * 1000 + t.tv_nsec as u64 / 1_000_000
    }

    /// shortcut: `Instant` stops while the host sleeps, so a lease may outlast a sleep off
    /// Linux; read a clock that counts it if Nodes run there.
    #[cfg(not(target_os = "linux"))]
    fn monotonic_ms(&self) -> u64 {
        static START: OnceLock<std::time::Instant> = OnceLock::new();
        START
            .get_or_init(std::time::Instant::now)
            .elapsed()
            .as_millis() as u64
    }

    fn monotonic_epoch(&self) -> u64 {
        static EPOCH: OnceLock<u64> = OnceLock::new();
        *EPOCH.get_or_init(random)
    }
}

/// A clock that moves only when told to, its monotonic readings an epoch of their own.
#[derive(Debug)]
pub struct ManualClock {
    now_ms: AtomicU64,
    monotonic_ms: AtomicU64,
    epoch: u64,
}

impl ManualClock {
    /// Both readings at `now_ms`.
    pub fn new(now_ms: u64) -> Self {
        Self {
            now_ms: AtomicU64::new(now_ms),
            monotonic_ms: AtomicU64::new(now_ms),
            epoch: random(),
        }
    }

    /// Steps the wall clock to `now_ms`: the monotonic reading does not move.
    pub fn set(&self, now_ms: u64) {
        self.now_ms.store(now_ms, Ordering::Relaxed);
    }

    /// Moves both readings on by `by`.
    pub fn advance(&self, by: Duration) {
        // Relaxed: the values are the only shared state; readers need no ordering with other data.
        let by = by.as_millis() as u64;
        self.now_ms.fetch_add(by, Ordering::Relaxed);
        self.monotonic_ms.fetch_add(by, Ordering::Relaxed);
    }
}

impl Clock for ManualClock {
    fn now_ms(&self) -> u64 {
        self.now_ms.load(Ordering::Relaxed)
    }

    fn monotonic_ms(&self) -> u64 {
        self.monotonic_ms.load(Ordering::Relaxed)
    }

    fn monotonic_epoch(&self) -> u64 {
        self.epoch
    }
}

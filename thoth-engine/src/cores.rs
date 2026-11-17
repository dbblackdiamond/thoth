//! The Engine's CPU split (`cpu`): counted cores for index builds and for searches.
use crate::telemetry::{CORES_IN_USE, SEARCH_TURN_WAIT_SECONDS};
use metrics::{Gauge, Histogram};
use std::cell::Cell;
use std::sync::{Arc, Condvar, Mutex, MutexGuard};
use std::time::Instant;

/// A count of cores one kind of work may use at once, shared by every Shard of an Engine.
#[derive(Clone)]
pub(crate) struct Cores(Arc<Inner>);

struct Inner {
    free: Mutex<u32>,
    freed: Condvar,
    total: u32,
    gauge: Gauge,
    /// How long each `turn` waited for its core.
    waits: Histogram,
}

/// One core held until dropped.
pub(crate) struct Core(Arc<Inner>);

impl Inner {
    /// The free count; a panic while it was held left it consistent, as it never spans one.
    fn free(&self) -> MutexGuard<'_, u32> {
        self.free.lock().unwrap_or_else(|p| p.into_inner())
    }

    fn report(&self, free: u32) {
        self.gauge.set(f64::from(self.total - free));
    }
}

impl Drop for Core {
    fn drop(&mut self) {
        let mut free = self.0.free();
        *free += 1;
        self.0.report(*free);
        drop(free);
        self.0.freed.notify_one();
    }
}

thread_local! {
    /// Set while this thread holds a search's turn, so a search inside it takes no other.
    static SEARCHING: Cell<bool> = const { Cell::new(false) };
}

/// A search's turn on `cpu.max_searching_cores`, held until dropped on the thread that took
/// it: not `Send`, as the flag it clears is that thread's.
pub(crate) struct Turn(Option<Core>, std::marker::PhantomData<*const ()>);

impl Drop for Turn {
    fn drop(&mut self) {
        if self.0.take().is_some() {
            SEARCHING.with(|s| s.set(false));
        }
    }
}

/// Runs `f` on this thread as part of a search whose turn another thread holds (a hybrid
/// clause on a rerank reader): a search inside takes no turn of its own, so one hybrid search
/// holds one turn, and a reader never waits for a turn its caller holds.
pub(crate) fn in_turn<R>(f: impl FnOnce() -> R) -> R {
    struct Restore(bool);
    impl Drop for Restore {
        fn drop(&mut self) {
            SEARCHING.with(|s| s.set(self.0));
        }
    }
    let _restore = Restore(SEARCHING.with(|s| s.replace(true)));
    f()
}

impl Cores {
    pub fn new(total: u32, work: &'static str) -> Self {
        let gauge = metrics::gauge!(CORES_IN_USE, "work" => work);
        gauge.set(0.0);
        Self(Arc::new(Inner {
            free: Mutex::new(total),
            freed: Condvar::new(),
            total,
            gauge,
            waits: metrics::histogram!(SEARCH_TURN_WAIT_SECONDS),
        }))
    }

    /// A core if one is free now; never waits.
    pub fn try_take(&self) -> Option<Core> {
        let mut free = self.0.free();
        if *free == 0 {
            return None;
        }
        *free -= 1;
        self.0.report(*free);
        Some(Core(Arc::clone(&self.0)))
    }

    /// Up to `n` cores, as many as are free now.
    pub fn try_take_up_to(&self, n: usize) -> Vec<Core> {
        std::iter::from_fn(|| self.try_take()).take(n).collect()
    }

    /// Waits for a core, unless this thread is already inside a search's turn, and records the
    /// wait in `thoth_search_turn_wait_seconds`.
    pub fn turn(&self) -> Turn {
        if SEARCHING.with(|s| s.get()) {
            return Turn(None, std::marker::PhantomData);
        }
        let asked = Instant::now();
        let mut free = self.0.free();
        while *free == 0 {
            free = self.0.freed.wait(free).unwrap_or_else(|p| p.into_inner());
        }
        *free -= 1;
        self.0.report(*free);
        drop(free);
        self.0.waits.record(asked.elapsed().as_secs_f64());
        SEARCHING.with(|s| s.set(true));
        Turn(Some(Core(Arc::clone(&self.0))), std::marker::PhantomData)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_core_comes_back_when_dropped_and_a_nested_turn_takes_none() {
        let cores = Cores::new(1, "test");
        let held = cores.try_take().unwrap();
        assert!(cores.try_take().is_none());
        drop(held);
        let outer = cores.turn();
        let inner = cores.turn(); // would wait forever if it took a core
        assert!(inner.0.is_none());
        drop(inner);
        assert!(
            cores.try_take().is_none(),
            "the outer turn still holds its core"
        );
        drop(outer);
        assert_eq!(cores.try_take_up_to(3).len(), 1);
    }

    #[test]
    fn a_thread_in_another_threads_turn_takes_none_even_after_a_panic() {
        let cores = Cores::new(1, "test");
        let _outer = cores.turn();
        std::thread::scope(|s| {
            s.spawn(|| {
                // Would wait forever for the core the outer turn holds.
                let inner = in_turn(|| cores.turn());
                assert!(inner.0.is_none());
                drop(inner);
                let caught = std::panic::catch_unwind(|| in_turn(|| panic!("clause")));
                assert!(caught.is_err());
                assert!(!SEARCHING.with(|s| s.get()), "restored after the panic");
            });
        });
    }

    #[test]
    fn a_turn_waits_for_a_core_to_come_back() {
        let cores = Cores::new(1, "test");
        let held = cores.try_take().unwrap();
        let waiter = std::thread::spawn({
            let cores = cores.clone();
            move || drop(cores.turn())
        });
        std::thread::sleep(std::time::Duration::from_millis(50));
        assert!(!waiter.is_finished());
        drop(held);
        waiter.join().unwrap();
    }

    #[test]
    fn a_turn_waiting_behind_every_turn_records_its_wait() {
        let telemetry = crate::telemetry::Telemetry::new();
        let cores = telemetry.in_scope(|| Cores::new(1, "searching"));
        let held = cores.turn();
        let waiter = std::thread::spawn({
            let cores = cores.clone();
            move || drop(cores.turn())
        });
        std::thread::sleep(std::time::Duration::from_millis(50));
        assert!(!waiter.is_finished());
        drop(cores.turn()); // nested: no wait recorded
        drop(held);
        waiter.join().unwrap();
        let waits = telemetry
            .snapshot()
            .histogram(SEARCH_TURN_WAIT_SECONDS, &[])
            .unwrap();
        assert_eq!(waits.count, 2, "the held turn and the waiter's");
        // The waiter asked well within the 50 ms its turn was held.
        assert!(waits.max >= 0.01, "the waiter waited: {waits:?}");
    }
}

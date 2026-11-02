//! The Engine's CPU split (`cpu`): counted cores for index builds and for searches.
use crate::telemetry::CORES_IN_USE;
use metrics::Gauge;
use std::cell::Cell;
use std::sync::{Arc, Condvar, Mutex, MutexGuard};

/// A count of cores one kind of work may use at once, shared by every Shard of an Engine.
#[derive(Clone)]
pub(crate) struct Cores(Arc<Inner>);

struct Inner {
    free: Mutex<u32>,
    freed: Condvar,
    total: u32,
    gauge: Gauge,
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

impl Cores {
    pub fn new(total: u32, work: &'static str) -> Self {
        let gauge = metrics::gauge!(CORES_IN_USE, "work" => work);
        gauge.set(0.0);
        Self(Arc::new(Inner {
            free: Mutex::new(total),
            freed: Condvar::new(),
            total,
            gauge,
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

    /// Waits for a core, unless this thread is already inside a search's turn.
    pub fn turn(&self) -> Turn {
        if SEARCHING.with(|s| s.get()) {
            return Turn(None, std::marker::PhantomData);
        }
        let mut free = self.0.free();
        while *free == 0 {
            free = self.0.freed.wait(free).unwrap_or_else(|p| p.into_inner());
        }
        *free -= 1;
        self.0.report(*free);
        drop(free);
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
}

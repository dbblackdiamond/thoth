//! The Engine's rerank readers: threads, made once per Engine, that a vector search shares its
//! candidates' reads with, so the reads wait on the disk together (INVARIANTS V4, C6).
//!
//! A pool and not threads per search (thoth-ng-dxd): glibc gives each new thread a malloc arena
//! of its own while others are busy, up to 8 per core, and an arena keeps the memory freed into
//! it. Threads spawned per search spread the frames they read, and cache, over dozens of arenas,
//! which held hundreds of MiB more than the heap in use on the 10M soak.
use std::any::Any;
use std::cell::Cell;
use std::panic::{catch_unwind, resume_unwind, AssertUnwindSafe};
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::mpsc::{channel, Receiver, Sender};
use std::sync::{Arc, Condvar, Mutex, PoisonError, RwLock};

type Job = Box<dyn FnOnce() + Send>;

thread_local! {
    /// CPU time, ns, Pack bytes read and exclusion run wall ns that readers spent on this
    /// thread's [`Readers::map`] items, theirs included: what [`cpu_ns`], [`pack_bytes`] and
    /// [`exclusion_ns`] add to this thread's own.
    static HELPED: Cell<[u64; 3]> = const { Cell::new([0; 3]) };
    /// Pack bytes this thread read ([`count_pack_bytes`]).
    static PACK_BYTES: Cell<u64> = const { Cell::new(0) };
    /// Wall ns this thread spent taking exclusion runs ([`count_exclusion_ns`]).
    static EXCLUSION_NS: Cell<u64> = const { Cell::new(0) };
}

/// CPU time spent for this thread, ns: its own (0 where the platform has no per-thread
/// clock) and the readers' on its `map` items. A clause's cost is the difference over it.
pub(crate) fn cpu_ns() -> u64 {
    thread_cpu_ns() + HELPED.with(|h| h.get()[0])
}

/// Pack bytes read for this thread, by it and by the readers on its `map` items.
pub(crate) fn pack_bytes() -> u64 {
    PACK_BYTES.with(Cell::get) + HELPED.with(|h| h.get()[1])
}

/// Counts `n` Pack bytes read on this thread (a frame or block read from the file).
pub(crate) fn count_pack_bytes(n: u64) {
    PACK_BYTES.with(|b| b.set(b.get() + n));
}

/// Wall ns spent taking exclusion runs for this thread (a cache hit, or loading a run or
/// waiting for another thread's load), by it and by the readers on its `map` items.
pub(crate) fn exclusion_ns() -> u64 {
    EXCLUSION_NS.with(Cell::get) + HELPED.with(|h| h.get()[2])
}

/// Counts `n` wall ns spent taking an exclusion run on this thread.
pub(crate) fn count_exclusion_ns(n: u64) {
    EXCLUSION_NS.with(|e| e.set(e.get() + n));
}

fn meter() -> [u64; 3] {
    [cpu_ns(), pack_bytes(), exclusion_ns()]
}

pub(crate) fn thread_cpu_ns() -> u64 {
    #[cfg(any(target_os = "linux", target_os = "macos"))]
    {
        let mut t = libc::timespec {
            tv_sec: 0,
            tv_nsec: 0,
        };
        // SAFETY: `t` is a valid timespec for the call to fill.
        if unsafe { libc::clock_gettime(libc::CLOCK_THREAD_CPUTIME_ID, &mut t) } == 0 {
            return t.tv_sec as u64 * 1_000_000_000 + t.tv_nsec as u64;
        }
    }
    0
}

pub(crate) struct Readers {
    jobs: Sender<Job>,
    threads: usize,
    /// Held by each reader, to see in tests that they exit.
    #[cfg(test)]
    queue: Arc<Mutex<Receiver<Job>>>,
}

impl Readers {
    /// Starts `threads` readers, named `thoth-rerank-N`. They exit once this is dropped and
    /// the jobs queued before are done.
    pub fn new(threads: u32) -> Self {
        let (jobs, queue) = channel::<Job>();
        let queue = Arc::new(Mutex::new(queue));
        for i in 0..threads {
            let queue = Arc::clone(&queue);
            std::thread::Builder::new()
                .name(format!("thoth-rerank-{i}"))
                .spawn(move || {
                    while let Some(job) = next(&queue) {
                        job()
                    }
                })
                .expect("spawn a rerank reader");
        }
        Self {
            jobs,
            threads: threads as usize,
            #[cfg(test)]
            queue,
        }
    }

    /// The reader threads (`cpu.rerank_readers`, C6).
    pub fn threads(&self) -> usize {
        self.threads
    }

    /// `f` of every item, called on this thread and on as many readers as are free, each
    /// taking the next item none has taken; in any order. Returns once every item is done,
    /// and `f` is dropped here: no reader holds it after. A panic in `f` is re-raised here.
    /// `f` and the items may borrow from the caller's frame (a vector probe borrows its view
    /// and filter): every call of `f` has returned, and `f` and the items are dropped, before
    /// this returns.
    pub fn map<'a, T, R, F>(&self, items: Vec<T>, f: F) -> Vec<R>
    where
        T: Send + Sync + 'a,
        R: Send + 'a,
        F: Fn(&T) -> R + Send + Sync + 'a,
    {
        let fan = Arc::new(Fan {
            n: items.len(),
            work: RwLock::new(Some((items, f))),
            next: AtomicUsize::new(0),
            helped: [AtomicU64::new(0), AtomicU64::new(0), AtomicU64::new(0)],
            done: Mutex::new(Done {
                count: 0,
                results: Vec::new(),
                panic: None,
            }),
            all_done: Condvar::new(),
        });
        // A reader's reads are its caller's: a search's, a trainer's sample.
        let group = crate::fs::counting::group();
        for _ in 0..self.threads.min(fan.n.saturating_sub(1)) {
            let fan = Arc::clone(&fan);
            let job: Box<dyn FnOnce() + Send + 'a> =
                Box::new(move || crate::fs::counting::lend(group, || fan.work(true)));
            // SAFETY: the job reaches `'a` data only through `fan.work`, under its read lock.
            // Before returning, this call takes the write lock (so every running `work` has
            // finished calling `f`) and takes `items` and `f` out, so a reader starting later
            // finds `None` and touches nothing of `'a`. A reader adds to `done` only in the
            // same locked step that counts its items, and this call returns only once all
            // `n` are counted, so no `R` is written after it returns either. What a late
            // reader still holds is the `Fan` with `None` and an empty `Vec<R>`, whose drop
            // dereferences no `'a` data.
            let job: Job = unsafe { std::mem::transmute(job) };
            // The readers outlive every search of their Engine, so the send cannot fail.
            let _ = self.jobs.send(job);
        }
        fan.work(false);
        let mut done = fan.done.lock().unwrap_or_else(PoisonError::into_inner);
        while done.count < fan.n {
            done = fan
                .all_done
                .wait(done)
                .unwrap_or_else(PoisonError::into_inner);
        }
        // Added before each reader counted its items, so all in under the lock.
        let helped = fan.helped.each_ref().map(|h| h.load(Ordering::Relaxed));
        HELPED.with(|h| {
            let mut sum = h.get();
            sum.iter_mut().zip(helped).for_each(|(s, n)| *s += n);
            h.set(sum);
        });
        let (results, panic) = (std::mem::take(&mut done.results), done.panic.take());
        drop(done);
        // Readers that start late find nothing, and none keeps `f` alive past this call.
        drop(
            fan.work
                .write()
                .unwrap_or_else(PoisonError::into_inner)
                .take(),
        );
        if let Some(p) = panic {
            resume_unwind(p);
        }
        results
    }

    /// [`Self::map`] in the items' order, each inside the caller's search turn
    /// ([`crate::cores::in_turn`]): the work of one search, wherever it runs.
    pub fn each<'a, T, R>(&self, items: Vec<T>, f: impl Fn(&T) -> R + Send + Sync + 'a) -> Vec<R>
    where
        T: Send + Sync + 'a,
        R: Send + 'a,
    {
        let items = items.into_iter().enumerate().collect();
        let mut done = self.map(items, |(at, item)| (*at, crate::cores::in_turn(|| f(item))));
        done.sort_unstable_by_key(|(at, _)| *at);
        done.into_iter().map(|(_, r)| r).collect()
    }
}

/// The next job, `None` once the pool is dropped and its queue drained.
fn next(queue: &Mutex<Receiver<Job>>) -> Option<Job> {
    queue
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
        .recv()
        .ok()
}

/// One `map` call's items, shared by the caller and the readers helping it.
struct Fan<T, R, F> {
    n: usize,
    /// Taken by the caller once every item is done.
    work: RwLock<Option<(Vec<T>, F)>>,
    next: AtomicUsize,
    /// What the readers spent on the items ([`meter`]), for the caller's thread to add.
    helped: [AtomicU64; 3],
    done: Mutex<Done<R>>,
    all_done: Condvar,
}

struct Done<R> {
    count: usize,
    results: Vec<R>,
    panic: Option<Box<dyn Any + Send>>,
}

impl<T, R, F: Fn(&T) -> R> Fan<T, R, F> {
    /// Maps items until none is left; `reader` on a reader thread, whose cost it adds to
    /// `helped`.
    fn work(&self, reader: bool) {
        let work = self.work.read().unwrap_or_else(PoisonError::into_inner);
        let Some((items, f)) = &*work else {
            return;
        };
        let before = reader.then(meter);
        let (mut results, mut panic) = (Vec::new(), None);
        let mut count = 0;
        loop {
            let i = self.next.fetch_add(1, Ordering::Relaxed);
            let Some(item) = items.get(i) else {
                break;
            };
            match catch_unwind(AssertUnwindSafe(|| f(item))) {
                Ok(r) => results.push(r),
                Err(p) => panic = Some(p),
            }
            count += 1;
        }
        if count == 0 {
            return;
        }
        if let Some(before) = before {
            for ((h, now), then) in self.helped.iter().zip(meter()).zip(before) {
                h.fetch_add(now.saturating_sub(then), Ordering::Relaxed);
            }
        }
        let mut done = self.done.lock().unwrap_or_else(PoisonError::into_inner);
        done.count += count;
        done.results.append(&mut results);
        if let Some(p) = panic {
            done.panic.get_or_insert(p);
        }
        if done.count == self.n {
            self.all_done.notify_all();
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Weak;
    use std::time::{Duration, Instant};

    fn names_seen(readers: &Readers, items: usize) -> Vec<String> {
        let mut seen = readers.map((0..items).collect(), |_: &usize| {
            std::thread::sleep(Duration::from_millis(2));
            std::thread::current().name().unwrap_or("").to_owned()
        });
        seen.sort();
        seen.dedup();
        seen
    }

    #[test]
    fn items_and_the_closure_may_borrow_the_callers_frame() {
        let readers = Readers::new(3);
        let table: Vec<u64> = (0..100).map(|i| i * 3).collect();
        let slices: Vec<&[u64]> = table.chunks(7).collect();
        let weight = 2u64;
        let mut sums = readers.map(slices, |s: &&[u64]| {
            std::thread::sleep(Duration::from_micros(200));
            s.iter().sum::<u64>() * weight
        });
        sums.sort();
        let mut want: Vec<u64> = table.chunks(7).map(|s| s.iter().sum::<u64>() * 2).collect();
        want.sort();
        assert_eq!(sums, want);
    }

    #[test]
    fn the_readers_charge_their_io_to_the_callers_group() {
        use crate::fs::counting::{group, lend};
        let readers = Readers::new(2);
        let seen = lend(3, || {
            readers.map((0..20).collect(), |_: &usize| {
                std::thread::sleep(Duration::from_millis(2));
                let name = std::thread::current().name().unwrap_or("").to_owned();
                (name.starts_with("thoth-rerank"), group())
            })
        });
        assert!(seen.iter().any(|(reader, _)| *reader), "a reader helped");
        assert!(seen.iter().all(|(_, g)| *g == 3), "{seen:?}");
        let after = readers.map(vec![0usize; 20], |_| group());
        assert!(after.iter().all(|g| *g != 3), "lent for the one map only");
    }

    #[test]
    fn every_item_is_mapped_once_on_the_caller_and_the_readers() {
        let readers = Readers::new(3);
        let mut got = readers.map((0..1000u32).collect(), |&i: &u32| i * 2);
        got.sort();
        assert_eq!(got, (0..1000).map(|i| i * 2).collect::<Vec<_>>());
        let seen = names_seen(&readers, 64);
        assert!(
            seen.iter().any(|n| n.starts_with("thoth-rerank-")),
            "{seen:?}"
        );
        assert!(
            seen.len() > 1,
            "the caller and readers share the items: {seen:?}"
        );
        assert!(readers.map(Vec::<u32>::new(), |&i: &u32| i).is_empty());
        // No readers: the caller maps everything.
        let none = Readers::new(0);
        assert_eq!(names_seen(&none, 8).len(), 1);
    }

    #[test]
    fn concurrent_maps_share_the_readers_and_each_gets_its_own_results() {
        let readers = Arc::new(Readers::new(2));
        let all: Vec<Vec<u64>> = std::thread::scope(|s| {
            let ts: Vec<_> = (0..8u64)
                .map(|t| {
                    let readers = &readers;
                    s.spawn(move || {
                        let mut got =
                            readers.map((0..200u64).collect(), move |&i: &u64| t * 1000 + i);
                        got.sort();
                        got
                    })
                })
                .collect();
            ts.into_iter().map(|t| t.join().unwrap()).collect()
        });
        for (t, got) in all.into_iter().enumerate() {
            assert_eq!(
                got,
                (0..200).map(|i| t as u64 * 1000 + i).collect::<Vec<_>>()
            );
        }
    }

    #[test]
    fn a_panic_is_re_raised_on_the_caller_and_the_readers_live_on() {
        let readers = Readers::new(2);
        let caught = catch_unwind(AssertUnwindSafe(|| {
            readers.map((0..100u32).collect(), |&i: &u32| {
                assert_ne!(i, 57, "item 57");
                i
            })
        }));
        let p = caught.expect_err("the panic reached the caller");
        let msg = p.downcast_ref::<String>().map(String::as_str).unwrap_or("");
        assert!(msg.contains("item 57"), "{msg}");
        assert_eq!(readers.map((0..100u32).collect(), |&i: &u32| i).len(), 100);
        assert!(
            names_seen(&readers, 64).len() > 1,
            "readers survived the panic"
        );
    }

    #[test]
    fn map_drops_its_closure_before_returning_and_the_readers_exit_with_the_pool() {
        let readers = Readers::new(4);
        let held = Arc::new(());
        for _ in 0..20 {
            let probe = Arc::clone(&held);
            readers.map((0..8u32).collect(), move |&i: &u32| {
                let _ = &probe;
                std::thread::sleep(Duration::from_micros(200));
                i
            });
            assert_eq!(
                Arc::strong_count(&held),
                1,
                "a reader still holds the closure"
            );
        }
        let queue: Weak<_> = Arc::downgrade(&readers.queue);
        drop(readers);
        let t = Instant::now();
        while queue.strong_count() > 0 {
            assert!(
                t.elapsed() < Duration::from_secs(10),
                "the readers did not exit"
            );
            std::thread::sleep(Duration::from_millis(1));
        }
    }
}

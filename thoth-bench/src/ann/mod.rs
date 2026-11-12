//! The ANN comparison seam (ADR-0011 stage a, thoth-ng-940): the [`AnnIndex`] trait every
//! prototype implements, the pieces they share ([`Vectors`], [`rerank`], [`Counters`], [`packs`]), today's
//! flat IVF and the baseline C ([`ivf::FlatIvf`]), the workloads ([`workload`]) and the decision rule ([`rule`]).
//!
//! An index holds entries by [`Id`], one per Put revision, like a DocKey: a rewrite inserts a
//! new Id and kills the old one. Liveness is the harness's (`is_live`, standing in for
//! `SearchView::is_current`); [`AnnIndex::delete`] only tells the index an Id died, as a
//! DeleteList would hear it. Entries an index keeps after their delete are what top-tier
//! Segments keep (ADR-0011).
use std::borrow::Cow;
use std::collections::BinaryHeap;

pub mod ivf;
pub mod load;
pub mod packs;
pub mod rule;
pub mod workload;

/// An entry: one revision of one document.
pub type Id = u32;

/// Work one query (or one build) did. Every prototype counts the same way, so the counters fit
/// across sizes and convert to time by unit costs ([`rule`]).
#[derive(Debug, Clone, Copy, Default, PartialEq)]
pub struct Counters {
    /// Compressed codes scored (PQ ADC sums).
    pub codes_scored: u64,
    /// Full-precision distances: centroids, graph nodes, rerank.
    pub distances: u64,
    /// Reads that go to SSD in the integrated design (index nodes or lists not resident, and
    /// rerank's raw vectors), and their bytes.
    pub ssd_reads: u64,
    pub ssd_bytes: u64,
    /// Dependent read rounds: reads issued together count once.
    pub round_trips: u64,
    /// Thread CPU, measured by the harness around the call.
    pub cpu_ns: u64,
    /// Index files read and written by build and upkeep (not the Packs ingest writes anyway).
    pub bytes_read: u64,
    pub bytes_written: u64,
}

impl Counters {
    pub fn add(&mut self, o: &Self) {
        self.codes_scored += o.codes_scored;
        self.distances += o.distances;
        self.ssd_reads += o.ssd_reads;
        self.ssd_bytes += o.ssd_bytes;
        self.round_trips += o.round_trips;
        self.cpu_ns += o.cpu_ns;
        self.bytes_read += o.bytes_read;
        self.bytes_written += o.bytes_written;
    }
}

/// The raw vectors by Id: in memory ([`Memory`]) or in real Packs read through es5's frame
/// reads ([`packs::Packs`]).
pub trait Vectors: Sync {
    fn dims(&self) -> usize;
    /// `id`'s vector as ingest hands it to an index: no I/O counted.
    fn get(&self, id: Id) -> Cow<'_, [f32]>;
    /// Rerank's read of `ids` from where the integrated design keeps them. Default: one round
    /// trip of parallel reads (es5's target), `dims × 2` bytes each (f16, ADR-0013).
    fn read(&self, ids: &[Id], c: &mut Counters) -> Vec<Cow<'_, [f32]>> {
        c.ssd_reads += ids.len() as u64;
        c.ssd_bytes += (ids.len() * self.dims() * 2) as u64;
        c.round_trips += u64::from(!ids.is_empty());
        ids.iter().map(|&i| self.get(i)).collect()
    }
}

/// Rows of `dims` floats, row `i` for Id `i`.
pub struct Memory {
    pub dims: usize,
    pub rows: Vec<f32>,
}

impl Vectors for Memory {
    fn dims(&self) -> usize {
        self.dims
    }
    fn get(&self, id: Id) -> Cow<'_, [f32]> {
        Cow::Borrowed(&self.rows[id as usize * self.dims..][..self.dims])
    }
}

/// A filter on Ids, applied before scoring (V7).
pub type Filter<'a> = &'a (dyn Fn(Id) -> bool + Sync);

pub trait AnnIndex: Sync {
    /// Builds over `ids` (all of `v`'s Ids so far) on `threads` threads.
    fn build(&mut self, v: &dyn Vectors, ids: &[Id], threads: usize, c: &mut Counters);
    /// Adds one entry after the build.
    fn insert(&mut self, v: &dyn Vectors, id: Id, c: &mut Counters);
    /// `id` is no longer live (deleted or superseded).
    fn delete(&mut self, id: Id, c: &mut Counters);
    /// Sets how wide a search looks (nprobe for IVF, the beam for a graph), for sweeps.
    fn set_breadth(&mut self, _breadth: usize) {}
    /// Candidates for the `k` nearest of `q`, best first, as many as the index reranks (its
    /// rerank factor): only Ids `filter` accepts (checked before scoring) and `is_live` keeps.
    fn search(
        &self,
        q: &[f32],
        k: usize,
        filter: Option<Filter<'_>>,
        is_live: Filter<'_>,
        c: &mut Counters,
    ) -> Vec<Id>;
    /// RAM the index keeps resident, dead entries included.
    fn resident_bytes(&self) -> u64;
    /// What its files would take on disk.
    fn disk_bytes(&self) -> u64;
}

/// The one rerank every design shares: `candidates`' raw vectors read through `v`, the `k`
/// nearest by squared L2, nearest first.
pub fn rerank(
    v: &dyn Vectors,
    q: &[f32],
    candidates: &[Id],
    k: usize,
    c: &mut Counters,
) -> Vec<Id> {
    let rows = v.read(candidates, c);
    c.distances += rows.len() as u64;
    top(
        k,
        (rows.iter().zip(candidates)).map(|(r, &i)| (thoth_format::l2_squared(q, r), i)),
    )
}

#[derive(PartialEq)]
struct Hit(f32, Id);
impl Eq for Hit {}
impl Ord for Hit {
    fn cmp(&self, o: &Self) -> std::cmp::Ordering {
        self.0.total_cmp(&o.0).then(self.1.cmp(&o.1))
    }
}
impl PartialOrd for Hit {
    fn partial_cmp(&self, o: &Self) -> Option<std::cmp::Ordering> {
        Some(self.cmp(o))
    }
}

/// The `cap` smallest-distance Ids, nearest first.
pub fn top(cap: usize, it: impl Iterator<Item = (f32, Id)>) -> Vec<Id> {
    let mut h = TopK::new(cap);
    it.for_each(|(d, i)| {
        if h.admits(d) {
            h.push(d, i)
        }
    });
    h.into_sorted()
}

/// A bounded max-heap of the `cap` nearest. Check [`TopK::admits`] before liveness, so dead
/// entries are only looked up when they would enter (as the engine's `Visibility::offer`).
pub struct TopK {
    cap: usize,
    heap: BinaryHeap<Hit>,
}

impl TopK {
    pub fn new(cap: usize) -> Self {
        Self {
            cap,
            heap: BinaryHeap::with_capacity(cap + 1),
        }
    }
    /// Ties with the worst are admitted: `push` then drops the largest `(distance, Id)`, so the
    /// heap holds the same hits in any order (h5s's byte distances tie often).
    pub fn admits(&self, d: f32) -> bool {
        self.heap.len() < self.cap || self.heap.peek().is_some_and(|w| d <= w.0)
    }
    pub fn push(&mut self, d: f32, id: Id) {
        self.heap.push(Hit(d, id));
        if self.heap.len() > self.cap {
            self.heap.pop();
        }
    }
    /// Adds what `o` kept.
    pub fn merge(&mut self, o: TopK) {
        for h in o.heap {
            if self.admits(h.0) {
                self.push(h.0, h.1);
            }
        }
    }
    pub fn len(&self) -> usize {
        self.heap.len()
    }
    pub fn is_empty(&self) -> bool {
        self.heap.is_empty()
    }
    pub fn into_sorted(self) -> Vec<Id> {
        self.heap
            .into_sorted_vec()
            .into_iter()
            .map(|h| h.1)
            .collect()
    }
}

/// `f` over `0..n` on every core, in order.
pub fn par<T: Send>(n: usize, f: impl Fn(usize) -> T + Sync) -> Vec<T> {
    let threads = std::thread::available_parallelism().map_or(8, |n| n.get());
    let chunk = n.div_ceil(threads).max(1);
    std::thread::scope(|s| {
        let hs: Vec<_> = (0..threads)
            .map(|t| {
                let f = &f;
                s.spawn(move || {
                    (t * chunk..((t + 1) * chunk).min(n))
                        .map(f)
                        .collect::<Vec<_>>()
                })
            })
            .collect();
        hs.into_iter().flat_map(|h| h.join().unwrap()).collect()
    })
}

fn cpu_ns(clock: libc::clockid_t) -> u64 {
    let mut t = libc::timespec {
        tv_sec: 0,
        tv_nsec: 0,
    };
    // SAFETY: `t` is a valid out-pointer for the call.
    unsafe { libc::clock_gettime(clock, &mut t) };
    t.tv_sec as u64 * 1_000_000_000 + t.tv_nsec as u64
}

/// This thread's CPU time.
pub fn thread_cpu_ns() -> u64 {
    cpu_ns(libc::CLOCK_THREAD_CPUTIME_ID)
}

/// The process's CPU time, all threads.
pub fn process_cpu_ns() -> u64 {
    cpu_ns(libc::CLOCK_PROCESS_CPUTIME_ID)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn top_keeps_the_nearest_in_order() {
        let got = top(
            3,
            [(5.0, 1), (1.0, 2), (3.0, 3), (0.5, 4), (9.0, 5)].into_iter(),
        );
        assert_eq!(got, vec![4, 2, 3]);
    }

    #[test]
    fn rerank_orders_by_raw_distance_and_counts_reads() {
        let m = Memory {
            dims: 2,
            rows: vec![0.0, 0.0, 3.0, 0.0, 1.0, 0.0],
        };
        let mut c = Counters::default();
        assert_eq!(rerank(&m, &[0.9, 0.0], &[0, 1, 2], 2, &mut c), vec![2, 0]);
        assert_eq!(
            (c.ssd_reads, c.ssd_bytes, c.round_trips, c.distances),
            (3, 12, 1, 3)
        );
    }
}

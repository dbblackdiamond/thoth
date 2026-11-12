//! A byte-budgeted LRU cache: the canonical block cache and the block directory cache. Each
//! entry is charged the heap its value owns plus the heap the cache spends on the entry, both
//! as the allocator rounds them.
use crate::config::Pool;
use crate::telemetry::{
    CACHE_HITS, CACHE_MISSES, CACHE_UNCACHED, QUERY_EVICTED, QUERY_HOLDS, QUERY_KIND_BYTES,
    QUERY_KIND_PEAK, QUERY_OVERSHOOT, QUERY_OVERSHOOT_MAX, QUERY_OVER_BUDGET,
};
use metrics::{Counter, Gauge};
use std::collections::{BTreeMap, HashMap};
use std::hash::Hash;
use std::mem::size_of;
use std::sync::{Arc, Mutex};
use thoth_format::{BlockDirectory, DirEntry, FrameSlot};

/// At least the bytes the system allocator holds for an `n`-byte request: `n` plus 32 bytes
/// (glibc sizes a mapped chunk `roundup(roundup(n + 8, 16) + 8, page)`, so up to `n + 31` before
/// the page rounding), rounded up to the size class quantum of the target's allocator for that
/// size. macOS rounds to 16 B up to 1008 B, 512 B up to 32 KiB, 32 KiB up to 8 MiB and a 16 KiB
/// page beyond. Elsewhere glibc is assumed: 16 B on its heap below 128 KiB, its lowest mmap
/// threshold (it only rises), and a 4 KiB page from there, where it may map the chunk. macOS's
/// 32 KiB quantum charged glibc's 64-69 KiB soak blocks ~1.45x their heap (thoth-ng-d9f). Not
/// covered: jemalloc or mimalloc size classes, musl's mallocng, a lowered `M_MMAP_THRESHOLD`,
/// and glibc mapping chunks on a kernel with 64 KiB pages.
pub const fn allocated(n: usize) -> u64 {
    const KIB: usize = 1024;
    let quantum = match n {
        0 => return 0,
        _ if !cfg!(target_os = "macos") => match n < 128 * KIB {
            true => 16,
            false => 4 * KIB,
        },
        1..=1008 => 16,
        1009..=32768 => 512,
        32769..=8388608 => 32 * KIB,
        _ => 16 * KIB,
    };
    (n + 32).next_multiple_of(quantum) as u64
}

/// Heap a cached value owns, by [`allocated`] size, beyond the value itself.
pub trait HeapBytes {
    fn heap_bytes(&self) -> u64;
}

impl HeapBytes for Vec<u8> {
    fn heap_bytes(&self) -> u64 {
        allocated(self.capacity())
    }
}

impl HeapBytes for Vec<FrameSlot> {
    fn heap_bytes(&self) -> u64 {
        allocated(self.capacity() * size_of::<FrameSlot>())
    }
}

impl HeapBytes for BlockDirectory {
    fn heap_bytes(&self) -> u64 {
        allocated(self.entries.capacity() * size_of::<DirEntry>())
    }
}

/// What a [`Lru::hold`] charges, for the query pool's per-kind telemetry (thoth-ng-ds2.61,
/// ds2.62). The cached entries are kind [`HoldKind::NAMES`]`[0]`.
#[derive(Clone, Copy, Debug)]
pub enum HoldKind {
    /// Each Segment's filter matches, kept for the whole query.
    FilterMatches = 1,
    /// A combining filter node's accumulator and operand, while it evaluates.
    FilterNode,
    /// A numeric range leaf's bit array and the bitmap built from it.
    FilterNumeric,
    /// A Segment's text cursors' skip tables and one term's tail.
    SkipTables,
    /// The vector exact scan's per-share chunk, heap and widened vector.
    VectorExact,
    /// The vector probe's heaps and largest list, or the rerank's candidates and vectors.
    VectorProbe,
}

impl HoldKind {
    /// Label values, the cached entries first.
    pub const NAMES: [&str; 7] = [
        "entries",
        "filter_matches",
        "filter_node",
        "filter_numeric",
        "skip_tables",
        "vector_exact",
        "vector_probe",
    ];
}

/// Per-kind gauges and counters ([`Lru::by_kind`]), indexed as [`HoldKind::NAMES`].
struct KindMetrics {
    bytes: Vec<Gauge>,
    peak: Vec<Gauge>,
    holds: Vec<Counter>,
    over_budget: Vec<Counter>,
    overshoot: Vec<Counter>,
    overshoot_max: Vec<Gauge>,
    evicted: Vec<Counter>,
}

struct Entry<V> {
    value: Arc<V>,
    bytes: u64,
    tick: u64,
}

struct Inner<K, V> {
    map: HashMap<K, Entry<V>>,
    /// Use order: oldest tick first.
    order: BTreeMap<u64, K>,
    tick: u64,
    /// Charged for the entries and for the [`Held`] working memory.
    bytes: u64,
    /// Charged for the [`Held`] working memory, at most the budget.
    held: u64,
    /// `bytes` by [`HoldKind::NAMES`]: the entries, then each kind's holds; their peaks, and
    /// each kind's largest overshoot.
    by_kind: [u64; 7],
    peak_by_kind: [u64; 7],
    overshoot_max: [u64; 7],
}

/// Holds at most `budget` bytes, each entry charged [`Lru::charge`]. A value charged more than
/// the whole budget is returned but never cached.
pub struct Lru<K, V> {
    inner: Mutex<Inner<K, V>>,
    budget: u64,
    /// At most this many entries, whatever their bytes (each may hold a file handle).
    max_entries: usize,
    gauge: Gauge,
    hits: Counter,
    misses: Counter,
    uncached: Counter,
    kinds: Option<KindMetrics>,
    /// [`Lru::get_or_load_once`]'s loads in flight, each with the value it loaded once done.
    loading: Mutex<HashMap<K, Flight<V>>>,
}

type Flight<V> = Arc<Mutex<Option<Arc<V>>>>;

impl<K: Hash + Eq + Clone, V: HeapBytes> Lru<K, V> {
    /// Heap the cache spends per entry beyond the value's buffers: its `Arc`, its hash slot (at
    /// most 4 times oversized, see `insert`) and its use-order B-tree share. Sized from
    /// `size_of` on std's node types for each cache's keys, which lead with a Shard's cache tag
    /// (707 B for blocks, 665 B for `.dir`s, 585 B for Pack handles, 601 B for frame tables, 691 B for Projection
    /// indexes, 819 B for Codebooks, 601 B for exclusion sets), with headroom. Lexicon entries
    /// (1035 B) charge the rest in their [`HeapBytes`]. A unit test recomputes those, and `tests/cache_alloc.rs` checks
    /// the charge against the allocator.
    pub const ENTRY_BYTES: u64 = 832;

    /// What `value` is charged once cached.
    pub fn charge(value: &V) -> u64 {
        value.heap_bytes() + Self::ENTRY_BYTES
    }

    pub fn new(budget: u64, gauge: Gauge) -> Self {
        Self::with_max_entries(budget, usize::MAX, gauge)
    }

    pub fn with_max_entries(budget: u64, max_entries: usize, gauge: Gauge) -> Self {
        gauge.set(0.0);
        Self {
            inner: Mutex::new(Inner {
                map: HashMap::new(),
                order: BTreeMap::new(),
                tick: 0,
                bytes: 0,
                held: 0,
                by_kind: [0; 7],
                peak_by_kind: [0; 7],
                overshoot_max: [0; 7],
            }),
            budget,
            max_entries,
            gauge,
            hits: Counter::noop(),
            misses: Counter::noop(),
            uncached: Counter::noop(),
            kinds: None,
            loading: Mutex::new(HashMap::new()),
        }
    }

    /// Reports bytes by [`HoldKind`] beside the pool's gauge: [`QUERY_KIND_BYTES`] and its
    /// peak, holds, holds over the budget (charged nothing) and by how much, and the entries
    /// each kind's holds evicted. Call it in the telemetry scope that should receive them.
    pub fn by_kind(mut self) -> Self {
        let gauges = |name: &'static str| {
            (HoldKind::NAMES)
                .map(|k| metrics::gauge!(name, "kind" => k))
                .to_vec()
        };
        let counters = |name: &'static str| {
            (HoldKind::NAMES)
                .map(|k| metrics::counter!(name, "kind" => k))
                .to_vec()
        };
        let m = KindMetrics {
            bytes: gauges(QUERY_KIND_BYTES),
            peak: gauges(QUERY_KIND_PEAK),
            holds: counters(QUERY_HOLDS),
            over_budget: counters(QUERY_OVER_BUDGET),
            overshoot: counters(QUERY_OVERSHOOT),
            overshoot_max: gauges(QUERY_OVERSHOOT_MAX),
            evicted: counters(QUERY_EVICTED),
        };
        for g in m.bytes.iter().chain(&m.peak).chain(&m.overshoot_max) {
            g.set(0.0);
        }
        self.kinds = Some(m);
        self
    }

    /// Counts `get`s, `get_or_load`'s included, in [`CACHE_HITS`] and [`CACHE_MISSES`], and
    /// values served but charged over the budget in [`CACHE_UNCACHED`], labelled with `pool`.
    /// Call it in the telemetry scope that should receive them.
    pub fn counted(mut self, pool: Pool) -> Self {
        self.hits = metrics::counter!(CACHE_HITS, "pool" => pool.name());
        self.misses = metrics::counter!(CACHE_MISSES, "pool" => pool.name());
        self.uncached = metrics::counter!(CACHE_UNCACHED, "pool" => pool.name());
        self
    }

    /// The cached value, or `load`'s, which is cached if it fits. Loads run outside the lock, so
    /// two readers may load the same key; the second insert replaces the first.
    pub fn get_or_load<E>(
        &self,
        key: &K,
        load: impl FnOnce() -> Result<V, E>,
    ) -> Result<Arc<V>, E> {
        if let Some(v) = self.get(key) {
            return Ok(v);
        }
        let value = Arc::new(load()?);
        self.put(key.clone(), Arc::clone(&value));
        Ok(value)
    }

    /// [`Lru::get_or_load`], loading a key once at a time: a reader missing a key another is
    /// loading waits for that load and shares its value, cached or not. If it fails, each
    /// waiter loads in turn.
    pub fn get_or_load_once<E>(
        &self,
        key: &K,
        load: impl FnOnce() -> Result<V, E>,
    ) -> Result<Arc<V>, E> {
        if let Some(v) = self.get(key) {
            return Ok(v);
        }
        let flight = {
            let mut loading = self.loading.lock().unwrap_or_else(|p| p.into_inner());
            // A load finishing since the miss cached its value before it left `loading`.
            if let Some(e) = self.lock().map.get(key) {
                return Ok(Arc::clone(&e.value));
            }
            Arc::clone(loading.entry(key.clone()).or_default())
        };
        let mut done = flight.lock().unwrap_or_else(|p| p.into_inner());
        if let Some(v) = &*done {
            return Ok(Arc::clone(v));
        }
        let result = load().map(Arc::new);
        if let Ok(v) = &result {
            self.put(key.clone(), Arc::clone(v));
            *done = Some(Arc::clone(v));
        }
        let mut loading = self.loading.lock().unwrap_or_else(|p| p.into_inner());
        if loading.get(key).is_some_and(|f| Arc::ptr_eq(f, &flight)) {
            loading.remove(key);
        }
        result
    }

    pub fn budget(&self) -> u64 {
        self.budget
    }

    /// Bytes charged for the cached entries.
    pub fn bytes(&self) -> u64 {
        self.lock().bytes
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, Inner<K, V>> {
        self.inner.lock().unwrap_or_else(|p| p.into_inner())
    }

    pub fn get(&self, key: &K) -> Option<Arc<V>> {
        let mut inner = self.lock();
        inner.tick += 1;
        let tick = inner.tick;
        let Some(entry) = inner.map.get_mut(key) else {
            self.misses.increment(1);
            return None;
        };
        self.hits.increment(1);
        let old = std::mem::replace(&mut entry.tick, tick);
        let value = Arc::clone(&entry.value);
        let k = inner.order.remove(&old).expect("order tracks every entry");
        inner.order.insert(tick, k);
        Some(value)
    }

    /// Caches `value` if it fits the budget, replacing `key`'s entry.
    pub fn put(&self, key: K, value: Arc<V>) {
        let bytes = Self::charge(&value);
        if bytes <= self.budget {
            self.insert(key, value, bytes);
        } else {
            self.uncached.increment(1);
        }
    }

    fn insert(&self, key: K, value: Arc<V>, bytes: u64) {
        // Declared before the guard, so removed values drop after the unlock: freeing a big
        // block or closing a Pack handle never stalls other readers.
        let mut removed = Vec::new();
        let mut inner = self.lock();
        inner.tick += 1;
        let tick = inner.tick;
        if let Some(old) = inner.map.insert(key.clone(), Entry { value, bytes, tick }) {
            inner.order.remove(&old.tick);
            inner.bytes -= old.bytes;
            removed.push(old);
        }
        inner.order.insert(tick, key);
        inner.bytes += bytes;
        self.evict(&mut inner, &mut removed);
    }

    /// Evicts the least recently used entries until the cache is within its budget and cap.
    /// Held bytes never exceed the budget, so the entries always cover what is over it.
    fn evict(&self, inner: &mut Inner<K, V>, removed: &mut Vec<Entry<V>>) {
        while inner.bytes > self.budget || inner.map.len() > self.max_entries {
            let (_, k) = inner.order.pop_first().expect("bytes > held means entries");
            let e = inner.map.remove(&k).expect("order tracks every entry");
            inner.bytes -= e.bytes;
            removed.push(e);
        }
        self.settle(inner);
    }

    /// Charges `bytes` of working memory beside the entries until the guard drops, evicting
    /// the least recently used to make room. When the other holds leave less than `bytes` of
    /// the budget nothing is charged and the caller goes on, as a value charged more than the
    /// budget is served and not cached.
    pub fn hold(&self, kind: HoldKind, bytes: u64) -> Held<'_, K, V> {
        let mut removed = Vec::new();
        let mut inner = self.lock();
        let k = kind as usize;
        let over = (inner.held + bytes).saturating_sub(self.budget);
        let bytes = if over == 0 { bytes } else { 0 };
        inner.held += bytes;
        inner.bytes += bytes;
        inner.by_kind[k] += bytes;
        if let Some(m) = &self.kinds {
            m.holds[k].increment(1);
            if over > 0 {
                m.over_budget[k].increment(1);
                m.overshoot[k].increment(over);
                if over > inner.overshoot_max[k] {
                    inner.overshoot_max[k] = over;
                    m.overshoot_max[k].set(over as f64);
                }
            }
        }
        self.evict(&mut inner, &mut removed);
        drop(inner);
        if let Some(m) = &self.kinds {
            m.evicted[k].increment(removed.iter().map(|e| e.bytes).sum());
        }
        Held {
            lru: self,
            bytes,
            kind,
        }
    }

    /// Whether `bytes` more fit beside the cached entries, evicting nothing.
    pub fn has_room(&self, bytes: u64) -> bool {
        let inner = self.lock();
        inner.bytes + bytes <= self.budget && inner.map.len() < self.max_entries
    }

    /// Caches `value` only if it fits beside the cached entries and `key` is not cached,
    /// evicting nothing; whether it did.
    pub fn put_if_room(&self, key: K, value: Arc<V>) -> bool {
        let bytes = Self::charge(&value);
        let mut inner = self.lock();
        let fits = inner.bytes + bytes <= self.budget && inner.map.len() < self.max_entries;
        if !fits || inner.map.contains_key(&key) {
            return false;
        }
        inner.tick += 1;
        let tick = inner.tick;
        inner.map.insert(key.clone(), Entry { value, bytes, tick });
        inner.order.insert(tick, key);
        inner.bytes += bytes;
        self.settle(&mut inner);
        true
    }

    /// Drops `key`'s entry, after unlocking.
    pub fn remove(&self, key: &K) {
        let mut inner = self.lock();
        let removed = inner.map.remove(key);
        if let Some(e) = &removed {
            inner.order.remove(&e.tick);
            inner.bytes -= e.bytes;
            self.settle(&mut inner);
        }
        drop(inner);
        drop(removed);
    }

    /// Drops every entry whose key `keep` refuses, after unlocking. Readers holding a value
    /// keep it alive.
    pub fn retain(&self, mut keep: impl FnMut(&K) -> bool) {
        let mut inner = self.lock();
        let removed: Vec<_> = inner.map.extract_if(|k, _| !keep(k)).collect();
        for (_, e) in &removed {
            inner.order.remove(&e.tick);
            inner.bytes -= e.bytes;
        }
        self.settle(&mut inner);
        drop(inner);
        drop(removed);
    }

    fn settle(&self, inner: &mut Inner<K, V>) {
        // hashbrown never shrinks on remove; this keeps ENTRY_BYTES' slot share an upper bound.
        if inner.map.capacity() > 4 * inner.map.len() {
            let len = inner.map.len();
            inner.map.shrink_to(len);
        }
        self.gauge.set(inner.bytes as f64);
        if let Some(m) = &self.kinds {
            inner.by_kind[0] = inner.bytes - inner.held;
            for k in 0..HoldKind::NAMES.len() {
                m.bytes[k].set(inner.by_kind[k] as f64);
                if inner.by_kind[k] > inner.peak_by_kind[k] {
                    inner.peak_by_kind[k] = inner.by_kind[k];
                    m.peak[k].set(inner.by_kind[k] as f64);
                }
            }
        }
    }
}

/// Working memory charged to an [`Lru`]'s budget until dropped ([`Lru::hold`]).
pub struct Held<'a, K: Hash + Eq + Clone, V: HeapBytes> {
    lru: &'a Lru<K, V>,
    bytes: u64,
    kind: HoldKind,
}

impl<K: Hash + Eq + Clone, V: HeapBytes> Drop for Held<'_, K, V> {
    fn drop(&mut self) {
        let mut inner = self.lru.lock();
        inner.held -= self.bytes;
        inner.bytes -= self.bytes;
        inner.by_kind[self.kind as usize] -= self.bytes;
        self.lru.settle(&mut inner);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::telemetry::Telemetry;

    #[test]
    fn random_reads_stay_under_the_budget_and_recent_values_stay_cached() {
        type Cache = Lru<u32, Vec<u8>>;
        let budget = 8 * Cache::charge(&vec![0; 200]);
        let telemetry = Telemetry::new();
        let lru = telemetry.in_scope(|| Cache::new(budget, metrics::gauge!("lru")));
        let mut loads = 0;
        let mut x = 7u32;
        for _ in 0..10_000 {
            x = x.wrapping_mul(1_103_515_245).wrapping_add(12_345);
            let key = (x >> 8) % 64;
            let size = 1 + (key as usize * 37) % 200;
            let v = lru
                .get_or_load::<()>(&key, || {
                    loads += 1;
                    Ok(vec![key as u8; size])
                })
                .unwrap();
            assert_eq!(v.len(), size);
            let bytes = telemetry.snapshot().gauge("lru", &[]).unwrap();
            assert!(bytes <= budget as f64, "{bytes} over budget");
            assert_eq!(bytes as u64, lru.bytes());
        }
        assert!(loads < 10_000, "some reads hit");
        // The value just used is cached: no load.
        lru.get_or_load::<()>(&1, || Ok(vec![1])).unwrap();
        lru.get_or_load::<()>(&1, || panic!("cached")).unwrap();
        // A value is charged its capacity, not its length, and the entry's own heap.
        let fresh = Cache::new(budget, metrics::gauge!("fresh"));
        let mut spare = Vec::with_capacity(1000);
        spare.push(1);
        fresh.get_or_load::<()>(&1, || Ok(spare)).unwrap();
        assert!(
            fresh.bytes() > 1000 + Cache::ENTRY_BYTES,
            "{}",
            fresh.bytes()
        );
        // A value heavier than the budget is served, not cached.
        let big = lru
            .get_or_load::<()>(&999, || Ok(vec![0; budget as usize]))
            .unwrap();
        assert_eq!(big.len(), budget as usize);
        assert!(!lru.lock().map.contains_key(&999));
    }

    #[test]
    fn the_least_recently_used_value_is_evicted_first() {
        let one = Lru::<u8, Vec<u8>>::charge(&vec![0]);
        let lru = Lru::<u8, Vec<u8>>::new(3 * one, metrics::gauge!("lru"));
        for k in 0..3 {
            lru.get_or_load::<()>(&k, || Ok(vec![k])).unwrap();
        }
        lru.get_or_load::<()>(&0, || panic!("cached")).unwrap();
        lru.get_or_load::<()>(&3, || Ok(vec![3])).unwrap();
        let cached: Vec<u8> = (0..4).filter(|k| lru.lock().map.contains_key(k)).collect();
        assert_eq!(cached, vec![0, 2, 3], "1 was least recently used");
    }

    #[test]
    fn put_if_room_never_evicts() {
        let one = Lru::<u8, Vec<u8>>::charge(&vec![0]);
        let lru = Lru::<u8, Vec<u8>>::new(2 * one, metrics::gauge!("lru"));
        assert!(lru.put_if_room(0, Arc::new(vec![0])));
        assert!(!lru.put_if_room(0, Arc::new(vec![9])), "already cached");
        assert!(lru.has_room(one) && !lru.has_room(2 * one));
        assert!(
            !lru.put_if_room(1, Arc::new(vec![0; 1 << 10])),
            "too large for the room"
        );
        assert!(lru.put_if_room(1, Arc::new(vec![1])));
        assert!(!lru.put_if_room(2, Arc::new(vec![2])), "full");
        let cached: Vec<u8> = (0..3).filter(|k| lru.lock().map.contains_key(k)).collect();
        assert_eq!(cached, vec![0, 1]);
        assert_eq!(*lru.get(&0).unwrap(), vec![0]);
    }

    #[test]
    fn held_bytes_evict_entries_until_dropped_and_beyond_the_room_charge_nothing() {
        let one = Lru::<u8, Vec<u8>>::charge(&vec![0]);
        let lru = Lru::<u8, Vec<u8>>::new(3 * one, metrics::gauge!("lru"));
        for k in 0..3 {
            lru.put(k, Arc::new(vec![k]));
        }
        let held = lru.hold(HoldKind::FilterNode, 2 * one);
        assert_eq!(lru.bytes(), 3 * one);
        let cached: Vec<u8> = (0..3).filter(|k| lru.lock().map.contains_key(k)).collect();
        assert_eq!(cached, vec![2], "the least recently used made room");
        assert_eq!(
            lru.hold(HoldKind::FilterNode, 2 * one).bytes,
            0,
            "only one entry's room is left to hold"
        );
        lru.put(3, Arc::new(vec![3]));
        lru.put(4, Arc::new(vec![4]));
        assert_eq!(
            lru.bytes(),
            3 * one,
            "entries take only what the hold leaves"
        );
        drop(held);
        assert_eq!(lru.bytes(), one);
    }

    #[test]
    fn the_per_kind_gauges_sum_to_the_pool_and_count_what_went_over() {
        use crate::telemetry::*;
        let telemetry = Telemetry::new();
        let one = Lru::<u8, Vec<u8>>::charge(&vec![0]);
        let lru = telemetry.in_scope(|| Lru::new(4 * one, metrics::gauge!("pool")).by_kind());
        let check = |want: [u64; 7]| {
            let snap = telemetry.snapshot();
            let kind = |n, k| snap.gauge(n, &[("kind", k)]).unwrap() as u64;
            let got = HoldKind::NAMES.map(|k| kind(QUERY_KIND_BYTES, k));
            assert_eq!(got, want);
            assert_eq!(
                got.iter().sum::<u64>() as f64,
                snap.gauge("pool", &[]).unwrap()
            );
        };
        for k in 0..3 {
            lru.put(k, Arc::new(vec![k]));
        }
        check([3 * one, 0, 0, 0, 0, 0, 0]);
        let skips = lru.hold(HoldKind::SkipTables, 2 * one);
        let node = lru.hold(HoldKind::FilterNode, one);
        check([one, 0, one, 0, 2 * one, 0, 0]);
        let over = lru.hold(HoldKind::VectorProbe, 3 * one);
        assert_eq!(over.bytes, 0, "beyond the room: charged nothing");
        check([one, 0, one, 0, 2 * one, 0, 0]);
        drop((skips, node, over));
        check([one, 0, 0, 0, 0, 0, 0]);
        let snap = telemetry.snapshot();
        let count = |n, k| snap.counter(n, &[("kind", k)]).unwrap();
        assert_eq!(count(QUERY_HOLDS, "vector_probe"), 1);
        assert_eq!(count(QUERY_OVER_BUDGET, "vector_probe"), 1);
        assert_eq!(count(QUERY_OVER_BUDGET, "skip_tables"), 0);
        assert_eq!(count(QUERY_OVERSHOOT, "vector_probe"), 2 * one);
        // Each hold evicted one entry to fit beside the cached ones.
        assert_eq!(count(QUERY_EVICTED, "skip_tables"), one);
        assert_eq!(count(QUERY_EVICTED, "filter_node"), one);
        assert_eq!(count(QUERY_EVICTED, "vector_probe"), 0);
        let peak = |k| snap.gauge(QUERY_KIND_PEAK, &[("kind", k)]).unwrap() as u64;
        assert_eq!([peak("entries"), peak("skip_tables")], [3 * one, 2 * one]);
    }

    #[test]
    fn an_entry_cap_evicts_even_when_bytes_fit() {
        let lru = Lru::<u8, Vec<u8>>::with_max_entries(1 << 20, 2, metrics::gauge!("lru"));
        for k in 0..3 {
            lru.get_or_load::<()>(&k, || Ok(vec![k])).unwrap();
        }
        let cached: Vec<u8> = (0..3).filter(|k| lru.lock().map.contains_key(k)).collect();
        assert_eq!(cached, vec![1, 2]);
    }

    /// std's `ArcInner<V>`, and the `BTreeMap<u64, K>` leaf and internal nodes (11 slots).
    type ArcInner<V> = (usize, usize, V);
    type BTreeLeaf<K> = (usize, u16, u16, [u64; 11], [K; 11]);
    type BTreeInternal<K> = (BTreeLeaf<K>, [usize; 12]);

    /// Per-entry heap from `size_of`: the `Arc`, a hash slot at 64/7 slots per entry (7/8 load,
    /// a table shrunk once 4 times oversized, and its own rounding), and a leaf plus an internal
    /// node shared by 5 entries, the least a B-tree node holds.
    fn entry_bound<K, V>() -> u64 {
        allocated(size_of::<ArcInner<V>>())
            + (size_of::<(K, Entry<V>)>() as u64 + 1) * 64 / 7
            + (allocated(size_of::<BTreeLeaf<K>>()) + allocated(size_of::<BTreeInternal<K>>())) / 5
    }

    #[test]
    fn entry_bytes_covers_each_caches_size_of_bound() {
        use crate::fs::FsFile;
        use crate::log::read::PackDirectory;
        let bounds = [
            ("blocks", entry_bound::<(u64, u64, u64), Vec<u8>>()),
            (".dirs", entry_bound::<(u64, u64), PackDirectory>()),
            ("handles", entry_bound::<(u64, u64), Box<dyn FsFile>>()),
            ("frame tables", entry_bound::<(u64, u64), Vec<FrameSlot>>()),
            (
                "projections",
                entry_bound::<(u64, u64, u64), Box<crate::log::read::ProjectionIndex>>(),
            ),
            (
                "codebooks",
                entry_bound::<(u64, u64, u64), thoth_format::Codebook>(),
            ),
            (
                "exclusions",
                entry_bound::<(u64, u64), crate::log::view::Excluded>(),
            ),
        ];
        for (cache, bound) in bounds {
            assert!(
                bound <= Lru::<u8, Vec<u8>>::ENTRY_BYTES,
                "{cache}: {bound} B per entry"
            );
        }
        assert_eq!(
            bounds.map(|b| b.1),
            [707, 665, 585, 601, 691, 819, 601],
            "update ENTRY_BYTES' doc"
        );
        let resident = entry_bound::<(u64, String), crate::vector::ResidentLists>();
        assert_eq!(resident, 962, "update RESIDENT_ENTRY_EXTRA's doc");
        assert!(resident <= Lru::<u8, Vec<u8>>::ENTRY_BYTES + crate::vector::RESIDENT_ENTRY_EXTRA);
        let lexicons = entry_bound::<(u64, String, u32), crate::search::Cached>();
        assert_eq!(lexicons, 1035, "update LEXICON_ENTRY_EXTRA's doc");
        // Uncharged, like Pack handles: P6's per-handle cost, beside the path's own allocation.
        let index_handles = entry_bound::<(u64, String), Box<dyn crate::fs::FsFile>>();
        assert_eq!(index_handles, 802, "update P6's index handle cost");
        let extra = crate::search::LEXICON_ENTRY_EXTRA;
        assert!(lexicons <= Lru::<u8, Vec<u8>>::ENTRY_BYTES + extra);
    }

    /// Counts the drops that ran while its cache's mutex was free.
    struct Probe {
        cache: Arc<std::sync::OnceLock<std::sync::Weak<Lru<u8, Probe>>>>,
        unlocked_drops: Arc<std::sync::atomic::AtomicUsize>,
    }

    impl HeapBytes for Probe {
        fn heap_bytes(&self) -> u64 {
            0
        }
    }

    impl Drop for Probe {
        fn drop(&mut self) {
            let lru = self.cache.get().and_then(std::sync::Weak::upgrade);
            if lru.is_some_and(|lru| lru.inner.try_lock().is_ok()) {
                self.unlocked_drops
                    .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            }
        }
    }

    #[test]
    fn evicted_and_released_values_drop_outside_the_lock() {
        // A value may be a Pack handle whose close blocks, or a big block to free.
        let cache = Arc::new(std::sync::OnceLock::new());
        let unlocked_drops = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let lru = Arc::new(Lru::with_max_entries(u64::MAX, 2, metrics::gauge!("lru")));
        cache.set(Arc::downgrade(&lru)).unwrap();
        let probe = || {
            Ok::<_, ()>(Probe {
                cache: cache.clone(),
                unlocked_drops: unlocked_drops.clone(),
            })
        };
        for k in 0..4 {
            drop(lru.get_or_load(&k, probe).unwrap());
        }
        let count = || unlocked_drops.load(std::sync::atomic::Ordering::Relaxed);
        assert_eq!(count(), 2, "two evictions");
        lru.retain(|_| false);
        assert_eq!(count(), 4, "two released");
    }

    #[test]
    fn retain_drops_refused_entries_and_their_bytes() {
        let telemetry = Telemetry::new();
        let one = Lru::<(u8, u8), Vec<u8>>::charge(&vec![0]);
        let lru = telemetry.in_scope(|| Lru::new(4 * one, metrics::gauge!("lru")));
        for k in [(1, 0), (2, 0), (1, 1), (2, 1)] {
            lru.get_or_load::<()>(&k, || Ok(vec![k.1])).unwrap();
        }
        lru.retain(|k| k.0 != 1);
        assert_eq!(lru.bytes(), 2 * one);
        assert_eq!(
            telemetry.snapshot().gauge("lru", &[]),
            Some(2.0 * one as f64)
        );
        // The use order forgot them too: two new entries fit without evicting the kept ones.
        for k in [(3, 0), (3, 1)] {
            lru.get_or_load::<()>(&k, || Ok(vec![k.1])).unwrap();
        }
        let cached = |k| lru.lock().map.contains_key(&k);
        assert!([(2, 0), (2, 1), (3, 0), (3, 1)].into_iter().all(cached));
        assert!(!cached((1, 0)) && !cached((1, 1)));
        lru.get_or_load::<()>(&(4, 0), || Ok(vec![0])).unwrap();
        assert!(!cached((2, 0)), "the oldest kept entry is evicted first");
    }

    #[test]
    fn a_counted_cache_reports_its_hits_and_misses_under_its_pool() {
        use crate::config::Pool;
        use crate::telemetry::{CACHE_HITS, CACHE_MISSES};
        let telemetry = Telemetry::new();
        let lru = telemetry.in_scope(|| {
            Lru::<u8, Vec<u8>>::new(1 << 20, metrics::gauge!("lru")).counted(Pool::BlockCache)
        });
        lru.get_or_load::<()>(&1, || Ok(vec![1])).unwrap();
        lru.get_or_load::<()>(&1, || Ok(vec![1])).unwrap();
        lru.get(&1);
        lru.get(&2);
        let snap = telemetry.snapshot();
        let pool = [("pool", Pool::BlockCache.name())];
        assert_eq!(snap.counter(CACHE_HITS, &pool), Some(2));
        assert_eq!(snap.counter(CACHE_MISSES, &pool), Some(2));
        // Served over the budget, never cached: every load counts.
        for _ in 0..2 {
            lru.get_or_load::<()>(&3, || Ok(vec![0; 2 << 20])).unwrap();
        }
        let snap = telemetry.snapshot();
        assert_eq!(
            snap.counter(crate::telemetry::CACHE_UNCACHED, &pool),
            Some(2)
        );
    }

    #[test]
    fn concurrent_misses_of_a_key_share_one_load_and_a_failed_load_is_retried() {
        use std::sync::atomic::{AtomicUsize, Ordering::Relaxed};
        let lru = Lru::<u8, Vec<u8>>::new(1 << 20, Gauge::noop());
        let (loads, barrier) = (AtomicUsize::new(0), std::sync::Barrier::new(8));
        std::thread::scope(|s| {
            for _ in 0..8 {
                s.spawn(|| {
                    barrier.wait();
                    let v = lru.get_or_load_once::<()>(&1, || {
                        loads.fetch_add(1, Relaxed);
                        std::thread::sleep(std::time::Duration::from_millis(20));
                        Ok(vec![1])
                    });
                    assert_eq!(*v.unwrap(), vec![1]);
                });
            }
        });
        assert_eq!(loads.load(Relaxed), 1);
        assert!(lru.get_or_load_once::<()>(&2, || Err(())).is_err());
        assert_eq!(
            *lru.get_or_load_once::<()>(&2, || Ok(vec![2])).unwrap(),
            vec![2]
        );
        assert!(
            lru.loading.lock().unwrap().is_empty(),
            "a finished load stays in flight"
        );
        let one = Lru::<u8, Vec<u8>>::charge(&vec![1]);
        assert_eq!(lru.bytes(), 2 * one);
        lru.remove(&1);
        lru.remove(&9);
        assert_eq!(lru.bytes(), one);
        assert!(lru.get(&1).is_none() && lru.get(&2).is_some());
    }
}

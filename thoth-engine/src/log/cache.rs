//! A byte-budgeted LRU cache: the canonical block cache and the block directory cache. Each
//! entry is charged the heap its value owns plus the heap the cache spends on the entry, both
//! as the allocator rounds them, and the cache its hash table's live allocation.
use crate::config::Pool;
use crate::telemetry::{
    CACHE_HITS, CACHE_MISSES, CACHE_UNCACHED, QUERY_EVICTED, QUERY_HOLDS, QUERY_KIND_BYTES,
    QUERY_KIND_PEAK, QUERY_OVERSHOOT, QUERY_OVERSHOOT_MAX, QUERY_OVER_BUDGET,
};
use metrics::{Counter, Gauge};
use std::collections::{BTreeMap, HashMap};
use std::hash::{Hash, RandomState};
use std::mem::size_of;
use std::sync::{Arc, Mutex};
use thoth_format::{BlockDirectory, DirEntry, FrameSlot};

/// At least the bytes the system allocator holds for an `n`-byte request: `n` plus 32 bytes
/// (glibc sizes a mapped chunk `roundup(roundup(n + 8, 16) + 8, page)`, so up to `n + 31` before
/// the page rounding), rounded up to the size class quantum of the target's allocator for that
/// size. macOS 27 rounds to 16 B up to 128 B, then to four classes per doubling up to 32 KiB
/// (32 B steps to 256 B, 64 B to 512 B, ... 4 KiB to 32 KiB), and to a 16 KiB page beyond
/// (thoth-ng-sv2z; macOS before it rounded to 512 B up to 32 KiB and 32 KiB up to 8 MiB).
/// Elsewhere glibc is assumed: 16 B on its heap below 128 KiB, its lowest mmap threshold (it
/// only rises), and a 4 KiB page from there, where it may map the chunk. macOS's old 32 KiB
/// quantum charged glibc's 64-69 KiB soak blocks ~1.45x their heap (thoth-ng-d9f). Not
/// covered: earlier macOS releases (the charge may fall short of their coarser classes),
/// jemalloc or mimalloc size classes, musl's mallocng, a lowered `M_MMAP_THRESHOLD`, and glibc
/// mapping chunks on a kernel with 64 KiB pages.
pub const fn allocated(n: usize) -> u64 {
    const KIB: usize = 1024;
    let m = n + 32;
    let quantum = match n {
        0 => return 0,
        _ if !cfg!(target_os = "macos") => match n < 128 * KIB {
            true => 16,
            false => 4 * KIB,
        },
        _ if m <= 128 => 16,
        _ if m <= 32 * KIB => 1 << ((m - 1).ilog2() - 2),
        _ => 16 * KIB,
    };
    m.next_multiple_of(quantum) as u64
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
    /// A rescore's candidates and scores, its prepared query rows and each reader's rows.
    Rescore,
}

impl HoldKind {
    /// Label values, the cached entries first.
    pub const NAMES: [&str; 8] = [
        "entries",
        "filter_matches",
        "filter_node",
        "filter_numeric",
        "skip_tables",
        "vector_exact",
        "vector_probe",
        "rescore",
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

/// std's `ArcInner<V>`, and the `BTreeMap<u64, K>` leaf and internal nodes (11 slots).
type ArcInner<V> = (usize, usize, V);
type BTreeLeaf<K> = (usize, u16, u16, [u64; 11], [K; 11]);
type BTreeInternal<K> = (BTreeLeaf<K>, [usize; 12]);

struct Entry<V> {
    value: Arc<V>,
    bytes: u64,
    tick: u64,
}

/// hashbrown's map, for its `allocation_size`, under std's SipHash: lexicon keys are query terms.
type Table<K, V> = hashbrown::HashMap<K, Entry<V>, RandomState>;

struct Inner<K, V> {
    map: Table<K, V>,
    /// `map`'s allocation, by [`allocated`] size, charged in `bytes`.
    table: u64,
    /// The most entries `map` held since its table last shrank.
    peak: usize,
    /// Use order: oldest tick first.
    order: BTreeMap<u64, K>,
    tick: u64,
    /// Charged for the entries, the hash table and the [`Held`] working memory.
    bytes: u64,
    /// Charged for the [`Held`] working memory, at most the budget.
    held: u64,
    /// `bytes` by [`HoldKind::NAMES`]: the entries, then each kind's holds; their peaks, and
    /// each kind's largest overshoot.
    by_kind: [u64; 8],
    peak_by_kind: [u64; 8],
    overshoot_max: [u64; 8],
}

/// Holds at most `budget` bytes, each entry charged [`Lru::charge`] and the hash table its
/// allocation. A value charged more than the whole budget is returned but never cached.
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
    /// Heap the cache spends per entry beyond the value's buffers and the hash table (charged
    /// whole, as allocated), by `size_of` on std's types for this cache's key and value: its
    /// `Arc`, and its use-order B-tree share (a non-root node holds at least 5 entries, so there
    /// are at most n/5 leaves and a fifth as many internal nodes). Left to a fixed allowance per
    /// cache: the B-tree's root nodes, under 2 KiB. `tests/cache_alloc.rs` checks the charge
    /// against the allocator.
    pub const ENTRY_BYTES: u64 = allocated(size_of::<ArcInner<V>>())
        + (allocated(size_of::<BTreeLeaf<K>>()) + allocated(size_of::<BTreeInternal<K>>()) / 5) / 5;

    /// What the hash table of `entries` inserted with none removed is charged; tests size
    /// budgets with it.
    pub fn table_charge(entries: usize) -> u64 {
        allocated(
            Table::<K, V>::with_capacity_and_hasher(entries, RandomState::new()).allocation_size(),
        )
    }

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
                map: Table::default(),
                table: 0,
                peak: 0,
                order: BTreeMap::new(),
                tick: 0,
                bytes: 0,
                held: 0,
                by_kind: [0; 8],
                peak_by_kind: [0; 8],
                overshoot_max: [0; 8],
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
        self.load_once(key, load, |k, v| self.put(k, v))
    }

    /// Loads `key` once at a time and `admit`s the value; see [`Lru::get_or_load_once`].
    fn load_once<E>(
        &self,
        key: &K,
        load: impl FnOnce() -> Result<V, E>,
        admit: impl FnOnce(K, Arc<V>),
    ) -> Result<Arc<V>, E> {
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
            admit(key.clone(), Arc::clone(v));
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

    /// Bytes charged for the cached entries and their hash table.
    pub fn bytes(&self) -> u64 {
        self.lock().bytes
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, Inner<K, V>> {
        self.inner.lock().unwrap_or_else(|p| p.into_inner())
    }

    pub fn get(&self, key: &K) -> Option<Arc<V>> {
        self.lookup(key, true)
    }

    /// As [`Lru::get`], but a miss is not counted: a reader taking ahead what it may never
    /// need, which counts its miss if it then loads the key.
    pub fn get_ahead(&self, key: &K) -> Option<Arc<V>> {
        self.lookup(key, false)
    }

    /// [`Lru::get`] of `first` if `keep` takes it, else of `second`, under one lock: rerank
    /// looks up each candidate's frame, then its block (thoth-ng-7wq9).
    pub fn get_either(&self, first: &K, keep: impl Fn(&V) -> bool, second: &K) -> Option<Arc<V>> {
        let mut inner = self.lock();
        (self.lookup_in(&mut inner, first, true))
            .filter(|v| keep(v))
            .or_else(|| self.lookup_in(&mut inner, second, true))
    }

    fn lookup(&self, key: &K, count_miss: bool) -> Option<Arc<V>> {
        self.lookup_in(&mut self.lock(), key, count_miss)
    }

    fn lookup_in(&self, inner: &mut Inner<K, V>, key: &K, count_miss: bool) -> Option<Arc<V>> {
        inner.tick += 1;
        let tick = inner.tick;
        let Some(entry) = inner.map.get_mut(key) else {
            if count_miss {
                self.misses.increment(1);
            }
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
        self.put_all(std::iter::once((key, value)));
    }

    /// [`Lru::put`] of each entry in turn, under one lock: rerank caches its frames a run at a
    /// time, each `put` having queued its threads on the lock (thoth-ng-7wq9).
    pub fn put_all(&self, entries: impl IntoIterator<Item = (K, Arc<V>)>) {
        // Declared before the guard, so removed values drop after the unlock: freeing a big
        // block or closing a Pack handle never stalls other readers.
        let (mut removed, mut uncached) = (Vec::new(), Vec::new());
        let mut inner = self.lock();
        for (key, value) in entries {
            let bytes = Self::charge(&value);
            if bytes > self.budget {
                self.uncached.increment(1);
                uncached.push(value);
                continue;
            }
            inner.tick += 1;
            let tick = inner.tick;
            if let Some(old) = inner.map.insert(key.clone(), Entry { value, bytes, tick }) {
                inner.order.remove(&old.tick);
                inner.bytes -= old.bytes;
                removed.push(old);
            }
            inner.peak = inner.peak.max(inner.map.len());
            inner.order.insert(tick, key);
            inner.bytes += bytes;
            Self::retable(&mut inner);
            self.evict(&mut inner, &mut removed);
        }
    }

    /// Evicts the least recently used entries until the cache is within its budget and cap.
    /// Held bytes never exceed the budget, so the entries and the table cover what is over it:
    /// once the entries are gone, `settle` frees the table.
    fn evict(&self, inner: &mut Inner<K, V>, removed: &mut Vec<Entry<V>>) {
        while inner.bytes > self.budget || inner.map.len() > self.max_entries {
            let Some((_, k)) = inner.order.pop_first() else {
                break;
            };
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
            kind: Some(kind),
        }
    }

    /// Charges `bytes` beside the cached entries until the guard drops if they fit the free
    /// room, evicting nothing ([`Lru::has_room`]); else `None`. For a value built to be
    /// [`Lru::put_reserved`], so the pool covers it from before its buffers are allocated.
    pub fn reserve(&self, bytes: u64) -> Option<Held<'_, K, V>> {
        let mut inner = self.lock();
        if !self.room(&inner, bytes) {
            return None;
        }
        inner.held += bytes;
        inner.bytes += bytes;
        self.settle(&mut inner);
        Some(Held {
            lru: self,
            bytes,
            kind: None,
        })
    }

    /// Whether `bytes` more fit beside the cached entries, evicting nothing.
    pub fn has_room(&self, bytes: u64) -> bool {
        self.room(&self.lock(), bytes)
    }

    /// Whether an entry charged `bytes` fits beside the cached ones, the table grown for it.
    fn room(&self, inner: &Inner<K, V>, bytes: u64) -> bool {
        let table = match (
            inner.map.len() < inner.map.capacity(),
            inner.map.allocation_size(),
        ) {
            (true, _) => inner.table,
            (false, 0) => Self::table_charge(1),
            // A full table grows to at most twice its buckets, so at most twice its allocation.
            (false, size) => allocated(2 * size),
        };
        inner.bytes - inner.table + table + bytes <= self.budget
            && inner.map.len() < self.max_entries
    }

    /// Caches `value` only if it fits beside the cached entries and `key` is not cached,
    /// evicting nothing; whether it did.
    pub fn put_if_room(&self, key: K, value: Arc<V>) -> bool {
        self.put_in(0, key, value)
    }

    /// [`Lru::put_if_room`] into the room `reserved` holds: under one lock its charge passes to
    /// the entry, so the pool never counts the value twice nor not at all. If it does not fit,
    /// `value` drops (if not shared) while `reserved` still charges for it.
    pub fn put_reserved(&self, reserved: &mut Held<'_, K, V>, key: K, value: Arc<V>) -> bool {
        debug_assert!(std::ptr::eq(reserved.lru, self), "reserved from this cache");
        let done = self.put_in(reserved.bytes, key, value);
        if done {
            reserved.bytes = 0;
        }
        done
    }

    /// [`Lru::put_if_room`], the room counting `reserved` held bytes, released if it fits.
    fn put_in(&self, reserved: u64, key: K, value: Arc<V>) -> bool {
        let bytes = Self::charge(&value);
        let mut inner = self.lock();
        inner.bytes -= reserved;
        if !self.room(&inner, bytes) || inner.map.contains_key(&key) {
            inner.bytes += reserved;
            return false;
        }
        inner.held -= reserved;
        inner.tick += 1;
        let tick = inner.tick;
        inner.map.insert(key.clone(), Entry { value, bytes, tick });
        inner.peak = inner.peak.max(inner.map.len());
        inner.order.insert(tick, key);
        inner.bytes += bytes;
        self.settle(&mut inner);
        debug_assert!(
            inner.bytes <= self.budget,
            "room() bounds the table's growth"
        );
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

    /// Charges `map`'s allocation as it is now.
    fn retable(inner: &mut Inner<K, V>) {
        let table = allocated(inner.map.allocation_size());
        inner.bytes = inner.bytes - inner.table + table;
        inner.table = table;
    }

    fn settle(&self, inner: &mut Inner<K, V>) {
        // hashbrown never shrinks on remove: give back the table once half its peak is gone,
        // and all of it once the map is empty.
        let len = inner.map.len();
        if 2 * len <= inner.peak && len < inner.peak {
            inner.map.shrink_to(len);
            inner.peak = len;
        }
        Self::retable(inner);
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

/// A search's working memory, held in `memory.query_bytes` (the exclusions' pool).
pub(crate) type QueryHeld<'a> = Held<'a, (u64, u64), super::view::Excluded>;

/// Working memory charged to an [`Lru`]'s budget until dropped ([`Lru::hold`]).
pub struct Held<'a, K: Hash + Eq + Clone, V: HeapBytes> {
    lru: &'a Lru<K, V>,
    bytes: u64,
    /// `None` for a [`Lru::reserve`].
    kind: Option<HoldKind>,
}

impl<K: Hash + Eq + Clone, V: HeapBytes> Drop for Held<'_, K, V> {
    fn drop(&mut self) {
        let mut inner = self.lru.lock();
        inner.held -= self.bytes;
        inner.bytes -= self.bytes;
        if let Some(k) = self.kind {
            inner.by_kind[k as usize] -= self.bytes;
        }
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
        // The fourth entry grows the table to 4 entries' size.
        let table = Lru::<u8, Vec<u8>>::table_charge(4);
        let lru = Lru::<u8, Vec<u8>>::new(3 * one + table, metrics::gauge!("lru"));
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
        let table = Lru::<u8, Vec<u8>>::table_charge(2);
        let lru = Lru::<u8, Vec<u8>>::new(2 * one + table, metrics::gauge!("lru"));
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

    /// thoth-ng-o1qu.8: a reservation is taken from the free room only, and its charge passes
    /// to the entry with no double count; one whose value does not fit, or is abandoned,
    /// charges until dropped and leaves nothing behind.
    #[test]
    fn a_reservation_charges_from_the_free_room_until_its_value_is_cached_or_dropped() {
        type Cache = Lru<u8, Vec<u8>>;
        let one = Cache::charge(&vec![0]);
        let table = Cache::table_charge(2);
        let lru = Cache::new(2 * one + table, metrics::gauge!("lru"));
        assert!(lru.put_if_room(0, Arc::new(vec![0])));
        let cached = lru.bytes();
        assert!(lru.reserve(2 * one).is_none(), "evicts nothing for room");
        assert_eq!(lru.bytes(), cached);
        // Abandoned (a failed load): released on drop.
        drop(lru.reserve(one).unwrap());
        assert_eq!(lru.bytes(), cached);
        // Cached: the entry takes the charge over.
        let mut reserved = lru.reserve(one).unwrap();
        assert_eq!(lru.bytes(), cached + one);
        assert!(!lru.has_room(1), "the reservation holds the room");
        assert!(lru.put_reserved(&mut reserved, 1, Arc::new(vec![1])));
        assert_eq!(lru.bytes(), 2 * one + table, "charged once, as the entry");
        drop(reserved);
        assert_eq!(lru.bytes(), 2 * one + table);
        // Not fitting: charged until dropped, value first, then nothing is left.
        lru.remove(&1);
        let before = lru.bytes();
        let mut reserved = lru.reserve(one).unwrap();
        let value = Arc::new(vec![2; 1 << 10]);
        let weak = Arc::downgrade(&value);
        assert!(!lru.put_reserved(&mut reserved, 2, value));
        assert!(weak.upgrade().is_none(), "the value is dropped");
        assert_eq!(lru.bytes(), before + one, "still reserved");
        drop(reserved);
        assert_eq!(lru.bytes(), before);
        assert!(!lru.lock().map.contains_key(&2));
    }

    #[test]
    fn held_bytes_evict_entries_until_dropped_and_beyond_the_room_charge_nothing() {
        let one = Lru::<u8, Vec<u8>>::charge(&vec![0]);
        let table = Lru::<u8, Vec<u8>>::table_charge(3);
        let lru = Lru::<u8, Vec<u8>>::new(3 * one + table, metrics::gauge!("lru"));
        for k in 0..3 {
            lru.put(k, Arc::new(vec![k]));
        }
        let held = lru.hold(HoldKind::FilterNode, 2 * one);
        assert_eq!(lru.bytes(), 3 * one + table);
        let cached: Vec<u8> = (0..3).filter(|k| lru.lock().map.contains_key(k)).collect();
        assert_eq!(cached, vec![2], "the least recently used made room");
        assert_eq!(
            lru.hold(HoldKind::FilterNode, 2 * one + table).bytes,
            0,
            "only one entry's room and the table are left to hold"
        );
        lru.put(3, Arc::new(vec![3]));
        lru.put(4, Arc::new(vec![4]));
        assert_eq!(
            lru.bytes(),
            3 * one + table,
            "entries take only what the hold leaves"
        );
        drop(held);
        assert_eq!(lru.bytes(), one + table);
        // Holds alone may evict every entry, and then the table goes too.
        let all = lru.hold(HoldKind::FilterNode, 3 * one + table);
        assert!(lru.lock().map.is_empty());
        assert_eq!(lru.bytes(), 3 * one + table);
        drop(all);
        assert_eq!(lru.bytes(), 0);
    }

    #[test]
    fn the_per_kind_gauges_sum_to_the_pool_and_count_what_went_over() {
        use crate::telemetry::*;
        let telemetry = Telemetry::new();
        let one = Lru::<u8, Vec<u8>>::charge(&vec![0]);
        let t = Lru::<u8, Vec<u8>>::table_charge(3);
        let lru = telemetry.in_scope(|| Lru::new(4 * one + t, metrics::gauge!("pool")).by_kind());
        let check = |want: [u64; 8]| {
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
        check([3 * one + t, 0, 0, 0, 0, 0, 0, 0]);
        let skips = lru.hold(HoldKind::SkipTables, 2 * one);
        let node = lru.hold(HoldKind::FilterNode, one);
        check([one + t, 0, one, 0, 2 * one, 0, 0, 0]);
        let over = lru.hold(HoldKind::VectorProbe, 3 * one);
        assert_eq!(over.bytes, 0, "beyond the room: charged nothing");
        check([one + t, 0, one, 0, 2 * one, 0, 0, 0]);
        drop((skips, node, over));
        check([one + t, 0, 0, 0, 0, 0, 0, 0]);
        let snap = telemetry.snapshot();
        let count = |n, k| snap.counter(n, &[("kind", k)]).unwrap();
        assert_eq!(count(QUERY_HOLDS, "vector_probe"), 1);
        assert_eq!(count(QUERY_OVER_BUDGET, "vector_probe"), 1);
        assert_eq!(count(QUERY_OVER_BUDGET, "skip_tables"), 0);
        assert_eq!(count(QUERY_OVERSHOOT, "vector_probe"), 2 * one - t);
        // Each hold evicted one entry to fit beside the cached ones.
        assert_eq!(count(QUERY_EVICTED, "skip_tables"), one);
        assert_eq!(count(QUERY_EVICTED, "filter_node"), one);
        assert_eq!(count(QUERY_EVICTED, "vector_probe"), 0);
        let peak = |k| snap.gauge(QUERY_KIND_PEAK, &[("kind", k)]).unwrap() as u64;
        assert_eq!(
            [peak("entries"), peak("skip_tables")],
            [3 * one + t, 2 * one]
        );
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

    /// P6 quotes these; the charge itself is checked against the allocator in
    /// `tests/cache_alloc.rs`.
    #[test]
    fn each_caches_entry_bytes_come_from_size_of() {
        use crate::fs::FsFile;
        use crate::log::read::{PackDirectory, ProjectionIndex};
        let entry_bytes = [
            Lru::<(u64, u64, u64), Vec<u8>>::ENTRY_BYTES,
            Lru::<(u64, u64), PackDirectory>::ENTRY_BYTES,
            Lru::<(u64, u64), Box<dyn FsFile>>::ENTRY_BYTES,
            Lru::<(u64, u64), Vec<FrameSlot>>::ENTRY_BYTES,
            Lru::<(u64, u64, u64), Box<ProjectionIndex>>::ENTRY_BYTES,
            Lru::<(u64, u64, u64), thoth_format::Codebook>::ENTRY_BYTES,
            Lru::<(u64, u64), crate::log::view::Excluded>::ENTRY_BYTES,
            Lru::<(u64, String), crate::vector::ResidentLists>::ENTRY_BYTES,
            Lru::<(u64, String, u32), crate::search::Cached>::ENTRY_BYTES,
            Lru::<(u64, String), Box<dyn FsFile>>::ENTRY_BYTES,
        ];
        // Blocks, .dirs, Pack handles, frame tables, Projection indexes, Codebooks, exclusion
        // sets, resident lists, lexicon entries, index file handles.
        // macOS 27's coarser classes above 128 B round the B-tree nodes up (thoth-ng-sv2z).
        let expected = match cfg!(target_os = "macos") {
            true => [190, 241, 145, 161, 174, 302, 161, 448, 350, 192],
            false => [179, 224, 144, 160, 163, 291, 160, 410, 334, 186],
        };
        assert_eq!(entry_bytes, expected, "update P6");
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
        let t = Lru::<(u8, u8), Vec<u8>>::table_charge(4);
        let lru =
            telemetry.in_scope(|| Lru::<(u8, u8), _>::new(4 * one + t, metrics::gauge!("lru")));
        for k in [(1, 0), (2, 0), (1, 1), (2, 1)] {
            lru.get_or_load::<()>(&k, || Ok(vec![k.1])).unwrap();
        }
        lru.retain(|k| k.0 != 1);
        let half = 2 * one + Lru::<(u8, u8), Vec<u8>>::table_charge(2);
        assert_eq!(lru.bytes(), half, "half the peak gone: the table shrinks");
        assert_eq!(telemetry.snapshot().gauge("lru", &[]), Some(half as f64));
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
        let t = Lru::<u8, Vec<u8>>::table_charge(2);
        assert_eq!(lru.bytes(), 2 * one + t);
        lru.remove(&1);
        lru.remove(&9);
        assert_eq!(lru.bytes(), one + t);
        assert!(lru.get(&1).is_none() && lru.get(&2).is_some());
    }
}

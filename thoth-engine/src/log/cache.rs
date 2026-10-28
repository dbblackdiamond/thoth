//! A byte-budgeted LRU cache: the canonical block cache and the block directory cache. Each
//! entry is charged the heap its value owns plus the heap the cache spends on the entry, both
//! as the allocator rounds them.
use metrics::Gauge;
use std::collections::{BTreeMap, HashMap};
use std::hash::Hash;
use std::mem::size_of;
use std::sync::atomic::AtomicUsize;
use std::sync::{Arc, Mutex};
use thoth_format::{BlockDirectory, DirEntry};

/// At least the bytes the system allocator holds for an `n`-byte request: `n` plus 16 header
/// bytes (glibc's heap chunks have 8, its mmapped chunks 16), rounded up to the largest size
/// class quantum of macOS libmalloc and glibc for that size. macOS rounds to 16 B up to 1008 B,
/// 512 B up to 32 KiB, 32 KiB up to 8 MiB and a 16 KiB page beyond; glibc rounds to 16 B on its
/// heap and to a 4 KiB page when it maps a chunk. Not covered: jemalloc or mimalloc size
/// classes, and glibc mapping chunks over 32 KiB on a kernel with 64 KiB pages.
pub const fn allocated(n: usize) -> u64 {
    const KIB: usize = 1024;
    let quantum = match n {
        0 => return 0,
        1..=1008 => 16,
        1009..=32768 => 512,
        32769..=8388608 => 32 * KIB,
        _ => 16 * KIB,
    };
    (n + 16).next_multiple_of(quantum) as u64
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

impl HeapBytes for BlockDirectory {
    fn heap_bytes(&self) -> u64 {
        allocated(self.entries.capacity() * size_of::<DirEntry>())
    }
}

/// std's `ArcInner<V>`: strong and weak counts, then the value.
type ArcInner<V> = (AtomicUsize, AtomicUsize, V);
/// std's B-tree `LeafNode<u64, K>`: parent, parent index and length, 11 keys, 11 values.
type BTreeLeaf<K> = (usize, u16, u16, [u64; 11], [K; 11]);
/// std's B-tree `InternalNode`: a leaf and 12 edges.
type BTreeInternal<K> = (BTreeLeaf<K>, [usize; 12]);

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
    bytes: u64,
}

/// Holds at most `budget` bytes, each entry charged [`Lru::charge`]. A value charged more than
/// the whole budget is returned but never cached.
pub struct Lru<K, V> {
    inner: Mutex<Inner<K, V>>,
    budget: u64,
    /// At most this many entries, whatever their bytes (each may hold a file handle).
    max_entries: usize,
    gauge: Gauge,
}

impl<K: Hash + Eq + Clone, V: HeapBytes> Lru<K, V> {
    /// Heap the cache spends per entry, beyond the value's own:
    /// - the `Arc` holding the value;
    /// - its hash slot, `(K, Entry)` and a control byte, 64/7 times: hashbrown fills at most 7/8
    ///   of its buckets, `insert` shrinks a table more than 4 times too big, and the table's own
    ///   allocation may round up by as much again (a 32 KiB macOS quantum);
    /// - its share of the use-order B-tree: a non-root node holds at least 5 entries, and there
    ///   is at most one internal node per leaf.
    pub const ENTRY_BYTES: u64 = allocated(size_of::<ArcInner<V>>())
        + (size_of::<(K, Entry<V>)>() as u64 + 1) * 64 / 7
        + (allocated(size_of::<BTreeLeaf<K>>()) + allocated(size_of::<BTreeInternal<K>>())) / 5;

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
            }),
            budget,
            max_entries,
            gauge,
        }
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
        let value = load()?;
        let bytes = Self::charge(&value);
        let value = Arc::new(value);
        if bytes <= self.budget {
            self.insert(key.clone(), Arc::clone(&value), bytes);
        }
        Ok(value)
    }

    /// Bytes charged for the cached entries.
    pub fn bytes(&self) -> u64 {
        self.lock().bytes
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, Inner<K, V>> {
        self.inner.lock().unwrap_or_else(|p| p.into_inner())
    }

    fn get(&self, key: &K) -> Option<Arc<V>> {
        let mut inner = self.lock();
        inner.tick += 1;
        let tick = inner.tick;
        let entry = inner.map.get_mut(key)?;
        let old = std::mem::replace(&mut entry.tick, tick);
        let value = Arc::clone(&entry.value);
        let k = inner.order.remove(&old).expect("order tracks every entry");
        inner.order.insert(tick, k);
        Some(value)
    }

    fn insert(&self, key: K, value: Arc<V>, bytes: u64) {
        let mut inner = self.lock();
        inner.tick += 1;
        let tick = inner.tick;
        if let Some(old) = inner.map.insert(key.clone(), Entry { value, bytes, tick }) {
            inner.order.remove(&old.tick);
            inner.bytes -= old.bytes;
        }
        inner.order.insert(tick, key);
        inner.bytes += bytes;
        while inner.bytes > self.budget || inner.map.len() > self.max_entries {
            let (_, k) = inner.order.pop_first().expect("bytes > 0 means entries");
            let e = inner.map.remove(&k).expect("order tracks every entry");
            inner.bytes -= e.bytes;
        }
        // hashbrown never shrinks on remove; this keeps ENTRY_BYTES' slot count an upper bound.
        if inner.map.capacity() > 4 * inner.map.len() {
            let len = inner.map.len();
            inner.map.shrink_to(len);
        }
        self.gauge.set(inner.bytes as f64);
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
    fn a_charge_covers_the_size_classes_measured_on_macos() {
        // (request, bytes malloc_size reported on macOS 15, arm64)
        for (n, held) in [
            (1, 16),
            (1000, 1008),
            (1025, 1536),
            (32_769, 65_536),
            (65_537, 98_304),
            (131_073, 163_840),
            (262_145, 294_912),
            (8_388_609, 8_404_992),
        ] {
            assert!(allocated(n) >= held, "{n}: {} < {held}", allocated(n));
            assert!(allocated(n) <= held + 32 * 1024, "{n}: {}", allocated(n));
        }
        assert_eq!(allocated(0), 0, "an empty Vec allocates nothing");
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
    fn an_entry_cap_evicts_even_when_bytes_fit() {
        let lru = Lru::<u8, Vec<u8>>::with_max_entries(1 << 20, 2, metrics::gauge!("lru"));
        for k in 0..3 {
            lru.get_or_load::<()>(&k, || Ok(vec![k])).unwrap();
        }
        let cached: Vec<u8> = (0..3).filter(|k| lru.lock().map.contains_key(k)).collect();
        assert_eq!(cached, vec![1, 2]);
    }
}

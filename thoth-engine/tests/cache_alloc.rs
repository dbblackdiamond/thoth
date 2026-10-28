//! The read caches charge at least what the allocator really holds for them. A counting global
//! allocator measures each test thread's live heap, as the allocator rounds it.
use std::alloc::{GlobalAlloc, Layout, System};
use std::cell::Cell;
use thoth_engine::log::cache::Lru;
use thoth_format::{BlockDirectory, DirEntry, FileHeader};

struct Counting;

thread_local! {
    static LIVE: Cell<i64> = const { Cell::new(0) };
}

#[cfg(target_os = "macos")]
extern "C" {
    fn malloc_size(ptr: *const u8) -> usize;
}
#[cfg(all(target_os = "linux", target_env = "gnu"))]
extern "C" {
    fn malloc_usable_size(ptr: *mut u8) -> usize;
}

/// The bytes the system allocator holds for `ptr`, not the bytes asked for. Elsewhere only the
/// requested size is known, which makes the test weaker, not wrong.
fn usable(ptr: *mut u8, layout: Layout) -> usize {
    #[cfg(target_os = "macos")]
    {
        let _ = layout;
        // SAFETY: `ptr` is a live allocation of the system allocator.
        unsafe { malloc_size(ptr) }
    }
    #[cfg(all(target_os = "linux", target_env = "gnu"))]
    {
        let _ = layout;
        // SAFETY: `ptr` is a live allocation of the system allocator.
        unsafe { malloc_usable_size(ptr) }
    }
    #[cfg(not(any(target_os = "macos", all(target_os = "linux", target_env = "gnu"))))]
    {
        let _ = ptr;
        layout.size()
    }
}

fn count(delta: i64) {
    let _ = LIVE.try_with(|live| live.set(live.get() + delta));
}

// SAFETY: every call forwards to `System` unchanged; counting only reads the returned pointers.
unsafe impl GlobalAlloc for Counting {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        let ptr = System.alloc(layout);
        if !ptr.is_null() {
            count(usable(ptr, layout) as i64);
        }
        ptr
    }

    unsafe fn alloc_zeroed(&self, layout: Layout) -> *mut u8 {
        let ptr = System.alloc_zeroed(layout);
        if !ptr.is_null() {
            count(usable(ptr, layout) as i64);
        }
        ptr
    }

    unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
        count(-(usable(ptr, layout) as i64));
        System.dealloc(ptr, layout);
    }

    unsafe fn realloc(&self, ptr: *mut u8, layout: Layout, new_size: usize) -> *mut u8 {
        let old = usable(ptr, layout) as i64;
        let new = System.realloc(ptr, layout, new_size);
        if !new.is_null() {
            let new_layout = Layout::from_size_align_unchecked(new_size, layout.align());
            count(usable(new, new_layout) as i64 - old);
        }
        new
    }
}

#[global_allocator]
static ALLOCATOR: Counting = Counting;

fn live() -> i64 {
    LIVE.with(Cell::get)
}

/// Per-cache heap the per-entry charge may miss: an underfilled B-tree root while the cache
/// holds fewer than 5 entries. Measured on macOS, the charge never fell below the real bytes.
const SLACK: i64 = 1024;

struct Rng(u64);

impl Rng {
    fn below(&mut self, n: u64) -> u64 {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        self.0 % n
    }
}

/// Runs `reads` random loads through `lru` and checks, after each, that the charge covers the
/// heap the thread holds beyond `base`. Returns the largest charge per real byte seen once the
/// cache is full, so callers can bound overcharging.
fn check_charges<K: std::hash::Hash + Eq + Clone, V: thoth_engine::log::cache::HeapBytes>(
    lru: &Lru<K, V>,
    base: i64,
    reads: usize,
    mut next: impl FnMut() -> (K, V),
) -> f64 {
    let mut worst_ratio = 0f64;
    for i in 0..reads {
        let (key, value) = next();
        drop(lru.get_or_load::<()>(&key, || Ok(value)).unwrap());
        let real = live() - base;
        let charged = lru.bytes() as i64;
        assert!(
            real <= charged + SLACK,
            "read {i}: allocator holds {real} B, cache charges {charged} B"
        );
        if i > reads / 2 {
            worst_ratio = worst_ratio.max(charged as f64 / real as f64);
        }
    }
    worst_ratio
}

#[test]
fn the_block_cache_charges_what_the_allocator_holds_under_random_reads() {
    const KIB: u64 = 1024;
    let base = live();
    let lru = Lru::<(u64, u64), Vec<u8>>::new(8 * 1024 * KIB, metrics::gauge!("blocks"));
    let mut rng = Rng(0x9e37_79b9_7f4a_7c15);
    let ratio = check_charges(&lru, base, 5_000, || {
        let key = (rng.below(4), rng.below(128));
        // Mostly block-sized values (64 KiB to a little past 256 KiB), some Pack-tail blocks.
        let len = match rng.below(10) {
            0 => 1 + rng.below(1000),
            1 => 1000 + rng.below(32 * KIB),
            _ => 64 * KIB + rng.below(200 * KIB),
        } as usize;
        let mut value = Vec::with_capacity(len + rng.below(len as u64 / 8 + 1) as usize);
        value.resize(len, 7);
        (key, value)
    });
    assert!(ratio < 1.1, "charges {ratio:.2}x what the allocator holds");
}

#[test]
fn the_block_dir_cache_charges_what_the_allocator_holds_under_random_reads() {
    let base = live();
    let lru = Lru::<u64, BlockDirectory>::with_max_entries(1 << 20, 64, metrics::gauge!("dirs"));
    let mut rng = Rng(0x2545_f491_4f6c_dd1d);
    let header = FileHeader {
        tenant_id: 1,
        collection_id: 2,
        origin_shard_id: 3,
        pack_id: 4,
        first_seq: 1,
        block_codec: 0,
    };
    let ratio = check_charges(&lru, base, 5_000, || {
        let n = 1 + rng.below(4000) as usize;
        let mut entries = Vec::with_capacity(n + rng.below(n as u64 / 4 + 1) as usize);
        entries.extend((0..n as u64).map(|i| DirEntry {
            first_put_seq: i,
            offset: i,
        }));
        (rng.below(256), BlockDirectory { header, entries })
    });
    assert!(ratio < 1.1, "charges {ratio:.2}x what the allocator holds");
}

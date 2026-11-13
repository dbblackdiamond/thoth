//! The read caches charge at least what the allocator really holds for them. A counting global
//! allocator measures each test thread's live heap, as the allocator rounds it.
use std::alloc::{GlobalAlloc, Layout, System};
use std::cell::Cell;
use thoth_engine::log::cache::{allocated, Lru};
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
    fn mallopt(param: i32, value: i32) -> i32;
}

/// glibc maps a chunk only above its mmap threshold, which rises from 128 KiB to each freed
/// mapping's size, so most requests would land on its heap. Pinning it at 128 KiB gives every
/// request from there a mapped chunk, glibc's coarsest rounding, whatever order the tests run in.
fn pin_glibc_mmap_threshold() {
    #[cfg(all(target_os = "linux", target_env = "gnu"))]
    {
        const M_MMAP_THRESHOLD: i32 = -3;
        static PIN: std::sync::Once = std::sync::Once::new();
        // SAFETY: mallopt only changes glibc's allocation policy; it is thread-safe.
        PIN.call_once(|| assert_eq!(unsafe { mallopt(M_MMAP_THRESHOLD, 128 * 1024) }, 1));
    }
}

/// The bytes the system allocator holds for `ptr`, not the bytes asked for: on glibc the whole
/// chunk, its usable size plus a header of at most 16 B (8 on its heap). Elsewhere only the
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
        unsafe { malloc_usable_size(ptr) + 16 }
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

/// The production caches' keys: `(cache tag, pack_id, offset)` and `(cache tag, pack_id)`.
type BlockKey = (u64, u64, u64);
type DirKey = (u64, u64);

fn live() -> i64 {
    LIVE.with(Cell::get)
}

/// Per-cache heap the per-entry charge leaves to a fixed allowance (`Lru::ENTRY_BYTES`): the
/// B-tree's root nodes, under 2 KiB. The hash table is charged its allocation.
const SLACK: i64 = 2048;

struct Rng(u64);

impl Rng {
    fn below(&mut self, n: u64) -> u64 {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        self.0 % n
    }
}

/// Overcharge bounds hold on macOS and glibc. Blocks measured 1.01x on macOS; on glibc 2.41
/// they ran 1.12x (`.dir`s 1.48x) while `allocated` rounded to macOS's 32 KiB medium quantum
/// there too (thoth-ng-d9f). Tiny values pay their cache's `ENTRY_BYTES`, a `size_of` bound,
/// and their share of the hash table's live allocation.
///
/// Runs `reads` random loads through `lru` and checks, after each, that the charge covers the
/// heap the thread holds beyond `base`. Returns the largest charge per real byte seen once the
/// cache is full, so callers can bound overcharging.
fn check_charges<K: std::hash::Hash + Eq + Clone, V: thoth_engine::log::cache::HeapBytes>(
    lru: &Lru<K, V>,
    base: i64,
    reads: usize,
    mut next: impl FnMut() -> (K, V),
) -> f64 {
    pin_glibc_mmap_threshold();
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
    let lru = Lru::<BlockKey, Vec<u8>>::new(8 * 1024 * KIB, metrics::gauge!("blocks"));
    let mut rng = Rng(0x9e37_79b9_7f4a_7c15);
    let ratio = check_charges(&lru, base, 5_000, || {
        let key = (rng.below(2), rng.below(4), rng.below(128));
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
    assert!(ratio < 1.05, "charges {ratio:.2}x what the allocator holds");
}

#[test]
fn the_block_dir_cache_charges_what_the_allocator_holds_under_random_reads() {
    let base = live();
    let lru = Lru::<DirKey, BlockDirectory>::with_max_entries(1 << 20, 64, metrics::gauge!("dirs"));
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
            frames_end: i as u32,
            frames_crc: 0,
        }));
        (
            (rng.below(2), rng.below(256)),
            BlockDirectory { header, entries },
        )
    });
    assert!(ratio < 1.6, "charges {ratio:.2}x what the allocator holds");
}

#[test]
fn tiny_values_over_many_keys_are_charged_their_entry_overhead() {
    let base = live();
    let lru = Lru::<BlockKey, Vec<u8>>::new(1 << 20, metrics::gauge!("tiny"));
    let mut rng = Rng(0xd1b5_4a32_d192_ed03);
    let ratio = check_charges(&lru, base, 20_000, || {
        let value = vec![7; 1 + rng.below(8) as usize];
        ((rng.below(2), rng.below(4), rng.below(1 << 16)), value)
    });
    assert!(ratio < 3.5, "charges {ratio:.2}x what the allocator holds");
}

#[test]
fn small_entries_at_scale_are_charged_what_the_allocator_holds() {
    // ~99k entries of 1-8 B values fill 64 MiB; values ramping to 1-2008 B leave ~40k. On the
    // way the hash table keeps the slots of up to twice its entries before it shrinks, and
    // random hits (keys over 2.6 times the most entries) drain B-tree nodes towards their
    // 5-entry minimum.
    let base = live();
    let lru = Lru::<BlockKey, Vec<u8>>::new(64 << 20, metrics::gauge!("small"));
    let mut rng = Rng(0x6a09_e667_f3bc_c908);
    const PHASE: usize = 400_000;
    let mut i = 0;
    let ratio = check_charges(&lru, base, 4 * PHASE, || {
        i += 1;
        // Tiny, ramping up to ~2 KiB, ~2 KiB, ramping back down.
        let top = match i / PHASE {
            0 => 8,
            1 => 8 + 2000 * (i % PHASE) / PHASE,
            2 => 2008,
            _ => 2008 - 2000 * (i % PHASE) / PHASE,
        };
        let value = vec![7; 1 + rng.below(top as u64) as usize];
        ((rng.below(2), rng.below(4), rng.below(1 << 15)), value)
    });
    assert!(ratio < 2.5, "charges {ratio:.2}x what the allocator holds");
}

#[test]
fn the_table_is_charged_as_it_grows_shrinks_and_goes_with_put_if_room_holds_and_retain() {
    // put_if_room admits up to each growth boundary under a budget that leaves no room to
    // grow: it must refuse what the grown table would not fit, then holds and retain shrink
    // and free the table.
    pin_glibc_mmap_threshold();
    let base = live();
    let check = |lru: &Lru<BlockKey, Vec<u8>>, at: &str| {
        let (real, charged) = (live() - base, lru.bytes() as i64);
        assert!(
            real <= charged + SLACK,
            "{at}: allocator holds {real} B, cache charges {charged} B"
        );
        assert!(
            charged as u64 <= lru.budget(),
            "{at}: {charged} B over budget"
        );
    };
    let one = Lru::<BlockKey, Vec<u8>>::charge(&vec![7]);
    for n in [1usize, 3, 4, 7, 8, 14, 15, 28, 29, 3584, 3585] {
        let budget = n as u64 * one + Lru::<BlockKey, Vec<u8>>::table_charge(n);
        let lru = Lru::<BlockKey, Vec<u8>>::new(budget, metrics::gauge!("grow"));
        let mut admitted = 0;
        while lru.put_if_room((0, 0, admitted), std::sync::Arc::new(vec![7])) {
            admitted += 1;
            check(&lru, &format!("{n}: put_if_room {admitted}"));
        }
        assert!(admitted as usize <= n, "{n}: admitted {admitted}");
        assert!(!lru.has_room(one), "{n}: has_room agrees with put_if_room");
        // A hold evicts down to a third of the entries: the table shrinks.
        let held = lru.hold(
            thoth_engine::log::cache::HoldKind::FilterNode,
            budget - budget / 3,
        );
        check(&lru, &format!("{n}: held"));
        drop(held);
        lru.retain(|k| k.2 % 2 == 0);
        check(&lru, &format!("{n}: retained"));
        lru.retain(|_| false);
        check(&lru, &format!("{n}: emptied"));
        assert_eq!(lru.bytes(), 0, "{n}: an empty cache frees its table");
    }
}

/// Request sizes where a size class may round up: every size to 64 KiB, then each multiple of
/// the 32 KiB and 16 KiB quanta, plus or minus 32 bytes, up to 17 MiB. Ascending, so glibc keeps
/// mapping chunks above its dynamic mmap threshold.
fn swept_sizes() -> impl Iterator<Item = usize> {
    const KIB: usize = 1024;
    let medium = (2..=256).map(|i| i * 32 * KIB);
    let large = (513..=1088).map(|i| i * 16 * KIB);
    (1..=64 * KIB).chain(
        medium
            .chain(large)
            .flat_map(|b| (b - 32..=b + 32).filter(move |&n| n > 64 * KIB)),
    )
}

#[cfg(any(target_os = "macos", all(target_os = "linux", target_env = "gnu")))]
#[test]
fn allocated_covers_what_the_system_allocator_holds() {
    pin_glibc_mmap_threshold();
    assert_eq!(allocated(0), 0, "an empty Vec allocates nothing");
    for n in swept_sizes() {
        let v: Vec<u8> = Vec::with_capacity(n);
        let held = usable(v.as_ptr() as *mut u8, Layout::array::<u8>(n).unwrap());
        assert!(
            allocated(n) >= held as u64,
            "{n}: charged {} < held {held}",
            allocated(n)
        );
    }
}

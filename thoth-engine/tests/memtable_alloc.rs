//! The memtable pool charges at least the heap fjall's memtables hold, flushed ones fjall still
//! keeps included (thoth-ng-ksji). Its own test binary: fjall frees memtables on its worker
//! threads, so a global allocator counts every thread's live heap.
use fjall::{AbstractTree, Database, Keyspace, KeyspaceCreateOptions};
use std::alloc::{GlobalAlloc, Layout, System};
use std::sync::atomic::{AtomicI64, Ordering::Relaxed};
use std::time::Duration;
use thoth_engine::log::Memtables;

struct Counting;
static LIVE: AtomicI64 = AtomicI64::new(0);

#[cfg(target_os = "macos")]
extern "C" {
    fn malloc_size(ptr: *const u8) -> usize;
}
#[cfg(all(target_os = "linux", target_env = "gnu"))]
extern "C" {
    fn malloc_usable_size(ptr: *mut u8) -> usize;
}

/// The bytes the system allocator holds for `ptr`: on glibc its chunk, the usable size plus an
/// 8-B header. Elsewhere only the requested size is known, a weaker test.
fn usable(ptr: *mut u8, layout: Layout) -> i64 {
    #[cfg(target_os = "macos")]
    {
        let _ = layout;
        // SAFETY: `ptr` is a live allocation of the system allocator.
        unsafe { malloc_size(ptr) as i64 }
    }
    #[cfg(all(target_os = "linux", target_env = "gnu"))]
    {
        let _ = layout;
        // SAFETY: `ptr` is a live allocation of the system allocator.
        unsafe { malloc_usable_size(ptr) as i64 + 8 }
    }
    #[cfg(not(any(target_os = "macos", all(target_os = "linux", target_env = "gnu"))))]
    {
        let _ = ptr;
        layout.size() as i64
    }
}

// SAFETY: every call forwards to `System` unchanged; counting only reads the returned pointers.
unsafe impl GlobalAlloc for Counting {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        let ptr = System.alloc(layout);
        if !ptr.is_null() {
            LIVE.fetch_add(usable(ptr, layout), Relaxed);
        }
        ptr
    }

    unsafe fn alloc_zeroed(&self, layout: Layout) -> *mut u8 {
        let ptr = System.alloc_zeroed(layout);
        if !ptr.is_null() {
            LIVE.fetch_add(usable(ptr, layout), Relaxed);
        }
        ptr
    }

    unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
        LIVE.fetch_sub(usable(ptr, layout), Relaxed);
        System.dealloc(ptr, layout);
    }

    unsafe fn realloc(&self, ptr: *mut u8, layout: Layout, new_size: usize) -> *mut u8 {
        let old = usable(ptr, layout);
        let new = System.realloc(ptr, layout, new_size);
        if !new.is_null() {
            let new_layout = Layout::from_size_align_unchecked(new_size, layout.align());
            LIVE.fetch_add(usable(new, new_layout) - old, Relaxed);
        }
        new
    }
}

#[global_allocator]
static ALLOCATOR: Counting = Counting;

/// One group commit's PK directory writes, as the writer stages them: `p | pk` -> a 12-B
/// DocKey per Put, and the applied Seq under `m`. Four Puts a group make the meta key a fifth
/// of the entries, the PK directory's least favourable shape for the charge.
fn commit(db: &Database, ks: &Keyspace, group: u64) {
    let mut batch = db.batch();
    for doc in group * 4..group * 4 + 4 {
        let key = format!("pdoc-{doc:010}").into_bytes();
        batch.insert(ks, key, [7u8; 12].to_vec());
    }
    batch.insert(ks, b"m", group.to_le_bytes().to_vec());
    batch.commit().unwrap();
}

fn wait_until(what: &str, done: impl Fn() -> bool) {
    for _ in 0..1000 {
        if done() {
            return;
        }
        std::thread::sleep(Duration::from_millis(10));
    }
    panic!("timed out waiting until {what}");
}

#[test]
fn a_full_memtable_and_a_flushed_one_fjall_keeps_are_charged_at_least_their_heap() {
    const LIMIT: u64 = 4 << 20;
    let dir = tempfile::tempdir().unwrap();
    let db = Database::builder(dir.path())
        .manual_journal_persist(true)
        .open()
        .unwrap();
    // Rotated by hand, like the Engine's budget rotation.
    let options = || KeyspaceCreateOptions::default().max_memtable_size(1 << 30);
    let (pk, other) = (
        db.keyspace("pk", options).unwrap(),
        db.keyspace("other", options).unwrap(),
    );
    let memtables = Memtables::default();
    let charge = || memtables.heap_bytes([]);
    // fjall's start-up allocations settle first.
    commit(&db, &other, 0);
    std::thread::sleep(Duration::from_millis(200));
    let base = LIVE.load(Relaxed);
    let heap = || LIVE.load(Relaxed) - base;

    let mut group = 0;
    while charge() < LIMIT {
        commit(&db, &pk, group);
        memtables.track([&pk, &other]);
        group += 1;
    }
    let full = pk.tree.active_memtable().size();
    eprintln!("full: heap {} charge {} logical {full}", heap(), charge());
    assert!(heap() as u64 <= charge(), "a full memtable's heap");

    pk.rotate_memtable().unwrap();
    wait_until("the memtable is flushed", || {
        pk.sealed_memtable_count() == 0
    });
    std::thread::sleep(Duration::from_millis(200));
    let (flushed_heap, flushed_charge) = (heap(), charge());
    let logical = db.write_buffer_size();
    eprintln!("flushed: heap {flushed_heap} charge {flushed_charge} logical {logical}");
    assert!(
        flushed_heap > (full / 2) as i64,
        "fjall frees a flushed memtable at once now: Memtables may go"
    );
    assert!(
        flushed_heap as u64 <= flushed_charge,
        "a flushed memtable fjall keeps"
    );

    // fjall's next rotation, any keyspace's, drops it from the version history.
    commit(&db, &other, 1);
    other.rotate_memtable().unwrap();
    memtables.track([&pk, &other]);
    eprintln!("released: heap {} charge {}", heap(), charge());
    assert!(
        charge() < flushed_charge / 10,
        "a memtable fjall dropped is no longer charged"
    );
}

//! An open Engine hands glibc's free heap back to the kernel, even below a live chunk, where
//! glibc's own trimming never reaches (INVARIANTS P6, thoth-ng-by8), and a thread arena's free
//! top even after a big buffer (thoth-ng-165). Its own process, so no other test's memory moves
//! the resident numbers; [`SERIAL`] keeps its tests' apart.
#![cfg(all(target_os = "linux", target_env = "gnu"))]
use std::sync::Mutex;
use std::time::{Duration, Instant};
use thoth_engine::config::EngineConfig;
use thoth_engine::log::Engine;

const MIB: u64 = 1 << 20;

static SERIAL: Mutex<()> = Mutex::new(());

/// An Engine whose trimmer trims every tick: by default it trims only above the engine budget,
/// which these tests' resident never reaches (thoth-ng-hgf0). The first open reads the setting.
fn open_trimming_engine(dir: &std::path::Path) -> Engine {
    std::env::set_var("THOTH_MALLOC_TRIM_ABOVE", "0");
    Engine::open(&dir.join("directories"), EngineConfig::default()).unwrap()
}

fn rss_anon() -> u64 {
    let status = std::fs::read_to_string("/proc/self/status").unwrap();
    let kb = status
        .lines()
        .find_map(|l| l.strip_prefix("RssAnon:"))
        .unwrap();
    kb.trim()
        .trim_end_matches(" kB")
        .trim()
        .parse::<u64>()
        .unwrap()
        * 1024
}

#[test]
fn memory_freed_below_a_live_chunk_returns_to_the_kernel_while_an_engine_is_open() {
    let _serial = SERIAL.lock().unwrap_or_else(|p| p.into_inner());
    let dir = tempfile::tempdir().unwrap();
    let _engine = open_trimming_engine(dir.path());
    // 160 MiB of touched 64 KiB chunks (under glibc's mmap threshold, so on the heap), all freed
    // but the last, which keeps the arena's top from being trimmed.
    let last = {
        let mut chunks: Vec<Vec<u8>> = (0..2560).map(|_| vec![1u8; 64 << 10]).collect();
        chunks.pop().unwrap()
    };
    let freed = rss_anon();
    let start = Instant::now();
    while freed - rss_anon().min(freed) < 120 * MIB {
        assert!(
            start.elapsed() < Duration::from_secs(30),
            "resident still {} MiB, {} MiB right after freeing 160 MiB",
            rss_anon() / MIB,
            freed / MIB
        );
        std::thread::sleep(Duration::from_millis(200));
    }
    assert_eq!(last.len(), 64 << 10);
}

/// Waits up to 30 s for resident memory to fall `by` below `from`.
fn falls(from: u64, by: u64) {
    let start = Instant::now();
    while from - rss_anon().min(from) < by {
        assert!(
            start.elapsed() < Duration::from_secs(30),
            "resident still {} MiB, {} MiB before the free",
            rss_anon() / MIB,
            from / MIB
        );
        std::thread::sleep(Duration::from_millis(200));
    }
}

#[test]
fn a_thread_arenas_free_top_returns_to_the_kernel_after_a_big_buffer_while_an_engine_is_open() {
    let _serial = SERIAL.lock().unwrap_or_else(|p| p.into_inner());
    let dir = tempfile::tempdir().unwrap();
    let _engine = open_trimming_engine(dir.path());
    let held = std::thread::spawn(|| {
        // Freeing a 16 MiB mapping would raise glibc's dynamic thresholds to 16 and 32 MiB...
        drop(std::hint::black_box(vec![1u8; 16 << 20]));
        // ...so 24 MiB of 512 KiB chunks freed into this thread arena's top would stay
        // resident: malloc_trim never trims a thread arena's top.
        let chunks: Vec<Vec<u8>> = (0..48).map(|_| vec![1u8; 512 << 10]).collect();
        let held = rss_anon();
        drop(std::hint::black_box(chunks));
        held
    })
    .join()
    .unwrap();
    falls(held, 16 * MIB);
}

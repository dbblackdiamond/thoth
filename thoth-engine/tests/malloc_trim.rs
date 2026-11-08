//! An open Engine hands glibc's free heap back to the kernel, even below a live chunk, where
//! glibc's own trimming never reaches (INVARIANTS P6, thoth-ng-by8). Its own process, so no
//! other test's memory moves the resident numbers.
#![cfg(all(target_os = "linux", target_env = "gnu"))]
use std::time::{Duration, Instant};
use thoth_engine::config::EngineConfig;
use thoth_engine::log::Engine;

const MIB: u64 = 1 << 20;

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
    let dir = tempfile::tempdir().unwrap();
    let _engine = Engine::open(&dir.path().join("directories"), EngineConfig::default()).unwrap();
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

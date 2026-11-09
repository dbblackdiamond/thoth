//! Temporary diagnostics for thoth-ng-cge (not for merge).
use std::cell::Cell;
use std::sync::atomic::{AtomicU64, Ordering::Relaxed};

thread_local! { pub static ON: Cell<bool> = const { Cell::new(false) }; }

pub const NAMES: [&str; 14] = [
    "frame_hit", "block_hit_framepath", "frame_read", "frame_read_bytes",
    "block_load", "block_load_bytes", "tables_whole", "table_single",
    "no_table_block", "evictions", "evicted_bytes", "inserts", "inserted_bytes", "on_reader",
];
pub static C: [AtomicU64; 14] = [const { AtomicU64::new(0) }; 14];

pub fn on() -> bool {
    ON.with(|c| c.get())
}
pub fn add(i: usize, n: u64) {
    if on() {
        C[i].fetch_add(n, Relaxed);
    }
}
pub fn enabled() -> bool {
    std::env::var_os("THOTH_CGE_DIAG").is_some()
}

#[cfg(all(target_os = "linux", target_env = "gnu"))]
pub fn snap(tag: &str, block_bytes: u64) {
    if !enabled() {
        return;
    }
    let rss = std::fs::read_to_string("/proc/self/statm")
        .ok()
        .and_then(|s| s.split_whitespace().nth(1)?.parse::<u64>().ok())
        .unwrap_or(0)
        * 4096;
    // SAFETY: reads glibc's statistics.
    let m = unsafe { libc::mallinfo2() };
    let counts: Vec<String> = NAMES
        .iter()
        .zip(&C)
        .map(|(n, c)| format!("{n}={}", c.load(Relaxed)))
        .collect();
    let ts = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_secs_f64();
    eprintln!(
        "cge {tag} ts={ts:.3} rss={rss} arena={} fordblks={} uordblks={} hblkhd={} keepcost={} block_cache={block_bytes} {}",
        m.arena, m.fordblks, m.uordblks, m.hblkhd, m.keepcost, counts.join(" ")
    );
    let path = std::ffi::CString::new(format!("/tmp/cge-{tag}.xml")).unwrap();
    // SAFETY: a valid path and mode; malloc_info writes the arenas' XML to the stream.
    unsafe {
        let f = libc::fopen(path.as_ptr(), c"w".as_ptr());
        if !f.is_null() {
            libc::malloc_info(0, f);
            libc::fclose(f);
        }
    }
}
#[cfg(not(all(target_os = "linux", target_env = "gnu")))]
pub fn snap(_: &str, _: u64) {}

#[cfg(all(target_os = "linux", target_env = "gnu"))]
pub fn trim() {
    // SAFETY: releases free pages only.
    unsafe { libc::malloc_trim(0) };
}
#[cfg(not(all(target_os = "linux", target_env = "gnu")))]
pub fn trim() {}

pub fn nocache() -> bool {
    static N: std::sync::OnceLock<bool> = std::sync::OnceLock::new();
    on() && *N.get_or_init(|| std::env::var_os("THOTH_CGE_NOCACHE").is_some())
}

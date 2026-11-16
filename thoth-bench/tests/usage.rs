//! Process usage the soak samples: CPU per thread group, and Fs bytes per thread group.
use std::sync::Arc;
use thoth_bench::usage::{group_of, usage, CountingFs, GROUPS};
use thoth_engine::fs::{Fs, RealFs};

fn group(name: &str) -> usize {
    GROUPS.iter().position(|g| *g == name).unwrap()
}

#[test]
fn threads_are_grouped_by_name_even_when_linux_truncates_it() {
    assert_eq!(group_of("thoth-compaction-3"), group("compaction"));
    assert_eq!(group_of("thoth-compactio"), group("compaction"));
    assert_eq!(group_of("thoth-visibilit"), group("visibility"));
    assert_eq!(group_of("thoth-log-12"), group("log"));
    assert_eq!(group_of("soak-searcher-1"), group("searcher"));
    assert_eq!(group_of("thoth-rerank-11"), group("searcher"));
    assert_eq!(group_of("fjall:worker"), group("fjall"));
    assert_eq!(group_of(""), group("other"));
    assert_eq!(group_of("tokio-runtime-worker"), group("other"));
}

#[cfg(any(target_os = "macos", target_os = "linux"))]
#[test]
fn a_busy_thread_s_cpu_is_charged_to_its_group_and_to_the_process() {
    let before = usage();
    let (spun, spun_rx) = std::sync::mpsc::channel();
    let (release, release_rx) = std::sync::mpsc::channel::<()>();
    let spin = std::thread::Builder::new()
        .name("soak-trainer".into())
        .spawn(move || {
            // Spin until the group's own CPU reaches the target: wall time buys less CPU on a
            // loaded machine (thoth-ng-9mp).
            let mut x = 1u64;
            while usage().group_cpu_seconds[group("trainer")] < 0.4 {
                for _ in 0..100_000 {
                    x = std::hint::black_box(x.wrapping_mul(31).wrapping_add(7));
                }
            }
            spun.send(()).unwrap();
            let _ = release_rx.recv();
        })
        .unwrap();
    spun_rx.recv().unwrap();
    let during = usage();
    release.send(()).unwrap();
    spin.join().unwrap();
    let trainer = during.group_cpu_seconds[group("trainer")];
    assert!((0.3..1.0).contains(&trainer), "{trainer}");
    assert!(during.cpu_seconds - before.cpu_seconds >= 0.3, "{during:?}");
    assert!(during.heap_in_use_bytes > 0, "{during:?}");
}

/// thoth-ng-ybri: the heap in use comes from the bench's counting allocator, not an allocator
/// walk that holds the arenas' locks: it follows an allocation and its free.
#[test]
fn the_heap_in_use_follows_an_allocation_and_its_free() {
    const BIG: u64 = 256 << 20;
    let before = usage().heap_in_use_bytes;
    let v = std::hint::black_box(vec![1u8; BIG as usize]);
    let during = usage().heap_in_use_bytes;
    drop(v);
    let after = usage().heap_in_use_bytes;
    // Other tests' threads allocate meanwhile: far less than BIG.
    assert!(during >= before + BIG / 2, "{before} -> {during}");
    assert!(after + BIG / 2 <= during, "{during} -> {after}");
}

#[cfg(any(target_os = "macos", target_os = "linux"))]
#[test]
fn a_short_lived_thread_s_cpu_stays_with_its_group_after_it_exits() {
    let before = usage().group_cpu_seconds[group("reader")];
    std::thread::Builder::new()
        .name("soak-reader-0".into())
        .spawn(|| {
            usage(); // seen alive, with little CPU
            let t = std::time::Instant::now();
            let mut x = 1u64;
            while t.elapsed().as_secs_f64() < 0.4 {
                x = std::hint::black_box(x.wrapping_mul(31).wrapping_add(7));
            }
        })
        .unwrap()
        .join()
        .unwrap();
    // The thread is gone; its unsampled CPU is credited from the process total.
    let after = usage().group_cpu_seconds[group("reader")];
    assert!(after - before >= 0.05, "{before} -> {after}");
}

#[test]
fn fs_bytes_are_charged_to_the_thread_group_that_moved_them() {
    let dir = tempfile::tempdir().unwrap();
    let fs = CountingFs::new(Arc::new(RealFs));
    let io = fs.io();
    let path = dir.path().join("f");
    std::thread::scope(|s| {
        std::thread::Builder::new()
            .name("soak-writer-0".into())
            .spawn_scoped(s, || {
                let mut f = fs.create(&path).unwrap();
                f.append(&[7; 1000]).unwrap();
                f.sync_data().unwrap();
            })
            .unwrap();
    });
    std::thread::scope(|s| {
        std::thread::Builder::new()
            .name("soak-reader-1".into())
            .spawn_scoped(s, || {
                let mut buf = [0; 300];
                fs.open(&path).unwrap().read_at(10, &mut buf).unwrap();
            })
            .unwrap();
    });
    assert_eq!(io.written_bytes()[group("writer")], 1000);
    assert_eq!(io.read_bytes()[group("reader")], 300);
    assert_eq!(io.read_bytes().iter().sum::<u64>(), 300);
    assert_eq!(io.syncs()[group("writer")], 1);
    assert_eq!(io.written_bytes().iter().sum::<u64>(), 1000);
}

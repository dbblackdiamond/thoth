//! Point reads on a fjall keyspace while a writer keeps the tree flushing and
//! compacting; prints each operation's latency distribution.
//!
//! Environment (all optional):
//!   SECS (30)              measured run length
//!   READERS (4)            reader threads, each doing a point read every ~0.5 ms
//!   MEMTABLE_KIB (2048)    max memtable size: small, so flushes are frequent
//!   WRITE_KIB_PER_MS (2)   writer pace, in 1 KiB values per millisecond
//!   DISK_LOAD_THREADS (0)  threads rewriting a 256 KiB file atomically in a loop
//!                          (write, fsync, rename, fsync dir), plus one thread
//!                          streaming writes with an fsync every 64 MiB, beside the db
//!   DIR (target/repro-data) where the db and the load files go (removed first and after)
use fjall::{Database, KeyspaceCreateOptions};
use std::{
    env, fs,
    io::{Seek, Write},
    path::PathBuf,
    sync::{
        atomic::{AtomicBool, Ordering::Relaxed},
        Arc,
    },
    thread::{self, JoinHandle},
    time::{Duration, Instant},
};

const KEYS: u64 = 5_000;

type Samples = JoinHandle<Vec<Duration>>;

fn var(name: &str, default: u64) -> u64 {
    env::var(name)
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(default)
}

fn main() -> fjall::Result<()> {
    let secs = var("SECS", 30);
    let readers = var("READERS", 4);
    let memtable_kib = var("MEMTABLE_KIB", 2048);
    let kib_per_ms = var("WRITE_KIB_PER_MS", 2).max(1);
    let load_threads = var("DISK_LOAD_THREADS", 0);
    let dir = PathBuf::from(env::var("DIR").unwrap_or_else(|_| "target/repro-data".into()));
    println!(
        "os={} secs={secs} readers={readers} memtable_kib={memtable_kib} \
         write_kib_per_ms={kib_per_ms} disk_load_threads={load_threads} LSM_SLOW_SYNC_MS={}",
        env::consts::OS,
        env::var("LSM_SLOW_SYNC_MS").unwrap_or_else(|_| "-".into()),
    );

    let _ = fs::remove_dir_all(&dir);
    let db = Database::builder(dir.join("db")).open()?;
    let ks = db.keyspace("data", || {
        KeyspaceCreateOptions::default().max_memtable_size(memtable_kib << 10)
    })?;
    let value = vec![7u8; 1024];
    for k in 0..KEYS {
        ks.insert(k.to_be_bytes(), &value)?;
    }

    let stop = Arc::new(AtomicBool::new(false));
    let load_dir = dir.join("load");
    fs::create_dir_all(&load_dir)?;
    let rewrites: Vec<Samples> = (0..load_threads)
        .map(|i| spawn_rewrite(load_dir.clone(), i, stop.clone()))
        .collect();
    let stream = (load_threads > 0).then(|| spawn_stream(load_dir.clone(), stop.clone()));

    let reads: Vec<Samples> = (0..readers)
        .map(|r| {
            let (ks, stop) = (ks.clone(), stop.clone());
            thread::spawn(move || {
                let mut x = r * 7919 + 1; // xorshift state, never 0
                let mut lat = vec![];
                while !stop.load(Relaxed) {
                    x ^= x << 13;
                    x ^= x >> 7;
                    x ^= x << 17;
                    let t = Instant::now();
                    ks.get((x % KEYS).to_be_bytes()).expect("get");
                    lat.push(t.elapsed());
                    thread::sleep(Duration::from_micros(500));
                }
                lat
            })
        })
        .collect();

    let writes: Samples = {
        let (ks, stop) = (ks.clone(), stop.clone());
        thread::spawn(move || {
            let mut lat = vec![];
            let mut i = 0u64;
            while !stop.load(Relaxed) {
                let t = Instant::now();
                ks.insert((i * 7 % KEYS).to_be_bytes(), &value)
                    .expect("insert");
                lat.push(t.elapsed());
                i += 1;
                if i.is_multiple_of(kib_per_ms) {
                    thread::sleep(Duration::from_millis(1));
                }
            }
            lat
        })
    };

    thread::sleep(Duration::from_secs(secs));
    stop.store(true, Relaxed);

    report("get", join_all(reads));
    report("insert (incl. fjall throttling)", writes.join().unwrap());
    report("load fsync, 256 KiB rewrite", join_all(rewrites));
    report("load fsync, 64 MiB stream", join_all(stream));

    drop(ks);
    drop(db);
    let _ = fs::remove_dir_all(&dir);
    Ok(())
}

fn join_all(handles: impl IntoIterator<Item = Samples>) -> Vec<Duration> {
    handles
        .into_iter()
        .flat_map(|h| h.join().unwrap())
        .collect()
}

fn report(name: &str, mut lat: Vec<Duration>) {
    if lat.is_empty() {
        return;
    }
    lat.sort();
    let ms = |d: Duration| d.as_secs_f64() * 1e3;
    let q = |p: f64| ms(lat[((lat.len() - 1) as f64 * p) as usize]);
    let over = |limit: u64| lat.iter().filter(|d| ms(**d) >= limit as f64).count();
    println!(
        "{name:<32} n={:<8} p50={:.3}ms p99={:.3}ms p99.9={:.3}ms max={:.1}ms >=100ms={} >=1s={}",
        lat.len(),
        q(0.5),
        q(0.99),
        q(0.999),
        q(1.0),
        over(100),
        over(1000),
    );
}

/// Rewrites a 256 KiB file atomically in a loop, timing each fsync.
fn spawn_rewrite(dir: PathBuf, i: u64, stop: Arc<AtomicBool>) -> Samples {
    thread::spawn(move || {
        let blob = vec![1u8; 256 << 10];
        let (tmp, dst) = (dir.join(format!("a{i}.tmp")), dir.join(format!("a{i}")));
        let mut lat = vec![];
        while !stop.load(Relaxed) {
            let mut f = fs::File::create(&tmp).unwrap();
            f.write_all(&blob).unwrap();
            lat.push(timed(|| f.sync_all()));
            fs::rename(&tmp, &dst).unwrap();
            lat.push(timed(|| fs::File::open(&dir)?.sync_all()));
        }
        lat
    })
}

/// Streams 4 MiB writes over a 1 GiB file, timing an fsync every 64 MiB.
fn spawn_stream(dir: PathBuf, stop: Arc<AtomicBool>) -> Samples {
    thread::spawn(move || {
        let blob = vec![2u8; 4 << 20];
        let mut f = fs::File::create(dir.join("stream")).unwrap();
        let mut lat = vec![];
        let mut written: u64 = 0;
        while !stop.load(Relaxed) {
            f.write_all(&blob).unwrap();
            written += blob.len() as u64;
            if written.is_multiple_of(64 << 20) {
                lat.push(timed(|| f.sync_all()));
            }
            if written.is_multiple_of(1 << 30) {
                f.rewind().unwrap();
            }
        }
        lat
    })
}

fn timed(op: impl FnOnce() -> std::io::Result<()>) -> Duration {
    let t = Instant::now();
    op().unwrap();
    t.elapsed()
}

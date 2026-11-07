//! ADR-0011 decision 4's load (thoth-ng-yf6): a [`Generator`] replaying the 10M soak's I/O and
//! CPU (v9h) while the harness measures unit costs and searches.
//!
//! - Device reads: random `READ_BYTES` reads of a file written and read with the page cache off
//!   (F_NOCACHE on macOS), so each one reaches the device. Raw file reads, not the engine: v9h's
//!   device reads came from gets, searches and merges together, and only their rate and size
//!   load the device.
//! - Gets: the engine's own `Shard::get` on a Shard of v9h's documents (1,000-byte payload, one
//!   1024-dim vector), so a get costs what it costs (PK directory, block cache, frame decode:
//!   2.6 reader cores in v9h), which raw reads would not reproduce. The Shard is small, so its
//!   gets hit the caches; the device reads above stand in for v9h's misses.
//! - Writes: `WRITE_CHUNK`s overwriting a ring file, each `sync_data`'d (F_FULLFSYNC on macOS,
//!   as the engine's RealFs), so the device sees the rate.
//! - Indexing CPU: threads that spin on centroid distances for their share of `cpu_cores`.
//!
//! The generator idles until [`Generator::resume`] and returns to idle at
//! [`Generator::pause`], so builds and exact neighbours run unloaded; drop stops and joins it.
use crate::dataset::splitmix;
use crate::ingest_get::{pk, put, IngestGetConfig};
use std::fs::{File, OpenOptions};
use std::os::unix::fs::FileExt;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering::Relaxed};
use std::sync::{Arc, Barrier, Mutex};
use std::thread::{sleep, JoinHandle};
use std::time::{Duration, Instant};
use thoth_engine::clock::SystemClock;
use thoth_engine::config::EngineConfig;
use thoth_engine::fs::RealFs;
use thoth_engine::log::{Shard, ShardIdentity};

/// v9h's mean device read at util > 90% (iostat rareq-sz: 42 KB mean, 36 KB p50).
pub const READ_BYTES: usize = 40 << 10;
/// Bytes per sync: v9h wrote ~122 MB/s with ~100 syncs/s (iostat f/s).
pub const WRITE_CHUNK: usize = 1 << 20;
const WRITE_RING: u64 = 256 << 20;
const IO_THREADS: usize = 8;

#[derive(Debug, Clone, Copy, PartialEq)]
pub struct Load {
    pub reads_per_s: f64,
    pub gets_per_s: f64,
    pub write_bytes_per_s: f64,
    /// Cores the indexing threads keep busy.
    pub cpu_cores: f64,
    /// Documents in the Shard the gets read.
    pub docs: u64,
    /// Size of the file the device reads hit at random.
    pub file_bytes: u64,
}

impl Load {
    /// The 10M soak at f05f5ce (v9h, plexsrv, linux/thoth-10m-v9h): 11,369 reads/s and
    /// 122 MB/s written (iostat means over the 172 5-s intervals at util > 90%); 32.2M gets
    /// over the 934 s of ingest (ADR-0011's ~34k/s; 23.5k/s counting only gets during ingest,
    /// ~40k/s early, ~8k/s late); 1.75 cores of `cpu_derived_cores` (Segment builds and
    /// merges, mean over ingest).
    pub fn v9h() -> Self {
        Self {
            reads_per_s: 11_369.0,
            gets_per_s: 34_000.0,
            write_bytes_per_s: 122e6,
            cpu_cores: 1.75,
            docs: 100_000,
            file_bytes: 2 << 30,
        }
    }

    /// No load: only the cold file, for unloaded round trips.
    pub fn idle(file_bytes: u64) -> Self {
        Self {
            reads_per_s: 0.0,
            gets_per_s: 0.0,
            write_bytes_per_s: 0.0,
            cpu_cores: 0.0,
            docs: 0,
            file_bytes,
        }
    }
}

/// What a window of load achieved.
#[derive(Debug, Clone, Copy, Default, PartialEq)]
pub struct Achieved {
    pub seconds: f64,
    pub reads_per_s: f64,
    pub gets_per_s: f64,
    pub write_bytes_per_s: f64,
    /// CPU of the indexing threads alone, and of every generator thread.
    pub burn_cores: f64,
    pub cpu_cores: f64,
}

#[derive(Default)]
struct Shared {
    on: AtomicBool,
    stop: AtomicBool,
    /// Threads inside an active window; `pause` waits for none.
    busy: AtomicUsize,
    reads: AtomicU64,
    gets: AtomicU64,
    written: AtomicU64,
    burn_ns: AtomicU64,
    cpu_ns: AtomicU64,
}

impl Shared {
    fn totals(&self) -> [u64; 5] {
        [
            &self.reads,
            &self.gets,
            &self.written,
            &self.burn_ns,
            &self.cpu_ns,
        ]
        .map(|a| a.load(Relaxed))
    }

    /// Runs `body` over each active window until stopped, accounting its thread CPU.
    fn windows(&self, mut body: impl FnMut()) {
        while !self.stop.load(Relaxed) {
            if !self.on.load(Relaxed) {
                sleep(Duration::from_millis(2));
                continue;
            }
            self.busy.fetch_add(1, Relaxed);
            let cpu = super::thread_cpu_ns();
            body();
            self.cpu_ns.fetch_add(super::thread_cpu_ns() - cpu, Relaxed);
            self.busy.fetch_sub(1, Relaxed);
        }
    }

    fn active(&self) -> bool {
        self.on.load(Relaxed) && !self.stop.load(Relaxed)
    }

    /// `op` (returning the units it did) at `rate` units/s over each window, open loop: an op
    /// late on its schedule runs at once, so a device that cannot keep up shows as a lower rate.
    fn paced(&self, rate: f64, n: &AtomicU64, mut op: impl FnMut() -> u64) {
        self.windows(|| {
            let (t, mut done) = (Instant::now(), 0u64);
            while self.active() {
                if (done as f64) < t.elapsed().as_secs_f64() * rate {
                    let k = op();
                    done += k;
                    n.fetch_add(k, Relaxed);
                } else {
                    sleep(Duration::from_micros(200));
                }
            }
        })
    }
}

pub struct Generator {
    shared: Arc<Shared>,
    threads: Vec<JoinHandle<()>>,
    cold: Arc<File>,
    file_bytes: u64,
    dir: PathBuf,
    window: Mutex<(Instant, [u64; 5])>,
}

/// Page cache off for `f`'s reads and writes. shortcut: macOS only (F_NOCACHE); on Linux the
/// reads hit the page cache, use O_DIRECT (as lvp) before measuring there.
fn no_cache(f: &File) {
    #[cfg(target_os = "macos")]
    {
        use std::os::fd::AsRawFd;
        // SAFETY: fcntl on an fd we own.
        unsafe { libc::fcntl(f.as_raw_fd(), libc::F_NOCACHE, 1) };
    }
    #[cfg(not(target_os = "macos"))]
    let _ = f;
}

fn pattern(seed: u64) -> Vec<u8> {
    let mut x = seed;
    (0..WRITE_CHUNK / 8)
        .flat_map(|_| {
            x = splitmix(x);
            x.to_le_bytes()
        })
        .collect()
}

/// A random page-aligned offset of a `len`-byte read in a `size`-byte file.
fn offset(x: &mut u64, size: u64, len: usize) -> u64 {
    *x = splitmix(*x);
    (*x % (size - len as u64)) & !4095
}

impl Generator {
    /// Writes the cold file (and the Shard, if there are gets) under `dir`, then starts idle.
    pub fn start(dir: &Path, l: &Load) -> std::io::Result<Self> {
        std::fs::create_dir_all(dir)?;
        let path = dir.join("cold");
        let f = OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .truncate(true)
            .open(&path)?;
        no_cache(&f);
        let file_bytes = l
            .file_bytes
            .max(2 * READ_BYTES as u64)
            .next_multiple_of(WRITE_CHUNK as u64);
        let buf = pattern(1);
        for off in (0..file_bytes).step_by(WRITE_CHUNK) {
            f.write_all_at(&buf, off)?;
        }
        f.sync_all()?;
        let cold = Arc::new(f);
        let shared = Arc::new(Shared::default());
        let mut threads = Vec::new();
        let mut spawn = |f: Box<dyn FnOnce(&Shared) + Send>| {
            let s = shared.clone();
            threads.push(std::thread::spawn(move || f(&s)));
        };
        if l.reads_per_s > 0.0 {
            for t in 0..IO_THREADS {
                let (cold, rate) = (cold.clone(), l.reads_per_s / IO_THREADS as f64);
                spawn(Box::new(move |s| {
                    let (mut buf, mut x) = (vec![0u8; READ_BYTES], t as u64);
                    s.paced(rate, &s.reads, || {
                        let off = offset(&mut x, file_bytes, READ_BYTES);
                        cold.read_exact_at(&mut buf, off).expect("cold read");
                        1
                    })
                }));
            }
        }
        if l.write_bytes_per_s > 0.0 {
            let w = OpenOptions::new()
                .write(true)
                .create(true)
                .truncate(true)
                .open(dir.join("ring"))?;
            let rate = l.write_bytes_per_s;
            spawn(Box::new(move |s| {
                let (buf, mut off) = (pattern(2), 0);
                s.paced(rate, &s.written, || {
                    w.write_all_at(&buf, off).expect("ring write");
                    w.sync_data().expect("ring sync");
                    off = (off + WRITE_CHUNK as u64) % WRITE_RING;
                    WRITE_CHUNK as u64
                })
            }));
        }
        if l.gets_per_s > 0.0 && l.docs > 0 {
            let shard = Arc::new(Self::shard(&dir.join("shard"), l.docs)?);
            for t in 0..IO_THREADS {
                let (shard, rate, docs) = (shard.clone(), l.gets_per_s / IO_THREADS as f64, l.docs);
                spawn(Box::new(move |s| {
                    let mut x = t as u64 + 99;
                    s.paced(rate, &s.gets, || {
                        x = splitmix(x);
                        assert!(shard.get(&pk(x % docs)).expect("get").is_some());
                        1
                    })
                }));
            }
        }
        let burners = l.cpu_cores.ceil() as usize;
        for _ in 0..burners {
            let share = l.cpu_cores / burners as f64;
            spawn(Box::new(move |s| {
                // A k-means assign's inner loop over 1,024 centroids of 1024 dims (4 MiB).
                let centroids: Vec<f32> = (0..1024 * 1024).map(|i| (i % 97) as f32).collect();
                let q = vec![0.5f32; 1024];
                let mut sink = 0f32;
                // CPU ns at `share` ns/s, in spins of ~1/4 ms.
                s.paced(share * 1e9, &s.burn_ns, || {
                    let (t, cpu) = (Instant::now(), super::thread_cpu_ns());
                    for c in centroids.as_chunks::<1024>().0.iter().cycle() {
                        sink += thoth_format::l2_squared(&q, c);
                        if t.elapsed() >= Duration::from_micros(250) {
                            break;
                        }
                    }
                    super::thread_cpu_ns() - cpu
                });
                std::hint::black_box(sink);
            }));
        }
        Ok(Self {
            shared,
            threads,
            cold,
            file_bytes,
            dir: dir.to_path_buf(),
            window: Mutex::new((Instant::now(), [0; 5])),
        })
    }

    /// A Shard of `docs` of v9h's documents, sealed.
    fn shard(root: &Path, docs: u64) -> std::io::Result<Shard> {
        let err = |e: String| std::io::Error::other(e);
        let identity = ShardIdentity {
            tenant_id: 1,
            collection_id: 1,
            shard_id: 1,
        };
        let shard = Shard::open(
            Arc::new(RealFs),
            root,
            identity,
            EngineConfig::default(),
            Arc::new(SystemClock),
        )
        .map_err(|e| err(e.to_string()))?;
        let c = IngestGetConfig::default();
        let batch = 100;
        let next = AtomicU64::new(0);
        std::thread::scope(|s| {
            for _ in 0..4 {
                s.spawn(|| {
                    let rt = tokio::runtime::Builder::new_current_thread()
                        .build()
                        .unwrap();
                    loop {
                        let b = next.fetch_add(batch, Relaxed);
                        if b >= docs {
                            return;
                        }
                        let puts = (b..(b + batch).min(docs)).map(|d| put(&c, d, 1)).collect();
                        rt.block_on(shard.append_batch(format!("load{b}").into_bytes(), puts))
                            .expect("load ingest");
                    }
                });
            }
        });
        shard.settle_seals().map_err(|e| err(e.to_string()))?;
        Ok(shard)
    }

    pub fn resume(&self) {
        *self.window.lock().unwrap() = (Instant::now(), self.shared.totals());
        self.shared.on.store(true, Relaxed);
    }

    /// Back to idle; what the window since [`Generator::resume`] achieved.
    pub fn pause(&self) -> Achieved {
        self.shared.on.store(false, Relaxed);
        while self.shared.busy.load(Relaxed) > 0 {
            sleep(Duration::from_millis(1));
        }
        let (t, before) = *self.window.lock().unwrap();
        let s = t.elapsed().as_secs_f64();
        let d: Vec<f64> = (self.shared.totals().iter().zip(before))
            .map(|(a, b)| (a - b) as f64 / s)
            .collect();
        Achieved {
            seconds: s,
            reads_per_s: d[0],
            gets_per_s: d[1],
            write_bytes_per_s: d[2],
            burn_cores: d[3] / 1e9,
            cpu_cores: d[4] / 1e9,
        }
    }

    /// Wall ms of `rounds` round trips, each `width` reads of `bytes` (page-rounded) issued at
    /// once from `width` threads to the cold file, sorted. Whatever load is on at the time.
    pub fn round_trips_ms(&self, width: usize, bytes: usize, rounds: usize) -> Vec<f64> {
        let len = bytes.next_multiple_of(4096);
        let gate = Barrier::new(width + 1);
        let stop = AtomicBool::new(false);
        let mut ms = std::thread::scope(|s| {
            for t in 0..width {
                let (gate, stop, cold) = (&gate, &stop, &self.cold);
                s.spawn(move || {
                    let (mut buf, mut x) = (vec![0u8; len], 1000 + t as u64);
                    loop {
                        gate.wait();
                        if stop.load(Relaxed) {
                            return;
                        }
                        let off = offset(&mut x, self.file_bytes, len);
                        cold.read_exact_at(&mut buf, off).expect("cold read");
                        gate.wait();
                    }
                });
            }
            let ms: Vec<f64> = (0..rounds)
                .map(|_| {
                    let t = Instant::now();
                    gate.wait();
                    gate.wait();
                    t.elapsed().as_secs_f64() * 1e3
                })
                .collect();
            stop.store(true, Relaxed);
            gate.wait();
            ms
        });
        ms.sort_by(f64::total_cmp);
        ms
    }
}

impl Drop for Generator {
    fn drop(&mut self) {
        self.shared.stop.store(true, Relaxed);
        for t in self.threads.drain(..) {
            let _ = t.join();
        }
        let _ = std::fs::remove_dir_all(&self.dir);
    }
}

/// The `q` quantile of sorted `v`.
pub fn quantile(v: &[f64], q: f64) -> f64 {
    v[((v.len() as f64 * q).ceil() as usize).clamp(1, v.len()) - 1]
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn hits_its_rates_only_while_resumed_and_stops_cleanly() {
        let dir = tempfile::tempdir().unwrap();
        let l = Load {
            reads_per_s: 2_000.0,
            gets_per_s: 5_000.0,
            write_bytes_per_s: 8e6,
            cpu_cores: 0.5,
            docs: 2_000,
            file_bytes: 64 << 20,
        };
        let g = Generator::start(&dir.path().join("load"), &l).unwrap();
        // Idle until resumed.
        sleep(Duration::from_millis(100));
        assert_eq!(g.shared.totals()[..3], [0, 0, 0]);
        g.resume();
        sleep(Duration::from_millis(1500));
        let a = g.pause();
        eprintln!("{a:?}");
        let near = |got: f64, want: f64| (got - want).abs() <= 0.25 * want;
        assert!(near(a.reads_per_s, l.reads_per_s), "{a:?}");
        assert!(near(a.gets_per_s, l.gets_per_s), "{a:?}");
        assert!(near(a.write_bytes_per_s, l.write_bytes_per_s), "{a:?}");
        assert!(near(a.burn_cores, l.cpu_cores), "{a:?}");
        assert!(a.cpu_cores >= a.burn_cores);
        // Paused: no more traffic.
        let t = g.shared.totals();
        sleep(Duration::from_millis(50));
        assert_eq!(g.shared.totals(), t);
        let rt = g.round_trips_ms(4, 2048, 50);
        assert!(rt.len() == 50 && rt[0] > 0.0);
        let t = Instant::now();
        drop(g);
        assert!(t.elapsed() < Duration::from_secs(1));
        assert!(!dir.path().join("load").exists());
    }
}

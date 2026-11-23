//! Pack bytes and reads per ANN search, and its latency, on a Shard of the soak's documents
//! (thoth-ng-es5). `build DIR DOCS` ingests and indexes once; `search DIR QUERIES [DELAY_US]`
//! reopens it (cold block cache) and runs fresh queries twice (cold, then the same again), with
//! `DELAY_US` of sleep added to every Pack read to stand in for a device miss:
//! `cargo run --release -p thoth-bench --example rerank_io -- search /tmp/r 200 100`
//! (`READERS` overrides `cpu.rerank_readers`, the Engine's rerank readers, `CORES` `cpu.cores`;
//! `K` sets top_k, default 10; `SEARCHERS` runs that many searching
//! threads at once, each over every query, as the soak's searchers do). Each pass also prints
//! resident memory and the allocator's heap in use, and on glibc its free bytes and arenas
//! (thoth-ng-dxd), then, given `DOCS` (the docs built), the bytes and reads of `GETS` (default 1000) random gets. `COMPACT=1` on
//! `build` compacts every Pack once indexed, so searches read compacted Packs (thoth-ng-dcg).
use std::path::Path;
use std::sync::atomic::{AtomicU64, Ordering::Relaxed};
use std::sync::Arc;
use std::time::{Duration, Instant};
use thoth_bench::dataset::Dataset;
use thoth_engine::clock::ManualClock;
use thoth_engine::config::EngineConfig;
use thoth_engine::derived::{Deriver, SegmentIndexBuilder, Step};
use thoth_engine::fs::{Fs, FsError, FsFile, RealFs};
use thoth_engine::log::{Engine, Shard, ShardIdentity};
use thoth_engine::vector::{VectorDefinition, VectorIndex};
use thoth_engine::visibility::{VisibilityStep, VisibilityWorker};
use thoth_format::{encode_payload, InlineVector, Metric, Put, RecordBody};

const DIMS: usize = 1024;
static BYTES: AtomicU64 = AtomicU64::new(0);
static READS: AtomicU64 = AtomicU64::new(0);
static MAP_READS: AtomicU64 = AtomicU64::new(0);

/// Counts `.pack` reads and sleeps `delay` in each; counts Rowset `.map` reads (thoth-ng-4vew).
struct PackFs(Duration);
struct PackFile(Box<dyn FsFile>, Duration, bool);

impl Fs for PackFs {
    fn create(&self, p: &Path) -> Result<Box<dyn FsFile>, FsError> {
        RealFs.create(p)
    }
    fn open(&self, p: &Path) -> Result<Box<dyn FsFile>, FsError> {
        let f = RealFs.open(p)?;
        Ok(match p.extension().and_then(|e| e.to_str()) {
            Some("pack") => Box::new(PackFile(f, self.0, true)),
            Some("map") => Box::new(PackFile(f, Duration::ZERO, false)),
            _ => f,
        })
    }
    fn open_append(&self, p: &Path) -> Result<Box<dyn FsFile>, FsError> {
        RealFs.open_append(p)
    }
    fn rename(&self, a: &Path, b: &Path) -> Result<(), FsError> {
        RealFs.rename(a, b)
    }
    fn remove(&self, p: &Path) -> Result<(), FsError> {
        RealFs.remove(p)
    }
    fn list(&self, p: &Path) -> Result<Vec<String>, FsError> {
        RealFs.list(p)
    }
    fn create_dir_all(&self, p: &Path) -> Result<(), FsError> {
        RealFs.create_dir_all(p)
    }
    fn sync_dir(&self, p: &Path) -> Result<(), FsError> {
        RealFs.sync_dir(p)
    }
}

impl FsFile for PackFile {
    fn len(&self) -> u64 {
        self.0.len()
    }
    fn append(&mut self, b: &[u8]) -> Result<(), FsError> {
        self.0.append(b)
    }
    fn read_at(&self, o: u64, b: &mut [u8]) -> Result<(), FsError> {
        // Only the searching threads' and the rerank readers', not the Shard's background
        // workers'.
        if !std::thread::current()
            .name()
            .is_some_and(|n| n.starts_with("searcher") || n.starts_with("thoth-rerank"))
        {
            return self.0.read_at(o, b);
        }
        if !self.2 {
            MAP_READS.fetch_add(1, Relaxed);
            return self.0.read_at(o, b);
        }
        if !self.1.is_zero() {
            std::thread::sleep(self.1);
        }
        BYTES.fetch_add(b.len() as u64, Relaxed);
        READS.fetch_add(1, Relaxed);
        self.0.read_at(o, b)
    }
    fn set_len(&mut self, l: u64) -> Result<(), FsError> {
        self.0.set_len(l)
    }
    fn sync_data(&self) -> Result<(), FsError> {
        self.0.sync_data()
    }
    fn sync_all(&self) -> Result<(), FsError> {
        self.0.sync_all()
    }
}

fn open(dir: &Path, delay: Duration) -> (Engine, Shard, VectorIndex, Arc<ManualClock>) {
    let mut config = EngineConfig::default();
    if let Ok(t) = std::env::var("READERS") {
        config.cpu.rerank_readers = t.parse().unwrap();
    }
    if let Ok(c) = std::env::var("CORES") {
        config.cpu.cores = c.parse().unwrap();
    }
    let clock = Arc::new(ManualClock::new(0));
    let engine = Engine::open(&dir.join("db"), config.clone()).unwrap();
    let identity = ShardIdentity {
        tenant_id: 1,
        collection_id: 1,
        shard_id: 1,
    };
    let shard = engine
        .open_shard(
            Arc::new(PackFs(delay)),
            &dir.join("shard"),
            identity,
            clock.clone(),
        )
        .unwrap();
    let def = VectorDefinition::new(4, DIMS as u32, Metric::L2);
    let index = VectorIndex::open(&shard, def, &config).unwrap();
    (engine, shard, index, clock)
}

fn build(dir: &Path, docs: u64) {
    let (_engine, shard, index, clock) = open(dir, Duration::ZERO);
    let config = EngineConfig::default();
    let builders = vec![Arc::new(index.clone()) as Arc<dyn SegmentIndexBuilder>];
    let mut d = Deriver::new(&shard, shard.index_build_pool(), builders, config).unwrap();
    let data = Dataset::new(42, 50_000, 1.0, DIMS, 16);
    let rt = tokio::runtime::Builder::new_current_thread()
        .build()
        .unwrap();
    let ids: Vec<u64> = (0..docs).collect();
    for batch in ids.chunks(500) {
        let records = batch
            .iter()
            .map(|&d| {
                let mut x = 42 ^ d.wrapping_mul(0xA24B_AED4_963E_E407);
                let body = data.text(&mut x, 1000);
                RecordBody::Put(Put {
                    pk: format!("doc-{d:010}").into_bytes(),
                    vectors: vec![InlineVector::f32(4, data.vector(&mut x))],
                    payload_encoding: thoth_format::PayloadEncoding::Cbor,
                    payload: encode_payload(&[(1, ciborium::Value::Text(body))]),
                })
            })
            .collect();
        rt.block_on(shard.append_batch(format!("b{}", batch[0]).into_bytes(), records))
            .unwrap();
    }
    clock.advance(Duration::from_secs(60));
    let committed = shard.committed_seq();
    while shard.packs().last().is_none_or(|p| p.last_seq != committed) {
        std::thread::sleep(Duration::from_millis(50));
    }
    while !matches!(d.step().unwrap(), Step::Idle) {}
    let codebook = index.train(&shard, &shard.index_build_pool()).unwrap();
    index.install(&shard, codebook).unwrap();
    while !matches!(d.step().unwrap(), Step::Idle) {}
    if std::env::var("COMPACT").is_ok_and(|c| c == "1") {
        shard.flush_pk_directory().unwrap();
        let mut w = VisibilityWorker::new(&shard, None, EngineConfig::default()).unwrap();
        while w.step(&shard).unwrap() != VisibilityStep::Idle {}
        let ids: Vec<u64> = shard.packs().iter().map(|p| p.pack_id).collect();
        println!("{:?}", shard.compact_packs(&ids).unwrap());
    }
    println!("built {docs} docs in {} Packs", shard.packs().len());
}

fn search(dir: &Path, queries: usize, delay: Duration) {
    let (_engine, shard, index, _) = open(dir, delay);
    let data = Dataset::new(42, 50_000, 1.0, DIMS, 16);
    let mut x = 7;
    let searchers: usize = std::env::var("SEARCHERS").map_or(1, |s| s.parse().unwrap());
    let k: usize = std::env::var("K").map_or(10, |s| s.parse().unwrap());
    let qs: Vec<Vec<f32>> = (0..queries * searchers)
        .map(|_| data.vector(&mut x))
        .collect();
    let run = |qs: &[Vec<f32>]| -> Vec<f64> {
        qs.iter()
            .map(|q| {
                let t = Instant::now();
                let hits = index.search(&shard.search_view(), q, k).unwrap();
                assert_eq!(hits.hits.len(), k);
                t.elapsed().as_secs_f64() * 1e3
            })
            .collect()
    };
    let run = &run;
    memory("opened");
    for pass in ["cold", "warm"] {
        let (b0, r0, m0) = (
            BYTES.load(Relaxed),
            READS.load(Relaxed),
            MAP_READS.load(Relaxed),
        );
        // Each searcher its own queries.
        let started = Instant::now();
        let mut lat: Vec<f64> = std::thread::scope(|s| {
            let ts: Vec<_> = qs
                .chunks(queries)
                .enumerate()
                .map(|(i, qs)| {
                    std::thread::Builder::new()
                        .name(format!("searcher-{i}"))
                        .spawn_scoped(s, move || run(qs))
                        .unwrap()
                })
                .collect();
            ts.into_iter().flat_map(|t| t.join().unwrap()).collect()
        });
        lat.sort_by(f64::total_cmp);
        let at = |p: f64| lat[((lat.len() - 1) as f64 * p) as usize];
        let n = lat.len() as f64;
        println!(
            "{pass}: {:.2} s, p50 {:.2} ms, p99 {:.2} ms, {:.0} KiB and {:.0} reads of Packs, \
             {:.0} Rowset reads per search",
            started.elapsed().as_secs_f64(),
            at(0.5),
            at(0.99),
            (BYTES.load(Relaxed) - b0) as f64 / n / 1024.0,
            (READS.load(Relaxed) - r0) as f64 / n,
            (MAP_READS.load(Relaxed) - m0) as f64 / n,
        );
        memory(pass);
    }
    let Ok(docs) = std::env::var("DOCS").map(|d| d.parse::<u64>().unwrap()) else {
        return;
    };
    let gets: u64 = std::env::var("GETS").map_or(1000, |s| s.parse().unwrap());
    let (b0, r0) = (BYTES.load(Relaxed), READS.load(Relaxed));
    std::thread::scope(|s| {
        let get = || {
            for i in 0..gets {
                let d = thoth_bench::dataset::splitmix(i) % docs;
                assert!(shard
                    .get(format!("doc-{d:010}").as_bytes())
                    .unwrap()
                    .is_some());
            }
        };
        let t = std::thread::Builder::new().name("searcher-get".into());
        t.spawn_scoped(s, get).unwrap().join().unwrap();
    });
    println!(
        "gets: {:.0} B and {:.2} reads of Packs per get",
        (BYTES.load(Relaxed) - b0) as f64 / gets as f64,
        (READS.load(Relaxed) - r0) as f64 / gets as f64,
    );
}

/// Resident memory and the allocator's heap in use; on glibc also its free bytes (held by its
/// arenas, resident where touched) and how many arenas it has.
fn memory(at: &str) {
    let mib = |b: u64| b as f64 / (1 << 20) as f64;
    let resident = thoth_bench::soak::resident_bytes().unwrap_or(0);
    let heap = thoth_bench::usage::usage().heap_in_use_bytes;
    #[cfg(not(all(target_os = "linux", target_env = "gnu")))]
    let glibc = "";
    #[cfg(all(target_os = "linux", target_env = "gnu"))]
    let glibc = {
        // SAFETY: mallinfo2 only reads glibc's arena statistics.
        let m = unsafe { libc::mallinfo2() };
        let (mut buf, mut len) = (std::ptr::null_mut(), 0);
        // SAFETY: malloc_info writes its XML to the stream, whose buffer is freed after reading.
        let xml = unsafe {
            let f = libc::open_memstream(&mut buf, &mut len);
            libc::malloc_info(0, f);
            libc::fclose(f);
            let xml = String::from_utf8_lossy(std::slice::from_raw_parts(buf.cast(), len));
            let xml = xml.into_owned();
            libc::free(buf.cast());
            xml
        };
        format!(
            ", free {:.0} MiB in {} arenas",
            mib(m.fordblks as u64),
            xml.matches("<heap nr=").count()
        )
    };
    println!(
        "  {at}: resident {:.0} MiB, heap in use {:.0} MiB{glibc}",
        mib(resident),
        mib(heap)
    );
}

fn main() {
    let args: Vec<String> = std::env::args().skip(1).collect();
    let dir = Path::new(&args[1]);
    let n: u64 = args[2].parse().unwrap();
    match args[0].as_str() {
        "build" => build(dir, n),
        _ => {
            let delay = args.get(3).map_or(0, |d| d.parse().unwrap());
            search(dir, n as usize, Duration::from_micros(delay))
        }
    }
}

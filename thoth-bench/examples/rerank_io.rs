//! Pack bytes and reads per ANN search, and its latency, on a Shard of the soak's documents
//! (thoth-ng-es5). `build DIR DOCS` ingests and indexes once; `search DIR QUERIES [DELAY_US]`
//! reopens it (cold block cache) and runs fresh queries twice (cold, then the same again), with
//! `DELAY_US` of sleep added to every Pack read to stand in for a device miss:
//! `cargo run --release -p thoth-bench --example rerank_io -- search /tmp/r 200 100`
//! (`RERANK_THREADS` overrides `vector.rerank_threads`).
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
use thoth_format::{encode_payload, InlineVector, Metric, Put, RecordBody};

const DIMS: usize = 1024;
static BYTES: AtomicU64 = AtomicU64::new(0);
static READS: AtomicU64 = AtomicU64::new(0);

/// Counts `.pack` reads and sleeps `delay` in each.
struct PackFs(Duration);
struct PackFile(Box<dyn FsFile>, Duration);

impl Fs for PackFs {
    fn create(&self, p: &Path) -> Result<Box<dyn FsFile>, FsError> {
        RealFs.create(p)
    }
    fn open(&self, p: &Path) -> Result<Box<dyn FsFile>, FsError> {
        let f = RealFs.open(p)?;
        Ok(if p.extension().is_some_and(|e| e == "pack") {
            Box::new(PackFile(f, self.0))
        } else {
            f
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
        // Only the searching thread's (and its rerank threads, named after it), not the
        // Shard's background workers'.
        if std::thread::current().name() != Some("main") {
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
    if let Ok(t) = std::env::var("RERANK_THREADS") {
        config.vector.rerank_threads = t.parse().unwrap();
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
                    vectors: vec![InlineVector {
                        field_id: 4,
                        values: data.vector(&mut x),
                    }],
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
    println!("built {docs} docs in {} Packs", shard.packs().len());
}

fn search(dir: &Path, queries: usize, delay: Duration) {
    let (_engine, shard, index, _) = open(dir, delay);
    let data = Dataset::new(42, 50_000, 1.0, DIMS, 16);
    let mut x = 7;
    let qs: Vec<Vec<f32>> = (0..queries).map(|_| data.vector(&mut x)).collect();
    for pass in ["cold", "warm"] {
        let (b0, r0) = (BYTES.load(Relaxed), READS.load(Relaxed));
        let mut lat: Vec<f64> = qs
            .iter()
            .map(|q| {
                let t = Instant::now();
                let hits = index.search(&shard.search_view(), q, 10).unwrap();
                assert_eq!(hits.hits.len(), 10);
                t.elapsed().as_secs_f64() * 1e3
            })
            .collect();
        lat.sort_by(f64::total_cmp);
        let at = |p: f64| lat[((lat.len() - 1) as f64 * p) as usize];
        let n = queries as f64;
        println!(
            "{pass}: p50 {:.2} ms, p99 {:.2} ms, {:.0} KiB and {:.0} reads of Packs per search",
            at(0.5),
            at(0.99),
            (BYTES.load(Relaxed) - b0) as f64 / n / 1024.0,
            (READS.load(Relaxed) - r0) as f64 / n,
        );
    }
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

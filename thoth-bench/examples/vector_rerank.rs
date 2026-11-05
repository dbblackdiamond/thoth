//! thoth-ng-gfb measurement: ANN search latency and recall@10 by where rerank reads raw vectors.
//! `build <dir> <docs>` ingests docs (1 KiB text + one 1024-dim vector, the soak's mixture) into
//! one Shard at the default config and settles its Segments; `query <dir> <queries>` reopens it
//! and times each mode of `vector::RERANK_MODE` on the same queries, interleaved.
use std::collections::BinaryHeap;
use std::path::Path;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};
use thoth_bench::dataset::{splitmix, Dataset};
use thoth_engine::clock::SystemClock;
use thoth_engine::config::EngineConfig;
use thoth_engine::derived::{Deriver, SegmentIndexBuilder, Step};
use thoth_engine::fs::RealFs;
use thoth_engine::log::{Engine, Shard, ShardIdentity};
use thoth_engine::vector::{VectorDefinition, VectorIndex, RERANK_MODE};
use thoth_format::{encode_payload, InlineVector, Metric, Put, RecordBody};

const DIMS: usize = 1024;
const K: usize = 10;
const MODES: [&str; 5] = [
    "a f32 Projection",
    "b Pack",
    "c SQ8+Pack k",
    "d f16",
    "d' bf16",
];

fn dataset() -> Dataset {
    Dataset::new(42, 50_000, 1.0, DIMS, 64, 0.5)
}

fn doc_vector(data: &Dataset, d: u64) -> Vec<f32> {
    data.vector(&mut splitmix(d ^ 0x5EED_0F_7EC7))
}

fn open(dir: &Path) -> (Engine, Shard, VectorIndex, EngineConfig) {
    let config = EngineConfig::default();
    let engine = Engine::open(&dir.join("directories"), config.clone()).unwrap();
    let shard = engine
        .open_shard(
            Arc::new(RealFs),
            &dir.join("shard-1"),
            ShardIdentity {
                tenant_id: 1,
                collection_id: 1,
                shard_id: 1,
            },
            Arc::new(SystemClock),
        )
        .unwrap();
    let def = VectorDefinition::new(4, DIMS as u32, Metric::L2);
    let index = VectorIndex::open(&shard, def, &config).unwrap();
    (engine, shard, index, config)
}

fn build(dir: &Path, docs: u64) {
    let (_engine, shard, index, config) = open(dir);
    let data = dataset();
    let builders = vec![Arc::new(index.clone()) as Arc<dyn SegmentIndexBuilder>];
    let mut deriver = Deriver::new(&shard, shard.index_build_pool(), builders, config).unwrap();
    let (next, acked, done) = (AtomicU64::new(0), AtomicU64::new(0), AtomicBool::new(false));
    let trained = AtomicBool::new(false);
    let seqs: Vec<AtomicU64> = (0..docs).map(|_| AtomicU64::new(0)).collect();
    let started = Instant::now();
    std::thread::scope(|s| {
        s.spawn(|| loop {
            match deriver.step().unwrap() {
                Step::Idle | Step::BackedOff
                    if done.load(Ordering::Relaxed) && trained.load(Ordering::Relaxed) =>
                {
                    let m = shard.pin();
                    if m.manifest().segment_coverage() >= shard.committed_seq() {
                        return;
                    }
                    std::thread::sleep(Duration::from_millis(100));
                }
                Step::Idle | Step::BackedOff => std::thread::sleep(Duration::from_millis(20)),
                _ => {}
            }
        });
        s.spawn(|| {
            while acked.load(Ordering::Relaxed) < 16_384 {
                std::thread::sleep(Duration::from_millis(100));
            }
            loop {
                match index.train(&shard, &shard.index_build_pool()) {
                    Ok(cb) => {
                        index.install(&shard, cb).unwrap();
                        return trained.store(true, Ordering::Relaxed);
                    }
                    Err(_) => std::thread::sleep(Duration::from_millis(100)),
                }
            }
        });
        let writers: Vec<_> = (0..8)
            .map(|_| {
                s.spawn(|| {
                    let rt = tokio::runtime::Builder::new_current_thread()
                        .build()
                        .unwrap();
                    loop {
                        let b = next.fetch_add(1, Ordering::Relaxed);
                        let ids: Vec<u64> = (b * 100..((b + 1) * 100).min(docs)).collect();
                        if ids.is_empty() {
                            return;
                        }
                        let records = ids
                            .iter()
                            .map(|&d| {
                                let mut x = splitmix(d ^ 0x7E47);
                                RecordBody::Put(Put {
                                    pk: format!("doc-{d:010}").into_bytes(),
                                    vectors: vec![InlineVector {
                                        field_id: 4,
                                        values: doc_vector(&data, d),
                                    }],
                                    payload_encoding: thoth_format::PayloadEncoding::Cbor,
                                    payload: encode_payload(&[
                                        (1, ciborium::Value::Text(data.text(&mut x, 1000))),
                                        (2, ciborium::Value::Integer(b.into())),
                                    ]),
                                })
                            })
                            .collect();
                        let ack = rt
                            .block_on(shard.append_batch(format!("b{b}").into_bytes(), records))
                            .unwrap();
                        for (i, &d) in ids.iter().enumerate() {
                            seqs[d as usize].store(ack.first_seq + 1 + i as u64, Ordering::Relaxed);
                        }
                        acked.fetch_add(ids.len() as u64, Ordering::Relaxed);
                    }
                })
            })
            .collect();
        for w in writers {
            w.join().unwrap();
        }
        println!(
            "ingested {docs} in {:.0} s",
            started.elapsed().as_secs_f64()
        );
        done.store(true, Ordering::Relaxed);
    });
    println!("settled in {:.0} s", started.elapsed().as_secs_f64());
    // The DocKeys the harness assumed are the PK directory's.
    for d in (0..docs).step_by(9973) {
        let r = shard
            .get(format!("doc-{d:010}").as_bytes())
            .unwrap()
            .unwrap();
        assert_eq!(r.doc_key.put_seq, seqs[d as usize].load(Ordering::Relaxed));
    }
    let bytes: Vec<u8> = seqs
        .iter()
        .flat_map(|s| s.load(Ordering::Relaxed).to_le_bytes())
        .collect();
    std::fs::write(dir.join("seqs.bin"), bytes).unwrap();
    let m = shard.pin();
    println!("segments {}", m.manifest().segments.len());
}

fn l2(a: &[f32], b: &[f32]) -> f32 {
    a.iter().zip(b).map(|(x, y)| (x - y) * (x - y)).sum()
}

/// Each query's exact top K put_seqs, by brute force over the regenerated vectors.
fn truth(data: &Dataset, queries: &[Vec<f32>], seqs: &[u64]) -> Vec<Vec<u64>> {
    let threads = 16;
    let per = seqs.len().div_ceil(threads);
    let parts: Vec<Vec<BinaryHeap<(u32, u64)>>> = std::thread::scope(|s| {
        let hs: Vec<_> = (0..threads)
            .map(|t| {
                s.spawn(move || {
                    let mut heaps = vec![BinaryHeap::new(); queries.len()];
                    for d in t * per..((t + 1) * per).min(seqs.len()) {
                        let v = doc_vector(data, d as u64);
                        for (h, q) in heaps.iter_mut().zip(queries) {
                            // Non-negative f32 order is its bits' order.
                            h.push((l2(q, &v).to_bits(), seqs[d]));
                            if h.len() > K {
                                h.pop();
                            }
                        }
                    }
                    heaps
                })
            })
            .collect();
        hs.into_iter().map(|h| h.join().unwrap()).collect()
    });
    (0..queries.len())
        .map(|q| {
            let mut all: Vec<(u32, u64)> = parts.iter().flat_map(|p| p[q].clone()).collect();
            all.sort();
            all.into_iter().take(K).map(|(_, s)| s).collect()
        })
        .collect()
}

fn pct(v: &mut [f64], p: f64) -> f64 {
    v.sort_by(f64::total_cmp);
    v[((v.len() as f64 * p) as usize).min(v.len() - 1)]
}

fn query(dir: &Path, n: usize) {
    let seqs: Vec<u64> = std::fs::read(dir.join("seqs.bin"))
        .unwrap()
        .chunks_exact(8)
        .map(|c| u64::from_le_bytes(c.try_into().unwrap()))
        .collect();
    let data = dataset();
    let warm = 50;
    let queries: Vec<Vec<f32>> = (0..warm + n)
        .map(|q| data.vector(&mut splitmix(q as u64 ^ 0xC0FFEE)))
        .collect();
    let t = Instant::now();
    let truth = truth(&data, &queries, &seqs);
    println!("ground truth in {:.0} s", t.elapsed().as_secs_f64());
    let (_engine, shard, index, _) = open(dir);
    let m = shard.pin().manifest().clone();
    println!("{} docs, {} segments", seqs.len(), m.segments.len());
    let mut lat = vec![Vec::new(); MODES.len()];
    let mut hits = vec![0usize; MODES.len()];
    let mut flat = vec![Vec::new(); MODES.len()];
    for (i, q) in queries.iter().enumerate() {
        // A contiguous run of 2,000 ordinals in one Segment: a selective filter searched exactly.
        let mut x = splitmix(i as u64);
        let s = (x % m.segments.len() as u64) as usize;
        let docs = m
            .rowsets
            .iter()
            .find(|r| r.rowset_id == m.segments[s].rowset_id)
            .unwrap()
            .doc_keys as u32;
        x = splitmix(x);
        let start = (x % u64::from(docs.saturating_sub(2000).max(1))) as u32;
        let filter: Vec<roaring::RoaringBitmap> = (0..m.segments.len())
            .map(|j| {
                if j == s {
                    (start..(start + 2000).min(docs)).collect()
                } else {
                    roaring::RoaringBitmap::new()
                }
            })
            .collect();
        for r in 0..MODES.len() {
            let mode = (i + r) % MODES.len();
            RERANK_MODE.store(mode as u8, Ordering::Relaxed);
            let view = shard.search_view();
            let t = Instant::now();
            let out = index.search(&view, q, K).unwrap();
            let secs = t.elapsed().as_secs_f64();
            assert_eq!(out.exact_segments, 0);
            let t = Instant::now();
            let f = index.search_filtered(&view, q, K, &filter, 1).unwrap();
            let fsecs = t.elapsed().as_secs_f64();
            assert!(f.filter_exact);
            if i >= warm {
                lat[mode].push(secs);
                flat[mode].push(fsecs);
                hits[mode] += out
                    .hits
                    .iter()
                    .filter(|(k, _)| truth[i].contains(&k.put_seq))
                    .count();
            }
        }
    }
    println!("mode | ANN p50 ms | ANN p99 ms | recall@10 | exact-filter(2000) p50 ms | p99 ms");
    for (mode, name) in MODES.iter().enumerate() {
        println!(
            "{name} | {:.2} | {:.2} | {:.4} | {:.2} | {:.2}",
            1e3 * pct(&mut lat[mode], 0.5),
            1e3 * pct(&mut lat[mode], 0.99),
            hits[mode] as f64 / (n * K) as f64,
            1e3 * pct(&mut flat[mode], 0.5),
            1e3 * pct(&mut flat[mode], 0.99),
        );
    }
}

/// A filter of 4,096 ordinals scattered over every Segment, searched exactly (no decode cap).
fn scatter(dir: &Path, n: usize) {
    let (_engine, shard, _, mut config) = open(dir);
    config.vector.exact_filter_max_decode_bytes = u64::MAX;
    let def = VectorDefinition::new(4, DIMS as u32, Metric::L2);
    let index = VectorIndex::open(&shard, def, &config).unwrap();
    let m = shard.pin().manifest().clone();
    let data = dataset();
    let mut lat = vec![Vec::new(); 2];
    for i in 0..n + 20 {
        let q = data.vector(&mut splitmix(i as u64 ^ 0xC0FFEE));
        let mut x = splitmix(i as u64 ^ 77);
        let mut filter = vec![roaring::RoaringBitmap::new(); m.segments.len()];
        let sizes: Vec<u64> = m
            .segments
            .iter()
            .map(|s| {
                m.rowsets
                    .iter()
                    .find(|r| r.rowset_id == s.rowset_id)
                    .unwrap()
                    .doc_keys
            })
            .collect();
        let total: u64 = sizes.iter().sum();
        while filter.iter().map(|f| f.len()).sum::<u64>() < 4096 {
            x = splitmix(x);
            let mut o = x % total;
            let s = sizes
                .iter()
                .position(|&n| {
                    o < n || {
                        o -= n;
                        false
                    }
                })
                .unwrap();
            filter[s].insert(o as u32);
        }
        for r in 0..2 {
            let mode = (i + r) % 2;
            RERANK_MODE.store(mode as u8, Ordering::Relaxed);
            let view = shard.search_view();
            let t = Instant::now();
            let f = index.search_filtered(&view, &q, K, &filter, 1).unwrap();
            assert!(f.filter_exact);
            if i >= 20 {
                lat[mode].push(t.elapsed().as_secs_f64());
            }
        }
    }
    for (mode, name) in MODES[..2].iter().enumerate() {
        println!(
            "{name} | scattered 4096 exact p50 {:.2} ms | p99 {:.2} ms",
            1e3 * pct(&mut lat[mode], 0.5),
            1e3 * pct(&mut lat[mode], 0.99)
        );
    }
}

fn main() {
    let args: Vec<String> = std::env::args().skip(1).collect();
    let dir = Path::new(&args[1]);
    match args[0].as_str() {
        "build" => build(dir, args[2].parse().unwrap()),
        "query" => query(dir, args[2].parse().unwrap()),
        "scatter" => scatter(dir, args[2].parse().unwrap()),
        other => panic!("unknown command {other}"),
    }
}

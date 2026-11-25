//! The soak's text queries over a soak's own data dir, with nothing else running
//! (thoth-ng-f4u): `cargo run --release -p thoth-bench --example soak_text -- <engine.yaml>
//! <soak-data-dir> frozen|merged [queries]`.
//!
//! `frozen` opens the Shard without a derived worker, so its Segments stay as the soak left
//! them (kill the soak at the end of ingest to keep the Segments merges would have folded);
//! `merged` runs the worker until the indexes cover every Seq and no Segment changed for 30 s.
//! Then the soak's generator (1-3 Zipf words, `Soak::search`) runs once at concurrency 2 to
//! warm the caches, then serially, then at concurrency 2 (the soak's `search_threads`).
//! Prints one `RESULT` line per run, with the lexicon cache misses per query. `FILTER=1` adds
//! a dense filter combining bitmaps to each query: not the cohorts below a varying one.
use std::ops::Bound;
use std::path::Path;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};
use thoth_bench::dataset::{splitmix, Dataset};
use thoth_engine::clock::SystemClock;
use thoth_engine::config::EngineConfig;
use thoth_engine::derived::{DerivedWorker, Deriver};
use thoth_engine::fs::RealFs;
use thoth_engine::log::{Engine, Shard, ShardIdentity};
use thoth_engine::search::{
    AnalyzerConfig, FieldBoost, Filter, IndexDefinition, Number, Query, Searcher, TextQuery,
};
use thoth_engine::telemetry::{Telemetry, CACHE_HITS, CACHE_MISSES};

/// The soak's field ids and `SoakConfig` defaults.
const BODY: u16 = 1;
const COHORT: u16 = 2;
const SEED: u64 = 42;
const TOP_K: usize = 10;

fn lexicon(tel: &Telemetry) -> [u64; 2] {
    let s = tel.snapshot();
    [CACHE_HITS, CACHE_MISSES].map(|n| s.counter(n, &[("pool", "lexicon_cache")]).unwrap_or(0))
}

fn quantile(v: &mut [f64], q: f64) -> f64 {
    v.sort_by(f64::total_cmp);
    v[((v.len() as f64 * q).ceil() as usize).clamp(1, v.len()) - 1]
}

/// Runs every query once over `threads` threads; latencies in ms.
fn run(shard: &Shard, searcher: &Searcher, queries: &[String], threads: usize) -> Vec<f64> {
    let next = AtomicUsize::new(0);
    let out = Mutex::new(vec![0.0; queries.len()]);
    std::thread::scope(|s| {
        for _ in 0..threads {
            s.spawn(|| loop {
                let i = next.fetch_add(1, Ordering::Relaxed);
                let Some(text) = queries.get(i) else { return };
                let q = Query {
                    text: Some(TextQuery {
                        text: text.clone(),
                        fields: vec![FieldBoost {
                            field_id: BODY,
                            boost: 1.0,
                        }],
                    }),
                    top_k: TOP_K,
                    filter: (std::env::var("FILTER").is_ok_and(|v| v == "1")).then(|| {
                        Filter::Not(Box::new(Filter::Range {
                            field_id: COHORT,
                            lower: Bound::Unbounded,
                            upper: Bound::Excluded(Number::Int((i * 7919 % 10_000) as i64)),
                        }))
                    }),
                    ..Query::default()
                };
                let started = Instant::now();
                searcher.search(&shard.search_view(), &q).unwrap();
                out.lock().unwrap()[i] = started.elapsed().as_secs_f64() * 1e3;
            });
        }
    });
    out.into_inner().unwrap()
}

fn main() {
    let args: Vec<String> = std::env::args().skip(1).collect();
    let (config, data, mode) = match &args[..] {
        [c, d, m] | [c, d, m, _] => (c, Path::new(d), m.as_str()),
        _ => panic!("usage: soak_text <engine.yaml> <soak-data-dir> frozen|merged [queries]"),
    };
    let n: usize = args.get(3).map_or(2000, |q| q.parse().unwrap());
    let config = EngineConfig::from_yaml(&std::fs::read_to_string(config).unwrap()).unwrap();
    let tel = Telemetry::new();
    let started = Instant::now();
    let (shard, searcher) = tel.in_scope(|| {
        let engine = Engine::open(&data.join("directories"), config.clone()).unwrap();
        let identity = ShardIdentity {
            tenant_id: 1,
            collection_id: 1,
            shard_id: 1,
        };
        let shard = engine
            .open_shard(
                Arc::new(RealFs),
                &data.join("shard-1"),
                identity,
                Arc::new(SystemClock),
            )
            .unwrap();
        let defs = vec![
            IndexDefinition::text(BODY, AnalyzerConfig::default()),
            IndexDefinition::filter(COHORT),
        ];
        let searcher = Searcher::new(&shard, defs, &config).unwrap();
        (shard, searcher)
    });
    eprintln!("opened in {:?}", started.elapsed());
    let _worker = (mode == "merged").then(|| {
        let deriver = tel.in_scope(|| {
            Deriver::new(
                &shard,
                shard.index_build_pool(),
                searcher.builders(),
                config.clone(),
            )
            .unwrap()
        });
        let worker = DerivedWorker::start(deriver, &config);
        let committed = shard.committed_seq();
        let (mut last, mut since) = (Vec::new(), Instant::now());
        loop {
            let pin = shard.pin();
            let m = pin.manifest();
            let ids: Vec<u64> = m.segments.iter().map(|s| s.segment_id).collect();
            if ids != last {
                (last, since) = (ids, Instant::now());
            }
            if m.segment_coverage() >= committed && since.elapsed() > Duration::from_secs(30) {
                break;
            }
            std::thread::sleep(Duration::from_millis(100));
        }
        eprintln!("merged in {:?}", started.elapsed());
        worker
    });
    let segments = shard.pin().manifest().segments.len();
    // The soak's text query (`Soak::search`): 1 + x % 3 words of `Dataset::word`.
    let data_set = Dataset::new(SEED, 50_000, 1.0, 1024, 16);
    let mut x = SEED ^ 1 << 24;
    let queries: Vec<String> = (0..n)
        .map(|_| {
            x = splitmix(x);
            (0..1 + x % 3)
                .map(|_| data_set.word(&mut x).to_owned())
                .collect::<Vec<_>>()
                .join(" ")
        })
        .collect();
    for (label, threads) in [("warm-c2", 2), ("serial", 1), ("c2", 2)] {
        let before = lexicon(&tel);
        let t = Instant::now();
        let mut lat = run(&shard, &searcher, &queries, threads);
        let secs = t.elapsed().as_secs_f64();
        let after = lexicon(&tel);
        let mean = lat.iter().sum::<f64>() / lat.len() as f64;
        println!(
            "RESULT mode={mode} segments={segments} run={label} queries={n} p50_ms={:.2} \
             p90_ms={:.2} p99_ms={:.2} max_ms={:.2} mean_ms={mean:.2} qps={:.1} \
             lexicon_hits_per_query={:.1} lexicon_misses_per_query={:.1}",
            quantile(&mut lat, 0.5),
            quantile(&mut lat, 0.9),
            quantile(&mut lat, 0.99),
            quantile(&mut lat, 1.0),
            n as f64 / secs,
            (after[0] - before[0]) as f64 / n as f64,
            (after[1] - before[1]) as f64 / n as f64,
        );
    }
}

//! ADR-0011 comparison harness (thoth-ng-940): runs an index through the `AnnIndex` seam at
//! each size, prints one CSV row per size and filter, then the decision rule's table projected
//! to 100M (each size judged at its tuned breadth: the narrowest swept reaching recall 0.97).
//! `INDEX=ivf` is today's flat IVF (256 lists, PQ64); `INDEX=c` is ADR-0011's C (lists by
//! the schedule up to `MAX_LISTS`, default 2048; `SEARCHERS` threads per query, default 6).
//!
//! `cargo run --release -p thoth-bench --example ann -- <sizes,..> [queries]`
//!
//! Environment (all optional): `FBIN=<dir>` (the real set's `base.fbin` and `queries.fbin`
//! instead of the soak's vectors), `ORDER=random|drift`, `CHURN=1` (the soak's ~27%),
//! `FILTERS=0,1,10` (percent of documents; 0 is unfiltered), `BUILD_FRACTION=1.0` (share of the
//! op log built at once, the rest inserted one by one), `NPROBE=24` or a sweep `NPROBE=32,64`,
//! `RERANK=12`, `SERIAL=1` (queries one at a time), `RELIST=1` (C's retrains assign decoded
//! codes), `BUDGET_MB` (resident lists; the rest read from a file), `LATENT=16`,
//! `READ_MS=0.97` (rerank round trip, until the load generator measures it), `PACKS=<dir>`
//! (rerank reads the raw vectors from real Packs written under it, cold, through the engine's
//! frame reads; none are kept in RAM, so build CPU includes regenerating each vector from the
//! source, ~17% more at 4M on the soak; the Shard is removed after each size).
use std::env::var;
use thoth_bench::ann::ivf::FlatIvf;
use thoth_bench::ann::rule::{self, Measured, Units};
use thoth_bench::ann::workload::{run, Order, Params, Real, Soak, Source};

fn env<T: std::str::FromStr>(k: &str, d: T) -> T {
    var(k).ok().map_or(d, |v| v.parse().ok().expect(k))
}

fn main() {
    let a: Vec<String> = std::env::args().collect();
    let sizes: Vec<u64> = (a.get(1).expect("sizes").split(','))
        .map(|s| s.parse().unwrap())
        .collect();
    let queries = a.get(2).map_or(1000, |s| s.parse().unwrap());
    let src: Box<dyn Source> = match var("FBIN") {
        Ok(d) => Box::new(Real::open(d.as_ref()).expect("FBIN")),
        Err(_) => Box::new(Soak::new(1024, env("LATENT", 16))),
    };
    let dims = src.dims();
    let nprobes: Vec<usize> = (var("NPROBE").ok().iter())
        .flat_map(|s| s.split(','))
        .map(|s| s.parse().unwrap())
        .collect();
    let order = match var("ORDER").as_deref() {
        Ok("drift") => Order::Drift,
        Ok("random") | Err(_) => Order::Random,
        Ok(o) => panic!("ORDER {o}"),
    };
    let filters: Vec<u32> = (var("FILTERS").unwrap_or("0".into()).split(','))
        .map(|s| s.parse().unwrap())
        .collect();
    let units = Units::measure(dims, env("READ_MS", 0.97));
    eprintln!("{units:?}");
    println!(
        "docs,entries,live,filter_pct,breadth,recall10,p50_ms,p99_ms,qps,mean_codes,p99_codes,p99_distances,\
         p99_ssd_reads,p99_ssd_bytes,p99_round_trips,mean_cpu_ms,p99_cpu_ms,build_cpu_s,\
         thread_max_s,bytes_written,resident_bytes,disk_bytes"
    );
    let mut runs = Vec::new();
    for &docs in &sizes {
        let mut idx = match var("INDEX").as_deref() {
            Ok("c") => FlatIvf::c(env("MAX_LISTS", 2048)),
            Ok("ivf") | Err(_) => FlatIvf::today(),
            Ok(i) => panic!("INDEX {i}"),
        };
        idx.rerank = env("RERANK", idx.rerank);
        idx.searchers = env("SEARCHERS", idx.searchers);
        idx.relist_from_codes = env("RELIST", 0u8) == 1;
        idx.resident_budget = var("BUDGET_MB")
            .ok()
            .map(|m| m.parse::<u64>().unwrap() << 20);
        let p = Params {
            docs,
            queries,
            k: 10,
            order,
            churn: env("CHURN", 0u8) == 1,
            build_fraction: env("BUILD_FRACTION", 1.0),
            filters: filters.clone(),
            breadths: nprobes.clone(),
            serial: env("SERIAL", 0u8) == 1,
            packs: var("PACKS").ok().map(|d| {
                std::path::Path::new(&d).join(format!("ann-{docs}-{}", std::process::id()))
            }),
            threads: std::thread::available_parallelism().map_or(8, |n| n.get()),
        };
        let r = run(&mut idx, &*src, &p);
        eprintln!("{docs}: {} lists", idx.nlist);
        for f in &r.filters {
            println!(
                "{},{},{},{},{},{:.4},{:.2},{:.2},{:.0},{},{},{},{},{},{},{:.3},{:.3},{:.2},{:.2},{},{},{}",
                r.docs,
                r.entries,
                r.live,
                f.percent,
                f.breadth,
                f.recall,
                f.p50_ms,
                f.p99_ms,
                f.qps,
                f.mean.codes_scored,
                f.p99.codes_scored,
                f.p99.distances,
                f.p99.ssd_reads,
                f.p99.ssd_bytes,
                f.p99.round_trips,
                f.mean.cpu_ns as f64 / 1e6,
                f.p99.cpu_ns as f64 / 1e6,
                r.build.cpu_ns as f64 / 1e9,
                r.thread_max_ns as f64 / 1e9,
                r.build.bytes_written,
                r.resident_bytes,
                r.disk_bytes,
            );
        }
        runs.push(r);
    }
    rule::print(&rule::table(&Measured::of(&runs, &units)));
}

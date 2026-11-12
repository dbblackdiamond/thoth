//! thoth-ng-h5s: ns per scored PQ code through `Codebook::prepare` / `prepared_distance` (the
//! vector scan's path), and how far that distance is from the f32 ADC (`Pq::table` + `adc`),
//! for each `m` of `PQ` (default 16,32,64,128), on random centroids and codes, 1024 dims.
//! `cargo run --release -p thoth-bench --example pq_scan`
use std::hint::black_box;
use std::time::Instant;
use thoth_bench::dataset::splitmix;
use thoth_format::{adc, Codebook, FileHeader, Metric, Pq, QTable, Term, PQ_CENTROIDS};

const DIMS: usize = 1024;
const CODES: usize = 100_000;

fn main() {
    let ms: Vec<usize> = (std::env::var("PQ")
        .unwrap_or("16,32,64,128".into())
        .split(','))
    .map(|s| s.parse().unwrap())
    .collect();
    let mut seed = 7u64;
    let mut next = move || {
        seed += 1;
        splitmix(seed)
    };
    let mut f = || (next() >> 40) as f32 / (1u64 << 24) as f32 - 0.5;
    let centroids: Vec<f32> = (0..DIMS * PQ_CENTROIDS).map(|_| f()).collect();
    let q: Vec<f32> = (0..DIMS).map(|_| f()).collect();
    let header = FileHeader {
        tenant_id: 1,
        collection_id: 2,
        origin_shard_id: 0,
        pack_id: 0,
        first_seq: 0,
        block_codec: 0,
    };
    for &m in &ms {
        let codes: Vec<u8> = (0..CODES * m).map(|_| next() as u8).collect();
        let pq = Pq::new(DIMS, m, centroids.clone()).unwrap();
        for (metric, term) in [(Metric::L2, Term::L2), (Metric::InnerProduct, Term::Dot)] {
            let cb = Codebook::new_pq(header, 1, 1, DIMS as u32, vec![0.0; DIMS], pq.clone())
                .unwrap()
                .with_metric(metric);
            let p = cb.prepare(&q);
            let mut runs: Vec<f64> = (0..15)
                .map(|_| {
                    let t = Instant::now();
                    let s: f32 = (codes.chunks_exact(m))
                        .map(|c| cb.prepared_distance(&p, black_box(c)))
                        .sum();
                    black_box(s);
                    t.elapsed().as_nanos() as f64 / CODES as f64
                })
                .collect();
            runs.sort_by(f64::total_cmp);
            let t = Instant::now();
            for _ in 0..100 {
                black_box(cb.prepare(black_box(&q)));
            }
            let prep_us = t.elapsed().as_secs_f64() * 1e4;
            // Error against the f32 ADC, relative to the spread of the f32 distances.
            let table = pq.table(&q, term);
            let exact: Vec<f32> = (codes.chunks_exact(m))
                .map(|c| match metric {
                    Metric::L2 => adc(&table, c),
                    _ => -adc(&table, c),
                })
                .collect();
            let got: Vec<f32> = (codes.chunks_exact(m))
                .map(|c| cb.prepared_distance(&p, c))
                .collect();
            let (lo, hi) =
                (exact.iter()).fold((f32::MAX, f32::MIN), |(a, b), &x| (a.min(x), b.max(x)));
            let err = (exact.iter().zip(&got))
                .map(|(a, b)| (a - b).abs())
                .fold(0f32, f32::max);
            println!(
                "m {m:3} {metric:?}: {:.2} ns/code (min {:.2}), prepare {prep_us:.1} us, \
                 max |err| {err:.3e} = {:.2e} of the range {:.3e} (bound {:.3e})",
                runs[7],
                runs[0],
                err / (hi - lo),
                hi - lo,
                QTable::new(&table).max_error()
            );
        }
    }
}

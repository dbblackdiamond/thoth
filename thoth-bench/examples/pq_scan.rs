//! thoth-ng-h5s: ns per scored PQ code through `Codebook::prepared_distance` (one call per code)
//! and `Codebook::score_codes` (one call per list of `LIST` codes, the vector scan's path), for
//! each `m` of `PQ` (default 16,32,64,128), on random centroids and codes, 1024 dims. Checks
//! the two agree bit for bit.
//! `cargo run --release -p thoth-bench --example pq_scan`
use std::hint::black_box;
use std::time::Instant;
use thoth_bench::dataset::splitmix;
use thoth_format::{Codebook, FileHeader, Metric, Pq, PQ_CENTROIDS};

const DIMS: usize = 1024;
const CODES: usize = 100_000;
/// Codes per `score_codes` call, as a scan chunk.
const LIST: usize = 256;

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
    let median = |mut runs: Vec<f64>| {
        runs.sort_by(f64::total_cmp);
        (runs[runs.len() / 2], runs[0])
    };
    for &m in &ms {
        let codes: Vec<u8> = (0..CODES * m).map(|_| next() as u8).collect();
        let pq = Pq::new(DIMS, m, centroids.clone()).unwrap();
        for metric in [Metric::L2, Metric::InnerProduct] {
            let cb = Codebook::new_pq(header, 1, 1, DIMS as u32, vec![0.0; DIMS], pq.clone())
                .unwrap()
                .with_metric(metric);
            let p = cb.prepare(&q);
            let per_code = median(
                (0..15)
                    .map(|_| {
                        let t = Instant::now();
                        let s: f32 = (codes.chunks_exact(m))
                            .map(|c| cb.prepared_distance(&p, black_box(c)))
                            .sum();
                        black_box(s);
                        t.elapsed().as_nanos() as f64 / CODES as f64
                    })
                    .collect(),
            );
            let mut out = Vec::with_capacity(LIST);
            let per_list = median(
                (0..15)
                    .map(|_| {
                        let t = Instant::now();
                        let mut s = 0f32;
                        for list in codes.chunks(LIST * m) {
                            out.clear();
                            cb.score_codes(&p, black_box(list).chunks_exact(m), &mut out);
                            s += out.iter().sum::<f32>();
                        }
                        black_box(s);
                        t.elapsed().as_nanos() as f64 / CODES as f64
                    })
                    .collect(),
            );
            let one: Vec<u32> = (codes.chunks_exact(m))
                .map(|c| cb.prepared_distance(&p, c).to_bits())
                .collect();
            out.clear();
            cb.score_codes(&p, codes.chunks_exact(m), &mut out);
            let same = one.iter().zip(&out).all(|(a, b)| *a == b.to_bits());
            assert!(
                same && out.len() == CODES,
                "m {m} {metric:?}: not bit-identical"
            );
            println!(
                "m {m:3} {metric:?}: per code {:.2} ns/code (min {:.2}), per list {:.2} (min {:.2}), \
                 {:+.0}%, bit-identical",
                per_code.0,
                per_code.1,
                per_list.0,
                per_list.1,
                100.0 * (per_list.0 / per_code.0 - 1.0)
            );
        }
    }
}

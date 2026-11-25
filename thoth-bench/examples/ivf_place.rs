//! thoth-ng-a9z: what placing a vector in a Segment build costs, split into its list
//! (`Codebook::assign`) and its PQ code (`Codebook::quantize`), per nlist, on the soak's
//! vectors (1024 dims from 16 latent). The Codebook is the engine's: k-means centroids and
//! its PQ (`PQ_SUBQUANTIZERS` subspaces) over `16 × nlist` sample rows. Prints µs per
//! vector on one thread, then on every core at once (each core's own share of the vectors),
//! and what `assign_batch` costs instead of `assign` (thoth-ng-a9z), checking it gives every
//! vector the same list.
//!
//! `cargo run --release -p thoth-bench --example ivf_place -- <N> <nlist,..> [threads,..]`
//! (threads default: 1 and every core)
use std::time::Instant;
use thoth_bench::ann::par;
use thoth_bench::dataset::{splitmix, Dataset};
use thoth_engine::vector::kmeans::{self, kmeans, Rng, Rows};
use thoth_format::{Codebook, FileHeader, Pq};

const DIMS: usize = 1024;
const M: usize = thoth_engine::vector::PQ_SUBQUANTIZERS;

fn main() {
    let a: Vec<String> = std::env::args().collect();
    let n: usize = a[1].parse().unwrap();
    let nlists: Vec<usize> = a[2].split(',').map(|s| s.parse().unwrap()).collect();
    let threads = std::thread::available_parallelism().map_or(8, |n| n.get());
    let runs: Vec<usize> = a.get(3).map_or(vec![1, threads], |l| {
        l.split(',').map(|s| s.parse().unwrap()).collect()
    });
    let data = Dataset::new(42, 16, 1.0, DIMS, 16);
    let v: Vec<f32> = par(n, |i| data.vector(&mut splitmix(i as u64 ^ 0x5EED)))
        .into_iter()
        .flatten()
        .collect();
    let row = |i: usize| &v[i * DIMS..][..DIMS];
    let header = FileHeader {
        tenant_id: 1,
        collection_id: 2,
        origin_shard_id: 0,
        pack_id: 0,
        first_seq: 0,
        block_codec: 0,
    };
    println!("nlist,threads,assign_us,quantize_us,both_us,assign_share,batch_us,speedup");
    for &nlist in &nlists {
        let mut sample = Rows::new(DIMS);
        for j in 0..(16 * nlist).min(n) {
            sample.push(row((splitmix(j as u64 ^ 0x5A) % n as u64) as usize));
        }
        let mut rng = Rng::new(nlist as u64);
        let centroids = kmeans(&sample, nlist, 10, &mut rng, threads);
        let pq = Pq::new(DIMS, M, kmeans::pq(&sample, M, 10, &mut rng, threads)).unwrap();
        let cb = Codebook::new_pq(header, 1, 1, DIMS as u32, centroids, pq).unwrap();
        cb.assign(row(0)); // builds the groups
        for &t in &runs {
            // Each thread places its own run of the vectors, as `place_on` does.
            let run = |f: &(dyn Fn(&[f32]) + Sync)| {
                let t0 = Instant::now();
                par(t, |k| {
                    for i in (k * n / t)..((k + 1) * n / t) {
                        f(row(i));
                    }
                });
                t0.elapsed().as_secs_f64() * 1e6 * t as f64 / n as f64
            };
            let assign = run(&|x| {
                std::hint::black_box(cb.assign(x));
            });
            let quantize = run(&|x| {
                let mut c = Vec::with_capacity(M);
                cb.quantize(x, &mut c);
                std::hint::black_box(c);
            });
            let both = run(&|x| {
                let mut c = Vec::with_capacity(M);
                std::hint::black_box(cb.assign(x));
                cb.quantize(x, &mut c);
                std::hint::black_box(c);
            });
            // `Codebook::assign_batch` over each thread's run, as the build calls it.
            let t0 = Instant::now();
            let lists: Vec<u32> = par(t, |k| {
                let mut out = Vec::new();
                cb.assign_batch(&v[k * n / t * DIMS..(k + 1) * n / t * DIMS], &mut out);
                out
            })
            .into_iter()
            .flatten()
            .collect();
            let batch = t0.elapsed().as_secs_f64() * 1e6 * t as f64 / n as f64;
            assert!((0..n).all(|i| lists[i] == cb.assign(row(i))));
            println!(
                "{nlist},{t},{assign:.1},{quantize:.1},{both:.1},{:.2},{batch:.1},{:.2}",
                assign / (assign + quantize),
                assign / batch
            );
        }
    }
}

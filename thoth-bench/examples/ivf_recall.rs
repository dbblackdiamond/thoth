//! thoth-ng-0n2 measurement: IVF/SQ8 recall@10 and codes scanned per query by (N, nlist,
//! nprobe), in memory, on the soak's vectors (`Dataset::vector`: 1024 dims mapped from
//! `<latent_dims>`, plus noise). Ground truth is the soak's `exact_nearest`, regenerating
//! every vector, and is timed: without `<nlist,..>` only it runs. Scoring is the engine's:
//! `Codebook::nearest_lists`, `assign`, `quantize`, `code_distance`, then rerank of
//! `k × 4` candidates against the raw vectors. Training is Lloyd's k-means like the engine's
//! (seeded from distinct sample rows), its assignment step on all cores, over
//! `<rows_per_list>` (default 32) sample rows per list. Training time and the build's
//! `Codebook::assign` cost per vector on one core are printed per nlist.
//!
//! `cargo run --release -p thoth-bench --example ivf_recall -- <latent_dims> <N> [nlist,..]
//! [rows_per_list]`
use std::collections::BinaryHeap;
use std::time::Instant;
use thoth_bench::dataset::{splitmix, Dataset};
use thoth_bench::soak::exact_nearest;
use thoth_format::{l2_squared, Codebook, FileHeader};

const DIMS: usize = 1024;
const K: usize = 10;
const RERANK: usize = 4;
const QUERIES: usize = 100;

fn par<T: Send>(n: usize, f: impl Fn(usize) -> T + Sync) -> Vec<T> {
    let threads = std::thread::available_parallelism().map_or(8, |n| n.get());
    let chunk = n.div_ceil(threads);
    std::thread::scope(|s| {
        let hs: Vec<_> = (0..threads)
            .map(|t| {
                let f = &f;
                s.spawn(move || {
                    (t * chunk..((t + 1) * chunk).min(n))
                        .map(f)
                        .collect::<Vec<_>>()
                })
            })
            .collect();
        hs.into_iter().flat_map(|h| h.join().unwrap()).collect()
    })
}

fn nearest(centroids: &[f32], v: &[f32]) -> (u32, f32) {
    let mut best = (0, f32::INFINITY);
    for (l, c) in centroids.chunks_exact(DIMS).enumerate() {
        let d = l2_squared(v, c);
        if d < best.1 {
            best = (l as u32, d);
        }
    }
    best
}

fn kmeans(sample: &[f32], nlist: usize, iterations: u32, seed: u64) -> Vec<f32> {
    let n = sample.len() / DIMS;
    let row = |i: usize| &sample[i * DIMS..(i + 1) * DIMS];
    let mut order: Vec<usize> = (0..n).collect();
    let mut x = seed;
    for i in 0..nlist {
        x = splitmix(x);
        order.swap(i, i + (x % (n - i) as u64) as usize);
    }
    let mut c: Vec<f32> = order[..nlist]
        .iter()
        .flat_map(|&i| row(i))
        .copied()
        .collect();
    let mut assign = vec![u32::MAX; n];
    for _ in 0..iterations {
        let (next, mut dist): (Vec<u32>, Vec<f32>) =
            par(n, |i| nearest(&c, row(i))).into_iter().unzip();
        if next == assign {
            break;
        }
        assign = next;
        let mut sums = vec![0f64; nlist * DIMS];
        let mut counts = vec![0u32; nlist];
        for (i, &l) in assign.iter().enumerate() {
            counts[l as usize] += 1;
            for (s, v) in sums[l as usize * DIMS..][..DIMS].iter_mut().zip(row(i)) {
                *s += f64::from(*v);
            }
        }
        for l in 0..nlist {
            if counts[l] > 0 {
                for d in 0..DIMS {
                    c[l * DIMS + d] = (sums[l * DIMS + d] / f64::from(counts[l])) as f32;
                }
            } else {
                // As the engine's: an empty list takes the row farthest from its centroid.
                let far = (0..n).max_by(|a, b| dist[*a].total_cmp(&dist[*b])).unwrap();
                c[l * DIMS..(l + 1) * DIMS].copy_from_slice(row(far));
                dist[far] = 0.0;
            }
        }
    }
    c
}

fn sq8_range(sample: &[f32]) -> (Vec<f32>, Vec<f32>) {
    let n = sample.len() / DIMS;
    let cut = ((n - 1) as f64 * 0.001) as usize;
    (0..DIMS)
        .map(|d| {
            let mut col: Vec<f32> = sample.chunks_exact(DIMS).map(|r| r[d]).collect();
            let lo = *col.select_nth_unstable_by(cut, f32::total_cmp).1;
            let hi = *col.select_nth_unstable_by(n - 1 - cut, f32::total_cmp).1;
            (lo, (hi - lo) / 255.0)
        })
        .unzip()
}

#[derive(PartialEq)]
struct Hit(f32, u32);
impl Eq for Hit {}
impl Ord for Hit {
    fn cmp(&self, o: &Self) -> std::cmp::Ordering {
        self.0.total_cmp(&o.0).then(self.1.cmp(&o.1))
    }
}
impl PartialOrd for Hit {
    fn partial_cmp(&self, o: &Self) -> Option<std::cmp::Ordering> {
        Some(self.cmp(o))
    }
}

fn top(cap: usize, it: impl Iterator<Item = (f32, u32)>) -> Vec<u32> {
    let mut h = BinaryHeap::new();
    for (d, i) in it {
        if h.len() < cap {
            h.push(Hit(d, i));
        } else if d < h.peek().unwrap().0 {
            h.pop();
            h.push(Hit(d, i));
        }
    }
    h.into_sorted_vec().into_iter().map(|h| h.1).collect()
}

fn main() {
    let a: Vec<String> = std::env::args().collect();
    let latent: usize = a[1].parse().unwrap();
    let n: usize = a[2].parse().unwrap();
    let nlists: Vec<usize> = a.get(3).map_or(vec![], |l| {
        l.split(',').map(|s| s.parse().unwrap()).collect()
    });
    // Training rows per list; the engine's `training_sample_vectors` divided by nlist.
    let per_list: usize = a.get(4).map_or(32, |s| s.parse().unwrap());
    let threads = std::thread::available_parallelism().map_or(8, |n| n.get());
    let data = Dataset::new(42, 16, 1.0, DIMS, latent);
    let vector = |i: u64| data.vector(&mut splitmix(i ^ 0x5EED));
    let queries: Vec<Vec<f32>> = (0..QUERIES)
        .map(|q| data.vector(&mut splitmix(q as u64 ^ 0xC0FFEE)))
        .collect();
    let t = Instant::now();
    let truth = exact_nearest(&queries, n as u64, K, |i| Some(vector(i)));
    eprintln!(
        "exact neighbours of {QUERIES} queries over {n} regenerated: {:?}",
        t.elapsed()
    );
    if nlists.is_empty() {
        return;
    }
    let rows: Vec<Vec<f32>> = par(n, |i| vector(i as u64));
    let v: Vec<f32> = rows.into_iter().flatten().collect();
    let row = |i: usize| &v[i * DIMS..(i + 1) * DIMS];
    println!("latent_dims,N,nlist,nprobe,recall10,codes_per_query,frac_scanned");
    for &nlist in &nlists {
        let t = Instant::now();
        let s = (per_list * nlist).min(n);
        let sample: Vec<f32> = (0..s)
            .flat_map(|j| row((splitmix(j as u64 ^ 0x5A) % n as u64) as usize))
            .copied()
            .collect();
        let centroids = kmeans(&sample, nlist, 10, nlist as u64);
        let trained = t.elapsed();
        let (min, step) = sq8_range(&sample);
        let header = FileHeader {
            tenant_id: 1,
            collection_id: 2,
            origin_shard_id: 0,
            pack_id: 0,
            first_seq: 0,
            block_codec: 0,
        };
        let cb = Codebook::new(header, 1, 1, DIMS as u32, centroids, min, step).unwrap();
        let ta = Instant::now();
        let assigned = par(n, |i| cb.assign(row(i)));
        let assign_us = ta.elapsed().as_secs_f64() * 1e6 * threads as f64 / n as f64;
        let mut lists = vec![Vec::new(); nlist];
        for (i, l) in assigned.iter().enumerate() {
            lists[*l as usize].push(i as u32);
        }
        let codes: Vec<u8> = {
            let parts = par(n, |i| {
                let mut c = Vec::with_capacity(DIMS);
                cb.quantize(row(i), &mut c);
                c
            });
            parts.into_iter().flatten().collect()
        };
        let sizes: Vec<usize> = lists.iter().map(Vec::len).collect();
        let (lo, hi) = (sizes.iter().min().unwrap(), sizes.iter().max().unwrap());
        eprintln!(
            "nlist {nlist}: sample {s}, train {trained:?} ({threads} threads), assign \
             {assign_us:.1} us/vector/core, list sizes {lo}..{hi}"
        );
        // Powers of two and the halfway steps between them.
        let steps = (0..).flat_map(|e| [1usize << e, 3 << e >> 1]).skip(1);
        for nprobe in steps.take_while(|&p| p <= nlist && p <= 1024) {
            let r = par(QUERIES, |qi| {
                let q = &queries[qi];
                let probe = cb.nearest_lists(q, nprobe);
                let scanned: usize = probe.iter().map(|&l| lists[l as usize].len()).sum();
                let cand = top(
                    K * RERANK,
                    probe.iter().flat_map(|&l| {
                        lists[l as usize]
                            .iter()
                            .map(|&i| (cb.code_distance(q, &codes[i as usize * DIMS..][..DIMS]), i))
                    }),
                );
                let found = top(
                    K,
                    cand.into_iter()
                        .map(|i| (l2_squared(q, row(i as usize)), i)),
                );
                let hits = found
                    .iter()
                    .filter(|&&i| truth[qi].contains(&u64::from(i)))
                    .count();
                (hits, scanned)
            });
            let hits: usize = r.iter().map(|x| x.0).sum();
            let scanned: usize = r.iter().map(|x| x.1).sum();
            let per_q = scanned as f64 / QUERIES as f64;
            println!(
                "{latent},{n},{nlist},{nprobe},{:.3},{:.0},{:.4}",
                hits as f64 / (K * QUERIES) as f64,
                per_q,
                per_q / n as f64
            );
        }
    }
}

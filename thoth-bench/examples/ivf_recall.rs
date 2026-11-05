//! thoth-ng-0n2 measurement: IVF/SQ8 recall@10 and codes scanned per query by (N, nlist,
//! nprobe), in memory, on the soak's vectors (`Dataset::vector`: 1024 dims mapped from
//! `<latent_dims>`, plus noise). Ground truth is the soak's `exact_nearest`, regenerating
//! every vector, and is timed: without `<nlist,..>` only it runs. Scoring is the engine's:
//! `Codebook::nearest_lists`, `assign`, `quantize`, `code_distance`, then rerank of
//! `k × 4` candidates against the raw vectors. Training is the engine's (`kmeans` over 8-bit
//! sampled rows, `sq8_range`) on `<train_threads>` threads (default all), over
//! `<rows_per_list>` (default 32) sample rows per list.
//!
//! Per nlist it prints the training time and the cost per vector per core (all cores busy) of
//! comparing every centroid (`Coarse::nearest`, what `assign` did before thoth-ng-7oh) and of
//! the build's grouped `Codebook::assign`, and how many vectors grouping puts in another
//! list than the nearest centroid's. Then recall rows for both assignments (`assign` column
//! `flat` or `grouped`), unless `NO_RECALL` is set.
//!
//! `cargo run --release -p thoth-bench --example ivf_recall -- <latent_dims> <N> [nlist,..]
//! [rows_per_list] [train_threads]`
use std::collections::BinaryHeap;
use std::time::Instant;
use thoth_bench::dataset::{splitmix, Dataset};
use thoth_bench::soak::exact_nearest;
use thoth_engine::vector::kmeans::{kmeans, sq8_range, Rng, Rows};
use thoth_format::{l2_squared, Coarse, Codebook, FileHeader};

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
    let train_threads: usize = a.get(5).map_or(threads, |s| s.parse().unwrap());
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
    println!("latent_dims,N,nlist,assign,nprobe,recall10,codes_per_query,frac_scanned");
    for &nlist in &nlists {
        let t = Instant::now();
        let s = (per_list * nlist).min(n);
        let mut sample = Rows::new(DIMS);
        for j in 0..s {
            sample.push(row((splitmix(j as u64 ^ 0x5A) % n as u64) as usize));
        }
        let mut rng = Rng::new(nlist as u64);
        let centroids = kmeans(&sample, nlist, 10, &mut rng, train_threads);
        let trained = t.elapsed();
        let (min, step) = sq8_range(s, DIMS, 0.001, |i, d| sample.value(i, d));
        let header = FileHeader {
            tenant_id: 1,
            collection_id: 2,
            origin_shard_id: 0,
            pack_id: 0,
            first_seq: 0,
            block_codec: 0,
        };
        let us = |t: Instant, m: usize| t.elapsed().as_secs_f64() * 1e6 * threads as f64 / m as f64;
        let t0 = Instant::now();
        let coarse = Coarse::new(centroids.clone(), DIMS);
        coarse.assign(row(0), true);
        let grouping = t0.elapsed();
        let cb = Codebook::new(header, 1, 1, DIMS as u32, centroids, min, step).unwrap();
        cb.assign(row(0));
        let t0 = Instant::now();
        let flat = par(n, |i| coarse.nearest(row(i), 1, true)[0]);
        let flat_us = us(t0, n);
        let t0 = Instant::now();
        let grouped = par(n, |i| cb.assign(row(i)));
        let assign_us = us(t0, n);
        let missed = flat.iter().zip(&grouped).filter(|(a, b)| a != b).count();
        eprintln!(
            "nlist {nlist}: sample {s}, train {trained:?} ({train_threads} threads); assign \
             us/vector/core: flat {flat_us:.1}, grouped {assign_us:.1} (grouping {grouping:?}); \
             grouped != flat on {:.4}% of vectors",
            100.0 * missed as f64 / n as f64
        );
        if std::env::var_os("NO_RECALL").is_some() {
            continue;
        }
        for (name, assigned) in [("flat", flat), ("grouped", grouped)] {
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
            eprintln!("nlist {nlist} {name}: list sizes {lo}..{hi}");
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
                            lists[l as usize].iter().map(|&i| {
                                (cb.code_distance(q, &codes[i as usize * DIMS..][..DIMS]), i)
                            })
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
                    "{latent},{n},{nlist},{name},{nprobe},{:.3},{:.0},{:.4}",
                    hits as f64 / (K * QUERIES) as f64,
                    per_q,
                    per_q / n as f64
                );
            }
        }
    }
}

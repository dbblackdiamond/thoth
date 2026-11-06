//! thoth-ng-25y spike (ADR-0011, B gate): what one Vamana insert costs at 1024 dims.
//!
//! A minimal in-memory Vamana (DiskANN, Subramanya et al. 2019) built by FreshDiskANN's insert:
//! greedy search with beam `L` from a fixed start, RobustPrune of the expanded nodes with α 1.2
//! to out-degree R 64, then a reverse edge to each new neighbour, pruning that neighbour when it
//! overflows R (or `SLACK` × R). Inserts run on `threads` threads (default 12) with a lock per node. Vectors are
//! the soak's (`Dataset::vector`, 16 latent dims, as `ivf_recall.rs`). `f32` uses the engine's
//! `l2_squared`; `sq8` builds and searches on 8-bit codes with an integer L2.
//!
//! Prints one CSV row per build: thread CPU time (`CLOCK_THREAD_CPUTIME_ID`, so time other jobs
//! take from this one is not counted) and distances per insert, averaged over all inserts and
//! over the last tenth (the marginal cost at N), split into search and prune distances. Then
//! recall@10 of 100 fresh queries against `exact_nearest`, by search beam.
//!
//! `RUSTFLAGS="-C target-cpu=native" cargo run --release -p thoth-bench --example vamana --
//! <N> <L> <f32|sq8> [threads]`
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{LazyLock, Mutex};
use std::time::Instant;
use thoth_bench::dataset::{splitmix, Dataset};
use thoth_bench::soak::exact_nearest;
use thoth_format::l2_squared;

const DIMS: usize = 1024;
const R: usize = 64;
const ALPHA: f32 = 1.2;
const K: usize = 10;
const QUERIES: usize = 100;

type Graph = [Mutex<Vec<u32>>];
/// A point and its distance to the one searched or pruned for.
type Hit = (f32, u32);

/// A neighbour is pruned back to R once a reverse edge would take it past `SLACK` × R (env,
/// default 1: on overflow, as in the FreshDiskANN paper; DiskANN's code defaults to 1.3).
static CAP: LazyLock<usize> = LazyLock::new(|| {
    let slack: f64 = std::env::var("SLACK").map_or(1.0, |s| s.parse().unwrap());
    (R as f64 * slack) as usize
});

fn cpu_ns() -> u64 {
    let mut t = libc::timespec {
        tv_sec: 0,
        tv_nsec: 0,
    };
    // SAFETY: `t` is a valid timespec for the call to fill.
    unsafe { libc::clock_gettime(libc::CLOCK_THREAD_CPUTIME_ID, &mut t) };
    t.tv_sec as u64 * 1_000_000_000 + t.tv_nsec as u64
}

/// Greedy search for point `q` from `start` with beam `l`: the beam closest first, the expanded
/// nodes with their distances to `q`, and how many distances it computed.
fn search(
    g: &Graph,
    dist: &impl Fn(u32, u32) -> f32,
    start: u32,
    q: u32,
    l: usize,
    seen: &mut [u32],
    stamp: u32,
) -> (Vec<Hit>, Vec<Hit>, u64) {
    let mut beam = vec![(dist(q, start), start, false)];
    seen[start as usize] = stamp;
    let (mut expanded, mut n) = (Vec::new(), 1);
    while let Some(i) = beam.iter().position(|c| !c.2) {
        beam[i].2 = true;
        expanded.push((beam[i].0, beam[i].1));
        let next = g[beam[i].1 as usize].lock().unwrap().clone();
        for v in next {
            if std::mem::replace(&mut seen[v as usize], stamp) == stamp {
                continue;
            }
            let d = dist(q, v);
            n += 1;
            if beam.len() < l || d < beam[l - 1].0 {
                let at = beam.partition_point(|c| c.0 <= d);
                beam.insert(at, (d, v, false));
                beam.truncate(l);
            }
        }
    }
    (beam.into_iter().map(|c| (c.0, c.1)).collect(), expanded, n)
}

/// RobustPrune: `p`'s out-neighbours among `c` (distances to `p`), and the distances computed.
fn prune(p: u32, mut c: Vec<Hit>, dist: &impl Fn(u32, u32) -> f32) -> (Vec<u32>, u64) {
    c.sort_by(|a, b| a.0.total_cmp(&b.0).then(a.1.cmp(&b.1)));
    c.dedup_by_key(|x| x.1);
    c.retain(|x| x.1 != p);
    let (mut out, mut n) = (Vec::with_capacity(R), 0);
    let mut alive = vec![true; c.len()];
    for i in 0..c.len() {
        if !alive[i] {
            continue;
        }
        out.push(c[i].1);
        if out.len() == R {
            break;
        }
        for k in i + 1..c.len() {
            if alive[k] {
                n += 1;
                // Squared distances: α·d(p*, p') ≤ d(p, p') is α²·d² ≤ d².
                alive[k] = ALPHA * ALPHA * dist(c[i].1, c[k].1) > c[k].0;
            }
        }
    }
    (out, n)
}

/// Inserts `p`: returns the distances of its search, its prune and its neighbours' prunes.
fn insert(
    g: &Graph,
    dist: &impl Fn(u32, u32) -> f32,
    start: u32,
    p: u32,
    l: usize,
    seen: &mut [u32],
    stamp: u32,
) -> (u64, u64, u64) {
    let (_, expanded, ns) = search(g, dist, start, p, l, seen, stamp);
    let (out, np) = prune(p, expanded, dist);
    let mut nr = 0;
    *g[p as usize].lock().unwrap() = out.clone();
    for j in out {
        let mut a = g[j as usize].lock().unwrap();
        if a.len() < *CAP {
            a.push(p);
        } else {
            let c = a.iter().chain([&p]).map(|&v| (dist(j, v), v)).collect();
            let (pruned, n) = prune(j, c, dist);
            nr += n + a.len() as u64 + 1;
            *a = pruned;
        }
    }
    (ns, np, nr)
}

fn main() {
    let a: Vec<String> = std::env::args().collect();
    let n: usize = a[1].parse().unwrap();
    let l: usize = a[2].parse().unwrap();
    let variant = a[3].as_str();
    let threads: usize = a.get(4).map_or(12, |s| s.parse().unwrap());
    let data = Dataset::new(42, 16, 1.0, DIMS, 16);
    // Points 0..n, then the queries (never inserted), seeded as in ivf_recall.rs.
    let mut v = vec![0f32; (n + QUERIES) * DIMS];
    let chunk = (n + QUERIES).div_ceil(16);
    std::thread::scope(|s| {
        for (t, part) in v.chunks_mut(chunk * DIMS).enumerate() {
            let data = &data;
            s.spawn(move || {
                for (k, row) in part.chunks_mut(DIMS).enumerate() {
                    let i = (t * chunk + k) as u64;
                    let seed = if i < n as u64 {
                        i ^ 0x5EED
                    } else {
                        (i - n as u64) ^ 0xC0FFEE
                    };
                    row.copy_from_slice(&data.vector(&mut splitmix(seed)));
                }
            });
        }
    });
    let row = |i: u32| &v[i as usize * DIMS..][..DIMS];
    // One range for every dimension: the soak's dimensions all have unit variance.
    let (lo, hi) = (
        v.iter().fold(f32::MAX, |m, &x| m.min(x)),
        v.iter().fold(f32::MIN, |m, &x| m.max(x)),
    );
    let codes: Vec<u8> = if variant == "sq8" {
        v.iter()
            .map(|&x| ((x - lo) / (hi - lo) * 255.0).round() as u8)
            .collect()
    } else {
        Vec::new()
    };
    let code = |i: u32| &codes[i as usize * DIMS..][..DIMS];
    match variant {
        "f32" => run(n, l, threads, variant, &row, &|a, b| {
            l2_squared(row(a), row(b))
        }),
        "sq8" => run(n, l, threads, variant, &row, &|a, b| {
            let s: u32 = code(a)
                .iter()
                .zip(code(b))
                .map(|(&x, &y)| (i32::from(x) - i32::from(y)).pow(2) as u32)
                .sum();
            s as f32
        }),
        _ => panic!("variant is f32 or sq8"),
    }
}

fn run<'a>(
    n: usize,
    l: usize,
    threads: usize,
    variant: &str,
    row: &(impl Fn(u32) -> &'a [f32] + Sync),
    dist: &(impl Fn(u32, u32) -> f32 + Sync),
) {
    let g: Vec<Mutex<Vec<u32>>> = (0..n).map(|_| Mutex::new(Vec::new())).collect();
    // The start: the point nearest the dataset's mean (the origin) among the first 1,000.
    let start = (0..n.min(1000) as u32)
        .min_by(|&a, &b| {
            let z = |i| row(i).iter().map(|x| x * x).sum::<f32>();
            z(a).total_cmp(&z(b))
        })
        .unwrap();
    let next = AtomicUsize::new(0);
    let wall = Instant::now();
    // Per thread: [cpu ns, search, prune, reverse prune dists, inserts] over all, last tenth.
    let parts: Vec<[[u64; 5]; 2]> = std::thread::scope(|s| {
        let hs: Vec<_> = (0..threads)
            .map(|_| {
                s.spawn(|| {
                    let (mut seen, mut stamp, mut acc) = (vec![0u32; n], 0, [[0u64; 5]; 2]);
                    loop {
                        let p = next.fetch_add(1, Ordering::Relaxed);
                        if p >= n {
                            return acc;
                        }
                        if p as u32 == start {
                            continue;
                        }
                        stamp += 1;
                        let t = cpu_ns();
                        let (ns, np, nr) = insert(&g, dist, start, p as u32, l, &mut seen, stamp);
                        let x = [cpu_ns() - t, ns, np, nr, 1];
                        for (k, a) in acc.iter_mut().enumerate() {
                            if k == 0 || p >= n - n / 10 {
                                a.iter_mut().zip(x).for_each(|(a, x)| *a += x);
                            }
                        }
                    }
                })
            })
            .collect();
        hs.into_iter().map(|h| h.join().unwrap()).collect()
    });
    let wall = wall.elapsed().as_secs_f64();
    let sum = |k: usize, j: usize| parts.iter().map(|p| p[k][j]).sum::<u64>() as f64;
    let per = |k: usize| {
        let c = sum(k, 4);
        format!(
            "{:.3},{:.0},{:.0},{:.0},{:.1}",
            sum(k, 0) / c / 1e6,
            sum(k, 1) / c,
            sum(k, 2) / c,
            sum(k, 3) / c,
            sum(k, 0) / (sum(k, 1) + sum(k, 2) + sum(k, 3))
        )
    };
    let degree = g.iter().map(|a| a.lock().unwrap().len()).sum::<usize>() as f64 / n as f64;
    println!(
        "variant,N,L,cap,threads,build_wall_s,core_ms_per_insert,search_dists,prune_dists,\
         reverse_prune_dists,ns_per_dist,last10_core_ms,last10_search_dists,last10_prune_dists,\
         last10_reverse_prune_dists,last10_ns_per_dist,mean_degree"
    );
    println!(
        "{variant},{n},{l},{},{threads},{wall:.1},{},{},{degree:.1}",
        *CAP,
        per(0),
        per(1)
    );
    let queries: Vec<Vec<f32>> = (0..QUERIES).map(|q| row((n + q) as u32).to_vec()).collect();
    let truth = exact_nearest(&queries, n as u64, K, |i| Some(row(i as u32).to_vec()));
    println!("variant,N,L_build,L_search,recall10,dists_per_query,us_per_query");
    let mut seen = vec![0u32; n + QUERIES];
    let mut stamp = 0;
    for ls in [10, 20, 40, 75, 100, 150, 200] {
        let (mut hits, mut dists) = (0, 0);
        let t = Instant::now();
        for (q, truth) in truth.iter().enumerate() {
            stamp += 1;
            let (beam, _, d) = search(&g, dist, start, (n + q) as u32, ls, &mut seen, stamp);
            dists += d;
            hits += beam
                .iter()
                .take(K)
                .filter(|h| truth.contains(&u64::from(h.1)))
                .count();
        }
        println!(
            "{variant},{n},{l},{ls},{:.3},{:.0},{:.0}",
            hits as f64 / (K * QUERIES) as f64,
            dists as f64 / QUERIES as f64,
            t.elapsed().as_secs_f64() * 1e6 / QUERIES as f64
        );
    }
}

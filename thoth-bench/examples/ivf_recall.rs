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
//! `flat` or `grouped`), unless `NO_RECALL=1`.
//!
//! With `PQ=<m,..>` (thoth-ng-r46, ADR 0012) it instead compares SQ8 codes against PQ codes of
//! each `m` (the engine's `kmeans::pq`, `Pq`, `Lut`), of raw vectors and, for reference only,
//! of residuals to the list centroid: recall@10 at each nprobe of `NPROBE` (default 16,24,32)
//! and rerank factor 4, 8, 12, 16, 32 (`pq,` rows), then reconstruction error, encoding cost, ns
//! per scored code and table cost on stderr. Each `pq,` row also has the codes scored per query
//! and per-search latency p50/p99 in ms (in memory, no I/O: choosing lists and scanning them,
//! then that plus reranking 12 and 16 x k raw vectors), with a search on every core at once,
//! or one at a time with `SERIAL=1` (which skips the SQ8 rows).
//!
//! With `FBIN=<dir>` (thoth-ng-mk3) the vectors are instead the first N rows of
//! `<dir>/base.fbin` and the queries all of `<dir>/queries.fbin` (`thoth_bench::vectors`), with
//! `<dir>/gt-ip-k10-<N/1M>M.ibin` as ground truth when it exists; `<latent_dims>` is ignored.
//! With `F16=1` (thoth-ng-7ze) the vectors are rounded to f16 as a Put stores them before
//! training, encoding and rerank; the ground truth stays the f32 one.
//!
//! `cargo run --release -p thoth-bench --example ivf_recall -- <latent_dims> <N> [nlist,..]
//! [rows_per_list] [train_threads]`
use std::time::Instant;
use thoth_bench::ann::{par, top, TopK};
use thoth_bench::dataset::{splitmix, Dataset};
use thoth_bench::soak::exact_nearest;
use thoth_bench::vectors::{read_ibin, Fbin};
use thoth_engine::vector::kmeans::{self, kmeans, sq8_range, Rng, Rows};
use thoth_format::{
    block_len, l2_squared, pack_block, Coarse, Codebook, FileHeader, InlineVector, Lut, Pq, Term,
    PQ_BLOCK,
};

const DIMS: usize = 1024;
const K: usize = 10;
const RERANK: usize = 4;
const QUERIES: usize = 100;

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
    // A real set instead (thoth-ng-mk3): the first N rows of FBIN/base.fbin, its queries, and
    // its ground truth file if there is one. Unit-norm, so L2 here ranks like its inner product.
    let fbin = std::env::var_os("FBIN").map(std::path::PathBuf::from);
    let base = fbin
        .as_ref()
        .map(|d| Fbin::open(&d.join("base.fbin")).unwrap());
    let queries: Vec<Vec<f32>> = match &fbin {
        Some(d) => {
            let q = Fbin::open(&d.join("queries.fbin")).unwrap();
            (0..q.rows()).map(|i| q.row(i).to_vec()).collect()
        }
        None => (0..QUERIES)
            .map(|q| data.vector(&mut splitmix(q as u64 ^ 0xC0FFEE)))
            .collect(),
    };
    let truth_file = (fbin.as_ref().filter(|_| n.is_multiple_of(1_000_000)))
        .map(|d| d.join(format!("gt-ip-k10-{}M.ibin", n / 1_000_000)));
    let t = Instant::now();
    let truth: Vec<Vec<u64>> = match (&base, truth_file.filter(|f| f.exists())) {
        (_, Some(f)) => (read_ibin(&f).unwrap().into_iter())
            .map(|t| t.into_iter().map(u64::from).collect())
            .collect(),
        (Some(b), None) => {
            exact_nearest(&queries, n as u64, K, |i| Some(b.row(i as usize).to_vec()))
        }
        (None, None) => exact_nearest(&queries, n as u64, K, |i| Some(vector(i))),
    };
    eprintln!(
        "exact neighbours of {} queries over {n}: {:?}",
        queries.len(),
        t.elapsed()
    );
    if nlists.is_empty() {
        return;
    }
    let mut v: Vec<f32> = match &base {
        Some(b) => b.all()[..n * DIMS].to_vec(),
        None => par(n, |i| vector(i as u64)).into_iter().flatten().collect(),
    };
    if std::env::var("F16").is_ok_and(|v| v == "1") {
        // Through the Put's own rounding, so this is what the engine stores and reads back.
        let mut row = Vec::new();
        for r in v.chunks_mut(DIMS) {
            InlineVector::f32(0, r.to_vec()).widen_row_into(0, &mut row);
            r.copy_from_slice(&row);
        }
    }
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
        if std::env::var("NO_RECALL").is_ok_and(|v| v == "1") {
            continue;
        }
        if let Some(ms) = std::env::var_os("PQ") {
            let ms: Vec<usize> = (ms.to_str().unwrap().split(','))
                .map(|s| s.parse().unwrap())
                .collect();
            let run = PqRun {
                n,
                nlist,
                v: &v,
                queries: &queries,
                truth: &truth,
                cb: &cb,
                assigned: &grouped,
                sample: &sample,
                train_threads,
            };
            pq_rows(&run, &ms);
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
                let r = par(queries.len(), |qi| {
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
                let per_q = scanned as f64 / queries.len() as f64;
                println!(
                    "{latent},{n},{nlist},{name},{nprobe},{:.3},{:.0},{:.4}",
                    hits as f64 / (K * queries.len()) as f64,
                    per_q,
                    per_q / n as f64
                );
            }
        }
    }
}

/// One nlist's data for the PQ comparison (thoth-ng-r46).
struct PqRun<'a> {
    n: usize,
    nlist: usize,
    v: &'a [f32],
    queries: &'a [Vec<f32>],
    truth: &'a [Vec<u64>],
    cb: &'a Codebook,
    assigned: &'a [u32],
    sample: &'a Rows,
    train_threads: usize,
}

// 32 is the engine's default `vector.rerank_factor`.
const RERANKS: [usize; 5] = [4, 8, 12, 16, 32];

/// Prints recall@10 per nprobe and rerank factor: `prep(query, list)` prepares a probed
/// list's scoring, `score(prepared, position)` is the distance of the code at that position of
/// the codes laid out list after list, as the engine's lists hold them (contiguous per list).
fn recall<S>(
    r: &PqRun<'_>,
    lists: &[Vec<u32>],
    nprobes: &[usize],
    name: &str,
    prep: impl Fn(usize, u32) -> S + Sync,
    score: impl Fn(&S, u32) -> f32 + Sync,
) {
    let row = |i: usize| &r.v[i * DIMS..(i + 1) * DIMS];
    let starts: Vec<usize> = (lists.iter())
        .scan(0, |s, l| {
            *s += l.len();
            Some(*s - l.len())
        })
        .collect();
    for &nprobe in nprobes {
        // Per query: (hits, scan + rerank time) per rerank factor, codes scored, scan time.
        let one = |qi: usize| {
            let t = Instant::now();
            let q = &r.queries[qi];
            let probe = r.cb.nearest_lists(q, nprobe);
            // A running top-k, as the engine keeps, not every scored code.
            let mut heap = TopK::new(K * RERANKS[4]);
            let mut codes = 0;
            for &l in &probe {
                let s = prep(qi, l);
                let list = &lists[l as usize];
                codes += list.len();
                for (p, &i) in (starts[l as usize]..).zip(list) {
                    let d = score(&s, p as u32);
                    if heap.admits(d) {
                        heap.push(d, i);
                    }
                }
            }
            let cand = heap.into_sorted();
            let scan = t.elapsed();
            let per = RERANKS.map(|rr| {
                let t = Instant::now();
                let found = top(
                    K,
                    cand.iter()
                        .take(K * rr)
                        .map(|&i| (l2_squared(q, row(i as usize)), i)),
                );
                let hits = (found.iter())
                    .filter(|&&i| r.truth[qi].contains(&u64::from(i)))
                    .count();
                (hits, scan + t.elapsed())
            });
            (per, codes, scan)
        };
        let res: Vec<_> = if serial() {
            (0..r.queries.len()).map(one).collect()
        } else {
            par(r.queries.len(), one)
        };
        let mut cells: Vec<String> = (0..RERANKS.len())
            .map(|j| {
                let hits: usize = res.iter().map(|h| h.0[j].0).sum();
                format!("{:.3}", hits as f64 / (K * r.queries.len()) as f64)
            })
            .collect();
        let codes = res.iter().map(|h| h.1).sum::<usize>() / res.len();
        cells.push(codes.to_string());
        let ms = |mut d: Vec<std::time::Duration>| {
            d.sort_unstable();
            let at = |p: f64| d[((d.len() as f64 * p).ceil() as usize).max(1) - 1];
            [0.5, 0.99].map(|p| format!("{:.2}", at(p).as_secs_f64() * 1e3))
        };
        cells.extend(ms(res.iter().map(|h| h.2).collect()));
        for j in [2, 3] {
            cells.extend(ms(res.iter().map(|h| h.0[j].1).collect()));
        }
        println!("pq,{},{},{name},{nprobe},{}", r.n, r.nlist, cells.join(","));
    }
}

/// `SERIAL=1`: time queries one at a time (an idle machine) instead of on every core at once.
fn serial() -> bool {
    std::env::var("SERIAL").is_ok_and(|v| v == "1")
}

/// Recall@10 at each nprobe (`NPROBE`, default 16,24,32) and rerank factor (4, 8, 16) for SQ8
/// and for PQ of each `m`, on raw vectors and on residuals to the list centroid; then the
/// single-thread cost of scoring one code, of a query's table, and of encoding one vector.
fn pq_rows(r: &PqRun<'_>, ms: &[usize]) {
    let (n, nlist, cb) = (r.n, r.nlist, r.cb);
    let row = |i: usize| &r.v[i * DIMS..(i + 1) * DIMS];
    let nprobes: Vec<usize> = std::env::var("NPROBE")
        .unwrap_or("16,24,32".into())
        .split(',')
        .map(|s| s.parse().unwrap())
        .collect();
    let mut lists = vec![Vec::new(); nlist];
    for (i, l) in r.assigned.iter().enumerate() {
        lists[*l as usize].push(i as u32);
    }
    // Code arrays are laid out list after list: position p holds row `order[p]`'s code.
    let order: Vec<u32> = lists.iter().flatten().copied().collect();
    println!(
        "pq,N,nlist,codes,nprobe,recall10_rerank4,rerank8,rerank12,rerank16,rerank32,codes_per_query,\
         scan_p50_ms,scan_p99_ms,rerank12_p50_ms,rerank12_p99_ms,rerank16_p50_ms,rerank16_p99_ms"
    );
    let scored = 100_000.min(n);
    // SQ8 is the recall ceiling, not a 100M candidate: skipped when timing serially (~0.4 s a query).
    if !serial() {
        let sq8: Vec<u8> = par(n, |p| {
            let mut c = Vec::with_capacity(DIMS);
            cb.quantize(row(order[p] as usize), &mut c);
            c
        })
        .into_iter()
        .flatten()
        .collect();
        recall(
            r,
            &lists,
            &nprobes,
            "sq8",
            |qi, _| &r.queries[qi],
            |q, i| cb.code_distance(q, &sq8[i as usize * DIMS..][..DIMS]),
        );
        // Single-thread scoring cost per code, over the first 100k vectors.
        let t = Instant::now();
        let mut sink = 0f32;
        for i in 0..scored {
            sink += cb.code_distance(&r.queries[0], &sq8[i * DIMS..][..DIMS]);
        }
        eprintln!(
            "sq8: {:.1} ns per code ({sink})",
            t.elapsed().as_nanos() as f64 / scored as f64
        );
    }
    // Residuals of the sample to their list's centroid, for the residual rows (reference only:
    // the engine trains and encodes raw vectors, ADR 0012).
    let mut residuals = Rows::new(DIMS);
    let mut x = vec![0f32; DIMS];
    for i in 0..r.sample.len() {
        r.sample.row(i, &mut x);
        let c = cb.centroid(cb.assign(&x));
        x.iter_mut().zip(c).for_each(|(x, c)| *x -= c);
        residuals.push(&x);
    }
    for &m in ms {
        for residual in [false, true] {
            let t = Instant::now();
            let mut rng = Rng::new(m as u64);
            let sample = if residual { &residuals } else { r.sample };
            let c = kmeans::pq(sample, m, 10, &mut rng, r.train_threads);
            let pq = Pq::new(DIMS, m, c).unwrap();
            let cl = pq.code_len();
            let trained = t.elapsed();
            let t = Instant::now();
            let codes: Vec<u8> = par(n, |p| {
                let i = order[p] as usize;
                let mut c = Vec::with_capacity(m);
                if residual {
                    let x: Vec<f32> = (row(i).iter().zip(cb.centroid(r.assigned[i])))
                        .map(|(x, c)| x - c)
                        .collect();
                    pq.encode(&x, &mut c);
                } else {
                    pq.encode(row(i), &mut c);
                }
                c
            })
            .into_iter()
            .flatten()
            .collect();
            let threads = std::thread::available_parallelism().map_or(8, |n| n.get());
            let encode_us = t.elapsed().as_secs_f64() * 1e6 * threads as f64 / n as f64;
            // Mean squared reconstruction error over the first 10k codes.
            let mse: f64 = (0..10_000.min(n))
                .map(|p| {
                    let i = order[p] as usize;
                    let mut back = pq.decode(&codes[p * cl..][..cl]);
                    if residual {
                        let c = cb.centroid(r.assigned[i]);
                        back.iter_mut().zip(c).for_each(|(b, c)| *b += c);
                    }
                    f64::from(l2_squared(row(i), &back))
                })
                .sum::<f64>()
                / 10_000.min(n) as f64;
            eprintln!("m {m} residual {residual}: reconstruction mse {mse:.2}");
            let name = format!("pq{m}{}", if residual { "-residual" } else { "" });
            let tables: Vec<_> = (r.queries.iter())
                .map(|q| Lut::new(&pq.table(q, Term::L2)))
                .collect();
            let code = |p: u32| &codes[p as usize * cl..][..cl];
            if residual {
                let prep = |qi: usize, l: u32| {
                    let x: Vec<f32> = (r.queries[qi].iter().zip(cb.centroid(l)))
                        .map(|(q, c)| q - c)
                        .collect();
                    Lut::new(&pq.table(&x, Term::L2))
                };
                recall(r, &lists, &nprobes, &name, prep, |t, i| t.sum(code(i)));
            } else {
                let prep = |qi: usize, _| &tables[qi];
                recall(r, &lists, &nprobes, &name, prep, |t, i| t.sum(code(i)));
            }
            let t = Instant::now();
            let mut sink = 0f32;
            for i in 0..scored * 10 {
                let i = i % n;
                sink += tables[0].sum(&codes[i * cl..][..cl]);
            }
            let ns = t.elapsed().as_nanos() as f64 / (scored * 10) as f64;
            // The same codes in blocks of 32, as the engine's lists hold them (o1qu.4).
            let fast = (scored * 10).min(n);
            let mut blocks = Vec::new();
            for b in codes[..fast * cl].chunks(PQ_BLOCK * cl) {
                pack_block(m, b, &mut blocks);
            }
            let mut out = Vec::with_capacity(fast);
            let t = Instant::now();
            for _ in 0..10 {
                out.clear();
                tables[0].scan(&blocks, fast, &mut out);
                sink += out[fast - 1];
            }
            let block_ns = t.elapsed().as_nanos() as f64 / (fast * 10) as f64;
            // A list's worth (4,096 codes) in cache, scored again and again: the kernel's own
            // cost, where the line above may be the memory's bandwidth.
            let hot = 4_096.min(fast) / PQ_BLOCK;
            let t = Instant::now();
            for _ in 0..1_000 {
                out.clear();
                tables[0].scan(&blocks[..hot * block_len(m)], hot * PQ_BLOCK, &mut out);
                sink += out[0];
            }
            let hot_ns = t.elapsed().as_nanos() as f64 / (hot * PQ_BLOCK * 1_000) as f64;
            let t = Instant::now();
            for q in r.queries {
                sink += Lut::new(&pq.table(q, Term::L2)).sum(&codes[..cl]);
            }
            let table_us = t.elapsed().as_secs_f64() * 1e6 / r.queries.len() as f64;
            let t = Instant::now();
            let mut c = Vec::new();
            for i in 0..2_000.min(n) {
                c.clear();
                pq.encode(row(i), &mut c);
            }
            let one_us = t.elapsed().as_secs_f64() * 1e6 / 2_000.min(n) as f64;
            eprintln!(
                "{name}: train {trained:?}; encode {encode_us:.1} us/vector/core all cores, \
                 {one_us:.1} us on one; {ns:.1} ns per code, {block_ns:.2} in blocks, {hot_ns:.2} in cached blocks; table {table_us:.0} us ({sink})"
            );
        }
    }
}

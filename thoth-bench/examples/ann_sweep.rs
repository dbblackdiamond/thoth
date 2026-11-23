//! thoth-ng-1yy: recall@10 and latency of the engine's ANN against nprobe and rerank factor, on
//! a data dir a soak on real vectors left (`real:`, one Shard), and where recall is lost.
//!
//! One pass over documents `0..DOCS` gets each from the Shard (live or deleted, as the soak's
//! model knew it) and, for the live ones, takes `base.fbin` row `doc` (the soak's truth vector,
//! f32) and assigns the stored (f16) vector to a list of the installed Codebook, as a build
//! does. It yields the exact top 10 of the first `QUERIES` rows of `queries.fbin` over the live
//! documents by squared L2 (the soak's `recall_at_10` truth), over every row too (checked
//! against `gt-ip-k10-<DOCS/1M>M.ibin` when it exists), list sizes, and per nprobe the share of
//! true neighbours in the probed lists (the probe's recall ceiling). Then, per `SETTINGS`
//! (`nprobe:rerank_factor,..`), an index opened with those values searches every query one at a
//! time, after one warm-up pass at `WARM`: recall@10 over all queries and the soak's first 100,
//! recall counting a hit within `TIE` (relative) of the 10th true distance, and latency.
//!
//! thoth-ng-t06: each setting also runs per `FILTERS` (percent of documents, `0` = the plain
//! search above) the same queries through a `Searcher` with a filter on the soak's `cohort`
//! (`doc / 100`): 100 evenly spaced ranges of cohorts, so the matches spread over the corpus.
//! Its truth is the exact top 10 over the live documents the filter matches; the row reports
//! their share of the live documents and the filtered probe's start width the engine derives
//! from `nprobe` and that share.
//!
//! thoth-ng-1nh: `FILTER_KIND=one` makes each filter ONE Range over the first cohorts (the same
//! count, contiguous documents) instead of 100; `FILTER_ONLY=1` runs the filtered rows with no
//! vector clause (the filter's evaluation and the first 10 live matches; the pass skips the
//! truth, so recall is meaningless).
//! A `filter` line per filter gives its matches' spread over the lists.
//!
//! `cargo run --release -p thoth-bench --example ann_sweep -- <data dir> <engine.yaml> <fbin dir>`
use std::collections::HashMap;
use std::ops::Bound::Included;
use std::path::Path;
use std::sync::atomic::{AtomicU64, Ordering::Relaxed};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};
use thoth_bench::ann::TopK;
use thoth_bench::soak::recall;
use thoth_bench::vectors::{read_ibin, Fbin};
use thoth_engine::clock::SystemClock;
use thoth_engine::config::EngineConfig;
use thoth_engine::fs::RealFs;
use thoth_engine::log::{Engine, ShardIdentity};
use thoth_engine::search::{Filter, IndexDefinition, Number, Query, Searcher, VectorQuery};
use thoth_engine::vector::{VectorDefinition, VectorIndex};
use thoth_format::{l2_squared, Metric};

const K: usize = 10;
/// The soak's vector field and its recall queries.
const VECTOR_FIELD: u16 = 4;
const SOAK_QUERIES: usize = 100;
/// The soak's filter field, `doc / BATCH_DOCS` (its default `batch_docs`).
const COHORT: u16 = 2;
const BATCH_DOCS: usize = 100;
/// Cohort ranges per filter.
const RANGES: usize = 100;

/// A sweep run: docs found per query, latencies in ms, mean lists probed, hits on no live doc.
type Run = (Vec<Vec<u64>>, Vec<f64>, f64, u64);

fn env<T: std::str::FromStr>(k: &str, d: T) -> T {
    std::env::var(k).map_or(d, |v| v.parse().ok().expect(k))
}

fn settings(s: &str) -> Vec<(u32, u32)> {
    (s.split(',').filter(|s| !s.is_empty()))
        .map(|p| {
            let (a, b) = p.split_once(':').expect("nprobe:rerank");
            (a.parse().unwrap(), b.parse().unwrap())
        })
        .collect()
}

fn main() -> Result<(), String> {
    let a: Vec<String> = std::env::args().collect();
    let (dir, fbin) = (Path::new(&a[1]), Path::new(&a[3]));
    let yaml = std::fs::read_to_string(&a[2]).map_err(|e| e.to_string())?;
    let mut cfg = EngineConfig::from_yaml(&yaml).map_err(|e| e.to_string())?;
    // Nothing rewrites Packs under the timings.
    cfg.compaction.interval = Duration::ZERO;
    let docs: usize = env("DOCS", 10_000_000);
    let nq: usize = env("QUERIES", 1000);
    let tie: f32 = env("TIE", 1e-3);
    let filters: Vec<f64> = (env::<String>("FILTERS", "0".into()).split(','))
        .map(|p| p.parse().expect("FILTERS"))
        .collect();
    // A filter takes the first `w` cohorts of each `stride`; 0 = none.
    let stride = docs / BATCH_DOCS / RANGES;
    let widths: Vec<usize> = (filters.iter())
        .map(|&p| (stride as f64 * p / 100.0).round() as usize)
        .collect();
    for (p, w) in filters.iter().zip(&widths) {
        assert!(*p == 0.0 || *w >= 1, "{p}% is under one cohort per range");
    }
    let one = env::<String>("FILTER_KIND", "ranges".into()) == "one";
    let filter_only = env("FILTER_ONLY", 0u8) == 1;
    let matches = |w: usize, doc: usize| match one {
        _ if w == 0 => true,
        true => doc / BATCH_DOCS < RANGES * w,
        false => doc / BATCH_DOCS % stride < w,
    };
    let base = Fbin::open(&fbin.join("base.fbin")).map_err(|e| e.to_string())?;
    let qf = Fbin::open(&fbin.join("queries.fbin")).map_err(|e| e.to_string())?;
    let dims = base.dims();
    let queries: Vec<&[f32]> = (0..nq.min(qf.rows())).map(|i| qf.row(i)).collect();
    let nq = queries.len();

    let e = Engine::open(&dir.join("directories"), cfg.clone()).map_err(|e| e.to_string())?;
    let id = ShardIdentity {
        tenant_id: 1,
        collection_id: 1,
        shard_id: 1,
    };
    let shard = (e.open_shard(
        Arc::new(RealFs),
        &dir.join("shard-1"),
        id,
        Arc::new(SystemClock),
    ))
    .map_err(|e| e.to_string())?;
    let def = VectorDefinition::new(VECTOR_FIELD, dims as u32, Metric::L2);
    let open = |nprobe: u32, rerank: u32| {
        let mut c = cfg.clone();
        (c.vector.nprobe, c.vector.rerank_factor) = (nprobe, rerank);
        // The sweep measures the width it names: `max_nprobe` does not cap it.
        c.vector.max_nprobe = thoth_format::limits::MAX_IVF_LISTS as u32;
        VectorIndex::open(&shard, def, &c).map_err(|e| e.to_string())
    };
    let searcher = Searcher::new(&shard, vec![IndexDefinition::filter(COHORT)], &cfg)
        .map_err(|e| e.to_string())?;
    let cb = open(cfg.vector.nprobe, cfg.vector.rerank_factor)?
        .codebook()
        .map_err(|e| e.to_string())?
        .ok_or("no Codebook installed")?;
    eprintln!("codebook v{} with {} lists", cb.version(), cb.nlist());

    // The pass: per thread, heaps per query (live, all) and its share of the rest.
    let t = Instant::now();
    let next = AtomicU64::new(0);
    let threads = std::thread::available_parallelism().map_or(8, |n| n.get());
    let list_of: Vec<AtomicU64> = (0..docs).map(|_| AtomicU64::new(u64::MAX)).collect();
    let seq_doc = Mutex::new(HashMap::<u64, u32>::with_capacity(docs));
    let stats = Mutex::new((0usize, f32::MAX, 0f32, 0f32)); // live, min/max norm, max |f16 - f32|
    const CHUNK: usize = 32;
    type Heaps = (Vec<TopK>, Vec<TopK>, Vec<Vec<TopK>>);
    let parts: Vec<Heaps> = std::thread::scope(|s| {
        let w: Vec<_> = (0..threads)
            .map(|_| {
                s.spawn(|| {
                    let mut live: Vec<TopK> = (0..nq).map(|_| TopK::new(K)).collect();
                    let mut all: Vec<TopK> = (0..nq).map(|_| TopK::new(K)).collect();
                    let mut filt: Vec<Vec<TopK>> = (widths.iter())
                        .map(|_| (0..nq).map(|_| TopK::new(K)).collect())
                        .collect();
                    let mut seqs = Vec::new();
                    let mut st = (0usize, f32::MAX, 0f32, 0f32);
                    loop {
                        let from = next.fetch_add(CHUNK as u64, Relaxed) as usize;
                        if from >= docs {
                            break;
                        }
                        let chunk: Vec<(usize, bool)> = (from..(from + CHUNK).min(docs))
                            .map(|doc| {
                                let pk = format!("doc-{doc:010}").into_bytes();
                                let r = shard.get(&pk).expect("get");
                                let Some(r) = r else { return (doc, false) };
                                let mut v = Vec::new();
                                r.vectors[0].widen_row_into(0, &mut v);
                                list_of[doc].store(u64::from(cb.assign(&v)), Relaxed);
                                seqs.push((r.doc_key.put_seq, doc as u32));
                                let row = base.row(doc);
                                let n = row.iter().map(|x| x * x).sum::<f32>().sqrt();
                                st.0 += 1;
                                st.1 = st.1.min(n);
                                st.2 = st.2.max(n);
                                let diff = (row.iter().zip(v)).map(|(a, b)| (a - b).abs());
                                st.3 = diff.fold(st.3, f32::max);
                                (doc, true)
                            })
                            .collect();
                        // A filter-only run needs no truth.
                        for (qi, q) in queries.iter().enumerate().filter(|_| !filter_only) {
                            for &(doc, is_live) in &chunk {
                                let d = l2_squared(q, base.row(doc));
                                if all[qi].admits(d) {
                                    all[qi].push(d, doc as u32);
                                }
                                if is_live && live[qi].admits(d) {
                                    live[qi].push(d, doc as u32);
                                }
                                for (f, &w) in widths.iter().enumerate() {
                                    if is_live && matches(w, doc) && filt[f][qi].admits(d) {
                                        filt[f][qi].push(d, doc as u32);
                                    }
                                }
                            }
                        }
                    }
                    seq_doc.lock().unwrap().extend(seqs);
                    let mut g = stats.lock().unwrap();
                    *g = (g.0 + st.0, g.1.min(st.1), g.2.max(st.2), g.3.max(st.3));
                    (live, all, filt)
                })
            })
            .collect();
        w.into_iter().map(|w| w.join().unwrap()).collect()
    });
    let mut parts_filt: Vec<Vec<Vec<TopK>>> = widths.iter().map(|_| Vec::new()).collect();
    let (mut parts_live, mut parts_all) = (Vec::new(), Vec::new());
    for (live, all, filt) in parts {
        parts_live.push(live);
        parts_all.push(all);
        for (f, h) in filt.into_iter().enumerate() {
            parts_filt[f].push(h);
        }
    }
    let merge = |parts: Vec<Vec<TopK>>| -> Vec<Vec<u64>> {
        let mut per: Vec<TopK> = (0..nq).map(|_| TopK::new(K)).collect();
        for p in parts {
            for (qi, h) in p.into_iter().enumerate() {
                for doc in h.into_sorted() {
                    let d = l2_squared(queries[qi], base.row(doc as usize));
                    if per[qi].admits(d) {
                        per[qi].push(d, doc);
                    }
                }
            }
        }
        (per.into_iter())
            .map(|h| h.into_sorted().into_iter().map(u64::from).collect())
            .collect()
    };
    let truth = merge(parts_live);
    let truth_all = merge(parts_all);
    let truth_filt: Vec<Vec<Vec<u64>>> = parts_filt.into_iter().map(merge).collect();
    let seq_doc = seq_doc.into_inner().unwrap();
    let (live, nmin, nmax, f16) = stats.into_inner().unwrap();
    let qn: Vec<f32> = (queries.iter())
        .map(|q| q.iter().map(|x| x * x).sum::<f32>().sqrt())
        .collect();
    eprintln!("pass over {docs} docs in {:?}", t.elapsed());
    println!(
        "docs,{docs},live,{live},doc_norm,{nmin:.4},{nmax:.4},query_norm,{:.4},{:.4},max_f16_err,{f16:.5}",
        qn.iter().copied().fold(f32::MAX, f32::min),
        qn.iter().copied().fold(0f32, f32::max)
    );
    // The 10th true distance per filter and query, for near-tie hits.
    let d10: Vec<Vec<f32>> = (truth_filt.iter())
        .map(|truth| {
            (truth.iter().zip(&queries))
                .map(|(t, q)| {
                    t.last()
                        .map_or(0.0, |&d| l2_squared(q, base.row(d as usize)))
                })
                .collect()
        })
        .collect();
    let gt = fbin.join(format!("gt-ip-k10-{}M.ibin", docs / 1_000_000));
    if docs.is_multiple_of(1_000_000) && gt.exists() {
        let gt: Vec<Vec<u64>> = (read_ibin(&gt).map_err(|e| e.to_string())?.into_iter())
            .take(nq)
            .map(|r| r.into_iter().map(u64::from).collect())
            .collect();
        println!(
            "truth_all_vs_gt_ip,{:.4},truth_live_vs_gt_ip,{:.4}",
            recall(&truth_all, &gt),
            recall(&truth, &gt)
        );
    }

    // List balance over the live documents, and the probe's ceiling per nprobe.
    let lists: Vec<u32> = (list_of.iter().map(|l| l.load(Relaxed)))
        .filter(|&l| l != u64::MAX)
        .map(|l| l as u32)
        .collect();
    let mut sizes = vec![0u64; cb.nlist() as usize];
    lists.iter().for_each(|&l| sizes[l as usize] += 1);
    let mut sorted = sizes.clone();
    sorted.sort_unstable();
    let top1 = sorted.len().div_ceil(100);
    let total: u64 = sorted.iter().sum();
    println!(
        "lists,{},min,{},median,{},p99,{},max,{},max_over_median,{:.2},top1pct_share,{:.4},empty,{}",
        sorted.len(),
        sorted[0],
        sorted[sorted.len() / 2],
        sorted[sorted.len() * 99 / 100],
        sorted[sorted.len() - 1],
        sorted[sorted.len() - 1] as f64 / sorted[sorted.len() / 2].max(1) as f64,
        sorted[sorted.len() - top1..].iter().sum::<u64>() as f64 / total as f64,
        sorted.iter().filter(|&&s| s == 0).count()
    );
    println!("probe,nprobe,coverage_all,coverage_soak100,live_codes_per_query");
    for nprobe in [16, 32, 48, 64, 96, 128, 192, 256, 384, 512, 1024] {
        let (mut hit, mut hit100, mut codes) = (0usize, 0usize, 0u64);
        for (qi, q) in queries.iter().enumerate() {
            let p = cb.nearest_lists(q, nprobe);
            codes += p.iter().map(|&l| sizes[l as usize]).sum::<u64>();
            let n = (truth[qi].iter())
                .filter(|&&d| p.contains(&(list_of[d as usize].load(Relaxed) as u32)))
                .count();
            hit += n;
            if qi < SOAK_QUERIES {
                hit100 += n;
            }
        }
        println!(
            "probe,{nprobe},{:.4},{:.4},{}",
            hit as f64 / (K * nq) as f64,
            hit100 as f64 / (K * nq.min(SOAK_QUERIES)) as f64,
            codes / nq as u64
        );
    }

    // Each filter's share of the live documents.
    let selectivity: Vec<f64> = (widths.iter())
        .map(|&w| {
            let n = (list_of.iter().enumerate())
                .filter(|(doc, l)| l.load(Relaxed) != u64::MAX && matches(w, *doc))
                .count();
            n as f64 / live as f64
        })
        .collect();
    println!("filter,filter_pct,matches,lists_holding,max_list,top1pct_lists_share");
    for (p, &w) in filters.iter().zip(&widths).filter(|(_, &w)| w > 0) {
        let mut per = vec![0u64; cb.nlist() as usize];
        (list_of.iter().enumerate())
            .filter(|(doc, l)| l.load(Relaxed) != u64::MAX && matches(w, *doc))
            .for_each(|(_, l)| per[l.load(Relaxed) as usize] += 1);
        per.sort_unstable();
        let n: u64 = per.iter().sum();
        println!(
            "filter,{p},{n},{},{},{:.4}",
            per.iter().filter(|&&c| c > 0).count(),
            per[per.len() - 1],
            per[per.len() - top1..].iter().sum::<u64>() as f64 / n.max(1) as f64
        );
    }
    let filter_of = |w: usize| match one {
        true => Filter::Range {
            field_id: COHORT,
            lower: Included(Number::Int(0)),
            upper: Included(Number::Int((RANGES * w - 1) as i64)),
        },
        false => Filter::Or(
            (0..RANGES)
                .map(|i| Filter::Range {
                    field_id: COHORT,
                    lower: Included(Number::Int((i * stride) as i64)),
                    upper: Included(Number::Int((i * stride + w - 1) as i64)),
                })
                .collect(),
        ),
    };

    // The sweep: every query, one at a time.
    let run = |nprobe: u32, rerank: u32, w: usize| -> Result<Run, String> {
        let idx = open(nprobe, rerank)?;
        let (mut found, mut ms, mut probed, mut phantom) = (Vec::new(), Vec::new(), 0f64, 0u64);
        for q in &queries {
            let view = shard.search_view();
            let t = Instant::now();
            let keys: Vec<u64> = if w == 0 {
                let h = idx.search(&view, q, K).map_err(|e| e.to_string())?;
                ms.push(t.elapsed().as_secs_f64() * 1e3);
                if h.exact_segments > 0 {
                    return Err(format!("{} Segments searched exactly", h.exact_segments));
                }
                probed += f64::from(h.probed_lists);
                h.hits.iter().map(|(k, _)| k.put_seq).collect()
            } else {
                let query = Query {
                    vector: (!filter_only).then(|| VectorQuery {
                        index: idx.clone(),
                        vector: q.to_vec(),
                        nprobe: None,
                    }),
                    filter: Some(filter_of(w)),
                    top_k: K,
                    ..Query::default()
                };
                let r = searcher.search(&view, &query).map_err(|e| e.to_string())?;
                ms.push(t.elapsed().as_secs_f64() * 1e3);
                r.hits.iter().map(|h| h.doc_key.put_seq).collect()
            };
            found.push(
                (keys.iter())
                    .filter_map(|k| {
                        let d = seq_doc.get(k).map(|&d| u64::from(d));
                        phantom += u64::from(d.is_none());
                        d
                    })
                    .collect(),
            );
        }
        Ok((found, ms, probed / nq as f64, phantom))
    };
    for (nprobe, rerank) in settings(&std::env::var("WARM").unwrap_or("256:64".into())) {
        for &w in &widths {
            let t = Instant::now();
            run(nprobe, rerank, w)?;
            eprintln!("warm-up {nprobe}:{rerank} width {w} in {:?}", t.elapsed());
        }
    }
    println!(
        "sweep,nprobe,rerank,filter_pct,selectivity,recall_all,recall_soak100,recall_near_tie_all,\
         p50_ms,p95_ms,p99_ms,max_ms,mean_ms,probed_lists,phantoms"
    );
    let default = "32:16,64:16,96:16,128:16,192:16,256:16,64:32,96:32,128:32,192:32,256:32,\
                   64:64,128:64,256:64";
    for (nprobe, rerank) in settings(&std::env::var("SETTINGS").unwrap_or(default.into())) {
        for (fi, &w) in widths.iter().enumerate() {
            let (found, mut ms, mut probed, phantom) = run(nprobe, rerank, w)?;
            let (truth, sel) = (&truth_filt[fi], selectivity[fi]);
            if w > 0 {
                // The engine's `filtered_nprobe` (vector/search.rs), its start width; the probe
                // doubles from there only while fewer than 10 hits come back.
                let factor = 1.0 + (0.1 / sel).log10() / 2.0;
                probed = (f64::from(nprobe) * factor.max(1.0)).floor();
                probed = probed.min(cb.nlist().into());
            }
            let near: usize = (found.iter().enumerate())
                .map(|(qi, f)| {
                    let hits = f.iter().take(K).filter(|&&d| {
                        truth[qi].contains(&d)
                            || l2_squared(queries[qi], base.row(d as usize))
                                <= d10[fi][qi] * (1.0 + tie)
                    });
                    hits.count()
                })
                .sum();
            let mean = ms.iter().sum::<f64>() / ms.len() as f64;
            ms.sort_unstable_by(f64::total_cmp);
            let at = |p: f64| ms[((ms.len() as f64 * p).ceil() as usize).max(1) - 1];
            println!(
                "sweep,{nprobe},{rerank},{},{sel:.5},{:.4},{:.4},{:.4},{:.1},{:.1},{:.1},{:.1},\
                 {mean:.1},{probed:.0},{phantom}",
                filters[fi],
                recall(&found, truth),
                recall(
                    &found[..nq.min(SOAK_QUERIES)],
                    &truth[..nq.min(SOAK_QUERIES)]
                ),
                near as f64 / (K * nq) as f64,
                at(0.5),
                at(0.95),
                at(0.99),
                ms[ms.len() - 1]
            );
        }
    }
    Ok(())
}

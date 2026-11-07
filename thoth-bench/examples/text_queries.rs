//! BM25 over MS MARCO v2 passages (thoth-ng-f4u): per-query latency serial and at
//! concurrency 8, the WAND block counters, and quality where qrels exist, for MS MARCO dev,
//! TREC DL 2021 and 2022, and soak-style synthetic queries over one text Index definition:
//! `cargo run --release -p thoth-bench --example text_queries -- <engine.yaml> <prep-dir>
//! <msmarco-v2-dir> <data-dir> <docs>`.
//!
//! `<prep-dir>` holds `judged.tsv` and `prefix.tsv` (`pid\tpassage`) from
//! `scripts/msmarco-v2-prep.py`. The corpus is every judged passage plus prefix passages up to
//! `<docs>` in all, judged ones spread evenly among them. A `<data-dir>` an earlier run
//! ingested the same corpus into is reopened instead. Prints `RESULT` lines, one per query set
//! and run, then `DONE`; writes per-query rows to `<data-dir>/queries-<set>-<run>.tsv`.
use std::collections::{HashMap, HashSet};
use std::io::{BufRead, BufReader, Write};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};
use thoth_bench::dataset::splitmix;
use thoth_engine::clock::SystemClock;
use thoth_engine::config::EngineConfig;
use thoth_engine::derived::{DerivedWorker, Deriver};
use thoth_engine::fs::RealFs;
use thoth_engine::log::{Engine, Shard, ShardIdentity};
use thoth_engine::search::metric_names::{TEXT_BLOCKS, TEXT_BLOCKS_DECODED, TEXT_DOCS_SCORED};
use thoth_engine::search::{
    AnalyzerConfig, FieldBoost, IndexDefinition, Query, Searcher, TextQuery, ENGLISH_STOP_WORDS,
};
use thoth_engine::telemetry::Telemetry;
use thoth_format::{encode_payload, PayloadEncoding, Put, RecordBody};

const BODY: u16 = 1;
const BATCH: usize = 1000;
/// The soak's `search_top_k`.
const LATENCY_K: usize = 10;
const QUALITY_K: usize = 1000;
/// The soak's vocabulary size, and the prefix passages its term ranking counts.
const SYNTH_VOCAB: usize = 50_000;
const SYNTH_COUNT_DOCS: usize = 1_000_000;
const SYNTH_QUERIES: usize = 2000;
const CONCURRENCY: usize = 8;

fn read_tsv(path: &Path) -> Vec<(String, String)> {
    let f = std::fs::File::open(path).unwrap_or_else(|e| panic!("{}: {e}", path.display()));
    BufReader::new(f)
        .lines()
        .map(|l| {
            let l = l.unwrap();
            let (a, b) = l.split_once('\t').unwrap_or((&l, ""));
            (a.trim().to_owned(), b.trim().to_owned())
        })
        .collect()
}

/// Judged passage `k` of `judged` goes before the `i`-th corpus position with `k * docs <= i *
/// judged`: evenly spread, all of them in. Returns whether position `i` takes the next judged.
fn takes_judged(i: usize, k: usize, judged: usize, prefix_left: bool, docs: usize) -> bool {
    k < judged && (!prefix_left || k * docs <= i * judged)
}

/// The corpus in ingest order, `(pid, passage)`, read once.
fn corpus(prep: &Path, docs: usize) -> Vec<(String, String)> {
    let judged = read_tsv(&prep.join("judged.tsv"));
    assert!(
        judged.len() <= docs,
        "{} judged > {docs} docs",
        judged.len()
    );
    let f = std::fs::File::open(prep.join("prefix.tsv")).unwrap();
    let mut prefix = BufReader::new(f).lines().take(docs - judged.len());
    let (mut out, mut k) = (Vec::with_capacity(docs), 0);
    let mut next = prefix.next();
    for i in 0..docs {
        if takes_judged(i, k, judged.len(), next.is_some(), docs) {
            out.push(judged[k].clone());
            k += 1;
        } else {
            let l = next
                .take()
                .expect("prefix.tsv holds enough passages")
                .unwrap();
            let (pid, text) = l.split_once('\t').unwrap();
            out.push((pid.to_owned(), text.to_owned()));
            next = prefix.next();
        }
    }
    assert_eq!((out.len(), k), (docs, judged.len()));
    out
}

/// Surface words of the first [`SYNTH_COUNT_DOCS`] prefix passages, stop words dropped, by
/// occurrences: the same ranking at every corpus size.
fn term_ranking(prep: &Path) -> Vec<String> {
    let f = std::fs::File::open(prep.join("prefix.tsv")).unwrap();
    let stop: HashSet<&str> = ENGLISH_STOP_WORDS.into_iter().collect();
    let mut counts: HashMap<String, u64> = HashMap::new();
    for l in BufReader::new(f).lines().take(SYNTH_COUNT_DOCS) {
        let l = l.unwrap();
        let text = l.split_once('\t').map_or("", |(_, t)| t);
        for w in text.split(|c: char| !c.is_alphanumeric()) {
            let w = w.to_lowercase();
            if !w.is_empty() && !stop.contains(w.as_str()) {
                *counts.entry(w).or_default() += 1;
            }
        }
    }
    let mut ranked: Vec<(String, u64)> = counts.into_iter().collect();
    ranked.sort_by(|a, b| b.1.cmp(&a.1).then_with(|| a.0.cmp(&b.0)));
    ranked.truncate(SYNTH_VOCAB);
    ranked.into_iter().map(|(w, _)| w).collect()
}

/// The soak's text query generator (`Soak::search`, `Dataset::word`) over `vocab`: 1-3 words
/// by Zipf(1.0) rank.
fn synthetic(vocab: &[String], n: usize) -> Vec<(String, String)> {
    let mut sum = 0.0;
    let mut cdf: Vec<f64> = (1..=vocab.len())
        .map(|r| {
            sum += 1.0 / r as f64;
            sum
        })
        .collect();
    cdf.iter_mut().for_each(|c| *c /= sum);
    let word = |x: &mut u64| {
        *x = splitmix(*x);
        let u = (*x >> 11) as f64 / (1u64 << 53) as f64;
        vocab[cdf.partition_point(|&c| c < u).min(vocab.len() - 1)].clone()
    };
    let mut x = 42u64;
    (0..n)
        .map(|i| {
            x = splitmix(x);
            let words: Vec<String> = (0..1 + x % 3).map(|_| word(&mut x)).collect();
            (format!("s{i}"), words.join(" "))
        })
        .collect()
}

/// `(qid, text)`.
type Queries = Vec<(String, String)>;
/// `qid -> pid -> grade`.
type Qrels = HashMap<String, HashMap<String, u32>>;

fn qrels(path: &Path) -> Qrels {
    let mut q = Qrels::new();
    let f = std::fs::File::open(path).unwrap_or_else(|e| panic!("{}: {e}", path.display()));
    for l in BufReader::new(f).lines() {
        let l = l.unwrap();
        let p: Vec<&str> = l.split_whitespace().collect();
        if p.len() >= 4 {
            q.entry(p[0].into())
                .or_default()
                .insert(p[2].into(), p[3].parse().unwrap());
        }
    }
    q
}

/// MRR@10 and recall at 100 and 1000 count grades >= `min_rel`; nDCG@10 is trec_eval's (linear
/// gains, the ideal from every judged grade).
fn quality(ranked: &[&str], judged: &HashMap<String, u32>, min_rel: u32) -> [f64; 4] {
    let grade = |pid: &str| judged.get(pid).copied().unwrap_or(0);
    let rr = ranked
        .iter()
        .take(10)
        .position(|p| grade(p) >= min_rel)
        .map_or(0.0, |r| 1.0 / (r + 1) as f64);
    let dcg = |gains: &mut dyn Iterator<Item = u32>| -> f64 {
        gains
            .take(10)
            .enumerate()
            .map(|(r, g)| f64::from(g) / (r as f64 + 2.0).log2())
            .sum()
    };
    let mut ideal: Vec<u32> = judged.values().copied().collect();
    ideal.sort_unstable_by(|a, b| b.cmp(a));
    let idcg = dcg(&mut ideal.into_iter());
    let ndcg = dcg(&mut ranked.iter().map(|p| grade(p))) / idcg;
    let relevant = judged.values().filter(|&&g| g >= min_rel).count().max(1) as f64;
    let recall = |k: usize| {
        ranked
            .iter()
            .take(k)
            .filter(|p| grade(p) >= min_rel)
            .count() as f64
            / relevant
    };
    [rr, ndcg, recall(100), recall(1000)]
}

struct Rig {
    shard: Shard,
    searcher: Searcher,
    /// Each Batch's first Seq: document `b * BATCH + i` is Put Seq `first + 1 + i`.
    firsts: Vec<u64>,
    pids: Vec<String>,
}

impl Rig {
    fn pid(&self, put_seq: u64) -> &str {
        let b = self.firsts.partition_point(|&f| f < put_seq) - 1;
        &self.pids[b * BATCH + (put_seq - self.firsts[b] - 1) as usize]
    }
}

/// One query's latency, counters and ranked pids.
struct Measured {
    seconds: f64,
    /// Blocks held, decoded, documents scored.
    counters: [u64; 3],
    ranked: Vec<String>,
}

fn measure(rig: &Rig, tel: &Telemetry, text: &str, k: usize) -> Measured {
    let q = Query {
        text: Some(TextQuery {
            text: text.into(),
            fields: vec![FieldBoost {
                field_id: BODY,
                boost: 1.0,
            }],
        }),
        top_k: k,
        ..Query::default()
    };
    let counters = || {
        let s = tel.snapshot();
        [TEXT_BLOCKS, TEXT_BLOCKS_DECODED, TEXT_DOCS_SCORED].map(|n| s.counter(n, &[]).unwrap_or(0))
    };
    let before = counters();
    let started = Instant::now();
    let results = tel
        .in_scope(|| rig.searcher.search(&rig.shard.search_view(), &q))
        .unwrap_or_else(|e| panic!("{text:?}: {e}"));
    let seconds = started.elapsed().as_secs_f64();
    let after = counters();
    Measured {
        seconds,
        counters: std::array::from_fn(|i| after[i] - before[i]),
        ranked: results
            .hits
            .iter()
            .map(|h| rig.pid(h.doc_key.put_seq).to_owned())
            .collect(),
    }
}

/// Runs every query once over `threads` threads, in input order per thread.
fn run(rig: &Rig, queries: &[(String, String)], k: usize, threads: usize) -> Vec<Measured> {
    let next = AtomicUsize::new(0);
    let out: Mutex<Vec<Option<Measured>>> = Mutex::new((0..queries.len()).map(|_| None).collect());
    std::thread::scope(|s| {
        for _ in 0..threads {
            s.spawn(|| {
                let tel = Telemetry::new();
                loop {
                    let i = next.fetch_add(1, Ordering::Relaxed);
                    let Some((_, text)) = queries.get(i) else {
                        return;
                    };
                    let m = measure(rig, &tel, text, k);
                    out.lock().unwrap()[i] = Some(m);
                }
            });
        }
    });
    out.into_inner()
        .unwrap()
        .into_iter()
        .map(Option::unwrap)
        .collect()
}

fn quantile(mut v: Vec<f64>, q: f64) -> f64 {
    v.sort_by(f64::total_cmp);
    v[((v.len() as f64 * q).ceil() as usize).clamp(1, v.len()) - 1]
}

fn mean(v: &[f64]) -> f64 {
    v.iter().sum::<f64>() / v.len() as f64
}

fn report(
    data: &Path,
    docs: usize,
    segments: usize,
    set: &str,
    label: &str,
    queries: &[(String, String)],
    ms: &[Measured],
) {
    let lat: Vec<f64> = ms.iter().map(|m| m.seconds * 1e3).collect();
    let col = |i: usize| ms.iter().map(|m| m.counters[i] as f64).collect::<Vec<_>>();
    let (blocks, decoded, scored) = (col(0), col(1), col(2));
    let frac: Vec<f64> = ms
        .iter()
        .map(|m| m.counters[1] as f64 / m.counters[0].max(1) as f64)
        .collect();
    let hits: Vec<f64> = ms.iter().map(|m| m.ranked.len() as f64).collect();
    println!(
        "RESULT docs={docs} segments={segments} set={set} run={label} queries={} p50_ms={:.2} p95_ms={:.2} \
         p99_ms={:.2} max_ms={:.2} mean_ms={:.2} blocks_mean={:.0} blocks_p99={:.0} \
         decoded_mean={:.0} decoded_p99={:.0} decoded_frac_all={:.3} decoded_frac_mean={:.3} \
         decoded_frac_p99={:.3} scored_mean={:.0} scored_p99={:.0} hits_mean={:.1}",
        ms.len(),
        quantile(lat.clone(), 0.5),
        quantile(lat.clone(), 0.95),
        quantile(lat.clone(), 0.99),
        quantile(lat.clone(), 1.0),
        mean(&lat),
        mean(&blocks),
        quantile(blocks.clone(), 0.99),
        mean(&decoded),
        quantile(decoded.clone(), 0.99),
        decoded.iter().sum::<f64>() / blocks.iter().sum::<f64>().max(1.0),
        mean(&frac),
        quantile(frac, 0.99),
        mean(&scored),
        quantile(scored, 0.99),
        mean(&hits),
    );
    let path = data.join(format!("queries-{set}-{label}.tsv"));
    let mut f = std::io::BufWriter::new(std::fs::File::create(path).unwrap());
    writeln!(f, "qid\tms\tblocks\tdecoded\tscored\thits\ttext").unwrap();
    for ((qid, text), m) in queries.iter().zip(ms) {
        let [b, d, s] = m.counters;
        let ms = m.seconds * 1e3;
        let hits = m.ranked.len();
        writeln!(f, "{qid}\t{ms:.3}\t{b}\t{d}\t{s}\t{hits}\t{text}").unwrap();
    }
}

fn open(config: &EngineConfig, data: &Path) -> (Shard, Searcher, DerivedWorker) {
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
    let defs = vec![IndexDefinition::text(BODY, AnalyzerConfig::default())];
    let searcher = Searcher::new(&shard, defs, config).unwrap();
    let deriver = Deriver::new(
        &shard,
        shard.index_build_pool(),
        searcher.builders(),
        config.clone(),
    )
    .unwrap();
    let worker = DerivedWorker::start(deriver, config);
    (shard, searcher, worker)
}

fn ingest(shard: &Shard, corpus: &[(String, String)]) -> Vec<u64> {
    let rt = tokio::runtime::Builder::new_current_thread()
        .build()
        .unwrap();
    let started = Instant::now();
    let mut firsts = Vec::new();
    for (b, batch) in corpus.chunks(BATCH).enumerate() {
        let records = batch
            .iter()
            .map(|(pid, text)| {
                RecordBody::Put(Put {
                    pk: pid.clone().into_bytes(),
                    vectors: vec![],
                    payload_encoding: PayloadEncoding::Cbor,
                    payload: encode_payload(&[(BODY, ciborium::Value::Text(text.clone()))]),
                })
            })
            .collect();
        let ack = rt
            .block_on(shard.append_batch(format!("b{b}").into_bytes(), records))
            .unwrap();
        firsts.push(ack.first_seq);
        if b % 1000 == 999 {
            eprintln!("ingested {} in {:?}", (b + 1) * BATCH, started.elapsed());
        }
    }
    eprintln!("ingested {} in {:?}", corpus.len(), started.elapsed());
    firsts
}

/// Waits until the indexes cover every committed Seq and the Segment list has not changed for
/// a while: merges done, as the soak's settle plus quiescence. Returns the Segment count, which
/// ingest timing decides (thoth-ng-4pf): compare runs on one data dir, or of equal counts.
fn settle(shard: &Shard) -> usize {
    let committed = shard.committed_seq();
    let started = Instant::now();
    let (mut last, mut since) = (Vec::new(), Instant::now());
    loop {
        let pin = shard.pin();
        let m = pin.manifest();
        let ids: Vec<u64> = m.segments.iter().map(|s| s.segment_id).collect();
        if ids != last {
            (last, since) = (ids, Instant::now());
        }
        let covered =
            m.segment_coverage() >= committed && m.derived_checkpoints.visibility_seq >= committed;
        if covered && since.elapsed() > Duration::from_secs(30) {
            eprintln!(
                "settled in {:?}: {} Segments",
                started.elapsed(),
                last.len()
            );
            return last.len();
        }
        std::thread::sleep(Duration::from_millis(100));
    }
}

fn main() {
    let args: Vec<String> = std::env::args().skip(1).collect();
    let [config, prep, msmarco, data, docs] = &args[..] else {
        panic!("usage: text_queries <engine.yaml> <prep-dir> <msmarco-v2-dir> <data-dir> <docs>");
    };
    let config = EngineConfig::from_yaml(&std::fs::read_to_string(config).unwrap()).unwrap();
    let (prep, msmarco, data) = (Path::new(prep), Path::new(msmarco), PathBuf::from(data));
    let docs: usize = docs.parse().unwrap();
    let started = Instant::now();
    let corpus = corpus(prep, docs);
    eprintln!("corpus of {docs} read in {:?}", started.elapsed());
    let marker = data.join("batches.txt");
    let reopen = marker.exists();
    let (shard, searcher, _worker) = open(&config, &data);
    let firsts = if reopen {
        let lines = std::fs::read_to_string(&marker).unwrap();
        let mut lines = lines.lines();
        assert_eq!(
            lines.next(),
            Some(docs.to_string().as_str()),
            "another corpus"
        );
        lines.map(|l| l.parse().unwrap()).collect()
    } else {
        let firsts = ingest(&shard, &corpus);
        let body: Vec<String> = std::iter::once(docs)
            .map(|d| d.to_string())
            .chain(firsts.iter().map(u64::to_string))
            .collect();
        std::fs::write(&marker, body.join("\n")).unwrap();
        firsts
    };
    let segments = settle(&shard);
    let rig = Rig {
        shard,
        searcher,
        firsts,
        pids: corpus.into_iter().map(|(pid, _)| pid).collect(),
    };
    let synth = synthetic(&term_ranking(prep), SYNTH_QUERIES);
    // (set, queries, qrels, grade counted relevant): TREC DL passage counts grade 2 and up.
    let sets: [(&str, Queries, Option<Qrels>, u32); 4] = [
        (
            "dev",
            read_tsv(&msmarco.join("passv2_dev_queries.tsv")),
            Some(qrels(&msmarco.join("passv2_dev_qrels.tsv"))),
            1,
        ),
        (
            "dl21",
            read_tsv(&msmarco.join("2021_queries.tsv")),
            Some(qrels(&msmarco.join("2021.qrels.pass.final.txt"))),
            2,
        ),
        (
            "dl22",
            read_tsv(&msmarco.join("2022_queries.tsv")),
            Some(qrels(&msmarco.join("2022.qrels.pass.withDupes.txt"))),
            2,
        ),
        ("synth", synth, None, 1),
    ];
    for (set, queries, qrels, min_rel) in &sets {
        // Warm the page cache and the lexicon cache with the set, as a soak's steady state is.
        run(&rig, queries, LATENCY_K, CONCURRENCY);
        let serial = run(&rig, queries, LATENCY_K, 1);
        report(&data, docs, segments, set, "serial-k10", queries, &serial);
        let conc = run(&rig, queries, LATENCY_K, CONCURRENCY);
        report(&data, docs, segments, set, "c8-k10", queries, &conc);
        let Some(qrels) = qrels else { continue };
        let judged: Vec<(String, String)> = queries
            .iter()
            .filter(|(qid, _)| qrels.contains_key(qid))
            .cloned()
            .collect();
        let deep = run(&rig, &judged, QUALITY_K, 1);
        report(&data, docs, segments, set, "serial-k1000", &judged, &deep);
        let per: Vec<[f64; 4]> = judged
            .iter()
            .zip(&deep)
            .map(|((qid, _), m)| {
                let ranked: Vec<&str> = m.ranked.iter().map(String::as_str).collect();
                quality(&ranked, &qrels[qid], *min_rel)
            })
            .collect();
        let avg = |i: usize| mean(&per.iter().map(|p| p[i]).collect::<Vec<_>>());
        println!(
            "RESULT docs={docs} segments={segments} set={set} run=quality queries={} min_rel={min_rel} \
             mrr10={:.4} ndcg10={:.4} recall100={:.4} recall1000={:.4}",
            per.len(),
            avg(0),
            avg(1),
            avg(2),
            avg(3)
        );
    }
    println!("DONE in {:?}", started.elapsed());
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn judged_passages_spread_evenly_and_all_go_in() {
        for (docs, judged) in [(10, 3), (10, 10), (7, 0), (1000, 400)] {
            let (mut k, mut at) = (0, Vec::new());
            for i in 0..docs {
                // Prefix passages are plenty: docs - judged of them.
                let prefix_left = i - k < docs - judged;
                if takes_judged(i, k, judged, prefix_left, docs) {
                    at.push(i);
                    k += 1;
                }
            }
            assert_eq!(k, judged, "{docs} {judged}");
            assert!(at
                .windows(2)
                .all(|w| w[1] - w[0] <= docs.div_ceil(judged.max(1)) + 1));
        }
    }

    #[test]
    fn quality_metrics_on_a_small_ranking() {
        let judged: HashMap<String, u32> = [("a", 3), ("b", 1), ("c", 2)]
            .into_iter()
            .map(|(p, g)| (p.into(), g))
            .collect();
        let [rr, ndcg, r100, r1000] = quality(&["x", "c", "b"], &judged, 2);
        assert_eq!(rr, 0.5);
        assert_eq!((r100, r1000), (0.5, 0.5));
        let want = (2.0 / 3f64.log2() + 1.0 / 2.0) / (3.0 + 2.0 / 3f64.log2() + 1.0 / 2.0);
        assert!((ndcg - want).abs() < 1e-12);
    }
}

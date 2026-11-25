//! First stages of thoth-ng-nre.10's relevance-vs-corpus-size measurement: BM25, single-vector
//! mxbai (IVF) and their hybrid (RRF) over nested corpora of MS MARCO v2 passages:
//! `cargo run --release -p thoth-bench --example relevance -- <engine.yaml> <corpus-dir>
//! <msmarco-v2-dir> <mxbai-dir> <data-dir> <out-dir> <sizes>`.
//!
//! `<corpus-dir>` is `scripts/nre10-corpus.py`'s: `corpus.tsv` (`pid\ttext`) and `corpus.f16`
//! (`[n, 1024]` mxbai rows) in corpus order, whose first N passages are the corpus of size N,
//! and `corpus.json` (its `max`). `<sizes>` is ascending, e.g. `250000,1000000,4000000,max`.
//! One Shard of one text Index definition and one 1024-dim vector definition takes the corpus
//! size by size (nested, so each size ingests only the passages past the previous one); at
//! each size, once every derived build is published and the Codebook installed and of the
//! scheduled list count, every judged query of MS MARCO v2 dev, TREC DL 2021 and 2022 runs as
//! text (its text), vector (its `<mxbai-dir>/queries_*.f16` row) and hybrid (both), top 1000.
//! Writes TREC runs `<out-dir>/runs/{bm25,vector,hybrid}.<N>.<set>.trec` and prints a `PARAMS`
//! line (the engine's per-request vector parameters, from `<engine.yaml>`) and `QUALITY` lines
//! per size. `<data-dir>` must not hold a Shard (`shard-1/`): reopening a prefix is not
//! supported.
//!
//! thoth-ng-iji2: with `SWEEP=<nprobe:rerank_factor>,..` it instead reopens the Shard a full run
//! left in `<data-dir>` (`<sizes>` then names the one size it holds, its last), maps the corpus'
//! pids to their Puts through the PK directory, and runs only the vector arm once per setting,
//! with an index opened with those values: runs `vector-np<nprobe>-rf<rerank>.<N>.<set>.trec`.
//! `TOP_K` (default 1000) and `THREADS` (default every core; 1 times one query at a time) set
//! either mode's searches; each `QUALITY` line has the queries' p50/p99 ms.
use std::fs::File;
use std::io::{BufRead, BufReader, Read, Write};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};
use thoth_bench::quality::{mean_quality, qrels, quality, read_tsv, Qrels};
use thoth_engine::clock::SystemClock;
use thoth_engine::config::EngineConfig;
use thoth_engine::derived::{DerivedWorker, Deriver, SegmentIndexBuilder};
use thoth_engine::fs::RealFs;
use thoth_engine::log::{Engine, Shard, ShardIdentity};
use thoth_engine::search::{
    AnalyzerConfig, FieldBoost, IndexDefinition, Query, Searcher, TextQuery, VectorQuery,
};
use thoth_engine::vector::{VectorDefinition, VectorIndex};

use thoth_format::{encode_payload, InlineVector, Metric, PayloadEncoding, Put, RecordBody};

const BODY: u16 = 1;
const VECTOR: u16 = 2;
const DIMS: usize = 1024;
/// mxbai's vectors are unit length, so every metric ranks alike; L2 is the one thoth's IVF was
/// tuned and measured with (plain k-means cells, nprobe/rerank of thoth-ng-1yy).
const METRIC: Metric = Metric::L2;
const BATCH: usize = 1000;

/// Hits per query: `TOP_K` if set (thoth-ng-iji2's latency rows at 10 and 100), else 1000.
fn top_k() -> usize {
    env_usize("TOP_K").unwrap_or(1000)
}

/// Threads searching at once: `THREADS` if set (1: one query at a time), else every core.
fn threads() -> usize {
    env_usize("THREADS")
        .unwrap_or_else(|| std::thread::available_parallelism().map_or(8, |n| n.get()))
}

fn env_usize(name: &str) -> Option<usize> {
    let v = std::env::var(name).ok()?;
    Some(v.parse().unwrap_or_else(|e| panic!("{name}={v}: {e}")))
}
/// The Segment list unchanged this long: merges done, as `text_queries`' settle.
const QUIET: Duration = Duration::from_secs(30);
const ARMS: [&str; 3] = ["bm25", "vector", "hybrid"];

/// One judged query set: `(qid, text)`, its mxbai rows, qrels and the grade counted relevant.
struct Set {
    name: &'static str,
    queries: Vec<(String, String)>,
    vectors: Vec<Vec<f32>>,
    qrels: Qrels,
    min_rel: u32,
}

fn f16_rows(path: &Path, n: usize) -> Vec<Vec<f32>> {
    let mut bytes = Vec::new();
    File::open(path)
        .unwrap_or_else(|e| panic!("{}: {e}", path.display()))
        .read_to_end(&mut bytes)
        .unwrap();
    assert_eq!(bytes.len(), n * DIMS * 2, "{}", path.display());
    (bytes.as_chunks::<{ DIMS * 2 }>().0.iter())
        .map(|row| f16s(row))
        .collect()
}

/// The judged queries of each set, text and mxbai row from `<mxbai-dir>/queries_<name>.*`.
fn sets(msmarco: &Path, mxbai: &Path) -> Vec<Set> {
    [
        ("dev", "dev", "passv2_dev_qrels.tsv", 1),
        ("dl21", "2021", "2021.qrels.pass.final.txt", 2),
        ("dl22", "2022", "2022.qrels.pass.withDupes.txt", 2),
    ]
    .into_iter()
    .map(|(name, mx, qrels_file, min_rel)| {
        let rows = read_tsv(&mxbai.join(format!("queries_{mx}.tsv")));
        let vectors = f16_rows(&mxbai.join(format!("queries_{mx}.f16")), rows.len());
        let qrels = qrels(&msmarco.join(qrels_file));
        let (queries, vectors) = rows
            .into_iter()
            .zip(vectors)
            .filter(|((qid, _), _)| qrels.contains_key(qid))
            .unzip();
        Set {
            name,
            queries,
            vectors,
            qrels,
            min_rel,
        }
    })
    .collect()
}

/// `corpus.tsv` and `corpus.f16` read in step.
struct Corpus {
    tsv: std::io::Lines<BufReader<File>>,
    f16: BufReader<File>,
}

impl Corpus {
    fn next(&mut self) -> (String, String, Vec<f32>) {
        let line = self.tsv.next().expect("corpus.tsv ends early").unwrap();
        let (pid, text) = line.split_once('\t').expect("pid\\ttext");
        let mut row = [0u8; DIMS * 2];
        self.f16
            .read_exact(&mut row)
            .expect("corpus.f16 ends early");
        (pid.to_owned(), text.to_owned(), f16s(&row))
    }
}

/// Little-endian f16 values as f32.
fn f16s(bytes: &[u8]) -> Vec<f32> {
    let (pairs, _) = bytes.as_chunks::<2>();
    pairs
        .iter()
        .map(|&b| half::f16::from_le_bytes(b).to_f32())
        .collect()
}

struct Rig {
    shard: Shard,
    searcher: Searcher,
    index: VectorIndex,
    _worker: DerivedWorker,
    /// Each Batch's first Seq and its first document's corpus position: that document is Put
    /// Seq `first + 1`.
    starts: Vec<(u64, usize)>,
    pids: Vec<String>,
}

impl Rig {
    fn open(config: &EngineConfig, data: &Path) -> Self {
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
        let def = VectorDefinition::new(VECTOR, DIMS as u32, METRIC);
        let index = VectorIndex::open(&shard, def, config).unwrap();
        let mut builders = searcher.builders();
        builders.push(Arc::new(index.clone()) as Arc<dyn SegmentIndexBuilder>);
        let deriver =
            Deriver::new(&shard, shard.index_build_pool(), builders, config.clone()).unwrap();
        Rig {
            _worker: DerivedWorker::start(deriver, config),
            shard,
            searcher,
            index,
            starts: Vec::new(),
            pids: Vec::new(),
        }
    }

    fn pid(&self, put_seq: u64) -> &str {
        let (first, start) = self.starts[self.starts.partition_point(|&(f, _)| f < put_seq) - 1];
        &self.pids[start + (put_seq - first - 1) as usize]
    }

    /// Appends corpus passages until the Shard holds `size`.
    fn ingest(&mut self, corpus: &mut Corpus, size: usize) {
        let rt = tokio::runtime::Builder::new_current_thread()
            .build()
            .unwrap();
        let started = Instant::now();
        while self.pids.len() < size {
            let start = self.pids.len();
            let records = (start..size.min(start + BATCH))
                .map(|_| {
                    let (pid, text, v) = corpus.next();
                    let pk = pid.clone().into_bytes();
                    self.pids.push(pid);
                    RecordBody::Put(Put {
                        pk,
                        vectors: vec![InlineVector::f32(VECTOR, v)],
                        payload_encoding: PayloadEncoding::Cbor,
                        payload: encode_payload(&[(BODY, ciborium::Value::Text(text))]),
                    })
                })
                .collect();
            let ack = rt
                .block_on(
                    self.shard
                        .append_batch(format!("b{start}").into_bytes(), records),
                )
                .unwrap();
            self.starts.push((ack.first_seq, start));
            if self.starts.len().is_multiple_of(1000) {
                eprintln!("ingested {} in {:?}", self.pids.len(), started.elapsed());
            }
        }
        eprintln!("ingested {size} in {:?}", started.elapsed());
    }

    /// The first `size` pids of `corpus.tsv` and their Puts' Seqs, from a Shard `ingest` filled.
    fn reopen(&mut self, tsv: &Path, size: usize) {
        let started = Instant::now();
        let lines = BufReader::new(File::open(tsv).unwrap()).lines();
        let pids: Vec<String> = (lines.take(size).map(|l| {
            let l = l.unwrap();
            l.split_once('\t').expect("pid\\ttext").0.to_owned()
        }))
        .collect();
        assert_eq!(pids.len(), size, "corpus.tsv ends early");
        let mut seqs = vec![0u64; size];
        let threads = std::thread::available_parallelism().map_or(8, |n| n.get());
        let chunk = size.div_ceil(threads);
        std::thread::scope(|s| {
            for (p, q) in pids.chunks(chunk).zip(seqs.chunks_mut(chunk)) {
                s.spawn(|| {
                    for (pid, seq) in p.iter().zip(q) {
                        let r = self.shard.get(pid.as_bytes()).unwrap();
                        *seq = r
                            .unwrap_or_else(|| panic!("{pid}: not in the Shard"))
                            .doc_key
                            .put_seq;
                    }
                });
            }
        });
        assert!(
            seqs.windows(2).all(|w| w[0] < w[1]),
            "Put Seqs out of corpus order"
        );
        for (i, &seq) in seqs.iter().enumerate() {
            if i == 0 || seq != seqs[i - 1] + 1 {
                self.starts.push((seq - 1, i));
            }
        }
        self.pids = pids;
        eprintln!("mapped {size} pids in {:?}", started.elapsed());
    }

    /// Waits until the indexes and visibility cover every committed Seq, a Codebook of the
    /// scheduled list count is installed (if the Shard holds a training sample) and every
    /// Segment's lists are of it, as the soak's settle (thoth-ng-k5z2), and the Segment list
    /// has not changed for [`QUIET`]. Returns the Segment count and the Codebook's list count.
    fn settle(&self, config: &EngineConfig) -> (usize, u32) {
        let committed = self.shard.committed_seq();
        let trains = self.pids.len() as u64 >= u64::from(config.vector.training_sample_vectors);
        let def = self.index.definition().definition_id;
        let started = Instant::now();
        let (mut last, mut since) = (Vec::new(), Instant::now());
        loop {
            let pin = self.shard.pin();
            let m = pin.manifest();
            let ids: Vec<u64> = m.segments.iter().map(|s| s.segment_id).collect();
            if ids != last {
                (last, since) = (ids, Instant::now());
            }
            let codebook = self.index.codebook().unwrap();
            let suffix = codebook
                .as_ref()
                .map(|cb| thoth_engine::manifest::ivf_lists_suffix(cb.version()));
            let stale = m.segments.iter().any(|s| {
                suffix.as_ref().is_some_and(|suffix| {
                    !s.indexes.iter().any(|i| {
                        i.definition_id == def && i.files.iter().any(|f| f.ends_with(suffix))
                    })
                })
            });
            if m.segment_coverage() >= committed
                && m.derived_checkpoints.visibility_seq >= committed
                && !stale
                && (codebook.is_some() || !trains)
                && !self.index.retrain_due().unwrap()
                && since.elapsed() > QUIET
            {
                let lists = codebook.map_or(0, |cb| cb.nlist());
                eprintln!(
                    "settled in {:?}: {} Segments, {lists} lists",
                    started.elapsed(),
                    last.len()
                );
                return (last.len(), lists);
            }
            std::thread::sleep(Duration::from_millis(100));
        }
    }

    /// `(pid, score)` best first, of one query of `arm`.
    fn search(&self, arm: &str, text: &str, vector: &[f32]) -> Vec<(String, f64)> {
        let mut q = Query {
            top_k: top_k(),
            ..Query::default()
        };
        if arm != "vector" {
            q.text = Some(TextQuery {
                text: text.into(),
                fields: vec![FieldBoost {
                    field_id: BODY,
                    boost: 1.0,
                }],
            });
        }
        if arm != "bm25" {
            q.vector = Some(VectorQuery {
                index: self.index.clone(),
                vector: vector.to_vec(),
                nprobe: None,
            });
        }
        let results = self
            .searcher
            .search(&self.shard.search_view(), &q)
            .unwrap_or_else(|e| panic!("{arm} {text:?}: {e}"));
        let hits = results.hits.iter();
        hits.map(|h| (self.pid(h.doc_key.put_seq).to_owned(), h.score))
            .collect()
    }

    /// Every query of `set` as `arm` on [`threads`], in query order, and each one's ms.
    fn run(&self, arm: &str, set: &Set) -> (Vec<Vec<(String, f64)>>, Vec<f64>) {
        let next = AtomicUsize::new(0);
        let out = Mutex::new(vec![(Vec::new(), 0.0); set.queries.len()]);
        std::thread::scope(|s| {
            for _ in 0..threads() {
                s.spawn(|| loop {
                    let i = next.fetch_add(1, Ordering::Relaxed);
                    let Some((_, text)) = set.queries.get(i) else {
                        return;
                    };
                    let t = Instant::now();
                    let hits = self.search(arm, text, &set.vectors[i]);
                    out.lock().unwrap()[i] = (hits, t.elapsed().as_secs_f64() * 1e3);
                });
            }
        });
        out.into_inner().unwrap().into_iter().unzip()
    }
}

/// `qid Q0 pid rank score tag`, rank from 1.
fn write_run(path: &Path, tag: &str, set: &Set, runs: &[Vec<(String, f64)>]) {
    let mut f = std::io::BufWriter::new(File::create(path).unwrap());
    for ((qid, _), hits) in set.queries.iter().zip(runs) {
        for (r, (pid, score)) in hits.iter().enumerate() {
            writeln!(f, "{qid} Q0 {pid} {} {score} {tag}", r + 1).unwrap();
        }
    }
    f.flush().unwrap();
}

/// `<sizes>` resolved against the corpus' `max`: ascending, each at most `max`.
fn parse_sizes(sizes: &str, max: usize) -> Vec<usize> {
    let sizes: Vec<usize> = sizes
        .split(',')
        .map(|s| match s.trim() {
            "max" => max,
            n => n.parse().unwrap_or_else(|e| panic!("size {n:?}: {e}")),
        })
        .collect();
    assert!(
        sizes.windows(2).all(|w| w[0] < w[1]),
        "sizes must ascend: {sizes:?}"
    );
    assert!(
        sizes.iter().all(|&n| n > 0 && n <= max),
        "sizes {sizes:?} past the corpus' max {max}"
    );
    sizes
}

fn main() {
    let args: Vec<String> = std::env::args().skip(1).collect();
    let [config, corpus_dir, msmarco, mxbai, data, out, sizes] = &args[..] else {
        panic!(
            "usage: relevance <engine.yaml> <corpus-dir> <msmarco-v2-dir> <mxbai-dir> \
             <data-dir> <out-dir> <sizes>"
        );
    };
    let config = EngineConfig::from_yaml(&std::fs::read_to_string(config).unwrap()).unwrap();
    let (corpus_dir, data, out) = (Path::new(corpus_dir), PathBuf::from(data), Path::new(out));
    let sweep = std::env::var("SWEEP").ok();
    assert_eq!(
        data.join("shard-1").exists(),
        sweep.is_some(),
        "{}: a full run needs a data dir without shard-1/, SWEEP the Shard a full run left",
        data.display()
    );
    let meta: serde_json::Value =
        serde_json::from_str(&std::fs::read_to_string(corpus_dir.join("corpus.json")).unwrap())
            .unwrap();
    let max = meta["max"].as_u64().expect("corpus.json max") as usize;
    let sizes = parse_sizes(sizes, max);
    let sets = sets(Path::new(msmarco), Path::new(mxbai));
    std::fs::create_dir_all(out.join("runs")).unwrap();
    let mut corpus = Corpus {
        tsv: BufReader::new(File::open(corpus_dir.join("corpus.tsv")).unwrap()).lines(),
        f16: BufReader::new(File::open(corpus_dir.join("corpus.f16")).unwrap()),
    };
    let started = Instant::now();
    let mut rig = Rig::open(&config, &data);
    if let Some(sweep) = sweep {
        let &[size] = &sizes[..] else {
            panic!("SWEEP takes the one size the Shard holds, not {sizes:?}")
        };
        rig.reopen(&corpus_dir.join("corpus.tsv"), size);
        let (segments, lists) = rig.settle(&config);
        for setting in sweep.split(',') {
            let (nprobe, rerank) = setting.split_once(':').expect("nprobe:rerank_factor");
            let mut c = config.clone();
            c.vector.nprobe = nprobe.parse().unwrap();
            c.vector.rerank_factor = rerank.parse().unwrap();
            // A sweep measures the width it names, scaled by TOP_K: `max_nprobe` does not cap it.
            c.vector.max_nprobe = thoth_format::limits::MAX_IVF_LISTS as u32;
            let def = VectorDefinition::new(VECTOR, DIMS as u32, METRIC);
            rig.index = VectorIndex::open(&rig.shard, def, &c).unwrap();
            params(size, segments, lists, &c);
            let tag = format!("vector-np{nprobe}-rf{rerank}");
            for set in &sets {
                measure(&rig, out, size, set, "vector", &tag);
            }
        }
        println!("DONE in {:?}", started.elapsed());
        return;
    }
    for &size in &sizes {
        rig.ingest(&mut corpus, size);
        let (segments, lists) = rig.settle(&config);
        params(size, segments, lists, &config);
        for set in &sets {
            for arm in ARMS {
                measure(&rig, out, size, set, arm, arm);
            }
        }
    }
    println!("DONE in {:?}", started.elapsed());
}

fn params(size: usize, segments: usize, lists: u32, config: &EngineConfig) {
    let v = &config.vector;
    println!(
        "PARAMS docs={size} segments={segments} metric={METRIC:?} lists={lists} nprobe={} \
         rerank_factor={} rrf_k={} top_k={} threads={}",
        v.nprobe,
        v.rerank_factor,
        config.search.rrf_k,
        top_k(),
        threads()
    );
}

/// Every query of `set` as `arm`: its run `<out>/runs/<tag>.<size>.<set>.trec` and `QUALITY` line.
fn measure(rig: &Rig, out: &Path, size: usize, set: &Set, arm: &str, tag: &str) {
    let t = Instant::now();
    let (runs, mut ms) = rig.run(arm, set);
    let seconds = t.elapsed().as_secs_f64();
    ms.sort_by(f64::total_cmp);
    let at = |p: usize| ms.get((ms.len() * p / 100).min(ms.len().saturating_sub(1)));
    let (p50, p99) = (
        at(50).copied().unwrap_or(0.0),
        at(99).copied().unwrap_or(0.0),
    );
    let name = format!("{tag}.{size}.{}.trec", set.name);
    write_run(&out.join("runs").join(name), tag, set, &runs);
    let per: Vec<[f64; 4]> = (set.queries.iter().zip(&runs))
        .map(|((qid, _), hits)| {
            let ranked: Vec<&str> = hits.iter().map(|(p, _)| p.as_str()).collect();
            quality(&ranked, &set.qrels[qid], set.min_rel)
        })
        .collect();
    let [mrr, ndcg, r100, r1000] = mean_quality(&per);
    println!(
        "QUALITY docs={size} set={} arm={tag} queries={} min_rel={} mrr10={mrr:.4} \
         ndcg10={ndcg:.4} recall100={r100:.4} recall1000={r1000:.4} seconds={seconds:.1} \
         p50_ms={p50:.1} p99_ms={p99:.1}",
        set.name,
        per.len(),
        set.min_rel
    );
}

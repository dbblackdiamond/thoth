//! Workloads for the comparison: a dataset ([`Source`]), an insert order, the soak's churn as an
//! op log, exact ground truth over the live entries, and one run of an [`AnnIndex`] at one size.
use super::packs::Packs;
use super::{
    process_cpu_ns, rerank, thread_cpu_ns, AnnIndex, Counters, Filter, Id, Memory, Vectors,
};
use crate::dataset::{splitmix, Dataset};
use crate::soak::exact_nearest;
use crate::vectors::Fbin;
use std::time::Instant;

/// A vector dataset. The soak's is [`Soak`]; a real one (thoth-ng-mk3) implements this too.
pub trait Source: Sync {
    fn dims(&self) -> usize;
    /// Row `row`'s vector. Rows `0..docs` are the documents' first versions; the churn's
    /// rewrites take rows from `docs` on (about `docs / 4` more).
    fn vector(&self, row: u64) -> Vec<f32>;
    /// Held-out query `i`.
    fn query(&self, i: usize) -> Vec<f32>;
}

/// The soak's vectors (`Dataset::vector`: `latent` dims mapped into `dims`, noise 0.1), seeded
/// as `ivf_recall` seeded them for ADR-0012.
pub struct Soak(pub Dataset, pub usize);

impl Soak {
    pub fn new(dims: usize, latent: usize) -> Self {
        Self(Dataset::new(42, 16, 1.0, dims, latent), dims)
    }
}

impl Source for Soak {
    fn dims(&self) -> usize {
        self.1
    }
    fn vector(&self, row: u64) -> Vec<f32> {
        self.0.vector(&mut splitmix(row ^ 0x5EED))
    }
    fn query(&self, i: usize) -> Vec<f32> {
        self.0.vector(&mut splitmix(i as u64 ^ 0xC0FFEE))
    }
}

/// A real set (thoth-ng-mk3): `base.fbin`'s rows in file order, `queries.fbin`'s queries.
pub struct Real {
    pub base: Fbin,
    pub queries: Fbin,
}

impl Real {
    pub fn open(dir: &std::path::Path) -> std::io::Result<Self> {
        Ok(Self {
            base: Fbin::open(&dir.join("base.fbin"))?,
            queries: Fbin::open(&dir.join("queries.fbin"))?,
        })
    }
}

impl Source for Real {
    fn dims(&self) -> usize {
        self.base.dims()
    }
    fn vector(&self, row: u64) -> Vec<f32> {
        let rows = self.base.rows();
        assert!(
            (row as usize) < rows,
            "row {row}: the real set has {rows} rows (churn needs ~1.2x the documents)"
        );
        self.base.row(row as usize).to_vec()
    }
    fn query(&self, i: usize) -> Vec<f32> {
        self.queries.row(i).to_vec()
    }
}

#[derive(Debug, Clone, Copy, PartialEq)]
pub enum Order {
    /// Row order: the rows are independent draws, so this is a random order.
    Random,
    /// Topic by topic: rows sorted by the nearest of [`DRIFT_TOPICS`] k-means centroids.
    Drift,
}

pub const DRIFT_TOPICS: usize = 16;

/// The rows of `0..docs` in `order`.
pub fn order(src: &dyn Source, docs: u64, order: Order) -> Vec<u64> {
    let mut rows: Vec<u64> = (0..docs).collect();
    if order == Order::Drift {
        use thoth_engine::vector::kmeans::{kmeans, Rng, Rows};
        let mut sample = Rows::new(src.dims());
        for j in 0..(64 * DRIFT_TOPICS as u64).min(docs) {
            sample.push(&src.vector(splitmix(j ^ 0xD81F) % docs));
        }
        let threads = std::thread::available_parallelism().map_or(8, |n| n.get());
        let c = kmeans(&sample, DRIFT_TOPICS, 10, &mut Rng::new(7), threads);
        let coarse = thoth_format::Coarse::new(c, src.dims());
        let topic = super::par(docs as usize, |r| {
            coarse.assign(&src.vector(r as u64), true)
        });
        rows.sort_by_key(|&r| topic[r as usize]);
    }
    rows
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Op {
    Insert(Id),
    Delete(Id),
}

/// What happens to the index, in order, and each entry's row and document.
pub struct Log {
    pub ops: Vec<Op>,
    pub row_of: Vec<u64>,
    pub doc_of: Vec<u32>,
    /// Whether each entry is still its document's current revision at the end.
    pub live: Vec<bool>,
}

/// The soak's churn (`SoakConfig` defaults; one writer): Batches of `batch_docs` documents in
/// `rows` order; after every `rewrite_every` new Batches one earlier Batch is rewritten (each
/// document deleted with chance 1/3 if live, else given a new version, reviving it if deleted);
/// after every `delete_every`, one earlier Batch is deleted and never rewritten again. 0 turns
/// either off. With 4 and 50 about 27% of the corpus churns.
pub fn churn(rows: &[u64], batch_docs: usize, rewrite_every: u64, delete_every: u64) -> Log {
    let docs = rows.len();
    let mut log = Log {
        ops: Vec::new(),
        row_of: Vec::new(),
        doc_of: Vec::new(),
        live: Vec::new(),
    };
    let mut cur: Vec<Option<Id>> = vec![None; docs];
    let insert = |log: &mut Log, cur: &mut [Option<Id>], d: usize, row: u64| {
        let id = log.row_of.len() as Id;
        log.row_of.push(row);
        log.doc_of.push(d as u32);
        log.live.push(true);
        log.ops.push(Op::Insert(id));
        cur[d] = Some(id);
    };
    let kill = |log: &mut Log, id: Id| {
        log.live[id as usize] = false;
        log.ops.push(Op::Delete(id));
    };
    let batch = |b: usize| b * batch_docs..((b + 1) * batch_docs).min(docs);
    let (mut own, mut new, mut x, mut next_row) = (Vec::new(), 0u64, 42u64, docs as u64);
    for b in 0..docs.div_ceil(batch_docs) {
        for d in batch(b) {
            insert(&mut log, &mut cur, d, rows[d]);
        }
        own.push(b);
        new += 1;
        if rewrite_every > 0 && new.is_multiple_of(rewrite_every) {
            x = splitmix(x);
            let target = own[(x % own.len() as u64) as usize];
            for d in batch(target) {
                x = splitmix(x);
                if let Some(id) = cur[d].take() {
                    kill(&mut log, id);
                    if x.is_multiple_of(3) {
                        continue;
                    }
                }
                insert(&mut log, &mut cur, d, next_row);
                next_row += 1;
            }
        }
        if delete_every > 0 && new.is_multiple_of(delete_every) {
            x = splitmix(x);
            let target = own.swap_remove((x % own.len() as u64) as usize);
            for d in batch(target) {
                if let Some(id) = cur[d].take() {
                    kill(&mut log, id);
                }
            }
        }
    }
    log
}

pub struct Params {
    pub docs: u64,
    pub queries: usize,
    pub k: usize,
    pub order: Order,
    /// The soak's churn, or none.
    pub churn: bool,
    /// Share of the op log built in one [`AnnIndex::build`]; the rest is inserted one by one.
    pub build_fraction: f64,
    /// Filter selectivities in percent of documents; 0 is unfiltered.
    pub filters: Vec<u32>,
    /// Search breadths swept on one build ([`AnnIndex::set_breadth`]), increasing; empty
    /// keeps the index's own.
    pub breadths: Vec<usize>,
    /// Queries one at a time (an idle host's latency) instead of on every core at once.
    pub serial: bool,
    /// Raw vectors in Packs in a new directory here ([`Packs`]), read cold for rerank and
    /// regenerated from the source for the index and the ground truth; `None` keeps them all
    /// in RAM ([`Memory`]).
    pub packs: Option<std::path::PathBuf>,
    pub threads: usize,
    /// Replayed load, on while the queries run (not the build or the exact neighbours).
    pub load: Option<std::sync::Arc<super::load::Generator>>,
}

/// One filter selectivity's queries.
pub struct FilterRun {
    pub percent: u32,
    /// The breadth set, 0 for the index's own.
    pub breadth: usize,
    pub recall: f64,
    /// Wall time of search and rerank per query, p50 and p99, in ms.
    pub p50_ms: f64,
    pub p99_ms: f64,
    pub mean: Counters,
    pub p99: Counters,
    pub qps: f64,
    /// p99 of one Pack read's wall time in ms (the Packs store; 0 without it), under whatever
    /// load was on: the round-trip unit for the rule when rerank reads Packs (thoth-ng-oxa).
    pub read_p99_ms: f64,
}

/// One size's measurements.
pub struct Run {
    pub docs: u64,
    pub entries: u64,
    pub live: u64,
    /// Build and inserts: process CPU of the build, thread CPU of the inserts.
    pub build: Counters,
    /// The busiest thread's CPU: build CPU / threads plus the inserts.
    /// shortcut: assumes balanced build threads; a prototype with a serial build phase must
    /// time it itself.
    pub thread_max_ns: u64,
    pub resident_bytes: u64,
    pub disk_bytes: u64,
    pub filters: Vec<FilterRun>,
}

/// Whether document `doc` passes a filter matching `percent` % of documents.
pub fn passes(doc: u32, percent: u32) -> bool {
    percent == 0 || splitmix(u64::from(doc) ^ 0xF11) % 100 < u64::from(percent)
}

pub fn run(idx: &mut dyn AnnIndex, src: &dyn Source, p: &Params) -> Run {
    let t = Instant::now();
    let rows = order(src, p.docs, p.order);
    let (rewrite_every, delete_every) = if p.churn { (4, 50) } else { (0, 0) };
    let log = churn(&rows, 100, rewrite_every, delete_every);
    drop(rows);
    let dims = src.dims();
    let row_of = &log.row_of;
    let packs = (p.packs.as_ref()).map(|dir| {
        Packs::build(dir, row_of.len(), dims, move |id| {
            src.vector(row_of[id as usize])
        })
    });
    let memory = match packs {
        Some(_) => None,
        None => {
            let mut m = Memory {
                dims,
                rows: vec![0f32; log.row_of.len() * dims],
            };
            let per = log.row_of.len().div_ceil(p.threads).max(1);
            std::thread::scope(|s| {
                for (t, chunk) in m.rows.chunks_mut(per * dims).enumerate() {
                    let log = &log;
                    s.spawn(move || {
                        for (i, out) in chunk.chunks_exact_mut(dims).enumerate() {
                            out.copy_from_slice(&src.vector(log.row_of[t * per + i]));
                        }
                    });
                }
            });
            Some(m)
        }
    };
    let store: &dyn Vectors = match (&packs, &memory) {
        (Some(v), _) => v,
        (None, m) => m.as_ref().expect("in memory"),
    };
    let packs = packs.as_ref();
    eprintln!("{} entries generated: {:?}", log.row_of.len(), t.elapsed());

    let cut = (log.ops.len() as f64 * p.build_fraction) as usize;
    let built: Vec<Id> = (log.ops[..cut].iter())
        .filter_map(|o| match o {
            Op::Insert(i) => Some(*i),
            Op::Delete(_) => None,
        })
        .collect();
    let mut build = Counters::default();
    let (t, cpu) = (Instant::now(), process_cpu_ns());
    idx.build(store, &built, p.threads, &mut build);
    build.cpu_ns = process_cpu_ns() - cpu;
    let mut thread_max_ns = build.cpu_ns / p.threads as u64;
    let cpu = thread_cpu_ns();
    for (i, op) in log.ops.iter().enumerate() {
        match *op {
            Op::Insert(id) if i >= cut => idx.insert(store, id, &mut build),
            Op::Insert(_) => {}
            Op::Delete(id) => idx.delete(id, &mut build),
        }
    }
    let inserts = thread_cpu_ns() - cpu;
    build.cpu_ns += inserts;
    thread_max_ns += inserts;
    eprintln!(
        "built over {} and inserted {}: {:?}",
        built.len(),
        log.row_of.len() - built.len(),
        t.elapsed()
    );

    let queries: Vec<Vec<f32>> = (0..p.queries).map(|i| src.query(i)).collect();
    let is_live = |id: Id| log.live[id as usize];
    let mut filters = Vec::new();
    for &percent in &p.filters {
        let pass = |id: Id| passes(log.doc_of[id as usize], percent);
        let t = Instant::now();
        let truth = exact_nearest(&queries, log.row_of.len() as u64, p.k, |id| {
            let id = id as Id;
            (is_live(id) && pass(id)).then(|| store.get(id).into_owned())
        });
        eprintln!("{percent}% filter: exact neighbours {:?}", t.elapsed());
        let filter: Option<Filter<'_>> = (percent > 0).then_some(&pass as Filter<'_>);
        for &breadth in p.breadths.iter().chain(p.breadths.is_empty().then_some(&0)) {
            if breadth > 0 {
                idx.set_breadth(breadth);
            }
            let idx = &*idx;
            let one = |qi: usize| {
                let (q, cpu, wall) = (&queries[qi], thread_cpu_ns(), Instant::now());
                let mut c = Counters::default();
                let cand = idx.search(q, p.k, filter, &is_live, &mut c);
                let found = rerank(store, q, &cand, p.k, &mut c);
                // Plus what the index's own threads spent, if it counted them.
                c.cpu_ns += thread_cpu_ns() - cpu;
                let wall = wall.elapsed().as_secs_f64() * 1e3;
                let hits = found.iter().filter(|&&i| truth[qi].contains(&u64::from(i)));
                (hits.count(), truth[qi].len(), c, wall)
            };
            p.load.iter().for_each(|g| g.resume());
            let t = Instant::now();
            let res: Vec<_> = if p.serial {
                (0..queries.len()).map(one).collect()
            } else {
                super::par(queries.len(), one)
            };
            let qps = queries.len() as f64 / t.elapsed().as_secs_f64();
            if let Some(g) = &p.load {
                eprintln!("{percent}% filter, breadth {breadth}: {:?}", g.pause());
            }
            let mut read_p99_ms = 0.0;
            if let Some(mut ns) = packs.map(Packs::take_read_ns) {
                ns.sort_unstable();
                read_p99_ms = ns
                    .get((ns.len() as f64 * 0.99) as usize)
                    .map_or(0.0, |&n| n as f64 / 1e6);
                let at = |q: f64| {
                    ns.get((ns.len() as f64 * q) as usize)
                        .map_or(0, |&n| n / 1000)
                };
                eprintln!(
                    "{percent}% filter, breadth {breadth}: {} Pack reads, each p50/p99/max {}/{}/{} us",
                    ns.len(),
                    at(0.5),
                    at(0.99),
                    ns.last().map_or(0, |&n| n / 1000),
                );
            }
            let hits: usize = res.iter().map(|r| r.0).sum();
            let want: usize = res.iter().map(|r| r.1).sum();
            let mut ms: Vec<f64> = res.iter().map(|r| r.3).collect();
            ms.sort_by(f64::total_cmp);
            let at = |q: f64| ms[((ms.len() as f64 * q).ceil() as usize).clamp(1, ms.len()) - 1];
            let cs: Vec<Counters> = res.into_iter().map(|r| r.2).collect();
            filters.push(FilterRun {
                percent,
                breadth,
                recall: hits as f64 / want.max(1) as f64,
                p50_ms: at(0.5),
                p99_ms: at(0.99),
                mean: quantile(&cs, None),
                p99: quantile(&cs, Some(0.99)),
                qps,
                read_p99_ms,
            });
        }
    }
    Run {
        docs: p.docs,
        entries: log.row_of.len() as u64,
        live: log.live.iter().filter(|&&l| l).count() as u64,
        build,
        thread_max_ns,
        resident_bytes: idx.resident_bytes(),
        disk_bytes: idx.disk_bytes(),
        filters,
    }
}

/// Each counter's `q` quantile over `cs` on its own (an upper bound on the quantile of any
/// sum of them), or with `None` its mean.
pub fn quantile(cs: &[Counters], q: Option<f64>) -> Counters {
    let fields = |c: &Counters| {
        [
            c.codes_scored,
            c.distances,
            c.ssd_reads,
            c.ssd_bytes,
            c.round_trips,
            c.cpu_ns,
            c.bytes_read,
            c.bytes_written,
        ]
    };
    let mut out = [0u64; 8];
    for (j, o) in out.iter_mut().enumerate() {
        let mut v: Vec<u64> = cs.iter().map(|c| fields(c)[j]).collect();
        *o = match q {
            None => v.iter().sum::<u64>() / v.len().max(1) as u64,
            Some(q) => {
                v.sort_unstable();
                v.get(((v.len() as f64 * q) as usize).min(v.len().saturating_sub(1)))
                    .copied()
                    .unwrap_or(0)
            }
        };
    }
    let [codes_scored, distances, ssd_reads, ssd_bytes, round_trips, cpu_ns, bytes_read, bytes_written] =
        out;
    Counters {
        codes_scored,
        distances,
        ssd_reads,
        ssd_bytes,
        round_trips,
        cpu_ns,
        bytes_read,
        bytes_written,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn soak_churn_is_about_27_percent_and_liveness_matches_the_log() {
        let rows: Vec<u64> = (0..100_000).collect();
        let log = churn(&rows, 100, 4, 50);
        let (inserts, deletes) = log.ops.iter().fold((0, 0), |(i, d), o| match o {
            Op::Insert(_) => (i + 1, d),
            Op::Delete(_) => (i, d + 1),
        });
        // Every entry inserted once; every dead one deleted once; one live entry per live doc.
        assert_eq!(inserts, log.row_of.len());
        assert_eq!(deletes, log.live.iter().filter(|&&l| !l).count());
        let mut live_docs = vec![0; rows.len()];
        (0..log.row_of.len())
            .filter(|&i| log.live[i])
            .for_each(|i| live_docs[log.doc_of[i] as usize] += 1);
        assert!(live_docs.iter().all(|&n| n <= 1));
        // Revisions killed per document: the ADR's ~27%.
        let churned = deletes as f64 / rows.len() as f64;
        assert!((0.24..0.30).contains(&churned), "{churned}");
    }

    #[test]
    fn flat_ivf_runs_through_the_seam_under_churn_and_filters() {
        let mut idx = crate::ann::ivf::FlatIvf::today();
        (idx.nlist, idx.m, idx.nprobe) = (16, 16, 4);
        let p = Params {
            docs: 4_000,
            queries: 50,
            k: 10,
            order: Order::Drift,
            churn: true,
            build_fraction: 0.5,
            filters: vec![0, 10],
            breadths: vec![],
            serial: false,
            packs: None,
            threads: 4,
            load: None,
        };
        let r = run(&mut idx, &Soak::new(32, 8), &p);
        assert!(r.entries > r.live && r.live < p.docs);
        // Dead entries stay resident: 8 code bytes and a 4-byte Id each, plus the Codebook.
        assert!(r.resident_bytes > r.entries * 12);
        for f in &r.filters {
            assert!(f.recall > 0.8, "{}% filter: recall {}", f.percent, f.recall);
            assert!(f.mean.codes_scored > 0 && f.p99.round_trips == 1);
        }
        // Filtered before scoring: a 10% filter scores about a tenth of the codes.
        assert!(r.filters[1].mean.codes_scored * 4 < r.filters[0].mean.codes_scored);
    }

    #[test]
    fn filters_match_their_share() {
        let n = (0..100_000).filter(|&d| passes(d, 10)).count();
        assert!((9_000..11_000).contains(&n), "{n}");
    }
}

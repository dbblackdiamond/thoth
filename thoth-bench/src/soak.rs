//! The `soak` gate workload (ADR-0001): Zipfian text and vectors of low intrinsic dimension (or
//! real embeddings and text, [`RealSet`]) ingested into `shards` Shards of one Engine by
//! concurrent writers, which also rewrite their own earlier Batches (new versions, deletes,
//! revivals) and periodically delete one of them with a Delete job (`cohort == b`). Meanwhile readers `get` random documents, and searchers run BM25, ANN,
//! hybrid and filter queries. Every read and every search hit is checked against a reference
//! model; each tick appends one CSV row and one [`Sample`] the pass criteria judge. After the run,
//! the ANN recall@10 is measured against exact neighbours.
use crate::dataset::{splitmix, Dataset};
use crate::usage::{host, usage, CountingFs, FsIo, Host, Usage, GROUPS, KINDS};
use serde::Deserialize;
use std::collections::BTreeMap;
use std::io::Write;
use std::os::unix::fs::FileExt;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};
use thoth_engine::clock::SystemClock;
use thoth_engine::config::{EngineConfig, Pool};
use thoth_engine::derived::metric_names as derived_names;
use thoth_engine::derived::{DerivedWorker, Deriver, SegmentIndexBuilder};
use thoth_engine::fs::Fs;
use thoth_engine::log::cache::HoldKind;
use thoth_engine::log::{metric_names, Ack, AppendError, Engine, Revision, Shard, ShardIdentity};
use thoth_engine::search::metric_names as search_names;
use thoth_engine::search::{
    AnalyzerConfig, FieldBoost, Filter, FilterValue, Freshness, Hit, IndexDefinition, Query,
    SearchError, SearchTimings, Searcher, TextQuery, VectorQuery,
};
use thoth_engine::telemetry::{
    record_pool_budgets, MetricsSnapshot, Telemetry, CACHE_HITS, CACHE_MISSES, QUERY_EVICTED,
    QUERY_HOLDS, QUERY_KIND_BYTES, QUERY_KIND_PEAK, QUERY_OVERSHOOT, QUERY_OVERSHOOT_MAX,
    QUERY_OVER_BUDGET, SEARCH_TURN_WAIT_SECONDS,
};
use thoth_engine::vector::{VectorDefinition, VectorIndex, DRIFT};
use thoth_engine::visibility::submit_delete_job;
use thoth_format::{encode_payload, InlineVector, Metric, PayloadEncoding, Put, RecordBody};

const BODY: u16 = 1;
/// The document's Batch number: what Delete jobs and filter checks select.
const COHORT: u16 = 2;
const VERSION: u16 = 3;
const VECTOR_FIELD: u16 = 4;
const TOKENS_FIELD: u16 = 5;

#[derive(Debug, Clone, PartialEq, Deserialize)]
#[serde(deny_unknown_fields, default)]
pub struct SoakConfig {
    pub docs: u64,
    pub batch_docs: u64,
    /// Bytes of each document's Zipfian text; the CBOR payload is a little larger.
    #[serde(deserialize_with = "thoth_engine::config::byte_size::deserialize")]
    pub payload_bytes: usize,
    pub vector_dims: usize,
    /// Dimensions of the space vectors are drawn in before the map into `vector_dims`.
    pub vector_latent_dims: usize,
    pub vocab_size: usize,
    pub zipf_s: f64,
    /// Shards of the one Engine; Batch `b` goes to Shard `b % shards`.
    pub shards: u32,
    pub ingest_threads: usize,
    pub get_threads: usize,
    pub search_threads: usize,
    /// After every this many new Batches, a writer rewrites one of its earlier Batches: each
    /// document gets a new version, is deleted, or, if deleted, revived. 0 = never.
    pub rewrite_every: u64,
    /// After every this many new Batches, a writer deletes one of its earlier Batches with a
    /// Delete job. 0 = never.
    pub delete_every: u64,
    pub search_top_k: usize,
    /// Threads that only run vector searches of `large_search_top_k` beside the searchers, to
    /// measure what large reranks cost the rest under mixed traffic (thoth-ng-8x1c). Their
    /// latency is its own column (`large_search_p99_s`), judged by no criterion; their clause
    /// work and cache lookups count in the engine's columns. 0 = none.
    pub large_search_threads: usize,
    pub large_search_top_k: usize,
    /// A search slower than this many seconds logs where its time went (`soak slow search:`
    /// lines in the log, a summary at the end; thoth-ng-o1qu.6). 0 = none.
    pub slow_search_s: f64,
    /// Filter checks after the run, on Batches drawn at random.
    pub final_search_checks: u64,
    pub seed: u64,
    #[serde(with = "humantime_serde")]
    pub tick_interval: Duration,
    /// How long Delete jobs, and then the indexes, may take to catch up after ingest.
    #[serde(with = "humantime_serde")]
    pub settle_timeout: Duration,
    /// At most this long after ingest, the readers and searchers go on, one CSV row a tick
    /// (`lingering` 1, judged by no criterion), until the index-build pool has held nothing for
    /// `linger_quiet`: no build or merge runs, e.g. `linger_quiet` past a top-tier merge's
    /// publish and the cold reads after it (thoth-ng-ja6o). 0 = not at all.
    #[serde(with = "humantime_serde")]
    pub linger: Duration,
    #[serde(with = "humantime_serde")]
    pub linger_quiet: Duration,
    pub criteria: Criteria,
    /// Real data instead of generated vectors (and text); `None` generates them.
    pub real: Option<RealConfig>,
    /// Token vectors on every document besides its vector (thoth-ng-nre.6); `None` has none.
    pub multi_vector: Option<MultiVectorConfig>,
}

/// A MultiVector field (ADR-0013) on every document: generated rows, read back, never searched.
#[derive(Debug, Clone, Copy, PartialEq, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct MultiVectorConfig {
    /// Each version's row count is drawn from `min_rows..=max_rows`; `max_rows` is the
    /// definition's `max_vectors`.
    pub min_rows: u32,
    pub max_rows: u32,
    pub dims: u32,
}

/// Where the real data is (thoth-ng-f93): `scripts/fetch-cohere-wiki.py`'s output directory.
#[derive(Debug, Clone, PartialEq, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RealConfig {
    /// Holds `base.fbin` and `queries.fbin`, and with `text` `corpus.jsonl` and `queries.jsonl`.
    pub dir: PathBuf,
    /// Document text from `corpus.jsonl` and text queries from `queries.jsonl`; else generated.
    #[serde(default)]
    pub text: bool,
}

/// Limits of the pass criteria besides the zero-tolerance ones.
#[derive(Debug, Clone, Copy, PartialEq, Deserialize)]
#[serde(deny_unknown_fields, default)]
pub struct Criteria {
    /// Engine resident memory may exceed `memory.engine_budget_bytes` by this much.
    #[serde(deserialize_with = "thoth_engine::config::byte_size::deserialize")]
    pub rss_slack_bytes: u64,
    /// Over the second half of the run, a reservation pool may grow by this fraction of its
    /// budget, and memory no pool accounts for by this fraction of the engine budget.
    pub max_slope_fraction: f64,
    /// The median per-tick `get` p99 over the last quarter of the docs ingested may be this
    /// many times that over the second quarter, both counted from the docs at which the data
    /// dir first outgrew 1.5x physical RAM (else RAM, else from 0).
    pub max_get_p99_growth: f64,
    /// A second-quarter `get` p99 below this many seconds counts as this much, so growth
    /// within sub-millisecond latencies does not fail the gate (thoth-ng-e5h).
    pub get_p99_floor_s: f64,
    /// Most p99, in seconds, of every text search over the last quarter of the docs ingested
    /// (settle ticks included), whatever the hardware (thoth-ng-xh0).
    pub max_search_text_p99_s: f64,
    /// The same of every vector search.
    pub max_search_vector_p99_s: f64,
    /// The same of every hybrid search.
    pub max_search_hybrid_p99_s: f64,
    /// Least recall@10 of the ANN index after the run, against exact neighbours among the live
    /// documents.
    pub min_recall_at_10: f64,
}

impl Default for Criteria {
    fn default() -> Self {
        Self {
            rss_slack_bytes: 0,
            max_slope_fraction: 0.05,
            max_get_p99_growth: 2.0,
            get_p99_floor_s: 0.001,
            max_search_text_p99_s: 0.3,
            max_search_vector_p99_s: 0.3,
            max_search_hybrid_p99_s: 0.3,
            min_recall_at_10: 0.95,
        }
    }
}

impl Default for SoakConfig {
    fn default() -> Self {
        Self {
            docs: 1_000_000,
            batch_docs: 100,
            payload_bytes: 1000,
            vector_dims: 1024,
            vector_latent_dims: 16,
            vocab_size: 50_000,
            zipf_s: 1.0,
            shards: 1,
            ingest_threads: 8,
            get_threads: 4,
            search_threads: 2,
            rewrite_every: 4,
            delete_every: 50,
            search_top_k: 10,
            large_search_threads: 0,
            large_search_top_k: 1000,
            slow_search_s: 0.2,
            final_search_checks: 1000,
            seed: 42,
            tick_interval: Duration::from_secs(1),
            settle_timeout: Duration::from_secs(120),
            linger: Duration::ZERO,
            linger_quiet: Duration::from_secs(60),
            criteria: Criteria::default(),
            real: None,
            multi_vector: None,
        }
    }
}

impl SoakConfig {
    pub fn from_yaml(yaml: &str) -> Result<Self, String> {
        let c: Self = if yaml.trim().is_empty() {
            Self::default()
        } else {
            serde_yaml_ng::from_str(yaml).map_err(|e| e.to_string())?
        };
        if [c.docs, c.batch_docs, c.shards.into()].contains(&0)
            || [
                c.ingest_threads,
                c.vector_dims,
                c.vector_latent_dims,
                c.vocab_size,
            ]
            .contains(&0)
            || c.search_top_k == 0
            || c.large_search_top_k == 0
            || c.tick_interval.is_zero()
        {
            return Err(
                "docs, batch_docs, shards, ingest_threads, vector_dims, vector_latent_dims, \
                        vocab_size, search_top_k, large_search_top_k and tick_interval must be > 0"
                    .into(),
            );
        }
        if c.multi_vector
            .is_some_and(|m| m.dims == 0 || m.min_rows == 0 || m.min_rows > m.max_rows)
        {
            return Err("multi_vector needs dims > 0 and 0 < min_rows <= max_rows".into());
        }
        Ok(c)
    }
}

/// One tick's measurements the criteria judge.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct Sample {
    pub docs: u64,
    /// Resident bytes less the tick-0 baseline and the harness's own growth.
    pub engine_resident: i64,
    /// Heap in use less the tick-0 baseline and the harness's growth; `None` where the allocator
    /// reports none.
    pub engine_heap: Option<i64>,
    /// Bytes per pool, in [`Pool::ALL`] order.
    pub pools: Vec<u64>,
    /// p99 of the `get`s since the previous tick; `None` without any.
    pub get_p99: Option<f64>,
    /// Seconds each text, vector and hybrid search since the previous tick took, in
    /// [`SEARCH_KINDS`] order (filter checks are not judged).
    pub search_seconds: [Vec<f64>; 3],
    /// Bytes of the files under the data dir.
    pub data_bytes: u64,
}

#[derive(Debug, Clone, Default, PartialEq)]
pub struct Report {
    pub docs_acked: u64,
    pub rewrites_acked: u64,
    pub delete_jobs: u64,
    pub gets: u64,
    /// A live document read as absent.
    pub misses: u64,
    /// An older version of a document came back.
    pub stale: u64,
    /// A deleted document came back.
    pub resurrected: u64,
    /// Bytes that match no version of the document.
    pub mismatches: u64,
    pub searches: u64,
    /// Documents a filter check could judge: settled, and within the view's indexed and
    /// visibility Seqs.
    pub search_checked: u64,
    /// A live, indexed document a filter check did not return.
    pub search_misses: u64,
    /// A hit on a Revision the view's generation must exclude.
    pub search_stale: u64,
    /// Hits on a Seq no acknowledged Batch held yet, during the run (an ack in flight).
    pub unmapped_hits: u64,
    /// Hits on a Seq no acknowledged Batch holds, after the run.
    pub phantom_hits: u64,
    /// Shards that never trained a Codebook: their ANN searches all ran exactly.
    pub untrained_shards: u64,
    /// Puts of the wrong token-vector shape ingest refused, one per Shard with `multi_vector`.
    pub refused_shapes: u64,
    /// From the start to the last Batch acknowledged.
    pub ingest_seconds: f64,
    /// From the start until every writer's Delete jobs completed.
    pub jobs_seconds: f64,
    pub max_stall_seconds: f64,
    /// Most per-tick commit p99 seen.
    pub max_commit_p99: f64,
    pub engine_budget: u64,
    /// Budget per pool, in [`Pool::ALL`] order.
    pub budgets: Vec<u64>,
    pub samples: Vec<Sample>,
    pub criteria: Criteria,
    /// Physical RAM, 0 if unknown (then the data never counts as outgrowing it).
    pub ram_bytes: u64,
    /// Of [`RECALL_QUERIES`] fresh ANN queries over every Shard after the run; `None` before.
    pub recall_at_10: Option<f64>,
    /// How long the exact neighbours of those queries took.
    pub recall_truth_seconds: f64,
}

fn median(mut v: Vec<f64>) -> f64 {
    v.sort_by(f64::total_cmp);
    v[v.len() / 2]
}

/// Windows of the upper envelope [`growth`] fits.
const ENVELOPE_WINDOWS: usize = 8;

/// Least-squares growth, across the ticks of `samples`, of the upper envelope of their values:
/// the maximum in each of [`ENVELOPE_WINDOWS`] runs of ticks, at the run's last tick, so a
/// sawtooth whose peaks stay level (rotating memtables, reservations) does not grow. Against
/// ticks, not docs: settle ticks all share the final docs, and would otherwise not be judged
/// (u2a). `None` below [`ENVELOPE_WINDOWS`] ticks.
fn growth(samples: &[f64]) -> Option<f64> {
    if samples.len() < ENVELOPE_WINDOWS {
        return None;
    }
    let width = samples.len().div_ceil(ENVELOPE_WINDOWS);
    let points: Vec<(f64, f64)> = samples
        .chunks(width)
        .enumerate()
        .map(|(i, w)| {
            let peak = w.iter().copied().fold(f64::MIN, f64::max);
            ((i * width + w.len() - 1) as f64, peak)
        })
        .collect();
    let n = points.len() as f64;
    let mx = points.iter().map(|p| p.0).sum::<f64>() / n;
    let my = points.iter().map(|p| p.1).sum::<f64>() / n;
    let (mut cov, mut var) = (0.0, 0.0);
    for (x, y) in &points {
        cov += (x - mx) * (y - my);
        var += (x - mx) * (x - mx);
    }
    Some(cov / var * (samples.len() - 1) as f64)
}

/// Pools whose bytes are reservations and buffers, judged by slope. The LRU caches fill to
/// their budgets by design; only their cap is judged.
fn judged_by_slope(p: Pool) -> bool {
    matches!(
        p,
        Pool::Ingest | Pool::Memtable | Pool::IndexBuild | Pool::DeleteWorker | Pool::Compaction
    )
}

/// The verdict word of a criterion's line.
fn verdict(failed: bool) -> &'static str {
    if failed {
        "FAIL"
    } else {
        "ok"
    }
}

/// `n` with a comma every three digits.
pub(crate) fn commas(n: i64) -> String {
    let digits = n.unsigned_abs().to_string();
    let mut s = String::from(if n < 0 { "-" } else { "" });
    for (i, c) in digits.chars().enumerate() {
        if i > 0 && (digits.len() - i).is_multiple_of(3) {
            s.push(',');
        }
        s.push(c);
    }
    s
}

impl Report {
    /// Why the gate fails; empty when it passes.
    pub fn gate_failures(&self) -> Vec<String> {
        self.gate().1
    }

    /// One line per criterion with its measured value and its limit, pass or fail (thoth-ng-byh),
    /// and why the gate fails: empty when it passes.
    pub fn gate(&self) -> (Vec<String>, Vec<String>) {
        let mut lines = Vec::new();
        let mut out = Vec::new();
        for (what, n) in [
            ("get misses", self.misses),
            ("stale gets", self.stale),
            ("resurrected gets", self.resurrected),
            ("mismatched gets", self.mismatches),
            ("search misses", self.search_misses),
            ("stale search hits", self.search_stale),
            ("phantom search hits", self.phantom_hits),
            ("Shards without a Codebook", self.untrained_shards),
        ] {
            lines.push(format!("{what} {n} (limit 0): {}", verdict(n > 0)));
            if n > 0 {
                out.push(format!("{n} {what}"));
            }
        }
        let floor = self.criteria.min_recall_at_10;
        match self.recall_at_10 {
            Some(r) => {
                lines.push(format!(
                    "recall@10 {r:.3} (floor {floor}): {}",
                    verdict(r < floor)
                ));
                if r < floor {
                    out.push(format!("recall@10 {r:.3}, under {floor}"));
                }
            }
            None => lines.push(format!(
                "recall@10 not measured (floor {floor}): not judged"
            )),
        }
        lines.push(format!(
            "PK directory write stall {:.3} s (limit 0 s): {}",
            self.max_stall_seconds,
            verdict(self.max_stall_seconds > 0.0)
        ));
        if self.max_stall_seconds > 0.0 {
            out.push(format!(
                "PK directory write stall of {:.3} s",
                self.max_stall_seconds
            ));
        }
        for (i, &budget) in self.budgets.iter().enumerate() {
            let peak = self.samples.iter().map(|s| s.pools[i]).max().unwrap_or(0);
            lines.push(format!(
                "pool {} peak {} B (budget {} B): {}",
                Pool::ALL[i].name(),
                commas(peak as i64),
                commas(budget as i64),
                verdict(peak > budget)
            ));
            if peak > budget {
                out.push(format!(
                    "pool {} peaked at {peak} bytes, over its {budget} budget",
                    Pool::ALL[i].name()
                ));
            }
        }
        let cap = self.engine_budget + self.criteria.rss_slack_bytes;
        match self.samples.iter().map(|s| s.engine_resident).max() {
            Some(peak) => {
                lines.push(format!(
                    "engine resident peak {} B (cap {} B, margin {} B): {}",
                    commas(peak),
                    commas(cap as i64),
                    commas(cap as i64 - peak),
                    verdict(peak > cap as i64)
                ));
                if peak > cap as i64 {
                    out.push(format!(
                        "engine resident memory peaked at {peak} bytes, over its {cap} cap"
                    ));
                }
            }
            None => lines.push(format!(
                "engine resident peak none (cap {} B): not judged",
                commas(cap as i64)
            )),
        }
        // Slopes over the second half of the docs, past the warm-up, and the settle after it.
        let last = self.samples.last().map_or(0, |s| s.docs);
        let half: Vec<&Sample> = self.samples.iter().filter(|s| s.docs * 2 >= last).collect();
        let ticks = half.len();
        let frac = self.criteria.max_slope_fraction;
        for (i, &budget) in self.budgets.iter().enumerate() {
            if !judged_by_slope(Pool::ALL[i]) {
                continue;
            }
            let points: Vec<_> = half.iter().map(|s| s.pools[i] as f64).collect();
            // The memtables' peaks spike while a PK-directory compaction holds a flush (1da, 2jp);
            // a transient under the budget is no leak. A leak lifts the floor too, so judge the
            // lower envelope as well: the pool grew only if both did. shortcut: a leak in the
            // peaks alone is left to the budget cap above.
            let low = || growth(&points.iter().map(|p| -p).collect::<Vec<_>>()).map(|g| -g);
            let g = match Pool::ALL[i] {
                Pool::Memtable => growth(&points).zip(low()).map(|(u, l)| u.min(l)),
                // Builds hold whole shares for long stretches (4 Shards), so where the windows'
                // floors land is chance (t2rk). A share never released is still held at the last
                // tick, taken quiet after settle, the final pass and recall: both must have grown.
                Pool::IndexBuild => low().map(|l| {
                    let lowest = points.iter().fold(f64::MAX, |m, &p| m.min(p));
                    l.min(points[points.len() - 1] - lowest)
                }),
                // The rest are reservations against a fixed budget: peaks are reservations in
                // flight, bounded by the budget cap above; one never released lifts the floor (7hk).
                _ => low(),
            };
            let limit = frac * budget as f64;
            lines.push(match g {
                Some(g) => format!(
                    "pool {} grew {} B over the last {ticks} ticks (limit {} B): {}",
                    Pool::ALL[i].name(),
                    commas(g as i64),
                    commas(limit as i64),
                    verdict(g > limit)
                ),
                None => format!(
                    "pool {} growth over the last {ticks} ticks (limit {} B): not judged, \
                     under {ENVELOPE_WINDOWS} ticks",
                    Pool::ALL[i].name(),
                    commas(limit as i64)
                ),
            });
            if let Some(g) = g {
                if g > limit {
                    out.push(format!(
                        "pool {} grew {g:.0} bytes over the last {ticks} ticks",
                        Pool::ALL[i].name()
                    ));
                }
            }
        }
        // Only memory beyond what the pools report: reservations count whole before they are
        // written, so resident climbs inside them as builds use their shares. Reservation
        // pools at their highest so far: a reservation released untouched frees nothing
        // resident, so its release is no growth of what the pools leave out.
        let mut high = vec![0u64; self.budgets.len()];
        let pools: Vec<i64> = (self.samples.iter())
            .map(|s| {
                (0..s.pools.len())
                    .map(|i| match judged_by_slope(Pool::ALL[i]) {
                        true => {
                            high[i] = high[i].max(s.pools[i]);
                            high[i]
                        }
                        false => s.pools[i],
                    })
                    .sum::<u64>() as i64
            })
            .collect();
        let judged = self.samples.len() - half.len();
        let unaccounted: Vec<f64> = (self.samples.iter().zip(&pools).skip(judged))
            .map(|(s, p)| (s.engine_resident - p).max(0) as f64)
            .collect();
        // Resident growth counts only as far as the heap in use grew beyond the pools too: memory
        // freed but kept resident by the allocator (after a cache drains, or the threads of the
        // final pass and recall exit) is no leak, and the cap above bounds it (2bb). Unclamped:
        // the heap sits below the pools, whose untouched reservations it does not hold.
        let heap: Option<Vec<f64>> = (self.samples.iter().zip(&pools).skip(judged))
            .map(|(s, p)| s.engine_heap.map(|h| (h - p) as f64))
            .collect();
        let held = heap.as_deref().and_then(growth);
        let g = growth(&unaccounted).map(|g| held.map_or(g, |h| g.min(h)));
        let limit = frac * self.engine_budget as f64;
        lines.push(match g {
            Some(g) => format!(
                "unaccounted memory grew {} B over the last {ticks} ticks (limit {} B): {}",
                commas(g as i64),
                commas(limit as i64),
                verdict(g > limit)
            ),
            None => format!(
                "unaccounted memory growth over the last {ticks} ticks (limit {} B): not judged, \
                 under {ENVELOPE_WINDOWS} ticks",
                commas(limit as i64)
            ),
        });
        if let Some(g) = g {
            if g > limit {
                out.push(format!(
                    "unaccounted memory grew {g:.0} bytes over the last {ticks} ticks"
                ));
            }
        }
        // Quarters of the docs ingested, not of the ticks: a throttled ingest spends more of
        // its ticks at small N. Counted from where the data outgrew 1.5x RAM (else RAM, else 0):
        // gets leaving the page cache for the disk is a ramp, not growth with N, that settles by
        // then (thoth-ng-8dy: 4 Shards on plexsrv, ~0.07 ms at 1x RAM, ~1 ms at 1.3x, 2 at 1.75x).
        let n = self.samples.iter().map(|s| s.docs).max().unwrap_or(0);
        let past = |ram: u64| {
            (self.samples.iter())
                .find(|s| ram > 0 && s.data_bytes > ram)
                .map(|s| s.docs)
        };
        let from = past(self.ram_bytes * 3 / 2)
            .or(past(self.ram_bytes))
            .unwrap_or(0);
        let at = |q: u64| from + (n - from) * q / 4;
        let c = &self.criteria;
        let p99s = |lo: u64, hi: u64| -> Vec<f64> {
            let docs = |s: &&Sample| s.docs > lo && s.docs <= hi;
            self.samples
                .iter()
                .filter(docs)
                .filter_map(|s| s.get_p99)
                .collect()
        };
        let (base, end) = (p99s(at(1), at(2)), p99s(at(3), n));
        if base.len() >= 2 && end.len() >= 2 {
            let (base, end) = (median(base), median(end));
            let limit = c.max_get_p99_growth * base.max(c.get_p99_floor_s);
            lines.push(format!(
                "get p99 {end:.6} s over docs {}-{n}, from {base:.6} s over docs {}-{} \
                 (limit {limit:.6} s): {}",
                at(3),
                at(1),
                at(2),
                verdict(end > limit)
            ));
            if end > limit {
                out.push(format!("get p99 grew from {base:.6} s to {end:.6} s"));
            }
        } else {
            lines.push("get p99 growth: not judged, under 2 ticks a quarter".into());
        }
        // Searches: an absolute limit per kind on the p99 of all of them over the last quarter
        // of the docs, not counted from the RAM crossing: no base to compare with.
        let lo = n * 3 / 4;
        let limits = [
            c.max_search_text_p99_s,
            c.max_search_vector_p99_s,
            c.max_search_hybrid_p99_s,
        ];
        for (k, limit) in limits.into_iter().enumerate() {
            let mut all: Vec<f64> = (self.samples.iter().filter(|s| s.docs > lo))
                .flat_map(|s| s.search_seconds[k].iter().copied())
                .collect();
            let p = p99(&mut all);
            lines.push(match p {
                Some(p) => format!(
                    "search {} p99 {p:.6} s over docs {lo}-{n} (limit {limit} s): {}",
                    SEARCH_KINDS[k],
                    verdict(p > limit)
                ),
                None => format!(
                    "search {} p99 over docs {lo}-{n} (limit {limit} s): not judged, no searches",
                    SEARCH_KINDS[k]
                ),
            });
            if let Some(p) = p.filter(|&p| p > limit) {
                out.push(format!(
                    "search {} p99 {p:.6} s over docs {lo}-{n}, over its {limit} s limit",
                    SEARCH_KINDS[k]
                ));
            }
        }
        (lines, out)
    }
}

/// Fresh queries the recall after the run is measured on.
pub const RECALL_QUERIES: usize = 100;

/// The `k` nearest documents of `0..docs` to each query by squared L2, nearest first, in one
/// pass over the documents on every core. `vector_of` regenerates a live document's vector,
/// `None` for a dead one: nothing is read from disk, so the pass stays feasible at 100M.
pub fn exact_nearest(
    queries: &[Vec<f32>],
    docs: u64,
    k: usize,
    vector_of: impl Fn(u64) -> Option<Vec<f32>> + Sync,
) -> Vec<Vec<u64>> {
    exact_nearest_by(Metric::L2, queries, docs, k, vector_of)
}

/// [`exact_nearest`] by `metric`'s distance; queries and vectors are taken as they are.
pub fn exact_nearest_by(
    metric: Metric,
    queries: &[Vec<f32>],
    docs: u64,
    k: usize,
    vector_of: impl Fn(u64) -> Option<Vec<f32>> + Sync,
) -> Vec<Vec<u64>> {
    // Bits that order like the distance, negative ones (inner product) included.
    let key = |d: f32| {
        let b = d.to_bits();
        if b >> 31 == 1 {
            !b
        } else {
            b | 1 << 31
        }
    };
    type Heaps = Vec<std::collections::BinaryHeap<(u32, u64)>>;
    let next = AtomicU64::new(0);
    let threads = std::thread::available_parallelism().map_or(8, |n| n.get());
    let parts: Vec<Heaps> = std::thread::scope(|s| {
        let workers: Vec<_> = (0..threads)
            .map(|_| {
                s.spawn(|| {
                    let mut heaps: Heaps = vec![Default::default(); queries.len()];
                    loop {
                        let from = next.fetch_add(4096, Ordering::Relaxed);
                        if from >= docs {
                            return heaps;
                        }
                        for doc in from..(from + 4096).min(docs) {
                            let Some(v) = vector_of(doc) else { continue };
                            for (q, h) in queries.iter().zip(&mut heaps) {
                                h.push((key(metric.distance(q, &v)), doc));
                                if h.len() > k {
                                    h.pop();
                                }
                            }
                        }
                    }
                })
            })
            .collect();
        workers.into_iter().map(|w| w.join().unwrap()).collect()
    });
    (0..queries.len())
        .map(|q| {
            let mut all: Vec<(u32, u64)> =
                parts.iter().flat_map(|p| p[q].iter().copied()).collect();
            all.sort_unstable();
            all.into_iter().take(k).map(|(_, doc)| doc).collect()
        })
        .collect()
}

/// The fraction of `truth`'s documents `found` holds, over every query.
pub fn recall(found: &[Vec<u64>], truth: &[Vec<u64>]) -> f64 {
    let hits: usize = found
        .iter()
        .zip(truth)
        .map(|(f, t)| t.iter().filter(|d| f.contains(d)).count())
        .sum();
    hits as f64 / truth.iter().map(Vec::len).sum::<usize>().max(1) as f64
}

/// The real data a soak runs on (thoth-ng-f93), checked when opened: document `i`'s vector is
/// `base.fbin` row `i` in every version (a rewrite keeps its document's row), search and recall
/// queries are `queries.fbin`'s held-out rows; with text, document `i`'s text is `corpus.jsonl`
/// line `i`'s title and text, and text queries are `queries.jsonl`'s titles.
pub struct RealSet {
    pub vectors: crate::ann::workload::Real,
    corpus: Option<Corpus>,
}

struct Corpus {
    file: std::fs::File,
    /// Where each line of the first `docs` starts, and where the last of them ends.
    lines: Vec<u64>,
    titles: Vec<String>,
}

/// A `corpus.jsonl` or `queries.jsonl` line; its other fields (`_id`, `url`) are ignored.
#[derive(Deserialize)]
struct Row {
    title: String,
    text: String,
}

/// Longest line read, so a corrupt file cannot make one read allocate without bound.
const MAX_LINE_BYTES: usize = 1 << 20;

impl RealSet {
    /// Opens `c.dir` for `docs` documents of `dims`-dim vectors; any shortfall is an error.
    pub fn open(c: &RealConfig, docs: u64, dims: usize) -> Result<Self, String> {
        let at = |f: &str| c.dir.join(f);
        let vectors = crate::ann::workload::Real::open(&c.dir)
            .map_err(|e| format!("{}: {e}", c.dir.display()))?;
        let (base, queries) = (&vectors.base, &vectors.queries);
        if base.dims() != dims || queries.dims() != dims {
            return Err(format!(
                "{}: base.fbin has {} dims and queries.fbin {}, vector_dims is {dims}: set \
                 vector_dims to the files'",
                c.dir.display(),
                base.dims(),
                queries.dims()
            ));
        }
        if (base.rows() as u64) < docs || queries.rows() < RECALL_QUERIES {
            return Err(format!(
                "{}: base.fbin has {} rows for {docs} docs (a rewrite keeps its row, so docs \
                 rows suffice) and queries.fbin {} of the {RECALL_QUERIES} the recall needs",
                c.dir.display(),
                base.rows(),
                queries.rows()
            ));
        }
        if let Some(i) =
            (0..queries.rows()).find(|&i| queries.row(i).iter().any(|x| !x.is_finite()))
        {
            return Err(format!(
                "{}: query {i} is not finite",
                at("queries.fbin").display()
            ));
        }
        let corpus = c
            .text
            .then(|| Corpus::open(&at("corpus.jsonl"), &at("queries.jsonl"), docs));
        Ok(Self {
            vectors,
            corpus: corpus.transpose()?,
        })
    }

    pub fn vector(&self, doc: u64) -> &[f32] {
        self.vectors.base.row(doc as usize)
    }

    /// Query `i` modulo the queries.
    pub fn query(&self, i: u64) -> &[f32] {
        let q = &self.vectors.queries;
        q.row((i % q.rows() as u64) as usize)
    }

    /// Document `doc`'s text, title first; `None` without text.
    pub fn text(&self, doc: u64) -> Option<Result<String, String>> {
        let c = self.corpus.as_ref()?;
        let (from, to) = (c.lines[doc as usize], c.lines[doc as usize + 1]);
        let mut line = vec![0; (to - from) as usize];
        let row = (c
            .file
            .read_exact_at(&mut line, from)
            .map_err(|e| e.to_string()))
        .and_then(|()| serde_json::from_slice::<Row>(&line).map_err(|e| e.to_string()));
        Some(
            row.map(|r| format!("{}\n{}", r.title, r.text))
                .map_err(|e| format!("corpus.jsonl line {}: {e}", doc + 1)),
        )
    }

    /// Text query `i` modulo the queries' titles; `None` without text.
    pub fn query_text(&self, i: u64) -> Option<&str> {
        let t = &self.corpus.as_ref()?.titles;
        Some(&t[(i % t.len() as u64) as usize])
    }
}

impl Corpus {
    /// Indexes the first `docs` lines of `corpus` (parsed when read) and reads every title of
    /// `queries`.
    fn open(corpus: &Path, queries: &Path, docs: u64) -> Result<Self, String> {
        use std::io::BufRead;
        let err = |p: &Path, e: &dyn std::fmt::Display| format!("{}: {e}", p.display());
        let lines_of = |p: &Path, n: u64, each: &mut dyn FnMut(&[u8]) -> Result<(), String>| {
            let f = std::fs::File::open(p).map_err(|e| err(p, &e))?;
            let mut r = std::io::BufReader::with_capacity(1 << 20, f);
            let (mut line, mut count) = (Vec::new(), 0);
            while count < n {
                line.clear();
                // Bounded: a line past the limit is an error, whatever its length.
                let read = std::io::Read::take(&mut r, MAX_LINE_BYTES as u64 + 1)
                    .read_until(b'\n', &mut line)
                    .map_err(|e| err(p, &e))?;
                if read == 0 {
                    break;
                }
                if line.len() > MAX_LINE_BYTES {
                    return Err(err(
                        p,
                        &format!("line {} is over {MAX_LINE_BYTES} bytes", count + 1),
                    ));
                }
                each(&line).map_err(|e| err(p, &format!("line {}: {e}", count + 1)))?;
                count += 1;
            }
            Ok(count)
        };
        let mut lines = vec![0u64];
        let n = lines_of(corpus, docs, &mut |l| {
            lines.push(lines.last().unwrap() + l.len() as u64);
            Ok(())
        })?;
        if n < docs {
            return Err(err(corpus, &format!("{n} lines for {docs} docs")));
        }
        let mut titles = Vec::new();
        lines_of(queries, u64::MAX, &mut |l| {
            let r: Row = serde_json::from_slice(l).map_err(|e| e.to_string())?;
            // A blank title would be an empty text query.
            if !r.title.trim().is_empty() {
                titles.push(r.title);
            }
            Ok(())
        })?;
        if titles.is_empty() {
            return Err(err(queries, &"no titles"));
        }
        Ok(Self {
            file: std::fs::File::open(corpus).map_err(|e| err(corpus, &e))?,
            lines,
            titles,
        })
    }
}

/// Bytes of the files under `dir`, through the OS (0 for an in-memory Fs).
fn dir_bytes(dir: &Path) -> u64 {
    let Ok(entries) = std::fs::read_dir(dir) else {
        return 0;
    };
    entries
        .flatten()
        .map(|e| match e.file_type() {
            Ok(t) if t.is_dir() => dir_bytes(&e.path()),
            Ok(t) if t.is_file() => e.metadata().map_or(0, |m| m.len()),
            _ => 0,
        })
        .sum()
}

/// Physical RAM, 0 if the OS does not say.
fn ram_bytes() -> u64 {
    // SAFETY: sysconf only reads system constants.
    let (pages, size) = unsafe {
        (
            libc::sysconf(libc::_SC_PHYS_PAGES),
            libc::sysconf(libc::_SC_PAGESIZE),
        )
    };
    (pages.max(0) as u64).saturating_mul(size.max(0) as u64)
}

/// Resident bytes of this process: the physical footprint on macOS (whose RSS counts freed
/// allocations the OS has not reclaimed), `RssAnon` + `RssShmem` on Linux, else `ps`.
pub fn resident_bytes() -> Option<u64> {
    #[cfg(target_os = "macos")]
    {
        extern "C" {
            fn proc_pid_rusage(pid: i32, flavor: i32, buffer: *mut u64) -> i32;
        }
        // rusage_info_v0: a 16-byte uuid, then ten u64s; ri_phys_footprint is the eighth.
        let mut info = [0u64; 12];
        // SAFETY: flavor 0 (RUSAGE_INFO_V0) writes one 96-byte rusage_info_v0, the buffer's size.
        if unsafe { proc_pid_rusage(std::process::id() as i32, 0, info.as_mut_ptr()) } == 0 {
            return Some(info[9]);
        }
    }
    #[cfg(target_os = "linux")]
    if let Ok(status) = std::fs::read_to_string("/proc/self/status") {
        let kib = |key: &str| {
            (status.lines().find_map(|l| l.strip_prefix(key)))
                .and_then(|v| v.trim().trim_end_matches("kB").trim().parse::<u64>().ok())
        };
        // Less mapped files' pages, which VmRSS counts: page cache, as macOS's footprint leaves
        // them out. The engine maps no files; the real-data soak maps base.fbin (thoth-ng-f93).
        let anon = kib("RssAnon:").zip(kib("RssShmem:")).map(|(a, s)| a + s);
        if let Some(kib) = anon.or_else(|| kib("VmRSS:")) {
            return Some(kib * 1024);
        }
    }
    crate::ingest_get::rss_bytes()
}

/// Per-document model state: the Seq of its latest mutation `<< 24`, its version `<< 2`,
/// `DELETED`, `IN_FLIGHT`; 0 = never acknowledged. Only the writer that inserted a document
/// mutates it: it sets `IN_FLIGHT` before appending and stores the new state after the ack
/// (Release), so a reader that sees the same settled state before and after (Acquire) knows
/// what the read must return. A document a Delete job takes stays `IN_FLIGHT` until the job
/// completes; its Seq is then the `visibility_seq` the completion was seen at.
const IN_FLIGHT: u64 = 1;
const DELETED: u64 = 2;
const VERSION_BITS: u64 = (1 << 22) - 1;

fn pack(seq: u64, version: u64, flags: u64) -> u64 {
    assert!(version <= VERSION_BITS && seq < 1 << 40);
    seq << 24 | version << 2 | flags
}

fn version(s: u64) -> u64 {
    (s >> 2) & VERSION_BITS
}

fn seq(s: u64) -> u64 {
    s >> 24
}

fn settled(s: u64) -> bool {
    s != 0 && s & IN_FLIGHT == 0
}

#[derive(Default)]
struct Counters {
    gets: AtomicU64,
    misses: AtomicU64,
    stale: AtomicU64,
    resurrected: AtomicU64,
    mismatches: AtomicU64,
    searches: AtomicU64,
    large_searches: AtomicU64,
    search_checked: AtomicU64,
    search_misses: AtomicU64,
    search_stale: AtomicU64,
    unmapped: AtomicU64,
    phantoms: AtomicU64,
    docs_acked: AtomicU64,
    rewrites_acked: AtomicU64,
    delete_jobs: AtomicU64,
    /// Microseconds from the start to the last writer's last append.
    appended_micros: AtomicU64,
    slow_searches: AtomicU64,
    /// Their [`SLOW_PHASES`], µs summed.
    slow_micros: [AtomicU64; SLOW_PHASES.len()],
}

/// Where a slow search's time went: all of it as the searcher saw it, taking the view, then
/// the engine's [`SearchTimings`] (clauses overlap in a hybrid search; `engine` is the whole
/// engine call, turn wait included).
const SLOW_PHASES: [&str; 8] = [
    "total",
    "view",
    "turn",
    "filter",
    "text",
    "vector",
    "exclusion_runs",
    "engine",
];

fn add(c: &AtomicU64, n: u64) {
    c.fetch_add(n, Ordering::Relaxed);
}

fn load(c: &AtomicU64) -> u64 {
    c.load(Ordering::Relaxed)
}

/// Latencies since the last drain, one buffer per thread so threads never contend.
struct Window(Vec<Mutex<Vec<f64>>>);

impl Window {
    fn new(threads: usize) -> Self {
        Self((0..threads).map(|_| Mutex::default()).collect())
    }

    fn push(&self, thread: usize, since: Instant) {
        self.0[thread]
            .lock()
            .unwrap()
            .push(since.elapsed().as_secs_f64());
    }

    fn drain(&self) -> Vec<f64> {
        (self.0.iter())
            .flat_map(|b| std::mem::take(&mut *b.lock().unwrap()))
            .collect()
    }

    fn drain_p99(&self) -> Option<f64> {
        p99(&mut self.drain())
    }
}

/// Nearest-rank p99 of `v`, which it sorts; `None` if empty.
fn p99(v: &mut [f64]) -> Option<f64> {
    v.sort_by(f64::total_cmp);
    v.get((v.len() * 99).div_ceil(100).checked_sub(1)?).copied()
}

/// One Shard with its indexes and derived worker.
struct ShardRig {
    /// Declared first: dropped before the Shard.
    _worker: DerivedWorker,
    shard: Shard,
    searcher: Searcher,
    index: VectorIndex,
    /// Acknowledged Batches of documents, `first_seq -> b`: maps a hit's put_seq to its
    /// document. New Batches and rewrites hold `docs_of(b)` in order, one record each.
    batches: Mutex<BTreeMap<u64, u64>>,
    acked_docs: AtomicU64,
}

impl ShardRig {
    /// Whether the Engine's trainer installed a Codebook in this Shard (ADR-0015).
    fn trained(&self) -> bool {
        self.index.codebook().is_ok_and(|c| c.is_some())
    }
}

struct Soak<'a> {
    c: &'a SoakConfig,
    engine: &'a EngineConfig,
    data: Dataset,
    /// Draws token rows at `multi_vector`'s dims.
    tokens: Option<Dataset>,
    real: Option<RealSet>,
    rigs: Vec<ShardRig>,
    state: Vec<AtomicU64>,
    next_batch: AtomicU64,
    n: Counters,
    get_lat: Window,
    search_lat: Window,
    /// The same per query kind, in [`SEARCH_KINDS`] order.
    kind_lat: [Window; 4],
    large_lat: Window,
    commit_lat: Window,
    started: Instant,
}

fn pk(doc: u64) -> Vec<u8> {
    format!("doc-{doc:010}").into_bytes()
}

impl Soak<'_> {
    fn batches(&self) -> u64 {
        self.c.docs.div_ceil(self.c.batch_docs)
    }

    fn docs_of(&self, b: u64) -> std::ops::Range<u64> {
        b * self.c.batch_docs..((b + 1) * self.c.batch_docs).min(self.c.docs)
    }

    fn rig_of(&self, b: u64) -> &ShardRig {
        &self.rigs[(b % self.rigs.len() as u64) as usize]
    }

    fn state(&self, doc: u64) -> &AtomicU64 {
        &self.state[doc as usize]
    }

    /// Deterministic payload of `version` of `doc`.
    fn payload(&self, doc: u64, version: u64) -> Result<Vec<u8>, String> {
        let mut x = self.c.seed ^ doc.wrapping_mul(0xA24B_AED4_963E_E407) ^ version << 48;
        let body = match self.real.as_ref().and_then(|r| r.text(doc)) {
            Some(text) => text?,
            None => self.data.text(&mut x, self.c.payload_bytes),
        };
        Ok(encode_payload(&[
            (BODY, ciborium::Value::Text(body)),
            (
                COHORT,
                ciborium::Value::Integer((doc / self.c.batch_docs).into()),
            ),
            (VERSION, ciborium::Value::Integer(version.into())),
        ]))
    }

    /// The vector of `version` of `doc`, drawn apart from its text so recall regenerates it
    /// alone.
    fn vector(&self, doc: u64, version: u64) -> Vec<f32> {
        if let Some(r) = &self.real {
            return r.vector(doc).to_vec();
        }
        let x = self.c.seed ^ doc.wrapping_mul(0xA24B_AED4_963E_E407) ^ version << 48;
        self.data.vector(&mut (x ^ 0x5EC7_5EC7))
    }

    /// The inline vectors of `version` of `doc`: its vector, then its token rows if any.
    fn vectors(&self, doc: u64, version: u64) -> Vec<InlineVector> {
        let mut v = vec![InlineVector::f32(VECTOR_FIELD, self.vector(doc, version))];
        if let Some((m, tokens)) = self.c.multi_vector.zip(self.tokens.as_ref()) {
            let mut x = splitmix(
                self.c.seed ^ doc.wrapping_mul(0xA24B_AED4_963E_E407) ^ version << 48 ^ 0x70C3,
            );
            let rows = m.min_rows + (x % u64::from(m.max_rows - m.min_rows + 1)) as u32;
            let values = (0..rows).flat_map(|_| tokens.vector(&mut x)).collect();
            v.push(InlineVector::f32_rows(TOKENS_FIELD, rows, m.dims, values));
        }
        v
    }

    fn put(&self, doc: u64, version: u64) -> Result<RecordBody, String> {
        let vectors = self.vectors(doc, version);
        // The real files are untrusted: a NaN would poison every distance to it.
        if !vectors[0].is_finite() {
            return Err(format!("base.fbin row {doc} is not finite"));
        }
        Ok(RecordBody::Put(Put {
            pk: pk(doc),
            vectors,
            payload_encoding: PayloadEncoding::Cbor,
            payload: self.payload(doc, version)?,
        }))
    }

    /// Whether `r` is `version` of `doc`, its vectors included if `vector`.
    fn matches(&self, doc: u64, version: u64, r: &Revision, vector: bool) -> bool {
        r.pk == pk(doc)
            && self.payload(doc, version).is_ok_and(|p| r.payload == p)
            && (!vector || r.vectors == self.vectors(doc, version))
    }

    fn get(&self, doc: u64) -> Result<Option<Revision>, String> {
        let rig = self.rig_of(doc / self.c.batch_docs);
        rig.shard
            .get(&pk(doc))
            .map_err(|e| format!("get doc {doc}: {e}"))
    }

    /// Checks a read of `doc` against its settled `state`, counting what is wrong; its vector
    /// too if `vector`.
    fn verify_get(&self, doc: u64, state: u64, got: Option<Revision>, vector: bool) {
        let n = &self.n;
        add(&n.gets, 1);
        let v = version(state);
        let counter = match (got, state & DELETED != 0) {
            (None, true) => return,
            (None, false) => &n.misses,
            (Some(_), true) => &n.resurrected,
            (Some(r), false) if self.matches(doc, v, &r, vector) => return,
            (Some(r), false) if (1..v).any(|old| self.matches(doc, old, &r, vector)) => &n.stale,
            (Some(_), false) => &n.mismatches,
        };
        add(counter, 1);
    }

    /// The document a hit's put_seq belongs to, if an acknowledged Batch holds it.
    fn doc_of(&self, rig: &ShardRig, put_seq: u64) -> Option<u64> {
        let batches = rig.batches.lock().unwrap();
        let (&first, &b) = batches.range(..put_seq).next_back()?;
        let docs = self.docs_of(b);
        let doc = docs.start + (put_seq - first - 1);
        docs.contains(&doc).then_some(doc)
    }

    /// Checks every hit against the model, as `(doc, put_seq)`: a hit on a document whose
    /// latest mutation the view has both indexed and consumed must be that mutation's Put.
    /// After the run (`settled_run`), an unmapped hit is a phantom.
    fn check_hits(
        &self,
        rig: &ShardRig,
        hits: &[Hit],
        f: &Freshness,
        settled_run: bool,
    ) -> Vec<(u64, u64)> {
        let horizon = f.indexed_seq.min(f.visibility_seq);
        let mut out = Vec::new();
        for h in hits {
            let p = h.doc_key.put_seq;
            let Some(doc) = self.doc_of(rig, p) else {
                add(
                    if settled_run {
                        &self.n.phantoms
                    } else {
                        &self.n.unmapped
                    },
                    1,
                );
                continue;
            };
            out.push((doc, p));
            let s = self.state(doc).load(Ordering::Acquire);
            if settled(s) && seq(s) <= horizon && (s & DELETED != 0 || seq(s) != p) {
                add(&self.n.search_stale, 1);
            }
        }
        out
    }

    /// One query of kind `kind % 4` ([`SEARCH_KINDS`]) from state `x`.
    fn search(&self, kind: u64, x: &mut u64, settled_run: bool) -> Result<(), String> {
        let since = Instant::now();
        *x = splitmix(*x);
        let started = self.next_batch.load(Ordering::Relaxed).min(self.batches());
        if started == 0 {
            return Ok(());
        }
        let b = *x % started;
        let rig = self.rig_of(b);
        let mut q = Query {
            top_k: self.c.search_top_k,
            ..Query::default()
        };
        // A real query's title and vector are of the same query: `x` picks both.
        let text = |x: &mut u64| TextQuery {
            text: match self.real.as_ref().and_then(|r| r.query_text(*x)) {
                Some(title) => title.to_string(),
                None => (0..1 + *x % 3)
                    .map(|_| self.data.word(x))
                    .collect::<Vec<_>>()
                    .join(" "),
            },
            fields: vec![FieldBoost {
                field_id: BODY,
                boost: 1.0,
            }],
        };
        let vector = |x: &mut u64| self.vector_query(rig, x);
        match kind % 4 {
            0 => q.text = Some(text(x)),
            1 => q.vector = Some(vector(x)),
            2 => {
                q.text = Some(text(x));
                q.vector = Some(vector(x));
            }
            _ => {
                q.filter = Some(Filter::Eq {
                    field_id: COHORT,
                    value: FilterValue::Int(b as i64),
                });
                q.top_k = self.c.batch_docs as usize;
            }
        }
        let (viewing, view) = (Instant::now(), rig.shard.search_view());
        let viewed = viewing.elapsed();
        let results = match rig.searcher.search(&view, &q) {
            Ok(r) => r,
            Err(SearchError::IndexNotReady { .. }) => return Ok(()),
            Err(e) => return Err(format!("search {q:?}: {e}")),
        };
        drop(view);
        add(&self.n.searches, 1);
        let hits = self.check_hits(rig, &results.hits, &results.freshness, settled_run);
        self.note_slow(kind, since.elapsed(), viewed, &results.timings);
        if q.filter.is_none() {
            return Ok(());
        }
        let f = results.freshness;
        let horizon = f.indexed_seq.min(f.visibility_seq);
        for d in self.docs_of(b) {
            let s = self.state(d).load(Ordering::Acquire);
            if !settled(s) || seq(s) > horizon {
                continue;
            }
            add(&self.n.search_checked, 1);
            if s & DELETED == 0 && !hits.contains(&(d, seq(s))) {
                add(&self.n.search_misses, 1);
            }
        }
        Ok(())
    }

    fn vector_query(&self, rig: &ShardRig, x: &mut u64) -> VectorQuery {
        VectorQuery {
            index: rig.index.clone(),
            vector: match &self.real {
                Some(r) => r.query(*x).to_vec(),
                None => self.data.vector(x),
            },
            nprobe: None,
        }
    }

    /// Vector searches of `large_search_top_k` until `done`, timed into `large_lat`; their hits
    /// are not checked.
    fn large_searcher(&self, t: usize, done: &AtomicBool) -> Result<(), String> {
        let mut x = self.c.seed ^ (t as u64 + 1) << 16;
        while !done.load(Ordering::Relaxed) {
            x = splitmix(x);
            let started = self.next_batch.load(Ordering::Relaxed).min(self.batches());
            if started == 0 {
                std::thread::yield_now();
                continue;
            }
            let rig = self.rig_of(x % started);
            let q = Query {
                top_k: self.c.large_search_top_k,
                vector: Some(self.vector_query(rig, &mut x)),
                ..Query::default()
            };
            let since = Instant::now();
            match rig.searcher.search(&rig.shard.search_view(), &q) {
                Ok(_) => {
                    self.large_lat.push(t, since);
                    add(&self.n.large_searches, 1);
                }
                Err(SearchError::IndexNotReady { .. }) => std::thread::yield_now(),
                Err(e) => return Err(format!("large search {q:?}: {e}")),
            }
        }
        Ok(())
    }

    fn note_slow(&self, kind: u64, total: Duration, view: Duration, t: &SearchTimings) {
        if self.c.slow_search_s <= 0.0 || total.as_secs_f64() < self.c.slow_search_s {
            return;
        }
        let phases = [
            total,
            view,
            t.turn_wait,
            t.filter,
            t.text,
            t.vector,
            t.exclusion_runs,
            t.total,
        ];
        add(&self.n.slow_searches, 1);
        let mut line = format!(
            "soak slow search: at_s={:.3} kind={}",
            self.started.elapsed().as_secs_f64(),
            SEARCH_KINDS[(kind % 4) as usize]
        );
        for ((name, d), sum) in SLOW_PHASES.iter().zip(phases).zip(&self.n.slow_micros) {
            add(sum, d.as_micros() as u64);
            line += &format!(" {name}_ms={:.1}", d.as_secs_f64() * 1e3);
        }
        eprintln!("{line}");
    }

    fn append(
        &self,
        t: usize,
        rt: &tokio::runtime::Runtime,
        rig: &ShardRig,
        op: String,
        batch: Vec<RecordBody>,
    ) -> Result<Ack, String> {
        let since = Instant::now();
        let ack = rt
            .block_on(rig.shard.append_batch(op.clone().into_bytes(), batch))
            .map_err(|e| format!("{op}: {e}"))?;
        self.commit_lat.push(t, since);
        Ok(ack)
    }

    /// Settles the Delete jobs of `pending` (target Batches) that completed.
    fn poll_jobs(&self, pending: &mut Vec<u64>) {
        pending.retain(|&target| {
            let pin = self.rig_of(target).shard.pin();
            let m = pin.manifest();
            if !m.visibility.completed_jobs.contains(&(target + 1)) {
                return true;
            }
            let at = m.derived_checkpoints.visibility_seq;
            for d in self.docs_of(target) {
                let s = self.state(d).load(Ordering::Relaxed);
                self.state(d)
                    .store(pack(at, version(s), DELETED), Ordering::Release);
            }
            add(&self.n.delete_jobs, 1);
            false
        });
    }

    fn writer(&self, t: usize) -> Result<(), String> {
        let c = self.c;
        let rt = tokio::runtime::Builder::new_current_thread()
            .build()
            .map_err(|e| e.to_string())?;
        let mut x = c.seed ^ (t as u64 + 1) << 40;
        let (mut own, mut pending, mut new) = (Vec::new(), Vec::new(), 0u64);
        loop {
            self.poll_jobs(&mut pending);
            let b = self.next_batch.fetch_add(1, Ordering::Relaxed);
            if b >= self.batches() {
                break;
            }
            let rig = self.rig_of(b);
            let batch = self
                .docs_of(b)
                .map(|d| self.put(d, 1))
                .collect::<Result<_, _>>()?;
            let ack = self.append(t, &rt, rig, format!("b{b}"), batch)?;
            rig.batches.lock().unwrap().insert(ack.first_seq, b);
            for (i, d) in self.docs_of(b).enumerate() {
                // Release: a reader that sees the state reads after the ack.
                let s = pack(ack.first_seq + 1 + i as u64, 1, 0);
                self.state(d).store(s, Ordering::Release);
            }
            let count = self.docs_of(b).count() as u64;
            add(&self.n.docs_acked, count);
            add(&rig.acked_docs, count);
            own.push(b);
            new += 1;
            if c.rewrite_every > 0 && new.is_multiple_of(c.rewrite_every) {
                x = splitmix(x);
                let target = own[(x % own.len() as u64) as usize];
                let rig = self.rig_of(target);
                let (mut next, mut batch) = (Vec::new(), Vec::new());
                for d in self.docs_of(target) {
                    let s = self.state(d).load(Ordering::Relaxed);
                    x = splitmix(x);
                    let (v, deleted) = if s & DELETED == 0 && x.is_multiple_of(3) {
                        batch.push(RecordBody::DeleteById { pk: pk(d) });
                        (version(s), DELETED)
                    } else {
                        batch.push(self.put(d, version(s) + 1)?);
                        (version(s) + 1, 0)
                    };
                    self.state(d).store(s | IN_FLIGHT, Ordering::Release);
                    next.push((d, v, deleted));
                }
                let ack = self.append(t, &rt, rig, format!("r{b}"), batch)?;
                rig.batches.lock().unwrap().insert(ack.first_seq, target);
                for (i, (d, v, deleted)) in next.into_iter().enumerate() {
                    let s = pack(ack.first_seq + 1 + i as u64, v, deleted);
                    self.state(d).store(s, Ordering::Release);
                }
                add(&self.n.rewrites_acked, 1);
            }
            if c.delete_every > 0 && new.is_multiple_of(c.delete_every) {
                x = splitmix(x);
                let target = own.swap_remove((x % own.len() as u64) as usize);
                for d in self.docs_of(target) {
                    self.state(d).fetch_or(IN_FLIGHT, Ordering::Release);
                }
                let filter = Filter::Eq {
                    field_id: COHORT,
                    value: FilterValue::Int(target as i64),
                };
                let shard = &self.rig_of(target).shard;
                rt.block_on(submit_delete_job(shard, self.engine, target + 1, &filter))
                    .map_err(|e| format!("delete job of Batch {target}: {e}"))?;
                pending.push(target);
            }
        }
        let appended = self.started.elapsed().as_micros() as u64;
        self.n
            .appended_micros
            .fetch_max(appended, Ordering::Relaxed);
        let deadline = Instant::now() + c.settle_timeout;
        while !pending.is_empty() {
            if Instant::now() > deadline {
                return Err(format!(
                    "Delete jobs of Batches {pending:?} did not complete"
                ));
            }
            std::thread::sleep(Duration::from_millis(5));
            self.poll_jobs(&mut pending);
        }
        Ok(())
    }

    fn reader(&self, t: usize, done: &AtomicBool) -> Result<(), String> {
        let mut x = self.c.seed ^ (t as u64 + 1) << 32;
        while !done.load(Ordering::Relaxed) {
            x = splitmix(x);
            let started =
                (self.next_batch.load(Ordering::Relaxed) * self.c.batch_docs).min(self.c.docs);
            if started == 0 {
                std::thread::yield_now();
                continue;
            }
            let doc = x % started;
            // Acquire: pairs with the writer's Release after each ack.
            let before = self.state(doc).load(Ordering::Acquire);
            if !settled(before) {
                std::thread::yield_now();
                continue;
            }
            let since = Instant::now();
            let got = self.get(doc)?;
            self.get_lat.push(t, since);
            if self.state(doc).load(Ordering::Acquire) != before {
                continue; // rewritten during the read: either answer is allowed
            }
            // A real vector is a random read of base.fbin, more I/O than the get's own: the
            // readers judge the payload (its version included) and the final pass the vector.
            self.verify_get(doc, before, got, self.real.is_none());
        }
        Ok(())
    }

    fn searcher(&self, t: usize, done: &AtomicBool) -> Result<(), String> {
        let mut x = self.c.seed ^ (t as u64 + 1) << 24;
        let mut kind = t as u64;
        while !done.load(Ordering::Relaxed) {
            let since = Instant::now();
            self.search(kind, &mut x, false)?;
            self.search_lat.push(t, since);
            self.kind_lat[(kind % 4) as usize].push(t, since);
            kind += 1;
        }
        Ok(())
    }

    /// Waits until every Shard's indexes and visibility generation cover all it committed, the
    /// trainer installed a Codebook if the run holds a training sample (its first pass can come
    /// after a fast host's whole run: thoth-ng-k5z2), and every Segment's lists are of the
    /// installed Codebook (a retrain near the end of ingest rebuilds them after it: ADR-0011's
    /// "work left after ingest"), calling `tick` every `tick_interval` meanwhile.
    fn settle(&self, tick: &mut dyn FnMut() -> Result<(), String>) -> Result<(), String> {
        let deadline = Instant::now() + self.c.settle_timeout;
        let mut last = Instant::now();
        let trains = self.c.docs >= u64::from(self.engine.vector.training_sample_vectors);
        for rig in &self.rigs {
            let committed = rig.shard.committed_seq();
            let def = rig.index.definition().definition_id;
            loop {
                let pin = rig.shard.pin();
                let m = pin.manifest();
                let suffix = rig
                    .index
                    .codebook()
                    .map_err(|e| format!("installed Codebook: {e}"))?
                    .map(|cb| thoth_engine::manifest::ivf_lists_suffix(cb.version()));
                let stale = m
                    .segments
                    .iter()
                    .filter(|s| {
                        suffix.as_ref().is_some_and(|suffix| {
                            !s.indexes.iter().any(|i| {
                                i.definition_id == def
                                    && i.files.iter().any(|f| f.ends_with(suffix))
                            })
                        })
                    })
                    .count();
                let untrained = trains && suffix.is_none();
                if m.segment_coverage() >= committed
                    && m.derived_checkpoints.visibility_seq >= committed
                    && stale == 0
                    && !untrained
                {
                    break;
                }
                if Instant::now() > deadline {
                    return Err(format!(
                        "indexes reached Seq {} and visibility Seq {} of {committed}, {stale} \
                         Segments' lists not of the installed Codebook (none installed: \
                         {untrained}), within {:?}",
                        m.segment_coverage(),
                        m.derived_checkpoints.visibility_seq,
                        self.c.settle_timeout
                    ));
                }
                std::thread::sleep(Duration::from_millis(10));
                if last.elapsed() >= self.c.tick_interval {
                    last = Instant::now();
                    tick()?;
                }
            }
        }
        Ok(())
    }

    /// Recall@10 of [`RECALL_QUERIES`] fresh queries over every trained Shard, merged by
    /// distance, against [`exact_nearest`] over the live documents, and how long the latter
    /// took. Waits first until no Segment is searched exactly: a Codebook's install leaves the
    /// Segments built before it to be rebuilt, and recall is the index's, not the exact scan's.
    fn recall_at_10(&self) -> Result<(f64, f64), String> {
        const K: usize = 10;
        let mut x = self.c.seed ^ 0x2EC4_11A7;
        let queries: Vec<Vec<f32>> = (0..RECALL_QUERIES as u64)
            .map(|i| match &self.real {
                Some(r) => r.query(i).to_vec(),
                None => self.data.vector(&mut x),
            })
            .collect();
        let rigs: Vec<&ShardRig> = (self.rigs.iter()).filter(|r| r.trained()).collect();
        let search = |rig: &ShardRig, q: &[f32]| {
            (rig.index.search(&rig.shard.search_view(), q, K))
                .map_err(|e| format!("recall query: {e}"))
        };
        let deadline = Instant::now() + self.c.settle_timeout;
        for rig in &rigs {
            while search(rig, &queries[0])?.exact_segments > 0 {
                if Instant::now() > deadline {
                    return Err(format!(
                        "Segments still searched exactly after {:?}",
                        self.c.settle_timeout
                    ));
                }
                std::thread::sleep(Duration::from_millis(10));
            }
        }
        let mut found = Vec::new();
        for q in &queries {
            let mut hits = Vec::new();
            for rig in &rigs {
                for (key, d) in search(rig, q)?.hits {
                    let doc = self
                        .doc_of(rig, key.put_seq)
                        .ok_or("a recall hit on no Batch")?;
                    hits.push((d, doc));
                }
            }
            hits.sort_by(|a, b| a.0.total_cmp(&b.0));
            found.push(hits.into_iter().take(K).map(|h| h.1).collect());
        }
        let started = Instant::now();
        let truth = exact_nearest(&queries, self.c.docs, K, |doc| {
            let s = self.state(doc).load(Ordering::Relaxed);
            (s & DELETED == 0).then(|| self.vector(doc, version(s)))
        });
        Ok((recall(&found, &truth), started.elapsed().as_secs_f64()))
    }

    /// Bytes the harness holds besides the per-document model, which the baseline includes.
    fn harness_bytes(&self) -> u64 {
        // A BTreeMap entry of two u64s, with node overhead.
        let entries: usize = self
            .rigs
            .iter()
            .map(|n| n.batches.lock().unwrap().len())
            .sum();
        entries as u64 * 32
    }
}

fn csv_header(shards: u32) -> String {
    let mut cols = [
        "tick",
        "elapsed_s",
        "docs_acked",
        "rewrites_acked",
        "delete_jobs",
        "gets",
        "searches",
        "committed_seq",
        "pk_stall_seconds",
        "get_p99_s",
        "search_p99_s",
        "commit_p99_s",
        "resident_bytes",
        "harness_bytes",
        "engine_resident_bytes",
        "unaccounted_bytes",
        "heap_in_use_bytes",
        "cpu_total_cores",
        "disk_read_bytes_per_s",
        "disk_write_bytes_per_s",
        "fs_read_bytes_per_get",
        "fs_read_bytes_per_search",
    ]
    .map(String::from)
    .to_vec();
    for p in Pool::ALL {
        cols.push(format!("pool_{}_bytes", p.name()));
        cols.push(format!("pool_{}_budget_bytes", p.name()));
    }
    for g in GROUPS {
        cols.push(format!("cpu_{g}_cores"));
    }
    for g in GROUPS {
        cols.push(format!("fs_read_{g}_bytes_per_s"));
        cols.push(format!("fs_write_{g}_bytes_per_s"));
    }
    for g in GROUPS {
        cols.push(format!("fs_syncs_{g}_per_s"));
    }
    cols.push("fs_pack_opens_per_s".into());
    for k in KINDS {
        cols.push(format!("derived_read_{k}_bytes_per_s"));
        cols.push(format!("derived_write_{k}_bytes_per_s"));
    }
    for (col, _, _) in ENGINE_RATES {
        cols.push(col.into());
    }
    for p in CACHED {
        cols.push(format!("cache_{}_hit_ratio", p.name()));
        cols.push(format!("cache_{}_misses_per_s", p.name()));
    }
    cols.extend(THROTTLE_COLUMNS.map(String::from));
    cols.push("data_bytes".into());
    for k in SEARCH_KINDS {
        cols.push(format!("search_{k}_p99_s"));
    }
    cols.push("search_turn_wait_p99_s".into());
    cols.extend(CODEBOOK_COLUMNS.map(String::from));
    // Empty until the last row, after the run.
    cols.push("recall_at_10".into());
    for (col, _) in SHARD_COLUMNS {
        cols.extend((1..=shards).map(|n| format!("{col}_shard{n}")));
    }
    for (col, _) in QUERY_COLUMNS {
        cols.extend(HoldKind::NAMES.map(|k| format!("query_{k}_{col}")));
    }
    for k in SEARCH_KINDS {
        cols.push(format!("search_{k}_p50_s"));
    }
    cols.extend(HOST_COLUMNS.map(String::from));
    // 1 on the ticks after ingest that `linger` adds.
    cols.push("lingering".into());
    cols.extend(CLAUSE_COLUMNS.map(String::from));
    // `large_search_threads`' searches so far and their p99 over the tick (thoth-ng-8x1c).
    cols.extend(["large_searches", "large_search_p99_s"].map(String::from));
    cols.join(",")
}

/// The search clauses over the tick (a hybrid search runs one of each; thoth-ng-o1qu), last so
/// the columns before keep their places: each kind's runs per second, then per run its mean
/// wall and CPU time (its thread's and the rerank readers' that helped it; 0 where the
/// platform has no thread clock) and work.
const CLAUSE_COLUMNS: [&str; 16] = [
    "text_clauses_per_s",
    "text_clause_wall_ms",
    "text_clause_cpu_ms",
    "text_blocks_decoded_per_clause",
    "text_blocks_skipped_per_clause",
    "vector_clauses_per_s",
    "vector_clause_wall_ms",
    "vector_clause_cpu_ms",
    "vector_lists_probed_per_clause",
    "vector_codes_scored_per_clause",
    "vector_rerank_candidates_per_clause",
    "vector_rerank_pack_bytes_per_clause",
    "vector_caller_shares_per_clause",
    "vector_reader_shares_per_clause",
    // Wall ms per second the searches spent taking exclusion runs (thoth-ng-o1qu.6).
    "search_exclusion_run_ms_per_s",
    // Wall ms per second in thoth-trim's malloc_trim (Linux glibc; thoth-ng-hgf0).
    "malloc_trim_ms_per_s",
];

/// The counters behind [`CLAUSE_COLUMNS`]: the text clauses' runs, wall and CPU µs, blocks
/// decoded and blocks held, then the vector clauses' runs, wall and CPU µs and work.
fn clause_counters(snap: &MetricsSnapshot) -> [u64; CLAUSE_COLUMNS.len()] {
    use search_names::*;
    let c = |name: &str, labels: &[(&str, &str)]| snap.counter(name, labels).unwrap_or(0);
    let (t, v) = ([("clause", "text")], [("clause", "vector")]);
    [
        c(CLAUSES, &t),
        c(CLAUSE_WALL_MICROS, &t),
        c(CLAUSE_CPU_MICROS, &t),
        c(TEXT_BLOCKS_DECODED, &[]),
        c(TEXT_BLOCKS, &[]),
        c(CLAUSES, &v),
        c(CLAUSE_WALL_MICROS, &v),
        c(CLAUSE_CPU_MICROS, &v),
        c(VECTOR_LISTS_PROBED, &[]),
        c(VECTOR_CODES_SCORED, &[]),
        c(VECTOR_RERANK_CANDIDATES, &[]),
        c(VECTOR_RERANK_BYTES, &[]),
        c(VECTOR_SHARES, &[("by", "caller")]),
        c(VECTOR_SHARES, &[("by", "reader")]),
        c(EXCLUSION_RUN_MICROS, &[]),
        c(metric_names::MALLOC_TRIM_MICROS, &[]),
    ]
}

/// The host's clock (MHz over the online CPUs), its thermal throttle counters' growth over the
/// tick, and the process's open fds ([`Host`]); empty where the platform does not report them,
/// and at tick 0. Last, so the columns before keep their places.
const HOST_COLUMNS: [&str; 4] = [
    "cpu_mhz_mean",
    "cpu_mhz_min",
    "cpu_throttle_events",
    "open_fds",
];

/// The Engine's trainer (ADR-0015): the drift gauge of the soak's vector definition, and the
/// lowest and highest Codebook version the Shards' manifests name (0 for none): equal once
/// every install across the Shards has landed.
const CODEBOOK_COLUMNS: [&str; 3] = [
    "vector_drift",
    "codebook_version_min",
    "codebook_version_max",
];

/// The soak's query kinds: BM25, ANN, both fused, and a filter check.
const SEARCH_KINDS: [&str; 4] = ["text", "vector", "hybrid", "filter"];

/// The ingest throttle over every Shard (ADR-0007): the largest lag, the Shards throttled, the
/// lowest factor among the throttled Shards (1 when none is; above 1 while a cap rises) and the
/// total throttled time; then what the lag waits on: the largest coverage lag (Segments and
/// visibility, no Delete jobs), the Delete jobs pending and the largest visibility lag in Seqs;
/// and the capacity estimates summed.
const THROTTLE_COLUMNS: [&str; 8] = [
    "ingest_lag_max_s",
    "ingest_throttled_shards",
    "ingest_throttle_factor_min",
    "ingest_throttled_seconds",
    "ingest_coverage_lag_max_s",
    "delete_jobs_pending",
    "visibility_lag_seqs_max",
    "ingest_capacity_seqs_per_s",
];

/// The ingest throttle per Shard, last so the columns before keep their places: each column
/// once per Shard `1..=shards` as `ingest_lag_s_shard1`, ..., from its gauge.
const SHARD_COLUMNS: [(&str, &str); 3] = [
    ("ingest_lag_s", metric_names::INGEST_LAG_SECONDS),
    (
        "ingest_throttle_factor",
        metric_names::INGEST_THROTTLE_FACTOR,
    ),
    ("ingest_capacity_seqs_per_s", metric_names::INGEST_CAPACITY),
];

/// The query pool by kind (thoth-ng-ds2.61, ds2.62), after the per-Shard columns so those keep
/// their places: each column once per [`HoldKind::NAMES`] as `query_skip_tables_bytes`, ...
/// Bytes now and their peak, then holds, holds over the budget, their overshoot summed and
/// largest, and the entries the kind's holds evicted, all since the Engine opened.
const QUERY_COLUMNS: [(&str, &str); 7] = [
    ("bytes", QUERY_KIND_BYTES),
    ("peak_bytes", QUERY_KIND_PEAK),
    ("holds", QUERY_HOLDS),
    ("over_budget", QUERY_OVER_BUDGET),
    ("overshoot_bytes", QUERY_OVERSHOOT),
    ("overshoot_max_bytes", QUERY_OVERSHOOT_MAX),
    ("evicted_bytes", QUERY_EVICTED),
];

/// [`QUERY_COLUMNS`] from `snap`.
fn query_row(snap: &MetricsSnapshot) -> impl Iterator<Item = String> + '_ {
    QUERY_COLUMNS.into_iter().flat_map(move |(_, name)| {
        HoldKind::NAMES.into_iter().map(move |k| {
            let labels = [("kind", k)];
            let counter = || snap.counter(name, &labels).map(|c| c as f64);
            let value = snap.gauge(name, &labels).or_else(counter);
            value.unwrap_or(0.0).to_string()
        })
    })
}

/// [`SHARD_COLUMNS`] from `snap`, for Shards `1..=shards` as `run` opens them.
fn shard_row(snap: &MetricsSnapshot, shards: u32) -> impl Iterator<Item = String> + '_ {
    SHARD_COLUMNS.into_iter().flat_map(move |(_, gauge)| {
        (1..=shards).map(move |shard_id| {
            let label = ShardIdentity {
                tenant_id: 1,
                collection_id: 1,
                shard_id,
            }
            .label();
            let value = snap.gauge(gauge, &[("shard", label.as_str())]);
            value.unwrap_or(0.0).to_string()
        })
    })
}

/// [`THROTTLE_COLUMNS`] from `snap`, for Shards `1..=shards` as `run` opens them.
fn throttle_row(snap: &MetricsSnapshot, shards: u32) -> [String; 8] {
    let (mut lag, mut throttled, mut factor, mut millis) = (0f64, 0f64, f64::INFINITY, 0u64);
    let (mut coverage, mut jobs, mut visibility, mut capacity) = (0f64, 0f64, 0f64, 0f64);
    for shard_id in 1..=shards {
        let label = ShardIdentity {
            tenant_id: 1,
            collection_id: 1,
            shard_id,
        }
        .label();
        let labels = [("shard", label.as_str())];
        let gauge = |name| snap.gauge(name, &labels).unwrap_or(0.0);
        lag = lag.max(gauge(metric_names::INGEST_LAG_SECONDS));
        coverage = coverage.max(gauge(metric_names::INGEST_COVERAGE_LAG_SECONDS));
        jobs += gauge(metric_names::DELETE_JOBS_PENDING);
        visibility = visibility.max(gauge(metric_names::VISIBILITY_LAG));
        capacity += gauge(metric_names::INGEST_CAPACITY);
        // Over the throttled Shards alone: an unthrottled one's 1 would hide a rising cap's > 1.
        if gauge(metric_names::INGEST_THROTTLED) == 1.0 {
            throttled += 1.0;
            factor = factor.min(gauge(metric_names::INGEST_THROTTLE_FACTOR));
        }
        millis += snap
            .counter(metric_names::INGEST_THROTTLED_MILLIS, &labels)
            .unwrap_or(0);
    }
    [
        lag.to_string(),
        throttled.to_string(),
        if throttled > 0.0 { factor } else { 1.0 }.to_string(),
        (millis as f64 / 1000.0).to_string(),
        coverage.to_string(),
        jobs.to_string(),
        visibility.to_string(),
        capacity.to_string(),
    ]
}

/// Engine counters reported per second: column, counter, scale.
const ENGINE_RATES: [(&str, &str, f64); 9] = [
    ("log_syncs_per_s", metric_names::SYNCS, 1.0),
    ("log_sync_seconds_per_s", metric_names::SYNC_MICROS, 1e-6),
    ("log_seals_per_s", metric_names::SEALS, 1.0),
    ("compaction_runs_per_s", metric_names::COMPACTION_RUNS, 1.0),
    (
        "compaction_bytes_in_per_s",
        metric_names::COMPACTION_BYTES_IN,
        1.0,
    ),
    (
        "compaction_bytes_out_per_s",
        metric_names::COMPACTION_BYTES_OUT,
        1.0,
    ),
    ("segment_merges_per_s", derived_names::SEGMENT_MERGES, 1.0),
    (
        "index_spill_runs_per_s",
        search_names::INDEX_SPILL_RUNS,
        1.0,
    ),
    (
        "vector_exact_scans_per_s",
        thoth_engine::vector::EXACT_SCANS,
        1.0,
    ),
];

/// The pools whose caches count hits and misses.
const CACHED: [Pool; 8] = [
    Pool::BlockCache,
    Pool::BlockDirCache,
    Pool::FrameTableCache,
    Pool::ProjectionCache,
    Pool::LexiconCache,
    Pool::FilterCache,
    Pool::AnnCache,
    Pool::Query,
];

/// Cumulative values at the previous tick, which per-tick rates are taken against.
struct Totals {
    at: Instant,
    usage: Usage,
    fs_read: [u64; GROUPS.len()],
    fs_written: [u64; GROUPS.len()],
    fs_syncs: [u64; GROUPS.len()],
    pack_opens: u64,
    derived_read: [u64; KINDS.len()],
    derived_written: [u64; KINDS.len()],
    /// [`ENGINE_RATES`], then each [`CACHED`] pool's hits and misses.
    counters: Vec<u64>,
    clauses: [u64; CLAUSE_COLUMNS.len()],
    gets: u64,
    searches: u64,
    host: Host,
}

impl Totals {
    fn now(snap: &MetricsSnapshot, io: &FsIo, gets: u64, searches: u64) -> Self {
        let counter = |name: &str, labels: &[(&str, &str)]| snap.counter(name, labels).unwrap_or(0);
        let mut counters: Vec<u64> = ENGINE_RATES
            .iter()
            .map(|(_, n, _)| counter(n, &[]))
            .collect();
        for p in CACHED {
            counters.push(counter(CACHE_HITS, &[("pool", p.name())]));
            counters.push(counter(CACHE_MISSES, &[("pool", p.name())]));
        }
        Self {
            at: Instant::now(),
            usage: usage(),
            fs_read: io.read_bytes(),
            fs_written: io.written_bytes(),
            fs_syncs: io.syncs(),
            pack_opens: io.pack_opens(),
            derived_read: io.derived_read_bytes(),
            derived_written: io.derived_written_bytes(),
            counters,
            clauses: clause_counters(snap),
            gets,
            searches,
            host: host(),
        }
    }

    /// The [`CLAUSE_COLUMNS`].
    fn clause_columns(&self, prev: &Totals) -> [String; CLAUSE_COLUMNS.len()] {
        let secs = self.at.duration_since(prev.at).as_secs_f64().max(1e-9);
        let d: Vec<f64> = (self.clauses.iter().zip(&prev.clauses))
            .map(|(a, b)| a.saturating_sub(*b) as f64)
            .collect();
        let per = |runs: f64, x: f64| if runs == 0.0 { 0.0 } else { x / runs };
        let (text, vector) = (d[0], d[5]);
        [
            text / secs,
            per(text, d[1]) / 1e3,
            per(text, d[2]) / 1e3,
            per(text, d[3]),
            per(text, d[4] - d[3]),
            vector / secs,
            per(vector, d[6]) / 1e3,
            per(vector, d[7]) / 1e3,
            per(vector, d[8]),
            per(vector, d[9]),
            per(vector, d[10]),
            per(vector, d[11]),
            per(vector, d[12]),
            per(vector, d[13]),
            d[14] / secs / 1e3,
            d[15] / secs / 1e3,
        ]
        .map(|x| x.to_string())
    }

    /// The [`HOST_COLUMNS`].
    fn host_columns(&self, prev: &Totals) -> [String; HOST_COLUMNS.len()] {
        let (h, p) = (&self.host, &prev.host);
        let throttled = h.throttle_count.zip(p.throttle_count);
        [
            h.cpu_mhz.map(|m| m.0.to_string()),
            h.cpu_mhz.map(|m| m.1.to_string()),
            throttled.map(|(now, then)| now.saturating_sub(then).to_string()),
            h.open_fds.map(|n| n.to_string()),
        ]
        .map(Option::unwrap_or_default)
    }

    /// The columns after the pools', then those [`csv_header`] puts before the pools, which
    /// `row` gets in that order.
    fn rates(&self, prev: &Totals) -> (Vec<String>, Vec<String>) {
        let secs = self.at.duration_since(prev.at).as_secs_f64().max(1e-9);
        let rate = |now: u64, then: u64| (now.saturating_sub(then) as f64 / secs).to_string();
        let per = |bytes: u64, ops: u64| (bytes as f64 / ops.max(1) as f64).to_string();
        let (u, p) = (&self.usage, &prev.usage);
        let reads = |g: &str| {
            let i = GROUPS.iter().position(|x| *x == g).expect("a group");
            self.fs_read[i].saturating_sub(prev.fs_read[i])
        };
        let before = vec![
            u.heap_in_use_bytes.to_string(),
            ((u.cpu_seconds - p.cpu_seconds).max(0.0) / secs).to_string(),
            rate(u.disk_read_bytes, p.disk_read_bytes),
            rate(u.disk_written_bytes, p.disk_written_bytes),
            per(reads("reader"), self.gets.saturating_sub(prev.gets)),
            per(
                reads("searcher"),
                self.searches.saturating_sub(prev.searches),
            ),
        ];
        // An exited thread takes its CPU time out of its group: clamp at zero.
        let mut after: Vec<String> = (0..GROUPS.len())
            .map(|i| {
                ((u.group_cpu_seconds[i] - p.group_cpu_seconds[i]).max(0.0) / secs).to_string()
            })
            .collect();
        for i in 0..GROUPS.len() {
            after.push(rate(self.fs_read[i], prev.fs_read[i]));
            after.push(rate(self.fs_written[i], prev.fs_written[i]));
        }
        for i in 0..GROUPS.len() {
            after.push(rate(self.fs_syncs[i], prev.fs_syncs[i]));
        }
        after.push(rate(self.pack_opens, prev.pack_opens));
        for i in 0..KINDS.len() {
            after.push(rate(self.derived_read[i], prev.derived_read[i]));
            after.push(rate(self.derived_written[i], prev.derived_written[i]));
        }
        let delta: Vec<u64> = self
            .counters
            .iter()
            .zip(&prev.counters)
            .map(|(a, b)| a.saturating_sub(*b))
            .collect();
        for (d, (_, _, scale)) in delta.iter().zip(ENGINE_RATES) {
            after.push((*d as f64 * scale / secs).to_string());
        }
        for hm in delta[ENGINE_RATES.len()..].chunks(2) {
            let lookups = hm[0] + hm[1];
            let ratio = if lookups == 0 {
                0.0
            } else {
                hm[0] as f64 / lookups as f64
            };
            after.push(ratio.to_string());
            after.push((hm[1] as f64 / secs).to_string());
        }
        (before, after)
    }
}

/// Spawns a thread named for the per-thread-group CPU and I/O columns ([`GROUPS`]).
fn spawn_named<'s, F>(
    scope: &'s std::thread::Scope<'s, '_>,
    name: String,
    f: F,
) -> std::thread::ScopedJoinHandle<'s, Result<(), String>>
where
    F: FnOnce() -> Result<(), String> + Send + 's,
{
    std::thread::Builder::new()
        .name(name)
        .spawn_scoped(scope, f)
        .expect("spawn a soak thread")
}

/// A thread due every [`STALL_TICK`] that logs `soak stall: at_s= late_ms=` when it wakes
/// [`STALL_LATE`] or more after it was due (`at_s` when it was due, on the CSV's clock), so a
/// stall of the whole process shows in the log without a profile (thoth-ng-hgf0). It neither
/// allocates nor faults while it ticks, so a lock only the busy threads take does not delay it.
/// Stops when dropped.
struct StallWatch {
    stop: Arc<AtomicBool>,
    thread: Option<std::thread::JoinHandle<()>>,
}

const STALL_TICK: Duration = Duration::from_millis(10);
const STALL_LATE: Duration = Duration::from_millis(100);

impl StallWatch {
    fn start(started: Instant) -> Self {
        let stop = Arc::new(AtomicBool::new(false));
        let stopped = Arc::clone(&stop);
        let thread = std::thread::Builder::new()
            .name("soak-stall".into())
            .spawn(move || {
                let mut due = Instant::now() + STALL_TICK;
                while !stopped.load(Ordering::Relaxed) {
                    std::thread::sleep(due.saturating_duration_since(Instant::now()));
                    let woke = Instant::now();
                    if let Some(late) = late_by(due, woke, STALL_LATE) {
                        eprintln!(
                            "soak stall: at_s={:.3} late_ms={:.0}",
                            due.duration_since(started).as_secs_f64(),
                            late.as_secs_f64() * 1e3
                        );
                    }
                    due = woke + STALL_TICK;
                }
            })
            .expect("spawn the stall watch");
        Self {
            stop,
            thread: Some(thread),
        }
    }
}

impl Drop for StallWatch {
    fn drop(&mut self) {
        self.stop.store(true, Ordering::Relaxed);
        if let Some(t) = self.thread.take() {
            let _ = t.join();
        }
    }
}

/// How late a tick due at `due` woke at `woke`, if by `threshold` or more.
fn late_by(due: Instant, woke: Instant, threshold: Duration) -> Option<Duration> {
    Some(woke.saturating_duration_since(due)).filter(|late| *late >= threshold)
}

/// Runs the workload against new Shards under `dir`, writing CSV rows to `csv`.
pub fn run(
    fs: Arc<dyn Fs>,
    dir: &Path,
    engine: EngineConfig,
    c: &SoakConfig,
    telemetry: &Telemetry,
    csv: &mut dyn Write,
) -> Result<Report, String> {
    let started = Instant::now();
    let _stalls = StallWatch::start(started);
    let fs = CountingFs::new(fs);
    let io = fs.io();
    let fs: Arc<dyn Fs> = Arc::new(fs);
    let w = |e: std::io::Error| e.to_string();
    writeln!(csv, "{}", csv_header(c.shards)).map_err(w)?;
    let budgets: Vec<u64> = Pool::ALL.iter().map(|p| p.budget_bytes(&engine)).collect();
    // The model is written through before the baseline, so the baseline holds it whole.
    let state: Vec<AtomicU64> = (0..c.docs).map(|_| AtomicU64::new(0)).collect();
    let data = Dataset::new(
        c.seed,
        c.vocab_size,
        c.zipf_s,
        c.vector_dims,
        c.vector_latent_dims,
    );
    let real = (c.real.as_ref())
        .map(|r| RealSet::open(r, c.docs, c.vector_dims))
        .transpose()?;
    let baseline = resident_bytes().unwrap_or(0);
    // The harness's heap too (the model, the real set's line index): ~450 MB at 20M real docs,
    // which read as heap beyond the pools (thoth-ng-rtl).
    let heap_baseline = usage().heap_in_use_bytes;
    let row0: Vec<String> = csv_header(c.shards)
        .split(',')
        .map(|col| match col {
            "resident_bytes" => baseline.to_string(),
            "heap_in_use_bytes" => heap_baseline.to_string(),
            host if HOST_COLUMNS.contains(&host) => String::new(),
            budget if budget.ends_with("_budget_bytes") => {
                let pool = Pool::ALL
                    .iter()
                    .position(|p| col == format!("pool_{}_budget_bytes", p.name()));
                budgets[pool.expect("every budget column is a pool's")].to_string()
            }
            _ => "0".into(),
        })
        .collect();
    writeln!(csv, "{}", row0.join(",")).map_err(w)?;

    let rigs = telemetry.in_scope(|| -> Result<Vec<ShardRig>, String> {
        record_pool_budgets(&engine);
        let e = Engine::open(&dir.join("directories"), engine.clone())
            .map_err(|e| format!("open Engine: {e}"))?;
        (0..c.shards)
            .map(|i| {
                let identity = ShardIdentity {
                    tenant_id: 1,
                    collection_id: 1,
                    shard_id: i + 1,
                };
                let root = dir.join(format!("shard-{}", i + 1));
                let shard = e
                    .open_shard(Arc::clone(&fs), &root, identity, Arc::new(SystemClock))
                    .map_err(|e| format!("open Shard {}: {e}", i + 1))?;
                let defs = vec![
                    IndexDefinition::text(BODY, AnalyzerConfig::default()),
                    IndexDefinition::filter(COHORT),
                ];
                let searcher = Searcher::new(&shard, defs, &engine).map_err(|e| e.to_string())?;
                let def = VectorDefinition::new(VECTOR_FIELD, c.vector_dims as u32, Metric::L2);
                let index = VectorIndex::open(&shard, def, &engine).map_err(|e| e.to_string())?;
                let mut builders = searcher.builders();
                builders.push(Arc::new(index.clone()) as Arc<dyn SegmentIndexBuilder>);
                let deriver =
                    Deriver::new(&shard, shard.index_build_pool(), builders, engine.clone())
                        .map_err(|e| e.to_string())?;
                if let Some(m) = c.multi_vector {
                    let def =
                        IndexDefinition::multi_vector(TOKENS_FIELD, m.dims, Metric::L2, m.max_rows);
                    shard.add_index(def).map_err(|e| e.to_string())?;
                    refuses_a_wrong_shape(&shard, m)?;
                }
                Ok(ShardRig {
                    _worker: DerivedWorker::start(deriver, &engine),
                    shard,
                    searcher,
                    index,
                    batches: Mutex::default(),
                    acked_docs: AtomicU64::new(0),
                })
            })
            .collect()
    })?;
    let soak = Soak {
        c,
        engine: &engine,
        data,
        tokens: (c.multi_vector).map(|m| {
            Dataset::new(
                c.seed ^ 0x70C3,
                1,
                1.0,
                m.dims as usize,
                c.vector_latent_dims,
            )
        }),
        real,
        rigs,
        state,
        next_batch: AtomicU64::new(0),
        n: Counters::default(),
        get_lat: Window::new(c.get_threads),
        search_lat: Window::new(c.search_threads.max(1)),
        kind_lat: std::array::from_fn(|_| Window::new(c.search_threads.max(1))),
        large_lat: Window::new(c.large_search_threads),
        commit_lat: Window::new(c.ingest_threads),
        started,
    };
    let mut report = Report {
        engine_budget: engine.memory.engine_budget_bytes,
        budgets: budgets.clone(),
        criteria: c.criteria,
        ram_bytes: ram_bytes(),
        ..Report::default()
    };
    let done = AtomicBool::new(false);
    let s = &soak;
    let mut last_snap = telemetry.snapshot();
    let mut totals = Totals::now(&last_snap, &io, 0, 0);
    let (mut kept, mut tick) = (0u64, 0u64);
    // Read by `sample`: whether the tick lingers, and the index-build pool's bytes it saw.
    let (lingering, building) = (std::cell::Cell::new(false), std::cell::Cell::new(0u64));
    let mut sample = |report: &mut Report| -> Result<(), String> {
        let snap = telemetry.snapshot();
        let now = Totals::now(&snap, &io, load(&s.n.gets), load(&s.n.searches));
        let (before, after) = now.rates(&totals);
        let host = now.host_columns(&totals);
        let clauses = now.clause_columns(&totals);
        let heap = now.usage.heap_in_use_bytes;
        totals = now;
        let stall = snap
            .gauge(metric_names::PK_STALL_SECONDS, &[])
            .unwrap_or(0.0);
        report.max_stall_seconds = report.max_stall_seconds.max(stall);
        let (get_p99, search_p99, commit_p99) = (
            s.get_lat.drain_p99(),
            s.search_lat.drain_p99(),
            s.commit_lat.drain_p99(),
        );
        report.max_commit_p99 = report.max_commit_p99.max(commit_p99.unwrap_or(0.0));
        let resident = resident_bytes().unwrap_or(0);
        let harness = s.harness_bytes() + kept;
        let engine_resident = resident as i64 - baseline as i64 - harness as i64;
        let pools: Vec<u64> = Pool::ALL
            .iter()
            .map(|p| snap.pool_bytes(*p).unwrap_or(0))
            .collect();
        building.set(snap.pool_bytes(Pool::IndexBuild).unwrap_or(0));
        let docs = load(&s.n.docs_acked);
        let committed: u64 = s.rigs.iter().map(|r| r.shard.committed_seq()).sum();
        let mut row = vec![
            {
                tick += 1;
                tick.to_string()
            },
            format!("{:.3}", started.elapsed().as_secs_f64()),
            docs.to_string(),
            load(&s.n.rewrites_acked).to_string(),
            load(&s.n.delete_jobs).to_string(),
            load(&s.n.gets).to_string(),
            load(&s.n.searches).to_string(),
            committed.to_string(),
            stall.to_string(),
            get_p99.unwrap_or(0.0).to_string(),
            search_p99.unwrap_or(0.0).to_string(),
            commit_p99.unwrap_or(0.0).to_string(),
            resident.to_string(),
            harness.to_string(),
            engine_resident.to_string(),
            (engine_resident - pools.iter().sum::<u64>() as i64).to_string(),
        ];
        row.extend(before);
        for (bytes, budget) in pools.iter().zip(&budgets) {
            row.push(bytes.to_string());
            row.push(budget.to_string());
        }
        row.extend(after);
        row.extend(throttle_row(&snap, c.shards));
        let data_bytes = dir_bytes(dir);
        row.push(data_bytes.to_string());
        let mut kinds = s.kind_lat.each_ref().map(Window::drain);
        for k in &mut kinds {
            row.push(p99(k).unwrap_or(0.0).to_string());
        }
        // Sorted by p99: the medians, for the last columns.
        let p50s = kinds
            .each_ref()
            .map(|k| k.get(k.len() / 2).copied().unwrap_or(0.0));
        let [text, vector, hybrid, _filter] = kinds;
        let turn_wait = snap.histogram_since(&last_snap, SEARCH_TURN_WAIT_SECONDS, &[]);
        row.push(turn_wait.map_or(0.0, |h| h.p99).to_string());
        let def = s.rigs[0].index.definition().definition_id;
        let labels = [("collection", "1-1"), ("definition", &def.to_string())];
        row.push(snap.gauge(DRIFT, &labels).unwrap_or(0.0).to_string());
        let versions = (s.rigs.iter()).map(|r| {
            r.shard
                .pin()
                .manifest()
                .codebook(def)
                .map_or(0, |c| c.version)
        });
        let (min, max) = versions.fold((u64::MAX, 0), |(lo, hi), v| (lo.min(v), hi.max(v)));
        row.extend([min.to_string(), max.to_string()]);
        let per_shard: Vec<String> = shard_row(&snap, c.shards).collect();
        let by_kind: Vec<String> = query_row(&snap).collect();
        last_snap = snap;
        row.push(report.recall_at_10.map_or(String::new(), |r| r.to_string()));
        row.extend(per_shard);
        row.extend(by_kind);
        row.extend(p50s.map(|p| p.to_string()));
        row.extend(host);
        row.push(u8::from(lingering.get()).to_string());
        row.extend(clauses);
        row.push(load(&s.n.large_searches).to_string());
        row.push(s.large_lat.drain_p99().unwrap_or(0.0).to_string());
        if !lingering.get() {
            // The latencies stay in the report until judged: the harness's own memory.
            kept += 8 * (text.capacity() + vector.capacity() + hybrid.capacity()) as u64;
            report.samples.push(Sample {
                docs,
                engine_resident,
                engine_heap: (heap > 0)
                    .then(|| heap as i64 - heap_baseline as i64 - harness as i64),
                pools,
                get_p99,
                search_seconds: [text, vector, hybrid],
                data_bytes,
            });
        }
        writeln!(csv, "{}", row.join(",")).map_err(w)
    };
    std::thread::scope(|scope| -> Result<(), String> {
        let done = &done;
        let writers: Vec<_> = (0..c.ingest_threads)
            .map(|t| spawn_named(scope, format!("soak-writer-{t}"), move || s.writer(t)))
            .collect();
        let others: Vec<_> = (0..c.get_threads)
            .map(|t| spawn_named(scope, format!("soak-reader-{t}"), move || s.reader(t, done)))
            .chain((0..c.search_threads).map(|t| {
                // The search counters count on the searching thread's recorder: this run's,
                // installed globally or not.
                spawn_named(scope, format!("soak-searcher-{t}"), move || {
                    telemetry.in_scope(|| s.searcher(t, done))
                })
            }))
            .chain((0..c.large_search_threads).map(|t| {
                spawn_named(scope, format!("soak-large-{t}"), move || {
                    telemetry.in_scope(|| s.large_searcher(t, done))
                })
            }))
            .collect();
        let mut last = Instant::now();
        let mut ticked = Ok(());
        while ticked.is_ok() && !writers.iter().all(|h| h.is_finished()) {
            std::thread::sleep(Duration::from_millis(5).min(c.tick_interval));
            if last.elapsed() >= c.tick_interval {
                last = Instant::now();
                ticked = sample(&mut report);
            }
        }
        report.jobs_seconds = started.elapsed().as_secs_f64();
        report.ingest_seconds = load(&s.n.appended_micros) as f64 * 1e-6;
        let wrote = writers.into_iter().try_for_each(|h| h.join().unwrap());
        if !c.linger.is_zero() && ticked.is_ok() && wrote.is_ok() {
            lingering.set(true);
            let (start, mut quiet) = (Instant::now(), Instant::now());
            while ticked.is_ok() && start.elapsed() < c.linger && quiet.elapsed() < c.linger_quiet {
                std::thread::sleep(Duration::from_millis(5).min(c.tick_interval));
                if last.elapsed() >= c.tick_interval {
                    last = Instant::now();
                    ticked = sample(&mut report);
                    if building.get() > 0 {
                        quiet = Instant::now();
                    }
                }
            }
            lingering.set(false);
        }
        done.store(true, Ordering::Relaxed);
        let others = others.into_iter().try_for_each(|h| h.join().unwrap());
        ticked.and(wrote).and(others)
    })?;
    soak.settle(&mut || sample(&mut report))?;
    // Final pass: every document reads back as its last acknowledged version, or as deleted,
    // and filter checks on random Batches, now that every hit's Batch is acknowledged.
    let next = AtomicU64::new(0);
    std::thread::scope(|scope| {
        let workers: Vec<_> = (0..c.get_threads.max(1))
            .map(|t| {
                spawn_named(scope, format!("soak-reader-{t}"), || loop {
                    let d = next.fetch_add(1, Ordering::Relaxed);
                    if d >= c.docs {
                        return Ok(());
                    }
                    let st = s.state(d).load(Ordering::Acquire);
                    s.verify_get(d, st, s.get(d)?, true);
                })
            })
            .collect();
        workers.into_iter().try_for_each(|h| h.join().unwrap())
    })?;
    let mut x = c.seed ^ 0x5EA4C4;
    // In the scope, so the last tick counts these clauses: after `settle`, the vector ones
    // probe lists whatever the host's speed (thoth-ng-k5z2).
    telemetry.in_scope(|| {
        (0..c.final_search_checks).try_for_each(|i| {
            // Every fourth a filter check; the others check their hits.
            s.search(i, &mut x, true)
        })
    })?;
    let (recall, truth_seconds) = soak.recall_at_10()?;
    report.recall_at_10 = Some(recall);
    report.recall_truth_seconds = truth_seconds;
    sample(&mut report)?;
    let n = &soak.n;
    let slow = load(&n.slow_searches);
    let mut line = format!(
        "soak slow searches: {slow} over {} s, mean",
        c.slow_search_s
    );
    for (name, sum) in SLOW_PHASES.iter().zip(&n.slow_micros) {
        line += &format!(
            " {name}_ms={:.1}",
            load(sum) as f64 / 1e3 / slow.max(1) as f64
        );
    }
    eprintln!("{line}");
    Ok(Report {
        docs_acked: load(&n.docs_acked),
        rewrites_acked: load(&n.rewrites_acked),
        delete_jobs: load(&n.delete_jobs),
        gets: load(&n.gets),
        misses: load(&n.misses),
        stale: load(&n.stale),
        resurrected: load(&n.resurrected),
        mismatches: load(&n.mismatches),
        searches: load(&n.searches),
        search_checked: load(&n.search_checked),
        search_misses: load(&n.search_misses),
        search_stale: load(&n.search_stale),
        unmapped_hits: load(&n.unmapped),
        phantom_hits: load(&n.phantoms),
        untrained_shards: soak.rigs.iter().filter(|r| !r.trained()).count() as u64,
        refused_shapes: c.multi_vector.map_or(0, |_| c.shards.into()),
        ..report
    })
}

/// Appends one Put whose token rows have one dimension too many: ingest must refuse it with
/// the shape error and commit nothing.
fn refuses_a_wrong_shape(shard: &Shard, m: MultiVectorConfig) -> Result<(), String> {
    let bad = Put {
        pk: b"wrong-shape".to_vec(),
        vectors: vec![InlineVector::f32_rows(
            TOKENS_FIELD,
            m.min_rows,
            m.dims + 1,
            vec![0.0; (m.min_rows * (m.dims + 1)) as usize],
        )],
        payload_encoding: PayloadEncoding::Cbor,
        payload: encode_payload(&[]),
    };
    let rt = tokio::runtime::Builder::new_current_thread()
        .build()
        .map_err(|e| e.to_string())?;
    let committed = shard.committed_seq();
    match rt.block_on(shard.append_batch(b"wrong-shape".to_vec(), vec![RecordBody::Put(bad)])) {
        Err(AppendError::InvalidVector { field_id, .. })
            if field_id == TOKENS_FIELD && shard.committed_seq() == committed =>
        {
            Ok(())
        }
        r => Err(format!(
            "a Put of {} dims on the token field: {r:?}",
            m.dims + 1
        )),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_tick_is_a_stall_only_when_it_wakes_the_threshold_or_more_after_it_was_due() {
        let (due, ms) = (Instant::now(), Duration::from_millis);
        assert_eq!(late_by(due, due + ms(99), ms(100)), None);
        assert_eq!(late_by(due, due + ms(100), ms(100)), Some(ms(100)));
        assert_eq!(late_by(due, due + ms(1500), ms(100)), Some(ms(1500)));
        // Woken before it was due: not late at all.
        assert_eq!(late_by(due + ms(5), due, ms(100)), None);
    }
}

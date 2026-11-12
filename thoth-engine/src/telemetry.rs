//! Metrics go through the `metrics` facade and traces through `tracing`. [`Telemetry`] is the
//! engine's recorder: install it globally (the bench) or scope it to a closure (tests), then
//! read a [`MetricsSnapshot`].
use crate::config::{EngineConfig, Pool};
use metrics::{Counter, Gauge, Histogram, Key, KeyName, Metadata, Recorder, SharedString, Unit};
use metrics_util::registry::{Registry, Storage};
use std::collections::BTreeMap;
use std::fmt;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;

/// Bytes currently held by a pool, labelled `pool`.
pub const POOL_BYTES: &str = "thoth_pool_bytes";
/// Cores in use, labelled `work` (`indexing` or `searching`): `cpu.max_indexing_cores` and
/// `cpu.max_searching_cores`.
pub const CORES_IN_USE: &str = "thoth_cores_in_use";
/// How long a search waited for its turn on `cpu.max_searching_cores`, seconds (histogram):
/// queueing, apart from the search's own time.
pub const SEARCH_TURN_WAIT_SECONDS: &str = "thoth_search_turn_wait_seconds";
/// Configured budget of a pool, labelled `pool`.
pub const POOL_BUDGET_BYTES: &str = "thoth_pool_budget_bytes";
/// Lookups a pool's cache answered from memory, labelled `pool` (counter).
pub const CACHE_HITS: &str = "thoth_cache_hits_total";
/// Lookups a pool's cache did not hold, labelled `pool` (counter).
pub const CACHE_MISSES: &str = "thoth_cache_misses_total";
/// Values a pool's cache loaded and served but never cached, charged over its whole budget,
/// labelled `pool` (counter): each such read pays the whole load again.
pub const CACHE_UNCACHED: &str = "thoth_cache_uncached_total";
/// `memory.query_bytes` by `kind` (`log::cache::HoldKind::NAMES`): the cached exclusion sets
/// (`entries`), then each kind of working memory held; they sum to the pool's [`POOL_BYTES`].
pub const QUERY_KIND_BYTES: &str = "thoth_pool_query_bytes";
/// The highest [`QUERY_KIND_BYTES`] so far, by `kind`.
pub const QUERY_KIND_PEAK: &str = "thoth_pool_query_peak_bytes";
/// Holds from the query pool, by `kind` (counter).
pub const QUERY_HOLDS: &str = "thoth_pool_query_holds_total";
/// Holds the other holds left no room for, so charged nothing, by `kind` (counter).
pub const QUERY_OVER_BUDGET: &str = "thoth_pool_query_over_budget_total";
/// How far those holds went over the budget, summed, bytes by `kind` (counter).
pub const QUERY_OVERSHOOT: &str = "thoth_pool_query_overshoot_bytes_total";
/// The largest of those overshoots so far, bytes by `kind`.
pub const QUERY_OVERSHOOT_MAX: &str = "thoth_pool_query_overshoot_max_bytes";
/// Cached exclusion sets evicted to make room for a hold, bytes by the hold's `kind` (counter).
pub const QUERY_EVICTED: &str = "thoth_pool_query_evicted_bytes_total";

pub fn record_pool_bytes(pool: Pool, bytes: u64) {
    metrics::gauge!(POOL_BYTES, "pool" => pool.name()).set(bytes as f64);
}

pub fn record_pool_budgets(config: &EngineConfig) {
    for pool in Pool::ALL {
        metrics::gauge!(POOL_BUDGET_BYTES, "pool" => pool.name())
            .set(pool.budget_bytes(config) as f64);
    }
}

#[derive(Debug, thiserror::Error)]
#[error("a global metrics recorder is already installed")]
pub struct AlreadyInstalled;

/// A metrics recorder whose values can be read without resetting them.
#[derive(Clone, Default)]
pub struct Telemetry {
    recorder: EngineRecorder,
}

#[derive(Clone)]
struct EngineRecorder {
    registry: Arc<Registry<Key, EngineStorage>>,
}

/// Counters and gauges are plain atomics; histograms are fixed-memory.
struct EngineStorage;

impl Storage<Key> for EngineStorage {
    type Counter = Arc<AtomicU64>;
    type Gauge = Arc<AtomicU64>;
    type Histogram = Arc<BoundedHistogram>;

    fn counter(&self, _: &Key) -> Self::Counter {
        Arc::new(AtomicU64::new(0))
    }
    fn gauge(&self, _: &Key) -> Self::Gauge {
        Arc::new(AtomicU64::new(0))
    }
    fn histogram(&self, _: &Key) -> Self::Histogram {
        Arc::new(BoundedHistogram::new())
    }
}

impl Default for EngineRecorder {
    fn default() -> Self {
        Self {
            registry: Arc::new(Registry::new(EngineStorage)),
        }
    }
}

/// Sub-buckets per power of two are `1 << SUB_BITS`, so a quantile is off by at most 1/16.
const SUB_BITS: u32 = 4;
/// Powers of two covered: 2^-30 (about 1 ns in seconds) up to 2^34. Samples outside clamp.
const MIN_EXP: u64 = 1023 - 30;
const MAX_EXP: u64 = 1023 + 34;
const BUCKETS: usize = ((MAX_EXP - MIN_EXP) << SUB_BITS) as usize;
const SHIFT: u32 = 52 - SUB_BITS;

/// Fixed-memory log-linear histogram: the bucket is the f64 exponent plus its top mantissa bits.
/// Non-positive and NaN samples land in the first bucket. Samples above 2^34 (also infinity)
/// clamp to 2^34 in both the buckets and `max`.
struct BoundedHistogram {
    buckets: [AtomicU64; BUCKETS],
    /// Bits of the largest positive sample, clamped; positive f64 bits order like the values.
    max_bits: AtomicU64,
}

impl BoundedHistogram {
    fn new() -> Self {
        Self {
            buckets: std::array::from_fn(|_| AtomicU64::new(0)),
            max_bits: AtomicU64::new(0),
        }
    }

    fn buckets(&self) -> Buckets {
        // Relaxed: a snapshot is not atomic across buckets, same as the rest of the snapshot.
        Buckets {
            counts: self
                .buckets
                .iter()
                .map(|b| b.load(Ordering::Relaxed))
                .collect(),
            max: f64::from_bits(self.max_bits.load(Ordering::Relaxed)),
        }
    }
}

/// A histogram's bucket counts and largest sample, as a snapshot read them.
#[derive(Debug, Clone, PartialEq)]
struct Buckets {
    counts: Vec<u64>,
    max: f64,
}

/// Upper edge of bucket `i`.
fn edge(i: usize) -> f64 {
    f64::from_bits(((MIN_EXP << SUB_BITS) + i as u64 + 1) << SHIFT)
}

impl Buckets {
    fn summary(&self) -> HistogramSummary {
        let count: u64 = self.counts.iter().sum();
        let max = self.max;
        let quantile = |q: f64| {
            let rank = ((count as f64 * q).ceil() as u64).max(1);
            let mut seen = 0;
            for (i, c) in self.counts.iter().enumerate() {
                seen += c;
                if seen >= rank {
                    // Upper edge of the bucket, never above the true max.
                    return edge(i).min(max);
                }
            }
            max
        };
        HistogramSummary {
            count,
            p50: quantile(0.5),
            p99: quantile(0.99),
            max,
        }
    }

    /// The samples recorded since `earlier`; their max is the highest such bucket's edge.
    fn since(&self, earlier: &Buckets) -> Buckets {
        let counts: Vec<u64> = self
            .counts
            .iter()
            .zip(&earlier.counts)
            .map(|(now, then)| now.saturating_sub(*then))
            .collect();
        let max = counts
            .iter()
            .rposition(|&c| c > 0)
            .map_or(0.0, |i| edge(i).min(self.max));
        Buckets { counts, max }
    }
}

const _: () = assert!(std::mem::size_of::<BoundedHistogram>() <= 16 * 1024);

impl metrics::HistogramFn for BoundedHistogram {
    fn record(&self, value: f64) {
        let idx = if value > 0.0 {
            ((value.to_bits() >> SHIFT).clamp(MIN_EXP << SUB_BITS, (MAX_EXP << SUB_BITS) - 1)
                - (MIN_EXP << SUB_BITS)) as usize
        } else {
            0
        };
        self.buckets[idx].fetch_add(1, Ordering::Relaxed);
        if value > 0.0 {
            let clamped = value.to_bits().min(MAX_EXP << 52);
            self.max_bits.fetch_max(clamped, Ordering::Relaxed);
        }
    }
}

impl Recorder for EngineRecorder {
    fn describe_counter(&self, _: KeyName, _: Option<Unit>, _: SharedString) {}
    fn describe_gauge(&self, _: KeyName, _: Option<Unit>, _: SharedString) {}
    fn describe_histogram(&self, _: KeyName, _: Option<Unit>, _: SharedString) {}

    fn register_counter(&self, key: &Key, _: &Metadata<'_>) -> Counter {
        self.registry
            .get_or_create_counter(key, |c| Counter::from_arc(Arc::clone(c)))
    }

    fn register_gauge(&self, key: &Key, _: &Metadata<'_>) -> Gauge {
        self.registry
            .get_or_create_gauge(key, |g| Gauge::from_arc(Arc::clone(g)))
    }

    fn register_histogram(&self, key: &Key, _: &Metadata<'_>) -> Histogram {
        self.registry
            .get_or_create_histogram(key, |h| Histogram::from_arc(Arc::clone(h)))
    }
}

impl Telemetry {
    pub fn new() -> Self {
        Self::default()
    }

    /// Makes this the process-wide recorder. Only the first install in a process succeeds.
    pub fn install_global(&self) -> Result<(), AlreadyInstalled> {
        metrics::set_global_recorder(self.recorder.clone()).map_err(|_| AlreadyInstalled)
    }

    /// Runs `f` with this recorder receiving the current thread's metrics.
    pub fn in_scope<R>(&self, f: impl FnOnce() -> R) -> R {
        metrics::with_local_recorder(&self.recorder, f)
    }

    pub fn snapshot(&self) -> MetricsSnapshot {
        let mut snap = MetricsSnapshot::default();
        // Relaxed: each value is read on its own and orders nothing else; a snapshot is not atomic
        // across series, only each series is.
        self.recorder.registry.visit_counters(|key, c| {
            snap.counters.insert(
                series(key.name(), key.labels().map(|l| (l.key(), l.value()))),
                c.load(Ordering::Relaxed),
            );
        });
        self.recorder.registry.visit_gauges(|key, g| {
            let value = f64::from_bits(g.load(Ordering::Relaxed));
            snap.gauges.insert(
                series(key.name(), key.labels().map(|l| (l.key(), l.value()))),
                value,
            );
        });
        self.recorder.registry.visit_histograms(|key, h| {
            snap.histograms.insert(
                series(key.name(), key.labels().map(|l| (l.key(), l.value()))),
                h.buckets(),
            );
        });
        snap
    }
}

/// `name{k=v,...}` with labels sorted, so lookups do not depend on label order.
fn series<'a>(name: &str, labels: impl Iterator<Item = (&'a str, &'a str)>) -> String {
    let mut labels: Vec<_> = labels.collect();
    if labels.is_empty() {
        return name.to_owned();
    }
    labels.sort();
    let body: Vec<String> = labels.iter().map(|(k, v)| format!("{k}={v}")).collect();
    format!("{name}{{{}}}", body.join(","))
}

/// Sample count, median, 99th percentile and maximum of one histogram. Quantiles are bucket upper
/// edges, so they overstate by at most 1/16.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct HistogramSummary {
    pub count: u64,
    pub p50: f64,
    pub p99: f64,
    pub max: f64,
}

/// Point-in-time values of every counter, gauge and histogram.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct MetricsSnapshot {
    counters: BTreeMap<String, u64>,
    gauges: BTreeMap<String, f64>,
    histograms: BTreeMap<String, Buckets>,
}

impl MetricsSnapshot {
    pub fn counter(&self, name: &str, labels: &[(&str, &str)]) -> Option<u64> {
        self.counters
            .get(&series(name, labels.iter().copied()))
            .copied()
    }

    pub fn gauge(&self, name: &str, labels: &[(&str, &str)]) -> Option<f64> {
        self.gauges
            .get(&series(name, labels.iter().copied()))
            .copied()
    }

    pub fn histogram(&self, name: &str, labels: &[(&str, &str)]) -> Option<HistogramSummary> {
        self.histograms
            .get(&series(name, labels.iter().copied()))
            .map(Buckets::summary)
    }

    /// The histogram's samples recorded since `earlier` was taken, from the same recorder: a
    /// tick's quantiles. Its `max` is an upper edge too.
    pub fn histogram_since(
        &self,
        earlier: &MetricsSnapshot,
        name: &str,
        labels: &[(&str, &str)],
    ) -> Option<HistogramSummary> {
        let key = series(name, labels.iter().copied());
        let now = self.histograms.get(&key)?;
        Some(match earlier.histograms.get(&key) {
            Some(then) => now.since(then).summary(),
            None => now.summary(),
        })
    }

    pub fn pool_bytes(&self, pool: Pool) -> Option<u64> {
        self.gauge(POOL_BYTES, &[("pool", pool.name())])
            .map(|v| v as u64)
    }

    pub fn pool_budget_bytes(&self, pool: Pool) -> Option<u64> {
        self.gauge(POOL_BUDGET_BYTES, &[("pool", pool.name())])
            .map(|v| v as u64)
    }

    pub fn is_empty(&self) -> bool {
        self.counters.is_empty() && self.gauges.is_empty() && self.histograms.is_empty()
    }
}

/// One line per series: `counter <series> <value>` `gauge <series> <value>`, then
/// `histogram <series> count=<n> p50=<v> p99=<v> max=<v>`, each sorted.
impl fmt::Display for MetricsSnapshot {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        for (k, v) in &self.counters {
            writeln!(f, "counter {k} {v}")?;
        }
        for (k, v) in &self.gauges {
            writeln!(f, "gauge {k} {v}")?;
        }
        for (k, h) in &self.histograms {
            let h = h.summary();
            writeln!(
                f,
                "histogram {k} count={} p50={} p99={} max={}",
                h.count, h.p50, h.p99, h.max
            )?;
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_million_samples_are_all_counted_in_fixed_memory() {
        let telemetry = Telemetry::new();
        let h = telemetry.in_scope(|| metrics::histogram!("thoth_test_latency_seconds"));
        (0..1_000_000).for_each(|i| h.record(i as f64 * 1e-6));
        let summary = telemetry
            .snapshot()
            .histogram("thoth_test_latency_seconds", &[]);
        assert_eq!(summary.unwrap().count, 1_000_000);
    }

    #[test]
    fn a_histogram_since_an_earlier_snapshot_holds_only_the_later_samples() {
        let telemetry = Telemetry::new();
        let h = telemetry.in_scope(|| metrics::histogram!("thoth_test_latency_seconds"));
        let empty = telemetry.snapshot();
        h.record(1.0);
        let before = telemetry.snapshot();
        let since =
            |s: &MetricsSnapshot, e| s.histogram_since(e, "thoth_test_latency_seconds", &[]);
        let quiet = since(&before, &before).unwrap();
        assert_eq!((quiet.count, quiet.p99, quiet.max), (0, 0.0, 0.0));
        h.record(0.001);
        let after = telemetry.snapshot();
        let tick = since(&after, &before).unwrap();
        assert_eq!(tick.count, 1);
        assert!(tick.p99 < 0.0011 && tick.max < 0.0011, "{tick:?}");
        assert_eq!(since(&after, &empty).unwrap().count, 2);
    }
}

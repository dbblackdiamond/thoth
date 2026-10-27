//! Metrics go through the `metrics` facade and traces through `tracing`. [`Telemetry`] is the
//! engine's recorder: install it globally (the bench) or scope it to a closure (tests), then
//! read a [`MetricsSnapshot`].
use crate::config::{EngineConfig, Pool};
use metrics::{Counter, Gauge, Histogram, Key, KeyName, Metadata, Recorder, SharedString, Unit};
use metrics_util::registry::{AtomicStorage, Registry};
use std::collections::BTreeMap;
use std::fmt;
use std::sync::atomic::Ordering;
use std::sync::Arc;

/// Bytes currently held by a pool, labelled `pool`.
pub const POOL_BYTES: &str = "thoth_pool_bytes";
/// Configured budget of a pool, labelled `pool`.
pub const POOL_BUDGET_BYTES: &str = "thoth_pool_budget_bytes";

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
///
/// shortcut: histograms are discarded (no-op) until ds2.12 adds bounded quantile summaries.
#[derive(Clone, Default)]
pub struct Telemetry {
    recorder: EngineRecorder,
}

#[derive(Clone)]
struct EngineRecorder(Arc<Registry<Key, AtomicStorage>>);

impl Default for EngineRecorder {
    fn default() -> Self {
        Self(Arc::new(Registry::atomic()))
    }
}

impl Recorder for EngineRecorder {
    fn describe_counter(&self, _: KeyName, _: Option<Unit>, _: SharedString) {}
    fn describe_gauge(&self, _: KeyName, _: Option<Unit>, _: SharedString) {}
    fn describe_histogram(&self, _: KeyName, _: Option<Unit>, _: SharedString) {}

    fn register_counter(&self, key: &Key, _: &Metadata<'_>) -> Counter {
        self.0
            .get_or_create_counter(key, |c| Counter::from_arc(Arc::clone(c)))
    }

    fn register_gauge(&self, key: &Key, _: &Metadata<'_>) -> Gauge {
        self.0
            .get_or_create_gauge(key, |g| Gauge::from_arc(Arc::clone(g)))
    }

    fn register_histogram(&self, _: &Key, _: &Metadata<'_>) -> Histogram {
        // An atomic-storage histogram keeps every sample until drained and nothing drains it, so
        // registering one would grow RSS without bound.
        Histogram::noop()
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
        self.recorder.0.visit_counters(|key, c| {
            snap.counters.insert(
                series(key.name(), key.labels().map(|l| (l.key(), l.value()))),
                c.load(Ordering::Relaxed),
            );
        });
        self.recorder.0.visit_gauges(|key, g| {
            let value = f64::from_bits(g.load(Ordering::Relaxed));
            snap.gauges.insert(
                series(key.name(), key.labels().map(|l| (l.key(), l.value()))),
                value,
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

/// Point-in-time values of every counter and gauge.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct MetricsSnapshot {
    counters: BTreeMap<String, u64>,
    gauges: BTreeMap<String, f64>,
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

    pub fn pool_bytes(&self, pool: Pool) -> Option<u64> {
        self.gauge(POOL_BYTES, &[("pool", pool.name())])
            .map(|v| v as u64)
    }

    pub fn pool_budget_bytes(&self, pool: Pool) -> Option<u64> {
        self.gauge(POOL_BUDGET_BYTES, &[("pool", pool.name())])
            .map(|v| v as u64)
    }

    pub fn is_empty(&self) -> bool {
        self.counters.is_empty() && self.gauges.is_empty()
    }
}

/// One line per series: `counter <series> <value>` then `gauge <series> <value>`, each sorted.
impl fmt::Display for MetricsSnapshot {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        for (k, v) in &self.counters {
            writeln!(f, "counter {k} {v}")?;
        }
        for (k, v) in &self.gauges {
            writeln!(f, "gauge {k} {v}")?;
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn recording_a_million_histogram_samples_retains_nothing() {
        let telemetry = Telemetry::new();
        telemetry.in_scope(|| {
            let h = metrics::histogram!("thoth_test_latency_seconds");
            (0..1_000_000).for_each(|i| h.record(i as f64));
        });
        let mut histograms = 0;
        telemetry
            .recorder
            .0
            .visit_histograms(|_, _| histograms += 1);
        assert_eq!(histograms, 0);
    }
}

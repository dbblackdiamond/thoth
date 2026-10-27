//! Metrics recorded through the `metrics` facade are readable as a snapshot.
use thoth_engine::config::{EngineConfig, Pool};
use thoth_engine::telemetry::{
    record_pool_budgets, record_pool_bytes, Telemetry, POOL_BUDGET_BYTES, POOL_BYTES,
};

#[test]
fn pool_bytes_recorded_through_the_facade_show_up_in_a_snapshot() {
    let telemetry = Telemetry::new();
    telemetry.in_scope(|| {
        record_pool_bytes(Pool::Memtable, 4096);
        record_pool_bytes(Pool::BlockCache, 1 << 20);
        record_pool_bytes(Pool::Memtable, 8192); // a gauge holds the latest value
    });
    let snap = telemetry.snapshot();
    assert_eq!(snap.pool_bytes(Pool::Memtable), Some(8192));
    assert_eq!(snap.pool_bytes(Pool::BlockCache), Some(1 << 20));
    assert_eq!(snap.pool_bytes(Pool::Query), None, "never recorded");
    assert_eq!(
        snap.gauge(POOL_BYTES, &[("pool", "memtable")]),
        Some(8192.0)
    );
}

#[test]
fn taking_a_snapshot_does_not_reset_anything() {
    let telemetry = Telemetry::new();
    telemetry.in_scope(|| {
        record_pool_bytes(Pool::Ingest, 7);
        metrics::counter!("thoth_test_ops_total").increment(3);
    });
    let first = telemetry.snapshot();
    assert_eq!(telemetry.snapshot(), first);
    assert_eq!(first.counter("thoth_test_ops_total", &[]), Some(3));
}

#[test]
fn counters_accumulate_and_labels_separate_series_in_any_order() {
    let telemetry = Telemetry::new();
    telemetry.in_scope(|| {
        metrics::counter!("thoth_test_faults_total", "op" => "append", "kind" => "fail")
            .increment(1);
        metrics::counter!("thoth_test_faults_total", "op" => "append", "kind" => "fail")
            .increment(2);
        metrics::counter!("thoth_test_faults_total", "op" => "sync", "kind" => "fail").increment(5);
    });
    let snap = telemetry.snapshot();
    assert_eq!(
        snap.counter(
            "thoth_test_faults_total",
            &[("kind", "fail"), ("op", "append")]
        ),
        Some(3)
    );
    assert_eq!(
        snap.counter(
            "thoth_test_faults_total",
            &[("op", "append"), ("kind", "fail")]
        ),
        Some(3)
    );
    assert_eq!(
        snap.counter(
            "thoth_test_faults_total",
            &[("op", "sync"), ("kind", "fail")]
        ),
        Some(5)
    );
    assert_eq!(
        snap.counter("thoth_test_faults_total", &[]),
        None,
        "unlabelled is a different series"
    );
}

#[test]
fn separate_telemetry_instances_do_not_see_each_other() {
    let (a, b) = (Telemetry::new(), Telemetry::new());
    a.in_scope(|| record_pool_bytes(Pool::Query, 1));
    assert_eq!(b.snapshot().pool_bytes(Pool::Query), None);
    assert!(Telemetry::new().snapshot().is_empty());
}

#[test]
fn pool_budgets_are_published_for_every_pool_and_sum_to_the_validated_total() {
    let config = EngineConfig::default();
    let telemetry = Telemetry::new();
    telemetry.in_scope(|| record_pool_budgets(&config));
    let snap = telemetry.snapshot();
    let mut sum = 0u64;
    for pool in Pool::ALL {
        let budget = snap
            .gauge(POOL_BUDGET_BYTES, &[("pool", pool.name())])
            .unwrap_or_else(|| panic!("{pool:?}"));
        assert_eq!(budget as u64, pool.budget_bytes(&config), "{pool:?}");
        sum += budget as u64;
    }
    assert_eq!(sum, config.pool_total_bytes());
    assert_eq!(
        snap.pool_budget_bytes(Pool::Memtable),
        Some(3 * 32 * 1024 * 1024),
        "active plus two frozen"
    );
}

#[test]
fn a_snapshot_renders_one_sorted_line_per_series() {
    let telemetry = Telemetry::new();
    telemetry.in_scope(|| {
        record_pool_bytes(Pool::Query, 2);
        metrics::counter!("thoth_test_a_total").increment(1);
    });
    let text = telemetry.snapshot().to_string();
    assert_eq!(
        text,
        "counter thoth_test_a_total 1\ngauge thoth_pool_bytes{pool=query} 2\n"
    );
}

fn near(actual: f64, expected: f64) {
    // 16 sub-buckets per power of two: at most 1/16 relative error.
    assert!(
        (actual - expected).abs() <= expected / 16.0,
        "{actual} vs {expected}"
    );
}

#[test]
fn an_unrecorded_histogram_is_absent_and_a_single_sample_is_every_quantile() {
    let telemetry = Telemetry::new();
    assert_eq!(telemetry.snapshot().histogram("thoth_test_h", &[]), None);
    telemetry.in_scope(|| metrics::histogram!("thoth_test_h").record(0.25));
    let h = telemetry.snapshot().histogram("thoth_test_h", &[]).unwrap();
    assert_eq!(h.count, 1);
    assert_eq!(h.max, 0.25);
    near(h.p50, 0.25);
    near(h.p99, 0.25);
}

#[test]
fn quantiles_of_a_known_distribution_are_within_bucket_error() {
    let telemetry = Telemetry::new();
    telemetry.in_scope(|| {
        let h = metrics::histogram!("thoth_test_h");
        (1..=10_000).for_each(|i| h.record(i as f64 / 1000.0)); // 0.001 ..= 10.0
    });
    let h = telemetry.snapshot().histogram("thoth_test_h", &[]).unwrap();
    assert_eq!(h.count, 10_000);
    assert_eq!(h.max, 10.0);
    near(h.p50, 5.0);
    near(h.p99, 9.9);
}

#[test]
fn out_of_range_and_non_finite_samples_are_counted_not_lost_or_panicking() {
    let telemetry = Telemetry::new();
    telemetry.in_scope(|| {
        let h = metrics::histogram!("thoth_test_h");
        for v in [0.0, -1.0, f64::NAN, 1e-300, 1e300, f64::INFINITY] {
            h.record(v);
        }
    });
    let h = telemetry.snapshot().histogram("thoth_test_h", &[]).unwrap();
    assert_eq!(h.count, 6);
}

#[test]
fn labels_distinguish_histograms_and_snapshots_do_not_reset_them() {
    let telemetry = Telemetry::new();
    telemetry.in_scope(|| {
        metrics::histogram!("thoth_test_h", "op" => "get").record(1.0);
        metrics::histogram!("thoth_test_h", "op" => "put").record(100.0);
        metrics::histogram!("thoth_test_h", "op" => "put").record(100.0);
    });
    let snap = telemetry.snapshot();
    assert_eq!(
        snap.histogram("thoth_test_h", &[("op", "get")])
            .unwrap()
            .count,
        1
    );
    assert_eq!(
        snap.histogram("thoth_test_h", &[("op", "put")])
            .unwrap()
            .count,
        2
    );
    assert_eq!(snap.histogram("thoth_test_h", &[]), None);
    assert_eq!(telemetry.snapshot(), snap);
    assert!(!snap.is_empty());
    assert!(snap
        .to_string()
        .starts_with("histogram thoth_test_h{op=get} count=1 "));
}

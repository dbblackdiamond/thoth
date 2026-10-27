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

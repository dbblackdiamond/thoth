//! The ingest-get gate workload at small N: concurrent ingest and reads across seals agree with
//! the written content, and every tick reports the gate's columns.
use std::sync::Arc;
use std::time::Duration;
use thoth_bench::ingest_get::{run, IngestGetConfig};
use thoth_engine::config::EngineConfig;
use thoth_engine::fs::RealFs;
use thoth_engine::telemetry::Telemetry;

fn small_engine() -> EngineConfig {
    let mut c = EngineConfig::default();
    c.pack.block_target_min_bytes = 16 * 1024;
    c.pack.block_target_max_bytes = 64 * 1024;
    c.log.seal_size_bytes = 512 * 1024;
    c.compaction.small_pack_max_bytes = 512 * 1024;
    c.log.maintenance_interval = Duration::from_millis(5);
    c.memory.memtable_bytes = 256 * 1024;
    c.validate().unwrap();
    c
}

#[test]
fn concurrent_ingest_and_gets_read_back_exactly_what_was_written() {
    let dir = tempfile::tempdir().unwrap();
    let workload = IngestGetConfig::from_yaml(
        "docs: 600\nbatch_docs: 7\nvector_dims: 256\ningest_threads: 4\nget_threads: 3\ntick_interval: 20ms\n",
    )
    .unwrap();
    let telemetry = Telemetry::new();
    let mut csv = Vec::new();
    let report = run(
        Arc::new(RealFs),
        &dir.path().join("shard"),
        small_engine(),
        &workload,
        &telemetry,
        &mut csv,
    )
    .unwrap();
    assert_eq!(report.docs_acked, 600);
    assert_eq!((report.misses, report.mismatches), (0, 0), "{report:?}");
    assert!(report.gets >= 600, "the final pass reads every document");

    let csv = String::from_utf8(csv).unwrap();
    let mut lines = csv.lines();
    let header: Vec<&str> = lines.next().unwrap().split(',').collect();
    for col in [
        "pk_lag_seqs",
        "pk_stall_seconds",
        "get_p50_s",
        "get_p99_s",
        "rss_bytes",
        "pool_memtable_bytes",
        "pool_block_cache_bytes",
    ] {
        assert!(header.contains(&col), "{col}: {header:?}");
    }
    let rows: Vec<Vec<&str>> = lines.map(|l| l.split(',').collect()).collect();
    assert!(!rows.is_empty() && rows.iter().all(|r| r.len() == header.len()));
    let last = rows.last().unwrap();
    let col = |name: &str| last[header.iter().position(|h| *h == name).unwrap()];
    assert_eq!(col("docs_acked"), "600");
    assert_eq!(col("pk_stall_seconds"), "0", "the write stall never fired");
    assert!(col("rss_bytes").parse::<u64>().unwrap() > 0);
    assert!(col("get_p99_s").parse::<f64>().unwrap() > 0.0);
}

#[test]
fn a_workload_config_rejects_unknown_fields_and_zero_sizes() {
    assert!(IngestGetConfig::from_yaml("dokcs: 5\n").is_err());
    assert!(IngestGetConfig::from_yaml("docs: 0\n").is_err());
    assert_eq!(
        IngestGetConfig::from_yaml("").unwrap(),
        IngestGetConfig::default()
    );
}

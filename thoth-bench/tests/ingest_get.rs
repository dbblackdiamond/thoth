//! The ingest-get gate workload at small N: concurrent ingest, rewrites (new versions, deletes,
//! revivals) and reads across seals agree with the model, and every tick reports the gate's
//! columns.
use std::sync::Arc;
use std::time::Duration;
use thoth_bench::ingest_get::{run, IngestGetConfig, Report};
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
        "docs: 600\nbatch_docs: 7\nvector_dims: 256\ningest_threads: 4\nget_threads: 3\n\
         rewrite_every: 2\ntick_interval: 20ms\n",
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
    assert!(report.rewrites_acked > 10, "{report:?}");
    assert_eq!(report.gate_failures(), Vec::<String>::new(), "{report:?}");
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
    assert!(rows.len() >= 2 && rows.iter().all(|r| r.len() == header.len()));
    let at = |row: &Vec<&str>, name: &str| -> String {
        row[header.iter().position(|h| *h == name).unwrap()].to_string()
    };
    // Tick 0 is the RSS baseline before the Shard opened.
    assert_eq!(at(&rows[0], "tick"), "0");
    assert_eq!(at(&rows[0], "docs_acked"), "0");
    assert!(at(&rows[0], "rss_bytes").parse::<u64>().unwrap() > 0);
    for row in &rows {
        for pool in ["memtable", "block_cache", "ingest"] {
            let bytes: u64 = at(row, &format!("pool_{pool}_bytes")).parse().unwrap();
            let budget: u64 = at(row, &format!("pool_{pool}_budget_bytes"))
                .parse()
                .unwrap();
            assert!(budget > 0 && bytes <= budget, "{pool}: {bytes} > {budget}");
        }
    }
    let last = rows.last().unwrap();
    let col = |name: &str| at(last, name);
    assert_eq!(col("docs_acked"), "600");
    assert_eq!(col("rewrites_acked"), report.rewrites_acked.to_string());
    assert_eq!(col("pk_stall_seconds"), "0", "the write stall never fired");
    assert!(col("rss_bytes").parse::<u64>().unwrap() > 0);
    assert!(col("get_p99_s").parse::<f64>().unwrap() > 0.0);
}

#[test]
fn a_workload_config_rejects_unknown_fields_and_zero_sizes() {
    assert!(IngestGetConfig::from_yaml("dokcs: 5\n").is_err());
    assert!(IngestGetConfig::from_yaml("docs: 0\n").is_err());
    assert!(IngestGetConfig::from_yaml("vector_dims: 0\n").is_err());
    assert!(IngestGetConfig::from_yaml("payload_bytes: 0\n").is_ok());
    assert_eq!(
        IngestGetConfig::from_yaml("").unwrap(),
        IngestGetConfig::default()
    );
}

#[test]
fn the_gate_fails_on_wrong_reads_a_stall_or_a_pool_over_budget() {
    assert!(Report::default().gate_failures().is_empty());
    for (report, expected) in [
        (
            Report {
                stale: 1,
                ..Report::default()
            },
            "1 stale reads",
        ),
        (
            Report {
                resurrected: 2,
                ..Report::default()
            },
            "2 resurrected reads",
        ),
        (
            Report {
                misses: 1,
                ..Report::default()
            },
            "1 misses",
        ),
        (
            Report {
                max_stall_seconds: 0.5,
                ..Report::default()
            },
            "write stall",
        ),
        (
            Report {
                over_budget: vec![("memtable".into(), 10, 5)],
                ..Report::default()
            },
            "pool memtable at 10 bytes over its 5 budget",
        ),
    ] {
        let failures = report.gate_failures();
        assert!(
            failures.iter().any(|f| f.contains(expected)),
            "{failures:?}"
        );
    }
}

//! The bench binary: loads an EngineConfig from `--config` and prints metrics snapshots.
use std::process::{Command, Output};

fn bench(args: &[&str]) -> Output {
    Command::new(env!("CARGO_BIN_EXE_thoth-bench"))
        .args(args)
        .output()
        .unwrap()
}

fn write_config(dir: &tempfile::TempDir, yaml: &str) -> String {
    let path = dir.path().join("engine.yaml");
    std::fs::write(&path, yaml).unwrap();
    path.to_str().unwrap().to_owned()
}

#[test]
fn it_prints_one_snapshot_per_tick_reflecting_the_loaded_config() {
    let dir = tempfile::tempdir().unwrap();
    let config = write_config(&dir, "memory:\n  query_bytes: 1048576\n");
    let out = bench(&["--config", &config, "--ticks", "2", "--interval-ms", "0"]);
    assert!(
        out.status.success(),
        "{}",
        String::from_utf8_lossy(&out.stderr)
    );
    let stdout = String::from_utf8(out.stdout).unwrap();
    assert_eq!(stdout.matches("# tick ").count(), 2, "{stdout}");
    assert!(
        stdout.contains("gauge thoth_pool_budget_bytes{pool=query} 1048576\n"),
        "{stdout}"
    );
    assert!(
        stdout.contains("counter thoth_bench_ticks_total 2\n"),
        "{stdout}"
    );
}

#[test]
fn the_shipped_default_config_loads() {
    let path = concat!(env!("CARGO_MANIFEST_DIR"), "/config/default.yaml");
    let out = bench(&["--config", path, "--ticks", "1", "--interval-ms", "0"]);
    assert!(
        out.status.success(),
        "{}",
        String::from_utf8_lossy(&out.stderr)
    );
    let shipped =
        thoth_engine::config::EngineConfig::from_yaml(&std::fs::read_to_string(path).unwrap())
            .unwrap();
    assert_eq!(
        shipped,
        thoth_engine::config::EngineConfig::default(),
        "default.yaml drifted from the defaults"
    );
}

#[test]
fn a_missing_config_flag_is_a_usage_error() {
    let out = bench(&[]);
    assert_eq!(out.status.code(), Some(2));
    assert!(String::from_utf8_lossy(&out.stderr).contains("--config"));
}

#[test]
fn unknown_flags_and_bad_numbers_are_usage_errors() {
    assert_eq!(
        bench(&["--config", "x", "--frobnicate"]).status.code(),
        Some(2)
    );
    assert_eq!(
        bench(&["--config", "x", "--ticks", "many"]).status.code(),
        Some(2)
    );
    assert_eq!(bench(&["--config"]).status.code(), Some(2));
}

#[test]
fn an_invalid_config_is_refused_with_the_offending_field() {
    let dir = tempfile::tempdir().unwrap();
    let config = write_config(&dir, "search:\n  rrf_k: 0\n");
    let out = bench(&["--config", &config]);
    assert_eq!(out.status.code(), Some(1));
    assert!(String::from_utf8_lossy(&out.stderr).contains("search.rrf_k"));
}

#[test]
fn an_unreadable_config_file_is_refused() {
    let out = bench(&["--config", "/nonexistent/engine.yaml"]);
    assert_eq!(out.status.code(), Some(1));
    assert!(String::from_utf8_lossy(&out.stderr).contains("/nonexistent/engine.yaml"));
}

#[test]
fn the_ingest_get_workload_writes_a_csv_and_reports_its_reads() {
    let dir = tempfile::tempdir().unwrap();
    let config = write_config(&dir, "");
    let workload = dir.path().join("workload.yaml");
    std::fs::write(
        &workload,
        "docs: 50\nbatch_docs: 5\nvector_dims: 8\ntick_interval: 10ms\n",
    )
    .unwrap();
    let csv = dir.path().join("out.csv");
    let out = bench(&[
        "--config",
        &config,
        "--workload",
        "ingest-get",
        "--workload-config",
        workload.to_str().unwrap(),
        "--data-dir",
        dir.path().join("shard").to_str().unwrap(),
        "--csv",
        csv.to_str().unwrap(),
    ]);
    let stderr = String::from_utf8_lossy(&out.stderr);
    assert!(out.status.success(), "{stderr}");
    assert!(
        stderr.contains("50 docs")
            && stderr.contains("0 misses, 0 stale, 0 resurrected, 0 mismatches"),
        "{stderr}"
    );
    let csv = std::fs::read_to_string(csv).unwrap();
    assert!(csv.starts_with("tick,elapsed_s,docs_acked,"), "{csv}");
    assert!(csv.lines().count() >= 2, "{csv}");
}

#[test]
fn workload_flags_are_checked() {
    assert_eq!(
        bench(&["--config", "x", "--workload", "nope", "--data-dir", "d"])
            .status
            .code(),
        Some(2)
    );
    assert_eq!(
        bench(&["--config", "x", "--workload", "ingest-get"])
            .status
            .code(),
        Some(2),
        "--data-dir is required"
    );
}

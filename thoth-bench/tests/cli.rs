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
    let yaml = std::fs::read_to_string(path).unwrap();
    // A field the file omits takes its default, so the values alone cannot catch it: compare the
    // key paths too, in order. Values are left to the check below ("24h" vs serde's "1day").
    let listed = key_paths(&serde_yaml_ng::from_str(&yaml).unwrap());
    let expected = key_paths(
        &serde_yaml_ng::from_str(&thoth_engine::config::EngineConfig::default().to_yaml()).unwrap(),
    );
    let missing: Vec<_> = expected.iter().filter(|p| !listed.contains(p)).collect();
    let extra: Vec<_> = listed.iter().filter(|p| !expected.contains(p)).collect();
    assert!(
        missing.is_empty() && extra.is_empty(),
        "default.yaml must list every EngineConfig field: missing {missing:?}, unknown {extra:?}"
    );
    assert_eq!(
        listed, expected,
        "default.yaml lists fields out of the struct's order"
    );
    let shipped = thoth_engine::config::EngineConfig::from_yaml(&yaml).unwrap();
    assert_eq!(
        shipped,
        thoth_engine::config::EngineConfig::default(),
        "default.yaml drifted from the defaults"
    );
}

/// Every leaf's dotted key path (`log.seal_age`), in document order.
fn key_paths(value: &serde_yaml_ng::Value) -> Vec<String> {
    let Some(map) = value.as_mapping() else {
        return vec![String::new()];
    };
    map.iter()
        .flat_map(|(key, child)| {
            let key = key.as_str().expect("config keys are strings");
            key_paths(child)
                .into_iter()
                .map(move |rest| match rest.as_str() {
                    "" => key.to_owned(),
                    _ => format!("{key}.{rest}"),
                })
        })
        .collect()
}

#[test]
fn the_shipped_gate_budgets_load() {
    for (file, budget) in [
        ("gate-512m.yaml", 536870912u64),
        ("gate-4g.yaml", 4294967296),
        ("gate-16g.yaml", 17179869184),
        ("soak-1m.yaml", 1610612736), // no budget line: the 1.5 GiB default
        ("droplet-32g-balanced.yaml", 34359738368),
        ("droplet-32g-write.yaml", 34359738368),
        ("droplet-32g-read.yaml", 34359738368),
    ] {
        let path = format!("{}/config/{file}", env!("CARGO_MANIFEST_DIR"));
        let config =
            thoth_engine::config::EngineConfig::from_yaml(&std::fs::read_to_string(&path).unwrap())
                .unwrap_or_else(|e| panic!("{file}: {e}"));
        assert_eq!(config.memory.engine_budget_bytes, budget, "{file}");
    }
}

#[test]
fn the_shipped_soak_workloads_load() {
    for file in [
        "soak-balanced.yaml",
        "soak-write-heavy.yaml",
        "soak-read-heavy.yaml",
        "soak-large-searches.yaml",
    ] {
        let path = format!("{}/config/{file}", env!("CARGO_MANIFEST_DIR"));
        // soak-profile.sh's lines come first, then the workload's.
        let yaml = format!(
            "docs: 1000\nlinger: 15m\n{}",
            std::fs::read_to_string(&path).unwrap()
        );
        thoth_bench::soak::SoakConfig::from_yaml(&yaml).unwrap_or_else(|e| panic!("{file}: {e}"));
    }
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
fn the_soak_workload_writes_a_csv_and_a_plot_and_reports_its_checks() {
    let dir = tempfile::tempdir().unwrap();
    // Seals soon, so the indexes catch up quickly after ingest.
    let config = write_config(
        &dir,
        "log:\n  seal_age: 200ms\n  maintenance_interval: 5ms\n",
    );
    let workload = dir.path().join("workload.yaml");
    // Enough that the writers outlive several ticks on a fast disk: the CPU of one gone before it
    // was seen is in no column (thoth-ng-5eyq.131).
    std::fs::write(
        &workload,
        "docs: 1200\nbatch_docs: 5\npayload_bytes: 100\nvector_dims: 8\nvocab_size: 100\n\
         ingest_threads: 2\nget_threads: 1\nsearch_threads: 1\ndelete_every: 0\n\
         final_search_checks: 8\ntick_interval: 10ms\n",
    )
    .unwrap();
    let csv = dir.path().join("out.csv");
    let plot = dir.path().join("out.svg");
    let out = bench(&[
        "--config",
        &config,
        "--workload",
        "soak",
        "--workload-config",
        workload.to_str().unwrap(),
        "--data-dir",
        dir.path().join("data").to_str().unwrap(),
        "--csv",
        csv.to_str().unwrap(),
        "--plot",
        plot.to_str().unwrap(),
    ]);
    let stderr = String::from_utf8_lossy(&out.stderr);
    // At this size only correctness is judged: memory criteria need gate-scale runs.
    assert!(stderr.contains("soak: 1200 docs"), "{stderr}");
    assert!(
        stderr.contains("0 misses, 0 stale, 0 resurrected, 0 mismatches")
            && stderr.contains("0 search misses, 0 stale hits, 0 phantoms"),
        "{stderr}"
    );
    let csv = std::fs::read_to_string(csv).unwrap();
    assert!(csv.starts_with("tick,elapsed_s,docs_acked,"), "{csv}");
    let svg = std::fs::read_to_string(plot).unwrap();
    assert!(
        svg.starts_with("<svg") && svg.contains("<polyline"),
        "{svg}"
    );
    assert!(svg.contains("pool_memtable_bytes") && svg.contains("get_p99_s"));
    assert!(svg.contains("CPU by thread group") && svg.contains("cpu_writer_cores"));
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
    assert_eq!(
        bench(&[
            "--config",
            "x",
            "--workload",
            "soak",
            "--data-dir",
            "d",
            "--plot",
            "p.svg"
        ])
        .status
        .code(),
        Some(2),
        "--plot needs --csv"
    );
    assert_eq!(
        bench(&["--config", "x", "--report", "r.json"])
            .status
            .code(),
        Some(2),
        "--report needs --workload api"
    );
    // The api workload takes no --data-dir for a Server elsewhere: not a usage error.
    assert_eq!(
        bench(&["--config", "x", "--workload", "api"]).status.code(),
        Some(1)
    );
}

#[test]
fn help_prints_the_usage_and_exits_0() {
    for flag in ["--help", "-h"] {
        let out = bench(&[flag]);
        assert_eq!(out.status.code(), Some(0), "{flag}");
        assert!(String::from_utf8_lossy(&out.stdout).starts_with("usage: thoth-bench"));
        let out = Command::new(env!("CARGO_BIN_EXE_search-load"))
            .arg(flag)
            .output()
            .unwrap();
        assert_eq!(out.status.code(), Some(0), "{flag}");
        assert!(String::from_utf8_lossy(&out.stdout).starts_with("usage: search-load"));
    }
}

/// A flag the invocation would not use is refused rather than ignored.
#[test]
fn flags_the_run_would_not_use_are_refused() {
    let soak = ["--workload", "soak", "--data-dir", "d"];
    let ingest_get = ["--workload", "ingest-get", "--data-dir", "d", "--csv", "c"];
    for (extra, why) in [
        (
            vec!["--workload-config", "w.yaml"],
            "--workload-config needs --workload",
        ),
        (vec!["--data-dir", "d"], "--data-dir needs --workload"),
        (vec!["--csv", "c.csv"], "--csv needs --workload"),
        (
            [&soak[..], &["--ticks", "2"]].concat(),
            "--ticks is only used without --workload",
        ),
        (
            [&soak[..], &["--interval-ms", "5"]].concat(),
            "--interval-ms is only used",
        ),
        (
            vec!["--workload", "api", "--csv", "c.csv"],
            "--csv is not used by the api workload",
        ),
        (
            [&ingest_get[..], &["--plot", "p"]].concat(),
            "--plot is not used by the ingest-get workload",
        ),
    ] {
        let out = bench(&[&["--config", "x"][..], &extra].concat());
        let stderr = String::from_utf8_lossy(&out.stderr);
        assert_eq!(out.status.code(), Some(2), "{extra:?}: {stderr}");
        assert!(stderr.contains(why), "{extra:?}: {stderr}");
    }
}

#[test]
fn an_unparsable_thoth_log_is_named_on_stderr() {
    let out = Command::new(env!("CARGO_BIN_EXE_thoth-bench"))
        .args(["--config", "/nonexistent/engine.yaml"])
        .env("THOTH_LOG", "x=nope")
        .output()
        .unwrap();
    let stderr = String::from_utf8_lossy(&out.stderr);
    assert!(
        stderr.contains("THOTH_LOG=\"x=nope\" does not parse"),
        "{stderr}"
    );
    assert_eq!(out.status.code(), Some(1), "{stderr}");
}

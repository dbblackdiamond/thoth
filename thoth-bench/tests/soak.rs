//! The soak gate workload at small N: concurrent ingest, rewrites, Delete jobs, gets and
//! BM25/ANN/hybrid/filter searches across seals agree with the reference model, on one Shard
//! and on two sharing an Engine, and every tick reports the gate's columns.
use std::sync::Arc;
use std::time::Duration;
use thoth_bench::dataset::Dataset;
use thoth_bench::soak::{run, RealConfig, RealSet, Report, Sample, SoakConfig};
use thoth_engine::config::EngineConfig;
use thoth_engine::fs::RealFs;
use thoth_engine::telemetry::Telemetry;

fn small_engine() -> EngineConfig {
    let mut c = EngineConfig::default();
    c.pack.block_target_min_bytes = 16 * 1024;
    c.pack.block_target_max_bytes = 64 * 1024;
    c.log.seal_size_bytes = 256 * 1024;
    c.log.seal_age = Duration::from_millis(200);
    c.log.maintenance_interval = Duration::from_millis(5);
    c.compaction.small_pack_max_bytes = 256 * 1024;
    c.compaction.interval = Duration::from_millis(50);
    c.projection.poll_interval = Duration::from_millis(5);
    c.memory.memtable_bytes = 256 * 1024;
    c.vector.ivf_list_count = 8;
    c.vector.max_ivf_lists = 8;
    c.vector.nprobe = 2;
    c.vector.training_sample_vectors = 200;
    c.validate().unwrap();
    c
}

fn soak(shards: u32) -> (Report, String) {
    soak_with(shards, "")
}

/// The small soak, with `extra` YAML appended.
fn soak_with(shards: u32, extra: &str) -> (Report, String) {
    let dir = tempfile::tempdir().unwrap();
    // 2 of 8 lists probed over ~1000 documents measured recall@10 0.92 to 0.94. The settle
    // timeout only bounds a hang: the Delete jobs wait for the Deriver's Segments, which a loaded
    // machine slows, finishing 25 s after a 12 s ingest beside a workspace test run and 32 busy
    // loops, and up to 220 s after it with fsync loops besides (thoth-ng-yyyx.102).
    let workload = SoakConfig::from_yaml(&format!(
        "docs: 1200\nbatch_docs: 10\npayload_bytes: 200\nvector_dims: 16\nvector_latent_dims: 4\n\
         vocab_size: 500\nshards: {shards}\ningest_threads: 4\nget_threads: 2\nsearch_threads: 2\n\
         rewrite_every: 2\ndelete_every: 5\nfinal_search_checks: 200\ntick_interval: 20ms\n\
         settle_timeout: 300s\ncriteria:\n  min_recall_at_10: 0.8\n{extra}"
    ))
    .unwrap();
    let telemetry = Telemetry::new();
    let mut csv = Vec::new();
    let report = run(
        Arc::new(RealFs),
        dir.path(),
        small_engine(),
        &workload,
        &telemetry,
        &mut csv,
    )
    .unwrap();
    (report, String::from_utf8(csv).unwrap())
}

fn check(report: &Report) {
    assert_eq!(report.docs_acked, 1200);
    assert!(report.rewrites_acked > 10, "{report:?}");
    assert!(report.delete_jobs > 5, "{report:?}");
    assert!(report.gets >= 1200, "the final pass reads every document");
    assert!(report.searches >= 200, "{report:?}");
    assert!(
        report.search_checked > 500,
        "filter checks judged documents: {report:?}"
    );
    assert!(report.recall_at_10.is_some(), "measured after the run");
    assert_eq!(
        judged_at_this_size(report),
        Vec::<String>::new(),
        "{report:?}"
    );
}

/// The gate's failures this small soak judges.
fn judged_at_this_size(report: &Report) -> Vec<String> {
    // Memory and latency criteria are judged at gate scale; at this size only correctness and
    // the stall are: an absolute 0.3 s search p99 (xh0) here judges the host's load (b679).
    report
        .gate_failures()
        .into_iter()
        .filter(|f| !f.contains("grew") && !f.contains("resident memory") && !f.contains("p99"))
        .collect()
}

#[test]
fn a_small_soak_leaves_search_p99_to_gate_scale_but_still_judges_search_correctness() {
    let report = Report {
        search_misses: 1,
        samples: vec![Sample {
            docs: 100,
            search_seconds: [vec![], vec![0.5], vec![]],
            ..Sample::default()
        }],
        ..Report::default()
    };
    let all = report.gate_failures();
    assert!(
        all.iter()
            .any(|f| f.starts_with("search vector p99 0.500000 s")),
        "the gate itself still fails a slow search: {all:?}"
    );
    assert_eq!(judged_at_this_size(&report), ["1 search misses"]);
}

#[test]
fn a_soak_on_one_shard_reads_and_searches_exactly_what_was_written() {
    let (report, csv) = soak(1);
    check(&report);
    let mut lines = csv.lines();
    let header: Vec<&str> = lines.next().unwrap().split(',').collect();
    for col in [
        "delete_jobs",
        "searches",
        "get_p99_s",
        "search_p99_s",
        "commit_p99_s",
        "resident_bytes",
        "engine_resident_bytes",
        "unaccounted_bytes",
        "pool_lexicon_cache_bytes",
        "pool_ann_cache_budget_bytes",
        "heap_in_use_bytes",
        "cpu_total_cores",
        "cpu_compaction_cores",
        "disk_write_bytes_per_s",
        "fs_read_reader_bytes_per_s",
        "fs_write_log_bytes_per_s",
        "fs_syncs_log_per_s",
        "fs_pack_opens_per_s",
        "fs_read_bytes_per_get",
        "log_syncs_per_s",
        "compaction_bytes_in_per_s",
        "cache_block_cache_hit_ratio",
        "cache_lexicon_cache_misses_per_s",
        "query_skip_tables_peak_bytes",
        "query_vector_probe_over_budget",
        "cpu_mhz_mean",
        "cpu_mhz_min",
        "cpu_throttle_events",
        "open_fds",
    ] {
        assert!(header.contains(&col), "{col}: {header:?}");
    }
    let rows: Vec<Vec<&str>> = lines.map(|l| l.split(',').collect()).collect();
    assert!(rows.len() >= 3 && rows.iter().all(|r| r.len() == header.len()));
    let at = |row: &Vec<&str>, name: &str| -> String {
        row[header.iter().position(|h| *h == name).unwrap()].to_string()
    };
    // Tick 0 is the resident baseline before the Engine opened.
    assert_eq!(at(&rows[0], "tick"), "0");
    assert!(at(&rows[0], "resident_bytes").parse::<u64>().unwrap() > 0);
    assert!(at(&rows[0], "heap_in_use_bytes").parse::<u64>().unwrap() > 0);
    let last = rows.last().unwrap();
    assert_eq!(at(last, "docs_acked"), "1200");
    assert_eq!(at(last, "delete_jobs"), report.delete_jobs.to_string());
    assert_eq!(
        at(last, "recall_at_10"),
        report.recall_at_10.unwrap().to_string()
    );
    assert_eq!(at(&rows[1], "recall_at_10"), "", "only after the run");
    assert_eq!(at(&rows[0], "open_fds"), "", "not sampled at tick 0");
    if cfg!(any(target_os = "linux", target_os = "macos")) {
        // The Shard's log, Packs and fjall's files at least.
        assert!(at(last, "open_fds").parse::<u64>().unwrap() > 3);
    }
    // After the run no search holds anything: the kinds sum to the pool, all entries.
    let kinds = ["entries", "filter_matches", "skip_tables", "vector_probe"];
    let held: Vec<f64> = (kinds.iter())
        .map(|k| at(last, &format!("query_{k}_bytes")).parse().unwrap())
        .collect();
    let pool: f64 = at(last, "pool_query_bytes").parse().unwrap();
    assert_eq!((held[0], held[1..].iter().sum::<f64>()), (pool, 0.0));
    let peak = |k: &str| -> f64 { at(last, &format!("query_{k}_peak_bytes")).parse().unwrap() };
    assert!(peak("skip_tables") > 0.0 && peak("vector_probe") > 0.0);
    assert_eq!(report.samples.len(), rows.len() - 1, "one Sample per tick");
    // Who spent CPU and moved bytes: some tick saw each of these busy.
    let busy = |name: &str| {
        rows[1..]
            .iter()
            .any(|r| at(r, name).parse::<f64>().unwrap() > 0.0)
    };
    for col in [
        "cpu_total_cores",
        "cpu_writer_cores",
        "cpu_reader_cores",
        "fs_write_log_bytes_per_s",
        "fs_read_reader_bytes_per_s",
        "fs_read_searcher_bytes_per_s",
        "fs_read_bytes_per_get",
        "log_syncs_per_s",
        "cache_block_cache_hit_ratio",
        "heap_in_use_bytes",
        "search_text_p99_s",
        "search_vector_p99_s",
        "search_hybrid_p99_s",
        "search_filter_p99_s",
        "search_vector_p50_s",
        // Per search clause (thoth-ng-o1qu).
        "text_clauses_per_s",
        "text_clause_wall_ms",
        "text_blocks_decoded_per_clause",
        "vector_clauses_per_s",
        "vector_clause_wall_ms",
        "vector_lists_probed_per_clause",
        "vector_codes_scored_per_clause",
        "vector_rerank_candidates_per_clause",
        "vector_caller_shares_per_clause",
    ] {
        assert!(busy(col), "{col} never above zero");
    }
    if cfg!(any(target_os = "linux", target_os = "macos")) {
        assert!(busy("text_clause_cpu_ms") && busy("vector_clause_cpu_ms"));
    }
    // The clause columns follow `lingering`, then the large searches' two, and every one is in
    // the header.
    let lingering = header.iter().position(|h| *h == "lingering").unwrap();
    assert_eq!(header.len(), lingering + 19, "{header:?}");
    assert_eq!(
        header[lingering + 17..],
        ["large_searches", "large_search_p99_s"]
    );
    assert_eq!(at(last, "large_searches"), "0", "off by default");
    // Rerank bytes stay 0 where every frame is a block cache hit (this small run on Linux).
    for col in [
        "text_blocks_skipped_per_clause",
        "vector_rerank_pack_bytes_per_clause",
        "vector_reader_shares_per_clause",
        "search_exclusion_run_ms_per_s",
        "malloc_trim_ms_per_s",
    ] {
        assert!(header.contains(&col), "{col}");
    }
}

#[test]
fn a_soak_on_two_shards_of_one_engine_reads_and_searches_exactly_what_was_written() {
    let (report, _) = soak(2);
    check(&report);
    assert!(report.max_commit_p99 > 0.0);
}

#[test]
fn a_soak_with_token_vectors_refuses_a_wrong_shape_and_reads_every_row_back() {
    let mv = |rows: &str| format!("multi_vector:\n  {rows}\n  dims: 8\n");
    assert!(SoakConfig::from_yaml(&mv("min_rows: 7\n  max_rows: 6")).is_err());
    // Every get and the final pass compare the token rows too, so a lost or altered row is a
    // mismatch.
    let (report, _) = soak_with(1, &mv("min_rows: 2\n  max_rows: 6"));
    check(&report);
    assert_eq!(report.refused_shapes, 1);
}

#[test]
fn a_lingering_soak_searches_on_after_ingest_until_the_builds_go_quiet_unjudged() {
    // The cap only bounds a hang: how long the builds take to go quiet is the host's load (past
    // 15 s at 4x CPU oversubscription, thoth-ng-yyyx.106).
    const CAP: f64 = 300.0;
    let (report, csv) = soak_with(1, &format!("linger: {CAP}s\nlinger_quiet: 300ms\n"));
    check(&report);
    let mut lines = csv.lines();
    let header: Vec<&str> = lines.next().unwrap().split(',').collect();
    let rows: Vec<Vec<&str>> = lines.map(|l| l.split(',').collect()).collect();
    let at = |row: &Vec<&str>, name: &str| -> f64 {
        row[header.iter().position(|h| *h == name).unwrap()]
            .parse()
            .unwrap()
    };
    let ticks: Vec<f64> = rows.iter().map(|r| at(r, "tick")).collect();
    assert!(ticks.windows(2).all(|w| w[1] == w[0] + 1.0), "{ticks:?}");
    let linger: Vec<&Vec<&str>> = rows.iter().filter(|r| at(r, "lingering") == 1.0).collect();
    // Two ticks at least, as searches are compared across them: how many fit in the 300 ms quiet
    // window is the host's load (one in 20 under 12 busy loops on everest had fewer than 10).
    assert!(linger.len() >= 2, "{} lingering ticks", linger.len());
    assert!(linger.iter().all(|r| at(r, "docs_acked") == 1200.0));
    let searches = |r: &Vec<&str>| at(r, "searches");
    assert!(
        searches(linger.last().unwrap()) > searches(linger[0]),
        "searchers go on"
    );
    // Ended by the quiet builds, not the cap, which a capped linger's ticks span less a tick or
    // two at its ends.
    let last = linger.last().unwrap();
    assert_eq!(at(last, "pool_index_build_bytes"), 0.0);
    assert!(at(last, "elapsed_s") - at(linger[0], "elapsed_s") < CAP - 10.0);
    // The criteria judge the other ticks only: the gate stays comparable with a run without.
    assert_eq!(report.samples.len(), rows.len() - 1 - linger.len());
}

/// thoth-ng-8x1c: `large_search_threads` run vector searches of `large_search_top_k` beside the
/// searchers, counted and timed in their own columns; the run still reads and searches exactly
/// what was written.
#[test]
fn a_soak_with_large_searches_runs_them_beside_the_searchers() {
    let (report, csv) = soak_with(1, "large_search_threads: 1\nlarge_search_top_k: 100\n");
    check(&report);
    let mut lines = csv.lines();
    let header: Vec<&str> = lines.next().unwrap().split(',').collect();
    let rows: Vec<Vec<&str>> = lines.map(|l| l.split(',').collect()).collect();
    let at = |row: &Vec<&str>, name: &str| -> f64 {
        row[header.iter().position(|h| *h == name).unwrap()]
            .parse()
            .unwrap()
    };
    assert!(at(rows.last().unwrap(), "large_searches") > 0.0);
    assert!(rows.iter().any(|r| at(r, "large_search_p99_s") > 0.0));
    assert!(SoakConfig::from_yaml("large_search_top_k: 0\n").is_err());
}

#[test]
fn a_soak_config_rejects_unknown_fields_and_zero_sizes() {
    assert!(SoakConfig::from_yaml("dokcs: 5\n").is_err());
    assert!(SoakConfig::from_yaml("shards: 0\n").is_err());
    assert!(SoakConfig::from_yaml("criteria:\n  slack: 1\n").is_err());
    assert_eq!(SoakConfig::from_yaml("").unwrap(), SoakConfig::default());
    let c = SoakConfig::from_yaml("criteria:\n  rss_slack_bytes: 7\n").unwrap();
    assert_eq!(c.criteria.rss_slack_bytes, 7);
    assert_eq!(
        c.criteria.max_slope_fraction, 0.05,
        "the rest keep defaults"
    );
}

fn fbin(path: &std::path::Path, rows: &[Vec<f32>]) {
    let mut b = Vec::new();
    b.extend((rows.len() as u32).to_le_bytes());
    b.extend((rows[0].len() as u32).to_le_bytes());
    b.extend(rows.iter().flatten().flat_map(|x| x.to_le_bytes()));
    std::fs::write(path, b).unwrap();
}

/// `scripts/fetch-cohere-wiki.py`'s layout for 1200 documents of 16 dims and 100 queries, drawn
/// from a distribution unlike the soak's own (other seed and latent dims).
fn real_fixture() -> (tempfile::TempDir, Vec<Vec<f32>>, Vec<Vec<f32>>) {
    let dir = tempfile::tempdir().unwrap();
    let data = Dataset::new(7, 300, 1.0, 16, 3);
    let mut x = 99u64;
    let base: Vec<Vec<f32>> = (0..1200).map(|_| data.vector(&mut x)).collect();
    let queries: Vec<Vec<f32>> = (0..100).map(|_| data.vector(&mut x)).collect();
    fbin(&dir.path().join("base.fbin"), &base);
    fbin(&dir.path().join("queries.fbin"), &queries);
    let line = |i: usize, x: &mut u64| {
        format!(
            "{{\"_id\": \"{i}\", \"url\": \"u\", \"title\": \"t{i} \\\"q\\\" é\", \"text\": \"{}\"}}\n",
            data.text(x, 120)
        )
    };
    let corpus: String = (0..1200).map(|i| line(i, &mut x)).collect();
    std::fs::write(dir.path().join("corpus.jsonl"), corpus).unwrap();
    let qs: String = (0..10).map(|i| line(i, &mut x)).collect();
    std::fs::write(dir.path().join("queries.jsonl"), qs).unwrap();
    (dir, base, queries)
}

#[test]
fn a_real_data_soak_takes_vectors_queries_and_text_from_the_files() {
    let (dir, base, queries) = real_fixture();
    let c = RealConfig {
        dir: dir.path().into(),
        text: true,
    };
    let real = RealSet::open(&c, 1200, 16).unwrap();
    assert_eq!(real.vector(5), &base[5][..]);
    assert_eq!(real.query(103), &queries[3][..], "queries wrap around");
    let text = real.text(7).unwrap().unwrap();
    assert!(text.starts_with("t7 \"q\" é\nw"), "{text}");
    assert_eq!(real.query_text(12), Some("t2 \"q\" é"));
    let off = RealSet::open(
        &RealConfig {
            text: false,
            ..c.clone()
        },
        1200,
        16,
    )
    .unwrap();
    assert!(off.text(7).is_none() && off.query_text(0).is_none());

    // The run's every read is checked against those rows and lines, the final pass's vectors too.
    let yaml = format!("real:\n  dir: {}\n  text: true\n", dir.path().display());
    let (report, _) = soak_with(1, &yaml);
    check(&report);
}

#[test]
fn real_data_that_does_not_fit_the_soak_is_an_error() {
    let (dir, _, _) = real_fixture();
    let c = RealConfig {
        dir: dir.path().into(),
        text: true,
    };
    let err = |docs, dims| RealSet::open(&c, docs, dims).err().unwrap();
    assert!(err(1200, 8).contains("16 dims"), "{}", err(1200, 8));
    assert!(err(1201, 16).contains("1200 rows"), "{}", err(1201, 16));
    let p = dir.path();
    // A corpus short of the docs, a line that is no JSON row, a truncated vector file.
    let corpus = std::fs::read_to_string(p.join("corpus.jsonl")).unwrap();
    let short: String = corpus
        .lines()
        .take(1000)
        .map(|l| format!("{l}\n"))
        .collect();
    std::fs::write(p.join("corpus.jsonl"), &short).unwrap();
    assert!(err(1200, 16).contains("1000 lines"), "{}", err(1200, 16));
    std::fs::write(
        p.join("corpus.jsonl"),
        format!("{short}{}", "{\"title\": 3}\n".repeat(200)),
    )
    .unwrap();
    let real = RealSet::open(&c, 1200, 16).unwrap();
    assert!(
        real.text(1100).unwrap().is_err(),
        "parsed when read: the writer fails on it"
    );
    std::fs::write(p.join("queries.jsonl"), "not json\n").unwrap();
    assert!(
        err(1200, 16).contains("queries.jsonl: line 1"),
        "{}",
        err(1200, 16)
    );
    let b = std::fs::read(p.join("base.fbin")).unwrap();
    std::fs::write(p.join("base.fbin"), &b[..b.len() - 1]).unwrap();
    assert!(err(1200, 16).contains("base.fbin"), "{}", err(1200, 16));
}

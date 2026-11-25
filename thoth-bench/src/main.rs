//! Gate harness for the thoth storage engine.
//!
//! `thoth-bench --config <engine.yaml> [--ticks N] [--interval-ms MS]` prints metrics snapshots.
//!
//! `thoth-bench --config <engine.yaml> --workload ingest-get --data-dir <dir>
//! [--workload-config <workload.yaml>] [--csv <out.csv>]` runs the ingest + get gate workload
//! (see README.md), writing one CSV row per tick, and fails if any read was wrong.
//!
//! `thoth-bench --config <engine.yaml> --workload soak --data-dir <dir>
//! [--workload-config <workload.yaml>] [--csv <out.csv> [--plot <out.svg>]]` runs the full gate
//! soak (see README.md) and fails unless every pass criterion holds.
//!
//! `thoth-bench --config <engine.yaml> --workload api --workload-config <workload.yaml>
//! [--data-dir <dir>] [--report <out.json>]` drives a Server's ingest and search over HTTP (see
//! README.md): one it starts in-process over `--data-dir`, or the one the workload names.
use std::path::Path;
use std::process::ExitCode;
use std::sync::Arc;
use std::time::Duration;
use thoth_bench::api::{self, ApiConfig};
use thoth_bench::ingest_get::{self, IngestGetConfig};
use thoth_bench::plot;
use thoth_bench::soak::{self, SoakConfig};
use thoth_engine::config::EngineConfig;
use thoth_engine::fs::RealFs;
use thoth_engine::telemetry::{record_pool_budgets, Telemetry};

const USAGE: &str = "usage: thoth-bench --config <engine.yaml> [--ticks N] [--interval-ms MS]
       thoth-bench --config <engine.yaml> --workload ingest-get --data-dir <dir> \
[--workload-config <workload.yaml>] [--csv <out.csv>]
       thoth-bench --config <engine.yaml> --workload soak --data-dir <dir> \
[--workload-config <workload.yaml>] [--csv <out.csv> [--plot <out.svg>]]
       thoth-bench --config <engine.yaml> --workload api --workload-config <workload.yaml> \
[--data-dir <dir>] [--report <out.json>]
       thoth-bench --help";

struct Args {
    config: String,
    ticks: u64,
    interval: Duration,
    workload: Option<String>,
    workload_config: Option<String>,
    data_dir: Option<String>,
    csv: Option<String>,
    plot: Option<String>,
    report: Option<String>,
}

/// Exit 2: bad command line. Exit 1: the run itself failed. `--help`: the usage, exit 0.
enum Failure {
    Usage(String),
    Run(String),
    Help,
}

fn parse_args(mut args: impl Iterator<Item = String>) -> Result<Args, Failure> {
    let (mut config, mut ticks, mut interval_ms) = (None, None, None);
    let (mut workload, mut workload_config, mut data_dir, mut csv) = (None, None, None, None);
    let (mut plot, mut report) = (None, None);
    while let Some(flag) = args.next() {
        let mut value = || {
            args.next()
                .ok_or_else(|| Failure::Usage(format!("{flag} needs a value")))
        };
        let number = |v: String| {
            v.parse::<u64>()
                .map_err(|_| Failure::Usage(format!("{flag}: not a number: {v}")))
        };
        match flag.as_str() {
            "--help" | "-h" => return Err(Failure::Help),
            "--config" => config = Some(value()?),
            "--ticks" => ticks = Some(number(value()?)?),
            "--interval-ms" => interval_ms = Some(number(value()?)?),
            "--workload" => workload = Some(value()?),
            "--workload-config" => workload_config = Some(value()?),
            "--data-dir" => data_dir = Some(value()?),
            "--csv" => csv = Some(value()?),
            "--plot" => plot = Some(value()?),
            "--report" => report = Some(value()?),
            _ => return Err(Failure::Usage(format!("unknown argument {flag}"))),
        }
    }
    let config = config.ok_or_else(|| Failure::Usage("--config is required".into()))?;
    match workload.as_deref() {
        None | Some("ingest-get" | "soak" | "api") => {}
        Some(w) => return Err(Failure::Usage(format!("unknown workload {w}"))),
    }
    let api = workload.as_deref() == Some("api");
    // The api workload needs a data directory only for a Server it starts itself.
    if workload.is_some() && !api && data_dir.is_none() {
        return Err(Failure::Usage("--workload needs --data-dir".into()));
    }
    if report.is_some() && !api {
        return Err(Failure::Usage("--report needs --workload api".into()));
    }
    // A flag the run would not use is refused, so a command line never seems to do more than
    // it does.
    let unused = match workload.as_deref() {
        None => [
            ("--workload-config", workload_config.is_some()),
            ("--data-dir", data_dir.is_some()),
            ("--csv", csv.is_some()),
        ]
        .into_iter()
        .find(|(_, given)| *given)
        .map(|(flag, _)| format!("{flag} needs --workload")),
        Some(w) => [
            ("--ticks", ticks.is_some()),
            ("--interval-ms", interval_ms.is_some()),
        ]
        .into_iter()
        .find(|(_, given)| *given)
        .map(|(flag, _)| format!("{flag} is only used without --workload"))
        .or_else(|| (api && csv.is_some()).then(|| "--csv is not used by the api workload".into()))
        .or_else(|| {
            (plot.is_some() && w != "soak")
                .then(|| format!("--plot is not used by the {w} workload, only by soak"))
        }),
    };
    if let Some(why) = unused {
        return Err(Failure::Usage(why));
    }
    if plot.is_some() && csv.is_none() {
        return Err(Failure::Usage("--plot needs --csv".into()));
    }
    Ok(Args {
        config,
        ticks: ticks.unwrap_or(1),
        interval: Duration::from_millis(interval_ms.unwrap_or(1000)),
        workload,
        workload_config,
        data_dir,
        csv,
        plot,
        report,
    })
}

fn read(path: &str) -> Result<String, Failure> {
    std::fs::read_to_string(path).map_err(|e| Failure::Run(format!("{path}: {e}")))
}

fn run(args: Args) -> Result<(), Failure> {
    let config = EngineConfig::from_yaml(&read(&args.config)?)
        .map_err(|e| Failure::Run(format!("{}: {e}", args.config)))?;
    let telemetry = Telemetry::new();
    telemetry
        .install_global()
        .map_err(|e| Failure::Run(e.to_string()))?;
    record_pool_budgets(&config);
    tracing::info!(config = %args.config, budget = config.memory.engine_budget_bytes, "bench started");
    match args.workload.as_deref() {
        Some("soak") => return run_soak(args, config, &telemetry),
        Some("api") => return run_api(args, config, &telemetry),
        // parse_args admits only ingest-get besides those.
        Some(_) => return run_ingest_get(args, config, &telemetry),
        None => {}
    }
    for tick in 1..=args.ticks {
        if tick > 1 {
            std::thread::sleep(args.interval);
        }
        metrics::counter!("thoth_bench_ticks_total").increment(1);
        print!("# tick {tick}\n{}", telemetry.snapshot());
    }
    Ok(())
}

fn run_ingest_get(args: Args, config: EngineConfig, telemetry: &Telemetry) -> Result<(), Failure> {
    let workload = match &args.workload_config {
        Some(path) => IngestGetConfig::from_yaml(&read(path)?)
            .map_err(|e| Failure::Run(format!("{path}: {e}")))?,
        None => IngestGetConfig::default(),
    };
    let mut csv = csv_out(&args)?;
    let dir = std::path::PathBuf::from(args.data_dir.expect("checked by parse_args"));
    let report = ingest_get::run(
        Arc::new(RealFs),
        &dir,
        config,
        &workload,
        telemetry,
        &mut *csv,
    )
    .map_err(Failure::Run)?;
    csv.flush().map_err(|e| Failure::Run(e.to_string()))?;
    eprintln!(
        "ingest-get: {} docs and {} rewrites in {:.1} s ({:.0} docs/s), {} gets, {} misses, \
         {} stale, {} resurrected, {} mismatches",
        report.docs_acked,
        report.rewrites_acked,
        report.ingest_seconds,
        report.docs_acked as f64 / report.ingest_seconds.max(1e-9),
        report.gets,
        report.misses,
        report.stale,
        report.resurrected,
        report.mismatches
    );
    let failures = report.gate_failures();
    if !failures.is_empty() {
        return Err(Failure::Run(format!(
            "gate failed: {}",
            failures.join("; ")
        )));
    }
    Ok(())
}

fn csv_out(args: &Args) -> Result<Box<dyn std::io::Write>, Failure> {
    Ok(match &args.csv {
        Some(path) => Box::new(std::io::BufWriter::new(
            std::fs::File::create(path).map_err(|e| Failure::Run(format!("{path}: {e}")))?,
        )),
        None => Box::new(std::io::stdout()),
    })
}

fn run_soak(args: Args, config: EngineConfig, telemetry: &Telemetry) -> Result<(), Failure> {
    let workload = match &args.workload_config {
        Some(path) => {
            SoakConfig::from_yaml(&read(path)?).map_err(|e| Failure::Run(format!("{path}: {e}")))?
        }
        None => SoakConfig::default(),
    };
    let mut csv = csv_out(&args)?;
    let dir = std::path::PathBuf::from(args.data_dir.as_deref().expect("checked by parse_args"));
    let r = soak::run(
        Arc::new(RealFs),
        &dir,
        config,
        &workload,
        telemetry,
        &mut *csv,
    )
    .map_err(Failure::Run)?;
    csv.flush().map_err(|e| Failure::Run(e.to_string()))?;
    drop(csv);
    if let (Some(csv_path), Some(out)) = (&args.csv, &args.plot) {
        let svg =
            plot::svg(&read(csv_path)?).map_err(|e| Failure::Run(format!("{csv_path}: {e}")))?;
        std::fs::write(out, svg).map_err(|e| Failure::Run(format!("{out}: {e}")))?;
    }
    // Before the summary, so the log still ends with it, or with the failure.
    let (lines, failures) = r.gate();
    for line in lines {
        eprintln!("soak gate: {line}");
    }
    eprintln!(
        "soak: {} docs and {} rewrites in {:.1} s ({:.0} docs/s), {} Delete jobs done at {:.1} s, on \
         {} Shards, \
         commit p99 up to {:.3} s; {} gets: {} misses, {} stale, {} resurrected, {} mismatches; \
         {} searches, {} documents checked: {} search misses, {} stale hits, {} phantoms \
         ({} hits on Batches not acknowledged yet); ANN recall@10 {:.3} over {} queries \
         (exact neighbours in {:.1} s)",
        r.docs_acked,
        r.rewrites_acked,
        r.ingest_seconds,
        r.docs_acked as f64 / r.ingest_seconds.max(1e-9),
        r.delete_jobs,
        r.jobs_seconds,
        workload.shards,
        r.max_commit_p99,
        r.gets,
        r.misses,
        r.stale,
        r.resurrected,
        r.mismatches,
        r.searches,
        r.search_checked,
        r.search_misses,
        r.search_stale,
        r.phantom_hits,
        r.unmapped_hits,
        r.recall_at_10.unwrap_or(0.0),
        soak::RECALL_QUERIES,
        r.recall_truth_seconds,
    );
    if !failures.is_empty() {
        return Err(Failure::Run(format!(
            "gate failed: {}",
            failures.join("; ")
        )));
    }
    Ok(())
}

fn run_api(args: Args, config: EngineConfig, telemetry: &Telemetry) -> Result<(), Failure> {
    let path = args.workload_config.as_deref();
    let yaml = path.map(read).transpose()?.unwrap_or_default();
    let workload = ApiConfig::from_yaml(&yaml)
        .map_err(|e| Failure::Run(format!("{}: {e}", path.unwrap_or("--workload-config"))))?;
    let dir = args.data_dir.as_deref().map(Path::new);
    let report = api::run(dir, config, &workload, telemetry).map_err(Failure::Run)?;
    if let Some(path) = &args.report {
        let json = serde_json::to_string_pretty(&report).expect("a report serializes");
        std::fs::write(path, json).map_err(|e| Failure::Run(format!("{path}: {e}")))?;
    }
    for line in report.summary() {
        eprintln!("{line}");
    }
    if !report.failures.is_empty() {
        return Err(Failure::Run(format!(
            "api failed: {}",
            report.failures.join("; ")
        )));
    }
    Ok(())
}

fn main() -> ExitCode {
    use tracing_subscriber::{filter::Targets, prelude::*};
    let args = parse_args(std::env::args().skip(1));
    // The api workload's in-process Server logs a line per request at info: its warnings only.
    let api = matches!(&args, Ok(args) if args.workload.as_deref() == Some("api"));
    let default = match api {
        true => tracing::Level::WARN,
        false => tracing::Level::INFO,
    };
    // THOTH_LOG takes `level` and `target=level` directives, e.g. `info,thoth::build_step=debug`
    // for the derived build-step lines (thoth-ng-kyik); the default above otherwise.
    let fallback = || Targets::new().with_default(default);
    let filter = match std::env::var("THOTH_LOG") {
        Ok(s) => s.parse::<Targets>().unwrap_or_else(|e| {
            eprintln!("thoth-bench: THOTH_LOG={s:?} does not parse ({e}): logging at {default}");
            fallback()
        }),
        Err(_) => fallback(),
    };
    tracing_subscriber::registry()
        .with(tracing_subscriber::fmt::layer().with_writer(std::io::stderr))
        .with(filter)
        .init();
    match args.and_then(run) {
        Ok(()) => ExitCode::SUCCESS,
        Err(Failure::Help) => {
            println!("{USAGE}");
            ExitCode::SUCCESS
        }
        Err(Failure::Usage(msg)) => {
            eprintln!("thoth-bench: {msg}\n{USAGE}");
            ExitCode::from(2)
        }
        Err(Failure::Run(msg)) => {
            eprintln!("thoth-bench: {msg}");
            ExitCode::from(1)
        }
    }
}

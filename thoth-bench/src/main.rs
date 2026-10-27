//! Gate harness for the thoth storage engine.
//!
//! `thoth-bench --config <engine.yaml> [--ticks N] [--interval-ms MS]`
//!
//! For now the run loop is a stub: each tick it prints a metrics snapshot. Workloads land with
//! the gate bead.
use std::process::ExitCode;
use std::time::Duration;
use thoth_engine::config::EngineConfig;
use thoth_engine::telemetry::{record_pool_budgets, Telemetry};

const USAGE: &str = "usage: thoth-bench --config <engine.yaml> [--ticks N] [--interval-ms MS]";

struct Args {
    config: String,
    ticks: u64,
    interval: Duration,
}

/// Exit 2: bad command line. Exit 1: the run itself failed.
enum Failure {
    Usage(String),
    Run(String),
}

fn parse_args(mut args: impl Iterator<Item = String>) -> Result<Args, Failure> {
    let (mut config, mut ticks, mut interval_ms) = (None, 1u64, 1000u64);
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
            "--config" => config = Some(value()?),
            "--ticks" => ticks = number(value()?)?,
            "--interval-ms" => interval_ms = number(value()?)?,
            _ => return Err(Failure::Usage(format!("unknown argument {flag}"))),
        }
    }
    let config = config.ok_or_else(|| Failure::Usage("--config is required".into()))?;
    Ok(Args {
        config,
        ticks,
        interval: Duration::from_millis(interval_ms),
    })
}

fn run(args: Args) -> Result<(), Failure> {
    let yaml = std::fs::read_to_string(&args.config)
        .map_err(|e| Failure::Run(format!("{}: {e}", args.config)))?;
    let config = EngineConfig::from_yaml(&yaml)
        .map_err(|e| Failure::Run(format!("{}: {e}", args.config)))?;
    let telemetry = Telemetry::new();
    telemetry
        .install_global()
        .map_err(|e| Failure::Run(e.to_string()))?;
    record_pool_budgets(&config);
    tracing::info!(config = %args.config, budget = config.memory.engine_budget_bytes, "bench started");
    for tick in 1..=args.ticks {
        if tick > 1 {
            std::thread::sleep(args.interval);
        }
        metrics::counter!("thoth_bench_ticks_total").increment(1);
        print!("# tick {tick}\n{}", telemetry.snapshot());
    }
    Ok(())
}

fn main() -> ExitCode {
    tracing_subscriber::fmt()
        .with_writer(std::io::stderr)
        .init();
    match parse_args(std::env::args().skip(1)).and_then(run) {
        Ok(()) => ExitCode::SUCCESS,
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

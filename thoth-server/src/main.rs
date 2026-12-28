use std::process::ExitCode;
use std::sync::Arc;
use thoth_engine::fs::{CountingFs, RealFs};
use thoth_engine::telemetry::Telemetry;
use thoth_server::config::Config;
use thoth_server::Server;
use tracing_subscriber::util::SubscriberInitExt;

fn main() -> ExitCode {
    let mut args = std::env::args().skip(1);
    let (Some(path), None) = (args.next(), args.next()) else {
        eprintln!("usage: thoth-server <config.yaml>");
        return ExitCode::from(2);
    };
    let config = std::fs::read_to_string(&path)
        .map_err(|e| e.to_string())
        .and_then(|yaml| Config::from_yaml(&yaml).map_err(|e| e.to_string()));
    let config = match config {
        Ok(config) => config,
        Err(e) => {
            eprintln!("thoth-server: {path}: {e}");
            return ExitCode::from(2);
        }
    };
    let log = std::env::var("THOTH_LOG").ok();
    let filter = match thoth_server::log_filter(log.as_deref()) {
        Ok(filter) => filter,
        Err(e) => {
            eprintln!("thoth-server: THOTH_LOG={}: {e}", log.unwrap_or_default());
            return ExitCode::from(2);
        }
    };
    thoth_server::json_logs(std::io::stdout, filter).init();
    // Every `thoth_*` series lands in this registry, the engine's and the Server's.
    let telemetry = Telemetry::new();
    telemetry
        .install_global()
        .expect("no recorder is installed before this one");
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
        .expect("the tokio runtime builds");
    // Counted into `telemetry`, installed above: `thoth_fs_*` by file kind and thread group.
    let fs = Arc::new(CountingFs::new(Arc::new(RealFs)));
    // Its runtime's end is bounded by the planned stop's: nothing held on a stalled disk keeps
    // the process from exiting.
    let served = match runtime.block_on(Server::bind(config, fs, telemetry)) {
        Ok(server) => server.run(runtime),
        Err(e) => Err(e.into()),
    };
    match served {
        Ok(()) => ExitCode::SUCCESS,
        Err(error) => {
            tracing::error!(%error, "the Server stopped");
            ExitCode::FAILURE
        }
    }
}

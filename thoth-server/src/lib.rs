//! The thoth Server: the process that hosts one Engine and listens for clients.
//!
//! ```text
//! admin          /metrics, /stats, liveness and readiness probes (its own port)
//! http           routes, JSON, error mapping
//! coordinator    look up the Collection, encode, route; one plain async function per call
//! codec          a document on the wire <-> the engine's Put
//! filter         the filter grammar <-> the engine's Filter
//! shard_ops      one function per Shard-local operation
//! shard_service  the shard ops as messages, sent to a Node through the transport
//! transport      Node-to-Node messages behind a seam; in memory for now
//! raft           the Catalog's Raft group: openraft over Fs and the transport
//! stats          uptime, documents ingested and their rates, for /stats
//! host           per Shard: Shard + Searcher + VectorIndex(es) + DerivedWorker
//! catalog        Collections: name -> ids, Shards, fields, Index definitions
//! ```
pub mod admin;
pub mod catalog;
pub mod codec;
pub mod config;
pub mod coordinator;
pub mod filter;
pub mod host;
pub mod http;
pub mod raft;
pub mod shard_ops;
pub mod shard_service;
pub mod stats;
pub mod transport;

use config::Config;
use coordinator::{Coordinator, StartError, Stop};
use std::future::IntoFuture;
use std::net::SocketAddr;
use std::sync::{Arc, OnceLock};
use thoth_engine::fs::Fs;
use thoth_engine::telemetry::Telemetry;
use tokio::net::TcpListener;
use tracing_subscriber::fmt::MakeWriter;

/// Structured JSON lines. A line logged while a request is served carries the request's id, in
/// `span.request_id`.
pub fn json_logs<W>(writer: W) -> impl tracing::Subscriber + Send + Sync
where
    W: for<'a> MakeWriter<'a> + Send + Sync + 'static,
{
    tracing_subscriber::fmt()
        .json()
        .with_span_list(false)
        .with_writer(writer)
        .finish()
}

#[derive(Debug, thiserror::Error)]
pub enum ServerError {
    #[error(transparent)]
    Io(#[from] std::io::Error),
    #[error(transparent)]
    Start(#[from] StartError),
    /// The process exits non-zero so that its supervisor restarts it, and the engine's open
    /// path recovers the Shard.
    #[error("a Shard failed: the Server stopped")]
    ShardFailed,
}

/// Both listeners, bound and not yet serving.
pub struct Server {
    config: Config,
    fs: Arc<dyn Fs>,
    telemetry: Telemetry,
    api: TcpListener,
    admin: TcpListener,
}

impl Server {
    /// Binds both listeners, so a bad address fails before anything is opened. `GET /metrics`
    /// renders `telemetry`: the binary installs it as the global recorder first.
    pub async fn bind(
        config: Config,
        fs: Arc<dyn Fs>,
        telemetry: Telemetry,
    ) -> std::io::Result<Self> {
        let api = TcpListener::bind(config.server.api_bind).await?;
        let admin = TcpListener::bind(config.server.admin_bind).await?;
        Ok(Self {
            config,
            fs,
            telemetry,
            api,
            admin,
        })
    }

    pub fn api_addr(&self) -> std::io::Result<SocketAddr> {
        self.api.local_addr()
    }

    pub fn admin_addr(&self) -> std::io::Result<SocketAddr> {
        self.admin.local_addr()
    }

    /// Serves the probes at once, then starts (opens the Engine, loads the catalog, reconciles
    /// every Collection), then serves the API until it stops: on SIGTERM, returning `Ok`, or
    /// when a Shard fails, returning [`ServerError::ShardFailed`].
    ///
    /// Stopping fails readiness, stops accepting requests, lets requests in flight finish up
    /// to the request deadline, then drops the hosts so each Shard's writer drains its queue.
    pub async fn serve(self) -> Result<(), ServerError> {
        let started = admin::Started::new(OnceLock::new());
        let admin = axum::serve(
            self.admin,
            admin::router(Arc::clone(&started), self.telemetry),
        );
        let admin = tokio::spawn(admin.into_future());
        let (fs, config) = (self.fs, self.config);
        let coordinator = tokio::task::spawn_blocking(move || Coordinator::open(fs, &config))
            .await
            .map_err(std::io::Error::other)??;
        let coordinator = Arc::new(coordinator);
        let _ = started.set(Arc::clone(&coordinator));
        tracing::info!(
            collections = coordinator.catalog().collections.len(),
            shards_not_open = coordinator.not_open().len(),
            "the Server started"
        );
        let mut sigterm =
            tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())?;
        let stopped = {
            let c = Arc::clone(&coordinator);
            async move { c.stopped().await }
        };
        let api = axum::serve(self.api, http::router(Arc::clone(&coordinator)))
            .with_graceful_shutdown(stopped);
        let deadline = coordinator.settings().request_deadline;
        let served = tokio::select! {
            served = api.into_future() => served.map_err(ServerError::from),
            served = admin => Ok(served.map_err(std::io::Error::other)??),
            () = async {
                tokio::select! {
                    _ = sigterm.recv() => coordinator.stop(Stop::Terminated),
                    () = coordinator.stopped() => {}
                }
                let stop = coordinator.stopping();
                tracing::info!(?stop, "the Server stops: requests in flight may finish");
                tokio::time::sleep(deadline).await;
            } => {
                tracing::warn!("requests still in flight at the deadline are dropped");
                Ok(())
            }
        };
        let closing = Arc::clone(&coordinator);
        tokio::task::spawn_blocking(move || closing.close())
            .await
            .map_err(std::io::Error::other)?;
        match coordinator.stopping() {
            Some(Stop::ShardFailed) => Err(ServerError::ShardFailed),
            _ => served,
        }
    }
}

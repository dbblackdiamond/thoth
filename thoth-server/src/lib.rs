//! The thoth Server: the process that hosts one Engine and listens for clients.
//!
//! ```text
//! admin          /metrics, /stats, liveness and readiness probes (its own port)
//! http           routes, JSON, error mapping
//! coordinator   look up the Collection, encode, route; one plain async function per call
//! codec          a document on the wire <-> the engine's Put
//! filter         the filter grammar <-> the engine's Filter
//! shard_ops      one function per Shard-local operation
//! shard_service  the shard ops as messages, sent to a Node through the transport
//! file_copy      a file one Node offers, copied by another in chunks and checked by its hash
//! transport      Node-to-Node messages behind a seam: in memory, or the cluster listener (its
//!                own port) and its HTTP/2 client
//! raft          the Catalog's Raft group: openraft over Fs and the transport
//! groups        each replicated Shard's Replication group: its Replica, its Raft messages
//!                over the transport, and where its ops go
//! stats          uptime, documents ingested and their rates, for /stats
//! host           per Shard: Shard + Searcher + VectorIndex(es) + DerivedWorker
//! catalog        Collections: name -> ids, Shards, fields, Index definitions
//! ```
pub mod admin;
pub mod catalog;
pub mod codec;
#[cfg(test)]
mod compat;
pub mod config;
pub mod coordinator;
pub mod file_copy;
pub mod filter;
pub mod groups;
pub mod host;
pub mod http;
pub mod log_budget;
pub mod raft;
pub mod shard_ops;
pub mod shard_service;
pub mod slowing;
pub mod stats;
pub mod transport;

use axum::serve::ListenerExt;
use catalog::Cluster;
use config::Config;
use coordinator::{Coordinator, StartError, Stop};
use std::future::IntoFuture;
use std::net::SocketAddr;
use std::sync::{Arc, OnceLock};
use std::time::Instant;
use thoth_engine::fs::Fs;
use thoth_engine::telemetry::Telemetry;
use tokio::net::TcpListener;
use tracing_subscriber::filter::{ParseError, Targets};
use tracing_subscriber::fmt::MakeWriter;
use tracing_subscriber::layer::SubscriberExt;
use transport::http2::Http2;

/// Structured JSON lines, those `filter` lets through. A line logged while a request is served
/// carries the request's id, in `span.request_id`.
pub fn json_logs<W>(writer: W, filter: Targets) -> impl tracing::Subscriber + Send + Sync
where
    W: for<'a> MakeWriter<'a> + Send + Sync + 'static,
{
    let lines = tracing_subscriber::fmt::layer()
        .json()
        .with_span_list(false)
        .with_writer(writer);
    tracing_subscriber::registry().with(lines).with(filter)
}

/// The lines the Server logs, as the binary reads them from `THOTH_LOG`: its `level` and
/// `target=level` directives, as `info,thoth_server::coordinator=debug`; every target at INFO
/// when it is not set.
pub fn log_filter(directives: Option<&str>) -> Result<Targets, ParseError> {
    match directives {
        Some(directives) => directives.parse(),
        None => Ok(Targets::new().with_default(tracing::Level::INFO)),
    }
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
    /// The Node cannot follow its Catalog any more: the same words as at a start refused for it.
    #[error("following the catalog: {0}")]
    CannotFollow(String),
}

/// The listeners, bound and not yet serving.
pub struct Server {
    config: Config,
    fs: Arc<dyn Fs>,
    telemetry: Telemetry,
    api: TcpListener,
    admin: TcpListener,
    /// The cluster listener, bound when the Node holds a cluster key.
    cluster: Option<TcpListener>,
}

impl Server {
    /// Binds the listeners, so a bad address fails before anything is opened: the API and admin
    /// listeners, and the cluster listener when a cluster key file is set. `GET /metrics`
    /// renders `telemetry`: the binary installs it as the global recorder first.
    pub async fn bind(
        mut config: Config,
        fs: Arc<dyn Fs>,
        telemetry: Telemetry,
    ) -> std::io::Result<Self> {
        let s = &mut config.server;
        let api = TcpListener::bind(s.api_bind).await?;
        let admin = TcpListener::bind(s.admin_bind).await?;
        let cluster = match s.cluster_key_file.as_os_str().is_empty() {
            true => None,
            false => Some(TcpListener::bind(s.cluster_bind).await?),
        };
        // The address bound, port 0 resolved: the cluster records it as this Node's.
        if let Some(cluster) = &cluster {
            s.cluster_bind = cluster.local_addr()?;
        }
        Ok(Self {
            config,
            fs,
            telemetry,
            api,
            admin,
            cluster,
        })
    }

    pub fn api_addr(&self) -> std::io::Result<SocketAddr> {
        self.api.local_addr()
    }

    pub fn admin_addr(&self) -> std::io::Result<SocketAddr> {
        self.admin.local_addr()
    }

    /// Serves the probes at once, and the cluster listener, then starts (opens the Engine,
    /// loads the catalog, reconciles every Collection), then serves the API until it stops: on
    /// SIGTERM, returning `Ok`, or when a Shard fails, returning [`ServerError::ShardFailed`].
    ///
    /// Stopping fails readiness, stops accepting requests, lets requests in flight finish up
    /// to the request deadline, then drops the hosts so each Shard's writer drains its queue.
    pub async fn serve(self) -> Result<(), ServerError> {
        self.serve_closing(&OnceLock::new()).await
    }

    /// [`Server::serve`] on `runtime`, then ends `runtime`: its tasks are waited for no later
    /// than the planned stop's bound, [`coordinator::CLOSE_WITHIN`] from the close's start, or
    /// from now for a Server that stopped before it closed, and [`END_AT_LEAST`] at least. Those
    /// still running then, held on a stalled disk, are left to the process's end, logged: the
    /// Coordinator's drop among them, which waits for the Replication groups' runtime and its
    /// tasks, a Shard snapshot's import or an Engine apply. Cut short there, what they held is
    /// recovered at the next start as after a crash (INVARIANTS.md RS4, RS7), where the runtime's
    /// end waited for that disk, past Kubernetes' grace period if it stalled that long
    /// (thoth-ng-5eyq.26.13). Blocking.
    pub fn run(self, runtime: tokio::runtime::Runtime) -> Result<(), ServerError> {
        let close_began = OnceLock::new();
        let served = runtime.block_on(self.serve_closing(&close_began));
        let bound = end_within(close_began.get().copied().unwrap_or_else(Instant::now));
        // Dropping a runtime waits for every task it runs: on a thread of its own, left to the
        // process's end past the bound.
        let (ended, end) = std::sync::mpsc::channel();
        std::thread::spawn(move || {
            drop(runtime);
            let _ = ended.send(());
        });
        match end.recv_timeout(bound) {
            Ok(()) => {}
            Err(std::sync::mpsc::RecvTimeoutError::Timeout) => {
                tracing::warn!(?bound, "the Server's end is cut at the planned stop's bound, tasks of its runtime still running, as held on a stalled disk: a Shard snapshot's import, an Engine apply, a Shard's close or a Catalog change; they end with the process, and the next start recovers what they held, as after a crash");
            }
            Err(std::sync::mpsc::RecvTimeoutError::Disconnected) => {
                tracing::error!("the Server's runtime panicked as it ended: what its tasks held is recovered at the next start, as after a crash");
            }
        }
        served
    }

    /// [`Server::serve`], setting `close_began` as its close begins.
    async fn serve_closing(self, close_began: &OnceLock<Instant>) -> Result<(), ServerError> {
        let cluster = self.cluster.as_ref().map(TcpListener::local_addr);
        tracing::info!(
            api = %self.api.local_addr()?,
            admin = %self.admin.local_addr()?,
            cluster = cluster.transpose()?.map(tracing::field::display),
            "the Server listens"
        );
        let started = admin::Started::new(OnceLock::new());
        let admin = axum::serve(
            self.admin,
            admin::router(Arc::clone(&started), self.telemetry),
        );
        let admin = tokio::spawn(admin.into_future());
        let (fs, config) = (self.fs, self.config);
        // Served from the start: a Node restarted in a cluster takes what it missed through it
        // before its start is done.
        let (cluster, listener) = match self.cluster {
            None => (None, None),
            Some(listener) => {
                let key = coordinator::read_cluster_key(&config.server)?;
                let key = key.expect("the listener is bound only with a cluster key file");
                let network = Http2::new(&key).map_err(StartError::Keys)?;
                // An answer's last frame is not held back until the caller acknowledges the
                // ones before (Nagle's algorithm): a file copy goes 1.75 times as fast on
                // loopback (`thoth-ng-b3eg`), as the client's connections already do.
                let listener = listener.tap_io(|tcp| {
                    let _ = tcp.set_nodelay(true);
                });
                let served = Arc::clone(&network).listen(listener);
                let cluster = Cluster {
                    network,
                    key: Some(blake3::hash(key.as_bytes())),
                    offers: Arc::default(),
                };
                (Some(cluster), Some(tokio::spawn(served)))
            }
        };
        let coordinator = tokio::task::spawn_blocking(move || match cluster {
            None => Coordinator::open(fs, &config).map(|coordinator| {
                let coordinator = Arc::new(coordinator);
                // It reports the definitions its Replicas finish building.
                coordinator.follow();
                coordinator
            }),
            Some(cluster) => {
                let address = Some(config.server.cluster_address());
                Coordinator::open_in(fs, &config, cluster, address)
            }
        });
        let coordinator = coordinator.await.map_err(std::io::Error::other)??;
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
        let cluster = async {
            match listener {
                Some(served) => served.await,
                None => std::future::pending().await,
            }
        };
        let served = tokio::select! {
            served = api.into_future() => served.map_err(ServerError::from),
            served = admin => Ok(served.map_err(std::io::Error::other)??),
            served = cluster => Ok(served.map_err(std::io::Error::other)??),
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
        let (closing, at) = (Arc::clone(&coordinator), Instant::now());
        let _ = close_began.set(at);
        tokio::task::spawn_blocking(move || closing.close())
            .await
            .map_err(std::io::Error::other)?;
        // Past this line a stop waits in the runtime's end (thoth-ng-yyyx.96), which
        // [`Server::run`] bounds.
        let seconds = at.elapsed().as_secs_f64();
        tracing::info!(seconds, "the Server closed its Shards");
        match coordinator.stopping() {
            Some(Stop::ShardFailed) => Err(ServerError::ShardFailed),
            Some(Stop::CannotFollow(why)) => Err(ServerError::CannotFollow(why)),
            // As its start refuses it, so its exit says the same.
            Some(Stop::ReleaseRefused(why)) => {
                Err(StartError::Catalog(catalog::CatalogError::ReleaseRefused(why)).into())
            }
            _ => served,
        }
    }
}

/// The least time [`Server::run`] waits for its runtime's end, at or past the planned stop's
/// bound too, so a close that ran to its bound does not cut a runtime that would end at once,
/// logging a cut for nothing. With Kubernetes' 5 s `preStop` hook, the 30 s request deadline,
/// [`coordinator::CLOSE_WITHIN`] and the close's own least wait for its Shards of one copy,
/// 5 + 30 + 20 + 1 + 2 = 58 s of the default 60 s grace period (thoth-ng-5eyq.26.13).
pub const END_AT_LEAST: std::time::Duration = std::time::Duration::from_secs(2);

/// How long [`Server::run`] waits for its runtime's end, its close begun at `close_began`.
fn end_within(close_began: Instant) -> std::time::Duration {
    let bound = close_began + coordinator::CLOSE_WITHIN;
    bound
        .saturating_duration_since(Instant::now())
        .max(END_AT_LEAST)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::Duration;
    use tracing::Level;

    /// thoth-ng-5eyq.26.13: the runtime's end is given [`END_AT_LEAST`] after a close that ran to
    /// its bound or past it, and what is left of the bound otherwise. Fails with no floor.
    #[test]
    fn a_server_s_end_waits_at_least_its_floor_after_a_close_that_ran_to_its_bound() {
        let overran = Instant::now() - coordinator::CLOSE_WITHIN - Duration::from_secs(5);
        assert_eq!(end_within(overran), END_AT_LEAST);
        let began = Instant::now();
        let bound = end_within(began);
        assert!(
            bound > coordinator::CLOSE_WITHIN - Duration::from_secs(1),
            "{bound:?}"
        );
        assert!(bound <= coordinator::CLOSE_WITHIN, "{bound:?}");
    }

    #[test]
    fn the_server_logs_at_info_unless_thoth_log_names_other_levels() {
        let info = log_filter(None).unwrap();
        assert!(info.would_enable("thoth_server::coordinator", &Level::INFO));
        assert!(!info.would_enable("thoth_server::coordinator", &Level::DEBUG));
        let debug = log_filter(Some("warn,thoth_server::shard_service=debug")).unwrap();
        assert!(debug.would_enable("thoth_server::shard_service", &Level::DEBUG));
        assert!(!debug.would_enable("thoth_server::coordinator", &Level::INFO));
        assert!(debug.would_enable("openraft", &Level::WARN));
        assert!(log_filter(Some("thoth_server=loud")).is_err());
    }
}

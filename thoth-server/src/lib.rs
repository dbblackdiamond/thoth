//! The thoth Server: the process that hosts one Engine and listens for clients.
//!
//! ```text
//! admin        liveness and readiness probes (its own port)
//! http         routes, JSON, error mapping
//! coordinator  look up the Collection, encode, route; one plain async function per call
//! codec        a document on the wire <-> the engine's Put
//! shard_ops    one function per Shard-local operation
//! host         per Shard: Shard + Searcher + VectorIndex(es) + DerivedWorker
//! catalog      Collections: name -> ids, Shards, fields, Index definitions
//! ```
pub mod admin;
pub mod catalog;
pub mod codec;
pub mod config;
pub mod coordinator;
pub mod host;
pub mod http;
pub mod shard_ops;

use config::Config;
use coordinator::{Coordinator, StartError};
use std::future::IntoFuture;
use std::net::SocketAddr;
use std::sync::{Arc, OnceLock};
use thoth_engine::fs::Fs;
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
}

/// Both listeners, bound and not yet serving.
pub struct Server {
    config: Config,
    fs: Arc<dyn Fs>,
    api: TcpListener,
    admin: TcpListener,
}

impl Server {
    /// Binds both listeners, so a bad address fails before anything is opened.
    pub async fn bind(config: Config, fs: Arc<dyn Fs>) -> std::io::Result<Self> {
        let api = TcpListener::bind(config.server.api_bind).await?;
        let admin = TcpListener::bind(config.server.admin_bind).await?;
        Ok(Self {
            config,
            fs,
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
    /// every Collection), then serves the API. Returns only on a failure.
    pub async fn serve(self) -> Result<(), ServerError> {
        let started = admin::Started::new(OnceLock::new());
        let admin = axum::serve(self.admin, admin::router(Arc::clone(&started)));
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
        tokio::select! {
            served = axum::serve(self.api, http::router(coordinator)) => Ok(served?),
            served = admin => Ok(served.map_err(std::io::Error::other)??),
        }
    }
}

#![allow(dead_code)]
use axum::body::Body;
use axum::http::{Request, StatusCode};
use axum::Router;
use serde_json::{json, Value};
use std::path::Path;
use std::sync::Arc;
use thoth_engine::fs::{Fs, FsError, FsFile, RealFs};
use thoth_server::config::Config;
use tower::ServiceExt;

/// A configuration over `dir` that lets tests create several Collections of several Shards,
/// with both listeners on a free loopback port.
pub fn config(dir: &Path) -> Config {
    let mut config = Config::default();
    config.server.data_dir = dir.to_owned();
    config.server.api_bind.set_port(0);
    config.server.admin_bind.set_port(0);
    config.server.max_collections_per_tenant = 2;
    config.server.max_shards_per_collection = 4;
    config.validate().unwrap();
    config
}

pub fn runtime() -> tokio::runtime::Runtime {
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap()
}

/// The create request of the design's example, on `shards` Shards.
pub fn articles(shards: u32) -> Value {
    json!({
        "name": "articles",
        "shards": shards,
        "fields": {
            "title": { "text": {} },
            "body": { "text": { "stemmer": null } },
            "lang": { "filter": true },
            "year": { "filter": true },
            "embedding": { "vector": { "dims": 8, "metric": "cosine" } },
            "author": {}
        }
    })
}

/// One request through the router, without a socket.
pub async fn call(router: &Router, method: &str, path: &str, body: &str) -> (StatusCode, Value) {
    let request = Request::builder()
        .method(method)
        .uri(path)
        .body(Body::from(body.to_owned()))
        .unwrap();
    let response = router.clone().oneshot(request).await.unwrap();
    let status = response.status();
    let bytes = axum::body::to_bytes(response.into_body(), usize::MAX)
        .await
        .unwrap();
    (
        status,
        serde_json::from_slice(&bytes).unwrap_or(Value::Null),
    )
}

/// The real filesystem without real syncs: for under a `FaultFs`, which models durability
/// itself, so crash tests do not pay for `F_FULLFSYNC`.
pub fn unsynced_fs() -> Arc<dyn Fs> {
    Arc::new(Unsynced)
}

struct Unsynced;
struct UnsyncedFile(Box<dyn FsFile>);

impl Fs for Unsynced {
    fn create(&self, path: &Path) -> Result<Box<dyn FsFile>, FsError> {
        Ok(Box::new(UnsyncedFile(RealFs.create(path)?)))
    }
    fn open(&self, path: &Path) -> Result<Box<dyn FsFile>, FsError> {
        RealFs.open(path)
    }
    fn open_append(&self, path: &Path) -> Result<Box<dyn FsFile>, FsError> {
        Ok(Box::new(UnsyncedFile(RealFs.open_append(path)?)))
    }
    fn rename(&self, from: &Path, to: &Path) -> Result<(), FsError> {
        RealFs.rename(from, to)
    }
    fn remove(&self, path: &Path) -> Result<(), FsError> {
        RealFs.remove(path)
    }
    fn list(&self, dir: &Path) -> Result<Vec<String>, FsError> {
        RealFs.list(dir)
    }
    fn create_dir_all(&self, path: &Path) -> Result<(), FsError> {
        RealFs.create_dir_all(path)
    }
    fn sync_dir(&self, _dir: &Path) -> Result<(), FsError> {
        Ok(())
    }
}

impl FsFile for UnsyncedFile {
    fn len(&self) -> u64 {
        self.0.len()
    }
    fn append(&mut self, buf: &[u8]) -> Result<(), FsError> {
        self.0.append(buf)
    }
    fn read_at(&self, offset: u64, buf: &mut [u8]) -> Result<(), FsError> {
        self.0.read_at(offset, buf)
    }
    fn set_len(&mut self, len: u64) -> Result<(), FsError> {
        self.0.set_len(len)
    }
    fn sync_data(&self) -> Result<(), FsError> {
        Ok(())
    }
    fn sync_all(&self) -> Result<(), FsError> {
        Ok(())
    }
}

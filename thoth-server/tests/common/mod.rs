#![allow(dead_code)]
pub mod network;

use axum::body::Body;
use axum::http::{HeaderMap, Request, StatusCode};
use axum::Router;
use serde_json::{json, Value};
use std::path::Path;
use std::sync::{Arc, Condvar, Mutex, OnceLock};
use std::time::{Duration, Instant};
use thoth_engine::fs::{Fs, FsError, FsFile, RealFs};
use thoth_engine::log::ShardIdentity;
use thoth_engine::telemetry::Telemetry;
use thoth_server::config::Config;
use thoth_server::coordinator::{Coordinator, SHARD_OPEN};
use thoth_server::http;
use thoth_server::transport::{Faults, InMemoryNetwork};
use tower::ServiceExt;

/// This test binary's global metrics recorder, installed on first use, so what any thread
/// records lands in it. Tests tell their series apart by their Collection's id.
pub fn global_telemetry() -> &'static Telemetry {
    static TELEMETRY: OnceLock<Telemetry> = OnceLock::new();
    TELEMETRY.get_or_init(|| {
        let telemetry = Telemetry::new();
        telemetry.install_global().expect("the one global recorder");
        telemetry
    })
}

/// `thoth_api_shard_open` of Shard `shard_id` of the Collection whose id is `collection`.
pub fn shard_open(telemetry: &Telemetry, collection: &str, shard_id: u32) -> Option<f64> {
    let identity = ShardIdentity {
        tenant_id: 1,
        collection_id: collection.parse::<uuid::Uuid>().unwrap().as_u128(),
        shard_id,
    };
    let shard = identity.label();
    let labels = [("collection", collection), ("shard", shard.as_str())];
    telemetry.snapshot().gauge(SHARD_OPEN, &labels)
}

/// Nothing of the Collection `id`, of `shards` Shards, is left: no files, no keyspaces in the
/// Engine's Database. The Engine must be closed.
pub fn nothing_left(dir: &Path, id: uuid::Uuid, shards: u32, what: &str) {
    let files = dir.join("collections").join(id.to_string());
    assert!(!files.exists(), "{what}: {} is left", files.display());
    // Its Replicas' selection records (INVARIANTS.md RS7).
    let records = dir.join("replicas").join(id.to_string());
    assert!(!records.exists(), "{what}: {} is left", records.display());
    let db = fjall::Database::builder(dir.join("directories"))
        .open()
        .unwrap();
    let names = db.list_keyspace_names();
    for shard_id in 1..=shards {
        let identity = ShardIdentity {
            tenant_id: 1,
            collection_id: id.as_u128(),
            shard_id,
        };
        for directory in ["ops", "pk", "vis"] {
            // Any Replica generation's: `{name}.g{generation}` past the first.
            let name = identity.keyspace_name(directory);
            let generation = format!("{name}.g");
            let left = (names.iter()).find(|n| ***n == *name || n.starts_with(&generation));
            assert!(left.is_none(), "{what}: keyspace {left:?} is left");
        }
    }
}

/// The key [`config`] writes to its management key file, and [`call`] sends.
pub const MANAGEMENT_KEY: &str = "management-key-for-tests";
/// The key [`config`] writes to its document-and-search key file.
pub const DOCUMENT_KEY: &str = "document-key-for-tests";

/// A configuration over `dir` that lets tests create several Collections of several Shards,
/// with both listeners on a free loopback port, and one key of each class in key files in
/// `dir`.
pub fn config(dir: &Path) -> Config {
    let mut config = Config::default();
    config.server.data_dir = dir.to_owned();
    config.server.management_key_file = dir.join("management.keys");
    config.server.document_key_file = dir.join("document.keys");
    std::fs::write(&config.server.management_key_file, MANAGEMENT_KEY).unwrap();
    std::fs::write(&config.server.document_key_file, DOCUMENT_KEY).unwrap();
    config.server.api_bind.set_port(0);
    config.server.admin_bind.set_port(0);
    config.server.max_collections_per_tenant = 2;
    config.server.max_shards_per_collection = 4;
    // The search suite's `*_by_key` binaries run it again with the rounds by DocKey.
    config.server.search_rounds_by_key = env!("CARGO_CRATE_NAME").ends_with("_by_key");
    // `THOTH_TEST_SHARD_TRANSPORT=1 cargo test -p thoth-server --tests` runs the whole suite
    // again with every shard op a message through the in-memory transport.
    config.server.shard_ops_through_transport =
        std::env::var_os("THOTH_TEST_SHARD_TRANSPORT").is_some();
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

pub const COLLECTIONS: &str = "/v1/tenants/default/collections";

/// A Coordinator on the real filesystem and its API router. In a `*_spread` binary, which runs
/// a search suite again, the first of three Nodes of one cluster in this process, the others
/// over directories of their own: a Collection created through it is spread over the three, its
/// searches go between Nodes, and the router keeps the other Nodes up while a clone of it lives.
pub fn open(config: &Config) -> (Arc<Coordinator>, Router) {
    if !env!("CARGO_CRATE_NAME").ends_with("_spread") {
        let coordinator = Arc::new(Coordinator::open(Arc::new(RealFs), config).unwrap());
        let router = http::router(Arc::clone(&coordinator));
        return (coordinator, router);
    }
    let network = InMemoryNetwork::new(0, Faults::default());
    let dirs: Vec<tempfile::TempDir> = (1..3).map(|_| tempfile::tempdir().unwrap()).collect();
    let up = |dir: &Path| {
        let mut config = config.clone();
        config.server.data_dir = dir.to_owned();
        config.server.cluster_key_file = dir.join("cluster.key");
        std::fs::write(&config.server.cluster_key_file, "cluster-key-for-tests").unwrap();
        Coordinator::open_on(Arc::new(RealFs), &config, Arc::clone(&network)).unwrap()
    };
    let at = std::iter::once(config.server.data_dir.as_path());
    let nodes: Vec<_> = at.chain(dirs.iter().map(|d| d.path())).map(up).collect();
    let leader = nodes[0].node_id().to_string();
    for node in &nodes[1..] {
        runtime().block_on(node.join(leader.clone())).unwrap();
    }
    let start = Instant::now();
    while nodes.iter().any(|n| n.catalog() != nodes[0].catalog()) {
        assert!(start.elapsed() < Duration::from_secs(120), "the Nodes join");
        std::thread::sleep(Duration::from_millis(10));
    }
    // Dropped in order: the Nodes, then their directories.
    let others = Arc::new((nodes[1..].to_vec(), dirs));
    let router = http::router(Arc::clone(&nodes[0])).layer(axum::Extension(others));
    (Arc::clone(&nodes[0]), router)
}

/// The path of the document `pk` (already percent-encoded) of `articles`.
pub fn document(pk: &str) -> String {
    format!("{COLLECTIONS}/articles/documents/{pk}")
}

/// A document of [`articles`], different for each `i`. Its vector's values are 16-bit floats,
/// so they read back as sent.
pub fn article(i: u64) -> Value {
    json!({
        "fields": {
            "title": format!("Disk-first search {i}"),
            "body": ["one paragraph", "another"],
            "lang": ["en", "fr"],
            "year": 2000 + i,
            "author": { "name": "A. Writer", "born": 1970.5, "tags": [i, null, true] }
        },
        "vectors": { "embedding": [0.5, -1.0, 0.25, 2.0, 0.0, 1.5, -0.125, i as f64] }
    })
}

/// [`article`] as a batch holds it, under the Primary key `doc-{i}`.
pub fn batch_article(i: u64) -> Value {
    let mut document = article(i);
    document["pk"] = json!(format!("doc-{i}"));
    document
}

/// [`call`], which must answer 200. A null `body` sends none.
pub async fn ok(router: &Router, method: &str, path: &str, body: &Value) -> Value {
    let body = if body.is_null() {
        String::new()
    } else {
        body.to_string()
    };
    let (status, answer) = call(router, method, path, &body).await;
    assert_eq!(status, StatusCode::OK, "{method} {path}: {answer}");
    answer
}

/// One request through the router with the management key, without a socket. The response is
/// checked against the contract.
pub async fn call(router: &Router, method: &str, path: &str, body: &str) -> (StatusCode, Value) {
    call_with(router, method, path, &[], body).await
}

/// [`call`] with request headers. A Collection create answered 504 is sent again, as a client
/// does, for at most 120 s: a create is idempotent by its declaration, and on a loaded machine
/// opening its Shards outlasts the request deadline (thoth-ng-y5g3). [`send`] sends once.
pub async fn call_with(
    router: &Router,
    method: &str,
    path: &str,
    headers: &[(&str, &str)],
    body: &str,
) -> (StatusCode, Value) {
    let start = std::time::Instant::now();
    loop {
        let (status, _, answer) = send(router, method, path, headers, body).await;
        let create = method == "POST" && path == COLLECTIONS;
        let late = status == StatusCode::GATEWAY_TIMEOUT;
        if !(create && late) || start.elapsed() > std::time::Duration::from_secs(120) {
            return (status, answer);
        }
    }
}

/// [`call_with`] sending `key` as `Authorization: Bearer <key>`, or no key.
pub async fn call_as(
    router: &Router,
    key: Option<&str>,
    method: &str,
    path: &str,
    headers: &[(&str, &str)],
    body: &str,
) -> (StatusCode, Value) {
    let (status, _, body) = send_as(router, key, method, path, headers, body).await;
    (status, body)
}

/// [`call_with`], also returning the response's headers.
pub async fn send(
    router: &Router,
    method: &str,
    path: &str,
    headers: &[(&str, &str)],
    body: &str,
) -> (StatusCode, HeaderMap, Value) {
    send_as(router, Some(MANAGEMENT_KEY), method, path, headers, body).await
}

/// How long [`send_as`] goes on sending a request the Server holds back.
const BACKPRESSURE_DEADLINE: Duration = Duration::from_secs(120);

/// [`send`] sending `key`, or no key. A write answered 429 `backpressure` is sent again as it
/// was, under the same Op-Id, after the `Retry-After` it names, as a client must (API design
/// section 10), for at most [`BACKPRESSURE_DEADLINE`] in all: under CPU load one Segment build
/// can outlast `search.freshness_resume`, and the Ingest throttle then holds back a test's next
/// small writes (thoth-ng-161p). [`send_once_as`] sends once.
/// shortcut: a write without an Op-Id goes again under a new Op id from the Server, so a
/// batch's parts that committed are appended again; send an Op-Id where that matters.
pub async fn send_as(
    router: &Router,
    key: Option<&str>,
    method: &str,
    path: &str,
    headers: &[(&str, &str)],
    body: &str,
) -> (StatusCode, HeaderMap, Value) {
    let deadline = Instant::now() + BACKPRESSURE_DEADLINE;
    loop {
        let answer = send_once_as(router, key, method, path, headers, body).await;
        let (status, headers, body) = &answer;
        if *status != StatusCode::TOO_MANY_REQUESTS || body["error"]["code"] != "backpressure" {
            return answer;
        }
        let secs = headers["retry-after"].to_str().unwrap().parse().unwrap();
        let after = Duration::from_secs(secs);
        if Instant::now() + after > deadline {
            return answer;
        }
        tokio::time::sleep(after).await;
    }
}

/// [`send_as`] without sending again: what a test of backpressure itself sees.
pub async fn send_once_as(
    router: &Router,
    key: Option<&str>,
    method: &str,
    path: &str,
    headers: &[(&str, &str)],
    body: &str,
) -> (StatusCode, HeaderMap, Value) {
    let mut request = Request::builder().method(method).uri(path);
    if let Some(key) = key {
        request = request.header("authorization", format!("Bearer {key}"));
    }
    for (name, value) in headers {
        request = request.header(*name, *value);
    }
    let request = request.body(Body::from(body.to_owned())).unwrap();
    let response = router.clone().oneshot(request).await.unwrap();
    let (status, headers) = (response.status(), response.headers().clone());
    let bytes = axum::body::to_bytes(response.into_body(), usize::MAX)
        .await
        .unwrap();
    let body = serde_json::from_slice(&bytes).unwrap_or(Value::Null);
    check_contract(method, path, status, &body);
    (status, headers, body)
}

/// Checks a response against `openapi.yaml`: its operation and status are declared there and
/// its body fits the declared schema. A path under `/v1` that the contract does not hold must
/// be not found, and a method it does not declare on a path not allowed. The admin port's paths are not part of the contract.
fn check_contract(method: &str, path: &str, status: StatusCode, body: &Value) {
    if !path.starts_with("/v1/") {
        return;
    }
    static SPEC: OnceLock<Value> = OnceLock::new();
    let spec = SPEC.get_or_init(|| {
        let file = Path::new(env!("CARGO_MANIFEST_DIR")).join("openapi.yaml");
        serde_yaml_ng::from_str(&std::fs::read_to_string(file).unwrap()).unwrap()
    });
    let what = format!("{method} {path} -> {status}: {body}");
    let segments: Vec<&str> = path.split('?').next().unwrap().split('/').collect();
    let declared = spec["paths"].as_object().unwrap().iter().find(|(t, _)| {
        let template: Vec<&str> = t.split('/').collect();
        template.len() == segments.len()
            && (template.iter().zip(&segments)).all(|(t, s)| t.starts_with('{') || t == s)
    });
    let Some((_, operations)) = declared else {
        assert_eq!(status, StatusCode::NOT_FOUND, "not in the contract: {what}");
        return fits(spec, &spec["components"]["schemas"]["Error"], body, &what);
    };
    let operation = &operations[method.to_lowercase()];
    if operation.is_null() {
        assert_eq!(
            status,
            StatusCode::METHOD_NOT_ALLOWED,
            "not in the contract: {what}"
        );
        return fits(spec, &spec["components"]["schemas"]["Error"], body, &what);
    }
    let response = &operation["responses"][status.as_str()];
    let response = resolve(spec, response);
    assert!(response.is_object(), "not in the contract: {what}");
    fits(
        spec,
        &response["content"]["application/json"]["schema"],
        body,
        &what,
    );
}

/// Follows a `$ref` into the same file.
fn resolve<'a>(spec: &'a Value, node: &'a Value) -> &'a Value {
    match node["$ref"].as_str() {
        Some(reference) => resolve(spec, spec.pointer(&reference[1..]).expect(reference)),
        None => node,
    }
}

/// Whether `value` fits `schema`, for the keywords `openapi.yaml` uses on a response: `$ref`,
/// `type`, `nullable`, `enum`, `required`, `properties`, `additionalProperties` and `items`.
fn fits(spec: &Value, schema: &Value, value: &Value, what: &str) {
    let schema = resolve(spec, schema);
    if value.is_null() && schema["nullable"] == true {
        return;
    }
    let typed = match schema["type"].as_str() {
        None => true,
        Some("object") => value.is_object(),
        Some("array") => value.is_array(),
        Some("string") => value.is_string(),
        Some("boolean") => value.is_boolean(),
        Some("integer") => value.is_i64() || value.is_u64(),
        Some("number") => value.is_number(),
        Some(other) => panic!("schema type `{other}` is not checked"),
    };
    assert!(typed, "{value} is not of the type of {schema} in {what}");
    if let Some(allowed) = schema["enum"].as_array() {
        assert!(
            allowed.contains(value),
            "{value} is not one of {schema} in {what}"
        );
    }
    for name in schema["required"].as_array().into_iter().flatten() {
        assert!(
            value.get(name.as_str().unwrap()).is_some(),
            "no {name} in {value} in {what}"
        );
    }
    for (name, member) in value.as_object().into_iter().flatten() {
        match (
            schema["properties"].get(name),
            &schema["additionalProperties"],
        ) {
            (Some(property), _) => fits(spec, property, member, what),
            (None, Value::Bool(false)) => panic!("`{name}` is not declared by {schema} in {what}"),
            (None, Value::Null | Value::Bool(true)) => {}
            (None, additional) => fits(spec, additional, member, what),
        }
    }
    if let Some(items) = schema.get("items") {
        for item in value.as_array().into_iter().flatten() {
            fits(spec, items, item, what);
        }
    }
}

/// The real filesystem without real syncs: for under a `FaultFs`, which models durability
/// itself, so crash tests do not pay for `F_FULLFSYNC`.
pub fn unsynced_fs() -> Arc<dyn Fs> {
    gated_fs().0
}

/// [`unsynced_fs`] whose file syncs wait while the gate is closed: a test holds a group commit
/// in flight with it, and with it the Batches behind.
pub fn gated_fs() -> (Arc<dyn Fs>, Arc<Gate>) {
    let gate = Arc::new(Gate::default());
    (Arc::new(Unsynced(Arc::clone(&gate))), gate)
}

/// Open at first.
#[derive(Default)]
pub struct Gate {
    closed: Mutex<bool>,
    changed: Condvar,
}

impl Gate {
    pub fn close(&self) {
        *self.closed.lock().unwrap() = true;
    }

    pub fn open(&self) {
        *self.closed.lock().unwrap() = false;
        self.changed.notify_all();
    }

    fn pass(&self) {
        let closed = self.closed.lock().unwrap();
        drop(self.changed.wait_while(closed, |closed| *closed).unwrap());
    }
}

struct Unsynced(Arc<Gate>);
struct UnsyncedFile(Box<dyn FsFile>, Arc<Gate>);

impl Fs for Unsynced {
    fn create(&self, path: &Path) -> Result<Box<dyn FsFile>, FsError> {
        Ok(Box::new(UnsyncedFile(RealFs.create(path)?, self.0.clone())))
    }
    fn open(&self, path: &Path) -> Result<Box<dyn FsFile>, FsError> {
        RealFs.open(path)
    }
    fn open_append(&self, path: &Path) -> Result<Box<dyn FsFile>, FsError> {
        Ok(Box::new(UnsyncedFile(
            RealFs.open_append(path)?,
            self.0.clone(),
        )))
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
        self.1.pass();
        Ok(())
    }
    fn sync_all(&self) -> Result<(), FsError> {
        self.1.pass();
        Ok(())
    }
}

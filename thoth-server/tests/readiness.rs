//! The admin port's probes and metrics, both listeners over real sockets, and how the Server stops.
mod common;
use axum::http::StatusCode;
use common::*;
use serde_json::{json, Value};
use std::io::{Read, Write};
use std::net::{SocketAddr, TcpStream};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, OnceLock};
use std::time::{Duration, Instant};
use thoth_engine::fs::{FaultFs, Fs, OpKind, RealFs};
use thoth_engine::log::{Engine, ShardIdentity};
use thoth_engine::telemetry::Telemetry;
use thoth_server::coordinator::{Coordinator, Stop, CLOSE_WITHIN, SHARD_OPEN};
use thoth_server::{admin, http, Server, ServerError};

#[test]
fn a_shard_that_cannot_open_at_start_leaves_the_server_alive_and_never_ready() {
    let dir = tempfile::tempdir().unwrap();
    let config = config(dir.path());
    let rt = runtime();
    let coordinator = Arc::new(Coordinator::open(unsynced_fs(), &config).unwrap());
    let decl = serde_json::from_value(articles(2)).unwrap();
    let created = rt
        .block_on(coordinator.create_collection("default", decl))
        .unwrap();
    drop(coordinator);
    // Shard 2's root is a file now: it cannot open.
    let root = (dir.path().join("collections")).join(created.id.to_string());
    std::fs::remove_dir_all(root.join("shard-2")).unwrap();
    std::fs::write(root.join("shard-2"), b"").unwrap();

    let telemetry = Telemetry::new();
    let coordinator = telemetry.in_scope(|| Coordinator::open(unsynced_fs(), &config));
    let coordinator = Arc::new(coordinator.expect("the Server stays alive"));
    let gauge = |shard_id| {
        let identity = ShardIdentity {
            tenant_id: 1,
            collection_id: created.id.as_u128(),
            shard_id,
        };
        let labels = [
            ("collection", created.id.to_string()),
            ("shard", identity.label()),
        ];
        let labels: Vec<(&str, &str)> = labels.iter().map(|(k, v)| (*k, v.as_str())).collect();
        telemetry.snapshot().gauge(SHARD_OPEN, &labels)
    };
    assert_eq!((gauge(1), gauge(2)), (Some(1.0), Some(0.0)));

    let started = admin::Started::new(OnceLock::new());
    let admin = admin::router(Arc::clone(&started), Telemetry::new());
    let api = http::router(Arc::clone(&coordinator));
    rt.block_on(async {
        // Alive at once, not ready while starting.
        assert_eq!(call(&admin, "GET", "/livez", "").await.0, StatusCode::OK);
        let (status, body) = call(&admin, "GET", "/readyz", "").await;
        assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE);
        assert_eq!(
            body,
            json!({ "ready": false, "starting": true, "not_open": [], "waiting": [], "rebuilding": [] })
        );

        let _ = started.set(Arc::clone(&coordinator));
        assert_eq!(call(&admin, "GET", "/livez", "").await.0, StatusCode::OK);
        let (status, body) = call(&admin, "GET", "/readyz", "").await;
        assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE);
        assert_eq!(
            (&body["ready"], &body["starting"]),
            (&json!(false), &json!(false))
        );
        let not_open = body["not_open"].as_array().unwrap();
        assert_eq!(not_open.len(), 1, "{body}");
        assert_eq!(not_open[0]["collection"], "articles");
        assert_eq!(not_open[0]["collection_id"], created.id.to_string());
        assert_eq!(not_open[0]["shard"], 2);
        let cause = not_open[0]["cause"].as_str().unwrap();
        assert!(cause.contains("Not a directory"), "{cause}");

        // No Collection is served, the healthy Shard's included.
        for (method, path) in [
            ("GET", "/v1/tenants/default/collections"),
            ("GET", "/v1/tenants/default/collections/articles"),
            ("POST", "/v1/tenants/default/collections"),
        ] {
            let (status, body) = call(&api, method, path, r#"{"name":"other"}"#).await;
            assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE, "{method} {path}");
            assert_eq!(body["error"]["code"], "shard_unavailable");
        }
    });
}

#[test]
fn a_shard_the_engine_dropped_under_an_active_collection_is_not_hosted() {
    let dir = tempfile::tempdir().unwrap();
    let config = config(dir.path());
    let coordinator = Arc::new(Coordinator::open(unsynced_fs(), &config).unwrap());
    let decl = serde_json::from_value(articles(2)).unwrap();
    let created = runtime()
        .block_on(coordinator.create_collection("default", decl))
        .unwrap();
    drop(coordinator);
    // The Engine drops Shard 2 while the catalog still says the Collection is active.
    let engine = Engine::open(&dir.path().join("directories"), config.engine.clone()).unwrap();
    let identity = ShardIdentity {
        tenant_id: 1,
        collection_id: created.id.as_u128(),
        shard_id: 2,
    };
    engine.remove_shard_keyspaces(identity).unwrap();
    drop(engine);

    let coordinator = Coordinator::open(unsynced_fs(), &config).expect("the Server stays alive");
    let not_open = coordinator.not_open();
    assert_eq!(not_open.len(), 1, "{not_open:?}");
    assert_eq!(not_open[0].shard, 2);
    assert!(
        not_open[0]
            .cause
            .contains("the catalog and the Engine disagree"),
        "{}",
        not_open[0].cause
    );
}

/// One HTTP/1.1 request over a socket; the status and the JSON body, if any.
fn request(addr: SocketAddr, method: &str, path: &str, body: &str) -> (u16, Value) {
    let response = raw_request(addr, method, path, body);
    let status = response.split(' ').nth(1).unwrap().parse().unwrap();
    let body = response.split_once("\r\n\r\n").map_or("", |(_, b)| b);
    (status, serde_json::from_str(body).unwrap_or(Value::Null))
}

/// One HTTP/1.1 request over a socket; the whole response.
fn raw_request(addr: SocketAddr, method: &str, path: &str, body: &str) -> String {
    let mut stream = TcpStream::connect(addr).unwrap();
    let head = format!(
        "{method} {path} HTTP/1.1\r\nHost: thoth\r\nConnection: close\r\nAuthorization: Bearer {MANAGEMENT_KEY}\r\nContent-Length: {}\r\n\r\n",
        body.len()
    );
    stream
        .write_all(format!("{head}{body}").as_bytes())
        .unwrap();
    let mut response = String::new();
    stream.read_to_string(&mut response).unwrap();
    response
}

#[test]
fn both_listeners_serve_on_loopback_and_the_server_becomes_ready() {
    let dir = tempfile::tempdir().unwrap();
    let rt = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .unwrap();
    let server = rt
        .block_on(Server::bind(
            config(dir.path()),
            Arc::new(RealFs),
            Telemetry::new(),
        ))
        .unwrap();
    let (api, admin) = (server.api_addr().unwrap(), server.admin_addr().unwrap());
    assert!(api.ip().is_loopback() && admin.ip().is_loopback() && api != admin);
    let serving = rt.spawn(server.serve());

    assert_eq!(request(admin, "GET", "/livez", "").0, 200);
    wait_ready(admin);
    assert_eq!(
        request(admin, "GET", "/readyz", "").1,
        json!({ "ready": true, "starting": false, "not_open": [], "waiting": [], "rebuilding": [] })
    );
    let collections = "/v1/tenants/default/collections";
    let (status, created) = request(api, "POST", collections, r#"{"name":"notes"}"#);
    assert_eq!((status, &created["name"]), (201, &json!("notes")));
    let (status, listed) = request(api, "GET", collections, "");
    assert_eq!((status, listed), (200, json!({ "collections": [created] })));
    // Each port serves its own routes only.
    assert_eq!(request(api, "GET", "/readyz", "").0, 404);
    assert_eq!(request(admin, "GET", collections, "").0, 404);
    assert!(!serving.is_finished());
}

/// Waits until the admin port at `admin` listens and the Server is ready.
fn wait_ready(admin: SocketAddr) {
    let deadline = Instant::now() + Duration::from_secs(30);
    while TcpStream::connect(admin).is_err() || request(admin, "GET", "/readyz", "").0 != 200 {
        assert!(Instant::now() < deadline, "the Server did not become ready");
        std::thread::sleep(Duration::from_millis(20));
    }
}

#[test]
fn a_shard_that_fails_at_run_time_fails_readiness_and_the_server_stops_with_an_error() {
    let dir = tempfile::tempdir().unwrap();
    let rt = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .unwrap();
    let fault = Arc::new(FaultFs::new(unsynced_fs()));
    let fs = Arc::clone(&fault) as Arc<dyn Fs>;
    let server = rt
        .block_on(Server::bind(config(dir.path()), fs, Telemetry::new()))
        .unwrap();
    let (api, admin) = (server.api_addr().unwrap(), server.admin_addr().unwrap());
    let serving = rt.spawn(server.serve());
    wait_ready(admin);
    let collections = "/v1/tenants/default/collections";
    assert_eq!(
        request(api, "POST", collections, r#"{"name":"notes"}"#).0,
        201
    );
    let document = format!("{collections}/notes/documents/doc-1");
    assert_eq!(request(api, "PUT", &document, "{}").0, 200);

    // The power is cut at the next append: the Shard's writer fails.
    fault.crash_at(OpKind::Append, fault.op_count(OpKind::Append) + 1);
    let (status, body) = request(api, "PUT", &document, "{}");
    assert_eq!(
        (status, &body["error"]["code"]),
        (503, &json!("shard_unavailable"))
    );
    let served = rt.block_on(serving).unwrap();
    assert!(
        matches!(served, Err(ServerError::ShardFailed)),
        "{served:?}"
    );
    // Readiness failed first, naming the Shard and the cause.
    let (status, ready) = request(admin, "GET", "/readyz", "");
    assert_eq!((status, &ready["ready"]), (503, &json!(false)));
    let not_open = ready["not_open"].as_array().unwrap();
    assert_eq!(
        (not_open.len(), &not_open[0]["shard"]),
        (1, &json!(1)),
        "{ready}"
    );
    let cause = not_open[0]["cause"].as_str().unwrap();
    assert!(cause.contains("canonical log failed"), "{cause}");
}

/// thoth-ng-5eyq.26.13: a Server's end leaves a task of its runtime held on a stalled disk, as a
/// Shard snapshot's import or an Engine apply would be, to the process's end: `Server::run`
/// returns by the planned stop's bound, with the error its stop names, the task still held,
/// where its runtime's end waited for the disk. Fails with the runtime's end waiting whole.
#[test]
fn a_server_s_end_leaves_a_task_held_on_its_stalled_disk_to_the_process_s_end() {
    let dir = tempfile::tempdir().unwrap();
    let mut config = config(dir.path());
    let deadline = Duration::from_secs(2);
    config.server.request_deadline = deadline;
    let rt = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .unwrap();
    let fault = Arc::new(FaultFs::new(unsynced_fs()));
    let fs = Arc::clone(&fault) as Arc<dyn Fs>;
    let server = rt.block_on(Server::bind(config, fs, Telemetry::new()));
    let server = server.unwrap();
    let (api, admin) = (server.api_addr().unwrap(), server.admin_addr().unwrap());
    // A task of the Server's runtime that syncs a file on a disk that stalls.
    let (stalled, disk) = gated_fs();
    disk.close();
    let file = stalled.create(&dir.path().join("stalled")).unwrap();
    let held = Arc::new(AtomicBool::new(true));
    let synced = Arc::clone(&held);
    rt.spawn_blocking(move || {
        let _ = file.sync_data();
        synced.store(false, Ordering::SeqCst);
    });
    let (sent, ran) = std::sync::mpsc::channel();
    std::thread::spawn(move || sent.send(server.run(rt)));
    wait_ready(admin);
    let collections = "/v1/tenants/default/collections";
    assert_eq!(
        request(api, "POST", collections, r#"{"name":"notes"}"#).0,
        201
    );
    let document = format!("{collections}/notes/documents/doc-1");
    assert_eq!(request(api, "PUT", &document, "{}").0, 200);
    // The power is cut at the next append: the Shard fails, and the Server stops.
    fault.crash_at(OpKind::Append, fault.op_count(OpKind::Append) + 1);
    assert_eq!(request(api, "PUT", &document, "{}").0, 503);
    let ran = ran.recv_timeout(deadline + CLOSE_WITHIN + Duration::from_secs(10));
    let still_held = held.load(Ordering::SeqCst);
    disk.open();
    let served = ran.expect("the Server's end waited for its stalled disk");
    assert!(
        matches!(served, Err(ServerError::ShardFailed)),
        "{served:?}"
    );
    assert!(still_held, "the task held on the disk ended first");
}

/// thoth-ng-5eyq.26.13: a planned stop's close leaves a Shard of one copy whose writer drains a
/// write held on a stalled disk to the process's end at its bound, where it waited for the disk:
/// the write was never acknowledged, and the Shard reopens at its Canonical log's committed
/// prefix. Fails with the close waiting for its Shards of one copy whole.
#[test]
fn a_planned_stop_s_close_leaves_a_one_copy_shard_held_on_its_stalled_disk_at_its_bound() {
    let dir = tempfile::tempdir().unwrap();
    let (fs, disk) = gated_fs();
    let c = Arc::new(Coordinator::open(fs, &config(dir.path())).unwrap());
    let router = http::router(Arc::clone(&c));
    let created = runtime().block_on(call(&router, "POST", COLLECTIONS, r#"{"name":"notes"}"#));
    assert_eq!(created.0, StatusCode::CREATED, "{}", created.1);
    // A write held in its group commit, its request gone with its runtime: the Shard's writer
    // drains it once the Shard's last host is dropped, at the close.
    disk.close();
    let sent = router.clone();
    let put = std::thread::spawn(move || {
        let path = format!("{COLLECTIONS}/notes/documents/doc-1");
        let put = call(&sent, "PUT", &path, "{}");
        let cut = runtime()
            .block_on(async { tokio::time::timeout(Duration::from_millis(500), put).await });
        assert!(cut.is_err(), "the write was acknowledged: {cut:?}");
    });
    put.join().unwrap();
    let (tx, closed) = std::sync::mpsc::channel();
    let closing = Arc::clone(&c);
    std::thread::spawn(move || {
        closing.close();
        let _ = tx.send(());
    });
    let returned = closed.recv_timeout(CLOSE_WITHIN + Duration::from_secs(10));
    disk.open();
    assert!(returned.is_ok(), "the close waited for its stalled disk");
}

#[test]
fn a_stopping_server_is_not_ready() {
    let dir = tempfile::tempdir().unwrap();
    let rt = runtime();
    let coordinator = Coordinator::open(unsynced_fs(), &config(dir.path())).unwrap();
    let started = admin::Started::new(OnceLock::from(Arc::new(coordinator)));
    let admin = admin::router(Arc::clone(&started), Telemetry::new());
    rt.block_on(async {
        assert_eq!(call(&admin, "GET", "/readyz", "").await.0, StatusCode::OK);
        started.get().unwrap().stop(Stop::Terminated);
        let (status, body) = call(&admin, "GET", "/readyz", "").await;
        assert_eq!(
            (status, &body["ready"]),
            (StatusCode::SERVICE_UNAVAILABLE, &json!(false))
        );
    });
}

#[test]
fn the_server_process_serves_its_metrics_and_on_sigterm_exits_cleanly() {
    let dir = tempfile::tempdir().unwrap();
    let config = config(dir.path());
    // Two free ports for the process to bind.
    let free = || std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let (api, admin) = (free(), free());
    let addrs = (api.local_addr().unwrap(), admin.local_addr().unwrap());
    drop((api, admin));
    let (api, admin) = addrs;
    let s = &config.server;
    let yaml = format!(
        "server:\n  data_dir: {}\n  api_bind: {api}\n  admin_bind: {admin}\n  management_key_file: {}\n  document_key_file: {}\n",
        s.data_dir.display(),
        s.management_key_file.display(),
        s.document_key_file.display(),
    );
    let file = dir.path().join("thoth.yaml");
    std::fs::write(&file, yaml).unwrap();
    let mut server = std::process::Command::new(env!("CARGO_BIN_EXE_thoth-server"))
        .arg(&file)
        .stdout(std::process::Stdio::null())
        .spawn()
        .unwrap();
    wait_ready(admin);
    assert_eq!(
        request(
            api,
            "POST",
            "/v1/tenants/default/collections",
            r#"{"name":"notes"}"#
        )
        .0,
        201
    );
    // The process's global recorder: the Server's series and the engine's.
    let metrics = raw_request(admin, "GET", "/metrics", "");
    assert!(metrics.contains("text/plain; version=0.0.4"), "{metrics}");
    for line in [
        r#"thoth_api_requests_total{route="POST /v1/tenants/{tenant}/collections",status="201"} 1"#,
        "thoth_catalog_version 1",
        "# TYPE thoth_api_shard_open gauge",
        "# TYPE thoth_pool_budget_bytes gauge",
    ] {
        assert!(metrics.lines().any(|l| l == line), "{line} in {metrics}");
    }

    let pid = server.id().to_string();
    let kill = std::process::Command::new("kill")
        .args(["-TERM", &pid])
        .status();
    assert!(kill.unwrap().success());
    let deadline = Instant::now() + Duration::from_secs(30);
    let exit = loop {
        if let Some(exit) = server.try_wait().unwrap() {
            break exit;
        }
        assert!(Instant::now() < deadline, "the Server did not stop");
        std::thread::sleep(Duration::from_millis(20));
    };
    assert!(exit.success(), "{exit}");
}

#[test]
fn the_server_binary_refuses_bad_arguments_and_configurations_with_status_2() {
    let dir = tempfile::tempdir().unwrap();
    let invalid = dir.path().join("invalid.yaml");
    std::fs::write(&invalid, "server: [not, a, map]\n").unwrap();
    let missing = dir.path().join("missing.yaml");
    let (invalid, missing) = (invalid.to_str().unwrap(), missing.to_str().unwrap());
    let usage = "usage: thoth-server <config.yaml>";
    for (args, says) in [
        (vec![], usage),
        (vec!["one.yaml", "two.yaml"], usage),
        (vec![missing], missing),
        (vec![invalid], invalid),
    ] {
        let out = std::process::Command::new(env!("CARGO_BIN_EXE_thoth-server"))
            .args(&args)
            .output()
            .unwrap();
        let stderr = String::from_utf8_lossy(&out.stderr);
        assert_eq!(out.status.code(), Some(2), "{args:?}: {stderr}");
        assert!(stderr.contains(says), "{args:?}: {stderr}");
    }
}

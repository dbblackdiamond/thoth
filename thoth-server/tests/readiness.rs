//! The admin port's probes, and both listeners over real sockets.
mod common;
use axum::http::StatusCode;
use common::*;
use serde_json::{json, Value};
use std::io::{Read, Write};
use std::net::{SocketAddr, TcpStream};
use std::sync::{Arc, OnceLock};
use std::time::{Duration, Instant};
use thoth_engine::fs::RealFs;
use thoth_engine::log::ShardIdentity;
use thoth_engine::telemetry::Telemetry;
use thoth_server::coordinator::{Coordinator, SHARD_OPEN};
use thoth_server::{admin, http, Server};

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
    let admin = admin::router(Arc::clone(&started));
    let api = http::router(Arc::clone(&coordinator));
    rt.block_on(async {
        // Alive at once, not ready while starting.
        assert_eq!(call(&admin, "GET", "/livez", "").await.0, StatusCode::OK);
        let (status, body) = call(&admin, "GET", "/readyz", "").await;
        assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE);
        assert_eq!(
            body,
            json!({ "ready": false, "starting": true, "not_open": [] })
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

/// One HTTP/1.1 request over a socket; the status and the JSON body, if any.
fn request(addr: SocketAddr, method: &str, path: &str, body: &str) -> (u16, Value) {
    let mut stream = TcpStream::connect(addr).unwrap();
    let head = format!(
        "{method} {path} HTTP/1.1\r\nHost: thoth\r\nConnection: close\r\nContent-Length: {}\r\n\r\n",
        body.len()
    );
    stream
        .write_all(format!("{head}{body}").as_bytes())
        .unwrap();
    let mut response = String::new();
    stream.read_to_string(&mut response).unwrap();
    let status = response.split(' ').nth(1).unwrap().parse().unwrap();
    let body = response.split_once("\r\n\r\n").map_or("", |(_, b)| b);
    (status, serde_json::from_str(body).unwrap_or(Value::Null))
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
        .block_on(Server::bind(config(dir.path()), Arc::new(RealFs)))
        .unwrap();
    let (api, admin) = (server.api_addr().unwrap(), server.admin_addr().unwrap());
    assert!(api.ip().is_loopback() && admin.ip().is_loopback() && api != admin);
    let serving = rt.spawn(server.serve());

    assert_eq!(request(admin, "GET", "/livez", "").0, 200);
    let deadline = Instant::now() + Duration::from_secs(30);
    while request(admin, "GET", "/readyz", "").0 != 200 {
        assert!(Instant::now() < deadline, "the Server did not become ready");
        std::thread::sleep(Duration::from_millis(20));
    }
    assert_eq!(
        request(admin, "GET", "/readyz", "").1,
        json!({ "ready": true, "starting": false, "not_open": [] })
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

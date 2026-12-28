//! Keys, the Tenant resolver and the request deadline, through the API router.
mod common;
use axum::http::StatusCode;
use axum::Router;
use common::*;
use serde_json::json;
use std::sync::Arc;
use std::time::Duration;
use thoth_engine::fs::RealFs;
use thoth_server::config::Config;
use thoth_server::coordinator::Coordinator;
use thoth_server::http;

const COLLECTIONS: &str = "/v1/tenants/default/collections";
const DOCUMENT: &str = "/v1/tenants/default/collections/articles/documents/doc-1";

fn open(config: &Config) -> (Arc<Coordinator>, Router) {
    let coordinator = Arc::new(Coordinator::open(Arc::new(RealFs), config).unwrap());
    let router = http::router(Arc::clone(&coordinator));
    (coordinator, router)
}

#[test]
fn every_call_needs_a_key_and_creating_a_collection_a_management_key() {
    let dir = tempfile::tempdir().unwrap();
    let config = config(dir.path());
    // Several keys per file; blank lines and surrounding spaces are skipped.
    let management = format!("old-management-key\n\n  {MANAGEMENT_KEY}  \n");
    std::fs::write(&config.server.management_key_file, management).unwrap();
    let document = format!("{DOCUMENT_KEY}\r\nsecond-document-key\n");
    std::fs::write(&config.server.document_key_file, document).unwrap();
    let rt = runtime();
    let (_coordinator, router) = open(&config);
    let decl = articles(1).to_string();
    rt.block_on(async {
        // No key, a wrong key, another scheme, no scheme: on every route, and before a Tenant
        // that does not exist is looked up.
        let refused = [
            (None, vec![]),
            (Some("wrong-key"), vec![]),
            (None, vec![("authorization", "Basic bWFuYWdlbWVudA==")]),
            (None, vec![("authorization", MANAGEMENT_KEY)]),
        ];
        for (key, headers) in refused {
            for (method, path) in [
                ("POST", COLLECTIONS),
                ("GET", COLLECTIONS),
                ("GET", "/v1/tenants/default/collections/articles"),
                ("PUT", DOCUMENT),
                ("GET", DOCUMENT),
                ("DELETE", DOCUMENT),
                ("GET", "/v1/tenants/nobody/collections"),
            ] {
                let (status, body) = call_as(&router, key, method, path, &headers, &decl).await;
                assert_eq!(
                    (status, &body["error"]["code"]),
                    (StatusCode::UNAUTHORIZED, &json!("unauthenticated")),
                    "{method} {path} with {key:?} {headers:?}"
                );
            }
        }

        // A document-and-search key may not create a Collection, whatever the Tenant.
        for key in [DOCUMENT_KEY, "second-document-key"] {
            for path in [COLLECTIONS, "/v1/tenants/nobody/collections"] {
                let (status, body) = call_as(&router, Some(key), "POST", path, &[], &decl).await;
                assert_eq!(
                    (status, &body["error"]["code"]),
                    (StatusCode::FORBIDDEN, &json!("forbidden")),
                    "{key} {path}"
                );
            }
        }
        let (status, created) = call_as(
            &router,
            Some("old-management-key"),
            "POST",
            COLLECTIONS,
            &[],
            &decl,
        )
        .await;
        assert_eq!(status, StatusCode::CREATED, "{created}");

        // Nor alter or drop one; the Collection is left as it was.
        let articles = "/v1/tenants/default/collections/articles";
        let alter = r#"{"put_fields":{"extra":{}}}"#;
        for (method, body) in [("PATCH", alter), ("DELETE", "")] {
            let (status, answer) =
                call_as(&router, Some(DOCUMENT_KEY), method, articles, &[], body).await;
            assert_eq!(
                (status, &answer["error"]["code"]),
                (StatusCode::FORBIDDEN, &json!("forbidden")),
                "{method}"
            );
        }
        let (_, unchanged) = call(&router, "GET", articles, "").await;
        assert_eq!(unchanged["state"], "active");
        assert!(unchanged["fields"].get("extra").is_none(), "{unchanged}");

        // Either class on every other call.
        let put = r#"{"fields":{"title":"Disk-first search"}}"#;
        for key in [MANAGEMENT_KEY, DOCUMENT_KEY, "second-document-key"] {
            for (method, path, body) in [
                ("GET", COLLECTIONS, ""),
                ("GET", "/v1/tenants/default/collections/articles", ""),
                ("PUT", DOCUMENT, put),
                ("GET", DOCUMENT, ""),
                ("DELETE", DOCUMENT, ""),
            ] {
                let (status, answer) = call_as(&router, Some(key), method, path, &[], body).await;
                assert_eq!(
                    status,
                    StatusCode::OK,
                    "{method} {path} with {key}: {answer}"
                );
            }
        }

        // A Tenant the key may not act for is not found, as one that does not exist is.
        for key in [MANAGEMENT_KEY, DOCUMENT_KEY] {
            for path in [
                "/v1/tenants/nobody/collections",
                "/v1/tenants/nobody/collections/articles",
                "/v1/tenants/nobody/collections/articles/documents/doc-1",
            ] {
                let (status, body) = call_as(&router, Some(key), "GET", path, &[], "").await;
                assert_eq!(
                    (status, &body["error"]["code"]),
                    (StatusCode::NOT_FOUND, &json!("not_found")),
                    "{path} with {key}"
                );
            }
        }
    });
}

#[test]
fn a_call_still_running_at_the_request_deadline_is_answered_504() {
    let dir = tempfile::tempdir().unwrap();
    let mut config = config(dir.path());
    config.server.request_deadline = Duration::from_millis(500);
    let rt = runtime();
    let (fs, gate) = gated_fs();
    let router = http::router(Arc::new(Coordinator::open(fs, &config).unwrap()));
    // The create commits, with time enough left to propose it, then its Shards' syncs wait at
    // the gate past the deadline (a change too near its deadline to propose is answered 503,
    // thoth-ng-5eyq.26.13).
    gate.close();
    let decl = articles(2).to_string();
    let (status, _, body) = rt.block_on(send(&router, "POST", COLLECTIONS, &[], &decl));
    gate.open();
    assert_eq!(
        (status, &body["error"]["code"]),
        (StatusCode::GATEWAY_TIMEOUT, &json!("deadline")),
        "{body}"
    );
}

/// What a test's create sent again on 504 relies on (`common::call`): on a loaded machine
/// opening a Collection's Shards can outlast the deadline (thoth-ng-y5g3).
#[test]
fn a_create_answered_504_goes_on_and_sent_again_returns_the_collection_once_open() {
    let dir = tempfile::tempdir().unwrap();
    let mut config = config(dir.path());
    config.server.request_deadline = Duration::from_secs(2);
    let rt = runtime();
    let (fs, gate) = gated_fs();
    let router = http::router(Arc::new(Coordinator::open(fs, &config).unwrap()));
    // Its syncs wait at the gate past the deadline.
    gate.close();
    let decl = articles(2).to_string();
    let (status, _, body) = rt.block_on(send(&router, "POST", COLLECTIONS, &[], &decl));
    assert_eq!(status, StatusCode::GATEWAY_TIMEOUT, "{body}");
    gate.open();
    // It goes on without being sent again.
    let path = format!("{COLLECTIONS}/articles");
    let start = std::time::Instant::now();
    let held = loop {
        let (status, held) = rt.block_on(call(&router, "GET", &path, ""));
        if status == StatusCode::OK {
            break held;
        }
        assert!(start.elapsed() < Duration::from_secs(60), "{held}");
        std::thread::sleep(Duration::from_millis(10));
    };
    let (status, created) = rt.block_on(call(&router, "POST", COLLECTIONS, &decl));
    assert_eq!((status, &created["id"]), (StatusCode::CREATED, &held["id"]));
    let (_, listed) = rt.block_on(call(&router, "GET", COLLECTIONS, ""));
    let listed = listed["collections"].as_array().unwrap();
    assert_eq!(listed.len(), 1, "{listed:?}");
}

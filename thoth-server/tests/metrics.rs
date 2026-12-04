//! `GET /metrics` on the admin port, and the Server's request metrics.
mod common;
use axum::body::Body;
use axum::http::{Request, StatusCode};
use common::*;
use std::sync::{Arc, OnceLock};
use std::time::{Duration, Instant};
use thoth_engine::fs::{CountingFs, RealFs};
use thoth_engine::telemetry::Telemetry;
use thoth_server::coordinator::Coordinator;
use thoth_server::{admin, http};
use tower::ServiceExt;

/// The value of the sample `series` (name and labels as rendered) in `text`.
fn sample(text: &str, series: &str) -> Option<f64> {
    text.lines()
        .find_map(|l| l.strip_prefix(series)?.strip_prefix(' '))
        .map(|v| v.parse().unwrap())
}

#[test]
fn requests_are_counted_and_timed_by_route_template_and_status_and_metrics_renders_them() {
    let dir = tempfile::tempdir().unwrap();
    let telemetry = Telemetry::new();
    let rt = runtime();
    let config = config(dir.path());
    let coordinator = telemetry.in_scope(|| Coordinator::open(unsynced_fs(), &config));
    let coordinator = Arc::new(coordinator.unwrap());
    let api = http::router(Arc::clone(&coordinator));
    let started = admin::Started::new(OnceLock::from(coordinator));
    let admin = admin::router(started, telemetry.clone());
    let collections = "/v1/tenants/default/collections";
    let document = |pk: &str| format!("{collections}/notes/documents/{pk}");
    let text = telemetry.in_scope(|| {
        rt.block_on(async {
            let created = call(&api, "POST", collections, r#"{"name":"notes"}"#).await;
            assert_eq!(created.0, StatusCode::CREATED);
            for pk in ["doc-1", "doc-2"] {
                assert_eq!(call(&api, "GET", &document(pk), "").await.0, 404);
            }
            assert_eq!(call(&api, "PUT", &document("doc-1"), "{}").await.0, 200);
            let search = format!("{collections}/notes/search");
            assert_eq!(call(&api, "POST", &search, r#"{"top_k":1}"#).await.0, 200);
            assert_eq!(call(&api, "GET", "/v1/nowhere/1", "").await.0, 404);
            let anonymous = call_as(&api, None, "GET", collections, &[], "").await;
            assert_eq!(anonymous.0, StatusCode::UNAUTHORIZED);

            let request = Request::get("/metrics").body(Body::empty()).unwrap();
            let response = admin.oneshot(request).await.unwrap();
            assert_eq!(response.status(), StatusCode::OK);
            assert_eq!(
                response.headers()["content-type"],
                "text/plain; version=0.0.4"
            );
            let body = axum::body::to_bytes(response.into_body(), usize::MAX);
            String::from_utf8(body.await.unwrap().to_vec()).unwrap()
        })
    });

    // Every line is a `# TYPE` line or `name{labels} value`.
    for line in text.lines() {
        if let Some(kind) = line.strip_prefix("# TYPE ") {
            let kind = kind.split(' ').nth(1);
            assert!(
                matches!(kind, Some("counter" | "gauge" | "histogram")),
                "{line}"
            );
            continue;
        }
        let (series, value) = line.rsplit_once(' ').expect(line);
        assert!(value == "+Inf" || value.parse::<f64>().is_ok(), "{line}");
        let name = series.split('{').next().unwrap();
        assert!(
            !name.starts_with(|c: char| c.is_ascii_digit())
                && name
                    .chars()
                    .all(|c| c.is_ascii_alphanumeric() || c == '_' || c == ':'),
            "{line}"
        );
        assert!(series == name || series.ends_with('}'), "{line}");
    }
    let requests = |route: &str, status: u16| {
        let series = format!(r#"thoth_api_requests_total{{route="{route}",status="{status}"}}"#);
        sample(&text, &series)
    };
    let pk = "/v1/tenants/{tenant}/collections/{collection}/documents/{pk}";
    let collections = "/v1/tenants/{tenant}/collections";
    assert_eq!(requests(&format!("POST {collections}"), 201), Some(1.0));
    assert_eq!(requests(&format!("GET {pk}"), 404), Some(2.0), "{text}");
    assert_eq!(requests(&format!("PUT {pk}"), 200), Some(1.0));
    assert_eq!(requests("unmatched", 404), Some(1.0));
    assert_eq!(requests(&format!("GET {collections}"), 401), Some(1.0));
    // The histogram, its `_sum` included.
    let seconds = |suffix: &str, route: &str| {
        let series = format!(r#"thoth_api_request_seconds{suffix}{{route="GET {route}"}}"#);
        sample(&text, &series)
    };
    assert_eq!(seconds("_count", pk), Some(2.0));
    assert!(seconds("_sum", pk).unwrap() > 0.0);
    let inf = format!(r#"thoth_api_request_seconds_bucket{{route="GET {pk}",le="+Inf"}}"#);
    assert_eq!(sample(&text, &inf), Some(2.0));
    // The catalog version the coordinator opened, before the create changed it on a blocking
    // thread, which the scoped recorder does not see.
    assert_eq!(sample(&text, "thoth_catalog_version"), Some(0.0));
    assert_eq!(sample(&text, "thoth_collections_dropping"), Some(0.0));
    // The put held request bytes and the search a slot; both gave them back.
    assert_eq!(
        sample(&text, "thoth_api_request_bytes"),
        Some(0.0),
        "{text}"
    );
    assert_eq!(sample(&text, "thoth_api_searches_in_flight"), Some(0.0));
    // A single Server's search cap: 4 places per Engine search turn.
    let cap = 4 * config.engine.cpu.searching_cores();
    let max = sample(&text, "thoth_api_max_searches_in_flight");
    assert_eq!(max, Some(cap as f64), "{text}");
}

#[test]
fn reads_are_counted_by_file_kind_and_thread_group_a_search_by_its_turn() {
    const DOCUMENTS: usize = 40;
    let dir = tempfile::tempdir().unwrap();
    let telemetry = Telemetry::new();
    let rt = runtime();
    let mut config = config(dir.path());
    config.engine.log.seal_age = Duration::from_millis(100);
    config.engine.log.maintenance_interval = Duration::from_millis(50);
    // Its counters are this test's, whichever thread reads.
    let fs = telemetry.in_scope(|| CountingFs::new(Arc::new(RealFs)));
    let coordinator = Arc::new(Coordinator::open(Arc::new(fs), &config).unwrap());
    let api = http::router(Arc::clone(&coordinator));
    let admin = admin::router(admin::Started::new(OnceLock::from(coordinator)), telemetry);
    let text = rt.block_on(async {
        let created = call(&api, "POST", COLLECTIONS, &articles(1).to_string()).await;
        assert_eq!(created.0, StatusCode::CREATED);
        for i in 0..DOCUMENTS as u64 {
            let put = article(i).to_string();
            let put = call(&api, "PUT", &document(&format!("doc-{i}")), &put).await;
            assert_eq!(put.0, StatusCode::OK, "{}", put.1);
        }
        let search = format!("{COLLECTIONS}/articles/search");
        let every = r#"{"filter":{"range":{"field":"year","gte":0}},"top_k":1000}"#;
        let started = Instant::now();
        while call(&api, "POST", &search, every).await.1["hits"]
            .as_array()
            .map_or(0, Vec::len)
            < DOCUMENTS
        {
            assert!(started.elapsed() < Duration::from_secs(60), "not indexed");
            std::thread::sleep(Duration::from_millis(20));
        }
        let text = r#"{"text":{"query":"search","fields":[{"field":"title"}]},"top_k":5}"#;
        let vector = r#"{"vector":{"field":"embedding","values":[1,0,0,0,0,0,0,0]},"top_k":5}"#;
        for request in [text, vector] {
            let (status, found) = call(&api, "POST", &search, request).await;
            assert_eq!(status, StatusCode::OK, "{found}");
            assert_eq!(found["hits"].as_array().unwrap().len(), 5, "{found}");
        }
        let request = Request::get("/metrics").body(Body::empty()).unwrap();
        let response = admin.oneshot(request).await.unwrap();
        let body = axum::body::to_bytes(response.into_body(), usize::MAX);
        String::from_utf8(body.await.unwrap().to_vec()).unwrap()
    });
    let value = |name: &str, kind: &str, group: &str| {
        let series = format!(r#"{name}{{group="{group}",kind="{kind}"}}"#);
        sample(&text, &series).unwrap_or_else(|| panic!("{series} in {text}"))
    };
    let read = |kind, group| value("thoth_fs_read_bytes_total", kind, group);
    assert!(read("text_index", "search") > 0.0, "{text}");
    assert!(value("thoth_fs_reads_total", "text_index", "search") > 0.0);
    // The vector clause's rerank and the hits' fetch read the Packs.
    assert!(read("pack", "search") > 0.0, "{text}");
    // The builds read the Packs on their own threads, and wrote the index the searches read.
    assert!(read("pack", "derived") > 0.0, "{text}");
    let written = value("thoth_fs_written_bytes_total", "text_index", "derived");
    assert!(written > 0.0, "{text}");
    assert_eq!(read("text_index", "trainer"), 0.0);
}

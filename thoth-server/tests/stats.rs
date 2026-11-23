//! `GET /stats` on the admin port: the documents the document routes acknowledged, and their
//! rates.
mod common;
use axum::body::Body;
use axum::http::{Request, StatusCode};
use axum::Router;
use common::*;
use serde_json::{json, Value};
use std::sync::{Arc, OnceLock};
use thoth_engine::telemetry::Telemetry;
use thoth_server::coordinator::Coordinator;
use thoth_server::{admin, http};
use tower::ServiceExt;

async fn get(admin: &Router, path: &str) -> (StatusCode, String) {
    let request = Request::get(path).body(Body::empty()).unwrap();
    let response = admin.clone().oneshot(request).await.unwrap();
    let status = response.status();
    let body = axum::body::to_bytes(response.into_body(), usize::MAX);
    (
        status,
        String::from_utf8(body.await.unwrap().to_vec()).unwrap(),
    )
}

#[test]
fn stats_counts_the_documents_acknowledged_once_whatever_the_op_id_retries() {
    let dir = tempfile::tempdir().unwrap();
    let telemetry = Telemetry::new();
    let rt = runtime();
    let coordinator = telemetry.in_scope(|| Coordinator::open(unsynced_fs(), &config(dir.path())));
    let coordinator = Arc::new(coordinator.unwrap());
    let api = http::router(Arc::clone(&coordinator));
    let admin = admin::router(
        admin::Started::new(OnceLock::from(coordinator)),
        telemetry.clone(),
    );
    let batch = json!({ "documents": (0..10).map(batch_article).collect::<Vec<_>>() });
    let batch = batch.to_string();
    let documents = format!("{COLLECTIONS}/articles/documents");
    let (stats, metrics) = telemetry.in_scope(|| {
        rt.block_on(async {
            call(&api, "POST", COLLECTIONS, &articles(2).to_string()).await;
            for _ in 0..2 {
                // The retry appends nothing: every part committed the first time.
                let op_id = [("op-id", "batch-1")];
                let written = call_with(&api, "POST", &documents, &op_id, &batch).await;
                assert_eq!(written.0, StatusCode::OK, "{}", written.1);
                assert_eq!(written.1["shards"].as_array().unwrap().len(), 2);
            }
            let update = article(3).to_string();
            for _ in 0..2 {
                // An update of a key counts; its retry does not.
                let op_id = [("op-id", "put-1")];
                let written = call_with(&api, "PUT", &document("doc-3"), &op_id, &update).await;
                assert_eq!(written.0, StatusCode::OK, "{}", written.1);
            }
            // A delete is not a document ingested.
            assert_eq!(call(&api, "DELETE", &document("doc-4"), "").await.0, 200);
            let (status, stats) = get(&admin, "/stats").await;
            assert_eq!(status, StatusCode::OK);
            (stats, get(&admin, "/metrics").await.1)
        })
    });
    println!("GET /stats: {stats}");

    let stats: Value = serde_json::from_str(&stats).unwrap();
    let mut keys: Vec<_> = stats.as_object().unwrap().keys().collect();
    keys.sort();
    assert_eq!(
        keys,
        [
            "documents_ingested",
            "ingest_docs_per_second",
            "uptime_seconds"
        ]
    );
    assert_eq!(stats["documents_ingested"], 11, "{stats}");
    assert!(stats["uptime_seconds"].as_f64().unwrap() > 0.0, "{stats}");
    let rates = stats["ingest_docs_per_second"].as_object().unwrap();
    assert_eq!(rates.len(), 3, "{stats}");
    for rate in ["current", "avg_5m", "avg_15m"] {
        assert!(rates[rate].as_f64().unwrap() > 0.0, "{rate}: {stats}");
    }
    // Up less than 10 s, every rate is the documents over the uptime.
    assert_eq!(rates["current"], rates["avg_15m"]);

    let counted = metrics
        .lines()
        .find_map(|l| l.strip_prefix("thoth_api_documents_ingested_total "));
    assert_eq!(counted, Some("11"), "{metrics}");
}

#[test]
fn stats_is_unavailable_while_the_server_starts() {
    let rt = runtime();
    let admin = admin::router(admin::Started::new(OnceLock::new()), Telemetry::new());
    let (status, body) = rt.block_on(get(&admin, "/stats"));
    assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE);
    assert_eq!(
        serde_json::from_str::<Value>(&body).unwrap()["starting"],
        true
    );
}

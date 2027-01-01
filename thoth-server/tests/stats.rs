//! `GET /stats` on the admin port: the documents the document routes acknowledged, the
//! searches answered, and their rates.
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
fn stats_counts_the_documents_acknowledged_once_whatever_the_op_id_retries_and_the_searches_answered(
) {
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
    // So many that each of the two Shards has one, whatever the Collection's id spreads them by.
    let batch = json!({ "documents": (0..40).map(batch_article).collect::<Vec<_>>() });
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
            // A search answered counts; one refused does not.
            let search = format!("{COLLECTIONS}/articles/search");
            let answered = call(&api, "POST", &search, r#"{"top_k": 3}"#).await;
            assert_eq!(answered.0, StatusCode::OK, "{}", answered.1);
            let refused = call(&api, "POST", &search, r#"{"top_k": 1000000}"#).await;
            assert_eq!(refused.0, StatusCode::BAD_REQUEST, "{}", refused.1);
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
            "searches_per_second",
            "searches_served",
            "uptime_seconds"
        ]
    );
    assert_eq!(stats["documents_ingested"], 41, "{stats}");
    assert_eq!(stats["searches_served"], 1, "{stats}");
    // Whole seconds: 0 while up under half a second.
    assert!(stats["uptime_seconds"].as_u64().is_some(), "{stats}");
    for block in ["ingest_docs_per_second", "searches_per_second"] {
        let rates = stats[block].as_object().unwrap();
        let mut names: Vec<_> = rates.keys().collect();
        names.sort();
        assert_eq!(names, ["avg_15m", "avg_5m", "current"], "{stats}");
        // Up less than 10 s, every rate is the count over the uptime.
        assert_eq!(rates["current"], rates["avg_15m"], "{block}: {stats}");
    }
    assert!(
        stats["ingest_docs_per_second"]["current"].as_u64().unwrap() > 0,
        "{stats}"
    );

    let counted = metrics
        .lines()
        .find_map(|l| l.strip_prefix("thoth_api_documents_ingested_total "));
    assert_eq!(counted, Some("41"), "{metrics}");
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

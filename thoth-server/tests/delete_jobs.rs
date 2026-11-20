//! Delete jobs through the API router, against a real Engine: submit, state, list, the
//! delete-everything filter and `DELETE .../documents`.
mod common;
use axum::http::StatusCode;
use axum::Router;
use common::*;
use serde_json::{json, Value};
use std::sync::Arc;
use std::time::{Duration, Instant};
use thoth_engine::fs::RealFs;
use thoth_server::config::Config;
use thoth_server::coordinator::Coordinator;
use thoth_server::http;

const ARTICLES: &str = "/v1/tenants/default/collections/articles";

fn open(config: &Config) -> (Arc<Coordinator>, Router) {
    let coordinator = Arc::new(Coordinator::open(Arc::new(RealFs), config).unwrap());
    let router = http::router(Arc::clone(&coordinator));
    (coordinator, router)
}

fn jobs() -> String {
    format!("{ARTICLES}/delete-jobs")
}

/// Puts `doc-{i}` with `lang`.
async fn put(router: &Router, i: u32, lang: &str) {
    let path = format!("{ARTICLES}/documents/doc-{i}");
    let body = json!({ "fields": { "lang": lang, "year": i } }).to_string();
    let (status, answer) = call(router, "PUT", &path, &body).await;
    assert_eq!(status, StatusCode::OK, "{answer}");
}

async fn exists(router: &Router, i: u32) -> bool {
    let path = format!("{ARTICLES}/documents/doc-{i}");
    let (status, _) = call(router, "GET", &path, "").await;
    status == StatusCode::OK
}

/// Submits a Delete job and returns its id.
async fn submit(router: &Router, method: &str, path: &str, op_id: &str, body: &str) -> String {
    let (status, job) = call_with(router, method, path, &[("Op-Id", op_id)], body).await;
    assert_eq!(status, StatusCode::ACCEPTED, "{job}");
    assert_eq!(job["state"], "pending", "{job}");
    job["job_id"].as_str().unwrap().to_owned()
}

/// The job's state once it is no longer pending.
async fn finished(router: &Router, job_id: &str) -> Value {
    let start = Instant::now();
    loop {
        let (status, job) = call(router, "GET", &format!("{}/{job_id}", jobs()), "").await;
        assert_eq!(status, StatusCode::OK, "{job}");
        if job["state"] != "pending" {
            return job;
        }
        assert!(
            start.elapsed() < Duration::from_secs(30),
            "still pending: {job}"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

#[test]
fn a_delete_job_deletes_the_matches_live_at_its_cut_on_every_shard_and_reports_its_count() {
    let dir = tempfile::tempdir().unwrap();
    let rt = runtime();
    let mut config = config(dir.path());
    // Resolve from the payloads at once rather than wait for the Segments.
    config.engine.visibility.index_wait = Duration::ZERO;
    let (_coordinator, router) = open(&config);
    rt.block_on(async {
        let (status, _) = call(
            &router,
            "POST",
            "/v1/tenants/default/collections",
            &articles(3).to_string(),
        )
        .await;
        assert_eq!(status, StatusCode::CREATED);
        for i in 0..30 {
            put(&router, i, if i % 3 == 0 { "fr" } else { "en" }).await;
        }
        // Deleted before the job: not counted.
        call(
            &router,
            "DELETE",
            &format!("{ARTICLES}/documents/doc-0"),
            "",
        )
        .await;

        let fr = json!({ "filter": { "eq": { "field": "lang", "value": "fr" } } }).to_string();
        let job = submit(&router, "POST", &jobs(), "job-fr", &fr).await;
        assert_eq!(job, blake3::hash(b"job-fr").to_hex()[..16]);
        // Put after the job's cut: kept.
        put(&router, 100, "fr").await;
        let done = finished(&router, &job).await;
        assert_eq!(done["state"], "completed", "{done}");
        assert_eq!(done["resolved"], 9, "{done}");
        let at = done["finished_at"].as_str().unwrap();
        assert!(
            at.len() == 20 && at.starts_with("20") && at.ends_with('Z'),
            "{at}"
        );
        for i in 0..30 {
            assert_eq!(exists(&router, i).await, i % 3 != 0, "doc-{i}");
        }
        assert!(exists(&router, 100).await);

        // A retry names the same job; the same Op id with another filter is a conflict.
        assert_eq!(submit(&router, "POST", &jobs(), "job-fr", &fr).await, job);
        let en = json!({ "filter": { "eq": { "field": "lang", "value": "en" } } }).to_string();
        let (status, conflict) =
            call_with(&router, "POST", &jobs(), &[("Op-Id", "job-fr")], &en).await;
        assert_eq!(
            (status, &conflict["error"]["code"]),
            (StatusCode::CONFLICT, &json!("op_id_conflict"))
        );

        // Both ways of deleting every document; the second finds nothing left.
        let all = submit(
            &router,
            "DELETE",
            &format!("{ARTICLES}/documents"),
            "all-1",
            "",
        )
        .await;
        put(&router, 101, "en").await;
        let done = finished(&router, &all).await;
        assert_eq!(
            (&done["state"], &done["resolved"]),
            (&json!("completed"), &json!(21)),
            "{done}"
        );
        for i in (0..30).chain([100]) {
            assert!(!exists(&router, i).await, "doc-{i}");
        }
        assert!(exists(&router, 101).await, "put after the cut");
        let body = json!({ "filter": { "all": true } }).to_string();
        let again = submit(&router, "POST", &jobs(), "all-2", &body).await;
        assert_eq!(finished(&router, &again).await["resolved"], 1);

        // Finished jobs, the most recent first.
        let (status, list) = call(&router, "GET", &jobs(), "").await;
        assert_eq!(status, StatusCode::OK);
        let ids: Vec<&str> = list["jobs"]
            .as_array()
            .unwrap()
            .iter()
            .map(|j| j["job_id"].as_str().unwrap())
            .collect();
        assert_eq!(ids, [&*again, &*all, &*job], "{list}");
        assert_eq!(list["jobs"][2], finished(&router, &job).await);

        // Unknown and malformed job ids are not found.
        for id in ["0123456789abcdef", "nope", "0123456789abcdef0"] {
            let (status, _) = call(&router, "GET", &format!("{}/{id}", jobs()), "").await;
            assert_eq!(status, StatusCode::NOT_FOUND, "{id}");
        }
    });
}

#[test]
fn delete_job_requests_refuse_with_the_one_error_shape() {
    let dir = tempfile::tempdir().unwrap();
    let rt = runtime();
    let config = config(dir.path());
    let (_coordinator, router) = open(&config);
    rt.block_on(async {
        call(
            &router,
            "POST",
            "/v1/tenants/default/collections",
            &articles(1).to_string(),
        )
        .await;
        let leaf = json!({ "eq": { "field": "lang", "value": "fr" } });
        let too_many = config.engine.text_index.max_filter_leaves as usize + 1;
        for (body, status) in [
            (
                json!({ "filter": { "all": false } }),
                StatusCode::BAD_REQUEST,
            ),
            (
                json!({ "filter": { "and": [{ "all": true }] } }),
                StatusCode::BAD_REQUEST,
            ),
            (
                json!({ "filter": { "eq": { "field": "nope", "value": 1 } } }),
                StatusCode::BAD_REQUEST,
            ),
            (
                json!({ "filter": { "or": vec![leaf; too_many] } }),
                StatusCode::BAD_REQUEST,
            ),
            (json!({}), StatusCode::BAD_REQUEST),
            (
                json!({ "filter": { "all": true }, "x": 1 }),
                StatusCode::BAD_REQUEST,
            ),
        ] {
            let (got, answer) = call(&router, "POST", &jobs(), &body.to_string()).await;
            assert_eq!(got, status, "{body}: {answer}");
        }
        // An Op id the engine would refuse, refused before any Shard is touched.
        for op_id in ["x".repeat(129), String::new()] {
            let (status, answer) = call_with(
                &router,
                "POST",
                &jobs(),
                &[("Op-Id", &op_id)],
                r#"{"filter":{"all":true}}"#,
            )
            .await;
            assert_eq!(
                (status, &answer["error"]["code"]),
                (StatusCode::BAD_REQUEST, &json!("refused"))
            );
        }
        // `documents/` is a document with an empty Primary key, not this call.
        let (status, _) = call(&router, "DELETE", &format!("{ARTICLES}/documents/"), "").await;
        assert_eq!(status, StatusCode::NOT_FOUND);
        let (status, _) = call(
            &router,
            "DELETE",
            "/v1/tenants/default/collections/nope/documents",
            "",
        )
        .await;
        assert_eq!(status, StatusCode::NOT_FOUND);
        // A document-and-search key may start one.
        let path = format!("{ARTICLES}/documents");
        let (status, _) = call_as(&router, Some(DOCUMENT_KEY), "DELETE", &path, &[], "").await;
        assert_eq!(status, StatusCode::ACCEPTED);
    });
}

/// Without a visibility worker no job is consumed: the Operation directory still knows a
/// submitted job, which reads pending, though the list, read from the manifests, lacks it.
#[test]
fn a_job_no_worker_consumed_reads_pending_and_is_not_listed() {
    let dir = tempfile::tempdir().unwrap();
    let rt = runtime();
    let mut config = config(dir.path());
    config.engine.visibility.interval = Duration::ZERO;
    let (_coordinator, router) = open(&config);
    rt.block_on(async {
        call(
            &router,
            "POST",
            "/v1/tenants/default/collections",
            &articles(2).to_string(),
        )
        .await;
        let job = submit(
            &router,
            "DELETE",
            &format!("{ARTICLES}/documents"),
            "all",
            "",
        )
        .await;
        let (status, state) = call(&router, "GET", &format!("{}/{job}", jobs()), "").await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(
            state,
            json!({ "job_id": job, "state": "pending", "resolved": 0 })
        );
        let (_, list) = call(&router, "GET", &jobs(), "").await;
        assert_eq!(list, json!({ "jobs": [] }));
    });
}

/// A job waiting for the Segments stays pending in the manifest: a new job past the cap is
/// refused, a retry of a pending one is not.
#[test]
fn past_the_pending_job_cap_a_new_job_is_refused() {
    let dir = tempfile::tempdir().unwrap();
    let rt = runtime();
    let mut config = config(dir.path());
    config.engine.visibility.index_wait = Duration::from_secs(3600);
    config.server.max_pending_delete_jobs = 1;
    let (_coordinator, router) = open(&config);
    rt.block_on(async {
        call(
            &router,
            "POST",
            "/v1/tenants/default/collections",
            &articles(1).to_string(),
        )
        .await;
        for i in 0..3 {
            put(&router, i, "fr").await;
        }
        let fr = json!({ "filter": { "eq": { "field": "lang", "value": "fr" } } }).to_string();
        let job = submit(&router, "POST", &jobs(), "fr", &fr).await;
        let start = Instant::now();
        let list = loop {
            let (_, list) = call(&router, "GET", &jobs(), "").await;
            if list["jobs"].as_array().unwrap().len() == 1 {
                break list;
            }
            assert!(start.elapsed() < Duration::from_secs(30));
            tokio::time::sleep(Duration::from_millis(20)).await;
        };
        let pending = json!({ "job_id": job, "state": "pending", "resolved": 0,
                              "filter": { "eq": { "field": "lang", "value": "fr" } } });
        assert_eq!(list, json!({ "jobs": [pending] }));
        let (status, refused) =
            call_with(&router, "POST", &jobs(), &[("Op-Id", "other")], &fr).await;
        assert_eq!(
            (status, &refused["error"]["code"]),
            (StatusCode::TOO_MANY_REQUESTS, &json!("overloaded"))
        );
        assert_eq!(submit(&router, "POST", &jobs(), "fr", &fr).await, job);
    });
}

/// Submits `filter` with `config`'s visibility worker stopped, so no worker consumes it, closes
/// the Server, and reopens it with `reopened`. Returns the router and the job id.
fn submit_then_restart(
    dir: &std::path::Path,
    filter: &str,
    reopened: Config,
) -> (Arc<Coordinator>, Router, String) {
    let mut stopped = config(dir);
    stopped.engine.visibility.interval = Duration::ZERO;
    stopped.engine.text_index.max_filter_depth = reopened.engine.text_index.max_filter_depth.max(8);
    let job = {
        let (_coordinator, router) = open(&stopped);
        runtime().block_on(async {
            let decl = json!({
                "name": "articles",
                "shards": 2,
                "fields": { "lang": { "filter": true }, "year": { "filter": true } }
            });
            let (status, _) = call(&router, "POST", COLLECTIONS, &decl.to_string()).await;
            assert_eq!(status, StatusCode::CREATED);
            for i in 0..6 {
                put(&router, i, ["en", "fr"][i as usize % 2]).await;
            }
            let body = format!(r#"{{"filter":{filter}}}"#);
            submit(&router, "POST", &jobs(), "across-a-restart", &body).await
        })
    };
    let (coordinator, router) = open(&reopened);
    (coordinator, router, job)
}

#[test]
fn a_job_pending_at_a_restart_runs_after_it_and_keeps_its_count() {
    let dir = tempfile::tempdir().unwrap();
    let fr = r#"{"eq":{"field":"lang","value":"fr"}}"#;
    let (_coordinator, router, job) = submit_then_restart(dir.path(), fr, config(dir.path()));
    runtime().block_on(async {
        let done = finished(&router, &job).await;
        assert_eq!(
            (&done["state"], &done["resolved"]),
            (&json!("completed"), &json!(3))
        );
        assert!(done["finished_at"].is_string(), "{done}");
        for i in 0..6 {
            assert_eq!(exists(&router, i).await, i % 2 == 0, "doc-{i}");
        }
        let (_, list) = call(&router, "GET", &jobs(), "").await;
        assert_eq!(list["jobs"][0]["job_id"], json!(job), "{list}");
    });
}

/// A job whose filter the Shards can no longer decode, here under a lower depth limit after a
/// restart, aborts on every Shard: it deletes nothing and reports no count.
#[test]
fn a_job_the_shards_cannot_decode_aborts_and_deletes_nothing() {
    let dir = tempfile::tempdir().unwrap();
    let deep = r#"{"not":{"not":{"not":{"not":{"eq":{"field":"lang","value":"fr"}}}}}}"#;
    let mut lower = config(dir.path());
    lower.engine.text_index.max_filter_depth = 2;
    let (_coordinator, router, job) = submit_then_restart(dir.path(), deep, lower);
    runtime().block_on(async {
        let done = finished(&router, &job).await;
        assert_eq!(done["state"], "aborted", "{done}");
        assert!(done.get("resolved").is_none(), "{done}");
        assert!(done["finished_at"].is_string(), "{done}");
        for i in 0..6 {
            assert!(exists(&router, i).await, "doc-{i}");
        }
        let (_, list) = call(&router, "GET", &jobs(), "").await;
        assert_eq!(list["jobs"][0]["state"], "aborted", "{list}");
    });
}

//! Writes under backpressure: a write that waits for an ingest budget longer than the ingest
//! wait answers 429 and appends nothing. A held group commit stands in for the load: with a
//! backlog budget of one Batch, the Batch at the writer holds every other one at the budget.
//! (The Ingest throttle's side, and its estimate for `Retry-After`, are the engine's tests.)
mod common;
use axum::http::StatusCode;
use axum::Router;
use common::*;
use serde_json::{json, Value};
use std::sync::Arc;
use std::time::Duration;
use thoth_server::config::Config;
use thoth_server::coordinator::Coordinator;
use thoth_server::http;

/// A Server whose syncs wait at the gate, holding `articles` on `shards` Shards.
fn gated(shards: u32, set: impl FnOnce(&mut Config)) -> (tempfile::TempDir, Arc<Gate>, Router) {
    let dir = tempfile::tempdir().unwrap();
    let mut config = config(dir.path());
    config.engine.log.group_commit_max_backlog_batches = 1;
    set(&mut config);
    config.validate().unwrap();
    let (fs, gate) = gated_fs();
    let coordinator = Arc::new(Coordinator::open(fs, &config).unwrap());
    let router = http::router(Arc::clone(&coordinator));
    let created = runtime().block_on(call(
        &router,
        "POST",
        COLLECTIONS,
        &articles(shards).to_string(),
    ));
    assert_eq!(created.0, StatusCode::CREATED, "{}", created.1);
    (dir, gate, router)
}

type Answer = (StatusCode, axum::http::HeaderMap, Value);

/// Sends a request once on its own task, and lets it run until it waits.
async fn start(
    router: &Router,
    method: &'static str,
    path: String,
    op_id: &'static str,
    body: Value,
) -> tokio::task::JoinHandle<Answer> {
    let router = router.clone();
    let sent = tokio::spawn(async move {
        let body = if body.is_null() {
            String::new()
        } else {
            body.to_string()
        };
        let (key, headers) = (Some(MANAGEMENT_KEY), [("Op-Id", op_id)]);
        send_once_as(&router, key, method, &path, &headers, &body).await
    });
    tokio::time::sleep(Duration::from_millis(100)).await;
    sent
}

fn documents() -> String {
    format!("{COLLECTIONS}/articles/documents")
}

fn batch(documents: std::ops::Range<u64>) -> Value {
    json!({ "documents": documents.map(batch_article).collect::<Vec<_>>() })
}

#[test]
fn a_write_held_past_the_ingest_wait_gets_429_with_retry_after_and_appends_nothing() {
    let (_dir, gate, router) = gated(2, |c| c.server.ingest_wait = Duration::from_millis(30));
    runtime().block_on(async {
        // One Batch with the writer, its sync held, takes the Engine's whole backlog.
        gate.close();
        let first = start(&router, "PUT", document("held"), "op-0", article(0)).await;
        let writes = [
            ("PUT", document("late"), "op-1", article(1)),
            ("DELETE", document("late"), "op-2", Value::Null),
            ("POST", documents(), "op-3", batch(0..12)),
        ];
        for (method, path, op_id, body) in &writes {
            let sent = start(&router, method, path.clone(), op_id, body.clone()).await;
            let (status, headers, answer) = sent.await.unwrap();
            assert_eq!(status, StatusCode::TOO_MANY_REQUESTS, "{method}: {answer}");
            assert_eq!(answer["error"]["code"], "backpressure");
            // An ingest budget gives no estimate: 1 second.
            assert_eq!(headers["retry-after"], "1");
            // Every Shard's part of the batch was refused, and says so.
            for part in answer["shards"].as_array().into_iter().flatten() {
                assert_eq!(part["error"]["code"], "backpressure", "{part}");
            }
            assert_eq!(answer["shards"].is_array(), *method == "POST");
        }
        assert!(
            !first.is_finished(),
            "the first write is still with its writer"
        );
        gate.open();
        assert_eq!(first.await.unwrap().0, StatusCode::OK);
        // Nothing of the refused writes was appended, and their Op ids are not remembered:
        // each goes through under its own now, sent again if held back again.
        for pk in ["late", "doc-0", "doc-11"] {
            let (status, _) = call(&router, "GET", &document(pk), "").await;
            assert_eq!(status, StatusCode::NOT_FOUND, "{pk}");
        }
        for (method, path, op_id, body) in &writes {
            let body = if body.is_null() {
                String::new()
            } else {
                body.to_string()
            };
            let (status, headers, answer) =
                send(&router, method, path, &[("Op-Id", *op_id)], &body).await;
            assert_eq!(status, StatusCode::OK, "{method}: {answer}");
            assert!(headers.get("retry-after").is_none());
        }
    });
}

#[test]
fn a_delete_job_held_past_the_ingest_wait_gets_429_and_submits_nothing() {
    let (_dir, gate, router) = gated(2, |c| c.server.ingest_wait = Duration::from_millis(30));
    let jobs = format!("{COLLECTIONS}/articles/delete-jobs");
    let job_id = {
        let hash = blake3::hash(b"job-1");
        format!(
            "{:016x}",
            u64::from_be_bytes(hash.as_bytes()[..8].try_into().unwrap())
        )
    };
    runtime().block_on(async {
        // One Batch with the writer, its sync held, takes the Engine's whole backlog.
        gate.close();
        let first = start(&router, "PUT", document("held"), "op-0", article(0)).await;
        let all = json!({ "filter": { "all": true } });
        for (method, path, body) in [("POST", &jobs, all), ("DELETE", &documents(), Value::Null)] {
            let started = std::time::Instant::now();
            let sent = start(&router, method, path.clone(), "job-1", body).await;
            let (status, headers, answer) = sent.await.unwrap();
            assert_eq!(status, StatusCode::TOO_MANY_REQUESTS, "{method}: {answer}");
            assert_eq!(answer["error"]["code"], "backpressure");
            assert_eq!(headers["retry-after"], "1");
            assert!(
                started.elapsed() < Duration::from_secs(5),
                "not the deadline"
            );
        }
        assert!(
            !first.is_finished(),
            "the first write is still with its writer"
        );
        gate.open();
        assert_eq!(first.await.unwrap().0, StatusCode::OK);
        // No Shard holds the command, and the Op id is not remembered: a retry submits it.
        let (status, _) = call(&router, "GET", &format!("{jobs}/{job_id}"), "").await;
        assert_eq!(status, StatusCode::NOT_FOUND);
        let (status, submitted) = call_with(
            &router,
            "POST",
            &jobs,
            &[("Op-Id", "job-1")],
            r#"{"filter":{"all":true}}"#,
        )
        .await;
        assert_eq!(status, StatusCode::ACCEPTED, "{submitted}");
        assert_eq!(submitted["job_id"], job_id.as_str());
    });
}

#[test]
fn an_ingest_wait_of_zero_refuses_a_held_write_at_once() {
    let (_dir, gate, router) = gated(1, |c| c.server.ingest_wait = Duration::ZERO);
    runtime().block_on(async {
        // With nothing in its way a write needs no wait at all.
        ok(&router, "PUT", &document("free"), &article(0)).await;
        gate.close();
        let first = start(&router, "PUT", document("held"), "op-0", article(0)).await;
        let started = std::time::Instant::now();
        let (late, body) = (document("late"), article(1).to_string());
        let key = Some(MANAGEMENT_KEY);
        let (status, _, answer) = send_once_as(&router, key, "PUT", &late, &[], &body).await;
        assert_eq!(status, StatusCode::TOO_MANY_REQUESTS, "{answer}");
        assert!(started.elapsed() < Duration::from_millis(500));
        gate.open();
        assert_eq!(first.await.unwrap().0, StatusCode::OK);
    });
}

#[test]
fn a_write_that_clears_within_the_ingest_wait_succeeds() {
    let (_dir, gate, router) = gated(1, |c| {
        c.server.ingest_wait = Duration::from_secs(60);
        c.server.request_deadline = Duration::from_secs(120);
    });
    runtime().block_on(async {
        gate.close();
        let first = start(&router, "PUT", document("held"), "op-0", article(0)).await;
        let second = start(&router, "PUT", document("late"), "op-1", article(1)).await;
        let third = start(&router, "POST", documents(), "op-2", batch(0..12)).await;
        assert!(
            !second.is_finished() && !third.is_finished(),
            "waiting for the backlog"
        );
        gate.open();
        for sent in [first, second, third] {
            let (status, _, answer) = sent.await.unwrap();
            assert_eq!(status, StatusCode::OK, "{answer}");
        }
        ok(&router, "GET", &document("late"), &Value::Null).await;
        ok(&router, "GET", &document("doc-11"), &Value::Null).await;
    });
}

#[test]
fn a_batch_of_which_one_shard_refuses_under_backpressure_is_429_with_each_outcome_and_a_retry_converges(
) {
    let (_dir, gate, router) = gated(2, |c| c.server.ingest_wait = Duration::from_millis(30));
    runtime().block_on(async {
        // The part that gets the one backlog unit waits at its writer; the other is refused
        // when the ingest wait passes.
        gate.close();
        let sent = start(&router, "POST", documents(), "op-1", batch(0..40)).await;
        tokio::time::sleep(Duration::from_millis(300)).await;
        assert!(!sent.is_finished(), "one part is with its writer");
        gate.open();
        let (status, headers, answer) = sent.await.unwrap();
        assert_eq!(status, StatusCode::TOO_MANY_REQUESTS, "{answer}");
        assert_eq!(answer["error"]["code"], "backpressure");
        assert_eq!(headers["retry-after"], "1");
        let parts = answer["shards"].as_array().unwrap();
        assert_eq!(parts.len(), 2, "40 keys reach both Shards: {answer}");
        let committed: Vec<&Value> = parts.iter().filter(|p| p["first_seq"].is_u64()).collect();
        let refused: Vec<&Value> = parts
            .iter()
            .filter(|p| p["error"]["code"] == "backpressure")
            .collect();
        assert_eq!((committed.len(), refused.len()), (1, 1), "{answer}");
        // The committed part's documents are there, the refused part's are not.
        let mut found = [0, 0];
        for i in 0..40 {
            let (status, got) = call(&router, "GET", &document(&format!("doc-{i}")), "").await;
            found[usize::from(status == StatusCode::OK)] += 1;
            assert!(
                status == StatusCode::NOT_FOUND || got["shard"] == committed[0]["shard"],
                "{got}"
            );
        }
        assert_eq!(
            json!(found),
            json!([refused[0]["documents"], committed[0]["documents"]])
        );

        // The retry with the same Op id converges: the committed Shard returns its first
        // acknowledgement, the other appends.
        let (op_id, body) = ([("Op-Id", "op-1")], batch(0..40).to_string());
        let (status, _, retried) = send(&router, "POST", &documents(), &op_id, &body).await;
        assert_eq!(status, StatusCode::OK, "{retried}");
        let again = retried["shards"].as_array().unwrap();
        assert!(again.contains(committed[0]), "{retried}");
        assert_eq!(again.len(), 2);
        for i in 0..40 {
            ok(&router, "GET", &document(&format!("doc-{i}")), &Value::Null).await;
        }
    });
}

#[test]
fn a_request_the_request_memory_budget_cannot_hold_is_429_overloaded() {
    let (_dir, gate, router) = gated(1, |c| {
        c.server.max_document_bytes = 4096;
        c.server.max_batch_bytes = 4096;
        c.server.request_bytes = 4096;
    });
    runtime().block_on(async {
        let large = |i| {
            let mut document = article(i);
            document["fields"]["author"] = json!("x".repeat(2500));
            document
        };
        // The first request holds its 2.5 KiB of the 4 KiB until it is answered.
        gate.close();
        let first = start(&router, "PUT", document("held"), "op-0", large(0)).await;
        let (status, headers, answer) = send(
            &router,
            "PUT",
            &document("late"),
            &[],
            &large(1).to_string(),
        )
        .await;
        assert_eq!(status, StatusCode::TOO_MANY_REQUESTS, "{answer}");
        assert_eq!(answer["error"]["code"], "overloaded");
        assert_eq!(headers["retry-after"], "1");
        // A request without a body needs none of it.
        let (status, _) = call(&router, "GET", &document("late"), "").await;
        assert_eq!(status, StatusCode::NOT_FOUND);
        gate.open();
        assert_eq!(first.await.unwrap().0, StatusCode::OK);
        ok(&router, "PUT", &document("late"), &large(1)).await;
    });
}

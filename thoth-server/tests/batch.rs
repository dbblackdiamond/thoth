//! A batch of documents through the API router, against a real Engine: split by Shard, one
//! Batch per Shard, refused as a whole before any Shard is touched.
mod common;
use axum::http::StatusCode;
use common::*;
use serde_json::{json, Value};

fn documents() -> String {
    format!("{COLLECTIONS}/articles/documents")
}

fn batch(documents: impl IntoIterator<Item = u64>) -> Value {
    json!({ "documents": documents.into_iter().map(batch_article).collect::<Vec<_>>() })
}

#[test]
fn a_batch_across_several_shards_commits_every_part_and_reports_each_shards_seqs() {
    let dir = tempfile::tempdir().unwrap();
    let rt = runtime();
    let (_coordinator, router) = open(&config(dir.path()));
    rt.block_on(async {
        call(&router, "POST", COLLECTIONS, &articles(3).to_string()).await;
        let sent = batch(0..40);
        let written = ok(&router, "POST", &documents(), &sent).await;
        let shards = written["shards"].as_array().unwrap();
        // One Batch per Shard, in Shard order: BatchStart, its documents, BatchCommit.
        assert_eq!(shards.len(), 3, "40 keys reach every Shard: {written}");
        let mut total = 0;
        for (i, part) in shards.iter().enumerate() {
            assert_eq!(part["shard"], i + 1);
            assert_eq!(part["first_seq"], 1, "{part}");
            let documents = part["documents"].as_u64().unwrap();
            assert_eq!(part["last_seq"], documents + 2, "{part}");
            total += documents;
        }
        assert_eq!(total, 40);
        // Each document is on its Shard at a Seq of that Shard's Batch, in the request's order.
        let mut last = [0; 3];
        for i in 0..40 {
            let got = ok(&router, "GET", &document(&format!("doc-{i}")), &Value::Null).await;
            assert_eq!(got["fields"], article(i)["fields"]);
            let shard = got["shard"].as_u64().unwrap() as usize - 1;
            let seq = got["seq"].as_u64().unwrap();
            assert!(seq > last[shard] && seq < shards[shard]["last_seq"].as_u64().unwrap());
            last[shard] = seq;
        }
        // A put of one of them goes to the same Shard: one routing for both calls.
        let alone = ok(&router, "PUT", &document("doc-7"), &article(7)).await;
        let got = ok(&router, "GET", &document("doc-7"), &Value::Null).await;
        assert_eq!(
            (&alone["shard"], &alone["seq"]),
            (&got["shard"], &got["seq"])
        );

        // An empty batch touches no Shard.
        let none = ok(&router, "POST", &documents(), &json!({ "documents": [] })).await;
        assert_eq!(none, json!({ "shards": [] }));
    });
}

#[test]
fn a_batch_retried_with_its_op_id_appends_nothing_and_other_content_conflicts_shard_by_shard() {
    let dir = tempfile::tempdir().unwrap();
    let rt = runtime();
    let (_coordinator, router) = open(&config(dir.path()));
    rt.block_on(async {
        call(&router, "POST", COLLECTIONS, &articles(2).to_string()).await;
        let post = |op_id: &'static str, body: Value| {
            let router = router.clone();
            async move {
                let body = body.to_string();
                call_with(&router, "POST", &documents(), &[("Op-Id", op_id)], &body).await
            }
        };
        let (status, first) = post("op-1", batch(0..20)).await;
        assert_eq!(status, StatusCode::OK, "{first}");
        let (status, retry) = post("op-1", batch(0..20)).await;
        assert_eq!(
            (status, &retry),
            (StatusCode::OK, &first),
            "the first outcome"
        );
        // Nothing was appended by the retry: the next Batch of each Shard follows the first.
        let (_, next) = post("op-2", batch(20..40)).await;
        for (before, after) in first["shards"]
            .as_array()
            .unwrap()
            .iter()
            .zip(next["shards"].as_array().unwrap())
        {
            assert_eq!(after["first_seq"], before["last_seq"].as_u64().unwrap() + 1);
        }

        // The Op id with other content is a conflict on each Shard that knows it: here both,
        // and the answer lists each Shard's outcome.
        let (status, conflict) = post("op-1", batch(40..60)).await;
        assert_eq!(status, StatusCode::CONFLICT, "{conflict}");
        assert_eq!(conflict["error"]["code"], "op_id_conflict");
        let parts = conflict["shards"].as_array().unwrap();
        assert_eq!(parts.len(), 2);
        for part in parts {
            assert_eq!(part["error"]["code"], "op_id_conflict", "{part}");
        }
        let (status, _) = call(&router, "GET", &document("doc-40"), "").await;
        assert_eq!(status, StatusCode::NOT_FOUND);

        // An Op id one Shard knows from a put: that Shard's part conflicts, the other commits.
        let one = [("Op-Id", "op-3")];
        let (status, put) = call_with(
            &router,
            "PUT",
            &document("doc-0"),
            &one,
            &article(0).to_string(),
        )
        .await;
        assert_eq!(status, StatusCode::OK, "{put}");
        let (status, mixed) = post("op-3", batch(60..80)).await;
        assert_eq!(status, StatusCode::CONFLICT, "{mixed}");
        let parts = mixed["shards"].as_array().unwrap();
        assert_eq!(parts.len(), 2);
        for part in parts {
            let conflicts = part["shard"] == put["shard"];
            assert_eq!(
                part["error"]["code"] == "op_id_conflict",
                conflicts,
                "{part}"
            );
            assert_eq!(part["first_seq"].is_u64(), !conflicts, "{part}");
        }
    });
}

#[test]
fn a_batch_that_can_be_refused_from_its_content_appends_nothing_anywhere() {
    let dir = tempfile::tempdir().unwrap();
    let rt = runtime();
    let mut config = config(dir.path());
    config.server.max_batch_documents = 30;
    config.server.max_batch_bytes = 64 << 10;
    let (_coordinator, router) = open(&config);
    rt.block_on(async {
        call(&router, "POST", COLLECTIONS, &articles(3).to_string()).await;
        let refused = |path: String, op_id: String, body: String| {
            let router = router.clone();
            async move {
                let (status, body) =
                    call_with(&router, "POST", &path, &[("Op-Id", &op_id)], &body).await;
                assert!(body["error"]["message"].is_string(), "{body}");
                assert!(body.get("shards").is_none(), "no Shard was touched: {body}");
                (
                    status.as_u16(),
                    body["error"]["code"].as_str().unwrap().to_owned(),
                )
            }
        };
        // Twenty good documents, then one more or one changed: the fault is always behind
        // documents that every Shard would have taken.
        let with = |last: Value| {
            let mut body = batch(0..20);
            body["documents"].as_array_mut().unwrap().push(last);
            body.to_string()
        };
        let post = |body: String| refused(documents(), "op-1".into(), body);
        let invalid = (400, "invalid_request".to_string());
        for last in [
            batch_article(3),
            json!({ "pk": "new", "fields": { "subtitle": "undeclared" } }),
            json!({ "pk": "new", "fields": { "title": 1 } }),
            json!({ "pk": "new", "vectors": { "embedding": [1, 2, 3] } }),
            json!({ "fields": { "title": "no key" } }),
        ] {
            assert_eq!(post(with(last.clone())).await, invalid, "{last}");
        }
        assert_eq!(post("{not json".into()).await, invalid);
        assert_eq!(post(json!({ "documents": {} }).to_string()).await, invalid);
        assert_eq!(post(json!({ "docs": [] }).to_string()).await, invalid);
        let refusal = (400, "refused".to_string());
        assert_eq!(post(with(json!({ "pk": "k".repeat(513) }))).await, refusal);
        for op_id in ["x".repeat(129), String::new()] {
            assert_eq!(
                refused(documents(), op_id, batch(0..20).to_string()).await,
                refusal
            );
        }
        let large = (413, "too_large".to_string());
        assert_eq!(post(batch(0..31).to_string()).await, large, "31 documents");
        let heavy = with(json!({ "pk": "new", "fields": { "author": "x".repeat(64 << 10) } }));
        assert_eq!(post(heavy).await, large, "over 64 KiB");
        let not_found = (404, "not_found".to_string());
        for path in [
            format!("{COLLECTIONS}/notes/documents"),
            "/v1/tenants/acme/collections/articles/documents".to_string(),
        ] {
            assert_eq!(
                refused(path, "op-1".into(), batch(0..20).to_string()).await,
                not_found
            );
        }

        // Nothing was appended and the Op id is not remembered: thirty documents under it
        // start every Shard's log.
        let (status, _) = call(&router, "GET", &document("doc-0"), "").await;
        assert_eq!(status, StatusCode::NOT_FOUND);
        let (status, written) = call_with(
            &router,
            "POST",
            &documents(),
            &[("Op-Id", "op-1")],
            &batch(0..30).to_string(),
        )
        .await;
        assert_eq!(status, StatusCode::OK, "{written}");
        for part in written["shards"].as_array().unwrap() {
            assert_eq!(part["first_seq"], 1, "{part}");
        }
    });
}

//! Put, get and delete a document by Primary key through the API router, against a real
//! Engine.
mod common;
use axum::http::StatusCode;
use axum::Router;
use common::*;
use serde_json::{json, Value};
use std::collections::BTreeSet;
use std::sync::Arc;
use thoth_engine::fs::RealFs;
use thoth_server::config::Config;
use thoth_server::coordinator::Coordinator;
use thoth_server::http;

const COLLECTIONS: &str = "/v1/tenants/default/collections";

fn open(config: &Config) -> (Arc<Coordinator>, Router) {
    let coordinator = Arc::new(Coordinator::open(Arc::new(RealFs), config).unwrap());
    let router = http::router(Arc::clone(&coordinator));
    (coordinator, router)
}

/// The path of the document `pk` (already percent-encoded) of `articles`.
fn document(pk: &str) -> String {
    format!("{COLLECTIONS}/articles/documents/{pk}")
}

/// A document of `articles` (`common::articles`), different for each `i`. Its vector's values
/// are 16-bit floats, so they read back as sent.
fn article(i: u64) -> Value {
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

async fn ok(router: &Router, method: &str, path: &str, body: &Value) -> Value {
    let body = if body.is_null() {
        String::new()
    } else {
        body.to_string()
    };
    let (status, answer) = call(router, method, path, &body).await;
    assert_eq!(status, StatusCode::OK, "{method} {path}: {answer}");
    answer
}

fn put_get_and_delete(shards: u32) {
    let dir = tempfile::tempdir().unwrap();
    let rt = runtime();
    let (coordinator, router) = open(&config(dir.path()));
    // Keys that need percent-encoding too: `a/b c`, `é`, `100%`.
    let keys: Vec<String> = (0..21).map(|i| format!("doc-{i}")).collect();
    let keys = (keys.iter().map(|k| (k.clone(), k.clone()))).chain([
        ("a%2Fb%20c".to_string(), "a/b c".to_string()),
        ("%C3%A9".to_string(), "é".to_string()),
        ("100%25".to_string(), "100%".to_string()),
    ]);
    let keys: Vec<(String, String)> = keys.collect();
    rt.block_on(async {
        let (status, created) = call(&router, "POST", COLLECTIONS, &articles(shards).to_string()).await;
        assert_eq!(status, StatusCode::CREATED, "{created}");
        let mut used = BTreeSet::new();
        for (i, (encoded, pk)) in keys.iter().enumerate() {
            let sent = article(i as u64);
            let written = ok(&router, "PUT", &document(encoded), &sent).await;
            let shard = written["shard"].as_u64().unwrap();
            assert!((1..=u64::from(shards)).contains(&shard), "{written}");
            used.insert(shard);
            let got = ok(&router, "GET", &document(encoded), &Value::Null).await;
            let expected = json!({ "pk": pk, "shard": shard, "seq": written["seq"], "fields": sent["fields"] });
            assert_eq!(got, expected, "vectors are left out unless asked for");
            let with = ok(&router, "GET", &format!("{}?vectors=true", document(encoded)), &Value::Null).await;
            assert_eq!(with["vectors"], sent["vectors"]);
            assert_eq!(with["fields"], sent["fields"]);
        }
        // Hash routing does not put 24 keys on one Shard of several.
        assert_eq!(used.len() > 1, shards > 1, "{used:?}");

        // An upsert supersedes the Current revision: a later Seq on the same Shard.
        let first = ok(&router, "GET", &document("doc-0"), &Value::Null).await;
        let replaced = ok(&router, "PUT", &document("doc-0"), &json!({ "fields": { "year": 1999 } })).await;
        assert_eq!(replaced["shard"], first["shard"]);
        assert!(replaced["seq"].as_u64() > first["seq"].as_u64());
        let got = ok(&router, "GET", &document("doc-0?vectors=true"), &Value::Null).await;
        assert_eq!(got["fields"], json!({ "year": 1999 }));
        assert_eq!(got["vectors"], json!({}));
        assert_eq!(got["seq"], replaced["seq"]);

        // Delete then get is not found, and a delete succeeds whether or not the key existed.
        let deleted = ok(&router, "DELETE", &document("doc-1"), &Value::Null).await;
        assert!(deleted["seq"].as_u64().unwrap() > 0, "{deleted}");
        let (status, gone) = call(&router, "GET", &document("doc-1"), "").await;
        assert_eq!((status, gone["error"]["code"].as_str()), (StatusCode::NOT_FOUND, Some("not_found")));
        let again = ok(&router, "DELETE", &document("doc-1"), &Value::Null).await;
        assert_eq!(again["shard"], deleted["shard"]);
        ok(&router, "DELETE", &document("never-written"), &Value::Null).await;
        let (status, _) = call(&router, "GET", &document("never-written"), "").await;
        assert_eq!(status, StatusCode::NOT_FOUND);
    });
    drop((coordinator, router));

    // Acknowledged writes are there after a restart.
    let (_coordinator, router) = open(&config(dir.path()));
    rt.block_on(async {
        let got = ok(&router, "GET", &document("doc-0"), &Value::Null).await;
        assert_eq!(got["fields"], json!({ "year": 1999 }));
        let got = ok(&router, "GET", &document("a%2Fb%20c"), &Value::Null).await;
        assert_eq!(
            (&got["pk"], &got["fields"]),
            (&json!("a/b c"), &article(21)["fields"])
        );
        let (status, _) = call(&router, "GET", &document("doc-1"), "").await;
        assert_eq!(status, StatusCode::NOT_FOUND);
    });
}

#[test]
fn put_then_get_returns_the_document_and_delete_then_get_is_not_found_on_one_shard() {
    put_get_and_delete(1);
}

#[test]
fn put_then_get_returns_the_document_and_delete_then_get_is_not_found_on_several_shards() {
    put_get_and_delete(3);
}

#[test]
fn a_retry_with_the_same_op_id_appends_nothing_and_other_content_is_a_conflict() {
    let dir = tempfile::tempdir().unwrap();
    let rt = runtime();
    let (_coordinator, router) = open(&config(dir.path()));
    rt.block_on(async {
        call(&router, "POST", COLLECTIONS, &articles(1).to_string()).await;
        let path = document("doc-1");
        let send = |method: &'static str, op_id: &str, body: Value| {
            let (router, path, op_id) = (router.clone(), path.clone(), op_id.to_owned());
            let body = if body.is_null() {
                String::new()
            } else {
                body.to_string()
            };
            async move { call_with(&router, method, &path, &[("Op-Id", &op_id)], &body).await }
        };
        let (status, first) = send("PUT", "op-1", article(1)).await;
        assert_eq!(status, StatusCode::OK, "{first}");
        let (status, retry) = send("PUT", "op-1", article(1)).await;
        assert_eq!(
            (status, &retry),
            (StatusCode::OK, &first),
            "the first outcome"
        );
        for (method, other) in [("PUT", article(2)), ("DELETE", Value::Null)] {
            let (status, conflict) = send(method, "op-1", other).await;
            assert_eq!(status, StatusCode::CONFLICT, "{conflict}");
            assert_eq!(conflict["error"]["code"], "op_id_conflict");
        }
        // Nothing was appended since the first put: the next Batch's mutation follows its
        // BatchCommit and the new BatchStart.
        let seq = |written: &Value| written["seq"].as_u64().unwrap();
        let (status, deleted) = send("DELETE", "op-2", Value::Null).await;
        assert_eq!(
            (status, seq(&deleted)),
            (StatusCode::OK, seq(&first) + 3),
            "{deleted}"
        );
        let (_, retry) = send("DELETE", "op-2", Value::Null).await;
        assert_eq!(retry, deleted);
        // The document the retried and refused puts left is the first one's, deleted since.
        let (status, _) = call(&router, "GET", &path, "").await;
        assert_eq!(status, StatusCode::NOT_FOUND);

        // Without an Op id each call is a new Batch.
        let one = ok(&router, "PUT", &path, &article(1)).await;
        let two = ok(&router, "PUT", &path, &article(1)).await;
        assert_eq!(
            (seq(&one), seq(&two)),
            (seq(&deleted) + 3, seq(&deleted) + 6)
        );

        // An Op id over 128 bytes or empty is the engine's to refuse.
        for op_id in ["x".repeat(129), String::new()] {
            let (status, refused) = send("PUT", &op_id, article(1)).await;
            assert_eq!(status, StatusCode::BAD_REQUEST, "{refused}");
            assert_eq!(refused["error"]["code"], "refused");
        }
    });
}

#[test]
fn document_calls_refuse_with_the_one_error_shape() {
    let dir = tempfile::tempdir().unwrap();
    let rt = runtime();
    let mut config = config(dir.path());
    config.server.max_document_bytes = 4096;
    let (_coordinator, router) = open(&config);
    rt.block_on(async {
        call(&router, "POST", COLLECTIONS, &articles(2).to_string()).await;
        let refused = |method: &'static str, path: String, body: String| {
            let router = router.clone();
            async move {
                let (status, body) = call(&router, method, &path, &body).await;
                let error = &body["error"];
                assert!(error["message"].is_string(), "{path}: {body}");
                (status.as_u16(), error["code"].as_str().unwrap().to_owned())
            }
        };
        let put = |body: String| refused("PUT", document("doc-1"), body);
        let invalid = (400, "invalid_request".to_string());
        for bad in [
            json!({ "fields": { "subtitle": "undeclared" } }),
            json!({ "fields": { "title": 1 } }),
            json!({ "fields": { "lang": { "not": "a scalar" } } }),
            json!({ "fields": { "embedding": [1, 2, 3, 4, 5, 6, 7, 8] } }),
            json!({ "vectors": { "title": [1, 2, 3, 4, 5, 6, 7, 8] } }),
            json!({ "vectors": { "embedding": [1, 2, 3] } }),
            json!({ "vectors": { "embedding": [1, 2, 3, 4, 5, 6, 7, 1e9] } }),
            json!({ "vectors": { "embedding": "AAAA" } }),
            json!({ "pk": "doc-1", "fields": {} }),
        ] {
            assert_eq!(put(bad.to_string()).await, invalid, "{bad}");
        }
        assert_eq!(put("{not json".into()).await, invalid);
        assert_eq!(put(String::new()).await, invalid);
        let large = json!({ "fields": { "author": "x".repeat(4096) } });
        assert_eq!(put(large.to_string()).await, (413, "too_large".into()));
        // A Primary key over 512 bytes is the engine's to refuse.
        let long = document(&"k".repeat(513));
        assert_eq!(
            refused("PUT", long.clone(), "{}".into()).await,
            (400, "refused".into())
        );
        assert_eq!(
            refused("DELETE", long, String::new()).await,
            (400, "refused".into())
        );
        // A path that is not UTF-8 once decoded.
        assert_eq!(
            refused("GET", document("%ff"), String::new()).await,
            invalid
        );
        assert_eq!(
            refused("GET", format!("{COLLECTIONS}/%ff"), String::new()).await,
            invalid
        );
        assert_eq!(
            refused("GET", document("doc-1?vectors=maybe"), String::new()).await,
            invalid
        );

        let not_found = (404, "not_found".to_string());
        // Nothing above was appended.
        assert_eq!(
            refused("GET", document("doc-1"), String::new()).await,
            not_found
        );
        for method in ["PUT", "GET", "DELETE"] {
            for path in [
                format!("{COLLECTIONS}/notes/documents/doc-1"),
                "/v1/tenants/acme/collections/articles/documents/doc-1".to_string(),
                format!("{COLLECTIONS}/articles/documents/"),
            ] {
                assert_eq!(
                    refused(method, path.clone(), "{}".into()).await,
                    not_found,
                    "{method} {path}"
                );
            }
        }
    });
}
